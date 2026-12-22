"""TLS and a program that reads slowly: what it has not taken yet stays with
the peer, and every byte and the end still arrive, in order."""

import asyncio
import hashlib
import random
import socket
import threading

import pytest

from .test_loop import backend, run, tls  # noqa: F401  (fixtures)

MIB = 1 << 20


class Slow(asyncio.BufferedProtocol):
    """Takes one buffer, pauses, and resumes `turns` turns of the loop later."""

    def __init__(self, sizes, turns, twice=False):
        self.sizes = sizes
        self.turns = turns
        self.twice = twice
        self.digest = hashlib.sha256()
        self.received = self.peak = 0
        self.events = []
        self.loop = asyncio.get_running_loop()
        self.lost = self.loop.create_future()

    def connection_made(self, transport):
        self.transport = transport
        transport.write(b"go")

    def get_buffer(self, sizehint):
        self.buffer = bytearray(random.choice(self.sizes))
        return self.buffer

    def buffer_updated(self, nbytes):
        self.received += nbytes
        self.digest.update(memoryview(self.buffer)[:nbytes])
        self.peak = max(self.peak, self.transport._incoming.pending)
        self.transport.pause_reading()
        if self.twice:
            self.transport.resume_reading()
            self.transport.pause_reading()
        self.later(self.turns)

    def later(self, turns):
        if turns:
            self.loop.call_soon(self.later, turns - 1)
        else:
            self.transport.resume_reading()

    def eof_received(self):
        self.events.append("eof")

    def connection_lost(self, exc):
        self.events.append(exc)
        self.lost.set_result(None)


@pytest.mark.parametrize("twice", [False, True], ids=["pause", "pause-resume-pause"])
@pytest.mark.parametrize("turns", [0, 1, 3])
@pytest.mark.parametrize("sizes", [[4096], [65536], [100, 5000, 40000]], ids=["4K", "64K", "mixed"])
def test_a_slow_reader_does_not_pile_up_tls_input(backend, tls, sizes, turns, twice):
    # Each resume let the socket be read again, for up to 256 KiB, whatever was
    # waiting: memory grew as long as the peer sent faster than the program read.
    server_ctx, client_ctx = tls
    data = random.Random(1).randbytes(MIB) * 6

    def send(sock):
        with client_ctx.wrap_socket(sock, server_hostname="localhost") as peer:
            # Not at once: what comes right behind the handshake is taken in
            # before the program can pause (one turn's worth, up to 4 MiB).
            assert peer.recv(2) == b"go"
            peer.sendall(data)
            peer.unwrap()  # close_notify, and the server's

    async def main():
        loop = asyncio.get_running_loop()
        with socket.create_server(("127.0.0.1", 0)) as listener:
            theirs = socket.create_connection(listener.getsockname())
            ours, _ = listener.accept()
        theirs.settimeout(30)
        thread = threading.Thread(target=send, args=(theirs,))
        thread.start()
        _, slow = await loop.connect_accepted_socket(lambda: Slow(sizes, turns, twice), ours, ssl=server_ctx)
        await asyncio.wait_for(slow.lost, 25)
        await loop.run_in_executor(None, thread.join)
        return slow

    slow = run(main(), backend)
    assert slow.received == len(data)
    assert slow.digest.digest() == hashlib.sha256(data).digest()
    assert slow.events == ["eof", None]
    assert slow.peak < MIB
