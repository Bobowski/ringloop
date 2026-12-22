"""Output the socket does not take at once, and output somebody starts to wait
for at an awkward moment. Under io_uring a turn with a single send calls send()
itself and queues only what is left (Core._flush_dirty)."""

import asyncio
import ctypes
import hashlib
import random
import signal
import socket
import struct
import threading

import pytest

from .test_bulk_input import tcp_pair
from .test_loop import Recorder, backend, run  # noqa: F401  (fixture)


async def full_socket(loop):
    """A transport whose socket takes nothing more, with an empty write
    buffer, and the peer that has not read yet. A Unix socket: TCP takes a
    little more some 50 ms after it refused, without any reader."""
    ours, peer = socket.socketpair()
    ours.setblocking(False)
    peer.settimeout(20)
    ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 30_000)
    filled = 0
    try:
        while True:
            filled += ours.send(bytes(10_000))
    except BlockingIOError:
        pass
    transport, proto = await loop.create_connection(Recorder, sock=ours)
    return transport, proto, peer, filled


def read_all(peer, nbytes):
    return read_all_by(peer, nbytes, 65536)


def read_all_by(peer, nbytes, step):
    data = bytearray()
    while len(data) < nbytes:
        piece = peer.recv(min(step, nbytes - len(data)))
        assert piece, f"end after {len(data)} of {nbytes} bytes"
        data += piece
    return bytes(data)


@pytest.mark.parametrize("noise", [0, 6000])
def test_a_refused_send_is_sent_again(backend, noise):
    # noise: so many completions in one turn that the queue (4096) overflows.
    async def main():
        loop = asyncio.get_running_loop()
        for size in (1, 1000, 20_000):
            transport, _, peer, filled = await full_socket(loop)
            data = random.randbytes(size)
            if noise:
                loop._core._test_spill(noise, 0)
            transport.write(data)
            await asyncio.sleep(0.02)
            assert transport.get_write_buffer_size() > 0
            got = await asyncio.to_thread(read_all, peer, filled + size)
            assert got[filled:] == data
            await asyncio.sleep(0.02)
            assert transport.get_write_buffer_size() == 0
            transport.abort()
            peer.close()

    run(main(), backend)


@pytest.mark.parametrize("sndbuf", [5000, 100_000])
def test_every_byte_arrives_in_order_when_the_peer_is_slow(backend, sndbuf):
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
        transport, proto = await loop.create_connection(Recorder, sock=ours)
        rng = random.Random(sndbuf)
        sent = hashlib.sha256()

        def reader():
            got = hashlib.sha256()
            while data := peer.recv(rng.choice([100, 5000, 200_000])):
                got.update(data)
            return got.digest()

        reading = loop.run_in_executor(None, reader)
        for _ in range(1500):
            data = random.randbytes(rng.choice([1, 200, 3000, 30_000]))
            sent.update(data)
            transport.write(data)
            if rng.random() < 0.7:
                await asyncio.sleep(0)
            while transport.get_write_buffer_size() > 200_000:
                await asyncio.sleep(0.001)
        transport.close()
        assert await reading == sent.digest()
        assert proto.events.count("pause") == proto.events.count("resume")
        peer.close()

    run(main(), backend)


@pytest.mark.parametrize("sndbuf", [5000, 100_000])
def test_answers_of_any_size_from_data_received(backend, sndbuf):
    # Input and the failure of the last answer arrive in the same turn: the
    # next answer must stay behind what the socket refused, also when it is
    # large enough to be sent at once.
    rng = random.Random(sndbuf)
    answers = [random.randbytes(rng.choice([1, 100, 4000, 60_000, 70_000, 300_000])) for _ in range(300)]

    class Server(Recorder):
        def data_received(self, data):
            for number in data.split(b"\n")[:-1]:
                self.transport.write(answers[int(number)])

    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
        transport, proto = await loop.create_connection(Server, sock=ours)
        asked = threading.Semaphore(0)

        def ask():
            for i in range(len(answers)):
                peer.sendall(b"%d\n" % i)
                if i > 4:
                    asked.acquire()  # a few requests ahead of the answers

        def read():
            for i, answer in enumerate(answers):
                got = read_all_by(peer, len(answer), rng.choice([999, 200_000]))
                assert got == answer, f"answer {i}"
                asked.release()

        await asyncio.gather(asyncio.to_thread(ask), asyncio.to_thread(read))
        assert proto.events.count("pause") == proto.events.count("resume")
        transport.abort()
        peer.close()

    run(main(), backend)


@pytest.mark.parametrize("how", ["close", "write_eof"])
def test_a_signal_handler_that_ends_the_output(backend, how):
    # The handler runs after the flush, just before the loop sleeps (libc's
    # raise() is no Python code, so nothing runs the handler earlier). The
    # loop must not sleep over the end it asked for: the peer says nothing,
    # so no other completion would wake it.
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        transport, proto = await loop.create_connection(Recorder, sock=ours)
        old = signal.signal(signal.SIGUSR1, lambda *_: getattr(transport, how)())
        try:
            await asyncio.sleep(0.01)
            loop.call_soon(transport.write, b"last words")
            loop.call_soon(ctypes.CDLL(None)["raise"], int(signal.SIGUSR1))

            def reader():
                data = b""
                while piece := peer.recv(100):
                    data += piece
                peer.shutdown(socket.SHUT_WR)
                return data

            said = []
            peer.settimeout(5)
            thread = threading.Thread(target=lambda: said.append(reader()), daemon=True)
            thread.start()
            # Asleep from here on: no timer, no other thread's wake-up.
            await asyncio.wait_for(asyncio.shield(proto.lost if how == "close" else proto.eof), 10)
            thread.join(5)
            assert said == [b"last words"]
        finally:
            signal.signal(signal.SIGUSR1, old)
            transport.abort()
            peer.close()

    run(main(), backend)


@pytest.mark.parametrize("how", ["close", "write_eof", "drain"])
def test_waiting_starts_right_after_the_write(backend, how):
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        transport, proto = await loop.create_connection(Recorder, sock=ours)
        for hops in range(4):
            transport.write(b"x" * 1000)
            for _ in range(hops):
                await asyncio.sleep(0)
        if how == "drain":
            transport.set_write_buffer_limits(0)
            transport.write(b"y")
            await asyncio.sleep(0.05)
            assert proto.events.count("pause") == proto.events.count("resume")
            transport.close()
        else:
            getattr(transport, how)()
        assert len(await asyncio.to_thread(read_all, peer, 4000 + (how == "drain"))) >= 4000
        assert await asyncio.to_thread(peer.recv, 10) == b""
        peer.close()
        if how == "write_eof":
            transport.close()
        await asyncio.wait_for(proto.lost, 5)

    run(main(), backend)


def test_a_failed_send_ends_the_connection(backend):
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        transport, proto = await loop.create_connection(Recorder, sock=ours)
        transport.pause_reading()  # so that only the send can notice
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer.close()
        for _ in range(3):
            transport.write(b"into the void")
            await asyncio.sleep(0.01)
        assert isinstance(await asyncio.wait_for(proto.lost, 5), (ConnectionError, OSError))

    run(main(), backend)


def test_loop_closed_over_a_written_response(backend):
    # The write is only flushed when the loop stops, and the loop never runs again.
    import ringloop

    loop = ringloop.new_event_loop(backend=backend)
    ours, peer = tcp_pair()
    transport, _ = loop.run_until_complete(loop.create_connection(Recorder, sock=ours))

    async def last():
        transport.write(b"goodbye")

    loop.run_until_complete(last())
    assert peer.recv(100) == b"goodbye"
    loop.close()
    assert peer.recv(100) == b""
    peer.close()


def test_one_turn_per_request():
    async def main():
        loop = asyncio.get_running_loop()
        if loop.backend != "uring":
            pytest.skip("needs io_uring")

        class Echo(asyncio.Protocol):
            def connection_made(self, transport):
                self.transport = transport

            def data_received(self, data):
                self.transport.write(data)

        ours, peer = tcp_pair()
        await loop.create_connection(Echo, sock=ours)

        def client():
            for _ in range(500):
                peer.sendall(b"ping")
                assert peer.recv(100) == b"ping"

        turns = loop._core.turns
        await asyncio.to_thread(client)
        assert loop._core.turns - turns < 600  # was two per request
        peer.close()

    import ringloop

    ringloop.run(main())
