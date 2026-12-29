"""What the TLS layer writes by itself in answer to input: alerts and answers to
KeyUpdate. The peer decides how much that is. One that never reads them must
not make the server keep them all (CPython: gh-160499).

An `SSLContext` with a stand-in for OpenSSL plays the peer's part here: each
byte `?` of input makes one byte of such output, everything else is data."""

import asyncio
import socket
import ssl
import struct

import pytest

from .test_loop import HOST, Recorder, backend, run, settle, tls  # noqa: F401  (fixtures)

ASKED = 2 * 1024 * 1024
KEPT = 512 * 1024   # at most: 64 KiB of answers, the output of one read, and what the program wrote


class Engine:
    def __init__(self, incoming, outgoing):
        self.incoming, self.outgoing = incoming, outgoing
        self.data = bytearray()
        self.peer_ended = False

    def do_handshake(self):
        pass

    def getpeercert(self):
        return None

    cipher = compression = getpeercert

    def pending(self):
        return len(self.data)

    def read(self, size, buffer=None):
        while not self.data and self.incoming.pending:
            got = self.incoming.read(16384)
            asked = got.count(b"?")
            if asked:
                self.outgoing.write(b"!" * asked)
            self.data += got.replace(b"?", b"")
        if not self.data:
            raise ssl.SSLWantReadError
        out = bytes(self.data[:size])
        del self.data[:size]
        if buffer is None:
            return out
        buffer[:len(out)] = out
        return len(out)

    def write(self, data):
        self.outgoing.write(data)
        return len(data)

    def unwrap(self):
        raise ssl.SSLWantReadError


class Context(ssl.SSLContext):
    def wrap_bio(self, incoming, outgoing, **kwargs):
        return Engine(incoming, outgoing)


class Buffered(Recorder, asyncio.BufferedProtocol):
    def __init__(self):
        super().__init__()
        self.buffer = bytearray(5000)

    def get_buffer(self, sizehint):
        return self.buffer

    def buffer_updated(self, nbytes):
        self.data += self.buffer[:nbytes]


async def connected(protocol=Recorder, **kwargs):
    """A server transport with small socket buffers, and its peer's socket."""
    loop = asyncio.get_running_loop()
    made = loop.create_future()

    class Protocol(protocol):
        def connection_made(self, transport):
            super().connection_made(transport)
            made.set_result(self)

    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
    listener.bind((HOST, 0))
    server = await loop.create_server(Protocol, sock=listener, ssl=Context(ssl.PROTOCOL_TLS_SERVER), **kwargs)
    peer = socket.socket()
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
    peer.connect(listener.getsockname())
    peer.setblocking(False)
    protocol = await asyncio.wait_for(made, 5)
    server.close()
    return protocol, peer


async def ask(peer, protocol):
    """Send questions until all are out or the server stops taking them.
    Returns how many were sent and the most the server kept."""
    sent = kept = quiet = 0
    while sent < ASKED and quiet < 50:
        try:
            sent += peer.send(b"?" * min(65536, ASKED - sent))
            quiet = 0
        except BlockingIOError:
            quiet += 1
            await asyncio.sleep(0.002)
        await asyncio.sleep(0)
        kept = max(kept, protocol.transport.get_write_buffer_size())
    return sent, kept


async def read_answers(peer, count, more):
    """Read `count` answers while sending `more`."""
    loop = asyncio.get_running_loop()
    task = loop.create_task(loop.sock_sendall(peer, more))
    got = 0
    while got < count:
        data = await asyncio.wait_for(loop.sock_recv(peer, 1 << 20), 10)
        assert data and not data.strip(b"!")
        got += len(data)
    assert got == count
    await asyncio.wait_for(task, 10)


@pytest.mark.parametrize("meanwhile", ["nothing", "pause", "pause and resume", "swap"])
@pytest.mark.parametrize("protocol", [Recorder, Buffered])
def test_answers_that_the_peer_does_not_read_are_bounded(backend, protocol, meanwhile):
    async def main():
        server, peer = await connected(protocol)
        transport = server.transport
        sent, kept = await ask(peer, server)
        assert kept < KEPT
        if meanwhile == "swap":
            transport.set_protocol(server := protocol())
        elif meanwhile != "nothing":
            transport.pause_reading()
            if meanwhile == "pause and resume":
                transport.resume_reading()
            await settle()
            assert transport.get_write_buffer_size() < KEPT
        rest = b"?" * (ASKED - sent) + b"the end"
        if meanwhile == "pause":
            asyncio.get_running_loop().call_later(0.1, transport.resume_reading)
        await read_answers(peer, ASKED, rest)  # reading goes on as the peer takes them
        await settle()
        assert bytes(server.data) == b"the end"
        assert transport.get_write_buffer_size() == 0
        transport.abort()
        peer.close()

    run(main(), backend)


@pytest.mark.parametrize("asked_before", [0, 200_000])
def test_output_of_the_program_does_not_stop_reading(backend, asked_before):
    # Two peers that both write everything before they read would wait for each
    # other. Answers that the peer has read (over hours, say) are forgotten.
    async def main():
        loop = asyncio.get_running_loop()
        server, peer = await connected()
        for _ in range(asked_before // 1000):
            await read_answers(peer, 1000, b"?" * 1000)
        assert "pause" not in server.events
        server.transport.write(b"w" * ASKED)
        await settle()
        assert "pause" in server.events
        await asyncio.wait_for(loop.sock_sendall(peer, b"?" + b"r" * ASKED), 20)
        while len(server.data) < ASKED:
            await asyncio.sleep(0.01)
        server.transport.abort()
        peer.close()

    run(main(), backend)


def test_answers_of_tls_in_tls_are_bounded(backend, tls):  # noqa: F811
    server_context, client_context = tls

    async def main():
        loop = asyncio.get_running_loop()
        ours, theirs = socket.socketpair()
        ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
        theirs.settimeout(1)
        kept = 0

        def ask():
            peer = client_context.wrap_socket(theirs, server_hostname="localhost")
            assert peer.recv(2) == b"go"
            try:
                for _ in range(ASKED // 16384):
                    peer.sendall(b"?" * 16384)
            except TimeoutError:
                pass  # the server has stopped reading
            return peer  # keep open until after kept is checked (avoid premature EPIPE)

        asking = loop.run_in_executor(None, ask)
        peer = None
        transport = None
        try:
            transport, protocol = await loop.connect_accepted_socket(Recorder, ours, ssl=server_context)
            transport = await loop.start_tls(transport, protocol, Context(ssl.PROTOCOL_TLS_SERVER), server_side=True)
            transport.write(b"go")
            while not asking.done():
                await asyncio.sleep(0.01)
                kept = max(kept, transport.get_write_buffer_size())
            peer = await asking
            await settle()
            kept = max(kept, transport.get_write_buffer_size())
            assert 65536 < kept < KEPT
        finally:
            if transport is not None:
                transport.abort()
            if peer is not None:
                peer.close()
            else:
                theirs.close()

    run(main(), backend)


@pytest.mark.parametrize("end", ["close", "abort", "reset"])
def test_a_connection_that_is_held_ends(backend, end):
    async def main():
        server, peer = await connected(ssl_shutdown_timeout=0.3)
        await ask(peer, server)
        if end == "reset":
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            peer.close()
        else:
            getattr(server.transport, end)()
        lost = await asyncio.wait_for(server.lost, 5)
        assert isinstance(lost, {"close": TimeoutError, "abort": type(None), "reset": ConnectionError}[end])
        peer.close()

    run(main(), backend)


@pytest.mark.parametrize("already_held", [False, True])
def test_answers_during_tls_shutdown_are_bounded(backend, already_held):
    async def main():
        server, peer = await connected(ssl_shutdown_timeout=0.5)
        if already_held:
            await ask(peer, server)
            server.transport.close()
            _, kept = await ask(peer, server)
        else:
            server.transport.close()
            _, kept = await ask(peer, server)
        assert kept < KEPT
        lost = await asyncio.wait_for(server.lost, 5)
        assert isinstance(lost, TimeoutError)
        peer.close()

    run(main(), backend)


def test_answers_during_tls_shutdown_drain_and_finish(backend):
    async def main():
        server, peer = await connected(ssl_shutdown_timeout=5.0)
        sent, kept = await ask(peer, server)
        assert kept < KEPT
        server.transport.close()
        await read_answers(peer, ASKED, b"?" * (ASKED - sent))
        peer.shutdown(socket.SHUT_WR)
        lost = await asyncio.wait_for(server.lost, 5)
        assert lost is None
        peer.close()

    run(main(), backend)
