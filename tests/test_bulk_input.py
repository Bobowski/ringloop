"""Streams of data. Under io_uring a connection that sends much changes from a
multishot recv to recv() behind a poll, and back when only small messages
come: nothing may be lost, doubled or reordered around the change."""

import asyncio
import hashlib
import random
import socket
import ssl
import struct
import threading
import time

import pytest

import ringloop

from .test_loop import backend, run, tls  # noqa: F401  (fixtures)

MIB = 1 << 20


def tcp_pair():
    with socket.create_server(("127.0.0.1", 0)) as listener:
        ours = socket.create_connection(listener.getsockname())
        peer, _ = listener.accept()
    ours.setblocking(False)
    peer.settimeout(20)
    return ours, peer


class Sink:
    """What both kinds of protocol below share: the state of one connection
    lives in `log`, so that a protocol can hand over to the next."""

    def __init__(self, log):
        self.log = log

    def connection_made(self, transport):
        self.log.transport = transport

    def eof_received(self):
        self.log.events.append("eof")
        return self.log.keep_open

    def connection_lost(self, exc):
        self.log.events.append(type(exc).__name__ if exc else "closed")
        self.log.lost.set()

    def pause_writing(self):
        pass

    resume_writing = pause_writing


class Plain(Sink, asyncio.Protocol):
    def data_received(self, data):
        self.log.take(data)


class Buffered(Sink, asyncio.BufferedProtocol):
    def __init__(self, log, size=65536):
        super().__init__(log)
        self.buffer = memoryview(bytearray(size))

    def get_buffer(self, sizehint):
        return self.buffer

    def buffer_updated(self, nbytes):
        self.log.take(self.buffer[:nbytes])


class Log:
    def __init__(self, keep_open=False, on_data=None):
        self.received = 0
        self.digest = hashlib.sha256()
        self.events = []
        self.lost = asyncio.Event()
        self.keep_open = keep_open
        self.on_data = on_data
        self.transport = None

    def take(self, data):
        self.received += len(data)
        self.digest.update(data)
        if self.on_data is not None:
            self.on_data(self)

    async def until(self, nbytes):
        deadline = time.monotonic() + 20
        while self.received < nbytes:
            assert time.monotonic() < deadline, f"{self.received} of {nbytes} bytes"
            await asyncio.sleep(0.002)


KINDS = {"plain": Plain, "buffered": Buffered, "small-buffer": lambda log: Buffered(log, 5000)}


def in_thread(func, *args):
    thread = threading.Thread(target=func, args=args, daemon=True)
    thread.start()
    return thread


@pytest.mark.parametrize("seed", range(6))
def test_no_byte_is_lost_whatever_the_protocol_does(backend, seed):
    # Large and small pieces from the peer; pauses, resumes and changes of
    # protocol from inside and outside the callbacks, all at random.
    rng = random.Random(seed)
    blob = rng.randbytes(MIB)
    pieces = []
    for _ in range(60):
        size = rng.choice([1, 100, 16384, 65536, 100_000, 400_000, MIB])
        start = rng.randrange(MIB - size + 1)
        pieces.append(blob[start:start + size])
    expected = hashlib.sha256(b"".join(pieces)).hexdigest()
    total = sum(map(len, pieces))

    async def main():
        loop = asyncio.get_running_loop()

        def meddle(log):
            transport = log.transport
            what = rng.random()
            if what < 0.1:
                transport.pause_reading()
                if rng.random() < 0.5:
                    loop.call_soon(transport.resume_reading)
                else:
                    loop.call_later(rng.random() * 0.004, transport.resume_reading)
            elif what < 0.15:
                transport.pause_reading()
                transport.resume_reading()
            elif what < 0.25:
                transport.set_protocol(KINDS[rng.choice(list(KINDS))](log))

        log = Log(on_data=meddle)
        ours, peer = tcp_pair()
        await loop.create_connection(lambda: Plain(log), sock=ours)

        def send():
            for piece in pieces:
                peer.sendall(piece)
                if len(piece) < 200:
                    time.sleep(0.001)
            peer.shutdown(socket.SHUT_WR)

        sender = in_thread(send)
        await asyncio.wait_for(log.lost.wait(), 30)
        sender.join()
        peer.close()
        assert (log.received, log.digest.hexdigest()) == (total, expected)
        assert log.events == ["eof", "closed"]

    run(main(), backend)


@pytest.mark.parametrize("kind", KINDS)
def test_large_then_small_then_large(backend, kind):
    async def main():
        loop = asyncio.get_running_loop()
        log = Log()
        ours, peer = tcp_pair()
        await loop.create_connection(lambda: KINDS[kind](log), sock=ours)
        sent, digest = 0, hashlib.sha256()
        for size in [MIB, *[10] * 40, MIB, *[10] * 3, 300_000, *[10] * 40]:
            piece = random.randbytes(size)
            in_thread(peer.sendall, piece)
            sent += size
            digest.update(piece)
            await log.until(sent)
        assert log.received == sent and log.digest.digest() == digest.digest()
        peer.close()
        await asyncio.wait_for(log.lost.wait(), 10)
        assert log.events == ["eof", "closed"]

    run(main(), backend)


def test_a_stream_leaves_the_receive_buffers_alone():
    # io_uring only: 64 MiB are 4096 receive buffers, one completion each.
    async def main():
        loop = asyncio.get_running_loop()
        if loop.backend != "uring":
            pytest.skip("needs io_uring")
        log = Log()
        ours, peer = tcp_pair()
        await loop.create_connection(lambda: Buffered(log), sock=ours)
        before = loop._core.completions
        in_thread(lambda: [peer.sendall(bytes(MIB)) for _ in range(64)])
        await log.until(64 * MIB)
        assert loop._core.completions - before < 2500
        log.transport.abort()
        peer.close()

    ringloop.run(main())


async def _paused_in_a_stream(backend, kind, keep_open=False):
    """A connection paused after 2 MiB of a stream, with 1 MiB more waiting."""
    loop = asyncio.get_running_loop()
    log = Log(keep_open=keep_open)
    ours, peer = tcp_pair()
    peer.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * MIB)
    await loop.create_connection(lambda: KINDS[kind](log), sock=ours)
    in_thread(peer.sendall, bytes(2 * MIB))
    await log.until(2 * MIB)
    log.transport.pause_reading()
    return log, peer


@pytest.mark.parametrize("kind", KINDS)
def test_end_of_a_paused_stream(backend, kind):
    async def main():
        log, peer = await _paused_in_a_stream(backend, kind)
        await asyncio.to_thread(peer.sendall, bytes(100_000))
        peer.close()
        await asyncio.sleep(0.05)
        assert log.received <= 2 * MIB + 0 and log.events == []
        log.transport.resume_reading()
        await asyncio.wait_for(log.lost.wait(), 10)
        assert log.received == 2 * MIB + 100_000
        assert log.events == ["eof", "closed"]

    run(main(), backend)


@pytest.mark.parametrize("paused", [True, False])
@pytest.mark.parametrize("kind", KINDS)
def test_reset_of_a_stream(backend, kind, paused):
    async def main():
        log, peer = await _paused_in_a_stream(backend, kind)
        if not paused:
            log.transport.resume_reading()
            await asyncio.sleep(0.02)
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer.close()
        await asyncio.sleep(0.05)
        if paused:
            assert log.events == []
            log.transport.resume_reading()
        await asyncio.wait_for(log.lost.wait(), 10)
        assert log.events == ["ConnectionResetError"]

    run(main(), backend)


@pytest.mark.parametrize("kind", KINDS)
def test_half_closed_stream_does_not_spin(backend, kind):
    # The poll for input would report the peer's end every turn.
    async def main():
        loop = asyncio.get_running_loop()
        log, peer = await _paused_in_a_stream(backend, kind, keep_open=True)
        log.transport.resume_reading()
        peer.shutdown(socket.SHUT_WR)
        while "eof" not in log.events:
            await asyncio.sleep(0.005)
        turns = loop._core.turns
        await asyncio.sleep(0.2)
        assert loop._core.turns - turns < 20
        log.transport.write(b"still open")
        assert await asyncio.to_thread(peer.recv, 100) == b"still open"
        peer.close()
        log.transport.close()
        await asyncio.wait_for(log.lost.wait(), 10)

    run(main(), backend)


@pytest.mark.parametrize("how", ["close", "abort"])
@pytest.mark.parametrize("where", ["callback", "outside", "paused"])
def test_closing_in_a_stream_releases_the_socket(backend, how, where):
    async def main():
        loop = asyncio.get_running_loop()

        def on_data(log):
            if where == "callback" and log.received > MIB:
                getattr(log.transport, how)()

        log = Log(on_data=on_data)
        ours, peer = tcp_pair()
        await loop.create_connection(lambda: Buffered(log), sock=ours)

        def send():
            try:
                while True:
                    peer.sendall(bytes(MIB))
            except OSError:
                peer.close()

        sender = in_thread(send)
        await log.until(MIB)
        if where != "callback":
            if where == "paused":
                log.transport.pause_reading()
                await asyncio.sleep(0.02)
            getattr(log.transport, how)()
        await asyncio.wait_for(log.lost.wait(), 10)
        await asyncio.to_thread(sender.join, 10)
        assert not sender.is_alive()  # the peer was told
        await asyncio.sleep(0.01)
        assert loop._core.live_count() == 0

    run(main(), backend)


def test_interrupted_stream_goes_on(backend):
    # KeyboardInterrupt out of a callback ends the run; the next one reads on.
    interrupts = []

    def on_data(log):
        if len(interrupts) < 3 and log.received > (len(interrupts) + 1) * MIB:
            interrupts.append(log.received)
            raise KeyboardInterrupt

    loop = ringloop.new_event_loop(backend=backend)
    try:
        ours, peer = tcp_pair()
        log = Log(on_data=on_data)
        loop.run_until_complete(loop.create_connection(lambda: Buffered(log), sock=ours))
        data = random.randbytes(8 * MIB)
        in_thread(lambda: (peer.sendall(data), peer.close()))
        waiter = loop.create_task(log.lost.wait())
        for _ in range(3):
            with pytest.raises(KeyboardInterrupt):
                loop.run_until_complete(waiter)
        loop.run_until_complete(asyncio.wait_for(waiter, 20))
        assert log.digest.digest() == hashlib.sha256(data).digest()
    finally:
        loop.close()


def test_stream_moves_to_another_thread(backend):
    loop = ringloop.new_event_loop(backend=backend)
    try:
        ours, peer = tcp_pair()
        log = Log()
        loop.run_until_complete(loop.create_connection(lambda: Buffered(log), sock=ours))
        in_thread(peer.sendall, bytes(2 * MIB))
        loop.run_until_complete(log.until(2 * MIB))
        data = random.randbytes(2 * MIB)
        in_thread(lambda: (peer.sendall(data), peer.close()))
        errors = []

        def runner():
            try:
                loop.run_until_complete(asyncio.wait_for(log.lost.wait(), 20))
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        thread = in_thread(runner)
        thread.join(30)
        assert errors == [] and log.events == ["eof", "closed"]
        assert log.digest.digest() == hashlib.sha256(bytes(2 * MIB) + data).digest()
    finally:
        loop.close()


@pytest.mark.parametrize("kind", ["plain", "buffered"])
def test_start_tls_after_a_stream(backend, tls, kind):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        log = Log()
        ours, peer = tcp_pair()
        plain, secret = random.randbytes(2 * MIB), random.randbytes(2 * MIB)

        def client():
            peer.sendall(plain)
            assert peer.recv(2) == b"go"
            with client_ctx.wrap_socket(peer, server_hostname="localhost") as sock:
                sock.sendall(secret)
                assert sock.recv(4) == b"done"
                try:
                    sock.unwrap()
                except (OSError, ssl.SSLError):
                    pass

        protocol = KINDS[kind](log)
        transport, _ = await loop.create_connection(lambda: protocol, sock=ours)
        talking = loop.run_in_executor(None, client)
        await log.until(2 * MIB)
        transport.write(b"go")
        log.transport = await loop.start_tls(transport, protocol, server_ctx, server_side=True)
        await log.until(4 * MIB)
        assert log.digest.digest() == hashlib.sha256(plain + secret).digest()
        log.transport.write(b"done")
        log.transport.close()
        await talking

    run(main(), backend)


@pytest.mark.parametrize("turns", [1, 2, 3])
def test_a_slow_reader_does_not_pile_up_input(backend, turns):
    """The protocol pauses for every piece and resumes a few turns later, as
    servers do with a request body, and the peer keeps the socket full. What
    was sent and not yet delivered stays in the kernel: under io_uring each
    pause and resume could take in more than it gave out, without limit."""
    piece = b"x" * 16000
    cycles = 300

    async def main():
        loop = asyncio.get_running_loop()
        done = loop.create_future()
        ours, peer = socket.socketpair()
        ours.setblocking(False)
        peer.setblocking(False)
        sent = 0

        def fill():
            nonlocal sent
            try:
                while True:
                    # A read ends at a piece that carries a descriptor, so no
                    # receive buffer is full and the stream is never "bulk".
                    sent += socket.send_fds(peer, [piece], [peer.fileno()])
            except BlockingIOError:
                pass

        class Slow(asyncio.Protocol):
            received = cycles_done = 0

            def connection_made(self, transport):
                self.transport = transport
                fill()

            def data_received(self, data):
                self.received += len(data)
                self.cycles_done += 1
                if self.cycles_done == cycles:
                    done.set_result(sent - self.received)
                self.transport.pause_reading()
                self.later(turns)

            def later(self, n):
                if done.done():
                    return
                fill()
                if n:
                    loop.call_soon(self.later, n - 1)
                else:
                    self.transport.resume_reading()

        transport, protocol = await loop.connect_accepted_socket(Slow, ours)
        waiting = await asyncio.wait_for(done, 30)
        transport.abort()
        peer.close()
        return waiting

    assert run(main(), backend) < 2 * MIB
