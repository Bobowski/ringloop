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
            th = in_thread(peer.sendall, piece)
            sent += size
            digest.update(piece)
            await log.until(sent)
            th.join(10)
        assert log.received == sent and log.digest.digest() == digest.digest()
        peer.close()
        await asyncio.wait_for(log.lost.wait(), 10)
        assert log.events == ["eof", "closed"]

    run(main(), backend)


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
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
    th = in_thread(peer.sendall, bytes(2 * MIB))
    await log.until(2 * MIB)
    th.join(10)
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


@pytest.mark.parametrize("twice", [False, True], ids=["pause", "pause-resume-pause"])
@pytest.mark.parametrize("turns", [1, 2, 3])
def test_a_slow_reader_does_not_pile_up_input(backend, turns, twice):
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
                if twice:
                    self.transport.resume_reading()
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


class Answering:
    """Answers a request of `size` bytes from a task, as servers do, and
    writes down what happened in which order."""

    def __init__(self, size, do=None):
        self.missing = size
        self.do = do
        self.events = []
        self.lost = asyncio.get_running_loop().create_future()

    def connection_made(self, transport):
        self.transport = transport

    def took(self, n):
        self.missing -= n
        if self.missing == 0:
            self.events.append("request")
            if self.do == "pause":
                self.transport.pause_reading()
            elif self.do == "pause and resume":
                self.transport.pause_reading()
                self.transport.resume_reading()
            self.task = asyncio.ensure_future(self.answer())

    async def answer(self):
        self.events.append("answer")
        self.transport.write(b"answer")
        if self.do == "pause":
            await asyncio.sleep(0.01)
            self.transport.resume_reading()

    def eof_received(self):
        self.events.append("eof")

    def connection_lost(self, exc):
        self.lost.set_result(exc)


class AnsweringPlain(Answering, asyncio.Protocol):
    def data_received(self, data):
        self.took(len(data))


class AnsweringBuffered(Answering, asyncio.BufferedProtocol):
    buffer = memoryview(bytearray(16384))

    def get_buffer(self, sizehint):
        return self.buffer

    def buffer_updated(self, nbytes):
        self.took(nbytes)


# 16384: the last read fills the protocol's buffer, 1 MiB: read in bulk mode.
@pytest.mark.parametrize("size", [7, 16384, MIB])
@pytest.mark.parametrize("kind", [AnsweringPlain, AnsweringBuffered])
@pytest.mark.parametrize("do", [None, "pause", "pause and resume"])
def test_the_end_does_not_overtake_the_answer(backend, kind, size, do):
    """A client that sends its request and shuts down its side at once still
    gets the answer: eof_received(), which closes the connection, comes after
    the first step of the task that the request started, as under asyncio."""

    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()

        def client():
            peer.sendall(b"r" * size)
            peer.shutdown(socket.SHUT_WR)
            answer = b""
            while data := peer.recv(100):
                answer += data
            return answer

        talking = loop.run_in_executor(None, client)
        time.sleep(0.02)  # a short request and its end are there before the first read
        _, protocol = await loop.connect_accepted_socket(lambda: kind(size, do), ours)
        assert await talking == b"answer"
        assert await protocol.lost is None
        assert protocol.events == ["request", "answer", "eof"]
        peer.close()

    run(main(), backend)


def test_the_end_does_not_overtake_the_answer_tls(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = tcp_pair()
        incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
        client = client_ctx.wrap_bio(incoming, outgoing, server_hostname="localhost")

        def handshake():
            while True:
                try:
                    client.do_handshake()
                    peer.sendall(outgoing.read())
                    return
                except ssl.SSLWantReadError:
                    peer.sendall(outgoing.read())
                    incoming.write(peer.recv(65536))

        shaking = loop.run_in_executor(None, handshake)
        _, protocol = await loop.connect_accepted_socket(
            lambda: AnsweringPlain(7), ours, ssl=server_ctx)
        await shaking
        client.write(b"request")
        peer.sendall(outgoing.read())
        peer.shutdown(socket.SHUT_WR)
        assert await protocol.lost is None
        assert protocol.events == ["request", "answer", "eof"]
        while data := peer.recv(65536):
            incoming.write(data)
        assert client.read(100) == b"answer"
        peer.close()

    run(main(), backend)


def test_the_end_is_kept_when_the_loop_stops_first(backend):
    """stop() from data_received(): the end is reported all the same, in this
    run or the next."""
    loop = ringloop.new_event_loop(backend="auto" if backend == "uring" else backend)
    try:
        events = []

        class Stops(asyncio.Protocol):
            def data_received(self, data):
                events.append("data")
                loop.stop()

            def eof_received(self):
                events.append("eof")

            def connection_lost(self, exc):
                events.append("lost")
                loop.stop()

        ours, peer = tcp_pair()
        peer.sendall(b"request")
        peer.shutdown(socket.SHUT_WR)
        loop.run_until_complete(loop.connect_accepted_socket(Stops, ours))
        loop.call_later(5, loop.stop)
        while "lost" not in events and len(events) < 4:
            loop.run_forever()
        assert events == ["data", "eof", "lost"]
        peer.close()
    finally:
        loop.close()
