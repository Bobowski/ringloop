"""What a release audit found: workers that share a listening socket, fork,
calls from other threads, protocol hand-over, half-closed connections."""

import asyncio
import gc
import os
import socket
import ssl
import struct
import subprocess
import sys
import textwrap
import threading

import pytest

import ringloop

from .test_loop import HOST, Recorder, backend, run, serve, tls  # noqa: F401  (fixtures)


def script(code, *args, env=None, timeout=60):
    proc = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code), *args], capture_output=True, text=True, timeout=timeout,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path), **(env or {})})
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return proc.stdout


# -- several workers, one listening socket -----------------------------------------

def test_workers_that_share_a_listening_socket_share_the_connections(backend):
    # `uvicorn --workers N` and its like: every worker accepts on the socket
    # the parent bound. A busy worker must leave the connections to the idle
    # ones. Each request blocks its worker for 10 ms, so the split shows what
    # the loop's accept does. With requests that only wait, every worker is
    # idle, and under epoll the worker that the scheduler runs first takes
    # the whole queue: on a loaded machine one worker then got 2 of 90.
    out = script("""
        import asyncio, os, socket, sys, threading, time, collections
        import ringloop
        sock = socket.socket(); sock.bind(("127.0.0.1", 0)); sock.listen(128)
        port = sock.getsockname()[1]
        ready_r, ready_w = os.pipe()
        class Pid(asyncio.Protocol):
            def connection_made(self, transport):
                time.sleep(0.01)  # a request that keeps the worker busy
                transport.write(str(os.getpid()).encode()); transport.close()
        async def serve():
            await asyncio.get_running_loop().create_server(Pid, sock=sock)
            await asyncio.sleep(0)  # one turn: the accept is in the kernel
            os.write(ready_w, b"!")
            await asyncio.sleep(3600)
        workers = []
        for _ in range(3):
            pid = os.fork()
            if pid == 0:
                ringloop.run(serve(), backend=sys.argv[1]); os._exit(0)
            workers.append(pid)
        ready = b""
        while len(ready) < 3:
            ready += os.read(ready_r, 3)
        answers = []
        def client():
            for _ in range(10):
                with socket.create_connection(("127.0.0.1", port), 10) as c:
                    answers.append(c.recv(100))
        threads = [threading.Thread(target=client) for _ in range(9)]
        for t in threads: t.start()
        for t in threads: t.join()
        for pid in workers: os.kill(pid, 9); os.waitpid(pid, 0)
        print(sorted(collections.Counter(answers).values()))
    """, backend)
    shares = eval(out)
    # With the defect (a multishot accept) one worker served all 90. Without
    # it the split is about 30 each; with four times more busy processes than
    # CPUs the scheduler made it 6, 31 and 53.
    assert len(shares) == 3 and sum(shares) == 90 and max(shares) <= 75, shares


# -- fork ----------------------------------------------------------------------------

def test_a_forked_child_cannot_disturb_the_parents_loop(backend):
    # multiprocessing with the fork start method, os.fork() in a handler: the
    # child has copies of everything. What it does with them stays its own.
    script("""
        import asyncio, os, socket, sys
        import ringloop
        async def main():
            loop = asyncio.get_running_loop()
            class Echo(asyncio.Protocol):
                def connection_made(self, t): self.t = t
                def data_received(self, d): self.t.write(d)
            server = await loop.create_server(Echo, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            r1, w1 = await asyncio.open_connection("127.0.0.1", port)
            r2, w2 = await asyncio.open_connection("127.0.0.1", port)
            w1.write(b"a"); assert await r1.readexactly(1) == b"a"
            pid = os.fork()
            if pid == 0:
                ok = loop.is_closed()
                try:
                    w2.transport.abort(); w1.close(); server.close()     # all copies: no effect on the parent
                    for t in list(server._clients): t.abort()
                except Exception as exc:
                    print("child:", repr(exc)); ok = False
                try:
                    loop.call_soon_threadsafe(print)
                    ok = False
                except RuntimeError:
                    pass
                os._exit(0 if ok else 1)
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0, "the child failed"
            for i in range(20):                                           # both connections still work here
                w1.write(b"x"); w2.write(b"y")
                assert await asyncio.wait_for(r1.readexactly(1), 5) == b"x"
                assert await asyncio.wait_for(r2.readexactly(1), 5) == b"y"
            r3, w3 = await asyncio.open_connection("127.0.0.1", port)     # and the server still accepts
            w3.write(b"z"); assert await asyncio.wait_for(r3.readexactly(1), 5) == b"z"
            for w in (w1, w2, w3):
                w.close(); await w.wait_closed()
            server.close(); await server.wait_closed()
        ringloop.run(main(), backend=sys.argv[1])
        print("ok")
    """, backend)


# -- other threads -----------------------------------------------------------------

def test_close_from_another_thread_closes(backend):
    # The garbage collector runs finalizers on whichever thread triggers it;
    # StreamWriter.__del__ closes its transport.
    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder)
        reader, writer = await asyncio.open_connection(HOST, port)
        while not server._clients:
            await asyncio.sleep(0.01)
        (peer,) = [t.get_protocol() for t in server._clients]
        cycle = {"writer": writer, "reader": reader}
        cycle["self"] = cycle
        del reader, writer, cycle
        await loop.run_in_executor(None, gc.collect)
        assert await asyncio.wait_for(peer.lost, 5) is None

        # And said outright, for both kinds of transport call.
        transport, proto = await loop.create_connection(Recorder, HOST, port)
        thread = threading.Thread(target=transport.abort)
        thread.start()
        await asyncio.wait_for(proto.lost, 5)
        thread.join()
        server.close()
        await server.wait_closed()

    gc.collect()
    gc.disable()
    try:
        run(main(), backend)
    finally:
        gc.enable()


def test_backend_is_answered_from_another_thread_before_the_first_socket(backend):
    async def main():
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, lambda: loop.backend)

    assert run(main(), backend) == backend


# -- protocol hand-over --------------------------------------------------------------

class Small(asyncio.BufferedProtocol):
    """Takes 100 bytes, then hands the connection to a Recorder."""

    def __init__(self):
        self.buf = bytearray(100)
        self.got = bytearray()
        self.next = Recorder()

    def connection_made(self, transport):
        self.transport = transport

    def get_buffer(self, sizehint):
        return self.buf

    def buffer_updated(self, nbytes):
        self.got += self.buf[:nbytes]
        self.next.transport = self.transport
        self.transport.set_protocol(self.next)


@pytest.mark.parametrize("secure", [False, True])
def test_set_protocol_inside_buffer_updated_gives_the_rest_to_the_new_protocol(backend, tls, secure):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        protos = []
        server = await loop.create_server(lambda: protos.append(Small()) or protos[-1], HOST, 0,
                                          ssl=server_ctx if secure else None)
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection(
            HOST, port, ssl=client_ctx if secure else None, server_hostname="localhost" if secure else None)
        payload = os.urandom(1000)
        writer.write(payload)
        await writer.drain()
        while not protos or len(protos[0].got) + len(protos[0].next.data) < 1000:
            await asyncio.sleep(0.01)
        assert bytes(protos[0].got) == payload[:100]
        assert bytes(protos[0].next.data) == payload[100:]
        writer.close()
        server.close()
        await server.wait_closed()

    run(main(), backend)


class RawTransport:
    """What an SSLTransport writes to, without a socket."""

    def __init__(self, bio):
        self.write, self.closed = bio.write, False

    def get_write_buffer_limits(self):
        return 16384, 65536

    def get_write_buffer_size(self):
        return 0

    def close(self):
        self.closed = True

    abort = close

    def pause_reading(self):
        pass

    resume_reading = pause_reading


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
@pytest.mark.parametrize("then", ["on", "plain", "pause", "close", "raise", "end"])
def test_tls_protocols_that_take_turns_for_every_message(tls, then):
    from ringloop.tls import SSLTransport
    # A header protocol, a body protocol, a header protocol ...: how many
    # messages one read holds is up to the peer.
    server_ctx, client_ctx = tls
    total, turn = 60_000, 30_000
    payload = os.urandom(total)
    got, rest = bytearray(), []

    class Part(asyncio.BufferedProtocol):
        def __init__(self, transport=None):
            self.transport, self.buf = transport, bytearray(1)

        def connection_made(self, transport):
            self.transport = transport

        def get_buffer(self, sizehint):
            if then == "raise" and len(got) == turn:
                raise ZeroDivisionError
            return self.buf

        def buffer_updated(self, nbytes):
            got.extend(self.buf[:nbytes])
            last = len(got) == turn
            self.transport.set_protocol(Plain() if then == "plain" and last else Part(self.transport))
            if last and then == "pause":
                self.transport.pause_reading()
            elif last and then == "close":
                self.transport.close()

    class Plain(asyncio.Protocol):
        def data_received(self, data):
            rest.append(data)

    async def main():
        errors = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _, context: errors.append(context.get("exception")))
        to_client, to_server = ssl.MemoryBIO(), ssl.MemoryBIO()
        client = client_ctx.wrap_bio(to_client, to_server, server_hostname="localhost")
        raw = RawTransport(to_client)
        server = SSLTransport(loop, Part(), server_ctx, server_side=True)
        server.connection_made(raw)
        for _ in range(3):
            try:
                client.do_handshake()
            except ssl.SSLWantReadError:
                pass
            server.data_received(to_server.read())
        client.write(payload)
        if then == "end":
            with pytest.raises(ssl.SSLWantReadError):
                client.unwrap()
        server.data_received(to_server.read())
        if then == "pause":
            assert len(got) == turn and not errors
            server.resume_reading()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        assert bytes(got) + b"".join(rest) == payload[:turn if then in ("close", "raise") else total]
        assert len(got) == (total if then in ("on", "pause", "end") else turn)
        assert [type(exc) for exc in errors] == ([ZeroDivisionError] if then == "raise" else [])
        assert server.is_closing() == (then in ("close", "raise", "end"))
        server.abort()

    asyncio.run(main(), loop_factory=ringloop.new_event_loop)


# -- the ends of connections ---------------------------------------------------------

async def _pair(loop, factory):
    with socket.socket() as listener:
        listener.bind((HOST, 0))
        listener.listen()
        peer = socket.socket()
        peer.connect(listener.getsockname())
        ours, _ = listener.accept()
    transport, proto = await loop.connect_accepted_socket(factory, ours)
    await asyncio.sleep(0.02)
    return transport, proto, peer


@pytest.mark.parametrize("ending", ["close", "reset"])
def test_a_half_closed_connection_is_released_when_the_other_half_ends(backend, ending):
    # eof_received() returned true and the protocol never closes: once both
    # directions are finished (or the peer resets) nothing could ever use
    # the connection again, and nothing else would notice.
    async def main():
        loop = asyncio.get_running_loop()

        def keeper():
            proto = Recorder()
            proto.keep_open = True
            return proto

        transport, proto, peer = await _pair(loop, keeper)
        peer.shutdown(socket.SHUT_WR)
        await asyncio.wait_for(proto.eof, 5)
        transport.write(b"the answer")
        await asyncio.sleep(0.05)
        assert peer.recv(100) == b"the answer"
        assert not proto.lost.done()  # still usable for writing
        if ending == "close":
            transport.write_eof()
        else:
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            peer.close()
        await asyncio.wait_for(proto.lost, 5)
        peer.close()
        await asyncio.sleep(0.05)
        assert loop._core.live_count() == 0

    run(main(), backend)


def test_a_kept_half_closed_connection_lets_the_loop_sleep(backend):
    # A poll on io_uring always reports POLLRDHUP, and a half-closed socket
    # keeps it set: watching such a connection for the end of its other half
    # with a poll completed it at once, every turn, and the idle loop spun.
    async def main():
        loop = asyncio.get_running_loop()

        def keeper():
            proto = Recorder()
            proto.keep_open = True
            return proto

        transport, proto, peer = await _pair(loop, keeper)
        peer.shutdown(socket.SHUT_WR)
        await asyncio.wait_for(proto.eof, 5)
        await asyncio.sleep(0.05)
        before = loop._core.turns
        await asyncio.sleep(0.3)
        turns = loop._core.turns - before
        # Still usable for writing, and still closed when the other half ends.
        transport.write(b"late answer")
        await asyncio.sleep(0.05)
        assert peer.recv(100) == b"late answer"
        transport.write_eof()
        await asyncio.wait_for(proto.lost, 5)
        peer.close()
        assert turns < 50, f"{turns} turns in 0.3 s of idling"

    run(main(), backend)


def test_a_stream_server_waiting_after_the_clients_eof_lets_the_loop_sleep(backend):
    # asyncio's StreamReaderProtocol keeps every plain connection half-open
    # (eof_received() returns true): a handler that reads to the end and
    # then takes its time to answer is the common case of the spin above.
    async def main():
        loop = asyncio.get_running_loop()
        idle = loop.create_future()

        async def handle(reader, writer):
            data = await reader.read()
            before = loop._core.turns
            await asyncio.sleep(0.3)
            idle.set_result(loop._core.turns - before)
            writer.write(data[::-1])
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handle, HOST, 0)
        reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname()[:2])
        writer.write(b"request")
        writer.write_eof()
        assert await asyncio.wait_for(reader.read(), 5) == b"tseuqer"
        writer.close()
        server.close()
        await server.wait_closed()
        turns = await idle
        assert turns < 50, f"{turns} turns in 0.3 s of idling"

    run(main(), backend)


def _keeper():
    proto = Recorder()
    proto.keep_open = True
    return proto


def test_a_paused_half_closed_connection_still_notices_a_reset(backend):
    # After a kept end of input the connection reads nothing, but a reset or
    # hang-up of the other half must still end it, paused or not; a
    # pause/resume/pause in one turn dropped the watch, and the reset was
    # noticed only at the next resume_reading().
    async def main():
        loop = asyncio.get_running_loop()
        transport, proto, peer = await _pair(loop, _keeper)
        peer.shutdown(socket.SHUT_WR)
        await asyncio.wait_for(proto.eof, 5)
        transport.pause_reading()
        transport.resume_reading()
        transport.pause_reading()
        await asyncio.sleep(0.05)
        before = loop._core.turns
        await asyncio.sleep(0.3)
        turns = loop._core.turns - before
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer.close()
        exc = await asyncio.wait_for(proto.lost, 2)
        # The kernel reports a reset of a half-closed TCP socket (CLOSE_WAIT)
        # as EPIPE, not ECONNRESET (tcp_reset() in net/ipv4/tcp_input.c).
        assert isinstance(exc, (ConnectionResetError, BrokenPipeError)), exc
        assert turns <= 2, f"{turns} turns in 0.3 s of idling"
        assert not transport.is_reading()

    run(main(), backend)


def test_resumes_after_a_kept_eof_report_it_again_as_asyncio_does(backend):
    # asyncio reads the socket again once a resumed transport has stayed
    # resumed for a loop iteration, and the socket reports the end again: a
    # pause/resume pair in one turn reports nothing, a resume that stays
    # reports eof_received() once more. 1,000 toggles with a sleep(0)
    # between them: asyncio 3.14 reports the end twice in all.
    async def main():
        loop = asyncio.get_running_loop()
        transport, proto, peer = await _pair(loop, _keeper)
        peer.shutdown(socket.SHUT_WR)
        await asyncio.wait_for(proto.eof, 5)
        for _ in range(1000):
            transport.pause_reading()
            transport.resume_reading()
            await asyncio.sleep(0)
        for _ in range(5):
            await asyncio.sleep(0.01)
        assert proto.events.count("eof") == 2, proto.events
        transport.close()
        await asyncio.wait_for(proto.lost, 5)
        peer.close()

    run(main(), backend)


def test_start_tls_on_a_kept_half_closed_connection_fails_at_once(backend, tls):
    # The peer has ended its input, so it can never answer a handshake.
    # asyncio's resumed transport reads the socket again, meets the end,
    # and the handshake fails at once; ringloop waited for the handshake
    # timeout (60 s by default), and the protocol never heard
    # connection_lost().
    _, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()

        def keeper():
            proto = Recorder()
            proto.keep_open = True
            return proto

        transport, proto, peer = await _pair(loop, keeper)
        peer.shutdown(socket.SHUT_WR)
        await asyncio.wait_for(proto.eof, 5)
        with pytest.raises((ConnectionError, ssl.SSLError)):
            await asyncio.wait_for(
                loop.start_tls(transport, proto, client_ctx, server_hostname="localhost"), 5)
        await asyncio.wait_for(proto.lost, 5)
        await asyncio.sleep(0.05)
        peer.close()
        assert len([e for e in proto.events if isinstance(e, tuple) and e[0] == "lost"]) == 1
        assert loop._core.live_count() == 0

    run(main(), backend)


class _HandshakePeer(asyncio.Protocol):
    """The other end of a start_tls(): answers the ClientHello in `mode`."""

    def __init__(self, mode):
        self.mode = mode

    def connection_made(self, transport):
        self.transport = transport

    def data_received(self, data):
        if self.mode == "garbage":
            self.transport.write(b"\x00garbage, not TLS\r\n" * 20)
        elif self.mode == "rst":
            sock = self.transport.get_extra_info("socket")
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            self.transport.abort()
        elif self.mode == "fin":
            self.transport.close()
        # otherwise silent: the handshake times out, or the client gives up


class _App(asyncio.Protocol):
    def __init__(self):
        self.made = 0
        self.lost = []
        self.data = b""

    def connection_made(self, transport):
        self.made += 1

    def data_received(self, data):
        self.data += data

    def connection_lost(self, exc):
        self.lost.append(exc)


# What the protocol handed to start_tls() hears, exactly once: the reason
# the handshake failed (as asyncio passes it), None for a close by the
# application or a cancelled start_tls().
@pytest.mark.parametrize("mode, lost", [
    ("garbage", "raised"),               # ssl.SSLError
    ("badcert", "raised"),               # ssl.SSLCertVerificationError
    ("fin", ConnectionResetError),
    ("rst", ConnectionResetError),
    ("timeout", "raised"),               # asyncio reports nothing here; ringloop the real error
    ("cancel", None),
    ("app_close", None),
    ("app_abort", None),
    ("ok_close", None),
])
def test_start_tls_reports_the_handshake_outcome_to_connection_lost(backend, tls, mode, lost):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: None)
        if mode in ("ok_close", "badcert"):
            async def handle(reader, writer):
                await reader.readexactly(5)
                writer.write(b"go")
                try:
                    await writer.start_tls(server_ctx)
                    await reader.read()
                except Exception:
                    pass
                writer.close()

            server = await asyncio.start_server(handle, HOST, 0)
        else:
            server = await loop.create_server(lambda: _HandshakePeer(mode), HOST, 0)
        transport, app = await loop.create_connection(_App, *server.sockets[0].getsockname()[:2])
        if mode in ("ok_close", "badcert"):
            transport.write(b"hello")
            while app.data != b"go":
                await asyncio.sleep(0.01)
        ctx = ssl.create_default_context() if mode == "badcert" else client_ctx  # the default CAs refuse ours
        task = asyncio.ensure_future(loop.start_tls(
            transport, app, ctx, server_hostname="localhost",
            ssl_handshake_timeout=0.3 if mode == "timeout" else 5))
        if mode in ("cancel", "app_close", "app_abort"):
            await asyncio.sleep(0.05)
            {"cancel": task.cancel, "app_close": transport.close, "app_abort": transport.abort}[mode]()
        raised = None
        try:
            tls_transport = await asyncio.wait_for(task, 5)
        except (asyncio.CancelledError, ConnectionError, ssl.SSLError) as exc:
            raised = exc
        else:
            assert mode == "ok_close"
            tls_transport.close()
        for _ in range(50):
            if app.lost:
                break
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        server.close()
        assert app.made == 1 and len(app.lost) == 1, (raised, app.lost)
        if lost == "raised":
            assert app.lost[0] is raised, (raised, app.lost)
        elif lost is None:
            assert app.lost[0] is None, app.lost
        else:
            assert type(app.lost[0]) is lost, app.lost
        if mode == "badcert":
            assert isinstance(raised, ssl.SSLCertVerificationError)
        elif mode == "garbage":
            assert isinstance(raised, ssl.SSLError)
        elif mode in ("app_close", "app_abort"):
            # The application closed the connection under the handshake: the
            # handshake cannot finish (asyncio returns a closed transport).
            assert isinstance(raised, ConnectionResetError)

    run(main(), backend)


def test_a_failed_tls_connection_tells_its_protocol_nothing(backend, tls):
    # create_connection(ssl=) and create_server(ssl=) make the protocol only
    # after the handshake: a failure must reach neither connection_made()
    # nor connection_lost().
    server_ctx, _ = tls

    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: None)
        apps = []

        def factory():
            apps.append(_App())
            return apps[-1]

        async def handle(reader, writer):
            try:
                await reader.read()
            except Exception:
                pass
            writer.close()

        server = await asyncio.start_server(handle, HOST, 0, ssl=server_ctx)
        with pytest.raises(ssl.SSLCertVerificationError):
            await loop.create_connection(factory, *server.sockets[0].getsockname()[:2],
                                         ssl=ssl.create_default_context(), server_hostname="localhost")
        server.close()
        server = await loop.create_server(factory, HOST, 0, ssl=server_ctx, ssl_handshake_timeout=1)
        with socket.create_connection(server.sockets[0].getsockname()[:2]) as raw:
            raw.sendall(b"\x00garbage, not TLS\r\n" * 20)
            await asyncio.sleep(0.3)
        await asyncio.sleep(0.1)
        server.close()
        assert [(app.made, app.lost) for app in apps] == [(0, []), (0, [])]

    run(main(), backend)


def test_input_before_a_reset_is_delivered_after_a_pause(backend):
    async def main():
        loop = asyncio.get_running_loop()
        transport, proto, peer = await _pair(loop, Recorder)
        transport.pause_reading()
        peer.send(b"x" * 1000)
        peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer.close()
        await asyncio.sleep(0.1)
        assert not proto.lost.done()
        transport.resume_reading()
        exc = await asyncio.wait_for(proto.lost, 5)
        assert bytes(proto.data) == b"x" * 1000 and isinstance(exc, ConnectionResetError)

    run(main(), backend)


def test_the_address_is_free_as_soon_as_the_loop_is_closed(backend):
    # asyncio.run() that returns with a server still open, then the next run
    # binds the same port: test suites and restart loops do this.
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        port = probe.getsockname()[1]

    async def main():
        loop = asyncio.get_running_loop()
        await loop.create_server(Recorder, HOST, port)
        _, writer = await asyncio.open_connection(HOST, port)  # and a connection in flight
        writer.write(b"x")

    for _ in range(10):
        run(main(), backend)


def test_accepted_connections_have_nodelay_and_a_socket_object(backend):
    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder)
        reader, writer = await asyncio.open_connection(HOST, port)
        while not server._clients:
            await asyncio.sleep(0.01)
        (transport,) = server._clients
        sock = transport.get_extra_info("socket")
        assert sock.family == socket.AF_INET and sock.type == socket.SOCK_STREAM
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
        client = writer.get_extra_info("socket")
        assert client.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY)
        assert transport.get_extra_info("peername") == writer.get_extra_info("sockname")
        writer.close()
        server.close()
        await server.wait_closed()

        udp, _ = await loop.create_datagram_endpoint(asyncio.DatagramProtocol, local_addr=(HOST, 0))
        assert isinstance(udp.get_extra_info("socket"), asyncio.trsock.TransportSocket)
        udp.close()

    run(main(), backend)


def test_out_of_descriptors_backs_off_and_recovers(backend):
    script("""
        import asyncio, resource, socket, sys, os
        import ringloop
        async def main():
            loop = asyncio.get_running_loop()
            errors = []
            loop.set_exception_handler(lambda loop, context: errors.append(context["message"]))
            class Hello(asyncio.Protocol):
                def connection_made(self, t): t.write(b"hi")
            server = await loop.create_server(Hello, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            def connect():
                s = socket.socket(); s.setblocking(False)
                try: s.connect(("127.0.0.1", port))
                except BlockingIOError: pass
                return s
            warm = connect(); await asyncio.sleep(0.2)                 # everything the loop needs is open
            clients = [connect() for _ in range(40)]                   # ours, before the limit drops
            await asyncio.sleep(0.3)
            used = len(os.listdir("/proc/self/fd"))
            more = [connect() for _ in range(30)]
            resource.setrlimit(resource.RLIMIT_NOFILE, (used + 30 + 5, resource.getrlimit(resource.RLIMIT_NOFILE)[1]))
            late = []
            try:
                late = [connect() for _ in range(4)]                   # uses up what is left; the server cannot accept all
            except OSError:
                pass
            for _ in range(50):
                await asyncio.sleep(0.05)
                if errors: break
            assert any("out of system resource" in e for e in errors), errors
            for s in clients + more + late: s.close()                  # room again
            await asyncio.sleep(1.5)                                   # the one-second back-off
            reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 5)
            assert await asyncio.wait_for(reader.readexactly(2), 5) == b"hi"
            writer.close(); warm.close(); server.close()
        ringloop.run(main(), backend=sys.argv[1])
        print("ok")
    """, backend)


# -- the package -------------------------------------------------------------------

@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_install_and_debug_environment():
    out = script("""
        import asyncio, ringloop
        ringloop.install()
        async def main():
            return type(asyncio.get_running_loop())
        assert asyncio.run(main()) is ringloop.Loop
        loop = asyncio.new_event_loop()
        assert type(loop) is ringloop.Loop
        print(loop.get_debug())
        loop.close()
    """, env={"PYTHONASYNCIODEBUG": "1", "PYTHONWARNINGS": "error::DeprecationWarning"})
    assert out.strip() == "True"
    loop = ringloop.new_event_loop()
    assert loop.get_debug() is bool(sys.flags.dev_mode or os.environ.get("PYTHONASYNCIODEBUG"))
    loop.close()


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_python_m_ringloop_says_what_this_system_gets():
    proc = subprocess.run([sys.executable, "-m", "ringloop"], capture_output=True, text=True, timeout=60,
                          env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)})
    assert proc.returncode == 0, proc.stderr
    assert ringloop.__version__ in proc.stdout and "a new loop uses: " in proc.stdout
    if os.environ.get("RINGLOOP_BACKEND") == "epoll":
        assert "io_uring: skipped (RINGLOOP_BACKEND=epoll)" in proc.stdout
    else:
        assert ("io_uring: available" in proc.stdout) or ("failed with" in proc.stdout)
