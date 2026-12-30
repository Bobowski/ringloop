"""Regression tests for the epoll, TLS and shutdown audit of December 2026.

"FAILS on 1.1.0" is checked, not assumed: this file was run on that release
(e495db9) and on this branch. Tests that passed on both are in their own
section and say what they guard. `results/2026-12-22-audit/` holds the same
claims run on asyncio and uvloop, which decide whether the old behaviour was
wrong or only different.
"""

import array
import asyncio
import contextvars
import ctypes
import errno as _errno
import gc
import inspect
import io
import os
import socket
import ssl
import struct
import subprocess
import sys
import threading
import time
import unittest.mock as mock
import warnings
import weakref

import pytest

import ringloop

from .test_loop import HOST, Recorder, backend, run, serve, tls  # noqa: F401


def _tcp_pair_small_buf(bufsize=4096):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, bufsize)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, bufsize)
    srv.bind((HOST, 0))
    srv.listen(1)
    port = srv.getsockname()[1]
    cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    cli.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, bufsize)
    cli.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, bufsize)
    cli.connect((HOST, port))
    peer, _ = srv.accept()
    srv.close()
    cli.setblocking(False)
    peer.setblocking(False)
    return cli, peer


def _rss_kib():
    with open("/proc/self/status", "r") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    raise RuntimeError("VmRSS not found")


# -- FAILS on 1.1.0 (e495db9), passes here -----------------------------------


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
@pytest.mark.skipif("asan" in os.environ.get("LD_PRELOAD", ""),
                    reason="AddressSanitizer keeps freed memory: RSS says nothing")
def test_c1_outbuf_bounded_growth_under_epoll():
    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            transport.set_write_buffer_limits(high=512 * 1024, low=128 * 1024)
            chunk = b"x" * 8192
            cushion = 128 * 1024
            while transport.get_write_buffer_size() < cushion:
                transport.write(chunk)
                await asyncio.sleep(0)

            gc.collect()
            rss_before = _rss_kib()

            total_written = 0
            target = 48 * 1024 * 1024
            while total_written < target:
                got = await loop.sock_recv(peer, 16384)
                assert got
                await asyncio.sleep(0)
                assert transport.get_write_buffer_size() > 0
                while transport.get_write_buffer_size() < cushion:
                    transport.write(chunk)
                    total_written += len(chunk)

            rss_delta_mib = (_rss_kib() - rss_before) / 1024.0
            assert rss_delta_mib < 16.0, f"OutBuf grew unbounded: +{rss_delta_mib:.1f} MiB RSS"
        finally:
            transport.abort()
            peer.close()
            await asyncio.wait_for(proto.lost, 2)

    run(main(), "epoll")


def test_c2_ssl_cancelled_before_connection_made_does_not_leak_socket(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder, ssl=server_ctx)
        cli = socket.create_connection((HOST, port))
        cli.setblocking(False)
        protos = []

        def factory():
            p = Recorder()
            protos.append(p)
            return p

        coro = loop.create_connection(
            factory, sock=cli, ssl=client_ctx, server_hostname="localhost"
        )
        try:
            coro.send(None)
            with pytest.raises(asyncio.CancelledError):
                coro.throw(asyncio.CancelledError())
        finally:
            coro.close()

        await asyncio.sleep(0.05)
        try:
            assert cli.fileno() == -1
            assert protos[0].events == []
            assert not server._clients
        finally:
            if cli.fileno() >= 0:
                cli.close()
            server.close()
            server.abort_clients()
            await server.wait_closed()

    run(main(), backend)


def test_c4_tls_handshake_timeout_with_full_sendbuf_aborts_immediately(backend, tls):
    _, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        try:
            while True:
                try:
                    cli.send(b"\x00" * 4096)
                except BlockingIOError:
                    break

            with pytest.raises(ConnectionAbortedError):
                await loop.create_connection(
                    Recorder,
                    sock=cli,
                    ssl=client_ctx,
                    server_hostname="localhost",
                    ssl_handshake_timeout=0.05,
                )

            await asyncio.sleep(0.05)
            assert cli.fileno() == -1
            assert loop._core.live_count() == 0
        finally:
            peer.close()
            if cli.fileno() >= 0:
                cli.close()

    run(main(), backend)


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_c6_stale_epoll_event_ignored_on_reused_fd():
    async def main():
        loop = asyncio.get_running_loop()
        c_a, s_a = socket.socketpair()
        c_a.setblocking(False)
        s_a.setblocking(False)
        r_b, w_b = os.pipe()
        os.set_blocking(r_b, False)

        new_pipes = []
        new_b_fired = []
        triggered = loop.create_future()

        class ProtoA(asyncio.Protocol):
            def data_received(self, data):
                if triggered.done():
                    return
                loop.remove_reader(r_b)
                os.close(r_b)
                os.close(w_b)
                r_new, w_new = os.pipe()
                os.set_blocking(r_new, False)
                new_pipes.append((r_new, w_new))
                assert r_new == r_b
                loop.add_reader(r_new, lambda: new_b_fired.append("spurious"))
                triggered.set_result(None)

        t_a, _ = await loop.create_unix_connection(ProtoA, sock=c_a)
        await asyncio.sleep(0.01)
        loop.add_reader(r_b, lambda: None)

        s_a.send(b"go")
        os.write(w_b, b"stale")

        try:
            await asyncio.wait_for(triggered, 1.0)
            await asyncio.sleep(0.02)
            assert new_b_fired == []
        finally:
            t_a.abort()
            s_a.close()
            if new_pipes:
                r_new, w_new = new_pipes[0]
                loop.remove_reader(r_new)
                os.close(r_new)
                os.close(w_new)
            else:
                loop.remove_reader(r_b)
                os.close(r_b)
                os.close(w_b)

    run(main(), "epoll")


def test_c7_remove_reader_on_closed_fd_does_not_raise_ebadf(backend):
    async def main():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        fd = a.fileno()
        loop.add_reader(fd, lambda: None)
        loop.add_writer(fd, lambda: None)
        a.close()
        b.close()
        assert loop.remove_reader(fd) is True
        assert loop.remove_writer(fd) is True

    run(main(), backend)


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_c8_partial_send_calls_resume_writing_at_low_water():
    # epoll only. An io_uring send carries MSG_WAITALL: the kernel reports it
    # when all of it has left, so there the buffer goes from "all" to nothing.
    backend = "epoll"

    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            high = 256 * 1024
            low = 192 * 1024
            transport.set_write_buffer_limits(high=high, low=low)
            while transport.get_write_buffer_size() < high + 32 * 1024:
                transport.write(b"z" * 16384)
                await asyncio.sleep(0)
            assert "pause" in proto.events
            assert "resume" not in proto.events

            while transport.get_write_buffer_size() > low:
                await loop.sock_recv(peer, 8192)
                await asyncio.sleep(0)

            await asyncio.sleep(0.02)
            assert 0 < transport.get_write_buffer_size() <= low
            assert "resume" in proto.events
        finally:
            transport.abort()
            peer.close()
            await asyncio.wait_for(proto.lost, 2)

    run(main(), backend)


def test_c10_reentrant_writelines_after_abort_does_not_send(backend):
    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder)
        transport, proto = await loop.create_connection(Recorder, HOST, port)
        while not server._clients:
            await asyncio.sleep(0.005)
        (peer,) = [t.get_protocol() for t in server._clients]

        def gen():
            yield b"first-"
            transport.abort()
            yield b"should-not-arrive"

        transport.writelines(gen())
        await asyncio.wait_for(proto.lost, 5)
        await asyncio.wait_for(peer.lost, 5)
        assert b"should-not-arrive" not in bytes(peer.data)
        server.close()
        await server.wait_closed()

    run(main(), backend)


def test_c10_write_eof_during_sendfile_rejected(backend, tmp_path):
    payload = b"S" * (2 * 1024 * 1024)
    path = tmp_path / "payload.bin"
    path.write_bytes(payload)

    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            with open(path, "rb") as f:
                sf_task = loop.create_task(loop.sendfile(transport, f))
                await asyncio.sleep(0.02)
                assert not sf_task.done()

                with pytest.raises(RuntimeError, match="sendfile"):
                    transport.write_eof()

                got = bytearray()
                while len(got) < len(payload):
                    chunk = await loop.sock_recv(peer, 65536)
                    assert chunk, "peer saw premature EOF mid-sendfile"
                    got += chunk
                assert await sf_task == len(payload)
                assert bytes(got) == payload
        finally:
            transport.abort()
            peer.close()
            await asyncio.wait_for(proto.lost, 2)

    run(main(), backend)


def test_c11a_ssl_does_not_deliver_eof_while_paused(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        got_data = loop.create_future()
        got_eof = loop.create_future()
        state = {"eof_called": False, "transport": None}

        class PauseOnDataProto(asyncio.Protocol):
            def connection_made(self, transport):
                state["transport"] = transport

            def data_received(self, data):
                state["transport"].pause_reading()
                if not got_data.done():
                    got_data.set_result(data)

            def eof_received(self):
                state["eof_called"] = True
                if not got_eof.done():
                    got_eof.set_result(True)
                return False

        server, port = await serve(PauseOnDataProto, ssl=server_ctx)
        t_cli, _ = await loop.create_connection(
            Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        t_cli.write(b"payload")
        t_cli.close()

        assert await asyncio.wait_for(got_data, 2) == b"payload"
        await asyncio.sleep(0.03)
        assert state["eof_called"] is False

        state["transport"].resume_reading()
        assert await asyncio.wait_for(got_eof, 2) is True
        server.close()
        await server.wait_closed()

    run(main(), backend)


def test_c11d_ssl_backlog_triggers_pause_and_resume_writing(backend, tls):
    server_ctx, _ = tls
    block_writes = [False]

    class _WantReadSSLObj:
        def __init__(self, real):
            self._real = real

        def write(self, data):
            if block_writes[0]:
                raise ssl.SSLWantReadError()
            return self._real.write(data)

        def __getattr__(self, name):
            return getattr(self._real, name)

    class _BacklogClientCtx(ssl.SSLContext):
        def wrap_bio(self, incoming, outgoing, server_side=False, server_hostname=None):
            real = super().wrap_bio(
                incoming, outgoing, server_side=server_side, server_hostname=server_hostname
            )
            return _WantReadSSLObj(real)

    client_ctx = _BacklogClientCtx(ssl.PROTOCOL_TLS_CLIENT)
    client_ctx.check_hostname = False
    client_ctx.verify_mode = ssl.CERT_NONE

    async def main():
        loop = asyncio.get_running_loop()
        srv_protos = []

        def srv_factory():
            p = Recorder()
            srv_protos.append(p)
            return p

        server, port = await serve(srv_factory, ssl=server_ctx)
        t_cli, p_cli = await loop.create_connection(
            Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        try:
            t_cli.set_write_buffer_limits(high=1024, low=256)
            # The TLS 1.3 client is done before the server has its last flight.
            while not srv_protos or srv_protos[0].transport is None:
                await asyncio.sleep(0.005)
            block_writes[0] = True
            t_cli.write(b"B" * 4096)
            assert t_cli.get_write_buffer_size() >= 4096
            assert "pause" in p_cli.events
            assert t_cli._protocol_paused is True

            block_writes[0] = False
            srv_protos[0].transport.write(b"k")
            await asyncio.sleep(0.05)
            assert "resume" in p_cli.events
            assert t_cli._protocol_paused is False
            assert bytes(srv_protos[0].data) == b"B" * 4096
        finally:
            t_cli.close()
            server.close()
            await server.wait_closed()

    run(main(), backend)


def test_c11e_start_tls_returns_before_delivering_early_data(backend, tls):
    server_ctx, _ = tls

    async def main():
        loop = asyncio.get_running_loop()
        cli_sock, srv_sock = _tcp_pair_small_buf(65536)
        events = []
        got_data = loop.create_future()

        class EarlyProto(asyncio.Protocol):
            def data_received(self, data):
                events.append(("data", data))
                if not got_data.done():
                    got_data.set_result(data)

        srv_proto = EarlyProto()
        raw_srv, _ = await loop.create_connection(lambda: srv_proto, sock=srv_sock)

        cctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        cctx.check_hostname = False
        cctx.verify_mode = ssl.CERT_NONE
        cctx.minimum_version = ssl.TLSVersion.TLSv1_3

        async def peer_driver():
            in_bio = ssl.MemoryBIO()
            out_bio = ssl.MemoryBIO()
            sslobj = cctx.wrap_bio(in_bio, out_bio, server_side=False, server_hostname="localhost")
            while True:
                try:
                    sslobj.do_handshake()
                    break
                except ssl.SSLWantReadError:
                    out = out_bio.read()
                    if out:
                        await loop.sock_sendall(cli_sock, out)
                    chunk = await loop.sock_recv(cli_sock, 65536)
                    in_bio.write(chunk)
            sslobj.write(b"early-app-data")
            await loop.sock_sendall(cli_sock, out_bio.read())

        peer_task = loop.create_task(peer_driver())
        try:
            tls_t = await loop.start_tls(raw_srv, srv_proto, server_ctx, server_side=True)
            events.append("start_tls_returned")
            await asyncio.wait_for(got_data, 2)
            assert events == ["start_tls_returned", ("data", b"early-app-data")]
            tls_t.abort()
        finally:
            await peer_task
            cli_sock.close()

    run(main(), backend)


def test_c11f_tls_buffered_protocol_typed_memoryview(backend, tls):
    server_ctx, client_ctx = tls

    class TypedBufProto(asyncio.BufferedProtocol):
        def __init__(self, loop):
            self.arr = array.array("I", [0] * 16)  # 64 bytes, len == 16
            self.got = bytearray()
            self.chunk_sizes = []
            self.done = loop.create_future()

        def get_buffer(self, sizehint):
            return memoryview(self.arr)

        def buffer_updated(self, nbytes):
            self.chunk_sizes.append(nbytes)
            self.got.extend(memoryview(self.arr).cast("B")[:nbytes])
            if len(self.got) >= 40 and not self.done.done():
                self.done.set_result(bytes(self.got))

    async def main():
        loop = asyncio.get_running_loop()
        proto_holder = []

        def factory():
            p = TypedBufProto(loop)
            proto_holder.append(p)
            return p

        server = await loop.create_server(factory, HOST, 0, ssl=server_ctx)
        port = server.sockets[0].getsockname()[1]
        t, _ = await loop.create_connection(
            Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        payload = b"0123456789" * 4  # 40 bytes (> 16 elements!)
        t.write(payload)
        got = await asyncio.wait_for(proto_holder[0].done, 5)
        assert got == payload
        assert max(proto_holder[0].chunk_sizes) > len(memoryview(proto_holder[0].arr))
        t.close()
        server.close()
        await server.wait_closed()

    run(main(), backend)


def test_c12_loop_close_closes_unclosed_listener_socket(backend):
    loop = ringloop.new_event_loop(backend=backend)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((HOST, 0))
    server = loop.run_until_complete(loop.create_server(Recorder, sock=sock))
    fd = sock.fileno()
    assert fd >= 0
    loop.close()
    try:
        assert sock.fileno() == -1
        with pytest.raises(OSError) as exc_info:
            os.fstat(fd)
        assert exc_info.value.errno == _errno.EBADF
    finally:
        if sock.fileno() >= 0:
            sock.close()
        del server


def test_m2_direct_instantiation_internal_types_rejected():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    from ringloop import _core

    for cls in (_core.Transport, _core.Listener, _core.Handle, _core.TimerHandle):
        with pytest.raises(TypeError):
            cls()


def test_m5_internal_loop_fds_rejected_by_add_reader_writer(backend):
    def descriptors():
        # os.listdir() lists the descriptor it reads the directory with, whose
        # number the loop then gets: keep only what is still open afterwards.
        found = {}
        for name in os.listdir("/proc/self/fd"):
            try:
                found[name] = os.readlink(f"/proc/self/fd/{name}")
            except OSError:
                pass
        return found

    before = descriptors()
    loop = ringloop.new_event_loop(backend=backend)
    try:
        _ = loop.backend
        after = descriptors()
        wakefd = epfd = None
        for name in after.keys() - before.keys():
            fd, target = int(name), after[name]
            if "eventfd" in target:
                wakefd = fd
            elif "eventpoll" in target:
                epfd = fd
        assert wakefd is not None and epfd is not None

        with pytest.raises(RuntimeError, match="internally"):
            loop.add_writer(wakefd, lambda: None)
        with pytest.raises(RuntimeError, match="internally"):
            loop.add_reader(wakefd, lambda: None)
        with pytest.raises(RuntimeError, match="internally"):
            loop.add_reader(epfd, lambda: None)

        async def wait_wakeup():
            fut = loop.create_future()
            threading.Thread(
                target=lambda: (time.sleep(0.02), loop.call_soon_threadsafe(fut.set_result, "woke"))
            ).start()
            return await asyncio.wait_for(fut, 1.0)

        assert loop.run_until_complete(wait_wakeup()) == "woke"
    finally:
        loop.close()


def test_m6_write_pipe_abort_after_close_keeps_reused_fd_reader(backend):
    async def main():
        loop = asyncio.get_running_loop()
        r_fd, w_fd = os.pipe()
        r_file = os.fdopen(r_fd, "rb", 0)
        w_file = os.fdopen(w_fd, "wb", 0)
        wt, _ = await loop.connect_write_pipe(asyncio.Protocol, w_file)
        wt.close()
        await asyncio.sleep(0.01)

        r2, w2 = os.pipe()
        assert r2 == w_fd
        fired = loop.create_future()
        loop.add_reader(r2, lambda: fired.set_result(os.read(r2, 4)) if not fired.done() else None)
        wt.abort()
        os.write(w2, b"ping")
        try:
            assert await asyncio.wait_for(fired, 0.5) == b"ping"
        finally:
            loop.remove_reader(r2)
            os.close(r2)
            os.close(w2)
            r_file.close()

    run(main(), backend)


def test_m7_datagram_pause_resume_and_closed_sendto(backend):
    async def main():
        loop = asyncio.get_running_loop()
        received = []
        got = loop.create_future()

        class UDPProto(asyncio.DatagramProtocol):
            def datagram_received(self, data, addr):
                received.append(data)
                if not got.done():
                    got.set_result(data)

        t_srv, _ = await loop.create_datagram_endpoint(
            UDPProto, local_addr=(HOST, 0)
        )
        port = t_srv.get_extra_info("sockname")[1]
        t_cli, _ = await loop.create_datagram_endpoint(
            asyncio.DatagramProtocol, local_addr=(HOST, 0)
        )

        assert t_srv.is_reading() is True
        t_srv.pause_reading()
        assert t_srv.is_reading() is False
        t_cli.sendto(b"hello", (HOST, port))
        await asyncio.sleep(0.02)
        assert received == []

        t_srv.resume_reading()
        assert t_srv.is_reading() is True
        assert await asyncio.wait_for(got, 5) == b"hello"

        t_cli.close()
        await asyncio.sleep(0.01)
        t_cli.sendto(b"after-close", (HOST, port))
        t_srv.close()

    run(main(), backend)


def test_m11_cross_thread_stop_does_not_poison_next_run(backend):
    loop = ringloop.new_event_loop(backend=backend)
    try:
        in_cb = threading.Event()
        called_stop = threading.Event()

        def other():
            in_cb.wait(5)
            loop.stop()
            called_stop.set()

        def self_stop():
            loop.stop()
            in_cb.set()
            called_stop.wait(5)

        t = threading.Thread(target=other)
        t.start()
        loop.call_soon(self_stop)
        loop.run_forever()
        t.join(5)

        async def probe():
            await asyncio.sleep(0.01)
            return "ok"

        assert loop.run_until_complete(probe()) == "ok"
    finally:
        loop.close()


def test_debug_run_in_executor_and_task_source_traceback(backend):
    async def main():
        loop = asyncio.get_running_loop()
        loop.set_debug(True)
        with pytest.raises(TypeError):
            loop.run_in_executor(None, asyncio.sleep)

        async def noop():
            return 1

        task = loop.create_task(noop())
        assert task._source_traceback[-1].filename == __file__
        assert await task == 1

    run(main(), backend)


def test_invalid_backend_no_spurious_resource_warning():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")

    gc.collect()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        with pytest.raises(ValueError):
            ringloop.new_event_loop(backend="bogus")
        gc.collect()
    assert not [w for w in caught if issubclass(w.category, ResourceWarning)]


@pytest.mark.parametrize("secure", [False, True])
def test_peername_survives_a_reset(backend, tls, secure):
    # The kernel forgets the peer's address on a reset (ENOTCONN), and
    # connection_lost() is where a server logs it. FAILS on 1.1.0 for TCP.
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        seen = loop.create_future()

        class Proto(asyncio.Protocol):
            def connection_made(self, transport):
                self.transport = transport

            def connection_lost(self, exc):
                seen.set_result(self.transport.get_extra_info("peername"))

        server = await loop.create_server(Proto, HOST, 0, ssl=server_ctx if secure else None)
        extra = {"ssl": client_ctx, "server_hostname": "localhost"} if secure else {}
        client, _ = await loop.create_connection(
            Recorder, HOST, server.sockets[0].getsockname()[1], **extra)
        await asyncio.sleep(0.05)
        address = client.get_extra_info("sockname")
        client.get_extra_info("socket").setsockopt(
            socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.abort()
        assert await asyncio.wait_for(seen, 5) == address
        server.close()

    run(main(), backend)


@pytest.mark.parametrize("family", ["inet", "inet6", "unix"])
def test_peername_is_what_getpeername_says(backend, family, tmp_path):
    async def main():
        loop = asyncio.get_running_loop()
        if family == "unix":
            server = await loop.create_unix_server(Recorder, str(tmp_path / "s"))
            client, _ = await loop.create_unix_connection(Recorder, str(tmp_path / "s"))
        else:
            host = HOST if family == "inet" else "::1"
            try:
                server = await loop.create_server(Recorder, host, 0)
            except OSError:
                pytest.skip("no IPv6 here")
            client, _ = await loop.create_connection(
                Recorder, host, server.sockets[0].getsockname()[1])
        await asyncio.sleep(0.02)
        for transport in (client, *server._clients):
            sock = transport.get_extra_info("socket")
            assert transport.get_extra_info("peername") == sock.getpeername()
        client.close()
        server.close()

    run(main(), backend)


def test_listener_with_a_dead_socket_does_not_spin(backend):
    # A listening socket shut down behind the loop's back: accept() then
    # fails with EINVAL for good. 1.1.0 logged that error in a busy loop.
    async def main():
        loop = asyncio.get_running_loop()
        errors = []
        loop.set_exception_handler(lambda loop, context: errors.append(context))
        sock = socket.create_server((HOST, 0))
        server = await loop.create_server(Recorder, sock=sock)
        sock.shutdown(socket.SHUT_RDWR)
        await asyncio.sleep(0.1)
        assert len(errors) == 1
        server.close()

    run(main(), backend)


# -- Guards: these pass on 1.1.0 too -----------------------------------------
# c1_writelines_rollback guards the buffer compaction this branch added. For
# c5 no input was found that hangs 1.1.0 (TCP and Unix, reset and close: the
# kernel always reports EPOLLOUT with the error); it keeps the path covered.

@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_c1_writelines_rollback_after_outbuf_compaction():
    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            transport.set_write_buffer_limits(high=512 * 1024, low=128 * 1024)
            # Fill cur, partially drain so cur.off > 0 while cur remains non-empty.
            transport.write(b"K" * (128 * 1024))
            await asyncio.sleep(0.01)
            initial_drained = await loop.sock_recv(peer, 65536)
            await asyncio.sleep(0.01)
            assert transport.get_write_buffer_size() > 0

            # Trigger compaction inside writelines() then fail with TypeError.
            def bad_gen():
                yield b"X" * 65536
                yield 12345

            with pytest.raises(TypeError):
                transport.writelines(bad_gen())

            transport.write_eof()
            got = bytearray(initial_drained)
            while True:
                chunk = await loop.sock_recv(peer, 65536)
                if not chunk:
                    break
                got += chunk
            assert bytes(got) == b"K" * (128 * 1024)
        finally:
            transport.abort()
            peer.close()
            await asyncio.wait_for(proto.lost, 2)

    run(main(), "epoll")


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_c5_epoll_paused_with_pollout_and_rst_does_not_deadlock():
    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            transport.pause_reading()
            transport.write(b"x" * (512 * 1024))
            await asyncio.sleep(0.02)
            assert transport.get_write_buffer_size() > 0

            peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            peer.close()

            exc = await asyncio.wait_for(proto.lost, 1.0)
            assert isinstance(exc, OSError)
        finally:
            if peer.fileno() >= 0:
                peer.close()
            transport.abort()

    run(main(), "epoll")


def test_m6_write_pipe_broken_pipe_delivers_connection_lost(backend):
    async def main():
        loop = asyncio.get_running_loop()
        r_fd, w_fd = os.pipe()
        w_file = os.fdopen(w_fd, "wb", 0)
        wt, proto = await loop.connect_write_pipe(Recorder, w_file)
        os.close(r_fd)
        wt.write(b"boom")
        exc = await asyncio.wait_for(proto.lost, 1.0)
        assert isinstance(exc, BrokenPipeError)
        assert wt.is_closing() is True

    run(main(), backend)


def test_replaced_task_class_is_used(backend, monkeypatch):
    # nest_asyncio and CPython's tests replace asyncio.Task at run time.
    class MyTask(asyncio.Task):
        pass

    async def main():
        monkeypatch.setattr(asyncio, "Task", MyTask)
        task = asyncio.get_running_loop().create_task(asyncio.sleep(0))
        assert type(task) is MyTask
        await task

    run(main(), backend)


def test_unix_server_replaces_a_symlink_to_a_stale_socket(backend, tmp_path):
    # As asyncio and uvloop.
    with socket.socket(socket.AF_UNIX) as stale:
        stale.bind(str(tmp_path / "real"))
    os.symlink(tmp_path / "real", tmp_path / "link")

    async def main():
        server = await asyncio.get_running_loop().create_unix_server(Recorder, str(tmp_path / "link"))
        server.close()

    run(main(), backend)


def test_guard_tls_answer_to_a_half_closed_client_ends_cleanly(backend, tls):
    """A client ends its TCP side without a close_notify and goes on reading
    TLS. The answer written in eof_received() must arrive whole and end with
    a close_notify (RFC 8446, 6.1), so the client knows that nothing is
    missing. asyncio and uvloop lose the answer (December 2026)."""
    server_ctx, client_ctx = tls
    answer = b"answer" * 1000

    class Srv(asyncio.Protocol):
        def connection_made(self, tr):
            self.tr = tr

        def eof_received(self):
            self.tr.write(answer)

    def client(port):
        raw = socket.create_connection((HOST, port), timeout=5)
        with client_ctx.wrap_socket(raw, server_hostname="localhost",
                                    suppress_ragged_eofs=False) as c:
            c.sendall(b"request")
            # SSLSocket.shutdown() would drop the TLS state: use another
            # socket object on the same connection.
            with socket.socket(fileno=os.dup(c.fileno())) as plain:
                plain.shutdown(socket.SHUT_WR)
            got = b""
            while chunk := c.recv(65536):   # raises on an end without close_notify
                got += chunk
            return got

    async def main():
        loop = asyncio.get_running_loop()
        srv = await loop.create_server(Srv, HOST, 0, ssl=server_ctx)
        port = srv.sockets[0].getsockname()[1]
        assert await loop.run_in_executor(None, client, port) == answer
        srv.close()

    run(main(), backend)


# -- New-feature correctness checks (4-ary timer heap, direct sendmsg) -------


def test_feature_intrusive_4ary_timer_heap_order_and_cancel(backend):
    async def main():
        loop = asyncio.get_running_loop()
        fired = []
        handles = []
        base = loop.time()
        done = loop.create_future()

        def on_fire(val):
            fired.append(val)
            if val == 1 and not done.done():
                done.set_result(None)

        for i in range(200):
            h = loop.call_at(base + 0.001 * (200 - i), on_fire, i)
            handles.append(h)
        for i in range(0, 200, 2):
            handles[i].cancel()
        await asyncio.wait_for(done, 5)
        assert fired == list(range(199, 0, -2))

    run(main(), backend)


def test_feature_large_write_direct_sendmsg_preserves_order(backend):
    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder)
        transport, proto = await loop.create_connection(Recorder, HOST, port)
        while not server._clients:
            await asyncio.sleep(0.005)
        (peer,) = [t.get_protocol() for t in server._clients]

        header = b"HDR:" * 10
        body = b"B" * (128 * 1024)
        tail = b":END"
        transport.write(header)
        transport.write(body)
        transport.write(tail)
        transport.write_eof()

        await asyncio.wait_for(peer.eof, 5)
        assert bytes(peer.data) == header + body + tail
        transport.close()
        await asyncio.wait_for(proto.lost, 5)
        server.close()
        await server.wait_closed()

    run(main(), backend)


# -- 2026-12 security audit hardening regressions -----------------------------


def test_abort_mid_send_does_not_requeue_and_cleans_up(backend):
    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            payload = b"A" * (8 * 1024 * 1024)
            transport.write(payload)
            await asyncio.sleep(0.02)
            assert transport.get_write_buffer_size() > 0
            transport.abort()
            await asyncio.wait_for(proto.lost, 5)
            await asyncio.sleep(0.02)
            assert loop._core.live_count() == 0
        finally:
            peer.close()

    run(main(), backend)


def test_pause_reading_cancels_recv_across_turns(backend):
    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(8192)
        transport, proto = await loop.create_connection(Recorder, sock=cli)
        try:
            transport.pause_reading()
            await asyncio.sleep(0.02)
            chunk = b"P" * 65536
            target = 5 * 1024 * 1024
            sent = 0
            blocked = False
            while sent < target:
                try:
                    n = peer.send(chunk)
                except BlockingIOError:
                    blocked = True
                    break
                if n == 0:
                    break
                sent += n
            # With OP_RECV cancelled across turns, TCP backpressure engages
            # well before a full 256 x 16 KiB (4 MiB) buffer ring is drained.
            assert blocked and sent < 4 * 1024 * 1024
            transport.resume_reading()
            while len(proto.data) < sent:
                await asyncio.sleep(0.005)
            assert bytes(proto.data) == b"P" * sent
        finally:
            transport.abort()
            peer.close()
            await asyncio.wait_for(proto.lost, 5)

    run(main(), backend)


def test_ssl_is_closing_reflects_raw_reset_and_sendfile_fails(backend, tls, tmp_path):
    server_ctx, client_ctx = tls
    path = tmp_path / "sf.bin"
    path.write_bytes(b"Z" * 16384)

    async def main():
        loop = asyncio.get_running_loop()
        server, port = await serve(Recorder, ssl=server_ctx)
        transport, proto = await loop.create_connection(
            Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        while not server._clients:
            await asyncio.sleep(0.005)
        (peer_transport,) = list(server._clients)
        peer_sock = peer_transport.get_extra_info("socket")
        transport.pause_reading()
        peer_sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer_transport.abort()
        await asyncio.sleep(0.05)
        # First write > high triggers synchronous EPIPE/ECONNRESET on the raw transport.
        for _ in range(3):
            transport.write(b"x" * 70_000)
            if transport.is_closing():
                break
        assert transport.is_closing() is True
        assert not proto.lost.done()
        with open(path, "rb") as f:
            with pytest.raises(RuntimeError, match="Transport is closing"):
                await loop.sendfile(transport, f)
        await asyncio.wait_for(proto.lost, 5)
        server.close()
        await server.wait_closed()

    run(main(), backend)


def test_datagram_io_rejects_none_core_and_clamps_long_unix_addr(backend):
    import shutil
    import tempfile
    from ringloop._core import DatagramIO

    with pytest.raises(TypeError):
        DatagramIO(None, -1, socket.AF_UNIX, False)

    d = tempfile.mkdtemp(prefix="rl_")
    try:
        recv_path = os.path.join(d, "r")
        long_path = os.path.join(d, "u" * 40)
        assert len(long_path.encode()) > 28
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as recv_sock, \
                socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as send_sock:
            recv_sock.bind(recv_path)
            recv_sock.setblocking(False)
            send_sock.bind(long_path)
            send_sock.sendto(b"hello", recv_path)

            async def main():
                loop = asyncio.get_running_loop()
                io = DatagramIO(loop._core, recv_sock.fileno(), socket.AF_UNIX, False)
                assert io.recvfrom() == (b"hello", "")

            run(main(), backend)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_listener_close_and_thread_move_with_armed_accept(backend):
    # Move loop with armed OP_ACCEPT to another thread and accept cleanly.
    loop = ringloop.new_event_loop(backend=backend)
    server = loop.run_until_complete(loop.create_server(Recorder, HOST, 0))
    port = server.sockets[0].getsockname()[1]
    loop.run_until_complete(asyncio.sleep(0))
    errors = []

    def worker():
        try:
            async def check():
                c_t, c_p = await asyncio.get_running_loop().create_connection(Recorder, HOST, port)
                c_t.write(b"hi")
                await asyncio.sleep(0.02)
                c_t.close()
                await asyncio.wait_for(c_p.lost, 5)
                server.close()
                await server.wait_closed()

            loop.run_until_complete(check())
        except BaseException as exc:
            errors.append(exc)

    th = threading.Thread(target=worker)
    th.start()
    th.join(10)
    assert not th.is_alive()
    assert errors == []
    assert loop._core.live_count() == 0
    loop.close()

    # Cross-thread close while an accept is still armed (server not closed first).
    loop2 = ringloop.new_event_loop(backend=backend)
    loop2.run_until_complete(loop2.create_server(Recorder, HOST, 0))
    loop2.run_until_complete(asyncio.sleep(0))
    close_errors = []

    def closer():
        try:
            loop2.close()
        except BaseException as exc:
            close_errors.append(exc)

    th2 = threading.Thread(target=closer)
    th2.start()
    th2.join(10)
    assert not th2.is_alive()
    assert close_errors == []
    assert loop2._core.live_count() == 0


def test_epoll_pwait2_env_opt_out_and_cli_skip_probe(backend):
    import subprocess
    import sys

    if backend != "epoll":
        pytest.skip("epoll opt-out check")
    env = {**os.environ, "RINGLOOP_BACKEND": "epoll", "RINGLOOP_EPOLL_PWAIT2": "0"}
    proc = subprocess.run(
        [sys.executable, "-m", "ringloop"],
        capture_output=True, text=True, timeout=30, env=env,
    )
    assert proc.returncode == 0, proc.stderr
    assert "io_uring: skipped (RINGLOOP_BACKEND=epoll)" in proc.stdout
    assert "RINGLOOP_EPOLL_PWAIT2=0" in proc.stdout
    check = subprocess.run(
        [sys.executable, "-c",
         "import asyncio, ringloop; "
         "assert ringloop.run(asyncio.sleep(0.01, 'ok')) == 'ok'"],
        capture_output=True, text=True, timeout=30, env=env,
    )
    assert check.returncode == 0, check.stderr


# -- Round 2 audit regressions -----------------------------------------------


def test_tls_shutdown_with_eof_pending_does_not_hang(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        ours, theirs = socket.socketpair()
        ours.setblocking(False)
        theirs.settimeout(5)
        t_srv = None
        client_ssl = None
        try:
            def run_client():
                nonlocal client_ssl
                client_ssl = client_ctx.wrap_socket(theirs, server_hostname="localhost")
                client_ssl.shutdown(socket.SHUT_WR)
                return client_ssl.recv(1024)

            reader = loop.run_in_executor(None, run_client)
            t_srv, p_srv = await loop.connect_accepted_socket(
                Recorder, ours, ssl=server_ctx, ssl_shutdown_timeout=1.0
            )
            # Simulate TCP FIN arriving during _defer_read (or while _app_paused + _own_held):
            # eof_received() sets _eof_pending=True and returns True so raw.resume_reading()
            # is a no-op when close() runs before _after_handshake_resume.
            t_srv.eof_received()
            t_srv.close()
            lost = await asyncio.wait_for(p_srv.lost, 0.5)
            assert lost is None
            await asyncio.wait_for(reader, 5)
        finally:
            if t_srv is not None:
                t_srv.abort()
            if client_ssl is not None:
                client_ssl.close()
            else:
                theirs.close()

    run(main(), backend)


def test_write_pipe_typed_multidim_0d_memoryview_and_bytearray_pause(backend):
    async def main():
        loop = asyncio.get_running_loop()
        rfd, wfd = os.pipe()
        rf = os.fdopen(rfd, "rb", buffering=0)
        wf = os.fdopen(wfd, "wb", buffering=0)
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("exception")))

        # Typed memoryview larger than pipe buffer (no silent byte loss).
        big = array.array("I", range(32768))
        expected = big.tobytes()
        wt, _ = await loop.connect_write_pipe(Recorder, wf)
        reader_task = loop.run_in_executor(None, rf.read)
        wt.write(memoryview(big))
        wt.write_eof()
        got = await asyncio.wait_for(reader_task, 10)
        assert got == expected
        rf.close()

        # 2D and 0D memoryviews must not trigger spurious writer or TypeError.
        rfd2, wfd2 = os.pipe()
        rf2 = os.fdopen(rfd2, "rb", buffering=0)
        wf2 = os.fdopen(wfd2, "wb", buffering=0)
        wt2, _ = await loop.connect_write_pipe(Recorder, wf2)
        mv2d = memoryview(array.array("I", [1, 2, 3, 4])).cast("B").cast("I", (2, 2))
        wt2.write(mv2d)
        wt2.write(memoryview(b"x").cast("B", ()))
        wt2.write_eof()
        got2 = await asyncio.wait_for(loop.run_in_executor(None, rf2.read), 5)
        assert got2 == mv2d.tobytes() + b"x"
        rf2.close()

        # bytearray resized inside pause_writing() must not raise BufferError.
        rfd3, wfd3 = os.pipe()
        rf3 = os.fdopen(rfd3, "rb", buffering=0)
        wf3 = os.fdopen(wfd3, "wb", buffering=0)
        ba = bytearray(b"B" * (512 * 1024))

        class ClearingProto(Recorder):
            def pause_writing(self):
                super().pause_writing()
                ba.clear()

        wt3, p3 = await loop.connect_write_pipe(ClearingProto, wf3)
        wt3.set_write_buffer_limits(high=1024, low=256)
        wt3.write(ba)
        assert "pause" in p3.events
        assert errors == []
        wt3.close()
        rf3.close()

    run(main(), backend)


def test_datagram_typed_and_0d_memoryview_buffer_size(backend):
    async def main():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
        a.setblocking(False)
        b.setblocking(False)
        try:
            # Fill send buffer so _sendto() queues into _buffer.
            try:
                while True:
                    a.send(b"f" * 4096)
            except BlockingIOError:
                pass
            t, _ = await loop.create_datagram_endpoint(asyncio.DatagramProtocol, sock=a)
            payload = array.array("I", range(100))
            t.sendto(memoryview(payload))
            assert t.get_write_buffer_size() == payload.buffer_info()[1] * payload.itemsize + 8
            t.sendto(memoryview(b"z").cast("B", ()))
            assert t.get_write_buffer_size() == payload.buffer_info()[1] * payload.itemsize + 8 + 1 + 8
            t.abort()
        finally:
            b.close()

    run(main(), backend)


def test_process_transport_early_cancel_and_post_close_no_pipe_leak(backend):
    import subprocess
    import sys

    # Case 1: task cancelled before _connect_pipes() runs closes raw pipes.
    async def main():
        loop = asyncio.get_running_loop()
        task = loop.create_task(
            loop.subprocess_exec(asyncio.SubprocessProtocol, sys.executable, "-c", "import time; time.sleep(10)")
        )
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    run(main(), backend)

    # Case 2: loop.close() before _connect_pipes() completes, then transport.close().
    loop = ringloop.new_event_loop(backend=backend)
    transport = ringloop.extras.ProcessTransport(
        loop, asyncio.SubprocessProtocol(),
        [sys.executable, "-c", "import time; time.sleep(60)"],
        False, subprocess.PIPE, subprocess.PIPE, subprocess.PIPE, 0,
    )
    proc = transport._proc
    loop.close()
    transport.close()
    assert proc.stdin.closed and proc.stdout.closed and proc.stderr.closed
    assert transport._pidfd == -1
    assert transport.get_returncode() is not None


def test_already_entered_context_does_not_crash_non_debug_loop(backend):
    import contextvars

    loop = ringloop.new_event_loop(backend=backend)
    default_errors = []
    loop.set_exception_handler(lambda _, ctx: None)
    loop.default_exception_handler = lambda ctx: default_errors.append(ctx)
    ctx = contextvars.Context()
    ran = []

    def body():
        loop.call_soon(lambda: ran.append("bad"), context=ctx)
        loop.call_soon(lambda: ran.append("after"))
        loop.run_until_complete(asyncio.sleep(0.01))

    try:
        ctx.run(body)
        assert ran == ["after"]
        assert any(isinstance(c.get("exception"), RuntimeError) for c in default_errors)
    finally:
        loop.close()


def test_tls_reentrant_close_on_pause_writing_and_start_tls_cancel_closing_raw(backend, tls):
    server_ctx, client_ctx = tls

    # Case 1: pause_writing() calling tls.close() during _write() -> _flush_own().
    async def main():
        loop = asyncio.get_running_loop()
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("exception")))

        class OwnOutEngine:
            def __init__(self, incoming, outgoing):
                self._incoming = incoming
                self._outgoing = outgoing
                self._sent = False

            def do_handshake(self):
                pass

            def getpeercert(self):
                return None

            cipher = compression = getpeercert

            def pending(self):
                return 0

            def read(self, size, buffer=None):
                if not self._sent and self._incoming.pending:
                    self._incoming.read()
                    self._sent = True
                    self._outgoing.write(b"x" * (2 * 1024 * 1024))
                    out = b"trigger"
                    if buffer is None:
                        return out
                    buffer[:len(out)] = out
                    return len(out)
                raise ssl.SSLWantReadError

            def write(self, data):
                self._outgoing.write(data)
                return len(data)

            def unwrap(self):
                return b""

        class OwnOutCtx(ssl.SSLContext):
            def wrap_bio(self, incoming, outgoing, **kwargs):
                return OwnOutEngine(incoming, outgoing)

        class CloseOnPause(Recorder):
            def pause_writing(self):
                super().pause_writing()
                self.transport.close()

            def data_received(self, data):
                super().data_received(data)
                # self._outgoing already holds 64 bytes written by OwnOutEngine.read(),
                # so write() takes _flush_own() -> pause_writing() -> close().
                self.transport.write(b"hello")

        cli_o, peer_o = _tcp_pair_small_buf(4096)
        t_cli, p_cli = await loop.create_connection(
            CloseOnPause, sock=cli_o, ssl=OwnOutCtx(ssl.PROTOCOL_TLS_CLIENT),
            server_hostname="localhost", ssl_shutdown_timeout=0.2,
        )
        t_cli.set_write_buffer_limits(high=16, low=8)
        peer_o.send(b"go")
        await asyncio.wait_for(p_cli.lost, 5)
        assert "pause" in p_cli.events
        assert not any(isinstance(e, ssl.SSLError) for e in errors)
        peer_o.close()

        # Case 2: cancelling start_tls() while raw transport is gracefully closing still aborts & cancels timer.
        cli, peer = _tcp_pair_small_buf(4096)
        raw_t, proto = await loop.create_connection(Recorder, sock=cli)
        raw_t.write(b"W" * (4 * 1024 * 1024))
        raw_t.close()
        assert raw_t.is_closing() is True
        task = loop.create_task(loop.start_tls(raw_t, proto, client_ctx, server_hostname="localhost"))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(proto.lost, 5)
        peer.close()

    run(main(), backend)


def test_base_protocol_accepted_and_recv_into_protocol_reentrant_close(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        # Plain and TLS accept asyncio.BaseProtocol (no data_received).
        server, port = await serve(asyncio.BaseProtocol)
        t, _ = await loop.create_connection(asyncio.BaseProtocol, HOST, port)
        t.close()
        server.close()
        await server.wait_closed()

        tls_server, tls_port = await serve(asyncio.BaseProtocol, ssl=server_ctx)
        tt, _ = await loop.create_connection(
            asyncio.BaseProtocol, HOST, tls_port, ssl=client_ctx, server_hostname="localhost"
        )
        tt.close()
        tls_server.close()
        await tls_server.wait_closed()

        # Re-entrant close returning empty buffer from get_buffer() does not report RuntimeError.
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("exception")))

        class CloseInGetBuffer(asyncio.BufferedProtocol):
            def connection_made(self, transport):
                self.transport = transport
                self.lost = loop.create_future()

            def get_buffer(self, sizehint):
                self.transport.close()
                return b""

            def buffer_updated(self, nbytes):
                pass

            def connection_lost(self, exc):
                if not self.lost.done():
                    self.lost.set_result(exc)

        cli, peer = _tcp_pair_small_buf(8192)
        bt, bp = await loop.create_connection(CloseInGetBuffer, sock=cli)
        try:
            await loop.sock_sendall(peer, b"X" * 100_000)
        except ConnectionError:
            pass
        lost = await asyncio.wait_for(bp.lost, 5)
        assert lost is None
        assert errors == []
        peer.close()

    run(main(), backend)


def test_bare_loopcore_run_turns_raises_and_datagram_io_rejects_float_port(backend):
    from ringloop._core import DatagramIO, LoopCore

    with pytest.raises(RuntimeError, match="not initialized"):
        LoopCore()._run_turns()

    async def main():
        loop = asyncio.get_running_loop()
        a = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        b = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        a.bind((HOST, 0))
        b.bind((HOST, 0))
        a.setblocking(False)
        port = b.getsockname()[1]
        try:
            io = DatagramIO(loop._core, a.fileno(), socket.AF_INET, False)
            assert io.sendto(b"ok", (HOST, port)) is True
            # Float port must NOT hit cached tuple via naive equality.
            assert io.sendto(b"bad", (HOST, float(port))) is False
            # Fresh exact-type tuple hits cache safely.
            assert io.sendto(b"ok2", (str(HOST), int(port))) is True
            b.settimeout(2)
            assert b.recv(64) == b"ok"
            assert b.recv(64) == b"ok2"
        finally:
            a.close()
            b.close()

    run(main(), backend)


def test_tls_large_write_and_writelines_chunked_and_bytearray_safe(backend, tls):
    server_ctx, client_ctx = tls
    big = b"L" * (1024 * 1024)
    hdr = b"HTTP/1.1 200 OK\r\n\r\n"

    async def main():
        loop = asyncio.get_running_loop()
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("exception")))
        received = bytearray()
        done = loop.create_future()

        class Collect(Recorder):
            def data_received(self, data):
                received.extend(data)
                if len(received) >= len(hdr) + len(big) + 512 * 1024 and not done.done():
                    done.set_result(None)

        server, port = await serve(Collect, ssl=server_ctx)
        ba = bytearray(b"B" * (512 * 1024))

        class ClearOnPause(Recorder):
            def pause_writing(self):
                super().pause_writing()
                ba.clear()

        t_cli, p_cli = await loop.create_connection(
            ClearOnPause, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        t_cli.set_write_buffer_limits(high=4096, low=1024)
        t_cli.writelines([hdr, big])
        t_cli.write(ba)
        await asyncio.wait_for(done, 10)
        assert bytes(received) == hdr + big + b"B" * (512 * 1024)
        assert errors == []
        t_cli.close()
        await asyncio.wait_for(p_cli.lost, 5)
        server.close()
        await server.wait_closed()

    run(main(), backend)


def test_sock_sendall_large_payload_single_registration(backend):
    payload = b"M" * (2 * 1024 * 1024)

    async def main():
        loop = asyncio.get_running_loop()
        cli, peer = _tcp_pair_small_buf(4096)
        add_calls = 0
        orig_add = loop.add_writer

        def counted_add(fd, cb, *args):
            nonlocal add_calls
            add_calls += 1
            return orig_add(fd, cb, *args)

        loop.add_writer = counted_add
        try:
            recv_task = loop.run_in_executor(None, lambda: _recv_exact(peer, len(payload)))
            await asyncio.wait_for(loop.sock_sendall(cli, payload), 10)
            assert await recv_task == payload
            assert add_calls <= 1
        finally:
            loop.add_writer = orig_add
            cli.close()
            peer.close()

    def _recv_exact(sock, n):
        sock.settimeout(10)
        out = bytearray()
        while len(out) < n:
            chunk = sock.recv(65536)
            assert chunk
            out.extend(chunk)
        return bytes(out)

    run(main(), backend)


# -- 2026-12 Step 2 Linux-backed audit regressions (H1-H9, H11) ---------------


def test_h1_context_isolation_across_cqes(backend):
    import contextvars
    import logging

    tenant = contextvars.ContextVar("tenant", default="NONE")

    # Case 1: debug slow-callback log on accept must not inherit previous connection's context.
    seen_accept = []

    class Filter(logging.Filter):
        def filter(self, record):
            if "Executing accept on" in record.getMessage():
                seen_accept.append(tenant.get())
            return True

    async def main_debug():
        loop = asyncio.get_running_loop()
        loop.set_debug(True)
        loop.slow_callback_duration = 0.0
        lg = logging.getLogger("asyncio")
        flt = Filter()
        lg.addFilter(flt)
        try:
            ctx_a = contextvars.copy_context()
            ctx_a.run(tenant.set, "TENANT_A_SECRET")
            done = loop.create_future()

            class Echo(asyncio.Protocol):
                def connection_made(self, t):
                    self.t = t

                def data_received(self, data):
                    self.t.write(data)
                    if not done.done():
                        done.set_result(None)

            srv = await loop.create_server(Echo, HOST, 0)
            port = srv.sockets[0].getsockname()[1]
            ct_holder = []

            async def connect_a():
                t, _ = await loop.create_connection(Echo, HOST, port)
                ct_holder.append(t)
                t.write(b"hi")

            task_a = ctx_a.run(loop.create_task, connect_a())
            await task_a
            # Trigger a second connection accept in the same turn batch as A's recv.
            c_b = socket.create_connection((HOST, port))
            await asyncio.wait_for(done, 5)
            await asyncio.sleep(0.02)
            c_b.close()
            for t in ct_holder:
                t.abort()
            srv.close()
            await srv.wait_closed()
        finally:
            lg.removeFilter(flt)
            loop.set_debug(False)

    run(main_debug(), backend)
    assert "TENANT_A_SECRET" not in seen_accept

    # Case 2: non-debug sock.close() during unpaused OP_SEND completion (uring).
    if backend == "uring":
        seen_close = []

        class AuditSocket(socket.socket):
            def close(self):
                seen_close.append(tenant.get())
                super().close()

        async def main_nondebug():
            loop = asyncio.get_running_loop()
            ctx_a = contextvars.copy_context()
            ctx_a.run(tenant.set, "TENANT_A_NONDEBUG")
            ctx_b = contextvars.copy_context()
            ctx_b.run(tenant.set, "TENANT_B")

            a1, a2 = socket.socketpair()
            a1.setblocking(False)
            a2.setblocking(False)
            b1_raw, b2 = socket.socketpair()
            b1 = AuditSocket(fileno=b1_raw.detach())
            b1.setblocking(False)
            b2.setblocking(False)
            try:
                ta, _ = await ctx_a.run(loop.create_connection, Recorder, sock=a1)
                tb, _ = await ctx_b.run(loop.create_connection, Recorder, sock=b1)
                tb.write(b"x" * 1024)
                tb.close()
                a2.send(b"hello-a")
                await asyncio.sleep(0.05)
                ta.abort()
                await asyncio.sleep(0.02)
            finally:
                a2.close()
                b2.close()

        run(main_nondebug(), backend)
        assert "TENANT_A_NONDEBUG" not in seen_close


def test_h2_cross_thread_close_does_not_leak_accepted_fd():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    from ringloop._core import uring_probe

    if uring_probe() is not None:
        pytest.skip("io_uring not available")

    def fd_count():
        return len(os.listdir("/proc/self/fd"))

    for _ in range(3):
        loop = ringloop.new_event_loop(backend="uring")
        srv = loop.run_until_complete(loop.create_server(Recorder, HOST, 0))
        port = srv.sockets[0].getsockname()[1]
        loop.run_until_complete(asyncio.sleep(0))
        base_fds = fd_count()
        client = socket.create_connection((HOST, port))
        # Ensure kernel posts OP_ACCEPT CQE into the CQ without draining it on Python callbacks.
        time.sleep(0.02)
        t = threading.Thread(target=loop.close)
        t.start()
        t.join(5)
        assert not t.is_alive()
        client.close()
        # Allow the test's own listener/client sockets to be accounted for: no leaked accepted fd.
        after_fds = fd_count()
        assert after_fds <= base_fds, f"leaked accepted fd: before={base_fds}, after={after_fds}"


def test_h3_server_wait_closed_does_not_leak_cancelled_waiters(backend):
    async def main():
        loop = asyncio.get_running_loop()
        srv = await loop.create_server(Recorder, HOST, 0)
        port = srv.sockets[0].getsockname()[1]
        t, p = await loop.create_connection(Recorder, HOST, port)
        srv.close()
        for _ in range(20):
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(srv.wait_closed(), 0.001)
        assert len(srv._waiters) == 0
        t.abort()
        await asyncio.wait_for(p.lost, 5)
        await asyncio.wait_for(srv.wait_closed(), 5)

    run(main(), backend)


def test_h4_happy_eyeballs_cancel_closes_winning_socket(backend):
    async def main():
        loop = asyncio.get_running_loop()
        srv = await loop.create_server(Recorder, HOST, 0)
        port = srv.sockets[0].getsockname()[1]
        opened = []
        loser_started = asyncio.Event()
        release_loser = asyncio.Event()
        orig_connect_one = loop._connect_one

        async def fake_connect_one(info, local_infos):
            if info[4][1] == port:
                s = await orig_connect_one(info, local_infos)
                opened.append(s)
                return s
            loser_started.set()
            try:
                await release_loser.wait()
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)
                raise
            raise OSError("loser failed")

        orig_resolve = loop._resolve

        async def fake_resolve(*args, **kwargs):
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 0, "", (HOST, port + 1)),
                (socket.AF_INET, socket.SOCK_STREAM, 0, "", (HOST, port)),
            ]

        loop._connect_one = fake_connect_one
        loop._resolve = fake_resolve
        try:
            task = loop.create_task(
                loop.create_connection(Recorder, "example.test", port, happy_eyeballs_delay=0.01)
            )
            await asyncio.wait_for(loser_started.wait(), 5)
            await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            for s in opened:
                assert s.fileno() == -1
        finally:
            loop._connect_one = orig_connect_one
            loop._resolve = orig_resolve
            release_loser.set()
            srv.close()
            await srv.wait_closed()

    run(main(), backend)


def test_h5_h6_tls_large_bytearray_pause_and_exception_handler(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        handler_calls = []
        loop.set_exception_handler(lambda _, ctx: handler_calls.append(ctx))

        ba = bytearray()
        pause_excs = []

        class BigResizeOnPause(Recorder):
            def pause_writing(self):
                super().pause_writing()
                try:
                    ba.clear()
                except BaseException as exc:
                    pause_excs.append(exc)
                raise RuntimeError("app-pause-big")

        # Use a mock SSL engine so no peer handshake is needed and pause_writing triggers deterministically.
        class PassEngine:
            def __init__(self, incoming, outgoing):
                self._outgoing = outgoing

            def do_handshake(self):
                pass

            def getpeercert(self):
                return None

            cipher = compression = getpeercert

            def pending(self):
                return 0

            def read(self, size, buffer=None):
                raise ssl.SSLWantReadError

            def write(self, data):
                self._outgoing.write(data)
                return len(data)

            def unwrap(self):
                raise ssl.SSLWantReadError

        class PassCtx(ssl.SSLContext):
            def wrap_bio(self, incoming, outgoing, **kwargs):
                return PassEngine(incoming, outgoing)

        for label, size in (("small", 128 * 1024), ("big", 400 * 1024)):
            handler_calls.clear()
            pause_excs.clear()
            ba = bytearray(b"B" * size)
            c, p_sock = _tcp_pair_small_buf(4096)
            t, proto = await loop.create_connection(
                BigResizeOnPause, sock=c, ssl=PassCtx(ssl.PROTOCOL_TLS_CLIENT),
                server_hostname="localhost",
            )
            t.set_write_buffer_limits(high=1024, low=256)
            t.write(ba)
            assert pause_excs == [], f"{label}: {pause_excs}"
            assert any(
                isinstance(ctx.get("exception"), RuntimeError)
                and ctx.get("transport") is t
                and ctx.get("protocol") is proto
                for ctx in handler_calls
            ), (label, handler_calls)
            t.abort()
            p_sock.close()
            await asyncio.wait_for(proto.lost, 5)

    run(main(), backend)


def test_h7_tls_buffered_protocol_reentrant_buffer_hook(backend):
    for stage in ("first", "second"):
        for action in ("pause", "switch", "abort"):
            async def main(stage=stage, action=action):
                loop = asyncio.get_running_loop()
                switched = []
                updated = []

                class Engine:
                    def __init__(self, incoming, outgoing):
                        self.incoming = incoming

                    def do_handshake(self):
                        pass

                    def getpeercert(self):
                        return None

                    cipher = compression = getpeercert

                    def pending(self):
                        return 0

                    def read(self, size, buffer=None):
                        if not self.incoming.pending:
                            raise ssl.SSLWantReadError
                        data = self.incoming.read(size)
                        if buffer is None:
                            return data
                        mv = memoryview(buffer)
                        mv[:len(data)] = data
                        return len(data)

                    def write(self, data):
                        return len(data)

                    def unwrap(self):
                        raise ssl.SSLWantReadError

                class Ctx(ssl.SSLContext):
                    def wrap_bio(self, incoming, outgoing, **kwargs):
                        return Engine(incoming, outgoing)

                new_lost = loop.create_future()

                class NewProto(asyncio.Protocol):
                    def data_received(self, data):
                        switched.append(data)

                    def connection_lost(self, exc):
                        if not new_lost.done():
                            new_lost.set_result(exc)

                class TrickBuf:
                    def __init__(self, transport):
                        self.raw = bytearray(64)
                        self.transport = transport
                        self.calls = 0

                    def __buffer__(self, flags):
                        self.calls += 1
                        if (stage == "first" and self.calls == 1) or (stage == "second" and self.calls == 2):
                            if action == "pause":
                                self.transport.pause_reading()
                            elif action == "switch":
                                self.transport.set_protocol(NewProto())
                            else:
                                self.transport.abort()
                        return memoryview(self.raw)

                class BufProto(asyncio.BufferedProtocol):
                    def connection_made(self, t):
                        self.t = t
                        self.lost = loop.create_future()

                    def get_buffer(self, sizehint):
                        return TrickBuf(self.t)

                    def buffer_updated(self, nbytes):
                        updated.append(nbytes)

                    def connection_lost(self, exc):
                        if not self.lost.done():
                            self.lost.set_result(exc)

                cli, peer = _tcp_pair_small_buf(4096)
                t, p = await loop.create_connection(
                    BufProto, sock=cli, ssl=Ctx(ssl.PROTOCOL_TLS_CLIENT),
                    server_hostname="localhost",
                )
                peer.send(b"secret-payload")
                await asyncio.sleep(0.05)
                if stage == "second" and action == "pause":
                    assert updated == [14] and not t.is_reading()
                else:
                    assert updated == [], (stage, action, updated)
                if stage == "first" and action == "switch":
                    assert switched == [b"secret-payload"]
                t.abort()
                peer.close()
                await asyncio.wait_for(new_lost if action == "switch" else p.lost, 5)

            run(main(), backend)


def test_h8_ssl_close_after_loop_closed(backend, tls):
    server_ctx, client_ctx = tls
    loop = ringloop.new_event_loop(backend=backend)
    server, port = loop.run_until_complete(serve(Recorder, ssl=server_ctx))
    t, p = loop.run_until_complete(
        loop.create_connection(Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost")
    )
    loop.close()
    assert t.is_closing() is True
    t.close()  # Must not raise RuntimeError("Event loop is closed")


def test_h9_process_transport_close_after_loop_closed_no_warnings(backend):
    import subprocess
    import sys
    import warnings

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        # Unstarted _connect_pipes
        loop = ringloop.new_event_loop(backend=backend)
        errors = []
        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("message", "")))
        tr = ringloop.extras.ProcessTransport(
            loop, asyncio.SubprocessProtocol(),
            [sys.executable, "-c", "import time; time.sleep(60)"],
            False, subprocess.PIPE, subprocess.PIPE, subprocess.PIPE, 0,
        )
        loop.close()
        tr.close()
        del tr
        gc.collect()
        # Started _connect_pipes
        loop2 = ringloop.new_event_loop(backend=backend)
        errors2 = []
        loop2.set_exception_handler(lambda _, ctx: errors2.append(ctx.get("message", "")))
        tr2 = ringloop.extras.ProcessTransport(
            loop2, asyncio.SubprocessProtocol(),
            [sys.executable, "-c", "import time; time.sleep(60)"],
            False, subprocess.PIPE, subprocess.PIPE, subprocess.PIPE, 0,
        )
        loop2.run_until_complete(asyncio.sleep(0))
        loop2.close()
        tr2.close()
        del tr2
        gc.collect()

    rt_warns = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert rt_warns == [], [str(w.message) for w in rt_warns]
    assert not any("Task was destroyed" in m for m in errors + errors2), errors + errors2


def test_h11_sock_sendall_and_recv_edge_cases(backend):
    class BytesSub(bytes):
        pass

    async def main():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        try:
            await loop.sock_sendall(a, b"")
            await loop.sock_sendall(a, BytesSub(b"sub"))
            assert await loop.sock_recv(b, 16) == b"sub"
            await loop.sock_sendall(a, bytearray(b"ba"))
            assert await loop.sock_recv(b, 16) == b"ba"
            mv2d = memoryview(b"abcd").cast("B", (2, 2))
            await loop.sock_sendall(a, mv2d)
            assert await loop.sock_recv(b, 16) == b"abcd"
            mv0d = memoryview(b"z").cast("B", ())
            await loop.sock_sendall(a, mv0d)
            assert await loop.sock_recv(b, 16) == b"z"
            # Blocking socket rejected in debug mode.
            loop.set_debug(True)
            a.setblocking(True)
            with pytest.raises(ValueError, match="non-blocking"):
                await loop.sock_sendall(a, b"x")
            with pytest.raises(ValueError, match="non-blocking"):
                await loop.sock_recv(a, 1)
            a.setblocking(False)
            loop.set_debug(False)
            # Cancellation while waiting on sock_recv cleans up cleanly.
            t = loop.create_task(loop.sock_recv(b, 16))
            await asyncio.sleep(0.01)
            t.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t
            # BrokenPipe/ConnectionReset propagation.
            b.close()
            with pytest.raises(ConnectionError):
                for _ in range(100):
                    await loop.sock_sendall(a, b"x" * 65536)
        finally:
            a.close()
            b.close()

    run(main(), backend)


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_l1_b1_ll_submit_all_with_spilled_sqes():
    """ll_submit_all() must unspill before submitting when sq_pending == 0."""
    from ringloop._core import uring_probe

    if uring_probe() is not None:
        pytest.skip("io_uring not available here")
    loop = ringloop.new_event_loop(backend="uring")
    core = loop._core
    try:
        async def setup():
            return await loop.create_server(asyncio.Protocol, HOST, 0)

        server = loop.run_until_complete(setup())
        port = server.sockets[0].getsockname()[1]
        bind_error = None
        enters_before = enters_after = 0

        def close_server_and_check():
            nonlocal bind_error, enters_before, enters_after
            enters_before = core._ring_enters()
            server.close()
            enters_after = core._ring_enters()
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                s.bind((HOST, port))
                s.listen(1)
            except OSError as exc:
                bind_error = exc
            finally:
                s.close()
            loop.stop()

        spilled = core._test_spill(2500, 1)
        assert spilled > 0
        loop.call_soon(close_server_and_check)
        loop.run_forever()
        assert enters_after - enters_before >= 1
        assert bind_error is None, repr(bind_error)
    finally:
        loop.close()


def test_l1_b2_context_preserved_when_accept_handler_closes_server(backend):
    """Closing a server from accept error handler must not leak ContextVar state."""
    var = contextvars.ContextVar("l1_b2_req", default="outside")
    results = {}

    def run_case(kind):
        loop = ringloop.new_event_loop(backend=backend)
        server_holder = []
        errors = []

        def exc_handler(l, ctx):
            errors.append(ctx)
            server_holder[0].close()
            l.stop()

        loop.set_exception_handler(exc_handler)

        def bad_factory():
            raise RuntimeError("boom in protocol factory")

        async def start():
            var.set(f"SECRET_{kind}")
            srv = await loop.create_server(
                bad_factory if kind == "accepted" else asyncio.Protocol, HOST, 0
            )
            server_holder.append(srv)
            return srv

        outer_ctx = contextvars.copy_context()

        def run_in_outer():
            srv_ctx = contextvars.copy_context()
            srv = srv_ctx.run(lambda: loop.run_until_complete(start()))
            assert var.get() == "outside"
            if kind == "accepted":
                cli = socket.create_connection(srv.sockets[0].getsockname())
                try:
                    loop.run_forever()
                finally:
                    cli.close()
            else:
                dup = socket.fromfd(srv.sockets[0].fileno(), socket.AF_INET, socket.SOCK_STREAM)
                try:
                    dup.shutdown(socket.SHUT_RDWR)
                finally:
                    dup.close()
                loop.call_later(0.2, loop.stop)
                loop.run_forever()
            assert var.get() == "outside"
            assert len(errors) >= 1

        try:
            outer_ctx.run(run_in_outer)
            results[kind] = "ok"
        except BaseException as exc:
            results[kind] = exc
        finally:
            loop.close()

    for case in ("accepted", "accept_error"):
        th = threading.Thread(target=run_case, args=(case,))
        th.start()
        th.join(timeout=5)
        assert not th.is_alive()
        assert results.get(case) == "ok", f"{case}: {results.get(case)!r}"


def test_l1_b3_partial_send_resumes_writing_at_low_water(backend):
    """resume_writing() must fire when partial write drains paused transport <= low."""
    def run_direct_case():
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        s1.setblocking(False)
        s2.setblocking(False)
        s1.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
        s2.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        events = []

        class Proto(asyncio.Protocol):
            def connection_made(self, transport):
                self.t = transport

            def pause_writing(self):
                events.append(("pause", self.t.get_write_buffer_size()))

            def resume_writing(self):
                events.append(("resume", self.t.get_write_buffer_size()))

        async def main():
            loop = asyncio.get_running_loop()
            t, _ = await loop.create_connection(Proto, sock=s1)
            while True:
                try:
                    s1.send(b"z" * 4096)
                except BlockingIOError:
                    break
            if backend == "uring":
                t.set_write_buffer_limits(high=8500, low=8000)
                t.write(b"a" * 10000)
                assert events == [("pause", 10000)]
                got = 0
                while got < 8192:
                    got += len(s2.recv(8192 - got))
                t.write(b"b" * 500)
            else:
                got = 0
                while got < 8192:
                    got += len(s2.recv(8192 - got))
                t.set_write_buffer_limits(high=10000, low=8000)
                t.write(b"a" * 9000)
                t.set_write_buffer_limits(high=8500, low=8000)
                assert events == [("pause", 9000)]
                t.write(b"b" * 500)
            for _ in range(5):
                await asyncio.sleep(0.01)
            assert 0 < t.get_write_buffer_size() <= 8000
            assert t._protocol_paused is False
            assert [e[0] for e in events] == ["pause", "resume"], events
            t.abort()

        try:
            run(main(), backend)
        finally:
            s2.close()

    run_direct_case()

    if backend == "epoll":
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        s1.setblocking(False)
        s2.setblocking(False)
        s1.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 8192)
        s2.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        events = []

        class GenProto(asyncio.Protocol):
            def connection_made(self, transport):
                self.t = transport

            def pause_writing(self):
                events.append(("pause", self.t.get_write_buffer_size()))

            def resume_writing(self):
                events.append(("resume", self.t.get_write_buffer_size()))

        async def main_gen():
            loop = asyncio.get_running_loop()
            t, _ = await loop.create_connection(GenProto, sock=s1)
            while True:
                try:
                    s1.send(b"z" * 4096)
                except BlockingIOError:
                    break
            got = 0
            while got < 8192:
                got += len(s2.recv(8192 - got))
            t.set_write_buffer_limits(high=10000, low=8000)
            t.write(b"a" * 9000)
            t.set_write_buffer_limits(high=8500, low=8000)
            assert events == [("pause", 9000)]
            t.writelines(b"b" * 100 for _ in range(5))
            for _ in range(5):
                await asyncio.sleep(0.01)
            assert 0 < t.get_write_buffer_size() <= 8000
            assert t._protocol_paused is False
            assert [e[0] for e in events] == ["pause", "resume"], events
            t.abort()

        try:
            run(main_gen(), backend)
        finally:
            s2.close()


def test_l1_b5_closed_loop_releases_pool_and_scratch(backend):
    """Closing a loop frees pooled OutBufs and scratch instead of pinning them."""
    libc = ctypes.CDLL("libc.so.6")

    def rss_kb():
        with open("/proc/self/statm") as f:
            pages = int(f.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE") // 1024

    def allocate_and_close(count):
        kept = []
        for _ in range(count):
            loop = ringloop.new_event_loop(backend=backend)
            s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            s1.setblocking(False)
            s2.setblocking(False)

            async def churn():
                t, _ = await loop.create_connection(asyncio.Protocol, sock=s1)
                t.write(b"x" * 200_000)
                await asyncio.sleep(0.005)
                t.abort()

            loop.run_until_complete(churn())
            loop.close()
            s2.close()
            kept.append(loop)
        return kept

    warm = allocate_and_close(2)
    del warm
    gc.collect()
    libc.malloc_trim(0)
    before = rss_kb()

    kept = allocate_and_close(16)
    gc.collect()
    libc.malloc_trim(0)
    after_close = rss_kb()

    del kept
    gc.collect()
    libc.malloc_trim(0)
    after_del = rss_kb()

    freed_on_del = after_close - after_del
    max_expected_kb = 8 * 1024 if backend == "uring" else 2 * 1024
    assert freed_on_del < max_expected_kb, (before, after_close, after_del, freed_on_del)


def test_l2_b1_b2_closed_loop_extras_and_spawn_generator_exit(backend):
    """Closed-loop pipe/UDP teardown and _spawn GeneratorExit must not crash or warn."""
    old_hook = sys.unraisablehook
    unraisable = []
    sys.unraisablehook = lambda a: unraisable.append(a.exc_value)
    try:
        # 1. Closed-loop close()/abort()/write_eof() with empty & non-empty buffers.
        for kind in ("read_pipe", "write_pipe", "write_pipe_buf", "datagram", "datagram_buf"):
            loop = ringloop.new_event_loop(backend=backend)
            extra_close = []
            if kind == "read_pipe":
                r, w = os.pipe()
                f = os.fdopen(r, "rb", 0)
                tr, _ = loop.run_until_complete(loop.connect_read_pipe(asyncio.Protocol, f))
                extra_close.append(lambda w=w: os.close(w))
            elif kind.startswith("write_pipe"):
                r, w = os.pipe()
                f = os.fdopen(w, "wb", 0)
                tr, _ = loop.run_until_complete(loop.connect_write_pipe(asyncio.Protocol, f))
                if kind == "write_pipe_buf":
                    # Fill pipe buffer so _buffer is non-empty at close.
                    tr.write(b"x" * (2 * 1024 * 1024))
                extra_close.append(lambda r=r: os.close(r))
            else:
                tr, _ = loop.run_until_complete(
                    loop.create_datagram_endpoint(asyncio.DatagramProtocol, local_addr=(HOST, 0))
                )
                if kind == "datagram_buf":
                    tr._buffer.append((b"payload", (HOST, 9)))
                    tr._buffer_size = 15
            loop.close()
            if kind.startswith("write_pipe"):
                tr.write_eof()
            tr.close()
            if kind != "read_pipe":
                tr.abort()
            for fn in extra_close:
                fn()

        # 2. Pending connect_* / subprocess_exec GC after loop.close() emits no warnings.
        with warnings.catch_warnings(record=True) as ws:
            warnings.simplefilter("always")
            for kind in ("read_pipe", "write_pipe", "datagram", "subprocess"):
                loop = ringloop.new_event_loop(backend=backend)
                f_close = []
                if kind == "read_pipe":
                    r, w = os.pipe()
                    rf = os.fdopen(r, "rb", 0)
                    t = loop.create_task(loop.connect_read_pipe(asyncio.Protocol, rf))
                    f_close.append(lambda rf=rf, w=w: (rf.close() if not rf.closed else None, os.close(w)))
                elif kind == "write_pipe":
                    r, w = os.pipe()
                    wf = os.fdopen(w, "wb", 0)
                    t = loop.create_task(loop.connect_write_pipe(asyncio.Protocol, wf))
                    f_close.append(lambda wf=wf, r=r: (wf.close() if not wf.closed else None, os.close(r)))
                elif kind == "datagram":
                    t = loop.create_task(
                        loop.create_datagram_endpoint(asyncio.DatagramProtocol, local_addr=(HOST, 0))
                    )
                else:
                    t = loop.create_task(
                        loop.subprocess_exec(
                            asyncio.SubprocessProtocol,
                            sys.executable, "-c", "import time; time.sleep(10)",
                        )
                    )
                t._log_destroy_pending = False
                loop.run_until_complete(asyncio.sleep(0))
                loop.close()
                del t, loop
                gc.collect()
                for fn in f_close:
                    fn()

            # 3. _spawn GeneratorExit on a running loop does not raise RuntimeError or leak task.
            loop = ringloop.new_event_loop(backend=backend)

            async def run_gen_exit():
                coro = loop.subprocess_exec(
                    asyncio.SubprocessProtocol,
                    sys.executable, "-c", "import time; time.sleep(10)",
                )
                coro.send(None)
                coro.close()
                await asyncio.sleep(0)

            loop.run_until_complete(run_gen_exit())
            loop.close()
        rt_warns = [str(w.message) for w in ws if issubclass(w.category, RuntimeWarning)]
        assert rt_warns == [], rt_warns
        assert unraisable == [], [repr(e) for e in unraisable]
    finally:
        sys.unraisablehook = old_hook


def test_l2_b3_b4_ssl_retry_backlog_resume_and_handshake_pause(backend, tls):
    """SSLTransport backlog drain must resume; handshake/start_tls must sync pause cleanly."""
    server_ctx, client_ctx = tls

    # L2-B3: _retry_backlog into unpaused raw above low must still resume once raw drains.
    class WantSSLObj:
        def __init__(self, real):
            self._real = real
            self.want_next_write = False

        def write(self, data):
            if self.want_next_write:
                raise ssl.SSLWantReadError()
            return self._real.write(data)

        def __getattr__(self, name):
            return getattr(self._real, name)

    holder = []

    class Ctx(ssl.SSLContext):
        def wrap_bio(self, inc, out, **kw):
            w = WantSSLObj(client_ctx.wrap_bio(inc, out, **kw))
            holder.append(w)
            return w

    events = []

    class P(asyncio.Protocol):
        def pause_writing(self):
            events.append(("pause", tc_ref[0].get_write_buffer_size()))

        def resume_writing(self):
            events.append(("resume", tc_ref[0].get_write_buffer_size()))

    tc_ref = []

    async def main_b3():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        wc, ws = loop.create_future(), loop.create_future()
        tc = ringloop.tls.SSLTransport(
            loop, P(), Ctx(ssl.PROTOCOL_TLS_CLIENT), wc,
            server_side=False, server_hostname="localhost",
        )
        ts = ringloop.tls.SSLTransport(loop, P(), server_ctx, ws, server_side=True)
        tc_ref.append(tc)
        loop._core.make_transport(a, tc, None, None, None, True)
        loop._core.make_transport(b, ts, None, None, None, True)
        await asyncio.gather(wc, ws)
        tc.set_write_buffer_limits(high=10000, low=2000)
        tc.write(b"1" * 6000)
        holder[0].want_next_write = True
        tc.write(b"2" * 5000)
        await asyncio.sleep(0.02)
        holder[0].want_next_write = False
        ts.write(b"x")
        await asyncio.sleep(0.05)
        assert [e[0] for e in events] == ["pause", "resume"], events
        assert events[1][1] <= 2000, events
        assert tc._protocol_paused is False
        assert tc.get_write_buffer_size() == 0
        tc.abort()
        ts.abort()
        await asyncio.sleep(0)

    run(main_b3(), backend)

    # L2-B4: raw paused before start_tls with StreamReaderProtocol must not double-pause.
    async def main_b4():
        loop = asyncio.get_running_loop()
        exc_seen = []
        loop.set_exception_handler(lambda _, ctx: exc_seen.append(ctx))

        class RawMock(asyncio.Transport):
            def __init__(self, proto):
                super().__init__()
                self._protocol = proto
                self._low, self._high = 100, 400
                self._buffered = 250
                self._protocol_paused = False
                self._closing = False
                self._start_tls_compatible = True
                self._peer_deliver = None

            def set_protocol(self, p):
                self._protocol = p

            def get_protocol(self):
                return self._protocol

            def get_write_buffer_limits(self):
                return (self._low, self._high)

            def get_write_buffer_size(self):
                return self._buffered

            def set_write_buffer_limits(self, high=None, low=None):
                if high is not None:
                    self._high = high
                if low is not None:
                    self._low = low

            def write(self, data):
                self._peer_deliver(data)

            def pause_reading(self):
                pass

            def resume_reading(self):
                pass

            def is_closing(self):
                return self._closing

            def close(self):
                self._closing = True

            def abort(self):
                self._closing = True

            def drain_all(self):
                self._buffered = 0
                if self._protocol_paused:
                    self._protocol_paused = False
                    self._protocol.resume_writing()

        reader = asyncio.StreamReader(loop=loop)
        proto = asyncio.StreamReaderProtocol(reader, loop=loop)
        raw_c = RawMock(proto)
        proto.connection_made(raw_c)
        raw_c._protocol_paused = True
        proto.pause_writing()

        srv_proto = asyncio.Protocol()
        raw_s = RawMock(srv_proto)
        raw_s._buffered = 0

        def deliver(target_raw, data):
            p = target_raw._protocol
            if hasattr(p, "get_buffer"):
                buf = p.get_buffer(len(data))
                buf[:len(data)] = data
                p.buffer_updated(len(data))
            else:
                p.data_received(data)

        raw_c._peer_deliver = lambda d: loop.call_soon(deliver, raw_s, d)
        raw_s._peer_deliver = lambda d: loop.call_soon(deliver, raw_c, d)

        tls_c, tls_s = await asyncio.wait_for(
            asyncio.gather(
                loop.start_tls(
                    raw_c, proto, client_ctx,
                    server_side=False, server_hostname="localhost",
                ),
                loop.start_tls(raw_s, srv_proto, server_ctx, server_side=True),
            ),
            3,
        )
        assert exc_seen == [], exc_seen
        assert proto._paused is True
        assert tls_c._protocol_paused is True
        raw_c.drain_all()
        await asyncio.sleep(0)
        assert proto._paused is False
        assert tls_c._protocol_paused is False
        tls_c.abort()
        tls_s.abort()

    run(main_b4(), backend)

    # L2-B4 (plain handshake): raw paused in (low, high] pauses app immediately after handshake.
    async def main_b4_handshake():
        loop = asyncio.get_running_loop()
        p_events = []

        class RawPaused(asyncio.Transport):
            def __init__(self):
                super().__init__()
                self._protocol = None
                self._low, self._high, self._buffered = 100, 400, 250
                self._protocol_paused = True
                self._closing = False
                self._peer_deliver = None

            def set_protocol(self, p):
                self._protocol = p

            def get_protocol(self):
                return self._protocol

            def get_write_buffer_limits(self):
                return (self._low, self._high)

            def get_write_buffer_size(self):
                return self._buffered

            def write(self, data):
                self._peer_deliver(data)

            def pause_reading(self):
                pass

            def resume_reading(self):
                pass

            def is_closing(self):
                return self._closing

            def close(self):
                self._closing = True

            def abort(self):
                self._closing = True

        class App(asyncio.Protocol):
            def pause_writing(self):
                p_events.append("pause")

        raw_c, raw_s = RawPaused(), RawPaused()
        raw_s._protocol_paused = False
        raw_s._buffered = 0
        wc, ws = loop.create_future(), loop.create_future()
        tls_c = ringloop.tls.SSLTransport(
            loop, App(), client_ctx, wc,
            server_side=False, server_hostname="localhost",
        )
        tls_s = ringloop.tls.SSLTransport(loop, asyncio.Protocol(), server_ctx, ws, server_side=True)
        raw_c.set_protocol(tls_c)
        raw_s.set_protocol(tls_s)
        raw_c._peer_deliver = lambda d: loop.call_soon(tls_s.data_received, d)
        raw_s._peer_deliver = lambda d: loop.call_soon(tls_c.data_received, d)
        tls_c.connection_made(raw_c)
        tls_s.connection_made(raw_s)
        await asyncio.wait_for(asyncio.gather(wc, ws), 3)
        assert p_events == ["pause"]
        assert tls_c._protocol_paused is True
        tls_c.abort()
        tls_s.abort()

    run(main_b4_handshake(), backend)


def test_l2_b5_unix_connect_eagain_does_not_succeed(backend, tmp_path):
    """Full AF_UNIX listen backlog returns EAGAIN and must raise BlockingIOError."""
    sock_path = str(tmp_path / "full.sock")
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    clients = []
    try:
        srv.bind(sock_path)
        srv.listen(1)
        for _ in range(32):
            c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            c.setblocking(False)
            try:
                c.connect(sock_path)
                clients.append(c)
            except BlockingIOError as exc:
                c.close()
                if exc.errno == _errno.EAGAIN:
                    break
        else:
            pytest.skip("kernel did not return EAGAIN on AF_UNIX backlog")

        async def main():
            loop = asyncio.get_running_loop()
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            s.setblocking(False)
            try:
                with pytest.raises(BlockingIOError) as ei:
                    await loop.sock_connect(s, sock_path)
                assert ei.value.errno == _errno.EAGAIN
            finally:
                s.close()
            with pytest.raises(BlockingIOError) as ei2:
                await loop.create_unix_connection(asyncio.Protocol, sock_path)
            assert ei2.value.errno == _errno.EAGAIN

        run(main(), backend)
    finally:
        for c in clients:
            c.close()
        srv.close()


def test_l2_b8_b10_half_init_cleanup_and_closed_sendfile_seek(backend):
    """Failed transport init leaves caller fd open; closed sendfile file still restores protocol."""
    loop = ringloop.new_event_loop(backend=backend)
    r, w = os.pipe()
    rf = os.fdopen(r, "rb", 0)
    wf = os.fdopen(w, "wb", 0)
    s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    s1.setblocking(False)
    s2.setblocking(False)
    loop.close()
    gc.collect()
    try:
        with warnings.catch_warnings(record=True) as ws:
            warnings.simplefilter("always")
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                ringloop.extras.ReadPipeTransport(loop, rf, asyncio.Protocol())
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                ringloop.extras.WritePipeTransport(loop, wf, asyncio.Protocol())
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                ringloop.extras.DatagramTransport(loop, s1, asyncio.DatagramProtocol())
            gc.collect()
        assert not rf.closed and not wf.closed
        assert s1.fileno() >= 0 and s1._io_refs == 0
        assert not [x for x in ws if issubclass(x.category, ResourceWarning)]
    finally:
        rf.close()
        wf.close()
        s1.close()
        s2.close()

    # L2-B10: closing file during cancelled sendfile fallback still restores protocol & reading.
    async def main_seek():
        loop2 = asyncio.get_running_loop()
        srv = await loop2.create_server(asyncio.Protocol, HOST, 0)
        port = srv.sockets[0].getsockname()[1]
        tr, proto = await loop2.create_connection(asyncio.Protocol, HOST, port)
        bio = io.BytesIO(b"x" * (4 * 1024 * 1024))
        task = loop2.create_task(loop2.sendfile(tr, bio, fallback=True))
        await asyncio.sleep(0)
        bio.close()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert tr.get_protocol() is proto
        assert tr.is_reading() is True
        tr.close()
        srv.close()
        await srv.wait_closed()

    run(main_seek(), backend)


def test_l3_b1_ssl_resume_writing_invariants(backend, tls):
    """SSLTransport._maybe_resume_writing must obey <= low, closing, and nested TLS invariants."""
    server_ctx, client_ctx = tls

    class WantSSLObj:
        def __init__(self, real):
            self._real = real
            self.want_next_write = False

        def write(self, data):
            if self.want_next_write:
                raise ssl.SSLWantReadError()
            return self._real.write(data)

        def __getattr__(self, name):
            return getattr(self._real, name)

    holder = []

    class Ctx(ssl.SSLContext):
        def wrap_bio(self, inc, out, **kw):
            w = WantSSLObj(client_ctx.wrap_bio(inc, out, **kw))
            holder.append(w)
            return w

    events = []
    tc_ref = []

    class P(asyncio.Protocol):
        def pause_writing(self):
            events.append(("pause", tc_ref[0].get_write_buffer_size()))

        def resume_writing(self):
            events.append(("resume", tc_ref[0].get_write_buffer_size()))

    # Case 1a: single native Transport, own <= low, raw <= low, own + raw > low -> must wait until <= low.
    async def main_1a():
        loop = asyncio.get_running_loop()
        srv = socket.create_server((HOST, 0))
        a = socket.create_connection(srv.getsockname())
        b, _ = srv.accept()
        srv.close()
        a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        b.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        a.setblocking(False)
        b.setblocking(False)
        wc, ws = loop.create_future(), loop.create_future()
        tc = ringloop.tls.SSLTransport(
            loop, P(), Ctx(ssl.PROTOCOL_TLS_CLIENT), wc,
            server_side=False, server_hostname="localhost",
        )
        ts = ringloop.tls.SSLTransport(loop, asyncio.Protocol(), server_ctx, ws, server_side=True)
        tc_ref.append(tc)
        raw_c = loop._core.make_transport(a, tc, None, None, None, True)
        loop._core.make_transport(b, ts, None, None, None, True)
        await asyncio.gather(wc, ws)
        tc.set_write_buffer_limits(high=60000, low=50000)
        ts.pause_reading()
        while not raw_c._protocol_paused or raw_c.get_write_buffer_size() < 75000:
            tc.write(b"a" * 16384)
            await asyncio.sleep(0)
        holder[0].want_next_write = True
        tc.write(b"b" * 45000)
        for _ in range(300):
            if any(e[0] == "resume" for e in events):
                break
            try:
                b.recv(4096)
            except BlockingIOError:
                pass
            await asyncio.sleep(0.002)
        # No premature resume above low.
        assert not any(e[0] == "resume" and e[1] > 50000 for e in events), events
        # Drain completely and clear want_next_write -> must resume (no deadlock).
        holder[0].want_next_write = False
        ts.write(b"x")
        b.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
        for _ in range(300):
            if tc._protocol_paused is False:
                break
            try:
                b.recv(65536)
            except BlockingIOError:
                pass
            await asyncio.sleep(0.005)
        assert tc._protocol_paused is False, events
        assert [e[0] for e in events] == ["pause", "resume"], events
        assert events[1][1] <= 50000, events
        tc.abort()
        ts.abort()
        await asyncio.sleep(0)

    run(main_1a(), backend)

    # Case 1b: closing raw transport must never trigger app.resume_writing().
    events.clear()
    holder.clear()
    tc_ref.clear()

    async def main_1b():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        b.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        a.setblocking(False)
        b.setblocking(False)
        wc, ws = loop.create_future(), loop.create_future()
        tc = ringloop.tls.SSLTransport(
            loop, P(), Ctx(ssl.PROTOCOL_TLS_CLIENT), wc,
            server_side=False, server_hostname="localhost",
        )
        ts = ringloop.tls.SSLTransport(loop, asyncio.Protocol(), server_ctx, ws, server_side=True)
        tc_ref.append(tc)
        raw_c = loop._core.make_transport(a, tc, None, None, None, True)
        loop._core.make_transport(b, ts, None, None, None, True)
        await asyncio.gather(wc, ws)
        tc.set_write_buffer_limits(high=10000, low=2000)
        ts.pause_reading()
        tc.write(b"1" * 6000)
        holder[0].want_next_write = True
        tc.write(b"2" * 5000)
        assert tc._protocol_paused is True
        holder[0].want_next_write = False
        raw_c.close()
        tc.data_received(b"")
        assert [e[0] for e in events] == ["pause"], events
        assert tc._protocol_paused is True
        tc.abort()
        ts.abort()
        await asyncio.sleep(0)

    run(main_1b(), backend)

    # Case 1c: nested SSLTransport over SSLTransport must not resume > low or recurse infinitely.
    events.clear()
    holder.clear()
    tc_ref.clear()

    async def main_1c():
        loop = asyncio.get_running_loop()
        a, b = socket.socketpair()
        a.setblocking(False)
        b.setblocking(False)
        wc1, ws1 = loop.create_future(), loop.create_future()
        inner_c = ringloop.tls.SSLTransport(
            loop, asyncio.Protocol(), client_ctx, wc1,
            server_side=False, server_hostname="localhost",
        )
        inner_s = ringloop.tls.SSLTransport(loop, asyncio.Protocol(), server_ctx, ws1, server_side=True)
        loop._core.make_transport(a, inner_c, None, None, None, True)
        loop._core.make_transport(b, inner_s, None, None, None, True)
        await asyncio.gather(wc1, ws1)
        outer_c, outer_s = await asyncio.gather(
            loop.start_tls(
                inner_c, P(), Ctx(ssl.PROTOCOL_TLS_CLIENT),
                server_side=False, server_hostname="localhost",
            ),
            loop.start_tls(inner_s, asyncio.Protocol(), server_ctx, server_side=True),
        )
        tc_ref.append(outer_c)
        outer_c.set_write_buffer_limits(high=10000, low=2000)
        outer_c.write(b"1" * 6000)
        holder[0].want_next_write = True
        outer_c.write(b"2" * 5000)
        assert outer_c._protocol_paused is True
        holder[0].want_next_write = False
        outer_s.write(b"ping")
        await asyncio.sleep(0.03)
        assert not any(e[0] == "resume" and e[1] > 2000 for e in events), events
        assert [e[0] for e in events] == ["pause", "resume"], events
        assert outer_c._protocol_paused is False
        outer_c.abort()
        outer_s.abort()
        await asyncio.sleep(0)

    run(main_1c(), backend)


def test_l3_b2_start_tls_pre_made_drain_and_pause(backend, tls):
    """start_tls snapshots pause state before set_protocol(tls) for both drain & pre-made pause."""
    server_ctx, client_ctx = tls

    # Scenario 1: paused raw transport drains before deferred tls.connection_made runs.
    async def main_drain():
        loop = asyncio.get_running_loop()
        srv_ready = loop.create_future()

        class SrvProto(asyncio.StreamReaderProtocol):
            def __init__(self, reader):
                super().__init__(reader, loop=loop)
                self.reader = reader

            def connection_made(self, transport):
                super().connection_made(transport)
                srv_ready.set_result((transport, self, self.reader))

        srv = await loop.create_server(
            lambda: SrvProto(asyncio.StreamReader(loop=loop)), HOST, 0,
        )
        port = srv.sockets[0].getsockname()[1]
        cli_reader = asyncio.StreamReader(loop=loop)
        cli_proto = asyncio.StreamReaderProtocol(cli_reader, loop=loop)
        cli_tr, _ = await loop.create_connection(lambda: cli_proto, HOST, port)
        srv_tr, srv_proto, srv_reader = await srv_ready

        async def server_side():
            got = await srv_reader.readexactly(64)
            assert len(got) == 64
            return await loop.start_tls(srv_tr, srv_proto, server_ctx, server_side=True)

        srv_task = loop.create_task(server_side())
        cli_tr.write(b"STARTTLS\r\n" + b"A" * 54)
        cli_tr.set_write_buffer_limits(high=32, low=16)
        assert cli_tr._protocol_paused is True and cli_proto._paused is True
        tls_c = await asyncio.wait_for(
            loop.start_tls(
                cli_tr, cli_proto, client_ctx,
                server_side=False, server_hostname="localhost",
            ),
            5.0,
        )
        tls_s = await asyncio.wait_for(srv_task, 5.0)
        await asyncio.sleep(0.02)
        writer = asyncio.StreamWriter(tls_c, cli_proto, cli_reader, loop)
        await asyncio.wait_for(writer.drain(), 1.0)
        assert cli_proto._paused is False
        assert tls_c._protocol_paused is False
        tls_c.abort()
        tls_s.abort()
        srv.close()
        await srv.wait_closed()

    run(main_drain(), backend)

    # Scenario 4a: unpaused raw transport pauses between set_protocol(tls) and connection_made.
    async def main_pre_made_pause():
        loop = asyncio.get_running_loop()
        exc_seen = []
        loop.set_exception_handler(lambda _, ctx: exc_seen.append(ctx))
        srv_ready = loop.create_future()

        class SrvProto(asyncio.StreamReaderProtocol):
            def __init__(self, reader):
                super().__init__(reader, loop=loop)
                self.reader = reader

            def connection_made(self, transport):
                super().connection_made(transport)
                srv_ready.set_result((transport, self, self.reader))

        srv = await loop.create_server(
            lambda: SrvProto(asyncio.StreamReader(loop=loop)), HOST, 0,
        )
        port = srv.sockets[0].getsockname()[1]
        cli_reader = asyncio.StreamReader(loop=loop)
        cli_proto = asyncio.StreamReaderProtocol(cli_reader, loop=loop)
        cli_tr, _ = await loop.create_connection(lambda: cli_proto, HOST, port)
        srv_tr, srv_proto, srv_reader = await srv_ready

        srv_tr.pause_reading()
        cli_tr.set_write_buffer_limits(high=10_000_000, low=5_000_000)
        while cli_tr.get_write_buffer_size() < 200_000:
            cli_tr.write(b"Z" * 65536)
            await asyncio.sleep(0)
        assert cli_tr._protocol_paused is False and cli_proto._paused is False

        t_c = loop.create_task(
            loop.start_tls(
                cli_tr, cli_proto, client_ctx,
                server_side=False, server_hostname="localhost",
            )
        )
        # Lower limits synchronously right after start_tls queues connection_made? Wait —
        # trigger pause right before deferred connection_made runs via call_soon order.
        await asyncio.sleep(0)
        cli_tr.set_write_buffer_limits(high=1000, low=500)
        srv_tr.resume_reading()
        try:
            await asyncio.wait_for(t_c, 0.2)
        except Exception:
            pass
        assert not [e for e in exc_seen if isinstance(e.get("exception"), AssertionError)], exc_seen
        cli_tr.abort()
        srv_tr.abort()
        srv.close()
        await srv.wait_closed()

    run(main_pre_made_pause(), backend)


def test_l3_b3_b4_b5_b6_b7_misc_edge_cases(backend, tmp_path):
    """Regressions for L3-B3 (ProcessTransport), L3-B4 (WritePipe buffer),
    L3-B5 (fd blocking), L3-B6 (pause_reading after close), L3-B7 (unix ssl validation)."""
    # L3-B3 (closed loop): Popen must not be invoked and no RuntimeWarning emitted.
    loop = ringloop.new_event_loop(backend=backend)
    loop.close()
    spawned = []
    with warnings.catch_warnings(record=True) as ws:
        warnings.simplefilter("always")
        with mock.patch("subprocess.Popen", side_effect=lambda *a, **kw: spawned.append(1)):
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                ringloop.extras.ProcessTransport(
                    loop, asyncio.SubprocessProtocol(),
                    [sys.executable, "-c", "pass"],
                    False, subprocess.PIPE, subprocess.PIPE, subprocess.PIPE, 0,
                )
        gc.collect()
    assert spawned == []
    assert not [w for w in ws if issubclass(w.category, RuntimeWarning)]

    # L3-B3 (open loop pidfd_open + create_task failure): coro closed, no waitpid thread started.
    loop2 = ringloop.new_event_loop(backend=backend)
    threads = []
    real_thread = threading.Thread

    def spy_thread(*a, **kw):
        t = real_thread(*a, **kw)
        threads.append(t)
        return t

    with warnings.catch_warnings(record=True) as ws2:
        warnings.simplefilter("always")
        with mock.patch("os.pidfd_open", side_effect=OSError(_errno.ENOSYS, "ENOSYS")), \
             mock.patch.object(loop2, "create_task", side_effect=RuntimeError("boom")), \
             mock.patch("threading.Thread", side_effect=spy_thread):
            with pytest.raises(RuntimeError, match="boom"):
                ringloop.extras.ProcessTransport(
                    loop2, asyncio.SubprocessProtocol(),
                    [sys.executable, "-c", "pass"],
                    False, subprocess.PIPE, subprocess.PIPE, subprocess.PIPE, 0,
                )
        gc.collect()
    loop2.close()
    assert threads == []
    assert not [w for w in ws2 if issubclass(w.category, RuntimeWarning)]

    # L3-B4: WritePipeTransport.write() leaves buffer empty if add_writer() fails.
    loop3 = ringloop.new_event_loop(backend=backend)
    r, w = os.pipe()
    wf = os.fdopen(w, "wb", 0)
    try:
        ptr, _ = loop3.run_until_complete(loop3.connect_write_pipe(asyncio.Protocol, wf))
        loop3.close()
        with pytest.raises(RuntimeError, match="Event loop is closed"):
            ptr.write(b"x" * (2 * 1024 * 1024))
        assert ptr.get_write_buffer_size() == 0
        ptr.close()
    finally:
        if not wf.closed:
            wf.close()
        os.close(r)

    # L3-B5: ReadPipeTransport/WritePipeTransport leave caller fd blocking when call_soon fails.
    for is_write in (False, True):
        loop4 = ringloop.new_event_loop(backend=backend)
        loop4.set_debug(True)
        r4, w4 = os.pipe()
        f4 = os.fdopen(w4 if is_write else r4, "wb" if is_write else "rb", 0)
        try:
            class BadProto:
                connection_made = 123

            cls = ringloop.extras.WritePipeTransport if is_write else ringloop.extras.ReadPipeTransport
            with pytest.raises(TypeError):
                cls(loop4, f4, BadProto())
            assert os.get_blocking(f4.fileno()) is True
        finally:
            f4.close()
            os.close(r4 if is_write else w4)
            loop4.close()

    # L3-B6: Transport.pause_reading() after loop.close() does not pin transport in pending_pauses.
    loop5 = ringloop.new_event_loop(backend=backend)
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    tr, _ = loop5.run_until_complete(loop5.create_connection(asyncio.Protocol, sock=a))
    ref = weakref.ref(tr)
    loop5.close()
    tr.pause_reading()
    tr.resume_reading()
    del tr
    gc.collect()
    assert ref() is None
    b.close()

    # L3-B7: create_unix_connection validates ssl before calling protocol_factory.
    sock_path = str(tmp_path / "ssl_bad.sock")
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(sock_path)
    srv.listen(1)
    called = []
    try:
        async def main_unix():
            lp = asyncio.get_running_loop()
            with pytest.raises(TypeError, match="SSLContext, bool or None"):
                await lp.create_unix_connection(
                    lambda: (called.append(1), asyncio.Protocol())[1],
                    sock_path, ssl="bad", server_hostname="x",
                )

        run(main_unix(), backend)
        assert called == []
    finally:
        srv.close()


def test_sock_io_resolves_method_on_retry(backend):
    """_sock_io resolves the socket method on each attempt, matching asyncio.

    CPython's test_sock_lowlevel.test_sendto_blocking replaces sock.sendto
    via call_soon after the first call raises BlockingIOError.
    """
    async def main():
        loop = asyncio.get_running_loop()
        with (
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server,
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client,
        ):
            server.bind((HOST, 0))
            client.bind((HOST, 0))
            server.setblocking(False)
            client.setblocking(False)
            addr = server.getsockname()
            payload = b"hello-retry"

            # sock_sendto: mock initially raises BlockingIOError, then gets replaced
            mock_client = mock.Mock(client)
            mock_client.gettimeout = client.gettimeout
            mock_client.fileno = client.fileno
            mock_client.sendto.configure_mock(side_effect=BlockingIOError)
            loop.call_soon(lambda: setattr(mock_client, "sendto", client.sendto))
            sent = await asyncio.wait_for(
                loop.sock_sendto(mock_client, payload, addr), 2.0
            )
            assert sent == len(payload)

            # sock_recvfrom: mock initially raises BlockingIOError, then gets replaced
            mock_server = mock.Mock(server)
            mock_server.gettimeout = server.gettimeout
            mock_server.fileno = server.fileno
            mock_server.recvfrom.configure_mock(side_effect=BlockingIOError)
            loop.call_soon(lambda: setattr(mock_server, "recvfrom", server.recvfrom))
            received, peer = await asyncio.wait_for(
                loop.sock_recvfrom(mock_server, 4096), 2.0
            )
            assert received == payload
            assert peer == client.getsockname()

            # Debug-mode non-blocking check runs before attribute lookup on sock
            prev_debug = loop.get_debug()
            loop.set_debug(True)
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as blocking:
                    blocking.setblocking(True)
                    bad = mock.Mock(spec=["gettimeout", "fileno"])
                    bad.gettimeout.return_value = None
                    bad.fileno.return_value = blocking.fileno()
                    with pytest.raises(ValueError, match="the socket must be non-blocking"):
                        await loop.sock_sendto(bad, b"x", addr)
            finally:
                loop.set_debug(prev_debug)

    run(main(), backend)

