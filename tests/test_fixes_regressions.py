"""Regression tests for bugs fixed during the 2026-12 deep audit."""

import asyncio
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import textwrap
import threading
import time

import pytest

import ringloop

from .test_loop import HOST, Recorder, backend, run, serve, settle, tls  # noqa: F401


def _tcp_pair():
    srv = socket.create_server((HOST, 0))
    cli = socket.create_connection(srv.getsockname())
    acc, _ = srv.accept()
    srv.close()
    cli.setblocking(False)
    acc.setblocking(False)
    return cli, acc


# -- loop.py fixes -----------------------------------------------------------

def test_create_connection_and_connect_accepted_socket_accept_ssl_false(backend):
    async def main():
        loop = asyncio.get_running_loop()
        srv_protos = []

        def srv_factory():
            p = Recorder()
            srv_protos.append(p)
            return p

        server, port = await serve(srv_factory)
        try:
            t, p = await loop.create_connection(Recorder, HOST, port, ssl=False)
            t.write(b"plain")
            await settle()
            t.close()
            await p.lost
            await asyncio.wait_for(srv_protos[0].lost, 5)
            assert bytes(srv_protos[0].data) == b"plain"
        finally:
            server.close()
            await server.wait_closed()

        s1, s2 = _tcp_pair()
        try:
            t1, p1 = await loop.connect_accepted_socket(Recorder, s1, ssl=False)
            t2, p2 = await loop.create_connection(Recorder, sock=s2, ssl=False)
            t2.write(b"ok")
            await settle()
            assert bytes(p1.data) == b"ok"
            t1.close()
            t2.close()
            await asyncio.gather(p1.lost, p2.lost)
        finally:
            s1.close()
            s2.close()

    run(main(), backend)


def test_create_connection_ipv6_4tuple_local_addr(backend):
    async def main():
        loop = asyncio.get_running_loop()
        try:
            server = await loop.create_server(Recorder, "::1", 0)
        except OSError:
            pytest.skip("IPv6 loopback unavailable")
        port = server.sockets[0].getsockname()[1]
        try:
            t, p = await loop.create_connection(
                Recorder, "::1", port, family=socket.AF_INET6, local_addr=("::1", 0, 0, 0)
            )
            t.write(b"v6")
            await settle()
            t.close()
            await p.lost
        finally:
            server.close()
            await server.wait_closed()

    run(main(), backend)


def test_duplicate_unix_server_preserves_live_socket_and_path(backend):
    async def main():
        loop = asyncio.get_running_loop()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "s.sock")
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.bind(path)
            sock.setblocking(False)
            srv_protos = []

            def srv_factory():
                p = Recorder()
                srv_protos.append(p)
                return p

            s1 = await loop.create_unix_server(srv_factory, sock=sock)
            try:
                with pytest.raises(RuntimeError, match="used by a transport or a server"):
                    await loop.create_unix_server(Recorder, sock=sock)
                assert os.path.exists(path), "duplicate create_unix_server unlinked live socket path"
                assert sock.fileno() >= 0 and not sock._closed
                # Original server still accepts connections.
                t, p = await loop.create_unix_connection(Recorder, path)
                t.write(b"still alive")
                await settle()
                t.close()
                await p.lost
                await asyncio.wait_for(srv_protos[0].lost, 5)
                assert bytes(srv_protos[0].data) == b"still alive"
            finally:
                s1.close()
                await s1.wait_closed()

    run(main(), backend)


def test_duplicate_tcp_server_and_transport_preserve_live_socket(backend):
    async def main():
        loop = asyncio.get_running_loop()
        lsock = socket.create_server((HOST, 0))
        lsock.setblocking(False)
        s1 = await loop.create_server(Recorder, sock=lsock)
        try:
            with pytest.raises(RuntimeError, match="used by a transport or a server"):
                await loop.create_server(Recorder, sock=lsock)
            assert lsock.fileno() >= 0 and not lsock._closed
            with pytest.raises(RuntimeError, match="used by a transport or a server"):
                await loop.create_connection(Recorder, sock=lsock)
            assert lsock.fileno() >= 0 and not lsock._closed
            # Original server still works.
            port = lsock.getsockname()[1]
            t, p = await loop.create_connection(Recorder, HOST, port)
            t.close()
            await p.lost
        finally:
            s1.close()
            await s1.wait_closed()

    run(main(), backend)


def test_run_until_complete_stopped_early_logs_no_pending_task_error(backend):
    loop = ringloop.new_event_loop(backend=backend)
    errors = []
    loop.set_exception_handler(lambda l, ctx: errors.append(ctx))

    async def waiter():
        loop.call_soon(loop.stop)
        await asyncio.sleep(10)

    try:
        with pytest.raises(RuntimeError, match="Event loop stopped before Future completed"):
            loop.run_until_complete(waiter())
    finally:
        loop.close()
    import gc
    gc.collect()
    assert not [e for e in errors if "Task was destroyed" in e.get("message", "")]


def test_sock_sendall_empty_validates_ssl_and_blocking(backend):
    async def main():
        loop = asyncio.get_running_loop()
        loop.set_debug(True)
        a, b = socket.socketpair()
        try:
            with pytest.raises(ValueError, match="non-blocking"):
                await loop.sock_sendall(a, b"")
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            ss = ctx.wrap_socket(a, do_handshake_on_connect=False)
            ss.setblocking(False)
            with pytest.raises(TypeError, match="SSLSocket"):
                await loop.sock_sendall(ss, b"")
        finally:
            a.close()
            b.close()

    run(main(), backend)


# -- extras.py fixes ---------------------------------------------------------

def test_write_pipe_resume_writing_writes_and_closes(backend):
    async def main():
        loop = asyncio.get_running_loop()
        r_fd, w_fd = os.pipe()
        r_file = os.fdopen(r_fd, "rb", 0)
        w_file = os.fdopen(w_fd, "wb", 0)
        tail = b"Z" * 131072
        received = bytearray()
        done = loop.create_future()

        class Reader(asyncio.Protocol):
            def data_received(self, data):
                received.extend(data)

            def connection_lost(self, exc):
                if not done.done():
                    done.set_result(exc)

        class Writer(asyncio.Protocol):
            def __init__(self):
                self.resumed = False
                self.lost = loop.create_future()

            def connection_made(self, transport):
                self.transport = transport

            def resume_writing(self):
                if not self.resumed:
                    self.resumed = True
                    # Write more blocking data and close immediately inside resume_writing.
                    self.transport.write(tail)
                    self.transport.close()

            def connection_lost(self, exc):
                if not self.lost.done():
                    self.lost.set_result(exc)

        rt, _ = await loop.connect_read_pipe(Reader, r_file)
        wt, wp = await loop.connect_write_pipe(Writer, w_file)
        rt.pause_reading()
        wt.set_write_buffer_limits(high=1024, low=512)
        first = b"A" * 262144
        wt.write(first)
        assert wt.get_write_buffer_size() > 0
        rt.resume_reading()
        await asyncio.wait_for(asyncio.gather(done, wp.lost), 10)
        assert bytes(received) == first + tail

    run(main(), backend)


def test_process_transport_close_after_loop_closed_kills_child(backend):
    loop = ringloop.new_event_loop(backend=backend)
    transport, _ = loop.run_until_complete(
        loop.subprocess_exec(asyncio.SubprocessProtocol, sys.executable, "-c", "import time; time.sleep(60)")
    )
    pid = transport.get_pid()
    loop.close()
    # Must not raise RuntimeError("Event loop is closed"); must kill, reap, and close pidfd.
    transport.close()
    assert transport.get_returncode() is not None
    assert transport._proc.returncode is not None
    assert transport._pidfd == -1
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_process_wait_cancel_does_not_leak_exit_waiters(backend):
    async def main():
        proc = await asyncio.create_subprocess_exec(sys.executable, "-c", "import time; time.sleep(60)")
        try:
            for _ in range(25):
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(proc.wait(), timeout=0.002)
            assert len(proc._transport._exit_waiters) == 0
        finally:
            proc.kill()
            await proc.wait()

    run(main(), backend)


# -- _core.pyx fixes ---------------------------------------------------------

def test_writelines_rollback_after_reentrant_close_and_write_eof(backend):
    async def main():
        loop = asyncio.get_running_loop()
        # Case 1: re-entrant close() then generator raises -> must still call connection_lost
        # and not spin epoll.
        s1, s2 = _tcp_pair()
        t, p = await loop.create_connection(Recorder, sock=s1)

        def bad_close():
            yield b"partial"
            t.close()
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            t.writelines(bad_close())
        s2.sendall(b"trigger")
        await asyncio.wait_for(p.lost, 5)
        s2.close()

        # Case 2: re-entrant write_eof() then generator raises -> must send SHUT_WR.
        s1, s2 = _tcp_pair()
        t, p = await loop.create_connection(Recorder, sock=s1)

        def bad_eof():
            yield b"partial"
            t.write_eof()
            raise RuntimeError("boom2")

        with pytest.raises(RuntimeError, match="boom2"):
            t.writelines(bad_eof())
        await settle()
        s2.settimeout(2)
        assert s2.recv(16) == b""  # peer sees EOF (SHUT_WR)
        t.close()
        await asyncio.wait_for(p.lost, 5)
        s2.close()

    run(main(), backend)


def test_writelines_direct_sendmsg_large_tuple_and_list(backend):
    async def main():
        loop = asyncio.get_running_loop()
        for container in (tuple, list):
            s1, s2 = _tcp_pair()
            t_srv, p_srv = await loop.create_connection(Recorder, sock=s1)
            t_cli, p_cli = await loop.create_connection(Recorder, sock=s2)
            pieces = container([b"H1\r\n", b"H2\r\n", b"X" * 32768, b"", b"Y" * 65536, b"END"])
            expected = b"".join(pieces)
            t_cli.write(b"PRE")
            t_cli.writelines(pieces)
            t_cli.write_eof()
            await asyncio.wait_for(p_srv.eof, 5)
            assert bytes(p_srv.data) == b"PRE" + expected
            t_srv.close()
            t_cli.close()
            await asyncio.gather(p_srv.lost, p_cli.lost)

    run(main(), backend)


def test_takeover_closing_transport_fd_keeps_new_transport_alive(backend):
    async def main():
        loop = asyncio.get_running_loop()
        s1, s2 = _tcp_pair()
        t1, p1 = await loop.create_connection(Recorder, sock=s1)
        await settle()
        raw_fd = s1.detach()
        t1.close()  # lost_scheduled=True, _call_connection_lost not yet run
        s1_new = socket.socket(fileno=raw_fd)
        s1_new.setblocking(False)
        t2, p2 = await loop.create_connection(Recorder, sock=s1_new)
        await asyncio.wait_for(p1.lost, 5)
        # t2 must still receive and send cleanly after t1 finishes closing.
        s2.sendall(b"after takeover")
        t2.write(b"reply")
        await settle()
        assert bytes(p2.data) == b"after takeover"
        s2.settimeout(2)
        assert s2.recv(64) == b"reply"
        t2.close()
        await asyncio.wait_for(p2.lost, 5)
        s2.close()

    run(main(), backend)


def test_cross_thread_stop_never_stops_subsequent_run(backend):
    loop = ringloop.new_event_loop(backend=backend)
    try:
        for _ in range(30):
            in_batch = threading.Event()
            stop_posted = threading.Event()

            def stopper():
                in_batch.wait()
                # Posted while the loop is actively running batch (before trigger calls stop()).
                loop.stop()
                stop_posted.set()

            th = threading.Thread(target=stopper)
            th.start()

            def trigger():
                in_batch.set()
                stop_posted.wait(5)
                # Loop thread stops on the same turn, leaving the cross-thread stop handle in inbox.
                loop.stop()

            loop.call_soon(trigger)
            loop.run_forever()
            th.join(5)
            # Subsequent run_until_complete must finish normally, never stopped by the stale inbox handle.
            assert loop.run_until_complete(asyncio.sleep(0.001, "ok")) == "ok"
    finally:
        loop.close()


def test_buffered_get_buffer_switches_protocol(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        for use_tls in (False, True):
            got = bytearray()
            done = loop.create_future()

            class PlainTarget(asyncio.Protocol):
                def data_received(self, data):
                    got.extend(data)
                    if bytes(got) == b"switch-payload" and not done.done():
                        done.set_result(None)

            class SwitchingBuffered(asyncio.BufferedProtocol):
                def connection_made(self, transport):
                    self.transport = transport

                def get_buffer(self, sizehint):
                    self.transport.set_protocol(PlainTarget())
                    return bytearray(16)

                def buffer_updated(self, nbytes):
                    raise AssertionError("old protocol must not receive buffer_updated")

            if use_tls:
                server, port = await serve(SwitchingBuffered, ssl=server_ctx)
                t_cli, p_cli = await loop.create_connection(
                    Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
                )
            else:
                server, port = await serve(SwitchingBuffered)
                t_cli, p_cli = await loop.create_connection(Recorder, HOST, port)
            try:
                t_cli.write(b"switch-payload")
                await asyncio.wait_for(done, 5)
                assert bytes(got) == b"switch-payload"
            finally:
                t_cli.close()
                server.close()
                await server.wait_closed()

    run(main(), backend)


def test_tls_callback_ssl_exception_not_swallowed_and_buffers_drained(backend, tls):
    server_ctx, client_ctx = tls

    async def main():
        loop = asyncio.get_running_loop()
        for exc_cls in (ssl.SSLZeroReturnError, ssl.SSLWantReadError):
            srv_protos = []

            class RaisingProto(Recorder):
                def data_received(self, data):
                    raise exc_cls("user raised")

            def srv_factory():
                p = RaisingProto()
                srv_protos.append(p)
                return p

            server, port = await serve(srv_factory, ssl=server_ctx)
            t_cli, p_cli = await loop.create_connection(
                Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
            )
            try:
                t_cli.write(b"hello")
                await asyncio.wait_for(p_cli.lost, 5)
                srv_exc = await asyncio.wait_for(srv_protos[0].lost, 5)
                assert isinstance(srv_exc, exc_cls)
                assert t_cli.get_write_buffer_size() == 0
            finally:
                server.close()
                await server.wait_closed()

    run(main(), backend)


def test_tls_bulk_non_buffered_and_non_contiguous_memoryview(backend, tls):
    server_ctx, client_ctx = tls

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
            # Non-contiguous memoryview raises BufferError without killing the connection.
            mv = memoryview(b"abcdef")[::2]
            with pytest.raises(BufferError):
                t_cli.write(mv)
            assert not t_cli.is_closing()

            # Bulk non-buffered transfer spanning multiple 64 KiB scratch fills + small writes.
            payload = os.urandom(200_000) + b"tail"
            t_cli.write(payload)
            t_cli.close()
            await asyncio.wait_for(p_cli.lost, 5)
            await asyncio.wait_for(srv_protos[0].lost, 5)
            assert bytes(srv_protos[0].data) == payload
        finally:
            if not t_cli.is_closing():
                t_cli.close()
            server.close()
            await server.wait_closed()

    run(main(), backend)


def test_tls_limits_before_connection_made(backend, tls):
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    from ringloop.tls import SSLTransport

    _, client_ctx = tls
    loop = ringloop.new_event_loop(backend=backend)
    try:
        t = SSLTransport(loop, asyncio.Protocol(), client_ctx, server_hostname="localhost")
        t.set_write_buffer_limits(high=8192, low=2048)
        assert t.get_write_buffer_limits() == (2048, 8192)
        with pytest.raises(ValueError):
            t.set_write_buffer_limits(high=100, low=200)
    finally:
        loop.close()


def test_numeric_addrinfo_strict_validation():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    from ringloop._core import numeric_addrinfo

    assert numeric_addrinfo("127.0.0.1", 80, 0, socket.SOCK_STREAM, socket.IPPROTO_UDP) is None
    assert numeric_addrinfo("127.0.0.1", 80, 0, socket.SOCK_DGRAM, socket.IPPROTO_TCP) is None
    assert numeric_addrinfo("127.0.0.1", True, 0, socket.SOCK_STREAM, 0) is None
    assert numeric_addrinfo("127.0.0.1", 80.5, 0, socket.SOCK_STREAM, 0) is None
    assert numeric_addrinfo("127.0.0.1", " 80 ", 0, socket.SOCK_STREAM, 0) is None


def test_epoll_keyboard_interrupt_in_resume_writing_does_not_spin():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    code = textwrap.dedent("""
        import asyncio, socket, ringloop

        async def main():
            loop = asyncio.get_running_loop()
            srv = socket.create_server(("127.0.0.1", 0))
            cli = socket.create_connection(srv.getsockname())
            acc, _ = srv.accept()
            srv.close()
            cli.setblocking(False)
            acc.setblocking(False)
            raised = [False]

            class P(asyncio.Protocol):
                def connection_made(self, t):
                    self.t = t
                def resume_writing(self):
                    if not raised[0]:
                        raised[0] = True
                        raise KeyboardInterrupt()

            t, p = await loop.create_connection(P, sock=cli)
            t.set_write_buffer_limits(high=1024, low=256)
            # Fill kernel send buffer until pollout arms.
            while not t._protocol_paused:
                t.write(b"x" * 65536)
            # Drain peer in a thread so EPOLLOUT fires and triggers resume_writing -> KeyboardInterrupt.
            import threading
            def drain():
                acc.settimeout(2)
                try:
                    while acc.recv(65536):
                        pass
                except OSError:
                    pass
            th = threading.Thread(target=drain, daemon=True)
            th.start()
            return t, acc, th

        loop = ringloop.new_event_loop(backend="epoll")
        t, acc, th = loop.run_until_complete(main())
        try:
            loop.run_until_complete(asyncio.sleep(2))
        except KeyboardInterrupt:
            pass
        # Resume loop: must NOT spin on stale EPOLLOUT!
        before = loop._core.turns
        loop.run_until_complete(asyncio.sleep(0.15))
        turns = loop._core.turns - before
        t.close()
        acc.close()
        loop.run_until_complete(asyncio.sleep(0.02))
        loop.close()
        assert turns < 30, f"epoll spun after KeyboardInterrupt in resume_writing: {turns} turns"
    """)
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_python_m_ringloop_no_iowait_bit_matches_kernel():
    if not ringloop.NATIVE:
        pytest.skip("native extension only")
    loop = ringloop.new_event_loop()
    try:
        if loop.backend != "uring":
            pytest.skip("io_uring not available here")
        flags = loop._core._ring_flags()
        expected = "yes" if bool(flags[0] & (1 << 17)) else "no"
    finally:
        loop.close()
    proc = subprocess.run([sys.executable, "-m", "ringloop"], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stderr
    assert f"IORING_FEAT_NO_IOWAIT: {expected}" in proc.stdout
