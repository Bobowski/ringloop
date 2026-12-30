"""Differential 1:1:1 behavioral parity tests across Linux io_uring, Linux epoll,
and stdlib asyncio (used on macOS and Windows fallback)."""

import array
import asyncio
import logging
import os
import socket
import ssl
import sys
import warnings

import pytest

import ringloop
from .test_loop import HOST, Recorder, tls  # noqa: F401


def _make_loop(kind: str):
    if kind == "asyncio":
        return asyncio.new_event_loop()
    if not ringloop.NATIVE:
        pytest.skip("native ringloop engine requires Linux")
    if kind == "uring":
        from ringloop._core import uring_probe

        if uring_probe() is not None:
            pytest.skip("io_uring not available here")
    return ringloop.new_event_loop(backend=kind)


@pytest.fixture(params=["uring", "epoll", "asyncio"])
def loop_kind(request):
    return request.param


def test_p2_closed_loop_backend_does_not_allocate_ring():
    if not ringloop.NATIVE:
        pytest.skip("native ringloop engine requires Linux")
    for b in ("uring", "epoll", "auto"):
        fds_before = len(os.listdir("/proc/self/fd"))
        loop = ringloop.new_event_loop(backend=b)
        loop.close()
        assert loop._core._ring_flags() is None
        got = loop.backend
        assert got in ("uring", "epoll")
        assert loop._core._ring_flags() is None
        assert len(os.listdir("/proc/self/fd")) == fds_before


def test_p3_loop_rejects_non_string_and_falsy_backends():
    if not ringloop.NATIVE:
        pytest.skip("native ringloop engine requires Linux")
    for bad in (123, 0, False, [], object()):
        with pytest.raises(ValueError, match="unknown ringloop backend"):
            ringloop.Loop(backend=bad)


def test_p5_add_reader_writer_return_none_and_bad_fileobj_raises_value_error(loop_kind):
    if loop_kind == "asyncio" and sys.platform == "win32":
        pytest.skip("Windows ProactorEventLoop does not implement add_reader/remove_reader")

    class BadFileno:
        def fileno(self):
            return "not-an-int"

    loop = _make_loop(loop_kind)
    a, b = socket.socketpair()
    try:
        assert loop.add_reader(a, lambda: None) is None
        assert loop.add_writer(a, lambda: None) is None
        assert loop.remove_reader(a) is True
        assert loop.remove_writer(a) is True
        for bad in ("bad", None, BadFileno(), -1):
            with pytest.raises(ValueError):
                loop.add_reader(bad, lambda: None)
            with pytest.raises(ValueError):
                loop.remove_reader(bad)
            with pytest.raises(ValueError):
                loop.add_writer(bad, lambda: None)
            with pytest.raises(ValueError):
                loop.remove_writer(bad)
    finally:
        a.close()
        b.close()
        loop.close()


def test_p6_tls_eof_received_true_logs_warning_not_exception_handler(loop_kind, tls, caplog):
    server_ctx, client_ctx = tls
    loop = _make_loop(loop_kind)
    handler_calls = []
    loop.set_exception_handler(lambda _, ctx: handler_calls.append(ctx))

    class KeepOpen(Recorder):
        def eof_received(self):
            super().eof_received()
            return True

    async def main():
        srv = await loop.create_server(KeepOpen, HOST, 0, ssl=server_ctx)
        port = srv.sockets[0].getsockname()[1]
        t, p = await loop.create_connection(
            Recorder, HOST, port, ssl=client_ctx, server_hostname="localhost"
        )
        t.close()
        await asyncio.wait_for(p.lost, 5)
        await asyncio.sleep(0.05)
        srv.close()
        await srv.wait_closed()

    try:
        with caplog.at_level(logging.WARNING, logger="asyncio"):
            loop.run_until_complete(main())
        assert handler_calls == [], handler_calls
        assert any("returning true from eof_received()" in rec.getMessage() for rec in caplog.records)
    finally:
        loop.close()


def test_p7_handle_isinstance_and_timer_handle_comparisons(loop_kind):
    loop = _make_loop(loop_kind)
    std_loop = asyncio.new_event_loop()
    try:
        def cb1():
            pass

        def cb2():
            pass

        h = loop.call_soon(cb1)
        t = loop.time() + 10.0
        th1 = loop.call_at(t, cb1)
        th2 = loop.call_at(t, cb1)
        th3 = loop.call_at(t, cb2)
        th_later = loop.call_at(t + 1.0, cb1)

        assert isinstance(h, asyncio.Handle)
        assert not isinstance(h, asyncio.TimerHandle)
        assert isinstance(th1, asyncio.Handle)
        assert isinstance(th1, asyncio.TimerHandle)
        assert hash(th1) == hash(t)
        assert th1 == th2
        assert not (th1 < th2)
        assert th1 <= th2 and th1 >= th2
        assert th1 != th3
        assert not (th1 <= th3) and not (th1 >= th3)
        assert th1 < th_later and th_later > th1

        # Cross-comparison against stdlib asyncio.TimerHandle.
        std_th_same = std_loop.call_at(t, cb1)
        std_th_later = std_loop.call_at(t + 1.0, cb1)
        assert th1 == std_th_same
        assert std_th_same == th1
        assert th1 < std_th_later
        assert std_th_later > th1

        # Cancelled state participates in equality.
        th2.cancel()
        assert th1 != th2
        assert th1 != std_th_same or not th1.cancelled()
        h.cancel()
        th1.cancel()
        th3.cancel()
        th_later.cancel()
        std_th_same.cancel()
        std_th_later.cancel()
    finally:
        loop.close()
        std_loop.close()


def test_p8_connect_accepted_socket_ssl_true_raises_value_error(loop_kind):
    loop = _make_loop(loop_kind)
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    try:
        with pytest.raises(ValueError, match="Server side SSL needs a valid SSLContext"):
            loop.run_until_complete(loop.connect_accepted_socket(Recorder, a, ssl=True))
    finally:
        a.close()
        b.close()
        loop.close()


def test_p10_transport_write_type_checks_match_asyncio(loop_kind, tls):
    server_ctx, client_ctx = tls
    loop = _make_loop(loop_kind)

    async def main():
        for use_ssl in (False, True):
            sctx = server_ctx if use_ssl else None
            cctx = client_ctx if use_ssl else None
            srv = await loop.create_server(Recorder, HOST, 0, ssl=sctx)
            port = srv.sockets[0].getsockname()[1]
            t, p = await loop.create_connection(
                Recorder, HOST, port, ssl=cctx,
                server_hostname="localhost" if use_ssl else None,
            )
            with pytest.raises(TypeError):
                t.write(array.array("I", [1, 2]))
            t.close()
            with pytest.raises(TypeError):
                t.write("not-bytes")
            await asyncio.wait_for(p.lost, 5)
            srv.close()
            await srv.wait_closed()

    try:
        loop.run_until_complete(main())
    finally:
        loop.close()


def test_l1_b4_closed_loop_reader_writer_parity(loop_kind):
    if loop_kind == "asyncio" and sys.platform == "win32":
        pytest.skip("Windows ProactorEventLoop does not implement add_reader/remove_reader")
    loop = _make_loop(loop_kind)
    s1, s2 = socket.socketpair()
    s1.setblocking(False)
    s2.setblocking(False)
    closed_sock, peer = socket.socketpair()
    closed_sock.close()
    peer.close()
    loop.close()
    try:
        assert loop.remove_reader(closed_sock) is False
        assert loop.remove_writer(closed_sock) is False
        assert loop.remove_reader(-1) is False
        assert loop.remove_writer(-1) is False
        for fd in (closed_sock, -1):
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                loop.add_reader(fd, lambda: None)
            with pytest.raises(RuntimeError, match="Event loop is closed"):
                loop.add_writer(fd, lambda: None)
        loop.set_debug(True)
        with pytest.raises(RuntimeError, match="Event loop is closed"):
            loop.add_reader(s1, 123)
        with pytest.raises(RuntimeError, match="Event loop is closed"):
            loop.add_writer(s1, 123)
    finally:
        s1.close()
        s2.close()


def test_l2_b6_sock_recv_nbytes_kwarg(loop_kind):
    if loop_kind == "asyncio":
        pytest.skip("CPython BaseSelectorEventLoop uses 'n' while AbstractEventLoop/typeshed use 'nbytes'")
    loop = _make_loop(loop_kind)
    a, b = socket.socketpair()
    a.setblocking(False)
    b.setblocking(False)
    try:
        async def main():
            await loop.sock_sendall(a, b"hello")
            assert await loop.sock_recv(b, nbytes=16) == b"hello"

        loop.run_until_complete(main())
    finally:
        a.close()
        b.close()
        loop.close()
