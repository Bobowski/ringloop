"""Where callbacks run, and what is left when one of them raises."""

import asyncio
import contextlib
import contextvars
import os
import signal
import socket
import time

import pytest

import ringloop

from .test_bulk_input import tcp_pair
from .test_loop import HOST, Recorder, backend, run, tls  # noqa: F401  (fixtures)

VAR = contextvars.ContextVar("VAR", default="nobody")


@pytest.mark.parametrize("raises", [False, True])
def test_resume_writing_at_the_end_of_a_turn_has_a_context(backend, raises):
    # data_received() fills the socket, the peer reads before the turn ends,
    # and the flush at the end of the turn finds room.
    seen = []

    class Server(Recorder):
        def connection_made(self, transport):
            super().connection_made(transport)
            VAR.set("connection")

        def data_received(self, data):
            while not seen:
                self.transport.writelines([bytes(30_000), bytes(5_000)])
            peer.setblocking(False)
            drain()

        def pause_writing(self):
            seen.append(("pause", VAR.get()))

        def resume_writing(self):
            seen.append(("resume", VAR.get()))
            if raises:
                raise ZeroDivisionError

    def drain():
        try:
            while peer.recv(1 << 20):
                pass
        except BlockingIOError:
            pass

    async def main():
        nonlocal peer
        errors = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda loop, context: errors.append((type(context["exception"]), VAR.get())))
        server = await loop.create_server(Server, HOST, 0)
        peer = socket.create_connection(server.sockets[0].getsockname())
        peer.sendall(b"go")
        async with asyncio.timeout(10):
            while len(seen) < 2:
                await asyncio.sleep(0.005)
                if seen:
                    drain()
        assert seen[:2] == [("pause", "connection"), ("resume", "connection")]
        assert errors == ([(ZeroDivisionError, "connection")] if raises else [])
        peer.close()
        server.close()

    peer = None
    run(main(), backend)


def test_a_signal_handler_runs_in_the_context_it_was_added_in(backend):
    async def main():
        loop = asyncio.get_running_loop()
        seen = []

        async def add(name, sig):
            VAR.set(name)
            loop.add_signal_handler(sig, lambda: seen.append((sig, VAR.get())))

        async def kill(*sigs):
            seen.clear()
            for sig in sigs:
                os.kill(os.getpid(), sig)
            async with asyncio.timeout(10):
                while len(seen) < len(sigs):
                    await asyncio.sleep(0.001)
            return sorted(seen)

        one, two = sorted((signal.SIGUSR1, signal.SIGUSR2))
        try:
            await asyncio.create_task(add("first", one))
            await asyncio.create_task(add("second", two))
            assert await kill(one, two) == [(one, "first"), (two, "second")]
            await asyncio.create_task(add("third", one))  # replaces the first
            assert await kill(one, two) == [(one, "third"), (two, "second")]
        finally:
            loop.remove_signal_handler(one)
            loop.remove_signal_handler(two)

    run(main(), backend)


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("before", ["nothing", "paused", "output waiting", "bulk input"])
def test_an_interrupt_in_eof_received(backend, before, interrupt):
    # The connection must still end when the program runs the loop again.
    class Protocol(Recorder):
        ends = 0

        def eof_received(self):
            self.ends += 1
            if self.ends == 1:
                raise interrupt

    async def begin():
        transport, protocol = await loop.create_connection(Protocol, sock=ours)
        size = 0
        if before == "bulk input":
            ours.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
            size = 3_000_000
            for _ in range(size // 100_000):
                await loop.run_in_executor(None, peer.sendall, bytes(100_000))
        elif before == "output waiting":
            transport.write(bytes(8_000_000))
        elif before == "paused":
            await asyncio.sleep(0.01)
            transport.pause_reading()
            size = 5
            peer.sendall(b"input")
        peer.shutdown(socket.SHUT_WR)
        if before == "paused":
            await asyncio.sleep(0.02)
            transport.resume_reading()
        await asyncio.sleep(0.05)  # the interrupt comes meanwhile
        return protocol, size

    ours, peer = tcp_pair()
    ours.setblocking(False)
    loop = ringloop.new_event_loop(backend=backend)
    interrupts = []

    def run_on(future):
        while not future.done():
            guard = loop.call_later(10, loop.stop)
            try:
                loop.run_until_complete(future)
            except interrupt as exc:
                interrupts.append(exc)
            finally:
                guard.cancel()
        return future.result()

    protocol, size = run_on(loop.create_task(begin()))
    if before == "output waiting":
        def drain():
            while peer.recv(1 << 20):
                pass
        reader = loop.run_in_executor(None, drain)
    run_on(protocol.lost)
    if before == "output waiting":
        run_on(reader)
    assert len(interrupts) == 1
    assert protocol.ends == 2
    assert len(protocol.data) == size
    peer.close()
    loop.close()


@pytest.mark.parametrize("size", [0, 5_000_000])
@pytest.mark.parametrize("paused_before", [False, True])
@pytest.mark.parametrize("secure", [False, True])
def test_pause_reading_after_close(backend, tls, secure, paused_before, size):  # noqa: F811
    # Flow control may not know that the connection closes. Over TLS the
    # peer's goodbye is still to be read, else the end waits for the timeout.
    class Server(Recorder):
        def data_received(self, data):
            if paused_before:
                self.transport.pause_reading()
            self.transport.write(bytes(size))
            self.transport.close()
            self.transport.pause_reading()
            asyncio.get_running_loop().call_later(0.02, self.transport.pause_reading)

        def connection_lost(self, exc):
            ended.set_result(exc)

    async def main():
        nonlocal ended
        loop = asyncio.get_running_loop()
        ended = loop.create_future()
        server = await loop.create_server(Server, HOST, 0, ssl=tls[0] if secure else None)
        transport, protocol = await loop.create_connection(
            Recorder, *server.sockets[0].getsockname(),
            ssl=tls[1] if secure else None, server_hostname="localhost" if secure else None)
        transport.write(b"x")
        if size:
            transport.pause_reading()
            await asyncio.sleep(0.05)
            transport.resume_reading()
        assert await asyncio.wait_for(ended, 20) is None
        await asyncio.wait_for(protocol.lost, 20)
        assert len(protocol.data) == size
        server.close()

    ended = None
    run(main(), backend)


def test_nothing_scheduled_runs_in_a_forked_child(backend):
    # The fork happens inside the I/O part of a turn, with a timer due.
    # Run in a fresh single-threaded subprocess so fork() never inherits threads.
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent(f"""
        import asyncio, os, socket, time, ringloop
        srv = socket.create_server(("127.0.0.1", 0))
        ours = socket.create_connection(srv.getsockname())
        peer, _ = srv.accept()
        srv.close()
        ours.setblocking(False)
        ran = []
        pids = []

        class Protocol(asyncio.Protocol):
            def data_received(self, data):
                loop.call_soon(ran.append, "call_soon")
                time.sleep(0.03)
                pids.append(os.fork())

        loop = ringloop.new_event_loop(backend={backend!r})
        parent = os.getpid()
        try:
            loop.run_until_complete(loop.create_connection(Protocol, sock=ours))
            peer.sendall(b"x")
            loop.call_later(0.02, ran.append, "timer")
            loop.call_later(0.05, loop.stop)
            loop.run_forever()
        finally:
            if os.getpid() != parent:
                os._exit(len(ran))
        _, status = os.waitpid(pids[0], 0)
        assert os.waitstatus_to_exitcode(status) == 0
        assert ran == ["call_soon", "timer"], ran
        peer.close()
        loop.close()
    """)
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stdout + proc.stderr


@pytest.mark.parametrize("where", ["factory", "get_buffer", "resume_writing"])
def test_a_child_forked_in_a_callback_returns_from_it(backend, where):
    # The child's loop is closed and its receive buffers are gone: what called
    # the callback must not touch them any more.
    if where == "resume_writing" and backend == "epoll":
        pytest.skip("under epoll the last flush has no protocol to resume")
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent(f"""
        import asyncio, contextlib, os, socket, ringloop
        where = {where!r}
        parent = os.getpid()
        pids = []

        def fork(place):
            if place == where and not pids:
                pids.append(os.fork())

        class Protocol(asyncio.BufferedProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def get_buffer(self, sizehint):
                fork("get_buffer")
                return bytearray(100)

            def buffer_updated(self, nbytes):
                loop.stop()

            def resume_writing(self):
                fork("resume_writing")

        def factory():
            fork("factory")
            return Protocol()

        def fill_and_empty(transport, peer):
            transport.set_write_buffer_limits(1000, 1000)
            transport.write(b"x" * 1_000_000)
            while transport.get_write_buffer_size() > 1000:
                with contextlib.suppress(BlockingIOError):
                    while peer.recv(1 << 20):
                        pass
                transport.write(b"y")
            loop.stop()

        loop = ringloop.new_event_loop(backend={backend!r})
        try:
            server = loop.run_until_complete(loop.create_server(factory, "127.0.0.1", 0))
            peer = socket.create_connection(server.sockets[0].getsockname())
            if where == "resume_writing":
                ours, theirs = socket.socketpair()
                theirs.setblocking(False)
                transport, _ = loop.run_until_complete(loop.create_connection(Protocol, sock=ours))
                loop.call_soon(fill_and_empty, transport, theirs)
                loop.run_forever()
            else:
                peer.sendall(b"hello")
                loop.run_forever()
        finally:
            if os.getpid() != parent:
                os._exit(0)
        _, status = os.waitpid(pids[0], 0)
        assert os.waitstatus_to_exitcode(status) == 0
        server.close()
        peer.close()
        loop.close()
    """)
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_a_finalizer_may_change_the_watches_of_the_descriptor_being_removed(backend):
    # remove_reader() drops the last reference to the reader's object.
    ran = []

    class Watcher:
        def ready(self):
            pass

        def __del__(self):
            loop.remove_writer(ours)
            if readd:
                loop.add_reader(ours, ran.append, "new reader")

    loop = ringloop.new_event_loop(backend=backend)
    for readd in (False, True):
        ours, peer = socket.socketpair()
        loop.add_reader(ours, Watcher().ready)
        loop.add_writer(ours, ran.append, "writer")
        assert loop.remove_reader(ours)
        peer.send(b"x")
        loop.call_later(0.02, loop.stop)
        loop.run_forever()
        assert set(ran) == ({"new reader"} if readd else set())
        assert loop.remove_reader(ours) is readd
        ours.close()
        peer.close()
    loop.close()
