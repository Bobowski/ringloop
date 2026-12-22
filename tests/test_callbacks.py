"""Where callbacks run, and what is left when one of them raises."""

import asyncio
import contextvars
import os
import signal
import socket

import pytest

from .test_loop import HOST, Recorder, backend, run  # noqa: F401  (fixture)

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
