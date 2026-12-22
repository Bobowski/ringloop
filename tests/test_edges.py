"""Arguments and states at the edge of the interface, where asyncio refuses
something or answers in a certain way. 1.1.0 did not."""

import asyncio
import gc
import os
import signal
import socket
import ssl
import subprocess
import sys
import weakref

import pytest

import ringloop

from .test_loop import HOST, Recorder, backend, run, settle, tls  # noqa: F401  (fixtures)
from .test_passed_sockets import is_open, stream_pair


# -- a host name with a NUL ----------------------------------------------------


@pytest.mark.parametrize("host", ["127.0.0.1\0.example.org", "localhost\0.example.org", b"127.0.0.1\0x"])
def test_a_host_is_not_cut_at_a_nul(backend, host):
    # getaddrinfo() would look up what stands before the NUL, and a program that
    # allows "*.example.org" would be led to 127.0.0.1.
    async def main():
        loop = asyncio.get_running_loop()
        with socket.create_server((HOST, 0)) as listener, socket.socket() as sock:
            sock.setblocking(False)
            port = listener.getsockname()[1]
            for attempt in (
                lambda: loop.create_connection(Recorder, host, port),
                lambda: loop.create_connection(Recorder, HOST, port, local_addr=(host, 0)),
                lambda: loop.create_server(Recorder, [host], 0),
                lambda: loop.create_datagram_endpoint(asyncio.DatagramProtocol, remote_addr=(host, port)),
                lambda: loop.sock_connect(sock, (host, port)),
            ):
                with pytest.raises(ValueError, match="null character"):
                    await attempt()

    run(main(), backend)


# -- an SSLSocket ----------------------------------------------------------------


def test_an_ssl_socket_is_refused(backend, tls):  # noqa: F811
    # The loop would write to its descriptor, past the TLS layer: in the clear.
    server_context, client_context = tls

    async def main():
        loop = asyncio.get_running_loop()

        def wrapped():
            ours, peer = socket.socketpair()
            sock = client_context.wrap_socket(ours, server_hostname="localhost", do_handshake_on_connect=False)
            sock.setblocking(False)
            return sock, peer

        with open(__file__, "rb") as file:
            for attempt in (
                lambda sock: loop.create_connection(Recorder, sock=sock),
                lambda sock: loop.create_unix_connection(Recorder, sock=sock),
                lambda sock: loop.connect_accepted_socket(Recorder, sock),
                lambda sock: loop.sock_recv(sock, 1),
                lambda sock: loop.sock_recv_into(sock, bytearray(1)),
                lambda sock: loop.sock_sendall(sock, b"x"),
                lambda sock: loop.sock_accept(sock),
                lambda sock: loop.sock_connect(sock, (HOST, 1)),
                lambda sock: loop.sock_sendfile(sock, file),
            ):
                sock, peer = wrapped()
                with sock, peer:
                    with pytest.raises(TypeError, match="SSLSocket"):
                        await attempt(sock)
                    assert is_open(sock.fileno())  # still the program's
                    peer.setblocking(False)
                    with pytest.raises(BlockingIOError):
                        peer.recv(1)
        with server_context.wrap_socket(socket.create_server((HOST, 0)), server_side=True) as listener:
            with pytest.raises(TypeError, match="SSLSocket"):
                await loop.create_server(Recorder, sock=listener)

    run(main(), backend)


# -- one transport per socket ------------------------------------------------------


@pytest.mark.parametrize("second", ["create_connection", "connect_accepted_socket", "tls"])
def test_a_second_transport_on_a_socket_is_refused(backend, tls, second):  # noqa: F811
    _, client_context = tls

    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = stream_pair("tcp")
        number = ours.fileno()
        transport, protocol = await loop.create_connection(Recorder, sock=ours)
        with pytest.raises(RuntimeError, match="is used by"):
            if second == "create_connection":
                await loop.create_connection(Recorder, sock=ours)
            elif second == "connect_accepted_socket":
                await loop.connect_accepted_socket(Recorder, ours)
            else:
                await loop.create_connection(Recorder, sock=ours, ssl=client_context, server_hostname="localhost")
        # The first one goes on, and closes the socket at its end.
        peer.sendall(b"for the first")
        await settle()
        assert bytes(protocol.data) == b"for the first"
        transport.write(b"answer")
        await settle()
        assert peer.recv(100) == b"answer"
        transport.close()
        await asyncio.wait_for(protocol.lost, 5)
        await settle()
        assert not is_open(number)
        assert peer.recv(1) == b""
        peer.close()

    run(main(), backend)


def test_a_transport_on_a_listening_socket_is_refused(backend):
    async def main():
        loop = asyncio.get_running_loop()
        listener = socket.create_server((HOST, 0))
        port = listener.getsockname()[1]
        async with await loop.create_server(Recorder, sock=listener):
            with pytest.raises(RuntimeError, match="is used by"):
                await loop.create_connection(Recorder, sock=listener)
            transport, protocol = await loop.create_connection(Recorder, HOST, port)  # it still accepts
            transport.close()
            await asyncio.wait_for(protocol.lost, 5)

    run(main(), backend)


def test_the_socket_of_a_closing_transport_may_be_taken_over(backend):
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = stream_pair("unix")
        transport, protocol = await loop.create_connection(Recorder, sock=ours)
        transport.close()
        again = socket.socket(fileno=ours.detach())
        transport, second = await loop.create_connection(Recorder, sock=again)
        await asyncio.wait_for(protocol.lost, 5)
        await settle()
        peer.sendall(b"for the second")
        await settle()
        assert bytes(second.data) == b"for the second"
        transport.close()
        peer.close()

    run(main(), backend)


# -- Happy Eyeballs ------------------------------------------------------------------


@pytest.mark.parametrize("all_errors", [False, True])
def test_a_race_that_ends_without_an_oserror(backend, all_errors):
    async def main():
        with pytest.raises(TimeoutError, match="create_connection failed"):
            await asyncio.get_running_loop().create_connection(
                Recorder, HOST, 70000, happy_eyeballs_delay=0.1, all_errors=all_errors)

    run(main(), backend)


# -- subprocesses ----------------------------------------------------------------------


@pytest.mark.parametrize("pidfd", [True, False])
def test_an_exit_status_somebody_else_took_is_no_success(backend, monkeypatch, pidfd):
    if not pidfd:
        def refuse(*args):
            raise OSError(24, "Too many open files")
        monkeypatch.setattr(os, "pidfd_open", refuse)

    async def main():
        old = signal.signal(signal.SIGCHLD, signal.SIG_IGN)  # the kernel reaps children itself
        try:
            for command in ("exit 3", "sleep 0.1; exit 3"):
                process = await asyncio.create_subprocess_shell(command)
                assert await asyncio.wait_for(process.wait(), 10) == 255
        finally:
            signal.signal(signal.SIGCHLD, old)
        process = await asyncio.create_subprocess_shell("exit 3")
        assert await asyncio.wait_for(process.wait(), 10) == 3

    run(main(), backend)


def test_signals_to_a_child_that_has_exited(backend):
    """Nothing happens while a grandchild holds a pipe; ProcessLookupError after
    connection_lost()."""
    program = ("import os, sys\n"
               "if os.fork() == 0:\n"
               "    sys.stdin.read()\n"
               "    os._exit(0)\n"
               "os._exit(7)\n")

    async def main():
        loop = asyncio.get_running_loop()
        exited, lost = loop.create_future(), loop.create_future()

        class Protocol(asyncio.SubprocessProtocol):
            def process_exited(self):
                exited.set_result(None)

            def connection_lost(self, exc):
                lost.set_result(None)

        transport, _ = await loop.subprocess_exec(Protocol, sys.executable, "-c", program, stderr=subprocess.DEVNULL)
        await asyncio.wait_for(exited, 20)
        assert transport.get_returncode() == 7 and not lost.done()
        for send in (transport.kill, transport.terminate, lambda: transport.send_signal(0)):
            send()
        transport.get_pipe_transport(0).close()
        await asyncio.wait_for(lost, 20)
        for send in (transport.kill, transport.terminate, lambda: transport.send_signal(0)):
            with pytest.raises(ProcessLookupError):
                send()
        process = await asyncio.create_subprocess_exec("/bin/sleep", "30")
        process.kill()
        assert await asyncio.wait_for(process.wait(), 10) == -signal.SIGKILL
        with pytest.raises(ProcessLookupError):
            process.kill()

    run(main(), backend)


# -- run_until_complete() ----------------------------------------------------------------


@pytest.mark.parametrize("how", ["interrupt", "stop"])
def test_a_run_that_ends_as_its_future_completes_does_not_stop_the_next(backend, how):
    # asyncio did the same until gh-158406. After Ctrl-C, asyncio.run()
    # could raise a RuntimeError and leave out a part of its cleanup.
    def interrupt():
        raise KeyboardInterrupt

    loop = ringloop.new_event_loop(backend=backend)
    try:
        async def main():
            loop.call_soon(interrupt) if how == "interrupt" else loop.stop()
            return 1

        async def later():
            await asyncio.sleep(0.01)
            return 2

        if how == "interrupt":
            with pytest.raises(KeyboardInterrupt):
                loop.run_until_complete(main())
        else:
            assert loop.run_until_complete(main()) == 1
        assert loop.run_until_complete(later()) == 2
    finally:
        loop.close()


# -- what Python 3.14.11 changed in asyncio --------------------------------------


@pytest.mark.parametrize("secure", [False, True], ids=["tcp", "tls"])
def test_a_server_closed_by_the_factory_drops_the_connection(backend, tls, secure):  # noqa: F811
    async def main():
        loop = asyncio.get_running_loop()
        problems = []
        loop.set_exception_handler(lambda loop, context: problems.append(context))
        made = []

        def factory():
            server.close()
            protocol = Recorder()
            made.append(protocol)
            return protocol

        server = await loop.create_server(factory, HOST, 0, ssl=tls[0] if secure else None)
        with socket.socket() as sock:
            sock.setblocking(False)
            await loop.sock_connect(sock, server.sockets[0].getsockname())
            assert await asyncio.wait_for(loop.sock_recv(sock, 1), 10) == b""
        await asyncio.wait_for(server.wait_closed(), 10)
        assert [protocol.events for protocol in made] == [[]]
        assert not problems
        assert loop._core.live_count() == 0

    run(main(), backend)


def test_a_transport_that_has_ended_does_not_keep_the_ssl_context(backend, tls):  # noqa: F811
    async def main():
        loop = asyncio.get_running_loop()
        server = await loop.create_server(Recorder, HOST, 0, ssl=tls[0])
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE

        class Client(Recorder):
            seen = None

            def connection_lost(self, exc):
                self.seen = transport.get_extra_info("ssl_object")  # still there
                super().connection_lost(exc)

        transport, protocol = await loop.create_connection(
            Client, *server.sockets[0].getsockname(), ssl=context)
        assert transport.get_extra_info("sslcontext") is context
        transport.write(b"x")
        transport.close()
        while protocol.seen is None:
            await asyncio.sleep(0.01)
        await settle()
        protocol.seen = None
        assert transport.get_extra_info("ssl_object") is None
        assert transport.get_extra_info("sslcontext") is None
        assert transport.get_extra_info("cipher")
        transport.write(b"x")  # nothing happens
        transport.close()
        transport.abort()
        context = weakref.ref(context)
        gc.collect()
        assert context() is None
        server.close()

    run(main(), backend)
