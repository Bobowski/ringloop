"""Arguments and states at the edge of the interface, where asyncio refuses
something or answers in a certain way. Each of these differed in 1.1.0."""

import asyncio
import os
import signal
import socket
import ssl
import subprocess
import sys

import pytest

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


# -- Happy Eyeballs ------------------------------------------------------------------


@pytest.mark.parametrize("all_errors", [False, True])
def test_a_race_that_ends_without_an_oserror(backend, all_errors):
    async def main():
        with pytest.raises(TimeoutError, match="create_connection failed"):
            await asyncio.get_running_loop().create_connection(
                Recorder, HOST, 70000, happy_eyeballs_delay=0.1, all_errors=all_errors)

    run(main(), backend)
