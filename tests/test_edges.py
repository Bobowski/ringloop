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
