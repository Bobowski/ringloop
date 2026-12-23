"""A program that closes the socket it passed as `sock=` while the transport or
server still uses it: the descriptor number must not go to another file before
the transport is done with it, and it must be free afterwards."""

import _socket
import asyncio
import os
import socket

import pytest

from .test_bulk_input import tcp_pair
from .test_loop import HOST, Recorder, backend, run, settle, tls  # noqa: F401  (fixtures)


class Echo(Recorder):
    def data_received(self, data):
        self.transport.write(data)


def is_open(fd):
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


async def open_stream(kind, sock):
    loop = asyncio.get_running_loop()
    if kind == "accepted":
        return await loop.connect_accepted_socket(Recorder, sock)
    if kind == "unix":
        return await loop.create_unix_connection(Recorder, sock=sock)
    return await loop.create_connection(Recorder, sock=sock)


def stream_pair(kind):
    ours, peer = socket.socketpair() if kind == "unix" else tcp_pair()
    ours.setblocking(False)
    peer.settimeout(10)
    return ours, peer


@pytest.mark.parametrize("end", ["close", "abort", "peer"])
@pytest.mark.parametrize("kind", ["tcp", "unix", "accepted"])
def test_stream(backend, kind, end):
    async def main():
        ours, peer = stream_pair(kind)
        number = ours.fileno()
        with ours:
            transport, protocol = await open_stream(kind, ours)
            transport.write(b"one ")
        other, other_peer = socket.socketpair()
        assert number not in (other.fileno(), other_peer.fileno())
        transport.pause_reading()
        peer.sendall(b"for us")
        await settle()
        transport.resume_reading()
        await settle()
        assert protocol.data == b"for us"
        transport.write(b"two")
        await settle()
        assert peer.recv(100) == b"one two"
        if end == "peer":
            peer.close()
        else:
            getattr(transport, end)()
        await protocol.lost
        await settle()
        assert not is_open(number)
        assert ours._io_refs == 0
        for sock in (peer, other, other_peer):
            sock.close()

    run(main(), backend)


def test_tls(backend, tls):  # noqa: F811
    async def main():
        loop = asyncio.get_running_loop()
        server = await loop.create_server(Echo, HOST, 0, ssl=tls[0])
        ours = socket.create_connection(server.sockets[0].getsockname())
        number = ours.fileno()
        transport, protocol = await loop.create_connection(
            Recorder, sock=ours, ssl=tls[1], server_hostname="localhost")
        ours.close()
        other = socket.socketpair()
        assert number not in [sock.fileno() for sock in other]
        transport.write(b"for the server")
        async with asyncio.timeout(10):
            while protocol.data != b"for the server":
                await asyncio.sleep(0.001)
        transport.close()
        await protocol.lost
        await settle()
        assert not is_open(number)
        assert ours._io_refs == 0
        server.close()
        for sock in other:
            sock.close()

    run(main(), backend)


def test_makefile_still_counts(backend):
    async def main():
        ours, peer = stream_pair("unix")
        number = ours.fileno()
        with ours.makefile("rb"):
            transport, protocol = await open_stream("unix", ours)
            transport.close()
            await protocol.lost
            await settle()
            assert is_open(number)
        assert not is_open(number)
        peer.close()

    run(main(), backend)


def test_datagrams(backend):
    async def main():
        loop = asyncio.get_running_loop()
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind((HOST, 0))
        receiver.settimeout(10)
        ours = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        ours.bind((HOST, 0))
        ours.connect(receiver.getsockname())
        number = ours.fileno()
        transport, _ = await loop.create_datagram_endpoint(asyncio.DatagramProtocol, sock=ours)
        ours.close()
        other = socket.socketpair()
        assert number not in [sock.fileno() for sock in other]
        transport.sendto(b"for the receiver")
        assert receiver.recv(100) == b"for the receiver"
        transport.close()
        await settle()
        assert not is_open(number)
        for sock in (receiver, *other):
            sock.close()

    run(main(), backend)


def listening():
    sock = socket.socket()
    sock.bind((HOST, 0))
    return sock, sock.fileno(), sock.getsockname()


def refuses(address):
    try:
        socket.create_connection(address, timeout=5).close()
    except ConnectionRefusedError:
        return True
    return False


@pytest.mark.parametrize("started", [True, False])
@pytest.mark.parametrize("closed_first", [True, False])
def test_server(backend, closed_first, started):
    async def main():
        loop = asyncio.get_running_loop()
        ours, number, address = listening()
        server = await loop.create_server(Recorder, sock=ours, start_serving=started)
        if closed_first and started:
            ours.close()
            other = socket.socketpair()
            assert number not in [sock.fileno() for sock in other]
            for sock in other:
                sock.close()
            assert not refuses(address)
        server.close()
        await settle()
        assert refuses(address)
        ours.close()
        assert not is_open(number)

    run(main(), backend)


def test_two_loops_share_a_listening_socket(backend):
    import ringloop

    ours, number, address = listening()
    loops = [ringloop.new_event_loop(backend=backend) for _ in range(2)]
    servers = [loop.run_until_complete(loop.create_server(Recorder, sock=ours)) for loop in loops]
    servers[0].close()
    loops[0].close()
    assert is_open(number)
    assert not refuses(address)
    servers[1].close()
    loops[1].close()
    assert not is_open(number)
    assert refuses(address)


def test_a_second_server_on_the_same_socket_is_refused(backend):
    async def main():
        loop = asyncio.get_running_loop()
        ours, number, address = listening()
        server = await loop.create_server(Recorder, sock=ours)
        with pytest.raises(RuntimeError, match="is used by"):
            await loop.create_server(Recorder, sock=ours)
        transport, _ = await loop.create_connection(Recorder, *address)  # the first goes on
        await settle()
        assert len(server._clients) == 1
        transport.close()
        server.close()
        await settle()
        assert not is_open(number)
        assert refuses(address)
        again = await loop.create_server(Recorder, *address)
        assert not refuses(address)
        again.close()

    run(main(), backend)


def test_a_server_on_the_socket_of_a_transport_is_refused(backend):
    async def main():
        loop = asyncio.get_running_loop()
        ours, peer = stream_pair("tcp")
        transport, protocol = await open_stream("tcp", ours)
        with pytest.raises((OSError, RuntimeError)):
            await loop.create_server(Recorder, sock=ours)
        transport.write(b"still here")
        await settle()
        assert peer.recv(100) == b"still here"
        transport.close()
        await protocol.lost
        await settle()
        assert ours._io_refs == 0 and ours.fileno() == -1
        peer.close()

    run(main(), backend)


def test_nothing_is_held_after_a_failure(backend):
    class NoProtocol:
        pass

    class HalfAProtocol:
        def data_received(self, data):
            pass

    def broken():
        raise ZeroDivisionError

    async def main():
        loop = asyncio.get_running_loop()
        for factory in (broken, NoProtocol, HalfAProtocol):
            ours, peer = stream_pair("unix")
            number = ours.fileno()
            with pytest.raises((ZeroDivisionError, AttributeError)):
                await loop.create_connection(factory, sock=ours)
            assert not is_open(number)
            assert loop._core.live_count() == 0
            peer.close()
        ours, peer = stream_pair("unix")
        number = ours.fileno()
        task = asyncio.ensure_future(loop.create_connection(Recorder, sock=ours))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await settle()
        assert not is_open(number)
        peer.close()

    run(main(), backend)


def test_loop_close_lets_go(backend):
    import ringloop

    loop = ringloop.new_event_loop(backend=backend)
    stream, peer = stream_pair("tcp")
    lsock, lnumber, address = listening()
    number = stream.fileno()
    loop.run_until_complete(loop.create_connection(Recorder, sock=stream))
    loop.run_until_complete(loop.create_server(Recorder, sock=lsock))
    stream.close()
    lsock.close()
    assert is_open(number) and is_open(lnumber)
    loop.close()
    assert not is_open(number) and not is_open(lnumber)
    assert refuses(address)
    peer.close()


def test_a_forked_child_can_close_the_listening_socket(backend):
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent(f"""
        import asyncio, errno, os, socket, ringloop

        def is_open(fd):
            try:
                os.fstat(fd)
                return True
            except OSError as exc:
                return exc.errno != errno.EBADF

        loop = ringloop.new_event_loop(backend={backend!r})
        lsock = socket.create_server(("127.0.0.1", 0))
        lsock.setblocking(False)
        lnumber = lsock.fileno()
        srv = socket.create_server(("127.0.0.1", 0))
        stream = socket.create_connection(srv.getsockname())
        peer, _ = srv.accept()
        srv.close()
        stream.setblocking(False)
        number = stream.fileno()
        loop.run_until_complete(loop.create_server(asyncio.Protocol, sock=lsock))
        loop.run_until_complete(loop.create_connection(asyncio.Protocol, sock=stream))
        stream.close()
        pid = os.fork()
        if pid == 0:
            try:
                still = is_open(lnumber) and not is_open(number)
                lsock.close()
                os._exit(0 if still and not is_open(lnumber) else 1)
            finally:
                os._exit(2)
        _, status = os.waitpid(pid, 0)
        assert status == 0
        assert is_open(lnumber) and is_open(number)
        loop.close()
        peer.close()
    """)
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_a_detached_socket_is_not_ours_to_close(backend):
    async def main():
        ours, peer = stream_pair("unix")
        transport, protocol = await open_stream("unix", ours)
        number = ours.detach()
        transport.close()
        await protocol.lost
        await settle()
        assert is_open(number)
        os.close(number)
        peer.close()

    run(main(), backend)


def test_a_socket_without_the_socket_module(backend):
    async def main():
        ours, peer = stream_pair("unix")
        raw = _socket.socket(ours.family, ours.type, ours.proto, ours.detach())
        number = raw.fileno()
        transport, protocol = await asyncio.get_running_loop().create_connection(Recorder, sock=raw)
        transport.write(b"hello")
        await settle()
        assert peer.recv(100) == b"hello"
        transport.close()
        await protocol.lost
        await settle()
        assert not is_open(number)
        peer.close()

    run(main(), backend)
