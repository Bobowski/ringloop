"""Datagram endpoints: the native send and receive (`_core.DatagramIO`) must
not be told apart from the Python path that it replaces, or from asyncio."""

import asyncio
import socket

import pytest

from .test_loop import HOST, backend, run, settle  # noqa: F401  (fixture)


class Recorder(asyncio.DatagramProtocol):
    def __init__(self):
        self.got, self.errors, self.lost = [], [], []

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.got.append((data, addr))
        if data == b"close":
            self.transport.close()
        elif data == b"abort":
            self.transport.abort()
        elif data == b"pause":
            self.transport.pause_reading()
        elif data == b"raise":
            raise ZeroDivisionError

    def error_received(self, exc):
        self.errors.append(type(exc))

    def connection_lost(self, exc):
        self.lost.append(exc)


async def endpoint(host=HOST, protocol=Recorder, **kwargs):
    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        protocol, **(kwargs or {"local_addr": (host, 0)}))
    return transport, protocol, transport.get_extra_info("sockname")


def plain_socket(host=HOST):
    sock = socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((host, 0))
    return sock


def has_ipv6():
    try:
        plain_socket("::1").close()
    except OSError:
        return False
    return True


HOSTS = [HOST, pytest.param("::1", marks=pytest.mark.skipif(not has_ipv6(), reason="no IPv6"))]


@pytest.mark.parametrize("host", HOSTS)
@pytest.mark.parametrize("word", [b"close", b"abort", b"pause", b"raise"])
def test_what_a_burst_delivers(backend, host, word):
    # Empty and largest datagrams arrive whole; after close(), abort() and
    # pause_reading() in the callback nothing more arrives; an exception from
    # it is reported and does not stop the endpoint.
    async def main():
        loop = asyncio.get_running_loop()
        reported = []
        loop.set_exception_handler(lambda _, context: reported.append(type(context["exception"])))
        transport, protocol, address = await endpoint(host)
        first = [b"", b"x" * 65507, b"1", b"2", b"3", b"4", word]
        with plain_socket(host) as sender:
            for data in first + [b"after", b"later"]:
                sender.sendto(data, address)
            await settle()
            expected = first + [b"after", b"later"] if word == b"raise" else first
            assert protocol.got == [(data, sender.getsockname()) for data in expected]
            assert reported == ([ZeroDivisionError] if word == b"raise" else [])
            if word == b"pause":
                transport.resume_reading()
                await settle()
                assert [data for data, _ in protocol.got[7:]] == [b"after", b"later"]
        assert protocol.lost == ([None] if word in (b"close", b"abort") else [])
        transport.close()
        await settle()
        assert protocol.lost == [None]

    run(main(), backend)


@pytest.mark.parametrize("host", HOSTS)
def test_every_answer_goes_to_its_own_peer(backend, host):
    # The endpoint keeps the last address in the kernel's form.
    class Echo(asyncio.DatagramProtocol):
        def connection_made(self, transport):
            self.transport = transport
            self.waiting = []

        def datagram_received(self, data, addr):
            self.transport.sendto(b"now " + data, addr)
            self.waiting.append((data, addr))
            if len(self.waiting) == 30:
                for data, addr in reversed(self.waiting):
                    self.transport.sendto(b"later " + data, tuple(list(addr)))

    async def main():
        transport, _, address = await endpoint(host, Echo)
        senders = [plain_socket(host) for _ in range(10)]
        for turn in range(3):
            for i, sender in enumerate(senders):
                sender.sendto(b"%d %d" % (i, turn), address)
        await settle()
        for i, sender in enumerate(senders):
            sender.setblocking(False)
            got = [sender.recvfrom(100) for _ in range(6)]
            assert {addr for _, addr in got} == {address}
            assert sorted(data for data, _ in got) == sorted(
                b"%s %d %d" % (when, i, turn) for when in (b"now", b"later") for turn in range(3))
            sender.close()
        transport.close()

    run(main(), backend)


@pytest.mark.skipif(not has_ipv6(), reason="no IPv6")
@pytest.mark.parametrize("spellings", [
    ("::1", ["0:0:0:0:0:0:0:1", "0::1", "::0001", "0:0::0:1"]),
    ("::ffff:127.0.0.1", ["::ffff:7f00:1", "::FFFF:127.0.0.1", "0::ffff:7F00:0001"]),
])
def test_a_peer_has_one_address(backend, spellings):
    # However the program wrote the address it sends to, datagrams from there
    # come from the address in the socket module's spelling, as under asyncio.
    # (A peer that names its own address could else pass for many.)
    canonical, others = spellings

    class Text(str):
        pass

    async def main():
        transport, protocol, address = await endpoint("::")
        host = "::1" if canonical == "::1" else HOST
        peers = [plain_socket(host) for _ in range(2)]
        ports = [peer.getsockname()[1] for peer in peers]
        turns = 0
        for host_text in [*others, Text(canonical), canonical]:
            for scope in (0, 1):
                for i, peer in [*enumerate(peers)] * 2:
                    # The one sent to answers at once, or after the other spoke.
                    order = (i, 1 - i) if turns % 4 < 2 else (1 - i, i)
                    turns += 1
                    transport.sendto(b"%d" % i, (host_text, ports[i], 0, scope))
                    for speaker in order:
                        peers[speaker].sendto(b"%d" % speaker, (host, address[1]))
                    await settle()
                    assert protocol.got == [(b"%d" % n, (canonical, ports[n], 0, 0)) for n in order]
                    assert all(type(addr[0]) is str for _, addr in protocol.got)
                    protocol.got.clear()
                    transport.sendto(b"again", (canonical, ports[i], 0, 0))
                    peer.settimeout(5)
                    assert [peer.recv(100), peer.recv(100)] == [b"%d" % i, b"again"]
        for peer in peers:
            peer.close()
        transport.close()

    run(main(), backend)


def test_a_refused_datagram_is_reported(backend):
    async def main():
        with plain_socket() as gone:
            address = gone.getsockname()
        transport, protocol, _ = await endpoint(remote_addr=address)
        transport.sendto(b"x")
        await settle()
        assert protocol.errors == [ConnectionRefusedError]
        assert not transport.is_closing()
        transport.close()

    run(main(), backend)


def test_what_sendto_takes(backend):
    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda *_: None)
        receiver, protocol, address = await endpoint()
        port = address[1]

        async def send(data, addr):
            transport, sender, _ = await endpoint()
            transport.sendto(data, addr)
            await settle()
            closed, errors = transport.is_closing(), sender.errors
            transport.close()
            received = [data for data, _ in protocol.got]
            protocol.got.clear()
            return received, errors, closed

        for data in (b"bytes", bytearray(b"array"), memoryview(b"view")):
            assert await send(data, address) == ([bytes(data)], [], False)
        assert await send(b"name", ("localhost", port)) == ([b"name"], [], False)
        assert await send(b"x" * 70_000, address) == ([], [OSError], False)
        # As asyncio: not an address at all, which ends the endpoint.
        for wrong in ((HOST, 70_000), (HOST, -1), (HOST + "\0", port), (HOST, str(port)), (HOST,), list(address), None):
            assert await send(b"x", wrong) == ([], [], True)
        with pytest.raises(TypeError):
            await send("text", address)
        receiver.close()

    run(main(), backend)


def test_a_flood_of_datagrams_leaves_room_for_others(backend):
    async def main():
        loop = asyncio.get_running_loop()
        flood, protocol, address = await endpoint()
        with plain_socket() as sender:
            for _ in range(200):
                sender.sendto(b"x", address)
            waiting = len(protocol.got)
            most = 0
            while len(protocol.got) < 200:
                turn = loop._core.turns
                await asyncio.sleep(0)
                most = max(most, (len(protocol.got) - waiting) / (loop._core.turns - turn))
                waiting = len(protocol.got)
        assert most <= flood.max_reads
        flood.close()

    run(main(), backend)
