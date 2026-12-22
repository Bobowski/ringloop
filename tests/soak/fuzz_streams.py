"""Random operations inside random callbacks of stream transports, every byte checked.

    python tests/soak/fuzz_streams.py BACKEND [seconds] [seed] [--tls] [--once]

Each episode opens a few connections (TCP and Unix, both ends on the loop)
and lets both ends do random things in every callback and between them: write
(bytes, a bytearray changed afterwards, a memoryview), writelines (list, tuple,
a generator that fails half-way), pause, resume, change the protocol (plain,
or buffered with buffers of every size and kind), change the limits,
write_eof, close, abort, overflow the submission queue. Now and then the loop
goes on on another thread, or is closed with everything open.

Every byte received must be the next one of that direction's stream. In a
"clean" episode nobody closes early, and everything must arrive. At the end no
descriptor and no transport may be left. It says most with the sanitizers
(DESIGN.md, "Checking a change").

A failure prints the seed; `BACKEND 0 SEED --once` repeats it as far as timing
allows. BACKEND: uring or epoll; asyncio or uvloop check the fuzzer itself
(without the bytearray changed after write(), which both may still hold, and
without the failing generator, of which uvloop sends the first pieces).
"""
import array
import asyncio
import fcntl
import gc
import os
import random
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
import traceback
import warnings

BLOCK = random.Random(1).randbytes(1048573)
STREAM = BLOCK * 4
SIZES = (0, 1, 7, 100, 1000, 4096, 16383, 16384, 16385, 40000, 65536, 65537, 200000, 300000, 1000000)


class Bad(Exception):
    pass


class HalfWay(Exception):
    pass


class End:
    """One end of a connection. Its protocols come and go; the byte counts stay here."""

    def __init__(self, ep, name, out_base, in_base, budget):
        self.ep, self.rnd, self.name = ep, ep.rnd, name
        self.out_base, self.in_base, self.budget = out_base, in_base, budget
        self.sent = self.got = 0
        self.t = self.exc = None
        self.finished = self.eof = self.lost = self.paused = self.busy = False

    def check(self, data):
        n = len(data)
        at = (self.in_base + self.got) % len(BLOCK)
        if STREAM[at:at + n] != data:
            self.ep.fail(f"{self.name}: wrong bytes after {self.got} (piece of {n})")
        self.got += n
        if self.got > self.peer.sent:
            self.ep.fail(f"{self.name}: got {self.got} but only {self.peer.sent} were sent")

    def take(self, n):
        """The next n bytes of the outgoing stream."""
        n = min(n, self.budget)
        at = (self.out_base + self.sent) % len(BLOCK)
        self.sent += n
        self.budget -= n
        return STREAM[at:at + n]

    def size(self):
        return self.rnd.choice(SIZES) if self.rnd.random() < .9 else self.rnd.randrange(700000)

    def write(self):
        r, t = self.rnd, self.t
        kind = r.randrange(9)
        if kind == self.ep.avoid or kind == 3 and self.ep.avoid:
            kind = 0
        if kind < 3:
            t.write(self.take(self.size()))
        elif kind == 3:
            b = bytearray(self.take(self.size()))
            t.write(b)
            b[:] = b"?" * (len(b) // 2)      # allowed at once: the transport has copied or sent it
        elif kind == 4:
            t.write(memoryview(self.take(self.size())))
        elif kind == 5:
            t.writelines([self.take(r.randrange(3000)) for _ in range(r.randrange(8))])
        elif kind == 6:
            t.writelines(tuple(self.take(self.size() // 3) for _ in range(r.randrange(4))))
        elif kind == 7:
            t.writelines([bytearray(self.take(r.randrange(30000))) for _ in range(r.randrange(6))])
        else:
            # A generator that fails half-way: nothing of it may be sent.
            before = self.sent, self.budget

            def broken():
                for _ in range(r.randrange(1, 5)):
                    yield bytearray(self.take(r.randrange(30000)))
                raise HalfWay
            try:
                t.writelines(broken())
            except HalfWay:
                pass
            self.sent, self.budget = before

    def resume(self):
        if self.paused and self.t is not None:
            self.paused = False
            self.t.resume_reading()

    def act(self):
        """Do something random, or nothing."""
        ep, r, t = self.ep, self.rnd, self.t
        if t is None or self.lost or self.busy or ep.over:
            return
        self.busy = True
        try:
            for _ in range(r.choice((0, 0, 1, 1, 2, 3))):
                op = r.randrange(100)
                if op < 45:
                    if not self.finished:
                        self.write()
                elif op < 57:
                    self.paused = True
                    t.pause_reading()
                    if r.random() < .6:      # flow control as programs do it: on again a turn later
                        ep.loop.call_soon(self.resume)
                elif op < 75:
                    self.resume()
                elif op < 85:
                    t.set_protocol(self.protocol())
                elif op < 89:
                    t.set_write_buffer_limits(r.choice((0, 1, 1000, 65536, 300000)))
                elif op < 91:
                    t.get_extra_info("socket"), t.get_extra_info("peername"), repr(t)
                elif op < 93 and not ep.clean and not ep.tls and not self.finished:
                    self.finished = True
                    t.write_eof()
                elif op < 95 and not ep.clean:
                    self.finished = True
                    t.close()
                elif op < 96 and not ep.clean:
                    self.finished = True
                    t.abort()
                elif op == 96:
                    gc.collect(0)
                elif op == 97 and ep.overflow:
                    # The submission queue fills up, and the kernel "refuses" to empty it.
                    ep.loop._core._test_spill(r.choice((10, 1100, 3000)), r.randrange(3))
        finally:
            self.busy = False

    def state(self):
        if self.t is None:
            return f"{self.name} got {self.got}/{self.peer.sent} eof={self.eof} lost exc={self.exc!r}"
        t, sock = self.t, self.t.get_extra_info("socket")
        waiting = "?"
        if sock is not None and sock.fileno() >= 0:
            waiting = struct.unpack("i", fcntl.ioctl(sock.fileno(), termios.FIONREAD, b"    "))[0]
        return (f"{self.name} got {self.got}/{self.peer.sent} eof={self.eof} lost={self.lost} exc={self.exc!r} {t!r} reading={t.is_reading()} "
                f"unsent={t.get_write_buffer_size()} in the socket={waiting} protocol={type(t.get_protocol()).__name__} "
                f"{getattr(t.get_protocol(), 'size', '')}")

    def protocol(self):
        r = self.rnd
        if r.random() < .4:
            return Plain(self)
        return Buffered(self, r.choice(("fixed", "view", "typed", "fresh", "resized")),
                        r.choice((40, 500, 5000, 16380, 16384, 20000, 65536, 262144, 400000)))


class Common:
    def connection_made(self, t):
        self.end.t = t
        self.end.act()

    def pause_writing(self):
        self.end.act()

    def resume_writing(self):
        self.end.act()

    def eof_received(self):
        self.end.eof = True
        self.end.act()
        return not self.end.ep.tls and (self.end.ep.clean or self.end.rnd.random() < .5)

    def connection_lost(self, exc):
        self.end.lost, self.end.exc = True, exc
        # Nothing here may keep the transport alive: a completion that is
        # still due for it must then meet freed memory, not an object we hold.
        self.end.t = None


class Plain(Common, asyncio.Protocol):
    def __init__(self, end):
        self.end = end

    def data_received(self, data):
        self.end.check(data)
        self.end.act()


class Buffered(Common, asyncio.BufferedProtocol):
    def __init__(self, end, kind, size):
        self.end, self.kind, self.size = end, kind, size
        self.make()

    def make(self):
        n = self.size
        self.mem = memoryview(array.array("I", bytes(n // 4 * 4))) if self.kind == "typed" else bytearray(n)
        self.view = memoryview(self.mem)[:max(1, n - 3)] if self.kind == "view" else self.mem

    def get_buffer(self, hint):
        if self.kind == "fresh":
            self.make()
        return self.view

    def buffer_updated(self, n):
        with memoryview(self.mem) as mem, mem.cast("B") as flat:
            data = bytes(flat[:n])
        if self.kind == "resized":           # fails if the transport still holds on to it
            self.mem.clear()
            self.mem.extend(bytes(self.end.rnd.choice((1, 100, 16384, 70000))))
        self.end.check(data)
        self.end.act()


class Episode:
    def __init__(self, loop, seed, tls, avoid):
        self.loop, self.rnd, self.tls, self.seed = loop, random.Random(seed), tls, seed
        self.clean = self.rnd.random() < .4
        self.over = False
        self.failure = None
        self.avoid = avoid
        self.overflow = getattr(loop, "backend", "") == "uring"
        self.ends, self.servers = [], []

    def fail(self, text):
        self.failure = self.failure or text
        self.over = True
        raise Bad(text)

    def problem(self, loop, context):
        exc = context.get("exception")
        text = context.get("message", "") + " " + repr(exc)
        if isinstance(exc, OSError) or "eof_received" in text or "was destroyed" in text:
            return      # (destroyed: the task of a run that was refused, see run_episode)
        self.failure = self.failure or text + "\n" + "".join(traceback.format_exception(exc) if exc else ())

    async def setup(self):
        r, loop = self.rnd, self.loop
        loop.set_exception_handler(self.problem)
        server_tls = dict(ssl=SERVER) if self.tls else {}
        client_tls = dict(ssl=CLIENT, server_hostname="localhost") if self.tls else {}
        for i in range(r.randrange(1, 5)):
            up, down = r.randrange(len(BLOCK)), r.randrange(len(BLOCK))
            a = End(self, f"{self.seed}/{i}/client", up, down, r.choice((0, 5000, 300000, 3000000)))
            b = End(self, f"{self.seed}/{i}/server", down, up, r.choice((0, 5000, 300000, 3000000)))
            a.peer, b.peer = b, a
            self.ends += (a, b)
            if r.random() < .5:
                server = await loop.create_server(b.protocol, "127.0.0.1", 0, **server_tls)
                self.servers.append(server)
                await loop.create_connection(a.protocol, *server.sockets[0].getsockname(), **client_tls)
            else:
                x, y = socket.socketpair()
                x.setblocking(False), y.setblocking(False)
                await asyncio.gather(loop.create_connection(a.protocol, sock=x, **client_tls),
                                     loop.connect_accepted_socket(b.protocol, y, **server_tls),
                                     return_exceptions=True)

    async def play(self, seconds):
        end = time.monotonic() + seconds
        while time.monotonic() < end and not self.over:
            self.rnd.choice(self.ends).act()
            await asyncio.sleep(self.rnd.choice((0, 0, 0, .0005)))

    def arrived(self):
        return all(e.got == e.peer.sent and (e.eof or self.tls) for e in self.ends)

    async def finish(self):
        self.over = True
        for server in self.servers:
            server.close()
        if self.clean and self.failure is None:
            for e in self.ends:
                if e.t is None or e.lost:
                    self.fail(f"{e.name}: lost early: {e.exc!r}")
                e.t.resume_reading()
                if not self.tls and not e.finished:
                    e.finished = True
                    e.t.write_eof()
            last, since = -1, time.monotonic()
            while not self.arrived() and self.failure is None:
                total = sum(e.got for e in self.ends)
                if total != last:
                    last, since = total, time.monotonic()
                elif time.monotonic() > since + 10:
                    self.failure = "nothing moves any more: " + "; ".join(e.state() for e in self.ends)
                await asyncio.sleep(.001)
        for e in self.ends:
            if e.t is not None:
                if self.rnd.random() < .5:
                    e.t.close()
                e.t.abort()
        end = time.monotonic() + 30
        while time.monotonic() < end and not all(e.lost or e.t is None for e in self.ends):
            await asyncio.sleep(.001)
        await asyncio.sleep(.002)


def on_thread(func):
    failed = []

    def run():
        try:
            func()
        except BaseException as exc:
            failed.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    thread.join()
    if failed:
        raise failed[0]


def descriptors():
    return len(os.listdir("/proc/self/fd"))


def run_episode(loop, seed, tls, ours):
    """Returns (episode, whether the loop was closed under it, thread moves)."""
    ep, rnd, moves = Episode(loop, seed, tls, 0 if ours else 8), random.Random(~seed), 0
    try:
        loop.run_until_complete(ep.setup())
        for _ in range(rnd.randrange(1, 4)):
            def play():
                loop.run_until_complete(ep.play(rnd.random() * .1))
            away = ours and rnd.random() < .3
            try:
                on_thread(play) if away else play()
                moves += away
            except RuntimeError as exc:
                if "in flight" not in str(exc):
                    raise
                if away:
                    continue    # refused, and the loop goes on here
                # The ring's thread is gone with a send under way: only closing is left.
                ep.over = True
                loop.close()
                return ep, True, moves
        if ours and not ep.clean and rnd.random() < .15:
            ep.over = True
            loop.close()                     # with everything open and in flight
            return ep, True, moves
        try:
            loop.run_until_complete(ep.finish())
        except RuntimeError as exc:
            if "in flight" not in str(exc):
                raise
            loop.close()
            return ep, True, moves
    except Bad:
        pass
    return ep, False, moves


def main():
    global SERVER, CLIENT
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    tls = "--tls" in sys.argv
    backend = args[0]
    seconds = float(args[1]) if len(args) > 1 else 20
    seed = int(args[2]) if len(args) > 2 else random.randrange(1 << 30)
    if tls:
        SERVER = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        with tempfile.TemporaryDirectory() as folder:
            cert, key = os.path.join(folder, "c.pem"), os.path.join(folder, "k.pem")
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost",
                            "-keyout", key, "-out", cert], check=True, capture_output=True)
            SERVER.load_cert_chain(cert, key)
        CLIENT = ssl._create_unverified_context()
    warnings.simplefilter("ignore")
    ours = backend in ("uring", "epoll")
    if backend == "asyncio":
        make = asyncio.SelectorEventLoop
    elif backend == "uvloop":
        import uvloop
        make = uvloop.new_event_loop
    else:
        import ringloop

        def make():
            loop = ringloop.Loop(backend=backend)
            loop.backend     # creates the ring now, not in the middle of counting descriptors
            return loop
        print("testing", ringloop._core.__file__, "from seed", seed, flush=True)
    end, episodes, moves, closes, total = time.monotonic() + seconds, 0, 0, 0, 0
    loop = make()
    loop.run_until_complete(asyncio.sleep(0))
    while True:
        gc.collect()
        before = descriptors()
        ep, closed, moved = run_episode(loop, seed, tls, ours)
        moves += moved
        closes += closed
        total += sum(e.got for e in ep.ends)
        if ep.failure:
            print(f"FAILED seed {seed} {backend} clean={ep.clean}: {ep.failure}", flush=True)
            sys.exit(1)
        del ep
        if closed:
            loop = make()
        for wait in (0, .1, 1):
            loop.run_until_complete(asyncio.sleep(wait))
            gc.collect()
            left, after = loop._core.live_count() if ours else 0, descriptors()
            if not left and (after <= before or episodes < 3):
                break
        else:
            print(f"LEAK seed {seed} {backend} closed={closed}: {left} transports, descriptors {before} -> {after}", flush=True)
            sys.exit(2)
        episodes += 1
        seed += 1
        if "--once" in sys.argv or time.monotonic() > end:
            break
    loop.close()
    print(f"ok {backend}{' tls' if tls else ''}: {episodes} episodes, {total >> 20} MiB checked, {moves} thread moves, "
          f"{closes} loops closed under it, next seed {seed}", flush=True)


main()
