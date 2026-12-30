# Changelog

The versions follow semantic versioning. The public interface is what
`README.md` describes: `ringloop.run`, `new_event_loop`, `install`, `Loop`,
`Server`, `NATIVE`, `loop.backend`, the `RINGLOOP_BACKEND` variable,
`python -m ringloop` and `ringloop.pytest_plugin`. Everything else,
`ringloop._core` included, can change in any release.

## 1.2.3

Fixes:

- C layer (`ll_uring.h`): fixed `ll_submit_all()` dropping spilled SQEs when the submission queue fills mid-drain, added `RINGLOOP_EPOLL_PWAIT2=0` for strict seccomp policies that kill `epoll_pwait2`, and tightened spill-buffer and accept/cancel edge cases.
- `Core` and `LoopCore` (`_core.pyx`): isolated `contextvars` across CQE completions and when an accept handler closes its server, prevented cross-thread `close()` from leaking accepted descriptors, cancelled in-flight `recv` on `pause_reading()` across turns, stopped aborted sends from requeuing, resumed writing at the low-water mark after partial sends, rejected bare `LoopCore._run_turns()`, released pool and scratch buffers on `close()`, stopped `pause_reading()` after `loop.close()` from pinning transports in `pending_pauses`, and aligned `Handle`/`TimerHandle` `isinstance()`/ordering checks and closed-loop `add_reader`/`add_writer` behaviour with `asyncio`.
- TLS (`_tls.pxi`): prevented shutdown hangs when EOF is pending, reflected raw transport resets in `is_closing()` and rejected `sendfile()` accordingly, preserved `pause_writing()`/`resume_writing()` invariants across handshakes, `_retry_backlog()`, and `start_tls()` transitions (including pre-`connection_made()` drain and pause), guarded re-entrant protocol/buffer hooks and large `bytearray` writes, safely handled `close()` after `loop.close()`, logged warnings when `eof_received()` returns `True` instead of invoking the exception handler, and aligned `write()`/`writelines()` type validation with `asyncio`.
- Python API, extras, typing, and cross-platform parity (`__init__.py`, `__main__.py`, `loop.py`, `loop.pyi`, `extras.py`, `pytest_plugin.py`): added full PEP 561 stubs in `loop.pyi` (`mypy --strict` clean on Linux, macOS, and Windows), skipped `io_uring` probing in `python -m ringloop` when `RINGLOOP_BACKEND=epoll` and exited cleanly on invalid backends, closed unawaited coroutines when `ringloop.run()` fails on an invalid backend, fixed `sock_recv(..., nbytes=...)` keyword parity and dynamic method lookup on retry in `_sock_io`, fixed `create_unix_connection()` `EAGAIN` handling and early `ssl` validation, closed winning sockets on Happy Eyeballs cancellation, pruned cancelled `Server.wait_closed()` waiters, rejected `ssl=True` in `connect_accepted_socket()`, hardened `ReadPipeTransport`/`WritePipeTransport`/`DatagramTransport`/`ProcessTransport` teardown on closed loops and partial initialization, validated datagram addresses and memoryviews, and added Python 3.16 policy-removal fallback in `pytest_plugin.py`.

Speed:

- Skipped `PyContext_Enter`/`PyContext_Exit` on non-callback CQEs, specialized `sock_recv()` and `sock_sendall()` with a single writer registration across large buffers, simplified `Transport.writelines()` to a single pass, streamlined `Core._take()` and `_after_write()`, cached peer addresses in `DatagramIO`, and removed redundant internal wrappers (deleting `_owner.py`).

## 1.2.2

Fixes:

- C layer (`ll_uring.h`, `ll_sync.h`, `setup.py`): replaced C11 `_Atomic` pointer casts with `__atomic` builtins, guarded `tpidr_el0` assembly to Linux `aarch64`, prevented spill-buffer allocation overflow and duplicate failed submits on `-EINTR`/`-EBUSY`/`-EAGAIN`, fixed `ll_epoll_wait()` millisecond rounding overflow, stopped overriding sanitizer `CFLAGS`, and hid internal symbols with `-fvisibility=hidden`.
- `Transport`: fixed signed overflow in `_append_bytes()`, finished deferred `close()`/`write_eof()`/`resume_writing()` after a failing `writelines()` rollback, skipped `_flush()`/`_drained()` in `_on_send()` after `lost_scheduled`, kept `EPOLLOUT` from spinning on exceptions in `resume_writing()`, checked descriptor ownership before deleting from `epoll` or cancelling `io_uring` requests by fd after `sock.detach()`, guarded protocol swaps and `os.fork()` inside `get_buffer()`/`__buffer__`, and closed `is_reading()` and `get_extra_info()` races on free-threaded builds.
- `Core` and `LoopCore`: freed reaped `t.fly` buffers in `Core._close()`, protected live listeners on duplicate sockets in `Core.unlisten()`, checked Python signals after blocking `io_uring_enter` waits, tagged cross-thread `stop()` handles with `run_gen` so stale handles cannot stop a later run, guarded fork inside timer finalizers, and tightened `numeric_addrinfo()` validation.
- TLS (`_tls.pxi`): tracked `_outgoing_snap` atomically for thread-safe `get_write_buffer_size()`, narrowed `SSLError` catches to `sslobj.read()`, drained BIOs in `connection_lost()`, cleared `_backlog` on `_force_close()`/`_fatal_error()`, and preserved write buffer limits set before `connection_made()`.
- Python API and extras (`__init__.py`, `__main__.py`, `loop.py`, `extras.py`): delegated `ringloop.run()` to `asyncio.run()`, fixed non-Linux `Server` inheritance from `asyncio.AbstractServer`, validated `backend` values and returned `asyncio.new_event_loop()` on macOS/Windows, fixed the `IORING_FEAT_NO_IOWAIT` bit (`1 << 17`), allowed `ssl=False`, handled 3/4-tuple IPv6 `local_addr`, stopped `create_unix_server()` from unlinking active sockets, fixed `sock_sendall(sock, b"")` validation, removed a Happy Eyeballs reference cycle, and hardened pipe/process/datagram cleanup.

Speed:

- `io_uring`: enabled `IORING_SETUP_NO_SQARRAY` on Linux 6.6+ (with automatic fallback for Linux 6.1–6.5), cached `sq_head` locally, batched provided-buffer `br_tail` publication into `io_uring_enter`, and made `ll_unspill()` O(M) with a `spill_head` cursor.
- `Transport.writelines()`: added zero-copy scatter-gather `sendmsg()` for up to 15 `bytes` items above threshold.
- `LoopCore._turn()`: fast-skipped cancelled handles before per-handle critical sections and coalesced `PyContext_Enter`/`PyContext_Exit` across consecutive handles sharing a context.
- TLS: reused a per-Core 64 KiB scratch buffer for non-buffered TLS reads.

## 1.2.1

- 1.2.0 did not compile against musl (Alpine Linux), so no package of it was
  published. Nothing else differs.

## 1.2.0

Security (the first two are fixed in 1.1.1 as well):

- io_uring: a connection's input could pile up in the server's memory without
  limit. It takes an application with ordinary flow control (pause in
  `data_received()`, resume a turn later, as uvicorn does with a request body)
  and a client that sends faster than the application reads: one plain upload
  to uvicorn grew 1.1.0 by several hundred MiB in four seconds.
- TLS, both backends: the same with an `asyncio.BufferedProtocol` that pauses
  after a buffer and resumes later. Protocols with `data_received()` and
  streams were not affected.
- TLS, both backends, any application: a client that kept asking for a
  renegotiation (TLS 1.2) or a KeyUpdate (TLS 1.3) and never read made the
  server keep every answer. asyncio had the same problem (gh-160499).
- A host name with a NUL is refused (`ValueError`), as under asyncio. The
  resolver used the part before the NUL: `"127.0.0.1\0.example.org"` led to
  127.0.0.1.
- An `ssl.SSLSocket` passed as `sock=`, or to a `sock_*` method, is refused
  (`TypeError`), as under asyncio. A transport wrote to it in the clear.

Fixes. Each was reproduced on 1.1.0 first, and asyncio and uvloop were asked
what the right behaviour is (`results/2026-12-22-audit/`).

- io_uring: a client that sent its request and shut down its side at once
  (`nc -N`) mostly got no answer: `eof_received()` came before the task that
  `data_received()` had started. On both backends the same for a
  `BufferedProtocol` whose buffer the request filled exactly.
- `write()` and `writelines()` could call `resume_writing()` before they
  returned, and what that wrote landed in the middle of a message the program
  was writing in several calls. The protocol is resumed at the end of the
  turn.
- TLS: `BufferedProtocol`s that hand the connection to each other after every
  message lost it with a `RecursionError` when a peer sent some 1000
  messages at once.
- A timer set by a finalizer while the loop dropped a timer that another
  thread had cancelled could be lost.
- epoll: a connection whose buffer never emptied kept every byte it had
  sent: streaming 48 MiB with 128 KiB queued grew the process by 48 MiB.
- epoll: an event for a closed descriptor could call the reader registered
  on a new descriptor with the same number.
- A listening socket that was shut down made the loop spin at full CPU.
- `loop.stop()` from another thread after a run had ended stopped the next
  `run_until_complete()` ("Event loop stopped before Future completed").
- `get_extra_info("peername")` in `connection_lost()` after a reset was
  `None`; the address is now kept from the start.
- `remove_reader()` / `remove_writer()` for a closed descriptor raised
  `EBADF`.
- Write pipes: `abort()` after the pipe had closed could remove the reader of
  another pipe with the same descriptor number.
- `writelines()` with an iterable that aborts the transport sent data after
  the abort.
- io_uring: a TLS handshake that timed out with a full send buffer left the
  socket open.
- `start_tls()` could deliver data before it had returned the transport.
- `add_reader()` on the loop's own wake-up descriptor silently broke
  `call_soon_threadsafe()`; it is refused.
- `type(transport)()` gave an object that crashed the process; it raises
  `TypeError`.
- Free-threaded builds: a child of `fork()` could hang when other threads
  were posting to a loop (about 1 fork in 100 under stress).
- A program that closed the socket it had passed as `sock=` while the
  transport was open could send that connection's bytes to whichever file got
  the descriptor number next, and read its input. The socket now stays open
  until the transport (or server) is closed: closing only the socket no
  longer ends the connection.
- `server.close()` did nothing if the program had already closed the listening
  socket it passed; under io_uring the server went on accepting.
- A second server on the same listening socket in the same loop took the first
  one down (epoll), or was closed in its place (io_uring). It is refused with
  a `RuntimeError`, and the first goes on.
- epoll: `resume_writing()` could run outside the connection's context.
- A signal handler ran in the context of the loop's first
  `add_signal_handler()` call instead of its own.
- TLS: `pause_reading()` after `close()` kept the connection until the
  shutdown timeout, and `connection_lost()` got a `TimeoutError`.
- A child forked from a protocol callback could run a timer of its parent, and
  one forked in `get_buffer()`, a protocol factory or `resume_writing()` could
  crash.
- `remove_reader()` / `remove_writer()`: a finalizer that they ran and that
  watched the same descriptor again could lose that watch.
- Free-threaded builds: `get_protocol()` or `get_extra_info()` on another
  thread during `loop.close()` could crash the process.
- A second stream transport on the same socket is refused, as under asyncio. On
  epoll the first one heard nothing more after the second had closed.
- Subprocesses: when the program (or `SIGCHLD` set to be ignored) had taken a
  child's exit status, the return code was 0, a success; it is 255, with a
  warning, as under asyncio.
- Subprocesses: `kill()`, `terminate()` and `send_signal()` do nothing between
  the exit of the child and `connection_lost()`, as in Python 3.14's asyncio;
  they raised `ProcessLookupError`.
- `run_until_complete()` after one that was interrupted (Ctrl-C) or stopped in
  the turn in which its future completed raised "Event loop stopped before
  Future completed"; `asyncio.run()` then left out a part of its cleanup.
- `create_connection(happy_eyeballs_delay=...)` raised an `IndexError` when no
  attempt ended in an `OSError` (a port above 65535); it is a `TimeoutError`.
- A server that was closed while a connection was being accepted (in the
  protocol factory) still set it up; it is dropped, as in Python 3.14.11.
- TLS: a transport kept after its connection has ended no longer keeps the
  `SSLContext`; `get_extra_info("ssl_object")` is then `None`.
- A `KeyboardInterrupt` in `eof_received()` left the connection open for good
  if the program ran the loop again (and epoll spinning).

Changes:

- Python 3.14 or newer. On 3.12 and 3.13 pip installs the latest 1.1 release.
- epoll: `resume_writing()` is called at the low-water mark, not at zero.
- `write_eof()` during `loop.sendfile()` raises instead of cutting the file
  short.
- TLS: the end of input waits while the protocol has paused reading.
- `loop.close()` closes the listening sockets of servers left open.
- UDP: `pause_reading()`, `resume_reading()` and `is_reading()`.
- `sendfile()` gives other tasks a turn after every 4 MiB; accepting many
  connections at once on epoll is spread over turns.

Speed:

- TLS is compiled with the engine, and timers use a 4-ary heap.
- epoll: writes of 16 KiB and more go out from the caller's memory, and a
  `BufferedProtocol` with a large buffer is read into directly.
- Closing and opening connections costs about 10 % fewer instructions.
- io_uring: a stream of data (an upload) is read with `recv()`, no longer
  through the shared receive buffers: about a third less CPU for bodies of
  1 MiB. Bodies up to 64 KiB cost what they did.
- io_uring: a server that answers one request at a time enters the kernel once
  per request, not twice: 4 to 7 % less CPU.
- io_uring: connections that arrive together no longer wait one turn each
  (20 of them in a loop with 10 ms turns: 95 ms on average, now 10).
- Opening a connection (`create_connection()`) costs 15 % fewer instructions.
- Waking the loop from another thread takes one system call less.
- epoll: accepting a single connection takes a `poll()` instead of a failed
  `accept4()`, about 5 % of a short connection's CPU time.
- A turn of the loop that only runs callbacks makes no system call under
  io_uring, or in a loop without sockets: `await asyncio.sleep(0)` takes half
  the CPU time. A request that a task answers after three such turns costs
  about 12 % less when requests come one at a time; with many at once, when
  they share the turns, there is no difference to measure.
- epoll: a connection closed right after its answer takes one system call less
  (of 11), up to 5 % of its CPU time.
- UDP: a datagram there and back costs a third of the instructions and two
  thirds of the CPU time; that is now less than under uvloop.

## 1.1.1

Security:

- A connection's input could pile up in the server's memory without limit, so
  a remote client that sends faster than the application reads could exhaust
  it. All versions before this one are affected. It takes an application that
  pauses reading, as flow control does, in one of two forms:
  - io_uring: a protocol that pauses in `data_received()` and resumes a turn
    later, as uvicorn does with a request body. One plain upload to uvicorn
    grew the process by several hundred MiB in four seconds.
  - TLS, on both backends: an `asyncio.BufferedProtocol` that pauses after a
    buffer and resumes later. Protocols with `data_received()` and streams
    are not affected.

Fixed:

- TLS: an end of input no longer overtakes input that such a protocol has not
  taken yet (the rest was lost).

## 1.1.0

- io_uring: a half-closed connection that the protocol keeps open made the
  loop spin at full CPU until the connection ended. asyncio's
  `StreamReaderProtocol` keeps every plain connection open this way, so a
  `start_server` handler that read to the client's EOF and then waited (or a
  client that sent `shutdown(SHUT_WR)` and nothing else) cost a core. The
  kernel adds `POLLRDHUP` to every io_uring poll mask (`IO_POLL_UNMASK` in
  `io_uring/poll.c`), and it stays set on such a socket; the loop now
  watches it for errors and hang-ups in its epoll set instead.
- io_uring on Linux 6.15 and newer: an idle loop thread no longer shows as
  100% I/O wait in `top` and in monitoring. The loop's waits carry
  `IORING_ENTER_NO_IOWAIT` where the kernel offers it (6.5 to 6.14 still
  count the wait as I/O wait). `RINGLOOP_IOWAIT=1` keeps the old accounting
  (the kernel also raises the CPU frequency after an I/O wait).
- A callback that another thread posts to a sleeping loop
  (`call_soon_threadsafe`, the end of a `run_in_executor` call) runs in the
  turn it wakes the loop for, as under asyncio. It ran one turn later,
  which cost one more `io_uring_enter` or `epoll_wait` per wake-up.
- UDP: a datagram endpoint reads up to 32 waiting datagrams per wake-up
  (`DatagramTransport.max_reads`), as libuv does, instead of one. Under a
  burst each datagram cost a turn of the loop, and the socket's receive
  buffer overflowed sooner.
- `start_tls()`: when the handshake failed, the protocol that had been
  handed to it never got `connection_lost()` (a `StreamWriter.start_tls()`
  that failed left its reader waiting). As under asyncio, it now gets
  exactly one, with the reason the handshake failed (`ssl.SSLError`,
  `ssl.SSLCertVerificationError`, `ConnectionResetError` when the peer
  hung up, the timeout's `ConnectionAbortedError`); `None` when the
  application closed the connection or cancelled `start_tls()`. A
  `start_tls()` that the application interrupts with `close()` or
  `abort()` raises `ConnectionResetError` (asyncio returns a closed
  transport).
- `resume_reading()` on a connection whose protocol kept it open after the
  peer's end of input reports `eof_received()` again, as asyncio's
  transports do (they read the socket again), once the transport has stayed
  resumed for a turn: as under asyncio, a `pause_reading()` /
  `resume_reading()` pair within one turn reports nothing (uvloop reports
  the end on every resume). `start_tls()` on such a connection now fails at
  once instead of waiting for the handshake timeout (60 s by default). A
  paused half-closed connection still notices a reset or hang-up of the
  other half.
- Typing: the compiled engine has a type stub (`ringloop/_core.pyi`), and
  type checkers see `ringloop.Loop` on every platform. Pyright reported
  every method of a `ringloop.Loop` (`call_soon`, `create_server`, ...) as
  an unknown attribute, mypy typed `loop.backend` as `Any` and, in strict
  mode, refused `ringloop.Loop()` as a call to an untyped function.

## 1.0.1

Fixes found by comparing the loop with uvloop, rloop and the io_uring
runtimes (`tests/test_other_loops.py` tests the first four; the two io_uring
items below them cannot be triggered in a test):

- epoll backend: output that `resume_writing()` wrote while the turn's flush
  emptied a buffer waited for an unrelated event before it was sent.
- `add_reader` / `add_writer` (and so `sock_recv`, `sock_sendall`,
  `sock_connect`) after a descriptor was closed under a pending call and its
  number reused: a new registration on that number was never made (the call
  hung, both backends), and cancelling the old call could unregister a
  connection that now held the number (epoll backend).
- TLS: closing while the peer still sends reads that data away before the
  TLS shutdown, as uvloop does, so the peer gets a clean `close_notify`
  instead of a broken pipe or a reset. A peer that never stops sending is
  read until `ssl_shutdown_timeout` (30 s by default), and the protocol's
  `connection_lost()` then gets a `TimeoutError`; 1.0.0 dropped the
  connection at once.
- Debug mode: `call_soon_threadsafe` from a thread with no Python frame
  failed (on 3.15 it could crash the process).
- io_uring: a ring whose kernel dropped completions (out of memory) now
  stops with a clear error instead of a bare `OSError(EBADR)`.
- io_uring polls carry the right events on big-endian machines (sdist builds
  only; the wheels are little-endian).
- DESIGN.md and README.md: where ring memory is charged (by kernel version),
  the receive buffers' size (4 MiB), when the kernel caps deferred work
  (6.13), the signal check window, and iowait on idle loop threads.

## 1.0.0

The first public release.

- An asyncio event loop for Linux on io_uring (Linux 6.1 and newer), with an
  epoll backend for older kernels and for containers that do not allow
  io_uring. The loop chooses the backend itself.
- The whole `asyncio.AbstractEventLoop` interface: TCP and Unix servers and
  clients, TLS, `start_tls`, `sock_*`, UDP, pipes, subprocesses, signals,
  executors, `sendfile`, Happy Eyeballs, debug mode.
- CPython 3.12 to 3.15, and the free-threaded builds 3.14t and 3.15t with
  one loop per thread. Wheels for manylinux and musllinux, x86-64 and
  aarch64.
- On systems other than Linux the package installs and hands out asyncio's
  loop.
- `ringloop.install()` for programs that take no loop factory, and
  `ringloop.pytest_plugin` to run a test suite on the loop.

How it was checked before the release:

- CPython's own asyncio test suite runs against the loop on both backends
  (`conformance/`), on Python 3.12 to 3.15.
- This repository's suite runs on both backends, on every supported Python,
  with io_uring on kernels 6.1, 6.6, 6.8 (Ubuntu), 6.12, 6.17 and 7.0.
- AddressSanitizer and UBSan builds, a soak test with misbehaving clients
  (`tests/soak`), and smoke tests of uvicorn/Starlette, FastAPI, aiohttp
  and httpx on the loop. The test suite of Stario (1,804 tests) passes on
  both backends.
- Two independent code reviews of the engine. What they found is fixed, and
  `tests/test_hardening.py` holds a test for each defect.

`README.md` lists the differences from asyncio and the limits.
