"""`Loop`: an `asyncio.AbstractEventLoop` on the ringloop core.

Scheduling, fd callbacks, stream transports and accept are native
(`_core.LoopCore`). This module adds the rest of the public loop interface
on top of those, using public APIs only: running and closing, tasks and
futures, the exception handler, executors and DNS, signals, servers,
client connections, and the `sock_*` coroutines.
"""

import asyncio
import collections.abc
import concurrent.futures
import contextvars
import errno
import functools
import inspect
import itertools
import logging
import os
import signal
import socket
import ssl as ssl_module
import stat
import sys
import threading
import traceback
import warnings
import weakref
from asyncio.staggered import staggered_race
from asyncio.trsock import TransportSocket
from typing import Any

from ._core import LoopCore, numeric_addrinfo
from .extras import ExtrasMixin
from .tls import SSLTransport

logger = logging.getLogger("asyncio")

_DEBUG_STACK_DEPTH = 10
# What connect() on a non-blocking socket answers while it is under way (the
# errnos of BlockingIOError and InterruptedError).
_CONNECTING = frozenset((errno.EINPROGRESS, errno.EAGAIN, errno.EALREADY, errno.EINTR))
_orphaned_wakeup_sockets: list[socket.socket] = []  # see Loop._close_signal_socket

# Every loop of the process, for the fork hook below. Plain weakrefs (no
# weakref callbacks) avoid GC mutating the container during fork().
_loops: list[weakref.ref[Loop]] = []
_loops_lock = threading.Lock()
_fork_locked: list[Loop] = []


def _register_loop(loop: Loop) -> None:
    ref = weakref.ref(loop)
    with _loops_lock:
        if len(_loops) >= 64:
            _loops[:] = [r for r in _loops if r() is not None]
        _loops.append(ref)


def _before_fork() -> None:
    _loops_lock.acquire()
    locked: list[Loop] = []
    try:
        alive: list[weakref.ref[Loop]] = []
        for ref in _loops:
            loop = ref()
            if loop is not None:
                alive.append(ref)
                loop._lock_for_fork()
                locked.append(loop)
        _loops[:] = alive
        _fork_locked[:] = locked
    except BaseException:
        for loop in reversed(locked):
            loop._unlock_after_fork()
        _fork_locked.clear()
        _loops_lock.release()
        raise


def _after_fork_in_parent() -> None:
    locked = list(_fork_locked)
    _fork_locked.clear()
    try:
        for loop in reversed(locked):
            loop._unlock_after_fork()
    finally:
        _loops_lock.release()


def _after_fork_in_child() -> None:
    global _loops_lock
    _loops_lock = threading.Lock()
    locked = list(_fork_locked)
    _fork_locked.clear()
    _loops.clear()
    for loop in locked:
        loop._after_fork(lock_held=True)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=_before_fork,
        after_in_parent=_after_fork_in_parent,
        after_in_child=_after_fork_in_child,
    )


def _stop_when_done(fut):
    if not fut.cancelled():
        exc = fut.exception()
        if isinstance(exc, (SystemExit, KeyboardInterrupt)):
            return
    fut.get_loop().stop()


def _noop_signal_handler(signum, frame):
    """The loop reads the signal from the wake-up socket instead."""


def _interleave_addrinfos(infos, first_family_count=1):
    """Order addresses for Happy Eyeballs (RFC 8305, section 4): the address
    families take turns, after `first_family_count` addresses of the family
    the resolver put first."""
    by_family = {}
    for info in infos:
        by_family.setdefault(info[0], []).append(info)
    groups = list(by_family.values())
    ordered = []
    if first_family_count > 1:
        ordered.extend(groups[0][:first_family_count - 1])
        del groups[0][:first_family_count - 1]
    for row in itertools.zip_longest(*groups):
        ordered.extend(info for info in row if info is not None)
    return ordered


def _check_ssl_args(ssl, handshake_timeout, shutdown_timeout, *, allow_false=False):
    if ssl is not None and not (allow_false and ssl is False) and not isinstance(ssl, ssl_module.SSLContext):
        raise TypeError("ssl argument must be an SSLContext or None")
    if handshake_timeout is not None and not ssl:
        raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
    if shutdown_timeout is not None and not ssl:
        raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")


def _check_not_ssl_socket(sock):
    """The loop works on the descriptor: what it writes to an `SSLSocket`
    would go out in the clear."""
    if isinstance(sock, ssl_module.SSLSocket):
        raise TypeError("Socket cannot be of type SSLSocket")


class Server(asyncio.AbstractServer):
    """What `create_server` returns."""

    def __init__(self, loop, sockets, protocol_factory, ssl_context, backlog,
                 ssl_handshake_timeout, ssl_shutdown_timeout):
        self._loop = loop
        self._sockets = sockets
        self._clients = set()
        self._waiters = set()
        self._protocol_factory = protocol_factory
        self._backlog = backlog
        self._ssl_context = ssl_context
        self._ssl_handshake_timeout = ssl_handshake_timeout
        self._ssl_shutdown_timeout = ssl_shutdown_timeout
        self._serving = False
        self._serving_forever_fut = None
        self._unix_paths = {}   # socket -> (path, inode) to unlink on close

    def __repr__(self):
        return f"<{type(self).__name__} sockets={self.sockets!r}>"

    # Transports call these two.
    def _attach(self, transport):
        self._clients.add(transport)

    def _detach(self, transport):
        self._clients.discard(transport)
        if not self._clients and self._sockets is None:
            self._wakeup()

    def _wakeup(self):
        waiters, self._waiters = self._waiters, None
        if waiters is None:
            return
        for waiter in waiters:
            if not waiter.done():
                waiter.set_result(None)

    def get_loop(self):
        return self._loop

    def is_serving(self):
        return self._serving

    @property
    def sockets(self):
        sockets = self._sockets
        if sockets is None:
            return ()
        # As asyncio: views that cannot close or read the listening sockets.
        return tuple(TransportSocket(sock) for sock in sockets)

    def _start_serving(self):
        # Several steps on loop-owned state: all on the loop's thread, or none.
        self._loop._core.run_owned(self._start_serving_owned)

    def _start_serving_owned(self):
        if self._serving:
            return
        sockets = self._sockets
        if sockets is None:
            raise RuntimeError(f"server {self!r} is closed")
        for sock in sockets:
            sock.listen(self._backlog)
        armed = []
        try:
            for sock in sockets:
                self._loop._core.listen(
                    self._protocol_factory, sock, self._ssl_context, self,
                    self._backlog, self._ssl_handshake_timeout, self._ssl_shutdown_timeout)
                armed.append(sock)
        except BaseException:
            for sock in armed:
                self._loop._core.unlisten(sock, self)
            raise
        self._serving = True

    async def start_serving(self):
        self._start_serving()
        await asyncio.sleep(0)

    async def serve_forever(self):
        if self._serving_forever_fut is not None:
            raise RuntimeError(f"server {self!r} is already being awaited on serve_forever()")
        if self._sockets is None:
            raise RuntimeError(f"server {self!r} is closed")
        self._start_serving()
        self._serving_forever_fut = self._loop.create_future()
        try:
            await self._serving_forever_fut
        except asyncio.CancelledError:
            try:
                self.close()
                self.close_clients()  # as asyncio: do not wait for idle clients
                await self.wait_closed()
            finally:
                raise
        finally:
            self._serving_forever_fut = None

    def close(self):
        self._loop._core.run_owned(self._close_owned)

    def _close_owned(self):
        sockets = self._sockets
        if sockets is None:
            return
        self._sockets = None
        for sock in sockets:
            self._unlink_unix_path(sock)
            # The core closes the socket: at once, or (io_uring) as soon as no
            # queued request names its descriptor any more.
            self._loop._core.unlisten(sock, self)
        self._serving = False
        if self._serving_forever_fut is not None and not self._serving_forever_fut.done():
            self._serving_forever_fut.cancel()
            self._serving_forever_fut = None
        if not self._clients:
            self._wakeup()

    def _remember_unix_path(self, sock):
        """`cleanup_socket`: note the socket file so close() can remove it."""
        path = sock.getsockname()
        if not path or path[0] in (0, "\x00"):
            return  # unnamed or abstract: nothing on disk
        try:
            st = os.lstat(path)
            if stat.S_ISSOCK(st.st_mode):
                self._unix_paths[sock] = (path, st.st_dev, st.st_ino)
        except OSError:
            pass

    def _unlink_unix_path(self, sock):
        entry = self._unix_paths.pop(sock, None)
        if entry is None:
            return
        path, dev, inode = entry
        try:
            # Only if it is still our file: another server may have replaced it.
            st = os.lstat(path)
            if stat.S_ISSOCK(st.st_mode) and st.st_dev == dev and st.st_ino == inode:
                os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError as err:
            logger.error("Unable to clean up listening UNIX socket %r: %r", path, err)

    def close_clients(self):
        for transport in list(self._clients):
            transport.close()

    def abort_clients(self):
        for transport in list(self._clients):
            transport.abort()

    async def wait_closed(self):
        if self._waiters is None:
            return
        waiter = self._loop.create_future()
        self._waiters.add(waiter)
        try:
            await waiter
        finally:
            if self._waiters is not None:
                self._waiters.discard(waiter)


class Loop(LoopCore, ExtrasMixin, asyncio.AbstractEventLoop):  # type: ignore[misc]
    def __init__(self, *, backend: str | None = None) -> None:
        self._init_core(backend)
        # As asyncio: `python -X dev` and PYTHONASYNCIODEBUG switch debug mode on.
        self._debug = sys.flags.dev_mode or (
            not sys.flags.ignore_environment and bool(os.environ.get("PYTHONASYNCIODEBUG")))
        _register_loop(self)
        self._exception_handler = None
        self._default_executor = None
        self._executor_shutdown_called = False
        self._coroutine_origin_tracking_enabled = False
        self._coroutine_origin_tracking_saved_depth = 0
        self._asyncgens: weakref.WeakSet[Any] = weakref.WeakSet()
        self._asyncgens_shutdown_called = False
        self._signal_handlers: dict[int, Any] = {}
        self._signal_rsock = None
        self._signal_wsock = None
        self._signal_wakeup_set = False

    def _after_fork(self, *, lock_held=False):
        """In a forked child (see Core._abandon): this loop is closed here.
        Its ring, epoll set and signal wake-up socket are the parent's."""
        self._abandon_after_fork(lock_held)
        sigs = list(self._signal_handlers)
        self._signal_handlers = {}
        for sig in sigs:
            try:
                if signal.getsignal(sig) is _noop_signal_handler:
                    handler = signal.default_int_handler if sig == signal.SIGINT else signal.SIG_DFL
                    signal.signal(sig, handler)
            except (ValueError, OSError):
                pass
        rsock, wsock = self._signal_rsock, self._signal_wsock
        self._signal_rsock = self._signal_wsock = None
        if self._signal_wakeup_set:
            self._signal_wakeup_set = False
            try:
                signal.set_wakeup_fd(-1)  # or this process's signals would reach the parent's loop
            except (ValueError, OSError):
                pass
        for sock in (rsock, wsock):
            if sock is not None:
                sock.close()
        self._default_executor = None  # its threads did not come along

    def __repr__(self):
        return (f"<{type(self).__name__} running={self.is_running()} "
                f"closed={self.is_closed()} debug={self.get_debug()}>")

    def _set_coroutine_origin_tracking(self, enabled):
        if bool(enabled) == bool(self._coroutine_origin_tracking_enabled):
            return
        if enabled:
            self._coroutine_origin_tracking_saved_depth = sys.get_coroutine_origin_tracking_depth()
            sys.set_coroutine_origin_tracking_depth(_DEBUG_STACK_DEPTH)
        else:
            sys.set_coroutine_origin_tracking_depth(self._coroutine_origin_tracking_saved_depth)
        self._coroutine_origin_tracking_enabled = bool(enabled)

    def _sync_coroutine_origin_tracking(self):
        self._set_coroutine_origin_tracking(self._debug)

    def set_debug(self, enabled):
        super().set_debug(enabled)
        if self.is_running():
            if self._core.on_owner_thread():
                self._set_coroutine_origin_tracking(enabled)
            else:
                self.call_soon_threadsafe(self._sync_coroutine_origin_tracking)

    # -- running -------------------------------------------------------------

    def run_forever(self):
        self._check_closed()
        if self.is_running():
            raise RuntimeError("This event loop is already running")
        if asyncio._get_running_loop() is not None:
            raise RuntimeError("Cannot run the event loop while another loop is running")
        old_hooks = sys.get_asyncgen_hooks()
        sys.set_asyncgen_hooks(firstiter=self._asyncgen_firstiter,
                               finalizer=self._asyncgen_finalizer)
        # Debug mode: "coroutine ... was never awaited" says where it was created.
        self._set_coroutine_origin_tracking(self._debug)
        asyncio._set_running_loop(self)
        try:
            self._run_turns()
        finally:
            asyncio._set_running_loop(None)
            self._set_coroutine_origin_tracking(False)
            sys.set_asyncgen_hooks(*old_hooks)

    def run_until_complete(self, future):
        self._check_closed()
        if self.is_running():
            raise RuntimeError("This event loop is already running")
        if asyncio._get_running_loop() is not None:
            # Before the coroutine becomes a task that nothing would run.
            raise RuntimeError("Cannot run the event loop while another loop is running")
        new_task = not asyncio.isfuture(future)
        future = asyncio.ensure_future(future, loop=self)
        if new_task:
            # An internal task whose caller has no reference to it should not
            # log "Task was destroyed but it is pending!" if the run is stopped.
            future._log_destroy_pending = False
        running = True

        def stop_when_done(fut):
            # Called after this run has ended if it was interrupted (Ctrl-C) or
            # stopped just as the future completed: the next run goes on.
            if running:
                _stop_when_done(fut)

        future.add_done_callback(stop_when_done)
        try:
            self.run_forever()
        except BaseException:
            if new_task and future.done() and not future.cancelled():
                # The caller cannot retrieve it: mark the exception retrieved.
                future.exception()
            raise
        finally:
            running = False
            future.remove_done_callback(stop_when_done)
        if not future.done():
            raise RuntimeError("Event loop stopped before Future completed.")
        return future.result()

    def close(self):
        if self.is_running():
            raise RuntimeError("Cannot close a running event loop")
        if self.is_closed():
            return
        # Every step as the loop's owner, or none: a close refused because
        # another thread holds the loop must not have shut anything down.
        self._core.run_owned(self._close_owned)

    def _close_owned(self):
        if self.is_closed():
            return
        for sig in list(self._signal_handlers):
            try:
                self.remove_signal_handler(sig)
            except ValueError:
                # Not the main thread (interpreter shutdown / cross-thread close).
                self._signal_handlers.pop(sig, None)
        self._close_signal_socket()
        self._executor_shutdown_called = True
        executor, self._default_executor = self._default_executor, None
        if executor is not None:
            executor.shutdown(wait=False)
        self._close_core()

    def __del__(self, _warn=warnings.warn):
        if self._core is not None and not self.is_closed():
            _warn(f"unclosed event loop {self!r}", ResourceWarning, source=self)
            try:
                if not self.is_running():
                    self.close()
            except Exception:
                pass

    # -- exception handler ---------------------------------------------------

    def get_exception_handler(self):
        return self._exception_handler

    def set_exception_handler(self, handler):
        if handler is not None and not callable(handler):
            raise TypeError(f"A callable object or None is expected, got {handler!r}")
        self._exception_handler = handler

    def default_exception_handler(self, context):
        message = context.get("message") or "Unhandled exception in event loop"
        exception = context.get("exception")
        exc_info = (type(exception), exception, exception.__traceback__) if exception is not None else False
        if "source_traceback" not in context:
            current = self._current_handle  # debug mode only
            if current is not None and current._source_traceback:
                context["handle_traceback"] = current._source_traceback
        lines = [message]
        for key in sorted(context):
            if key in ("message", "exception"):
                continue
            value = context[key]
            if key == "source_traceback":
                value = "Object created at (most recent call last):\n" + \
                    "".join(traceback.format_list(value)).rstrip()
            elif key == "handle_traceback":
                value = "Handle created at (most recent call last):\n" + \
                    "".join(traceback.format_list(value)).rstrip()
            else:
                value = repr(value)
            lines.append(f"{key}: {value}")
        logger.error("\n".join(lines), exc_info=exc_info)

    def call_exception_handler(self, context):
        handler = self._exception_handler
        if handler is None:
            try:
                self.default_exception_handler(context)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                logger.error("Exception in default exception handler", exc_info=True)
            return
        try:
            # In the context of the task, future or handle that failed, as
            # asyncio does: the handler sees the context variables they set.
            thing = context.get("task")
            if thing is None:
                thing = context.get("future")
            if thing is None:
                thing = context.get("handle")
            ctx = thing.get_context() if thing is not None and hasattr(thing, "get_context") else None
            if ctx is not None and hasattr(ctx, "run"):
                ctx.run(handler, self, context)
            else:
                handler(self, context)
        except (SystemExit, KeyboardInterrupt):
            raise
        except BaseException as exc:
            try:
                self.default_exception_handler({
                    "message": "Unhandled error in exception handler",
                    "exception": exc,
                    "context": context,
                })
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException:
                logger.error("Exception in default exception handler while handling "
                             "an unexpected error in custom exception handler", exc_info=True)

    # -- async generators ----------------------------------------------------

    def _asyncgen_firstiter(self, agen):
        if self._asyncgens_shutdown_called:
            warnings.warn(f"asynchronous generator {agen!r} was scheduled after "
                          f"loop.shutdown_asyncgens() call", ResourceWarning, source=self)
        self._asyncgens.add(agen)

    def _asyncgen_finalizer(self, agen):
        self._asyncgens.discard(agen)
        if not self.is_closed():
            coro = agen.aclose()
            try:
                self.call_soon_threadsafe(self.create_task, coro)
            except RuntimeError:
                coro.close()

    async def shutdown_asyncgens(self):
        self._asyncgens_shutdown_called = True
        if not len(self._asyncgens):
            return
        closing = list(self._asyncgens)
        self._asyncgens.clear()
        results = await asyncio.gather(*[ag.aclose() for ag in closing], return_exceptions=True)
        for result, agen in zip(results, closing):
            if isinstance(result, Exception):
                self.call_exception_handler({
                    "message": f"an error occurred during closing of asynchronous generator {agen!r}",
                    "exception": result,
                    "asyncgen": agen,
                })

    # -- executors and DNS ---------------------------------------------------

    def run_in_executor(self, executor, func, *args):
        self._check_closed()
        if self._debug:
            if asyncio.iscoroutine(func) or inspect.iscoroutinefunction(func):
                raise TypeError("coroutines cannot be used with run_in_executor()")
            if not callable(func):
                raise TypeError(f"a callable object was expected by run_in_executor(), got {func!r}")
        if executor is None:
            executor = self._default_executor
            if self._executor_shutdown_called:
                raise RuntimeError("Executor shutdown has been called")
            if executor is None:
                executor = concurrent.futures.ThreadPoolExecutor(thread_name_prefix="asyncio")
                self._default_executor = executor
        return asyncio.wrap_future(executor.submit(func, *args), loop=self)

    def set_default_executor(self, executor):
        if not isinstance(executor, concurrent.futures.ThreadPoolExecutor):
            raise TypeError("executor must be ThreadPoolExecutor instance")
        self._default_executor = executor

    async def shutdown_default_executor(self, timeout=None):
        self._executor_shutdown_called = True
        executor = self._default_executor
        if executor is None:
            return
        future = self.create_future()

        def work():
            try:
                executor.shutdown(wait=True)
            except Exception as exc:
                if not self.is_closed():
                    try:
                        self.call_soon_threadsafe(_set_exception, future, exc)
                    except RuntimeError:
                        pass
            else:
                if not self.is_closed():
                    try:
                        self.call_soon_threadsafe(_set_result, future, None)
                    except RuntimeError:
                        pass

        thread = threading.Thread(target=work)
        thread.start()
        try:
            async with asyncio.timeout(timeout):
                await future
        except TimeoutError:
            warnings.warn(f"The executor did not finishing joining its threads within "
                          f"{timeout} seconds.", RuntimeWarning, stacklevel=2)
            executor.shutdown(wait=False)
        else:
            thread.join()

    async def getaddrinfo(self, host, port, *, family=0, type=0, proto=0, flags=0):
        return await self.run_in_executor(
            None, socket.getaddrinfo, host, port, family, type, proto, flags)

    async def getnameinfo(self, sockaddr, flags=0):
        return await self.run_in_executor(None, socket.getnameinfo, sockaddr, flags)

    async def _resolve(self, host, port, *, family=0, type=socket.SOCK_STREAM, proto=0, flags=0):
        info = numeric_addrinfo(host, port, family, type, proto)
        if info is not None:
            return [info]
        infos = await self.getaddrinfo(host, port, family=family, type=type, proto=proto, flags=flags)
        if not infos:
            raise OSError(f"getaddrinfo({host!r}) returned empty list")
        return infos

    # -- signals -------------------------------------------------------------

    def add_signal_handler(self, sig, callback, *args):
        if not self._core.on_owner_thread():
            return self._core.run_owned(self.add_signal_handler, sig, callback, *args)
        if asyncio.iscoroutine(callback) or inspect.iscoroutinefunction(callback):
            raise TypeError("coroutines cannot be used with add_signal_handler()")
        self._check_signal(sig)
        self._check_closed()
        if self._signal_rsock is None:
            rsock, wsock = socket.socketpair()
            rsock.setblocking(False)
            wsock.setblocking(False)
            try:
                self.add_reader(rsock.fileno(), self._read_signals)
            except BaseException:
                rsock.close()
                wsock.close()
                raise
            self._signal_rsock, self._signal_wsock = rsock, wsock
        try:
            # On every call, as asyncio: another loop may have reset it.
            signal.set_wakeup_fd(self._signal_wsock.fileno(), warn_on_full_buffer=False)
            self._signal_wakeup_set = True
        except (ValueError, OSError) as exc:
            if not self._signal_handlers:
                self._close_signal_socket()
            raise RuntimeError(str(exc)) from None
        # Each handler runs in the context it was added in, as under asyncio.
        self._signal_handlers[sig] = (callback, args, contextvars.copy_context())
        try:
            signal.signal(sig, _noop_signal_handler)
            signal.siginterrupt(sig, False)
        except OSError as exc:
            del self._signal_handlers[sig]
            if not self._signal_handlers:
                self._close_signal_socket()
            if exc.errno == errno.EINVAL:
                raise RuntimeError(f"sig {sig} cannot be caught") from None
            raise

    def remove_signal_handler(self, sig):
        if not self._core.on_owner_thread():
            return self._core.run_owned(self.remove_signal_handler, sig)
        self._check_signal(sig)
        if sig not in self._signal_handlers:
            return False
        handler = signal.default_int_handler if sig == signal.SIGINT else signal.SIG_DFL
        try:
            signal.signal(sig, handler)
        except OSError as exc:
            if exc.errno == errno.EINVAL:
                raise RuntimeError(f"sig {sig} cannot be caught") from None
            raise
        del self._signal_handlers[sig]
        if not self._signal_handlers:
            self._close_signal_socket()
        return True

    def _check_signal(self, sig):
        if not isinstance(sig, int):
            raise TypeError(f"sig must be an int, not {sig!r}")
        if sig not in signal.valid_signals():
            raise ValueError(f"invalid signal number {sig}")

    def _read_signals(self):
        rsock = self._signal_rsock
        if rsock is None:
            return
        try:
            data = rsock.recv(4096)
        except (BlockingIOError, InterruptedError):
            return
        for signum in data:
            entry = self._signal_handlers.get(signum)
            if entry is not None:
                callback, args, context = entry
                self.call_soon(callback, *args, context=context)

    def _close_signal_socket(self):
        rsock, wsock = self._signal_rsock, self._signal_wsock
        if rsock is None:
            return
        if not self.is_closed():
            self.remove_reader(rsock.fileno())
        self._signal_rsock = self._signal_wsock = None
        if self._signal_wakeup_set:
            self._signal_wakeup_set = False
            try:
                signal.set_wakeup_fd(-1)
            except (ValueError, OSError):
                # Not the main thread: the process keeps writing a byte per
                # signal to this descriptor number. Leave the pair open (two
                # descriptors) instead of letting the number go to a file
                # that would then receive those bytes.
                _orphaned_wakeup_sockets.append((rsock, wsock))
                return
        rsock.close()
        wsock.close()

    # -- sock_* --------------------------------------------------------------

    async def _sock_io(self, sock, writing, method, *args):
        """Run `method(*args)` now, or each time the socket becomes ready."""
        if type(sock) is not socket.socket:  # asked first: isinstance() is slow to say no
            _check_not_ssl_socket(sock)
        if self._debug and sock.gettimeout() != 0:  # as asyncio: checked in debug mode
            raise ValueError("the socket must be non-blocking")
        try:
            return method(*args)
        except (BlockingIOError, InterruptedError):
            pass
        future = self.create_future()
        fd = sock.fileno()

        def ready():
            if future.done():
                return
            try:
                result = method(*args)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(result)

        if writing:
            self.add_writer(fd, ready)
            handle = self._core._watch_handle(fd, 1)
        else:
            self.add_reader(fd, ready)
            handle = self._core._watch_handle(fd, 0)
        try:
            return await future
        finally:
            self._unwatch(fd, writing, handle)

    def _unwatch(self, fd, writing, handle):
        """Drop the fd callback `handle`, unless a later registration for the
        same fd has replaced (and so cancelled) it: a cancelled `sock_recv`
        finishes after the next `sock_recv` on that socket has started."""
        if handle is None or handle.cancelled() or self.is_closed():
            return
        if writing:
            self.remove_writer(fd)
        else:
            self.remove_reader(fd)

    async def sock_recv(self, sock, n):
        if type(sock) is not socket.socket:
            _check_not_ssl_socket(sock)
        if self._debug and sock.gettimeout() != 0:
            raise ValueError("the socket must be non-blocking")
        try:
            return sock.recv(n)
        except (BlockingIOError, InterruptedError):
            pass
        future = self.create_future()
        fd = sock.fileno()

        def ready():
            if future.done():
                return
            try:
                result = sock.recv(n)
            except (BlockingIOError, InterruptedError):
                return
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(result)

        self.add_reader(fd, ready)
        handle = self._core._watch_handle(fd, 0)
        try:
            return await future
        finally:
            self._unwatch(fd, False, handle)

    async def sock_recv_into(self, sock, buf):
        return await self._sock_io(sock, False, sock.recv_into, buf)

    async def sock_recvfrom(self, sock, bufsize):
        return await self._sock_io(sock, False, sock.recvfrom, bufsize)

    async def sock_recvfrom_into(self, sock, buf, nbytes=0):
        if not nbytes:
            nbytes = len(buf)
        return await self._sock_io(sock, False, sock.recvfrom_into, buf, nbytes)

    async def sock_sendall(self, sock, data):
        if type(sock) is not socket.socket:
            _check_not_ssl_socket(sock)
        if self._debug and sock.gettimeout() != 0:
            raise ValueError("the socket must be non-blocking")
        blocked = False
        sent = 0
        if type(data) is bytes:
            if not data:
                return
            try:
                sent = sock.send(data)
            except (BlockingIOError, InterruptedError):
                blocked = True
            else:
                if sent == len(data):
                    return
        raw_view = memoryview(data)
        view = raw_view
        try:
            if raw_view.ndim != 1 or raw_view.format != "B":
                view = raw_view.cast("B")
            if sent:
                next_view = view[sent:]
                if view is not raw_view:
                    view.release()
                view = next_view
            if not view.nbytes:
                return
            if not blocked:
                while view.nbytes:
                    try:
                        sent = sock.send(view)
                    except (BlockingIOError, InterruptedError):
                        break
                    next_view = view[sent:]
                    if view is not raw_view:
                        view.release()
                    view = next_view
                else:
                    return
            future = self.create_future()
            fd = sock.fileno()

            def ready():
                nonlocal view
                if future.done():
                    return
                try:
                    sent = sock.send(view)
                except (BlockingIOError, InterruptedError):
                    return
                except (SystemExit, KeyboardInterrupt):
                    raise
                except BaseException as exc:
                    future.set_exception(exc)
                    return
                next_view = view[sent:]
                if view is not raw_view:
                    view.release()
                view = next_view
                if not view.nbytes:
                    future.set_result(None)

            self.add_writer(fd, ready)
            handle = self._core._watch_handle(fd, 1)
            try:
                await future
            finally:
                self._unwatch(fd, True, handle)
        finally:
            if view is not raw_view:
                view.release()
            raw_view.release()

    async def sock_sendto(self, sock, data, address):
        return await self._sock_io(sock, True, sock.sendto, data, address)

    async def sock_accept(self, sock):
        def attempt():
            conn, address = sock.accept()
            conn.setblocking(False)
            return conn, address

        return await self._sock_io(sock, False, attempt)

    async def sock_connect(self, sock, address):
        _check_not_ssl_socket(sock)
        if self._debug and sock.gettimeout() != 0:
            raise ValueError("the socket must be non-blocking")
        if sock.family in (socket.AF_INET, socket.AF_INET6):
            infos = await self._resolve(*address[:2], family=sock.family, type=sock.type, proto=sock.proto)
            # Keep the caller's IPv6 flow info and scope id (a link-local
            # address is useless without its scope).
            resolved = infos[0][4]
            address = resolved[:2] + tuple(address[2:]) if len(address) > 2 else resolved
        err = sock.connect_ex(address)
        if not err:
            return
        if err not in _CONNECTING:
            raise OSError(err, os.strerror(err))
        future = self.create_future()
        fd = sock.fileno()

        def writable():
            if future.done():
                return
            try:
                err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                future.set_exception(exc)
                return
            if err:
                future.set_exception(OSError(err, f"Connect call failed {address}"))
            else:
                future.set_result(None)

        self.add_writer(fd, writable)
        handle = self._core._watch_handle(fd, 1)
        try:
            await future
        finally:
            self._unwatch(fd, True, handle)

    # -- transports ----------------------------------------------------------

    def _make_tls_transport(self, sock, protocol, sslcontext, waiter=None, *,
                            server_side=False, server_hostname=None, extra=None,
                            server=None, handshake_timeout=None, shutdown_timeout=None,
                            passed=True):
        tls = SSLTransport(
            self, protocol, sslcontext, waiter, server_side, server_hostname,
            handshake_timeout, shutdown_timeout)
        self._core.make_transport(sock, tls, None, extra, server, passed)
        return tls

    async def _transport_for(self, sock, protocol_factory, ssl, server_hostname,
                             handshake_timeout, shutdown_timeout, *, server_side=False, passed=True):
        if passed:
            _check_not_ssl_socket(sock)
        try:
            sock.setblocking(False)
            protocol = protocol_factory()
            waiter = self.create_future()
            if ssl:
                if ssl is True:
                    sslcontext = ssl_module.create_default_context()
                    if not server_hostname:
                        sslcontext.check_hostname = False  # as asyncio: "" means no name check
                else:
                    sslcontext = ssl
                transport = self._make_tls_transport(
                    sock, protocol, sslcontext, waiter, server_side=server_side,
                    server_hostname=server_hostname,
                    handshake_timeout=handshake_timeout, shutdown_timeout=shutdown_timeout,
                    passed=passed)
            else:
                transport = self._core.make_transport(sock, protocol, waiter, None, None, passed)
        except BaseException:
            if not (passed and self._core._fd_owned(sock)):
                sock.close()  # no transport or server owns it
            raise
        try:
            await waiter
        except BaseException:
            transport.close()
            raise
        finally:
            waiter = None  # the exception's traceback holds this frame: no cycle through the future
        return transport, protocol

    async def start_tls(self, transport, protocol, sslcontext, *, server_side=False,
                        server_hostname=None, ssl_handshake_timeout=None,
                        ssl_shutdown_timeout=None):
        if not isinstance(sslcontext, ssl_module.SSLContext):
            raise TypeError(f"sslcontext is expected to be an instance of ssl.SSLContext, got {sslcontext!r}")
        if not getattr(transport, "_start_tls_compatible", False):
            raise TypeError(f"transport {transport!r} is not supported by start_tls()")
        waiter = self.create_future()
        tls = SSLTransport(
            self, protocol, sslcontext, waiter, server_side, server_hostname,
            ssl_handshake_timeout, ssl_shutdown_timeout, call_connection_made=False)
        transport.pause_reading()
        if server_side:
            # A stream server that calls start_tls() after the client has
            # already sent its ClientHello has those bytes in its
            # StreamReader. asyncio moves them into the TLS layer here
            # (gh-142352); there is no public way to take them out.
            reader = getattr(protocol, "_stream_reader", None)
            buffered = getattr(reader, "_buffer", None)
            if isinstance(protocol, asyncio.StreamReaderProtocol) and buffered:
                tls._incoming.write(buffered)
                buffered.clear()
        transport.set_protocol(tls)
        made = self.call_soon(tls.connection_made, transport)
        resume = self.call_soon(transport.resume_reading)
        try:
            await waiter
        except BaseException:
            made.cancel()
            resume.cancel()
            if not tls._is_own_closing():
                tls._force_close(None)
                transport.abort()
            raise
        finally:
            waiter = None  # the exception's traceback holds this frame: no cycle through the future
        return tls

    # -- clients -------------------------------------------------------------

    async def create_connection(
            self, protocol_factory, host=None, port=None, *, ssl=None, family=0,
            proto=0, flags=0, sock=None, local_addr=None, server_hostname=None,
            ssl_handshake_timeout=None, ssl_shutdown_timeout=None,
            happy_eyeballs_delay=None, interleave=None, all_errors=False):
        if server_hostname is not None and not ssl:
            raise ValueError("server_hostname is only meaningful with ssl")
        if server_hostname is None and ssl:
            if not host:
                raise ValueError("You must set server_hostname when using ssl without a host")
            server_hostname = host
        if ssl is not None and not isinstance(ssl, (bool, ssl_module.SSLContext)):
            raise TypeError("ssl argument must be an SSLContext, bool or None")
        if ssl_handshake_timeout is not None and not ssl:
            raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
        if ssl_shutdown_timeout is not None and not ssl:
            raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")

        passed = sock is not None
        if host is not None or port is not None:
            if passed:
                raise ValueError("host/port and sock can not be specified at the same time")
            infos = await self._resolve(host, port, family=family, proto=proto, flags=flags)
            local_infos = None
            if local_addr is not None:
                local_infos = await self._resolve(*local_addr[:2], family=family, proto=proto, flags=flags)
                if len(local_addr) > 2:
                    extra_addr = tuple(local_addr[2:])
                    local_infos = [
                        (fam, stype, pr, cname, sa[:2] + extra_addr if fam == socket.AF_INET6 else sa)
                        for fam, stype, pr, cname, sa in local_infos
                    ]
            if happy_eyeballs_delay is not None and interleave is None:
                interleave = 1  # RFC 8305: alternate the address families
            if interleave:
                infos = _interleave_addrinfos(infos, interleave)
            errors = []
            try:
                if happy_eyeballs_delay is None:
                    # One address at a time, in order.
                    for info in infos:
                        try:
                            sock = await self._connect_one(info, local_infos)
                            break
                        except OSError as exc:
                            errors.append(exc)
                else:
                    # Happy Eyeballs: start the next address when the current
                    # one fails or has taken `happy_eyeballs_delay` seconds;
                    # the first to connect wins and the others are cancelled
                    # (each closes its own socket).
                    # The race also reports the CancelledError of each
                    # attempt it cancelled: the errors that count are kept
                    # here.
                    won = []

                    async def attempt(info):
                        try:
                            s = await self._connect_one(info, local_infos)
                        except OSError as exc:
                            errors.append(exc)
                            raise
                        won.append(s)
                        return s

                    try:
                        sock = (await staggered_race(
                            [functools.partial(attempt, info) for info in infos],
                            happy_eyeballs_delay, loop=self))[0]
                    except BaseException:
                        for s in won:
                            s.close()
                        raise
                    else:
                        for s in won:
                            if s is not sock:
                                s.close()
                    finally:
                        won.clear()
                if sock is None:
                    if not errors:
                        # Every attempt of the race failed with something else
                        # than an OSError, which the race does not hand on.
                        raise TimeoutError("create_connection failed")
                    if all_errors:
                        raise ExceptionGroup("create_connection failed", errors)
                    if len(errors) == 1:
                        raise errors[0]
                    first = str(errors[0])
                    if all(str(exc) == first for exc in errors):
                        raise errors[0]
                    raise OSError("Multiple exceptions: {}".format(", ".join(str(e) for e in errors)))
            finally:
                errors = None  # the exceptions hold this frame: break the cycle
        else:
            if sock is None:
                raise ValueError("host and port was not specified and no sock specified")
            if sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A Stream Socket was expected, got {sock!r}")
        return await self._transport_for(
            sock, protocol_factory, ssl, server_hostname,
            ssl_handshake_timeout, ssl_shutdown_timeout, passed=passed)

    async def _connect_one(self, info, local_infos):
        family, type_, proto, _, address = info
        sock = socket.socket(family=family, type=type_, proto=proto)
        try:
            sock.setblocking(False)
            if local_infos is not None:
                bound = False
                last = None
                for lfamily, _, _, _, laddr in local_infos:
                    if lfamily != family:
                        continue
                    try:
                        sock.bind(laddr)
                        bound = True
                        break
                    except OSError as exc:
                        last = OSError(exc.errno, f"error while attempting to bind on address {laddr!r}: {str(exc).lower()}")
                if not bound:
                    raise last or OSError(f"no matching local address with {family=} found")
            # connect_ex: a non-blocking TCP connect "fails" with EINPROGRESS
            # every time, and an exception costs more than the system call.
            # (TCP_NODELAY is set by Core.make_transport.)
            err = sock.connect_ex(address)
            if err in _CONNECTING:
                future = self.create_future()
                fd = sock.fileno()

                def writable():
                    if not future.done():
                        future.set_result(None)

                self.add_writer(fd, writable)
                handle = self._core._watch_handle(fd, 1)
                try:
                    await future
                finally:
                    self._unwatch(fd, True, handle)
                err = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                if err:
                    raise OSError(err, f"Connect call failed {address}")
            elif err:
                raise OSError(err, os.strerror(err))
            return sock
        except BaseException:
            sock.close()
            raise

    async def create_unix_connection(
            self, protocol_factory, path=None, *, ssl=None, sock=None,
            server_hostname=None, ssl_handshake_timeout=None, ssl_shutdown_timeout=None):
        if ssl:
            if server_hostname is None:
                raise ValueError("you have to pass server_hostname when using ssl")
        else:
            if server_hostname is not None:
                raise ValueError("server_hostname is only meaningful with ssl")
            if ssl_handshake_timeout is not None:
                raise ValueError("ssl_handshake_timeout is only meaningful with ssl")
            if ssl_shutdown_timeout is not None:
                raise ValueError("ssl_shutdown_timeout is only meaningful with ssl")
        passed = sock is not None
        if path is not None:
            if passed:
                raise ValueError("path and sock can not be specified at the same time")
            path = os.fspath(path)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0)
            try:
                sock.setblocking(False)
                await self.sock_connect(sock, path)
            except BaseException:
                sock.close()
                raise
        else:
            if sock is None:
                raise ValueError("no path and sock were specified")
            if sock.family != socket.AF_UNIX or sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A UNIX Domain Stream Socket was expected, got {sock!r}")
        return await self._transport_for(
            sock, protocol_factory, ssl, server_hostname,
            ssl_handshake_timeout, ssl_shutdown_timeout, passed=passed)

    async def connect_accepted_socket(
            self, protocol_factory, sock, *, ssl=None,
            ssl_handshake_timeout=None, ssl_shutdown_timeout=None):
        if sock.type != socket.SOCK_STREAM:
            raise ValueError(f"A Stream Socket was expected, got {sock!r}")
        if ssl is True:
            raise ValueError("Server side SSL needs a valid SSLContext")
        _check_ssl_args(ssl, ssl_handshake_timeout, ssl_shutdown_timeout, allow_false=True)
        return await self._transport_for(
            sock, protocol_factory, ssl, None,
            ssl_handshake_timeout, ssl_shutdown_timeout, server_side=True)

    # -- servers -------------------------------------------------------------

    async def create_server(
            self, protocol_factory, host=None, port=None, *,
            family=socket.AF_UNSPEC, flags=socket.AI_PASSIVE, sock=None, backlog=100,
            ssl=None, reuse_address=None, reuse_port=None, keep_alive=None,
            ssl_handshake_timeout=None, ssl_shutdown_timeout=None, start_serving=True):
        if isinstance(ssl, bool):
            raise TypeError("ssl argument must be an SSLContext or None")
        _check_ssl_args(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if host is not None or port is not None:
            if sock is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
            if reuse_address is None:
                reuse_address = True
            if host == "":
                hosts = [None]
            elif isinstance(host, str) or not isinstance(host, collections.abc.Iterable):
                hosts = [host]
            else:
                hosts = host
            results = await asyncio.gather(*[
                self._resolve(h, port, family=family, flags=flags) for h in hosts])
            infos = set(itertools.chain.from_iterable(results))
            sockets = []
            completed = False
            try:
                for af, socktype, proto, _, sa in infos:
                    try:
                        sock = socket.socket(af, socktype, proto)
                    except OSError:
                        # e.g. the host has IPv6 addresses but no IPv6 stack
                        continue
                    sockets.append(sock)
                    if reuse_address:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, True)
                    if reuse_port:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
                    if keep_alive:
                        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, True)
                    if af == socket.AF_INET6:
                        sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, True)
                    try:
                        sock.bind(sa)
                    except OSError as err:
                        msg = f"error while attempting to bind on address {sa!r}: {str(err).lower()}"
                        if err.errno == errno.EADDRNOTAVAIL:
                            sockets.pop()
                            sock.close()
                            continue
                        raise OSError(err.errno, msg) from None
                if not sockets:
                    raise OSError(f"could not bind on any address out of {[info[4] for info in infos]!r}")
                completed = True
            finally:
                if not completed:
                    for sock in sockets:
                        sock.close()
        else:
            if sock is None:
                raise ValueError("Neither host/port nor sock were specified")
            if sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A Stream Socket was expected, got {sock!r}")
            _check_not_ssl_socket(sock)
            sockets = [sock]
        for sock in sockets:
            sock.setblocking(False)
        server = Server(self, sockets, protocol_factory, ssl, backlog,
                        ssl_handshake_timeout, ssl_shutdown_timeout)
        if start_serving:
            try:
                server._start_serving()
                # One iteration, so the listeners are armed before returning.
                await asyncio.sleep(0)
            except BaseException:
                server.close()
                raise
        return server

    async def create_unix_server(
            self, protocol_factory, path=None, *, sock=None, backlog=100, ssl=None,
            ssl_handshake_timeout=None, ssl_shutdown_timeout=None,
            start_serving=True, cleanup_socket=True):
        if isinstance(ssl, bool):
            raise TypeError("ssl argument must be an SSLContext or None")
        _check_ssl_args(ssl, ssl_handshake_timeout, ssl_shutdown_timeout)
        if path is not None:
            if sock is not None:
                raise ValueError("path and sock can not be specified at the same time")
            path = os.fspath(path)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            # Remove a stale socket file left by an earlier run.
            if path and path[0] not in (0, "\x00"):
                try:
                    if stat.S_ISSOCK(os.stat(path).st_mode):
                        os.remove(path)
                except FileNotFoundError:
                    pass
                except OSError as err:
                    logger.error("Unable to check or remove stale UNIX socket %r: %r", path, err)
            try:
                sock.bind(path)
            except OSError as exc:
                sock.close()
                if exc.errno == errno.EADDRINUSE:
                    raise OSError(errno.EADDRINUSE, f"Address {path!r} is already in use") from None
                raise
            except BaseException:
                sock.close()
                raise
        else:
            if sock is None:
                raise ValueError("path was not specified, and no sock specified")
            if sock.family != socket.AF_UNIX or sock.type != socket.SOCK_STREAM:
                raise ValueError(f"A UNIX Domain Stream Socket was expected, got {sock!r}")
            _check_not_ssl_socket(sock)
        try:
            sock.setblocking(False)
        except BaseException:
            sock.close()
            raise
        server = Server(self, [sock], protocol_factory, ssl, backlog,
                        ssl_handshake_timeout, ssl_shutdown_timeout)
        if path is not None and cleanup_socket:
            server._remember_unix_path(sock)
        if start_serving:
            try:
                server._start_serving()
                await asyncio.sleep(0)
            except BaseException:
                server.close()
                raise
        if path is None and cleanup_socket:
            server._remember_unix_path(sock)
        return server


def _set_result(future, result):
    if not future.done():
        future.set_result(result)


def _set_exception(future, exc):
    if not future.done():
        future.set_exception(exc)
