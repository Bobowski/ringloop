"""ringloop: an asyncio event loop on io_uring (epoll fallback).

    import ringloop
    ringloop.run(main())

Works with any asyncio code: `Loop` implements `asyncio.AbstractEventLoop`
on its own engine and does not depend on asyncio's internal loop classes.

The engine is Linux-only. On other systems the package still installs and
`run()` / `new_event_loop()` use asyncio's own loop, so one program runs on a
developer's Mac and on the Linux server; `ringloop.NATIVE` says which it is.
"""

import asyncio
import inspect
import sys
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any, TypeVar

_T = TypeVar("_T")

__version__ = "1.2.3"

__all__ = ["Loop", "NATIVE", "Server", "__version__", "install", "new_event_loop", "run"]

#: True where the ringloop engine is used (Linux), False where
#: `new_event_loop()` returns asyncio's loop.
NATIVE: bool = sys.platform == "linux"

if TYPE_CHECKING:
    # The real classes, whatever platform the type checker assumes: code is
    # often checked on a laptop and run on a Linux server.
    from .loop import Loop, Server
elif NATIVE:
    from .loop import Loop, Server
else:
    class Loop(asyncio.AbstractEventLoop):
        """The ringloop event loop. Its engine needs Linux: on this system
        there are no instances (`isinstance(loop, ringloop.Loop)` is false)."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("ringloop.Loop needs Linux; ringloop.new_event_loop() "
                               "returns asyncio's loop on this system")

    class Server(asyncio.AbstractServer):
        """What `Loop.create_server` returns (Linux only)."""

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("ringloop.Server needs Linux; ringloop.new_event_loop() "
                               "returns asyncio's loop on this system")


_VALID_BACKENDS = (None, "", "auto", "uring", "epoll")


def new_event_loop(*, backend: str | None = None) -> asyncio.AbstractEventLoop:
    """A new loop. `backend`: "uring", "epoll", "auto", or None to choose
    (io_uring when the kernel allows it; RINGLOOP_BACKEND overrides).

    This is a loop factory: `asyncio.run(main(), loop_factory=ringloop.new_event_loop)`,
    `uvicorn --loop ringloop:new_event_loop`."""
    if backend not in _VALID_BACKENDS:
        raise ValueError(f"unknown ringloop backend {backend!r} (expected 'uring', 'epoll', or 'auto')")
    if not NATIVE:
        if backend not in (None, "", "auto"):
            raise ValueError(f"the {backend!r} backend needs Linux")
        return asyncio.new_event_loop()
    return Loop(backend=backend)


def run(main: Coroutine[Any, Any, _T], *, debug: bool | None = None, backend: str | None = None) -> _T:
    """`asyncio.run` on a ringloop loop."""
    def _factory() -> asyncio.AbstractEventLoop:
        try:
            return new_event_loop(backend=backend)
        except BaseException:
            if inspect.iscoroutine(main) and inspect.getcoroutinestate(main) == inspect.CORO_CREATED:
                main.close()
            raise

    return asyncio.run(main, debug=debug, loop_factory=_factory)


def install() -> None:
    """Make ringloop the loop that asyncio creates by default.

    For programs that cannot be given a loop factory: after this,
    `asyncio.run()`, `asyncio.new_event_loop()` and everything built on them
    (a server started by a framework, for one) get a ringloop loop. It
    works through asyncio's event loop policy, which Python 3.16 removes;
    there, and wherever a loop factory can be passed, pass
    `ringloop.new_event_loop`. On systems other than Linux it does nothing.
    """
    if not NATIVE or sys.platform != "linux":
        return
    if sys.platform == "linux":
        try:
            from asyncio.unix_events import _UnixDefaultEventLoopPolicy as base
        except ImportError:
            raise RuntimeError(
                "this Python has no event loop policies: pass "
                "loop_factory=ringloop.new_event_loop to asyncio.run() or asyncio.Runner()") from None
        from asyncio import events

        class EventLoopPolicy(base):
            _loop_factory = Loop

        # The public setter is the same with a DeprecationWarning.
        events._set_event_loop_policy(EventLoopPolicy())
