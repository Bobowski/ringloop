"""`python -m ringloop`: what loops on this system get, and why."""

import errno
import os
import platform
import sys

import ringloop


def main():
    print(f"ringloop {ringloop.__version__}, Python {platform.python_version()}"
          f"{' (free-threaded)' if not getattr(sys, '_is_gil_enabled', lambda: True)() else ''}, "
          f"{platform.system()} {platform.release()} {platform.machine()}")
    if not ringloop.NATIVE:
        forced = os.environ.get("RINGLOOP_BACKEND")
        if forced:
            print(f"RINGLOOP_BACKEND={forced} (ignored on this system)")
        loop = ringloop.new_event_loop()
        try:
            print(f"engine: none for this system; new_event_loop() returns asyncio's loop ({type(loop).__name__})")
        finally:
            loop.close()
        return
    from ringloop._core import uring_probe

    forced = os.environ.get("RINGLOOP_BACKEND")
    if forced:
        print(f"RINGLOOP_BACKEND={forced}")
    if forced == "epoll":
        print("io_uring: skipped (RINGLOOP_BACKEND=epoll)")
    else:
        failure = uring_probe()
        if failure is None:
            print("io_uring: available")
        else:
            code, step = failure
            hint = {
                errno.ENOSYS: "the kernel has no io_uring",
                errno.EPERM: "not permitted (a seccomp or container policy, or kernel.io_uring_disabled)",
                errno.EACCES: "not permitted (a security policy)",
                errno.EINVAL: "the kernel is older than 6.1, or refuses this setup",
                errno.ENOMEM: "no memory for a ring: RLIMIT_MEMLOCK is too low (see `ulimit -l`)",
            }.get(code, "")
            print(f"io_uring: not available: {step} failed with {errno.errorcode.get(code, code)}"
                  f" ({os.strerror(code)}){': ' + hint if hint else ''}")
    try:
        with open("/proc/sys/kernel/io_uring_disabled") as f:
            print(f"kernel.io_uring_disabled = {f.read().strip()}")
    except OSError:
        pass
    try:
        import resource
        soft, _ = resource.getrlimit(resource.RLIMIT_MEMLOCK)
        print(f"RLIMIT_MEMLOCK = {'unlimited' if soft == resource.RLIM_INFINITY else f'{soft // 1024} KiB'}")
        nofile, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
        print(f"RLIMIT_NOFILE = {'unlimited' if nofile == resource.RLIM_INFINITY else nofile}")
    except (ImportError, OSError):
        pass
    iowait = os.environ.get("RINGLOOP_IOWAIT")
    if iowait:
        print(f"RINGLOOP_IOWAIT={iowait}")
    pwait2 = os.environ.get("RINGLOOP_EPOLL_PWAIT2")
    if pwait2:
        print(f"RINGLOOP_EPOLL_PWAIT2={pwait2}")
    loop = None
    try:
        loop = ringloop.new_event_loop()
        print(f"a new loop uses: {loop.backend}")
        flags = loop._core._ring_flags()
        if flags is not None:
            features = flags[0]
            no_iowait = bool(features & (1 << 17))
            print(f"IORING_FEAT_NO_IOWAIT: {'yes' if no_iowait else 'no'}")
    except (ValueError, OSError) as exc:
        print(f"a new loop fails: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        if loop is not None:
            loop.close()


if __name__ == "__main__":
    main()
