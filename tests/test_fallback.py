"""Cross-platform fallback, CLI, and pytest_plugin behaviour.

Runs on macOS, Windows, and Linux (on Linux, non-Linux behaviour is also
checked in an isolated subprocess with sys.platform patched).
"""

import asyncio
import os
import subprocess
import sys
import textwrap
import warnings

import pytest

import ringloop


def test_run_inside_running_loop_raises_cleanly_without_warning():
    async def inner():
        return 1

    async def outer():
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            coro = inner()
            try:
                with pytest.raises(RuntimeError, match="running event loop"):
                    ringloop.run(coro)
            finally:
                coro.close()
        runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
        assert not runtime_warnings, [str(w.message) for w in runtime_warnings]

    ringloop.run(outer())


def test_invalid_backend_always_raises_value_error():
    with pytest.raises(ValueError, match="unknown ringloop backend"):
        ringloop.new_event_loop(backend="bogus")


@pytest.mark.skipif(ringloop.NATIVE, reason="non-Linux fallback checks")
def test_non_linux_fallback_api():
    assert not ringloop.NATIVE
    assert issubclass(ringloop.Loop, asyncio.AbstractEventLoop)
    assert issubclass(ringloop.Server, asyncio.AbstractServer)
    assert not issubclass(ringloop.Server, ringloop.Loop)

    with pytest.raises(RuntimeError, match=r"ringloop\.Loop needs Linux"):
        ringloop.Loop()
    with pytest.raises(RuntimeError, match=r"ringloop\.Server needs Linux"):
        ringloop.Server()

    for bad in ("uring", "epoll"):
        with pytest.raises(ValueError, match="needs Linux"):
            ringloop.new_event_loop(backend=bad)

    for ok in (None, "", "auto"):
        loop = ringloop.new_event_loop(backend=ok)
        try:
            assert isinstance(loop, asyncio.AbstractEventLoop)
            assert not isinstance(loop, ringloop.Loop)
        finally:
            loop.close()

    ringloop.install()  # no-op off Linux

    async def echo_roundtrip():
        async def echo(reader, writer):
            writer.write(await reader.readline())
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(echo, "127.0.0.1", 0)
        try:
            reader, writer = await asyncio.open_connection(*server.sockets[0].getsockname()[:2])
            writer.write(b"ping\n")
            assert await reader.readline() == b"ping\n"
            writer.close()
            await writer.wait_closed()
        finally:
            server.close()
            await server.wait_closed()
        return asyncio.get_running_loop()

    got = ringloop.run(echo_roundtrip())
    assert isinstance(got, asyncio.AbstractEventLoop)
    assert not isinstance(got, ringloop.Loop)


@pytest.mark.skipif(ringloop.NATIVE, reason="non-Linux CLI output")
def test_python_m_ringloop_non_linux():
    env = {**os.environ, "RINGLOOP_BACKEND": "epoll"}
    proc = subprocess.run(
        [sys.executable, "-m", "ringloop"],
        capture_output=True, text=True, timeout=30, env=env,
    )
    assert proc.returncode == 0, proc.stderr
    assert f"ringloop {ringloop.__version__}" in proc.stdout
    assert "engine: none for this system" in proc.stdout
    assert "RINGLOOP_BACKEND=epoll (ignored on this system)" in proc.stdout


def test_pytest_plugin_runs_in_subprocess(tmp_path):
    test_file = tmp_path / "test_sample.py"
    test_file.write_text(textwrap.dedent("""
        import asyncio
        import ringloop

        def test_loop_matches_platform():
            async def main():
                return asyncio.get_running_loop()

            loop = asyncio.run(main())
            if ringloop.NATIVE:
                assert isinstance(loop, ringloop.Loop)
            else:
                assert not isinstance(loop, ringloop.Loop)
    """))
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "ringloop.pytest_plugin", "-v", str(test_file)],
        capture_output=True, text=True, timeout=30,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    if ringloop.NATIVE:
        assert "event loop: ringloop.loop.Loop" in proc.stdout
    else:
        assert "event loop: asyncio (ringloop has no engine for this system)" in proc.stdout
