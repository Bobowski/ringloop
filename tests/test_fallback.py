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


@pytest.mark.parametrize("fake_platform", ["darwin", "win32"])
def test_simulated_non_linux_fallback_and_cli_and_plugin(fake_platform, tmp_path):
    """Simulate macOS and Windows directly on Linux before importing ringloop."""
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    env = {**os.environ, "PYTHONPATH": src, "RINGLOOP_BACKEND": "epoll"}
    script = textwrap.dedent(f"""
        import asyncio, sys, warnings
        # Initialize the host asyncio policy before spoofing sys.platform so
        # win32 simulation on Linux doesn't try to import _overlapped.
        _init_loop = asyncio.new_event_loop()
        _init_loop.close()
        sys.platform = {fake_platform!r}
        warnings.simplefilter("error", RuntimeWarning)
        import ringloop

        assert not ringloop.NATIVE
        assert issubclass(ringloop.Loop, asyncio.AbstractEventLoop)
        assert issubclass(ringloop.Server, asyncio.AbstractServer)
        for cls in (ringloop.Loop, ringloop.Server):
            try:
                cls()
            except RuntimeError as exc:
                assert "needs Linux" in str(exc)
            else:
                raise AssertionError(f"{{cls}} did not raise RuntimeError")

        for bad in ("uring", "epoll", "bogus"):
            try:
                ringloop.new_event_loop(backend=bad)
            except ValueError:
                pass
            else:
                raise AssertionError(f"new_event_loop({{bad!r}}) did not raise ValueError")
            try:
                ringloop.run(asyncio.sleep(0), backend=bad)
            except ValueError:
                pass
            else:
                raise AssertionError(f"run({{bad!r}}) did not raise ValueError")

        for ok in (None, "", "auto"):
            loop = ringloop.new_event_loop(backend=ok)
            try:
                assert isinstance(loop, asyncio.AbstractEventLoop)
                assert not isinstance(loop, ringloop.Loop)
            finally:
                loop.close()

        ringloop.install()
        got = ringloop.run(asyncio.sleep(0, "ok"))
        assert got == "ok"
        print("SIM_OK")
    """)
    proc = subprocess.run(
        [sys.executable, "-W", "error::RuntimeWarning", "-c", script],
        capture_output=True, text=True, timeout=30, env=env,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "SIM_OK" in proc.stdout

    # Simulated CLI output with and without RINGLOOP_BACKEND.
    for extra_env in ({}, {"RINGLOOP_BACKEND": "epoll"}):
        cli_script = textwrap.dedent(f"""
            import asyncio, runpy, sys
            _init_loop = asyncio.new_event_loop()
            _init_loop.close()
            sys.platform = {fake_platform!r}
            sys.argv = ["ringloop"]
            runpy.run_module("ringloop", run_name="__main__")
        """)
        cli_env = {**os.environ, "PYTHONPATH": src}
        cli_env.pop("RINGLOOP_BACKEND", None)
        cli_env.update(extra_env)
        cli = subprocess.run(
            [sys.executable, "-c", cli_script],
            capture_output=True, text=True, timeout=30, env=cli_env,
        )
        assert cli.returncode == 0, cli.stdout + cli.stderr
        assert "engine: none for this system" in cli.stdout
        if extra_env:
            assert "RINGLOOP_BACKEND=epoll (ignored on this system)" in cli.stdout


def test_run_invalid_backend_no_runtime_warning():
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    cases = [({}, "bogus")]
    if ringloop.NATIVE:
        cases.append(({"RINGLOOP_BACKEND": "bogus"}, None))
    for env_override, arg in cases:
        env = {**os.environ, "PYTHONPATH": src}
        env.pop("RINGLOOP_BACKEND", None)
        env.update(env_override)
        script = textwrap.dedent(f"""
            import asyncio, warnings, ringloop
            warnings.simplefilter("error", RuntimeWarning)
            try:
                ringloop.run(asyncio.sleep(0), backend={arg!r})
            except ValueError:
                print("CLEAN_VALUE_ERROR")
            else:
                raise AssertionError("expected ValueError")
        """)
        proc = subprocess.run(
            [sys.executable, "-W", "error::RuntimeWarning", "-c", script],
            capture_output=True, text=True, timeout=30, env=env,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert "CLEAN_VALUE_ERROR" in proc.stdout


@pytest.mark.skipif(not ringloop.NATIVE, reason="Linux CLI error exit test")
def test_python_m_ringloop_invalid_backend_clean_exit():
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    env = {**os.environ, "PYTHONPATH": src, "RINGLOOP_BACKEND": "bogus"}
    proc = subprocess.run(
        [sys.executable, "-m", "ringloop"],
        capture_output=True, text=True, timeout=30, env=env,
    )
    assert proc.returncode == 1
    assert "Traceback" not in proc.stderr
    assert "unknown ringloop backend" in proc.stderr


@pytest.mark.skipif(not ringloop.NATIVE, reason="Linux Python 3.16+ plugin fallback test")
def test_pytest_plugin_python_316_policy_removal_fallback():
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    script = textwrap.dedent("""
        import asyncio, asyncio.unix_events, ringloop
        delattr(asyncio.unix_events, "_UnixDefaultEventLoopPolicy")
        import ringloop.pytest_plugin as plugin

        loop = asyncio.new_event_loop()
        try:
            assert isinstance(loop, ringloop.Loop), type(loop)
        finally:
            loop.close()

        async def check():
            return asyncio.get_running_loop()

        assert isinstance(asyncio.run(check()), ringloop.Loop)
        with asyncio.Runner() as runner:
            assert isinstance(runner.get_loop(), ringloop.Loop)
        assert "ringloop.loop.Loop" in plugin.pytest_report_header(None)
        print("PLUGIN_316_OK")
    """)
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True, text=True, timeout=30,
        env={**os.environ, "PYTHONPATH": src},
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PLUGIN_316_OK" in proc.stdout
