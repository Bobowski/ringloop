"""The package is typed (`py.typed`): type checkers must see `ringloop.Loop`
as the loop it is. The engine is compiled, so they read its types from
`_core.pyi`; without it pyright reported every method of a `ringloop.Loop`
as an unknown attribute, and mypy typed them as Any."""

import ast
import os
import re
import subprocess
import sys
import textwrap

import pytest

import ringloop

STUB = os.path.join(os.path.dirname(ringloop.__file__), "_core.pyi")


def test_the_engine_has_a_type_stub():
    assert os.path.exists(STUB)


@pytest.mark.skipif(not ringloop.NATIVE, reason="native extension only")
def test_the_stub_declares_only_what_the_engine_has():
    from ringloop import _core

    with open(STUB) as f:
        tree = ast.parse(f.read())
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            assert callable(getattr(_core, node.name, None)), node.name
        elif isinstance(node, ast.ClassDef):
            runtime = getattr(_core, node.name, None)
            assert isinstance(runtime, type), node.name
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name != "__getattr__":
                    assert hasattr(runtime, item.name), f"{node.name}.{item.name}"
                elif isinstance(item, ast.AnnAssign):
                    assert item.target.id in dir(runtime), f"{node.name}.{item.target.id}"


def test_mypy_sees_a_concrete_loop(tmp_path):
    pytest.importorskip("mypy")
    program = tmp_path / "user.py"
    program.write_text(textwrap.dedent("""
        import ringloop
        loop = ringloop.Loop()
        reveal_type(loop.backend)
        reveal_type(loop.call_soon(print))
        reveal_type(ringloop.new_event_loop())
        reveal_type(ringloop.NATIVE)
        loop.no_such_method()
    """))
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    proc = subprocess.run(
        [sys.executable, "-m", "mypy", "--no-incremental", "--follow-imports=silent", str(program)],
        capture_output=True, text=True, env={**os.environ, "MYPYPATH": src}, cwd=tmp_path)
    out = proc.stdout
    assert "Cannot instantiate abstract class" not in out, out
    revealed = dict(re.findall(r"user\.py:(\d+): note: Revealed type is \"(.*)\"", out))
    # mypy spells a union of literals in more than one way across versions:
    # Literal['uring', 'epoll'], Literal['uring'] | Literal['epoll'],
    # Union[Literal['uring'], Literal['epoll']].
    assert set(re.findall(r"'(\w+)'", revealed.get("4", ""))) == {"uring", "epoll"}, out
    assert "Any" not in revealed["4"], out
    assert revealed.get("5") == "asyncio.events.Handle", out
    assert revealed.get("6") == "asyncio.events.AbstractEventLoop", out
    assert revealed.get("7") in ("bool", "builtins.bool"), out
    assert '"Loop" has no attribute "no_such_method"' in out, out


def test_mypy_package_clean_across_platforms():
    pytest.importorskip("mypy")
    pkg = os.path.dirname(ringloop.__file__)
    for plat in ("linux", "darwin", "win32"):
        proc = subprocess.run(
            [sys.executable, "-m", "mypy", "--platform", plat, "--no-incremental", pkg],
            capture_output=True, text=True,
        )
        assert proc.returncode == 0, f"mypy --platform {plat} failed:\n{proc.stdout}\n{proc.stderr}"


def test_mypy_strict_consumer_across_platforms(tmp_path):
    pytest.importorskip("mypy")
    program = tmp_path / "strict_user.py"
    program.write_text(textwrap.dedent("""
        import asyncio
        import ringloop

        async def sample() -> int:
            return 42

        def handler(loop: asyncio.AbstractEventLoop, context: dict[str, object]) -> None:
            pass

        async def main() -> None:
            loop = ringloop.Loop()
            loop.set_debug(True)
            loop.set_exception_handler(handler)
            task = loop.create_task(sample())
            reveal_type(task)
            res = await task
            reveal_type(res)
            srv = await loop.create_server(asyncio.Protocol, "127.0.0.1", 0)
            reveal_type(srv)
            conn = await loop.create_connection(asyncio.Protocol, "127.0.0.1", 0)
            reveal_type(conn)
            loop.add_reader(0, lambda: None)
            srv.close()
            await srv.wait_closed()
            await loop.shutdown_default_executor()
            loop.close()

        ringloop.Loop().run_until_complete(main())
    """))
    src = os.path.dirname(os.path.dirname(ringloop.__file__))
    for plat in ("linux", "darwin", "win32"):
        proc = subprocess.run(
            [sys.executable, "-m", "mypy", "--strict", "--platform", plat,
             "--no-incremental", "--follow-imports=silent", str(program)],
            capture_output=True, text=True,
            env={**os.environ, "MYPYPATH": src}, cwd=tmp_path,
        )
        # Filter reveal_type notes separately; exit code must be 0 with no errors.
        errors = [line for line in proc.stdout.splitlines() if ": error:" in line]
        assert proc.returncode == 0 and not errors, f"mypy --strict --platform {plat}:\n{proc.stdout}\n{proc.stderr}"
        revealed = dict(re.findall(r"strict_user\.py:(\d+): note: Revealed type is \"(.*)\"", proc.stdout))
        assert "Task" in revealed.get("16", "") and "int" in revealed.get("16", ""), proc.stdout
        assert revealed.get("18") in ("int", "builtins.int"), proc.stdout
        assert "Server" in revealed.get("20", "") and "Any" not in revealed.get("20", ""), proc.stdout
        assert "Transport" in revealed.get("22", "") and "Any" not in revealed.get("22", ""), proc.stdout
