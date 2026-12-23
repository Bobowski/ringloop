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
