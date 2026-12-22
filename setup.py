import os
import sys

from setuptools import Extension, setup

ext_modules = []
if sys.platform == "linux":
    # The engine is io_uring and epoll. Elsewhere the package is pure Python
    # and hands out asyncio's loop (see ringloop/__init__.py).
    from Cython.Build import cythonize

    debug = os.environ.get("RINGLOOP_DEBUG_BUILD") == "1"
    compile_args = ["-std=gnu11"]
    if debug:
        compile_args += ["-O0", "-g3"]
    else:
        compile_args += ["-O2", "-fno-semantic-interposition", "-g0"]
    ext = Extension(
        "ringloop._core",
        ["src/ringloop/_core.pyx"],
        include_dirs=["src/ringloop"],
        depends=[
            "src/ringloop/ll_uring.h",
            "src/ringloop/ll_abi.h",
            "src/ringloop/ll_sync.h",
            "src/ringloop/_tls.pxi",
        ],  # rebuild when it changes; ship it in the sdist
        extra_compile_args=compile_args,
    )
    ext_modules = cythonize([ext], compiler_directives={"language_level": "3"})

setup(ext_modules=ext_modules)
