"""Shared pytest fixtures for ringloop.

On Linux every backend-parametrized test runs on both io_uring (when the kernel
allows it) and epoll. The io_uring probe is cached once per session so the suite
does not create and tear down hundreds of 4 MiB buffer rings during setup. On
macOS and Windows native backend tests skip cleanly while fallback and typing
tests run.
"""

import functools

import pytest

import ringloop


@functools.cache
def _uring_available() -> bool:
    if not ringloop.NATIVE:
        return False
    from ringloop._core import uring_probe

    return uring_probe() is None


@pytest.fixture(params=["uring", "epoll"])
def backend(request):
    if not ringloop.NATIVE:
        pytest.skip("native ringloop engine requires Linux")
    if request.param == "uring" and not _uring_available():
        pytest.skip("io_uring not available here")
    return request.param
