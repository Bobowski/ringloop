"""TLS over a ringloop transport.

`SSLTransport` lives in the Cython extension (`_core` via `_tls.pxi`) so the
raw transport feeds ciphertext straight from its receive buffer into OpenSSL's
memory BIO without an intermediate `bytes` allocation or Python wrapper calls.
"""

from ._core import HANDSHAKE_TIMEOUT, SHUTDOWN_TIMEOUT, SSLTransport

__all__ = ["HANDSHAKE_TIMEOUT", "SHUTDOWN_TIMEOUT", "SSLTransport"]
