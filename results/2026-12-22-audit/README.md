# Audit of the epoll hardening branch, 2026-12-22

Machine: i7-6700K (4 cores, 8 threads), Linux 7.2, CPython 3.14.10, uvloop
as installed from PyPI, Stario 5.8.2. Other programs kept 3 to 8 CPUs busy the
whole time. Compare rows of one table; do not read req/s as capacity: in
`loops-*.txt` the server was busy 20 to 60 % of the time, waiting for the load
generator.
Instruction counts do not depend on the other programs.

| File | Holds |
| --- | --- |
| `matrix-3.14.txt` | every claim (`claims.py`) on asyncio, uvloop, 1.1.0 ("old") and the branch ("new"), by `matrix.py` |
| `fork-3.14t.txt` | the `fork()` claim without the GIL, the only place it shows |
| `halfclose_tls.py` | the TLS half-close case: which loop delivers the answer |
| `loops-1.txt`, `loops-2.txt` | the loops alone: `bench/compare.py --cpus 4 --pipeline 1,16`, 7x2 s and 5x2 s |
| `stario-time.txt` | `bench/run.py`, 5x2 s |
| `stario-instructions.txt` | `bench/exact.py`, 5 rounds |

In `matrix-3.14.txt` "BUG" is the script's label for the behaviour the claim
is about. Where asyncio carries it too, it is a choice, not a bug.

Not reproduced: a deadlock when a paused connection is reset, a descriptor
leak when a TLS connect is cancelled, memory freed under a send in flight, a
descriptor leak when a subprocess start is cancelled, a race in
`get_extra_info()`. The code written for them is harmless and stayed.
