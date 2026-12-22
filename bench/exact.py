"""User-space instructions per request of Stario's app, for an exact number of requests.

    STARIO_CHECKOUT=... python bench/exact.py LOOP[@ENV=V;ENV=V],... [cases] [rounds]

bench/run.py estimates the number of requests from the rate, which is good to
a few percent on a busy machine. This client sends a fixed number: `conns`
connections write one request each, then all answers are read. The median of
the rounds, loops interleaved; good to about one percent on a busy machine.
"""
import os
import signal
import socket
import statistics
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from perfcount import instruction_counter  # noqa: E402
from run import CASES, wait_port  # noqa: E402

loops = sys.argv[1].split(",")
cases = (sys.argv[2] if len(sys.argv) > 2 else "plaintext,json,validate,page").split(",")
rounds = int(sys.argv[3]) if len(sys.argv) > 3 else 5


def request(case):
    *opts, path = CASES[case]
    if opts:
        body = opts[1].encode()
        return (f"POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n\r\n").encode() + body
    return f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode()


def drive(port, req, conns, turns, counter):
    socks = [socket.create_connection(("127.0.0.1", port)) for _ in range(conns)]
    socks[0].sendall(req)
    time.sleep(0.2)
    size = len(socks[0].recv(1 << 20))
    done = 0
    for turn in range(-20, turns):  # 20 turns of warm-up
        if turn == 0:
            start = counter()
        for s in socks:
            s.sendall(req)
        for s in socks:
            left = size
            while left > 0:
                left -= len(s.recv(1 << 20))
        done += turn >= 0
    used = counter() - start
    for s in socks:
        s.close()
    return used / (done * conns)


servers = {}
try:
    for i, loop in enumerate(loops):
        name, _, envs = loop.partition("@")
        env = dict(os.environ, **dict(kv.split("=", 1) for kv in filter(None, envs.split(";"))))
        proc = subprocess.Popen([sys.executable, os.path.join(HERE, "serve.py"), "--loop", name,
                                 "--port", str(8300 + i)], env=env, stdout=subprocess.DEVNULL)
        servers[loop] = (proc, 8300 + i, instruction_counter(proc.pid) if not wait_port(8300 + i, proc) else None)
    for conns in (1, 32):
        for case in cases:
            res = {loop: [] for loop in loops}
            for _ in range(rounds):
                for loop, (_, port, counter) in servers.items():
                    res[loop].append(drive(port, request(case), conns, (100 if case == "page" else 600) // (4 if conns > 1 else 1), counter))
            first = statistics.median(res[loops[0]])
            for loop in loops:
                m = statistics.median(res[loop])
                print(f"conns={conns:<3} {case:<10} {loop[:60]:<62}{m:>9.0f} {m / first:>6.3f}x  spread {min(res[loop]):.0f}-{max(res[loop]):.0f}")
finally:
    for proc, _, _ in servers.values():
        proc.send_signal(signal.SIGTERM)
    for proc, _, _ in servers.values():
        proc.wait(5)
