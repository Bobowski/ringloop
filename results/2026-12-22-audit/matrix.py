"""Every claim in claims.py on six loops.

    OLD=/path/to/1.1.0/venv/bin/python NEW=/path/to/branch/venv/bin/python python matrix.py [claim,claim]

Both interpreters need ringloop built in place; NEW also needs uvloop. Next to
claims.py: openssl req -x509 -newkey rsa:2048 -nodes -keyout key.pem -out cert.pem -days 30 -subj /CN=localhost
"""
import subprocess,sys,re,os
from concurrent.futures import ThreadPoolExecutor
S=os.path.dirname(os.path.abspath(__file__))
names=sys.argv[1].split(",") if len(sys.argv)>1 and sys.argv[1] else re.findall(r"@claimf\nasync def (\w+)",open(S+"/claims.py").read())+"loop_close_listener stop_poison close_inflight_send fork_with_threads instantiate_internal own_wakefd".split()
PY={"old":os.environ["OLD"],"new":os.environ["NEW"]}
L=[("asyncio","new","asyncio"),("uvloop","new","uvloop"),("old uring","old","ring-uring"),("old epoll","old","ring-epoll"),("new uring","new","ring-uring"),("new epoll","new","ring-epoll")]
def go(a):
    n,(lab,env,w)=a
    try: r=subprocess.run([PY[env],S+"/claims.py",n,w],capture_output=True,text=True,timeout=40)
    except subprocess.TimeoutExpired: return "TIMEOUT"
    o=r.stdout.strip().replace("\n"," | ") or (r.stderr.strip().splitlines() or ["?"])[-1]
    return o+(f"  [exit {r.returncode}]" if r.returncode else "")
jobs=[(n,l) for n in names for l in L]
with ThreadPoolExecutor(int(os.environ.get("J","4"))) as ex: res=dict(zip([(n,l[0]) for n,l in jobs],ex.map(go,jobs)))
for n in names:
    print("##",n)
    for l in L: print(f"   {l[0]:<10} {res[n,l[0]][:190]}")
