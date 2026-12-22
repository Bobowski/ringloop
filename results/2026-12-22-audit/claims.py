"""One claim, one loop, one process: prints a one-line outcome."""
import asyncio, gc, os, resource, signal, socket, ssl, struct, subprocess, sys, tempfile, threading, time, warnings, array, stat
H = "127.0.0.1"
claim, which = sys.argv[1:3]
CERT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cert.pem"); KEY = CERT.replace("cert", "key")
warnings.simplefilter("ignore")

def new_loop():
    if which == "asyncio": return asyncio.new_event_loop()
    if which == "uvloop":
        import uvloop; return uvloop.new_event_loop()
    import ringloop
    return ringloop.new_event_loop(backend=which.split("-")[1])

class P(asyncio.Protocol):
    def __init__(s): s.ev=[]; s.data=bytearray(); s.t=None; s.lost=asyncio.get_running_loop().create_future(); s.made=asyncio.Event()
    def connection_made(s,t): s.t=t; s.ev.append("made"); s.made.set()
    def data_received(s,d): s.data+=d
    def eof_received(s): s.ev.append("eof")
    def pause_writing(s): s.ev.append("pause")
    def resume_writing(s): s.ev.append("resume")
    def connection_lost(s,e):
        s.ev.append("lost")
        if not s.lost.done(): s.lost.set_result(e)

def pair(buf=4096):
    l=socket.socket(); 
    if buf:
        l.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,buf); l.setsockopt(socket.SOL_SOCKET,socket.SO_SNDBUF,buf)
    l.bind((H,0)); l.listen(1); c=socket.socket()
    if buf:
        c.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,buf); c.setsockopt(socket.SOL_SOCKET,socket.SO_SNDBUF,buf)
    c.connect(l.getsockname()); p,_=l.accept(); l.close(); c.setblocking(False); p.setblocking(False); return c,p
def sctx():
    c=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); c.load_cert_chain(CERT,KEY); return c
def cctx():
    c=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT); c.check_hostname=False; c.verify_mode=ssl.CERT_NONE; return c
def rss():
    return int(open("/proc/self/statm").read().split()[1])*4096
def nfds(): return len(os.listdir("/proc/self/fd"))
C={}
def claimf(f): C[f.__name__]=f; return f

@claimf
async def outbuf_growth(loop):
    c,p=pair(); t,pr=await loop.create_connection(P,sock=c); t.set_write_buffer_limits(high=1<<19,low=1<<17); ch=b"x"*8192
    while t.get_write_buffer_size()<1<<17: t.write(ch); await asyncio.sleep(0)
    r=rss(); n=0
    while n<48<<20:
        await loop.sock_recv(p,16384); await asyncio.sleep(0)
        while t.get_write_buffer_size()<1<<17: t.write(ch); n+=8192
    d=(rss()-r)>>20; t.abort(); return ("BUG " if d>16 else "ok ")+f"+{d}MiB after 48MiB streamed, 128KiB queued"
@claimf
async def tls_connect_cancel_leak(loop):
    srv=await loop.create_server(P,H,0,ssl=sctx()); port=srv.sockets[0].getsockname()[1]; cx=cctx()
    await asyncio.sleep(0.05); gc.collect(); gc.disable(); b=nfds()
    for _ in range(20):
        c=socket.create_connection((H,port)); c.setblocking(False)
        k=asyncio.ensure_future(loop.create_connection(P,sock=c,ssl=cx,server_hostname="x")); await asyncio.sleep(0); k.cancel()
        try: await k
        except asyncio.CancelledError: pass
        del c,k
    await asyncio.sleep(0.3); d=nfds()-b; gc.collect(); await asyncio.sleep(0.1); return ("BUG " if d>2 else "ok ")+f"{d} fds left after 20 cancelled connects ({nfds()-b} after gc)"
@claimf
async def tls_timeout_full_sndbuf(loop):
    c,p=pair()
    try:
        while True: c.send(b"\0"*4096)
    except BlockingIOError: pass
    t0=time.time()
    try: await loop.create_connection(P,sock=c,ssl=cctx(),server_hostname="x",ssl_handshake_timeout=0.05)
    except Exception as e: n=type(e).__name__
    await asyncio.sleep(0.3); o=c.fileno()!=-1; return ("BUG " if o else "ok ")+f"{n}; socket {'still open' if o else 'closed'} 0.3s after the timeout"
@claimf
async def paused_pollout_rst(loop):
    res=[]
    for un in (0,1):
      for linger in (0,1):
        if un: c,p=socket.socketpair(); c.setblocking(False)
        else: c,p=pair()
        t,pr=await (loop.create_unix_connection if un else loop.create_connection)(P,sock=c)
        t.pause_reading(); t.write(b"x"*(4<<20)); await asyncio.sleep(0.02)
        if not un and linger: p.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack("ii",1,0))
        p.close()
        try: e=await asyncio.wait_for(pr.lost,1); res.append(type(e).__name__)
        except TimeoutError: res.append("HANG"); t.abort()
    return ("BUG " if "HANG" in res else "ok ")+",".join(res)
@claimf
async def stale_event_reused_fd(loop):
    a,b=socket.socketpair(); a.setblocking(False); b.setblocking(False); r,w=os.pipe(); os.set_blocking(r,False); fired=[]; done=loop.create_future()
    c,d=socket.socketpair(); c.setblocking(False)
    def first():
        if done.done(): return
        a.recv(9); loop.remove_reader(r); os.close(r); os.close(w); x=os.pipe(); assert x[0]==r
        loop.add_reader(x[0],lambda:fired.append(1)); done.set_result(None)
    class Q(asyncio.Protocol):
        def data_received(s,data): 
            if not done.done(): b2.append(1); loop.remove_reader(r); os.close(r); os.close(w); x=os.pipe(); assert x[0]==r; loop.add_reader(x[0],lambda:fired.append(1)); done.set_result(None)
    b2=[]; await loop.create_unix_connection(Q,sock=c); await asyncio.sleep(0.01); loop.add_reader(r,lambda:None); d.send(b"go"); os.write(w,b"z")
    await asyncio.wait_for(done,1); await asyncio.sleep(0.03); return "BUG callback ran for a pipe with no data" if fired else "ok no spurious callback"
@claimf
async def remove_reader_closed_fd(loop):
    a,b=socket.socketpair(); fd=a.fileno(); loop.add_reader(fd,lambda:0); loop.add_writer(fd,lambda:0); a.close()
    try: r=(loop.remove_reader(fd),loop.remove_writer(fd)); return f"ok returns {r}"
    except Exception as e: return f"BUG {type(e).__name__}: {e}"
@claimf
async def resume_at_low_water(loop):
    c,p=pair(); t,pr=await loop.create_connection(P,sock=c); t.set_write_buffer_limits(high=1<<18,low=3<<16)
    while t.get_write_buffer_size()<=1<<18: t.write(b"z"*16384); await asyncio.sleep(0)
    at=None
    for _ in range(4000):
        try: p.recv(8192)
        except BlockingIOError: pass
        await asyncio.sleep(0)
        if "resume" in pr.ev: at=t.get_write_buffer_size(); break
    t.abort(); return f"{'ok' if at else 'DIFF'} resume_writing() with {at} bytes buffered (low={3<<16})"
@claimf
async def writelines_abort_inside(loop):
    got=[]
    class S(P):
        def __init__(s): super().__init__(); got.append(s)
    srv=await loop.create_server(S,H,0); t,pr=await loop.create_connection(P,H,srv.sockets[0].getsockname()[1]); await asyncio.sleep(0.03)
    def g(): yield b"first-"; t.abort(); yield b"after-abort"
    try: t.writelines(g()); x=""
    except Exception as e: x=f" raised {type(e).__name__}"
    await asyncio.sleep(0.05); d=bytes(got[0].data); return ("BUG " if b"after" in d else "ok ")+f"peer got {d!r}"+x
@claimf
async def write_eof_in_sendfile(loop):
    f=tempfile.TemporaryFile(); f.write(b"S"*(2<<20)); f.seek(0); c,p=pair(); t,pr=await loop.create_connection(P,sock=c)
    k=loop.create_task(loop.sendfile(t,f)); await asyncio.sleep(0.02)
    if k.done(): return "n/a "+repr(k.exception())
    try: t.write_eof(); x="write_eof accepted"
    except Exception as e: x=f"raised {type(e).__name__}"
    n=0
    while n<2<<20:
        d=await asyncio.wait_for(loop.sock_recv(p,65536),2)
        if not d: break
        n+=len(d)
    try: await asyncio.wait_for(k,1); y="sendfile ok"
    except BaseException as e: y=f"sendfile {type(e).__name__}"
    return ("ok " if n==2<<20 else "BUG ")+f"{x}; peer got {n}/{2<<20}; {y}"
@claimf
async def tls_eof_while_paused(loop):
    st=[]; g=loop.create_future()
    class S(asyncio.Protocol):
        def connection_made(s,t): s.t=t
        def data_received(s,d): s.t.pause_reading(); g.done() or g.set_result(d)
        def eof_received(s): st.append("eof")
        def connection_lost(s,e): st.append("lost")
    srv=await loop.create_server(S,H,0,ssl=sctx()); t,_=await loop.create_connection(P,H,srv.sockets[0].getsockname()[1],ssl=cctx(),server_hostname="x")
    t.write(b"p"); t.close(); await asyncio.wait_for(g,2); await asyncio.sleep(0.1); return ("ok " if not st else "BUG ")+f"events while paused: {st}"
@claimf
async def start_tls_early_data(loop):
    c,s=pair(0); ev=[]
    class E(asyncio.Protocol):
        def data_received(x,d): ev.append("data")
    pr=E(); raw,_=await loop.create_connection(lambda:pr,sock=s); cx=cctx()
    async def peer():
        i,o=ssl.MemoryBIO(),ssl.MemoryBIO(); z=cx.wrap_bio(i,o)
        while True:
            try: z.do_handshake(); break
            except ssl.SSLWantReadError:
                if o.pending: await loop.sock_sendall(c,o.read())
                i.write(await loop.sock_recv(c,65536))
        z.write(b"early"); await loop.sock_sendall(c,o.read())
    k=loop.create_task(peer()); await loop.start_tls(raw,pr,sctx(),server_side=True); ev.append("returned"); await asyncio.sleep(0.05); await k
    return ("ok " if ev==["returned","data"] else "BUG ")+f"{ev}"
@claimf
async def tls_typed_memoryview(loop):
    out=[]
    class T(asyncio.BufferedProtocol):
        def __init__(s): s.a=array.array("I",[0]*16); s.got=b""; s.n=[]; out.append(s)
        def get_buffer(s,h): return memoryview(s.a)
        def buffer_updated(s,n): s.n.append(n); s.got+=bytes(memoryview(s.a).cast("B")[:n])
    srv=await loop.create_server(T,H,0,ssl=sctx()); t,_=await loop.create_connection(P,H,srv.sockets[0].getsockname()[1],ssl=cctx(),server_hostname="x")
    t.write(b"0123456789"*4); await asyncio.sleep(0.1); return ("ok " if out[0].got==b"0123456789"*4 else "BUG ")+f"data {'correct' if out[0].got==b'0123456789'*4 else out[0].got!r}, read sizes {out[0].n}"
@claimf
async def tls_peername_after_reset(loop):
    out=[]
    class S(asyncio.Protocol):
        def connection_made(s,t): s.t=t
        def connection_lost(s,e): out.append((s.t.get_extra_info("peername"),))
    srv=await loop.create_server(S,H,0,ssl=sctx()); port=srv.sockets[0].getsockname()[1]
    t,_=await loop.create_connection(P,H,port,ssl=cctx(),server_hostname="x"); await asyncio.sleep(0.05); so=t.get_extra_info("socket"); so.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack("ii",1,0)); t.abort()
    await asyncio.sleep(0.1); return ("ok " if out and out[0][0] else "BUG ")+f"peername in connection_lost: {'known' if out and out[0][0] else out}"
@claimf
async def tcp_peername_after_reset(loop):
    out=[]
    class S(asyncio.Protocol):
        def connection_made(s,t): s.t=t
        def connection_lost(s,e): out.append((s.t.get_extra_info("peername"),))
    srv=await loop.create_server(S,H,0); c=socket.create_connection((H,srv.sockets[0].getsockname()[1])); await asyncio.sleep(0.05); c.setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack("ii",1,0)); c.close()
    await asyncio.sleep(0.1); return ("ok " if out and out[0][0] else "BUG ")+f"peername in connection_lost: {'known' if out and out[0][0] else out}"
@claimf
async def pipe_abort_after_close(loop):
    r,w=os.pipe(); rf=os.fdopen(r,"rb",0); wf=os.fdopen(w,"wb",0); t,_=await loop.connect_write_pipe(asyncio.Protocol,wf); t.close(); await asyncio.sleep(0.01)
    r2,w2=os.pipe(); same=r2==w; f=loop.create_future(); loop.add_reader(r2,lambda:f.done() or f.set_result(os.read(r2,9))); t.abort(); os.write(w2,b"p")
    try: await asyncio.wait_for(f,0.4); return f"ok reader on the reused fd still works (reused={same})"
    except TimeoutError: return f"BUG abort() removed another pipe's reader (reused={same})"
@claimf
async def udp_sendto_after_close(loop):
    t,_=await loop.create_datagram_endpoint(asyncio.DatagramProtocol,local_addr=(H,0)); s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.bind((H,0)); t.close(); r=[]
    for w in (0,0.02):
        await asyncio.sleep(w) if w else None
        try: t.sendto(b"x",s.getsockname()); r.append("silent")
        except Exception as e: r.append(type(e).__name__)
    return ("ok " if r==["silent"]*2 else "DIFF ")+f"sendto right after close / after connection_lost: {r}"
@claimf
async def udp_pause_reading(loop):
    t,_=await loop.create_datagram_endpoint(asyncio.DatagramProtocol,local_addr=(H,0))
    try: t.pause_reading(); return "supported"
    except Exception as e: return f"not supported ({type(e).__name__})"
@claimf
async def shutdown_listener_spin(loop):
    n=[0]; loop.set_exception_handler(lambda l,c:n.__setitem__(0,n[0]+1)); s=socket.socket(); s.bind((H,0)); srv=await loop.create_server(P,sock=s); await asyncio.sleep(0.02)
    t0=time.process_time(); s.shutdown(socket.SHUT_RDWR); await asyncio.sleep(0.5); c=time.process_time()-t0; return ("BUG " if c>0.25 else "ok ")+f"{n[0]} errors, {c*200:.0f}% CPU over 0.5s"
@claimf
async def sendfile_hogs_loop(loop):
    f=tempfile.NamedTemporaryFile(dir="/dev/shm"); f.truncate(600<<20); c,p=pair(0); p.setblocking(True); c.setsockopt(socket.SOL_SOCKET,socket.SO_SNDBUF,4<<20)
    b=bytearray(4<<20)
    def drain():
        while p.recv_into(b): pass
    threading.Thread(target=drain,daemon=True).start(); worst=[0.0]; stop=[0]
    async def tick():
        while not stop[0]:
            a=time.perf_counter(); await asyncio.sleep(0.0005); worst[0]=max(worst[0],time.perf_counter()-a)
    k=loop.create_task(tick()); await asyncio.sleep(0.01); await loop.sock_sendfile(c,open(f.name,"rb")); stop[0]=1; await k; return f"{'BUG' if worst[0]>0.1 else 'ok'} longest stall of other tasks {worst[0]*1e3:.1f} ms (600 MiB)"
@claimf
async def unix_symlink_path(loop):
    d=tempfile.mkdtemp(); s=socket.socket(socket.AF_UNIX); s.bind(d+"/real"); s.close(); os.symlink(d+"/real",d+"/link")
    try: srv=await loop.create_unix_server(P,d+"/link"); x="bound"
    except Exception as e: x=f"{type(e).__name__}"
    return f"{x}; path is {'a socket' if stat.S_ISSOCK(os.lstat(d+'/link').st_mode) else 'still the symlink'}"
@claimf
async def subprocess_cancel_leak(loop):
    b=nfds(); gc.disable()
    for _ in range(10):
        t=asyncio.ensure_future(asyncio.create_subprocess_exec("/bin/sleep","0",stdin=-1,stdout=-1,stderr=-1))
        for _ in range(1): await asyncio.sleep(0)
        t.cancel()
        try: await t
        except asyncio.CancelledError: pass
    await asyncio.sleep(0.4); d=nfds()-b; return ("BUG " if d>2 else "ok ")+f"{d} fds left after 10 cancelled spawns"
@claimf
async def accept_storm_latency(loop):
    srv=await loop.create_server(asyncio.Protocol,H,0,backlog=4096); a=srv.sockets[0].getsockname(); cs=[]
    for _ in range(2000):
        c=socket.socket(); c.setblocking(False)
        try: c.connect(a)
        except BlockingIOError: pass
        cs.append(c)
    w=0; t=time.perf_counter()
    for _ in range(300): await asyncio.sleep(0); n=time.perf_counter(); w=max(w,n-t); t=n
    return f"longest turn while accepting 2000: {w*1e3:.1f} ms"

# --- not coroutines
def loop_close_listener(loop):
    s=socket.socket(); s.bind((H,0)); srv=loop.run_until_complete(loop.create_server(asyncio.Protocol,sock=s)); fd=s.fileno(); loop.close()
    try: os.fstat(fd); o="listening socket still open after loop.close()"
    except OSError: o="closed"
    return o
def stop_poison(loop):
    a,b=threading.Event(),threading.Event()
    def o(): a.wait(5); loop.stop(); b.set()
    def s(): loop.stop(); a.set(); b.wait(5)
    t=threading.Thread(target=o); t.start(); loop.call_soon(s); loop.run_forever(); t.join()
    async def q(): await asyncio.sleep(0.01)
    try: loop.run_until_complete(q()); return "ok next run unaffected"
    except RuntimeError as e: return f"BUG next run: {e}"
def close_inflight_send(loop):
    """After loop.close(), does the peer read bytes the program never wrote?"""
    bad=0
    for _ in range(20):
        lp=new_loop(); c,p=pair()
        async def m(): t,_=await lp.create_connection(P,sock=c); t.write(b"A"*200000); await asyncio.sleep(0.01)
        lp.run_until_complete(m()); lp.close(); junk=[b"B"*(1<<k) for k in range(10,19) for _ in range(6)]+[bytearray(b"C"*200000) for _ in range(8)]
        p.settimeout(0.2); d=b""
        try:
            while True:
                x=p.recv(65536)
                if not x: break
                d+=x
        except OSError: pass
        bad+=d.count(b"A")!=len(d); c.close(); p.close()
    return ("BUG " if bad else "ok ")+f"{bad}/20 closes sent bytes from freed memory"
def fork_with_threads(loop):
    stop=[0]
    async def hold(): 
        while not stop[0]: await asyncio.sleep(0.001)
    t=threading.Thread(target=lambda:loop.run_until_complete(hold()),daemon=True); t.start(); time.sleep(0.05)
    def ham():
        while not stop[0]:
            for _ in range(200): loop.call_soon_threadsafe(int)
    hs=[threading.Thread(target=ham,daemon=True) for _ in range(3)]; [h.start() for h in hs]; hung=0; N=120
    for _ in range(N):
        pid=os.fork()
        if pid==0:
            signal.signal(signal.SIGALRM,signal.SIG_DFL); signal.alarm(1)
            try: loop.call_soon_threadsafe(int)
            except RuntimeError: pass
            try: loop.close()
            except RuntimeError: pass
            os._exit(0)
        s=os.waitpid(pid,0)[1]; hung+=s!=0
        if hung>=3: break
    stop[0]=1; return ("BUG " if hung else "ok ")+f"{hung} of {_+1} forked children hung or crashed (gil={sys._is_gil_enabled() if hasattr(sys,'_is_gil_enabled') else 1})"
def instantiate_internal(loop):
    if "ring" not in which: return "n/a"
    async def m():
        srv=await loop.create_server(P,H,0); t,_=await loop.create_connection(P,H,srv.sockets[0].getsockname()[1]); return type(t)
    T=loop.run_until_complete(m()); 
    try: x=T()
    except TypeError: return "ok TypeError"
    sys.stdout.write("BUG segfault in type(transport)().write(b'')\n"); sys.stdout.flush(); x.write(b"x"); return "(did not crash)"
def own_wakefd(loop):
    if "ring" not in which: return "n/a"
    b=set(os.listdir("/proc/self/fd")); l2=new_loop(); l2.backend; fd=None
    for x in os.listdir("/proc/self/fd"):
        try: tg=os.readlink("/proc/self/fd/"+x)
        except OSError: continue
        if "eventfd" in tg: fd=int(x)
    async def m():
        try: l2.add_writer(fd,lambda:0); l2.remove_writer(fd)
        except RuntimeError as e: return "ok refused"
        f=l2.create_future(); threading.Timer(0.02,lambda:l2.call_soon_threadsafe(lambda:f.done() or f.set_result(1))).start()
        try: await asyncio.wait_for(f,0.5); return "ok wake-ups still work"
        except TimeoutError: return "BUG cross-thread wake-ups lost"
    return l2.run_until_complete(m())
for f in (loop_close_listener,stop_poison,close_inflight_send,fork_with_threads,instantiate_internal,own_wakefd): C[f.__name__]=f
# injected into claims.py: harder variants
def cancel_sweep(loop):
    """Cancel create_connection(ssl=) after k turns, for every k, and in the same turn."""
    async def m():
        srv=await loop.create_server(P,H,0,ssl=sctx()); port=srv.sockets[0].getsockname()[1]; cx=cctx(); await asyncio.sleep(0.05); gc.disable(); keep=[]; bad=[]
        for k in range(-1,12):
            c=socket.create_connection((H,port)); c.setblocking(False); keep.append((k,c)); t=asyncio.ensure_future(loop.create_connection(P,sock=c,ssl=cx,server_hostname="x"))
            if k==-1: loop.call_soon(t.cancel); await asyncio.sleep(0)
            else:
                for _ in range(k): await asyncio.sleep(0)
                t.cancel()
            try: (await t)[0].abort()
            except asyncio.CancelledError: pass
        await asyncio.sleep(0.2)
        for k,c in keep:
            if c.fileno()!=-1 and k!=0: bad.append(k)   # k=0: never started, the caller still owns the socket
        return ("BUG " if bad else "ok ")+f"cancel after k turns leaves the socket open for k={bad}"
    return loop.run_until_complete(m())
def close_other_thread_send(loop):
    """Loop ran on another (live) thread; close it here with a send in flight."""
    bad=n=0; slow=0
    for _ in range(40):
        lp=new_loop(); c,p=pair(); go=threading.Event(); out=threading.Event()
        async def m(): t,_=await lp.create_connection(P,sock=c); t.write(b"A"*200000); await asyncio.sleep(0.005)
        th=threading.Thread(target=lambda:(lp.run_until_complete(m()),out.set(),go.wait(5))); th.start(); out.wait(5); t0=time.perf_counter()
        try: lp.close()
        except RuntimeError: pass
        slow=max(slow,time.perf_counter()-t0); junk=[bytearray(b"B"*(1<<k)) for k in range(10,19) for _ in range(6)]; p.settimeout(0.15); d=b""
        try:
            while True:
                x=p.recv(65536)
                if not x: break
                d+=x
        except OSError: pass
        go.set(); th.join(); bad+=d.count(b"A")!=len(d); c.close(); p.close()
    return ("BUG " if bad else "ok ")+f"{bad}/40 sent bytes from freed memory; slowest close {slow*1e3:.0f} ms"
def close_time_inflight(loop):
    w=[]
    for _ in range(5):
        lp=new_loop(); c,p=pair()
        async def m(): t,_=await lp.create_connection(P,sock=c); t.write(b"A"*200000); await asyncio.sleep(0.01)
        lp.run_until_complete(m()); t=time.perf_counter(); lp.close(); w.append(time.perf_counter()-t)
    return f"loop.close() with a stuck send: {max(w)*1e3:.2f} ms"
def info_race(loop):
    """get_extra_info() on one thread while the loop closes connections: wrong answers, closed foreign fds?"""
    if "ring" not in which: return "n/a"
    q=[]; stop=[0]; err=[]
    class S(asyncio.Protocol):
        def connection_made(s,t): q.append(t); loop.call_soon(t.abort)
    async def m():
        srv=await loop.create_server(S,H,0); a=srv.sockets[0].getsockname(); end=time.time()+6
        while time.time()<end:
            cs=[socket.create_connection(a) for _ in range(8)]; await asyncio.sleep(0)
            fs=[os.open("/dev/null",0) for _ in range(12)]; await asyncio.sleep(0.0005)
            for f in fs:
                try: os.fstat(f); os.close(f)
                except OSError: err.append("foreign fd closed")
            for c in cs: c.close()
        stop[0]=1
    def look():
        while not stop[0]:
            try: t=q.pop()
            except IndexError: continue
            for k in ("sockname","socket","peername"):
                try: t.get_extra_info(k)
                except Exception as e: err.append(repr(e)[:60])
    ts=[threading.Thread(target=look) for _ in range(3)]; [t.start() for t in ts]; loop.run_until_complete(m()); [t.join() for t in ts]
    return ("BUG " if err else "ok ")+f"{len(err)} problems {sorted(set(err))[:2]}"
for f in (cancel_sweep,close_other_thread_send,close_time_inflight,info_race): C[f.__name__]=f
if __name__=="__main__":
    loop=new_loop(); f=C[claim]
    if not asyncio.iscoroutinefunction(f): r=f(loop)
    else:
        asyncio.set_event_loop(loop); loop.set_exception_handler(lambda l,c:None); r=loop.run_until_complete(asyncio.wait_for(f(loop),25))
    print(r,flush=True); os._exit(0)
