"""Client half-closes TCP (no close_notify) but keeps speaking TLS. Server answers from eof_received. Can the client tell the answer is complete?"""
import asyncio,ssl,socket,sys,threading,collections,os
D=os.path.dirname(os.path.abspath(__file__)); which=sys.argv[1]; N=int(sys.argv[2])
def fac():
    if which=="asyncio": return asyncio.new_event_loop()
    if which=="uvloop": import uvloop; return uvloop.new_event_loop()
    import ringloop; return ringloop.new_event_loop(backend=which.split("-")[1])
sc=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); sc.load_cert_chain(D+"/cert.pem",D+"/key.pem"); cc=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT); cc.check_hostname=False; cc.verify_mode=ssl.CERT_NONE
res=collections.Counter()
class S(asyncio.Protocol):
    def connection_made(s,t): s.t=t
    def eof_received(s): s.t.write(b"answer"*1000)
def client(port):
    r=socket.create_connection(("127.0.0.1",port),timeout=5); c=cc.wrap_socket(r,suppress_ragged_eofs=False); c.sendall(b"request")
    d=socket.socket(fileno=os.dup(c.fileno())); d.shutdown(socket.SHUT_WR); d.close(); got=0
    try:
        while (x:=c.recv(65536)): got+=len(x)
        end="clean TLS end"
    except OSError as e: end=type(e).__name__
    c.close(); return got,end
async def m():
    loop=asyncio.get_running_loop(); srv=await loop.create_server(S,"127.0.0.1",0,ssl=sc)
    for _ in range(N): res[await loop.run_in_executor(None,client,srv.sockets[0].getsockname()[1])]+=1
    srv.close()
asyncio.run(m(),loop_factory=fac); print(which,dict(res))
