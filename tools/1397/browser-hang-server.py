import asyncio,sys,time
# HTTP/1.1 keep-alive, CORS; /<size>/<name>: headers at once, then the body.
live=0; n=0
async def h(r,w):
    global live,n
    live+=1
    try:
        while True:
            line=await r.readline()
            if not line: break
            while (await r.readline()) not in (b'\r\n',b''): pass
            m,p,_=line.decode().split(' ',2)
            size=int(p.split('/')[1]) if p.split('/')[1].isdigit() else 0
            n+=1; print(f"{time.time()%1000:.2f} {m} {p} open={live}",flush=True)
            if '/slow' in p and m=='GET': await asyncio.sleep(0.5)
            w.write((f"HTTP/1.1 200 OK\r\nContent-Length: {size if m=='GET' else 0}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: *\r\nAccess-Control-Allow-Methods: *\r\nCache-Control: no-store\r\nConnection: keep-alive\r\n\r\n").encode())
            await w.drain()
            if m=='GET':
                await asyncio.sleep(0.2)
                left=size
                while left>0:
                    c=min(left,16384); w.write(b'x'*c); await w.drain(); left-=c
                print(f"{time.time()%1000:.2f} sent {p}",flush=True)
    except (ConnectionError,asyncio.CancelledError): pass
    finally:
        live-=1; w.close()
async def main():
    s=await asyncio.start_server(h,'127.0.0.1',8977); await s.serve_forever()
asyncio.run(main())
