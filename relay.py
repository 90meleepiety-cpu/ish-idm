import concurrent.futures as futures
import json, os, re, secrets, shutil, subprocess, sys, threading, time, webbrowser
from pathlib import Path
from urllib.parse import urlsplit, unquote
from urllib.request import Request, urlopen
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

root = Path(os.environ.get('RELAY_HOME', Path.home() / 'Downloads' / 'Relay'))
parts = root / '.partial'
parts.mkdir(parents=True, exist_ok=True)
db = parts / 'queue.json'
jobs = json.loads(db.read_text()) if db.exists() else []
lock = threading.RLock()
running = set()
token = secrets.token_hex(24)
limit = 3
for j in jobs:
    if j['state'] in ('Downloading','Stopping') or (j['state']=='Queued' and not j['start']):
        j['state'] = 'Paused'
    j['speed'] = 0

def save():
    tmp = db.with_suffix('.tmp')
    tmp.write_text(json.dumps(jobs))
    tmp.replace(db)

def name_for(url):
    u = urlsplit(url)
    if any(c.isspace() for c in url) or u.port == 0:
        raise ValueError('Check the URL and port.')
    if u.scheme not in ('http','https') or not u.hostname or u.username is not None:
        raise ValueError('Enter a direct HTTP or HTTPS link.')
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', unquote(u.path.split('/')[-1]))[:145].strip(' .') or 'download'
    if name.split('.')[0].upper() in ['CON','PRN','AUX','NUL'] + [f'{a}{b}' for a in ('COM','LPT') for b in range(10)] or name.lower()== 'partial':
        name = '_' + name
    return name

def add(data):
    links = list(dict.fromkeys(x.strip() for x in data['urls'].splitlines() if x.strip()))
    if not 1 <= len(links) <= 500:
        raise ValueError('Enter 1–500 links.')
    names = list(map(name_for, links))
    start = int(data.get('start',0))
    rate = max(0,int(data.get('rate',0)))
    for url,name in zip(links,names):
        base = Path(name)
        n = 1
        while (root/name).exists() or any(j['name'].casefold()==name.casefold() for j in jobs):
            name = f'{base.stem} ({n}){base.suffix}'
            n += 1
        jobs.insert(0,dict(id=secrets.token_hex(10),name=name,url=url,start=start,rate=rate,
                           state='Queued',done=0,total=0,speed=0,error='',connections=0))

def fetch(url, **headers):
    return urlopen(Request(url,headers={'User-Agent':'Relay/1.0',**headers}),timeout=20)

def transfer(j):
    folder = parts / j['id']
    folder.mkdir(exist_ok=True)
    url = j['url']
    tag = ''
    total = 0
    try:
        with fetch(url,Range='bytes=0-0') as r:
            match = re.fullmatch(r'bytes 0-0/(\d+)',r.headers.get('Content-Range',''))
            etag = r.headers.get('ETag','')
            if r.status==206 and match and etag.startswith('"'):
                tag,total = etag,int(match[1])
            elif r.status==200:
                total = int(r.headers.get('Content-Length',0))
    except OSError:
        pass
    count = min(4,1+total//(2**20)) if tag else 1
    key = folder/'version'
    version = json.dumps([tag,total,count])
    if not tag or not key.exists() or key.read_text()!=version:
        for p in folder.glob('*.part'):
            p.unlink()
        key.write_text(version)
    paths = [folder/f'{i}.part' for i in range(count)]
    initial = sum(p.stat().st_size for p in paths if p.exists())
    j.update(total=total,done=initial,connections=count)
    begin = time.monotonic()
    abort = threading.Event()

    def segment(i):
        p = paths[i]
        start,end = total*i//count,total*(i+1)//count
        try:
            offset = start + (p.stat().st_size if p.exists() else 0)
            if tag and offset==end:
                return
            headers = {'Range':f'bytes={offset}-{end-1}','If-Range':tag} if tag else {}
            with fetch(url,**headers) as r:
                if tag:
                    if r.status!=206 or r.headers.get('Content-Range')!=f'bytes {offset}-{end-1}/{total}' or r.headers.get('ETag',tag)!=tag:
                        key.unlink(missing_ok=True)
                        raise IOError('Source changed. Retry to restart.')
                else:
                    if r.status!=200:
                        raise IOError('Expected a complete file.')
                    j['total']=int(r.headers.get('Content-Length',0))
                with p.open('ab' if tag else 'wb') as out:
                    while j['state']=='Downloading' and not abort.is_set():
                        buf=r.read(32768)
                        if not buf:
                            if (tag and out.tell()!=end-start) or (not tag and 'Content-Length' in r.headers and out.tell()!=j['total']):
                                raise IOError('Incomplete transfer')
                            return
                        out.write(buf)
                        with lock:
                            j['done']+=len(buf)
                            delta=j['done']-initial
                            j['speed']=int(delta/max(.05,time.monotonic()-begin))
                        if j['rate']:
                            until=begin+delta/(j['rate']*1024)
                            while time.monotonic()<until and j['state']=='Downloading' and not abort.wait(.05):
                                pass
        except Exception:
            abort.set()
            raise

    with futures.ThreadPoolExecutor(count) as pool:
        list(pool.map(segment,range(count)))
    if j['state']!='Downloading':
        return
    assembled = folder/'output'
    with assembled.open('wb') as out:
        for p in paths:
            with p.open('rb') as src:
                shutil.copyfileobj(src,out)
    with lock:
        if j['state']=='Downloading':
            os.link(assembled,root/j['name'])
            j.update(state='Completed',total=j['done'])
            shutil.rmtree(folder,ignore_errors=True)

def worker(j):
    try:
        for attempt in range(3):
            if j['state']!='Downloading':
                break
            try:
                transfer(j)
                break
            except (OSError,ValueError) as e:
                if attempt==2 or isinstance(e,FileExistsError):
                    raise
                time.sleep(1+attempt)
    except Exception as e:
        if j['state']=='Downloading':
            j.update(state='Failed',error=str(e))
    finally:
        with lock:
            if j['state']=='Stopping':
                j['state']='Paused'
            j['speed']=0
            running.discard(j['id'])
            save()

def schedule():
    while True:
        with lock:
            for j in reversed(jobs):
                if len(running)<limit and j['id'] not in running and j['state']=='Queued' and j['start']<=time.time():
                    running.add(j['id'])
                    j.update(state='Downloading',error='')
                    threading.Thread(target=worker,args=(j,),daemon=True).start()
        time.sleep(.25)

def action(d):
    global limit
    op=d['op']
    if op=='add':
        add(d)
    if op=='limit':
        limit=max(1,min(8,int(d['value'])))
    if op=='folder':
        if sys.platform=='win32':
            os.startfile(root)
        else:
            subprocess.Popen(['open' if sys.platform=='darwin' else 'xdg-open',str(root)])
    for j in jobs[:]:
        if d.get('id') not in ('all',j['id']):
            continue
        s=j['state']
        if op=='pause' and s in ('Queued','Downloading'):
            j['state']='Paused' if s=='Queued' else 'Stopping'
        if op=='resume' and s in ('Failed','Paused'):
            j['state']='Queued'
        if op=='remove' and j['id'] not in running:
            jobs.remove(j)
            shutil.rmtree(parts/j['id'],ignore_errors=True)
    if op!='list':
        save()
    return json.dumps(dict(jobs=jobs,limit=limit,folder=str(root))).encode()

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):
        pass

    def reply(self,body,kind='application/json',status=200):
        self.send_response(status)
        self.send_header('Content-Type',kind+'; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Frame-Options','DENY')
        self.send_header('Referrer-Policy','no-referrer')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path!='/' or self.headers.get('Host')!=host:
            return self.send_error(404)
        self.reply(Path(__file__).with_name('index.html').read_bytes().replace(b'__TOKEN__',token.encode()),'text/html')

    def do_POST(self):
        if self.headers.get('Host')!=host or self.headers.get('X-Relay')!=token or self.headers.get('Origin')!='http://'+host:
            return self.send_error(403)
        try:
            size=int(self.headers['Content-Length'])
            if not 0<size<=2000000:
                raise ValueError('Request too large')
            data=json.loads(self.rfile.read(size))
            with lock:
                body=action(data)
        except Exception as e:
            return self.reply(json.dumps(str(e)).encode(),status=400)
        self.reply(body)

if __name__=='__main__':
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    host='127.0.0.1:'+str(server.server_port)
    threading.Thread(target=schedule,daemon=True).start()
    print('Relay is running at http://'+host+'   Close this window to exit.',flush=True)
    webbrowser.open('http://'+host)
    server.serve_forever()
