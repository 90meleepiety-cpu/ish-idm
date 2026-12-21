import os, tempfile, threading, time, unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

tmp=tempfile.TemporaryDirectory()
os.environ['RELAY_HOME']=tmp.name
import relay as r

payload=bytes(range(256))*15000
ranges=[]
class Source(BaseHTTPRequestHandler):
    def log_message(self,*args):
        pass

    def do_GET(self):
        data=payload
        if self.path=='/file.zip' and 'Range' in self.headers:
            a,b=map(int,self.headers['Range'][6:].split('-'))
            ranges.append((a,b))
            data=data[a:b+1]
            self.send_response(206)
            self.send_header('Content-Range',f'bytes {a}-{b}/{len(payload)}')
            self.send_header('ETag','"one"')
        else:
            self.send_response(200)
        self.send_header('Content-Length',str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except OSError:
            pass

server=ThreadingHTTPServer(('127.0.0.1',0),Source)
threading.Thread(target=server.serve_forever,daemon=True).start()
url=f'http://127.0.0.1:{server.server_port}/'

class Downloads(unittest.TestCase):
    def test_ranges(self):
        r.add(dict(urls=url+'file.zip',rate=128))
        j=r.jobs[0]
        j['state']='Downloading'
        thread=threading.Thread(target=r.worker,args=(j,))
        thread.start()
        for _ in range(200):
            if j['done']:
                break
            time.sleep(.01)
        r.action(dict(op='pause',id=j['id']))
        thread.join(5)
        self.assertEqual(j['state'],'Paused')
        self.assertGreater(j['done'],0)
        ranges.clear()
        j.update(state='Downloading',rate=0)
        r.transfer(j)
        self.assertEqual(j['connections'],4)
        self.assertTrue(any(a%960000 for a,b in ranges))
        self.assertEqual((r.root/j['name']).read_bytes(),payload)

    def test_fallback(self):
        r.add(dict(urls=url+'simple'))
        j=r.jobs[0]
        j['state']='Downloading'
        r.transfer(j)
        self.assertEqual((r.root/j['name']).read_bytes(),payload)
        r.add(dict(urls=url+'simple'))
        self.assertEqual(r.jobs[0]['name'],'simple (1)')

    def test_names(self):
        self.assertEqual(r.name_for(url+'CON.txt'),'_CON.txt')
        self.assertNotIn('/',r.name_for(url+'..%2Fname'))
        with self.assertRaises(ValueError):
            r.name_for('file:///test')
