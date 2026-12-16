import os,json,time,uuid,hmac,threading,sys,math
from pathlib import Path
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.request import Request,urlopen
from core import Fuel,Analytics,DB
TOKEN=os.getenv('LAB4_TOKEN','lab4-local-token')
PORTS={'rest':18094,'mcp':18095,'producer':18096,'consumer':18097}
VEHICLE={'id':'car-1','model':'Demo car','owner':'lab-student'}
class LocalBroker:
    def __init__(self,path): self.db=DB(path,'CREATE TABLE IF NOT EXISTS queue(seq INTEGER PRIMARY KEY, name TEXT, body TEXT)')
    def publish(self,q,m):
        with self.db.tx() as c:c.execute('INSERT INTO queue(name,body) VALUES(?,?)',(q,json.dumps(m)))
    def drain(self,q,handle):
        for r in self.db.rows('SELECT * FROM queue WHERE name=? ORDER BY seq',(q,)):
            handle(json.loads(r['body']))
            with self.db.tx() as c:c.execute('DELETE FROM queue WHERE seq=?',(r['seq'],))
def request(port,path,data=None,headers=None):
    if port not in PORTS.values():raise ValueError('Forbidden port')
    r=Request(f'http://127.0.0.1:{port}{path}',data=None if data is None else json.dumps(data).encode(),headers={'Authorization':'Bearer '+TOKEN,'Content-Type':'application/json',**(headers or {})})
    with urlopen(r,timeout=10) as f:return json.load(f)
def validate(d):
    if set(d)!={'vehicle_id','liters','amount_minor','odometer','mode'} or d['vehicle_id']!='car-1':raise ValueError('Invalid fields or ownership')
    if type(d['liters']) not in (int,float) or not 0<d['liters']<=200:raise ValueError('Invalid liters')
    for k in ('amount_minor','odometer'):
        if type(d[k]) is not int or not 0<=d[k]<=10**12:raise ValueError('Invalid '+k)
    if d['mode'] not in ('success','fail','pause'):raise ValueError('Invalid mode')
    return d
class App:
    def __init__(self,path):
        p=Path(path);p.mkdir(parents=True,exist_ok=True);self.f=Fuel(str(p/'fuel.db'));self.a=Analytics(str(p/'analytics.db'));self.b=LocalBroker(str(p/'broker.db'));self.lock=threading.RLock();self.tasks=DB(str(p/'tasks.db'),'CREATE TABLE IF NOT EXISTS tasks(agent TEXT, id TEXT, payload TEXT, result TEXT, PRIMARY KEY(agent,id));CREATE TABLE IF NOT EXISTS keys(id TEXT PRIMARY KEY,payload TEXT,rid TEXT)')
    def record(self,d,key=None):
        validate(d);payload=json.dumps(d,sort_keys=True)
        with self.lock:
            if key:
                rows=self.tasks.rows('SELECT * FROM keys WHERE id=?',(key,))
                if rows:
                    if rows[0]['payload']!=payload:raise ValueError('Idempotency conflict')
                    return {'saga_id':rows[0]['rid'],'state':self.saga(rows[0]['rid'])['state']}
            rid=self.f.record({**d,'timeout':15});self.f.db.relay(self.b.publish)
            if key:
                with self.tasks.tx() as c:c.execute('INSERT INTO keys VALUES(?,?,?)',(key,payload,rid))
            return {'saga_id':rid,'state':'PENDING'}
    def saga(self,rid):
        rows=self.f.db.rows('SELECT * FROM sagas WHERE id=?',(rid,))
        if not rows:raise ValueError('Unknown saga')
        return rows[0]
    def consume(self):
        with self.lock:
            def handle(m):
                if m['data'].get('mode')=='pause' and time.time()<m['data']['deadline']:raise BlockingIOError('Pending timeout')
                try:self.a.handle(m)
                except RuntimeError:self.b.publish('refueling_dlq',m)
            try:self.b.drain('refueling_events',handle)
            except BlockingIOError:pass
            self.a.db.relay(self.b.publish)
            self.b.drain('analytics_cancel',self.a.handle)
            return {'processed':True}
    def settle(self):
        with self.lock:
            self.f.tick()
            for q in ('saga_results','refueling_dlq'):self.b.drain(q,lambda m:self.f.handle(m,q))
            self.f.db.relay(self.b.publish)
    def card(self,agent):
        skill='record-refueling' if agent=='producer' else 'consume-refueling'
        return {'protocolVersion':'0.3.0','name':agent,'description':'Fuel SAGA '+agent,'url':f'http://127.0.0.1:{PORTS[agent]}/a2a','preferredTransport':'JSONRPC','version':'1.0','capabilities':{'streaming':False,'pushNotifications':False},'defaultInputModes':['application/json'],'defaultOutputModes':['application/json'],'skills':[{'id':skill,'name':skill,'description':skill,'tags':['fuel','saga']}],'securitySchemes':{'bearer':{'type':'http','scheme':'bearer'}},'security':[{'bearer':[]}]}
    def a2a(self,agent,method,p):
        if method=='tasks/get':
            r=self.tasks.rows('SELECT result FROM tasks WHERE agent=? AND id=?',(agent,p['id']))
            if not r:raise ValueError('Unknown task')
            return json.loads(r[0]['result'])
        if method!='message/send':raise KeyError(method)
        m=p['message'];mid=m['messageId'];payload=json.dumps(m,sort_keys=True)
        rows=self.tasks.rows('SELECT * FROM tasks WHERE agent=? AND id=?',(agent,mid))
        if rows:
            if rows[0]['payload']!=payload:raise ValueError('Message conflict')
            return json.loads(rows[0]['result'])
        part=m['parts'][0];state='completed'
        try:
            if agent=='consumer':result=self.consume()
            else:
                if part['kind']=='text':
                    from function_client import run_live
                    created=run_live(part['text'],os.getenv('OPENAI_MODEL'),True)['created']
                    if not created:raise ValueError('No refueling created')
                else:created=request(18094,'/refuelings',part['data'],{'Idempotency-Key':mid})
                def delegate(suffix):return request(18097,'/a2a',{'jsonrpc':'2.0','id':1,'method':'message/send','params':{'message':{'kind':'message','role':'user','messageId':mid+suffix,'parts':[{'kind':'data','data':{'saga_id':created['saga_id']}}]}}})
                delegate('-consume');self.settle();delegate('-cleanup');result=self.saga(created['saga_id'])
        except Exception as e:state='failed';result={'error':str(e)}
        task={'kind':'task','id':mid,'contextId':mid,'status':{'state':state},'artifacts':[{'artifactId':str(uuid.uuid4()),'parts':[{'kind':'data','data':result}]}]}
        with self.tasks.tx() as c:c.execute('INSERT INTO tasks VALUES(?,?,?,?)',(agent,mid,payload,json.dumps(task)))
        return task
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def respond(self,status,obj=None):
        self.send_response(status);self.send_header('Content-Type','application/json');self.end_headers()
        if obj is not None:self.wfile.write(json.dumps(obj,allow_nan=False).encode())
    def dispatch(self):
        app=self.server.app;role=self.server.role;path=self.path
        if self.headers.get('Host') not in (f'127.0.0.1:{PORTS[role]}',f'localhost:{PORTS[role]}') or self.headers.get('Origin') not in (None,f'http://127.0.0.1:{PORTS[role]}',f'http://localhost:{PORTS[role]}'):return self.respond(403,{'error':'Host/Origin'})
        if role in ('producer','consumer') and path=='/.well-known/agent-card.json' and self.command=='GET':return self.respond(200,app.card(role))
        if not hmac.compare_digest(self.headers.get('Authorization',''),'Bearer '+TOKEN):return self.respond(401,{'error':'Unauthorized'})
        with self.server.rate_lock:
            now=time.monotonic();self.server.hits=[t for t in self.server.hits if now-t<60]
            if len(self.server.hits)>=120:return self.respond(429,{'error':'Rate limit'})
            self.server.hits.append(now)
        try:
            d={}
            if self.command=='POST':
                n=int(self.headers.get('Content-Length','0'))
                if not 0<n<=32768:raise ValueError('Body size')
                d=json.loads(self.rfile.read(n))
            if role=='rest':
                if self.command=='GET':
                    if path=='/vehicles':return self.respond(200,[VEHICLE])
                    if path=='/vehicles/car-1':return self.respond(200,VEHICLE)
                    if path=='/refuelings':return self.respond(200,app.f.db.rows('SELECT * FROM refuelings'))
                    if path.startswith('/sagas/'):return self.respond(200,app.saga(path.split('/')[-1]))
                if self.command=='POST' and path=='/refuelings':return self.respond(202,app.record(d,self.headers.get('Idempotency-Key')))
            if role=='mcp' and path=='/mcp':
                if self.command=='GET':return self.respond(405)
                if self.headers.get('MCP-Protocol-Version','2025-11-25')!='2025-11-25':return self.respond(400,{'error':'Version'})
                from mcp_server import rpc
                out=rpc(d);return self.respond(202 if out is None else 200,out)
            if role in ('producer','consumer') and path=='/a2a' and self.command=='POST':
                try:r={'result':app.a2a(role,d['method'],d['params'])}
                except KeyError:r={'error':{'code':-32601,'message':'Unknown method'}}
                except ValueError as e:r={'error':{'code':-32602,'message':str(e)}}
                return self.respond(200,{'jsonrpc':'2.0','id':d.get('id'),**r})
            return self.respond(404,{'error':'Not found'})
        except (ValueError,TypeError,KeyError) as e:return self.respond(400,{'error':str(e)})
    do_GET=do_POST=dispatch
def start(path='data'):
    app=App(path);servers=[]
    for role,port in PORTS.items():
        s=ThreadingHTTPServer(('127.0.0.1',port),Handler);s.app=app;s.role=role;s.hits=[];s.rate_lock=threading.Lock();threading.Thread(target=s.serve_forever,daemon=True).start();servers.append(s)
    return app,servers
if __name__=='__main__':
    app,servers=start();print('REST/MCP/A2A servers ready',flush=True)
    try:
        while True:time.sleep(1);app.settle()
    except KeyboardInterrupt:pass
    finally:
        for s in servers:s.shutdown();s.server_close()
