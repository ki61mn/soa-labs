import sqlite3, json, uuid, time
from contextlib import contextmanager

class DB:
    def __init__(self, path, schema):
        self.path = path
        with self.tx() as c:
            for sql in schema.split(';'):
                if sql.strip(): c.execute(sql)
    @contextmanager
    def tx(self):
        c = sqlite3.connect(self.path, timeout=20)
        c.row_factory = sqlite3.Row
        try:
            c.execute('BEGIN IMMEDIATE')
            yield c
            c.commit()
        except BaseException:
            c.rollback(); raise
        finally: c.close()
    def rows(self, sql, args=()):
        with self.tx() as c: return [dict(r) for r in c.execute(sql,args)]
    def relay(self, publish):
        for r in self.rows('SELECT * FROM outbox WHERE published=0 ORDER BY seq'):
            publish(r['queue'], json.loads(r['body']))
            with self.tx() as c: c.execute('UPDATE outbox SET published=1 WHERE seq=?',(r['seq'],))

COMMON = '''CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT,message_id TEXT UNIQUE,queue TEXT,body TEXT,published INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS inbox(message_id TEXT PRIMARY KEY);'''
FUEL = COMMON + '''CREATE TABLE IF NOT EXISTS refuelings(id TEXT PRIMARY KEY,vehicle_id TEXT,liters REAL,amount_minor INTEGER,odometer INTEGER,state TEXT,version INTEGER);
CREATE TABLE IF NOT EXISTS sagas(id TEXT PRIMARY KEY,state TEXT,deadline REAL,reason TEXT,mode TEXT);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT UNIQUE,aggregate_id TEXT,version INTEGER,kind TEXT,data TEXT,UNIQUE(aggregate_id,version));'''
ANALYTICS = COMMON + '''CREATE TABLE IF NOT EXISTS analytics(id TEXT PRIMARY KEY,vehicle_id TEXT,liters REAL,amount_minor INTEGER,odometer INTEGER);
CREATE TABLE IF NOT EXISTS tombstones(id TEXT PRIMARY KEY);'''

def emit(c, queue, kind, rid, data):
    mid = str(uuid.uuid4()); body = dict(message_id=mid,kind=kind,saga_id=rid,data=data)
    c.execute('INSERT INTO outbox(message_id,queue,body) VALUES(?,?,?)',(mid,queue,json.dumps(body)))

def append(c,rid,version,kind,data):
    c.execute('INSERT INTO events(event_id,aggregate_id,version,kind,data) VALUES(?,?,?,?,?)',(str(uuid.uuid4()),rid,version,kind,json.dumps(data)))

def values(rid,d): return (rid,d['vehicle_id'],d['liters'],d['amount_minor'],d['odometer'])
def seen(c,m): return c.execute('SELECT 1 FROM inbox WHERE message_id=?',(m['message_id'],)).fetchone()
def mark(c,m): c.execute('INSERT INTO inbox VALUES(?)',(m['message_id'],))

class Fuel:
    def __init__(self,path): self.db=DB(path,FUEL)
    def record(self,data,now=None,inject=False):
        now=time.time() if now is None else now
        rid=str(uuid.uuid4()); d=dict(data); d['deadline']=now+d.pop('timeout',15)
        with self.db.tx() as c:
            c.execute('INSERT INTO refuelings VALUES(?,?,?,?,?,?,?)',values(rid,d)+('PENDING',1))
            c.execute('INSERT INTO sagas VALUES(?,?,?,?,?)',(rid,'PENDING',d['deadline'],None,d['mode']))
            append(c,rid,1,'RefuelingRecorded',d); emit(c,'refueling_events','RefuelingRecorded',rid,d)
            if inject: raise RuntimeError('Injected failure')
        return rid
    def cancel(self,c,rid,reason):
        row=c.execute('SELECT * FROM sagas WHERE id=?',(rid,)).fetchone()
        if not row or row['state']!='PENDING': return False
        c.execute("UPDATE sagas SET state='CANCELLED',reason=? WHERE id=?",(reason,rid))
        c.execute("UPDATE refuelings SET state='CANCELLED',version=2 WHERE id=?",(rid,))
        append(c,rid,2,'RefuelingCancelled',{'reason':reason}); emit(c,'analytics_cancel','RefuelingCancelled',rid,{'reason':reason}); return True
    def handle(self,m,queue,now=None):
        now=time.time() if now is None else now; rid=m['saga_id']
        with self.db.tx() as c:
            if seen(c,m): return
            row=c.execute('SELECT * FROM sagas WHERE id=?',(rid,)).fetchone()
            if row and row['state']=='PENDING':
                if queue=='refueling_dlq': self.cancel(c,rid,'DLQ')
                elif now>=row['deadline']: self.cancel(c,rid,'TIMEOUT')
                elif m['kind']=='AnalyticsApplied':
                    c.execute("UPDATE sagas SET state='COMPLETED' WHERE id=?",(rid,))
                    c.execute("UPDATE refuelings SET state='CONFIRMED',version=2 WHERE id=?",(rid,))
                    append(c,rid,2,'RefuelingConfirmed',{})
            mark(c,m)
    def tick(self,now=None):
        now=time.time() if now is None else now
        with self.db.tx() as c:
            for r in c.execute("SELECT id FROM sagas WHERE state='PENDING' AND deadline<=?",(now,)).fetchall(): self.cancel(c,r['id'],'TIMEOUT')
    def rebuild(self):
        with self.db.tx() as c:
            c.execute('DELETE FROM refuelings')
            for r in c.execute('SELECT * FROM events ORDER BY seq').fetchall():
                rid=r['aggregate_id']; d=json.loads(r['data'])
                if r['kind']=='RefuelingRecorded': c.execute('INSERT INTO refuelings VALUES(?,?,?,?,?,?,?)',values(rid,d)+('PENDING',1))
                else: c.execute('UPDATE refuelings SET state=?,version=? WHERE id=?',('CONFIRMED' if r['kind']=='RefuelingConfirmed' else 'CANCELLED',r['version'],rid))

class Analytics:
    def __init__(self,path): self.db=DB(path,ANALYTICS)
    def handle(self,m,now=None):
        now=time.time() if now is None else now; rid=m['saga_id']; d=m['data']
        with self.db.tx() as c:
            if seen(c,m): return
            if m['kind']=='RefuelingCancelled':
                c.execute('DELETE FROM analytics WHERE id=?',(rid,)); c.execute('INSERT OR IGNORE INTO tombstones VALUES(?)',(rid,))
            elif now<d['deadline'] and not c.execute('SELECT 1 FROM tombstones WHERE id=?',(rid,)).fetchone():
                c.execute('INSERT INTO analytics VALUES(?,?,?,?,?)',values(rid,d))
                if d['mode']=='fail': raise RuntimeError('Injected Analytics write failure after INSERT')
                emit(c,'saga_results','AnalyticsApplied',rid,{})
            mark(c,m)
