import tempfile,json,sys
from pathlib import Path
from core import Fuel,Analytics
from test_saga import LocalBroker

def demo(mode):
    with tempfile.TemporaryDirectory() as p:
        f=Fuel(str(Path(p)/'fuel.db')); a=Analytics(str(Path(p)/'analytics.db')); b=LocalBroker()
        rid=f.record(dict(vehicle_id='car-1',liters=40,amount_minor=240000,odometer=120500,mode=mode,timeout=5),1000)
        f.db.relay(b.publish); m=b.pop('refueling_events')
        if mode=='pause': f.tick(1005); a.handle(m,1006)
        else:
            try: a.handle(m,1001)
            except RuntimeError: f.handle(m,'refueling_dlq',1002)
            else: a.db.relay(b.publish); f.handle(b.pop('saga_results'),'saga_results',1002)
        f.db.relay(b.publish)
        for m in b.queues.get('analytics_cancel',[]): a.handle(m,1006)
        before=f.db.rows('SELECT * FROM refuelings'); f.rebuild(); saga=f.db.rows('SELECT * FROM sagas')[0]
        return dict(mode=mode,saga_id=rid,state=saga['state'],reason=saga['reason'],analytics=len(a.db.rows('SELECT * FROM analytics')),replay=before==f.db.rows('SELECT * FROM refuelings'),events=f.db.rows('SELECT * FROM events'))
if __name__=='__main__':
    results=[demo(m) for m in ('success','fail','pause')]
    for r in results: print(r['mode'],r['state'],'reason='+str(r['reason']),'analytics='+str(r['analytics']),'replay='+str(r['replay']))
    dest=Path(sys.argv[1] if len(sys.argv)>1 else 'evidence'); dest.mkdir(exist_ok=True); (dest/'local_results.json').write_text(json.dumps(results,indent=2),encoding='utf-8')
