import json,time,urllib.request
from pathlib import Path
F='http://localhost:18083'; A='http://localhost:18084'
def request(url,body=None):
    req=urllib.request.Request(url,data=json.dumps(body).encode() if body is not None else None,headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=5) as r: return json.load(r)
def wait(fn, seconds=35):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            value=fn()
            if value: return value
        except OSError: pass
        time.sleep(.3)
    raise AssertionError('Timed out waiting for expected state')
if __name__=='__main__':
    wait(lambda: request(F+'/refuelings') is not None)
    results=[]
    for mode,state,reason in [('success','COMPLETED',None),('fail','CANCELLED','DLQ'),('pause','CANCELLED','TIMEOUT')]:
        rid=request(F+'/refuelings',dict(vehicle_id='car-1',liters=40,amount_minor=240000,odometer=120500,mode=mode,timeout=5 if mode=='pause' else 15))['saga_id']
        def terminal():
            s=request(F+'/sagas/'+rid); return s if s['state']!='PENDING' else None
        s=wait(terminal); assert (s['state'],s['reason'])==(state,reason),s
        wait(lambda: any(r['id']==rid for r in request(A+'/analytics'))==(mode=='success'))
        before=request(F+'/refuelings'); after=request(F+'/rebuild',{}); assert before==after
        results.append(dict(mode=mode,saga=s,replay=True)); print(mode,state,reason)
    Path('http_results.json').write_text(json.dumps(results,indent=2))
