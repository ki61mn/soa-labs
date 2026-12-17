"""Integration checks with real loopback HTTP subprocesses, no Docker or mock Prometheus."""
import json, os, pathlib, socket, subprocess, sys, tempfile, time, urllib.request, uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from cluster import http, shard_for, stamp

ROOT=pathlib.Path(__file__).resolve().parent
def port():
    with socket.socket() as s: s.bind(("127.0.0.1",0)); return s.getsockname()[1]
def wait(fn, timeout=15):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        try:
            out=fn()
            if out: return out
        except OSError: pass
        time.sleep(.15)
    raise AssertionError("condition timed out")
def percentile(xs,q):
    xs=sorted(xs); return xs[max(0, __import__("math").ceil(len(xs)*q)-1)] if xs else None
def scrape(url):
    with urllib.request.urlopen(url+"/metrics",timeout=2) as r: return r.read().decode()
def car_for(s):
    return next("car-"+str(i) for i in range(100) if shard_for("car-"+str(i))==s)
def record(s,i):
    return {"id":f"r-{s}-{i}","vehicle_id":car_for(s),"liters":40,"amount_minor":240000,"odometer":120500+i}

def main():
    evidence=ROOT/"evidence";evidence.mkdir(exist_ok=True)
    checks=[]; snapshots=[]; stages=[]
    def check(name,condition,detail=None):
        assert condition, name
        checks.append({"check":name,"result":"PASS","details":detail});print("PASS", name,detail if detail is not None else "",flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        path=pathlib.Path(tmp);names=["coordinator","primary-0","primary-1","replica-0","replica-1","incidents"];ports={n:port() for n in names};urls={n:f"http://127.0.0.1:{v}" for n,v in ports.items()}
        procs={};outs=[]
        def start(n):
            if n=="incidents": cmd=["incidents.py","--port",str(ports[n]),"--db",str(path/"incidents.db")]
            else:
                role=n.split("-")[0];cmd=["cluster.py","--role",role,"--name",n,"--port",str(ports[n]),"--logs",str(path/"logs")]
                if role=="coordinator": cmd+=["--primary",urls["primary-0"],urls["primary-1"]]
                else:
                    shard=n[-1];cmd+=["--shard",shard,"--db",str(path/(n+".db"))]
                    if role=="primary":cmd+=["--replica",urls["replica-"+shard]]
            log=(path/(n+".stdout")).open("a");outs.append(log)
            env={**os.environ,"LAB_FAULTS":"1","LOKI_URL":"","OTLP_HTTP_URL":"","JIRA_BASE_URL":""}
            procs[n]=subprocess.Popen([sys.executable,*cmd],cwd=ROOT,stdout=log,stderr=log,env=env)
            wait(lambda:http(urls[n],"/health")[0]==200)
        def stop(n):
            procs[n].terminate();procs[n].wait(timeout=5)
        def state(n): return http(urls[n],"/state")[1]
        def snapshot(label):
            row={"label":label,"observed_at":stamp(),"nodes":{}}
            for n in names[:-1]:
                try: data=scrape(urls[n]); up=1
                except OSError: data="";up=0
                row["nodes"][n]={"up":up,"metrics":data}
            snapshots.append(row)
        def mark(name,start):
            stages.append({"name":name,"start_ns":start,"end_ns":time.time_ns()})
        def batch(shards, offset, count):
            def task(i):return http(urls["coordinator"],"/refuelings",record(shards[i%len(shards)],i+offset))
            with ThreadPoolExecutor(max_workers=5) as pool: return list(pool.map(task,range(count)))
        try:
            for n in reversed(names):start(n)
            check("five cluster nodes respond",all(http(urls[n],"/health")[0]==200 for n in names[:-1]))
            t=time.time_ns(); res=batch([0,1],0,30);mark("normal",t)
            check("30 writes succeed",all(x[0]==201 for x in res))
            wait(lambda:state("replica-0")["records"]==15 and state("replica-1")["records"]==15)
            check("deterministic sharding and real replication",state("primary-0")["records"]==15 and state("primary-1")["records"]==15,[state("replica-0")["records"],state("replica-1")["records"]])
            code,_=http(urls["coordinator"],"/refuelings",record(0,0));check("duplicate write idempotent",code==200 and state("primary-0")["records"]==15)
            code,_=http(urls["coordinator"],"/refuelings",{**record(0,0),"amount_minor":1});check("conflicting duplicate rejected",code==409)
            trace=res[0][1]["trace_id"];snapshot("normal")
            # Controlled anomaly: same primary and coordinator actually experience delay.
            http(urls["primary-0"],"/fault",{"delay_ms":700})
            t=time.time_ns();res=batch([0],100,15);mark("high latency",t)
            check("slow writes still succeed",all(x[0]==201 for x in res));http(urls["primary-0"],"/fault",{"delay_ms":0})
            http(urls["primary-1"],"/fault",{"error":True});t=time.time_ns();res=batch([1],200,10);mark("errors",t)
            check("10 injected errors reach coordinator",all(x[0]==503 for x in res));http(urls["primary-1"],"/fault",{"error":False})
            snapshot("latency and errors")
            # Stop a real process; primary cannot replicate until restarted.
            stop("replica-0");snapshot("replica offline")
            code,_=http(urls["coordinator"],"/refuelings",record(0,300));check("write accepted while replica down",code==201)
            wait(lambda:state("primary-0")["lag_seconds"]>5.2,timeout=12)
            lag=state("primary-0")["lag_seconds"];snapshot("replication lag")
            check("replication lag exceeds 5 seconds",lag>5,round(lag,3))
            start("replica-0");wait(lambda:state("primary-0")["pending"]==0)
            snapshot("recovered");check("replication caught up after restart",state("primary-0")["records"]==state("replica-0")["records"] and state("primary-0")["lag_seconds"]==0,state("replica-0"))
            # Verify logs and span linkage end to end, including asynchronous replication.
            logs=[]
            for f in (path/"logs").glob("*.jsonl"):
                logs.extend(json.loads(x) for x in f.read_text().splitlines())
            related=sorted([x for x in logs if x["trace_id"]==trace],key=lambda r:r["start_ns"])
            byid={r["span_id"]:r for r in related}
            check("same trace across coordinator primary and replica",{"coordinator","primary-0","replica-0"}<=set(r["service"] for r in related))
            check("parent span IDs link real request and replication",all(not r["parent_span_id"] or r["parent_span_id"] in byid for r in related))
            stats={}
            for stage in stages:
                stats[stage["name"]]={}
                for n in names[:-1]:
                    rs=[r for r in logs if r["service"]==n and r["operation"]=="/refuelings" and stage["start_ns"]<=r["start_ns"]<=stage["end_ns"]]
                    if rs:
                        vals=[r["duration_ms"] for r in rs];stats[stage["name"]][n]={"count":len(rs),"p50_ms":percentile(vals,.5),"p95_ms":percentile(vals,.95),"p99_ms":percentile(vals,.99),"throughput_rps":round(len(rs)/((stage["end_ns"]-stage["start_ns"])/1e9),3),"error_pct":100*sum(r["status"]>=500 for r in rs)/len(rs)}
            check("measured p99 exceeds 500 ms",stats["high latency"]["coordinator"]["p99_ms"]>500,stats["high latency"]["coordinator"]["p99_ms"])
            check("measured 5xx ratio equals 100 percent in error stage",stats["errors"]["coordinator"]["error_pct"]==100)
            check("Prometheus histogram and counters exposed",all("soa_http_request_duration_seconds_bucket" in scrape(urls[n]) and "soa_http_requests_total" in scrape(urls[n]) for n in ("coordinator","primary-0","primary-1")))
            # Real ticket API; feed explicit local test notifications (not real Alertmanager).
            alerts=[{"status":"firing","labels":{"alertname":a,"instance":n},"startsAt":stamp(),"fingerprint":uuid.uuid4().hex}
                    for a,n in [("NodeDown","replica-0"),("HighLatency","coordinator"),("ReplicationLag","primary-0")]]
            payload={"status":"firing","alerts":alerts}
            code,first=http(urls["incidents"],"/tickets",payload)
            check("three incident tickets created over HTTP",code==200 and len(first["tickets"])==3)
            _,again=http(urls["incidents"],"/tickets",payload)
            check("repeat notification deduplicated",sorted(t["id"] for t in first["tickets"])==sorted(t["id"] for t in again["tickets"]) and len(http(urls["incidents"],"/tickets")[1])==3)
            payload["status"]="resolved"
            for a in alerts:a["status"]="resolved"
            _,resolved=http(urls["incidents"],"/tickets",payload)
            check("resolved alerts close the matching tickets",all(t["status"]=="resolved" for t in resolved["tickets"]))
            # Check n8n Code node using actual JS if node is available; this is not n8n runtime.
            import shutil
            if shutil.which("node"):
                wf=json.loads((ROOT/"n8n/incident-workflow.json").read_text())
                js=wf["nodes"][1]["parameters"]["jsCode"]
                script="const $json="+json.dumps({"body":payload})+"; console.log(JSON.stringify((()=>{"+js+"})()));"
                got=json.loads(subprocess.check_output(["node","-e",script],text=True))
                check("n8n classification JavaScript executes",len(got[0]["json"]["alerts"])==3)
            output={"mode":"local HTTP subprocesses; no Prometheus, Grafana, n8n or Jira runtime","checks":checks,"statistics":stats,"replication_lag_seconds":lag,
                    "trace":related,"tickets":resolved["tickets"],"snapshots":snapshots}
            (evidence/"local_results.json").write_text(json.dumps(output,indent=2,ensure_ascii=False))
            (evidence/"trace.jsonl").write_text("\n".join(json.dumps(r,ensure_ascii=False) for r in related)+"\n")
            (evidence/"coordinator_metrics.txt").write_text(scrape(urls["coordinator"]))
            print(f"PASS {len(checks)} checks",flush=True)
        finally:
            for n,p in procs.items():
                if p.poll() is None:stop(n)
            for f in outs:f.close()
if __name__=="__main__":main()
