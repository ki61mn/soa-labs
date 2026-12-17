"""Run AFTER docker compose up and activation of imported n8n workflow."""
import json, subprocess, time, uuid, pathlib
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode
from urllib.request import urlopen
from cluster import http, stamp
from verify_local import wait, car_for
ROOT=pathlib.Path(__file__).resolve().parent
GATEWAY="http://127.0.0.1:18600"
P0="http://127.0.0.1:18601"
TICKETS="http://127.0.0.1:18606"
PROM="http://127.0.0.1:19090"
def query(expr):
    with urlopen(PROM+"/api/v1/query?"+urlencode({"query":expr}),timeout=5) as r: data=json.load(r)
    return data["data"]["result"]
def compose(*args):
    subprocess.run(["docker","compose",*args],cwd=ROOT,check=True)
def traffic(seconds, shards):
    deadline=time.monotonic()+seconds
    count=0
    with ThreadPoolExecutor(max_workers=5) as pool:
        def call(i):
            body={"id":"stack-"+uuid.uuid4().hex,"vehicle_id":car_for(shards[i%len(shards)]),"liters":40,"amount_minor":240000,"odometer":120500}
            status,data=http(GATEWAY,"/refuelings",body,timeout=8)
            if status!=201: raise AssertionError((status,data))
            return data
        while time.monotonic()<deadline:
            batch=list(pool.map(call,range(5)));count+=len(batch)
            if count==5:print("Trace:",batch[0]["trace_id"],flush=True)
            time.sleep(.25)
    print("Requests sent:",count,flush=True)
def ticket(name,existing):
    rows=http(TICKETS,"/tickets")[1]
    return next((x for x in rows if x["alert"]==name and x["id"] not in existing),None)
def main():
    results={"started":stamp()}
    wait(lambda: len(query('up{job="fuel-cluster"} == 1'))==5,60)
    existing={x["id"] for x in http(TICKETS,"/tickets")[1]}
    traffic(12,[0,1])
    stopped=False
    try:
        http(P0,"/fault",{"delay_ms":800})
        traffic(25,[0])
        results["latency_alert"]=wait(lambda:ticket("HighLatency",existing),45)
        print("HighLatency ticket",results["latency_alert"]["id"])
        http(P0,"/fault",{"delay_ms":0})
        compose("stop","replica-0");stopped=True
        traffic(2,[0])
        results["node_down_alert"]=wait(lambda:ticket("NodeDown",existing),60)
        results["replication_alert"]=wait(lambda:ticket("ReplicationLag",existing),60)
        print("NodeDown and ReplicationLag tickets",flush=True)
        results["down_state"]=query('up{job="fuel-cluster"}')
        results["lag"]=query('soa_replication_lag_seconds')
        compose("start","replica-0");stopped=False
        wait(lambda:http(P0,"/state")[1]["pending"]==0,90)
        wait(lambda:len(query('up{job="fuel-cluster"} == 1'))==5,60)
        results["recovered"]=query('soa_replication_lag_seconds')
        ids={results[k]["id"] for k in ("latency_alert","node_down_alert","replication_alert")}
        def resolved():
            rows=[x for x in http(TICKETS,"/tickets")[1] if x["id"] in ids]
            return rows if len(rows)==3 and all(x["status"]=="resolved" for x in rows) else None
        results["resolved"]=wait(resolved,120)
        results["prometheus_p99"]=query('histogram_quantile(0.99,sum by(le,instance)(rate(soa_http_request_duration_seconds_bucket[1m])))')
        print("PASS: real Prometheus → Alertmanager → n8n → incident API",flush=True)
        (ROOT/"evidence"/"stack_results.json").write_text(json.dumps(results,ensure_ascii=False,indent=2))
    finally:
        http(P0,"/fault",{"delay_ms":0})
        if stopped:compose("start","replica-0")
if __name__=="__main__":main()
