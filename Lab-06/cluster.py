"""Educational fuel cluster: separate HTTP nodes, persistent replication and telemetry."""
import argparse
import hashlib
import json
import math
import os
import queue
import re
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, unquote
from urllib.request import Request, urlopen

BUCKETS = (.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10)
TRACE_RE = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
ROUTES = {"/refuelings", "/internal/replicate", "/health", "/metrics", "/fault", "/state"}

def stamp(ns=None):
    return datetime.fromtimestamp((ns or time.time_ns()) / 1e9, timezone.utc).isoformat()

def trace_context(header=""):
    match = TRACE_RE.fullmatch(header)
    if match and int(match[1], 16) and int(match[2], 16):
        return match[1], match[2], secrets.token_hex(8), match[3]
    return secrets.token_hex(16), "", secrets.token_hex(8), "01"

def trace_header(ctx):
    return f"00-{ctx[0]}-{ctx[2]}-{ctx[3]}"

def shard_for(vehicle, count=2):
    return int.from_bytes(hashlib.sha256(vehicle.encode()).digest()[:8], "big") % count

def http(base, path, body=None, headers=None, timeout=3):
    data = None if body is None else json.dumps(body, allow_nan=False).encode()
    req = Request(base + path, data=data, headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urlopen(req, timeout=timeout) as res:
            return res.status, json.load(res)
    except HTTPError as e:
        try: obj = json.load(e)
        except ValueError: obj = {"error": "upstream HTTP error"}
        return e.code, obj

def export_request(url, obj):
    with urlopen(Request(url, json.dumps(obj).encode(), {"Content-Type": "application/json"}), timeout=1.5) as response:
        response.read()

class Telemetry:
    def __init__(self, name, role, shard, log_dir):
        self.name, self.role, self.shard = name, role, shard
        self.path = Path(log_dir) / (name + ".jsonl")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.stats = {}
        self.loki = os.getenv("LOKI_URL", "")
        self.otlp = os.getenv("OTLP_HTTP_URL", "")
        self.exports = queue.Queue(maxsize=2000)
        self.drop = 0
        if self.loki or self.otlp:
            threading.Thread(target=self._export, daemon=True).start()

    def _export(self):
        while True:
            row, span = self.exports.get()
            for url, payload in (
                (self.loki, {"streams": [{"stream": {"service": self.name, "role": self.role}, "values": [[str(row["end_ns"]), json.dumps(row)]]}]}),
                (self.otlp, {"resourceSpans": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": self.name}}]}, "scopeSpans": [{"scope": {"name": "fuel-lab6"}, "spans": [span]}]}]})
            ):
                if url:
                    try: export_request(url, payload)
                    except Exception:
                        with self.lock: self.drop += 1
            self.exports.task_done()

    def observe(self, ctx, operation, method, status, start_ns, elapsed):
        trace, parent, span, flags = ctx
        end = time.time_ns()
        row = {"timestamp": stamp(end), "level": "ERROR" if status >= 500 else "INFO",
               "service": self.name, "role": self.role, "shard": self.shard, "trace_id": trace,
               "span_id": span, "parent_span_id": parent or None, "operation": operation,
               "method": method, "status": status, "duration_ms": round(elapsed*1000, 3),
               "start_ns": start_ns, "end_ns": end}
        with self.lock:
            if operation in ("/refuelings", "/internal/replicate"):
                key = (operation, method, str(status))
                s = self.stats.setdefault(key, [0, 0., [0] * len(BUCKETS)])
                s[0] += 1; s[1] += elapsed
                for i, b in enumerate(BUCKETS):
                    s[2][i] += int(elapsed <= b)
            with self.path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
        print(json.dumps(row), flush=True)
        if self.loki or self.otlp:
            sp = {"traceId": trace, "spanId": span, "name": method + " " + operation,
                  "kind": 2 if method != "RELAY" else 1, "startTimeUnixNano": str(start_ns),
                  "endTimeUnixNano": str(end), "status": {"code": 2 if status >= 500 else 1},
                  "attributes": [{"key": "http.response.status_code", "value": {"intValue": str(status)}}]}
            if parent: sp["parentSpanId"] = parent
            try: self.exports.put_nowait((row, sp))
            except queue.Full:
                with self.lock: self.drop += 1

    def metrics(self):
        lines = ["# TYPE soa_http_requests_total counter", "# TYPE soa_http_request_duration_seconds histogram",
                 "# TYPE soa_telemetry_export_dropped_total counter"]
        with self.lock:
            for (path, method, status), (n, total, buckets) in sorted(self.stats.items()):
                # Labels never contain IDs or raw URLs.
                labels = f'route="{path}",method="{method}",status="{status}"'
                lines.append(f"soa_http_requests_total{{{labels}}} {n}")
                for b, count in zip(BUCKETS, buckets):
                    lines.append(f'soa_http_request_duration_seconds_bucket{{{labels},le="{b:g}"}} {count}')
                lines += [f'soa_http_request_duration_seconds_bucket{{{labels},le="+Inf"}} {n}',
                          f"soa_http_request_duration_seconds_count{{{labels}}} {n}",
                          f"soa_http_request_duration_seconds_sum{{{labels}}} {total}"]
            lines.append(f"soa_telemetry_export_dropped_total {self.drop}")
        return lines

class Store:
    def __init__(self, path):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.executescript("""PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS fuel(id TEXT PRIMARY KEY, payload TEXT NOT NULL,
                    created REAL NOT NULL, traceparent TEXT NOT NULL, replicated INTEGER NOT NULL);
            """)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, factory=ClosingConnection)
        db.row_factory = sqlite3.Row
        return db

    def write(self, data, parent, replica=False, created=None):
        payload = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT payload FROM fuel WHERE id=?", (data["id"],)).fetchone()
            if old:
                if old["payload"] != payload: raise ValueError("id conflict")
                return False
            db.execute("INSERT INTO fuel VALUES(?,?,?,?,?)",
                       (data["id"], payload, created if created is not None else time.time(), parent, int(replica)))
            return True

    def pending(self):
        with self.connect() as db:
            return [dict(r) for r in db.execute("SELECT * FROM fuel WHERE replicated=0 ORDER BY created,id LIMIT 50")]

    def ack(self, rid):
        with self.connect() as db: db.execute("UPDATE fuel SET replicated=1 WHERE id=?", (rid,))

    def status(self):
        with self.connect() as db:
            n, pending, oldest = db.execute("SELECT count(*),count(CASE WHEN replicated=0 THEN 1 END),min(CASE WHEN replicated=0 THEN created END) FROM fuel").fetchone()
        return {"records": n, "pending": pending, "lag_seconds": max(0., time.time() - oldest) if oldest is not None else 0.}

    def list(self):
        with self.connect() as db:
            return [json.loads(r["payload"]) for r in db.execute("SELECT payload FROM fuel ORDER BY id")]

class ClosingConnection(sqlite3.Connection):
    def __exit__(self, *a):
        try: return super().__exit__(*a)
        finally: self.close()

def validate(data):
    if not isinstance(data, dict) or set(data) != {"id", "vehicle_id", "liters", "amount_minor", "odometer"}:
        raise ValueError("invalid refueling fields")
    for k in ("id", "vehicle_id"):
        if not isinstance(data[k], str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", data[k]): raise ValueError("invalid " + k)
    if type(data["liters"]) not in (int, float) or not 0 < data["liters"] <= 200: raise ValueError("invalid liters")
    for k in ("amount_minor", "odometer"):
        if type(data[k]) != int or not 0 <= data[k] <= 10**12: raise ValueError("invalid " + k)
    return data

class Node:
    def __init__(self, args):
        self.a = args
        self.telemetry = Telemetry(args.name, args.role, args.shard, args.logs)
        self.store = Store(args.db) if args.role != "coordinator" else None
        self.fault = {"delay_ms": 0, "error": False, "pause_replication": False}
        self.lock = threading.Lock()
        if args.role == "primary": threading.Thread(target=self.relay, daemon=True).start()

    def relay(self):
        while True:
            with self.lock: paused = self.fault["pause_replication"]
            if not paused:
                for row in self.store.pending():
                    ctx = trace_context(row["traceparent"])
                    start, clock = time.time_ns(), time.perf_counter()
                    status = 503
                    try:
                        status, _ = http(self.a.replica, "/internal/replicate", {"record": json.loads(row["payload"]), "created": row["created"]}, {"traceparent": trace_header(ctx)}, timeout=2)
                        if 200 <= status < 300: self.store.ack(row["id"])
                    except (OSError, URLError, ValueError): pass
                    self.telemetry.observe(ctx, "replication.relay", "RELAY", status, start, time.perf_counter()-clock)
                    if not 200 <= status < 300: break
            time.sleep(.3)

    def metrics(self):
        lines = self.telemetry.metrics()
        if self.store:
            s = self.store.status()
            lines += ["# TYPE soa_shard_records gauge", f"soa_shard_records {s['records']}"]
            if self.a.role == "primary":
                lines += ["# TYPE soa_replication_pending gauge", f"soa_replication_pending {s['pending']}",
                          "# TYPE soa_replication_lag_seconds gauge", f"soa_replication_lag_seconds {s['lag_seconds']}"]
        lines.extend(["# TYPE soa_node_info gauge", "soa_node_info 1"])
        return "\n".join(lines)+"\n"

    def dispatch(self, method, path, body, ctx):
        if path == "/health" and method == "GET": return 200, {"name": self.a.name, "status": "ok"}
        if path == "/state" and method == "GET" and self.store: return 200, self.store.status()
        if path == "/fault" and method == "POST":
            if os.getenv("LAB_FAULTS", "1") != "1": return 403, {"error": "fault injection disabled"}
            if not isinstance(body, dict) or set(body) - set(self.fault): raise ValueError("invalid fault")
            for k, v in body.items():
                if k=="delay_ms" and (type(v) is not int or not 0 <= v <= 2500): raise ValueError("invalid delay")
                if k!="delay_ms" and type(v) is not bool: raise ValueError("invalid flag")
            with self.lock: self.fault.update(body); return 200, dict(self.fault)
        if path not in ("/refuelings", "/internal/replicate"): return 404, {"error": "not found"}
        with self.lock: fault = dict(self.fault)
        time.sleep(fault["delay_ms"]/1000)
        if fault["error"]: return 503, {"error": "injected failure"}
        headers = {"traceparent": trace_header(ctx)}
        if self.a.role == "coordinator":
            if path != "/refuelings": return 404, {"error":"not found"}
            try:
                if method == "POST":
                    data = validate(body)
                    shard = shard_for(data["vehicle_id"], len(self.a.primary))
                    code, result = http(self.a.primary[shard], path, data, headers, timeout=4)
                    return code, {**result, "shard": shard, "trace_id": ctx[0]}
                if method == "GET":
                    rows = []
                    for url in self.a.primary:
                        code, result = http(url, path, headers=headers)
                        if code != 200: return 503, {"error":"shard unavailable"}
                        rows.extend(result["records"])
                    return 200, {"records": rows, "trace_id": ctx[0]}
            except (OSError, URLError): return 503, {"error": "shard unavailable"}
        elif path == "/refuelings":
            if method=="GET": return 200, {"records": self.store.list()}
            if method=="POST" and self.a.role=="primary":
                data=validate(body)
                if shard_for(data["vehicle_id"]) != int(self.a.shard): raise ValueError("wrong shard")
                new=self.store.write(data, trace_header(ctx))
                return (201 if new else 200), {"id":data["id"], "new":new}
        elif path=="/internal/replicate" and self.a.role=="replica" and method=="POST":
            data=validate(body["record"]); created=body["created"]
            if type(created) not in (int,float) or not math.isfinite(created): raise ValueError("invalid timestamp")
            if shard_for(data["vehicle_id"]) != int(self.a.shard): raise ValueError("wrong shard")
            self.store.write(data, trace_header(ctx), replica=True, created=created)
            return 200, {"id":data["id"],"replicated":True}
        return 405, {"error":"method not allowed"}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def serve(self):
        node = self.server.node
        path = urlsplit(self.path).path
        if path == "/metrics" and self.command=="GET":
            data=node.metrics().encode()
            self.send_response(200); self.send_header("Content-Type","text/plain; version=0.0.4; charset=utf-8"); self.end_headers(); self.wfile.write(data); return
        ctx = trace_context(self.headers.get("traceparent", ""))
        start, clock = time.time_ns(), time.perf_counter()
        try:
            body = None
            if self.command == "POST":
                size=int(self.headers.get("Content-Length","0"))
                if not 0 < size <= 32768: raise ValueError("invalid body size")
                body=json.loads(self.rfile.read(size))
            status, obj=node.dispatch(self.command,path,body,ctx)
        except (ValueError, KeyError, TypeError) as e:
            status, obj=(409 if str(e)=="id conflict" else 400), {"error":str(e)}
        except Exception:
            status,obj=500,{"error":"internal error"}
        elapsed=time.perf_counter()-clock
        if path not in ("/health","/state"):
            node.telemetry.observe(ctx,path if path in ROUTES else "/other",self.command,status,start,elapsed)
        content=json.dumps(obj,allow_nan=False).encode()
        self.send_response(status);self.send_header("Content-Type","application/json");self.send_header("traceparent",trace_header(ctx))
        self.end_headers();self.wfile.write(content)
    do_GET=do_POST=serve

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--role",choices=["coordinator","primary","replica"],required=True);p.add_argument("--name",required=True)
    p.add_argument("--shard",default="-");p.add_argument("--host",default="127.0.0.1");p.add_argument("--port",type=int,required=True)
    p.add_argument("--primary",nargs=2,default=["http://primary-0:8000","http://primary-1:8000"])
    p.add_argument("--replica",default="http://replica-0:8000");p.add_argument("--db",default="data/fuel.db");p.add_argument("--logs",default="data/logs")
    args=p.parse_args()
    server=ThreadingHTTPServer((args.host,args.port), Handler);server.node=Node(args)
    try: server.serve_forever()
    finally: server.server_close()

if __name__=="__main__":main()
