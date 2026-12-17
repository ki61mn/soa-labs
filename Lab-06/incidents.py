"""Local incident ticket tracker. Alertmanager payload via n8n; optional Jira adapter."""
import argparse
import hashlib
import json
import os
import sqlite3
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import base64

from cluster import ClosingConnection, stamp

ACTIONS = {
    "NodeDown": ("critical", "Перевірити health, журнали та стан контейнера; відновити вузол."),
    "HighLatency": ("warning", "Перевірити p99 та trace_id; усунути штучну затримку або деградацію."),
    "ReplicationLag": ("critical", "Перевірити репліку та outbox; відновити доставку і перевірити lag.")
}

class Tickets:
    def __init__(self, path):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS tickets(
                id TEXT PRIMARY KEY, alert TEXT, node TEXT, severity TEXT, status TEXT,
                action TEXT, started TEXT, updated TEXT, jira_key TEXT, jira_error TEXT)""")
    def connect(self):
        db=sqlite3.connect(self.path, timeout=10, factory=ClosingConnection)
        db.row_factory=sqlite3.Row
        return db
    def receive(self, payload):
        alerts=payload.get("alerts")
        if not isinstance(alerts,list) or not 0 < len(alerts) <= 200: raise ValueError("invalid alerts")
        normalized=[]
        for a in alerts:
            labels=a.get("labels",{})
            name=labels.get("alertname")
            if name not in ACTIONS: continue
            status=a.get("status",payload.get("status"))
            if status not in ("firing","resolved"): raise ValueError("invalid status")
            fp=a.get("fingerprint") or json.dumps(labels,sort_keys=True)
            started=a.get("startsAt")
            if not isinstance(started,str) or not started: raise ValueError("missing startsAt")
            tid="INC-"+hashlib.sha256((fp+"|"+started).encode()).hexdigest()[:12].upper()
            severity,action=ACTIONS[name]
            node=str(labels.get("instance","unknown"))[:150]
            normalized.append((tid,name,node,severity,status,action,started))
        result=[]
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            for tid,name,node,severity,status,action,started in normalized:
                exists=db.execute("SELECT * FROM tickets WHERE id=?",(tid,)).fetchone()
                # Never reopen a resolved occurrence on a stale firing notification.
                if exists and exists["status"]=="resolved": status="resolved"
                db.execute("""INSERT INTO tickets VALUES(?,?,?,?,?,?,?,?,NULL,NULL)
                    ON CONFLICT(id) DO UPDATE SET status=excluded.status,updated=excluded.updated""",
                    (tid,name,node,severity,status,action,started,stamp()))
                result.append(tid)
        # Jira is opt-in; local ticket is authoritative. No network request by default.
        for tid in set(result): self._jira(tid)
        return [r for r in self.list() if r["id"] in result]
    def _jira(self, tid):
        base=os.getenv("JIRA_BASE_URL","").rstrip("/")
        project=os.getenv("JIRA_PROJECT_KEY",""); email=os.getenv("JIRA_EMAIL",""); token=os.getenv("JIRA_API_TOKEN","")
        if not all((base,project,email,token)) or not base.startswith("https://"): return
        # Serialize within database to avoid duplicate concurrent calls; remote timeout
        # after issue creation remains ambiguous, so record it for manual reconciliation.
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row=db.execute("SELECT * FROM tickets WHERE id=?",(tid,)).fetchone()
            if row["jira_key"] or row["jira_error"] or row["status"]!="firing": return
            doc={"version":1,"type":"doc","content":[{"type":"paragraph","content":[{"type":"text","text":row["action"]+" | "+tid}]}]}
            data={"fields":{"project":{"key":project},"summary":f'{tid} {row["alert"]} {row["node"]}',"issuetype":{"name":"Task"},"description":doc}}
            auth=base64.b64encode(f"{email}:{token}".encode()).decode()
            try:
                req=Request(base+"/rest/api/3/issue",json.dumps(data).encode(),{"Authorization":"Basic "+auth,"Content-Type":"application/json","Accept":"application/json"})
                with urlopen(req,timeout=8) as response: key=json.load(response)["key"]
                db.execute("UPDATE tickets SET jira_key=? WHERE id=?",(key,tid))
            except Exception:
                db.execute("UPDATE tickets SET jira_error=? WHERE id=?",("Creation not confirmed; reconcile in Jira manually.",tid))
    def list(self):
        with self.connect() as db: return [dict(r) for r in db.execute("SELECT * FROM tickets ORDER BY started,id")]

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a): pass
    def send(self,status,obj):
        raw=json.dumps(obj,ensure_ascii=False,indent=2).encode()
        self.send_response(status);self.send_header("Content-Type","application/json; charset=utf-8");self.end_headers();self.wfile.write(raw)
    def do_GET(self):
        if self.path=="/health": return self.send(200,{"status":"ok"})
        if self.path=="/tickets": return self.send(200,self.server.tickets.list())
        self.send(404,{"error":"not found"})
    def do_POST(self):
        if self.path!="/tickets": return self.send(404,{"error":"not found"})
        try:
            size=int(self.headers.get("Content-Length","0"))
            if not 0<size<=262144: raise ValueError("invalid size")
            payload=json.loads(self.rfile.read(size))
            self.send(200,{"tickets":self.server.tickets.receive(payload)})
        except (ValueError,TypeError,AttributeError,KeyError) as e: self.send(400,{"error":str(e)})

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--host",default="127.0.0.1");p.add_argument("--port",type=int,default=18606);p.add_argument("--db",default="data/tickets.db");a=p.parse_args()
    s=ThreadingHTTPServer((a.host,a.port),Handler);s.tickets=Tickets(a.db);s.serve_forever()
