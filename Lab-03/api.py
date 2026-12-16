import os, urllib.request, urllib.error
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from typing import Literal
from core import Fuel, Analytics
app=FastAPI()
role=os.getenv('ROLE','fuel')
if role=='fuel':
    store=Fuel(os.getenv('DB_PATH','fuel.db'))
    class Refueling(BaseModel):
        vehicle_id: str
        liters: float=Field(gt=0)
        amount_minor: int=Field(gt=0)
        odometer: int=Field(ge=0)
        mode: Literal['success','fail','pause']='success'
        timeout: float=Field(default=15,gt=0,le=120)
    @app.post('/refuelings',status_code=202)
    def record(body:Refueling):
        from urllib.parse import quote
        try:
            with urllib.request.urlopen(os.getenv('VEHICLE_URL','http://vehicle:8000')+'/vehicles/'+quote(body.vehicle_id,safe=''),timeout=3): pass
        except urllib.error.HTTPError as e: raise HTTPException(404 if e.code==404 else 502,'Vehicle check failed')
        except OSError: raise HTTPException(503,'Vehicle service unavailable')
        return {'saga_id':store.record(body.model_dump())}
    @app.get('/refuelings')
    def refuelings(): return store.db.rows('SELECT * FROM refuelings ORDER BY id')
    @app.get('/sagas/{rid}')
    def saga(rid:str):
        rows=store.db.rows('SELECT * FROM sagas WHERE id=?',(rid,))
        if not rows: raise HTTPException(404)
        return rows[0]
    @app.post('/rebuild')
    def rebuild(): store.rebuild(); return refuelings()
elif role=='analytics':
    store=Analytics(os.getenv('DB_PATH','analytics.db'))
    @app.get('/analytics')
    def analytics(): return store.db.rows('SELECT * FROM analytics ORDER BY id')
else:
    @app.get('/vehicles/{vehicle_id}')
    def vehicle(vehicle_id:str):
        if vehicle_id!='car-1': raise HTTPException(404)
        return {'id':vehicle_id}
