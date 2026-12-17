from fastapi import FastAPI, Depends, HTTPException
from .common import require_scope
app=FastAPI(title='Vehicle Service')
VEHICLES={'car-1':{'id':'car-1','name':'Demo car','owner':'lab-student'}}
@app.get('/health')
def health(): return {'status':'ok','service':'vehicle'}
@app.get('/vehicles/{vehicle_id}')
def get_vehicle(vehicle_id:str, claims=Depends(require_scope('vehicle:read'))):
    car=VEHICLES.get(vehicle_id)
    if car is None: raise HTTPException(404,'Vehicle not found')
    return car
