from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel, Field
from .common import require_scope
app=FastAPI(title='Fuel Service')
REFUELINGS=[]
class Refueling(BaseModel):
    vehicle_id:str=Field(min_length=1)
    liters:float=Field(gt=0,le=200)
    price_per_liter:float=Field(gt=0)
@app.get('/health')
def health(): return {'status':'ok','service':'fuel'}
@app.get('/refuelings')
def get_refuelings(claims=Depends(require_scope('fuel:read'))):
    return REFUELINGS
@app.post('/refuelings',status_code=201)
def create_refueling(item:Refueling, claims=Depends(require_scope('fuel:write'))):
    if item.vehicle_id!='car-1': raise HTTPException(404,'Unknown vehicle')
    event={'id':len(REFUELINGS)+1, **item.model_dump(),'total':round(item.liters*item.price_per_liter,2)}
    REFUELINGS.append(event)
    return event
