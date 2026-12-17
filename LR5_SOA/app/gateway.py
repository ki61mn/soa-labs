import os
import httpx
from fastapi import FastAPI, Request, Depends, HTTPException
from fastapi.responses import Response
from fastapi.middleware.cors import CORSMiddleware
from .common import require_scope

app=FastAPI(title='Fuel Lab 5 Security API Gateway', version='1.0.0')
# Exact origin only; wildcard is unsuitable when allowing credentials.
app.add_middleware(CORSMiddleware, allow_origins=['https://cad.kpi.ua'], allow_credentials=True, allow_methods=['GET','POST','OPTIONS'], allow_headers=['Authorization','Content-Type'], expose_headers=['X-Request-ID'])
VEHICLE_URL=os.getenv('VEHICLE_URL','http://vehicle-service:8000')
FUEL_URL=os.getenv('FUEL_URL','http://fuel-service:8000')

@app.get('/health')
def health(): return {'status':'ok','service':'api-gateway'}

async def forward(request:Request, base:str, path:str):
    # Forward only to fixed configured services, never to a user-supplied URL.
    headers={'Authorization':request.headers.get('authorization',''),'Content-Type':'application/json'}
    async with httpx.AsyncClient(timeout=5.0) as client:
        try:
            r=await client.request(request.method, base+path, headers=headers, content=await request.body())
        except httpx.RequestError as exc:
            raise HTTPException(502,'Upstream unavailable') from exc
    # Starlette CORS middleware adds headers after this response returns.
    return Response(content=r.content,status_code=r.status_code,media_type=r.headers.get('content-type','application/json'))

@app.get('/vehicles/{vehicle_id}')
async def vehicle(vehicle_id:str, request:Request, claims=Depends(require_scope('vehicle:read'))):
    return await forward(request,VEHICLE_URL,'/vehicles/'+vehicle_id)
@app.get('/refuelings')
async def refuelings(request:Request, claims=Depends(require_scope('fuel:read'))):
    return await forward(request,FUEL_URL,'/refuelings')
@app.post('/refuelings')
async def create_refueling(request:Request, claims=Depends(require_scope('fuel:write'))):
    return await forward(request,FUEL_URL,'/refuelings')
