from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Vehicle Service")

class Vehicle(BaseModel):
    id: int
    brand: str
    model: str
    year: int

vehicles = {}

@app.get("/health")
def health():
    return {"status": "ok", "service": "vehicle-service"}

@app.post("/vehicles")
def add_vehicle(vehicle: Vehicle):
    if vehicle.id in vehicles:
        raise HTTPException(
            status_code=409,
            detail="Vehicle already exists"
        )
    vehicles[vehicle.id] = vehicle
    return vehicle

@app.get("/vehicles/{vehicle_id}")
def get_vehicle(vehicle_id: int):
    if vehicle_id not in vehicles:
        raise HTTPException(
            status_code=404,
            detail="Vehicle not found"
        )
    return vehicles[vehicle_id]