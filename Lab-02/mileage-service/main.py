from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Mileage Service")

records = {}

class MileageRecord(BaseModel):
    id: int
    vehicle_id: int
    odometer: float = Field(ge=0)

@app.get("/health")
def health():
    return {"status": "ok", "service": "mileage-service"}

@app.post("/mileage")
def add_mileage(data: MileageRecord):
    if data.id in records:
        raise HTTPException(409, "Record already exists")

    previous = [
        r.odometer for r in records.values()
        if r.vehicle_id == data.vehicle_id
    ]

    if previous and data.odometer < max(previous):
        raise HTTPException(
            400, "Odometer cannot decrease"
        )

    records[data.id] = data
    return {"message": "Mileage recorded", "data": data}

@app.get("/mileage")
def get_mileage():
    return list(records.values())

@app.get("/mileage/{vehicle_id}")
def get_vehicle_mileage(vehicle_id: int):
    return [
        r for r in records.values()
        if r.vehicle_id == vehicle_id
    ]