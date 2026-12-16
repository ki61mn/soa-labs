import json
import os
import httpx
import pika

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="Fuel Service")

VEHICLE_URL = os.getenv(
    "VEHICLE_URL", "http://vehicle-service:8000"
)
RABBITMQ_HOST = os.getenv(
    "RABBITMQ_HOST", "rabbitmq"
)

refuelings = {}

class Refueling(BaseModel):
    id: int
    vehicle_id: int
    liters: float = Field(gt=0)
    price: float = Field(ge=0)
    odometer: float = Field(ge=0)

def publish_event(data):
    connection = None

    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST, credentials=pika.PlainCredentials(
                    os.environ["RABBITMQ_USER"], os.environ["RABBITMQ_PASSWORD"]
                ),
                heartbeat=30
            )
        )

        channel = connection.channel()
        channel.queue_declare(
            queue="refueling_events",
            durable=True
        )

        channel.confirm_delivery()

        channel.basic_publish(
            exchange="",
            routing_key="refueling_events",
            body=json.dumps(data).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json"
            ),
            mandatory=True
        )

    finally:
        if connection and connection.is_open:
            connection.close()

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "fuel-service"
    }

@app.post("/refuelings", status_code=201)
async def add_refueling(data: Refueling):
    if data.id in refuelings:
        raise HTTPException(
            409, "Refueling already exists"
        )

    try:
        async with httpx.AsyncClient(timeout=5) as client:
            response = await client.get(
                f"{VEHICLE_URL}/vehicles/{data.vehicle_id}"
            )
    except httpx.RequestError:
        raise HTTPException(
            503, "Vehicle Service unavailable"
        )

    if response.status_code == 404:
        raise HTTPException(
            404, "Vehicle not found"
        )

    if response.status_code != 200:
        raise HTTPException(
            502, "Vehicle verification failed"
        )

    try:
        publish_event({
            "event": "RefuelingRecorded",
            "id": data.id,
            "vehicle_id": data.vehicle_id,
            "liters": data.liters,
            "price": data.price,
            "odometer": data.odometer
        })
    except Exception as error:
        print(f"RabbitMQ error: {error}")
        raise HTTPException(
            503, "Message broker unavailable"
        )

    refuelings[data.id] = data

    return {
        "message": "Refueling recorded",
        "data": data
    }

@app.get("/refuelings")
def get_refuelings():
    return list(refuelings.values())