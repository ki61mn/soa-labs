import json
import os
import threading
import time
import pika

from fastapi import FastAPI

app = FastAPI(title="Analytics Service")

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

statistics = {
    "refuelings": 0,
    "total_liters": 0.0,
    "total_cost": 0.0
}

def consume_messages():
    while True:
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
            
            def callback(ch, method, properties, body):
                data = json.loads(body)
                statistics["refuelings"] += 1
                statistics["total_liters"] += data["liters"]
                statistics["total_cost"] += data["price"]
                ch.basic_ack(
                    delivery_tag=method.delivery_tag
                )

            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(
                queue="refueling_events",
                on_message_callback=callback
            )
            channel.start_consuming()

        except Exception as error:
            print(f"RabbitMQ connection error: {error}")
            time.sleep(5)

@app.on_event("startup")
def startup():
    thread = threading.Thread(
        target=consume_messages,
        daemon=True
    )
    thread.start()

@app.get("/health")
def health():
    return {"status": "ok", "service": "analytics-service"}

@app.get("/statistics")
def get_statistics():
    return statistics