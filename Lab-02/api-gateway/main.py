import os
import httpx
from fastapi import FastAPI, Request, Response

app = FastAPI(title="SOA API Gateway")

SERVICES = {
    "vehicles": os.getenv("VEHICLE_URL", "http://vehicle-service:8000"),
    "refuelings": os.getenv("FUEL_URL", "http://fuel-service:8000"),
    "mileage": os.getenv("MILEAGE_URL", "http://mileage-service:8000"),
    "statistics": os.getenv("ANALYTICS_URL", "http://analytics-service:8000")
}

@app.get("/health")
def health():
    return {"status": "ok", "service": "api-gateway"}

@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy(path: str, request: Request):
    service_name = path.split("/")[0]

    if service_name not in SERVICES:
        return Response(content="Unknown service", status_code=404)

    url = f"{SERVICES[service_name]}/{path}"

    async with httpx.AsyncClient(timeout=10) as client:
        try:
            result = await client.request(
                request.method,
                url,
                params=request.query_params,
                content=await request.body(),
                headers={"content-type": request.headers.get(
                    "content-type", "application/json"
                )}
            )
        except httpx.RequestError:
            return Response(
                content="Service unavailable",
                status_code=503
            )

    return Response(
        content=result.content,
        status_code=result.status_code,
        media_type=result.headers.get("content-type")
    )