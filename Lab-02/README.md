# Лабораторна робота №2 — СОА

Мікросервісна система обліку транспортних засобів, пробігу та заправок. Використовуються Python, FastAPI, RabbitMQ і Docker Compose.

## Компоненти

- `vehicle-service` — облік транспортних засобів.
- `mileage-service` — облік пробігу.
- `fuel-service` — реєстрація заправок і публікація подій.
- `analytics-service` — обробка подій та статистика заправок.
- `api-gateway` — єдина точка доступу до сервісів.

## Запуск

Потрібні Docker та Docker Compose. У каталозі `Lab-02` створіть файл `.env` на основі `.env.example` (PowerShell: `Copy-Item .env.example .env`; Linux/macOS: `cp .env.example .env`). Вкажіть власний пароль у `RABBITMQ_PASSWORD`. Не публікуйте файл `.env`.

```bash
docker compose up --build -d
```

API Gateway: http://localhost:8090. Панель RabbitMQ: http://localhost:15673 (дані входу з `.env`).

## Перевірка API

Послідовно надішліть JSON-запити через API Gateway:

- `POST /vehicles`: `{"id":1,"brand":"Toyota","model":"Corolla","year":2020}`
- `POST /mileage`: `{"id":1,"vehicle_id":1,"odometer":10000}`
- `POST /refuelings`: `{"id":1,"vehicle_id":1,"liters":40,"price":2000,"odometer":10000}`
- `GET /statistics` — статистика після асинхронної обробки події.
- `GET /health` — стан API Gateway.

Зупинка: `docker compose down`. Дані сервісів зберігаються в оперативній пам’яті й втрачаються після перезапуску відповідних контейнерів.
