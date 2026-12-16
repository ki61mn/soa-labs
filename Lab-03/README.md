# Лабораторна робота №3 — СОА

Розподілені транзакції через шаблон SAGA. Варіант №3: облік витрат пального та показників одометра автомобілів.

Це відтворена за звітом реалізація, а не оригінальний архів попередньої роботи. Fuel Service та Analytics Service використовують окремі SQLite БД, RabbitMQ, Transactional Outbox/Inbox, компенсації через DLQ або таймаут та журнал подій. Vehicle Service надає тестовий автомобіль `car-1` для HTTP-перевірки. Mileage Service та API Gateway не беруть участі в транзакції ЛР3.

## Запуск

Потрібні Python 3.12 і Docker Compose. Створіть `.env` з `.env.example` (PowerShell: `Copy-Item .env.example .env`) і задайте власний локальний пароль RabbitMQ. Не публікуйте `.env`.

```sh
docker compose up --build -d
docker compose ps
python verify_http.py
```

- Fuel Swagger: http://localhost:18083/docs
- Analytics: http://localhost:18084/analytics
- RabbitMQ Management: http://localhost:15683

## Локальні перевірки без Docker

```sh
python -m unittest discover -s . -p test_saga.py -v
python demo_local.py evidence
```

Тести використовують справжні тимчасові SQLite БД та локальний тестовий брокер у пам'яті, а не RabbitMQ. Перевіряються успіх, відкат після INSERT, DLQ, таймаут, повторна доставка, відновлення після збою relay, недоступність брокера, перезапуск, запізнілі повідомлення та replay. `evidence/` містить результати саме цієї реконструкції. Мережевий запуск Docker/RabbitMQ окремо не підтверджено.

## API та стани

`POST /refuelings` приймає `vehicle_id`, `liters`, `amount_minor` (копійки), `odometer`, `mode` (`success`, `fail`, `pause`) та `timeout` (секунди). Повертає HTTP 202 та `saga_id`. `GET /sagas/{id}` повертає стан процесу, `GET /refuelings` — проєкцію, `POST /rebuild` — її відновлення.

| Режим | SAGA | Заправка | Причина |
|---|---|---|---|
| success | COMPLETED | CONFIRMED | — |
| fail | CANCELLED | CANCELLED | DLQ |
| pause | CANCELLED | CANCELLED | TIMEOUT |

Компенсація асинхронна: аналітичний запис видаляється після доставки команди скасування. Гарантія узгодженості — eventual consistency.

Зупинка зі збереженням даних: `docker compose down`.
