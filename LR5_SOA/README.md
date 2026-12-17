# Лабораторна робота №5 — Безпека сервісних API (варіант №3)

Відтворюваний навчальний стенд: Python/FastAPI, 2 бізнес-мікросервіси (Vehicle, Fuel), API Gateway, Keycloak, OAuth 2.0 Authorization Code + PKCE, JWT і OAuth scopes.

> **Межа реалізації.** Це самостійна версія, тому що вихідний код лабораторних №2–4 не був наданий. Демонстраційні in-memory дані не замінюють БД попередніх робіт. Зовнішній IdP потребує окремих облікових даних і ручної конфігурації. Контейнери Keycloak в цьому середовищі не запускались.

## Запуск

1. Встановити Docker Desktop з Docker Compose.
2. Скопіювати `.env.example` в `.env`, встановити сильний пароль `KEYCLOAK_ADMIN_PASSWORD`.
3. `docker compose up --build -d`.
4. Відкрити `http://localhost:8080/admin` і увійти під `admin` / паролем із `.env`. Realm `fuel-lab` імпортується автоматично.
5. У realm `fuel-lab` створити тестового користувача **Users → Add user**, задати пароль через **Credentials**. Не використовувати простий пароль.
6. Установити залежності локально: `python -m pip install -r requirements.txt`.
7. `python pkce_login.py`: відкриється браузер, виконайте вхід через Keycloak (Authorization Code + PKCE). Отриманий access token не публікувати.
8. Виконати запити з токеном:

```bash
curl http://localhost:8090/health
curl -H 'Authorization: Bearer TOKEN' http://localhost:8090/vehicles/car-1
curl -H 'Authorization: Bearer TOKEN' http://localhost:8090/refuelings
curl -X POST http://localhost:8090/refuelings -H 'Authorization: Bearer TOKEN' -H 'Content-Type: application/json' -d '{"vehicle_id":"car-1","liters":40,"price_per_liter":60}'
```

> У PowerShell використовуйте `curl.exe`, а не псевдонім `curl`; синтаксис лапок відрізняється від Bash. Клієнт `pkce_login.py` запитує всі три дозволи для демонстрації. Для тесту 403 приберіть `fuel:write` зі scope у скрипті та повторіть вхід.

## CORS

```bash
curl -i -X OPTIONS http://localhost:8090/refuelings -H 'Origin: https://cad.kpi.ua' -H 'Access-Control-Request-Method: POST' -H 'Access-Control-Request-Headers: authorization,content-type'
curl -i -X OPTIONS http://localhost:8090/refuelings -H 'Origin: https://evil.example' -H 'Access-Control-Request-Method: POST'
```

Дозволено лише **https://cad.kpi.ua**. CORS обмежує браузерне читання відповідей і не замінює JWT-авторизації. Frontend для `cad.kpi.ua` не створюється, та його реальне розгортання не перевірене.

## Зовнішній Identity Provider

Вимога з методички — додати зовнішній IdP, наприклад Atlassian. Без доступу до клієнтських credentials неможливо завершити його інтеграцію. В адмінці Keycloak відкрийте **Identity providers** → **OpenID Connect v1.0** (якщо обраний провайдер підтримує OIDC), введіть discovery URL/client ID/client secret провайдера, додайте redirect URI Keycloak у налаштуваннях IdP і перевірте federated login. Для провайдера без OIDC потрібен відповідний підтримуваний спосіб інтеграції; не слід вважати будь-який OAuth2 API повноцінним OIDC IdP.

## Тести

`python -m pytest -q`

Тести перевіряють CORS allow/deny, 401 без/із невалідним токеном, 403 при відсутності scope та здоров'я gateway. Повний end-to-end сценарій з Keycloak потребує запущених контейнерів і реального входу.

## Безпека

- JWT перевіряється через JWKS та RS256 з контролем `iss`, `aud`, `exp`, `iat`, `sub`.
- Gateway і downstream сервіси перевіряють scopes; це defense in depth.
- Відмова без/з недійсним токеном — 401, недостатній scope — 403.
- `Keycloak start-dev`, HTTP, локальний пароль адміністратора і in-memory БД — **лише локальний навчальний стенд**, не production.
- OAuth scopes описують дозволи, але CORS **не** є механізмом авторизації.
- Rate limiting / throttling, CSRF та TLS висвітлюються в звіті теоретично; production реалізації цих засобів тут немає.

## Посилання

- https://www.keycloak.org/docs/latest/server_admin/
- https://www.rfc-editor.org/rfc/rfc7636 (PKCE)
- https://www.rfc-editor.org/rfc/rfc6749 (OAuth 2.0)
- https://fastapi.tiangolo.com/tutorial/cors/
