# ЛР №6 — Спостережуваність і AIOps у СОА

Варіант 3: система обліку пального та одометра. Навчальне розширення предметної області попередніх ЛР: координатор, два шарди, по одній асинхронній репліці, окремі SQLite БД. Розподіл за sha256(vehicle_id) % 2. Запис у primary та ознака невідправленої реплікації створюються атомарно. Relay повторює невдалі доставки; репліка дедуплікує за ID. Зчитування через координатор відбувається з primary вузлів; автоматичний failover не реалізовано. ID унікальний у межах шарда; використовувати глобально унікальні ID заправок. Це окремий локальний кластер для ЛР6, а не заміна Keycloak/OAuth стенда ЛР5.

## 1. Локальний тест (без Docker)

Python 3.12+, зовнішні пакети не потрібні.

```powershell
python verify_local.py
```

Тест запускає шість незалежних HTTP-процесів на тимчасових портах та базах. Перевіряє реальні запити, метрики, простежуваність, зупинку репліки, lag, відновлення та API інцидентів. Результати: evidence/local_results.json, evidence/tests.txt, evidence/trace.jsonl, evidence/coordinator_metrics.txt. Тестові повідомлення alert вручну формуються скриптом; це **не** запуск Alertmanager/n8n. Якщо Node.js доступний, JavaScript Code node також виконується незалежно від n8n.

## 2. Повний стенд Docker Desktop (Linux engine)

```powershell
Copy-Item .env.example .env
notepad .env
# Встановіть власні непорожні GRAFANA_ADMIN_PASSWORD та N8N_ENCRYPTION_KEY.
# Jira-поля залиште порожні, якщо Jira не налаштовуєте.
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose exec prometheus promtool check rules /etc/prometheus/alerts.yml
```

| Компонент | Локальна адреса |
|---|---|
| Coordinator | http://localhost:18600/health |
| Prometheus | http://localhost:19090/targets |
| Grafana | http://localhost:13000/d/soa-lab6/ |
| Alertmanager | http://localhost:19093/ |
| Loki | http://localhost:13100/ready |
| Jaeger UI | http://localhost:16686/ |
| n8n | http://localhost:15678/ |
| Incident tickets | http://localhost:18606/tickets |

Grafana: користувач admin, пароль із .env, папка SOA, дашборд SOA Lab 6 — Fuel cluster. Prometheus скрейпить усі п'ять вузлів кожні 5 с. Панелі p50/p95/p99 у секундах — оцінки з histogram_quantile за 1 хвилину, throughput у requests/s, error rate — відсоток 5xx. Health — up, replication lag — вік найстарішого непідтвердженого запису в секундах, 0 за відсутності pending; shard distribution — число записів на primary без подвійного підрахунку копій. За відсутності трафіку може не бути часових рядів latency. Генеруйте навантаження.

## 3. n8n і сценарії інцидентів

1. Відкрийте n8n за адресою вище; створіть локальний owner account (перший запуск).
2. Імпортуйте файл n8n/incident-workflow.json через меню workflow → Import from File. Збережіть і активуйте workflow, щоб production webhook /webhook/soa-incidents слухав Alertmanager.
3. Переконайтеся, що ноди Alertmanager webhook → Classify and validate incident → Create or resolve incident ticket з'єднані. Code node фільтрує три типи, HTTP Request пересилає JSON до incidents:8000/tickets.
4. Запустіть:
```powershell
python verify_stack.py
```
Скрипт створює навантаження, штучну затримку 800 мс, зупиняє replica-0, створює записи на primary-0, очікує реальні тривоги, повертає репліку, чекає закриття тикетів. Результат evidence/stack_results.json з'являється лише після успішного повного тесту. У разі довшого очікування перевірте /targets, /alerts, n8n Executions та Docker logs. Результат може залежати від попереднього навантаження; для повторного досліду дочекайтеся resolved.
5. Перегляньте записи /tickets. Повторне firing з тим самим fingerprint та startsAt оновлює тикет; resolved закриває його. Класифікація rule-based, без зовнішньої LLM; небезпечні автоматичні рестарти не виконуються.

Пороги: NodeDown (up=0), HighLatency (p99 > 0.5 s), ReplicationLag (>5 s); for 10 s, evaluation 5 s, Alertmanager group_wait 2 s. Відновлення залежить від інтервалів, а p99 — також від вікна 1m.

**Jira Cloud (необов'язково):** встановіть JIRA_BASE_URL (https://...atlassian.net), JIRA_PROJECT_KEY, JIRA_EMAIL, JIRA_API_TOKEN у локальному .env, потім `docker compose up -d incidents`. При новому firing локальний сервіс створить Jira Task через REST API v3 і збереже ключ. Перевірте, що проєкт підтримує тип Task і обліковий запис має дозвіл Create Issues. Повторні сповіщення не створюють другий тикет за звичайної роботи; неясний результат Jira позначається для ручної звірки. Resolved закриває локальний тикет, зміна статусу в Jira не автоматизована. Без реквізитів діє локальний SQLite tracker.

## 4. Логи й трасування

Кожен вузол записує JSONL (service, trace_id, span_id, parent_span_id, status, duration_ms та час). W3C traceparent передається координатором у primary та зберігається до relay/replica. Ідентифікатори не використовуються як labels метрик. У Compose вузли асинхронно надсилають логи в Loki та OTLP/HTTP JSON spans в Jaeger. В Grafana Explore оберіть Loki, запит `{service=~".+"} | json | trace_id="ЗНАЧЕННЯ"`; у Jaeger знайдіть trace ID, надрукований verify_stack.py. Якщо exporter недоступний, локальний JSONL зберігається, а soa_telemetry_export_dropped_total фіксує втрати експорту; надійна доставка telemetry не гарантується.

## 5. Межі перевірки та безпека

В локальній перевірці працювали реальні Python HTTP-сервіси, SQLite, Prometheus-сумісний текст /metrics та API інцидентів. Docker Engine, promtool, Grafana, Loki, Jaeger, n8n і Jira під час підготовки НЕ запускалися. Конфігурації та імпорт workflow підготовлено; фактичні скріншоти цих інтерфейсів треба отримати після запуску на ПК. Графіки в evidence — із виміряних місцевих запитів, не скріншоти Grafana. Не використовувати кластер у production: fault injection, HTTP без TLS, відсутня OAuth-авторизація, локальні порти й тестова модель. Реплікація eventual consistency; failover і автоматичне відновлення вузлів через n8n не реалізовано. Для звичайного використання `LAB_FAULTS=0`. Реальні секрети ніколи не публікуйте.

Зупинка: `docker compose down` (зберігає volumes). `docker compose down -v` видаляє всі дані цього стенда; лише якщо вони більше не потрібні.

## Джерела

- Презентація курсу: https://docs.google.com/presentation/d/1J4hDBrCZvy0ONi30a2y00YhU_9wk0f7Pjzp-kR1YDMc/edit
- https://prometheus.io/docs/practices/histograms/
- https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/
- https://grafana.com/docs/grafana/latest/datasources/prometheus/
- https://www.w3.org/TR/trace-context/
- https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.webhook/
- https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issues/
