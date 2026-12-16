# Лабораторна робота №4 — СОА

Варіант №3. Інтеграція API обліку пального з function calling, MCP та A2A. Навчальна реконструкція за звітом ЛР4 на основі core.py з ЛР3.

## Запуск
Потрібен Python 3.12+; основний код використовує стандартну бібліотеку.

```powershell
python server.py
```
В іншому терміналі:
```powershell
python function_client.py
python a2a_client.py --mode success
python a2a_client.py --mode fail
```

REST: 127.0.0.1:18094; MCP: 18095/mcp; producer: 18096/a2a; consumer: 18097/a2a. Agent Cards: `/.well-known/agent-card.json`. Локальний демонстраційний токен `lab4-local-token` можна замінити змінною `LAB4_TOKEN` в усіх процесах. Не використовуйте цей токен у production.

Function client має шість інструментів, перевірку аргументів і власності, write policy, бюджет та фільтр типових ін'єкцій. За замовчуванням сценарій replay виконує чотири явно задані виклики через HTTP. Для живого режиму задайте `OPENAI_API_KEY` у середовищі та виконайте `python function_client.py --live --model MODEL --allow-write` (MODEL замінити на доступну модель). Без дозволу запису live-клієнт не створює заправку. Не публікуйте ключі.

MCP: `python mcp_server.py --stdio` (за наявності запущеного REST). HTTP-профіль повертає JSON, не SSE. Для Inspector використовуйте версію, зазначену у звіті, та передайте Bearer-токен для HTTP. A2A має Agent Cards, message/send і tasks/get. Стан Task і стан SAGA розрізняються.

## Перевірка
Зупиніть основний сервер перед тестами (тести використовують ті самі порти).
```powershell
python -m unittest discover -s . -p test_lab4.py -v
```
Фактичний протокол нової реалізації: `evidence/tests.txt` (32 локальні тести). Це не протокол оригінального проєкту зі звіту.

## Межі реалізації
SQLite LocalBroker персистентний, але не є RabbitMQ. Consumer обробляє черги локального навчального середовища. Replay — прямий сценарій, не симуляція всіх раундів Responses API. Живий LLM, офіційні MCP/A2A SDK та Inspector не перевірено у цій реконструкції. Повна протокольна сумісність не підтверджена. Ідемпотентність REST і журнал tasks не забезпечують атомарного recovery між різними БД після аварії; паралельні дублікати A2A потребують додаткового захисту. Профіль призначений лише для локальної демонстрації, не для production.
