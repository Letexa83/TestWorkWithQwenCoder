# AI Gateway Service — очередь-прослойка над LM Studio

Python-сервис (кроссплатформенный: **Windows** и **Ubuntu**), который разворачивает
REST API по локальной сети и принимает запросы на обработку ИИ. Запросы проходят
через проверку прав (токены), очередь FIFO, и **последовательно, по одному**
отправляются в LM Studio. Ответы и статистика токенов сохраняются.

## Архитектура

```
Клиент (чат) ──POST /api/query──▶ FastAPI сервис ──▶ SQLite (заявки/очередь/hash токенов)
                                        │
                                   QueueWorker (1 поток, FIFO)
                                        │ OpenAI-совместимый /v1/chat/completions
                                        ▼
                                    LM Studio
```

* **Безопасность**: API-токены генерируются сервисом (`secrets`), в БД хранится
  только их **SHA-256 hash**. Токен показывается один раз при выдаче.
* **Очередь**: заявка получает ИД; по ИД можно узнать номер в очереди
  (`GET /api/query/{id}/position`). Worker берёт заявки строго по одной.
* **Надёжность**: при ошибке LM Studio заявка возвращается **в конец очереди**,
  всего до **3 попыток**, затем статус `failed`.
* **Учёт токенов**: `prompt_tokens` / `completion_tokens` каждого запроса
  сохраняются отдельно + агрегаты по токенам доступа и общая статистика.
* **Настройки LM Studio**: несколько профилей (URL, ключ доступа, модель,
  temperature, max_tokens, таймаут) с сохранением в `config.json`, выбор
  активного профиля, проверка соединения.

## Структура проекта

| Файл | Назначение |
|---|---|
| `app/main.py` | FastAPI: публичный API заявок + админ-API + отдача веб-интерфейсов |
| `app/worker.py` | фоновый обработчик очереди (последовательная отправка в LM Studio, ретраи) |
| `app/lm_client.py` | клиент LM Studio (OpenAI-совместимый API, ключ доступа) |
| `app/db.py` | SQLite: токены (hash), заявки, очередь, учёт токенов |
| `app/auth.py` | генерация/хеширование/проверка токенов |
| `app/config.py` | настройки сервиса и профилей LM Studio (`config.json`) |
| `app/static/admin.html` | **админ-интерфейс**: выдача/отзыв токенов, настройки LM Studio, статистика |
| `app/static/chat.html` | **тестовое приложение-чат** (браузер) |
| `chat_client.py` | **тестовое консольное приложение-чат** |
| `tests/test_service.py` | интеграционные тесты (фейковый LM Studio) |

## Установка

```bash
python -m venv .venv
# Windows:  .venv\Scripts\activate      Ubuntu:  source .venv/bin/activate
pip install -r requirements.txt
```

## Запуск сервиса

```bash
# Ubuntu
AIGW_ADMIN_TOKEN=мой-секретный-админ-токен python -m app.run --host 0.0.0.0 --port 8000

# Windows (PowerShell)
$env:AIGW_ADMIN_TOKEN="мой-секретный-админ-токен"; python -m app.run --port 8000
```

Данные (`config.json`, `service.db`) — в `~/.aigw` (или `--data-dir DIR`).

> **Важно про админ-токен:** он читается один раз при первом запуске и сохраняется
> в `~/.aigw/config.json`. Если переменная окружения не задана, сервис сам
> сгенерирует случайный админ-токен и напечатает его в консоль (он также лежит
> в `config.json`, поле `admin_token`). Чтобы сменить токен после первого запуска —
> отредактируйте `config.json` и перезапустите сервис.

Swagger: `http://<IP-сервера>:8000/docs`. В LM Studio включите **Serve as
Model → Local Server** (по умолчанию порт 1234).

## Рабочий процесс

1. **Админ** открывает `http://<сервер>:8000/` → вводит админ-токен →
   настраивает профиль LM Studio (URL + ключ доступа) → «Проверить соединение» →
   выдаёт клиентам токены.
2. **Клиент** шлёт `POST /api/query` с `Authorization: Bearer <token>` →
   получает `request_id`.
3. Опрос очереди: `GET /api/query/{id}/position` → `queue_position`
   (0 = обрабатывается сейчас).
4. Результат: `GET /api/query/{id}` → `status: done` + `response` + токены.
5. Тестовый чат: веб `http://<сервер>:8000/chat` или консоль
   `python chat_client.py --server http://<сервер>:8000 --token aigw-...`.

## Основные эндпоинты

| Метод/путь | Описание | Доступ |
|---|---|---|
| `POST /api/query` | поставить промт в очередь, вернуть ИД | токен клиента |
| `GET /api/query/{id}/position` | номер в очереди | токен клиента |
| `GET /api/query/{id}` | статус / ответ / токены | токен клиента |
| `POST /api/admin/tokens` | выдать токен (hash в БД) | админ-токен |
| `GET/DELETE /api/admin/tokens[/{id}]` | список / отзыв | админ-токен |
| `PUT /api/admin/settings`, `POST /api/admin/profiles[/{name}/activate]` | настройки LM Studio | админ-токен |
| `POST /api/admin/test-connection` | пинг LM Studio | админ-токен |
| `GET /api/admin/stats` | очередь + суммарные токены | админ-токен |

## Тесты

```bash
python tests/test_service.py        # или: python -m pytest tests/ -v
```

Покрывают: аутентификацию/права, хранение только hash, очередь и позиции,
ретрай с возвратом в конец очереди после сбоя LM Studio, сохранение ответа и
токенов, отзыв токена, сохранение настроек, сквозной сценарий чат-клиента.

## Автозапуск в production

* **Ubuntu**: systemd unit (`ExecStart=/usr/bin/python3 -m app.run`,
  `Environment=AIGW_ADMIN_TOKEN=...`, `Restart=always`).
* **Windows**: задача планировщика при входе или NSSM (`nssm install AIGateway
  python -m app.run`) для запуска как служба.
