# AI Gateway Service — инструкция по API

Документ для разработчиков приложений, которые интегрируются с AI Gateway Service
(очередь-прослойка над LM Studio). Здесь описаны все поля настроек, эндпоинты,
форматы запросов/ответов и типовой цикл работы клиента.

- Базовый URL: `http://<хост-сервера>:8000` (по умолчанию порт 8000)
- Все тела запросов/ответов — JSON (`Content-Type: application/json`)
- Интерактивная документация (Swagger): `http://<хост>:8000/docs`
- Формат дат: ISO 8601 UTC, например `2026-12-03T08:20:03+00:00`

---

## 1. Аутентификация

Два вида токенов, оба передаются в HTTP-заголовках:

### 1.1. Токен доступа пользователя (client token)
Выдаётся администратором через панель `/` или API. Формат: `aigw-...`.
Сервер хранит только SHA-256 hash токена; сам токен показывается один раз при создании.

Передаётся двумя эквивалентными способами (второй удобен для браузерных клиентов из-за CORS):

```
Authorization: Bearer aigw-XXXXXXXXXXXX
```
или
```
X-Access-Token: aigw-XXXXXXXXXXXX
```

Используется для всех «пользовательских» эндпоинтов: отправка запроса, позиция в очереди, результат, диалоги.

Ошибки:
- `401` — заголовок отсутствует
- `403` — токен неверный или отозван (отзыв мгновенно отбирает доступ)

### 1.2. Админ-токен (admin token)
Задаётся при установке сервера переменной окружения `AIGW_ADMIN_TOKEN`
(если не задан — генерируется случайно и печатается в консоль / сохраняется в config.json).
Передаётся только так: `Authorization: Bearer <admin-token>`.
Используется для всех эндпоинтов `/api/admin/*`.

---

## 2. Настройки сервера (поля конфигурации)

Хранятся в `config.json` (рядом с БД, по умолчанию каталог `~/.aigw`, на Windows — `%USERPROFILE%\.aigw`).
Управляются через админ-API или панель `/`.

### 2.1. Корневые настройки (`PUT /api/admin/settings`)

| Поле | Тип | Описание |
|---|---|---|
| `profiles` | массив LMProfile | Профили подключения к LM Studio (см. ниже), минимум один |
| `active_profile` | string | Имя активного профиля, обязано присутствовать в `profiles` |
| `max_attempts` | int | Число попыток обработки одного запроса (по умолчанию 3). При исчерпании статус `failed` |
| `retry_requeue` | bool | Возвращать ли неудачный запрос в конец очереди (по умолчанию true) |
| `context_limit` | int | Сколько последних сообщений диалога передавать в LLM как контекст (0 = без ограничения) |
| `db_path` | string\|null | Путь к SQLite-файлу (null = `<data-dir>/service.db`) |
| `admin_token` | string | Админ-токен (не отдаётся наружу через GET) |

### 2.2. Профиль LM Studio (`LMProfile`)

| Поле | Тип | Default | Описание |
|---|---|---|---|
| `name` | string | — | Имя профиля (уникальный ключ) |
| `base_url` | string | `http://127.0.0.1:1234/v1` | OpenAI-совместимый URL LM Studio (Developer → Start Server) |
| `api_key` | string | `""` | Ключ доступа (Bearer) к LM Studio, если включён; может быть пустым |
| `model` | string | `""` | Имя модели (например `qwen2.5-7b-instruct`); пусто = модель по умолчанию LM Studio |
| `temperature` | float | `0.7` | Температура генерации |
| `max_tokens` | int | `1024` | Лимит токенов ответа |
| `timeout` | float | `300.0` | Таймаут HTTP-запроса к LM Studio, сек |

Создание/обновление профиля (upsert по `name`):

```bash
curl -X POST http://localhost:8000/api/admin/profiles \
  -H "Authorization: Bearer $ADMIN" -H "Content-Type: application/json" \
  -d '{"name":"local","base_url":"http://192.168.1.10:1234/v1","api_key":"sk-...","model":"qwen2.5-7b-instruct","temperature":0.7,"max_tokens":1024,"timeout":300}'
```

Активация профиля: `POST /api/admin/profiles/{name}/activate`
Проверка связи с LM Studio: `POST /api/admin/test-connection` → `{"lm_studio_reachable": true, "url": "..."}`

---

## 3. Пользовательский API (нужен client token)

### 3.1. Отправить запрос — `POST /api/query`
Тело:

| Поле | Тип | Обяз. | Описание |
|---|---|---|---|
| `prompt` | string | да | Текст запроса к LLM |
| `model` | string | нет | Переопределение модели для этого запроса |
| `conversation_id` | string | нет | Идентификатор диалога — включает режим продолжения разговора (контекст предыдущих реплик отправляется в LLM автоматически) |

Ответ `202 Accepted`:
```json
{
  "request_id": "e3f1c2a4...",
  "status": "queued",
  "queue_position": 2,
  "conversation_id": null
}
```
`request_id` — единственный идентификатор, по которому дальше отслеживается обработка.
Обработка строго последовательная: одна заявка в работе, остальные ждут в FIFO-очереди.

### 3.2. Номер в очереди — `GET /api/query/{request_id}/position`
```json
{"request_id": "...", "status": "queued", "queue_position": 1}
```
`queue_position`: 0 = обрабатывается сейчас, N = столько заявок впереди. Для завершённых — `null`.

### 3.3. Результат — `GET /api/query/{request_id}`
Статусы: `queued` → `processing` → `done` | `failed`; отдельно `suspended` —
заявка приостановлена антиинъекционным фильтром до решения администратора;
`cancelled` — заявка отменена администратором (только для queued/suspended заявок,
не может быть изменена после начала обработки)
(в ответе есть блок `injection`: `score`, `reasons`, `matches`).

Время обработки (поле `timings`, секунды + человекочитаемый формат):
- `queue_seconds` — от получения запроса сервисом до отправки в LLM;
- `llm_seconds` — время ответа LLM (отправка → получен ответ);
- `total_seconds` — общее время (очередь + обработка), строки `*_str` вида «1м 23с».

Во время обработки:
```json
{"request_id": "...", "status": "processing", "queue_position": 0,
 "created_at": "...", "finished_at": null, "attempts": 1, "conversation_id": null}
```

Успех (`done`) — ответ LLM + учёт токенов:
```json
{
  "request_id": "...", "status": "done",
  "response": "Текст ответа модели...",
  "tokens": {"prompt": 128, "completion": 256, "total": 384},
  "created_at": "...", "finished_at": "...", "attempts": 1
}
```

Ошибка после исчерпания попыток (`failed`):
```json
{"request_id": "...", "status": "failed", "error": "LM Studio недоступен: ...", "attempts": 3}
```

Отмена заявки администратором (`cancelled`):
```json
{"request_id": "...", "status": "cancelled", "error": "Отменен администратором"}
```
Статус `cancelled` устанавливается только для заявок в статусах `queued` или `suspended`.
После начала обработки (`processing`) отменить заявку невозможно.

Важно: при сбое обработки запрос автоматически возвращается **в конец очереди** и повторяется
(всего до `max_attempts` попыток, по умолчанию 3). Клиенту достаточно крутить polling — ретраи на стороне сервера.

Типовой цикл клиента: отправить → получить `request_id` → опрашивать position/result
(рекомендуемый интервал 1–3 сек) → дождаться `done`/`failed`.

### 3.4. Диалоги (контекст чата)
Чтобы вести непрерывный разговор под одним токеном:

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/api/conversations` | Создать диалог. Тело: `{"title": "optional"}` → `{"conversation_id": "..."}` |
| GET | `/api/conversations` | Список своих диалогов |
| GET | `/api/conversations/{cid}` | История: сообщения `user`/`assistant` с request_id, статусами и токенами |
| PATCH | `/api/conversations/{cid}` | Переименовать: `{"title": "новое имя"}` |
| DELETE | `/api/conversations/{cid}` | Удалить диалог |

Дальше во `POST /api/query` передавайте `conversation_id` — сервер соберёт всю историю диалога
(последние `context_limit` сообщений) и отправит её в LM Studio как `messages`, поэтому модель «помнит» контекст, как в настоящем чате.

---

## 4. Административный API (нужен admin token)

### 4.1. Токены доступа
- `POST /api/admin/tokens` — выдать токен. Тело `{"name": "Иван (бухгалтерия)"}`. Ответ содержит `token` **только один раз**:
  ```json
  {"token_id": "...", "name": "...", "token": "aigw-...."}
  ```
- `GET /api/admin/tokens` — список (без хешей), у каждого блок `usage` (кол-во запросов/токенов)
- `DELETE /api/admin/tokens/{token_id}` — отозвать (доступ пропадает немедленно)

### 4.2. Очередь и история запросов
- `GET /api/admin/requests?status=&token_id=&date_from=&date_to=&limit=&offset=`
  Фильтры: `status` (`queued|processing|done|failed|suspended`), `token_id` (клиент),
  `date_from`/`date_to` (дата получения, ISO), пагинация. В строке `in_worker: true` — сейчас в обработке.
- `GET /api/admin/requests/{request_id}` — полная карточка: промпт, ответ, ошибка, попытки,
  токены, `timings` (очередь/LLM/всего), `llm_messages` (фактический контекст, отправленный в LLM). Работает и для архивных заявок.
- `POST /api/admin/requests/{rid}/confirm-injection` `{note?}` — админ подтвердил prompt-инъекцию: заявка отклонена без LLM (`failed`).
- `POST /api/admin/requests/{rid}/release` — админ опроверг инъекцию: заявка возвращается в конец очереди (`queued`) и повторно фильтром не приостанавливается.
- `POST /api/admin/requests/{rid}/cancel` — отменить заявку из очереди (только `queued`/`suspended`): статус `cancelled`, ошибка "Отменен администратором".

### 4.2.1. Антиинъекционный фильтр (prompt injection guard)
При включённой настройке `injection_check` каждый входящий запрос проверяется
эвристическим анализатором `app/prompt_guard.py`: паттерны переназначения роли
(«забудь инструкции», «ты теперь…»), кражи ключей/системного промпта, обхода
правил, спец-токенов чата. Результат: `score` (0–100), список `reasons`
(человекочитаемые причины срабатывания) и `matches` (совпавшие фрагменты).
При `suspect` заявка получает статус **`suspended`** и не уходит в LLM, пока
администратор в панели не подтвердит инъекцию или не опровергнет её
(эндпоинты выше). Рекомендация по усилению: дополнительно прогонять подозрительные
запросы через малую LLM-модерацию перед постановкой в очередь.

### 4.3. Архив истории (JSON-файлы)
- `POST /api/admin/archive` — перенести заявки из истории в БД-архив.
  Тело: `{"request_ids": ["id1","id2",...]}` (до 1000 id). Заявки в очереди архивировать нельзя (400).
  Заявки хранятся в таблице `archived_requests` основной БД (SQLite), а каждая
  партия дополнительно сохраняется JSON-снимком `{"archived_at": "...", "count": N,
  "requests": [...]}` в таблицу `archive_batches` — файлы на диске не используются.
  Ответ: `{"archived": N, "archive_batch": "batch_...", "ids": [...]}`
- `GET /api/admin/archive?token_id=&date_from=&date_to=&limit=&offset=` — просмотр архива + список партий (`batches`)
- `GET /api/admin/archive/batches/{batch_id}` — скачать JSON-снимок партии архива (из БД)
- `POST /api/admin/archive/restore` — вернуть заявки из архива в историю (`{"request_ids":[...]}`)
- `POST /api/admin/archive/delete` — безвозвратно удалить заявки из архива
  (`{"request_ids":[...]}`); JSON-файлы архива на диске при этом сохраняются. Ответ: `{"deleted": N, "ids": [...]}`

### 4.3.1. Среднее время ожидания в очереди
- `GET /api/stats/avg-queue-time` — среднее по заявкам **текущего дня** (включая архивные):
  ответ `{"avg_queue_seconds": 12.5, "avg_queue_time_hms": "0м 13с", "requests_today": 8}`;
  если запросов за сегодня не было — `avg_queue_seconds = 0`.
  
  **Доступен всем авторизованным пользователям** (не требует admin-токена).

### 4.4. Аналитика по пользователям (клиентам токенов)
- `GET /api/admin/users` — свод по каждому токену: всего запросов (включая архив),
  разбивка `by_status`, число ошибок, токены prompt/completion/total, первый/последний запрос, число диалогов
- `GET /api/admin/users/{token_id}` — подробности: активность по дням (`by_day`), статистика по моделям,
  последние ошибки, данные архива

### 4.5. Прочее
- `GET /api/health` — без авторизации: `{"status":"ok","profile":"...","lm_studio_url":"..."}`
- `GET /api/admin/stats` — общая статистика (размеры очереди, счётчики, текущая заявка в работе)
- `GET /api/admin/settings` — текущие настройки (api-ключ маскируется `***`)
- `PUT /api/admin/settings` — сохранить настройки целиком (см. п. 2.1)

---

## 5. Минимальный клиент на Python

```python
import requests, time

BASE = "http://192.168.1.10:8000"          # адрес сервера в локальной сети
HEADERS = {"Authorization": "Bearer aigw-ВАШ_ТОКЕН"}   # токен выдаёт админ

def ask(prompt: str, conversation_id: str | None = None) -> dict:
    r = requests.post(f"{BASE}/api/query", headers=HEADERS,
                      json={"prompt": prompt, "conversation_id": conversation_id},
                      timeout=10)
    r.raise_for_status()
    rid = r.json()["request_id"]

    while True:                                   # polling
        res = requests.get(f"{BASE}/api/query/{rid}", headers=HEADERS, timeout=10).json()
        if res["status"] in ("done", "failed"):
            return res
        time.sleep(1.5)                           # res["queue_position"] — для прогресс-бара

# однократный запрос
ans = ask("Привет! Что умеешь?")
print(ans.get("response") or ans.get("error"), ans.get("tokens"))

# многорепликовый диалог (контекст сохраняет сервер)
conv = requests.post(f"{BASE}/api/conversations", headers=HEADERS,
                     json={"title": "Демо"}).json()["conversation_id"]
ask("Меня зовут Алексей", conv)
ask("Как меня зовут?", conv)   # модель помнит имя
```

Асинхронная версия (FastAPI/httpx/aiohttp) строится аналогично: отправка → polling `/api/query/{id}`.
Для UI опрашивайте `/api/query/{id}/position`, чтобы показывать место в очереди.

## 6. Сводная таблица эндпоинтов

| Метод | Путь | Авторизация | Назначение |
|---|---|---|---|
| GET | /api/health | — | Проверка живости |
| POST | /api/query | user | Поставить запрос в очередь → request_id |
| GET | /api/query/{id}/position | user | Номер в очереди |
| GET | /api/query/{id} | user | Статус/ответ/ошибка/токены |
| POST/GET | /api/conversations | user | Создать/список диалогов |
| GET/PATCH/DELETE | /api/conversations/{cid} | user | История/переименовать/удалить |
| POST | /api/admin/tokens | admin | Выдать токен доступа |
| GET | /api/admin/tokens | admin | Список токенов с usage |
| DELETE | /api/admin/tokens/{id} | admin | Отозвать токен |
| GET | /api/admin/settings · PUT | admin | Настройки (чтение/запись) |
| POST | /api/admin/profiles | admin | Создать/обновить профиль LM Studio |
| POST | /api/admin/profiles/{name}/activate | admin | Активировать профиль |
| POST | /api/admin/test-connection | admin | Пинг LM Studio |
| GET | /api/admin/stats | admin | Общая статистика |
| GET | /api/admin/requests | admin | Таблица очереди/истории с фильтрами |
| GET | /api/admin/requests/{id} | admin | Карточка запроса |
| POST | /api/admin/archive | admin | Архивировать заявки (БД-архив) |
| GET | /api/admin/archive | admin | Просмотр архива |
| GET | /api/admin/archive/batches/{batch_id} | admin | Скачать JSON-снимок партии |
| POST | /api/admin/archive/restore | admin | Вернуть из архива |
| POST | /api/admin/archive/delete | admin | Удалить из архива навсегда |
| POST | /api/admin/requests/{id}/cancel | admin | Отменить заявку из очереди (queued/suspended) |
| GET | /api/stats/avg-queue-time | user | Среднее время в очереди за сегодня (доступен всем авторизованным пользователям) |
| GET | /api/admin/users | admin | Аналитика по клиентам |
| GET | /api/admin/users/{id} | admin | Подробности по клиенту |

## 7. Статусы заявок (справочник)

| Статус | Описание |
|---|---|
| `queued` | Заявка в очереди на обработку |
| `processing` | Заявка обрабатывается LLM (активная, позиция 0) |
| `done` | Обработка завершена успешно, ответ получен |
| `failed` | Обработка не удалась после исчерпания попыток |
| `suspended` | Заявка приостановлена антиинъекционным фильтром (требуется решение админа) |
| `cancelled` | Заявка отменена администратором (только queued/suspended, ошибка "Отменен администратором") |

## 8. Пауза шлюза и проверка LM Studio

При приостановке сервиса (`POST /api/admin/pause`) активная заявка сохраняет статус `processing`
и продолжает обрабатываться без прерывания. Новые заявки в очереди не обрабатываются.

При снятии с паузы (`POST /api/admin/resume`) сервис **автоматически проверяет доступность LM Studio**:
- Если LM Studio доступен — сервис возобновляет работу, очередь обрабатывается
- Если LM Studio недоступен — сервис остаётся приостановленным со статусом `paused` и причиной
  `no_connection`. В ответе возвращается `"pause_reason": "no_connection"` с сообщением
  «LM Studio недоступен. Сервис приостановлен: нет соединения с ИИ.»

На админ-панели пауза отображается бейджем с причиной (если есть).
