"""FastAPI-приложение: REST API + админ-интерфейс + тестовый чат."""
from __future__ import annotations

import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from .auth import (extract_bearer, generate_token, hash_token)
from .config import ConfigStore, LMProfile, Settings
from .db import DB, new_id, now_iso as now_iso_utc
from .lm_client import LMStudioClient
from .worker import QueueWorker, PAUSE_FILE_ENV, default_pause_file

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"


# ------------------------------------------------------------------ models
class TokenCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    email: str = Field(default="", max_length=320)
    note: str = Field(default="", max_length=500)


class QueryIn(BaseModel):
    prompt: str = Field(min_length=1, max_length=200_000)  # сохраняется целиком
    model: Optional[str] = None
    conversation_id: Optional[str] = None   # продолжение диалога (контекст LLM)


class ConversationCreate(BaseModel):
    title: Optional[str] = Field(default=None, max_length=200)


class ConversationPatch(BaseModel):
    title: str = Field(min_length=1, max_length=200)


class ProfileIn(BaseModel):
    name: str
    base_url: str = "http://127.0.0.1:1234/v1"
    api_key: str = ""
    model: str = ""
    temperature: float = 0.7
    max_tokens: int = 8192
    timeout: float = 300.0


class ArchiveIn(BaseModel):
    request_ids: list[str] = Field(min_length=1, max_length=1000)


# ------------------------------------------------------------------- state
class AppState:
    def __init__(self):
        self.settings: Settings = None  # type: ignore
        self.store: ConfigStore = None   # type: ignore
        self.db: DB = None               # type: ignore
        self.worker: QueueWorker = None  # type: ignore
        self.data_dir: Path = Path("data")
        self.paused_at: Optional[str] = None   # когда поставили на паузу (в этом процессе)


def create_app(data_dir: Optional[Path] = None,
               config_path: Optional[Path] = None,
               start_worker: bool = True,
               client_factory=None) -> FastAPI:
    data_dir = Path(data_dir or os.environ.get("AIGW_DATA_DIR", "./data"))
    config_path = Path(config_path or data_dir / "config.json")
    state = AppState()
    state.data_dir = data_dir
    state.store = ConfigStore(config_path)
    state.settings = state.store.load()

    def _ensure_admin_token(s: Settings) -> None:
        """Админ-токен не может быть пустым: берём из env, иначе генерируем."""
        if s.admin_token:
            return
        import secrets
        env_admin = os.environ.get("AIGW_ADMIN_TOKEN", "").strip()
        s.admin_token = env_admin or ("aigw-admin-" + secrets.token_urlsafe(18))
        state.store.save(s)
        print(f"[aigw] Админ-токен не задан через AIGW_ADMIN_TOKEN.")
        print(f"[aigw] Сгенерирован случайный админ-токен (сохранён в {config_path}):\n"
              f"[aigw]   {s.admin_token}")

    _ensure_admin_token(state.settings)
    db_path = state.settings.db_path or str(data_dir / "service.db")
    state.db = DB(db_path)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        # пауза, выставленная до рестарта (файл-флаг), восстанавливается в БД
        if state.worker is None:
            pf = os.environ.get("AIGW_PAUSE_FILE", "") or \
                default_pause_file(state.data_dir)
            if pf and os.path.exists(pf):
                state.db.set_paused(True)
        # сироты после рестарта: processing без исполнителя -> failed,
        # иначе worker никогда их не подхватит и чат будет вечно ждать.
        # На паузе наоборот — возвращаем их в очередь.
        if state.db.is_paused():
            n = state.db.return_processing_to_queue(
                "Шлюз на паузе: заявка возвращена в очередь")
            if n:
                print(f"[aigw] Пауза: {n} активных заявок возвращено в очередь")
        else:
            orphans = state.db.mark_orphan_failed()
            if orphans:
                print(f"[aigw] Закрыто прерванных заявок (processing -> failed): {orphans}")
        if start_worker:
            state.worker = QueueWorker(state.db, lambda: state.settings,
                                       client_factory=client_factory,
                                       pause_file=os.environ.get(
                                           "AIGW_PAUSE_FILE",
                                           default_pause_file(state.data_dir)))
            state.worker.start()
        yield
        if state.worker:
            state.worker.stop()

    app = FastAPI(title="AI Gateway Service", version="1.0.0",
                  lifespan=lifespan)
    app.state.s = state

    # ------------------------------------------------------- dependencies
    def require_user(authorization: Optional[str] = Header(None),
                     x_access_token: Optional[str] = Header(None)) -> dict:
        # заголовок X-Access-Token — эквивалент Authorization: Bearer (для CORS)
        token = extract_bearer(authorization) or (x_access_token or "").strip()
        if not token:
            raise HTTPException(401, "Требуется заголовок Authorization: Bearer <token> или X-Access-Token")
        row = state.db.find_token_by_hash(hash_token(token))
        if not row:
            raise HTTPException(403, "Токен недействителен или отозван")
        return row

    def require_admin(authorization: Optional[str] = Header(None)) -> dict:
        token = extract_bearer(authorization)
        if not state.settings.admin_token:      # конфиг мог измениться извне
            try:
                state.settings = state.store.reload()
            except Exception:
                pass
        admin = state.settings.admin_token
        if not admin:
            raise HTTPException(503, "Админ-токен не задан (AIGW_ADMIN_TOKEN)")
        if not token or token != admin:
            raise HTTPException(403, "Неверный админ-токен")
        return {}

    # ------------------------------------------------------------- public
    @app.get("/api/health")
    def health():
        prof = state.settings.active()
        return {"status": "ok", "profile": prof.name,
                "lm_studio_url": prof.base_url}

    # ------------------------------------------------------- состояние шлюза
    def _gateway_state() -> dict:
        """Текущее состояние шлюза (пауза) + сводка очереди + информация о моделях."""
        paused = state.db.is_paused()
        if paused and not state.paused_at:
            # пауза могла быть восстановлена из БД/файла после рестарта
            state.paused_at = now_iso_utc()
        if not paused:
            state.paused_at = None
        st = state.db.stats()
        
        # информация о моделях LM Studio (только при успешном соединении)
        lm_info = {"models": [], "active_model": "", "connection_ok": False}
        try:
            prof = state.settings.active()
            client = LMStudioClient(prof)
            ok, models = client.list_models()
            if ok and models:
                lm_info["connection_ok"] = True
                lm_info["models"] = [{"id": m["id"], "owned_by": m.get("owned_by", "")}
                                      for m in models]
                # активная модель — из профиля (или первая в списке)
                active = prof.model or (models[0]["id"] if models else "")
                lm_info["active_model"] = active
        except Exception:
            pass  # при ошибке соединения оставляем connection_ok=False
        
        return {
            "paused": paused,
            "state": "paused" if paused else "running",
            "paused_at": state.paused_at,
            "queue_length": st.get("queued", 0),
            "processing": st.get("processing", 0),
            "suspended": st.get("suspended", 0),
            "active_request_id": state.worker.current_request_id
                                 if state.worker else None,
            "avg_queue_seconds_today": state.db.avg_queue_time_today().get(
                "avg_queue_seconds", 0),
            "lm_studio": lm_info,
        }

    @app.get("/api/gateway/status")
    def gateway_status(_: dict = Depends(require_admin)):
        """Статус шлюза через администраторский ключ доступа.

        paused=true -> приём заявок работает, отправка в LLM остановлена.
        """
        return _gateway_state()

    @app.post("/api/admin/pause")
    def gateway_pause(_: dict = Depends(require_admin)):
        """Поставить шлюз на паузу: заявки принимаются только в очередь,
        отправка в LLM останавливается; активная заявка сохраняет статус
        'processing' и продолжает обрабатываться normally.
        
        Активные (processing) заявки НЕ возвращаются в очередь — они
        продолжают обработку. Пауза предотвращает захват НОВЫХ заявок
        из очереди до LLM.
        """
        state.db.set_paused(True)
        # создаём файл-флаг паузы независимо от наличия worker'а
        pf = os.environ.get(PAUSE_FILE_ENV, "") or default_pause_file(state.data_dir)
        if pf:
            try:
                with open(pf, "w", encoding="utf-8") as f:
                    f.write(time.strftime("%Y-%m-%dT%H:%M:%S"))
            except OSError:
                pass
        if state.worker:
            state.worker.set_paused(True)  # дублирует на worker'е (если есть)
        state.paused_at = now_iso_utc()
        if state.worker:
            state.worker.resume_drain()   # мгновенно прерываем ожидание цикла
        # НЕ вызываем return_processing_to_queue(): активные заявки
        # сохраняют статус 'processing' и продолжают обработку normally.
        # Пауза только предотвращает захват НОВЫХ заявок из очереди.
        state.db.refresh_positions(paused=True)  # на паузе: все queued -> position=NULL
        return _gateway_state()

    @app.post("/api/admin/resume")
    def gateway_resume(_: dict = Depends(require_admin)):
        """Снять шлюз с паузы: проверить LM Studio, затем возобновить работу.
        
        Если LM Studio недоступен — сервис остаётся в состоянии «приостановлено»
        с причиной «нет соединения с ИИ».
        """
        # проверяем доступность LM Studio
        prof = state.settings.active()
        client = LMStudioClient(prof)
        lm_ok = client.health()
        
        if not lm_ok:
            # LM Studio недоступен — оставляем паузу с причиной
            state.db.set_paused(True)
            pf = os.environ.get(PAUSE_FILE_ENV, "") or default_pause_file(state.data_dir)
            if pf:
                try:
                    with open(pf, "w", encoding="utf-8") as f:
                        f.write(time.strftime("%Y-%m-%dT%H:%M:%S"))
                except OSError:
                    pass
            if state.worker:
                state.worker.set_paused(True)
            state.paused_at = now_iso_utc()
            return {
                "paused": True,
                "state": "paused",
                "pause_reason": "no_connection",
                "lm_studio_reachable": False,
                "message": "LM Studio недоступен. Сервис приостановлен: нет соединения с ИИ.",
            }
        
        # LM Studio доступен — снимаем паузу
        state.db.set_paused(False)
        # удаляем файл-флаг паузы независимо от наличия worker'а
        pf = os.environ.get(PAUSE_FILE_ENV, "") or default_pause_file(state.data_dir)
        if pf and os.path.exists(pf):
            try:
                os.remove(pf)
            except OSError:
                pass
        if state.worker:
            state.worker.set_paused(False)  # дублирует на worker'е (если есть)
        state.paused_at = None
        if state.worker:
            state.worker.resume_drain()   # сразу подхватить очередь
        state.db.refresh_positions(paused=False)  # снимаем паузу: пересчитать позиции queued
        return _gateway_state()

    @app.post("/api/query", status_code=202)
    def submit_query(q: QueryIn, tok: dict = Depends(require_user)):
        if q.conversation_id:
            conv = state.db.get_conversation(q.conversation_id)
            if not conv or conv["token_id"] != tok["id"]:
                raise HTTPException(404, "Диалог не найден")
        rid = new_id()
        # детекция prompt-инъекций: подозрительный промпт НЕ уходит в LLM,
        # заявка получает статус 'suspended' до решения администратора
        injection = None
        if state.settings.injection_check:
            from .prompt_guard import analyze_prompt
            injection = analyze_prompt(q.prompt)
        status, pos = state.db.add_request(
            rid, tok["id"], q.prompt, q.model,
            conversation_id=q.conversation_id, injection=injection)
        if q.conversation_id and status == "queued":
            state.db.touch_conversation(q.conversation_id)
        out = {"request_id": rid, "status": status,
               "queue_position": pos if status == "queued" else None,
               "conversation_id": q.conversation_id}
        if status == "suspended":
            out["warning"] = ("Запрос приостановлен: автоматическая проверка "
                              "усмотрела признаки prompt-инъекции. Ожидает "
                              "подтверждения/опровержения администратором.")
            out["injection"] = {
                "score": injection["score"],
                "reasons": injection["reasons"],
                "matches": [m["rule"] for m in injection["matches"]],
            }
        return out

    # ------------------------------------------------- conversations (диалоги)
    @app.post("/api/conversations", status_code=201)
    def create_conversation(body: ConversationCreate,
                            tok: dict = Depends(require_user)):
        cid = new_id()
        state.db.create_conversation(cid, tok["id"], body.title)
        return {"conversation_id": cid, "title": body.title}

    @app.get("/api/conversations")
    def list_conversations(tok: dict = Depends(require_user)):
        return {"conversations": state.db.list_conversations(tok["id"])}

    @app.get("/api/conversations/{cid}")
    def conversation_detail(cid: str, tok: dict = Depends(require_user)):
        conv = state.db.get_conversation(cid)
        if not conv or conv["token_id"] != tok["id"]:
            raise HTTPException(404, "Диалог не найден")
        reqs = state.db.conversation_requests(cid)
        messages: list[dict] = []
        for r in reqs:
            messages.append({"role": "user", "content": r["prompt"],
                             "request_id": r["id"], "status": r["status"]})
            if r["status"] == "done" and r["response"] is not None:
                messages.append({"role": "assistant", "content": r["response"],
                                 "request_id": r["id"], "status": "done",
                                 "tokens": {"prompt": r["tokens_prompt"],
                                            "completion": r["tokens_completion"],
                                            "total": r["tokens_total"]}})
            elif r["status"] == "failed":
                messages.append({"role": "assistant", "content": None,
                                 "request_id": r["id"], "status": "failed",
                                 "error": r["error"]})
        conv["messages"] = messages
        return conv

    @app.patch("/api/conversations/{cid}")
    def rename_conversation(cid: str, body: ConversationPatch,
                            tok: dict = Depends(require_user)):
        conv = state.db.get_conversation(cid)
        if not conv or conv["token_id"] != tok["id"]:
            raise HTTPException(404, "Диалог не найден")
        state.db.rename_conversation(cid, body.title)
        return {"conversation_id": cid, "title": body.title}

    @app.delete("/api/conversations/{cid}")
    def delete_conversation(cid: str, tok: dict = Depends(require_user)):
        conv = state.db.get_conversation(cid)
        if not conv or conv["token_id"] != tok["id"]:
            raise HTTPException(404, "Диалог не найден")
        state.db.delete_conversation(cid)
        return {"deleted": cid}

    @app.get("/api/query/{rid}/position")
    def query_position(rid: str, tok: dict = Depends(require_user)):
        req = _get_owned(rid, tok)
        if req["status"] in ("done", "failed"):
            return {"request_id": rid, "status": req["status"],
                    "queue_position": None}
        if req["status"] == "suspended":
            return {"request_id": rid, "status": "suspended",
                    "queue_position": None,
                    "detail": ("Запрос приостановлен автоматической проверкой "
                               "на prompt-инъекцию; ожидает решения "
                               "администратора (подтвердить/опровергнуть).")}
        pos = req.get("position")  # пересчитывается при любом изменении очереди
        if pos is None and req["status"] != "processing":
            snap = state.db.queue_snapshot()
            idx = snap.index(rid) if rid in snap else -1
            # Вычисляем позицию как количество queued-элементов перед этим элементом + 1
            if idx >= 0:
                pos = 0
                for i in range(idx):
                    row = state.db.one("SELECT status FROM requests WHERE id=?", (snap[i],))
                    if row and row["status"] == "queued":
                        pos += 1
                pos += 1  # 1-based позиция
        return {"request_id": rid, "status": req["status"],
                "queue_position": pos}

    @app.get("/api/query/{rid}")
    def query_result(rid: str, tok: dict = Depends(require_user)):
        req = _get_owned(rid, tok)
        out = {
            "request_id": rid,
            "status": req["status"],
            "conversation_id": req.get("conversation_id"),
            "created_at": req["created_at"],
            "started_at": req.get("started_at"),
            "finished_at": req["finished_at"],
            "attempts": req["attempts"],
        }
        # диагностика времени: очередь / ответ LLM / всего (сек + 'Xм Yс')
        tm = state.db.timings(req)
        out.update(tm)
        if tm.get("llm_seconds") is not None:
            out["processing_seconds"] = tm["llm_seconds"]  # обратная совместимость
        if req["status"] == "suspended":
            import json as _json
            out["injection"] = {
                "score": req.get("injection_score", 0),
                "reasons": _json.loads(req.get("injection_reasons") or "[]"),
                "matches": _json.loads(req.get("injection_matches") or "[]"),
                "suspended_at": req.get("suspended_at"),
            }
            out["detail"] = req.get("error")
        if req["status"] == "done":
            resp = req["response"] or ""
            out["response"] = resp
            out["response_present"] = bool(resp.strip())
            out["response_length"] = len(resp)
            out["tokens"] = {"prompt": req["tokens_prompt"],
                             "completion": req["tokens_completion"],
                             "total": req["tokens_total"]}
            if req.get("messages"):
                try:
                    import json as _json
                    out["context_messages"] = len(_json.loads(req["messages"]))
                except Exception:
                    pass
        elif req["status"] == "failed":
            out["error"] = req["error"]
        else:
            # позиция берём из БД (пересчитывается при каждом изменении
            # очереди); страховка — если NULL, считаем по снимку
            pos = req.get("position")
            if pos is None:
                snap = state.db.queue_snapshot()
                pos = snap.index(rid) if rid in snap else None
            out["queue_position"] = pos
        return out

    def _get_owned(rid: str, tok: dict) -> dict:
        req = state.db.get_request(rid)
        if not req or req["token_id"] != tok["id"]:
            raise HTTPException(404, "Заявка не найдена")
        return req

    # -------------------------------------------------------------- admin
    @app.post("/api/admin/tokens", status_code=201)
    def create_token(body: TokenCreate, _: dict = Depends(require_admin)):
        token = generate_token()
        tid = new_id()
        state.db.add_token(tid, body.name, hash_token(token),
                          email=body.email, note=body.note)
        # сам токен возвращается ОДИН раз; в БД — только hash
        return {"token_id": tid, "name": body.name, "email": body.email,
                "note": body.note, "token": token}

    @app.get("/api/admin/tokens")
    def list_tokens(_: dict = Depends(require_admin)):
        rows = state.db.list_tokens()
        for r in rows:
            r.pop("token_hash", None)
            r["usage"] = state.db.usage_by_token(r["id"])
        return {"tokens": rows}

    @app.put("/api/admin/tokens/{tid}")
    def update_token(tid: str, body: dict, _: dict = Depends(require_admin)):
        """Обновить email и/или заметку токена."""
        if not state.db.update_token(tid,
                                     email=body.get("email"),
                                     note=body.get("note")):
            raise HTTPException(404, "Токен не найден")
        return {"updated": tid}

    @app.delete("/api/admin/tokens/{tid}")
    def revoke_token(tid: str, _: dict = Depends(require_admin)):
        if not state.db.revoke_token(tid):
            raise HTTPException(404, "Токен не найден")
        return {"revoked": tid}

    @app.get("/api/admin/tokens/{tid}")
    def get_token_detail(tid: str, _: dict = Depends(require_admin)):
        """Полная информация о токене (для карточки пользователя)."""
        row = state.db.get_token_detail(tid)
        if not row:
            raise HTTPException(404, "Токен не найден")
        return row

    def _save_settings(s: Settings) -> None:
        state.store.save(s)
        state.settings = s

    @app.get("/api/admin/settings")
    def get_settings(_: dict = Depends(require_admin)):
        s = state.settings.to_dict()
        for p in s["profiles"]:
            if p.get("api_key"):
                p["api_key"] = "***"  # ключ не отдаём наружу
        return s

    @app.put("/api/admin/settings")
    def put_settings(body: dict, _: dict = Depends(require_admin)):
        try:
            merged = Settings.from_dict({**state.settings.to_dict(), **body})
        except Exception as e:
            raise HTTPException(400, f"Некорректные настройки: {e}")
        if not merged.profiles:
            raise HTTPException(400, "Нужен хотя бы один профиль LM Studio")
        names = [p.name for p in merged.profiles]
        if merged.active_profile not in names:
            raise HTTPException(400, "active_profile отсутствует в profiles")
        _save_settings(merged)
        return {"saved": True, "active_profile": merged.active_profile}

    def _sync_active_flags(s: Settings) -> None:
        """Флаг active=True должен быть ровно у активного профиля."""
        for p in s.profiles:
            p.active = (p.name == s.active_profile)

    @app.post("/api/admin/profiles", status_code=201)
    def upsert_profile(body: ProfileIn, _: dict = Depends(require_admin)):
        s = state.settings
        data = body.model_dump()
        new_name = data["name"]
        prof = LMProfile(**data)
        found = False
        for i, p in enumerate(s.profiles):
            if p.name == new_name:
                # при редактировании НЕ сбрасываем сохранённый ключ,
                # если поле api_key пришло пустым (UI отдаёт только ***)
                if not prof.api_key and p.api_key:
                    prof.api_key = p.api_key
                prof.active = p.active
                s.profiles[i] = prof
                found = True
        if not found:
            s.profiles.append(prof)
        # переименование активного профиля — держим активным новый профиль
        if s.active_profile not in [p.name for p in s.profiles]:
            s.active_profile = new_name
        _sync_active_flags(s)
        _save_settings(s)
        return {"saved": new_name, "active_profile": s.active_profile}

    @app.post("/api/admin/profiles/{name}/activate")
    def activate_profile(name: str, _: dict = Depends(require_admin)):
        s = state.settings
        try:
            s.profile(name)
        except KeyError:
            raise HTTPException(404, f"Профиль '{name}' не найден")
        s.active_profile = name
        _sync_active_flags(s)
        _save_settings(s)
        return {"active_profile": name}

    @app.post("/api/admin/test-connection")
    def test_connection(_: dict = Depends(require_admin)):
        ok = LMStudioClient(state.settings.active()).health()
        return {"lm_studio_reachable": ok,
                "url": state.settings.active().base_url}

    @app.get("/api/admin/stats")
    def stats(_: dict = Depends(require_admin)):
        st = state.db.stats()
        st["current_request"] = (state.worker.current_request_id
                                 if state.worker else None)
        return st

    @app.get("/api/admin/requests")
    def admin_requests(status: Optional[str] = None,
                      token_id: Optional[str] = None,
                      date_from: Optional[str] = None,
                      date_to: Optional[str] = None,
                      limit: int = 100, offset: int = 0,
                      _: dict = Depends(require_admin)):
        limit = max(1, min(limit, 500))
        total, rows = state.db.list_requests(status, token_id, limit, offset,
                                             date_from, date_to)
        cur = (state.worker.current_request_id if state.worker else None)
        for r in rows:
            r.pop("response_len", None)
            if r["id"] == cur:
                r["in_worker"] = True
            tm = state.db.timings(r)
            r.update(tm)
        return {"total": total, "items": rows}

    @app.get("/api/admin/requests/{rid}")
    def admin_request_detail(rid: str, _: dict = Depends(require_admin)):
        req = state.db.get_request(rid) or state.db.get_archived(rid)
        if not req:
            raise HTTPException(404, "Запрос не найден")
        t = state.db.one("SELECT id, name FROM tokens WHERE id=?",
                         (req["token_id"],))
        req["token_name"] = t["name"] if t else None
        if req.get("messages"):
            try:
                import json as _json
                req["llm_messages"] = _json.loads(req["messages"])
            except Exception:
                req["llm_messages"] = None
        else:
            req["llm_messages"] = None
        # промпт целиком: приоритет у полной копии (для старых записей)
        if req.get("prompt_full"):
            req["prompt"] = req["prompt_full"]
        req.pop("prompt_full", None)
        req.pop("messages", None)
        # замеры времени: очередь / ответ LLM / всего
        req["timings"] = state.db.timings(req)
        import json as _json2
        try:
            req["injection_reasons"] = _json2.loads(
                req.get("injection_reasons") or "[]")
            req["injection_matches"] = _json2.loads(
                req.get("injection_matches") or "[]")
        except Exception:
            req["injection_reasons"] = []
            req["injection_matches"] = []
        return req

    # ------------------------------------------- prompt-injection decisions
    @app.post("/api/admin/requests/{rid}/release")
    def release_injection(rid: str, _: dict = Depends(require_admin)):
        """Админ опроверг инъекцию: заявка возвращается в конец очереди."""
        req = state.db.get_request(rid)
        if not req:
            raise HTTPException(404, "Запрос не найден (возможно, в архиве)")
        if req["status"] != "suspended":
            raise HTTPException(400, f"Заявка не приостановлена (статус: {req['status']})")
        state.db.release_suspended(rid)
        return {"released": rid, "status": "queued"}

    @app.post("/api/admin/requests/{rid}/confirm-injection")
    def confirm_injection(rid: str, body: dict | None = None,
                          _: dict = Depends(require_admin)):
        """Админ подтвердил prompt-инъекцию: заявка отклонена без LLM."""
        req = state.db.get_request(rid)
        if not req:
            raise HTTPException(404, "Запрос не найден (возможно, в архиве)")
        if req["status"] != "suspended":
            raise HTTPException(400, f"Заявка не приостановлена (статус: {req['status']})")
        note = (body or {}).get("note", "")
        state.db.confirm_injection(rid, note)
        return {"confirmed": rid, "status": "failed"}

    @app.post("/api/admin/queue/delete")
    def delete_from_queue(body: ArchiveIn, _: dict = Depends(require_admin)):
        """Удалить заявки из очереди (только queued/suspended статусы)."""
        deleted, count = state.db.delete_from_queue_batch(body.request_ids)
        return {"deleted": count, "ids": [d["id"] for d in deleted]}

    # ------------------------------------------------------------- archive
    @app.post("/api/admin/requests/{rid}/cancel")
    def cancel_request(rid: str, _: dict = Depends(require_admin)):
        """Отменить заявку в очереди (только queued/suspended статусы)."""
        req = state.db.get_request(rid)
        if not req:
            raise HTTPException(404, "Запрос не найден")
        if req["status"] not in ("queued", "suspended"):
            raise HTTPException(400, f"Заявка не может быть отменена (статус: {req['status']})")
        if state.db.cancel_request(rid):
            return {"cancelled": rid, "status": "cancelled"}
        raise HTTPException(400, "Не удалось отменить заявку")

    @app.post("/api/admin/archive")
    def archive_requests(body: ArchiveIn, _: dict = Depends(require_admin)):
        pending = [r for r in body.request_ids
                   if (state.db.get_request(r) or {}).get("status")
                   in ("queued", "processing")]
        if pending:
            raise HTTPException(400, "Нельзя архивировать заявки в очереди: "
                                     + ", ".join(p[:8] for p in pending))
        moved = state.db.archive_requests(body.request_ids)
        batch = moved[0]["archive_batch"] if moved else None
        return {"archived": len(moved), "archive_batch": batch,
                "ids": [m["id"] for m in moved]}

    @app.get("/api/admin/archive")
    def list_archive(token_id: Optional[str] = None,
                     date_from: Optional[str] = None,
                     date_to: Optional[str] = None,
                     limit: int = 100, offset: int = 0,
                     _: dict = Depends(require_admin)):
        limit = max(1, min(limit, 500))
        total, rows = state.db.list_archived(token_id, date_from, date_to,
                                             limit, offset)
        batches = state.db.list_archive_batches()
        return {"total": total, "items": rows, "batches": batches}

    @app.get("/api/admin/archive/batches/{batch_id}")
    def archive_batch(batch_id: str, _: dict = Depends(require_admin)):
        """Снимок партии архива (JSON) — хранится в БД, файлы не используются."""
        data = state.db.get_archive_batch(batch_id)
        if not data:
            raise HTTPException(404, "Партия архива не найдена")
        return JSONResponse(data["data"],
                            headers={"Content-Disposition":
                                     f'attachment; filename="{batch_id}.json"'})

    @app.post("/api/admin/archive/restore")
    def restore_archive(body: ArchiveIn, _: dict = Depends(require_admin)):
        restored = state.db.restore_requests(body.request_ids)
        return {"restored": len(restored), "ids": [r["id"] for r in restored]}

    @app.post("/api/admin/archive/delete")
    def delete_archive(body: ArchiveIn, _: dict = Depends(require_admin)):
        """Навсегда удалить заявки из архива (из БД; JSON-файлы остаются)."""
        deleted = state.db.delete_archived(body.request_ids)
        return {"deleted": len(deleted), "ids": [d["id"] for d in deleted]}

    @app.get("/api/stats/avg-queue-time")
    def avg_queue_time(_: dict = Depends(require_user)):
        """Среднее время ожидания в очереди по запросам за текущий день.

        Если за сегодня запросов не было — avg_queue_seconds = 0.
        """
        return state.db.avg_queue_time_today()

    # ------------------------------------------------------- user analytics
    @app.get("/api/admin/users")
    def admin_users(_: dict = Depends(require_admin)):
        """Свод по каждому пользователю (токену доступа): текущая история + архив."""
        out = []
        for tk in state.db.list_tokens():
            st = state.db.user_stats(tk["id"])
            usage = state.db.usage_by_token(tk["id"])
            out.append({
                "token_id": tk["id"], "name": tk.get("name", ""),
                "email": tk.get("email", ""),
                "note": tk.get("note", ""),
                "revoked": tk["revoked"], "created_at": tk["created_at"],
                "requests": st.get("requests", 0),
                "tokens_prompt": st.get("tokens_prompt", 0),
                "tokens_completion": st.get("tokens_completion", 0),
                "tokens_total": st.get("tokens_total", 0),
                "by_status": st.get("by_status", {}),
                "failed": st.get("by_status", {}).get("failed", 0),
                "first_seen": st.get("first_seen"),
                "last_seen": st.get("last_seen"),
                "conversations": st.get("conversations", 0),
                "active_requests": usage.get("n", 0),
            })
        return {"users": out}

    @app.get("/api/admin/users/{tid}")
    def admin_user_detail(tid: str, _: dict = Depends(require_admin)):
        tk = state.db.get_token_detail(tid)
        if not tk:
            raise HTTPException(404, "Пользователь (токен) не найден")
        # get_token_detail уже возвращает stats/by_day/archived_total
        return tk

    # ----------------------------------------------------------- интерфейс
    @app.get("/", include_in_schema=False)
    def admin_ui():
        return FileResponse(STATIC_DIR / "admin.html")

    @app.get("/chat", include_in_schema=False)
    def chat_ui():
        return FileResponse(STATIC_DIR / "chat.html")

    @app.exception_handler(Exception)
    async def unhandled(_: Request, exc: Exception):
        return JSONResponse({"detail": f"Внутренняя ошибка: {exc}"},
                            status_code=500)

    return app
