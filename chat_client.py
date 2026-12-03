"""Тестовое консольное приложение-чат, работающее через API сервиса.

Сценарий: написали промт -> отправили (POST /api/query) -> получили ИД ->
опрашиваем очередь (номер позиции) -> получаем ответ -> печатаем.

Запуск:  python chat_client.py --server http://192.168.1.50:8000 --token aigw-...
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from typing import Any, Optional

import httpx


async def api(server: str, token: str, method: str, path: str,
              json_body: Optional[dict] = None) -> dict[str, Any]:
    async with httpx.AsyncClient() as c:
        r = await c.request(method, server.rstrip("/") + path,
                            headers={"Authorization": f"Bearer {token}"},
                            json=json_body, timeout=30)
    if r.status_code >= 400:
        try:
            detail = r.json().get("detail", r.text)
        except Exception:
            detail = r.text
        raise RuntimeError(f"{method} {path} -> HTTP {r.status_code}: {detail}")
    return r.json()


async def ask(server: str, token: str, prompt: str, verbose: bool = True,
              conversation_id: Optional[str] = None) -> tuple[str, Optional[str]]:
    """Отправить запрос и дождаться ответа.

    Возвращает (ответ, conversation_id). Если conversation_id передан —
    сервис добавит в запрос весь контекст диалога (как в настоящем чате).
    """
    # 1. отправить запрос, получить ИД
    body = {"prompt": prompt}
    if conversation_id:
        body["conversation_id"] = conversation_id
    q = await api(server, token, "POST", "/api/query", body)
    rid = q["request_id"]
    cid = q.get("conversation_id") or conversation_id
    if verbose:
        print(f"  [>] ИД запроса: {rid} (позиция: {q['queue_position']}"
              + (f", диалог: {cid[:8]}..." if cid else "") + ")")

    # 2. следить за очередью до готовности ответа
    while True:
        res = await api(server, token, "GET", f"/api/query/{rid}")
        st = res["status"]
        if st == "queued":
            if verbose:
                print(f"  [..] в очереди, позиция: {res.get('queue_position')}",
                      end="\r", flush=True)
        elif st == "processing":
            if verbose:
                print("  [**] обрабатывается моделью LM Studio...          ",
                      end="\r", flush=True)
        elif st == "done":
            if verbose:
                print(" " * 70, end="\r")
                t = res["tokens"]
                print(f"  [<] готово. токены: prompt={t['prompt']} "
                      f"completion={t['completion']} total={t['total']}")
            return res["response"], cid
        elif st == "failed":
            raise RuntimeError(f"Обработка не удалась: {res.get('error')}")
        await asyncio.sleep(0.7)


def main() -> None:
    ap = argparse.ArgumentParser(description="Тестовый чат поверх AI Gateway API")
    ap.add_argument("--server", default="http://127.0.0.1:8000")
    ap.add_argument("--token", default="", help="API-токен (выдаётся в админ-панели)")
    ap.add_argument("--no-context", action="store_true",
                    help="не сохранять контекст диалога (одиночные запросы)")
    args = ap.parse_args()

    token = args.token
    if not token:
        token = input("Введите API-токен сервиса: ").strip()

    conversation_id: Optional[str] = None
    if not args.no_context:
        try:
            conv = asyncio.run(api(args.server, token, "POST",
                                   "/api/conversations", {"title": "Консольный чат"}))
            conversation_id = conv["conversation_id"]
        except Exception as e:
            print(f"Не удалось создать диалог ({e}), работа без контекста.")

    ctx = "контекст диалога включён" if conversation_id else "без контекста"
    print(f"Подключение к {args.server} ({ctx}). "
          f"Команды: /new — новый диалог, /reset — очистить контекст, "
          f"exit — выход.\n")
    loop = asyncio.new_event_loop()

    async def one(prompt: str) -> tuple[str, Optional[str]]:
        return await ask(args.server, token, prompt,
                         conversation_id=conversation_id)

    while True:
        try:
            prompt = input("Вы: ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not prompt or prompt.lower() in ("exit", "quit", "выход"):
            break
        if prompt in ("/new", "/reset"):
            try:
                conv = loop.run_until_complete(api(
                    args.server, token, "POST", "/api/conversations",
                    {"title": "Консольный чат"}))
                conversation_id = conv["conversation_id"]
                print("[диалог очищен, контекст заново]\n")
            except Exception as e:
                print(f"Ошибка: {e}\n", file=sys.stderr)
            continue
        try:
            answer, cid = loop.run_until_complete(one(prompt))
            if cid:
                conversation_id = cid
            print(f"AI: {answer}\n")
        except RuntimeError as e:
            print(f"\nОшибка: {e}\n", file=sys.stderr)
    loop.close()


if __name__ == "__main__":
    main()
