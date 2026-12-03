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


async def ask(server: str, token: str, prompt: str, verbose: bool = True) -> str:
    # 1. отправить запрос, получить ИД
    q = await api(server, token, "POST", "/api/query", {"prompt": prompt})
    rid = q["request_id"]
    if verbose:
        print(f"  [>] ИД запроса: {rid} (позиция: {q['queue_position']})")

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
            return res["response"]
        elif st == "failed":
            raise RuntimeError(f"Обработка не удалась: {res.get('error')}")
        await asyncio.sleep(0.7)


def main() -> None:
    ap = argparse.ArgumentParser(description="Тестовый чат поверх AI Gateway API")
    ap.add_argument("--server", default="http://127.0.0.1:8000")
    ap.add_argument("--token", default="", help="API-токен (выдаётся в админ-панели)")
    args = ap.parse_args()

    token = args.token
    if not token:
        token = input("Введите API-токен сервиса: ").strip()

    print(f"Подключение к {args.server}. Введите 'exit' для выхода.\n")
    loop = asyncio.new_event_loop()

    async def one(prompt: str) -> str:
        return await ask(args.server, token, prompt)

    while True:
        try:
            prompt = input("Вы: ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not prompt or prompt.lower() in ("exit", "quit", "выход"):
            break
        try:
            answer = loop.run_until_complete(one(prompt))
            print(f"AI: {answer}\n")
        except RuntimeError as e:
            print(f"\nОшибка: {e}\n", file=sys.stderr)
    loop.close()


if __name__ == "__main__":
    main()
