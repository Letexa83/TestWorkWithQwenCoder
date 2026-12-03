"""Интеграционный тест: фейковый LM Studio + сервис (ASGI) + чат-клиент.

Запуск:  python tests/test_service.py   (или python -m pytest tests/ -v)
"""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx

from app.lm_client import LMStudioClient
from app.main import create_app
from app.worker import QueueWorker
import chat_client

FAIL_FIRST = {"n": 0}


class FakeLM(BaseHTTPRequestHandler):
    """Мини-клон LM Studio: /v1/models и /v1/chat/completions.

    Первый запрос падает (проверка повторных попыток), дальше отвечает эхом.
    Проверяет заголовок Authorization (ключ доступа к LM Studio).
    """

    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/v1/models":
            self._send(200, {"object": "list", "data": [{"id": "test-model"}]})
        else:
            self._send(404, {"error": "nf"})

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            return self._send(404, {"error": "nf"})
        if self.headers.get("Authorization") != "Bearer lm-secret":
            return self._send(401, {"error": "bad key"})
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        FAIL_FIRST["n"] += 1
        if FAIL_FIRST["n"] == 1:  # имитация сбоя на первом запросе
            return self._send(500, {"error": "model overloaded"})
        prompt = data["messages"][-1]["content"]
        self._send(200, {
            "choices": [{"message": {"role": "assistant",
                                     "content": f"Эхо: {prompt}"}}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 7},
            "model": "test-model",
        })


def run(coro):
    return asyncio.run(coro)


class GatewayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lm = HTTPServer(("127.0.0.1", 0), FakeLM)
        threading.Thread(target=cls.lm.serve_forever, daemon=True).start()
        cls.lm_url = f"http://127.0.0.1:{cls.lm.server_address[1]}/v1"

        cls.tmp = tempfile.TemporaryDirectory()
        data_dir = Path(cls.tmp.name)
        app = create_app(data_dir=data_dir, config_path=data_dir / "config.json",
                         start_worker=False,
                         client_factory=lambda s: LMStudioClient(s.active()))
        cls.state = app.state.s
        st = cls.state.settings
        st.active().base_url = cls.lm_url
        st.active().api_key = "lm-secret"
        st.admin_token = "admin-test"
        cls.state.store.save(st)

        cls.worker = QueueWorker(cls.state.db, lambda: cls.state.settings,
                                 client_factory=lambda s: LMStudioClient(s.active()))
        cls.worker.start()

        transport = httpx.ASGITransport(app=app)

        async def _mk():
            cls.client = httpx.AsyncClient(transport=transport,
                                           base_url="http://gateway")
        run(_mk())
        time.sleep(0.3)

    @classmethod
    def tearDownClass(cls):
        cls.worker.stop()
        run(cls.client.aclose())
        cls.lm.shutdown()
        cls.tmp.cleanup()

    # ------------------------------------------------------------- helpers
    def req(self, method, path, **kw):
        async def _r():
            r = await self.client.request(method, path, **kw)
            try:
                return r.status_code, r.json()
            except Exception:
                return r.status_code, {"text": r.text}
        return run(_r())

    # ---------------------------------------------------------------- tests
    def test_01_health(self):
        code, body = self.req("GET", "/api/health")
        self.assertEqual(code, 200)
        self.assertEqual(body["status"], "ok")

    def test_02_admin_requires_token(self):
        code, _ = self.req("POST", "/api/admin/tokens", json={"name": "x"})
        self.assertIn(code, (401, 403, 503))

    def test_03_query_requires_valid_token(self):
        code, _ = self.req("POST", "/api/query", json={"prompt": "привет"})
        self.assertEqual(code, 401)
        code, _ = self.req("POST", "/api/query", json={"prompt": "привет"},
                           headers={"Authorization": "Bearer aigw-wrong"})
        self.assertEqual(code, 403)

    def test_04_full_flow(self):
        A = {"Authorization": "Bearer admin-test"}
        # 1. выдача токена через админ-API
        code, body = self.req("POST", "/api/admin/tokens",
                              json={"name": "Тест"}, headers=A)
        self.assertEqual(code, 201, body)
        token, tid = body["token"], body["token_id"]
        # в БД хранится только hash, не сам токен
        row = self.state.db.one("SELECT token_hash FROM tokens WHERE id=?", (tid,))
        self.assertTrue(row["token_hash"])
        self.assertNotEqual(row["token_hash"], token)
        self.assertNotIn(token, row["token_hash"])

        U = {"Authorization": f"Bearer {token}"}
        # 2. три запроса -> ИД + позиция в очереди
        ids = []
        for i in range(3):
            code, body = self.req("POST", "/api/query",
                                  json={"prompt": f"вопрос {i}"}, headers=U)
            self.assertEqual(code, 202, body)
            ids.append(body["request_id"])
        code, body = self.req("GET", f"/api/query/{ids[-1]}/position", headers=U)
        self.assertEqual(code, 200)
        self.assertIsNotNone(body["queue_position"], "нет номера в очереди")

        # 3. ждём обработки (первый запрос упадёт 1 раз -> возврат в конец очереди)
        done = {}
        deadline = time.time() + 30
        while time.time() < deadline and len(done) < 3:
            for rid in ids:
                if rid in done:
                    continue
                _, res = self.req("GET", f"/api/query/{rid}", headers=U)
                if res["status"] in ("done", "failed"):
                    done[rid] = res
            time.sleep(0.3)
        self.assertEqual(len(done), 3, "заявки не обработались за 30с")
        for res in done.values():
            self.assertEqual(res["status"], "done", res)
            self.assertTrue(res["response"].startswith("Эхо: "))
            self.assertEqual(res["tokens"]["prompt"], 11)
            self.assertEqual(res["tokens"]["completion"], 7)
            self.assertEqual(res["tokens"]["total"], 18)

        first = done[ids[0]]
        self.assertGreaterEqual(first["attempts"], 1)

        # 4. статистика токенов и отзыв токена
        _, s = self.req("GET", "/api/admin/stats", headers=A)
        self.assertGreaterEqual(s["done"], 3)
        self.assertGreaterEqual(s["tokens_total"], 3 * 18)
        code, _ = self.req("DELETE", f"/api/admin/tokens/{tid}", headers=A)
        self.assertEqual(code, 200)
        code, _ = self.req("GET", f"/api/query/{ids[0]}", headers=U)
        self.assertEqual(code, 403, "отозванный токен всё ещё имеет права")

    def test_05_settings_persistence(self):
        A = {"Authorization": "Bearer admin-test"}
        prof = {"name": "second", "base_url": "http://10.0.0.9:1234/v1",
                "api_key": "key-2", "model": "llama-3"}
        code, _ = self.req("POST", "/api/admin/profiles", json=prof, headers=A)
        self.assertEqual(code, 201)
        code, _ = self.req("POST", "/api/admin/profiles/second/activate",
                           headers=A)
        self.assertEqual(code, 200)
        # сохранено в config.json
        raw = json.loads((Path(self.tmp.name) / "config.json").read_text("utf-8"))
        self.assertEqual(raw["active_profile"], "second")
        names = [p["name"] for p in raw["profiles"]]
        self.assertIn("second", names)
        # наружу api_key маскируется
        _, body = self.req("GET", "/api/admin/settings", headers=A)
        p2 = [p for p in body["profiles"] if p["name"] == "second"][0]
        self.assertEqual(p2["api_key"], "***")
        # вернуть активный профиль
        self.req("POST", "/api/admin/profiles/default/activate", headers=A)

    def test_06_chat_client_scenario(self):
        """Сквозной сценарий тестового приложения-чат."""
        A = {"Authorization": "Bearer admin-test"}
        _, body = self.req("POST", "/api/admin/tokens", json={"name": "Chat"},
                           headers=A)
        token = body["token"]

        # подменяем сетевой слой chat_client на ASGI-транспорт сервиса
        real_api = chat_client.api

        async def fake_api(server, token, method, path, json_body=None):
            r = await self.client.request(method, path,
                                          headers={"Authorization":
                                                   f"Bearer {token}"},
                                          json=json_body)
            if r.status_code >= 400:
                raise RuntimeError(f"{method} {path} -> HTTP {r.status_code}")
            return r.json()

        chat_client.api = fake_api  # type: ignore
        try:
            answer = run(chat_client.ask("http://gateway-test", token,
                                         "сколько будет 2+2?", verbose=False))
        finally:
            chat_client.api = real_api  # type: ignore
        self.assertEqual(answer, "Эхо: сколько будет 2+2?")


if __name__ == "__main__":
    unittest.main(verbosity=2)
