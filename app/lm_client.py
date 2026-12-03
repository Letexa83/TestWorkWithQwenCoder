"""Клиент LM Studio (OpenAI-совместимый /chat/completions)."""
from __future__ import annotations

from typing import Any, Optional

import httpx

from .config import LMProfile


class LMStudioError(RuntimeError):
    """Ошибка обращения к LM Studio (сеть/таймаут/HTTP/некорректный ответ)."""


class LMStudioClient:
    def __init__(self, profile: LMProfile):
        self.profile = profile

    def _headers(self) -> dict[str, str]:
        h = {"Content-Type": "application/json"}
        if self.profile.api_key:
            h["Authorization"] = f"Bearer {self.profile.api_key}"
        return h

    def chat(self, prompt: str, model: Optional[str] = None,
             system: Optional[str] = None,
             messages: Optional[list[dict[str, str]]] = None) -> dict[str, Any]:
        """Отправить запрос, вернуть dict(text, tokens_prompt, tokens_completion, model).

        messages — готовый список сообщений диалога [{\"role\",\"content\"}, ...],
        ВКЛЮЧАЯ последнее сообщение пользователя. Если передан — промпт
        повторно не добавляется (иначе в LLM уходило бы двойное сообщение).
        Бросает LMStudioError при любой ошибке — worker поставит заявку
        обратно в очередь.
        """
        p = self.profile
        msgs: list[dict[str, str]] = []
        if system:
            msgs.append({"role": "system", "content": system})
        if messages:
            msgs.extend(messages)
        else:
            msgs.append({"role": "user", "content": prompt})
        payload = {
            "model": model or p.model or "local-model",
            "messages": msgs,
            "temperature": p.temperature,
            "max_tokens": p.max_tokens,
            "stream": False,
        }
        url = p.base_url.rstrip("/") + "/chat/completions"
        try:
            with httpx.Client(timeout=p.timeout) as client:
                r = client.post(url, json=payload, headers=self._headers())
        except httpx.HTTPError as e:
            raise LMStudioError(f"Ошибка соединения с LM Studio: {e}") from e

        if r.status_code != 200:
            raise LMStudioError(
                f"LM Studio вернул HTTP {r.status_code}: {r.text[:500]}")

        try:
            data = r.json()
            ch0 = (data.get("choices") or [{}])[0]
            msg = ch0.get("message") or {}
            # ВАЖНО: reasoning-модели (DeepSeek-R1, Qwen3-thinking и т.п.)
            # кладут текст в reasoning_content, а content оставляют пустым;
            # LM Studio при переполнении контекста может вернуть choices=[]
            text = (msg.get("content") or "").strip()
            if not text:
                text = (msg.get("reasoning_content")
                        or msg.get("reasoning")
                        or msg.get("thinking") or "").strip()
            sr = ch0.get("stop_reason") or ch0.get("finish_reason")
            if not data.get("choices"):
                raise LMStudioError(
                    "LM Studio вернул пустой choices — модель не сгенерировала "
                    "ответ (проверьте n_ctx/контекст в настройках сервера)")
            if not text and sr in ("length", "max_tokens"):
                raise LMStudioError(
                    "Модель исчерпала лимит токенов без текста ответа "
                    "(stop_reason=length); увеличьте max_tokens/n_ctx")
        except LMStudioError:
            raise
        except Exception as e:
            raise LMStudioError(f"Некорректный ответ LM Studio: {e}") from e

        usage = data.get("usage") or {}
        tp = int(usage.get("prompt_tokens") or 0)
        tc = int(usage.get("completion_tokens") or 0)
        if not tp:  # LM Studio не всегда отдаёт usage — оценка по длине
            full_prompt_len = sum(len(m.get("content") or "") for m in msgs) \
                if messages else len(prompt)
            tp = max(1, full_prompt_len // 4)
        if not tc:
            tc = max(1, len(text) // 4)
        out = {
            "text": text,
            "tokens_prompt": tp,
            "tokens_completion": tc,
            "model": data.get("model") or payload["model"],
        }
        # диагностика обрезки ответа модели (stop_reason из LM Studio)
        if sr == "max_tokens" or sr == "length" or \
                (tc and p.max_tokens and tc >= p.max_tokens):
            out["truncated"] = True
            out["stop_reason"] = sr or "max_tokens"
        return out

    def health(self) -> bool:
        """Проверка доступности LM Studio (GET /models)."""
        url = self.profile.base_url.rstrip("/") + "/models"
        try:
            with httpx.Client(timeout=10) as client:
                return client.get(url, headers=self._headers()).status_code == 200
        except httpx.HTTPError:
            return False

    def list_models(self) -> tuple[bool, list[dict[str, Any]]]:
        """Получить список доступных моделей из LM Studio.
        
        Возвращает (успех, список_моделей).
        При ошибке соединения возвращает (False, []).
        """
        url = self.profile.base_url.rstrip("/") + "/models"
        try:
            with httpx.Client(timeout=10) as client:
                r = client.get(url, headers=self._headers())
                if r.status_code != 200:
                    return False, []
                data = r.json()
                models = []
                for m in data.get("data", []):
                    models.append({
                        "id": m.get("id", ""),
                        "object": m.get("object", "model"),
                        "owned_by": m.get("owned_by", ""),
                    })
                return True, models
        except httpx.HTTPError:
            return False, []
