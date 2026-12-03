"""Аутентификация: генерация токенов, хранение только hash (SHA-256).

Сам токен возвращается клиенту один раз при выдаче; в БД хранится только
его hash. Проверка права на запрос = поиск token_hash в таблице tokens.
"""
from __future__ import annotations

import hashlib
import hmac
import secrets

TOKEN_PREFIX = "aigw-"


def generate_token() -> str:
    """Криптостойкий случайный API-токен."""
    return TOKEN_PREFIX + secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def verify_token(candidate: str, stored_hash: str) -> bool:
    return hmac.compare_digest(hash_token(candidate), stored_hash)


def extract_bearer(authorization: str | None) -> str | None:
    """Достать токен из заголовка 'Authorization: Bearer <token>'."""
    if not authorization:
        return None
    parts = authorization.split(None, 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return None
