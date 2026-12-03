"""Конфигурация сервиса (app/config.json) и работа с настройками LM Studio.

Поддерживается несколько профилей подключения к LM Studio (url + api_key),
профиль выбирается по имени; текущий профиль сохраняется в config.json.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Optional

DEFAULT_DATA_DIR = Path("./data")


@dataclass
class LMProfile:
    """Профиль подключения к LM Studio (OpenAI-совместимый API)."""

    name: str
    base_url: str = "http://127.0.0.1:1234/v1"
    api_key: str = ""            # ключ доступа к LM Studio (если задан в LM Studio)
    model: str = ""              # имя модели по умолчанию (пусто — модель на сервере)
    temperature: float = 0.7
    max_tokens: int = 8192       # лимит длины ОТВЕТА модели (0 = не ограничивать;
                                 # малое значение обрезает ответы — «обрезанный текст»)
    timeout: float = 300.0       # таймаут ожидания ответа LLM, сек
    active: bool = False


@dataclass
class Settings:
    host: str = "0.0.0.0"
    port: int = 8000
    db_path: str = ""                      # пусто -> <data_dir>/service.db
    admin_token: str = ""                  # токен для админ-API (выдача токенов/настройки)
    max_attempts: int = 3                  # попыток отправки запроса в LM Studio
    poll_interval: float = 0.5             # периодичность цикла очереди, сек
    injection_check: bool = True           # детекция prompt-инъекций при приёме
                                           # запроса (подозрительные -> suspended)
    context_max_messages: int = 200        # пар истории диалога, передаваемых в LLM
                                           # (контекст собирается целиком; ограничение
                                           # — страховка от переполнения окна модели)
    profiles: list[LMProfile] = field(default_factory=list)
    active_profile: str = "default"

    # ---------------- helpers ----------------
    def profile(self, name: Optional[str] = None) -> LMProfile:
        name = name or self.active_profile
        for p in self.profiles:
            if p.name == name:
                return p
        raise KeyError(f"Профиль '{name}' не найден")

    def active(self) -> LMProfile:
        return self.profile(self.active_profile)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Settings":
        profiles = [LMProfile(**p) for p in d.get("profiles", [])]
        d = dict(d)
        d.pop("profiles", None)
        known = {f for f in cls.__dataclass_fields__}
        d = {k: v for k, v in d.items() if k in known}
        return cls(profiles=profiles, **d)


class ConfigStore:
    """Атомарное чтение/запись config.json, потокобезопасно."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.Lock()

    def load(self) -> Settings:
        with self._lock:
            if not self.path.exists():
                s = self._bootstrap()
                self._save_unlocked(s)
                return s
            with open(self.path, "r", encoding="utf-8") as f:
                return Settings.from_dict(json.load(f))

    def save(self, s: Settings) -> None:
        with self._lock:
            self._save_unlocked(s)

    def _save_unlocked(self, s: Settings) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(self.path.parent), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(s.to_dict(), f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def _bootstrap(self) -> Settings:
        """Первый запуск: создать конфиг; admin token — из env (или случайный)."""
        import secrets
        admin = os.environ.get("AIGW_ADMIN_TOKEN", "").strip()
        if not admin:
            admin = "aigw-admin-" + secrets.token_urlsafe(18)
        s = Settings(admin_token=admin,
                     profiles=[LMProfile(name="default", active=True)])
        return s

    def reload(self) -> Settings:
        """Перечитать config.json с диска (если файла нет — создать заново)."""
        with self._lock:
            if not self.path.exists():
                s = self._bootstrap()
                self._save_unlocked(s)
                return s
            with open(self.path, "r", encoding="utf-8") as f:
                return Settings.from_dict(json.load(f))
