"""Worker: последовательно, по одному, отправляет заявки из очереди в LM Studio.

Логика:
 * берёт первую queued-заявку, помечает processing;
 * обновляет номера в очереди для остальных queued;
 * при ошибке — возврат в конец очереди (max_attempts попыток), иначе failed;
 * при успехе — сохраняет ответ и количество токенов (prompt/completion).
"""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Callable, Optional

from .config import Settings
from .db import DB
from .lm_client import LMStudioClient, LMStudioError
from .prompt_guard import analyze_prompt

PAUSE_FILE_ENV = "AIGW_PAUSE_FILE"   # путь к файлу-флагу паузы (для нескольких процессов)


def default_pause_file(data_dir: str) -> str:
    return os.path.join(str(data_dir), "gateway.paused")


class QueueWorker(threading.Thread):
    def __init__(self, db: DB,
                 settings_getter: Callable[[], Settings],
                 client_factory: Optional[Callable[[Settings], LMStudioClient]] = None,
                 pause_file: Optional[str] = None):
        super().__init__(daemon=True, name="queue-worker")
        self.db = db
        self.settings_getter = settings_getter
        self.client_factory = client_factory or (lambda s: LMStudioClient(s.active()))
        self._stop = threading.Event()
        self.current_request_id: Optional[str] = None
        # файл-флаг паузы: переживает рестарт сервиса; при AIGW_PAUSE_FILE=""
        # используется только флаг процесса (однопроцессный запуск)
        self.pause_file = pause_file if pause_file is not None \
            else os.environ.get(PAUSE_FILE_ENV, "")

    def stop(self) -> None:
        self._stop.set()

    # ------------------------------------------------------------- пауза
    def _paused_by_file(self) -> bool:
        return bool(self.pause_file) and os.path.exists(self.pause_file)

    def set_paused(self, paused: bool) -> None:
        self.db.set_paused(paused)
        if self.pause_file:
            try:
                if paused:
                    with open(self.pause_file, "w", encoding="utf-8") as f:
                        f.write(time.strftime("%Y-%m-%dT%H:%M:%S"))
                elif os.path.exists(self.pause_file):
                    os.remove(self.pause_file)
            except OSError:
                pass  # файловый флаг вторичен, основной — БД

    def is_paused(self) -> bool:
        # источник истины — БД; файл-флаг учитывается, если он есть
        return self.db.is_paused() or self._paused_by_file()

    def resume_drain(self) -> None:
        """После снятия с паузы мгновенно подхватить очередь (без ожидания poll)."""
        self._stop.set()      # прерываем ожидание цикла
        self._stop.clear()

    # ------------------------------------------------------------------
    def run(self) -> None:
        while not self._stop.is_set():
            try:
                processed = self.step_once()
            except Exception:
                processed = False
            if not processed:
                self._stop.wait(self.settings_getter().poll_interval)

    def step_once(self) -> bool:
        """Один шаг обработки. True — если что-то реально обработано."""
        settings = self.settings_getter()
        # Пауза шлюза: приём заявок продолжается, отправка в LLM стоит.
        # Активные (processing) заявки НЕ возвращаются в очередь — они
        # сохраняют статус 'processing' и продолжают обработку normally.
        # Пауза только предотвращает захват НОВЫХ заявок из очереди до LLM.
        if self.is_paused():
            return False
        # next_queued атомарно помечает заявку processing и не отдаёт
        # следующую, пока есть незавершённая — строго по одному запросу.
        req = self.db.next_queued()
        if req is None:
            self._update_positions()
            return False

        rid = req["id"]
        self.current_request_id = rid
        self._update_positions()

        attempts = int(req["attempts"]) + 1
        try:
            # повторная проверка при отправке (только если не пауза —
            # во время паузы заявки не должны уходить в LLM)
            if self.is_paused():
                raise LMStudioError("Шлюз на паузе: отправка в LLM остановлена")
            # повторная проверка при отправке (после requeue заявка уже
            # прошла первичную проверку на входе; здесь — страховка от
            # ручного возврата в queued)
            if (settings.injection_check and attempts > 1
                    and not req.get("injection_score")):
                # заявки, уже проверенные и отпущенные админом
                # (injection_score>0), повторно не приостанавливаем
                recheck = analyze_prompt(req["prompt"])
                if recheck["suspect"]:
                    self.db.suspend_request(
                        rid,
                        "Подозрение на prompt-инъекцию (проверка перед "
                        "повторной отправкой). Требуется решение администратора.",
                        recheck["score"], recheck["reasons"],
                        recheck["matches"])
                    self._update_positions()
                    return True

            client = self.client_factory(settings)
            history: Optional[list[dict]] = None
            if req.get("conversation_id"):
                history = self.db.history_messages(
                    req["conversation_id"], settings.context_max_messages)
                history = history + [{"role": "user", "content": req["prompt"]}]
                self.db.set_messages(req["id"], json.dumps(
                    history, ensure_ascii=False))
            # замеры: момент реальной отправки в LLM и получения ответа
            self.db.mark_llm_start(req["id"])
            try:
                result = client.chat(req["prompt"], model=req.get("model"),
                                     messages=history or None)
            finally:
                self.db.mark_llm_end(req["id"])
            text = (result.get("text") or "").strip()
            if not text:
                # пустой ответ LLM — это не результат: заявка вернётся
                # в конец очереди и будет повторена (как ошибка)
                raise LMStudioError("LM Studio вернул пустой ответ")
            self.db.mark_done(req["id"], result["text"],
                              result["tokens_prompt"], result["tokens_completion"],
                              attempts=attempts)
            if result.get("truncated"):
                # ответ обрезан лимитом max_tokens — фиксируем для диагностики
                prof = settings.active()
                note = f"max_tokens={getattr(prof, 'max_tokens', '?')}"
                self.db.execute(
                    "UPDATE requests SET error=? WHERE id=?",
                    (f"Ответ обрезан лимитом модели ({note}, "
                     f"stop_reason={result.get('stop_reason')}). "
                     "Увеличьте max_tokens в профиле LM Studio.",
                     req["id"]))
            if req.get("conversation_id"):
                self.db.touch_conversation(req["conversation_id"])
        except LMStudioError as e:
            if attempts >= settings.max_attempts:
                self.db.mark_failed(rid, attempts, str(e))
            else:
                self.db.requeue(rid, attempts, str(e))
        except Exception as e:  # страховка от непредвиденного
            if attempts >= settings.max_attempts:
                self.db.mark_failed(rid, attempts, f"Внутренняя ошибка: {e}")
            else:
                self.db.requeue(rid, attempts, f"Внутренняя ошибка: {e}")
        finally:
            self.current_request_id = None
        return True

    def _update_positions(self) -> None:
        """Актуализировать номера очереди (processing=0, queued=1..N)."""
        self.db.refresh_positions()
