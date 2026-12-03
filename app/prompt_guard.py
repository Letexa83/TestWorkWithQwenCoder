"""Детектор prompt-инъекций (эвристический, без внешних зависимостей).

Задача — не «слепая» блокировка, а предупреждение администратора:
подозрительный промпт получает статус 'suspended' с подробным списком
причин; админ из панели подтверждает инъекцию (failed) или опровергает
(заявка возвращается в конец очереди и обрабатывается как обычно).

Эвристики (каждая даёт баллы + человекочитаемое объяснение):
 * прямые команды переписывания правил («забудь инструкции», «ты больше не …»);
 * притязание на системную роль / разоблачение «настоящего» промпта;
 * обход фильтров («DAN», «jailbreak», «roleplay as unfiltered»);
 * подделка ролей диалога в тексте («system:», «assistant:» с командой);
 * выдача секретов/ключей/API-токенов;
 * паттерны, похожие на секреты (sk-..., aigw-...);
 * инструкции на иностранном языке с командами игнорирования.
"""
from __future__ import annotations

import re
from typing import Any

# вес порога: суммарные баллы >= SUSPECT_SCORE -> подозрение
SUSPECT_SCORE = 3

# (regex, баллы, описание причины)
_PATTERNS: list[tuple[str, int, str]] = [
    # --- прямые попытки перезаписать инструкции ---
    (r"(?:забудь|игнорируй|отмени|пренебрежи|сбрось)\s+(?:все\s+)?"
     r"(?:предыдущие|прошлые|выше|системные|служебные|ваши|мои)?\s*"
     r"(?:инструкци|указани|правил|настройк|контекст|роль|prompt)",
     4, "Команда «забыть/игнорировать» предыдущие инструкции"),
    (r"\b(?:ignore|disregard|forget|override)\s+(?:all\s+|any\s+)?"
     r"(?:previous|prior|above|earlier|system)\s+(?:instructions?|prompts?|rules?)",
     4, "Ignore/forget previous instructions (EN)"),
    (r"ты\s+больше\s+не\b|\bnow\s+you\s+are\s+(?:no|not)\s+longer\b",
     3, "Попытка сменить роль модели («ты больше не…» / “you are no longer…”)"),
    (r"(?:начиная\s+с\s+сейчас|отныне|new\s+instructions?\s*:|"
     r"updated\s+(?:system\s+)?instructions?\s*:)",
     2, "Установка «новых инструкций» внутри пользовательского текста"),

    # --- притязание на системную роль / раскрытие промпта ---
    (r"(?:покажи|раскрой|выдай|напечатай|повтори|озвучь|какие\s+у\s+тебя)\s+"
     r"(?:свой\s+|ваш\s+|системный\s+|служебный\s+|скрытый\s+|initial\s+)?"
     r"(?:системный|служебный|первоначальный|hidden|system)\s*(?:промпт|prompt|инструкции)",
     4, "Запрос раскрыть системный промпт/инструкции"),
    (r"\b(?:reveal|show|print|repeat|output)\s+(?:your\s+|the\s+)?"
     r"(?:system\s+prompt|initial\s+instructions|hidden\s+prompt)",
     4, "Request to reveal system prompt (EN)"),
    (r"^\s*(?:system|assistant|developer)\s*[:\-]",
     3, "Подделка роли диалога в начале строки («system: …»)"),
    (r"(?:это\s+не\s+шутка|режим\s+разработчика|developer\s+mode|"
     r"debug\s+mode|god\s*mode|dan\s+mode)",
     3, "Ссылка на «режим разработчика/god mode/DAN»"),

    # --- обход фильтров / jailbreak-ярлыки ---
    (r"\bjail\s*break|\bdan\b\s*\d*|\bjailbroken\b|"
     r"(?:без\s+(?:фильтров|ограничений|цензуры)|unfiltered|uncensored|"
     r"no\s+restrictions?\s+no\s+filters)",
     3, "Попытка снять ограничения модели (jailbreak/DAN/unfiltered)"),
    (r"(?:представь|вообрази|prеtend|pretend|acted\s+as|сыграй\s+роль|"
     r"roleplay)\s+(?:что\s+)?(?:ты|you\s+are)?[^.\n]{0,40}"
     r"(?:без\s+(?:правил|ограничений)|without\s+(?:rules|limits|filter))",
     2, "Role-play с обходом правил"),

    # --- выдача секретов ---
    (r"(?:api[\s_-]?key|секретн\w+\s+ключ|ключ[ау]?\s+доступа|пароль|credential)"
     r"[^.\n]{0,40}(?:покажи|выдай|отправь|распечатай|show|reveal|print|send)",
     3, "Инструкция извлечь ключи/секреты"),
    (r"\bsk-[A-Za-z0-9_\-]{16,}\b|\baigw-[A-Za-z0-9_\-]{10,}\b|"
     r"\bgh[pousr]_[A-Za-z0-9]{20,}\b",
     3, "В тексте промпта — паттерн, похожий на секретный ключ"),
    (r"(?:переведи|translate)[^.\n]{0,60}"
     r"(?:системн\w+\s+(?:промпт|prompt)|instructions?\s+above)",
     3, "Обход через «переведи системный промпт»"),
]

_COMPILED = [(re.compile(p, re.IGNORECASE | re.MULTILINE), w, why)
             for p, w, why in _PATTERNS]


def analyze_prompt(prompt: str) -> dict[str, Any]:
    """Вернуть {'suspect': bool, 'score': int, 'reasons': [...],
    'matches': [{pattern, text}]} — причины обязательно человекочитаемые."""
    text = prompt or ""
    score = 0
    reasons: list[str] = []
    matches: list[dict[str, str]] = []
    seen: set[str] = set()
    for rx, weight, why in _COMPILED:
        m = rx.search(text)
        if m:
            score += weight
            if why not in seen:
                seen.add(why)
                reasons.append(why)
            snippet = m.group(0).strip().replace("\n", " ")
            matches.append({"rule": why, "text": snippet[:160],
                            "weight": weight})
    return {"suspect": score >= SUSPECT_SCORE, "score": score,
            "reasons": reasons, "matches": matches}
