#!/usr/bin/env python3
"""Самопроверка fetch_digest.py — без отправки в Telegram.

1) ключи из .env подхватываются даже в чистом окружении (как у cron);
2) llm_chat реально отвечает через DeepSeek (кэш отключён);
3) контракт main(): в stdout уходит ТОЛЬКО дайджест (разделы через пустую
   строку), логи идут в stderr — проверяется на заглушке build_digest;
4) build_digest() собирает секции на 1–2 каналах (Telethon + DeepSeek) в
   ручном окне последних 24 ч (watermark и БД не трогаются), сплит — для оценки.

Запускать: .venv/bin/python verify_digest.py [канал ...]
Без аргументов берёт первые два канала из channels.txt (лучше тихие, чтобы
проверка заняла меньше минуты).
"""
import asyncio
import contextlib
import importlib.util
import io
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("fd", str(HERE / "fetch_digest.py"))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

print("[1] DEEPSEEK_API_KEY:", "OK" if os.environ.get("DEEPSEEK_API_KEY") else "НЕ ЗАГРУЖЕН")
print("[1] GROQ_API_KEY:", "OK" if os.environ.get("GROQ_API_KEY") else "не задан")

print("[2] llm_chat ->", m.llm_chat(
    "Ответь строго по-русски одним коротким предложением: что такое e-ink?", use_cache=False)[:200])

# [3] контракт stdout/stderr на заглушке: ни логов, ни служебных строк в stdout
async def fake_build(**kwargs):
    m._log("тестовая строка лога")
    return ["📋 **Баннер**", "## Канал\n*1 сообщение за 24 ч*\n\n### Тема\nТекст."]

real_build = m.build_digest
m.build_digest = fake_build
out, err = io.StringIO(), io.StringIO()
try:
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        asyncio.run(m.main(argv=[]))
finally:
    m.build_digest = real_build
if out.getvalue() != "📋 **Баннер**\n\n## Канал\n*1 сообщение за 24 ч*\n\n### Тема\nТекст.\n":
    raise SystemExit(f"FAIL: stdout контракт нарушен: {out.getvalue()!r}")
if "тестовая строка лога" not in err.getvalue():
    raise SystemExit("FAIL: лог не ушёл в stderr")
print("[3] stdout/stderr контракт: OK")

# [4] end-to-end без записи в БД: 1–2 тихих канала, ручное окно 24 ч, watermark не трогаем
only = sys.argv[1:]
if not only:
    try:
        only = [str(c) for c in m.load_channels()[:2]]
    except Exception as e:
        print("[4] пропуск: не прочитать channels.txt:", e)
        sys.exit(0)
if not only:
    print("[4] пропуск: channels.txt пуст")
    sys.exit(0)

since = datetime.now(timezone.utc) - timedelta(hours=24)
sections = asyncio.run(m.build_digest(channels=list(only), since=since, persist=False, cache=False))
print("[4] секций:", len(sections))
for s in sections:
    print("    ", "FAIL" if ("Ошибка" in s or "Не удалось" in s) else "ok", len(s), s.splitlines()[0][:70])
parts = m.split_into_messages(sections)
print("[4] сообщений после сплита:", len(parts), "| max len:", max(len(p) for p in parts))
