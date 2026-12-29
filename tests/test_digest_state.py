#!/usr/bin/env python3
"""Логический тест watermark/лимита/кэша/очистки/поиска fetch_digest.py — без Telegram и без LLM.

Запускать: .venv/bin/python tests/test_digest_state.py   (код возврата 0 = всё ok)
"""
import asyncio
import contextlib
import importlib.util
import io
import os
import shutil
import sqlite3
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
TMP = Path(tempfile.mkdtemp(prefix="digest_test_"))
os.environ["TG_SESSION_FILE"] = str(TMP / "session")
os.environ["DIGEST_STATE_DB"] = str(TMP / "state.db")
os.environ["TG_CHANNELS_FILE"] = str(TMP / "channels.txt")
os.environ["DIGEST_ENV_FILE"] = str(TMP / ".env")        # герметично: без хостовых ключей
os.environ.pop("DEEPSEEK_API_KEY", None)
os.environ.pop("GROQ_API_KEY", None)
(TMP / "channels.txt").write_text("c1\nc2\nc4\n")

spec = importlib.util.spec_from_file_location("fd", str(HERE.parent / "fetch_digest.py"))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

NOW = datetime.now(timezone.utc)
MSGS = {"c1": [], "c2": [], "c4": [], "c5": [], "c6": []}


class Msg:
    def __init__(self, id, date, text, reactions=0):
        self.id = id
        self.date = date
        self.text = text
        self.media = None
        self.post = False
        self.sender = None
        self.reactions = (SimpleNamespace(results=[SimpleNamespace(count=reactions)])
                          if reactions else None)


class FakeClient:
    async def connect(self): pass
    async def is_user_authorized(self): return True
    async def disconnect(self): pass
    async def get_entity(self, channel):
        return SimpleNamespace(id=123, title=f"Channel {channel}", username=str(channel),
                               megagroup=False, broadcast=True)
    def iter_messages(self, entity, offset_date=None):
        items = sorted(MSGS[entity.username], key=lambda x: x.id, reverse=True)
        async def gen():
            for x in items:
                if offset_date and x.date > offset_date:
                    continue
                yield x
        return gen()


async def fake_connect(attempts=2, pause=45):
    return FakeClient()


m._connect_client = fake_connect
REAL_LLM_CHAT = m.llm_chat
m.llm_chat = lambda prompt, use_cache=True: "SUMMARY"

ok = 0
def check(cond, name):
    global ok
    if not cond:
        raise AssertionError(name)
    ok += 1
    print("  ok:", name)


async def main():
    for i in range(1, 6):
        MSGS["c1"].append(Msg(i, NOW - timedelta(hours=6 - i), f"пост номер {i}: содержательный текст",
                              reactions=(5 if i == 5 else 0)))

    # 0. dry-run на пустой базе: файл БД не создаётся
    secs = await m.build_digest(channels=["c1"], persist=False, cache=False)
    check(not m.STATE_DB.exists(), "dry-run: база не создаётся")

    # 1. первый прогон: окно 24 ч, watermark и история
    secs = await m.build_digest(channels=["c1"], persist=True)
    text = "\n\n".join(secs)
    check("*5 сообщений за 24 ч*" in text, "первый прогон: 5 сообщений за 24 ч")
    conn = m._db_connect()
    st = dict(conn.execute("select * from state where channel='c1'").fetchone())
    check(st["last_msg_id"] == 5 and st["last_run_at"], "watermark = 5, last_run_at записан")
    n = conn.execute("select count(*) from messages where channel='c1'").fetchone()[0]
    check(n == 5, "история: 5 сообщений в messages")

    # 2. второй прогон без новых: ничего не дублируется
    secs = await m.build_digest(channels=["c1"], persist=True)
    text = "\n\n".join(secs)
    check("*0 сообщений за" in text and "не было" in text, "повтор без новых: 0 сообщений")
    st = dict(conn.execute("select * from state where channel='c1'").fetchone())
    check(st["last_msg_id"] == 5, "watermark не сдвинулся на пустом прогоне")
    n = conn.execute("select count(*) from messages where channel='c1'").fetchone()[0]
    check(n == 5, "история не задублирована (UPSERT)")

    # 3. одно новое сообщение — берётся только оно
    MSGS["c1"].append(Msg(6, NOW, "новый пост после прошлого дайджеста"))
    secs = await m.build_digest(channels=["c1"], persist=True)
    text = "\n\n".join(secs)
    check("*1 сообщений за" in text, "инкремент: 1 новое")
    st = dict(conn.execute("select * from state where channel='c1'").fetchone())
    check(st["last_msg_id"] == 6, "watermark = 6")

    # 4. простой 6 дней: окно ограничено 30 ч + предупреждение + старое не пачкой
    conn.execute("update state set last_run_at=? where channel='c1'", (time.time() - 6 * 86400,))
    conn.commit()
    MSGS["c1"].append(Msg(7, NOW, "свежий пост после простоя"))
    secs = await m.build_digest(channels=["c1"], persist=True)
    text = "\n\n".join(secs)
    check("С прошлого успешного выпуска прошло" in text and "окно до 30 ч" in text and "--since" in text,
          "простой: предупреждение с датой и подсказкой --since")
    check("*1 сообщений за 30 ч*" in text, "простой: взяты только новые после watermark")
    check(len(secs) == 3, "простой: баннер + предупреждение + секция канала")

    # 5. лимит сообщений на канал: последние N и пометка
    for i in range(11, 15):
        MSGS["c2"].append(Msg(i, NOW - timedelta(minutes=15 - i), f"шумное сообщение {i}"))
    old_cap = m.MAX_MESSAGES
    m.MAX_MESSAGES = 2
    since = NOW - timedelta(hours=24)
    secs = await m.build_digest(channels=["c2"], since=since, persist=False)
    text = "\n\n".join(secs)
    m.MAX_MESSAGES = old_cap
    check("*2 сообщений*" in text or "*2 сообщений за 24 ч*" in text, "лимит: взяты 2")
    check("взяты последние 2 — лимит 2 на канал" in text, "лимит: пометка в мете")

    # 6. ручной запрос --since/--until: диапазон в баннере, watermark/история не тронуты
    before = dict(conn.execute("select * from state where channel='c1'").fetchone())
    nm_before = conn.execute("select count(*) from messages").fetchone()[0]
    secs = await m.build_digest(channels=["c1"], since=NOW - timedelta(hours=48), persist=True)
    text = "\n\n".join(secs)
    check("за " in text and "–" in secs[0], f"ручной запрос: диапазон в баннере ({secs[0]!r})")
    after = dict(conn.execute("select * from state where channel='c1'").fetchone())
    nm_after = conn.execute("select count(*) from messages").fetchone()[0]
    check(before == after, "ручной запрос не сдвигает watermark")
    check(nm_before == nm_after, "ручной запрос не пишет историю")

    # 7. кэш LLM: put/get и срок годности
    m._cache_put(conn, "prompt-x", "value-x")
    check(m._cache_get(conn, "prompt-x") == "value-x", "кэш: put/get")
    conn.execute("update llm_cache set created_at=? where value='value-x'", (time.time() - 40 * 86400,))
    conn.commit()
    check(m._cache_get(conn, "prompt-x") is None, "кэш: просроченное не отдаётся")

    # 8. retention и потолок размера
    old = time.time() - 40 * 86400
    conn.execute("insert into messages (channel,msg_id,date,author,text,link,reactions,fetched_at) "
                 "values ('c1',999,?, '', 'старое', NULL, 0, ?)", (old, old))
    conn.commit()
    m._db_cleanup(conn)
    check(conn.execute("select count(*) from messages where msg_id=999").fetchone()[0] == 0,
          "retention: старое сообщение удалено")
    big = "я" * 800
    conn.executemany("insert or replace into messages (channel,msg_id,date,author,text,link,reactions,fetched_at) "
                     "values ('c2',?,?, '', ?, NULL, 0, ?)",
                     [(1000 + i, time.time(), big, time.time() + i * 0.001) for i in range(1200)])
    conn.commit()
    old_mb = m.MAX_DB_MB
    m.MAX_DB_MB = 1.0  # 1 МБ — база точно больше
    size_before = m._db_size_bytes(conn)
    m._db_cleanup(conn)
    size_after = m._db_size_bytes(conn)
    m.MAX_DB_MB = old_mb
    left = conn.execute("select count(*), max(msg_id), min(msg_id) from messages "
                        "where channel='c2' and msg_id>=1000").fetchone()
    check(size_before > 1024 * 1024 and size_after <= 1024 * 1024,
          f"потолок размера: {size_before/1024:.0f} КБ → {size_after/1024:.0f} КБ")
    check(10 < left[0] < 1200 and left[1] == 2199 and left[2] > 1000,
          f"потолок размера: остались самые НОВЫЕ строки ({left[0]} шт.), не вся история стёрта")

    # 9. поиск по истории (FTS5)
    now = time.time()
    rows = [
        ("c3", 1, "Купил новые лыжи и ботинки для похода", "Иван", now - 3600, "https://t.me/c3/1", 2),
        ("c3", 2, "Обсуждаем смартфоны: какой выбрать", "Пётр", now - 7200, "https://t.me/c3/2", 0),
        ("c3", 3, "Лыжные трассы открылись, лыжня отличная", "Анна", now - 10 * 86400, None, 1),
        ("c3", 4, "поход в горы на выходные, ищем компанию", "Олег", now - 1800, None, 0),
    ]
    conn.executemany(
        "insert into messages (channel,msg_id,date,author,text,link,reactions,fetched_at) "
        "values (?,?,?,?,?,?,?,?)",
        [(r[0], r[1], r[4], r[3], r[2], r[5], r[6], now) for r in rows])
    conn.commit()
    res = m.search_history("лыж")
    check(len(res) == 2, "поиск: префикс «лыж» находит лыжи и лыжня (2)")
    res = m.search_history("лыжи поход")
    check({r["msg_id"] for r in res} == {1}, "поиск: несколько слов = AND")
    res = m.search_history("лыж", days=3)
    check({r["msg_id"] for r in res} == {1}, "поиск: --days отсекает старое по дате")
    res = m.search_history("лыж", channels=["c3"], limit=1)
    check(len(res) == 1 and res[0]["msg_id"] == 1, "поиск: фильтр канала и limit")
    txt = m.format_search_results("лыжи", m.search_history("лыжи"))
    check("🔎" in txt and "**" in txt and "https://t.me/c3/1" in txt, "поиск: формат вывода со сниппетом и ссылкой")
    check("ничего не найдено" in m.format_search_results("квантоваятопология", []), "поиск: пустой результат")

    # FTS синхронен при UPDATE (upsert) и DELETE (retention)
    conn.execute("update messages set text='Совсем другой текст про велосипед' "
                 "where channel='c3' and msg_id=2")
    conn.commit()
    check(m.search_history("смартфон") == [], "поиск: UPDATE текста убирает старую запись из FTS")
    conn.execute("delete from messages where channel='c3' and msg_id=4")
    conn.commit()
    check(m.search_history("компани") == [], "поиск: DELETE убирает запись из FTS")

    # CLI --search (без Telegram и LLM)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        await m.main(argv=["--search", "велосипед"])
    check("велосипед" in out.getvalue() and "@c3" in out.getvalue(), "CLI --search печатает результаты")

    # после read-only поиска переподключаемся writable для дальнейших проверок
    with m._db_mode(True):
        conn = m._db_connect()

    # 11. сбой саммаризации: watermark не двигается, следующий прогон повторяет
    for i in (1, 2):
        MSGS["c4"].append(Msg(i, NOW - timedelta(minutes=30 - i), f"сообщение c4 номер {i}"))
    real_llm = m.llm_chat

    def boom(prompt, **kw):
        raise RuntimeError("all backends failed")

    m.llm_chat = boom
    try:
        secs = await m.build_digest(channels=["c4"], persist=True)
    finally:
        m.llm_chat = real_llm
    check("Не удалось построить саммари" in "\n\n".join(secs), "сбой LLM: секция с ошибкой")
    row4 = conn.execute("select * from state where channel='c4'").fetchone()
    check(row4 is None, "сбой LLM: state не тронут (watermark НЕ сдвинут)")
    secs = await m.build_digest(channels=["c4"], persist=True)
    check("*2 сообщений" in "\n\n".join(secs), "повтор после сбоя: сообщения взяты снова")
    st4 = dict(conn.execute("select * from state where channel='c4'").fetchone())
    check(st4["last_msg_id"] == 2, "повтор после сбоя: watermark сдвинулся")

    # 12. dry-run на готовой базе: дайджест собирается, но в БД ничего не пишется
    snap_state = [tuple(r) for r in conn.execute("select * from state order by channel")]
    snap_msgs = conn.execute("select count(*) from messages").fetchone()[0]
    snap_cache = conn.execute("select count(*) from llm_cache").fetchone()[0]
    MSGS["c1"].append(Msg(8, NOW, "пост в dry-run не должен записаться"))
    secs = await m.build_digest(channels=["c1"], persist=False, cache=False)
    check("*1 сообщений" in "\n\n".join(secs), "dry-run: дайджест собран по watermark")
    check([tuple(r) for r in conn.execute("select * from state order by channel")] == snap_state
          and conn.execute("select count(*) from messages").fetchone()[0] == snap_msgs
          and conn.execute("select count(*) from llm_cache").fetchone()[0] == snap_cache,
          "dry-run: state/messages/кэш не изменились")

    # 13. llm_chat: повторный prompt берётся из кэша (бэкенд вызван один раз)
    calls = {"n": 0}

    def fake_ollama(prompt):
        calls["n"] += 1
        return f"ответ-{calls['n']}"

    real_ollama = m.ollama_chat
    m.ollama_chat = fake_ollama
    m.llm_chat = REAL_LLM_CHAT
    m._BACKEND_FAILURES.clear()
    try:
        with m._db_mode(True):
            a1 = m.llm_chat("prompt-для-кэша")
            a2 = m.llm_chat("prompt-для-кэша")
    finally:
        m.ollama_chat = real_ollama
        m.llm_chat = lambda prompt, use_cache=True: "SUMMARY"
    check(a1 == a2 and calls["n"] == 1, "llm_chat: повторный prompt из кэша (1 вызов)")

    # 14. окно режется потолком при простое > 30 ч (даже < 36 ч) — с предупреждением
    conn.execute("insert into state (channel,last_msg_id,last_run_at) values ('c6',0,?)",
                 (time.time() - 33 * 3600,))
    conn.commit()
    MSGS["c6"].append(Msg(1, NOW, "сообщение после 33-часового простоя"))
    secs = await m.build_digest(channels=["c6"], persist=True)
    text = "\n\n".join(secs)
    check("С прошлого успешного выпуска прошло" in text and "*1 сообщений за 30 ч*" in text,
          "потолок окна: простой 33 ч → окно 30 ч + предупреждение")

    # 15. last_run_at = момент снимка (until), а не конец прогона: сообщения,
    #     пришедшие во время работы LLM, попадают в следующий выпуск
    t1 = NOW - timedelta(minutes=30)
    MSGS["c5"].append(Msg(1, NOW - timedelta(hours=2), "старое сообщение c5"))
    secs = await m.build_digest(channels=["c5"], until=t1, persist=True)
    check("*1 сообщений за" in "\n\n".join(secs), "снимок c5: взято сообщение до until")
    st5 = dict(conn.execute("select * from state where channel='c5'").fetchone())
    check(abs(st5["last_run_at"] - t1.timestamp()) < 1,
          "снимок: last_run_at = until, а не время конца прогона")
    MSGS["c5"].append(Msg(2, NOW - timedelta(minutes=10), "сообщение пришло, пока шёл LLM"))
    secs = await m.build_digest(channels=["c5"], persist=True)
    check("*1 сообщений" in "\n\n".join(secs), "следующий прогон взял сообщение, пришедшее во время прогона")
    st5 = dict(conn.execute("select * from state where channel='c5'").fetchone())
    check(st5["last_msg_id"] == 2, "watermark c5 = 2 (новое сообщение учтено)")

    # 16. sanitize: ссылка из текста сообщения остаётся, выдуманная — вырезается
    link_msgs = [{"id": 1, "date": NOW, "author": "", "reactions": 0, "link": None,
                  "text": "Ссылка на https://t.me/foo/1 внутри поста"}]
    real_llm2 = m.llm_chat
    m.llm_chat = lambda prompt, use_cache=False: (
        "Оставил https://t.me/foo/1 и выдумал https://t.me/evil/9")
    try:
        out = m.summarize("t", link_msgs)
    finally:
        m.llm_chat = real_llm2
    check("https://t.me/foo/1" in out and "evil" not in out,
          "sanitize: ссылка из текста остаётся, выдуманная вырезается")

    # 10. миграция: старая база без FTS-таблицы → rebuild при первом writable-подключении
    old_db = TMP / "old.db"
    c_old = sqlite3.connect(old_db)
    c_old.execute("create table messages (channel text, msg_id integer, date real, author text, "
                  "text text, link text, reactions integer, fetched_at real, primary key(channel, msg_id))")
    c_old.execute("insert into messages values ('old',1,?,'','старое слово тайга здесь',null,0,?)",
                  (time.time(), time.time()))
    c_old.commit()
    c_old.close()
    m._DB_CONNS.clear()
    m.STATE_DB = old_db
    with m._db_mode(True):
        m._db_connect()
    res = m.search_history("тайг")
    check(len(res) == 1 and res[0]["channel"] == "old", "миграция: FTS доиндексирует существующую историю")

    # 11. CLI-парсеры
    d1 = m._parse_when("2026-12-25")
    check(d1.astimezone(m.MSK).strftime("%d.%m.%Y %H:%M") == "25.12.2026 00:00", "_parse_when: дата")
    d2 = m._parse_when("25.12.2026", end_of_day=True)
    check(d2.astimezone(m.MSK).strftime("%d.%m.%Y %H:%M") == "25.12.2026 23:59", "_parse_when: until = конец суток")
    check(m._parse_channels_arg("@a,-100123,b") == ["a", -100123, "b"], "_parse_channels_arg")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
    print(f"\nВСЕ ПРОВЕРКИ ПРОЙДЕНЫ ({ok})")
