"""
Сверка пломб по фото в группе «F2B СКЛАД» (доработка №56, 11.12.2026).

Вечером и утром склад публикует в группе фото пломб. Бот распознаёт номер(а)
на каждом фото и складывает в таблицу seal_photos. Сверка: номера утра дня D
против номеров вечера D-1. Пишем в группу ТОЛЬКО если есть проблема:
  – утром номер, которого не было вечером (пломбу меняли / вскрывали);
  – вечерний номер утром не сфотографирован;
  – фото пломбы, номер на котором не читается.
Всё совпало – тишина.

Сообщения в группу включаются ключом bot_settings.seal_watch_alerts = '1'.
До включения бот только копит фото и номера (сбор образцов и проверка
распознавания). План: plans/2026-12-11-сверка-пломб-склада.md (репо «второй мозг»).
"""

import base64
import json
import logging
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from telegram import Update
from telegram.ext import ContextTypes, MessageHandler, filters

logger = logging.getLogger(__name__)

MSK = ZoneInfo("Europe/Moscow")
SKLAD_CHAT_ID = -4750423130
MODEL = "claude-sonnet-4-6"
ALERTS_KEY = "seal_watch_alerts"
# Граница смен: фото до 14:00 МСК – «утро», с 14:00 – «вечер».
EVENING_FROM = time(14, 0)
# Сколько дней назад искать вечер с пломбами (выходные, праздники).
MAX_BACK_DAYS = 12
# Сверка утра: в 11:00 МСК (утренние фото к этому времени уже есть).
CHECK_AT_MSK = time(11, 0)

SCHEMA = """
CREATE TABLE IF NOT EXISTS seal_photos (
    id          SERIAL PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at     TIMESTAMPTZ NOT NULL,
    chat_id     BIGINT NOT NULL,
    message_id  BIGINT NOT NULL,
    user_name   TEXT,
    caption     TEXT,
    file_id     TEXT NOT NULL,
    is_seal     BOOLEAN,
    numbers     JSONB NOT NULL DEFAULT '[]'::jsonb,
    unreadable  BOOLEAN NOT NULL DEFAULT false,
    raw         TEXT,
    UNIQUE (chat_id, message_id)
);
CREATE TABLE IF NOT EXISTS seal_checks (
    day         DATE PRIMARY KEY,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    problems    JSONB NOT NULL DEFAULT '[]'::jsonb,
    sent        BOOLEAN NOT NULL DEFAULT false
);
"""

PROMPT = """На фото со склада рыбной компании. Нужны только номерные пластиковые пломбы (обычно
красные, номер из 7 цифр). Выпиши номер каждой такой пломбы. Пломба часто висит вверх ногами –
прочитай номер в правильном положении. Защитный скотч с логотипом и телефоном, наклейки,
QR-коды и номера под штрихкодом – НЕ пломбы, их не выписывай.
Номер переписывай точно, символ в символ, без пробелов. Если пломба есть, но номер не
читается целиком – отметь unreadable. Подпись к фото (может помочь): «{caption}».
Ответ – только JSON, без пояснений: {{"is_seal": true/false, "numbers": ["..."], "unreadable": true/false}}"""


def ensure_schema(db):
    db._execute(SCHEMA)


def _norm(n: str) -> str:
    return "".join(ch for ch in str(n).upper() if ch.isalnum())


def parse_answer(text: str) -> dict:
    """Модель иногда пишет пояснение до JSON – берём последний объект с is_seal."""
    dec, found = json.JSONDecoder(), None
    for i, ch in enumerate(text):
        if ch != "{":
            continue
        try:
            obj, _ = dec.raw_decode(text[i:])
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and "is_seal" in obj:
            found = obj
    return found or {"is_seal": None, "numbers": [], "unreadable": True}


async def recognize(image: bytes, caption: str = "") -> dict:
    from claude_ai import get_client
    client = get_client()
    resp = await client.messages.create(
        model=MODEL,
        max_tokens=300,
        messages=[{"role": "user", "content": [
            {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                         "data": base64.b64encode(image).decode()}},
            {"type": "text", "text": PROMPT.format(caption=(caption or "")[:300])},
        ]}],
    )
    text = resp.content[0].text.strip()
    data = parse_answer(text)
    data["raw"] = text[:1000]
    return data


def make_handler(db):
    async def on_photo(update: Update, context: ContextTypes.DEFAULT_TYPE):
        msg = update.effective_message
        if not msg or not msg.photo:
            return
        try:
            f = await context.bot.get_file(msg.photo[-1].file_id)
            image = bytes(await f.download_as_bytearray())
            r = await recognize(image, msg.caption or "")
            user = msg.from_user.full_name if msg.from_user else None
            db._execute(
                "INSERT INTO seal_photos (sent_at, chat_id, message_id, user_name, caption, file_id,"
                " is_seal, numbers, unreadable, raw) VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s)"
                " ON CONFLICT (chat_id, message_id) DO NOTHING",
                (msg.date, msg.chat_id, msg.message_id, user, msg.caption, msg.photo[-1].file_id,
                 r.get("is_seal"), json.dumps([_norm(n) for n in r.get("numbers") or [] if _norm(n)]),
                 bool(r.get("unreadable")), r.get("raw")),
            )
            logger.info(f"seal_watch: фото {msg.message_id} – {r.get('numbers')} seal={r.get('is_seal')}")
        except Exception as e:
            logger.exception(f"seal_watch: фото {msg.message_id} не обработано: {e}")
        # не останавливаем обработку – фото группы нужны и другим модулям

    return MessageHandler(filters.Chat(SKLAD_CHAT_ID) & filters.PHOTO, on_photo)


def _window(day: date, evening: bool):
    """Вечер дня day: [day 14:00, day+1 00:00); утро дня day: [day 00:00, day 14:00)."""
    if evening:
        a = datetime.combine(day, EVENING_FROM, MSK)
        b = datetime.combine(day + timedelta(days=1), time(0), MSK)
    else:
        a = datetime.combine(day, time(0), MSK)
        b = datetime.combine(day, EVENING_FROM, MSK)
    return a, b


def _photos(db, a, b) -> list[dict]:
    return db._fetchall(
        "SELECT * FROM seal_photos WHERE chat_id=%s AND sent_at >= %s AND sent_at < %s"
        " AND is_seal ORDER BY sent_at",
        (SKLAD_CHAT_ID, a, b),
    )


def _nums(rows) -> dict[str, dict]:
    out = {}
    for r in rows:
        nums = r["numbers"] if isinstance(r["numbers"], list) else json.loads(r["numbers"] or "[]")
        for n in nums:
            out.setdefault(n, r)
    return out


def compare(db, day: date) -> dict:
    """Утро day против последнего вечера с пломбами: в понедельник это пятница."""
    ev, ev_day = [], day - timedelta(days=1)
    for back in range(1, MAX_BACK_DAYS + 1):
        ev = _photos(db, *_window(day - timedelta(days=back), evening=True))
        if ev:
            ev_day = day - timedelta(days=back)
            break
    mo = _photos(db, *_window(day, evening=False))
    ev_n, mo_n = _nums(ev), _nums(mo)
    problems = []
    if not mo and day.weekday() >= 5:
        ev = []   # в выходной утром никого нет – сверим в первый рабочий день
    if ev or mo:
        for n in sorted(set(mo_n) - set(ev_n)):
            problems.append({"kind": "new", "number": n, "msg": mo_n[n]["message_id"]})
        for n in sorted(set(ev_n) - set(mo_n)):
            problems.append({"kind": "missing", "number": n, "msg": ev_n[n]["message_id"]})
        for r in ev + mo:
            if r["unreadable"] or (r["is_seal"] and not r["numbers"]):
                problems.append({"kind": "unreadable", "number": None, "msg": r["message_id"],
                                 "when": "вечер" if r in ev else "утро"})
    return {"day": day.isoformat(), "evening_day": ev_day.isoformat(), "evening": sorted(ev_n), "morning": sorted(mo_n),
            "n_ev_photos": len(ev), "n_mo_photos": len(mo), "problems": problems}


def render(res: dict) -> str:
    d = date.fromisoformat(res["day"])
    lines = [f"Пломбы: вечер {date.fromisoformat(res['evening_day']):%d.%m} – утро {d:%d.%m}, есть расхождения."]
    if not res["n_mo_photos"]:
        lines.append("Утром фото пломб нет.")
    if not res["n_ev_photos"]:
        lines.append("Вечером фото пломб не было.")
    for p in res["problems"]:
        if p["kind"] == "new":
            lines.append(f"– утром пломба {p['number']}, вечером такой не было")
        elif p["kind"] == "missing" and res["n_mo_photos"]:
            lines.append(f"– вечером пломба {p['number']}, утром её фото нет")
        elif p["kind"] == "unreadable":
            lines.append(f"– {p['when']}: номер на фото не читается, нужно переснять")
    return "\n".join(lines)


def _alerts_on(db) -> bool:
    try:
        row = db._fetchone("SELECT value FROM bot_settings WHERE key=%s", (ALERTS_KEY,))
        return bool(row) and str(row["value"]).strip() == "1"
    except Exception:
        return False


async def check_job(app, db, day: date | None = None) -> dict:
    day = day or datetime.now(MSK).date()
    res = compare(db, day)
    has_problem = bool(res["problems"]) or (res["n_ev_photos"] and not res["n_mo_photos"])
    sent = False
    if has_problem and _alerts_on(db):
        done = db._fetchone("SELECT sent FROM seal_checks WHERE day=%s", (day,))
        if not (done and done["sent"]):
            await app.bot.send_message(SKLAD_CHAT_ID, render(res))
            sent = True
    db._execute(
        "INSERT INTO seal_checks (day, problems, sent) VALUES (%s, %s::jsonb, %s)"
        " ON CONFLICT (day) DO UPDATE SET checked_at=now(), problems=EXCLUDED.problems,"
        " sent = seal_checks.sent OR EXCLUDED.sent",
        (day, json.dumps(res["problems"], ensure_ascii=False), sent),
    )
    logger.info(f"seal_watch: сверка {day}: {len(res['problems'])} расхождений, отправлено={sent}")
    return res


def register(app, db):
    # Хендлер первым, схема после (feedback_bot_dev_pitfalls). Группа -10 – раньше
    # всех: ApplicationHandlerStop других модулей не отрежет её, а сама она не стопит.
    app.add_handler(make_handler(db), group=-10)
    try:
        ensure_schema(db)
    except Exception as e:
        logger.exception(f"seal_watch: ensure_schema упал: {e}")

    async def _job(context):
        try:
            await check_job(app, db)
        except Exception as e:
            logger.exception(f"seal_watch: сверка упала: {e}")

    t = datetime.combine(date.today(), CHECK_AT_MSK, MSK).astimezone(timezone.utc).timetz()
    app.job_queue.run_daily(_job, time=t)
    logger.info("seal_watch: хендлер и сверка 11:00 МСК зарегистрированы")
