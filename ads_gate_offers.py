"""
Посредник для агента Руслана, Фаза 3в: сообщения клиентам через кнопку собственника.

Агент присылает номер контакта и текст. Собственник видит карточку с именем,
каналом и концом переписки и жмёт «Отправить» или «Нет» (решение 14.12.2026:
финальное согласие – у собственника). Если в тексте цена, её собственник уже
согласовал, и карточка с кнопками идёт Руслану. Без кнопки не уходит ничего.

После «Отправить» сообщение встаёт в очередь: предложения делят с агентом «Эф»
дневные лимиты, паузы и окно каналов (sales_dialog, антиспам-правила 30.09.2026).
Ответ клиенту, который написал за последние сутки, лимитом не ограничен.
Если до отправки в чате кто-то написал – не шлём: текст мог устареть.
Цена в тексте – только согласованная обычным «ЗАПРОСОМ ЦЕНЫ» (ads_gate_prices) и пока она действует.
"""

import logging
import os
import re
from datetime import datetime, timedelta, timezone

import aiohttp
from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import CallbackQueryHandler

import ads_gate_chats as gc
import ads_gate_prices as gp
import sales_dialog as sd
from ads_gate import GateError
from moysklad import PDZ_MANAGER_TG_IDS

logger = logging.getLogger(__name__)

CHANNEL_IDS = {"max": "1d5bc70a-7ca6-4895-8d1f-9690cf448214",
               "telegram": "ddd24a95-9304-4098-a320-3e47fcd1020a",
               "whatsapp": "e180aa1d-dc48-4d0a-bec3-fc0afc53cf03"}
MAX_PENDING = 10          # карточек, ждущих собственника
MAX_PER_DAY = 20
APPROVED_TTL = timedelta(days=3)

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads_gate_offers (
    id          SERIAL PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    contact_id  BIGINT NOT NULL,
    chat_type   TEXT NOT NULL,
    chat_id     TEXT NOT NULL,
    last_msg_id BIGINT NOT NULL,
    text        TEXT NOT NULL,
    why         TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',
    decided_at  TIMESTAMPTZ,
    sent_at     TIMESTAMPTZ,
    note        TEXT,
    price_until DATE
)
"""


def ensure_schema(db):
    db._execute(SCHEMA)
    db._execute("ALTER TABLE ads_gate_offers ADD COLUMN IF NOT EXISTS price_until DATE")
    gp.ensure_schema(db)


def decider(offer: dict, owner_id: int) -> int:
    """Кто жмёт «Отправить»: с согласованной ценой – Руслан, без цены – собственник."""
    return PDZ_MANAGER_TG_IDS[gp.TAG] if offer["price_until"] else owner_id


def _set(db, offer_id: int, frm: str, to: str, note: str = "", sent: bool = False) -> bool:
    """Переход статуса одной командой: второе нажатие и второй проход ничего не сделают."""
    return bool(db._fetchone(
        "UPDATE ads_gate_offers SET status=%s, note=%s, "
        "decided_at=CASE WHEN %s='pending' THEN now() ELSE decided_at END, "
        "sent_at=CASE WHEN %s THEN now() ELSE sent_at END "
        "WHERE id=%s AND status=%s RETURNING id", (to, note[:300], frm, sent, offer_id, frm)))


def _tail(db, keys: list[str]) -> list[dict]:
    return db._fetchall(
        f"SELECT id, chat_id, chat_type, text, is_outbound, sent_at, contact_name FROM wazzup_messages "
        f"WHERE {gc._PRIVATE} AND chat_id = ANY(%s) ORDER BY sent_at DESC, id DESC LIMIT 200", (keys,))


def first_name(*names: str) -> str | None:
    for n in names:
        m = re.search(rf"(?<!\w){gc._FIRST}(?!\w)", n or "")
        if m:
            return m.group(0)
    return None


def prepare_text(text, names: list[str]) -> str:
    if not isinstance(text, str) or not 10 <= len(text.strip()) <= 1200:
        raise GateError(400, "text: от 10 до 1200 знаков")
    text = text.strip().replace("—", "–")
    if "{имя}" in text:
        name = first_name(*names)
        if not name:
            raise GateError(400, "имя клиента не распознано, напишите без {имя}")
        text = text.replace("{имя}", name)
    if re.search(r"[\[\]{}]", text):
        raise GateError(400, "в тексте осталась пометка в скобках; можно только {имя}")
    if sd.LINK_RE.search(text):
        raise GateError(400, "ссылки в сообщениях нельзя: антиспам")
    return text


async def create(db, bot, owner_id: int, body) -> dict:
    if not isinstance(body, dict):
        raise GateError(400, "нужны contact, text, why")
    cid, why = body.get("contact"), body.get("why")
    if isinstance(cid, bool) or not isinstance(cid, int):
        raise GateError(400, "contact: номер чата из /ads-gate/chats")
    if not isinstance(why, str) or len(why.strip()) < 5:
        raise GateError(400, "why: коротко, почему пишем сейчас")
    c = (await gc._contacts()).get(cid)
    rows = _tail(db, c["keys"]) if c and c["keys"] else []
    inbound = next((r for r in rows if not r["is_outbound"]), None)
    if not inbound:
        raise GateError(404, "нет чата, где клиент писал сам: первым писать нельзя")
    if any(sd.refusal_kind(r["text"]) == "hard" for r in rows if not r["is_outbound"]):
        raise GateError(409, "клиент просил не писать")
    text = prepare_text(body.get("text"), [c["name"], inbound["contact_name"]])
    price_until = gp.check_text(db, cid, text)
    n = db._fetchone("SELECT count(*) FILTER (WHERE status='pending') AS pending, "
                     "count(*) FILTER (WHERE created_at > now() - interval '1 day') AS day, "
                     "count(*) FILTER (WHERE contact_id=%s AND (status IN ('pending','approved','sending') "
                     "OR sent_at > now() - interval '7 days')) AS same FROM ads_gate_offers", (cid,))
    if n["same"]:
        raise GateError(409, "этому клиенту предложение уже ждёт или ушло меньше 7 дней назад")
    if n["pending"] >= MAX_PENDING or n["day"] >= MAX_PER_DAY:
        raise GateError(429, f"не больше {MAX_PENDING} ждущих решения и {MAX_PER_DAY} в сутки")
    chat = [r for r in rows if r["chat_id"] == inbound["chat_id"] and r["chat_type"] == inbound["chat_type"]]
    oid = db._fetchone("INSERT INTO ads_gate_offers (contact_id, chat_type, chat_id, last_msg_id, text, why, price_until) "
                       "VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                       (cid, chat[0]["chat_type"], chat[0]["chat_id"], chat[0]["id"], text,
                        why.strip()[:500], price_until))["id"]
    tail = "\n".join(f"{'Мы' if r['is_outbound'] else 'Клиент'}, {r['sent_at'] + timedelta(hours=3):%d.%m}: "
                     f"{(r['text'] or '[файл]')[:200]}" for r in reversed(chat[:4]))
    try:
        await bot.send_message(
            decider({"price_until": price_until}, owner_id),
            f"Агент Руслана предлагает написать клиенту: {c['name'] or inbound['contact_name']} "
                      f"({chat[0]['chat_type']})\nЗачем: {why.strip()[:300]}\n\nКонец переписки:\n{tail}"
                      f"\n\nТекст:\n{text}",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("Отправить", callback_data=f"agof:y:{oid}"),
                                                InlineKeyboardButton("Нет", callback_data=f"agof:n:{oid}")]]))
    except Exception:
        _set(db, oid, "pending", "failed", "карточка не дошла")
        raise
    return {"id": oid, "status": "pending"}


def offers(db) -> dict:
    rows = db._fetchall("SELECT id, contact_id, status, note, created_at, sent_at FROM ads_gate_offers "
                        "ORDER BY id DESC LIMIT 100")
    return {"offers": [{"id": r["id"], "contact": r["contact_id"], "status": r["status"], "note": r["note"],
                        "created_days_ago": (datetime.now(timezone.utc) - r["created_at"]).days,
                        "sent": bool(r["sent_at"])} for r in rows]}


# ─── Отправка одобренного ─────────────────────────────────────────────────────

def _used(db) -> dict:
    """Инициативы за день: агент «Эф» плюс предложения Руслана."""
    used = dict(sd.initiatives_used(db))
    for r in db._fetchall("SELECT chat_type, count(*) AS n FROM ads_gate_offers WHERE status IN "
                          "('sending','sent','unknown') AND note IS DISTINCT FROM 'ответ' AND sent_at >= "
                          "date_trunc('day', now() AT TIME ZONE 'Europe/Moscow') AT TIME ZONE 'Europe/Moscow' "
                          "GROUP BY 1"):
        used[r["chat_type"]] = used.get(r["chat_type"], 0) + r["n"]
    return used


async def tick(db, bot, owner_id: int):
    """Раз в минуту: одно одобренное сообщение, если правила каналов пускают."""
    now = datetime.now(sd.MSK)
    for o in db._fetchall("SELECT * FROM ads_gate_offers WHERE status='approved' ORDER BY id"):
        if o["price_until"] and o["price_until"] < now.date():
            if _set(db, o["id"], "approved", "stale", "срок согласованной цены вышел"):
                await bot.send_message(decider(o, owner_id), f"Предложение №{o['id']} не отправил: срок согласованной цены вышел.")
            continue
        chat = _tail(db, [o["chat_id"]])
        if not chat or chat[0]["id"] != o["last_msg_id"] or \
                datetime.now(timezone.utc) - o["decided_at"] > APPROVED_TTL:
            if _set(db, o["id"], "approved", "stale", "в чате новое сообщение или прошло 3 дня"):
                await bot.send_message(decider(o, owner_id), f"Предложение №{o['id']} не отправил: в чате появилось новое "
                                                 "сообщение или прошло больше 3 дней.")
            continue
        reply = not chat[0]["is_outbound"] and \
            datetime.now(timezone.utc).replace(tzinfo=None) - chat[0]["sent_at"] < timedelta(days=1)
        policy = sd.channel_policy(db)
        if not reply and sd.initiative_block({"chat_type": o["chat_type"]}, policy, _used(db), now):
            continue
        async with aiohttp.ClientSession() as s:
            if (await sd.channel_states(s)).get(o["chat_type"]) not in (None, "active"):
                continue
            if not _set(db, o["id"], "approved", "sending", "ответ" if reply else "", sent=True):
                continue
            if not reply:
                sd.note_initiative(db, policy, o["chat_type"], now)
            status, note = await _send(s, o)
        _set(db, o["id"], "sending", status, "ответ" if reply and status == "sent" else note)
        if status != "sent":
            await bot.send_message(decider(o, owner_id), f"Предложение №{o['id']}: {note}. Повторно не отправляю, "
                                             "проверьте чат.")
        return


async def _send(s, o: dict) -> tuple[str, str]:
    try:
        async with s.post("https://api.wazzup24.com/v3/message", json={
                "channelId": CHANNEL_IDS[o["chat_type"]], "chatType": o["chat_type"],
                "chatId": o["chat_id"], "text": o["text"]},
                headers={"Authorization": f"Bearer {os.getenv('WAZZUP_API_KEY', '')}"},
                timeout=aiohttp.ClientTimeout(total=30)) as r:
            if r.status in (200, 201):
                return "sent", ""
            logger.error(f"ads_gate: Wazzup {r.status}: {(await r.text())[:300]}")
            return "failed", f"Wazzup ответил {r.status}"
    except aiohttp.ClientConnectorError:
        return "failed", "нет связи с Wazzup"
    except Exception as e:
        # Обрыв после отправки: дошло или нет – неизвестно, второй раз не шлём.
        logger.exception(f"ads_gate: отправка {o['id']}: {e}")
        return "unknown", "связь оборвалась, дошло или нет – неизвестно"


# ─── Подключение ──────────────────────────────────────────────────────────────

HELP = {
    "POST /ads-gate/offer": "предложить сообщение клиенту: contact (номер чата), text, why; имя – {имя}, "
                            "без ссылок; цена – только согласованная через /ads-gate/price; уходит после кнопки: с ценой – Руслана, без цены – собственника",
    "GET /ads-gate/offers": "что с предложениями: pending, approved, sent, rejected, stale, failed, unknown",
}


def routes(db, bot, owner_id: int) -> list:
    async def r_offer(request):
        try:
            body = await request.json()
        except Exception:
            raise GateError(400, "тело – JSON")
        return await create(db, bot, owner_id, body)

    async def r_offers(request):
        return offers(db)

    return [("POST", "/ads-gate/offer", "offer", r_offer), ("GET", "/ads-gate/offers", "offers", r_offers)]


def register(app, db, owner_id: int):
    async def on_button(update, context):
        q = update.callback_query
        _, yes, oid = q.data.split(":")
        o = db._fetchone("SELECT chat_type, price_until FROM ads_gate_offers WHERE id=%s", (int(oid),))
        if not o or q.from_user.id != decider(o, owner_id):
            await q.answer()
            return
        ok = _set(db, int(oid), "pending", "approved" if yes == "y" else "rejected")
        await q.answer()
        mark = ("В очереди на отправку" if yes == "y" else "Не отправляем") if ok else "Решение уже было"
        if ok and yes == "y":
            paused = (sd.channel_policy(db).get("paused") or {}).get(o["chat_type"])
            if paused:
                mark += f". Канал {o['chat_type']} на паузе ({paused}), уйдёт после снятия"
        await q.edit_message_text(f"{q.message.text}\n\n{mark}.")

    app.add_handler(CallbackQueryHandler(on_button, pattern=r"^agof:[yn]:\d+$"))
    ensure_schema(db)

    async def _job(context):
        try:
            await tick(db, app.bot, owner_id)
        except Exception as e:
            logger.exception(f"ads_gate: очередь предложений упала: {e}")

    app.job_queue.run_repeating(_job, interval=60, first=90)
