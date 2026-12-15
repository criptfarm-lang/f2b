"""
Ежедневный план работы менеджера в Telegram (пилот – Белов, план
plans/2026-12-15-ежедневный-план-менеджера.md во «втором мозге»).

Решение собственника 15.12.2026: агенту Руслана сырые данные не отдаём, план на
день собирает наш сервер. Только чтение: amoCRM (задачи), МойСклад (отгрузки,
просрочка оплат – снимок ПДЗ), база бота (неотвеченные сообщения Wazzup).

09:00 пн–пт. Пока bot_settings.day_plan_on не 'on' – план идёт только собственнику
(прогон вслепую). Вручную: /day_plan – показать собственнику сейчас.
"""

import html
import logging
import statistics
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from telegram.ext import CommandHandler, filters

import ads_gate_chats as gc
import moysklad as ms
from ads_gate_prices import _ms_get
from sales_dialog import MSK

logger = logging.getLogger(__name__)

TAG = "белов"
AMO_USER = gc.BELOV_AMO_ID
SEND_AT = (9, 0)
SETTING = "day_plan_on"
UNANSWERED_DAYS = 7        # старше – уже не «обращение», а потерянный чат
DUE_FACTOR = 1.3           # пора закупать: прошло больше обычного интервала × 1,3
DROP_SHARE = 0.5           # сократил: за 30 дней меньше половины среднего месяца до этого
MIN_PURCHASES = 3          # без трёх отгрузок интервала не знаем
TOP = 10                   # строк в разделе


def _today() -> date:
    return datetime.now(MSK).date()


def _rub(v: float) -> str:
    return f"{v:,.0f}".replace(",", " ") + " ₽"


# ─── Данные ───────────────────────────────────────────────────────────────────

async def tasks() -> list[str]:
    """Задачи amo на сегодня и просроченные."""
    end = datetime.combine(_today() + timedelta(days=1), datetime.min.time(), MSK).timestamp()
    rows = await gc._amo_all("/tasks", {"filter[is_completed]": 0})
    rows = sorted((t for t in rows if t["complete_till"] < end), key=lambda t: t["complete_till"])
    now = time.time()
    out = []
    for t in rows[:TOP]:
        when = datetime.fromtimestamp(t["complete_till"], MSK)
        mark = f"просрочена с {when:%d.%m}" if t["complete_till"] < now and when.date() < _today() else f"до {when:%H:%M}"
        out.append(f"{(t.get('text') or 'без текста')[:80]} – {mark}")
    if len(rows) > TOP:
        out.append(f"и ещё {len(rows) - TOP}")
    return out


def unanswered(db, contacts: dict[int, dict]) -> list[str]:
    """Последнее сообщение в чате – от клиента, моложе 7 дней."""
    by_key = {k: cid for cid, c in contacts.items() for k in c["keys"]}
    if not by_key:
        return []
    rows = db._fetchall(
        f"SELECT DISTINCT ON (chat_id) chat_id, is_outbound, sent_at FROM wazzup_messages "
        f"WHERE {gc._PRIVATE} AND chat_id = ANY(%s) AND sent_at > now() AT TIME ZONE 'UTC' - interval '{UNANSWERED_DAYS} days' "
        f"ORDER BY chat_id, sent_at DESC, id DESC", (list(by_key),))
    last: dict[int, dict] = {}
    for r in rows:
        cid = by_key[r["chat_id"]]
        if cid not in last or r["sent_at"] > last[cid]["sent_at"]:
            last[cid] = r
    waiting = sorted((r["sent_at"], cid) for cid, r in last.items()
                     if not r["is_outbound"] and not _service(contacts[cid]["name"]))
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    out = []
    for at, cid in waiting[:TOP]:
        h = int((now - at).total_seconds() // 3600)
        ago = f"{h} ч" if h < 48 else f"{h // 24} дн."
        out.append(f"{contacts[cid]['name'] or 'без имени'} – ждёт {ago}")
    if len(waiting) > TOP:
        out.append(f"и ещё {len(waiting) - TOP}")
    return out


def _service(name: str) -> bool:
    """Служебные чаты и уволенные: «Bot Premium», «Настройте уведомления», «увол …»."""
    n = (name or "").lower()
    return n.startswith("увол") or "bot" in n or "уведомлен" in n


async def _ms_all(path: str, params: dict) -> list[dict]:
    out, offset = [], 0
    while True:
        r = await _ms_get(path, {**params, "limit": 1000, "offset": offset})
        out += r.get("rows") or []
        if len(r.get("rows") or []) < 1000:
            return out
        offset += 1000


async def purchases() -> tuple[list[str], list[str]]:
    """Отгрузки за 180 дней по контрагентам с тегом менеджера: кому пора закупить,
    кто сократил объём."""
    agents = {a["meta"]["href"]: a["name"] for a in
              await _ms_all("/entity/counterparty", {"filter": f"tags={TAG};archived=false"})
              if not a["name"].lower().startswith("розничн")}
    since = (_today() - timedelta(days=180)).strftime("%Y-%m-%d 00:00:00")
    demands = await _ms_all("/entity/demand", {"filter": f"moment>={since};applicable=true"})
    days, sums = defaultdict(set), defaultdict(list)
    for d in demands:
        href = d["agent"]["meta"]["href"]
        if href in agents:
            day = date.fromisoformat(d["moment"][:10])
            days[href].add(day)
            sums[href].append((day, (d.get("sum") or 0) / 100))
    today = _today()
    due, drop = [], []
    for href, ds in days.items():
        ds = sorted(ds)
        if len(ds) >= MIN_PURCHASES:
            gap = statistics.median((b - a).days for a, b in zip(ds, ds[1:]))
            idle = (today - ds[-1]).days
            # Только недавно «просроченные»: кто пропал давно – в «сократили».
            if gap and gap * DUE_FACTOR < idle <= max(gap * 4, 21):
                due.append((idle / gap, f"{agents[href]} – брал раз в {gap:.0f} дн., не было {idle} дн."))
        recent = sum(s for d, s in sums[href] if (today - d).days < 30)
        before = sum(s for d, s in sums[href] if 30 <= (today - d).days < 120) / 3
        if before >= 30000 and recent < before * DROP_SHARE:
            drop.append((before - recent, f"{agents[href]} – {_rub(recent)} за 30 дн., раньше {_rub(before)} в месяц"))
    gone = {t.split(" – ")[0] for _, t in drop}
    due = [t for _, t in sorted(due, reverse=True) if t.split(" – ")[0] not in gone]
    drop = [t for _, t in sorted(drop, reverse=True)]
    return due[:TOP], drop[:TOP]


async def payments(db) -> list[str]:
    items = await ms.pdz_overdue_for_manager(TAG, db=db)
    items = sorted(items, key=lambda x: -(x.get("total_unpaid") or 0))
    return [f"{i['agent_name']} – {_rub(i.get('total_unpaid') or 0)}, просрочка {i.get('max_days_overdue')} дн."
            for i in items[:TOP]]


# ─── Текст ────────────────────────────────────────────────────────────────────

async def build(db) -> list[str]:
    sections = []

    async def add(title, make):
        try:
            lines = await make()
        except Exception as e:
            logger.exception(f"day_plan: раздел «{title}» упал: {e}")
            lines = ["не удалось получить данные"]
        if lines:
            sections.append(f"<b>{title}</b>\n" + "\n".join(f"• {html.escape(l)}" for l in lines))

    contacts = await gc._contacts()
    await add("Задачи на сегодня и просроченные", lambda: tasks())
    await add("Ждут ответа", lambda: _const(unanswered(db, contacts)))
    due_drop = {}

    async def _purch():
        due_drop["v"] = await purchases()
        return due_drop["v"][0]
    await add("Пора повторить закупку", _purch)
    await add("Сократили закупки", lambda: _const(due_drop.get("v", ([], []))[1]))
    await add("Напомнить об оплате", lambda: payments(db))
    return sections


async def _const(v):
    return v


async def send(app, db, owner_id: int, to_owner_only: bool) -> None:
    sections = await build(db)
    if not sections:
        logger.info("day_plan: пусто, тишина")
        return
    on = not to_owner_only and (db._fetchone(
        "SELECT value FROM bot_settings WHERE key=%s", (SETTING,)) or {}).get("value") == "on"
    chat = ms.PDZ_MANAGER_TG_IDS[TAG] if on else owner_id
    head = f"План на {_today():%d.%m}" + ("" if on else " (прогон вслепую – Руслану не ушло)")
    msgs, cur = [], head
    for s in sections:
        if len(cur) + len(s) > 3800:
            msgs.append(cur)
            cur = s
        else:
            cur += "\n\n" + s
    msgs.append(cur)
    for m in msgs:
        await app.bot.send_message(chat_id=chat, text=m, parse_mode="HTML")


def register(app, db, owner_id: int):
    async def _cmd(update, context):
        await update.message.reply_text("Собираю план Белова…")
        await send(app, db, owner_id, to_owner_only=True)

    app.add_handler(CommandHandler("day_plan", _cmd, filters=filters.User(owner_id)))

    async def _job(context):
        try:
            await send(app, db, owner_id, to_owner_only=False)
        except Exception as e:
            logger.exception(f"day_plan: упал: {e}")

    from datetime import time as dtime
    t = datetime.combine(date.today(), dtime(*SEND_AT), MSK).astimezone(timezone.utc).timetz()
    app.job_queue.run_daily(_job, time=t, days=(1, 2, 3, 4, 5))
    logger.info("day_plan: план Белова 09:00 пн–пт зарегистрирован")
