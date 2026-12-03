"""Обратная связь по образцам: в конце месяца менеджеру – карточка на каждую отгрузку-образец.

План: «F2B второй мозг»/plans/2026-12-03-обратная-связь-по-образцам.md (доработка №35).

Образец = отгрузка с позицией товара/модификации по цене ≤ 1 ₽, кроме приза FISHки 12040.
Отгружают на «Розничный покупатель*** (Имя менеджера)», клиент нигде не записан – только адрес,
поэтому менеджер называет клиента сам: кнопка итога + одна фраза ответом.

Расписание: последний день месяца 15:00 МСК – опрос по образцам месяца, ещё не спрошенным;
каждый день 12:00 МСК – одно напоминание по неотвеченным (спрошено вчера и раньше), через
3 дня после опроса – сводка собственнику. Ручной запуск: /samples_ask YYYY-MM (собственник).
Ожидание фразы хранится в таблице (awaiting), перезапуск бота его не теряет.
"""
from __future__ import annotations

import calendar
import html
import logging
import os
import re
from datetime import date, datetime, timedelta, timezone

import aiohttp
import psycopg2
import psycopg2.extras

from database import CONNECT_TIMEOUT_SEC, STATEMENT_TIMEOUT_MS
from moysklad import MS_BASE, PDZ_MANAGER_TG_IDS, get_headers

logger = logging.getLogger(__name__)

MSK = timezone(timedelta(hours=3))
PRIZE_PRODUCT_ID = "6c6a6355-a11f-11f0-0a80-11aa003658b9"  # 12040 – приз FISHки, не образец
MAX_PRICE_KOP = 100            # цена ≤ 1 ₽
SUMMARY_AFTER_DAYS = 3

# имя в скобках карточки «Розничный покупатель*** (Имя)» → фамилия-ключ PDZ_MANAGER_TG_IDS
FIRST_TO_TAG = {"инесса": "скляр", "карина": "баласанян", "руслан": "белов",
                "ирина": "дьяченко", "денис": "коликов"}

OUTCOMES = {
    "o": "Будет заказ",
    "t": "Думает",
    "n": "Не подошло",
    "x": "Не дозвонился",
}

DDL = """
create table if not exists public.sample_feedback (
    demand_id    text primary key,
    period       text not null,            -- YYYY-MM месяца отгрузки
    name         text not null,
    moment       timestamptz not null,
    manager      text not null,            -- имя из карточки «Розничный покупатель*** (…)»
    chat_id      bigint,                   -- кому спросили (менеджер или собственник)
    address      text,
    items        text,
    msg_id       bigint,
    asked_at     timestamptz,
    reminded_at  timestamptz,
    outcome      text,
    comment      text,
    awaiting     boolean not null default false,
    answered_at  timestamptz
);
create table if not exists public.sample_feedback_summary (
    period  text primary key,
    sent_at timestamptz not null default now()
);
"""

_conn = None


def _db():
    global _conn
    if _conn is None or _conn.closed:
        _conn = psycopg2.connect(os.environ["DATABASE_URL"],
                                 cursor_factory=psycopg2.extras.RealDictCursor,
                                 connect_timeout=CONNECT_TIMEOUT_SEC,
                                 options=f"-c statement_timeout={STATEMENT_TIMEOUT_MS}")
        _conn.autocommit = True
        with _conn.cursor() as cur:
            cur.execute(DDL)
    return _conn


def _q(sql: str, params=(), fetch: str = "one"):
    global _conn
    for attempt in (1, 2):
        try:
            with _db().cursor() as cur:
                cur.execute(sql, params)
                if not cur.description:
                    return None
                return cur.fetchone() if fetch == "one" else cur.fetchall()
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            _conn = None
            if attempt == 2:
                raise


# ─── МойСклад ────────────────────────────────────────────────────────────────

def _kg(q: float) -> str:
    return f"{q:.3f}".rstrip("0").rstrip(".").replace(".", ",")


async def fetch_samples(year: int, month: int) -> list[dict]:
    last = calendar.monthrange(year, month)[1]
    flt = (f"moment>={year}-{month:02d}-01 00:00:00;"
           f"moment<={year}-{month:02d}-{last} 23:59:59")
    out, offset = [], 0
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as s:
        while True:
            async with s.get(f"{MS_BASE}/entity/demand", headers=get_headers(),
                             params={"filter": flt, "limit": 100, "offset": offset,
                                     "expand": "positions.assortment,agent"}) as r:
                if r.status != 200:
                    raise RuntimeError(f"МС отгрузки → {r.status}")
                data = await r.json()
            for d in data.get("rows", []):
                items = []
                for p in (d.get("positions") or {}).get("rows", []):
                    a = p.get("assortment") or {}
                    meta = a.get("meta") or {}
                    if (meta.get("type") in ("product", "variant")
                            and (p.get("price") or 0) <= MAX_PRICE_KOP
                            and PRIZE_PRODUCT_ID not in meta.get("href", "")):
                        items.append(f"{a.get('code') or ''} {a.get('name') or ''} – {_kg(p.get('quantity') or 0)}".strip())
                if not items:
                    continue
                agent = (d.get("agent") or {}).get("name") or ""
                m = re.search(r"\(([^)]+)\)\s*$", agent)
                out.append({
                    "demand_id": d["id"], "name": d.get("name") or "",
                    "moment": datetime.strptime(d["moment"][:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=MSK),
                    "manager": (m.group(1).strip() if m else agent) or "?",
                    "address": d.get("shipmentAddress") or "",
                    "items": "\n".join(items),
                })
            if len(data.get("rows", [])) < 100:
                break
            offset += 100
    return out


# ─── Сообщения ───────────────────────────────────────────────────────────────

def _kb(demand_id: str):
    from telegram import InlineKeyboardButton, InlineKeyboardMarkup
    b = [InlineKeyboardButton(t, callback_data=f"smp:{k}:{demand_id}") for k, t in OUTCOMES.items()]
    return InlineKeyboardMarkup([b[:2], b[2:]])


def _card(row: dict) -> str:
    e = html.escape
    return (f"<b>Образец {e(row['name'])} от {row['moment'].astimezone(MSK):%d.%m}</b>\n"
            f"Адрес: {e(row['address'] or 'не указан')}\n"
            f"{e(row['items'])}\n\n"
            "Кому возили и что сказал клиент? Нажмите итог, потом одной фразой ответом: "
            "клиент и его слова.")


def _chat_for(manager: str, owner_id: int) -> tuple[int, bool]:
    tag = FIRST_TO_TAG.get(manager.lower())
    cid = PDZ_MANAGER_TG_IDS.get(tag or "")
    return (cid, True) if cid else (owner_id, False)


async def ask_month(bot, owner_id: int, year: int, month: int) -> dict:
    """Опрос по образцам месяца: каждой ещё не спрошенной отгрузке – карточка менеджеру."""
    period = f"{year}-{month:02d}"
    stats = {"found": 0, "sent": 0, "to_owner": 0, "failed": 0}
    for s in await fetch_samples(year, month):
        stats["found"] += 1
        _q("""insert into public.sample_feedback (demand_id, period, name, moment, manager, address, items)
              values (%s,%s,%s,%s,%s,%s,%s) on conflict (demand_id) do update
              set address = excluded.address, items = excluded.items""",
           (s["demand_id"], period, s["name"], s["moment"], s["manager"], s["address"], s["items"]))
        row = _q("select * from public.sample_feedback where demand_id = %s", (s["demand_id"],))
        if row["asked_at"]:
            continue
        cid, is_mgr = _chat_for(row["manager"], owner_id)
        text = _card(row)
        if not is_mgr:
            text = (f"Менеджер «{html.escape(row['manager'])}» не найден в боте – спрашиваю вас.\n\n" + text)
        try:
            msg = await bot.send_message(cid, text, parse_mode="HTML", reply_markup=_kb(row["demand_id"]))
        except Exception as exc:
            logger.warning("samples_feedback: %s не отправлено %s: %s", row["name"], cid, exc)
            stats["failed"] += 1
            continue
        _q("update public.sample_feedback set chat_id=%s, msg_id=%s, asked_at=now() where demand_id=%s",
           (cid, msg.message_id, row["demand_id"]))
        stats["sent"] += 1
        stats["to_owner"] += 0 if is_mgr else 1
    return stats


async def month_end_tick(bot, owner_id: int) -> dict | None:
    today = datetime.now(MSK).date()
    if (today + timedelta(days=1)).day != 1:
        return None
    return await ask_month(bot, owner_id, today.year, today.month)


async def remind_and_summarize(bot, owner_id: int) -> dict:
    stats = {"reminded": 0, "summaries": 0}
    rows = _q("""select * from public.sample_feedback
                 where asked_at is not null and outcome is null and reminded_at is null
                   and asked_at < date_trunc('day', now() at time zone 'Europe/Moscow') at time zone 'Europe/Moscow'""",
              fetch="all") or []
    for r in rows:
        try:
            await bot.send_message(r["chat_id"], f"Напоминаю: нужен итог по образцу {html.escape(r['name'])} – "
                                   "кнопка под карточкой и одна фраза ответом.",
                                   parse_mode="HTML", reply_to_message_id=r["msg_id"])
        except Exception as exc:
            logger.warning("samples_feedback: напоминание %s: %s", r["name"], exc)
        _q("update public.sample_feedback set reminded_at=now() where demand_id=%s", (r["demand_id"],))
        stats["reminded"] += 1
    due = _q("""select period from public.sample_feedback
                where asked_at is not null
                  and period not in (select period from public.sample_feedback_summary)
                group by period having max(asked_at) < now() - interval '%s days'""" % SUMMARY_AFTER_DAYS,
             fetch="all") or []
    for d in due:
        await bot.send_message(owner_id, summary_text(d["period"]), parse_mode="HTML")
        _q("insert into public.sample_feedback_summary (period) values (%s) on conflict do nothing", (d["period"],))
        stats["summaries"] += 1
    return stats


def summary_text(period: str) -> str:
    rows = _q("select * from public.sample_feedback where period=%s and asked_at is not null order by manager, moment",
              (period,), fetch="all") or []
    y, m = period.split("-")
    e = html.escape
    counts: dict[str, int] = {}
    lines = [f"<b>Образцы за {m}.{y}: обратная связь</b>", ""]
    silent = []
    for r in rows:
        if not r["outcome"]:
            silent.append(f"{r['name']} ({r['manager']})")
            continue
        counts[r["outcome"]] = counts.get(r["outcome"], 0) + 1
        lines.append(f"{e(r['name'])} · {e(r['manager'])} · <b>{e(r['outcome'])}</b>"
                     + (f"\n{e(r['comment'])}" if r["comment"] else ""))
    head = ", ".join(f"{k} – {v}" for k, v in counts.items()) or "ответов нет"
    lines.insert(1, f"Всего {len(rows)}: {head}.")
    if silent:
        lines += ["", "Не ответили: " + e(", ".join(silent))]
    return "\n".join(lines)


# ─── Ответы менеджера ────────────────────────────────────────────────────────

async def on_button(update, context) -> None:
    q = update.callback_query
    _, code, demand_id = q.data.split(":", 2)
    row = _q("select * from public.sample_feedback where demand_id=%s", (demand_id,))
    if not row or q.from_user.id != row["chat_id"]:
        await q.answer("Это не ваш образец.", show_alert=True)
        return
    outcome = OUTCOMES.get(code)
    _q("""update public.sample_feedback set outcome=%s, answered_at=now(), awaiting=true where demand_id=%s""",
       (outcome, demand_id))
    # одна карточка ждёт фразу – у остальных этого менеджера снимаем ожидание
    _q("update public.sample_feedback set awaiting=false where chat_id=%s and demand_id<>%s",
       (row["chat_id"], demand_id))
    await q.answer(outcome)
    try:
        await q.edit_message_text(_card(row).rsplit("\n\n", 1)[0] + f"\n\nИтог: <b>{html.escape(outcome)}</b>",
                                  parse_mode="HTML", reply_markup=_kb(demand_id))
    except Exception:
        pass
    await q.message.reply_text(f"Записал «{outcome}». Теперь одной фразой: кто клиент и что он сказал.")


def take_text(user_id: int, reply_msg_id: int | None, text: str) -> str | None:
    """Фраза менеджера → комментарий к образцу. Возвращает номер отгрузки или None, если не наше."""
    row = None
    if reply_msg_id:
        row = _q("select * from public.sample_feedback where chat_id=%s and msg_id=%s", (user_id, reply_msg_id))
    if row is None:
        row = _q("select * from public.sample_feedback where chat_id=%s and awaiting order by answered_at desc limit 1",
                 (user_id,))
    if row is None:
        return None
    _q("update public.sample_feedback set comment=%s, awaiting=false, answered_at=coalesce(answered_at, now()) "
       "where demand_id=%s", (text.strip(), row["demand_id"]))
    return row["name"]


def parse_period(arg: str | None) -> tuple[int, int]:
    if arg:
        y, m = (int(x) for x in arg.split("-"))
        return y, m
    t = date.today().replace(day=1) - timedelta(days=1)
    return t.year, t.month
