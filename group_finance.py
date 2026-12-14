"""
Деньги клиента, у которого несколько карточек МойСклада с одним ИНН.

Оплаты и отгрузки лежат на разных карточках, поэтому по одной виден ложный долг
(«Печи» 14.12.2026: −76 842 на одной, +55 858 на другой, вместе −20 984 без
просрочки). Состав группы – лист контроля: один group_key и один ИНН.
План: 2026-12-14-печи-общая-картина-по-двум-карточкам.md
"""

import asyncio
import logging

import aiohttp

from moysklad import (
    LATE_HISTORY_DAYS, MS_BASE, PDZ_GRACE_DAYS, _cashflow_verdict, _now_msk,
    _overdue_fifo_calc, _to_date, get_headers, late_history_fifo, load_counterparty_attrs,
)

logger = logging.getLogger(__name__)

CREDIT_ENTITIES = ("paymentin", "cashin", "salesreturn", "counterpartyadjustment")
CASHFLOW_WINDOW_DAYS = 30


def group_agent_ids(db, agent_id: str) -> list:
    """Карточки того же клиента, первая – сама agent_id. Пусто, если карточка одна."""
    row = db.is_in_control_list(agent_id)
    if not row or not row.get("inn"):
        return []
    same = [r["agent_id"] for r in db.get_control_list()
            if r.get("group_key") == row.get("group_key") and r.get("inn") == row["inn"]
            and r["agent_id"] != agent_id]
    return [agent_id] + same if same else []


async def _load_card(session, agent_id: str) -> dict:
    async def _get(path, **params):
        for attempt in range(4):
            async with session.get(f"{MS_BASE}/{path}", headers=get_headers(), params=params) as r:
                if r.status == 200:
                    return await r.json()
                status = r.status
            if status != 429 and status < 500:
                break
            await asyncio.sleep(1.5 * (attempt + 1))
        raise RuntimeError(f"{path.split('/')[1]} {status}")

    async def _docs(entity):
        flt = f"agent={MS_BASE}/entity/counterparty/{agent_id};applicable=true"
        out, offset = [], 0
        while True:
            rows = (await _get(f"entity/{entity}", filter=flt, limit=1000,
                               offset=offset)).get("rows", []) or []
            out += [{"id": x.get("id"), "entity": entity, "moment": x.get("moment", ""),
                     "sum": (x.get("sum", 0) or 0) / 100} for x in rows]
            if len(rows) < 1000:
                return out
            offset += 1000

    attrs = await load_counterparty_attrs(agent_id)
    if attrs.get("_error"):
        raise RuntimeError("карточка не прочиталась")
    report = await _get(f"report/counterparty/{agent_id}")
    # по одному запросу: пачку МС отбивает лимитом одновременных (429)
    demands = await _docs("demand")
    credits = [await _docs(e) for e in CREDIT_ENTITIES]
    return {"agent_id": agent_id, "delay": int(attrs.get("days_delay") or 0),
            "balance": (report.get("balance", 0) or 0) / 100,
            "demands": demands, "credits": [c for part in credits for c in part]}


def group_finance(cards: list, today) -> dict:
    """Чистый расчёт по карточкам из _load_card. Первая – та, на которую заказ,
    её отсрочка и действует. Правила те же, что у одной карточки."""
    from datetime import timedelta
    balance = round(sum(c["balance"] for c in cards), 2)
    delay = cards[0]["delay"]
    demands = sorted((d for c in cards for d in c["demands"]), key=lambda d: d["moment"])
    credits = [x for c in cards for x in c["credits"]]

    fifo = _overdue_fifo_calc(
        [[_to_date(d["moment"]), d["sum"], d["id"]] for d in demands], balance, delay, today)
    days, debt = fifo[:2]
    red = debt > 0 and days > PDZ_GRACE_DAYS
    since = f"{today - timedelta(days=CASHFLOW_WINDOW_DAYS):%Y-%m-%d} 00:00:00"
    return {
        "balance": balance,
        "cards": [c["balance"] for c in cards],
        "fifo": fifo,      # (дни, сумма, ссылка, отгрузок) – формат снимка ПДЗ
        "overdue": {"color": "red" if red else "green", "days": days, "debt": debt},
        "late_history": late_history_fifo(
            [(_to_date(d["moment"]), d["sum"]) for d in demands],
            [(_to_date(c["moment"]), c["sum"]) for c in credits],
            balance, delay, today, today - timedelta(days=LATE_HISTORY_DAYS)),
        "cashflow": _cashflow_verdict(
            balance,
            [c for c in credits if c["entity"] in ("paymentin", "cashin") and c["moment"] >= since],
            sum(d["sum"] for d in demands if d["moment"] >= since),
            today, CASHFLOW_WINDOW_DAYS),
    }


async def compute_group_finance(agent_ids: list):
    """Общая картина по карточкам или None, если МС не отдал хоть одну:
    сумма без одной карточки хуже, чем честные цифры по своей."""
    try:
        cards = []
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
            for aid in agent_ids:      # по одной, чтобы не упереться в лимит запросов МС
                cards.append(await _load_card(session, aid))
        return group_finance(cards, _now_msk().date())
    except Exception as e:
        logger.warning(f"compute_group_finance({agent_ids[0][:8]}): {e!r}")
        return None


def debtor_groups(db) -> list:
    """Списки agent_id клиентов листа контроля, у которых карточек больше одной."""
    groups = {}
    for r in db.get_control_list():
        if r.get("inn"):
            groups.setdefault((r.get("group_key"), r["inn"]), []).append(r["agent_id"])
    return [ids for ids in groups.values() if len(ids) > 1]


async def apply_to_snapshot(db, rows: list) -> None:
    """Снимок ПДЗ: общая картина клиента – на карточке с наибольшим долгом, на
    остальных ноль, чтобы списки просрочек не показали её дважды. Правит rows на
    месте. Группа не посчиталась – её строки остаются как были."""
    for ids in debtor_groups(db):
        own = [r for r in rows if r.get("agent_id") in ids]
        debts = [r for r in own if (r.get("agent_balance") or 0) < 0]
        if not debts:
            continue
        main = min(debts, key=lambda r: r["agent_balance"])["agent_id"]
        group = await compute_group_finance([main] + [i for i in ids if i != main])
        if not group:
            continue
        for r in own:
            balance, fifo = ((group["balance"], group["fifo"]) if r["agent_id"] == main
                             else (0.0, (0, 0.0, None, 0)))
            r["agent_balance"] = balance
            (r["overdue_fifo_days"], r["overdue_fifo_amount"],
             r["overdue_fifo_url"], r["overdue_fifo_count"]) = fifo
        logger.info(f"apply_to_snapshot: {main[:8]} – карточек {len(ids)}, вместе "
                    f"{group['balance']:.2f}, просрочка {group['fifo'][:2]}")


def format_group_line(group: dict) -> str:
    """Строка под долгом: что на какой карточке (нулевые не показываем) или
    предупреждение, что общая картина не посчиталась."""
    if group.get("failed"):
        return "🟡 У клиента несколько карточек, вместе не посчиталось – цифры только по этой"
    parts = []
    for b in group["cards"]:
        if abs(b) >= 1:
            parts.append(f"{'долг' if b < 0 else 'переплата'} " + f"{abs(b):,.0f}".replace(",", " "))
    return "🔗 Все карточки клиента вместе" + (f": {', '.join(parts)}" if parts else "")
