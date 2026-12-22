"""
Посредник для агента Руслана: окупаемость рекламы (просьба Руслана 22.12.2026).

Сайт-лиды за период → клиент в МойСкладе (по ИНН компании amoCRM, иначе по
телефону контакта) → отгрузки после заявки: первая и повторные.

Наружу – обезличенно: без номера сделки, названия, ИНН, телефона. На строку –
месяц заявки, реклама или нет, ОПТ/ХОРЕКА, был ли клиентом раньше, через
сколько дней первая отгрузка, число отгрузок и суммы. Плюс итог с расходом
Директа за тот же период.
"""

import asyncio
import re
from datetime import date, datetime, timedelta

import aiohttp

import ads_gate_chats as gc
import direct_report as dr
import moysklad as ms
from ads_gate import LEAD_ENUMS, GateError, _enum, _today, campaigns

MAX_DAYS = 184
INN_FIELDS = (2239731, 2246705)
PHONE = "PHONE"


async def _amo_all(s, path: str, params: dict, key: str) -> list[dict]:
    out, page = [], 1
    while True:
        d = await dr.amo_get(s, path, {**params, "limit": 250, "page": page})
        chunk = (d.get("_embedded") or {}).get(key) or []
        out += chunk
        if len(chunk) < 250:
            return out
        page += 1


def _inn(entity: dict) -> str:
    return next((i for f in INN_FIELDS for v in gc._field(entity, f)
                 if len(i := re.sub(r"\D", "", v.split(".")[0])) in (10, 12)), "")


def _phones(contact: dict) -> list[str]:
    out = []
    for c in contact.get("custom_fields_values") or []:
        if c.get("field_code") == PHONE:
            out += [d[-10:] for v in c.get("values") or []
                    if len(d := re.sub(r"\D", "", str(v.get("value")))) >= 10]
    return out


async def _ms(s, path: str, params: dict) -> dict:
    for attempt in range(4):
        async with s.get(ms.MS_BASE + path, headers=ms.get_headers(), params=params) as r:
            if r.status == 200:
                return await r.json()
            if r.status == 429:
                await asyncio.sleep(1 + attempt)
                continue
            raise GateError(502, "МойСклад не ответил, повторите позже")
    raise GateError(502, "МойСклад занят, повторите позже")


async def _agents(s, inn: str, phones: list[str]) -> list[str]:
    """href контрагентов МС: по ИНН; нет ИНН – по телефону (сверка последних 10 цифр)."""
    if inn:
        rows = (await _ms(s, "/entity/counterparty", {"filter": f"inn={inn}", "limit": 50}))["rows"]
        if rows:
            return [r["meta"]["href"] for r in rows]
    found = []
    for p in phones[:3]:
        rows = (await _ms(s, "/entity/counterparty", {"search": p, "limit": 20}))["rows"]
        found += [r["meta"]["href"] for r in rows
                  if p in re.sub(r"\D", "", r.get("phone") or "")]
    return list(dict.fromkeys(found))


async def _demands(s, agents: list[str]) -> list[tuple[datetime, float]]:
    out = []
    for a in agents:
        rows = (await _ms(s, "/entity/demand", {
            "filter": f"agent={a};applicable=true", "order": "moment,asc", "limit": 1000}))["rows"]
        out += [(datetime.fromisoformat(r["moment"][:19]), r.get("sum", 0) / 100) for r in rows]
    return sorted(out)


async def shipments(d_from: date, d_to: date) -> dict:
    ts_from = int(datetime.combine(d_from, datetime.min.time(), dr.MSK).timestamp())
    ts_to = int(datetime.combine(d_to + timedelta(days=1), datetime.min.time(), dr.MSK).timestamp()) - 1
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as s:
        leads = [l for l in await _amo_all(s, "/leads", {
            "filter[pipeline_id][]": list(dr.PIPELINES), "with": "contacts",
            "filter[created_at][from]": ts_from, "filter[created_at][to]": ts_to}, "leads")
            if dr.is_site_lead(l)]
        emb = lambda l, k: [x["id"] for x in (l.get("_embedded") or {}).get(k) or []]
        co_ids = sorted({i for l in leads for i in emb(l, "companies")})
        ct_ids = sorted({i for l in leads for i in emb(l, "contacts")})
        companies, contacts = {}, {}
        for i in range(0, len(co_ids), 50):
            for c in await _amo_all(s, "/companies", {"filter[id][]": co_ids[i:i + 50]}, "companies"):
                companies[c["id"]] = c
        for i in range(0, len(ct_ids), 50):
            for c in await _amo_all(s, "/contacts", {"filter[id][]": ct_ids[i:i + 50],
                                                    "with": "companies"}, "contacts"):
                contacts[c["id"]] = c

        rows, seen = [], set()
        for l in sorted(leads, key=lambda l: l["created_at"]):
            cts = [contacts[i] for i in emb(l, "contacts") if i in contacts]
            cos = emb(l, "companies") + [x["id"] for c in cts
                                         for x in (c.get("_embedded") or {}).get("companies") or []]
            inn = next((i for c in cos if (i := _inn(companies.get(c) or {}))), "")
            phones = [p for c in cts for p in _phones(c)]
            agents = await _agents(s, inn, phones) if inn or phones else []
            # Один клиент оставил несколько заявок – считаем по первой.
            key = tuple(sorted(agents))
            if agents and key in seen:
                continue
            if agents:
                seen.add(key)
            created = datetime.fromtimestamp(l["created_at"], dr.MSK).replace(tzinfo=None)
            ds = await _demands(s, agents) if agents else []
            before = [d for d in ds if d[0] < created]
            after = [d for d in ds if d[0] >= created]
            rows.append({
                "month": created.strftime("%Y-%m"),
                "from_direct": bool(dr._cf(l, "yclid")),
                "segment": _enum(l, LEAD_ENUMS["segment"]),
                "found_in_ms": bool(agents), "by": "inn" if inn and agents else ("phone" if agents else None),
                "was_client_before": bool(before),
                "first_after_days": (after[0][0] - created).days if after else None,
                "shipments": len(after),
                "first_rub": round(after[0][1]) if after else 0,
                "repeat_rub": round(sum(x[1] for x in after[1:])),
            })

    def total(rs):
        new = [r for r in rs if r["shipments"] and not r["was_client_before"]]
        return {"leads": len(rs), "found_in_ms": sum(r["found_in_ms"] for r in rs),
                "new_buyers": len(new),
                "repeat_buyers": sum(r["shipments"] > 1 for r in new),
                "old_clients": sum(r["was_client_before"] for r in rs),
                "first_rub": sum(r["first_rub"] for r in new),
                "repeat_rub": sum(r["repeat_rub"] for r in new),
                "old_clients_rub": sum(r["first_rub"] + r["repeat_rub"] for r in rs if r["was_client_before"])}

    cost = (await campaigns(d_from, min(d_to, _today())))["campaigns"]
    spend = round(sum(c["cost_rub"] for c in cost.values()))
    direct = total([r for r in rows if r["from_direct"]])
    return {"from": d_from.isoformat(), "to": d_to.isoformat(),
            "note": "Суммы отгрузок МС с НДС, проведённые, после заявки; возвраты не вычтены. "
                    "Клиент ищется по ИНН компании amoCRM, без ИНН – по телефону. "
                    "Повторная заявка того же клиента не считается.",
            "direct_spend_rub": spend,
            "direct": direct,
            "direct_payback": round((direct["first_rub"] + direct["repeat_rub"]) / spend, 2) if spend else None,
            "other_site": total([r for r in rows if not r["from_direct"]]),
            "rows": rows}


HELP = {"GET /ads-gate/shipments?from=&to=":
        f"окупаемость: сайт-лиды за период (до {MAX_DAYS} дней, по умолчанию 90) → первые и повторные "
        "отгрузки, расход Директа; обезличенно, без номеров сделок"}


def routes(db) -> list:
    from ads_gate import _cached

    async def r_shipments(request):
        q = request.query
        try:
            d_to = date.fromisoformat(q["to"]) if q.get("to") else _today()
            d_from = date.fromisoformat(q["from"]) if q.get("from") else d_to - timedelta(days=89)
        except ValueError:
            raise GateError(400, "from/to: ГГГГ-ММ-ДД")
        if not 0 <= (d_to - d_from).days < MAX_DAYS or d_to > _today():
            raise GateError(400, f"период до {MAX_DAYS} дней, не в будущем")
        return await _cached(f"ship{d_from}{d_to}", lambda: shipments(d_from, d_to))

    return [("GET", "/ads-gate/shipments", "shipments", r_shipments)]
