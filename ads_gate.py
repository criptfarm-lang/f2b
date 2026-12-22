"""
Посредник для ИИ-агента Руслана Белова (доработка №55). Здесь – ключ, журнал,
лимиты и чтение; правки рекламы и планка бюджета – в ads_gate_write.py.

Агент ходит сюда по HTTPS со своим ключом и видит статистику Директа и
обезличенные сайт-лиды. Логинов в Директ, amoCRM и базу у него нет.

Что здесь принципиально:
  – наружу уходят только перечисленные поля. Имя сделки, контакты, организация,
    примечания и переписка не отдаются совсем: это свободный текст, в нём бывают
    ФИО и телефоны, а регуляркой их надёжно не вычистить;
  – нет запроса «дай всё»: лиды только свежие и только с сайта;
  – перебор лидов сверх дневного лимита закрывает ключ и пишет собственнику;
  – каждый запрос в журнале; без записи в журнал ответа нет.

Ключ выдаёт и закрывает собственник в личке: /ads_gate key | off | log.
В базе хранится только хеш ключа. Пока ключ не выдан, всё отвечает 403.
План: plans/2026-12-11-реклама-руслану-через-шлюз.md (репо «второй мозг»).
"""

import hashlib
import logging
import secrets
import time
from datetime import date, datetime, timedelta

import aiohttp
from telegram.ext import CommandHandler, filters

import direct_report as dr

logger = logging.getLogger(__name__)

MONTH_BUDGET_RUB = 40_000      # решение собственника 14.12.2026, не увеличиваем
MAX_STAT_DAYS = 92
MAX_LEAD_AGE_DAYS = 30
LIMIT_PER_HOUR = 60
LIMIT_LEADS_PER_DAY = 40       # разных карточек в сутки, дальше ключ закрывается
CACHE_SEC = 600
# Поля сделки, которые можно отдавать: метки рекламы, без данных клиента.
LEAD_FIELDS = ("utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term")
# Поля-списки amoCRM: значения только из готовых вариантов, свободного текста нет.
LEAD_ENUMS = {"objections": 2246177, "segment": 2226263}


def _enum(lead: dict, field_id: int) -> list[str]:
    for c in lead.get("custom_fields_values") or []:
        if c.get("field_id") == field_id:
            return [v["value"] for v in c.get("values") or [] if v.get("enum_id")]
    return []

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads_gate_keys (
    id          SERIAL PRIMARY KEY,
    key_hash    TEXT NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at   TIMESTAMPTZ,
    close_reason TEXT
);
CREATE TABLE IF NOT EXISTS ads_gate_log (
    id          BIGSERIAL PRIMARY KEY,
    at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    key_id      INTEGER NOT NULL,
    action      TEXT NOT NULL,
    lead_id     BIGINT,
    params      TEXT
);
CREATE INDEX IF NOT EXISTS ads_gate_log_key_at ON ads_gate_log (key_id, at);
"""

_cache: dict[str, tuple[float, dict]] = {}


class GateError(Exception):
    def __init__(self, status: int, text: str):
        super().__init__(text)
        self.status, self.text = status, text


def ensure_schema(db):
    db._execute(SCHEMA)


def _hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


# ─── Ключ и лимиты ────────────────────────────────────────────────────────────

def issue_key(db) -> str:
    """Новый ключ; прежние закрываются."""
    close_keys(db, "выдан новый ключ")
    key = secrets.token_urlsafe(32)
    db._execute("INSERT INTO ads_gate_keys (key_hash) VALUES (%s)", (_hash(key),))
    return key


def close_keys(db, reason: str):
    db._execute("UPDATE ads_gate_keys SET closed_at=now(), close_reason=%s "
                "WHERE closed_at IS NULL", (reason,))


def authorize(db, header: str) -> int:
    key = header[7:].strip() if header.startswith("Bearer ") else ""
    row = db._fetchone("SELECT id FROM ads_gate_keys WHERE key_hash=%s AND closed_at IS NULL",
                       (_hash(key),)) if key else None
    if not row:
        raise GateError(403, "нет доступа")
    return row["id"]


def charge(db, key_id: int, action: str, params: str = "", lead_id: int | None = None) -> bool:
    """Пишет запрос в журнал и проверяет лимиты. True – ключ закрыт за перебор лидов."""
    db._execute("INSERT INTO ads_gate_log (key_id, action, lead_id, params) VALUES (%s,%s,%s,%s)",
                (key_id, action, lead_id, params[:300]))
    n = db._fetchone("SELECT count(*) AS n FROM ads_gate_log WHERE key_id=%s "
                     "AND at > now() - interval '1 hour'", (key_id,))["n"]
    if n > LIMIT_PER_HOUR:
        raise GateError(429, f"не больше {LIMIT_PER_HOUR} запросов в час")
    if lead_id is None:
        return False
    n = db._fetchone("SELECT count(DISTINCT lead_id) AS n FROM ads_gate_log WHERE key_id=%s "
                     "AND at > now() - interval '1 day'", (key_id,))["n"]
    if n > LIMIT_LEADS_PER_DAY:
        close_keys(db, "перебор лидов")
        return True
    return False


# ─── Данные ───────────────────────────────────────────────────────────────────

async def _cached(name: str, make):
    hit = _cache.get(name)
    if hit and time.monotonic() - hit[0] < CACHE_SEC:
        return hit[1]
    data = await make()
    for k in [k for k, v in _cache.items() if time.monotonic() - v[0] >= CACHE_SEC]:
        del _cache[k]
    _cache[name] = (time.monotonic(), data)
    return data


def _today() -> date:
    return datetime.now(dr.MSK).date()


def _period(query) -> tuple[date, date]:
    today = _today()
    try:
        d_to = date.fromisoformat(query.get("to") or (today - timedelta(days=1)).isoformat())
        d_from = date.fromisoformat(query.get("from") or (d_to - timedelta(days=6)).isoformat())
    except ValueError:
        raise GateError(400, "даты в виде ГГГГ-ММ-ДД")
    if d_from > d_to or d_to > today or (d_to - d_from).days >= MAX_STAT_DAYS:
        raise GateError(400, f"период до {MAX_STAT_DAYS} дней, не позже сегодня")
    return d_from, d_to


def _money(m: dict) -> dict:
    d = dr.derive(m)
    return {"name": d["name"], "impressions": d["imp"], "clicks": d["clk"],
            "cost_rub": round(d["cost"], 2), "conversions": d["conv"],
            "ctr_pct": round(d["ctr"], 2), "avg_cpc_rub": round(d["avg_cpc"], 2),
            "cpa_rub": round(d["cpa"], 2) if d["cpa"] is not None else None}


_FIELDS = ["Date", "CampaignId", "CampaignName", "Impressions", "Clicks", "Cost", "Conversions"]


async def campaigns(d_from: date, d_to: date) -> dict:
    async with aiohttp.ClientSession() as s:
        tsv = await dr.fetch_report_tsv(s, d_from.isoformat(), d_to.isoformat(),
                                        _FIELDS, "gate")
    return {"from": d_from.isoformat(), "to": d_to.isoformat(),
            "campaigns": {cid: _money(m) for cid, m in dr.aggregate(tsv).items()}}


async def budget() -> dict:
    today = _today()
    month = await campaigns(today.replace(day=1), today)
    async with aiohttp.ClientSession() as s:
        bal = await dr.fetch_balance(s)
    spent = sum(c["cost_rub"] for c in month["campaigns"].values())
    return {"month": f"{today:%Y-%m}", "limit_rub": MONTH_BUDGET_RUB,
            "spent_rub": round(spent, 2),
            "left_rub": round(MONTH_BUDGET_RUB - spent, 2),
            "balance_rub": bal["amount"]}


async def _statuses(s) -> dict:
    out = {}
    for pid in dr.PIPELINES:
        raw = await dr.amo_get(s, f"/leads/pipelines/{pid}", {})
        out.update({x["id"]: x["name"] for x in raw.get("_embedded", {}).get("statuses", [])})
    out[dr.STATUS_WON], out[dr.STATUS_LOST] = "Реализовано", "Не реализовано"
    return out


def public_lead(lead: dict, statuses: dict) -> dict:
    """Единственное место, где сделка превращается в ответ. Только перечисленное."""
    tags = lead.get("_embedded", {}).get("tags") or []
    return {
        "id": lead["id"],
        "created": datetime.fromtimestamp(lead["created_at"], dr.MSK).isoformat(timespec="minutes"),
        "stage": statuses.get(lead["status_id"], "?"),
        "form": [dr.TAG_IDS[t["id"]] for t in tags if t.get("id") in dr.TAG_IDS],
        "from_direct": bool(dr._cf(lead, "yclid")),
        "marks": {f: v for f in LEAD_FIELDS if (v := dr._cf(lead, f))},
        **{k: _enum(lead, fid) for k, fid in LEAD_ENUMS.items()},
    }


def _allowed(lead: dict) -> bool:
    age = time.time() - (lead.get("created_at") or 0)
    return (lead.get("pipeline_id") in dr.PIPELINES and dr.is_site_lead(lead)
            and age <= MAX_LEAD_AGE_DAYS * 86400)


async def leads(days: int) -> dict:
    """Номера и этапы свежих лидов; подробности – по одному."""
    found, page = [], 1
    async with aiohttp.ClientSession() as s:
        st = await _statuses(s)
        while True:
            d = await dr.amo_get(s, "/leads", {
                "filter[pipeline_id][]": list(dr.PIPELINES),
                "filter[created_at][from]": int(time.time()) - days * 86400,
                "limit": 250, "page": page})
            chunk = d.get("_embedded", {}).get("leads", [])
            found += [l for l in chunk if _allowed(l)]
            if len(chunk) < 250:
                break
            page += 1
    found.sort(key=lambda l: -l["created_at"])
    return {"days": days, "total": len(found),
            "leads": [{k: p[k] for k in ("id", "created", "stage", "from_direct")}
                      for p in (public_lead(l, st) for l in found)]}


async def lead(lead_id: int) -> dict:
    async with aiohttp.ClientSession() as s:
        raw = await dr.amo_get(s, f"/leads/{lead_id}", {})
        # Чужая, старая и несуществующая сделка отвечают одинаково.
        if not raw or not _allowed(raw):
            raise GateError(404, "нет такого свежего лида с сайта")
        return public_lead(raw, await _statuses(s))


async def weekly() -> dict:
    today = _today()
    cur = (today - timedelta(days=7), today - timedelta(days=1))
    prev = (today - timedelta(days=14), today - timedelta(days=8))
    ls = await leads(7)
    stages: dict[str, int] = {}
    for l in ls["leads"]:
        stages[l["stage"]] = stages.get(l["stage"], 0) + 1
    return {"current": await campaigns(*cur), "previous": await campaigns(*prev),
            "budget": await budget(),
            "site_leads": {"days": 7, "total": ls["total"],
                           "from_direct": sum(l["from_direct"] for l in ls["leads"]),
                           "by_stage": stages}}


HELP = {
    "GET /ads-gate/campaigns?from=ГГГГ-ММ-ДД&to=ГГГГ-ММ-ДД": "статистика кампаний, по умолчанию 7 дней",
    "GET /ads-gate/budget": "лимит месяца, потрачено, остаток, баланс",
    "GET /ads-gate/leads?days=7": f"номера и этапы лидов с сайта, до {MAX_LEAD_AGE_DAYS} дней",
    "GET /ads-gate/lead/{id}": "один лид: этап, метки рекламы, тип возражения, ОПТ/ХОРЕКА; без контактов",
    "GET /ads-gate/weekly": "неделя к прошлой неделе, бюджет и лиды",
    "limits": f"{LIMIT_PER_HOUR} запросов в час, {LIMIT_LEADS_PER_DAY} карточек лидов в сутки; "
              "перебор карточек закрывает ключ",
}


# ─── HTTP и команда собственника ──────────────────────────────────────────────

def add_routes(web_app, db, bot, owner_id: int):
    from aiohttp import web

    def route(action, make):
        async def handler(request):
            try:
                key_id = authorize(db, request.headers.get("Authorization", ""))
                lead_id = request.match_info.get("id")
                lead_id = int(lead_id) if lead_id else None
                if charge(db, key_id, action, request.query_string, lead_id):
                    try:
                        await bot.send_message(
                            owner_id, "Агент Руслана запросил слишком много лидов за сутки. "
                                      "Ключ закрыт. Новый: /ads_gate key")
                    except Exception as e:
                        logger.exception(f"ads_gate: собственнику не ушло: {e}")
                    raise GateError(403, "ключ закрыт: слишком много лидов")
                return web.json_response(await make(request))
            except GateError as e:
                return web.json_response({"error": e.text}, status=e.status)
            except Exception as e:
                # Текст ошибки Директа/amoCRM наружу не отдаём.
                logger.exception(f"ads_gate {action}: {e}")
                return web.json_response({"error": "источник данных не ответил"}, status=502)
        return handler

    import ads_gate_chats as gc
    import ads_gate_offers as go
    import ads_gate_prices as gp
    import ads_gate_metrika as gm
    import ads_gate_roi as gr
    import ads_gate_write as gw

    async def r_help(request):
        return {**HELP, **gw.HELP, **gr.HELP, **gm.HELP, **gc.HELP, **gp.HELP, **go.HELP}

    async def r_campaigns(request):
        a, b = _period(request.query)
        return await _cached(f"c{a}{b}", lambda: campaigns(a, b))

    async def r_budget(request):
        return await _cached("budget", budget)

    async def r_leads(request):
        try:
            days = int(request.query.get("days") or 7)
        except ValueError:
            days = 0
        if not 1 <= days <= MAX_LEAD_AGE_DAYS:
            raise GateError(400, f"days от 1 до {MAX_LEAD_AGE_DAYS}")
        return await _cached(f"l{days}", lambda: leads(days))

    async def r_lead(request):
        return await lead(int(request.match_info["id"]))

    async def r_weekly(request):
        return await _cached("weekly", weekly)

    add = web_app.router.add_get
    add("/ads-gate", route("help", r_help))
    add("/ads-gate/campaigns", route("campaigns", r_campaigns))
    add("/ads-gate/budget", route("budget", r_budget))
    add("/ads-gate/leads", route("leads", r_leads))
    add(r"/ads-gate/lead/{id:\d{1,12}}", route("lead", r_lead))
    add("/ads-gate/weekly", route("weekly", r_weekly))
    for method, path, action, fn in gw.routes(db, bot, owner_id) + gr.routes(db) + gm.routes(db) + gc.routes(db) + gp.routes(db) + go.routes(db, bot, owner_id):
        web_app.router.add_route(method, path, route(action, fn))


def register(app, db, owner_id: int):
    async def cmd(update, context):
        msg = update.effective_message
        arg = (context.args or [""])[0].lower()
        if arg == "key":
            await msg.reply_text(f"Новый ключ для агента Руслана, показываю один раз:\n{issue_key(db)}")
        elif arg == "off":
            close_keys(db, "закрыл собственник")
            await msg.reply_text("Доступ агента Руслана закрыт.")
        elif arg == "undo" and len(context.args) > 1 and context.args[1].isdigit():
            try:
                await gw.undo(db, int(context.args[1]), "owner")
                await msg.reply_text("Откатил.")
            except GateError as e:
                await msg.reply_text(e.text)
        elif arg == "edits":
            rows = db._fetchall(
                "SELECT id, at AT TIME ZONE 'Europe/Moscow' AS at, actor, action, why, undone_at "
                "FROM ads_gate_changes WHERE status='done' ORDER BY id DESC LIMIT 20")
            await msg.reply_text("\n".join(
                f"{r['id']}. {r['at']:%d.%m %H:%M} {r['action']} – {r['why'][:120]}"
                + (" (откачено)" if r["undone_at"] else "") for r in rows) or "Правок не было.")
        elif arg == "log":
            rows = db._fetchall(
                "SELECT action, count(*) AS n, max(at) AT TIME ZONE 'Europe/Moscow' AS last "
                "FROM ads_gate_log WHERE at > now() - interval '7 days' GROUP BY action ORDER BY n DESC")
            await msg.reply_text("\n".join(
                f"{r['action']}: {r['n']}, последний {r['last']:%d.%m %H:%M}" for r in rows)
                or "За 7 дней запросов не было.")
        else:
            on = db._fetchone("SELECT created_at FROM ads_gate_keys WHERE closed_at IS NULL")
            await msg.reply_text(("Доступ открыт." if on else "Доступ закрыт.")
                                 + "\n/ads_gate key – новый ключ\n/ads_gate off – закрыть"
                                   "\n/ads_gate edits – последние правки"
                                   "\n/ads_gate undo N – откатить правку"
                                   "\n/ads_gate log – запросы за неделю")

    app.add_handler(CommandHandler(
        "ads_gate", cmd, filters=filters.ChatType.PRIVATE & filters.User(user_id=owner_id)))
    import ads_gate_write as gw
    try:
        ensure_schema(db)
        gw.ensure_schema(db)
    except Exception as e:
        logger.exception(f"ads_gate: ensure_schema упал: {e}")

    try:
        import ads_gate_offers as go
        go.register(app, db, owner_id)
    except Exception as e:
        logger.exception(f"ads_gate: предложения не подключились: {e}")

    async def _guard(context):
        try:
            await gw.guard(db, app.bot, owner_id)
        except Exception as e:
            logger.exception(f"ads_gate: сторож бюджета упал: {e}")

    app.job_queue.run_repeating(_guard, interval=1800, first=120)
    logger.info("ads_gate: команда зарегистрирована")
