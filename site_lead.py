"""
Приём заявок с собственной формы сайта f2b.group (вместо форм amoCRM).
План «второго мозга»: plans/2026-12-23-приём-заявок-с-формы-сайта.md.

POST https://bot.f2b.group/api/site-lead, заголовок X-Api-Key (env SITE_LEAD_KEY).
Тело: form ("price" | "request"), company, phone, email, pd_consent (true), ad_consent,
page_url, utm_*, yclid, ym_client_id. Ответ 200 {"ok": true} – заявка сохранена в базе.

Заявка сначала пишется в site_leads, потом в amo: контакт ищем по телефону (как формы amo),
есть открытая сделка в «Привлечении» – примечание и тег в неё, иначе новая сделка
с тегом «сайт» / «сайт заявка». Согласия – тем же site_consent.apply.
Не дошло до amo – повтор раз в 2 минуты (register).
Компания на «ТЕСТ» – проверка разработчиков сайта: в базу пишем, в amo не отправляем.
"""

import hmac
import json
import logging
import os
import re
import time

from aiohttp import web

import site_consent as sc

logger = logging.getLogger(__name__)

PIPELINE = 10873622
TAG = {"price": 782551, "request": 782507}   # теги «сайт», «сайт заявка» (новые через API создать нельзя)
FORM_NAME = {"price": "Получить прайс", "request": "Заявка"}
ORIGINS = {"https://f2b.group", "https://www.f2b.group"}
RATE_N, RATE_WIN = 5, 600        # с одного адреса – 5 заявок за 10 минут
F_PHONE, F_EMAIL = 2161179, 2161181
UTM_TRACK = {"utm_source": 2161193, "utm_medium": 2161189, "utm_campaign": 2161191,
             "utm_content": 2161187, "utm_term": 2161195, "yclid": 2161221, "ym_client_id": 2161215}
UTM_TEXT = {"utm_source": 2246681, "utm_medium": 2246683, "utm_campaign": 2246685,
            "utm_content": 2246687, "utm_term": 2246689}
STR_FIELDS = ("page_url", "utm_source", "utm_medium", "utm_campaign", "utm_content",
              "utm_term", "yclid", "ym_client_id")

SCHEMA = """
CREATE TABLE IF NOT EXISTS site_leads (
    id          BIGSERIAL PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    form        TEXT NOT NULL,
    company     TEXT NOT NULL,
    phone       TEXT NOT NULL,
    email       TEXT NOT NULL,
    ad_consent  BOOLEAN NOT NULL,
    extra       JSONB NOT NULL DEFAULT '{}',
    ip          TEXT,
    test        BOOLEAN NOT NULL DEFAULT false,
    lead_id     BIGINT,
    contact_id  BIGINT,
    tries       INT NOT NULL DEFAULT 0,
    error       TEXT
);
"""

_hits: dict[str, list[float]] = {}


def _phone(v: str) -> str | None:
    d = re.sub(r"\D", "", v or "")
    if len(d) == 10:
        d = "7" + d
    if len(d) == 11 and d[0] in "78":
        return "+7" + d[1:]
    return None


def _email(v: str) -> str | None:
    v = (v or "").strip()
    return v if re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", v) and len(v) <= 200 else None


def validate(b: dict) -> tuple[dict | None, str | None]:
    if not isinstance(b, dict):
        return None, "тело запроса – не объект JSON"
    form = b.get("form")
    if form not in TAG:
        return None, "form: нужно price или request"
    company = str(b.get("company") or "").strip()[:200]
    if not company:
        return None, "company: не заполнено"
    phone = _phone(str(b.get("phone") or ""))
    if not phone:
        return None, "phone: нужен российский номер +7XXXXXXXXXX"
    email = _email(str(b.get("email") or ""))
    if not email:
        return None, "email: неверный формат"
    if b.get("pd_consent") is not True:
        return None, "pd_consent: нет согласия на обработку персональных данных"
    extra = {k: str(b.get(k) or "").strip()[:500] for k in STR_FIELDS}
    return {"form": form, "company": company, "phone": phone, "email": email,
            "ad_consent": b.get("ad_consent") is True, "extra": extra}, None


def _rate_ok(ip: str) -> bool:
    now = time.time()
    h = [t for t in _hits.get(ip, []) if now - t < RATE_WIN]
    if len(h) >= RATE_N:
        _hits[ip] = h
        return False
    h.append(now)
    _hits[ip] = h
    if len(_hits) > 5000:
        for k in [k for k, v in _hits.items() if not v or now - v[-1] > RATE_WIN]:
            _hits.pop(k, None)
    return True


# ─── amo ──────────────────────────────────────────────────────────────────────

async def _find_contact(phone: str) -> dict | None:
    d = await sc._req("GET", "/contacts", {"query": phone[2:], "with": "leads", "limit": 50})
    digits = phone[2:]
    for c in ((d or {}).get("_embedded") or {}).get("contacts") or []:
        for f in c.get("custom_fields_values") or []:
            if f["field_id"] == F_PHONE and any(re.sub(r"\D", "", v.get("value", ""))[-10:] == digits
                                                for v in f.get("values") or []):
                return c
    return None


def _note(row: dict) -> str:
    x = row["extra"]
    utm = ", ".join(f"{k}={x[k]}" for k in STR_FIELDS[1:] if x.get(k))
    return (f"Заявка с формы сайта f2b.group (свой приёмник)\nФорма: {FORM_NAME[row['form']]}\n"
            f"Компания: {row['company']}\nТелефон: {row['phone']}\nE-mail: {row['email']}\n"
            f"Страница: {x.get('page_url') or '—'}" + (f"\nМетки: {utm}" if utm else ""))


async def push(db, row: dict) -> int:
    """Отправляет заявку в amo, возвращает id сделки."""
    x = row["extra"]
    boxes = [{"field_id": sc.F_TERMS, "values": [{"value": True}]},
             {"field_id": sc.F_AD_BOX, "values": [{"value": bool(row["ad_consent"])}]}]
    contact = await _find_contact(row["phone"])
    if contact:
        cid = contact["id"]
        have = {v.get("value", "").lower() for f in contact.get("custom_fields_values") or []
                if f["field_id"] == F_EMAIL for v in f.get("values") or []}
        fields = list(boxes)
        if row["email"].lower() not in have:
            old = [{"value": v, "enum_code": "WORK"} for v in have if v]
            fields.append({"field_id": F_EMAIL, "values": old + [{"value": row["email"], "enum_code": "WORK"}]})
        await sc._req("PATCH", f"/contacts/{cid}", json={"custom_fields_values": fields})
    else:
        r = await sc._req("POST", "/contacts", json=[{
            "name": row["company"],
            "custom_fields_values": boxes + [
                {"field_id": F_PHONE, "values": [{"value": row["phone"], "enum_code": "WORK"}]},
                {"field_id": F_EMAIL, "values": [{"value": row["email"], "enum_code": "WORK"}]}]}])
        cid = r["_embedded"]["contacts"][0]["id"]

    # Открытая сделка в «Привлечении» – туда, как делают формы amo (без дубля).
    lead_id = None
    for l in ((contact or {}).get("_embedded") or {}).get("leads") or []:
        full = await sc._lead(l["id"])
        if full.get("pipeline_id") == PIPELINE and full.get("status_id") not in (142, 143):
            lead_id = full["id"]
            tags = [{"id": t["id"]} for t in (full.get("_embedded") or {}).get("tags") or []]
            await sc._req("PATCH", f"/leads/{lead_id}",
                          json={"_embedded": {"tags": tags + [{"id": TAG[row["form"]]}]}})
            break
    if not lead_id:
        cf = [{"field_id": fid, "values": [{"value": x[k]}]} for k, fid in {**UTM_TRACK, **UTM_TEXT}.items() if x.get(k)]
        r = await sc._req("POST", "/leads", json=[{
            "name": f"{row['company']} – сайт, {FORM_NAME[row['form']].lower()}",
            "pipeline_id": PIPELINE,
            "custom_fields_values": cf or None,
            "_embedded": {"tags": [{"id": TAG[row["form"]]}], "contacts": [{"id": cid, "is_main": True}]}}])
        lead_id = r["_embedded"]["leads"][0]["id"]
    await sc._req("POST", f"/leads/{lead_id}/notes",
                  json=[{"note_type": "common", "params": {"text": _note(row)}}])
    lead = await sc._lead(lead_id)
    contact = await sc._contact(cid)
    await sc.apply(db, contact, lead, int(row["created_at"].timestamp()))
    db._execute("UPDATE site_leads SET lead_id=%s, contact_id=%s, error=NULL WHERE id=%s",
                (lead_id, cid, row["id"]))
    logger.info(f"site_lead: заявка {row['id']} → сделка {lead_id}, контакт {cid}")
    return lead_id


async def process(db, lead_row_id: int):
    row = db._fetchone("SELECT * FROM site_leads WHERE id=%s", (lead_row_id,))
    if not row or row["lead_id"] or row["test"]:
        return
    if isinstance(row["extra"], str):
        row["extra"] = json.loads(row["extra"])
    try:
        await push(db, row)
    except Exception as e:
        logger.exception(f"site_lead: заявка {lead_row_id} не ушла в amo: {e}")
        db._execute("UPDATE site_leads SET tries=tries+1, error=%s WHERE id=%s", (str(e)[:500], lead_row_id))


# ─── HTTP ─────────────────────────────────────────────────────────────────────

def add_routes(web_app, db):
    import asyncio
    db._execute(SCHEMA)
    key = os.getenv("SITE_LEAD_KEY", "")

    def _cors(request, resp):
        o = request.headers.get("Origin", "")
        if o in ORIGINS:
            resp.headers["Access-Control-Allow-Origin"] = o
            resp.headers["Vary"] = "Origin"
            resp.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
            resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Api-Key"
            resp.headers["Access-Control-Max-Age"] = "86400"
        return resp

    def _json(request, data, status=200):
        return _cors(request, web.json_response(
            data, status=status, dumps=lambda o: json.dumps(o, ensure_ascii=False)))

    async def options(request):
        return _cors(request, web.Response(status=204))

    async def post(request):
        o = request.headers.get("Origin")
        if o and o not in ORIGINS:
            return _json(request, {"ok": False, "error": "origin not allowed"}, 403)
        if not key or not hmac.compare_digest(request.headers.get("X-Api-Key", ""), key):
            return _json(request, {"ok": False, "error": "unauthorized"}, 401)
        ip = (request.headers.get("X-Forwarded-For") or request.remote or "").split(",")[0].strip()
        if not _rate_ok(ip):
            return _json(request, {"ok": False, "error": "too many requests"}, 429)
        try:
            body = await request.json()
        except Exception:
            return _json(request, {"ok": False, "error": "тело запроса – не JSON"}, 400)
        v, err = validate(body)
        if err:
            return _json(request, {"ok": False, "error": err}, 400)
        test = v["company"].upper().startswith("ТЕСТ")
        try:
            r = db._fetchone(
                "INSERT INTO site_leads (form, company, phone, email, ad_consent, extra, ip, test) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
                (v["form"], v["company"], v["phone"], v["email"], v["ad_consent"],
                 json.dumps(v["extra"], ensure_ascii=False), ip, test))
        except Exception as e:
            logger.exception(f"site_lead: не записалась в базу: {e}")
            return _json(request, {"ok": False, "error": "server error"}, 500)
        if not test:
            asyncio.create_task(process(db, r["id"]))
        return _json(request, {"ok": True})

    web_app.router.add_route("OPTIONS", "/api/site-lead", options)
    web_app.router.add_post("/api/site-lead", post)
    logger.info(f"site_lead: /api/site-lead подключён, ключ {'есть' if key else 'НЕ ЗАДАН'}")


def register(app, db):
    async def _retry(context):
        for r in db._fetchall("SELECT id FROM site_leads WHERE lead_id IS NULL AND NOT test "
                              "AND tries <= 30 AND (tries > 0 OR created_at < now() - interval '5 minutes') ORDER BY id"):
            await process(db, r["id"])
    app.job_queue.run_repeating(_retry, interval=120, first=120)
