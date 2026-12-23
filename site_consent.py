"""
Согласия с форм сайта f2b.group в карточке контакта amoCRM и журнал на сервере
(план «второго мозга» plans/2026-12-21-согласия-с-формы-сайта.md, схема Руслана Белова,
одобрена руководителем 21.12.2026).

Формы amo 1632358 «Получить прайс» и 1698942 «Заявка» кладут в контакт две галочки:
  2242675 «Пользовательское соглашение» – согласие на обработку ПД;
  2248904 «Галочка рассылки (форма)»    – согласие на рекламную рассылку (не отмечена заранее).
amo не запрещает отправку без первой галочки, поэтому без неё ставим «Не получено».

Раз в 2 минуты:
  А) новые сделки с тегом «сайт» / «сайт заявка», которых нет в журнале;
  Б) контакты, изменённые за 30 минут, у которых галочка стоит, а поле согласия ещё не
     «Получено» – повторная заявка, которую amo слил в старую карточку по телефону.
Каждому – поля согласий, примечание в сделку, строка журнала site_consents.
Версия текста – строка в site_consent_versions (текст страницы /personal-data-consent
на дату редакции); при правке текста на сайте – добавить новую строку.
"""

import logging
import time
from datetime import datetime

import aiohttp

import amocrm as amo
from sales_dialog import MSK

logger = logging.getLogger(__name__)

TAGS = {"сайт": "Получить прайс", "сайт заявка": "Заявка"}
SOURCE = "Сайт f2b.group"
F_TERMS, F_AD_BOX = 2242675, 2248904
F_PD, F_PD_AT, F_SRC, F_FORM, F_VER = 2248890, 2248892, 2248894, 2248896, 2248898
F_AD, F_AD_AT = 2248900, 2248902
PD_ENUM = {"Получено": 4908434, "Не получено": 4908436, "Отозвано": 4908438}
AD_ENUM = {"Получено": 4908440, "Не подтверждено": 4908442, "Отозвано": 4908444}
LEAD_UTM_SOURCE, LEAD_UTM_MEDIUM = 2246681, 2246683
TRACK_SOURCE, TRACK_MEDIUM = 2161193, 2161189
LOOKBACK_DAYS = 2
START_TS = 1797856000     # 21.12.2026 ~15:26 МСК – галочки появились в формах; раньше не трогаем
CONTACT_WINDOW_MIN = 30

SCHEMA = """
CREATE TABLE IF NOT EXISTS site_consent_versions (
    version     TEXT PRIMARY KEY,
    url         TEXT NOT NULL,
    text        TEXT NOT NULL,
    valid_from  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS site_consents (
    id          BIGSERIAL PRIMARY KEY,
    lead_id     BIGINT,
    contact_id  BIGINT NOT NULL,
    form        TEXT,
    pd          BOOLEAN NOT NULL,
    ad          BOOLEAN NOT NULL,
    consent_at  TIMESTAMPTZ NOT NULL,
    source      TEXT,
    version     TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS site_consents_lead ON site_consents (lead_id) WHERE lead_id IS NOT NULL;
"""


def ensure_schema(db):
    db._execute(SCHEMA)


def current_version(db) -> str:
    r = db._fetchone("SELECT version FROM site_consent_versions ORDER BY valid_from DESC LIMIT 1")
    return r["version"] if r else "не задана"


# ─── amo ──────────────────────────────────────────────────────────────────────

async def _req(method: str, path: str, params=None, json=None):
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as s:
        async with s.request(method, amo.AMO_BASE_URL + path, headers=amo.get_headers(),
                             params=params, json=json) as r:
            if r.status == 204:
                return {}
            if r.status not in (200, 201):
                raise RuntimeError(f"amo {method} {path}: {r.status} {(await r.text())[:200]}")
            return await r.json()


async def _all(path: str, params: dict, key: str) -> list[dict]:
    out, page = [], 1
    while True:
        d = await _req("GET", path, {**params, "limit": 250, "page": page})
        rows = ((d or {}).get("_embedded") or {}).get(key) or []
        out += rows
        if len(rows) < 250:
            return out
        page += 1


def _val(entity: dict, fid: int):
    for f in entity.get("custom_fields_values") or []:
        if f["field_id"] == fid and f.get("values"):
            v = f["values"][0]
            return v.get("enum_id") or v.get("value")
    return None


def _source(lead: dict | None) -> str:
    if not lead:
        return "не известен"
    src = (_val(lead, LEAD_UTM_SOURCE) or _val(lead, TRACK_SOURCE) or "").lower()
    med = (_val(lead, LEAD_UTM_MEDIUM) or _val(lead, TRACK_MEDIUM) or "").lower()
    if "yandex" in src or "direct" in src:
        return "Яндекс Директ" if med in ("cpc", "") or "direct" in src else f"Яндекс ({med})"
    if src:
        return src + (f" / {med}" if med else "")
    return "прямой заход или поиск"


def _form(lead: dict | None) -> str:
    tags = {t["name"].lower() for t in ((lead or {}).get("_embedded") or {}).get("tags") or []}
    for t, name in TAGS.items():
        if t in tags:
            return name
    return "форма сайта"


def _fmt(ts: int) -> str:
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y %H:%M")


# ─── Запись ───────────────────────────────────────────────────────────────────

async def apply(db, contact: dict, lead: dict | None, at: int) -> dict:
    pd = bool(_val(contact, F_TERMS))
    ad = bool(_val(contact, F_AD_BOX))
    form, source, version = _form(lead), _source(lead), current_version(db)
    pd_now = _val(contact, F_PD)
    # Без галочки прежнее «Получено» или «Отозвано» не трогаем.
    pd_set = PD_ENUM["Получено"] if pd else (pd_now or PD_ENUM["Не получено"])
    fields = [
        {"field_id": F_PD, "values": [{"enum_id": pd_set}]},
        {"field_id": F_SRC, "values": [{"value": SOURCE}]},
        {"field_id": F_FORM, "values": [{"value": form}]},
        {"field_id": F_VER, "values": [{"value": version}]},
    ]
    if pd:
        fields.append({"field_id": F_PD_AT, "values": [{"value": at}]})
    # Рассылку не понижаем: «Отозвано» и «Получено» с прошлых заявок остаются.
    ad_now = _val(contact, F_AD)
    if ad and pd:
        fields += [{"field_id": F_AD, "values": [{"enum_id": AD_ENUM["Получено"]}]},
                   {"field_id": F_AD_AT, "values": [{"value": at}]}]
    elif ad_now is None:
        fields.append({"field_id": F_AD, "values": [{"enum_id": AD_ENUM["Не подтверждено"]}]})
    await _req("PATCH", f"/contacts/{contact['id']}", json={"custom_fields_values": fields})
    if lead:
        text = (f"Заявка получена с сайта f2b.group\nФорма: {form}\n"
                f"Согласие на обработку персональных данных: {'Получено' if pd else 'Не получено'}\n"
                f"Согласие на рекламную рассылку: {'Получено' if ad and pd else 'Не подтверждено'}\n"
                f"Дата и время: {_fmt(at)} МСК\nИсточник обращения: {source}\n"
                f"Версия согласия: {version}")
        await _req("POST", f"/leads/{lead['id']}/notes",
                   json=[{"note_type": "common", "params": {"text": text}}])
    db._execute(
        "INSERT INTO site_consents (lead_id, contact_id, form, pd, ad, consent_at, source, version) "
        "VALUES (%s, %s, %s, %s, %s, to_timestamp(%s), %s, %s) ON CONFLICT DO NOTHING",
        (lead["id"] if lead else None, contact["id"], form, pd, ad and pd, at, source, version))
    logger.info(f"site_consent: контакт {contact['id']} сделка {lead and lead['id']} ПД={pd} рассылка={ad and pd}")
    return {"pd": pd, "ad": ad and pd}


async def _contact(cid: int) -> dict:
    return await _req("GET", f"/contacts/{cid}", {"with": "leads"})


async def _lead(lid: int) -> dict:
    return await _req("GET", f"/leads/{lid}")


async def tick(db) -> int:
    done = 0
    # А) новые сайт-лиды
    since = max(START_TS, int(time.time()) - LOOKBACK_DAYS * 86400)
    leads = await _all("/leads", {"filter[created_at][from]": since, "with": "contacts"}, "leads")
    seen = {r["lead_id"] for r in db._fetchall(
        "SELECT lead_id FROM site_consents WHERE lead_id = ANY(%s)", ([l["id"] for l in leads],))}
    for l in leads:
        if l["id"] in seen or _form(l) == "форма сайта":
            continue
        if l["created_at"] > time.time() - 180:   # свою заявку пишет site_lead.push – не опережаем
            continue
        cs = (l.get("_embedded") or {}).get("contacts") or []
        main = next((c for c in cs if c.get("is_main")), cs[0] if cs else None)
        if not main:
            continue
        await apply(db, await _contact(main["id"]), l, l["created_at"])
        done += 1
    # Б) повторная заявка, слитая в старую карточку
    since = int(time.time()) - CONTACT_WINDOW_MIN * 60
    for c in await _all("/contacts", {"filter[updated_at][from]": since, "with": "leads"}, "contacts"):
        # Только пустые поля: «Отозвано», поставленное руками, не перебиваем.
        need_pd = _val(c, F_TERMS) and _val(c, F_PD) is None
        need_ad = _val(c, F_AD_BOX) and _val(c, F_TERMS) and _val(c, F_AD) in (None, AD_ENUM["Не подтверждено"])
        if not (need_pd or need_ad):
            continue
        ls = sorted((c.get("_embedded") or {}).get("leads") or [], key=lambda x: x["id"])
        lead = await _lead(ls[-1]["id"]) if ls else None
        await apply(db, c, lead, c["updated_at"])
        done += 1
    return done


def register(app, db):
    try:
        ensure_schema(db)
    except Exception as e:
        logger.exception(f"site_consent: ensure_schema упал: {e}")

    async def _job(context):
        try:
            n = await tick(db)
            if n:
                logger.info(f"site_consent: обработано {n}")
        except Exception as e:
            logger.exception(f"site_consent: упал: {e}")

    app.job_queue.run_repeating(_job, interval=120, first=90)
    logger.info("site_consent: опрос сайт-лидов раз в 2 мин зарегистрирован")
