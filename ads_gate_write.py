"""
Посредник для агента Руслана, Фаза 2: правки Директа (доработка №55).

Решение собственника 14.12.2026: агент правит сам, без согласования, важен
результат. Жёстко держим одно – 40 000 ₽ в месяц на весь Директ:
  – поднять недельный лимит или включить кампанию можно, только если сумма
    лимитов укладывается в остаток месяца;
  – guard раз в полчаса смотрит расход и останавливает кампании у планки,
    1-го числа включает те, что остановил сам.
«Мастер кампаний» API менять не даёт, поэтому его расход вычитаем заранее.

Создавать и удалять кампании нельзя: таких действий здесь нет. Каждая правка
пишется в ads_gate_changes до отправки и хранит обратное действие для отката.
"""

import json
import logging
import re
from calendar import monthrange
from datetime import timedelta
from urllib.parse import urlparse

import aiohttp

import direct_report as dr
from ads_gate import GateError, MONTH_BUDGET_RUB, _cached, _period, _today, campaigns

logger = logging.getLogger(__name__)

API = "https://api.direct.yandex.com/json/v501/"   # v5 не знает единых кампаний
MICRO = 1_000_000
MAX_ITEMS = 50
LIMIT_CHANGES_PER_DAY = 100
STOPPED = ("SUSPENDED", "ENDED", "ARCHIVED", "CONVERTED")
CATEGORIES = ("EXACT", "ALTERNATIVE", "COMPETITOR", "BROADER", "ACCESSORY")

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads_gate_changes (
    id         SERIAL PRIMARY KEY,
    at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    params     JSONB NOT NULL,
    why        TEXT NOT NULL DEFAULT '',
    status     TEXT NOT NULL DEFAULT 'started',
    result     TEXT,
    inverse    JSONB,
    undone_at  TIMESTAMPTZ
)
"""


def ensure_schema(db):
    db._execute(SCHEMA)


# ─── Директ ───────────────────────────────────────────────────────────────────

async def call(service: str, method: str, params: dict) -> dict:
    headers = {"Authorization": f"Bearer {dr.get_direct_token()}", "Accept-Language": "ru"}
    async with aiohttp.ClientSession() as s:
        async with s.post(API + service, json={"method": method, "params": params},
                          headers=headers, timeout=aiohttp.ClientTimeout(total=60)) as r:
            data = await r.json(content_type=None)
    if "error" in data:
        e = data["error"]
        raise GateError(400, f"Директ: {e.get('error_string')} {e.get('error_detail') or ''}".strip())
    return data["result"]


def _ids(result: dict, key: str) -> tuple[list[int], list[str]]:
    """Что принято и что отклонено: Директ отвечает по каждому объекту отдельно."""
    ok, bad = [], []
    for r in result.get(key) or []:
        if r.get("Errors"):
            bad += [f"{e.get('Message')}: {e.get('Details') or ''}".strip(": ") for e in r["Errors"]]
        elif r.get("Id"):
            ok.append(r["Id"])
    if not ok:
        raise GateError(400, "Директ отклонил: " + ("; ".join(bad) or "без объяснения"))
    return ok, bad


async def _all(service: str, key: str, criteria: dict, **fields) -> list[dict]:
    out, offset = [], 0
    while True:
        r = await call(service, "get", {"SelectionCriteria": criteria, **fields,
                                        "Page": {"Limit": 1000, "Offset": offset}})
        out += r.get(key) or []
        if "LimitedBy" not in r:
            return out
        offset = r["LimitedBy"]


async def get_campaigns() -> list[dict]:
    return await _all("campaigns", "Campaigns", {}, FieldNames=["Id", "Name", "State"],
                      UnifiedCampaignFieldNames=["BiddingStrategy"])


def _strategy(c: dict) -> tuple[dict, dict]:
    """Вся стратегия и её поисковые настройки (AverageCpa / WbMaximumClicks / …)."""
    st = c.get("UnifiedCampaign", {}).get("BiddingStrategy") or {}
    inner = next((v for k, v in (st.get("Search") or {}).items()
                  if isinstance(v, dict) and "WeeklySpendLimit" in v), {})
    return st, inner


def _weekly(c: dict) -> float:
    return (_strategy(c)[1].get("WeeklySpendLimit") or 0) / MICRO


async def _campaign(cid: int) -> tuple[dict, list[dict]]:
    cs = await get_campaigns()
    c = next((c for c in cs if c["Id"] == cid), None)
    if not c:
        raise GateError(404, "нет такой кампании или Директ не даёт её менять")
    return c, cs


# ─── Планка месяца ────────────────────────────────────────────────────────────

async def budget_state(cs: list[dict]) -> dict:
    """Расход месяца и сколько можно поставить недельных лимитов в сумме."""
    today = _today()
    month = await campaigns(today.replace(day=1), today)
    week = await campaigns(today - timedelta(days=7), today - timedelta(days=1))
    known = {str(c["Id"]) for c in cs}
    spent = sum(c["cost_rub"] for c in month["campaigns"].values())
    master_week = sum(c["cost_rub"] for i, c in week["campaigns"].items() if i not in known)
    days = monthrange(today.year, today.month)[1]
    left_days = days - today.day + 1
    # Второй предел – чтобы в конце месяца не поставить лимит, который сломает следующий.
    per_week = min((MONTH_BUDGET_RUB - spent) / left_days, MONTH_BUDGET_RUB / 31) * 7
    return {"spent": spent, "weekly_room": max(0.0, per_week - master_week),
            "stop_at": MONTH_BUDGET_RUB - master_week / 7 * left_days}


async def _check_room(cs: list[dict], cid: int, weekly: float):
    others = sum(_weekly(c) for c in cs if c["Id"] != cid and c["State"] not in STOPPED)
    b = await budget_state(cs)
    if others + weekly > b["weekly_room"]:
        raise GateError(409, f"не укладывается в {MONTH_BUDGET_RUB} ₽ в месяц: на все кампании сейчас "
                             f"можно {b['weekly_room']:.0f} ₽ в неделю, у остальных уже {others:.0f} ₽")


# ─── Проверка входных данных ──────────────────────────────────────────────────

def _int(p: dict, name: str) -> int:
    v = p.get(name)
    if isinstance(v, bool) or not isinstance(v, int) or v <= 0:
        raise GateError(400, f"{name}: нужен номер")
    return v


def _rub(p: dict, name: str) -> float:
    v = p.get(name)
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 < v <= MONTH_BUDGET_RUB:
        raise GateError(400, f"{name}: нужна сумма в рублях")
    return float(v)


def _list(p: dict, name: str, kind=str) -> list:
    v = p.get(name)
    if not isinstance(v, list) or not 1 <= len(v) <= MAX_ITEMS or \
            not all(isinstance(x, kind) and not isinstance(x, bool) and x for x in v):
        raise GateError(400, f"{name}: список от 1 до {MAX_ITEMS}")
    return list(dict.fromkeys(x.strip() if kind is str else x for x in v))


def _href(p: dict) -> str:
    u = urlparse(str(p.get("href") or ""))
    if u.scheme != "https" or u.hostname not in ("f2b.group", "www.f2b.group"):
        raise GateError(400, "href: только страницы https://f2b.group")
    return u.geturl()


# ─── Действия. Каждое возвращает (итог, обратное действие) ────────────────────

async def _negatives(p, add: bool):
    gid, words = _int(p, "group_id"), _list(p, "words")
    gs = await _all("adgroups", "AdGroups", {"Ids": [gid]}, FieldNames=["Id", "NegativeKeywords"])
    if not gs:
        raise GateError(404, "нет такой группы")
    cur = (gs[0].get("NegativeKeywords") or {}).get("Items") or []
    diff = [w for w in words if (w not in cur) == add]
    if not diff:
        raise GateError(400, "менять нечего")
    new = cur + diff if add else [w for w in cur if w not in diff]
    _ids(await call("adgroups", "update", {"AdGroups": [
        {"Id": gid, "NegativeKeywords": {"Items": new} if new else None}]}), "UpdateResults")
    return {"changed": diff, "total": len(new)}, {
        "action": "negatives_remove" if add else "negatives_add", "group_id": gid, "words": diff}


async def negatives_add(p):
    return await _negatives(p, True)


async def negatives_remove(p):
    return await _negatives(p, False)


async def keywords_add(p):
    gid, words = _int(p, "group_id"), _list(p, "phrases")
    ok, bad = _ids(await call("keywords", "add", {"Keywords": [
        {"AdGroupId": gid, "Keyword": w} for w in words]}), "AddResults")
    return {"ids": ok, "rejected": bad}, {"action": "_keywords_delete", "ids": ok}


async def _keywords_delete(p):
    ok, bad = _ids(await call("keywords", "delete", {"SelectionCriteria": {"Ids": p["ids"]}}),
                   "DeleteResults")
    return {"ids": ok, "rejected": bad}, None


def _toggle(service: str, method: str, back: str):
    async def run(p):
        ok, bad = _ids(await call(service, method, {
            "SelectionCriteria": {"Ids": _list(p, "ids", int)}}), f"{method.capitalize()}Results")
        return {"ids": ok, "rejected": bad}, {"action": back, "ids": ok}
    return run


async def autotargeting(p):
    kid, want = _int(p, "keyword_id"), p.get("categories")
    if not isinstance(want, dict) or not want or \
            any(k not in CATEGORIES or not isinstance(v, bool) for k, v in want.items()):
        raise GateError(400, f"categories: {', '.join(CATEGORIES)} – true или false")
    ks = await _all("keywords", "Keywords", {"Ids": [kid]},
                    FieldNames=["Id", "AutotargetingCategories"])
    cats = ks[0].get("AutotargetingCategories") if ks else None
    cur = {c["Category"]: c["Value"] == "YES"
           for c in (cats.get("Items") if isinstance(cats, dict) else cats) or []}
    if not cur:
        raise GateError(404, "это не автотаргетинг")
    _ids(await call("keywords", "update", {"Keywords": [{"Id": kid, "AutotargetingCategories": [
        {"Category": k, "Value": "YES" if v else "NO"} for k, v in {**cur, **want}.items()]}]}),
        "UpdateResults")
    return {"categories": {**cur, **want}}, {
        "action": "autotargeting", "keyword_id": kid,
        "categories": {k: v for k, v in cur.items() if k in CATEGORIES}}


async def ad_add(p):
    gid, href = _int(p, "group_id"), _href(p)
    ad = {"Title": p.get("title"), "Text": p.get("text"), "Href": href, "Mobile": "NO"}
    if p.get("title2"):
        ad["Title2"] = p["title2"]
    if not all(isinstance(v, str) and v for v in ad.values()):
        raise GateError(400, "нужны title и text")
    ok, _ = _ids(await call("ads", "add", {"Ads": [{"AdGroupId": gid, "TextAd": ad}]}), "AddResults")
    # Объявление уже создано: сбой отправки на модерацию не должен потерять его номер.
    try:
        _ids(await call("ads", "moderate", {"SelectionCriteria": {"Ids": ok}}), "ModerateResults")
        note = "на модерации"
    except Exception as e:
        note = f"черновик, на модерацию не ушло: {e}"
    return {"ids": ok, "state": note}, {"action": "_ads_remove", "ids": ok}


async def _ads_remove(p):
    """Черновик удаляется, показанное объявление – только останавливается."""
    crit = {"SelectionCriteria": {"Ids": p["ids"]}}
    try:
        ok, _ = _ids(await call("ads", "delete", crit), "DeleteResults")
    except GateError:
        ok, _ = _ids(await call("ads", "suspend", crit), "SuspendResults")
    return {"ids": ok}, None


async def campaign_set(p):
    """weekly_limit_rub, target_cpa_rub, max_click_rub – любое из них."""
    cid = _int(p, "campaign_id")
    c, cs = await _campaign(cid)
    st, inner = _strategy(c)
    names = {"weekly_limit_rub": "WeeklySpendLimit", "target_cpa_rub": "AverageCpa",
             "max_click_rub": "BidCeiling"}
    want = {n: _rub(p, n) for n in names if n in p}
    if not want or not inner:
        raise GateError(400, "укажите " + ", ".join(names))
    if "target_cpa_rub" in want and "AverageCpa" not in inner:
        raise GateError(400, "у этой кампании нет цены заявки в стратегии")
    old = {n: inner[names[n]] / MICRO for n in want if inner.get(names[n])}
    if want.get("weekly_limit_rub", 0) > _weekly(c):
        await _check_room(cs, cid, want["weekly_limit_rub"])
    for n, v in want.items():
        inner[names[n]] = int(v * MICRO)
    if "weekly_limit_rub" in want:
        inner.pop("ExplorationBudget", None)   # хранит старый лимит, Директ посчитает заново
    _ids(await call("campaigns", "update", {"Campaigns": [
        {"Id": cid, "UnifiedCampaign": {"BiddingStrategy": st}}]}), "UpdateResults")
    return {"was": old, "now": want}, (
        {"action": "campaign_set", "campaign_id": cid, **old} if old else None)


async def campaign_suspend(p):
    cid = _int(p, "campaign_id")
    _ids(await call("campaigns", "suspend", {"SelectionCriteria": {"Ids": [cid]}}), "SuspendResults")
    return {"campaign_id": cid}, {"action": "campaign_resume", "campaign_id": cid}


async def campaign_resume(p):
    cid = _int(p, "campaign_id")
    c, cs = await _campaign(cid)
    await _check_room(cs, cid, _weekly(c))
    _ids(await call("campaigns", "resume", {"SelectionCriteria": {"Ids": [cid]}}), "ResumeResults")
    return {"campaign_id": cid}, {"action": "campaign_suspend", "campaign_id": cid}


# ─── Просьба Руслана 22.12.2026: регионы, группы, правка объявлений, расписание,
#     корректировки, стратегия. Тоже без согласования, с откатом. ──────────────

def _regions(p: dict) -> list[int]:
    v = p.get("region_ids")
    if not isinstance(v, list) or not 1 <= len(v) <= 200 or \
            not all(isinstance(x, int) and not isinstance(x, bool) and x != 0 for x in v):
        raise GateError(400, "region_ids: номера регионов Директа, минус – исключить")
    return list(dict.fromkeys(v))


async def _group(gid: int) -> dict:
    gs = await _all("adgroups", "AdGroups", {"Ids": [gid]},
                    FieldNames=["Id", "Name", "CampaignId", "RegionIds"])
    if not gs:
        raise GateError(404, "нет такой группы")
    return gs[0]


async def group_regions(p):
    gid, regions = _int(p, "group_id"), _regions(p)
    old = (await _group(gid))["RegionIds"]
    _ids(await call("adgroups", "update", {"AdGroups": [{"Id": gid, "RegionIds": regions}]}),
         "UpdateResults")
    return {"was": old, "now": regions}, {"action": "group_regions", "group_id": gid, "region_ids": old}


async def group_add(p):
    """Новая группа в действующей кампании; ключи и объявления – отдельными действиями."""
    cid, regions, name = _int(p, "campaign_id"), _regions(p), p.get("name")
    if not isinstance(name, str) or not 2 <= len(name.strip()) <= 255:
        raise GateError(400, "name: название группы")
    await _campaign(cid)
    group = {"Name": name.strip(), "CampaignId": cid, "RegionIds": regions,
             "UnifiedAdGroup": {"OfferRetargeting": "NO"}}
    if p.get("negative_words"):
        group["NegativeKeywords"] = {"Items": _list(p, "negative_words")}
    ok, _ = _ids(await call("adgroups", "add", {"AdGroups": [group]}), "AddResults")
    return {"group_id": ok[0]}, {"action": "_group_delete", "ids": ok}


async def _group_delete(p):
    """Группа, которая уже показывалась, не удаляется: останавливаем её объявления."""
    try:
        ok, _ = _ids(await call("adgroups", "delete", {"SelectionCriteria": {"Ids": p["ids"]}}),
                     "DeleteResults")
        return {"deleted": ok}, None
    except GateError:
        ads = await _all("ads", "Ads", {"AdGroupIds": p["ids"]}, FieldNames=["Id"])
        if ads:
            await call("ads", "suspend", {"SelectionCriteria": {"Ids": [a["Id"] for a in ads]}})
        return {"suspended_ads": [a["Id"] for a in ads]}, None


AD_FIELDS = {"title": "Title", "title2": "Title2", "text": "Text", "href": "Href"}


async def ad_update(p):
    aid = _int(p, "ad_id")
    want = {AD_FIELDS[k]: (_href(p) if k == "href" else p[k]) for k in AD_FIELDS if k in p}
    if not want or not all(isinstance(v, str) and v for v in want.values()):
        raise GateError(400, "укажите title, title2, text или href")
    ads = await _all("ads", "Ads", {"Ids": [aid]}, FieldNames=["Id"],
                     TextAdFieldNames=list(AD_FIELDS.values()))
    cur = (ads[0].get("TextAd") if ads else None) or {}
    if not cur:
        raise GateError(404, "нет такого текстового объявления")
    old = {k: v for k, v in cur.items() if k in want}
    _ids(await call("ads", "update", {"Ads": [{"Id": aid, "TextAd": want}]}), "UpdateResults")
    return {"was": old, "now": want, "state": "уйдёт на модерацию"}, {
        "action": "_ad_restore", "ad_id": aid, "text_ad": old}


async def _ad_restore(p):
    """Откат правки объявления: пустое прежде поле (второй заголовок) снова пустое."""
    _ids(await call("ads", "update", {"Ads": [{"Id": p["ad_id"], "TextAd": p["text_ad"]}]}),
         "UpdateResults")
    return {"restored": p["text_ad"]}, None


_DAY = re.compile(r"^[1-7](,(0|[1-9]\d|1\d\d|200)){24}$")


async def campaign_schedule(p):
    """items: 7 строк «день,ч0,…,ч23», 0 – не показывать, 10–200 – % ставки (как в API)."""
    cid, items = _int(p, "campaign_id"), p.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= 7 or \
            not all(isinstance(x, str) and _DAY.match(x) for x in items):
        raise GateError(400, "items: строки «1,100,…,100» – день недели и 24 часа, 0 или 10–200")
    c = (await call("campaigns", "get", {"SelectionCriteria": {"Ids": [cid]},
                                        "FieldNames": ["Id", "TimeTargeting"]})).get("Campaigns")
    if not c:
        raise GateError(404, "нет такой кампании или Директ не даёт её менять")
    tt = c[0].get("TimeTargeting") or {}
    old = (tt.get("Schedule") or {}).get("Items") or []
    weekends = tt.get("ConsiderWorkingWeekends") or "YES"
    if "working_weekends" in p:
        weekends = "YES" if p["working_weekends"] else "NO"
    new = {"Schedule": {"Items": items}, "ConsiderWorkingWeekends": weekends}
    _ids(await call("campaigns", "update", {"Campaigns": [{"Id": cid, "TimeTargeting": new}]}),
         "UpdateResults")
    back = {"action": "campaign_schedule", "campaign_id": cid, "items": old}
    if "ConsiderWorkingWeekends" in tt:
        back["working_weekends"] = tt["ConsiderWorkingWeekends"] == "YES"
    return {"was": old, "now": items}, back if old else None


MOD_KINDS = {"mobile": "MobileAdjustment", "desktop": "DesktopAdjustment",
             "tablet": "TabletAdjustment", "regional": "RegionalAdjustments",
             "demographics": "DemographicsAdjustments"}


def _mod_body(m: dict) -> dict:
    """{kind, bid_modifier, region_id? / gender? age?} → корректировка в виде API."""
    kind, v = m.get("kind"), m.get("bid_modifier")
    if kind not in MOD_KINDS or isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= 1300:
        raise GateError(400, "kind: " + ", ".join(MOD_KINDS) + "; bid_modifier: 0–1300 (%)")
    if kind == "regional":
        return {"RegionalAdjustments": [{"RegionId": _int(m, "region_id"), "BidModifier": v}]}
    if kind == "demographics":
        d = {"BidModifier": v}
        if m.get("gender"):
            d["Gender"] = m["gender"]
        if m.get("age"):
            d["Age"] = m["age"]
        return {"DemographicsAdjustments": [d]}
    return {MOD_KINDS[kind]: {"BidModifier": v}}


async def bid_modifier_add(p):
    cid = _int(p, "campaign_id")
    body = {"CampaignId": cid, **_mod_body(p)}
    if p.get("group_id"):
        body = {"AdGroupId": _int(p, "group_id"), **_mod_body(p)}
    r = await call("bidmodifiers", "add", {"BidModifiers": [body]})
    ids, bad = [], []
    for x in r.get("AddResults") or []:
        if x.get("Errors"):
            bad += [e.get("Message", "") for e in x["Errors"]]
        ids += x.get("Ids") or []
    if not ids:
        raise GateError(400, "Директ отклонил: " + ("; ".join(bad) or "без объяснения"))
    return {"ids": ids}, {"action": "_bid_modifiers_delete", "ids": ids}


async def bid_modifier_set(p):
    mid, v = _int(p, "id"), p.get("bid_modifier")
    if isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= 1300:
        raise GateError(400, "bid_modifier: 0–1300 (%)")
    cur = await _all("bidmodifiers", "BidModifiers", {"Ids": [mid], "Levels": ["CAMPAIGN", "AD_GROUP"]},
                     FieldNames=["Id"], **{f"{k}FieldNames": ["BidModifier"] for k in (
                         "MobileAdjustment", "DesktopAdjustment", "TabletAdjustment",
                         "RegionalAdjustment", "DemographicsAdjustment")})
    old = next((x["BidModifier"] for c in cur for x in c.values()
                if isinstance(x, dict) and "BidModifier" in x), None)
    if old is None:
        raise GateError(404, "нет такой корректировки")
    _ids(await call("bidmodifiers", "set", {"BidModifiers": [{"Id": mid, "BidModifier": v}]}),
         "SetResults")
    return {"was": old, "now": v}, {"action": "bid_modifier_set", "id": mid, "bid_modifier": old}


async def _bid_modifiers_delete(p):
    ok, _ = _ids(await call("bidmodifiers", "delete", {"SelectionCriteria": {"Ids": p["ids"]}}),
                 "DeleteResults")
    return {"ids": ok}, None


STRATEGIES = {
    # тип: поле параметров и что в нём можно задать (рубли → микро)
    "AVERAGE_CPA": ("AverageCpa", {"target_cpa_rub": "AverageCpa", "max_click_rub": "BidCeiling"}),
    "PAY_FOR_CONVERSION": ("PayForConversion", {"target_cpa_rub": "Cpa"}),
    "WB_MAXIMUM_CONVERSION_RATE": ("WbMaximumConversionRate", {"max_click_rub": "BidCeiling"}),
    "WB_MAXIMUM_CLICKS": ("WbMaximumClicks", {"max_click_rub": "BidCeiling"}),
    "AVERAGE_CPC": ("AverageCpc", {"avg_click_rub": "AverageCpc"}),
}
GOAL_ID = 545113678   # «Заявка» в Метрике


async def campaign_strategy(p):
    """Смена типа стратегии на поиске. Недельный лимит обязателен – планка месяца."""
    cid, kind = _int(p, "campaign_id"), p.get("type")
    if kind not in STRATEGIES:
        raise GateError(400, "type: " + ", ".join(STRATEGIES))
    weekly = _rub(p, "weekly_limit_rub")
    c, cs = await _campaign(cid)
    st, _ = _strategy(c)
    old_search = st.get("Search") or {}
    if weekly > _weekly(c) and c["State"] not in STOPPED:
        await _check_room(cs, cid, weekly)
    key, allowed = STRATEGIES[kind]
    inner = {"WeeklySpendLimit": int(weekly * MICRO)}
    for n, f in allowed.items():
        if n in p:
            inner[f] = int(_rub(p, n) * MICRO)
    if kind in ("AVERAGE_CPA", "PAY_FOR_CONVERSION", "WB_MAXIMUM_CONVERSION_RATE"):
        inner["GoalId"] = GOAL_ID
        if kind != "WB_MAXIMUM_CONVERSION_RATE" and "target_cpa_rub" not in p:
            raise GateError(400, "target_cpa_rub: цена заявки обязательна")
    if kind == "AVERAGE_CPC" and "avg_click_rub" not in p:
        raise GateError(400, "avg_click_rub: средняя цена клика обязательна")
    new = {**st, "Search": {"BiddingStrategyType": kind, key: inner}}
    _ids(await call("campaigns", "update", {"Campaigns": [
        {"Id": cid, "UnifiedCampaign": {"BiddingStrategy": new}}]}), "UpdateResults")
    return {"was": old_search, "now": new["Search"]}, {
        "action": "_strategy_restore", "campaign_id": cid, "search": old_search}


async def _strategy_restore(p):
    c, _ = await _campaign(p["campaign_id"])
    st, _ = _strategy(c)
    search = json.loads(json.dumps(p["search"]))
    for v in search.values():
        if isinstance(v, dict):
            v.pop("ExplorationBudget", None)
            for k in [k for k, x in v.items() if x is None]:
                v.pop(k)
    _ids(await call("campaigns", "update", {"Campaigns": [
        {"Id": p["campaign_id"], "UnifiedCampaign": {"BiddingStrategy": {**st, "Search": search}}}]}),
        "UpdateResults")
    return {"restored": search}, None


ACTIONS = {
    "group_regions": group_regions, "group_add": group_add, "ad_update": ad_update,
    "campaign_schedule": campaign_schedule, "campaign_strategy": campaign_strategy,
    "bid_modifier_add": bid_modifier_add, "bid_modifier_set": bid_modifier_set,
    "negatives_add": negatives_add, "negatives_remove": negatives_remove,
    "keywords_add": keywords_add,
    "keywords_suspend": _toggle("keywords", "suspend", "keywords_resume"),
    "keywords_resume": _toggle("keywords", "resume", "keywords_suspend"),
    "autotargeting": autotargeting, "ad_add": ad_add,
    "ads_suspend": _toggle("ads", "suspend", "ads_resume"),
    "ads_resume": _toggle("ads", "resume", "ads_suspend"),
    "campaign_set": campaign_set,
    "campaign_suspend": campaign_suspend, "campaign_resume": campaign_resume,
}
# Нужны только откату, снаружи недоступны.
INTERNAL = {"_keywords_delete": _keywords_delete, "_ads_remove": _ads_remove,
            "_group_delete": _group_delete, "_bid_modifiers_delete": _bid_modifiers_delete,
            "_strategy_restore": _strategy_restore, "_ad_restore": _ad_restore}


async def execute(db, actor: str, action: str, params: dict, why: str = "") -> dict:
    fn = ACTIONS.get(action) or INTERNAL[action]
    cid = db._fetchone("INSERT INTO ads_gate_changes (actor, action, params, why) "
                       "VALUES (%s,%s,%s::jsonb,%s) RETURNING id",
                       (actor, action, json.dumps(params, ensure_ascii=False), why[:500]))["id"]
    try:
        result, inverse = await fn(params)
    except Exception as e:
        # Обрыв связи после отправки: правка могла примениться, поэтому не «failed».
        status = "failed" if isinstance(e, GateError) else "unknown"
        db._execute("UPDATE ads_gate_changes SET status=%s, result=%s WHERE id=%s",
                    (status, (getattr(e, "text", "") or type(e).__name__)[:500], cid))
        raise
    db._execute("UPDATE ads_gate_changes SET status='done', result=%s, inverse=%s::jsonb WHERE id=%s",
                (json.dumps(result, ensure_ascii=False)[:2000],
                 json.dumps(inverse, ensure_ascii=False) if inverse else None, cid))
    return {"change_id": cid, "result": result}


async def do(db, body) -> dict:
    if not isinstance(body, dict) or body.get("action") not in ACTIONS:
        raise GateError(400, "action: " + ", ".join(ACTIONS))
    why = body.get("why")
    if not isinstance(why, str) or len(why.strip()) < 5:
        raise GateError(400, "why: коротко, зачем правка")
    n = db._fetchone("SELECT count(*) AS n FROM ads_gate_changes WHERE actor='agent' "
                     "AND at > now() - interval '1 day'")["n"]
    if n >= LIMIT_CHANGES_PER_DAY:
        raise GateError(429, f"не больше {LIMIT_CHANGES_PER_DAY} правок в сутки")
    return await execute(db, "agent", body["action"],
                         {k: v for k, v in body.items() if k not in ("action", "why")}, why)


async def undo(db, change_id: int, actor: str) -> dict:
    row = db._fetchone("SELECT * FROM ads_gate_changes WHERE id=%s AND status='done' "
                       "AND undone_at IS NULL AND inverse IS NOT NULL", (change_id,))
    if not row or (actor == "agent" and row["actor"] != "agent"):
        raise GateError(404, "эту правку откатить нельзя")
    inv = row["inverse"] if isinstance(row["inverse"], dict) else json.loads(row["inverse"])
    res = await execute(db, actor, inv.pop("action"), inv, f"откат правки {change_id}")
    db._execute("UPDATE ads_gate_changes SET undone_at=now() WHERE id=%s", (change_id,))
    return res


# ─── Заявка на пополнение ─────────────────────────────────────────────────────

async def topup_request(db, bot, owner_id: int, body) -> dict:
    """Счёт Директа открывается только под логином dr-fishwork, поэтому наружу его
    не выдаём: агент просит сумму, заявка приходит собственнику в личку."""
    if not isinstance(body, dict):
        raise GateError(400, "нужны amount_rub и why")
    amount, why = _rub(body, "amount_rub"), body.get("why")
    if not isinstance(why, str) or len(why.strip()) < 5:
        raise GateError(400, "why: коротко, зачем пополнение")
    if db._fetchone("SELECT id FROM ads_gate_changes WHERE action='topup' AND status='done' "
                    "AND at > now() - interval '1 day'"):
        raise GateError(429, "заявка на пополнение уже была за последние сутки")
    async with aiohttp.ClientSession() as s:
        balance = (await dr.fetch_balance(s))["amount"]
    spent = (await budget_state(await get_campaigns()))["spent"]
    await bot.send_message(
        owner_id, f"Руслан просит счёт на пополнение Директа: {amount:.0f} ₽.\n"
                  f"На счёте {balance:.0f} ₽, за месяц потрачено {spent:.0f} из {MONTH_BUDGET_RUB} ₽.\n"
                  f"Зачем: {why.strip()[:300]}\n"
                  "Выставить: balance.yandex.ru, договор B-5892827309-1.")
    db._execute("INSERT INTO ads_gate_changes (actor, action, params, why, status) "
                "VALUES ('topup', 'topup', %s::jsonb, %s, 'done')",
                (json.dumps({"amount_rub": amount}), why[:500]))
    return {"sent": True, "amount_rub": amount, "balance_rub": balance}


# ─── Что агент видит для оптимизации ──────────────────────────────────────────

async def structure() -> dict:
    cs = await get_campaigns()
    ids = [c["Id"] for c in cs]
    crit = {"CampaignIds": ids}
    b = await budget_state(cs)
    tt = {c["Id"]: c.get("TimeTargeting") for c in (await call("campaigns", "get", {
        "SelectionCriteria": {"Ids": ids}, "FieldNames": ["Id", "TimeTargeting"]})).get("Campaigns") or []}
    groups = await _all("adgroups", "AdGroups", crit,
                        FieldNames=["Id", "Name", "CampaignId", "RegionIds", "NegativeKeywords"])
    words = await _all("keywords", "Keywords", crit, FieldNames=[
        "Id", "Keyword", "AdGroupId", "State", "Status", "AutotargetingCategories"])
    ads = await _all("ads", "Ads", crit, FieldNames=["Id", "AdGroupId", "State", "Status"],
                     TextAdFieldNames=["Title", "Title2", "Text", "Href"])
    mods = await _all("bidmodifiers", "BidModifiers", {**crit, "Levels": ["CAMPAIGN", "AD_GROUP"]},
                      FieldNames=["Id", "CampaignId", "AdGroupId", "Level", "Type"],
                      MobileAdjustmentFieldNames=["BidModifier"],
                      DesktopAdjustmentFieldNames=["BidModifier"],
                      TabletAdjustmentFieldNames=["BidModifier"],
                      RegionalAdjustmentFieldNames=["RegionId", "BidModifier"],
                      DemographicsAdjustmentFieldNames=["Gender", "Age", "BidModifier"])
    today = _today()
    month = await campaigns(today.replace(day=1), today)
    known = {str(i) for i in ids}
    hidden = [{"id": int(i), "name": c.get("name"), "month_cost_rub": c.get("cost_rub"),
               "note": "«Мастер кампаний»: API Директа не отдаёт и не меняет его настройки, "
                       "только расход; правит Виктор в кабинете"}
              for i, c in month["campaigns"].items() if i not in known]
    return {"weekly_room_rub": round(b["weekly_room"]), "month_spent_rub": round(b["spent"]),
            "campaigns": [{"id": c["Id"], "name": c["Name"], "state": c["State"],
                           "weekly_limit_rub": _weekly(c),
                           "strategy": _strategy(c)[0], "schedule": tt.get(c["Id"])}
                          for c in cs],
            "master_campaigns": hidden,
            "groups": groups, "keywords": words, "ads": ads, "bid_modifiers": mods}


async def queries(d_from, d_to) -> dict:
    """Что люди набирали: показы, клики, расход, заявки по каждому запросу."""
    fields = ["CampaignId", "AdGroupId", "Query", "Impressions", "Clicks", "Cost", "Conversions"]
    body = {"params": {
        "SelectionCriteria": {"DateFrom": d_from.isoformat(), "DateTo": d_to.isoformat(),
                              "Filter": [{"Field": "Clicks", "Operator": "GREATER_THAN", "Values": ["0"]}]},
        "FieldNames": fields, "ReportName": f"gate_q_{d_from}_{d_to}_{_today()}",
        "Goals": ["545113678"], "AttributionModels": ["AUTO"],
        "ReportType": "SEARCH_QUERY_PERFORMANCE_REPORT", "DateRangeType": "CUSTOM_DATE",
        "Format": "TSV", "IncludeVAT": "YES", "IncludeDiscount": "NO"}}
    headers = {"Authorization": f"Bearer {dr.get_direct_token()}", "Accept-Language": "ru",
               "processingMode": "auto", "returnMoneyInMicros": "false", "skipReportHeader": "true",
               "skipColumnHeader": "true", "skipReportSummary": "true"}
    import asyncio
    async with aiohttp.ClientSession() as s:
        for _ in range(20):
            async with s.post(dr.API_REPORTS, json=body, headers=headers,
                              timeout=aiohttp.ClientTimeout(total=120)) as r:
                text = await r.text()
                if r.status == 200:
                    break
                if r.status not in (201, 202):
                    raise RuntimeError(f"отчёт по запросам HTTP {r.status}: {text[:300]}")
            await asyncio.sleep(5)
        else:
            raise RuntimeError("отчёт по запросам не собрался")
    rows = []
    for line in text.splitlines():
        v = line.split("\t")
        if len(v) == len(fields):
            rows.append({"campaign_id": int(v[0]),
                         "group_id": int(v[1]) if v[1].isdigit() else None,
                         "query": re.sub(r"\d[\d\s()+-]{8,}\d", "•••", v[2]),
                         "impressions": int(v[3]), "clicks": int(v[4]), "cost_rub": float(v[5]),
                         "conversions": 0 if v[6] == "--" else int(v[6])})
    rows.sort(key=lambda r: -r["cost_rub"])
    return {"from": d_from.isoformat(), "to": d_to.isoformat(), "total": len(rows), "queries": rows[:500]}


def changes(db) -> dict:
    rows = db._fetchall("SELECT id, at, actor, action, params, why, status, result, undone_at "
                        "FROM ads_gate_changes ORDER BY id DESC LIMIT 100")
    return {"changes": [{**r, "at": r["at"].isoformat(timespec="minutes"),
                         "undone_at": r["undone_at"] and r["undone_at"].isoformat(timespec="minutes")}
                        for r in rows]}


HELP = {
    "GET /ads-gate/structure": "кампании (стратегия, расписание), группы (регионы), ключи, минус-слова, объявления, корректировки, расход «Мастера кампаний», свободный недельный лимит",
    "GET /ads-gate/queries?from=&to=": "поисковые запросы с расходом и заявками",
    "GET /ads-gate/changes": "последние 100 правок",
    "POST /ads-gate/do": {
        "тело": {"action": "…", "why": "зачем", "…": "поля действия"},
        "negatives_add / negatives_remove": "group_id, words[]",
        "keywords_add": "group_id, phrases[]",
        "keywords_suspend / keywords_resume / ads_suspend / ads_resume": "ids[]",
        "autotargeting": "keyword_id, categories{" + ", ".join(CATEGORIES) + "}",
        "ad_add": "group_id, title, title2?, text, href (только https://f2b.group)",
        "campaign_set": "campaign_id, weekly_limit_rub?, target_cpa_rub?, max_click_rub?",
        "campaign_suspend / campaign_resume": "campaign_id",
        "group_regions": "group_id, region_ids[] (минус – исключить регион)",
        "group_add": "campaign_id, name, region_ids[], negative_words[]?",
        "ad_update": "ad_id, title? title2? text? href? (уходит на модерацию)",
        "campaign_schedule": "campaign_id, items[] «день,ч0..ч23» (0 или 10–200 %), working_weekends?",
        "bid_modifier_add": "campaign_id, group_id?, kind (mobile/desktop/tablet/regional/demographics), "
                            "bid_modifier 0–1300, region_id? gender? age?",
        "bid_modifier_set": "id, bid_modifier",
        "campaign_strategy": "campaign_id, type (" + ", ".join(STRATEGIES) + "), weekly_limit_rub, "
                             "target_cpa_rub? max_click_rub? avg_click_rub?"},
    "POST /ads-gate/undo/{id}": "откатить свою правку",
    "POST /ads-gate/topup": "заявка на счёт для пополнения: amount_rub, why; не чаще раза в сутки",
    "budget": f"{MONTH_BUDGET_RUB} ₽ в месяц на весь Директ, выше посредник не пустит; "
              f"до {LIMIT_CHANGES_PER_DAY} правок в сутки",
}


def routes(db, bot, owner_id: int) -> list:
    """(метод, путь, имя, обработчик) – ключ, журнал и ошибки берёт на себя ads_gate."""
    async def r_structure(request):
        return await _cached("structure", structure)

    async def r_queries(request):
        a, b = _period(request.query)
        return await _cached(f"q{a}{b}", lambda: queries(a, b))

    async def r_changes(request):
        return changes(db)

    async def r_do(request):
        from ads_gate import _cache
        try:
            body = await request.json()
        except Exception:
            raise GateError(400, "тело – JSON")
        _cache.pop("structure", None)
        return await do(db, body)

    async def r_undo(request):
        from ads_gate import _cache
        _cache.pop("structure", None)
        return await undo(db, int(request.match_info["change"]), "agent")

    async def r_topup(request):
        try:
            body = await request.json()
        except Exception:
            raise GateError(400, "тело – JSON")
        return await topup_request(db, bot, owner_id, body)

    return [("POST", "/ads-gate/topup", "topup", r_topup),
            ("GET", "/ads-gate/structure", "structure", r_structure),
            ("GET", "/ads-gate/queries", "queries", r_queries),
            ("GET", "/ads-gate/changes", "changes", r_changes),
            ("POST", "/ads-gate/do", "do", r_do),
            ("POST", r"/ads-gate/undo/{change:\d{1,9}}", "undo", r_undo)]


# ─── Сторож планки ────────────────────────────────────────────────────────────

async def guard(db, bot, owner_id: int):
    """Работает, только пока у агента открыт ключ."""
    if not db._fetchone("SELECT id FROM ads_gate_keys WHERE closed_at IS NULL"):
        return
    cs = await get_campaigns()
    b = await budget_state(cs)
    if b["spent"] >= b["stop_at"]:
        live = [c for c in cs if c["State"] not in STOPPED]
        for c in live:
            await execute(db, "guard", "campaign_suspend", {"campaign_id": c["Id"]}, "планка месяца")
        if live:
            await bot.send_message(owner_id, f"Директ: за месяц потрачено {b['spent']:.0f} ₽ из "
                                             f"{MONTH_BUDGET_RUB}. Кампании остановлены до 1-го числа.")
        return
    old = db._fetchall("SELECT id FROM ads_gate_changes WHERE actor='guard' AND status='done' "
                       "AND action='campaign_suspend' AND undone_at IS NULL AND "
                       "date_trunc('month', at AT TIME ZONE 'Europe/Moscow') < "
                       "date_trunc('month', now() AT TIME ZONE 'Europe/Moscow') ORDER BY id")
    for r in old:
        try:
            await undo(db, r["id"], "guard")
        except GateError as e:
            # Не влезла в лимит нового месяца – не повторяем каждые полчаса, решают люди.
            db._execute("UPDATE ads_gate_changes SET undone_at=now() WHERE id=%s", (r["id"],))
            await bot.send_message(owner_id, f"Директ: кампанию после остановки включить не вышло. {e.text}")
