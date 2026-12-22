"""
Посредник для агента Руслана: Метрика только на чтение (просьба Руслана 22.12.2026).

Токен METRIKA_TOKEN – приложение «F2B Метрика чтение», право metrika:read,
выдан под dr.fishwork. Только счётчик сайта и только сводная статистика
(stat/v1/data): Logs API, цели, настройки и выгрузка визитов не отдаются.
Измерения с идентификаторами посетителей (ClientID, IP, параметры визитов,
yclid) запрещены; цифры, похожие на телефон, в ответе закрываются.
"""

import os
import re

import aiohttp

from ads_gate import GateError, _period

COUNTER = 108448666
API = "https://api-metrika.yandex.net/stat/v1/data"
NAME = re.compile(r"^ym:(s|pv):[A-Za-z0-9<>_]+$")
BANNED = re.compile(r"clientid|ipaddress|visitid|watchid|userid|params|yclid|counteruserid|"
                    r"networktype|ipv|mobilephonemodel", re.I)
PHONE = re.compile(r"\d[\d\s()+-]{8,}\d")


def _names(raw: str, field: str, top: int) -> str:
    items = [x.strip() for x in (raw or "").split(",") if x.strip()]
    if field == "metrics" and not items:
        raise GateError(400, "metrics: например ym:s:visits,ym:s:goal545113678reaches")
    if len(items) > top or any(not NAME.match(x) or BANNED.search(x) for x in items):
        raise GateError(400, f"{field}: до {top} имён вида ym:s:…, без идентификаторов посетителей")
    return ",".join(items)


def _clean(v):
    if isinstance(v, str):
        return PHONE.sub("•••", v)
    if isinstance(v, list):
        return [_clean(x) for x in v]
    if isinstance(v, dict):
        return {k: _clean(x) for k, x in v.items() if k not in ("id", "url", "favicon")}
    return v


async def data(query) -> dict:
    a, b = _period(query)
    params = {"ids": COUNTER, "date1": a.isoformat(), "date2": b.isoformat(),
              "metrics": _names(query.get("metrics"), "metrics", 20),
              "accuracy": "full", "limit": 500, "lang": "ru"}
    if query.get("dimensions"):
        params["dimensions"] = _names(query["dimensions"], "dimensions", 5)
    if query.get("filters"):
        f = query["filters"]
        if len(f) > 500 or BANNED.search(f):
            raise GateError(400, "filters: без идентификаторов посетителей")
        params["filters"] = f
    if query.get("sort"):
        params["sort"] = query["sort"][:200]
    headers = {"Authorization": f"OAuth {os.getenv('METRIKA_TOKEN', '')}"}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as s:
        async with s.get(API, params=params, headers=headers) as r:
            body = await r.json(content_type=None)
    if r.status == 400:
        raise GateError(400, "Метрика: " + str(body.get("message") or "некорректный запрос")[:300])
    if r.status != 200:
        raise GateError(502, "Метрика не ответила, повторите позже")
    return {"from": a.isoformat(), "to": b.isoformat(),
            "query": {k: params.get(k) for k in ("metrics", "dimensions", "filters")},
            "total_rows": body.get("total_rows"), "totals": body.get("totals"),
            "data": _clean(body.get("data") or [])}


HELP = {"GET /ads-gate/metrika?metrics=&dimensions=&filters=&from=&to=":
        f"Метрика сайта (счётчик {COUNTER}), только сводная статистика: до 20 метрик, до 5 "
        "измерений, 500 строк; цель «Заявка» – ym:s:goal545113678reaches; без ClientID, IP, "
        "параметров визитов"}


def routes(db) -> list:
    async def r_metrika(request):
        return await data(request.query)
    return [("GET", "/ads-gate/metrika", "metrika", r_metrika)]
