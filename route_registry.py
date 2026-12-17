"""
Реестр развоза (Фаза 5 плана 2026-07-14-чеклист-водителя-приёмка-на-точке).

После того как логист (Белякова) раскладывает заказы по машинам в Wialon Logistics,
эта штука читает маршрут (машина + порядок + плановое время) через Wialon Remote API,
подтягивает мест/комментарий из МойСклад по № заказа и собирает:
  - реестр водителю: точки его машины по порядку ВЫГРУЗКИ (1→N) + QR на каждую;
  - лист загрузки складу: те же точки в обратном порядке (LIFO — первый на выгрузку
    грузится последним, к дверям).

Команда /реестр (+ /registry) — PDF (обе машины). Доступ: логист/водители/владелец.

Wialon: ресурс заявок 26208, машины 26209 (В 970 СВ 797) / 26210 (К 459 ХК 797) /
26695 (Ларгус Е 898 СР 797, добавлена 2026-08-04, GPS-трекер с 17.09.2026 — время
визита vt у её точек в раскладке есть, как у остальных; без vt порядок идёт по окну tf).
Порядок точки — p.r.i, плановое время — p.r.vt, № заказа МС — поле n.
"""

import os
import io
import json
import time
import asyncio
import logging
from datetime import datetime, timezone, timedelta

import aiohttp
from telegram import Update
from telegram.ext import Application, CommandHandler, MessageHandler, ContextTypes, filters

from moysklad import MS_BASE, get_headers

logger = logging.getLogger(__name__)
_MSK = timezone(timedelta(hours=3))

WIALON_BASE = "https://app.gpsnetwork.ru/wialon/ajax.html"
RESOURCE_ID = 26208
UNITS = {26209: "В 970 СВ 797", 26210: "К 459 ХК 797", 26695: "Е 898 СР 797",
         28198: "С 876 ВМ 997"}  # Портер С876ВМ – с 17.12.2026, водитель Максим Козлов
# Марки — для шапки сообщения складу (собственник, 2026-08-04): «KIA BONGO III — В 970 СВ 797».
UNIT_MODELS = {26209: "KIA BONGO III", 26210: "Hyundai Porter", 26695: "Lada Ларгус",
               28198: "Hyundai Porter"}


def unit_title(uid) -> str:
    """«Марка — номер» для шапки; если марки нет — только номер."""
    num = UNITS.get(uid, str(uid))
    model = UNIT_MODELS.get(uid)
    return f"{model} — {num}" if model else num


# ─── Доступ (переиспользуем whitelist из driver_checklist) ───────────────────

def _allowed(chat_id: int) -> bool:
    import driver_checklist as dc
    return (dc._is_driver(chat_id)
            or chat_id == dc._owner_chat_id()
            or chat_id in dc._logist_chat_ids())


# ─── Wialon: чтение маршрута ──────────────────────────────────────────────────

async def _wialon_call(session, svc, params, sid=None):
    data = {"svc": svc, "params": json.dumps(params)}
    if sid:
        data["sid"] = sid
    async with session.post(WIALON_BASE, data=data) as r:
        return await r.json(content_type=None)


def stop_day(s):
    """Дата (МСК), к которой точка реально относится, или None если времени нет вовсе.

    Приоритет: время визита в раскладке `vt` → окно заявки `tf` → `tt`. Именно vt, а
    не tf: раскладка — решение логиста «эта точка едет сегодня», а окно у ручных
    заявок часто остаётся от копии за прошлый день (кейс «Забрать масляную» 12.08.2026:
    окно 11.08 00:00–23:59, визит в сегодняшнем маршруте В970 в 15:48 — точка выпадала
    у водителя). У точек вне раскладки vt нет → работает tf.
    """
    ref = s.get("vt") or s.get("tf") or s.get("tt")
    return datetime.fromtimestamp(ref, _MSK).date() if ref else None


def _order_key(s):
    """Ключ порядка выгрузки: время визита в раскладке, иначе начало окна, иначе в конец."""
    if s.get("vt") is not None:
        return s["vt"]
    if s.get("tf") is not None:
        return s["tf"]
    return 1 << 62


def stop_days(s) -> set:
    """Все дни (МСК), к которым точка может относиться: день визита в раскладке и
    день окна заявки. Для фильтра «точки на дату» берём объединение, а не одну дату:
    пропущенная точка = недоставленный клиент, а лишняя видна логисту в сводке до
    подтверждения. Практика даёт обе рассинхронизации — ручная заявка со вчерашним
    окном в сегодняшней раскладке (vt свежий, tf старый) и заказ на сегодня, чей vt
    остался от вчерашней раскладки (tf свежий, vt старый). tt — только фолбэк, когда
    ни vt, ни tf нет."""
    days = {datetime.fromtimestamp(t, _MSK).date()
            for t in (s.get("vt"), s.get("tf")) if t}
    if not days and s.get("tt"):
        days = {datetime.fromtimestamp(s["tt"], _MSK).date()}
    return days


async def _fetch_routes_wialon():
    """Раскладка из Wialon Logistics: (routes, order_routes). Бросает исключение, если
    Логистика недоступна — обёртка fetch_routes переключается на ручную раскладку."""
    token = os.getenv("WIALON_TOKEN")
    if not token:
        raise RuntimeError("WIALON_TOKEN не задан")
    async with aiohttp.ClientSession() as session:
        login = await _wialon_call(session, "token/login", {"token": token})
        sid = login.get("eid")
        if not sid:
            raise RuntimeError(f"Wialon login fail: {login}")
        res = await _wialon_call(session, "core/search_item",
                                 {"id": RESOURCE_ID, "flags": 0xffffff}, sid)
        item = res.get("item") or {}
        orders = item.get("orders") or {}
        order_routes = item.get("order_routes") or {}

    routes = {uid: [] for uid in UNITS}
    for o in orders.values():
        uid = o.get("u")
        if uid not in UNITS:
            continue
        p = o.get("p") or {}
        r = p.get("r") or {}
        routes[uid].append({
            "seq": r.get("i"),
            "vt": r.get("vt"),
            "tf": o.get("tf"),
            "tt": o.get("tt"),
            "client": p.get("n") or "?",
            "address": p.get("a") or "",
            "phone": p.get("p") or "",
            "order_no": o.get("n"),
            "note": (p.get("d") or "").strip(),  # комментарий заявки в Логистике (в т.ч. правки логиста)
            "oid": o.get("uid"),  # уникальный id заявки Wialon — для матча с order_routes.ord
            "has_cid": bool(p.get("cid")),  # cid → заявку создал мост; без cid → ручная в Логистике
            "lat": o.get("y"),
            "lon": o.get("x"),
        })

    # (c) Гард дублей. Мост всегда ставит cid = id заказа МС. Если у № есть мостовая
    # заявка (с cid) на какой-то машине, то ручные копии того же № БЕЗ cid — дубли
    # (риск двойной доставки). Отбрасываем их, оставляя мостовую как источник правды.
    # Ключ гарда — (№ заказа, ДЕНЬ), а не один №: заказ, не доставленный вчера и
    # перевыставленный логистом вручную на сегодня, — не дубль, а перенос. Без даты
    # вчерашняя мостовая заявка съедала сегодняшнюю ручную (кейс 03483 от 12.08.2026:
    # заказ ушёл в статус «Отгружен» → мост новую заявку не создаёт, логист вбил руками).
    cid_keys = {(s["order_no"], stop_day(s)) for v in routes.values() for s in v
                if s.get("has_cid")}
    for uid in routes:
        kept = []
        for s in routes[uid]:
            if (not s.get("has_cid")) and (s.get("order_no"), stop_day(s)) in cid_keys:
                logger.warning("fetch_routes: отброшен дубль-сирота №%s на unit %s (есть мостовая копия на тот же день)",
                               s.get("order_no"), uid)
                continue
            kept.append(s)
        routes[uid] = kept

    # (c2) Второй вид дубля — ДВЕ ручные копии одного № в один день на одной машине
    # (логист копирует заявку и забывает удалить исходную; гард (c) их не ловит, там
    # нужна мостовая копия). Один заказ на одну машину в один день едет один раз →
    # оставляем первую по времени визита. Ключ по сырому order_no, без нормализации:
    # логист дописывает в поле заметки («00371 (Истринский…)»), и склейка по числу
    # схлопнула бы разные точки.
    for uid in routes:
        seen, kept = set(), []
        for s in sorted(routes[uid], key=_order_key):
            key = (s.get("order_no"), stop_day(s))
            if (not s.get("has_cid")) and key in seen:
                logger.warning("fetch_routes: отброшена вторая ручная копия №%s на unit %s (%s)",
                               s.get("order_no"), uid, key[1])
                continue
            seen.add(key)
            kept.append(s)
        routes[uid] = kept

    # (a) Фолбэк имени клиента из МС для оставшихся точек без имени ('?') — это ручные
    # заявки логиста без cid (мост имя проставляет всегда), не дубли.
    unnamed = sorted({s["order_no"] for v in routes.values() for s in v
                      if s.get("order_no") and (not s.get("client") or s["client"] == "?")})
    if unnamed:
        try:
            names = await _ms_names_by_order(unnamed)
            for v in routes.values():
                for s in v:
                    if (not s.get("client") or s["client"] == "?") and names.get(s.get("order_no")):
                        s["client"] = names[s["order_no"]]
        except Exception as e:
            logger.warning("fetch_routes: фолбэк имён из МС упал: %s", e)

    # (b) Порядок выгрузки — по времени визита vt (монотонно, надёжно), а не по seq:
    # seq у сирот из разных раскладок коллизирует (несколько seq=0) и сбивает нумерацию.
    # После сортировки перенумеровываем seq 0..N — канон для списка/реестра/LIFO.
    for uid in routes:
        routes[uid].sort(key=_order_key)
        for i, s in enumerate(routes[uid]):
            s["seq"] = i
    return routes, order_routes


async def _merge_manual(routes: dict, wialon_ok: bool) -> dict:
    """Подмешать аварийную раскладку логиста (manual_route) к тому, что дала Логистика.

    Правило простое и безопасное от двойной доставки: ручная точка едет, только если
    (а) Логистика не дала по этой машине на этот день НИ ОДНОЙ точки — то есть она либо
    лежит, либо раскладки там нет, и (б) этого № заказа на этот день нет ни на одной
    машине. Пока Wialon жив и раскладка в нём есть, ручной источник не вмешивается.
    """
    try:
        import manual_route
        manual = await manual_route.build_routes_window()
    except Exception as e:
        logger.warning("fetch_routes: ручная раскладка недоступна: %s", e)
        return routes
    if not any(manual.values()):
        return routes
    seen = {(s.get("order_no"), stop_day(s)) for v in routes.values() for s in v}
    covered = {(uid, stop_day(s)) for uid, v in routes.items() for s in v}
    added = 0
    for uid, stops in manual.items():
        keep = []
        for s in stops:
            d = stop_day(s)
            if wialon_ok and (uid, d) in covered:
                continue
            if (s.get("order_no"), d) in seen:
                continue
            seen.add((s.get("order_no"), d))
            keep.append(s)
        if keep:
            routes.setdefault(uid, []).extend(keep)
            added += len(keep)
    if added:
        logger.info("fetch_routes: добавлено %d точек из ручной раскладки (Логистика %s)",
                    added, "жива" if wialon_ok else "недоступна")
    return routes


# ─── Утверждённая раскладка «Развозки» (план 2026-10-16-логистика-всё-в-развозке) ──
# На дату, где логист нажал «Утвердить» в «Развозке», раскладка берётся оттуда, а не
# из Логистики: логист больше не повторяет её руками в Логистике. Заявки моста в
# Логистике остаются – из них берём телефон, комментарий, точное окно и oid.

def approved_plans(days) -> dict:
    """{день: plan} – последняя утверждённая версия «Развозки» на каждый день.
    Выключатель – env RAZVOZKA_SOURCE=1 (без него источник прежний – Логистика)."""
    if os.getenv("RAZVOZKA_SOURCE") != "1":
        return {}
    try:
        import manual_route
        if manual_route._DB is None or not days:
            return {}
        rows = manual_route._DB._fetchall(
            "SELECT DISTINCT ON (snap_date) snap_date, plan FROM ad_approved_plan "
            "WHERE snap_date = ANY(%s) ORDER BY snap_date, approved_at DESC, id DESC",
            (list(days),))
    except Exception as e:
        logger.warning("approved_plans: %s", e)
        return {}
    out = {}
    for r in rows or []:
        plan = r["plan"]
        if isinstance(plan, str):
            plan = json.loads(plan)
        out[r["snap_date"]] = plan
    return out


def _approved_window_days():
    today = datetime.now(_MSK).date()
    return [today + timedelta(days=d) for d in (-1, 0, 1, 2, 3)]  # +3: в пятницу – понедельник


def _hour_ts(day, h):
    if h is None:
        return None
    hh = float(h)
    dt = datetime(day.year, day.month, day.day, tzinfo=_MSK) + timedelta(hours=hh)
    return int(dt.timestamp())


def _match_wialon(st: dict, pool: list):
    """Заявка моста в Логистике для точки «Развозки»: доставка – по № заказа,
    забор – «ЗАБОР 00123» в «Развозке» против «ЗАБОР 00123: Поставщик» в Логистике."""
    no = str(st.get("order_no") or "")
    for s in pool:
        n = str(s.get("order_no") or "")
        if n == no or (no.startswith("ЗАБОР") and n.startswith(no + ":")):
            return s
    return None


FREE_PREFIX = "ТОЧКА "   # своя точка «Развозки» (autodispatch.live_pool.FREE_PREFIX)


def is_free_point(order_no) -> bool:
    return str(order_no or "").startswith(FREE_PREFIX)


def apply_approved(routes: dict, plans: dict) -> dict:
    """Заменить точки утверждённых дней точками «Развозки». Порядок – как утвердил
    логист. Остальные дни не трогаем. Наёмная и нераспределённые в маршруты машин
    не идут (как и раньше: в Логистике у них нет машины)."""
    if not plans:
        return routes
    days = set(plans)
    pool = [s for v in routes.values() for s in v]
    out = {uid: [s for s in v if not (stop_days(s) & days)] for uid, v in routes.items()}
    for day, plan in sorted(plans.items()):
        for unit in plan.get("units") or []:
            uid = unit.get("unit_id")
            if uid not in UNITS:
                continue
            stops = sorted(unit.get("stops") or [], key=lambda s: s.get("seq") or 0)
            for st in stops:
                w = _match_wialon(st, [s for s in pool if day in stop_days(s)]) or {}
                # Своя точка логиста («ТОЧКА 7», 21.10.2026): забор вне МойСклада – Керхер,
                # спецодежда, склад в Химках. Что забрать – в комментарии точки «Развозки».
                is_free = bool(st.get("free")) or is_free_point(st.get("order_no"))
                is_pickup = (is_free or st.get("kind") == "pickup"
                             or str(st.get("order_no") or "").startswith("ЗАБОР"))
                tf = w.get("tf") or _hour_ts(day, st.get("win_from"))
                tt = w.get("tt") or _hour_ts(day, st.get("win_to"))
                if not tf and not tt:
                    tf = _hour_ts(day, 12)
                out.setdefault(uid, []).append({
                    "seq": None,
                    "vt": None,  # плановое время по точкам – Ф2 (от выезда по дорогам)
                    "tf": tf,
                    "tt": tt,
                    "client": w.get("client") if w.get("client") not in (None, "", "?") else (st.get("client") or "?"),
                    "address": st.get("address") or w.get("address") or "",
                    "phone": w.get("phone") or "",
                    "order_no": w.get("order_no") or st.get("order_no"),
                    "note": w.get("note") or (st.get("comment") or "" if is_free else ""),
                    "oid": w.get("oid"),
                    "has_cid": True,  # гарды дублей ищут сирот без cid – эти не сироты
                    "lat": st.get("lat") if st.get("lat") is not None else w.get("lat"),
                    "lon": st.get("lon") if st.get("lon") is not None else w.get("lon"),
                    "approved": True,
                    "plan_day": day.isoformat(),
                    "service_min": st.get("service_min"),  # Ф3: минут на точке по статистике клиента
                    **({"is_pickup": True} if is_pickup else {}),
                    **({"is_free": True} if is_free else {}),
                })
    # Порядок: точки неутверждённых дней – как были, утверждённые – в порядке логиста.
    for uid, v in out.items():
        for i, s in enumerate(v):
            s["seq"] = i
    logger.info("fetch_routes: раскладка «Развозки» на %s",
                ", ".join(d.strftime("%d.%m") for d in sorted(days)))
    return out


async def overlay_approved(routes: dict) -> dict:
    plans = await asyncio.to_thread(approved_plans, _approved_window_days())
    routes = apply_approved(routes, plans)
    if plans:
        try:
            await _fill_plan_times(routes)
        except Exception as e:
            logger.warning("плановое время точек: %s", e)
    return routes


# ─── Плановое время точек от выезда (Ф2 плана 2026-10-16-логистика-всё-в-развозке) ──
# Выезд – кнопка «Выезд ЧЧ:ММ» в «Маршрутах» (route_dispatch.depart_hm). Дальше та же
# модель, что у «Развозки» (autodispatch/routing.py): плечи по дорогам OSRM × 1.21
# (пробки), приехал раньше начала окна – ждёт, выгрузка – `service_min` точки из
# «Развозки» (медиана стоянок клиента, Ф3), иначе 8 мин. Пишем в `vt_plan`,
# а не в `vt`: от `vt` считаются сигналы «отставание от графика» / «нестыковка», а они
# до Ф7 (начало маршрута = фактический выезд по GPS) врут – Алёна на них жаловалась.
TRAFFIC_FACTOR = 1.21
SERVICE_MIN = 8.0
_LEGS_CACHE: dict = {}


async def _osrm_legs(pts):
    """Длительности плеч (сек, без пробок) по дорогам между точками по порядку; None – нет связи."""
    if len(pts) < 2:
        return []
    key = tuple(pts)
    if key in _LEGS_CACHE:
        return _LEGS_CACHE[key]
    base = (os.getenv("OSRM_URL") or "").rstrip("/")
    if not base:
        return None
    coords = ";".join(f"{lon:.6f},{lat:.6f}" for lat, lon in pts)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{base}/route/v1/driving/{coords}",
                                   params={"overview": "false"},
                                   timeout=aiohttp.ClientTimeout(total=10)) as r:
                data = await r.json(content_type=None)
        legs = [float(l.get("duration") or 0) for l in data["routes"][0]["legs"]]
    except Exception as e:
        logger.warning("OSRM: %s", e)
        return None
    if len(_LEGS_CACHE) > 500:
        _LEGS_CACHE.clear()
    _LEGS_CACHE[key] = legs
    return legs


def _geo(s):
    lat, lon = s.get("lat"), s.get("lon")
    if lat in (None, "", 0) or lon in (None, "", 0):
        return None
    return (round(float(lat), 6), round(float(lon), 6))


def plan_times(stops, depart_ts, legs):
    """Плановое время начала выгрузки каждой точки (unix) по порядку объезда.
    legs – плечи (сек без пробок) база→1-я точка с координатами→следующая…;
    у точки без координат времени нет (None), выгрузку всё равно учитываем."""
    t = float(depart_ts)
    out, li = [], 0
    for s in stops:
        if _geo(s) is None:
            out.append(None)
        else:
            t += legs[li] * TRAFFIC_FACTOR
            li += 1
            if s.get("tf") and t < s["tf"]:
                t = float(s["tf"])
            out.append(int(t))
        t += float(s.get("service_min") or SERVICE_MIN) * 60
    return out


# ─── Фактический выезд со склада по треку (Ф7) ──────────────────────────────
# Машина побывала на складе (≤ DEP_R_M) и уехала минимум на DEP_STAY_MIN. Опрос «где
# машина сейчас» для этого не годится: В970 ночует в Химках, и первая проверка дня
# в 07:00 видела её «вне склада» – в unit_departure писалось 07:03 вместо 08:12.
DEP_R_M = 500
DEP_STAY_MIN = 15
_DEP_TRIED: dict = {}


def _dist_m(a, b) -> float:
    import math
    dlat = math.radians(a[0] - b[0])
    dlon = math.radians(a[1] - b[1]) * math.cos(math.radians(a[0]))
    return 6371000.0 * math.hypot(dlat, dlon)


def departure_from_track(msgs, base=(55.633297, 38.104351)):
    """Время выезда (unix) по сообщениям трека [(t, lat, lon), ...] по возрастанию t:
    первый уход дальше DEP_R_M после стоянки на складе, без возврата DEP_STAY_MIN."""
    seen, i, n = False, 0, len(msgs)
    while i < n:
        t, lat, lon = msgs[i]
        if _dist_m((lat, lon), base) <= DEP_R_M:
            seen = True
        elif seen:
            back = any(_dist_m((la, lo), base) <= DEP_R_M
                       for tt, la, lo in msgs[i + 1:] if tt - t <= DEP_STAY_MIN * 60)
            if not back:
                return int(t)
        i += 1
    return None


def _dep_fact_get(uid, day):
    try:
        import manual_route
        r = manual_route._DB._fetchone(
            "SELECT dep_fact FROM unit_departure WHERE unit_id=%s AND snap_date=%s", (uid, day))
        return r["dep_fact"].timestamp() if r and r.get("dep_fact") else None
    except Exception as e:
        logger.warning("dep_fact get: %s", e)
        return None


def _dep_fact_set(uid, day, ts):
    try:
        import manual_route
        manual_route._DB._execute(
            "INSERT INTO unit_departure (unit_id, snap_date, dep_fact) VALUES (%s,%s,to_timestamp(%s)) "
            "ON CONFLICT (unit_id, snap_date) DO UPDATE SET dep_fact=EXCLUDED.dep_fact", (uid, day, ts))
    except Exception as e:
        logger.warning("dep_fact set: %s", e)


async def fact_departure(uid, day):
    """Фактический выезд машины сегодня (unix) или None – ещё на складе / трека нет.
    Найденный запоминаем в unit_departure.dep_fact; не найден – пробуем не чаще раза в 3 мин."""
    if day != datetime.now(_MSK).date() or _DB_missing():
        return None
    ts = await asyncio.to_thread(_dep_fact_get, uid, day)
    if ts:
        return ts
    if time.time() - _DEP_TRIED.get((uid, day), 0) < 180:
        return None
    _DEP_TRIED[(uid, day)] = time.time()
    t0 = int(datetime(day.year, day.month, day.day, 4, tzinfo=_MSK).timestamp())
    try:
        async with aiohttp.ClientSession() as session:
            login = await _wialon_call(session, "token/login", {"token": os.getenv("WIALON_TOKEN")})
            sid = login.get("eid")
            if not sid:
                return None
            r = await _wialon_call(session, "messages/load_interval",
                                   {"itemId": uid, "timeFrom": t0, "timeTo": int(time.time()),
                                    "flags": 1, "flagsMask": 65281, "loadCount": 20000}, sid)
    except Exception as e:
        logger.warning("fact_departure %s: %s", uid, e)
        return None
    msgs = [(m["t"], m["pos"]["y"], m["pos"]["x"]) for m in (r.get("messages") or []) if m.get("pos")]
    ts = departure_from_track(msgs, BASE_ILINSKY)
    if ts:
        await asyncio.to_thread(_dep_fact_set, uid, day, ts)
    return ts


def _DB_missing() -> bool:
    try:
        import manual_route
        return manual_route._DB is None
    except Exception:
        return True


async def _fill_plan_times(routes: dict) -> None:
    import route_dispatch as rd
    for uid, stops in routes.items():
        days = sorted({s["plan_day"] for s in stops if s.get("plan_day")})
        for d in days:
            day_stops = [s for s in stops if s.get("plan_day") == d]
            day = datetime.fromisoformat(d)
            # Ф7: машина уже уехала – время точек от фактического выезда, и только тогда
            # включаем `vt` (от него сигналы «не успеваем в окно»). До выезда – от плана.
            fact = await fact_departure(uid, day.date())
            if fact:
                depart_ts = fact
            else:
                hm = await asyncio.to_thread(rd.plan_depart_hm, d, uid)
                hh, mm = (int(x) for x in hm.split(":"))
                depart_ts = datetime(day.year, day.month, day.day, hh, mm, tzinfo=_MSK).timestamp()
            pts = [BASE_ILINSKY] + [g for g in map(_geo, day_stops) if g]
            legs = await _osrm_legs(pts)
            if legs is None:
                continue
            for s, vt in zip(day_stops, plan_times(day_stops, depart_ts, legs)):
                s["vt_plan"] = vt
                if fact:
                    s["vt"] = vt
                    s["dep_fact"] = int(fact)


async def fetch_routes_checked():
    """(routes, order_routes, wialon_ok) — как fetch_routes(with_meta=True), плюс признак,
    ответила ли Логистика. Нужен странице водителя: пустой маршрут при недоступной
    Логистике — это сбой связи, а не «маршрут не построен» (08.10.2026 водитель Porter
    увидел 0 точек при подтверждённом маршруте из 6)."""
    try:
        routes, order_routes = await _fetch_routes_wialon()
        wialon_ok = True
    except Exception as e:
        logger.warning("fetch_routes: Логистика недоступна (%s) — беру ручную раскладку", e)
        routes, order_routes, wialon_ok = {uid: [] for uid in UNITS}, {}, False
    routes = await _merge_manual(routes, wialon_ok)
    routes = await overlay_approved(routes)
    await _apply_address_moves(routes)
    return routes, order_routes, wialon_ok


async def _apply_address_moves(routes: dict) -> None:
    """Адрес заказа поменяли в МойСклад, когда заявка уже стояла в маршруте: Wialon её
    не правит, водитель ехал по старому адресу (заказ 04572, 09.10.2026: в маршруте
    Гостиничный, на коробке – Бехтерева). Мост пишет такие заказы в address_moves –
    подставляем новый адрес и точку (страница водителя, реестр, ссылка маршрута) и
    помечаем точку addr_changed_from, чтобы водитель увидел, что адрес сменился."""
    try:
        import manual_route
        if manual_route._DB is None:
            return
        rows = await asyncio.to_thread(
            manual_route._DB._fetchall,
            "SELECT ms_order_name, deliv_date, old_address, new_address, lat, lon "
            "FROM address_moves WHERE deliv_date >= CURRENT_DATE - 1")
    except Exception as e:
        logger.warning("fetch_routes: address_moves недоступна: %s", e)
        return
    moves = {(r["ms_order_name"], r["deliv_date"]): r for r in rows or []}
    if not moves:
        return
    for v in routes.values():
        for s in v:
            if not s.get("has_cid"):
                continue  # ручную точку логист ведёт сам
            m = next((moves[(s.get("order_no"), d)] for d in stop_days(s)
                      if (s.get("order_no"), d) in moves), None)
            if not m:
                continue
            s["addr_changed_from"] = s.get("address") or m.get("old_address") or ""
            s["address"] = m["new_address"]
            if m.get("lat") and m.get("lon"):
                s["lat"], s["lon"] = m["lat"], m["lon"]


async def fetch_routes(with_meta: bool = False):
    """Возвращает {unit_id: [stop,...]} по машинам, точки отсортированы по порядку выгрузки.
    stop = {seq, vt, tf, tt, client, address, phone, order_no, oid, ...}.
    with_meta=True → кортеж (routes, order_routes) — order_routes нужен для пробега (mileage_km).

    Источник — Wialon Logistics; когда она недоступна (с 08.09.2026 провайдер отдаёт
    ACCESS_DENIED_BY_SITENAME), берём аварийную раскладку логиста из manual_route,
    иначе водители остаются без реестра, а отгрузки — без статусов."""
    routes, order_routes, _ = await fetch_routes_checked()
    if with_meta:
        return routes, order_routes
    return routes


def mileage_km(order_routes, uid, stop_oids):
    """Плановый пробег маршрута машины (км) из Wialon order_routes.summary.mileage.
    Матчим по пересечению id заявок (order_routes[*].ord = список oid), а не по дате —
    у машины бывает несколько исторических раскладок; берём ту, что реально накрывает
    текущие точки. Возвращает округлённые км или None."""
    if not order_routes:
        return None
    stop_set = {o for o in (stop_oids or []) if o}
    if not stop_set:
        return None
    best, best_ov = None, 0
    routes = order_routes.values() if isinstance(order_routes, dict) else order_routes
    for r in routes:
        if (r.get("st") or {}).get("u") != uid:
            continue
        ov = len(set(r.get("ord") or []) & stop_set)
        if ov > best_ov:
            best_ov, best = ov, r
    if not best:
        return None
    m = (best.get("summary") or {}).get("mileage")
    return round(m / 1000.0, 1) if m else None


# ─── Навигационная ссылка Яндекс.Карт ─────────────────────────────────────────

# База Ильинский (производство, Рабочая ул. 48/8) — старт развоза.
# Координата сверена геокодером DaData 2026-07-29 (совпала с точкой из ручного
# маршрута Беляковой 55.633302,38.104360). (lat, lon).
BASE_ILINSKY = (55.633297, 38.104351)


# Лимит точек в ОДНОЙ ссылке Яндекс.Карт. Проверено в браузере 2026-08-24: ссылки на 16,
# 20, 21, 25 и 30 точек открываются целиком, хвост НЕ режется (прежние «~10» из веб-справки
# не подтвердились). На 20 точках панель адресов заполняется штатно; свыше 20 Яндекс
# показывает плашку «На маршруте может быть только 20 точек» — маршрут строит, но это его
# объявленный предел, и как поведёт себя приложение Карт на телефоне водителя — не проверено.
# Поэтому держим 20. Больше — дробим на части с перекрытием.
YA_MAX_WAYPOINTS = 20


def _route_points(stops, with_base: bool):
    """Список координат маршрута (lat, lon) по порядку выгрузки. База Ильинский первой
    (with_base). Подряд идущие одинаковые координаты схлопываются — несколько заказов
    одному клиенту (один адрес) не должны занимать несколько точек в ссылке."""
    pts = []
    if with_base:
        pts.append(BASE_ILINSKY)
    for s in stops or []:
        lat, lon = s.get("lat"), s.get("lon")
        if lat in (None, "", 0) or lon in (None, "", 0):
            continue
        c = (round(float(lat), 6), round(float(lon), 6))
        if pts and pts[-1] == c:  # тот же адрес подряд
            continue
        pts.append(c)
    return pts


def _ya_url(pts) -> str:
    rtext = "~".join(f"{lat:.6f},{lon:.6f}" for lat, lon in pts)
    return f"https://yandex.ru/maps/?mode=routes&rtext={rtext}&rtt=auto"


def yandex_route_urls(stops, with_base: bool = True, max_wp: int = YA_MAX_WAYPOINTS):
    """Ссылки на маршрут в Яндекс.Картах (старт база Ильинский → точки по порядку выгрузки).
    Если точек больше лимита Яндекса — дробит ЖАДНО: первая ссылка забивается по максимуму
    (max_wp точек), остаток уходит в следующие (напр. 16 точек → 10+7, 11 → 10+2). Между
    частями перекрытие в 1 точку, чтобы они стыковались (последняя точка части = первая
    точка следующей). Части идут последовательно.
    Возвращает список URL (обычно 1) или [] если валидных точек < 2."""
    pts = _route_points(stops, with_base)
    n = len(pts)
    if n < 2:
        return []
    if n <= max_wp:
        return [_ya_url(pts)]
    urls, start = [], 0
    while start < n - 1:
        end = min(start + max_wp - 1, n - 1)  # индекс включительно; в части ≤ max_wp точек
        urls.append(_ya_url(pts[start:end + 1]))
        start = end                           # следующая часть — с последней точки текущей (перекрытие 1)
    return urls


def yandex_route_url(stops, with_base: bool = True) -> str | None:
    """Первая (обычно единственная) ссылка маршрута — тонкая обёртка над yandex_route_urls."""
    urls = yandex_route_urls(stops, with_base=with_base)
    return urls[0] if urls else None


# ─── МойСклад: мест/комментарий по № заказа ──────────────────────────────────

# Теги-фамилии менеджеров ОП → отображаемое имя (для колонки «Ответственный»).
_MANAGER_TAG_NAMES = {
    "скляр": "Скляр Инесса",
    "белов": "Белов Руслан",
    "баласанян": "Баласанян Карина",
    "коликов": "Коликов",
    "дьяченко": "Дьяченко Ирина",
    "кормилицын": "Кормилицын Антон",
}


def _fmt_weight(w) -> str:
    """5.415 → '5.415', 12.0 → '12'. Товар считается в кг, вес = сумма количеств позиций."""
    if not w:
        return ""
    return f"{w:.3f}".rstrip("0").rstrip(".")


async def _ms_names_by_order(order_numbers) -> dict:
    """{order_no: agent_name} — лёгкий резолв имени клиента по № заказа.
    Нужен для точек, где имя в Wialon пустое ('?'): логист не подписал точку в Логистике."""
    out = {}
    if not order_numbers:
        return out
    headers = get_headers()
    import urllib.parse
    async with aiohttp.ClientSession() as session:
        for no in order_numbers:
            try:
                f = urllib.parse.quote(f"name={no}")
                url = f"{MS_BASE}/entity/customerorder?filter={f}&expand=agent&limit=1"
                async with session.get(url, headers=headers) as r:
                    rows = (await r.json()).get("rows", []) if r.status == 200 else []
                if rows:
                    nm = ((rows[0].get("agent") or {}).get("name") or "").strip()
                    if nm:
                        out[no] = nm
            except Exception as e:
                logger.warning("_ms_names_by_order %s: %s", no, e)
    return out


async def _ms_extra_by_order(order_numbers, names=None) -> dict:
    """{order_no: {places, comment, weight, manager, phone, zdraste}} — из заказов МС по номеру.
    weight — суммарный вес (кг = сумма количеств позиций); manager — из тега контрагента;
    phone/zdraste — из карточки контрагента (телефон и флаг-тег «здрасте»).
    names={order_no: имя точки Wialon} — для матча заборов по названию поставщика, не только по номеру."""
    out = {}
    if not order_numbers:
        return out
    headers = get_headers()
    import urllib.parse

    def _parse(co):
        places = None
        win_from = win_to = ""
        checklist_raw = ""
        for a in co.get("attributes", []) or []:
            nm = a.get("name")
            if nm == "Количество мест":
                places = a.get("value")
            elif nm == ATTR_WINDOW_FROM:
                win_from = _attr_time(a.get("value"))
            elif nm == ATTR_WINDOW_TO:
                win_to = _attr_time(a.get("value"))
            elif nm == ATTR_DRIVER_CHECKLIST:
                checklist_raw = (a.get("value") or "").strip()
        # вес = сумма количеств позиций (рыба/морепродукты продаются в кг)
        weight = 0.0
        max_price = 0.0   # макс. цена позиции, ₽ — по ней веб-приёмка узнаёт образцы (≤ 1 ₽)
        for p in (co.get("positions") or {}).get("rows", []):
            weight += p.get("quantity") or 0
            max_price = max(max_price, (p.get("price") or 0) / 100.0)
        # менеджер / телефон / «здрасте» из контрагента
        agent = co.get("agent") or {}
        tags = [str(t).strip().lower() for t in (agent.get("tags") or [])]
        manager = next((_MANAGER_TAG_NAMES[t] for t in tags if t in _MANAGER_TAG_NAMES), "")
        # Комментарий приёмки для водителя — из поля «Комментарий» ПОД адресом доставки
        # (shipmentAddressFull.comment): туда менеджеры пишут контакт/телефон/окно/условия.
        # Стандартное поле «Комментарий» заказа (description) — производственное (партии,
        # разделка, сроки), водителю не показываем.
        addr_comment = ((co.get("shipmentAddressFull") or {}).get("comment") or "").strip()
        restaurant = ""
        for a in agent.get("attributes") or []:
            if a.get("name") == CP_ATTR_RESTAURANT:
                restaurant = " ".join(str(a.get("value") or "").split())
                break
        return {
            "places": places,
            "comment": addr_comment,
            "weight": weight,
            "manager": manager,
            # Телефон приёмки водитель берёт из Комментария под адресом доставки (менеджеры
            # вписывают контакт туда). Поле «Телефон» карточки контрагента больше НЕ тянем.
            "win_from": win_from,   # «Окно доставки с (время)» → HH:MM
            "win_to": win_to,       # «Окно доставки до (время)» → HH:MM
            "zdraste": "здрасте" in tags,
            "max_price_rub": max_price,
            "sum_rub": (co.get("sum") or 0) / 100.0,
            # Поручения водителю на точке (сырой текст доп.поля) — веб-чеклист делает
            # из них отдельные пункты-распоряжения (driver_checklist.driver_tasks).
            "checklist_raw": checklist_raw,
            # «Название ресторана» из карточки контрагента — мельче рядом с юрлицом
            "restaurant": restaurant,
            # Комментарий заказа (производственный) водителю не показываем — он нужен
            # только чтобы отличить приписку логиста в заявке от данных МС (manual_note).
            "descr": (co.get("description") or "").strip(),
        }

    # Заказы тянем ПАЧКАМИ: условия по одному полю в фильтре МС объединяются по ИЛИ,
    # поэтому 20 точек = 1 запрос вместо 20. Раньше был GET на каждую точку — на «густом»
    # дне это десятки round-trip'ов подряд, из-за них реестр и собирался долго.
    _BATCH = 20
    sem = asyncio.Semaphore(4)

    async def _batch(session, nos):
        async with sem:
            try:
                f = urllib.parse.quote(";".join(f"name={no}" for no in nos))
                # expand=positions (без .assortment): из позиций нужны только quantity и
                # price — карточки товаров тянуть незачем, с ними ответ вдвое тяжелее.
                url = (f"{MS_BASE}/entity/customerorder?filter={f}"
                       f"&expand=positions,agent&limit=100")
                async with session.get(url, headers=headers) as r:
                    rows = (await r.json()).get("rows", []) if r.status == 200 else []
                return {row.get("name"): _parse(row) for row in rows if row.get("name")}
            except Exception as e:
                logger.warning("_ms_extra_by_order batch %s: %s", nos[:3], e)
                return {}

    # Сначала — заборы товара (заказы поставщику с нашей машиной). Их номера НЕ резолвим
    # как customerorder: в МС бывает совпадающий по номеру заказ покупателя (другая сущность).
    pickups = await _ms_pickup_by_order(order_numbers, names=names)
    out.update(pickups)
    rest = [no for no in order_numbers if no not in pickups]

    async with aiohttp.ClientSession() as session:
        chunks = [rest[i:i + _BATCH] for i in range(0, len(rest), _BATCH)]
        results = await asyncio.gather(*(_batch(session, c) for c in chunks))
    rest_set = set(rest)
    for found in results:
        for no, data in found.items():
            if data is not None and no in rest_set:
                out[no] = data
    return out


# ─── Заборы товара (заказы поставщику с нашей машиной) ────────────────────────

# Значения справочника «Автомобиль на Доверенность» = НАШИ 3 машины (UUID значения customentity).
# Источник: memory reference_f2b_pickup_via_purchaseorder_car. Чужие (Газель/Peugeot, регион 790)
# в набор НЕ входят — забор на чужом транспорте нам в реестр не нужен.
_OUR_PICKUP_CARS = {
    "c1136692-f693-11f0-0a80-147c0004c634",  # KIA BONGO III (В 970 СВ / 797)
    "e8a8abdb-b264-11f0-0a80-17240021276f",  # Hyundai Porter 2 (К 459 ХК / 797)
    "da849c4f-0663-11f1-0a80-09cc000ab1fd",  # LADA LARGUS (Е 898 СР / 797)
    "d9765727-efd6-11f1-0a80-22de00144257",  # Hyundai Porter 2 (C 876 BM / 997), с 17.12.2026
}
_ATTR_PICKUP_CAR = "Автомобиль на Доверенность"
_ATTR_PICKUP_ADDR = "Адрес забора"
_ATTR_PICKUP_DRIVER = "Водитель, которому выдана Доверенность"
_ATTR_PICKUP_COMMENT = "Комментарий водителю"  # driver-facing коммент ЗП (аналог адресного у доставки)


def _customentity_value_id(attr) -> str:
    """UUID выбранного значения справочника из value.meta.href (последний сегмент)."""
    v = attr.get("value")
    if isinstance(v, dict):
        href = (v.get("meta") or {}).get("href") or ""
        return href.rstrip("/").split("/")[-1]
    return ""


def _parse_pickup_po(po) -> dict:
    """Заказ поставщику → pickup_dict, если «Автомобиль на Доверенность» = наша машина; иначе None.
    ВНИМАНИЕ: «Водитель…» и «Автомобиль…» — customentity (value = dict), берём .name, не .strip()."""
    car_id = car_name = addr = driver = drv_comment = ""
    win_from = win_to = ""
    for a in po.get("attributes", []) or []:
        nm = a.get("name")
        v = a.get("value")
        if nm == _ATTR_PICKUP_CAR:
            car_id = _customentity_value_id(a)
            car_name = (v.get("name") if isinstance(v, dict) else (v or ""))
        elif nm == _ATTR_PICKUP_DRIVER:
            driver = (v.get("name") if isinstance(v, dict) else (v or "")).strip()
        elif nm == _ATTR_PICKUP_ADDR:
            addr = (v if isinstance(v, str) else "").strip()
        elif nm == _ATTR_PICKUP_COMMENT:
            drv_comment = (v if isinstance(v, str) else "").strip()
        elif nm == ATTR_WINDOW_FROM:
            win_from = _attr_time(v)
        elif nm == ATTR_WINDOW_TO:
            win_to = _attr_time(v)
    if car_id not in _OUR_PICKUP_CARS:
        return None
    agent = po.get("agent") or {}
    owner = po.get("owner") or {}
    weight = 0.0
    for p in (po.get("positions") or {}).get("rows", []):
        weight += p.get("quantity") or 0
    return {
        "is_pickup": True,
        "client": (agent.get("name") or "").strip(),   # поставщик
        "address": addr,                               # «Адрес забора»
        # Комментарий водителю (поле ЗП) — аналог адресного комментария доставки.
        # Фолбэка на description НЕТ: там условия закупки для поставщика («2млн, 14
        # календарных дней»), водителю это мусор (замечание Беляковой 26.08.2026).
        "comment": drv_comment,
        "manager": (owner.get("name") or "").strip(),  # закупщик = автор ЗП
        "driver": driver,
        "car": car_name,
        "weight": weight,
        "places": None,
        "win_from": win_from, "win_to": win_to, "zdraste": False,
    }


def _norm_name(s) -> str:
    """Нормализация названия для матча точки Логистики с поставщиком ЗП: без кавычек, upper, схлоп пробелов.
    'ООО \"АСАГИ-ФИШ\"' → 'ООО АСАГИ-ФИШ'."""
    if not s:
        return ""
    for ch in '«»""“”„':
        s = s.replace(ch, "")
    return " ".join(s.upper().split())


_PICKUP_CACHE = {}        # url заказов поставщику -> (mono_ts, rows)
_PICKUP_CACHE_TTL = 300   # сек


def _pickup_cache_get(key):
    hit = _PICKUP_CACHE.get(key)
    if hit and (time.monotonic() - hit[0]) < _PICKUP_CACHE_TTL:
        return hit[1]
    return None


async def _ms_pickup_by_order(order_numbers, names=None) -> dict:
    """{order_no: pickup_dict} — точки ЗАБОРА (заказы поставщику с нашей машиной в «Автомобиль на
    Доверенность»). ОДИН пакетный запрос свежих ЗП (окно 14 дней). Матч точки к ЗП по НОМЕРУ, а если
    не сошёлся — по НАЗВАНИЮ ПОСТАВЩИКА (логист в Логистике часто пишет номер с опечаткой или свой
    текст, а имя поставщика совпадает). names={order_no: имя точки из Wialon}."""
    out = {}
    wanted = {str(n) for n in order_numbers if n}
    if not wanted:
        return out
    names = names or {}
    headers = get_headers()
    import urllib.parse
    since = (datetime.now(_MSK) - timedelta(days=14)).strftime("%Y-%m-%d 00:00:00")
    flt = urllib.parse.quote(f"moment>={since}")
    base = (f"{MS_BASE}/entity/purchaseorder?filter={flt}"
            f"&expand=agent,owner,positions&order=moment,desc&limit=100")
    by_number, by_supplier = {}, {}   # ЗП.name -> pickup ; norm(поставщик) -> pickup

    async def _page(session, offset):
        try:
            async with session.get(f"{base}&offset={offset}", headers=headers) as r:
                if r.status != 200:
                    logger.warning("_ms_pickup_by_order fetch off=%s: HTTP %s", offset, r.status)
                    return []
                return ((await r.json()).get("rows", []))
        except Exception as e:
            logger.warning("_ms_pickup_by_order fetch off=%s: %s", offset, e)
            return []

    # Список ЗП кэшируем: это самый тяжёлый вызов реестра (до 5 страниц по 100 с expand), а
    # заборы меняются редко. Без кэша каждый заход водителя на веб-чеклист тянул его заново и
    # ловил 429 от МС — страница строилась десятками секунд (07.08.2026, план 2026-08-07).
    all_rows = _pickup_cache_get(base)
    if all_rows is None:
        async with aiohttp.ClientSession() as session:
            # Первая страница — синхронно; если она полная (100), остальные тянем ПАРАЛЛЕЛЬНО
            # (последовательное листание было вторым источником долгой сборки реестра).
            # На meta.size не опираемся — МС отдаёт его нестабильно и мы бы теряли заборы.
            rows = await _page(session, 0)
            all_rows = list(rows)
            if len(rows) >= 100:
                pages = await asyncio.gather(*(_page(session, o) for o in (100, 200, 300, 400)))
                for chunk in pages:
                    all_rows.extend(chunk)
        if all_rows:   # пустой ответ (например, 429) не кэшируем — иначе заборы пропадут на 5 минут
            _PICKUP_CACHE[base] = (time.monotonic(), all_rows)

    for po in all_rows:
        try:
            pk = _parse_pickup_po(po)   # None, если машина не наша
        except Exception as e:
            logger.warning("_ms_pickup_by_order parse %s: %s", po.get("name"), e)
            pk = None
        if not pk:
            continue
        num = po.get("name")
        if num and num not in by_number:
            by_number[num] = pk
        sup = _norm_name(pk.get("client"))
        if sup and sup not in by_supplier:
            by_supplier[sup] = pk
    for no in wanted:
        pk = by_number.get(no) or by_supplier.get(_norm_name(names.get(no)))
        if pk:
            out[no] = pk
    return out


def apply_pickup_info(stops, extra) -> None:
    """Проставляет в точки маршрута данные ЗАБОРА из МС (поставщик, «Адрес забора», is_pickup).

    Зачем: имя точки в Логистике логист заводит руками и часто оставляет от старой заявки
    (07.08.2026: забор у ООО «АЙС ТРЕЙД» приехал в сводку как «ИП Котунова Кристина
    Алексеевна» — точка была скопирована с клиентской). PDF и веб-чеклист имя поставщика
    подставляли сами, а текстовые сводки логисту/водителю брали `client` из Wialon как есть.
    Обогащаем сами точки — тогда все потребители (сводка, подписи, снапшот в БД) едины."""
    for s in stops or []:
        ex = (extra or {}).get(s.get("order_no")) or {}
        if not ex.get("is_pickup"):
            continue
        s["is_pickup"] = True
        if ex.get("client"):
            s["client"] = ex["client"]
        if ex.get("address"):
            s["address"] = ex["address"]


async def enrich_pickups(stops) -> None:
    """apply_pickup_info с самостоятельным чтением заборов из МС — для мест, где полного
    ms_extra нет (список точек водителю по /рейс). Один пакетный запрос ЗП за 14 дней."""
    nos = [s.get("order_no") for s in (stops or []) if s.get("order_no")]
    if not nos:
        return
    pickups = await _ms_pickup_by_order(nos, names={s["order_no"]: s.get("client") for s in stops})
    apply_pickup_info(stops, pickups)


# ─── PDF реестра ─────────────────────────────────────────────────────────────

def _hm(ts):
    if not ts:
        return "—"
    try:
        return datetime.fromtimestamp(ts, _MSK).strftime("%H:%M")
    except Exception:
        return "—"


# Имена доп.полей заказа МС с окном приёмки (тип «дата-время», значащая часть — ВРЕМЯ).
ATTR_WINDOW_FROM = "Окно доставки с (время)"
ATTR_WINDOW_TO = "Окно доставки до (время)"
# Доп.поле заказа с поручениями водителю на точке (тип text). То же имя, что в
# driver_checklist._CHECKLIST_ATTR_NAME — дублируем константу, а не импортируем,
# чтобы не заводить циклический импорт (driver_checklist сам тянет route_registry).
ATTR_DRIVER_CHECKLIST = "Чек-лист водителя"
# Доп.поле КАРТОЧКИ КОНТРАГЕНТА — вывеска точки (собственник, 15.10.2026).
CP_ATTR_RESTAURANT = "Название ресторана"


def split_restaurant(client: str, restaurant: str) -> str:
    """Имя заявки без « · вывеска»: мост с 15.10.2026 пишет в Логистику «юрлицо · вывеска»,
    а реестр и страница водителя показывают вывеску отдельно и мельче."""
    if restaurant and client.endswith(f" · {restaurant}"):
        return client[: -len(restaurant) - 3]
    return client

import re as _re_rr


def _attr_time(val) -> str:
    """«2026-07-29 09:30:00.000» → «09:30». Пусто → ''. Дата в поле ненадёжна, берём только время."""
    if not val:
        return ""
    s = str(val).strip()
    m = _re_rr.search(r"\b(\d{1,2}):(\d{2})\b", s)
    return f"{int(m.group(1)):02d}:{m.group(2)}" if m else ""


def _norm_txt(s) -> str:
    return _re_rr.sub(r"\s+", " ", str(s or "").strip().lower())


def _sig_words(text) -> set:
    """Значимые слова строки — по ним понимаем, что сегмент пересказывает поле МС.
    Короткие («шт», «кг», «до») и куски дат отбрасываем: они есть везде и склеили бы
    любые два текста. Телефоны сначала сводим к цифрам: «8 (989) 632-24-08» рассыпается
    на короткие числа и иначе не совпал бы с тем же номером, записанным по-другому."""
    t = _norm_txt(text)
    for ph in _PHONE_RE.findall(t):
        t = t.replace(ph, " " + _norm_phone(ph) + " ")
    return {w for w in _re_rr.findall(r"[a-zа-яё0-9]+", t) if len(w) >= 4}


def manual_note(note, ms_comment, descr="") -> str:
    """Из комментария заявки Логистики — только то, что вписал ЛОГИСТ руками.

    Мост при создании заявки складывает туда данные заказа МС: «мест: N | ещё тел.: … |
    <комментарий под адресом> · <комментарий заказа>» (f2b-logistics-bridge/wialon.py).
    Эти куски в реестре уже есть, повторять их незачем.

    Сравнение НЕ по точному совпадению: менеджеры дописывают в комментарий заказа партии
    и сроки уже после того, как мост создал заявку, поэтому в заявке лежит устаревшая
    редакция того же текста (кейс №04040 10.09.2026: в заявке «маслян 1 шт лос сс 3 шт…»,
    в МС к этому добавились номера партий). Считаем сегмент пересказом поля МС, если у них
    есть хоть одно общее значимое слово, — тогда это состав заказа, а не указание логиста.

    Повод (10.09.2026, №03897 БИГ МАМА): «Авианакладная (для пропуска): 555-18397621» —
    без неё водителя не пускают на терминал в Шереметьево, а в МойСклад номера нет."""
    if not note:
        return ""
    known = [_sig_words(x) for x in (ms_comment, descr) if _norm_txt(x)]
    keep = []
    for seg in _re_rr.split(r"\s*\|\s*|\s+·\s+", str(note)):
        seg = " ".join(str(seg).split())
        n = _norm_txt(seg)
        # «Чек-лист: …» — поле заказа «Чек-лист водителя», мост кладёт его с 15.10.2026;
        # в реестре оно своей строкой, приписка логиста не оно.
        if not n or n.startswith("мест:") or n.startswith("ещё тел.:") or n.startswith("чек-лист:"):
            continue
        w = _sig_words(seg)
        if not w:
            continue   # обрывок вроде «фор 3 шт» — ни слова, ни кода: показывать нечего
        if any(w & k for k in known):
            continue
        keep.append(seg)
    return " · ".join(keep)


def _fmt_window(win_from: str, win_to: str, tf=None, tt=None) -> str:
    """Окно приёмки для листа: приоритет — поля заказа МС «Окно доставки с/до (время)».
    Обе стороны → «09:00–09:30»; только до → «до 09:30»; только с → «с 14:00 »;
    ни одной → фолбэк на окно заявки Wialon (tf/tt)."""
    wf, wt = (win_from or "").strip(), (win_to or "").strip()
    if wf and wt:
        return f"{wf}–{wt}"
    if wt:
        return f"до {wt}"
    if wf:
        return f"с {wf}"
    return f"{_hm(tf)}–{_hm(tt)}"


# Телефон приёмки менеджеры пишут в Комментарии заказа в разном виде (+7 901…, 8 (901)…).
_PHONE_RE = _re_rr.compile(r"(?:\+7|8|7)[\s\-()]*\d{3}[\s\-()]*\d{3}[\s\-()]*\d{2}[\s\-()]*\d{2}")


def _norm_phone(raw: str) -> str:
    """'8 (901) 712-61-96' → '+79017126196' для tel:. Пусто, если цифр нет."""
    d = _re_rr.sub(r"\D", "", raw)
    if len(d) == 11 and d[0] in "78":
        return "+7" + d[1:]
    return "+" + d if d else ""


def _phone_from_text(text: str) -> str:
    """Первый телефон из текста → нормализованный +7XXXXXXXXXX для tel:. Пусто, если нет."""
    if not text:
        return ""
    m = _PHONE_RE.search(text)
    return _norm_phone(m.group(0)) if m else ""


def _linkify_phones(text: str) -> str:
    """Экранирует текст для reportlab и оборачивает КАЖДЫЙ телефон в кликабельную tel:-ссылку.
    Символы телефона (цифры, +, -, (), пробел) не XML-спец, поэтому экранируем до подмены."""
    if not text:
        return ""
    esc = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    def _repl(m):
        tel = _norm_phone(m.group(0))
        if not tel:
            return m.group(0)
        return f"<a href='tel:{tel}' color='#0645ad'>{m.group(0)}</a>"

    return _PHONE_RE.sub(_repl, esc)


def _build_registry_pdf(routes, ms_extra, date_str, date_iso=None) -> bytes:
    """PDF реестра развоза. date_str — для заголовка (ДД.ММ.ГГГГ), date_iso — для
    ссылок QR (ГГГГ-ММ-ДД); если не задан, берётся сегодня по МСК.

    QR каждой точки ведёт на ЖИВОЙ веб-реестр этой машины с якорем на саму отгрузку
    (страница её подсвечивает). Раньше вёл в Telegram-бота — отказались 2026-08-04:
    кнопки в боте водители не нажимали, сообщения подвисали.
    """
    from contract_generator import FONT_NORMAL, FONT_BOLD
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    from reportlab.lib import colors
    from reportlab.platypus import (SimpleDocTemplate, Table, TableStyle, Paragraph,
                                    Spacer, PageBreak)
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.graphics.barcode.qr import QrCodeWidget
    from reportlab.graphics.shapes import Drawing

    def qr_flow(data, size=20 * mm):
        qr = QrCodeWidget(data)
        b = qr.getBounds()
        w = b[2] - b[0]
        h = b[3] - b[1]
        d = Drawing(size, size, transform=[size / w, 0, 0, size / h, 0, 0])
        d.add(qr)
        return d

    if not date_iso:
        date_iso = datetime.now(_MSK).date().isoformat()

    def stop_url(uid, order_no) -> str:
        """Ссылка QR: живой реестр машины + якорь на точку (#o<№ документа>)."""
        try:
            import route_dispatch as rd
            import route_web
            return f"{route_web.route_url(uid, date_iso)}#o{rd._doc_no(order_no)}"
        except Exception as e:
            logger.warning("stop_url: %s", e)
            return ""

    cell = ParagraphStyle("c", fontName=FONT_NORMAL, fontSize=8, leading=10)
    h2 = ParagraphStyle("h2", fontName=FONT_BOLD, fontSize=12, leading=15, spaceBefore=6, spaceAfter=4)
    title = ParagraphStyle("t", fontName=FONT_BOLD, fontSize=14, leading=18, spaceAfter=6)
    small = ParagraphStyle("s", fontName=FONT_NORMAL, fontSize=8, leading=11)
    load = ParagraphStyle("l", fontName=FONT_BOLD, fontSize=9, leading=13)
    sub = ParagraphStyle("sub", fontName=FONT_NORMAL, fontSize=8, leading=11, spaceAfter=4)
    legal = ParagraphStyle("lg", fontName=FONT_NORMAL, fontSize=8, leading=11, spaceBefore=4)

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, topMargin=12 * mm, bottomMargin=10 * mm,
                            leftMargin=10 * mm, rightMargin=10 * mm)
    flow = []
    first = True
    # Итерируем по переданным машинам (одна или обе) — позволяет собрать PDF на одну машину.
    for uid in routes:
        stops = routes.get(uid) or []
        if not first:
            flow.append(PageBreak())
        first = False
        flow.append(Paragraph(f"Реестр развоза — {date_str}", title))
        flow.append(Paragraph(f"Машина {unit_title(uid)} — {len(stops)} точек (порядок выгрузки)", h2))
        flow.append(Paragraph(
            "Приёмо-сдаточный реестр к договору о материальной ответственности "
            "водителя-экспедитора.", sub))
        if not stops:
            flow.append(Paragraph("Маршрут по этой машине не построен.", small))
            continue

        header = [Paragraph(x, ParagraphStyle("hd", fontName=FONT_BOLD, fontSize=8, leading=10))
                  for x in ["#", "План", "Окно", "Клиент / адрес", "Вес / Мест", "QR"]]
        rows = [header]
        pickup_rows = []  # индексы строк-заборов → подсветим фон, чтобы кидалось в глаза
        for idx, s in enumerate(stops, 1):
            ex = ms_extra.get(s["order_no"], {})
            is_pickup = ex.get("is_pickup") or s.get("is_pickup")
            places = ex.get("places")
            places = str(places) if places not in (None, "") else "—"
            wt = _fmt_weight(ex.get("weight"))
            wcell = (f"<b>{wt} кг</b><br/>" if wt else "") + (f"{places} мест" if not is_pickup else "забор")
            # Для забора: имя = поставщик, адрес = «Адрес забора» (оба из заказа поставщику).
            client = (ex.get("client") if is_pickup and ex.get("client") else s["client"]) or "?"
            address = (ex.get("address") if is_pickup and ex.get("address") else s["address"]) or ""
            info = ""
            if is_pickup:
                pickup_rows.append(idx)
                info += ("<font size=10 color='#e65100'><b>➤➤ ЗАБОР ТОВАРА ◀</b></font>"
                         "<font size=7 color='#e65100'> · "
                         + ("своя точка, не доставка" if s.get("is_free") else "заказ поставщику, не доставка")
                         + "</font><br/>")
            rest = "" if is_pickup else (ex.get("restaurant") or "")
            client = split_restaurant(client, rest)
            info += f"<b>{client[:40]}</b>"
            if rest:
                info += f" <font size=7 color='#444444'>{rest[:40]}</font>"
            info += f" (№{s['order_no']})<br/>{address[:70]}"
            if s.get("addr_changed_from") and not is_pickup:
                info += ("<br/><font size=7 color='#c62828'><b>⚠ АДРЕС ИЗМЕНЁН</b> · в маршруте было: "
                         f"{s['addr_changed_from'][:60]}</font>")
            resp = ex.get("manager") or ""
            if is_pickup:
                # Ответственный за забор = закупщик (автор ЗП). Плюс водитель по доверенности, если есть.
                meta_line = " · ".join(x for x in (
                    (f"Отв (закупка): {resp}" if resp else ""),
                    (f"Довер.: {ex.get('driver')}" if ex.get("driver") else ""),
                ) if x)
            else:
                # Ответственный менеджер (из тега контрагента). Телефон приёмки — в комментарии под адресом.
                meta_line = " · ".join(x for x in (
                    (f"Отв: {resp}" if resp else ""),
                    ("Здрасте" if ex.get("zdraste") else ""),
                ) if x)
            if meta_line:
                info += f"<br/><font size=7 color='#444444'>{meta_line[:90]}</font>"
            # Комментарий под адресом доставки = контакт/условия приёмки (телефон, окно).
            cm = (ex.get("comment") or (s.get("note") if s.get("is_free") else "") or "").replace("\n", " ")
            # Телефон приёмки — из комментария, кликабельной tel:-ссылкой (звонок из PDF).
            tel = _phone_from_text(cm)
            if tel:
                info += (f"<br/><font size=8><a href='tel:{tel}' color='#0645ad'>"
                         f"тел. {tel}</a></font>")
            if cm:
                # Лимит 300, чтобы не срезать длинные инструкции приёмки/номер. Paragraph переносит.
                # Обрезаем ДО линкификации (иначе можно разрезать <a>-тег), все номера — кликабельные tel:.
                info += f"<br/><font size=7 color='#888888'>{_linkify_phones(cm[:300])}</font>"
            # Поле заказа «Чек-лист водителя» (пропуск, возврат, деньги) — до 15.10.2026 в
            # реестр не попадало, логист его не видела (кейс 04734).
            chk = " ".join((ex.get("checklist_raw") or "").split())
            if chk and not is_pickup:
                info += (f"<br/><font size=8 color='#c62828'><b>Чек-лист:</b> "
                         f"{_linkify_phones(chk[:300])}</font>")
            # Приписка логиста в самой Логистике (пропуск, авианакладная, условия въезда) —
            # в МойСклад её нет, поэтому помечаем источник.
            mn = manual_note(s.get("note"), cm, ex.get("descr"))
            if mn:
                info += (f"<br/><font size=7 color='#0b3d5c'><b>Из Логистики:</b> "
                         f"{_linkify_phones(mn[:300])}</font>")
            link = stop_url(uid, s["order_no"])
            rows.append([
                Paragraph(str(idx), cell),
                Paragraph(_hm(s["vt"] or s.get("vt_plan")), cell),
                Paragraph(_fmt_window(ex.get("win_from"), ex.get("win_to"), s["tf"], s["tt"]), cell),
                Paragraph(info, cell),
                Paragraph(wcell, cell),
                qr_flow(link) if link else Paragraph("", cell),
            ])
        t = Table(rows, colWidths=[7 * mm, 15 * mm, 22 * mm, 99 * mm, 26 * mm, 21 * mm])
        style = [
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#cccccc")),
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#eef2f5")),
            ("TOPPADDING", (0, 0), (-1, -1), 3),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
        ]
        for ridx in pickup_rows:  # заборы — оранжевый фон строки
            style.append(("BACKGROUND", (0, ridx), (-1, ridx), colors.HexColor("#ffe0b2")))
            style.append(("LINEBEFORE", (0, ridx), (0, ridx), 3, colors.HexColor("#e65100")))
        t.setStyle(TableStyle(style))
        flow.append(t)

        # Лист загрузки (LIFO): грузим с последней точки, первая — к дверям
        flow.append(Spacer(1, 4 * mm))
        flow.append(Paragraph("Лист загрузки (грузить в этом порядке — первая точка к дверям):", load))
        loading = []
        for idx in range(len(stops), 0, -1):
            s = stops[idx - 1]
            ex = ms_extra.get(s["order_no"], {})
            pl = ex.get("places")
            wt = _fmt_weight(ex.get("weight"))
            bits = " — " + ", ".join(x for x in (
                (f"{wt} кг" if wt else ""),
                (f"{pl} мест" if pl not in (None, "") else ""),
            ) if x) if (wt or pl not in (None, "")) else ""
            is_pickup = ex.get("is_pickup") or s.get("is_pickup")
            nm = (ex.get("client") if is_pickup and ex.get("client") else s["client"])[:38]
            tag = "➤ ЗАБОР: " if is_pickup else ""
            loading.append(f"{idx}. {tag}{nm} (№{s['order_no']}){bits}")
        flow.append(Paragraph("<br/>".join(loading), small))

        # Приёмка-сдача (рамка подписей) + порядок сдачи (ПЭП) + памятка водителю
        flow.append(Spacer(1, 5 * mm))
        f_head = ParagraphStyle("f_head", fontName=FONT_BOLD, fontSize=10, leading=13,
                                spaceBefore=6, spaceAfter=3)
        f_lgb = ParagraphStyle("f_lgb", fontName=FONT_BOLD, fontSize=8.5, leading=12,
                               spaceBefore=5, spaceAfter=2)
        f_sig = ParagraphStyle("f_sig", fontName=FONT_NORMAL, fontSize=8, leading=13)
        f_bul = ParagraphStyle("f_bul", fontName=FONT_NORMAL, fontSize=8, leading=11,
                               leftIndent=10, bulletIndent=2, spaceAfter=1)
        flow.append(Paragraph("Приёмка и сдача груза", f_head))
        sig_box = Table([
            [Paragraph("Водитель-экспедитор принял груз по реестру в полном объёме и надлежащем "
                       "качестве.", f_sig)],
            [Paragraph("Выявленные расхождения: "
                       "______________________________________________________", f_sig)],
            [Paragraph("Водитель-экспедитор: ____________ (подпись) / ____________________ (ФИО)"
                       "&nbsp;&nbsp;&nbsp;Дата, время: _______________", f_sig)],
            [Paragraph("Передал со склада: ____________ (подпись) / ____________________ (ФИО)", f_sig)],
        ], colWidths=[190 * mm])
        sig_box.setStyle(TableStyle([
            ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor("#888888")),
            ("LEFTPADDING", (0, 0), (-1, -1), 6), ("RIGHTPADDING", (0, 0), (-1, -1), 6),
            ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
            ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#fafafa")),
        ]))
        flow.append(sig_box)
        flow.append(Paragraph("Как отмечаем сдачу по точкам", f_lgb))
        flow.append(Paragraph(
            "Приехал на точку — наведи камеру телефона на QR-код её строки. Откроется чеклист "
            "маршрута с подсвеченной точкой: ответь на вопросы сдачи и нажми «Отправить сдачу». "
            "Ссылка на чеклист со всеми точками приходит водителю вместе с этим реестром. "
            "Отправленная сдача — простая электронная подпись (ст. 5–6 Федерального закона "
            "№ 63-ФЗ).", legal))
        flow.append(Paragraph("Памятка водителю-экспедитору", f_lgb))
        for _it in (
            "<b>Фирменная одежда:</b> на рейс выезжаем в фирменной одежде компании.",
            "<b>Платные дороги:</b> платные дороги из согласованного списка оплачивает организация. "
            "Дополнительные участки платных дорог согласовываются заблаговременно.",
            "<b>ПДД:</b> соблюдаем правила; штрафы за нарушения остаются за водителем.",
            "<b>Манёвры:</b> поворот и разворот налево выполняем с крайней левой полосы (п. 8.5 ПДД).",
        ):
            flow.append(Paragraph(_it, f_bul, bulletText="•"))
    doc.build(flow)
    return buf.getvalue()


# ─── Команда ─────────────────────────────────────────────────────────────────

async def send_registry(bot, chat_id: int, say):
    """Собрать и отправить PDF реестра. `say` — корутина-отправитель текста (reply_text)."""
    await say("Собираю реестр развоза из Wialon…")
    try:
        routes = await fetch_routes()
        total = sum(len(v) for v in routes.values())
        if total == 0:
            await say("Маршрут ещё не построен — логист не разложил заказы по машинам в Wialon.")
            return
        order_numbers = [s["order_no"] for v in routes.values() for s in v]
        names = {s["order_no"]: s.get("client") for v in routes.values() for s in v}
        ms_extra = await _ms_extra_by_order(order_numbers, names=names)
        now = datetime.now(_MSK)
        # reportlab + генерация QR — CPU-sync, в event loop блокировали бы весь бот.
        pdf = await asyncio.to_thread(_build_registry_pdf, routes, ms_extra,
                                      now.strftime("%d.%m.%Y"), now.date().isoformat())
        parts = " / ".join(f"{UNITS[u]}: {len(routes[u])}" for u in UNITS)
        await bot.send_document(
            chat_id=chat_id, document=io.BytesIO(pdf),
            filename=f"reestr_{now.strftime('%Y-%m-%d')}.pdf",
            caption=(f"Реестр развоза {now.strftime('%d.%m.%Y')} — {parts}.\n"
                     "У каждой машины: порядок выгрузки (сверху) + лист загрузки LIFO (снизу). "
                     "QR по каждой точке → скан открывает чеклист маршрута на этой точке."),
        )
    except Exception as e:
        logger.exception("send_registry: %s", e)
        await say("Не удалось собрать реестр. Проверь WIALON_TOKEN / доступ.")


async def cmd_registry(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or chat.type != "private":
        return
    if not _allowed(user.id):
        await update.message.reply_text("⛔ Реестр доступен логисту и водителям.")
        return
    await send_registry(context.bot, user.id, update.message.reply_text)


def register(app: Application):
    app.add_handler(CommandHandler("registry", cmd_registry))
    app.add_handler(MessageHandler(filters.Regex(r"^/реестр(@\w+)?(\s|$)"), cmd_registry))
    logger.info("route_registry: хендлеры зарегистрированы")
