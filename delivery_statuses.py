"""
Авто-статусы отгрузки (Фаза 2 плана логистической оркестрации 2026-07-09).

По маршруту Wialon + live-позициям машин + чеклисту водителя автоматически
проставляет статус отгрузки в МойСклад:
  - «В пути»            — машина выехала из геозоны базы (Ильинский);
  - «Задержка в пути»   — по РЕАЛЬНОМУ окну приёмки, в двух случаях:
                          • ФАКТ: конец окна уже прошёл, а машина не доехала (по GPS);
                          • ПРОГНОЗ: план точки + текущее отставание машины перепрыгивают
                            конец окна (знаем о задержке заранее, до конца окна).
                          При смене статуса на «Задержка» → уведомление владелец+логисты
                          (Белякова)+Маланчук (одно на машину за прогон,
                          список точек, прогноз ИЛИ факт).
                          Менеджеру — отдельно, по ФАКТУ опоздания > 60 мин.
  - «Сдан»/«Сдан с проблемой» — из чеклиста водителя (событийно, см. driver_checklist).

ВЫПОЛНЕНИЕ ТОЧКИ = СТАТУС ОТГРУЗКИ В МС (источник истины). Любой статус, кроме
активных на маршруте (Отгружен / В пути / Задержка в пути), = доставка закрыта
(Сдан / Сдан с проблемой / Едет возврат / УПД подписан / Долг / Оплачен). По таким
точкам НЕ считаем отставание и НЕ шлём алерты — даже если заявка ещё висит в Wialon
(вчерашние заявки нельзя удалить, они остаются). Так фейковое «отставание ~сутки»
на закрытых вчерашних точках исключается по факту в МС, а не только по дате.

⚠️ ЗАПИСЬ В МОЙСКЛАД. По умолчанию СУХОЙ режим (только лог): включается env
DELIVERY_STATUS_WRITE=1. Санкция собственника на автозапись статусов — 2026-07-15.

Команда /статусы (владелец/логист) — превью: что бот проставил бы сейчас (read-only).
Крон — раз в 10 мин в часы развоза.
"""

import os
import math
import json
import logging
import urllib.parse
from datetime import datetime, timezone, timedelta

import aiohttp
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (Application, CommandHandler, MessageHandler, ContextTypes, filters,
                          CallbackQueryHandler)

from moysklad import MS_BASE, get_headers, PDZ_MANAGER_TG_IDS

logger = logging.getLogger(__name__)
_MSK = timezone(timedelta(hours=3))

# База (загрузка утром) — Ильинский, Раменское
BASE_LAT, BASE_LON = 55.6323, 38.1038

# Точки ночёвки/гаражи водителей: простой здесь = не проблема, а «конец маршрута».
# 26209 (В 970 СВ 797, КИА) — с 19.10.2026 ночует в пгт Удельная (Раменский р-н), ул Солнечная 38
# (решение собственника; координата DaData до дома). Раньше – Химки и Люберцы С.П.Попова 44/46.
# 26210 (К 459 ХК, Портер) — с ноября 2026 ночует в Жуковском, ул Лацкова 1 (точка по треку 03–10.11;
# клиент ИП Мурадян в 270 м – в день его доставки стоянка у него считается точкой клиента).
# Раньше ночевал на базе (см. _near_base). У машины может быть несколько мест.
# 26695 (Е 898 СР, Ларгус) — трекер с 17.09.2026, ночёвки 17–21.09 по треку: Люберцы,
# ул С.П.Попова 46 (та же стоянка, что у КИА) и ул 65 лет Победы 1к18.
HOME_POINTS = {
    26209: [(55.62931, 38.05200)],
    26210: [(55.6083, 38.0779)],
    26695: [(55.69762, 37.90345), (55.68441, 37.88906)],
    # 28198 (С 876 ВМ, Портер, Максим Козлов) – с 17.12.2026 ночует у С.П.Попова 46 (трек 17.12).
    28198: [(55.69762, 37.90345)],
}
R_HOME_M = 300
DEPART_GRACE_MIN = 15   # Ф7: выезд позже плана меньше чем на 15 мин – не сигналим
DEPART_STALE_H = 4      # сигнал о выезде – только в первые 4 ч после плана
R_BASE_M = 500       # «В пути» — удаление транспорта на 500 м от склада (спека собственника)
R_STOP_M = 300       # радиус «прибыл на точку»
DELAY_BUFFER_MIN = 30
LAG_ALERT_MIN = 120        # отставание от плана ≥ этого (даже при плавающих окнах) → тревога
LAG_ALERT_POINTS = 2       # ...и хотя бы столько непосещённых точек позади плана
IDLE_MIN = int(os.getenv("IDLE_MIN", "40"))   # простой вне точек: стоит ≥ этого → тревога
DEPART_DEADLINE_HM = os.getenv("DEPART_DEADLINE_HM", "09:00")  # позже — алерт «поздний выезд»
ROUTE_END_MIN = 10         # на точке ночёвки ≥ этого → фиксируем «конец маршрута» в моменте
IDLE_RADIUS_M = 150        # «на месте»: не отходит дальше этого от точки стоянки
DELIVERY_HOURS = (7, 21)   # МСК, в эти часы крон активен
JOB_INTERVAL_SEC = 600            # дневной опрос МС↔логистика — каждые 10 мин
JOB_INTERVAL_EVENING_SEC = 300    # вечерний (активный развоз) — каждые 5 мин
EVENING_FAST_HOUR = 17            # МСК: с этого часа переходим на 5-мин опрос
DWELL_UNLOAD_MIN = 5       # стоянка у точки клиента ≥ этого = вероятная выгрузка (нижний порог, верхнего нет)
UNLOAD_SPEED_KMH = 5       # «стоит»: мгновенная скорость ≤ этого (иначе — проезд мимо, не выгрузка)
# Долгая стоянка у клиента: норма выгрузки 5–30 мин; стоит дольше — аномалия, эскалация
# с повтором (в отличие от unload-без-подтверждения — не ждём отъезда). План 2026-07-27.
LONG_DWELL_MIN = int(os.getenv("LONG_DWELL_MIN", "40"))           # ≥ этого на точке = долгая стоянка
LONG_DWELL_REPEAT_MIN = int(os.getenv("LONG_DWELL_REPEAT_MIN", "60"))  # повтор эскалации, мин
# Повтор лаг-алерта при РОСТЕ отставания на ≥ этого (иначе — раз в сутки на машину). Фаза 3.
LAG_REPEAT_GROWTH_MIN = int(os.getenv("LAG_REPEAT_GROWTH_MIN", "60"))

# Статусы, которые авто-движок ИМЕЕТ ПРАВО менять (логистические, в процессе развоза).
# Всё остальное — ручное/бухгалтерское (Отгружен ставит оператор; УПД подписан / Долг /
# Оплачен — оператор; Сдан / Сдан с проблемой / Едет возврат — терминальные) — НЕ трогаем.
MANAGED = {"Отгружен", "В пути", "Задержка в пути"}


def _write_enabled() -> bool:
    return os.getenv("DELIVERY_STATUS_WRITE", "0") == "1"


def _owner_chat_id() -> int:
    return int(os.getenv("OWNER_CHAT_ID", "0") or 0)


# Логисты (равный доступ + рассылки): 8267564735 Белякова,
# 1296942948 Боева А. (с 09.09.2026 — забирает логистику).
# Петровский В. снят с логистики 07.09.2026 — id убран из дефолта.
def _logist_chat_ids() -> list:
    raw = os.getenv("LOGIST_CHAT_IDS") or "8267564735,1296942948"
    out = []
    for p in raw.split(","):
        p = p.strip()
        if p:
            try:
                out.append(int(p))
            except ValueError:
                pass
    return out


# Ф7 (решение собственника 16.10.2026): сигналы «не успеваем в окно» и «окно прошло»
# получает только логист Боева А. (не Белякова, не партнёр, не менеджер).
def _signal_chat_ids() -> list:
    raw = os.getenv("RAZVOZKA_SIGNAL_CHAT_IDS") or "1296942948"
    return [int(p) for p in raw.split(",") if p.strip().lstrip("-").isdigit()]


def _warn_key(order_no) -> str:
    """Ключ точки для «Клиент предупреждён»: № как есть, длинный – только номер документа
    (callback_data Telegram ≤ 64 байт)."""
    no = str(order_no or "")
    if len(no.encode("utf-8")) <= 40:
        return no
    import re as _re
    m = _re.search(r"\d{2,}", no)
    return m.group(0) if m else no.encode("utf-8")[:40].decode("utf-8", "ignore")


def _warn_kb(stops) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(f"✓ Клиент предупреждён: {(s.get('client') or '')[:22]} №{_warn_key(s['order_no'])[:12]}",
                                  callback_data=f"dsw:{_warn_key(s['order_no'])}")] for s in stops[:8]]
    return InlineKeyboardMarkup(rows)


async def cb_client_warned(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Кнопка «Клиент предупреждён» под сигналом: по точке больше не тревожим (Ф7)."""
    q = update.callback_query
    uid = q.from_user.id
    if uid not in set(_signal_chat_ids()) | set(_logist_chat_ids()) | {_owner_chat_id()}:
        await q.answer("Нет доступа", show_alert=True)
        return
    key = q.data.split(":", 1)[1]
    db = context.application.bot_data.get("db")
    try:
        _st_upsert(db, key, client_warned=True)
    except Exception as e:
        logger.warning("cb_client_warned %s: %s", key, e)
        await q.answer("Не сохранилось, попробуйте ещё раз", show_alert=True)
        return
    _log_alert(db, "client_warned", order_no=key, detail=f"отметил {q.from_user.full_name}")
    await q.answer(f"№{key}: клиент предупреждён, больше не тревожу")
    try:
        kb = q.message.reply_markup
        left = [r for r in (kb.inline_keyboard if kb else []) if r[0].callback_data != q.data]
        await q.edit_message_reply_markup(InlineKeyboardMarkup(left) if left else None)
    except Exception as e:
        logger.warning("cb_client_warned edit: %s", e)


def _logist_chat_id() -> int:
    ids = _logist_chat_ids()
    return ids[0] if ids else 0  # Белякова (первичный)


def _partner_chat_id() -> int:
    return int(os.getenv("PARTNER_CHAT_ID", "772630562") or 0)  # Маланчук


def _haversine(a_lat, a_lon, b_lat, b_lon) -> float:
    R = 6371000.0
    p1, p2 = math.radians(a_lat), math.radians(b_lat)
    dp = math.radians(b_lat - a_lat)
    dl = math.radians(b_lon - a_lon)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(h))


# ─── Схема состояния (чтобы не дублировать записи/алерты) ─────────────────────

def ensure_schema(db):
    db._execute("""
        CREATE TABLE IF NOT EXISTS route_status_state (
            order_no       TEXT PRIMARY KEY,
            demand_id      TEXT,
            unit_id        BIGINT,
            arrived        BOOLEAN DEFAULT FALSE,
            ms_status      TEXT,
            delay_alerted  BOOLEAN DEFAULT FALSE,
            updated_at     TIMESTAMPTZ DEFAULT now()
        )
    """)
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS delay_mgr_alerted BOOLEAN DEFAULT FALSE")
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS write_fail_target TEXT")
    # Детект «выгрузил, но не отметил»: копим стоянку у точки (near_since..near_last), дедуп unload_alerted.
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS near_since BIGINT")
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS near_last BIGINT")
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS unload_alerted BOOLEAN DEFAULT FALSE")
    # Долгая стоянка у клиента: время последней эскалации (epoch) — для повтора раз в час.
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS long_dwell_alerted_at BIGINT")
    # Лаг-алерт: отставание (мин), при котором последний раз алертили — для повтора при росте.
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS lag_min_alerted BIGINT")
    # Расщепление алертов задержки: прогноз (логистам — «нестыковка в маршруте») и факт
    # прохождения окна (владелец+логисты+партнёр+менеджер) — ОТДЕЛЬНЫЕ дедуп-флаги, чтобы
    # ранний прогнозный алерт НЕ глушил факт-алерт по окну. План 2026-07-30.
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS prognosis_alerted BOOLEAN DEFAULT FALSE")
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS fact_alerted BOOLEAN DEFAULT FALSE")
    db._execute("""
        CREATE TABLE IF NOT EXISTS unit_dwell (
            unit_id     BIGINT PRIMARY KEY,
            lat         DOUBLE PRECISION,
            lon         DOUBLE PRECISION,
            since_ts    BIGINT,
            alerted     BOOLEAN DEFAULT FALSE,
            updated_at  TIMESTAMPTZ DEFAULT now()
        )
    """)


    # Журнал срабатываний алертов — источник для недельного протокола по логистике
    # (сколько раз, по каким клиентам, в какие даты). Пишется в момент отправки.
    db._execute("""
        CREATE TABLE IF NOT EXISTS logi_alert_log (
            id          BIGSERIAL PRIMARY KEY,
            fired_at    TIMESTAMPTZ DEFAULT now(),
            kind        TEXT NOT NULL,
            unit_id     BIGINT,
            unit_name   TEXT,
            order_no    TEXT,
            client      TEXT,
            detail      TEXT
        )
    """)
    db._execute("CREATE INDEX IF NOT EXISTS logi_alert_log_fired_idx ON logi_alert_log (fired_at)")
    # Выезд со склада: первый момент дня, когда машина оказалась дальше R_BASE_M от базы.
    db._execute("""
        CREATE TABLE IF NOT EXISTS unit_departure (
            unit_id     BIGINT,
            snap_date   DATE,
            first_out   TIMESTAMPTZ,
            alerted     BOOLEAN DEFAULT FALSE,
            PRIMARY KEY (unit_id, snap_date)
        )
    """)
    # Ф7: фактический выезд по треку GPS (route_registry.fact_departure)
    db._execute("ALTER TABLE unit_departure ADD COLUMN IF NOT EXISTS dep_fact TIMESTAMPTZ")
    # Ф7: логист нажал «Клиент предупреждён» – по точке больше не тревожим
    db._execute("ALTER TABLE route_status_state ADD COLUMN IF NOT EXISTS client_warned BOOLEAN DEFAULT FALSE")


def _log_alert(db, kind, unit_id=None, unit_name=None, order_no=None, client=None, detail=None):
    """Одна запись в журнал на одно отправленное сообщение."""
    try:
        db._execute(
            """INSERT INTO logi_alert_log (kind,unit_id,unit_name,order_no,client,detail)
               VALUES (%s,%s,%s,%s,%s,%s)""",
            (kind, unit_id, unit_name, order_no, client, detail))
    except Exception as e:   # журнал не должен ломать развоз
        logger.warning("logi_alert_log: не записал %s (%s)", kind, e)


def _st_get(db, order_no):
    return db._fetchone("SELECT * FROM route_status_state WHERE order_no=%s", (order_no,))


def _st_upsert(db, order_no, **f):
    row = _st_get(db, order_no)
    if row is None:
        cols = ["order_no"] + list(f.keys())
        vals = [order_no] + list(f.values())
        ph = ",".join(["%s"] * len(vals))
        db._execute(f"INSERT INTO route_status_state ({','.join(cols)}) VALUES ({ph})", vals)
    elif f:
        sets = ", ".join(f"{k}=%s" for k in f)
        db._execute(f"UPDATE route_status_state SET {sets}, updated_at=now() WHERE order_no=%s",
                    list(f.values()) + [order_no])


# ─── Простой машины (dwell watchdog) ─────────────────────────────────────────

def _dwell_get(db, uid):
    return db._fetchone("SELECT * FROM unit_dwell WHERE unit_id=%s", (uid,))


def _dwell_set(db, uid, lat, lon, since_ts, alerted):
    if _dwell_get(db, uid) is None:
        db._execute("INSERT INTO unit_dwell (unit_id,lat,lon,since_ts,alerted) VALUES (%s,%s,%s,%s,%s)",
                    (uid, lat, lon, since_ts, alerted))
    else:
        db._execute("UPDATE unit_dwell SET lat=%s,lon=%s,since_ts=%s,alerted=%s,updated_at=now() WHERE unit_id=%s",
                    (lat, lon, since_ts, alerted, uid))


def _near_base(lat, lon) -> bool:
    return _haversine(lat, lon, BASE_LAT, BASE_LON) <= R_BASE_M


def _near_home(uid, lat, lon) -> bool:
    return any(_haversine(lat, lon, hlat, hlon) <= R_HOME_M
               for hlat, hlon in HOME_POINTS.get(uid) or [])


def _near_any_client(lat, lon, stops) -> bool:
    for s in stops:
        if s.get("lat") and s.get("lon") and _haversine(lat, lon, s["lat"], s["lon"]) <= R_STOP_M:
            return True
    return False


def _check_idle(db, uid, name, pos, stops, now_ts, preview, has_open=True):
    """Сторож простоя: машина стоит на месте ≥ IDLE_MIN, не на базе и не у клиента → тревога.

    `has_open` — остались ли на сегодня незакрытые точки. Когда развоз доехан,
    стоянка машины — это уже не простой, а вечер: точки ночёвки новых водителей в
    HOME_POINTS не заведены, и без этого гейта порог в 40 минут давал бы ложный
    алерт каждый вечер. Возвращает описание простоя (для превью/лога) либо None."""
    if not pos or not pos.get("lat"):
        return None
    lat, lon = pos["lat"], pos["lon"]
    row = _dwell_get(db, uid) or {}
    anchored = row.get("since_ts") and row.get("lat") is not None \
        and _haversine(lat, lon, row["lat"], row["lon"]) <= IDLE_RADIUS_M
    if not anchored:
        # машина сдвинулась (или первое наблюдение) — новый якорь, счётчик с нуля
        if not preview:
            _dwell_set(db, uid, lat, lon, now_ts, False)
        return None
    since = row["since_ts"]
    idle_min = int((now_ts - since) / 60)
    if _near_base(lat, lon) or _near_any_client(lat, lon, stops):
        return None
    on_home = _near_home(uid, lat, lon)
    if not on_home and not has_open:
        return None    # все точки закрыты — это конец дня, а не простой
    # Дом/гараж → «конец маршрута» с коротким порогом (фиксируем время финиша в моменте);
    # прочие точки → «ПРОСТОЙ» с длинным порогом.
    threshold = ROUTE_END_MIN if on_home else IDLE_MIN
    if idle_min >= threshold:
        kind = "route_end" if on_home else "idle"
        if kind == "route_end":
            end_hm = datetime.fromtimestamp(since, _MSK).strftime("%H:%M")
            line = (f"{name}: конец маршрута в {end_hm} (на точке ночёвки) "
                    f"[{lat:.4f},{lon:.4f}]")
        else:
            line = (f"{name}: ПРОСТОЙ ~{idle_min} мин на месте (не база, не клиент) "
                    f"[{lat:.4f},{lon:.4f}]")
        fire = (not preview) and (not row.get("alerted"))
        return {"line": line, "fire": fire, "since": since, "idle_min": idle_min,
                "lat": lat, "lon": lon, "anchor": (row["lat"], row["lon"]), "kind": kind}
    return None


# ─── Выезд со склада (поздний старт развоза) ─────────────────────────────────

def _dep_plan_hm(db, uid, day) -> str:
    """Плановое время выезда машины в этот день — логист задаёт в карточке маршрута
    (`route_dispatch.depart_hm`); не задано — общий DEPART_DEADLINE_HM."""
    try:
        r = db._fetchone("SELECT depart_hm FROM route_dispatch WHERE snap_date=%s AND unit_id=%s",
                         (day, uid))
        if r and r.get("depart_hm"):
            return r["depart_hm"]
    except Exception as e:
        logger.warning("_dep_plan_hm %s: %s", uid, e)
    return DEPART_DEADLINE_HM


def _dep_deadline_ts(now_ts: int, hm: str = None) -> int:
    """Дедлайн выезда — сегодня в hm (дефолт DEPART_DEADLINE_HM) по МСК в epoch."""
    hh, mm = ((hm or DEPART_DEADLINE_HM).split(":") + ["0"])[:2]
    d = datetime.fromtimestamp(now_ts, _MSK)
    return int(d.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0).timestamp())


def _check_departure(db, uid, name, pos, stops, left_base, now_ts, preview):
    """Фиксирует первый выезд машины с базы за день и алертит, если он позже дедлайна.

    Дедлайн — плановое время выезда этой машины на сегодня (`_dep_plan_hm`), по
    умолчанию 09:00. Два случая одного события: машина уехала позже дедлайна — сообщаем
    факт со временем; к дедлайну всё ещё на базе — сообщаем, что развоз не начат. Один
    алерт на машину в день (`unit_departure.alerted`)."""
    if not pos or not stops:
        return None    # нет позиции или нечего развозить — не наш случай
    today = datetime.fromtimestamp(now_ts, _MSK).date()
    row = db._fetchone("SELECT * FROM unit_departure WHERE unit_id=%s AND snap_date=%s",
                       (uid, today)) or {}
    if not row:
        if not preview:
            db._execute("INSERT INTO unit_departure (unit_id,snap_date) VALUES (%s,%s) "
                        "ON CONFLICT DO NOTHING", (uid, today))
        row = {}
    # Ф7: выезд – по треку GPS (dep_fact: побывала на складе и уехала). Прежний first_out
    # (первая проверка, где машина «не на складе») врал для машины, ночующей не на складе.
    row = db._fetchone("SELECT * FROM unit_departure WHERE unit_id=%s AND snap_date=%s",
                       (uid, today)) or row
    first_out = row.get("dep_fact")
    plan_hm = _dep_plan_hm(db, uid, today)
    # Ф7: выезд теперь точный (по треку) – допуск DEPART_GRACE_MIN, иначе «08:04 позже
    # 08:00» каждое утро; и не будим вечером сигналом об утреннем выезде (DEPART_STALE_H).
    deadline = _dep_deadline_ts(now_ts, plan_hm) + DEPART_GRACE_MIN * 60
    if row.get("alerted") or now_ts < deadline or now_ts > deadline + DEPART_STALE_H * 3600:
        return None
    out_hm = first_out.astimezone(_MSK).strftime("%H:%M") if first_out else None
    if first_out and first_out.astimezone(_MSK).timestamp() <= deadline:
        return None    # выехала вовремя — алерта нет
    line = (f"{name}: выезд со склада в {out_hm} — позже плана {plan_hm}" if out_hm
            else f"{name}: в {datetime.fromtimestamp(now_ts, _MSK):%H:%M} ещё на базе, "
                 f"развоз не начат (план выезда {plan_hm})")
    return {"line": line, "fire": not preview, "out_hm": out_hm, "plan_hm": plan_hm,
            "points": len(stops), "date": today}


async def _departure_alert(bot, unit_name, info):
    text = (f"🕗 Поздний выезд со склада\n{unit_name}\n"
            + (f"Выехала в {info['out_hm']} (план выезда {info['plan_hm']}).\n"
               if info["out_hm"] else
               f"Ещё не выехала, план выезда {info['plan_hm']} прошёл.\n")
            + f"Точек в маршруте на сегодня: {info['points']}. Весь день сдвигается.")
    for cid in _unload_recipients():
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("departure alert %s: %s", cid, e)


async def _idle_alert(bot, unit_name, info):
    since = datetime.fromtimestamp(info["since"], _MSK).strftime("%H:%M")
    link = f"https://yandex.ru/maps/?pt={info['lon']:.5f},{info['lat']:.5f}&z=17&l=map"
    text = (f"🅿️ ПРОСТОЙ машины\n{unit_name}\n"
            f"Стоит на месте ~{info['idle_min']} мин (с {since}) — не база и не адрес клиента.\n"
            f"Точка: {info['lat']:.4f},{info['lon']:.4f}\n{link}")
    seen = set()
    for cid in [*_logist_chat_ids(), _partner_chat_id()]:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_idle_alert → %s: %s", cid, e)


async def _route_end_alert(bot, unit_name, info, n_open=0):
    since = datetime.fromtimestamp(info["since"], _MSK).strftime("%H:%M")
    link = f"https://yandex.ru/maps/?pt={info['lon']:.5f},{info['lat']:.5f}&z=17&l=map"
    open_line = (f"⚠️ Незакрытых точек в МС: {n_open} — проверьте сдачу.\n"
                 if n_open else "")
    text = (f"🏁 Конец маршрута\n{unit_name}\n"
            f"Вернулась на точку ночёвки (с {since}) — развоз на сегодня завершён.\n"
            f"{open_line}"
            f"Точка: {info['lat']:.4f},{info['lon']:.4f}\n{link}")
    seen = set()
    for cid in [*_logist_chat_ids(), _partner_chat_id()]:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_route_end_alert → %s: %s", cid, e)


def _unload_recipients() -> list:
    """Контролёры выгрузки: логисты + Александр(Маланчук), с дедупом.
    Собственник логистические алерты не получает (решение 05.10.2026)."""
    seen = []
    for cid in [*_logist_chat_ids(), _partner_chat_id()]:
        if cid and cid not in seen:
            seen.append(cid)
    return seen


async def _unload_driver_alert(bot, unit_name, uf):
    """Алерт «похоже, выгрузил, но не отметил» — в группу «Логистика».

    Раньше уходил водителю в личку; с 2026-08-04 (собственник) бот водителям в личку
    не пишет — логисты видят алерт в группе и пингуют водителя сами."""
    import route_dispatch
    group = route_dispatch._logist_group_chat_id()
    if not group:
        return
    s = uf["s"]
    label = route_dispatch._stop_label(s)
    text = (f"🔔 Похоже, выгрузка состоялась, но сдача не отмечена — {unit_name}\n"
            f"{label} — стоянка ~{uf['dwell_min']} мин, точка не закрыта.")
    try:
        await bot.send_message(chat_id=group, text=text)
    except Exception as e:
        logger.warning("_unload_driver_alert → group %s: %s", group, e)


async def _unload_control_alert(bot, unit_name, uf, recipients):
    """Эскалация контролёрам: машина простояла и уехала, а выгрузка не подтверждена."""
    import route_dispatch
    label = route_dispatch._stop_label(uf["s"])
    text = (f"⚠️ Контроль выгрузки — {unit_name}\n"
            f"Простояла у точки ~{uf['dwell_min']} мин и уехала, сдача не подтверждена.\n"
            f"{label}\nПроконтролируйте, что выгрузка состоялась и водитель закрыл точку.")
    for cid in recipients:
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_unload_control_alert → %s: %s", cid, e)


async def _long_dwell_alert(bot, unit_name, lf, recipients):
    """Машина СЕЙЧАС стоит у точки клиента дольше нормы, точка не закрыта. Повтор раз в час,
    пока не уедет или водитель не закроет сдачу (в отличие от unload — не ждём отъезда)."""
    import route_dispatch
    s = lf["s"]
    label = route_dispatch._stop_label(s)
    text = (f"🕓 Долгая стоянка у клиента — {unit_name}\n"
            f"{label} — стоит уже ~{lf['dwell_min']} мин, точка не закрыта.\n"
            f"Проверьте, что с выгрузкой. Повтор через час, пока не уедет / не закроют.")
    if s.get("lat") and s.get("lon"):
        text += f"\nhttps://yandex.ru/maps/?pt={s['lon']:.5f},{s['lat']:.5f}&z=17&l=map"
    seen = set()
    for cid in recipients:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_long_dwell_alert → %s: %s", cid, e)


# ─── Wialon позиции ──────────────────────────────────────────────────────────

async def _wialon_positions(session, sid):
    import route_registry as rr
    out = {}
    for uid in rr.UNITS:
        r = await rr._wialon_call(session, "core/search_item", {"id": uid, "flags": 1024}, sid)
        pos = (r.get("item") or {}).get("pos") or {}
        if pos:
            out[uid] = {"lat": pos.get("y"), "lon": pos.get("x"),
                        "speed": pos.get("s"), "ts": pos.get("t")}
    return out


# ─── МойСклад ────────────────────────────────────────────────────────────────

async def _ms_states(session) -> dict:
    async with session.get(f"{MS_BASE}/entity/demand/metadata", headers=get_headers()) as r:
        d = await r.json()
    return {s["name"]: s["meta"] for s in d.get("states", [])}


async def _ms_resolve(session, order_no) -> dict:
    """order_no → {demand_id, state_name, agent_tags}. None если отгрузки нет."""
    f = urllib.parse.quote(f"name={order_no}")
    url = f"{MS_BASE}/entity/customerorder?filter={f}&expand=agent,demands.state&limit=1"
    async with session.get(url, headers=get_headers()) as r:
        if r.status != 200:
            return None
        rows = (await r.json()).get("rows", [])
    if not rows:
        return None
    o = rows[0]
    demands = o.get("demands") or []
    if not demands:
        return None
    dem = demands[0]
    agent = o.get("agent") or {}
    return {
        "demand_id": dem.get("id"),
        "state_name": (dem.get("state") or {}).get("name"),
        "agent_tags": agent.get("tags", []) or [],
        "agent_name": agent.get("name"),
        "sum": dem.get("sum") or 0,
        "payedSum": dem.get("payedSum") or 0,
    }


def _is_retail(name) -> bool:
    return bool(name) and name.strip().startswith("Розничный покупатель")


async def _ms_set_state(session, demand_id, state_meta) -> bool:
    body = json.dumps({"state": {"meta": state_meta}}).encode()
    async with session.put(f"{MS_BASE}/entity/demand/{demand_id}",
                           headers=get_headers(), data=body) as r:
        ok = r.status == 200
        if not ok:
            logger.warning("_ms_set_state %s → HTTP %s", demand_id, r.status)
        return ok


async def write_ms_status(demand_id: str, status_name: str) -> bool:
    """Событийная запись статуса отгрузки в МС (из чеклиста водителя — работает БЕЗ GPS,
    в т.ч. для наёмной машины). Уважает сухой режим (DELIVERY_STATUS_WRITE)."""
    if not demand_id:
        return False
    if not _write_enabled():
        logger.info("delivery_statuses(dry): demand %s → %s (запись выкл)", demand_id, status_name)
        return False
    try:
        async with aiohttp.ClientSession() as session:
            states = await _ms_states(session)
            meta = states.get(status_name)
            if not meta:
                logger.warning("write_ms_status: нет статуса %r в МС", status_name)
                return False
            return await _ms_set_state(session, demand_id, meta)
    except Exception as e:
        logger.warning("write_ms_status %s → %s: %s", demand_id, status_name, e)
        return False


def _manager_chat(agent_tags):
    for t in agent_tags:
        key = (t or "").strip().lower()
        if key in PDZ_MANAGER_TG_IDS:
            return t, PDZ_MANAGER_TG_IDS[key]
    return None, None


# ─── Ядро: вычислить целевой статус для точки ────────────────────────────────

def _has_real_window(tf, tt) -> bool:
    """Реальное окно приёмки (клиент ждёт в интервал), а не плавающее 09:00–18:00 (дефолт моста)."""
    if not tf or not tt:
        return False
    a = datetime.fromtimestamp(tf, _MSK)
    b = datetime.fromtimestamp(tt, _MSK)
    if (a.hour, a.minute, b.hour, b.minute) == (9, 0, 18, 0):
        return False
    return True


def _stop_is_today(s, now_ts) -> bool:
    """Точка относится к СЕГОДНЯШНЕМУ дню развоза. Якорь времени: vt (план маршрута) →
    tt (конец окна) → tf (начало окна). Нет якоря — не режем (датировать нечем).
    Защита от вчерашнего маршрута, ещё висящего в Wialon до вечерней перестройки."""
    ref = s.get("vt") or s.get("tt") or s.get("tf")
    if not ref:
        return True
    today = datetime.fromtimestamp(now_ts, _MSK).date()
    return datetime.fromtimestamp(ref, _MSK).date() == today


def _target_status(*, left_base, arrived, tt, vt, now_ts, lag_sec, chk_status, real_window):
    """chk_status — статус из delivery_checklist (сдан/сдан с проблемой) или None.
    «Задержка в пути» — по РЕАЛЬНОМУ окну, в двух случаях:
      • ФАКТ: конец окна `tt` уже прошёл (now_ts > tt);
      • ПРОГНОЗ: план точки `vt` + текущее отставание машины `lag_sec` перепрыгивает
        конец окна — знаем о задержке заранее, не дожидаясь конца окна.
    Плавающее окно (09:00–18:00, дефолт моста) — не опоздание."""
    if chk_status == "сдан с проблемой":
        return "Сдан с проблемой"
    if chk_status == "сдан":
        return "Сдан"
    if not left_base:
        return None                      # ещё на базе — не трогаем «Отгружен»
    if arrived:
        return "В пути"                  # приехал, ждём чеклист
    if real_window and tt:
        if now_ts > tt:
            return "Задержка в пути"      # реальное окно нарушено (факт)
        if vt and (vt + lag_sec) > tt:
            return "Задержка в пути"      # прогноз прибытия за концом окна
    return "В пути"


# ─── Прогон (dry / live) ─────────────────────────────────────────────────────

async def run_check(db, bot=None, preview=False) -> list:
    """Возвращает список строк-решений. preview/сухой режим — без записи и алертов.
    Реальная запись — только если _write_enabled() и not preview."""
    import route_registry as rr
    lines = []
    write = _write_enabled() and not preview
    now_ts = int(datetime.now(_MSK).timestamp())

    token = os.getenv("WIALON_TOKEN")
    async with aiohttp.ClientSession() as session:
        login = await rr._wialon_call(session, "token/login", {"token": token})
        sid = login.get("eid")
        if not sid:
            return ["Wialon login fail"]
        routes = await _fetch_routes_via(session, sid)
        positions = await _wialon_positions(session, sid)
        states = await _ms_states(session)

        for uid, name in rr.UNITS.items():
            # Только СЕГОДНЯШНИЙ маршрут. Вчерашняя раскладка висит в Wialon до вечерней
            # перестройки — её прошедший план дал бы фейковое отставание в ~сутки (лаг-алерт,
            # прогноз «Задержки», факт по окну). Датируем точку по vt→tt→tf.
            stops = [s for s in (routes.get(uid) or []) if _stop_is_today(s, now_ts)]
            pos = positions.get(uid)
            left_base = bool(pos) and _haversine(pos["lat"], pos["lon"], BASE_LAT, BASE_LON) > R_BASE_M
            # Машина уже на точке ночёвки → развоз завершён: forward-looking алерты
            # («день под угрозой») бессмысленны, глушим лаг-алерт ниже.
            at_home = bool(pos) and _near_home(uid, pos["lat"], pos["lon"])
            machine = []   # для расчёта отставания / риска смещения
            recs = []      # разрешённые точки (МС + прибытие + чеклист) — решаем статус вторым проходом
            unload_flips = []  # точки, где машина простояла и уехала, а сдача не закрыта
            long_dwell_flips = []  # точки, где машина стоит СЕЙЧАС дольше нормы, точка не закрыта
            for s in stops:
                order_no = s["order_no"]
                info = await _ms_resolve(session, order_no)
                if not info or not info["demand_id"]:
                    continue
                st = _st_get(db, order_no) or {}
                # прибытие
                arrived = bool(st.get("arrived"))
                if not arrived and pos and s.get("lat") and s.get("lon"):
                    if _haversine(pos["lat"], pos["lon"], s["lat"], s["lon"]) < R_STOP_M:
                        arrived = True
                        if not preview:
                            _st_upsert(db, order_no, arrived=True, demand_id=info["demand_id"], unit_id=uid)
                # чеклист
                chk = db._fetchone("SELECT status FROM delivery_checklist WHERE demand_id=%s",
                                   (info["demand_id"],))
                chk_status = (chk or {}).get("status")
                real_window = _has_real_window(s.get("tf"), s.get("tt"))
                cur = info["state_name"]
                # Источник истины «точка выполнена» — статус отгрузки в МС. Всё, кроме активных
                # на маршруте (Отгружен/В пути/Задержка), = доставка закрыта (Сдан / Сдан с
                # проблемой / Едет возврат / УПД подписан / Долг / Оплачен). По таким точкам не
                # считаем отставание и не алертим — даже если в Wialon заявка ещё висит.
                done = bool(cur) and cur not in MANAGED

                # ── Детект «выгрузил, но не отметил» ──
                # Копим стоянку у точки: пока машина СТОИТ (speed≤порог) в радиусе R_STOP_M —
                # ведём near_since (первый раз) и near_last (каждый прогон). Когда уехала из
                # радиуса, а точка НЕ закрыта и стоянка была ≥ DWELL_UNLOAD_MIN — кандидат на
                # алерт (дедуп unload_alerted). Крон 10 мин: реальная выгрузка 5–30 мин почти
                # всегда ловится на ≥2 прогонах → near_last−near_since ≥ порога.
                if not preview and pos and s.get("lat") and s.get("lon"):
                    near_stopped = (_haversine(pos["lat"], pos["lon"], s["lat"], s["lon"]) <= R_STOP_M
                                    and (pos.get("speed") or 0) <= UNLOAD_SPEED_KMH)
                    if near_stopped:
                        if not st.get("near_since"):
                            _st_upsert(db, order_no, near_since=now_ts, near_last=now_ts,
                                       demand_id=info["demand_id"], unit_id=uid)
                            dwell_since = now_ts
                        else:
                            _st_upsert(db, order_no, near_last=now_ts,
                                       demand_id=info["demand_id"], unit_id=uid)
                            dwell_since = st.get("near_since")
                        # Долгая стоянка ПРЯМО СЕЙЧАС: стоит ≥ LONG_DWELL_MIN, точка не закрыта →
                        # эскалация с повтором раз в LONG_DWELL_REPEAT_MIN (не ждём отъезда, в
                        # отличие от unload). Дедуп по last-alerted в long_dwell_alerted_at.
                        dwell_min = int((now_ts - dwell_since) / 60)
                        last_ld = st.get("long_dwell_alerted_at")
                        if (not done and dwell_min >= LONG_DWELL_MIN
                                and (not last_ld or (now_ts - last_ld) >= LONG_DWELL_REPEAT_MIN * 60)):
                            long_dwell_flips.append({"s": s, "order_no": order_no,
                                                     "demand_id": info["demand_id"],
                                                     "dwell_min": dwell_min})
                    else:
                        ns, nl = st.get("near_since"), st.get("near_last")
                        if (ns and not done and not st.get("unload_alerted")
                                and ((nl or ns) - ns) >= DWELL_UNLOAD_MIN * 60):
                            unload_flips.append({"s": s, "order_no": order_no,
                                                 "demand_id": info["demand_id"],
                                                 "dwell_min": int(((nl or ns) - ns) / 60)})

                machine.append({"s": s, "arrived": arrived, "done": done, "real_window": real_window})
                recs.append({"s": s, "order_no": order_no, "info": info, "cur": cur,
                             "st": st, "arrived": arrived, "chk_status": chk_status,
                             "real_window": real_window})

            # Отставание машины считаем ПО ВСЕМ точкам — нужно для прогнозной «Задержки в пути»
            # (точка получает статус до конца окна, если план + отставание перепрыгивают окно).
            lag_sec = _machine_lag(machine, now_ts)
            route_conflicts = []   # прогноз: не успеваем в окно, окно ещё открыто → логистам
            fact_misses = []       # факт: окно прошло, точка не сдана → владелец+логисты+партнёр+менеджер

            for rec in recs:
                s, order_no, info = rec["s"], rec["order_no"], rec["info"]
                cur, st = rec["cur"], rec["st"]
                target = _target_status(left_base=left_base, arrived=rec["arrived"],
                                        tt=s.get("tt"), vt=s.get("vt"), now_ts=now_ts,
                                        lag_sec=lag_sec, chk_status=rec["chk_status"],
                                        real_window=rec["real_window"])
                # Розничная касса: после «Сдан» + полная оплата → «Оплачен» (наличные привязаны
                # к заказу, payedSum достоверен только для розницы; банк-клиентов не трогаем).
                if (cur == "Сдан" and _is_retail(info.get("agent_name"))
                        and (info.get("sum") or 0) > 0
                        and (info.get("payedSum") or 0) >= (info.get("sum") or 0)):
                    lines.append(f"{name} №{order_no} {(info.get('agent_name') or '')[:20]}: Сдан → Оплачен")
                    if write:
                        meta = states.get("Оплачен")
                        if meta and await _ms_set_state(session, info["demand_id"], meta):
                            _st_upsert(db, order_no, ms_status="Оплачен",
                                       demand_id=info["demand_id"], unit_id=uid)
                    continue

                # ── Детект задержки — НЕЗАВИСИМО от смены статуса в МС ──
                # БАГ (до 2026-07-30): этот блок стоял ПОСЛЕ `if target == cur: continue`,
                # поэтому когда статус уже «Задержка в пути» (записан на раннем прогнозе),
                # факт-алерт по прохождению окна и алерт менеджеру НЕ доходили. Теперь считаем
                # по сырым условиям окна/плана, до статусных continue. Точка должна быть в
                # развозе (cur ∈ MANAGED = не закрыта) и не прибыта.
                tt = s.get("tt") or 0
                vt = s.get("vt")
                if (rec["real_window"] and tt and left_base
                        and not rec["arrived"] and cur in MANAGED):
                    if now_ts > tt:
                        # ФАКТ: окно приёмки прошло, точка не сдана → факт-алерт (дедуп fact_alerted)
                        if not st.get("fact_alerted"):
                            fact_misses.append({"s": s, "order_no": order_no,
                                                "demand_id": info["demand_id"],
                                                "agent_tags": info["agent_tags"]})
                    elif vt and (vt + lag_sec) > tt:
                        # ПРОГНОЗ: окно ещё открыто, но план+отставание не успевают →
                        # логистам «нестыковка в маршруте» (дедуп prognosis_alerted)
                        if not st.get("prognosis_alerted"):
                            route_conflicts.append({"s": s, "order_no": order_no,
                                                    "demand_id": info["demand_id"]})

                # трогаем только логистические статусы; ручные/бухгалтерские/терминальные — нет
                if not target or cur not in MANAGED:
                    continue
                if cur == "Задержка в пути" and target == "В пути":
                    continue  # не понижаем
                if target == cur:
                    continue
                lines.append(f"{name} №{order_no} {s['client'][:24]}: {cur} → {target}")
                wrote_ok = None   # None — не писали (сухой режим); True/False — итог PUT
                if write:
                    meta = states.get(target)
                    wrote_ok = bool(meta) and await _ms_set_state(session, info["demand_id"], meta)
                    if wrote_ok:
                        _st_upsert(db, order_no, ms_status=target, write_fail_target=None,
                                   demand_id=info["demand_id"], unit_id=uid)
                    else:
                        logger.warning("МС-запись №%s %s→%s не прошла (meta=%s)", order_no, cur, target, bool(meta))
                        if bot and st.get("write_fail_target") != target:
                            await _write_fail_alert(bot, name, order_no, s.get("client"), cur, target, bool(meta))
                            _log_alert(db, "ms_write_fail", unit_id=uid, unit_name=name,
                                       order_no=order_no, client=s.get("client"),
                                       detail=f"{cur} → {target} не записан")
                            _st_upsert(db, order_no, write_fail_target=target,
                                       demand_id=info["demand_id"], unit_id=uid)

            # ── Ранний прогноз «нестыковка в маршруте» → ТОЛЬКО ЛОГИСТАМ ──
            # По плану+отставанию не успеваем в окно, но окно ещё открыто. Логисты
            # переставляют точку в маршруте или предупреждают менеджера клиента о времени
            # прибытия. Одно сообщение на машину за прогон, дедуп на заказ (prognosis_alerted).
            route_conflicts = [d for d in route_conflicts
                               if not (_st_get(db, _warn_key(d["order_no"])) or {}).get("client_warned")]
            fact_misses = [d for d in fact_misses
                           if not (_st_get(db, _warn_key(d["order_no"])) or {}).get("client_warned")]
            if route_conflicts:
                lines.append(f"{name}: нестыковка в маршруте (прогноз) — точек: {len(route_conflicts)}")
                if bot and not preview:
                    await _route_conflict_alert(bot, name, [d["s"] for d in route_conflicts],
                                                lag_sec, now_ts, _signal_chat_ids())
                    for d in route_conflicts:
                        _log_alert(db, "route_conflict", unit_id=uid, unit_name=name,
                                   order_no=d["order_no"], client=d["s"].get("client"),
                                   detail=f"прогноз: не успеваем в окно, отставание "
                                          f"~{int(lag_sec / 60)} мин")
                if not preview:
                    for d in route_conflicts:
                        _st_upsert(db, d["order_no"], prognosis_alerted=True,
                                   demand_id=d["demand_id"], unit_id=uid)

            # ── Факт: окно приёмки ПРОШЛО, точка не сдана ──
            # Логисты + Маланчук + ответственный менеджер клиента (чтобы менеджер
            # сразу позвонил). Отдельный дедуп (fact_alerted) — НЕ глушится ранним прогнозом.
            if fact_misses:
                lines.append(f"{name}: окно прошло, не сдано — точек: {len(fact_misses)}")
                if bot and not preview:
                    for d in fact_misses:
                        await _window_passed_alert(bot, name, d["s"], now_ts, _signal_chat_ids())
                        _log_alert(db, "window_passed", unit_id=uid, unit_name=name,
                                   order_no=d["order_no"], client=d["s"].get("client"),
                                   detail="окно приёмки прошло, точка не сдана")
                if not preview:
                    for d in fact_misses:
                        _st_upsert(db, d["order_no"], fact_alerted=True,
                                   demand_id=d["demand_id"], unit_id=uid)

            # ── Алерт «выгрузка состоялась, кнопка не нажата» ──
            # Машина простояла у точки ≥5 мин и уехала, а сдача не закрыта. Водителю —
            # персонально с кнопкой на полный чек-лист; контролёрам (Саша/Виктор/Александр/
            # Володя = owner+логисты+партнёр) — эскалация. Дедуп на заказ (unload_alerted).
            if unload_flips:
                lines.append(f"{name}: выгрузка без подтверждения — точек: {len(unload_flips)}")
                if bot and not preview:
                    controllers = _unload_recipients()
                    for uf in unload_flips:
                        await _unload_driver_alert(bot, name, uf)
                        await _unload_control_alert(bot, name, uf, controllers)
                        _log_alert(db, "unload_unconfirmed", unit_id=uid, unit_name=name,
                                   order_no=uf["order_no"], client=uf["s"].get("client"),
                                   detail=f"стоянка ~{uf['dwell_min']} мин, точка не закрыта")
                if not preview:
                    for uf in unload_flips:
                        _st_upsert(db, uf["order_no"], unload_alerted=True,
                                   demand_id=uf["demand_id"], unit_id=uid)

            # ── Долгая стоянка у клиента (стоит СЕЙЧАС дольше нормы, точка не закрыта) ──
            # Снимаем слепую зону idle-сторожа у клиента: логистам+владельцу+партнёру, повтор
            # раз в час, пока не уедет или не закроют точку. План 2026-07-27.
            if long_dwell_flips:
                lines.append(f"{name}: долгая стоянка у клиента — точек: {len(long_dwell_flips)}")
                if bot and not preview:
                    for lf in long_dwell_flips:
                        _log_alert(db, "long_dwell", unit_id=uid, unit_name=name,
                                   order_no=lf["order_no"], client=lf["s"].get("client"),
                                   detail=f"стоит ~{lf['dwell_min']} мин у точки")
                        await _long_dwell_alert(bot, name, lf, _unload_recipients())
                if not preview:
                    for lf in long_dwell_flips:
                        _st_upsert(db, lf["order_no"], long_dwell_alerted_at=now_ts,
                                   demand_id=lf["demand_id"], unit_id=uid)

            # ── Отставание от плана (для лаг-алерта ниже; риск-алерт заменён уведомлением выше) ──
            risk = _compute_risk(machine, now_ts)

            # ── Отставание от плана ≥2ч по ≥2 точкам (ловит коллапс дня и при плавающих окнах) ──
            behind = risk.get("behind") or []
            # at_home: машина на ночёвке — день закончен, «не успеть» уже неактуально;
            # незакрытые точки покажет route_end-алерт ниже.
            # Ф7: на дни из «Развозки» – только сигналы «не успеваем в окно» / «окно прошло»
            # (собственник 16.10: сигнал, только если реально не успеваем), голое отставание молчит.
            from_razvozka = any(x.get("approved") for x in stops)
            if (not from_razvozka and not at_home and risk["lag_min"] >= LAG_ALERT_MIN
                    and len(behind) >= LAG_ALERT_POINTS):
                lines.append(f"{name}: ОТСТАВАНИЕ ~{risk['lag_min']} мин, точек позади плана: {len(behind)}")
                if bot and not preview:
                    lkey = f"lag:{uid}:{datetime.now(_MSK).date().isoformat()}"
                    prev_lag = (_st_get(db, lkey) or {}).get("lag_min_alerted")
                    # Первый раз — всегда; далее — только при росте отставания на ≥ порога
                    # (иначе одно сообщение в сутки скрыло бы усугубление, как 27.07). Фаза 3.
                    if prev_lag is None or (risk["lag_min"] - prev_lag) >= LAG_REPEAT_GROWTH_MIN:
                        await _lag_alert(bot, name, risk["lag_min"], behind, now_ts)
                        _st_upsert(db, lkey, delay_alerted=True,
                                   lag_min_alerted=risk["lag_min"], unit_id=uid)
                        _log_alert(db, "lag", unit_id=uid, unit_name=name,
                                   detail=f"отставание ~{risk['lag_min']} мин, "
                                          f"точек позади плана {len(behind)}",
                                   client="; ".join((b["s"].get("client") or "")[:30]
                                                    for b in behind[:5]))

            # ── Поздний выезд со склада (план выезда машины, дефолт DEPART_DEADLINE_HM) ──
            if stops:   # Ф7: фактический выезд по треку – в unit_departure.dep_fact
                await rr.fact_departure(uid, datetime.fromtimestamp(now_ts, _MSK).date())
            dep = _check_departure(db, uid, name, pos, stops, left_base, now_ts, preview)
            if dep:
                lines.append(dep["line"])
                if dep["fire"] and bot:
                    await _departure_alert(bot, name, dep)
                    db._execute("UPDATE unit_departure SET alerted=TRUE "
                                "WHERE unit_id=%s AND snap_date=%s", (uid, dep["date"]))
                    _log_alert(db, "late_departure", unit_id=uid, unit_name=name,
                               detail=dep["line"])

            # ── Простой машины (стоит на месте ≥ IDLE_MIN, не база и не клиент) ──
            open_now = sum(1 for r in recs if r["cur"] in MANAGED)
            idle = _check_idle(db, uid, name, pos, stops, now_ts, preview, has_open=bool(open_now))
            if idle:
                lines.append(idle["line"])
                if idle["fire"] and bot:
                    if idle["kind"] == "route_end":
                        await _route_end_alert(bot, name, idle, len(behind))
                    else:
                        await _idle_alert(bot, name, idle)
                    _dwell_set(db, uid, idle["anchor"][0], idle["anchor"][1], idle["since"], True)
                    _log_alert(db, "route_end" if idle["kind"] == "route_end" else "idle",
                               unit_id=uid, unit_name=name, detail=idle["line"])
    return lines


def _machine_lag(machine, now_ts) -> int:
    """Отставание машины, сек = макс. по НЕзакрытым точкам, чей план (`vt`) уже прошёл.
    Закрытая (`done` по статусу МС) или прибывшая точка в отставание не идёт."""
    lag_sec = 0
    for m in machine:
        vt = m["s"].get("vt")
        if not m["arrived"] and not m.get("done") and vt and now_ts > vt:
            lag_sec = max(lag_sec, now_ts - vt)
    return lag_sec


def _compute_risk(machine, now_ts):
    """lag = насколько машина отстаёт (макс. по незакрытым точкам с прошедшим планом);
    at_risk = будущие точки с РЕАЛЬНЫМ окном, чьё окно ещё открыто, но сдвиг его срывает.
    Точки, закрытые по статусу МС (`done`), в расчёт не берём."""
    lag_sec = _machine_lag(machine, now_ts)
    behind = []   # непосещённые НЕзакрытые точки, чьё плановое время уже прошло
    for m in machine:
        vt = m["s"].get("vt")
        if not m["arrived"] and not m.get("done") and vt and now_ts > vt:
            behind.append(m["s"])
    at_risk = []
    for m in machine:
        s = m["s"]
        tt, vt = s.get("tt"), s.get("vt")
        if m["arrived"] or m.get("done") or not m["real_window"] or not tt or not vt:
            continue
        if now_ts < tt and (vt + lag_sec) > tt:
            at_risk.append(s)
    return {"lag_min": int(lag_sec / 60), "lag_sec": lag_sec,
            "at_risk": at_risk, "behind": behind}


async def _route_conflict_alert(bot, unit_name, stops, lag_sec, now_ts, recipients):
    """Ранний ПРОГНОЗ → логистам: по плану+отставанию не успеваем в окно приёмки (окно ещё
    открыто). Логисты переставляют точку в маршруте или предупреждают менеджера клиента о
    времени прибытия. Одно сообщение на машину за прогон."""
    def _hm(t):
        return datetime.fromtimestamp(t, _MSK).strftime("%H:%M") if t else "—"

    def line(s):
        tf, tt, vt = s.get("tf"), s.get("tt"), s.get("vt")
        win = f"{_hm(tf)}–{_hm(tt)}" if tf and tt else "—"
        proj = _hm(vt + lag_sec) if vt else "—"
        return (f"• {s['client'][:30]} (№{s['order_no']}) окно {win}\n"
                f"   план визита {_hm(vt)} → ожидается ~{proj} (позже окна)")
    rows = "\n".join(line(s) for s in stops)
    text = (f"🗺 Нестыковка в маршруте — {unit_name}\n"
            f"Машина отстаёт ~{int(lag_sec / 60)} мин, по плану не успеваем в окно приёмки:\n{rows}\n"
            f"Переставьте точку в маршруте или предупредите клиента о времени прибытия. "
            f"Предупредили – нажмите кнопку, по точке больше не напишу.")
    seen = set()
    for cid in recipients:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text, reply_markup=_warn_kb(stops))
        except Exception as e:
            logger.warning("_route_conflict_alert → %s: %s", cid, e)


async def _write_fail_alert(bot, unit_name, order_no, client, cur, target, has_meta):
    """Статус в МС не записался (PUT не 200 или статуса нет в метаданных).
    С 17.11.2026 в Telegram не шлём (собственник: лишнее логисту) – только лог и журнал алертов."""
    logger.warning("ms_write_fail %s №%s %s: %s → %s (meta=%s)", unit_name, order_no, client, cur, target, has_meta)
    return
    reason = "PUT отклонён МойСкладом (не 200)" if has_meta else f"статуса «{target}» нет в метаданных МС"
    text = (f"🛑 Статус в МойСклад НЕ записан\n{unit_name} №{order_no} {client or ''}\n"
            f"{cur} → {target}: {reason}.\nПроверьте отгрузку вручную.")
    seen = set()
    for cid in [*_logist_chat_ids(), _partner_chat_id()]:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_write_fail_alert → %s: %s", cid, e)


async def _lag_alert(bot, unit_name, lag_min, behind, now_ts):
    """Машина системно отстаёт от плана (даже при плавающих окнах) — день под угрозой."""
    def line(s):
        vt = s.get("vt")
        plan = datetime.fromtimestamp(vt, _MSK).strftime("%H:%M") if vt else "—"
        over = int((now_ts - vt) / 60) if vt else 0
        return f"• {s['client'][:30]} (№{s['order_no']}) план {plan} — просрочено ~{over} мин"
    rows = "\n".join(line(s) for s in behind)
    text = (f"⏳ ОТСТАВАНИЕ ОТ ГРАФИКА\n{unit_name}\n"
            f"Машина отстаёт от плана ~{lag_min} мин (≈{lag_min // 60} ч). "
            f"Даже с плавающими окнами день под угрозой — все точки можно не успеть.\n"
            f"Позади плана ({len(behind)}):\n{rows}")
    seen = set()
    for cid in [*_logist_chat_ids(), _partner_chat_id()]:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text)
        except Exception as e:
            logger.warning("_lag_alert → %s: %s", cid, e)


async def _fetch_routes_via(session, sid):
    import route_registry as rr
    res = await rr._wialon_call(session, "core/search_item",
                                {"id": rr.RESOURCE_ID, "flags": 0xffffff}, sid)
    orders = (res.get("item") or {}).get("orders") or {}
    routes = {uid: [] for uid in rr.UNITS}
    for o in orders.values():
        uid = o.get("u")
        if uid not in rr.UNITS:
            continue
        p = o.get("p") or {}
        r = p.get("r") or {}
        routes[uid].append({
            "seq": r.get("i"), "vt": r.get("vt"),
            "tf": o.get("tf"), "tt": o.get("tt"),
            "client": p.get("n") or "?", "order_no": o.get("n"),
            "lat": o.get("y"), "lon": o.get("x"),
        })
    for uid in routes:
        routes[uid].sort(key=lambda s: (s["seq"] if s["seq"] is not None else 999))
    # На дни, утверждённые в «Развозке», раскладка оттуда (в Логистике её больше не повторяют).
    return await rr.overlay_approved(routes)


async def _window_passed_alert(bot, unit_name, s, now_ts, recipients):
    """ФАКТ: окно приёмки прошло, а точка не сдана. Владелец+логисты+партнёр+ответственный
    менеджер клиента (чтобы менеджер сразу позвонил клиенту). Одно сообщение на заказ."""
    def _hm(t):
        return datetime.fromtimestamp(t, _MSK).strftime("%H:%M") if t else "—"
    tf, tt = s.get("tf"), s.get("tt")
    win = f"{_hm(tf)}–{_hm(tt)}" if tf and tt else "—"
    over = int((now_ts - tt) / 60) if tt else 0
    text = (f"⏱ Окно приёмки ПРОШЛО — точка не сдана\n{unit_name}\n"
            f"{s['client'][:30]} (№{s['order_no']})\n"
            f"Окно {win}, просрочено ~{over} мин. Машина ещё не сдала заказ — "
            f"свяжитесь с клиентом.")
    seen = set()
    for cid in recipients:
        if not cid or cid in seen:
            continue
        seen.add(cid)
        try:
            await bot.send_message(chat_id=cid, text=text, reply_markup=_warn_kb([s]))
        except Exception as e:
            logger.warning("_window_passed_alert → %s: %s", cid, e)


# ─── Команда превью + крон ───────────────────────────────────────────────────

async def cmd_statuses(update: Update, context: ContextTypes.DEFAULT_TYPE):
    import driver_checklist as dc
    user = update.effective_user
    if not user or update.effective_chat.type != "private":
        return
    if not (user.id == dc._owner_chat_id() or user.id in dc._logist_chat_ids()):
        await update.message.reply_text("⛔ Доступно логисту и владельцу.")
        return
    mode = "ЗАПИСЬ ВКЛючена" if _write_enabled() else "СУХОЙ режим (запись выкл)"
    await update.message.reply_text(f"Считаю статусы… ({mode})")
    try:
        lines = await run_check(context.bot_data["db"], bot=context.bot, preview=True)
        if not lines:
            await update.message.reply_text("Изменений статусов нет — всё актуально или машины ещё на базе.")
            return
        await update.message.reply_text("Бот проставил бы:\n" + "\n".join(f"• {l}" for l in lines))
    except Exception as e:
        logger.exception("cmd_statuses: %s", e)
        await update.message.reply_text("Ошибка расчёта статусов. Проверь WIALON_TOKEN.")


_last_run_ts = 0.0  # факт. время прошлого прогона — для гейта дневной/вечерний интервал


async def _job(context: ContextTypes.DEFAULT_TYPE):
    global _last_run_ts
    now = datetime.now(_MSK)
    h = now.hour
    if not (DELIVERY_HOURS[0] <= h < DELIVERY_HOURS[1]):
        return
    # Тик каждые 5 мин, но ДО вечернего часа пропускаем каждый второй тик → 10 мин;
    # с EVENING_FAST_HOUR (17:00) прогоняем каждый тик → 5 мин. Гейт по факт. паузе
    # (устойчив к джиттеру тика; глобал сбрасывается при рестарте — не страшно).
    now_ts = now.timestamp()
    min_gap = JOB_INTERVAL_EVENING_SEC if h >= EVENING_FAST_HOUR else JOB_INTERVAL_SEC
    if now_ts - _last_run_ts < min_gap - 45:
        return
    _last_run_ts = now_ts
    db = context.application.bot_data.get("db")
    if not db:
        return
    try:
        lines = await run_check(db, bot=context.bot, preview=False)
        if lines:
            logger.info("delivery_statuses: %s", "; ".join(lines))
    except Exception as e:
        logger.exception("delivery_statuses job: %s", e)


def register(app: Application, db):
    ensure_schema(db)
    app.bot_data.setdefault("db", db)
    app.add_handler(CommandHandler("statuses", cmd_statuses))
    app.add_handler(CallbackQueryHandler(cb_client_warned, pattern=r"^dsw:"))
    app.add_handler(MessageHandler(filters.Regex(r"^/статусы(@\w+)?(\s|$)"), cmd_statuses))
    if app.job_queue:
        app.job_queue.run_repeating(_job, interval=JOB_INTERVAL_EVENING_SEC, first=90, name="delivery_statuses")
    logger.info("delivery_statuses: register (write=%s)", _write_enabled())
