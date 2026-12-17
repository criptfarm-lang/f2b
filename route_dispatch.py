"""
Подтверждение маршрутов логистом и пуш водителям.
План: F2B второй мозг/plans/2026-07-16-подтверждение-маршрутов-логистом-и-пуш-водителям.md

Фаза 1: Белякова/владелец жмёт «Собрать маршруты» → бот читает раскладку из
Wialon (route_registry), по каждой машине формирует сводку (водитель + точки в
порядке выгрузки) + PDF-реестр и шлёт логисту с кнопками [Подтвердить]/[Пересобрать].
Состояние — таблица route_dispatch (draft → confirmed). Пуш водителю/складу — Фаза 2.
"""
import io
import os
import re
import json
import math
import asyncio
import logging
import html as _html_mod
from datetime import datetime, date, timezone, timedelta

import aiohttp
from telegram import (Update, InlineKeyboardButton, InlineKeyboardMarkup,
                      InputFile, InputMediaDocument)
from telegram.ext import (Application, CommandHandler, MessageHandler,
                          CallbackQueryHandler, ContextTypes, filters)

import route_registry as rr
from moysklad import MS_BASE, get_headers

logger = logging.getLogger(__name__)
_MSK = timezone(timedelta(hours=3))
_DB = None


# Логисты (равный доступ ко всему логистскому функционалу и рассылкам):
# 8267564735 — Белякова, 1296942948 — Боева А. (вышла 08.09.2026, забирает
# логистику на себя; добавлена 09.09.2026 после /start). Петровский В. снят
# с логистики 07.09.2026 (ушёл учётчиком партий в цех) — его id убран из
# дефолта. Список — env LOGIST_CHAT_IDS (через запятую); добавить логиста =
# дописать id.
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


def _logist_chat_id() -> int:
    ids = _logist_chat_ids()
    return ids[0] if ids else 0


def _owner_chat_id() -> int:
    return int(os.getenv("OWNER_CHAT_ID", "0") or 0)


def _allowed(chat_id: int) -> bool:
    return chat_id in _logist_chat_ids() or chat_id == _owner_chat_id()


def _sklad_chat_id() -> int:
    return int(os.getenv("SKLAD_CHAT_ID", "-4750423130") or 0)  # группа «Склад»


def _logist_group_chat_id() -> int:
    """Группа «Логистика». Второй (и последний) адресат рассылки маршрутов.

    С 2026-08-04 маршруты и алерты по развозу НЕ уходят водителям в личку —
    только в две группы: «Склад» и «Логистика». Водители забирают свой маршрут
    сами (веб-чеклист по машине), поэтому и имён водителей в сообщениях нет.
    Дефолт -5154587608 — группа «Логистика» (id снят 04.08.2026 по сообщению Беляковой)."""
    return int(os.getenv("LOGIST_GROUP_CHAT_ID", "-5154587608") or 0)


def _links_block(uid, stops, dstr) -> str:
    """Активные ссылки на маршрут: Яндекс-навигация (по порядку точек) + живой
    веб-реестр (всегда актуальный). Для сообщения в группу Склад."""
    lines = []
    try:
        ya_urls = rr.yandex_route_urls(stops)
    except Exception:
        ya_urls = []
    if len(ya_urls) == 1:
        lines.append(f"🧭 Маршрут в Яндекс.Картах: {ya_urls[0]}")
    elif len(ya_urls) > 1:
        lines += [f"🧭 Яндекс.Карты, часть {i + 1}/{len(ya_urls)}: {u}"
                  for i, u in enumerate(ya_urls)]
    try:
        import route_web
        # Пустая строка перед живым реестром — блоки в сообщении разделены (макет 2026-08-04).
        if lines:
            lines.append("")
        lines.append(f"🌐 Живой реестр (всегда актуальный): {route_web.route_url(uid, dstr)}")
    except Exception:
        pass
    return ("\n\n" + "\n".join(lines)) if lines else ""


def _route_link(uid, dstr) -> str:
    """Ссылка на веб-чеклист маршрута машины на дату (пустая строка, если недоступна).

    Единственный интерфейс водителя с 2026-08-04: инлайн-кнопки в Telegram убраны
    (водители их не нажимали, сообщения подвисали). Страница всегда актуальна —
    она читает Wialon и МС на каждый запрос, в отличие от снимка в сообщении.
    """
    try:
        import route_web
        return route_web.route_url(uid, dstr)
    except Exception as e:
        logger.warning("_route_link: %s", e)
        return ""


def _sklad_kb(dstr, uid) -> InlineKeyboardMarkup:
    """Кнопка обновления листа склада (перечитать места из МС перед выездом)."""
    return InlineKeyboardMarkup([[InlineKeyboardButton(
        "🔄 Обновить (места)", callback_data=f"rd:sklrf:{dstr}:{uid}")]])


async def _send_pdf(bot, chat_id, pdf_bytes, filename, caption, reply_markup=None):
    """Отправка PDF-реестра с повтором и текстовым фолбэком.

    Связь Amvera Москва_0 ↔ Telegram периодически деградирует, и именно отправка
    ДОКУМЕНТА (сотни КБ) не укладывается даже в 30-секундный write_timeout:
    04–05.08.2026 подтверждение маршрута писало `confirmed` в БД, а `cb_confirm
    push logist group: Timed out` — реестр в группу так и не приходил.

    Поэтому: 3 попытки с увеличенными таймаутами и паузами, а если файл так и не
    прошёл — шлём хотя бы ТЕКСТ той же подписи (он лёгкий и проходит там, где
    файл не проходит). В подписи есть ссылка на живой веб-реестр, так что склад и
    логисты получают рабочую информацию, а не тишину.

    Возвращает (ok: bool, msg или None, как_доставлено: 'pdf'|'text'|'нет')."""
    last = None
    for attempt, pause in ((1, 3), (2, 7), (3, 0)):
        try:
            msg = await bot.send_document(
                chat_id, io.BytesIO(pdf_bytes), filename=filename, caption=caption,
                parse_mode="HTML", reply_markup=reply_markup,
                write_timeout=60, read_timeout=60, connect_timeout=30)
            if attempt > 1:
                logger.info("_send_pdf → %s: доставлено с попытки %s", chat_id, attempt)
            return True, msg, "pdf"
        except Exception as e:
            last = e
            logger.warning("_send_pdf → %s, попытка %s: %s", chat_id, attempt, e)
            if pause:
                await asyncio.sleep(pause)
    try:
        msg = await bot.send_message(
            chat_id, f"{caption}\n\n⚠️ PDF-реестр не отправился (Telegram лагает) — "
                     f"открой живой реестр по ссылке выше.",
            parse_mode="HTML", reply_markup=reply_markup,
            disable_web_page_preview=True, write_timeout=30, read_timeout=30)
        logger.warning("_send_pdf → %s: PDF не прошёл (%s), ушёл текст", chat_id, last)
        return True, msg, "text"
    except Exception as e:
        logger.error("_send_pdf → %s: не доставлено ни PDF, ни текст: %s", chat_id, e)
        return False, None, "нет"


def _h(s) -> str:
    """Экранирование для parse_mode=HTML.

    Раньше подписи шли Markdown'ом и ломались на живых данных: в именах клиентов
    попадаются `*` и `_` («Розничный покупатель*** (Ирина)») → Telegram отвечал
    `Can't parse entities` и реестр по машине не уходил вовсе (05.08.2026).
    HTML безопаснее: экранируем &, <, > — включая `&` внутри ссылок Яндекс.Карт."""
    return _html_mod.escape(str(s if s is not None else ""), quote=False)


def _sklad_caption(unit_name, date_str, note, links, refreshed_at=None, uid=None) -> str:
    """Подпись листа загрузки для группы Склад (макет собственника, 2026-08-04):
    шапка «марка — номер, дата» → объём/пробег → предупреждения → ссылки → подпись.
    Порядок загрузки («первая точка к дверям») из сообщения убран — он в самом PDF."""
    title = rr.unit_title(uid) if uid is not None else unit_name
    head = f"🚚 <b>{_h(title)}</b>, {_h(date_str)}.\n\n{_h(note)}"
    links = _h(links)
    tail = ("\n\n✍️ Перед выездом водитель подписывает копию реестра и отдаёт "
            "оператору склада.")
    stamp = f"\n\n🔄 Обновлено {refreshed_at:%H:%M} — места актуальны." if refreshed_at else ""
    return head + links + tail + stamp


# ─── Кубатура / вместимость машин ────────────────────────────────────────────
# Готовая продукция + мелкая привлечёнка едут в одинаковых гофрокоробах 600×250×200 мм.
# Объём машины = сумма «Количество мест» по точкам × объём короба. Согласовано 2026-07-22.
_BOX_VOLUME_M3 = 0.6 * 0.25 * 0.2  # 0.03 м³ на одно «место»
_BOX_WEIGHT_KG = 10  # средний вес короба (пляшет 8–12) — для прогноза мест по весу; собственник 2026-07-24
_CAP_BOXES = {26210: 122, 26209: 122, 26695: 25, 28198: 122}  # 28198 – Портер С876ВМ с 17.12.2026  # К459 Porter / В970 KIA — «руками»
# 122 – факт 05.11.2026: Киа уехала со 122 местами вручную, больше не влезло; Портер такой же
# (собственник). Было 190/165 – расчёт по объёму кузова, завышен.
# (0 паллетов); Ларгус — 28 коробов (собственник 2026-08-04).
# Вместимость коробов ЗАВИСИТ от числа паллетов (паллет грузится неэффективно).
# Калибровка собственника 2026-07-24 (memory reference_f2b_truck_capacity_by_pallets).
_PALLET_KG = 360        # ~вес одного паллета (≈30 коробов) — для расчёта числа паллетов заказа
_CAP_BY_PALLETS = {
    # С паллетами не больше ручного максимума 122 (05.11.2026); 2–3 паллета – калибровка 24.07.
    26210: {0: 122, 1: 122, 2: 122, 3: 102},  # К459 Porter
    26209: {0: 122, 1: 122, 2: 121, 3: 102},  # В970 KIA
    28198: {0: 122, 1: 122, 2: 122, 3: 102},  # С876ВМ Porter – как К459 (та же модель)
    # Ларгуса (26695) здесь СОЗНАТЕЛЬНО нет: паллеты в неё не грузим никогда
    # (собственник 2026-08-04), поэтому её вместимость всегда 28 коробов ручной
    # загрузки — _cap_boxes_for фолбэчит на _CAP_BOXES, что и требуется.
}
# Клиенты паллетной загрузки (имена как в МС, через «;»). Собственник даёт список.
# Пусто → паллетов 0 → вместимость «руками» (прежнее поведение).
_PALLET_CLIENTS = {c.strip().lower() for c in os.getenv("PALLET_CLIENTS", "").split(";") if c.strip()}


def _pallets_for(stops, ms_extra) -> int:
    """Число паллетов в загрузке = по заказам клиентов из _PALLET_CLIENTS:
    вес ÷ 360 кг, округление вверх (обычно 1–2). Без веса — минимум 1 паллет."""
    pallets = 0
    for s in stops:
        if (s.get("client") or "").strip().lower() in _PALLET_CLIENTS:
            w = (ms_extra.get(s["order_no"]) or {}).get("weight") or 0
            pallets += max(1, math.ceil(w / _PALLET_KG)) if w > 0 else 1
    return pallets


def _cap_boxes_for(uid, pallets: int):
    """Вместимость коробов машины с учётом числа паллетов (0–3)."""
    tbl = _CAP_BY_PALLETS.get(uid)
    if not tbl:
        return _CAP_BOXES.get(uid)
    return tbl[min(pallets, 3)]


def _total_boxes(stops, ms_extra):
    """Сумма «Количество мест» по точкам. Если поле не заполнено — прогнозируем места
    по весу (наша коробка ~12 кг). Возвращает (boxes, n_missing, n_estimated):
    n_estimated — сколько точек оценено по весу, n_missing — сколько осталось без мест
    И без веса (их объём не учтён)."""
    total = missing = estimated = 0
    for s in stops:
        ex = ms_extra.get(s["order_no"]) or {}
        pl = ex.get("places")
        try:
            n = int(pl) if pl not in (None, "") else 0
        except (ValueError, TypeError):
            n = 0
        if n <= 0:
            w = ex.get("weight") or 0
            if w > 0:
                n = max(1, math.ceil(w / _BOX_WEIGHT_KG))  # прогноз по весу
                estimated += 1
            else:
                missing += 1
        total += n
    return total, missing, estimated


def _volume_note(uid, stops, ms_extra, km=None) -> str:
    """Заметка по объёму загрузки машины — в САМО сообщение (не в реестр-PDF),
    видят все: логист, водитель, склад. Предупреждает о перегрузе. km — плановый
    пробег маршрута (Wialon), если известен."""
    boxes, missing, estimated = _total_boxes(stops, ms_extra)
    vol = round(boxes * _BOX_VOLUME_M3, 1)
    pallets = _pallets_for(stops, ms_extra)
    cap_boxes = _cap_boxes_for(uid, pallets)
    plt = f", {pallets} паллет" if pallets else ""
    if not cap_boxes:
        note = f"📦 Объём: ~{vol} м³ ({boxes} мест{plt})"
    else:
        cap_vol = round(cap_boxes * _BOX_VOLUME_M3, 1)
        if boxes > cap_boxes:
            note = (f"📦 ⚠️ ПЕРЕГРУЗ: ~{vol} м³ / лимит {cap_vol} м³ "
                    f"({boxes} из {cap_boxes} мест{plt}) — не влезает, сними точки или дай наём")
        else:
            pct = round(boxes / cap_boxes * 100)
            note = f"📦 Объём: ~{vol} м³ / {cap_vol} м³ ({boxes}/{cap_boxes} мест{plt}, {pct}%)"
    if km:
        note += f"\n🛣 Пробег маршрута: ~{km} км"
    # Предупреждения — отдельным блоком через пустую строку (макет собственника 2026-08-04).
    warn = []
    if estimated:
        warn.append(f"📐 места не заполнены у {estimated} точ. — оценил по весу "
                    f"(коробка ~{_BOX_WEIGHT_KG} кг)")
    if missing:
        warn.append(f"⚠️ у {missing} точ. нет ни мест, ни веса — объём занижен")
    if warn:
        note += "\n\n" + "\n".join(warn)
    return note


# ─── Схема ───────────────────────────────────────────────────────────────────

def ensure_schema(db):
    db._execute("""
        CREATE TABLE IF NOT EXISTS route_dispatch (
            snap_date       DATE,
            unit_id         BIGINT,
            driver_chat_id  BIGINT,
            status          TEXT DEFAULT 'draft',
            stops           JSONB,
            driver_msg_id   BIGINT,
            confirmed_at    TIMESTAMPTZ,
            updated_at      TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (snap_date, unit_id)
        )
    """)
    db._execute("ALTER TABLE route_dispatch ADD COLUMN IF NOT EXISTS done JSONB DEFAULT '[]'::jsonb")
    # Плановое время выезда машины в этот день («ЧЧ:ММ»); NULL = общий дедлайн 09:00.
    db._execute("ALTER TABLE route_dispatch ADD COLUMN IF NOT EXISTS depart_hm TEXT")
    logger.info("route_dispatch: схема готова")


def _driver_for_unit(unit_id):
    """(chat_id, name) водителя, закреплённого за юнитом (drivers.unit_id)."""
    if _DB is None:
        return (None, None)
    try:
        r = _DB._fetchone(
            "SELECT chat_id, name FROM drivers WHERE unit_id=%s AND active LIMIT 1", (unit_id,))
        if r:
            return (int(r["chat_id"]), r.get("name"))
    except Exception as e:
        logger.warning("_driver_for_unit: %s", e)
    return (None, None)


def _upsert_draft(snap_date, unit_id, driver_id, snap) -> bool:
    """Черновик маршрута. Если машина уже подтверждена ровно с этими точками в этом
    порядке – отметку «подтверждено» не снимаем (27.10.2026: «Маршруты → Сегодня» перед
    утверждением в «Развозке» сбрасывал все машины в черновик, и реестр уходил всем,
    хотя забор добавили в одну). Возвращает True, если маршрут остался подтверждённым."""
    if _DB is None:
        return False
    if _same_as_confirmed(snap_date, unit_id, snap):
        try:
            _DB._execute("UPDATE route_dispatch SET driver_chat_id=%s, stops=%s, updated_at=now() "
                         "WHERE snap_date=%s AND unit_id=%s",
                         (driver_id, json.dumps(snap, ensure_ascii=False), snap_date, unit_id))
        except Exception as e:
            logger.warning("_upsert_draft keep confirmed: %s", e)
        return True
    try:
        _DB._execute("""
            INSERT INTO route_dispatch (snap_date, unit_id, driver_chat_id, status, stops, updated_at)
            VALUES (%s, %s, %s, 'draft', %s, now())
            ON CONFLICT (snap_date, unit_id) DO UPDATE SET
              driver_chat_id = EXCLUDED.driver_chat_id, status = 'draft',
              stops = EXCLUDED.stops, driver_msg_id = NULL,
              confirmed_at = NULL, updated_at = now()
        """, (snap_date, unit_id, driver_id, json.dumps(snap, ensure_ascii=False)))
    except Exception as e:
        logger.warning("_upsert_draft: %s", e)
    return False


# ─── Плановое время выезда ───────────────────────────────────────────────────
# Логист выбирает кнопкой в карточке маршрута; движок статусов (delivery_statuses)
# сравнивает с ним первый выезд с базы. Не выбрано — общий DEPART_DEFAULT_HM.
DEPART_DEFAULT_HM = os.getenv("DEPART_DEADLINE_HM", "09:00")
DEPART_CHOICES = ("07:00", "08:00", "09:00", "10:00", "11:00", "12:00", "13:00", "14:00")


# Выезд для планового времени точек, когда логист его не выбрал: медиана фактического
# выезда с базы (как START_HOUR «Развозки», 08:10). DEPART_DEFAULT_HM (09:00) – это
# порог сигнала «машина не выехала», его не трогаем.
PLAN_DEPART_DEFAULT_HM = "08:10"


def plan_depart_hm(snap_date, unit_id) -> str:
    """Выезд для расчёта времени точек: выбранный логистом, иначе 08:10."""
    hm = depart_hm(snap_date, unit_id, default=None)
    return hm or PLAN_DEPART_DEFAULT_HM


def depart_hm(snap_date, unit_id, default=DEPART_DEFAULT_HM):
    """Плановое время выезда машины в день snap_date (или дефолт)."""
    if _DB is not None:
        try:
            r = _DB._fetchone("SELECT depart_hm FROM route_dispatch WHERE snap_date=%s AND unit_id=%s",
                              (snap_date, unit_id))
            if r and r.get("depart_hm"):
                return r["depart_hm"]
        except Exception as e:
            logger.warning("depart_hm: %s", e)
    return default


def _depart_rows(dstr, uid, current) -> list:
    """Две строки кнопок «Выезд»; выбранное время помечено ●."""
    btns = [InlineKeyboardButton(("● " if hm == current else "") + hm,
                                 callback_data=f"rd:dep:{dstr}:{uid}:{hm.replace(':', '')}")
            for hm in DEPART_CHOICES]
    return [btns[:4], btns[4:]]


def _route_kb(dstr, uid, day_off, current, confirmed=False) -> InlineKeyboardMarkup:
    rows = [] if confirmed else [
        [InlineKeyboardButton("✅ Подтвердить", callback_data=f"rd:conf:{dstr}:{uid}")],
        [InlineKeyboardButton("🔄 Пересобрать", callback_data=f"rd:col:{day_off}")],
    ]
    return InlineKeyboardMarkup(rows + _depart_rows(dstr, uid, current))


async def cb_depart(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Кнопка «Выезд ЧЧ:ММ» → сохранить плановое время машины на день, отметить в клавиатуре."""
    q = update.callback_query
    if not _allowed(q.from_user.id):
        await _safe_answer(q, "Нет доступа", alert=True)
        return
    _, _, dstr, uid, hhmm = q.data.split(":")  # rd:dep:<date>:<uid>:<HHMM>
    uid = int(uid)
    hm = f"{hhmm[:2]}:{hhmm[2:]}"
    if _DB is not None:
        try:
            _DB._execute("""
                INSERT INTO route_dispatch (snap_date, unit_id, depart_hm, updated_at)
                VALUES (%s, %s, %s, now())
                ON CONFLICT (snap_date, unit_id) DO UPDATE SET depart_hm = EXCLUDED.depart_hm,
                  updated_at = now()
            """, (dstr, uid, hm))
        except Exception as e:
            logger.warning("cb_depart: %s", e)
            await _safe_answer(q, "Не сохранилось, попробуй ещё раз", alert=True)
            return
    await _safe_answer(q, f"Плановый выезд {rr.UNITS.get(uid, uid)}: {hm}")
    confirmed = "✅ Подтверждено" in (q.message.caption or "")
    day_off = (date.fromisoformat(dstr) - datetime.now(_MSK).date()).days
    try:
        if confirmed:
            _PKG_CACHE.pop((dstr, uid), None)
        elif await _retime_card(q, dstr, uid, hm, confirmed):
            return
    except Exception as e:
        logger.warning("cb_depart retime: %s", e)
        _PKG_CACHE.pop((dstr, uid), None)  # «Подтвердить» соберёт заново с новым временем
    try:
        await q.edit_message_reply_markup(reply_markup=_route_kb(dstr, uid, day_off, hm, confirmed))
    except Exception as e:
        logger.warning("cb_depart edit: %s", e)


def _stop_on_date(s, d) -> bool:
    """Точка относится к дню d — по дню визита в раскладке ИЛИ по дню окна заявки
    (rr.stop_days). Раньше смотрели только окно tf, и ручная заявка со вчерашним
    окном, поставленная логистом в сегодняшний маршрут, до водителя не доезжала."""
    return d in rr.stop_days(s)


# ─── Сбор маршрутов → логисту ────────────────────────────────────────────────

async def cmd_routes(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or chat.type != "private":
        return
    if not _allowed(user.id):
        await update.message.reply_text("⛔ Доступно логисту и владельцу.")
        return
    row = [
        InlineKeyboardButton("Сегодня", callback_data="rd:col:0"),
        InlineKeyboardButton("Завтра", callback_data="rd:col:1"),
    ]
    wd = datetime.now(_MSK).weekday()
    if wd in (4, 5):  # пт/сб – понедельник раскладывают заранее
        row.append(InlineKeyboardButton("Понедельник", callback_data=f"rd:col:{7 - wd}"))
    kb = InlineKeyboardMarkup([row])
    await update.message.reply_text(
        "Собрать маршруты на подтверждение (из «Развозки», если день утверждён там) — на какой день?",
        reply_markup=kb)


async def cmd_sklad_push(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/склад — разом отправить листы ВСЕХ машин на сегодня в группу «Склад», без прохода по
    подтверждению. Удобно, когда маршруты уже подтверждены и складу нужны свежие листы."""
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or chat.type != "private":
        return
    if not _allowed(user.id):
        await update.message.reply_text("⛔ Доступно логисту и владельцу.")
        return
    await update.message.reply_text("Собираю листы склада по машинам…")
    target = datetime.now(_MSK).date()
    dstr = target.isoformat()
    try:
        routes, order_routes = await rr.fetch_routes(with_meta=True)
    except Exception as e:
        logger.exception("cmd_sklad_push fetch: %s", e)
        await update.message.reply_text("Не удалось прочитать маршруты Wialon. Проверь доступ.")
        return
    me = await context.bot.get_me()
    sklad = _sklad_chat_id()
    sent = []
    # Пакеты машин — параллельно.
    pkgs = await asyncio.gather(
        *[_unit_package(routes, uid, target, me.username) for uid in rr.UNITS],
        return_exceptions=True)
    for uid, pkg in zip(rr.UNITS, pkgs):
        if isinstance(pkg, Exception):
            logger.warning("cmd_sklad_push _unit_package %s: %s", uid, pkg)
            continue
        if not pkg:
            continue
        stops = pkg["stops"]
        unit_name = rr.UNITS.get(uid, str(uid))
        km = rr.mileage_km(order_routes, uid, [s.get("oid") for s in stops])
        _PKG_CACHE[(dstr, uid)] = (pkg, km)
        note = _volume_note(uid, stops, pkg["ms_extra"], km=km)
        caption = _sklad_caption(unit_name, target.strftime("%d.%m.%Y"), note,
                                 _links_block(uid, stops, dstr),
                                 refreshed_at=datetime.now(_MSK), uid=uid)
        ok, _, how = await _send_pdf(context.bot, sklad, pkg["pdf"],
                                     f"reestr_{uid}_{dstr}.pdf", caption,
                                     reply_markup=_sklad_kb(dstr, uid))
        if ok:
            sent.append(f"{unit_name}: {len(stops)}" + ("" if how == "pdf" else " (без PDF)"))
        else:
            logger.warning("cmd_sklad_push send %s: не доставлено", uid)
    if sent:
        await update.message.reply_text("Отправлено в «Склад»: " + " / ".join(sent))
    else:
        await update.message.reply_text("Маршруты на сегодня не построены — отправлять нечего.")


async def _safe_answer(q, text=None, alert=False):
    """q.answer() — первый исходящий вызов в колбэке. При деградации связи Amvera↔Telegram
    он падает по TimedOut и БЕЗ обёртки ронял весь хендлер (сбор/подтверждение маршрута) ещё
    до полезной работы: draft не писался, PDF не уходил — «нажала, бот не сработал»
    (см. project_f2b_bot_telegram_timeout_outage_2026_07_22). Спиннер кнопки не критичен —
    глушим сетевую ошибку и доводим сбор до конца. alert=True — всплывающее окно (для ошибок)."""
    try:
        await q.answer(text, show_alert=alert)
    except Exception as e:
        logger.warning("q.answer проигнорирован (Telegram лагает?): %s", e)


async def cb_collect(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await _safe_answer(q, "Собираю…")
    day_off = int(q.data.split(":")[2])
    target = (datetime.now(_MSK) + timedelta(days=day_off)).date()
    await _collect_and_send(context, target, to_chat=q.from_user.id)


async def _unit_package(routes, uid, target_date, bot_username=None):
    """Пакет по машине на дату: {stops, pdf, driver_id, driver_name} или None (нет точек).

    bot_username больше не используется (QR реестра ведёт в веб, а не в бота) —
    параметр оставлен, чтобы не переписывать все места вызова.
    """
    stops = sorted(
        [s for s in (routes.get(uid) or []) if _stop_on_date(s, target_date)],
        key=lambda s: (s.get("seq") if s.get("seq") is not None else 999))
    if not stops:
        return None
    driver_id, driver_name = _driver_for_unit(uid)
    ms_extra = await rr._ms_extra_by_order(
        [s["order_no"] for s in stops],
        names={s["order_no"]: s.get("client") for s in stops})
    # Заборы: имя точки в Логистике бывает от старой заявки — берём поставщика из ЗП,
    # иначе в сводке логисту вылезает чужой клиент (см. apply_pickup_info).
    rr.apply_pickup_info(stops, ms_extra)
    pdf = await asyncio.to_thread(  # reportlab CPU-sync → поток
        rr._build_registry_pdf, {uid: stops}, ms_extra,
        target_date.strftime("%d.%m.%Y"), target_date.isoformat())
    return {"stops": stops, "pdf": pdf, "driver_id": driver_id, "driver_name": driver_name,
            "ms_extra": ms_extra}


_DOC_RE = re.compile(r"\d{2,}")


def _doc_no(order_no):
    """МС-номер документа из текста точки: первая числовая группа.
    Логист дописывает в поле № заказа адрес/заметки («00371 (Истринский…)») —
    их нельзя тащить в callback_data (лимит Telegram 64 байта: длинный текст
    роняет ВСЮ клавиатуру). В callback и в матчинге done↔stops используем только
    номер документа. Нет цифр (pickup-заметка, «Белякова») → усечь до безопасной длины."""
    s = (order_no or "").strip()
    m = _DOC_RE.search(s)
    if m:
        return m.group(0)
    return s.encode("utf-8")[:48].decode("utf-8", "ignore")  # ≤48б → callback ≤55б < 64


def _short_retail(name):
    """Сжать generic-имя розницы «Розничный покупатель*** (Инесса)» → «Розн. Инесса».
    Отличающий контакт стоит в конце длинного имени и срезался бы лимитом кнопки;
    вытаскиваем его вперёд. Именованные ООО/ИП возвращаем как есть."""
    name = (name or "?").strip()
    if name.startswith("Рознич"):
        m = re.search(r"\(([^)]+)\)", name)
        return f"Розн. {m.group(1)}" if m else "Розн."
    return name


def _btn_label(name, num):
    """Подпись кнопки точки: имя клиента + № заказа (совпадает с УПД в руках водителя).
    Два одинаковых розничных контакта различаются по №. Имя усечено так, чтобы № влез."""
    name = _short_retail(name)
    suffix = f" №{num}" if num else ""
    return f"{name[:40 - len(suffix)]}{suffix}"


def _stop_label(s):
    """Подпись точки маршрута из stop-словаря (client + № документа).
    У заборов (is_pickup) — префикс «🔄 ЗАБОР», как в PDF-реестре и веб-чеклисте."""
    label = _btn_label(s.get("client") or s.get("order_no"), _doc_no(s.get("order_no")))
    return f"🔄 ЗАБОР: {label}" if s.get("is_pickup") else label


# _driver_kb (клавиатура точек водителю) удалена 2026-08-04: кнопки в Telegram
# водители не нажимали, сообщения подвисали. Маршрут закрывается на веб-чеклисте
# (route_web), ссылка на который уходит вместо клавиатуры — см. _route_link.


def is_confirmed_today(unit_id) -> bool:
    """Подтверждён ли маршрут этой машины на сегодня (для гейта /рейс)."""
    if _DB is None:
        return False
    try:
        today = datetime.now(_MSK).date()
        r = _DB._fetchone(
            "SELECT 1 FROM route_dispatch WHERE snap_date=%s AND unit_id=%s AND status='confirmed'",
            (today, unit_id))
        return bool(r)
    except Exception as e:
        logger.warning("is_confirmed_today: %s", e)
        return False


def _existing_done(snap_date, unit_id):
    """Множество уже закрытых № заказов (для сохранения прогресса при пересборе/переподтверждении)."""
    if _DB is None:
        return set()
    try:
        r = _DB._fetchone("SELECT done FROM route_dispatch WHERE snap_date=%s AND unit_id=%s",
                          (snap_date, unit_id))
        if r and r.get("done"):
            d = r["done"] if isinstance(r["done"], list) else json.loads(r["done"])
            return set(d)
    except Exception as e:
        logger.warning("_existing_done: %s", e)
    return set()


def mark_done_by_unit(unit_id, order_no, target_date=None):
    """Пометить точку закрытой в route_dispatch.done по МАШИНЕ (без TG-контекста).
    Для веб-приёмки: у веба нет driver_chat_id/driver_msg_id, зато есть unit_id из ссылки.
    Только БД — TG-сообщение не трогаем (веб работает мимо Telegram).

    Ничего не фильтруем (собственник, 2026-08-07 — «доделывай всё»):
    - статус маршрута (draft/confirmed) не проверяем: веб-чеклист читает живой маршрут из
      Логистики и от подтверждения логистом не зависит;
    - наличие точки в вечернем снапшоте `stops` не проверяем: точку, добавленную логистом
      утром, снапшот не знает, и отметка водителя молча терялась («точка не гаснет»);
    - строки за день ещё может не быть (сбор не отработал) — тогда создаём её.
    Лишний № в `done` безвреден: страница сверяет `done` с живым составом маршрута."""
    if _DB is None:
        return
    day = target_date or datetime.now(_MSK).date()
    doc = _doc_no(order_no)
    try:
        row = _DB._fetchone(
            "SELECT stops, done FROM route_dispatch "
            "WHERE snap_date=%s AND unit_id=%s", (day, unit_id))
        if not row:
            # Маршрут за день не собирался — заводим строку, иначе отметка потеряется.
            _DB._execute(
                "INSERT INTO route_dispatch (snap_date, unit_id, status, stops, done, updated_at) "
                "VALUES (%s, %s, 'draft', '[]'::jsonb, %s, now()) "
                "ON CONFLICT (snap_date, unit_id) DO UPDATE SET done=EXCLUDED.done, updated_at=now()",
                (day, unit_id, json.dumps([doc], ensure_ascii=False)))
            logger.info("mark_done_by_unit: %s — строки за %s не было, создал с done=[%s]",
                        unit_id, day, doc)
            return
        stops = row.get("stops") or []
        done = row.get("done") or []
        if isinstance(stops, str):
            stops = json.loads(stops)
        if isinstance(done, str):
            done = json.loads(done)
        if doc in done:
            logger.info("mark_done_by_unit: %s/%s уже закрыта", unit_id, doc)
            return
        if doc not in [_doc_no(s.get("order_no")) for s in stops]:
            # Точка появилась в маршруте после вечернего снапшота — всё равно гасим.
            logger.info("mark_done_by_unit: %s/%s нет в снапшоте stops — гашу по живому маршруту",
                        unit_id, doc)
        done.append(doc)
        _DB._execute("UPDATE route_dispatch SET done=%s, updated_at=now() WHERE snap_date=%s AND unit_id=%s",
                     (json.dumps(done, ensure_ascii=False), day, unit_id))
        logger.info("mark_done_by_unit: %s/%s закрыта (%d из %d)", unit_id, doc, len(done), len(stops))
    except Exception as e:
        logger.warning("mark_done_by_unit %s/%s: %s", unit_id, doc, e)


async def _demand_order_no(demand_id):
    """demand → номер его заказа (customerOrder.name) — чтобы сматчить закрытую точку с маршрутом."""
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"{MS_BASE}/entity/demand/{demand_id}?expand=customerOrder",
                             headers=get_headers()) as r:
                if r.status != 200:
                    return None
                d = await r.json()
        return (d.get("customerOrder") or {}).get("name")
    except Exception as e:
        logger.warning("_demand_order_no: %s", e)
        return None


async def mark_done_and_refresh(context, driver_chat_id, demand_id):
    """Точка закрыта водителем → убираем её кнопку из сообщения-списка; последняя → «завершён» (Фаза 3)."""
    if _DB is None:
        return
    try:
        today = datetime.now(_MSK).date()
        row = _DB._fetchone(
            "SELECT unit_id, stops, done, driver_msg_id FROM route_dispatch "
            "WHERE snap_date=%s AND driver_chat_id=%s",   # без status: см. mark_done_by_unit
            (today, driver_chat_id))
        if not row or not row.get("driver_msg_id"):
            return
        order_no = await _demand_order_no(demand_id)
        if not order_no:
            return
        doc = _doc_no(order_no)
        stops = row.get("stops") or []
        done = row.get("done") or []
        if isinstance(stops, str):
            stops = json.loads(stops)
        if isinstance(done, str):
            done = json.loads(done)
        if doc not in [_doc_no(s.get("order_no")) for s in stops]:
            return  # точка не из этого маршрута
        if doc not in done:
            done.append(doc)
        _DB._execute("UPDATE route_dispatch SET done=%s, updated_at=now() WHERE snap_date=%s AND unit_id=%s",
                     (json.dumps(done, ensure_ascii=False), today, row["unit_id"]))
        # Кнопок в сообщении водителя больше нет — обновляем только текст-счётчик.
        done_docs = {_doc_no(d) for d in done}
        left = len([s for s in stops if _doc_no(s.get("order_no")) not in done_docs])
        if left == 0:
            text = "✅ Маршрут завершён — все точки закрыты. Спасибо!"
        else:
            text = f"🚚 Маршрут: закрыто {len(done_docs)} из {len(stops)}, осталось {left}."
            link = _route_link(row["unit_id"], today.isoformat())
            if link:
                text += f"\n👉 Чеклист: {link}"
        await context.bot.edit_message_text(
            chat_id=driver_chat_id, message_id=row["driver_msg_id"], text=text,
            disable_web_page_preview=True)
    except Exception as e:
        logger.warning("mark_done_and_refresh: %s", e)


# Кэш готовых пакетов маршрута: {(dstr, uid): (pkg, km)}. Заполняется при сборе/пересборе/обновлении,
# читается при «Подтвердить» — чтобы не гонять Wialon+МС+reportlab повторно. Живёт в процессе бота;
# рестарт очищает → cb_confirm тогда фолбэчит на полный перечит. «Пересобрать» перезаписывает кэш.
_PKG_CACHE: dict = {}


def _card_caption(uid, pkg, km, date_str) -> str:
    """Подпись карточки маршрута логисту: объём + точки с плановым временем."""
    stops = pkg["stops"]
    note = _volume_note(uid, stops, pkg["ms_extra"], km=km)
    lines = [f"{i}. {'🔄 ЗАБОР: ' if s.get('is_pickup') else ''}"
             f"{(s.get('client') or s.get('order_no') or '?')[:35]} ({rr._hm(s.get('vt') or s.get('vt_plan'))})"
             for i, s in enumerate(stops, 1)]
    # Имена клиентов идут в подпись как есть — экранируем (в них бывают * и _).
    return (f"🚚 <b>{_h(rr.unit_title(uid))}</b>\n"
            f"{_h(note)}\n"
            f"Маршрут на {_h(date_str)} — {len(stops)} точек (порядок выгрузки):\n"
            + _h("\n".join(lines)))[:1024]


async def _retime_card(q, dstr, uid, hm, confirmed) -> bool:
    """Выезд сменили → пересчитать плановое время точек «Развозки» и заменить реестр
    в карточке. Пакет берём из кэша (рестарт бота → нет кэша → время пересчитается
    при «Подтвердить»/«Пересобрать», там пакет собирается заново)."""
    cached = _PKG_CACHE.get((dstr, uid))
    if not cached or not any(s.get("plan_day") for s in cached[0]["stops"]):
        _PKG_CACHE.pop((dstr, uid), None)
        return False
    pkg, km = cached
    await rr._fill_plan_times({uid: pkg["stops"]})
    target_date = date.fromisoformat(dstr)
    pkg["pdf"] = await asyncio.to_thread(
        rr._build_registry_pdf, {uid: pkg["stops"]}, pkg["ms_extra"],
        target_date.strftime("%d.%m.%Y"), dstr)
    day_off = (target_date - datetime.now(_MSK).date()).days
    await q.edit_message_media(
        InputMediaDocument(io.BytesIO(pkg["pdf"]), filename=f"reestr_{uid}_{dstr}.pdf",
                           caption=_card_caption(uid, pkg, km, target_date.strftime("%d.%m.%Y")),
                           parse_mode="HTML"),
        reply_markup=_route_kb(dstr, uid, day_off, hm, confirmed))
    return True


async def _collect_and_send(context, target_date, to_chat):
    try:
        routes, order_routes = await rr.fetch_routes(with_meta=True)
    except Exception as e:
        logger.exception("collect fetch_routes: %s", e)
        await context.bot.send_message(to_chat, "Не удалось прочитать маршруты Wialon. Проверь доступ.")
        return
    me = await context.bot.get_me()
    date_str = target_date.strftime("%d.%m.%Y")
    day_off = (target_date - datetime.now(_MSK).date()).days
    dstr = target_date.isoformat()
    # Пакеты обеих машин строим ПАРАЛЛЕЛЬНО (МС-запросы + reportlab каждой машины — независимы).
    pkgs = await asyncio.gather(
        *[_unit_package(routes, uid, target_date, me.username) for uid in rr.UNITS],
        return_exceptions=True)
    sent = 0
    for uid, pkg in zip(rr.UNITS, pkgs):
        if isinstance(pkg, Exception):
            logger.warning("collect _unit_package %s: %s", uid, pkg)
            continue
        if not pkg:
            continue
        stops = pkg["stops"]
        snap = [{"order_no": s["order_no"], "client": s.get("client"), "seq": s.get("seq"),
                 "is_pickup": bool(s.get("is_pickup"))} for s in stops]
        confirmed = _upsert_draft(target_date, uid, pkg["driver_id"], snap)

        km = rr.mileage_km(order_routes, uid, [s.get("oid") for s in stops])
        _PKG_CACHE[(dstr, uid)] = (pkg, km)  # чтобы «Подтвердить» не пересобирал всё заново
        caption = _card_caption(uid, pkg, km, date_str)
        kb = _route_kb(dstr, uid, day_off, depart_hm(target_date, uid), confirmed)
        await _send_pdf(context.bot, to_chat, pkg["pdf"],
                        f"reestr_{uid}_{target_date.isoformat()}.pdf",
                        caption[:1024], reply_markup=kb)
        sent += 1
    if sent == 0:
        await context.bot.send_message(
            to_chat, f"На {date_str} маршрутов в Логистике нет (не построены).")


async def confirm_unit(bot, target_date, uid, pkg, km):
    """Ядро «Подтвердить»: status=confirmed, реестр в группу «Логистика», лист загрузки
    в склад-группу. Возвращает (driver_note, sklad_note). Зовут кнопка «Подтвердить»
    и отправка из «Развозки» (publish_pending)."""
    dstr = target_date.isoformat()
    stops = pkg["stops"]
    date_str = target_date.strftime("%d.%m.%Y")
    unit_name = rr.UNITS.get(uid, str(uid))
    note = _volume_note(uid, stops, pkg["ms_extra"], km=km)  # заметка по объёму — во все сообщения
    # Навигация в Яндекс.Картах (база Ильинский → точки по порядку). На «густой» день
    # точек больше лимита Яндекса — тогда ya_block содержит несколько ссылок-частей.
    ya_urls = rr.yandex_route_urls(stops)
    if not ya_urls:
        ya_block = ""
    elif len(ya_urls) == 1:
        ya_block = f"\n🧭 Маршрут в Яндекс.Картах: {ya_urls[0]}"
    else:
        ya_block = "\n" + "\n".join(
            f"🧭 Яндекс.Карты, часть {i + 1}/{len(ya_urls)}: {u}" for i, u in enumerate(ya_urls))
    snap = [{"order_no": s["order_no"], "client": s.get("client"), "seq": s.get("seq"),
             "is_pickup": bool(s.get("is_pickup"))} for s in stops]
    if _DB is not None:
        try:
            _DB._execute(
                "UPDATE route_dispatch SET status='confirmed', stops=%s, confirmed_at=now(), "
                "updated_at=now() WHERE snap_date=%s AND unit_id=%s",
                (json.dumps(snap, ensure_ascii=False), dstr, uid))
        except Exception as e:
            logger.warning("cb_confirm update: %s", e)

    # 1) Пуш в группу «Логистика»: PDF + ссылка на веб-чеклист машины.
    # Личку водителя не трогаем (собственник, 2026-08-04): маршрут забирает сам водитель
    # по машине, поэтому и имя водителя в сообщении не пишем — только марка и номер.
    driver_note = ""
    logist_group = _logist_group_chat_id()
    if logist_group:
        try:
            # Сохраняем прогресс: при пересборе/переподтверждении уже закрытые точки не показываем.
            done_prev = _existing_done(dstr, uid)
            # `done` хранит ОЧИЩЕННЫЕ № документов (_doc_no) — сравниваем так же:
            # в сыром order_no бывают заметки логиста, и счётчик закрытых врал.
            left = len([s for s in stops if _doc_no(s.get("order_no")) not in done_prev])
            head = (f"🚚 <b>{_h(rr.unit_title(uid))}</b>, {_h(date_str)}. "
                    f"Выезд со склада: {_h(plan_depart_hm(dstr, uid) if any(s.get('plan_day') for s in stops) else depart_hm(dstr, uid))}.")
            if left == 0:
                body = "Все точки уже закрыты. ✅"
            else:
                body = _h(f"Маршрут — {left} из {len(stops)} точек (порядок выгрузки).\n\n{note}\n\n"
                          f"👉 Чеклист машины: {_route_link(uid, dstr)}")
            ok, msg, how = await _send_pdf(
                bot, logist_group, pkg["pdf"],
                f"reestr_{uid}_{target_date.isoformat()}.pdf",
                f"{head}\n\n{body}{_h(ya_block)}")
            if ok and msg is not None and _DB is not None:
                _DB._execute("UPDATE route_dispatch SET driver_msg_id=%s WHERE snap_date=%s AND unit_id=%s",
                             (msg.message_id, dstr, uid))
            driver_note = ("логистика ✓" if how == "pdf"
                           else "логистика ✓ (без PDF, Telegram лагает)" if ok
                           else "⚠️ в «Логистику» НЕ доставлено")
        except Exception as e:
            logger.warning("cb_confirm push logist group: %s", e)
            driver_note = "⚠️ в «Логистику» НЕ доставлено"
    else:
        driver_note = "⚠️ группа «Логистика» не задана (LOGIST_GROUP_CHAT_ID)"

    # 2) PDF в склад-группу (лист загрузки)
    sklad_note = ""
    sklad = _sklad_chat_id()
    if sklad:
        ok, _, how = await _send_pdf(
            bot, sklad, pkg["pdf"],
            f"reestr_{uid}_{target_date.isoformat()}.pdf",
            _sklad_caption(unit_name, date_str, note, _links_block(uid, stops, dstr), uid=uid),
            reply_markup=_sklad_kb(dstr, uid))
        sklad_note = ("склад ✓" if how == "pdf"
                      else "склад ✓ (без PDF, Telegram лагает)" if ok
                      else "⚠️ склад НЕ доставлено")

    return driver_note, sklad_note


async def cb_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Подтверждение → status=confirmed + пуш водителю (PDF + кнопки) + PDF в склад-группу."""
    q = update.callback_query
    await _safe_answer(q, "Отправляю…")
    parts = q.data.split(":")  # rd:conf:<date>:<uid>
    target_date = date.fromisoformat(parts[2])
    uid = int(parts[3])
    dstr = parts[2]
    cached = _PKG_CACHE.get((dstr, uid))
    if cached:
        pkg, km = cached  # берём то, что логист только что видел при сборе — быстро, без перечита
    else:
        try:
            routes, order_routes = await rr.fetch_routes(with_meta=True)
            me = await context.bot.get_me()
            pkg = await _unit_package(routes, uid, target_date, me.username)
        except Exception as e:
            logger.exception("cb_confirm fetch: %s", e)
            await context.bot.send_message(q.from_user.id, "Не удалось перечитать маршрут Wialon для отправки.")
            return
        if not pkg:
            await context.bot.send_message(q.from_user.id, f"Маршрут {rr.UNITS.get(uid)} пуст — отправлять нечего.")
            return
        km = rr.mileage_km(order_routes, uid, [s.get("oid") for s in pkg["stops"]])

    driver_note, sklad_note = await confirm_unit(context.bot, target_date, uid, pkg, km)

    try:
        await q.edit_message_caption(
            caption=(q.message.caption or "") + f"\n\n✅ Подтверждено → {driver_note}; {sklad_note}.",
            reply_markup=_route_kb(dstr, uid, 0, depart_hm(dstr, uid), confirmed=True))
    except Exception as e:
        logger.warning("cb_confirm edit: %s", e)


# ─── Отправка из «Развозки» (план 2026-10-16-логистика-всё-в-развозке) ──────────
# Логист нажал в «Развозке» «Утвердить и отправить» → строка в ad_publish_requests.
# Раз в 30 с забираем её и делаем по каждой машине то же, что «Подтвердить»: реестр
# в группу «Логистика», лист загрузки складу. Итог – логистам в личку.

def _same_as_confirmed(target_date, uid, stops) -> bool:
    """Маршрут машины уже подтверждён ровно с этими точками в этом порядке."""
    if _DB is None:
        return False
    try:
        r = _DB._fetchone("SELECT status, stops FROM route_dispatch WHERE snap_date=%s AND unit_id=%s",
                          (target_date, uid))
    except Exception as e:
        logger.warning("_same_as_confirmed: %s", e)
        return False
    if not r or r.get("status") != "confirmed" or not r.get("stops"):
        return False
    prev = r["stops"] if isinstance(r["stops"], list) else json.loads(r["stops"])
    return [_doc_no(x.get("order_no")) for x in prev] == [_doc_no(x.get("order_no")) for x in stops]


async def status_pending(context: ContextTypes.DEFAULT_TYPE):
    """Ф6: статусы заказов наёмной машины и такси, которые логист поставил кнопкой в
    «Развозке» (ad_status_requests) → статус отгрузки в МС через delivery_statuses."""
    if _DB is None:
        return
    try:
        rows = _DB._fetchall(
            "UPDATE ad_status_requests SET done_at=now(), result='в работе' "
            "WHERE id IN (SELECT id FROM ad_status_requests WHERE done_at IS NULL "
            "ORDER BY id LIMIT 10 FOR UPDATE SKIP LOCKED) "
            "RETURNING id, order_no, status, requested_by")
    except Exception as e:
        logger.warning("status_pending: %s", e)
        return
    if not rows:
        return
    import delivery_statuses as ds
    async with aiohttp.ClientSession() as session:
        for r in rows:
            try:
                info = await ds._ms_resolve(session, _doc_no(r["order_no"]))
                if not info or not info.get("demand_id"):
                    result = "ошибка: нет отгрузки в МойСклад"
                elif await ds.write_ms_status(info["demand_id"], r["status"]):
                    ds._st_upsert(_DB, r["order_no"], ms_status=r["status"], demand_id=info["demand_id"])
                    result = "ок"
                else:
                    result = "ошибка: МойСклад не принял статус (или запись статусов выключена)"
            except Exception as e:
                logger.warning("status_pending %s: %s", r["order_no"], e)
                result = f"ошибка: {e}"[:200]
            try:
                _DB._execute("UPDATE ad_status_requests SET result=%s, done_at=now() WHERE id=%s",
                             (result, r["id"]))
            except Exception as e:
                logger.warning("status_pending mark %s: %s", r["id"], e)


async def publish_pending(context: ContextTypes.DEFAULT_TYPE):
    if _DB is None:
        return
    try:
        rows = _DB._fetchall(
            "UPDATE ad_publish_requests SET status='work', taken_at=now() "
            "WHERE id IN (SELECT id FROM ad_publish_requests WHERE status='pending' "
            "ORDER BY id LIMIT 3 FOR UPDATE SKIP LOCKED) "
            "RETURNING id, snap_date, requested_by")
    except Exception as e:
        logger.warning("publish_pending: %s", e)
        return
    for r in rows or []:
        target_date = r["snap_date"]
        lines = []
        try:
            routes, order_routes = await rr.fetch_routes(with_meta=True)
            me = await context.bot.get_me()
            for uid in rr.UNITS:
                pkg = await _unit_package(routes, uid, target_date, me.username)
                if not pkg:
                    continue
                stops = pkg["stops"]
                # Ф6: корректировка после утверждения – машину без изменений не шлём повторно
                # (водитель и склад не получают дубль реестра).
                if _same_as_confirmed(target_date, uid, stops):
                    lines.append(f"{rr.unit_title(uid)} – без изменений, реестр не переотправлял")
                    continue
                snap = [{"order_no": x["order_no"], "client": x.get("client"), "seq": x.get("seq"),
                         "is_pickup": bool(x.get("is_pickup"))} for x in stops]
                _upsert_draft(target_date, uid, pkg["driver_id"], snap)
                km = rr.mileage_km(order_routes, uid, [x.get("oid") for x in stops])
                _PKG_CACHE[(target_date.isoformat(), uid)] = (pkg, km)
                dn, sn = await confirm_unit(context.bot, target_date, uid, pkg, km)
                lines.append(f"{rr.unit_title(uid)} – {len(stops)} точек: {dn}; {sn}")
            taxi = (rr.approved_plans([target_date]).get(target_date) or {}).get("taxi") or []
            if taxi:
                lines.append("В такси: " + "; ".join(
                    f"{(t.get('restaurant') or t.get('client') or '')[:30]} №{t.get('order_no')}" for t in taxi))
            status = "done" if lines else "empty"
            result = "\n".join(lines) or "маршрутов на дату нет"
        except Exception as e:
            logger.exception("publish_pending %s: %s", target_date, e)
            status, result = "error", f"ошибка: {e}"
        try:
            _DB._execute("UPDATE ad_publish_requests SET status=%s, result=%s, done_at=now() WHERE id=%s",
                         (status, result, r["id"]))
        except Exception as e:
            logger.warning("publish_pending mark %s: %s", r["id"], e)
        text = (f"🚚 Реестры на {target_date.strftime('%d.%m')} из «Развозки» "
                f"(утвердил(а) {r['requested_by']}):\n{result}")
        for cid in _logist_chat_ids():
            try:
                await context.bot.send_message(cid, text)
            except Exception as e:
                logger.warning("publish_pending notify %s: %s", cid, e)


async def cb_sklad_refresh(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Кнопка «🔄 Обновить (места)» под листом склада → перечитать Wialon+МС,
    перегенерить PDF со свежими местами, заменить лист склада на месте и прислать
    водителю обновлённый реестр. Места проставляются ночью/утром — освежаем к выезду."""
    q = update.callback_query
    await _safe_answer(q, "Обновляю…")
    parts = q.data.split(":")  # rd:sklrf:<date>:<uid>
    dstr = parts[2]
    target_date = date.fromisoformat(dstr)
    uid = int(parts[3])
    try:
        routes, order_routes = await rr.fetch_routes(with_meta=True)
        me = await context.bot.get_me()
        pkg = await _unit_package(routes, uid, target_date, me.username)
    except Exception as e:
        logger.exception("cb_sklad_refresh fetch: %s", e)
        await _safe_answer(q, "Не удалось перечитать маршрут Wialon.", alert=True)
        return
    if not pkg:
        await _safe_answer(q, "Маршрут пуст — обновлять нечего.", alert=True)
        return

    stops = pkg["stops"]
    unit_name = rr.UNITS.get(uid, str(uid))
    date_str = target_date.strftime("%d.%m.%Y")
    km = rr.mileage_km(order_routes, uid, [s.get("oid") for s in stops])
    _PKG_CACHE[(dstr, uid)] = (pkg, km)  # свежий пакет — чтобы подтверждение взяло его же
    note = _volume_note(uid, stops, pkg["ms_extra"], km=km)
    caption = _sklad_caption(unit_name, date_str, note, _links_block(uid, stops, dstr),
                             refreshed_at=datetime.now(_MSK), uid=uid)

    # 1) Свежий лист склада — НОВЫМ сообщением (внизу группы), старое удаляем, чтобы
    #    устаревшие реестры не путались. Сначала шлём новый; только при успехе удаляем старый.
    ok, _, _ = await _send_pdf(context.bot, q.message.chat_id, pkg["pdf"],
                               f"reestr_{uid}_{dstr}.pdf", caption,
                               reply_markup=_sklad_kb(dstr, uid))
    if not ok:
        await _safe_answer(q, "Не удалось обновить лист склада.", alert=True)
        return
    # удаляем предыдущее сообщение (то, под которым нажали «Обновить»)
    try:
        await context.bot.delete_message(q.message.chat_id, q.message.message_id)
    except Exception as e:
        logger.warning("cb_sklad_refresh delete old: %s", e)  # >48ч Telegram не даёт удалить — не критично

    # 2) Обновлённый реестр — в группу «Логистика» (в личку водителям больше не шлём).
    drv = ""
    logist_group = _logist_group_chat_id()
    if logist_group:
        ok, _, how = await _send_pdf(
            context.bot, logist_group, pkg["pdf"], f"reestr_{uid}_{dstr}.pdf",
            (f"🔄 Обновлённый реестр — <b>{_h(rr.unit_title(uid))}</b>, "
             f"{_h(date_str)}. Места уточнены."))
        drv = (" В «Логистику» отправлено." if how == "pdf"
               else " В «Логистику» ушёл текст (PDF не прошёл)." if ok
               else " ⚠️ В «Логистику» не доставлено.")
    await _safe_answer(q, f"Обновлено.{drv}")


async def cmd_progress(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Свод хода развоза логисту: по каждой машине сколько точек закрыто + что осталось."""
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat or chat.type != "private":
        return
    if not _allowed(user.id):
        await update.message.reply_text("⛔ Доступно логисту и владельцу.")
        return
    if _DB is None:
        await update.message.reply_text("БД недоступна.")
        return
    today = datetime.now(_MSK).date()
    rows = _DB._fetchall(
        "SELECT unit_id, stops, done FROM route_dispatch "
        "WHERE snap_date=%s AND status='confirmed' ORDER BY unit_id", (today,))
    if not rows:
        await update.message.reply_text("На сегодня подтверждённых маршрутов нет.")
        return
    blocks = []
    for r in rows:
        uid = r["unit_id"]
        stops = r.get("stops") or []
        done = r.get("done") or []
        if isinstance(stops, str):
            stops = json.loads(stops)
        if isinstance(done, str):
            done = json.loads(done)
        done_set = set(done)
        total = len(stops)
        remaining = [s for s in stops if s.get("order_no") not in done_set]
        ndone = total - len(remaining)
        _, drv = _driver_for_unit(uid)
        head = f"🚚 {rr.UNITS.get(uid, uid)} — {drv or 'без водителя'}: {ndone}/{total} закрыто"
        if remaining:
            rem = "\n".join(f"  • {'🔄 ЗАБОР: ' if s.get('is_pickup') else ''}"
                            f"{(s.get('client') or s.get('order_no') or '?')[:35]}"
                            for s in remaining[:12])
            if len(remaining) > 12:
                rem += f"\n  …и ещё {len(remaining) - 12}"
            head += "\nОсталось:\n" + rem
        else:
            head += " ✅ завершён"
        blocks.append(head)
    await update.message.reply_text("Ход развоза на сегодня:\n\n" + "\n\n".join(blocks))


def register(app: Application, db):
    global _DB
    _DB = db
    app.add_handler(CommandHandler("routes", cmd_routes))
    app.add_handler(MessageHandler(filters.Regex(r"^/маршруты(@\w+)?(\s|$)"), cmd_routes))
    app.add_handler(CommandHandler("progress", cmd_progress))
    app.add_handler(MessageHandler(filters.Regex(r"^/ход(@\w+)?(\s|$)"), cmd_progress))
    app.add_handler(CommandHandler("sklad", cmd_sklad_push))
    app.add_handler(MessageHandler(filters.Regex(r"^/склад(@\w+)?(\s|$)"), cmd_sklad_push))
    app.add_handler(CallbackQueryHandler(cb_collect, pattern=r"^rd:col:"))
    app.add_handler(CallbackQueryHandler(cb_confirm, pattern=r"^rd:conf:"))
    app.add_handler(CallbackQueryHandler(cb_sklad_refresh, pattern=r"^rd:sklrf:"))
    app.add_handler(CallbackQueryHandler(cb_depart, pattern=r"^rd:dep:"))
    if app.job_queue is not None:
        app.job_queue.run_repeating(publish_pending, interval=30, first=40, name="razvozka_publish")
        app.job_queue.run_repeating(status_pending, interval=30, first=50, name="razvozka_status")
    # ensure_schema — после хендлеров и best-effort: сбой БД на старте не должен ронять
    # register и глушить кнопки маршрута (та же защита, что в driver_checklist).
    try:
        ensure_schema(db)
    except Exception as e:
        logger.exception("route_dispatch.ensure_schema отложено (БД не готова?): %s", e)
    logger.info("route_dispatch: хендлеры зарегистрированы")
