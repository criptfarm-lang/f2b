"""Калькулятор себестоимости ГП в боте «Эф» (собственник 12.12.2026).

/cost <код или часть названия ГП> → кнопки ГП → кнопки сырья (СГ / БГ / другое, с плановым
выходом пары) → цена сырья ответом на сообщение (или /cost 650) → себестоимость ₽/кг.

Выход – пара «ГП + сырьё» из вкладки «Выходы» prod.f2b.group: утверждённая норма
(production.yield_norms), иначе расчётная по выпускам (production.plan_yield_pair).
Выход берём только у той пары, которую выбрал собственник: СГ и БГ не смешиваем
(у рыбы без головы выход филе выше).
Упаковка с добавками и работа – одно число на все позиции (bot_settings cost_pack / cost_labor):
34 ₽/кг – средняя упаковка с добавками по техоперациям МС 12.11–12.12.2026 на кг ГП,
53,5 ₽/кг – ставка работы, как в дашборде цен (price_approval.processing).
Только собственник. План: plans/2026-12-12-калькулятор-себестоимости-в-боте.md
"""
from __future__ import annotations

import asyncio
import html
import logging
import os
import re

import psycopg2
import psycopg2.extras
from telegram import ForceReply, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (ApplicationHandlerStop, CallbackQueryHandler, CommandHandler,
                          ContextTypes, MessageHandler, filters)

from database import CONNECT_TIMEOUT_SEC

log = logging.getLogger("cost_calc")

DEFAULTS = {"cost_pack": 34.0, "cost_labor": 53.5}
ASK = "Цена сырья, ₽/кг?"
# рентабельность продаж, % от цены (собственник 13.12.2026: «надо рентабельность», не наценка; 13 % – порог убытка)
MARGINS = (13, 17, 23, 30)


def price_at(total: float, m: float) -> float:
    return total / (1 - m / 100)
ASK_SKU = "Какая ГП? Код или слово из названия."
PIN_TEXT = "Калькулятор себестоимости. Закрепите это сообщение."
PIN_KB = InlineKeyboardMarkup([[InlineKeyboardButton("Себестоимость ГП", callback_data="cc:go")]])
MAX_BTNS = 25


def _q(sql: str, args=(), write: bool = False):
    conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=CONNECT_TIMEOUT_SEC)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, args)
            rows = cur.fetchall() if cur.description else []
        if write:
            conn.commit()
        return rows
    finally:
        conn.close()


async def q(sql: str, args=(), write: bool = False):
    return await asyncio.to_thread(_q, sql, args, write)


def head(name: str) -> str:
    """СГ – с головой (ПСГ, СГ), БГ – без головы (ПБГ, БГ, б/г); иначе – лоин, филе и т.п."""
    n = (name or "").upper()
    if re.search(r"(^|[^А-ЯЁ])П?БГ([^А-ЯЁ]|$)|Б/Г", n):
        return "БГ"
    if re.search(r"(^|[^А-ЯЁ])П?СГ([^А-ЯЁ]|$)|С/Г", n):
        return "СГ"
    return "другое"


def _toks(text: str) -> list[str]:
    """«с/с.» → «сс», «х/к» → «хк», «б/г» → «бг», ё → е; дальше слова по пробелам и знакам."""
    t = (text or "").lower().replace("ё", "е")
    t = re.sub(r"(?<=[а-яa-z])/(?=[а-яa-z])", "", t)
    t = re.sub(r"холод\w*\.?\s+копчен\w*", " хк ", t)   # «холод. копчения» = х/к
    return [w for w in re.split(r"[^0-9а-яa-z]+", t) if w]


def _hits(query: list[str], hay: list[str]) -> int:
    """Сколько слов запроса нашлось началом какого-то слова названия (пр → ПР, зам → ЗАМОРОЖ)."""
    return sum(1 for w in query if any(h.startswith(w) for h in hay))


def short_raw(name: str) -> str:
    """Подпись сырья в кнопке: без «(сёмга)», «атл.», «кг.», «ОРД» – чтобы влез калибр и страна."""
    t = re.sub(r"\(с[её]мга\)|\bатл\.|\bОРД\b|\bкг\.?", "", name or "", flags=re.I)
    t = re.sub(r"\s*,\s*(,\s*)+", ", ", t)
    t = re.sub(r"\s+,", ",", re.sub(r"\s{2,}", " ", t))
    return t.strip(" ,.")[:44]


def fmt(x: float, d: int = 1) -> str:
    s = f"{x:,.{d}f}".replace(",", " ").replace(".", ",")
    return s


PAIRS_SQL = """
    WITH p AS (
        SELECT sku_code, raw_code, yield_pct, 'утв.: ' || COALESCE(author, '') || ' '
               || to_char(updated_at, 'DD.MM.YYYY') src, 1 pr
          FROM production.yield_norms WHERE sku_code <> 'ORDERS'
        UNION ALL
        SELECT sku_code, raw_sku_code, yield_pct * COALESCE(NULLIF(c.unit_kg, 0), 1),
               'факт выпусков МС', 2
          FROM production.plan_yield_pair y LEFT JOIN production.ms_catalog c ON c.code = y.sku_code
         WHERE ops NOT LIKE 'утверждено%%' AND raw_sku_code <> ''),
    b AS (SELECT DISTINCT ON (sku_code, raw_code) * FROM p ORDER BY sku_code, raw_code, pr)
    SELECT b.sku_code, b.raw_code, b.yield_pct::float yield_pct, b.src,
           COALESCE(c.name, b.sku_code) sku_name, COALESCE(rc.name, b.raw_code) raw_name,
           COALESCE(NULLIF(c.unit_kg, 0), 1)::float unit_kg
      FROM b LEFT JOIN production.ms_catalog c ON c.code = b.sku_code
             LEFT JOIN production.ms_catalog rc ON rc.code = b.raw_code
     WHERE b.yield_pct > 0 AND NOT COALESCE(c.archived, false)
       -- суповой набор и отходы – не продукт для расчёта себестоимости (собственник 12.12.2026)
       AND COALESCE(c.name, '') !~* '(суп|отход)'"""


# Частота продаж: число отгрузок по позиции в последнем снимке плана производства (окно ~2 недели)
FREQ_SQL = """
    SELECT sku_code, SUM(docs)::int n FROM production.plan_demand
     WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM production.plan_demand) AND sku_code IS NOT NULL
     GROUP BY sku_code"""


async def freq() -> dict:
    return {r["sku_code"]: r["n"] for r in await q(FREQ_SQL)}


async def settings() -> dict:
    rows = await q("SELECT key, value FROM bot_settings WHERE key = ANY(%s)", (list(DEFAULTS),))
    out = dict(DEFAULTS)
    for r in rows:
        try:
            out[r["key"]] = float(str(r["value"]).replace(",", "."))
        except ValueError:
            pass
    return out


def _owner(update: Update, owner_id: int) -> bool:
    return bool(update.effective_user and update.effective_user.id == owner_id)


def gp_title(p: dict) -> str:
    """Заголовок: «11002 Лосось с/с ЗАМ Трим ПР»; у группы ОХЛ+СМ – путь конструктора."""
    if "·" in p["sku_name"]:
        return html.escape(p["sku_name"])
    return f"{html.escape(p['sku_code'])} {html.escape(short_name(p['sku_name']).replace(' филе', ''))}"


def pair_text(p: dict) -> str:
    return (f"<b>{gp_title(p)}</b>\nСырьё: {html.escape(raw_label(p['raw_name'], p['raw_code']))}\n"
            f"Выход {fmt(p['yield_pct'], 1)} %")


def total_cost(p: dict, price: float, st: dict) -> float:
    return price / (p["yield_pct"] / 100) + st["cost_pack"] + st["cost_labor"]


def approve_kb(p: dict, price: float, st: dict):
    """Из карточки запроса цены – сразу кнопки согласования (собственник 12.12.2026):
    цена запроса, цены с рентабельностью 13/17/23/30 %, своя цена (тот же ввод, что «✏️ Другая цена»)."""
    rid = p.get("req_id")
    if not rid:
        return None
    total = total_cost(p, price, st)
    kb = [[InlineKeyboardButton(f"✅ {fmt(p['req_price'], 0)} (запрос)", callback_data=f"preq_ok:{rid}")]]
    row = []
    for m in MARGINS:
        v = round(price_at(total, m))
        row.append(InlineKeyboardButton(f"{m} % · {fmt(v, 0)}", callback_data=f"preq_at:{rid}:{v}"))
        if len(row) == 2:
            kb.append(row); row = []
    if row:
        kb.append(row)
    kb.append([InlineKeyboardButton("✏️ Своя цена", callback_data=f"preq_other:{rid}")])
    return InlineKeyboardMarkup(kb)


def calc_text(p: dict, price: float, st: dict) -> str:
    """Вид ответа задан собственником 12.12.2026: итог жирным сверху, под чертой – полные названия и расчёт."""
    y = p["yield_pct"] / 100
    raw = price / y
    total = raw + st["cost_pack"] + st["cost_labor"]
    name = p["sku_name"] if "·" in p["sku_name"] else f"{p['sku_code']} {p['sku_name']}"
    lines = [f"<b>Себестоимость {fmt(total, 0)} ₽/кг</b>"]
    if p["unit_kg"] != 1:
        lines.append(f"<b>{fmt(total * p['unit_kg'], 0)} ₽/шт</b> ({fmt(p['unit_kg'], 3)} кг)")
    # цены по рентабельности продаж (13.12.2026; было – наценка от себестоимости), итог – до рубля
    lines += [f"{m} % рентабельности = {fmt(price_at(total, m), 0)} ₽/кг" for m in MARGINS]
    if p.get("req_price"):
        lines.append(f"Запрошено {fmt(p['req_price'], 0)} ₽/кг = {(1 - total / p['req_price']) * 100:.1f} % рентабельности".replace(".", ","))
    lines += [
        "________",
        html.escape(name),
        "",
        f"Сырьё ({head(p['raw_name'])}): {html.escape(p['raw_code'])} {html.escape(p['raw_name'])}",
        f"Выход {fmt(p['yield_pct'], 2)} %",
        "",
        f"Сырьё {fmt(price, 2)} ÷ {fmt(y, 4)} = {fmt(raw, 2)} ₽/кг",
        f"Упаковка и работа – {fmt(st['cost_pack'] + st['cost_labor'], 0)} ₽/кг",
        "",
        "Другая цена – ответьте на это сообщение числом.",
    ]
    return "\n".join(lines)


# Конструктор ГП кнопками – как этикетка на резке (вид / обработка / состояние / разделка)
KINDS = [("лосось", "ЛОСОСЬ"), ("семга", "ЛОСОСЬ"), ("форель", "ФОРЕЛЬ"), ("масляная", "МАСЛЯНАЯ"),
         ("кета", "КЕТА"), ("горбуша", "ГОРБУША"), ("кижуч", "КИЖУЧ"), ("нерка", "НЕРКА"), ("тунец", "ТУНЕЦ"),
         ("марлин", "МАРЛИН"), ("палтус", "ПАЛТУС"), ("скумбрия", "СКУМБРИЯ"), ("зубатка", "ЗУБАТКА"),
         ("кальмар", "КАЛЬМАР"), ("камбала", "КАМБАЛА")]
RAZ_ORDER = ["ТРИМ А", "ТРИМ ПР", "ТРИМ Б", "ТРИМ С", "ТРИМ С Б/Ч", "ТРИМ Д", "ТРИМ Д Б/Ч", "ТРИМ Е"]
# ОХЛ / СМ не выбираем (собственник 12.12.2026): одна норма – среднее выходов всех ГП группы из этого сырья
# порядок шагов и кнопок обработки – собственник 12.12.2026: вид → разделка → обработка (пресная, СС, ХК)
STEPS = (("vid", "Вид"), ("raz", "Разделка"), ("obr", "Обработка"))
OBR_ORDER = ["ПРЕСНАЯ", "СС", "ХК", "ГК", "СУХ.ПОС"]


def attrs(name: str) -> dict:
    t = _toks(name)
    vid = next((v for k, v in KINDS if k in t), "ПРОЧЕЕ")
    obr = ("ХК" if "хк" in t else "СС" if ("сс" in t or "соленая" in t) else "ГК" if "гк" in t
           else "СУХ.ПОС" if "сух" in t else "ПРЕСНАЯ")
    sost = "ОХЛ" if "охл" in t else "СМ" if any(w.startswith("замор") or w in ("см", "зам") for w in t) else "—"
    raz = "ДРУГОЕ"
    if "трим" in t and t.index("трим") + 1 < len(t):
        raz = "ТРИМ " + t[t.index("трим") + 1].upper()
    else:
        raz = next((w.upper() for w in ("ломтики", "брюшки", "кусок", "балык", "стейк", "филе") if w in t), raz)
    if "бч" in t:
        raz += " Б/Ч"
    return {"vid": vid, "obr": obr, "sost": sost, "raz": raz}


# Сообщения конструктора, которые можно править на месте. Чужие (закреплённая кнопка, ответы) не трогаем:
# правка закреплённого сообщения превращала его в экран выбора сырья (12.12.2026).
_OWN: set[int] = set()


async def send(msg, text: str, kb, edit: bool) -> None:
    if edit and msg.message_id in _OWN:
        await msg.edit_text(text, parse_mode="HTML", reply_markup=kb)
        return
    new = await msg.reply_text(text, parse_mode="HTML", reply_markup=kb)
    _OWN.add(new.message_id)


def short_name(name: str) -> str:
    """Короткое название ГП для заголовка: «Лосось филе с/с ЗАМ Трим ПР»."""
    t = re.sub(r"Пищевая рыбная продукция холод\. копчения заморож\.|Солёная пищевая рыбная продукция\.", "", name or "", flags=re.I)
    t = re.sub(r"\(с[её]мга\)|\bатл\.|\d[\d.,]*\s*-\s*[\d.,]+\s*(кг|гр)\.?|ЗАМОРОЖ\.?", lambda m: "ЗАМ" if m.group(0).upper().startswith("ЗАМ") else "", t, flags=re.I)
    return re.sub(r"\s*,\s*", " ", re.sub(r"\s{2,}", " ", t)).strip(" ,.")


COUNTRIES = ("Мурманск", "Карелия", "Осетия", "Турция", "Иран", "Чили", "Китай", "Армения", "Черное Море", "Чёрное море",
             "Фареры", "Норвегия", "Казахстан")


def raw_label(name: str, code: str = "") -> str:
    """Кнопка сырья: «40156 СГ ОХЛ 4-5 МРМ · 71,0 %» – чтобы влезало в кнопку телефона."""
    n = name or ""
    tag = head(n)
    st = "ОХЛ" if re.search(r"ОХЛ", n, re.I) else "СМ" if re.search(r"\bСМ\b|с/м", n, re.I) else ""
    size = re.search(r"\d[\d.,]*\s*-\s*\d[\d.,]*|\d[\d.,]*\s*\+", n)
    country = next((c for c in COUNTRIES if c.lower() in n.lower()), "")
    country = {"Мурманск": "МРМ", "Черное Море": "Черн.море", "Чёрное море": "Черн.море"}.get(country, country)
    if tag == "другое":
        label = short_name(n).replace(" филе", "").replace(" - ", " ")[:20].strip()
    else:
        # вид уже выбран – вместо «Лосось атл. (сёмга)» код сырья: одинаковые по описанию партии различимы
        label = " ".join(x for x in (tag, st, re.sub(r"\.0\b", "", size.group(0).replace(" ", "")) if size else "", country) if x)
    return f"{code} {label}".strip()


def raw_btn(name: str, y: float, code: str = "") -> str:
    return f"{raw_label(name, code)} · {fmt(y, 1)} %"


def register(app, owner_id: int) -> None:
    async def cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not _owner(update, owner_id):
            return
        text = update.effective_message.text or ""
        arg = text.split(maxsplit=1)[1].strip() if len(text.split(maxsplit=1)) > 1 else ""
        m = re.fullmatch(r"(упаковка|работа)\s+([\d.,]+)", arg, re.I)
        if m:
            key = "cost_pack" if m.group(1).lower() == "упаковка" else "cost_labor"
            v = float(m.group(2).replace(",", "."))
            await q("INSERT INTO bot_settings (key, value) VALUES (%s, %s) "
                    "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (key, str(v)), write=True)
            await update.effective_message.reply_text(f"Записал: {m.group(1).lower()} {fmt(v, 2)} ₽/кг.")
            return
        if re.fullmatch(r"[\d.,]+", arg) and context.user_data.get("cc"):
            await reply_calc(update, context, float(arg.replace(",", ".")))
            return
        if arg.lower() == "кнопка":
            await update.effective_message.reply_text(
                PIN_TEXT, reply_markup=PIN_KB)
            return
        if not arg:
            st = await settings()
            await update.effective_message.reply_text(
                "Себестоимость ГП: /cost <код или часть названия>, например /cost трим д.\n"
                f"Сейчас: упаковка и добавки {fmt(st['cost_pack'], 2)} ₽/кг, работа {fmt(st['cost_labor'], 2)} ₽/кг.\n"
                "Поменять: /cost упаковка 34 или /cost работа 53,5.")
            return
        await search(update.effective_message, arg)

    async def search(msg, arg: str):
        rows = await q(PAIRS_SQL)
        words = _toks(arg)
        names = {r["sku_code"]: r["sku_name"] for r in rows}
        score = {c: _hits(words, _toks(f"{c} {n}")) for c, n in names.items()}
        best = max(score.values(), default=0)
        if not words or best == 0:
            await msg.reply_text("Не нашёл ГП с выходом в «Выходах». Попробуйте код или другое слово.")
            return
        skus = {c: names[c] for c, v in score.items() if v == best}
        if best < len(words):
            await msg.reply_text("Точно не нашёл, вот самые похожие.")
        if len(skus) == 1:
            await show_raws(msg, next(iter(skus)), rows)
            return
        items = sorted(skus.items(), key=lambda x: x[1])[:MAX_BTNS]
        kb = [[InlineKeyboardButton(f"{c} {short_name(n)}"[:60], callback_data=f"cc:s:{c}")] for c, n in items]
        more = f" (показаны {MAX_BTNS} из {len(skus)}, уточните запрос)" if len(skus) > MAX_BTNS else ""
        await send(msg, "Выберите ГП" + more, InlineKeyboardMarkup(kb), False)

    async def show_raws(msg, sku: str, rows=None, edit: bool = False):
        rows = rows or await q(PAIRS_SQL)
        ps = [r for r in rows if r["sku_code"] == sku]
        if not ps:
            await msg.reply_text("По этой ГП нет выходов.")
            return
        order = {"СГ": 0, "БГ": 1, "другое": 2}
        ps.sort(key=lambda r: (order[head(r["raw_name"])], r["raw_name"]))
        kb = [[InlineKeyboardButton(
            raw_btn(r['raw_name'], r['yield_pct'], r['raw_code']),
            callback_data=f"cc:r:{sku}:{r['raw_code']}")] for r in ps[:MAX_BTNS]]
        kb.append([InlineKeyboardButton("« назад", callback_data="cc:b"), InlineKeyboardButton("заново", callback_data="cc:go")])
        text = f"<b>{html.escape(sku)} {html.escape(short_name(ps[0]['sku_name']))}</b>\nИз какого сырья?"
        await send(msg, text, InlineKeyboardMarkup(kb), edit)

    async def build(msg, context, edit: bool):
        """Шаг конструктора: кнопки следующего признака только из оставшихся ГП; один вариант – пропуск."""
        rows = await q(PAIRS_SQL)
        names = {r["sku_code"]: r["sku_name"] for r in rows}
        at = {c: attrs(n) for c, n in names.items()}
        fr = await freq()
        chosen = context.user_data.setdefault("ccf", [])
        while True:
            left = [c for c in names if all(at[c][k] == v for (k, _), (v, _a) in zip(STEPS, chosen))]
            if len(chosen) == len(STEPS) or len(left) <= 1:
                break
            key, title = STEPS[len(chosen)]
            # слева направо – чаще продаются (сумма отгрузок ГП под кнопкой), при равенстве – по алфавиту
            w: dict[str, int] = {}
            for c in left:
                w[at[c][key]] = w.get(at[c][key], 0) + fr.get(c, 0)
            if key == "raz":
                # разделка – по усложнению (собственник 12.12.2026), остальное после – по частоте
                opts = sorted(w, key=lambda o: (RAZ_ORDER.index(o) if o in RAZ_ORDER else 99, -w[o], o))
            elif key == "obr":
                opts = sorted(w, key=lambda o: (OBR_ORDER.index(o) if o in OBR_ORDER else 99, o))
            else:
                opts = sorted(w, key=lambda o: (-w[o], o))
            if len(opts) == 1:
                chosen.append((opts[0], True))
                continue
            path = " · ".join(v for v, _a in chosen)
            kb, row = [], []
            for i, o in enumerate(opts):
                row.append(InlineKeyboardButton(o, callback_data=f"cc:f:{i}"))
                if len(row) == 3:
                    kb.append(row); row = []
            if row:
                kb.append(row)
            nav = [InlineKeyboardButton("« назад", callback_data="cc:b")] if any(not a for _v, a in chosen) else []
            kb.append(nav + [InlineKeyboardButton("заново", callback_data="cc:go")])
            text = (f"<b>Себестоимость ГП</b>\n{html.escape(path)}\n\n" if path else "<b>Себестоимость ГП</b>\n\n") + f"{title}?"
            context.user_data["ccopts"] = opts
            await send(msg, text, InlineKeyboardMarkup(kb), edit)
            return
        context.user_data["ccopts"] = []
        if not left:
            await msg.reply_text("Таких ГП с выходом нет.")
            return
        left.sort(key=lambda c: (-fr.get(c, 0), names[c]))
        context.user_data["ccg"] = left
        await show_group(msg, left, rows, " · ".join(v for v, _a in chosen), edit)

    def group_pairs(skus: list[str], rows: list[dict], label: str = "") -> list[dict]:
        """Пары группы по сырью: выход – среднее по ГП группы (ОХЛ и СМ вместе)."""
        by: dict[str, list[dict]] = {}
        for r in rows:
            if r["sku_code"] in skus:
                by.setdefault(r["raw_code"], []).append(r)
        out = []
        for raw, ps in by.items():
            units = {p["unit_kg"] for p in ps}
            y = sum(p["yield_pct"] for p in ps) / len(ps)
            src = ps[0]["src"] if len(ps) == 1 else "среднее: " + ", ".join(
                f"{p['sku_code']} {fmt(p['yield_pct'], 1)}" for p in ps)
            out.append({"sku_code": ", ".join(p["sku_code"] for p in ps), "sku_name": ps[0]["sku_name"]
                        if len(ps) == 1 else (label or ps[0]["sku_name"]) + " (ОХЛ и СМ, среднее)",
                        "raw_code": raw, "raw_name": ps[0]["raw_name"], "yield_pct": y, "src": src,
                        "unit_kg": units.pop() if len(units) == 1 else 1.0})
        order = {"СГ": 0, "БГ": 1, "другое": 2}
        out.sort(key=lambda r: (order[head(r["raw_name"])], r["raw_name"]))
        return out

    async def show_group(msg, skus, rows, path, edit):
        ps = group_pairs(skus, rows)
        kb = [[InlineKeyboardButton(
            raw_btn(r['raw_name'], r['yield_pct'], r['raw_code']),
            callback_data=f"cc:g:{r['raw_code']}")] for r in ps[:MAX_BTNS]]
        kb.append([InlineKeyboardButton("« назад", callback_data="cc:b"), InlineKeyboardButton("заново", callback_data="cc:go")])
        names = {r["sku_code"]: r["sku_name"] for r in rows}
        lst = "\n".join(f"{c} {html.escape(short_name(names[c]))}" for c in skus[:10])
        text = f"<b>{html.escape(path)}</b>\n{lst}\n\nИз какого сырья?"
        await send(msg, text, InlineKeyboardMarkup(kb), edit)

    async def on_btn(update: Update, context: ContextTypes.DEFAULT_TYPE):
        cq = update.callback_query
        if not _owner(update, owner_id):
            await cq.answer()
            return
        await cq.answer()
        if cq.data == "cc:go":
            context.user_data["ccf"] = []
            context.user_data.pop("ccreq", None)
            # закреплённая кнопка не трогается – конструктор новым сообщением; «заново» внутри – на месте
            await build(cq.message, context, edit=True)   # send() правит только свои сообщения
            return
        if cq.data == "cc:b":
            ch = context.user_data.get("ccf", [])
            while ch and ch[-1][1]:
                ch.pop()
            if ch:
                ch.pop()
            while ch and ch[-1][1]:
                ch.pop()
            await build(cq.message, context, edit=True)
            return
        if cq.data.startswith("cc:f:"):
            opts = context.user_data.get("ccopts") or []
            i = int(cq.data[5:])
            if i >= len(opts):
                context.user_data["ccf"] = []
            else:
                context.user_data.setdefault("ccf", []).append((opts[i], False))
            await build(cq.message, context, edit=True)
            return
        if cq.data.startswith("cc:p:"):
            # из карточки согласования цены: ГП и запрошенная цена – из запроса
            rid = int(cq.data[5:])
            rq = await q("SELECT sku_code, sku_name, price_requested, calc FROM price_requests WHERE id = %s", (rid,))
            if not rq:
                await cq.message.reply_text("Запрос цены не найден.")
                return
            sku = rq[0]["sku_code"]
            req = {"sku": sku, "price": float(rq[0]["price_requested"] or 0), "id": rid}
            context.user_data["ccreq"] = req
            rows = await q(PAIRS_SQL)
            if any(r["sku_code"] == sku for r in rows):
                await show_raws(cq.message, sku, rows)
                return
            # Пары во «Выходах» нет – берём сырьё и выход из расчёта самой карточки запроса
            calc = rq[0]["calc"] or {}
            if isinstance(calc, str):
                import json
                calc = json.loads(calc)
            if not calc.get("yield_pct") or calc.get("route") == "перепродажа":
                await cq.message.reply_text(f"{sku}: ни выхода во «Выходах», ни выхода в расчёте запроса – калькулятор не считает.")
                return
            rc = await q("SELECT code, COALESCE(NULLIF(unit_kg, 0), 1)::float u FROM production.ms_catalog WHERE name = %s "
                         "UNION ALL SELECT '', 1 LIMIT 1", (calc.get("input_name") or "",))
            unit = await q("SELECT COALESCE(NULLIF(unit_kg, 0), 1)::float u FROM production.ms_catalog WHERE code = %s", (sku,))
            p = {"sku_code": sku, "sku_name": rq[0]["sku_name"] or sku, "raw_code": rc[0]["code"] if rc else "",
                 "raw_name": calc.get("input_name") or "сырьё запроса", "yield_pct": float(calc["yield_pct"]),
                 "src": "расчёт запроса цены", "unit_kg": unit[0]["u"] if unit else 1.0,
                 "req_price": req["price"], "req_id": rid}
            context.user_data["cc"] = p
            await cq.message.reply_text(
                f"{pair_text(p)}\n(выход из расчёта запроса – во «Выходах» пары нет)\n\n<b>{ASK}</b> Ответьте числом.",
                parse_mode="HTML", reply_markup=ForceReply(selective=True))
            return
        if cq.data.startswith("cc:g:"):
            skus = context.user_data.get("ccg") or []
            label = " · ".join(v for v, _a in context.user_data.get("ccf", []))
            ps = [p for p in group_pairs(skus, await q(PAIRS_SQL), label) if p["raw_code"] == cq.data[5:]]
            if not ps:
                await cq.message.reply_text("Выберите заново.")
                return
            context.user_data["cc"] = ps[0]
            p = ps[0]
            await cq.message.reply_text(
                f"{pair_text(p)}\n\n<b>{ASK}</b> Ответьте числом.",
                parse_mode="HTML", reply_markup=ForceReply(selective=True))
            return
        parts = cq.data.split(":", 3)
        if parts[1] == "s":
            await show_raws(cq.message, parts[2], edit=True)
            return
        sku, raw = parts[2], parts[3]
        rows = [r for r in await q(PAIRS_SQL) if r["sku_code"] == sku and r["raw_code"] == raw]
        if not rows:
            await cq.message.reply_text("Пара пропала из «Выходов», выберите заново.")
            return
        p = dict(rows[0])
        req = context.user_data.get("ccreq") or {}
        if req.get("sku") == sku and req.get("price"):
            p["req_price"] = req["price"]
            p["req_id"] = req.get("id")
        context.user_data["cc"] = p
        await cq.message.reply_text(
            f"{pair_text(p)}\n\n<b>{ASK}</b> Ответьте числом.",
            parse_mode="HTML", reply_markup=ForceReply(selective=True))

    async def reply_calc(update: Update, context: ContextTypes.DEFAULT_TYPE, price: float):
        p = context.user_data.get("cc")
        if not p:
            await update.effective_message.reply_text("Сначала выберите ГП: /cost <название>.")
            return
        if price <= 0:
            await update.effective_message.reply_text("Цена – больше нуля.")
            return
        st = await settings()
        await update.effective_message.reply_text(calc_text(p, price, st), parse_mode="HTML",
                                                  reply_markup=approve_kb(p, price, st) or ForceReply(selective=True))

    async def on_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
        msg = update.effective_message
        rt = msg.reply_to_message
        if not (_owner(update, owner_id) and rt and rt.from_user and rt.from_user.is_bot and rt.text):
            return
        if ASK_SKU in rt.text:
            await search(msg, (msg.text or "").strip())
            raise ApplicationHandlerStop
        if not ((ASK in rt.text or "Себестоимость" in rt.text) and context.user_data.get("cc")):
            return
        t = (msg.text or "").strip().replace(" ", "").replace("₽", "")
        if not re.fullmatch(r"[\d.,]+", t):
            return
        await reply_calc(update, context, float(t.replace(",", ".")))
        raise ApplicationHandlerStop

    # Кириллица – через Regex: CommandHandler её не видит
    app.add_handler(CommandHandler("cost", cmd))
    app.add_handler(MessageHandler(filters.Regex(r"^/себес(\s|$|@)"), cmd))
    app.add_handler(CallbackQueryHandler(on_btn, pattern=r"^cc:(go$|b$|f:\d+$|s:|r:|g:|p:\d+$)"))
    # раньше остальных текстовых обработчиков, но только ответ собственника числом на вопрос о цене
    app.add_handler(MessageHandler(filters.REPLY & filters.TEXT & ~filters.COMMAND, on_reply), group=-2)
