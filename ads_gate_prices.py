"""
Посредник для агента Руслана: предложение с ценой идёт обычным «ЗАПРОСОМ ЦЕНЫ».

Решение собственника 14.12.2026: цена приходит стандартным согласованием, а не
отдельной карточкой. Поэтому здесь только строка в общей таблице price_requests –
такая же, как из дашборда менеджера. Себестоимость, светофор и кнопки делает
дашборд (quiz-game, _price_request_sweep), решение и пуш Руслану – price_requests.py.

В сообщение клиенту цена попадёт, только если она согласована по этому клиенту
и ещё действует (check_text, зовёт ads_gate_offers).
"""

import re
from datetime import date, datetime

import aiohttp

import ads_gate_chats as gc
import direct_report as dr
import moysklad as ms
from ads_gate import GateError
from sales_dialog import MSK

TAG = "белов"
MAX_ITEMS = 8            # как в дашборде
MAX_ITEMS_PER_DAY = 40
INN_FIELDS = (2239731, 2246705)   # в amoCRM ИНН лежит в двух полях

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads_gate_prices (
    request_id  BIGINT PRIMARY KEY,
    contact_id  BIGINT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


def ensure_schema(db):
    db._execute(SCHEMA)


def _today() -> date:
    return datetime.now(MSK).date()


# ─── Клиент и товар ───────────────────────────────────────────────────────────

async def _ms_get(path: str, params: dict) -> dict:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as s:
        async with s.get(ms.MS_BASE + path, headers=ms.get_headers(), params=params) as r:
            if r.status != 200:
                raise GateError(502, "МойСклад не ответил, повторите позже")
            return await r.json()


async def _company(contact_id: int) -> tuple[str, str]:
    """Название и ИНН компании контакта в amoCRM."""
    async with aiohttp.ClientSession() as s:
        c = await dr.amo_get(s, f"/contacts/{contact_id}", {})
        found = []
        for x in (c.get("_embedded") or {}).get("companies") or []:
            co = await dr.amo_get(s, f"/companies/{x['id']}", {})
            inn = next((i for f in INN_FIELDS for v in gc._field(co, f)
                        if len(i := re.sub(r"\D", "", v.split(".")[0])) in (10, 12)), "")
            found.append((co.get("name") or "", inn))
    if len({i for _, i in found if i}) > 1:
        raise GateError(409, "у контакта несколько компаний, запросите цену в дашборде")
    return next((f for f in found if f[1]), found[0] if found else ("", ""))


async def _client(contact_id: int, name: str) -> dict:
    company, inn = await _company(contact_id)
    out = {"ms_id": None, "name": company or name or f"контакт amoCRM {contact_id}", "inn": inn or None}
    if not inn:
        return out          # дашборд сам отметит: ИНН не указан, есть похожие
    rows = (await _ms_get("/entity/counterparty", {"filter": f"inn={inn};archived=false", "limit": 20}))["rows"]
    mine = [r for r in rows if TAG in [t.lower() for t in r.get("tags") or []]]
    managers = {t.lower() for r in rows for t in r.get("tags") or []} & set(ms.PDZ_MANAGER_TG_IDS)
    if managers and not mine:
        raise GateError(409, "в МойСкладе клиент закреплён за другим менеджером")
    if mine or rows:
        row = (mine or rows)[0]
        out.update(ms_id=row["id"], name=row["name"])
    return out


def _tokens(text: str) -> list[str]:
    """«с/с» = «сс», «х/к» = «хк», ё = е – как в поиске дашборда."""
    t = re.sub(r"(?<=[а-яa-z])/(?=[а-яa-z])", "", (text or "").lower().replace("ё", "е"))
    return re.findall(r"[0-9а-яa-z]+", t)


async def products(db, q: str) -> dict:
    words = _tokens(q)
    if not words or len(q.strip()) < 2:
        raise GateError(400, "q: название или код товара")
    hits = []
    for r in db._fetchall("SELECT code, name FROM production.ms_catalog WHERE kind='product' "
                          "AND NOT COALESCE(archived, false) AND code <> ''"):
        hay = _tokens(f"{r['code']} {r['name']}")
        if all(any(h.startswith(w) for h in hay) for w in words):
            hits.append(r)
    hits = sorted(hits, key=lambda r: r["name"])[:20]
    if not hits:
        return {"items": []}
    price = {}
    for p in (await _ms_get("/entity/product", {
            "filter": "".join(f"code={r['code']};" for r in hits), "limit": 100}))["rows"]:
        price[p.get("code")] = {(x.get("priceType") or {}).get("name"): round(x["value"] / 100)
                                for x in p.get("salePrices") or [] if x.get("value")}
    return {"items": [{"code": r["code"], "name": r["name"],
                       "price_horeca": price.get(r["code"], {}).get("Цена продажи"),
                       "price_opt": price.get(r["code"], {}).get("Цена опт")} for r in hits]}


# ─── Запрос цены ──────────────────────────────────────────────────────────────

def _num(v, top: float) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and 0 < v <= top


def _items(db, raw) -> list[tuple]:
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_ITEMS:
        raise GateError(400, f"items: от 1 до {MAX_ITEMS} позиций")
    out, seen = [], set()
    for it in raw:
        if not isinstance(it, dict) or not isinstance(it.get("code"), str) \
                or not _num(it.get("price"), 100_000) or not _num(it.get("kg"), 50_000):
            raise GateError(400, "позиция: code (строка), kg и price (₽ за кг) – числа больше нуля")
        code = it["code"].strip()
        if code in seen:
            raise GateError(400, f"позиция {code} повторяется")
        seen.add(code)
        row = db._fetchone("SELECT name FROM production.ms_catalog WHERE code=%s AND kind='product' "
                           "AND NOT COALESCE(archived, false)", (code,))
        if not row:
            raise GateError(404, f"нет товара с кодом {code}, ищите в /ads-gate/products")
        out.append((code, row["name"], it["kg"], it["price"]))
    return out


async def create(db, body) -> dict:
    if not isinstance(body, dict):
        raise GateError(400, "нужны contact, items, why")
    cid, why = body.get("contact"), body.get("why")
    if isinstance(cid, bool) or not isinstance(cid, int):
        raise GateError(400, "contact: номер чата из /ads-gate/chats")
    if not isinstance(why, str) or not 5 <= len(why.strip()) <= 300:
        raise GateError(400, "why: от 5 до 300 знаков, почему такая цена")
    c = (await gc._contacts()).get(cid)
    if not c:
        raise GateError(404, "нет такого клиента")
    items = _items(db, body.get("items"))
    n = db._fetchone("SELECT count(*) AS day, count(*) FILTER (WHERE a.contact_id=%s AND p.status IN "
                     "('calculating','pending','awaiting_price')) AS same FROM ads_gate_prices a "
                     "JOIN price_requests p ON p.id=a.request_id WHERE a.created_at > now() - interval '1 day'",
                     (cid,))
    if n["same"]:
        raise GateError(409, "по этому клиенту запрос цены уже ждёт решения")
    if n["day"] + len(items) > MAX_ITEMS_PER_DAY:
        raise GateError(429, f"не больше {MAX_ITEMS_PER_DAY} позиций в сутки")
    cl = await _client(cid, c["name"])
    ids = [r["id"] for r in db._fetchall(
        "SELECT nextval(pg_get_serial_sequence('price_requests','id')) AS id FROM generate_series(1,%s)",
        (len(items),))]
    batch = ids[0] if len(ids) > 1 else None
    args = [v for i, (code, name, kg, price) in zip(ids, items) for v in (
        i, TAG, cl["ms_id"], cl["name"], cl["inn"], code, name, kg, price,
        f"Агент Руслана: {why.strip()}", batch)]
    db._execute("WITH ins AS (INSERT INTO price_requests (id, manager_tag, client_ms_id, client_name, client_inn, "
                "sku_code, sku_name, qty_kg, price_requested, comment, batch_id) VALUES "
                + ",".join(["(" + ",".join(["%s"] * 11) + ")"] * len(ids))
                + " RETURNING id) INSERT INTO ads_gate_prices (request_id, contact_id) SELECT id, %s FROM ins",
                (*args, cid))
    return {"ids": ids, "status": "pending"}


def prices(db) -> dict:
    today = _today()
    return {"prices": [{
        "id": r["id"], "contact": r["contact_id"], "code": r["sku_code"], "name": r["sku_name"],
        "kg": float(r["qty_kg"] or 0), "asked": float(r["price_requested"]),
        "status": "pending" if r["status"] in ("calculating", "awaiting_price") else
                  "expired" if r["status"] == "approved" and r["valid_until"] < today else r["status"],
        "approved": float(r["approved_price"]) if r["approved_price"] is not None else None,
        "valid_until": str(r["valid_until"]) if r["valid_until"] else None} for r in db._fetchall(
            "SELECT p.*, a.contact_id FROM ads_gate_prices a JOIN price_requests p ON p.id=a.request_id "
            "ORDER BY p.id DESC LIMIT 100")]}


# ─── Цена в тексте сообщения ──────────────────────────────────────────────────

_NUM = re.compile(r"(?<![\d.,])(\d{1,3}(?:[   ]\d{3})+|\d+)(?:[.,](\d{1,2}))?(?!\d)")
_RUB = re.compile(r"\s*(?:₽|р(?![а-яё])|руб)", re.IGNORECASE)
_THOUSAND = re.compile(r"\s*(?:тыс|к(?![а-яё]))", re.IGNORECASE)
_UNIT = re.compile(r"\s*(?:[-–]\s*\d+\s*)?(?:кг|г(?![а-яё])|гр|шт|т(?![а-яё])|тонн|мм|см|%|°|град|кор|год|час|мин)",
                   re.IGNORECASE)


def prices_in(text: str) -> list[float]:
    """Числа, похожие на цену: с рублями или от 100 без единицы веса. Лишнее срабатывание не страшно."""
    out = []
    for m in _NUM.finditer(text):
        val = float(re.sub(r"\D", "", m.group(1)) + "." + (m.group(2) or "0"))
        rest = text[m.end():]
        if _THOUSAND.match(rest):
            out.append(val * 1000)
        elif _RUB.match(rest) or (val >= 100 and not _UNIT.match(rest)):
            out.append(val)
    return out


def check_text(db, contact_id: int, text: str) -> date | None:
    """Цена в тексте должна быть согласована по этому клиенту. Возвращает, до какого дня она действует."""
    if re.search(r"скидк\w*[^.!?\n]{0,20}\d|\d\s*%[^.!?\n]{0,20}скидк", text, re.IGNORECASE):
        raise GateError(400, "вместо скидки пишите цену, согласованную через /ads-gate/price")
    found = prices_in(text)
    if not found:
        return None
    ok = {float(r["approved_price"]): r["valid_until"] for r in db._fetchall(
        "SELECT p.approved_price, p.valid_until FROM ads_gate_prices a JOIN price_requests p ON p.id=a.request_id "
        "WHERE a.contact_id=%s AND p.status='approved' AND p.valid_until >= %s ORDER BY p.valid_until",
        (contact_id, _today()))}
    wrong = [v for v in found if v not in ok]
    if wrong:
        raise GateError(409, f"цена {wrong[0]:g} не согласована по этому клиенту или срок вышел: "
                             "сначала POST /ads-gate/price")
    return min(ok[v] for v in found)


# ─── Подключение ──────────────────────────────────────────────────────────────

HELP = {
    "GET /ads-gate/products?q=": "найти товар: код, название, цены прайса",
    "POST /ads-gate/price": "запросить цену у собственника: contact (номер чата), why, items [{code, kg, price}]",
    "GET /ads-gate/prices": "решения по ценам: pending, approved (цена в approved, действует до valid_until), expired",
}


def routes(db) -> list:
    async def r_price(request):
        try:
            body = await request.json()
        except Exception:
            raise GateError(400, "тело – JSON")
        return await create(db, body)

    async def r_prices(request):
        return prices(db)

    async def r_products(request):
        return await products(db, request.query.get("q", ""))

    return [("POST", "/ads-gate/price", "price", r_price), ("GET", "/ads-gate/prices", "prices", r_prices),
            ("GET", "/ads-gate/products", "products", r_products)]
