"""
Посредник для агента Руслана, Фаза 3а: сделки и переписки его клиентов, чтение.

«Его клиент» = контакт или сделка, где в amoCRM ответственный – Белов. Чужое
отвечает так же, как несуществующее. Наружу вместо номера чата идёт номер
контакта amoCRM: у WhatsApp номер чата – это телефон клиента.

Тексты обезличиваются (152-ФЗ, агент работает на сторонней модели). Маска по
словарям и шаблонам не ловит всё: редкое имя или фамилия отдельно от имени могут
пройти. Поэтому отдаём по одному чату и не больше дневного лимита.
Групповые чаты не отдаём: там пишут посторонние люди.
"""

import re
import time
from datetime import datetime, timedelta, timezone

import aiohttp

import direct_report as dr
from ads_gate import GateError, _cached
from chat_anonymizer import anonymize
from sales_dialog import MSK

BELOV_AMO_ID = 12788698
LIMIT_CHATS_PER_DAY = 40
MAX_MESSAGES = 80
PHONE, MAX_ID, TG_ID = 2161179, 2244321, 2224427

# Основы имён: окончание добирает падеж («Наталье», «Сергею»).
_NAMES = """Александр Алексе Алексей Алёна Алена Алёне Алин Алис Алл Альбин Анастаси Анатоли Андре Андрей
Анжел Анн Антон Арам Арин Армен Артём Артем Артур Ашот Богдан Борис Вадим Валентин Валери Варвар Василис Васили
Вероник Виктори Виктор Виталин Витали Владимир Владислав Влад Вячеслав Гаянэ Галин Генади Геннади Георги
Глеб Григори Давид Даниил Данил Дарь Даш Денис Диан Дим Дин Дмитри Евгени Егор Екатерин Елен Елизавет
Жанн Закир Захар Зарин Зинаид Зо Иван Игор Ильдар Иль Ильяс Инг Инесс Инн Ирин Камил Карин Карен Кат Кирилл Кир
Константин Ксени Кристин Лан Ларис Лен Леонид Лейл Лид Лиди Лили Людмил Магомед Максим Макс Марат Маргарит
Мари Марин Мурад Маш Микаэл Михаил Миш Мустаф Надежд Над Натали Наталь Наташ Никит Никола Нин Оксан Олег Ол
Ольг Павел Павл Паш Пётр Петр Полин Рамил Ренат Роман Русла Руслан Рустам Саш Светлан Свет Семён Семен Серге
Сергей Серёж Слав Соф Софи Софь Станислав Степан Тамар Тан Татьян Тимур Фарид Фёдор Федор Эдуард Эльвир
Эмил Юли Юл Юри Юр Яков Ян Ярослав""".split()
_END = "(?:а|я|о|е|у|ю|ы|и|ой|ей|ём|ем|ом|ою|ею|ия|ии|ию|ией|ий|иям?|ья|ье|ьи|ью|ьей|й|ь)?"
# Короткие основы, которые совпали бы с обычными словами, берём только с окончанием имени.
_SHORT = {
    "Зо": "я|е|ю|и", "Инг": "а|е|у|и", "Инн": "а|е|у|ы", "Кат": "я|е|ю|и", "Кир": "а|е|у|ы", "Лан": "а|е|у|ы",
    "Лен": "а|е|у|ы", "Над": "я|е|ю|и", "Нин": "а|е|у|ы", "Ол": "я|е|ю|и", "Свет": "а|е|у|ы", "Соф": "а|е|у|ы",
    "Тан": "я|е|ю|и", "Юл": "я|е|ю|и", "Юр": "а|е|у|ы", "Ян": "а|е|у|ы", "Дим": "а|е|у|ы", "Дин": "а|е|у|ы",
    "Даш": "а|е|у|и", "Маш": "а|е|у|и", "Миш": "а|е|у|и", "Паш": "а|е|у|и", "Саш": "а|е|у|и", "Слав": "а|е|у|ы",
    "Русла": "н", "Мари": "я|и|ю|ей", "Иль": "я|и|е|ю", "Анн": "а|е|у|ы|ой", "Алл": "а|е|у|ы|ой"}
_FIRST = "(?:" + "|".join(
    [f"{s}(?:{_SHORT[s]})" for s in _NAMES if s in _SHORT]
    + [re.escape(s) + _END for s in sorted(set(_NAMES) - set(_SHORT), key=len, reverse=True)]) + ")"
_CAP = r"[А-ЯЁ][а-яё]+"
# Имя; рядом с ним любое слово с заглавной – отчество или фамилия.
_SURNAME = r"[А-ЯЁ][а-яё]+(?:ов|ев|ёв|ин|ын|ий|ая|ко|ук|юк|ян|дзе|швили|ец)(?:а|у|ым|ой|ого|ому)?"
_RE_PERSON = re.compile(rf"(?<!\w)(?:{_SURNAME}\s+)?{_FIRST}(?:\s+{_CAP}){{0,2}}(?!\w)")
_RE_PERSON_LOW = re.compile(rf"(?<!\w){_FIRST}(?!\w)", re.IGNORECASE)
_RE_INITIALS = re.compile(rf"(?<!\w)(?:{_CAP}\s+[А-ЯЁ]\.\s*[А-ЯЁ]?\.?|[А-ЯЁ]\.\s*[А-ЯЁ]\.\s*{_CAP})")
_RE_PATRONYMIC = re.compile(r"(?<!\w)\w{3,}(?:ович|евич|овна|евна|ична)(?:[аеуы]|ем|ой|ом)?(?!\w)", re.IGNORECASE)
_RE_ORG = re.compile(r"(?<!\w)(?:ООО|ОАО|ЗАО|ПАО|АО|ИП|ТД|ТК|КФХ)\s+(?:[«\"“][^»\"”\n]{2,60}[»\"”]|[\w.-]+(?:\s+[А-ЯЁ][\w.]*){0,2})")
_RE_QUOTED = re.compile(r"[«“][^»”\n]{2,60}[»”]")
_RE_ADDR = re.compile(r"(?<!\w)(?:ул|улица|пр-т|проспект|просп|пер|переулок|шоссе|ш|наб|набережная|бульвар|б-р|проезд|пр-д|площадь)"
                      r"\.?\s+[А-ЯЁ0-9][^\n,;]{2,40}(?:,?\s*(?:д|дом|стр|корп|к)\.?\s*\d+\w*)*", re.IGNORECASE)
_RE_HANDLE = re.compile(r"(?<!\w)@\w{3,}")
_RE_DOMAIN = re.compile(r"(?<!\w)[\w-]+(?:\.[\w-]+)*\.(?:ru|рф|com|net|org|group|me|su)(?:/\S*)?", re.IGNORECASE)
_RE_DIGITS = re.compile(r"\d(?:[\s().+-]?\d){4,}")


def mask(text: str, names: list[str], company: str | None) -> str:
    """Сначала точные имена из базы, затем общие шаблоны."""
    out = text or ""
    for rx, to in ((_RE_HANDLE, "[КОНТАКТ]"), (_RE_ADDR, "[АДРЕС]"), (_RE_ORG, "[КОМПАНИЯ]"),
                   (_RE_QUOTED, "[НАЗВАНИЕ]")):
        out = rx.sub(to, out)
    out = anonymize(out, contact_name=names[0] if names else None, company_name=company,
                    extra_names=names[1:])
    for rx, to in ((_RE_DOMAIN, "[URL]"), (_RE_INITIALS, "[ИМЯ]"), (_RE_PERSON, "[ИМЯ]"),
                   (_RE_PERSON_LOW, "[ИМЯ]"), (_RE_PATRONYMIC, "[ИМЯ]"), (_RE_DIGITS, "[НОМЕР]")):
        out = rx.sub(to, out)
    return re.sub(r"(\[ИМЯ\])(?:\s+\[ИМЯ\])+", r"\1", out)


# ─── Чьи клиенты ──────────────────────────────────────────────────────────────

async def _amo_all(path: str, params: dict) -> list[dict]:
    """Все записи, где ответственный Белов. Фильтр amoCRM проверяем ещё раз сами."""
    out, page, key = [], 1, path.strip("/")
    async with aiohttp.ClientSession() as s:
        while True:
            d = await dr.amo_get(s, path, {"filter[responsible_user_id]": BELOV_AMO_ID,
                                           "limit": 250, "page": page, **params})
            rows = (d.get("_embedded") or {}).get(key) or []
            out += [r for r in rows if r.get("responsible_user_id") == BELOV_AMO_ID]
            if len(rows) < 250:
                return out
            page += 1


def _field(entity: dict, fid: int) -> list[str]:
    return [str(v["value"]) for f in entity.get("custom_fields_values") or []
            if f.get("field_id") == fid for v in f.get("values") or [] if v.get("value")]


def chat_keys(contact: dict) -> list[str]:
    keys = set(_field(contact, MAX_ID) + _field(contact, TG_ID))
    for p in _field(contact, PHONE):
        d = re.sub(r"\D", "", p)
        if len(d) == 10:
            d = "7" + d
        if len(d) == 11 and d[0] in "78":
            keys.add("7" + d[1:])
    return sorted(keys)


async def _contacts() -> dict[int, dict]:
    return await _cached("belov_contacts", _load_contacts)


async def _load_contacts():
    return {c["id"]: {"name": c.get("name") or "", "keys": chat_keys(c)}
            for c in await _amo_all("/contacts", {})}


_PRIVATE = "chat_type IN ('telegram', 'max', 'whatsapp')"


def _ago(ts) -> int:
    """sent_at в базе – UTC без зоны."""
    return max(0, (datetime.now(timezone.utc).replace(tzinfo=None) - ts).days)


# ─── Ответы ───────────────────────────────────────────────────────────────────

async def deals(state: str, idle_days: int) -> dict:
    flt = {} if state == "open" else {"filter[updated_at][from]": int(time.time()) - 365 * 86400}
    rows = await _amo_all("/leads", {**flt, "with": "contacts"})
    async with aiohttp.ClientSession() as s:
        pipes = await dr.amo_get(s, "/leads/pipelines", {})
    stages = {(p["id"], x["id"]): x["name"] for p in pipes.get("_embedded", {}).get("pipelines", [])
              for x in p["_embedded"]["statuses"]}
    own, out = await _contacts(), []
    for l in rows:
        sid, idle = l["status_id"], int((time.time() - l["updated_at"]) / 86400)
        st = "won" if sid == dr.STATUS_WON else "lost" if sid == dr.STATUS_LOST else "open"
        if st != state or idle < idle_days:
            continue
        out.append({"id": l["id"], "stage": stages.get((l["pipeline_id"], sid), "?"),
                    "created_days_ago": int((time.time() - l["created_at"]) / 86400),
                    "idle_days": idle,
                    "objections": [v["value"] for f in l.get("custom_fields_values") or []
                                   if f.get("field_id") == 2246177 for v in f["values"] if v.get("enum_id")],
                    "chats": [c["id"] for c in l.get("_embedded", {}).get("contacts") or []
                              if own.get(c["id"], {}).get("keys")]})
    out.sort(key=lambda x: x["idle_days"])
    return {"state": state, "total": len(out), "deals": out[:300]}


UNANSWERED_TEXT_DAYS = 3       # текст последнего сообщения – только по свежим неотвеченным
_IMG, _VOICE = {"jpg", "jpeg", "png", "webp", "gif", "jfif", "heic"}, {"mpga", "mp3", "ogg", "oga", "m4a", "opus"}


def _kind(r) -> str:
    uri = r.get("content_uri")
    if not uri:
        return "text" if r.get("text") else "system"
    ext = (re.search(r"\.([a-z0-9]{2,5})(?:\?|$)", uri.lower()) or [None, ""])[1]
    return "photo" if ext in _IMG else "voice" if ext in _VOICE else "video" if ext == "mp4" else "document"


def _iso(ts) -> str:
    """sent_at в базе – UTC без зоны; наружу – московское время с зоной."""
    return ts.replace(tzinfo=timezone.utc).astimezone(MSK).isoformat(timespec="seconds")


def _bot_ids(db, ids: list[int]) -> set[int]:
    """Исходящие, которые отправил агент «Эф» или очередь предложений, а не менеджер руками."""
    if not ids:
        return set()
    return {r["id"] for r in db._fetchall(
        "SELECT m.id FROM wazzup_messages m WHERE m.id = ANY(%s) AND m.is_outbound AND ("
        "EXISTS (SELECT 1 FROM sales_dialog_messages d WHERE d.chat_id = m.chat_id AND d.sent_at IS NOT NULL "
        "AND d.final_text = m.text) OR EXISTS (SELECT 1 FROM ads_gate_offers o WHERE o.chat_id = m.chat_id "
        "AND o.sent_at IS NOT NULL AND o.text = m.text))", (ids,))}


def _sender(r, bot: set[int]) -> str:
    return "client" if not r["is_outbound"] else "bot" if r["id"] in bot else "manager"


def _names(db, c: dict, rows: list[dict]) -> tuple[list[str], str | None]:
    comp = db._fetchall("SELECT DISTINCT company_name, wazzup_name FROM wazzup_contact_map "
                        "WHERE chat_id = ANY(%s)", (c["keys"],))
    names = list(dict.fromkeys(n for n in [c["name"], *(r.get("contact_name") for r in rows),
                                           *(x["wazzup_name"] for x in comp)] if n))
    companies = [x["company_name"] for x in comp if x["company_name"]]
    return names + companies[1:], companies[0] if companies else None


async def _load_contact_deals():
    rows = await _amo_all("/leads", {"with": "contacts"})
    async with aiohttp.ClientSession() as s:
        pipes = await dr.amo_get(s, "/leads/pipelines", {})
    stages = {(p["id"], x["id"]): x["name"] for p in pipes.get("_embedded", {}).get("pipelines", [])
              for x in p["_embedded"]["statuses"]}
    out: dict[int, list] = {}
    for l in sorted(rows, key=lambda l: -l["updated_at"]):
        sid = l["status_id"]
        d = {"id": l["id"], "stage": stages.get((l["pipeline_id"], sid), "?"),
             "state": "won" if sid == dr.STATUS_WON else "lost" if sid == dr.STATUS_LOST else "open",
             "responsible_id": l["responsible_user_id"]}
        for c in l.get("_embedded", {}).get("contacts") or []:
            out.setdefault(c["id"], []).append(d)
    return out


def can_open(db, contact_id: int) -> bool:
    """Суточный лимит текстов: один контакт за сутки считается один раз, на всех ключах."""
    seen = {r["params"] for r in db._fetchall(
        "SELECT DISTINCT params FROM ads_gate_log WHERE action='chat_open' AND at > now() - interval '1 day'")}
    if str(contact_id) in seen:
        return True
    if len(seen) >= LIMIT_CHATS_PER_DAY:
        return False
    db._execute("INSERT INTO ads_gate_log (key_id, action, params) VALUES (0,'chat_open',%s)", (str(contact_id),))
    return True


async def chats(db, idle_days: int) -> dict:
    """Список чатов. Текст последнего сообщения – только если клиент написал последним
    за последние 3 дня и ему не ответили; идёт в суточный лимит чатов."""
    own = await _contacts()
    by_key = {k: cid for cid, c in own.items() for k in c["keys"]}
    rows = db._fetchall(
        f"SELECT DISTINCT ON (chat_id) id, chat_id, chat_type, text, is_outbound, sent_at, content_uri, contact_name, "
        f"count(*) FILTER (WHERE NOT is_outbound) OVER w AS n_in, count(*) FILTER (WHERE is_outbound) OVER w AS n_out, "
        f"max(sent_at) FILTER (WHERE NOT is_outbound) OVER w AS last_in, "
        f"max(sent_at) FILTER (WHERE is_outbound) OVER w AS last_out "
        f"FROM wazzup_messages WHERE {_PRIVATE} AND chat_id = ANY(%s) "
        f"WINDOW w AS (PARTITION BY chat_id) ORDER BY chat_id, sent_at DESC, id DESC", (list(by_key),))
    per: dict[int, dict] = {}
    for r in rows:
        cid = by_key[r["chat_id"]]
        p = per.setdefault(cid, {"last": r, "n_in": 0, "n_out": 0, "in": None, "out": None})
        if (r["sent_at"], r["id"]) > (p["last"]["sent_at"], p["last"]["id"]):
            p["last"] = r
        p["n_in"] += r["n_in"]
        p["n_out"] += r["n_out"]
        p["in"] = max(filter(None, [p["in"], r["last_in"]]), default=None)
        p["out"] = max(filter(None, [p["out"], r["last_out"]]), default=None)
    per = {cid: p for cid, p in per.items() if _ago(p["last"]["sent_at"]) >= idle_days}
    bot = _bot_ids(db, [p["last"]["id"] for p in per.values()])
    deals_of = await _cached("belov_contact_deals", _load_contact_deals)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    out = []
    for cid, p in sorted(per.items(), key=lambda x: x[1]["last"]["sent_at"], reverse=True):
        last = p["last"]
        ds = deals_of.get(cid, [])
        opened = [d for d in ds if d["state"] == "open"]
        one = opened[0] if len(opened) == 1 else None
        item = {"id": cid, "contact_responsible_id": BELOV_AMO_ID,
                "from_client": p["n_in"], "from_us": p["n_out"], "silent_days": _ago(last["sent_at"]),
                "last_from": "клиент" if not last["is_outbound"] else "мы",
                "last_message_id": last["id"], "last_message_at": _iso(last["sent_at"]),
                "last_message_type": _kind(last), "last_sender_type": _sender(last, bot),
                "last_incoming_at": _iso(p["in"]) if p["in"] else None,
                "last_outgoing_at": _iso(p["out"]) if p["out"] else None,
                "deal_id": one["id"] if one else None, "deal_stage": one["stage"] if one else None,
                "deal_responsible_id": one["responsible_id"] if one else None,
                "deals": ds[:5], "last_message_text": None}
        if not last["is_outbound"] and now - last["sent_at"] < timedelta(days=UNANSWERED_TEXT_DAYS):
            if can_open(db, cid):
                names, company = _names(db, own[cid], [last])
                item["last_message_text"] = mask(last["text"] or "", names, company) or None
            else:
                item["text_hidden"] = "суточный лимит чатов исчерпан"
        out.append(item)
    return {"total": len(out), "chats": out}


async def chat(db, contact_id: int) -> dict:
    c = (await _contacts()).get(contact_id)
    rows = db._fetchall(
        f"SELECT m.id, m.chat_id, m.text, m.is_outbound, m.sent_at, m.content_uri, m.contact_name "
        f"FROM wazzup_messages m WHERE {_PRIVATE} AND m.chat_id = ANY(%s) "
        f"ORDER BY m.sent_at DESC, m.id DESC LIMIT %s", (c["keys"], MAX_MESSAGES)) if c and c["keys"] else []
    if not rows:
        raise GateError(404, "нет такого чата")
    names, company = _names(db, c, rows)
    bot = _bot_ids(db, [r["id"] for r in rows if r["is_outbound"]])
    return {"id": contact_id, "messages": [
        {"message_id": r["id"], "at": _iso(r["sent_at"]), "days_ago": _ago(r["sent_at"]),
         "from": "мы" if r["is_outbound"] else "клиент", "sender_type": _sender(r, bot), "type": _kind(r),
         "text": mask(r["text"], names, company) or ("[файл]" if r["content_uri"] else "")}
        for r in reversed(rows)]}


HELP = {
    "GET /ads-gate/deals?state=open&idle_days=14": "сделки Руслана без движения; state: open, lost, won (lost и won – за год)",
    "GET /ads-gate/chats?idle_days=30": "чаты его клиентов: время, тип и отправитель последнего сообщения, сделки; "
                                        "текст – только если клиент написал за 3 дня и ему не ответили (в лимите чатов)",
    "GET /ads-gate/chat/{номер}": f"последние {MAX_MESSAGES} сообщений без имён, телефонов, сумм и дат; "
                                  f"до {LIMIT_CHATS_PER_DAY} чатов в сутки",
}


def routes(db) -> list:
    def _days(request, default):
        try:
            d = int(request.query.get("idle_days") or default)
        except ValueError:
            d = -1
        if not 0 <= d <= 3650:
            raise GateError(400, "idle_days – число дней")
        return d

    async def r_deals(request):
        state, d = request.query.get("state") or "open", _days(request, 14)
        if state not in ("open", "lost", "won"):
            raise GateError(400, "state: open, lost или won")
        return await _cached(f"deals{state}{d}", lambda: deals(state, d))

    async def r_chats(request):
        d = _days(request, 30)
        return await _cached(f"chats{d}", lambda: chats(db, d))

    async def r_chat(request):
        cid = int(request.match_info["contact"])
        if not can_open(db, cid):
            raise GateError(429, f"не больше {LIMIT_CHATS_PER_DAY} чатов в сутки")
        return await chat(db, cid)

    return [("GET", "/ads-gate/deals", "deals", r_deals),
            ("GET", "/ads-gate/chats", "chats", r_chats),
            ("GET", r"/ads-gate/chat/{contact:\d{1,12}}", "chat", r_chat)]
