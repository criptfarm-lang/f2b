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
from datetime import datetime, timezone

import aiohttp

import direct_report as dr
from ads_gate import GateError, _cached
from chat_anonymizer import anonymize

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


async def chats(db, idle_days: int) -> dict:
    """Список чатов без текста: когда молчат и кто написал последним."""
    own = await _contacts()
    by_key = {k: cid for cid, c in own.items() for k in c["keys"]}
    rows = db._fetchall(
        f"SELECT chat_id, count(*) FILTER (WHERE NOT is_outbound) AS n_in, "
        f"count(*) FILTER (WHERE is_outbound) AS n_out, max(sent_at) AS last, "
        f"(array_agg(is_outbound ORDER BY sent_at DESC))[1] AS last_out "
        f"FROM wazzup_messages WHERE {_PRIVATE} AND chat_id = ANY(%s) GROUP BY chat_id",
        (list(by_key),))
    out = {}
    for r in rows:
        cid, ago = by_key[r["chat_id"]], _ago(r["last"])
        c = out.get(cid)
        if c is None:
            c = out[cid] = {"id": cid, "from_client": 0, "from_us": 0, "silent_days": ago,
                            "last_from": "мы" if r["last_out"] else "клиент"}
        elif ago < c["silent_days"]:
            c.update(silent_days=ago, last_from="мы" if r["last_out"] else "клиент")
        c["from_client"] += r["n_in"]
        c["from_us"] += r["n_out"]
    res = sorted((c for c in out.values() if c["silent_days"] >= idle_days), key=lambda c: c["silent_days"])
    return {"total": len(res), "chats": res}


async def chat(db, contact_id: int) -> dict:
    c = (await _contacts()).get(contact_id)
    rows = db._fetchall(
        f"SELECT m.chat_id, m.text, m.is_outbound, m.sent_at, m.content_uri, m.contact_name "
        f"FROM wazzup_messages m WHERE {_PRIVATE} AND m.chat_id = ANY(%s) "
        f"ORDER BY m.sent_at DESC LIMIT %s", (c["keys"], MAX_MESSAGES)) if c and c["keys"] else []
    if not rows:
        raise GateError(404, "нет такого чата")
    comp = db._fetchall("SELECT DISTINCT company_name, wazzup_name FROM wazzup_contact_map "
                        "WHERE chat_id = ANY(%s)", (c["keys"],))
    names = list(dict.fromkeys(n for n in [c["name"], *(r["contact_name"] for r in rows),
                                           *(x["wazzup_name"] for x in comp)] if n))
    companies = [x["company_name"] for x in comp if x["company_name"]]
    return {"id": contact_id, "messages": [
        {"days_ago": _ago(r["sent_at"]), "from": "мы" if r["is_outbound"] else "клиент",
         "text": mask(r["text"], names + companies[1:], companies[0] if companies else None)
                 or ("[файл]" if r["content_uri"] else "")}
        for r in reversed(rows)]}


HELP = {
    "GET /ads-gate/deals?state=open&idle_days=14": "сделки Руслана без движения; state: open, lost, won (lost и won – за год)",
    "GET /ads-gate/chats?idle_days=30": "чаты его клиентов: сколько дней молчат, кто написал последним",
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
        # Счёт по журналу за сутки на всех ключах: новый ключ лимит не обнуляет.
        seen = {r["params"] for r in db._fetchall(
            "SELECT DISTINCT params FROM ads_gate_log WHERE action='chat_open' "
            "AND at > now() - interval '1 day'")}
        if str(cid) not in seen:
            if len(seen) >= LIMIT_CHATS_PER_DAY:
                raise GateError(429, f"не больше {LIMIT_CHATS_PER_DAY} чатов в сутки")
            db._execute("INSERT INTO ads_gate_log (key_id, action, params) VALUES (0,'chat_open',%s)",
                        (str(cid),))
        return await chat(db, cid)

    return [("GET", "/ads-gate/deals", "deals", r_deals),
            ("GET", "/ads-gate/chats", "chats", r_chats),
            ("GET", r"/ads-gate/chat/{contact:\d{1,12}}", "chat", r_chat)]
