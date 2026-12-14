"""
notifier.py — Рассылка клиентам при согласовании заказа в МойСклад.

Этот файл полностью независим от bot.py.
Любые правки в bot.py НЕ затрагивают рассылку.

Используется в bot.py только через один импорт:
    from notifier import check_order_agreed
"""

import logging
import os

logger = logging.getLogger(__name__)

QUIZ_BASE_URL = os.getenv("QUIZ_BASE_URL", "")
# Адрес FISHек для ссылок клиентам; по умолчанию тот же, что для API (на резерве они разные).
QUIZ_PUBLIC_URL = (os.getenv("QUIZ_PUBLIC_URL") or QUIZ_BASE_URL).rstrip("/")

MS_STATE_AGREED = "005f3651-9a9a-11f0-0a80-03a900027474"
# Заказ отклонён на согласовании, менеджеру нужно его доработать. С 28.09.2026 два
# статуса по причине: старый «НЕ СОГЛАСОВАН» переименован в «НЕ СОГЛ. ЦЕНА» (UUID
# тот же), «НЕ СОГЛ. ОПЛАТА» новый. Сверено с МС 2026-09-28 (GET /entity/customerorder/metadata).
# Планы: 2026-07-16-алерт-заказ-не-согласован.md, 2026-09-28-не-согласован-цена-оплата.md
MS_STATE_NOT_AGREED_PRICE = "f7e3f71d-6b0b-11f1-0a80-1a5900237f4c"
MS_STATE_NOT_AGREED_PAY = "5bd05d75-bb48-11f1-0a80-168400582a6f"
# С 16.11.2026 третья причина – карточка покупателя не дозаполнена (сверено с МС metadata).
MS_STATE_NOT_AGREED_INFO = "f7fccfbb-e197-11f1-0a80-0e69004879c9"
# state_id → (код причины для дедупа, заголовок, что делать менеджеру)
NOT_AGREED_REASONS = {
    MS_STATE_NOT_AGREED_PRICE: (1, "НЕ СОГЛАСОВАН ПО ЦЕНЕ",
                                "Проверьте цены в заказе, доработайте и верните на согласование."),
    MS_STATE_NOT_AGREED_PAY: (2, "НЕ СОГЛАСОВАН ПО ОПЛАТЕ",
                              "Решите вопрос оплаты с клиентом и верните заказ на согласование."),
    MS_STATE_NOT_AGREED_INFO: (3, "НЕ СОГЛАСОВАН: НЕ ЗАПОЛНЕНА КАРТОЧКА ПОКУПАТЕЛЯ",
                               "Дозаполните карточку покупателя в МойСклад: договор, контакты, "
                               "реквизиты и прочее – и верните заказ на согласование."),
}
WAZZUP_API_URL = "https://api.wazzup24.com/v3/message"
MS_BASE = "https://api.moysklad.ru/api/remap/1.2"
# UUID дополнительных полей контрагентов в МойСклад
ATTR_TELEGRAM = "15052610-34d7-11f1-0a80-1489000ec44a"
ATTR_WHATSAPP = "1505270f-34d7-11f1-0a80-1489000ec44b"
ATTR_MAX      = "1505236e-34d7-11f1-0a80-1489000ec449"

# Каналы Wazzup
CHANNEL_TELEGRAM = "ddd24a95-9304-4098-a320-3e47fcd1020a"
CHANNEL_WHATSAPP = "e180aa1d-dc48-4d0a-bec3-fc0afc53cf03"
CHANNEL_MAX      = "1d5bc70a-7ca6-4895-8d1f-9690cf448214"

# MAX заблокировали за спам (30.09 и снова 06.10.2026). Собственник 07.10.2026:
# рассылки в MAX не шлём, только Telegram и WhatsApp. Включительно.
# Выключатель читают реактивация и агент (команда «напомни про долг» удалена 13.10.2026).
# Фишки из-под паузы выведены 13.10.2026 (собственник: «включай рассылки фишки в макс»).
MAX_PAUSED_UNTIL = "2026-10-21"


def max_paused(today: str | None = None) -> bool:
    if today is None:
        from datetime import datetime
        from zoneinfo import ZoneInfo
        today = datetime.now(ZoneInfo("Europe/Moscow")).date().isoformat()
    return today <= MAX_PAUSED_UNTIL


MONTHS_RU = [
    "января", "февраля", "марта", "апреля", "мая", "июня",
    "июля", "августа", "сентября", "октября", "ноября", "декабря"
]

# ─── Алерт «крупный заказ готовой продукции» ────────────────────────────────
# План: plans/2026-07-15-алерт-крупный-заказ-готовая-продукция.md
# Группа товаров собственного производства в МойСклад (по pathName-префиксу).
BULK_GROUP_PREFIX = "ГОТОВАЯ ПРОДУКЦИЯ"
# Пороги по одной позиции: в кг ≥ 300, в штуках ≥ 200.
BULK_THRESHOLD_KG = 300
BULK_THRESHOLD_PCS = 200


def _bulk_alert_chat_id() -> int | None:
    """Кому шлём алерт о крупном заказе.
    BULK_ORDER_ALERT_CHAT_ID (env) → иначе PARTNER_CHAT_ID (Маланчук)."""
    raw = os.getenv("BULK_ORDER_ALERT_CHAT_ID", "").strip() or \
          os.getenv("PARTNER_CHAT_ID", "").strip()
    return int(raw) if raw.lstrip("-").isdigit() else None


async def _is_company_excluded(company_name: str) -> bool:
    """Проверяет находится ли компания в списке исключений квиза.
    При недоступном API — возвращает False (квиз отправляем, не блокируем)."""
    import aiohttp
    if not QUIZ_BASE_URL:
        return False
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{QUIZ_BASE_URL}/api/check-exclusion",
                params={"company_name": company_name},
                timeout=aiohttp.ClientTimeout(total=5)
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    return data.get("excluded", False)
    except Exception as e:
        logger.warning(f"_is_company_excluded: API недоступен ({e}), квиз отправляем")
    return False


async def _load_order_positions(order_id: str, headers: dict) -> str:
    """Загружает позиции заказа и возвращает отформатированный текст."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder/{order_id}/positions",
                headers=headers,
                params={"expand": "assortment.uom,assortment.product.uom", "limit": 100}
            ) as r:
                if r.status != 200:
                    return ""
                data = await r.json()
                lines = []
                for pos in data.get("rows", []):
                    a = pos.get("assortment", {}) or {}
                    name = a.get("name", "?")
                    qty = pos.get("quantity", 0) or 0
                    price = (pos.get("price", 0) or 0) / 100
                    total = qty * price
                    # Единица из карточки товара (нарезки – шт, весовое – кг);
                    # у варианта uom нет, берём у родительского товара.
                    uom = a.get("uom") if isinstance(a.get("uom"), dict) else None
                    if not uom:
                        prod = a.get("product") if isinstance(a.get("product"), dict) else {}
                        uom = prod.get("uom") if isinstance(prod.get("uom"), dict) else None
                    unit = ((uom or {}).get("name") or "кг").strip()
                    q_str = f"{qty:g}".replace(".", ",")
                    lines.append(f"  • {name} — {q_str} {unit} × {price:,.0f} руб/{unit} = {total:,.0f} руб.")
                return "\n".join(lines)
    except Exception as e:
        logger.warning(f"_load_order_positions: {e}")
        return ""


async def _get_agent_tags(agent_id: str, headers: dict) -> list:
    """Загружает теги контрагента из МойСклад."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/counterparty/{agent_id}",
                headers=headers
            ) as r:
                if r.status == 200:
                    cp = await r.json()
                    return cp.get("tags", [])
    except Exception as e:
        logger.warning(f"_get_agent_tags: {e}")
    return []


# ─────────────────────────────────────────────────────────────────────────────
# Синхронизация Wazzup-полей в amoCRM-контакт ПЕРЕД рассылкой.
#
# Зачем: при отправке через Wazzup `POST /v3/message` Wazzup-amoCRM-интеграция
# параллельно пытается найти amoCRM-контакт с тем же chatId/username в кастомных
# полях TelegramId_WZ / MaxId_WZ / WhatsappUsername_WZ. Если не находит —
# создаёт новый контакт + новую сделку в воронке Привлечение. Получаем
# фантом-сделки на каждую рассылку существующим клиентам.
#
# Решение: перед `POST /v3/message` найти amoCRM-контакт по phone клиента
# (из МСК) и обновить ему соответствующее Wazzup-поле тем же значением,
# которое мы шлём через Wazzup. Тогда Wazzup-интеграция найдёт контакт
# и положит беседу к нему — без создания фантома.
#
# Включается флагом AMOCRM_SYNC_ENABLED=1 (по умолчанию выключен).
# Любая ошибка → логируется WARN и не блокирует рассылку.
# ─────────────────────────────────────────────────────────────────────────────

# IDs кастомных полей контакта в amoCRM F2B (`victorfishtobiz`)
AMO_FIELD_MAX_ID = 2244321          # MaxId_WZ
AMO_FIELD_TG_ID = 2224427           # TelegramId_WZ
AMO_FIELD_TG_USERNAME = 2224425     # TelegramUsername_WZ
AMO_FIELD_WA_USERNAME = 2245217     # WhatsappUsername_WZ


async def _get_agent_phone(agent_id: str, headers: dict) -> str | None:
    """Читает phone контрагента из МойСклад. Возвращает digits-only или None."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/counterparty/{agent_id}",
                headers=headers
            ) as r:
                if r.status != 200:
                    return None
                cp = await r.json()
        phone = cp.get("phone") or ""
        digits = "".join(ch for ch in phone if ch.isdigit())
        if len(digits) == 10:
            digits = "7" + digits
        elif len(digits) == 11 and digits.startswith("8"):
            digits = "7" + digits[1:]
        return digits or None
    except Exception as e:
        logger.warning(f"_get_agent_phone: {e}")
        return None


async def _sync_amocrm_contact(agent_phone: str | None, contact_data: dict) -> int | None:
    """Найти amoCRM-контакт по phone и обновить Wazzup-поле под канал отправки.

    Возвращает amocrm contact_id если контакт найден (даже если не пришлось
    обновлять поля), иначе None. Не падает на ошибках — только логирует.
    """
    if not agent_phone:
        return None
    if os.getenv("AMOCRM_SYNC_ENABLED", "0").lower() not in ("1", "true", "yes"):
        return None

    try:
        from amocrm import find_contact_by_phone, AMO_BASE_URL, get_headers
    except Exception as e:
        logger.warning(f"_sync_amocrm_contact: amocrm import failed: {e}")
        return None

    try:
        contact = await find_contact_by_phone(agent_phone)
    except Exception as e:
        logger.warning(f"_sync_amocrm_contact: search by phone {agent_phone} failed: {e}")
        return None
    if not contact:
        logger.info(f"_sync_amocrm_contact: amoCRM-контакт не найден по phone={agent_phone}")
        return None

    contact_id = contact["id"]
    chat_type = contact_data.get("chat_type", "")
    chat_id = contact_data.get("chat_id", "")

    # Определяем целевое поле и значение
    if chat_type == "max":
        field_id, value = AMO_FIELD_MAX_ID, chat_id
    elif chat_type == "telegram":
        if chat_id.startswith("@"):
            field_id, value = AMO_FIELD_TG_USERNAME, chat_id
        else:
            field_id, value = AMO_FIELD_TG_ID, chat_id
    elif chat_type == "whatsapp":
        field_id, value = AMO_FIELD_WA_USERNAME, chat_id
    else:
        return contact_id

    # Не пишем если уже совпадает
    existing_cf = next(
        (cf for cf in (contact.get("custom_fields_values") or [])
         if cf.get("field_id") == field_id),
        None
    )
    if existing_cf:
        existing_val = existing_cf.get("values", [{}])[0].get("value") if existing_cf.get("values") else None
        if existing_val == value:
            logger.info(
                f"_sync_amocrm_contact: contact={contact_id} field={field_id} уже = {value}, skip"
            )
            return contact_id

    # PATCH — добавить/обновить кастомное поле
    import aiohttp
    payload = {
        "custom_fields_values": [
            {"field_id": field_id, "values": [{"value": value}]}
        ]
    }
    try:
        async with aiohttp.ClientSession() as s:
            async with s.patch(
                f"{AMO_BASE_URL}/contacts/{contact_id}",
                headers=get_headers(),
                json=payload,
            ) as r:
                if r.status == 200:
                    logger.info(
                        f"_sync_amocrm_contact: ✅ contact={contact_id} field={field_id} = {value}"
                    )
                else:
                    body = await r.text()
                    logger.warning(
                        f"_sync_amocrm_contact: PATCH {r.status} contact={contact_id}: {body[:200]}"
                    )
    except Exception as e:
        logger.warning(f"_sync_amocrm_contact: PATCH error: {e}")
    return contact_id


def _normalize_phone(value: str) -> str:
    """Приводит российский номер к виду 7XXXXXXXXXX, остальное возвращает как есть.

    В карточках МойСклад номер пишут руками: '8-920-315-54-51', '+7 (965) 229-73-74',
    '7991121 66 69'. Wazzup такие строки не резолвит и отвечает
    CHANNEL_MAX_PHONE_NOT_OCCUPIED — рассылка молча теряется.
    План: plans/2026-08-04-нормализация-номера-рассылка-фишки.md

    НЕ трогаем всё, что не похоже на телефон: MAX user-id (5–9 цифр),
    '@username', Telegram numeric id. Поэтому к каналу telegram эта функция
    не применяется вообще — там 10-значный user_id, его нельзя путать с номером.
    """
    import re
    raw = (value or "").strip()
    if not raw or raw.startswith("@"):
        return raw
    # Только цифры и типовые разделители — иначе это не номер (id, ник, мусор).
    if not re.fullmatch(r"[\d\s\-()+.]+", raw):
        return raw
    digits = re.sub(r"\D", "", raw)
    if len(digits) == 11 and digits[0] in ("7", "8"):
        return "7" + digits[1:]
    if len(digits) == 10 and digits[0] == "9":
        return "7" + digits
    return raw


async def _get_contacts_from_ms(agent_id: str, headers: dict) -> list[dict]:
    """Читает ВСЕ каналы для рассылки из доп.полей контрагента в МойСклад.

    Возвращает список {chat_id, chat_type, channel_id} в порядке приоритета
    Telegram → Max → WhatsApp. Пустой список — ни один канал не заполнен.
    Список нужен для фолбэка: если отправка по первому каналу падает
    (напр. Telegram username не найден), пробуем следующий."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/counterparty/{agent_id}",
                headers=headers,
                params={"expand": "attributes"}
            ) as r:
                if r.status != 200:
                    return []
                cp = await r.json()

        attributes = cp.get("attributes", [])
        telegram_id = None
        whatsapp_id = None
        max_id = None

        for attr in attributes:
            attr_href = attr.get("meta", {}).get("href", "")
            value = attr.get("value", "")
            if not value:
                continue
            if ATTR_TELEGRAM in attr_href:
                telegram_id = str(value)
            elif ATTR_WHATSAPP in attr_href:
                whatsapp_id = str(value)
            elif ATTR_MAX in attr_href:
                max_id = str(value)

        # Max и WhatsApp адресуются номером — приводим его к 7XXXXXXXXXX,
        # иначе Wazzup не резолвит контакт. Telegram не нормализуем (numeric id).
        for label, val in (("max", max_id), ("whatsapp", whatsapp_id)):
            if not val:
                continue
            fixed = _normalize_phone(val)
            if fixed != val:
                logger.info(f"notifier: 📞 {label}: {val!r} → {fixed!r}")
                if label == "max":
                    max_id = fixed
                else:
                    whatsapp_id = fixed

        # Приоритет: Telegram → Max → WhatsApp
        contacts = []
        if telegram_id:
            contacts.append({"chat_id": telegram_id, "chat_type": "telegram", "channel_id": CHANNEL_TELEGRAM})
        # Фишки в MAX включены снова 13.10.2026 (собственник). Пауза MAX_PAUSED_UNTIL
        # дальше действует только для долга, реактивации и первых сообщений агента.
        if max_id:
            contacts.append({"chat_id": max_id, "chat_type": "max", "channel_id": CHANNEL_MAX})
        if whatsapp_id:
            contacts.append({"chat_id": whatsapp_id, "chat_type": "whatsapp", "channel_id": CHANNEL_WHATSAPP})
        return contacts

    except Exception as e:
        logger.warning(f"_get_contacts_from_ms: {e}")
    return []


async def _get_contact_from_ms(agent_id: str, headers: dict) -> dict | None:
    """Первый по приоритету канал контрагента (совместимость со старыми вызовами)."""
    contacts = await _get_contacts_from_ms(agent_id, headers)
    return contacts[0] if contacts else None


async def _load_order(order_href: str, headers: dict) -> dict | None:
    """Загружает заказ из МойСклад с раскрытием agent/state/owner. None при ошибке."""
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                order_href,
                headers=headers,
                params={"expand": "agent,state,owner"}
            ) as r:
                if r.status != 200:
                    return None
                return await r.json()
    except Exception as e:
        logger.warning(f"_load_order: {e}")
        return None


async def _send_fishki_mailing(order: dict, db) -> tuple[bool, str]:
    """Строит и шлёт FISHки-рассылку клиенту по уже загруженному заказу.

    Не проверяет статус — это ответственность вызывающего (webhook-путь проверяет
    «Согласовано», ручной cron-путь шлёт по любому статусу ≥ «Согласовано»).

    Возвращает (sent_to_client, reason):
        (True,  "sent")            — отправлено в Wazzup, запись в agreed_notifications
        (False, "retail")          — Розничный покупатель, флаг сохранён, рассылка не нужна
        (False, "excluded")        — в exclusions, флаг сохранён, рассылка не нужна
        (False, "no_contact")      — нет Telegram/WhatsApp/Max в карточке МС
        (False, "already_claimed") — кто-то уже отправил параллельно
        (False, f"wazzup_err:...") — POST в Wazzup упал; флаг ОСТАЁТСЯ (один POST на заказ)
        (False, "load_failed")     — не удалось дотянуть данные заказа
    """
    import aiohttp
    from moysklad import get_headers

    headers = get_headers()
    order_id   = order.get("id", "")
    order_name = order.get("name", "")
    order_sum  = (order.get("sum", 0) or 0) / 100
    agent      = order.get("agent", {})
    agent_name = agent.get("name", "")
    agent_id   = agent.get("meta", {}).get("href", "").split("/")[-1]

    if not order_id or not agent_id:
        return (False, "load_failed")

    # Розничный покупатель — флаг ставим, рассылку не делаем
    if agent_name.lower().strip() == "розничный покупатель":
        db.save_agreed_notification(order_id)
        return (False, "retail")

    logger.info(f"notifier: заказ {order_name} клиент={agent_name}")

    # Исключения — флаг ставим, рассылку не делаем
    excluded = await _is_company_excluded(agent_name) if QUIZ_BASE_URL else False
    if excluded:
        logger.info(f"notifier: {agent_name} в исключениях, рассылка не отправляется")
        db.save_agreed_notification(order_id)
        return (False, "excluded")

    # Контакты в МойСклад (все каналы по приоритету, для фолбэка при отказе)
    contacts = await _get_contacts_from_ms(agent_id, headers)
    if contacts:
        logger.info(
            f"notifier: контакт {agent_name} найден в МойСклад → "
            f"{', '.join(c['chat_type'] for c in contacts)}"
        )
    else:
        logger.info(f"notifier: контакт {agent_name} не найден в МойСклад, пропускаем")
        # НЕ сохраняем флаг — заполни поля Telegram/Max/WhatsApp в карточке контрагента
        return (False, "no_contact")

    # Позиции заказа
    positions_text = await _load_order_positions(order_id, headers)

    # Дата отгрузки
    delivery_raw = order.get("deliveryPlannedMoment", "")
    delivery_fmt = ""
    if delivery_raw:
        try:
            from datetime import date as _d
            d = _d.fromisoformat(delivery_raw[:10])
            delivery_fmt = f"{d.day} {MONTHS_RU[d.month - 1]}"
        except Exception:
            delivery_fmt = delivery_raw[:10]

    # Формируем сообщение
    msg = f"📋 Пожалуйста, проверьте заказ {order_name}\n\n"
    if positions_text:
        msg += f"📦 Состав:\n{positions_text}\n\n"
    msg += f"💰 Итого: {order_sum:,.0f} руб.\n"
    if delivery_fmt:
        msg += f"📅 Плановая дата отгрузки: {delivery_fmt}\n"

    # Квиз
    if QUIZ_BASE_URL:
        import urllib.parse, hashlib, aiohttp as _ah
        short_code = hashlib.md5(f"{order_id}{agent_id}".encode()).hexdigest()[:8]
        quiz_url = f"{QUIZ_PUBLIC_URL}/q/{short_code}"
        try:
            async with _ah.ClientSession() as _qs:
                await _qs.post(
                    f"{QUIZ_BASE_URL}/api/short-link",
                    params={
                        "order_id": order_id,
                        "client_id": agent_id,
                        "amount": int(order_sum),
                        "company_name": agent_name,
                    },
                    timeout=_ah.ClientTimeout(total=5)
                )
        except Exception as _e:
            quiz_url = (
                f"{QUIZ_PUBLIC_URL}"
                f"/?order={order_id}"
                f"&client_id={agent_id}"
                f"&amount={int(order_sum)}"
                f"&company={urllib.parse.quote(agent_name)}"
            )
            logger.warning(f"notifier: short-link failed ({_e}), используем длинную")
        msg += (
            f"\n\nКое-что приготовили для вас в благодарность за заказ:\n"
            f"{quiz_url}"
        )
        logger.info(f"notifier: квиз добавлен для {agent_name}")

    # Синхронизация amoCRM-контакта (защита от дублей сделок)
    try:
        agent_phone = await _get_agent_phone(agent_id, headers)
        await _sync_amocrm_contact(agent_phone, contacts[0])
    except Exception as _e:
        logger.warning(f"notifier: amocrm sync failed (non-blocking): {_e}")

    # Атомарный claim прямо перед отправкой.
    # INSERT ... ON CONFLICT DO NOTHING RETURNING — победитель шлёт, остальные выходят.
    # При полном провале (все каналы отвергли) claim ОТКАТЫВАЕМ, чтобы sweep дошлёт.
    if not db.try_claim_agreed_notification(order_id):
        logger.info(f"notifier: заказ {order_id} уже отправлен параллельным вызовом, пропускаем")
        return (False, "already_claimed")

    # POST в Wazzup с фолбэком по каналам: Telegram → Max → WhatsApp.
    # Частый кейс — CHANNEL_TGAPI_CONTACT_NOT_FOUND_BY_USERNAME: Wazzup не может
    # инициировать Telegram-диалог по @username, если клиент туда не писал.
    # Тогда пробуем следующий заполненный канал (Max/WhatsApp).
    # Сетевой сбой (Wazzup недоступен, таймаут) — такой же провал канала, как и
    # отказ 4xx: ловим внутри цикла, иначе исключение улетает наружу и claim
    # остаётся навсегда → sweep не дошлёт (кейс ООО «ЛСК» 03.08.2026,
    # Cannot connect to host api.wazzup24.com). Откат claim — в finally, чтобы
    # сработал при любом исходе, кроме успешной отправки.
    api_key = os.getenv("WAZZUP_API_KEY", "")
    last_err = "no_channels"
    sent = False
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
            for contact in contacts:
                chat_id_value = contact["chat_id"]
                wazzup_payload = {
                    "channelId": contact["channel_id"],
                    "chatType":  contact["chat_type"],
                    "text":      msg,
                }
                if chat_id_value.startswith("@"):
                    wazzup_payload["username"] = chat_id_value.lstrip("@")
                else:
                    wazzup_payload["chatId"] = chat_id_value

                try:
                    async with session.post(
                        WAZZUP_API_URL,
                        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                        json=wazzup_payload,
                    ) as r:
                        if r.status in (200, 201):
                            sent = True
                            db.clear_fishki_failure(order_id)
                            logger.info(f"notifier: ✅ отправлено {agent_name} → {contact['chat_type']}")
                            if QUIZ_BASE_URL:
                                try:
                                    async with aiohttp.ClientSession() as _s:
                                        await _s.post(
                                            f"{QUIZ_BASE_URL}/api/log-mailing",
                                            json={"order_id": order_id, "client_id": agent_id, "company_name": agent_name},
                                            timeout=aiohttp.ClientTimeout(total=5)
                                        )
                                except Exception as _e:
                                    logger.warning(f"notifier: log-mailing failed ({_e})")
                            return (True, "sent")
                        else:
                            body = await r.text()
                            last_err = f"wazzup_err:{r.status}:{body[:200]}"
                            logger.warning(
                                f"notifier: канал {contact['chat_type']} отверг {agent_name} "
                                f"({r.status}): {body[:200]}"
                            )
                except Exception as _net:
                    last_err = f"net_err:{type(_net).__name__}:{str(_net)[:200]}"
                    logger.warning(
                        f"notifier: канал {contact['chat_type']} недоступен для {agent_name}: {_net}"
                    )
    except Exception as _outer:
        last_err = f"net_err:{type(_outer).__name__}:{str(_outer)[:200]}"
        logger.warning(f"notifier: отправка {agent_name} прервана: {_outer}")
    finally:
        # Все каналы провалились — откатываем claim, чтобы sweep-крон дошлёт позже,
        # и считаем попытку: на второй неудаче sweep предупредит собственника.
        # План: plans/2026-08-04-алерт-рассылка-фишки-не-доставлена.md
        if not sent:
            db.release_agreed_notification(order_id)
            try:
                db.record_fishki_failure(order_id, order_name, agent_name, last_err)
            except Exception as _db_e:
                logger.warning(f"notifier: record_fishki_failure failed ({_db_e})")
            logger.error(
                f"notifier: ❌ все каналы провалились для {agent_name}, claim откачен: {last_err}"
            )

    return (False, last_err)


async def check_order_agreed(order_href: str, bot, db):
    """При смене статуса заказа на Согласовано — отправляем клиенту в мессенджер.

    Аргументы:
        order_href — ссылка на заказ из МойСклад webhook
        bot        — telegram bot instance (не используется напрямую, для совместимости)
        db         — экземпляр Database
    """
    try:
        from moysklad import get_headers
        headers = get_headers()

        order = await _load_order(order_href, headers)
        if not order:
            return

        # Триггер только на статус «Согласован»
        state_id = order.get("state", {}).get("meta", {}).get("href", "").split("/")[-1]
        if state_id != MS_STATE_AGREED:
            return

        order_id = order.get("id") or order_href.split("/")[-1].split("?")[0]

        # Быстрая проверка дедупа — оптимизация. Финальный атомарный claim внутри _send_fishki_mailing.
        if db.is_agreed_notified(order_id):
            logger.info(f"notifier: заказ {order_id} уже уведомлялся, пропускаем")
            return

        await _send_fishki_mailing(order, db)

    except Exception as e:
        logger.error(f"notifier.check_order_agreed: {e}", exc_info=True)


async def _load_bulk_positions(order_id: str, headers: dict) -> list[dict]:
    """Позиции заказа с раскрытием товара и единицы измерения.

    Возвращает список dict: {name, qty, uom, path} — только те, что нужны
    для проверки порога крупного заказа. uom берётся из assortment.uom.name;
    для вариантов (нет uom на самом variant) — из родительского product.
    """
    import aiohttp
    rows_out: list[dict] = []
    prod_uom_cache: dict[str, str] = {}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder/{order_id}/positions",
                headers=headers,
                params={"expand": "assortment.uom,assortment.product.uom", "limit": "100"},
            ) as r:
                if r.status != 200:
                    logger.warning(f"_load_bulk_positions: status {r.status}")
                    return []
                data = await r.json()

            for pos in data.get("rows", []):
                a = pos.get("assortment", {}) or {}
                name = a.get("name", "?")
                path = a.get("pathName") or ""
                qty = pos.get("quantity", 0) or 0

                uom = a.get("uom") or {}
                uom_name = uom.get("name") if isinstance(uom, dict) else None
                # variant → uom родительского product
                if not uom_name:
                    prod = a.get("product") or {}
                    puom = prod.get("uom") if isinstance(prod, dict) else None
                    if isinstance(puom, dict):
                        uom_name = puom.get("name")

                rows_out.append({
                    "name": name, "qty": qty,
                    "uom": (uom_name or "").strip(), "path": path,
                })
    except Exception as e:
        logger.warning(f"_load_bulk_positions: {e}")
        return []
    return rows_out


def _bulk_positions_over_threshold(positions: list[dict]) -> list[dict]:
    """Отбирает позиции из группы готовой продукции, превысившие порог.

    кг: qty ≥ BULK_THRESHOLD_KG; шт: qty ≥ BULK_THRESHOLD_PCS.
    """
    hits = []
    for p in positions:
        path = p.get("path") or ""
        if not (path == BULK_GROUP_PREFIX or path.startswith(BULK_GROUP_PREFIX + "/")):
            continue
        uom = (p.get("uom") or "").lower()
        qty = p.get("qty", 0) or 0
        if uom == "кг" and qty >= BULK_THRESHOLD_KG:
            hits.append(p)
        elif uom == "шт" and qty >= BULK_THRESHOLD_PCS:
            hits.append(p)
    return hits


async def check_bulk_production_order(order_href: str, bot, db):
    """При согласовании заказа с крупной позицией готовой продукции — алерт Маланчуку.

    Триггер: статус «Согласован» + хотя бы одна позиция из группы «ГОТОВАЯ
    ПРОДУКЦИЯ» c qty ≥ 300 кг (или ≥ 200 шт). Дедуп — атомарный claim
    bulk_order_notifications, один заказ = одно уведомление.
    """
    try:
        from moysklad import get_headers
        headers = get_headers()

        order = await _load_order(order_href, headers)
        if not order:
            return

        state_id = order.get("state", {}).get("meta", {}).get("href", "").split("/")[-1]
        if state_id != MS_STATE_AGREED:
            return

        order_id = order.get("id") or order_href.split("/")[-1].split("?")[0]

        positions = await _load_bulk_positions(order_id, headers)
        hits = _bulk_positions_over_threshold(positions)
        if not hits:
            return

        chat_id = _bulk_alert_chat_id()
        if not chat_id:
            logger.warning("check_bulk_production_order: не задан BULK_ORDER_ALERT_CHAT_ID/PARTNER_CHAT_ID")
            return

        # Атомарный дедуп — только первый webhook отправляет.
        if not db.try_claim_bulk_notification(order_id):
            logger.info(f"bulk-alert: заказ {order_id} уже уведомлялся, пропуск")
            return

        order_name = order.get("name", order_id)
        agent_name = order.get("agent", {}).get("name", "—")

        def _fmt_qty(p):
            q = p["qty"]
            q_str = f"{q:g}"
            return f"  • {p['name']} — {q_str} {p['uom']}"

        lines = "\n".join(_fmt_qty(p) for p in hits)
        text = (
            f"🏭 Крупный заказ готовой продукции\n\n"
            f"Заказ: {order_name}\n"
            f"Клиент: {agent_name}\n\n"
            f"Позиции ≥ порога (кг≥{BULK_THRESHOLD_KG} / шт≥{BULK_THRESHOLD_PCS}):\n"
            f"{lines}"
        )

        try:
            await bot.send_message(chat_id=chat_id, text=text)
            logger.info(f"bulk-alert: заказ {order_name} → chat {chat_id}, позиций {len(hits)}")
        except Exception as e:
            logger.error(f"bulk-alert: отправка упала для {order_id}: {e}", exc_info=True)

    except Exception as e:
        logger.error(f"notifier.check_bulk_production_order: {e}", exc_info=True)


# ─── Алерт «позиция удалена из заказа при сборке» → группа PRO ──────────────
# План: plans/2026-08-19-алерт-удалена-позиция-при-сборке.md
# Кладовщик не нашёл товар при сборке и удалил позицию — менеджер об этом не
# знает, а клиенту обещано. Ловим через пер-документный аудит МС (общий /audit
# отдаёт 403, а /entity/customerorder/{id}/audit под токеном «Эф» — 200).
# Статусы, при которых удаление считается «удалением при сборке» (согласовано
# 19.08.2026): всё, начиная со «Собирается». Удаления на «Согласован» и раньше —
# нормальная работа менеджера, молчим.
PICKING_STATE_IDS = {
    "267fdfbc-a2a7-11f0-0a80-0f640047fcaa",  # Собирается
    "70999fb0-a2b6-11f0-0a80-1c830049f367",  # Собран без охл
    "005f376a-9a9a-11f0-0a80-03a900027475",  # Собран
    "6edbfa00-dfdb-11f0-0a80-104e0008a4d4",  # Документы готовы
    "005f383a-9a9a-11f0-0a80-03a900027476",  # Отгружен
}
# Сколько минут назад произошедшие правки ещё считаем «свежими». Окно широкое
# (аудит МС пишется с задержкой, вебхуки теряются) — от повторов защищает
# атомарный claim position_removed_notifications.
POSITION_REMOVED_WINDOW_MIN = 30

# Кеш uid сотрудника МС → ФИО (uid в аудите, ФИО в /entity/employee).
_employee_names_cache: dict = {}
_employee_names_ts: float = 0.0


async def _employee_name_by_uid(uid: str, headers: dict) -> str:
    """ФИО сотрудника МС по uid из аудита (`yulia@vicpure` → «Руднева Е.»).

    Кеш на час. При недоступности справочника возвращает сам uid — сигнал
    важнее красоты подписи.
    """
    global _employee_names_cache, _employee_names_ts
    import time
    import aiohttp
    if not uid:
        return "—"
    now = time.time()
    if not _employee_names_cache or now - _employee_names_ts > 3600:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{MS_BASE}/entity/employee",
                    headers=headers,
                    params={"limit": 100},
                ) as r:
                    if r.status == 200:
                        data = await r.json()
                        _employee_names_cache = {
                            row.get("uid"): row.get("name")
                            for row in data.get("rows", []) if row.get("uid")
                        }
                        _employee_names_ts = now
        except Exception as e:
            logger.warning(f"_employee_name_by_uid({uid}): {e}")
    return _employee_names_cache.get(uid) or uid


def _now_msk_naive():
    """Сейчас по МСК, наивный datetime — в одной шкале с `moment` из аудита МС.

    ВАЖНО: контейнер на Amvera живёт в UTC, а МойСклад отдаёт время аккаунта
    (МСК) без таймзоны. Голый datetime.now() внутри контейнера даёт сдвиг на
    3 часа, и окно «последние 30 минут» превращается в «последние 3,5 часа»
    (поймано на проде 19.08.2026: утренние удаления 07:49–08:46 улетели в PRO
    в 10:25).
    """
    from datetime import datetime, timezone, timedelta
    return datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=3))).replace(tzinfo=None)


def _parse_ms_moment(raw: str):
    """«2026-08-19 09:47:41.631» → datetime (наивный, время аккаунта = МСК)."""
    from datetime import datetime
    if not raw:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    return None


def _norm_goods_key(name: str) -> str:
    """Ключ «что за товар» из наименования МС: первые два значимых слова, без
    пунктуации и регистра. «Лосось (сёмга) филе, ОХЛ., Трим С (без ПИН-БОН)» →
    «лосось сёмга». Хватает, чтобы понять, что удалённое и добавленное — один и
    тот же товар в другой обработке/фасовке."""
    import re as _re
    words = _re.sub(r"[^\w\s]", " ", (name or "").lower()).split()
    return " ".join(words[:2])


def _replacement_for(removed: dict, added: list) -> dict | None:
    """Есть ли среди добавленных этим же сохранением позиций замена удалённой.

    Замена — то же количество (менеджер перевыбрал SKU, объём не тронул) либо
    тот же товар по первым словам наименования. Проверено на живых кейсах
    26.08.2026 (03774/03775: «Трим С (без ПИН-БОН)» 15 кг → «Трим С Мурманск»
    15 кг) и 20.08.2026 (03684: «МРМ, ЗАМОРОЖ., Трим Д» 2 кг → «ЗАМОРОЖ., Трим Д» 2 кг).
    """
    qty = removed.get("quantity")
    key = _norm_goods_key((removed.get("assortment") or {}).get("name") or "")
    for a in added:
        if qty and a.get("quantity") == qty:
            return a
        if key and _norm_goods_key((a.get("assortment") or {}).get("name") or "") == key:
            return a
    return None


async def check_positions_removed(order_href: str, bot, db):
    """Удалили позицию из заказа, который уже собирается → сообщение в PRO.

    Триггер — только ПОЛНОЕ удаление позиции (в diff аудита элемент с oldValue
    и без newValue). Обнуление резерва и уменьшение количества (недовес) —
    ежедневная норма сборки, не алертим (решение собственника 19.08.2026).

    Статус берём на момент правки: если в том же audit-событии менялся state,
    смотрим его oldValue, иначе текущий статус заказа.

    Дедуп — атомарный claim по (order_id, момент правки + имя позиции).
    """
    try:
        from moysklad import get_headers
        from datetime import datetime, timedelta
        import aiohttp

        headers = get_headers()
        order_id = order_href.split("?")[0].rstrip("/").split("/")[-1]

        order = await _load_order(order_href.split("?")[0], headers)
        if not order:
            return
        order_name = order.get("name", order_id)
        agent_name = (order.get("agent") or {}).get("name", "—")
        manager_name = (order.get("owner") or {}).get("name", "—")
        cur_state = (order.get("state") or {})
        cur_state_id = cur_state.get("meta", {}).get("href", "").split("/")[-1]
        cur_state_name = cur_state.get("name", "")

        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder/{order_id}/audit",
                headers=headers,
                params={"limit": 20},
            ) as r:
                if r.status != 200:
                    body = await r.text()
                    logger.warning(
                        f"check_positions_removed({order_name}): audit {r.status}: {body[:200]}"
                    )
                    return
                audit = await r.json()

        border = _now_msk_naive() - timedelta(minutes=POSITION_REMOVED_WINDOW_MIN)

        for ev in audit.get("rows", []) or []:
            moment_raw = ev.get("moment", "")
            moment = _parse_ms_moment(moment_raw)
            if not moment or moment < border:
                continue
            diff = ev.get("diff") or {}
            positions_diff = diff.get("positions")
            if not isinstance(positions_diff, list):
                continue

            # Статус на момент правки: если state менялся этим же событием —
            # берём, что было ДО (кладовщик часто удаляет позицию и сразу
            # двигает статус одним сохранением).
            state_diff = diff.get("state") or {}
            old_state = (state_diff.get("oldValue") or {})
            state_id_at_edit = old_state.get("meta", {}).get("href", "").split("/")[-1] or cur_state_id
            state_name_at_edit = old_state.get("name") or cur_state_name
            if state_id_at_edit not in PICKING_STATE_IDS:
                continue

            # Добавленные этим же сохранением позиции (есть newValue, нет oldValue).
            # Нужны, чтобы отличить ЗАМЕНУ SKU от настоящей потери позиции.
            added = [
                item.get("newValue") or {}
                for item in positions_diff
                if isinstance(item, dict) and "oldValue" not in item and item.get("newValue")
            ]

            for item in positions_diff:
                if not isinstance(item, dict):
                    continue
                # Удаление = есть oldValue, нет newValue. Изменение количества/
                # резерва даёт обе половины — такие пропускаем.
                if "newValue" in item:
                    continue
                old = item.get("oldValue") or {}
                if not old:
                    continue
                pos_name = (old.get("assortment") or {}).get("name") or "—"
                qty = old.get("quantity") or 0
                uom = old.get("uom") or ""

                # Замена SKU: в том же сохранении добавлена сопоставимая позиция
                # (то же количество или тот же товар другой обработки/фасовки).
                # Менеджер меняет «Трим С (без ПИН-БОН)» на «Трим С Мурманск» —
                # позиция не потеряна, клиенту ничего не грозит, алерт лишний.
                swap = _replacement_for(old, added)
                if swap:
                    logger.info(
                        "position_removed: %s — «%s» заменена на «%s», алерт не шлём",
                        order_name, pos_name,
                        (swap.get("assortment") or {}).get("name", "?"),
                    )
                    continue

                event_key = f"{moment_raw}|{pos_name}"
                if not db.try_claim_position_removed(order_id, event_key):
                    continue

                who = await _employee_name_by_uid(ev.get("uid", ""), headers)
                await _send_position_removed_alert(
                    bot,
                    order_id=order_id,
                    order_name=order_name,
                    agent_name=agent_name,
                    manager_name=manager_name,
                    state_name=state_name_at_edit,
                    pos_name=pos_name,
                    qty=qty,
                    uom=uom,
                    who=who,
                    moment=moment,
                )
    except Exception as e:
        logger.error(f"check_positions_removed: {e}", exc_info=True)


# Группа продажников «F2B PRO» — сверено с Telegram getChat 19.08.2026.
PRO_GROUP_CHAT_ID = -4824850517


def _pro_chat_id() -> int:
    """Куда шлём алерт: PRO_CHAT_ID (env) → GROUP_CHAT_ID (env) → константа PRO."""
    raw = os.getenv("PRO_CHAT_ID", "").strip() or os.getenv("GROUP_CHAT_ID", "").strip()
    if raw.lstrip("-").isdigit():
        return int(raw)
    return PRO_GROUP_CHAT_ID


async def _send_position_removed_alert(
    bot, *, order_id: str, order_name: str, agent_name: str, manager_name: str,
    state_name: str, pos_name: str, qty: float, uom: str,
    who: str, moment,
):
    """Сообщение в группу PRO. Только HTML с экранированием — имена товаров и
    контрагентов из МС содержат `***`, на Markdown Telegram отвечает 400
    (см. память feedback_bot_no_markdown_on_ms_names)."""
    import html as _html

    chat_id = _pro_chat_id()
    if not chat_id:
        logger.error("position_removed: некому слать (нет PRO_CHAT_ID/GROUP_CHAT_ID)")
        return

    def h(v) -> str:
        return _html.escape(str(v), quote=False)

    qty_str = f"{qty:,.3f}".rstrip("0").rstrip(".").replace(",", " ").replace(".", ",")
    url = f"https://online.moysklad.ru/app/#customerorder/edit?id={order_id}"
    text = (
        f"❗️ Позиция удалена из заказа при сборке\n\n"
        f"📦 Заказ <a href=\"{url}\">{h(order_name)}</a> · {h(state_name)}\n"
        f"🏢 {h(agent_name)}\n"
        f"👔 Менеджер: {h(manager_name)}\n\n"
        f"❌ {h(pos_name)}\n"
        f"➖ {qty_str} {h(uom)}\n\n"
        f"🧍 Удалил: {h(who)} в {moment.strftime('%H:%M')}\n"
        f"Проверьте: заменить, перенести или предупредить клиента."
    )
    try:
        await bot.send_message(
            chat_id=chat_id, text=text, parse_mode="HTML",
            disable_web_page_preview=True,
        )
        logger.info(f"position_removed: заказ {order_name} — «{pos_name}» {qty_str} {uom} → PRO")
    except Exception as e:
        logger.error(f"position_removed: отправка упала для {order_name}: {e}", exc_info=True)


# ─── Сторож «откат чужой правки» (старая вкладка МС) → группа PRO ────────────
# План: plans/2026-10-27-сторож-отката-чужой-правки-в-заказе.md
# Заказ висит открытым во вкладке браузера, пока его правят другие (склад ставит
# вес, удаляет позицию). Сохранение из старой вкладки записывает её копию
# целиком и молча откатывает чужие правки. В аудите это правка от того, кто
# сохранил, и выглядит как «он сам поменял» (заказы 05006, 04952 26.10.2026).
# Признак: человек (source=app) одним сохранением вернул количество позиции или
# саму позицию ровно к значению ДО последней правки другого сотрудника.
# Резерв, статус, дата оплаты не считаем: проверка на 2 неделях истории дала
# сотни срабатываний по ним (снятие резерва при отгрузке, круг согласования,
# бот проставляет дату заново) и 12 – по количеству/составу, все настоящие.
async def check_rollback(order_href: str, bot, db):
    try:
        from moysklad import get_headers
        from datetime import timedelta
        import aiohttp

        headers = get_headers()
        order_id = order_href.split("?")[0].rstrip("/").split("/")[-1]

        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder/{order_id}/audit",
                headers=headers,
                params={"limit": 100},
            ) as r:
                if r.status != 200:
                    body = await r.text()
                    logger.warning(f"check_rollback({order_id}): audit {r.status}: {body[:200]}")
                    return
                audit = await r.json()

        rows = sorted(audit.get("rows", []) or [], key=lambda ev: ev.get("moment", ""))
        border = _now_msk_naive() - timedelta(minutes=POSITION_REMOVED_WINDOW_MIN)
        # имя позиции → (uid, количество до, количество после, момент) последней правки
        last: dict = {}
        found = []

        for ev in rows:
            if ev.get("eventType") != "update":
                continue
            pos_diff = (ev.get("diff") or {}).get("positions")
            if not isinstance(pos_diff, list):
                continue
            changes = []
            for item in pos_diff:
                if not isinstance(item, dict):
                    continue
                old, new = item.get("oldValue"), item.get("newValue")
                name = ((old or new or {}).get("assortment") or {}).get("name")
                if not name:
                    continue
                q_old = None if old is None else old.get("quantity")
                q_new = None if new is None else new.get("quantity")
                if q_old == q_new:
                    continue  # менялся только резерв/цена
                changes.append((name, q_old, q_new))

            uid = ev.get("uid", "")
            moment = _parse_ms_moment(ev.get("moment", ""))
            if ev.get("source") == "app" and moment and moment >= border:
                reverted = []
                for name, q_old, q_new in changes:
                    prev = last.get(name)
                    if (prev and prev[0] != uid and prev[0] != "f@vicpure"
                            and q_old == prev[2] and q_new == prev[1]):
                        reverted.append((name, q_old, q_new, prev[0], prev[3]))
                if reverted:
                    found.append((ev, reverted))
            for name, q_old, q_new in changes:
                last[name] = (uid, q_old, q_new, ev.get("moment", ""))

        if not found:
            return

        order = await _load_order(order_href.split("?")[0], headers)
        if not order:
            return
        for ev, reverted in found:
            if not db.try_claim_position_removed(order_id, f"rollback|{ev.get('moment', '')}"):
                continue
            who = await _employee_name_by_uid(ev.get("uid", ""), headers)
            lines = []
            for name, q_old, q_new, prev_uid, prev_moment in reverted:
                prev_who = await _employee_name_by_uid(prev_uid, headers)
                lines.append((name, q_old, q_new, prev_who, _parse_ms_moment(prev_moment)))
            await _send_rollback_alert(bot, order=order, order_id=order_id, who=who,
                                       moment=_parse_ms_moment(ev.get("moment", "")), lines=lines)
    except Exception as e:
        logger.error(f"check_rollback: {e}", exc_info=True)


async def _send_rollback_alert(bot, *, order: dict, order_id: str, who: str, moment, lines: list):
    import html as _html

    chat_id = _pro_chat_id()
    if not chat_id:
        logger.error("rollback: некому слать (нет PRO_CHAT_ID/GROUP_CHAT_ID)")
        return

    def h(v) -> str:
        return _html.escape(str(v), quote=False)

    def q(v) -> str:
        if v is None:
            return "нет позиции"
        return f"{v:,.3f}".rstrip("0").rstrip(".").replace(",", " ").replace(".", ",")

    order_name = order.get("name", order_id)
    url = f"https://online.moysklad.ru/app/#customerorder/edit?id={order_id}"
    body = "\n".join(
        f"• {h(name)}: {q(q_old)} → {q(q_new)}\n"
        f"   отменена правка {h(prev_who)}"
        + (f" от {prev_dt.strftime('%d.%m %H:%M')}" if prev_dt else "")
        for name, q_old, q_new, prev_who, prev_dt in lines
    )
    text = (
        f"⚠️ Откат чужой правки в заказе\n\n"
        f"📦 Заказ <a href=\"{url}\">{h(order_name)}</a> · {h((order.get('state') or {}).get('name', ''))}\n"
        f"🏢 {h((order.get('agent') or {}).get('name', '—'))}\n"
        f"👔 Менеджер: {h((order.get('owner') or {}).get('name', '—'))}\n\n"
        f"🧍 Сохранение от {h(who)} в {moment.strftime('%H:%M') if moment else '—'} вернуло:\n"
        f"{body}\n\n"
        f"Похоже, заказ был открыт в старой вкладке. Проверьте, какое значение верное. "
        f"Перед правкой заказа обновляйте страницу (F5), после – закрывайте вкладку."
    )
    try:
        await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)
        logger.info(f"rollback: заказ {order_name}, {who}, позиций {len(lines)} → PRO")
    except Exception as e:
        logger.error(f"rollback: отправка упала для {order_name}: {e}", exc_info=True)


async def sweep_positions_removed(bot, db):
    """Safety-net к webhook-пути: раз в 15 мин прогоняет свежие заказы.

    Вебхуки МС теряются окнами по 30+ минут (память reference_f2b_ms_webhook_loss_known),
    поэтому недостаточно одного webhook-триггера. Берём заказы, обновлённые за
    последние 25 минут и стоящие в сборочных статусах, и прогоняем через ту же
    проверку. Повторы гасит атомарный claim position_removed_notifications.
    """
    try:
        from moysklad import get_headers
        from datetime import datetime, timedelta
        import aiohttp

        headers = get_headers()
        since = (_now_msk_naive() - timedelta(minutes=25)).strftime("%Y-%m-%d %H:%M:%S")

        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder",
                headers=headers,
                params={
                    "filter": f"updated>={since}",
                    "expand": "state",
                    "limit": 100,
                    "order": "updated,desc",
                },
            ) as r:
                if r.status != 200:
                    body = await r.text()
                    logger.warning(f"sweep_positions_removed: список {r.status}: {body[:200]}")
                    return
                data = await r.json()

        rows = data.get("rows", []) or []
        checked = 0
        for order in rows:
            href = (order.get("meta") or {}).get("href", "")
            if not href:
                continue
            # Откат чужой правки ловим в любом статусе (план 2026-10-27).
            await check_rollback(href, bot, db)
            state_id = (order.get("state") or {}).get("meta", {}).get("href", "").split("/")[-1]
            if state_id not in PICKING_STATE_IDS:
                continue
            await check_positions_removed(href, bot, db)
            checked += 1
        logger.info(f"sweep_positions_removed: заказов в окне {len(rows)}, проверено {checked}")
    except Exception as e:
        logger.error(f"sweep_positions_removed: {e}", exc_info=True)


async def check_order_not_agreed(order_href: str, bot, db):
    """При переводе заказа в «НЕ СОГЛ. ЦЕНА» / «ОПЛАТА» / «информация» — пинг ответственному
    менеджеру с причиной.

    Триггер: state в NOT_AGREED_REASONS. Получатель — менеджер (owner заказа,
    правило: owner заказа = реальный менеджер). Резолв tg-id как в
    check_approval_needed (PDZ_MANAGER_TG_IDS → get_manager_chat_id). Если не
    резолвится — уходит собственнику (OWNER_CHAT_ID) с пометкой, сигнал не теряем.
    Дедуп — атомарный claim not_agreed_notifications по (order_id, sum_hash), где
    sum_hash = сумма*10 + код причины: смена причины при той же сумме — новый пинг.
    Круг «вернули на согласование → снова отклонили» — тоже новый пинг: светофор
    при новом заходе чистит эти claim'ы (db.reset_not_agreed_claims). И наоборот:
    отклонение освобождает дедуп светофора, чтобы повторный заход с той же
    суммой (клиент оплатил) снова дошёл до согласующих.
    """
    try:
        from moysklad import get_headers, PDZ_MANAGER_TG_IDS
        headers = get_headers()

        order = await _load_order(order_href, headers)
        if not order:
            return

        state_id = order.get("state", {}).get("meta", {}).get("href", "").split("/")[-1]
        if state_id not in NOT_AGREED_REASONS:
            return
        reason_code, reason_title, reason_todo = NOT_AGREED_REASONS[state_id]

        order_id = order.get("id") or order_href.split("/")[-1].split("?")[0]
        order_name = order.get("name", order_id)
        order_sum = (order.get("sum", 0) or 0) / 100
        agent_name = order.get("agent", {}).get("name", "—")
        manager_name = (order.get("owner") or {}).get("name", "")

        # Резолвим tg-id менеджера (тот же приём, что в check_approval_needed).
        mgr_user_id = 0
        if manager_name:
            for part in manager_name.split():
                key = part.lower().strip(".,").rstrip()
                if key in PDZ_MANAGER_TG_IDS:
                    mgr_user_id = PDZ_MANAGER_TG_IDS[key]
                    break
            if not mgr_user_id:
                for part in manager_name.split():
                    cid = db.get_manager_chat_id(part)
                    if cid:
                        mgr_user_id = cid
                        break

        note = ""
        chat_id = mgr_user_id
        if not chat_id:
            owner_raw = os.getenv("OWNER_CHAT_ID", "").strip()
            chat_id = int(owner_raw) if owner_raw.lstrip("-").isdigit() else 0
            note = f"\n⚠️ Не нашёл TG менеджера «{manager_name or '—'}» — отправлено вам."
            logger.warning(
                f"check_order_not_agreed: не нашёл tg_id для менеджера "
                f"'{manager_name}' по заказу {order_name} → fallback OWNER_CHAT_ID"
            )
        if not chat_id:
            logger.error(f"check_order_not_agreed: некому слать по {order_name} (нет менеджера и OWNER_CHAT_ID)")
            return

        # Отклонённый заказ вернётся на согласование – светофор должен прийти снова,
        # даже если сумма не изменилась. Идемпотентно, до дедупа пинга.
        db.release_approval_dedup(order_id)

        # Атомарный дедуп: сумма + причина.
        sum_hash = round(order_sum) * 10 + reason_code
        if not db.try_claim_not_agreed_notification(order_id, sum_hash):
            logger.info(f"not-agreed: заказ {order_id} (sum_hash={sum_hash}) уже уведомлялся, пропуск")
            return

        # Просрочка клиента – тем же расчётом, что в светофоре согласования,
        # чтобы сумма заказа не читалась как долг. Не посчиталось – строку не пишем.
        overdue_line = ""
        if reason_code == 2:
            agent_id = order.get("agent", {}).get("meta", {}).get("href", "").split("/")[-1]
            try:
                import asyncio
                from moysklad import compute_overdue_color
                from group_finance import compute_group_finance, group_agent_ids
                grp_ids = group_agent_ids(db, agent_id)
                grp = (await asyncio.wait_for(compute_group_finance(grp_ids), timeout=60.0)
                       if grp_ids else None)
                ov = grp["overdue"] if grp else await asyncio.wait_for(
                    compute_overdue_color(agent_id), timeout=20.0)
                debt, days = ov.get("debt", 0) or 0, ov.get("days", 0) or 0
                if debt > 0:
                    overdue_line = f"Просрочка клиента: {_fmt_money(debt)} ₽, {days} дн.\n"
                elif ov.get("color") == "green":
                    overdue_line = "Просрочки у клиента нет.\n"
            except Exception as e:
                logger.warning(f"not-agreed: просрочка {agent_id} не посчиталась: {e}")

        text = (
            f"⚠️ Заказ {order_name} – {reason_title}\n"
            f"🏢 {agent_name} · заказ на {_fmt_money(order_sum)} ₽\n"
            f"{overdue_line}"
            f"{reason_todo}"
            f"{note}"
        )

        try:
            await bot.send_message(chat_id=chat_id, text=text)
            logger.info(f"not-agreed: заказ {order_name} → chat {chat_id} (менеджер '{manager_name}')")
        except Exception as e:
            logger.error(f"not-agreed: отправка упала для {order_id}: {e}", exc_info=True)

    except Exception as e:
        logger.error(f"notifier.check_order_not_agreed: {e}", exc_info=True)


async def manual_send_fishki(order_id: str, db) -> tuple[bool, str]:
    """Ручная отправка FISHки-рассылки по order_id (cron-fallback кнопка в TG).

    В отличие от check_order_agreed не проверяет статус заказа — вызывается
    по найденному cron'ом пропуску (state ≥ «Согласован», нет в agreed_notifications).
    """
    try:
        from moysklad import get_headers
        headers = get_headers()
        order_href = f"{MS_BASE}/entity/customerorder/{order_id}"
        order = await _load_order(order_href, headers)
        if not order:
            return (False, "load_failed")

        if db.is_agreed_notified(order_id):
            return (False, "already_claimed")

        return await _send_fishki_mailing(order, db)
    except Exception as e:
        logger.error(f"notifier.manual_send_fishki: {e}", exc_info=True)
        return (False, f"exception:{e}")


# ============================================================================
# Дослыка FISHки-рассылки по пропущенным согласованным заказам.
# План: plans/2026-07-29-дослыка-fishki-по-пропущенным-согласованным.md
#
# Зачем: webhook «Согласован» иногда теряется или обрабатывается уже после
# того, как заказ ушёл дальше по конвейеру («Собирается»/«Отгружен») → живой
# статус ≠ «Согласован» → check_order_agreed выходит, единственная отправка не
# происходит. Sweep ловит такие пропуски по факту «заказ дошёл до Согласован».
# Дедуп по order_id (try_claim_agreed_notification) → строго одна отправка,
# цикл «Согласован → откат → снова Согласован» не задваивается.
# ============================================================================

# Статусы конвейера ≥ «Согласован» (по имени — устойчиво к смене UUID).
# «На согласовании», «НЕ СОГЛ. ЦЕНА/ОПЛАТА», «ЗА ЛИМИТОМ», «Возврат» и черновики — НЕ здесь.
FISHKI_SWEEP_STATES = {
    "Согласован", "Собирается", "Собран", "Документы готовы", "Отгружен",
}


def _order_is_fresh(order: dict, grace_days: int) -> bool:
    """Заказ «свежий» — плановая отгрузка не раньше, чем grace_days назад (или в
    будущем). Защита от «зомби»: у старых заказов updated подскакивает от
    привязки отгрузки/возврата, но слать «проверьте заказ» по заказу
    двухмесячной давности нельзя. Если даты отгрузки нет — берём created.
    """
    from datetime import date
    raw = order.get("deliveryPlannedMoment") or order.get("created") or ""
    if not raw:
        return False
    try:
        d = date.fromisoformat(raw[:10])
    except Exception:
        return False
    from datetime import datetime, timedelta
    return d >= (datetime.now().date() - timedelta(days=grace_days))


async def sweep_missed_fishki(bot, db) -> dict:
    """Находит согласованные заказы без рассылки и дошлёт по каждому один раз.

    Окно — заказы с updated за последние FISHKI_SWEEP_HOURS часов (дефолт 48).
    Кандидат = текущий статус в FISHKI_SWEEP_STATES и order_id нет в
    agreed_notifications. Отправку/фильтры (розница, исключения, нет контакта,
    дедуп) делает manual_send_fishki → _send_fishki_mailing.
    """
    import aiohttp
    from datetime import datetime, timedelta
    from moysklad import get_headers

    hours = int(os.getenv("FISHKI_SWEEP_HOURS", "48") or "48")
    cap   = int(os.getenv("FISHKI_SWEEP_MAX", "40") or "40")
    grace = int(os.getenv("FISHKI_SWEEP_GRACE_DAYS", "4") or "4")
    since = (datetime.now() - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
    headers = get_headers()

    stats = {"checked": 0, "candidates": 0, "sent": 0,
             "retail": 0, "excluded": 0, "no_contact": 0,
             "already": 0, "stale": 0, "errors": 0, "alerted": 0}

    # 1) Тянем заказы, обновлённые за окно (пагинация).
    orders: list[dict] = []
    offset = 0
    try:
        async with aiohttp.ClientSession() as session:
            while True:
                params = {
                    "filter": f"updated>={since}",
                    "expand": "agent,state",
                    "limit": 100,
                    "offset": offset,
                }
                async with session.get(
                    f"{MS_BASE}/entity/customerorder", headers=headers, params=params
                ) as r:
                    if r.status != 200:
                        logger.error(f"fishki-sweep: МС {r.status}: {(await r.text())[:200]}")
                        stats["errors"] += 1
                        break
                    data = await r.json()
                rows = data.get("rows", [])
                orders.extend(rows)
                size = data.get("meta", {}).get("size", 0)
                offset += 100
                if offset >= size or not rows:
                    break
    except Exception as e:
        logger.error(f"fishki-sweep: ошибка загрузки заказов: {e}", exc_info=True)
        stats["errors"] += 1
        return stats

    stats["checked"] = len(orders)

    # 2) Отбираем кандидатов и дошлём.
    for o in orders:
        state_name = (o.get("state") or {}).get("name", "")
        if state_name not in FISHKI_SWEEP_STATES:
            continue
        order_id = o.get("id", "")
        if not order_id or db.is_agreed_notified(order_id):
            continue
        if not _order_is_fresh(o, grace):
            stats["stale"] += 1
            continue
        stats["candidates"] += 1
        if stats["sent"] + stats["already"] >= cap:
            logger.warning(f"fishki-sweep: достигнут кап {cap}, остаток отложен до след. тика")
            break
        sent, reason = await manual_send_fishki(order_id, db)
        if sent:
            stats["sent"] += 1
            logger.info(f"fishki-sweep: ✅ дослано {o.get('name','')} ({o.get('agent',{}).get('name','')})")
        elif reason == "retail":
            stats["retail"] += 1
        elif reason == "excluded":
            stats["excluded"] += 1
        elif reason == "no_contact":
            stats["no_contact"] += 1
        elif reason == "already_claimed":
            stats["already"] += 1
        else:
            stats["errors"] += 1
            logger.info(f"fishki-sweep: {o.get('name','')} не отправлено: {reason}")

    logger.info(
        f"fishki-sweep итог: проверено={stats['checked']} кандидатов={stats['candidates']} "
        f"дослано={stats['sent']} розница={stats['retail']} исключ={stats['excluded']} "
        f"нет_контакта={stats['no_contact']} старых={stats['stale']} ошибок={stats['errors']}"
    )

    # 3) Алерт собственнику по заказам, которые не доходят до клиента.
    stats["alerted"] = await _alert_stuck_fishki(bot, db)
    return stats


FISHKI_ALERT_MIN_ATTEMPTS = 2


async def _alert_stuck_fishki(bot, db) -> int:
    """Предупреждает собственника о заказах, по которым рассылка не уходит.

    Порог — FISHKI_ALERT_MIN_ATTEMPTS попыток: первая обычно вебхук «Согласован»,
    вторая — ближайший тик sweep. Разовый сбой Wazzup лечится дослыкой сам и
    собственника не трогает; два провала подряд — уже повод посмотреть руками.
    Алерт по заказу одноразовый (alerted_at), повторно не тревожим.
    План: plans/2026-08-04-алерт-рассылка-фишки-не-доставлена.md
    """
    try:
        db.purge_old_fishki_failures(7)
        stuck = db.fishki_failures_to_alert(FISHKI_ALERT_MIN_ATTEMPTS)
    except Exception as e:
        logger.warning(f"fishki-sweep: не смог прочитать неудачи рассылки: {e}")
        return 0

    if not stuck:
        return 0

    owner_raw = os.getenv("OWNER_CHAT_ID", "").strip()
    if not owner_raw.lstrip("-").isdigit():
        logger.error("fishki-sweep: OWNER_CHAT_ID не задан, алерт о застрявшей рассылке некому слать")
        return 0

    lines = ["❗️ Рассылка «проверьте заказ + фишки» не доходит до клиента:", ""]
    for row in stuck:
        err = (row.get("last_error") or "")[:160]
        lines.append(
            f"• №{row.get('order_name') or '?'} — {row.get('agent_name') or '?'}\n"
            f"  попыток: {row.get('attempts')}, последняя ошибка: {err}"
        )
    lines.append("")
    lines.append("Дослать после починки: /reset_agreed [номер заказа]")

    try:
        await bot.send_message(chat_id=int(owner_raw), text="\n".join(lines))
    except Exception as e:
        logger.error(f"fishki-sweep: алерт собственнику не ушёл: {e}")
        return 0

    db.mark_fishki_failures_alerted([r["order_id"] for r in stuck])
    logger.info(f"fishki-sweep: алерт собственнику по {len(stuck)} заказам отправлен")
    return len(stuck)


# ============================================================================
# Объединённый алерт «На согласовании» / «ЗА ЛИМИТОМ»
# План: 2026-05-21-объединённый-алерт-на-согласование.md, Фаза 3.
# Светофор: Лимит → Договор → Просрочка → ДДС → Сайт → Контакты → Цена.
# ============================================================================

MS_STATE_ON_APPROVAL = "005f34bf-9a9a-11f0-0a80-03a900027473"
MS_STATE_OVER_LIMIT  = "462ee41b-b554-11f0-0a80-15a000036d2c"


def _parse_approvers_chat_ids() -> list[int]:
    """
    APPROVERS_CHAT_IDS — env, список chat_id через запятую.
    Дефолт: только OWNER_CHAT_ID (если задан).
    """
    raw = os.getenv("APPROVERS_CHAT_IDS", "").strip()
    if not raw:
        owner = os.getenv("OWNER_CHAT_ID", "").strip()
        return [int(owner)] if owner.isdigit() else []
    out = []
    for x in raw.split(","):
        x = x.strip()
        if x.lstrip("-").isdigit():
            out.append(int(x))
    return out


def _icon(color: str) -> str:
    return {"green": "🟢", "yellow": "🟡", "red": "🔴"}.get(color, "⚪")


def _fmt_money(amount: float) -> str:
    return f"{amount:,.0f}".replace(",", " ")


# ─── Согласование цен привлечённых товаров закупщиком ─────────────────────────
# Позиции из зоны привлечённых (moysklad.ATTRACTED_FOLDER_PATHS) ниже прайса
# согласует Кристина Павленко отдельным сообщением; у собственника по ним одна
# строка со статусом. Статус заказа в МС меняется, только когда согласовали оба.
# План: 2026-09-22-согласование-цен-привлечённых-кристиной.md
ATTRACTED_APPROVER_CHAT_ID_DEFAULT = 8185545246   # Кристина Павленко, manager_chats
# Падежи имени – готовыми строками, склонять по шаблону нельзя.
ATTRACTED_APPROVER_BY = "Кристиной"     # согласовано кем
ATTRACTED_APPROVER_WHOM = "Кристину"    # ждём кого
ATTRACTED_APPROVER_GEN = "Кристины"     # после кого
ATTRACTED_APPROVER_DONE = "Кристина согласовала"


def _attracted_approver_chat_id() -> int | None:
    """ATTRACTED_APPROVER_CHAT_ID (env) → иначе Кристина. «0»/«off» выключает
    отдельное согласование: привлечённые снова идут собственнику общим списком."""
    raw = os.getenv("ATTRACTED_APPROVER_CHAT_ID", "").strip().lower()
    if raw in ("0", "off", "no", "нет"):
        return None
    if raw.lstrip("-").isdigit():
        return int(raw)
    return ATTRACTED_APPROVER_CHAT_ID_DEFAULT


def _md(text: str) -> str:
    """Экранирование для parse_mode=Markdown (v1): названия товаров и клиентов
    со «_» или «*» иначе ломают разметку всего сообщения."""
    for ch in ("_", "*", "`", "["):
        text = text.replace(ch, "\\" + ch)
    return text


def _md_bold(text: str) -> str:
    """Текст внутри *жирного* (Markdown v1): экранировать внутри сущности нельзя,
    «*» закрывает жирный. Звёздочку меняем на похожий «∗» (клиент
    «Розничный покупатель*** (Ирина)» 15.10.2026 сломал правку светофора)."""
    return (text or "").replace("*", "∗")


def _pcs(n: int) -> str:
    return "позиция" if n % 10 == 1 and n % 100 != 11 else \
        "позиции" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "позиций"


def attracted_owner_line(n: int, approved_at: str = "") -> str:
    """Строка по привлечённым в светофоре собственника. Текст «ждём» заменяется
    на «согласовано» в уже отправленном сообщении, поэтому оба варианта – здесь."""
    head = f"*Привлечённые:* {n} {_pcs(n)} ниже прайса"
    if approved_at:
        return f"🟢 {head} – согласовано {ATTRACTED_APPROVER_BY} в {approved_at}"
    return f"🟡 {head} – ждём {ATTRACTED_APPROVER_WHOM}"


def mark_attracted_approved_in_text(text: str, approved_at: str) -> str:
    """В уже отправленном светофоре собственника «ждём» → «согласовано в ЧЧ:ММ»."""
    pending_tail = f" – ждём {ATTRACTED_APPROVER_WHOM}"
    out = []
    for line in text.split("\n"):
        if line.startswith("🟡 *Привлечённые:*") and line.endswith(pending_tail):
            line = "🟢" + line[len("🟡"):-len(pending_tail)] + \
                f" – согласовано {ATTRACTED_APPROVER_BY} в {approved_at}"
        out.append(line)
    return "\n".join(out)


def build_attracted_buyer_text(order_name: str, client_name: str, manager_name: str,
                               items: list[dict], order_comment: str = "") -> str:
    """Сообщение закупщику: только его позиции – прайс, цена в заказе, рентабельность.
    Комментарий заказа из МС (поле «Комментарий», `description`) идёт хвостом –
    в нём менеджер объясняет, почему цена такая. У собственника его нет."""
    from datetime import datetime, timezone, timedelta
    sent_at = datetime.now(timezone(timedelta(hours=3))).strftime("%H:%M")
    client_type = (items[0].get("client_type") or "") if items else ""
    lines = [
        "🔔 *Согласование цены · привлечённые товары*",
        f"*{_md_bold(client_name)}* · заказ {_md(order_name)}" + (f" · {client_type}" if client_type else ""),
        f"👔 {_md(manager_name)} · 🕐 {sent_at}",
        "",
    ]
    for it in items:
        margin = it.get("margin_pct")
        margin_s = ("рентаб. " + f"{margin:.1f}".replace(".", ",") + "%") \
            if margin is not None else "себест. нет"
        lines.append(f"• {_md((it.get('name') or '')[:60])}")
        lines.append(
            f"   прайс {_fmt_money(it['min_price'])} ₽ · в заказе "
            f"{_fmt_money(it['order_price'])} ₽ · {margin_s}"
        )
    comment = " ".join((order_comment or "").split())
    if comment:
        lines.append("")
        lines.append(f"💬 _из заказа:_ {_md(comment[:400])}")
    return "\n".join(lines)


def _dashboard_suffix(price: dict) -> str:
    """Хвост «цена» в сводке all-green: позиции, согласованные в дашборде менеджера."""
    ids = [str(it["dashboard_id"]) for it in (price.get("dashboard_items") or [])]
    return f" (согласовано в дашборде №{', №'.join(ids)})" if ids else ""


def _late_history_line(lh: dict):
    """Строка «были просрочки > 15 дн за полгода» (compute_late_history) или None."""
    if not lh or lh.get("error") or not lh.get("count"):
        return None
    n = lh["count"]
    word = "отгрузка" if n % 10 == 1 and n % 100 != 11 else (
        "отгрузки" if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14) else "отгрузок")
    last = lh.get("last_due")
    last_s = f" · последняя со сроком {last:%d.%m}" if last else ""
    return (f"⚠️ *Были просрочки >15 дн* за полгода: {n} {word} "
            f"на {_fmt_money(lh.get('sum', 0))} ₽ · макс. {lh.get('max_days', 0)} дн{last_s}")


def _build_approval_text(
    order_name: str, order_sum: float, state_name: str,
    client_name: str, manager_name: str,
    credit: dict, contract: dict, overdue: dict, cashflow: dict, price: dict,
    site: dict, contacts: dict, upd_debt: dict = None,
    address: dict = None,
    restaurant: dict = None,
    payment_planned_date: str = "",
    reliability: dict = None,
    control: dict = None,
    notary: dict = None,
    attracted_line: str = None,
    edo: tuple = None,
    late_history: dict = None,
    group: dict = None,
) -> str:
    """
    Шаблон алерта. Порядок строк (по убыванию важности):
      шапка (клиент, долг, заказ, лимит, просрочка, оплата, менеджер) →
      Надёжность, Договор, Нотар. оговорка → ДДС, УПД, ЭДО → Сайт, Контакты, Адрес,
      Ресторан → Цена → Привлечённые (статус согласования закупщиком, если он участвует).
    all-green → одна сводная строка; иначе — строки светофора.
    """
    from datetime import datetime, timezone, timedelta
    now_msk = datetime.now(timezone(timedelta(hours=3)))
    sent_at = now_msk.strftime("%H:%M")

    if upd_debt is None:
        upd_debt = {"color": "green", "count": 0, "sum": 0}
    if address is None:
        address = {"color": "green", "addr": "", "reason": ""}
    if notary is None:
        notary = {"color": "red", "has": False}

    payment_color = "green" if payment_planned_date else "red"
    colors = [credit["color"], contract["color"], overdue["color"], cashflow["color"],
              price["color"], site["color"], contacts["color"], payment_color,
              upd_debt["color"], address["color"]]
    # «Название ресторана» (15.10.2026): пустое → 🔴 и сводка не схлопывается.
    if restaurant and not restaurant.get("skip"):
        colors.append(restaurant["color"])
    # Надёжность контрагента (ЕГРЮЛ+финансы) — отдельная строка. unknown («не
    # проверено») не рушит all_green; yellow/red — рушат, чтобы строка показалась.
    rel_color, rel_line = (None, None)
    if reliability is not None:
        from counterparty_svetofor import format_reliability_line
        rel_color, rel_line = format_reliability_line(reliability)
    all_green = all(c == "green" for c in colors) and rel_color not in ("yellow", "red")
    # ЭДО (неподписанные документы в Диадоке) — отдельная строка, красная рушит сводку.
    edo_color, edo_line, edo_chz = (tuple(edo) + (None,) * 3)[:3] if edo else (None, None, None)
    if edo_color == "red":
        all_green = False
    # Клиент из листа контроля виден ВСЕГДА: даже если все проверки зелёные,
    # схлопывать алерт в одну строку нельзя — метка ради этого и заводилась.
    if control:
        all_green = False
    # Были просрочки оплат > 15 дн за полгода — тоже видно всегда (решение 23.10.2026).
    late_line = _late_history_line(late_history)
    if late_line:
        all_green = False
    # Привлечённые ждут закупщика – это решение по заказу, сводка его бы спрятала.
    if attracted_line:
        all_green = False

    # Шапка (форма 04.11.2026): клиент и долг жирным, заказ, лимит, просрочка,
    # оплата, менеджер. Красное в шапке помечено 🔴 в начале строки.
    if credit.get("unchecked"):
        limit_s = "🟡 Лимит - не проверен: МойСклад не отдал карточку клиента"
    elif credit["color"] == "yellow":
        limit_s = "🟡 Лимит - не задан, заполните в карточке МС"
    else:
        limit_s = f"Лимит - {_fmt_money(credit['limit'])} р"
        if credit["color"] == "red":
            limit_s = f"🔴 {limit_s}, с заказом {_fmt_money(credit['effective_debt'])} р"
    if overdue["color"] == "red":
        overdue_s = (f"🔴 *Просрочка - {overdue.get('days', 0)} дн, "
                     f"{_fmt_money(overdue.get('debt', 0))} р*")
    else:
        overdue_s = "🟢 Просрочка - нет"
    payment_s = (f"Оплата - {payment_planned_date}" if payment_planned_date
                 else "🔴 Оплата - не задана")
    group_s = ""
    if group:
        from group_finance import format_group_line
        group_s = format_group_line(group) + "\n"
    header = (
        f"*{_md_bold(client_name)}*\n"
        f"*Долг - {_fmt_money(credit.get('current_debt', 0) or 0)} р*\n"
        + group_s +
        f"Заказ - {_fmt_money(order_sum)} р\n"
        f"{limit_s}\n"
        f"{overdue_s}\n"
        + (f"{late_line}\n" if late_line else "")
        + f"{payment_s}\n"
        f"👔 {manager_name} · Заказ {order_name} · 🕐 {sent_at}\n"
    )
    if control:
        note = (control.get("note") or "").strip()
        header += "⛔ *Клиент из листа контроля*" + (f" — {note}" if note else "") + "\n"
    if edo_chz:
        header += "⛔ *Честный знак клиенту с долгом по ЭДО*\n"

    if all_green:
        limit_pct = 0
        if credit.get("limit", 0) > 0:
            limit_pct = int(credit["effective_debt"] / credit["limit"] * 100)
        rel_suffix = ""
        if rel_color == "green":
            rel_suffix = " · надёжность ЕГРЮЛ"
        elif rel_color == "unknown":
            rel_suffix = " · надёжность не пров."
        # Нотар. оговорка красным не рушит сводку (это свойство договора, не сигнал
        # по заказу), но её отсутствие видно строкой-суффиксом.
        notary_suffix = " · нотар. оговорка" if notary["color"] == "green" else " · без нотар. оговорки"
        body = (
            f"\n🟢 Все проверки ОК "
            f"(лимит {limit_pct}% · договор · ДДС {cashflow.get('n_days', 0)}д · "
            f"долг {_fmt_money(credit.get('current_debt', 0))} _на {sent_at}_ · "
            f"УПД · сайт · контакты · адрес{' · ресторан' if restaurant and not restaurant.get('skip') else ''} · цена{_dashboard_suffix(price)} · оплата {payment_planned_date}"
            f"{rel_suffix}{notary_suffix})\n"
        )
        return header + body

    # Блоки через пустую строку: надёжность и договор → деньги и документы →
    # карточка клиента → цена. Лимит, просрочка и оплата – в шапке.
    lines = [""]
    if rel_line:
        lines.append(rel_line)

    # 2. Договор
    # Цвет: 🟢 подписан / 🔴 не подписан. № договора и дни отсрочки — справка,
    # на цвет не влияют (только подсказывают согласующему условия работы).
    if contract["color"] == "green":
        parts_c = ["подписан"]
        if contract.get("number"):
            parts_c.append(f"№ {contract['number']}")
        if contract.get("days", 0) > 0:
            parts_c.append(f"отсрочка {contract['days']} дн")
        else:
            parts_c.append("отсрочка не указана")
        lines.append(f"🟢 *Договор:* " + " · ".join(parts_c))
    elif contract.get("unchecked"):
        lines.append("🟡 *Договор:* не проверен – МойСклад не отдал карточку клиента")
    else:
        lines.append(f"🔴 *Договор:* не подписан")

    # 2а. Нотариальная оговорка
    # 🟢 в договоре есть условие о взыскании по исполнительной надписи нотариуса
    # (галочка в карточке МС) → долг взыскивается за ~2 недели без суда;
    # 🔴 оговорки нет → только суд. На all_green не влияет (см. выше).
    if notary["color"] == "green":
        lines.append("🟢 *Нотар. оговорка:* есть — взыскание без суда")
    elif notary.get("unchecked"):
        lines.append("🟡 *Нотар. оговорка:* не проверена")
    else:
        lines.append("🔴 *Нотар. оговорка:* нет — долг только через суд")

    lines.append("")

    # 4. ДДС
    explain = cashflow.get("explain", "")
    lines.append(f"{_icon(cashflow['color'])} *ДДС:* {explain}")

    # 4a. Долг по УПД — есть отгрузка(и) клиента в статусе «Долг по УПД» → 🔴.
    # Источник — статус отгрузки в МС (бухгалтерия ставит вручную), не payedSum.
    if upd_debt["color"] == "red":
        n = upd_debt.get("count", 0)
        word = "отгрузка" if n == 1 else "отгрузки" if 2 <= n <= 4 else "отгрузок"
        s = upd_debt.get("sum", 0) or 0
        tail = f" / {_fmt_money(s)} ₽" if s > 0 else ""
        lines.append(f"🔴 *Долг по УПД:* {n} {word}{tail}")
    elif upd_debt["color"] == "yellow":
        lines.append(f"🟡 *Долг по УПД:* не проверено")
    else:
        lines.append(f"🟢 *Долг по УПД:* нет")
    if edo_line:
        lines.append(edo_line)
    if edo_chz:
        shown = ", ".join(n[:40] for n in edo_chz[:5]) + (f" и ещё {len(edo_chz) - 5}" if len(edo_chz) > 5 else "")
        lines.append(f"⛔ *ЧЗ в заказе:* {shown} – коды не перейдут клиенту, пока он не подпишет документы")

    lines.append("")

    # 5. Сайт
    if site["color"] == "green":
        lines.append(f"🟢 *Сайт:* {site['raw_value'][:60]}")
    elif site.get("unchecked"):
        lines.append("🟡 *Сайт:* не проверен")
    else:
        lines.append(f"🔴 *Сайт:* {site.get('raw_value', '') or 'не заполнен'}")

    # 6. Контакты
    mx = contacts.get("max", "")
    tg = contacts.get("telegram", "")
    if contacts["color"] == "green":
        parts_c = []
        if contacts.get("max_valid"):
            parts_c.append(f"Max {mx}")
        if contacts.get("tg_valid"):
            parts_c.append(f"TG {tg}")
        lines.append(f"🟢 *Контакты:* " + " · ".join(parts_c))
    elif contacts.get("unchecked"):
        lines.append("🟡 *Контакты:* не проверены")
    else:
        lines.append(f"🔴 *Контакты:* Max={mx or '—'} / TG={tg or '—'}")

    # 6a. Адрес доставки — заполнен и чистый (только адрес, без телефонов/заметок)?
    # Нужно, чтобы адрес геокодился для логистики (мост МС→Wialon Logistics).
    if address["color"] == "green":
        lines.append(f"🟢 *Адрес:* {address['addr'][:60]}")
    else:
        reason = address.get("reason", "")
        if address.get("addr"):
            lines.append(f"🔴 *Адрес:* {reason} — {address['addr'][:55]}")
        else:
            lines.append(f"🔴 *Адрес:* {reason}")

    # 6b. Название ресторана из карточки контрагента — для логиста и водителя
    if restaurant and not restaurant.get("skip"):
        if restaurant["color"] == "green":
            lines.append(f"🟢 *Ресторан:* {_md(restaurant['value'][:60])}")
        elif restaurant.get("unchecked"):
            lines.append("🟡 *Ресторан:* не проверен")
        else:
            lines.append("🔴 *Ресторан:* не заполнен")

    lines.append("")

    # 7. Цена — внизу, длинный список не мешает читать остальные строки
    items = price.get("items", [])
    if items:
        n = len(items)
        lines.append(f"🔴 *Цена ниже минимальной* — {n} {'позиция' if n == 1 else 'позиций'}:")
        for it in items[:5]:
            name = (it.get("name") or "")[:48]
            dash = ""
            if it.get("dashboard_id"):
                qty = f" на {_fmt_money(it['dashboard_qty'])} кг" if it.get("dashboard_qty") else ""
                why = f", {it['dashboard_reason']}" if it.get("dashboard_reason") else ""
                dash = (f" · в дашборде согласовано {_fmt_money(it['dashboard_price'])} ₽{qty} "
                        f"(№{it['dashboard_id']}{why})")
            lines.append(
                f"   • {name}: {_fmt_money(it['order_price'])} ₽ "
                f"при минимуме {_fmt_money(it['min_price'])} ₽ "
                f"(−{it['diff_pct']:.1f}%, −{_fmt_money(it['diff_rub'])} ₽){dash}"
            )
        if n > 5:
            lines.append(f"   • … и ещё {n - 5} {'позиция' if n - 5 == 1 else 'позиций'}")
    elif price.get("unchecked"):
        lines.append(f"🟡 *Цена:* не проверена – {price['unchecked']}")
    else:
        lines.append("🟢 *Цена:* в норме")
    for it in (price.get("dashboard_items") or [])[:5]:
        name = (it.get("name") or "")[:48]
        lines.append(f"✅ *Согласовано в дашборде* (№{it['dashboard_id']}): {name} – "
                     f"{_fmt_money(it['order_price'])} ₽ при прайсе {_fmt_money(it['min_price'])} ₽")

    if attracted_line:
        lines.append(attracted_line)

    return header + "\n".join(lines)


def build_manager_fix_text(
    order_name: str, client_name: str,
    contract: dict, overdue: dict, contacts: dict,
    upd_debt: dict, site: dict, address: dict, restaurant: dict = None,
) -> str | None:
    """Менеджеру – что исправить по красным пунктам светофора (решение 08.10.2026).
    Только 🔴 из шести пунктов: Договор, Просрочка, Контакты, Долг по УПД, Сайт,
    Адрес. Жёлтое («не проверено») не шлём – это сбой проверки, не ошибка менеджера.
    Нет красных – None, сообщение не уходит. Текст без Markdown: имена клиентов и
    адреса бывают с _ и *, которые ломают разметку."""
    fixes = []
    if contract.get("color") == "red":
        fixes.append("Договор не подписан – подпишите договор с клиентом и поставьте "
                     "галочку «Договор подписан» в карточке контрагента МС.")
    if overdue.get("color") == "red":
        fixes.append(f"Просрочка {overdue.get('days', 0)} дн / "
                     f"{_fmt_money(overdue.get('debt', 0))} ₽ – добейтесь оплаты "
                     f"просроченного долга до отгрузки.")
    if contacts.get("color") == "red":
        fixes.append("Контакты – заполните в карточке контрагента Max (телефон, 11 цифр) "
                     "или Telegram (@ник).")
    if upd_debt.get("color") == "red":
        n = upd_debt.get("count", 0)
        word = "отгрузке" if n == 1 else "отгрузкам"
        fixes.append(f"Долг по УПД – верните подписанные УПД по {n} {word}.")
    if site.get("color") == "red":
        fixes.append("Сайт – заполните поле «Сайт» в карточке контрагента.")
    if (restaurant or {}).get("color") == "red":
        fixes.append("Ресторан – заполните поле «Название ресторана» в карточке "
                     "контрагента, по нему логист и водитель находят точку.")
    if address.get("color") == "red":
        if address.get("addr"):
            fixes.append("Адрес – в «Адресе доставки» заказа оставьте только адрес, "
                         "телефоны и заметки перенесите в комментарий.")
        else:
            fixes.append("Адрес – заполните «Адрес доставки» в заказе.")
    if not fixes:
        return None
    body = "\n".join(f"{i}. {f}" for i, f in enumerate(fixes, 1))
    return (f"Заказ {order_name} · {client_name} – на согласовании.\n"
            f"Надо исправить:\n{body}")


def approval_keyboard(alert_id: int, with_ok: bool = True):
    """Кнопки светофора. with_ok=False – собственник уже согласовал, ждём закупщика
    (отклонить при этом всё ещё можно)."""
    from telegram import InlineKeyboardButton, InlineKeyboardMarkup
    top = []
    if with_ok:
        top.append(InlineKeyboardButton("✅ Согласовано", callback_data=f"appr_ok|{alert_id}"))
    top.append(InlineKeyboardButton("❌ Не согл. информация", callback_data=f"appr_rej_info|{alert_id}"))
    return InlineKeyboardMarkup([top, [
        InlineKeyboardButton("❌ Не согл. цена", callback_data=f"appr_rej_price|{alert_id}"),
        InlineKeyboardButton("❌ Не согл. оплата", callback_data=f"appr_rej_pay|{alert_id}"),
    ]])


# Заказ, по которому проверка уже идёт → True = за время прогона пришла ещё правка.
# Правки заказа шлют вебхук за вебхуком; параллельные прогоны толкаются в МС
# и не укладываются в сроки проверок (05273, 09.11.2026: 5 прогонов за 20 с).
_approval_running: dict[str, bool] = {}


async def check_approval_needed(order_href: str, bot, db):
    """Один прогон на заказ за раз: пришёл вебхук во время прогона – после него
    будет ровно один повтор со свежими данными."""
    if order_href in _approval_running:
        _approval_running[order_href] = True
        logger.info(f"check_approval_needed: уже идёт по {order_href.rsplit('/', 1)[-1]} – повтор после")
        return
    _approval_running[order_href] = False
    try:
        while True:
            await _check_approval_needed_once(order_href, bot, db)
            if not _approval_running.get(order_href):
                break
            _approval_running[order_href] = False
    finally:
        _approval_running.pop(order_href, None)


async def _check_approval_needed_once(order_href: str, bot, db):
    """
    Объединённый алерт согласующим (OWNER + Маланчук, env APPROVERS_CHAT_IDS) при
    попадании заказа в статус «На согласовании» или «ЗА ЛИМИТОМ».
    Дедуп — атомарный INSERT с UNIQUE(order_id, sum_hash) в pending_approval_alerts.
    """
    try:
        import asyncio
        import aiohttp
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup
        from moysklad import (
            get_headers, MS_BASE,
            load_counterparty_attrs,
            compute_credit_color, compute_contract_color, compute_notary_color,
            compute_overdue_color, compute_cashflow_color,
            compute_price_color,
            compute_site_color, compute_contacts_color, compute_restaurant_color,
            compute_upd_debt_color, compute_address_color,
            compute_late_history,
        )

        # 1. Загружаем заказ с атрибутами и расширениями
        async with aiohttp.ClientSession() as session:
            async with session.get(
                order_href, headers=get_headers(),
                params={"expand": "agent,state,owner,attributes"}
            ) as r:
                if r.status != 200:
                    logger.warning(f"check_approval_needed: GET order {r.status}")
                    return
                order = await r.json()

        state = order.get("state") or {}
        state_id = state.get("meta", {}).get("href", "").split("/")[-1]
        if state_id not in (MS_STATE_ON_APPROVAL, MS_STATE_OVER_LIMIT):
            return

        state_name = state.get("name", "?")
        order_id = order_href.split("/")[-1].split("?")[0]
        order_name = order.get("name", "")
        order_sum = (order.get("sum", 0) or 0) / 100
        agent = order.get("agent") or {}
        agent_name = agent.get("name", "")
        agent_id = agent.get("id") or agent.get("meta", {}).get("href", "").split("/")[-1]
        owner = order.get("owner") or {}
        manager_name = owner.get("name", "не указан")

        if not agent_id:
            logger.warning(f"check_approval_needed: agent_id пустой для {order_name}")
            return

        logger.info(
            f"check_approval_needed: {order_name} ({state_name}) клиент={agent_name} "
            f"менеджер={manager_name} sum={order_sum:,.0f}"
        )

        # 2. Атрибуты counterparty (1 GET, передаётся в 3 sync helper'а)
        cp_attrs = await load_counterparty_attrs(agent_id)

        # 2a. Надёжность контрагента (ЕГРЮЛ+финансы по ИНН) — мягкая деградация:
        # при таймауте/ошибке reliability=None → блок «не проверено», алерт уходит как обычно.
        reliability = None
        cp_inn = (cp_attrs.get("inn") or "").strip()
        if cp_inn:
            try:
                from counterparty_svetofor import check_counterparty
                reliability = await asyncio.wait_for(
                    check_counterparty(cp_inn, save=True), timeout=15)
            except Exception as e:
                logger.warning(f"check_approval_needed: надёжность {cp_inn} → {e}")

        # 2a'. ЭДО: неподписанные документы клиента в Диадоке (снимок в БД, план
        # 2026-10-15-чз-эдо-неподписанные-документы). Ошибка — строку не показываем.
        edo = None
        if cp_inn:
            try:
                from edo_unsigned import client_debt, format_line, chz_positions
                edo = format_line(client_debt(cp_inn))
                # долг по ЭДО + маркируемый товар в заказе → отдельная пометка
                if edo[0] == "red":
                    try:
                        names = await asyncio.wait_for(chz_positions(order_href), timeout=25)
                        edo = (*edo, names or None)
                    except Exception as e:
                        logger.warning(f"check_approval_needed: ЧЗ-позиции {order_name} → {e!r}")
            except Exception as e:
                logger.warning(f"check_approval_needed: ЭДО {cp_inn} → {e!r}")

        # 2b. Лист контроля дебиторки (план 2026-09-09) — одно чтение по PK.
        # Ошибка БД не должна ронять алерт: без метки он всё равно полезен.
        control = None
        try:
            control = db.is_in_control_list(agent_id)
        except Exception as e:
            logger.warning(f"check_approval_needed: лист контроля {agent_id} → {e}")
        if control:
            logger.info(f"check_approval_needed: {agent_name} — в листе контроля")

        # 3. Параллельно: cashflow, overdue, price, upd_debt. Срок у каждой проверки свой:
        # медленная не обнуляет остальные (раньше общий 20 с гасил все пять разом).
        async def _limited(coro, what):
            try:
                return await asyncio.wait_for(coro, timeout=30.0)
            except asyncio.TimeoutError:
                logger.warning(f"check_approval_needed: timeout {what} для {order_name}")
                return None

        cashflow, overdue, price, upd_debt, late_history = await asyncio.gather(
            _limited(compute_cashflow_color(agent_id), "ДДС"),
            _limited(compute_overdue_color(agent_id), "просрочка"),
            _limited(compute_price_color(order_href), "цена"),
            _limited(compute_upd_debt_color(agent_id), "УПД"),
            # Карточка не прочиталась – срок отсрочки неизвестен, со сроком 0 история
            # врёт (18.11.2026: 2–3 дн просрочки показались как 17)
            (_limited(compute_late_history(agent_id, int(cp_attrs.get("days_delay") or 0)),
                      "история") if not cp_attrs.get("_error") else asyncio.sleep(0)),
            return_exceptions=True,
        )
        if isinstance(late_history, Exception):
            logger.warning(f"check_approval_needed: история просрочек → {late_history!r}")
            late_history = None

        # 3a. У клиента несколько карточек МС с одним ИНН («Печи»): долг, просрочка,
        # история и ДДС – по всем карточкам вместе (план 2026-12-14). Не посчиталось –
        # остаются цифры одной карточки с пометкой об этом в шапке.
        group = None
        try:
            from group_finance import compute_group_finance, group_agent_ids
            grp_ids = group_agent_ids(db, agent_id)
            if grp_ids:
                group = {"failed": True}
                group = await asyncio.wait_for(
                    compute_group_finance(grp_ids), timeout=60.0) or group
        except Exception as e:
            logger.warning(f"check_approval_needed: группа карточек {agent_id} → {e!r}")
        if group and not group.get("failed"):
            cashflow, overdue = group["cashflow"], group["overdue"]
            late_history = group["late_history"]

        # Нормализуем результаты (Exception/None → yellow с пометкой)
        def _norm(v, default):
            if isinstance(v, Exception) or v is None:
                logger.warning(f"check_approval_needed: helper failed → {v!r}")
                return default
            return v

        cashflow = _norm(cashflow, {"color": "yellow", "n_days": None, "explain": "?",
                                    "payments_sum": 0, "current_debt": 0.0})
        overdue = _norm(overdue, {"color": "yellow", "days": 0, "debt": 0})
        price = _norm(price, {"color": "yellow", "items": [], "unchecked": "проверка не ответила"})
        upd_debt = _norm(upd_debt, {"color": "yellow", "count": 0, "sum": 0})

        # Цены, которые собственник уже согласовал в дашборде менеджера («ЗАПРОС ЦЕНЫ»):
        # такие позиции не красят блок цены, а идут пометкой «согласовано в дашборде».
        try:
            from price_requests import apply_dashboard_approvals
            price = apply_dashboard_approvals(price, order_name)
        except Exception as e:
            logger.warning(f"check_approval_needed: согласования из дашборда → {e!r}")

        # Привлечённые ниже прайса → на согласование закупщику. Если закупщик
        # выключен (env) – они идут собственнику общим списком, как раньше.
        attracted_items = price.get("attracted_items") or []
        buyer_chat_id = _attracted_approver_chat_id() if attracted_items else None

        def _merge_attracted(p: dict) -> dict:
            merged = list(p.get("items") or []) + list(p.get("attracted_items") or [])
            return {**p, "items": merged, "attracted_items": [],
                    "color": "red" if merged else p.get("color", "green")}

        if attracted_items and not buyer_chat_id:
            price = _merge_attracted(price)

        # 4. Sync helper'ы.
        # current_debt берём из /report (cashflow), а НЕ из overdue.debt — overdue
        # отдаёт только просроченную часть, а для лимита нужна вся текущая дебиторка.
        current_debt = cashflow.get("current_debt", 0) or 0
        credit = compute_credit_color(cp_attrs, current_debt=current_debt, order_sum=order_sum)
        contract = compute_contract_color(cp_attrs)
        notary = compute_notary_color(cp_attrs)
        site = compute_site_color(cp_attrs)
        restaurant = compute_restaurant_color(cp_attrs, agent_name)
        contacts = compute_contacts_color(cp_attrs)
        if cp_attrs.get("_error"):
            # МС не отдал карточку клиента – эти пункты не проверены, а не красные
            un = {"color": "yellow", "unchecked": True}
            credit = {**credit, **un}
            contract, notary, site, contacts = dict(un), dict(un), dict(un), dict(un)
            restaurant = {**un, "skip": restaurant.get("skip", False), "value": ""}
        address = compute_address_color(order.get("shipmentAddress"))

        # 5. Сборка текста + colors_json для confirmation flow
        colors_json = {
            "credit": credit["color"],
            "contract": contract["color"],
            "notary": notary["color"],
            "overdue": overdue["color"],
            "cashflow": cashflow["color"],
            "price": price["color"],
            "site": site["color"],
            "restaurant": restaurant["color"],
            "contacts": contacts["color"],
            "upd_debt": upd_debt["color"],
            "address": address["color"],
            "reliability": (reliability or {}).get("color", "unknown"),
            "attracted": "pending" if buyer_chat_id else "none",
            "edo": (edo or (None, None))[0] or "none",
            "edo_chz": "yes" if edo and len(edo) > 2 and edo[2] else "no",
            "late_history": (late_history or {}).get("count", 0) if not (late_history or {}).get("error") else "error",
        }
        # Дата планируемой оплаты — то что выставил webhook-autofill за 60с до
        # этого алерта. Берём из attributes заказа, форматируем DD.MM.YYYY.
        ppm_str = ""
        for a in order.get("attributes", []) or []:
            if a.get("name") == "Дата планируемой оплаты":
                v = a.get("value")
                if v:
                    try:
                        from datetime import datetime as _dt
                        ppm_str = _dt.strptime(str(v)[:19], "%Y-%m-%d %H:%M:%S").strftime("%d.%m.%Y")
                    except Exception:
                        ppm_str = str(v)[:10]
                break

        def _render(price_block: dict, attracted_line: str = None) -> str:
            return _build_approval_text(
                order_name=order_name, order_sum=order_sum, state_name=state_name,
                client_name=agent_name, manager_name=manager_name,
                credit=credit, contract=contract, notary=notary, overdue=overdue, cashflow=cashflow,
                price=price_block, site=site, contacts=contacts, upd_debt=upd_debt,
                address=address, restaurant=restaurant,
                payment_planned_date=ppm_str,
                reliability=reliability,
                control=control,
                attracted_line=attracted_line,
                edo=edo,
                late_history=late_history,
                group=group,
            )

        alert_text = _render(
            price, attracted_owner_line(len(attracted_items)) if buyer_chat_id else None)

        # 6. Дедуп: sum_hash = округлённая сумма в ₽
        sum_hash = round(order_sum)

        # Резолвим manager_user_id (для callback `appr_comment`).
        # 1) Primary — захардкоженный маппинг PDZ_MANAGER_TG_IDS (lowercased
        #    фамилия → tg user_id). Тот же фикс, что в PDZ-flow (коммит 49bb318):
        #    db.get_manager_chat_id спотыкается о невидимые символы и
        #    регистр в /managers.
        # 2) Fallback — db.get_manager_chat_id (вдруг новый менеджер не
        #    проставлен в PDZ_MANAGER_TG_IDS, но засинкан в managers).
        from moysklad import PDZ_MANAGER_TG_IDS
        mgr_user_id = 0
        if manager_name:
            for part in manager_name.split():
                key = part.lower().strip(".,").rstrip()
                if key in PDZ_MANAGER_TG_IDS:
                    mgr_user_id = PDZ_MANAGER_TG_IDS[key]
                    break
            if not mgr_user_id:
                for part in manager_name.split():
                    cid = db.get_manager_chat_id(part)
                    if cid:
                        mgr_user_id = cid
                        break
        if not mgr_user_id and manager_name:
            logger.warning(
                f"check_approval_needed: не нашёл tg_id для менеджера "
                f"'{manager_name}' (ни в PDZ_MANAGER_TG_IDS, ни в /managers). "
                f"Reply-flow по этому заказу работать не будет."
            )

        # 7. Атомарная вставка с дедупом
        alert_id = db.try_insert_approval_alert(
            order_id=order_id, sum_hash=sum_hash,
            alert_text=alert_text, colors_json=colors_json,
            order_name=order_name, client_name=agent_name,
            manager_name=manager_name, manager_user_id=mgr_user_id,
        )
        if alert_id is None:
            logger.info(f"check_approval_needed: дедуп — {order_name} (sum_hash={sum_hash}) уже алертили")
            return

        logger.info(f"check_approval_needed: alert_id={alert_id} для {order_name}")

        # 7a. Привлечённые – закупщику, до собственника: если сообщение ему не
        # ушло, собственник должен получить их общим списком, а не «ждём», которое
        # никто не закроет (заказ повис бы навсегда).
        if buyer_chat_id:
            buyer_text = build_attracted_buyer_text(
                order_name, agent_name, manager_name, attracted_items,
                order_comment=order.get("description") or "")
            buyer_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Согласовать", callback_data=f"appr_buyer|{alert_id}"),
            ]])
            try:
                bmsg = await bot.send_message(
                    chat_id=buyer_chat_id, text=buyer_text,
                    parse_mode="Markdown", reply_markup=buyer_kb,
                )
                db.set_approval_buyer(alert_id, buyer_chat_id, bmsg.message_id, buyer_text)
                logger.info(f"check_approval_needed: {order_name} – "
                            f"{len(attracted_items)} привлечённых закупщику {buyer_chat_id}")
            except Exception as e:
                logger.error(f"check_approval_needed: закупщику {buyer_chat_id} не ушло ({e}) – "
                             f"привлечённые {order_name} собственнику общим списком")
                alert_text = _render(_merge_attracted(price))
                db.set_approval_alert_text(alert_id, alert_text)

        # Новый заход на согласование – следующее отклонение снова пингует менеджера.
        db.reset_not_agreed_claims(order_id)

        # 8. Клавиатура + fan-out
        keyboard = approval_keyboard(alert_id)

        approvers = _parse_approvers_chat_ids()
        if not approvers:
            logger.error("check_approval_needed: APPROVERS_CHAT_IDS / OWNER_CHAT_ID не задан")
            return

        # message_id нужны, чтобы потом обновить строку «Привлечённые» у каждого.
        owner_msgs = []
        for chat_id in approvers:
            try:
                m = await bot.send_message(
                    chat_id=chat_id, text=alert_text,
                    parse_mode="Markdown", reply_markup=keyboard
                )
                owner_msgs.append([chat_id, m.message_id])
            except Exception as e:
                logger.error(f"check_approval_needed: send to {chat_id} failed: {e}")
        if owner_msgs:
            try:
                db.set_approval_owner_messages(alert_id, owner_msgs)
            except Exception as e:
                logger.warning(f"check_approval_needed: owner_messages {alert_id} → {e}")

        # 9. Параллельно менеджеру – что исправить по красным пунктам. Повтор
        # гасит тот же дедуп alert_id выше: одно сообщение на заход заказа.
        fix_text = build_manager_fix_text(
            order_name, agent_name, contract, overdue, contacts,
            upd_debt, site, address, restaurant)
        if fix_text and mgr_user_id:
            try:
                await bot.send_message(chat_id=mgr_user_id, text=fix_text)
                logger.info(f"check_approval_needed: {order_name} – что исправить → "
                            f"менеджеру {manager_name} ({mgr_user_id})")
            except Exception as e:
                logger.warning(f"check_approval_needed: менеджеру {mgr_user_id} "
                               f"не ушло ({e})")

    except Exception as e:
        logger.error(f"notifier.check_approval_needed: {e}", exc_info=True)


# ────────────────────────────────────────────────────────────────────────────
# Алерт «отгрузка создана не на основании заказа» → группа «Склад».
#
# МойСклад снимает резерв заказа ТОЛЬКО когда растёт positions.shipped, то есть
# только при отгрузке, созданной из заказа. Отдельный документ списывает остаток,
# но резерв остаётся навсегда — «Доступно» уходит в минус, менеджеры видят
# несуществующий дефицит (разбор 19.08.2026: 490 кг мёртвого резерва).
# План: 2026-08-19-алерт-отгрузка-без-заказа.md
# ────────────────────────────────────────────────────────────────────────────

# Группа «Склад» — chat_id из памяти reference_f2b_telegram_chat_ids (бот в ней
# с 16.07.2026, получатель PDF-реестров и листа загрузки).
WAREHOUSE_GROUP_CHAT_ID = -4750423130

# Окно свежести: берём отгрузки, созданные за последние N минут. Джоба ходит
# каждые 10 мин, окно 20 — перекрытие на случай пропуска прогона. Повторы гасит
# атомарный claim demand_no_order_notifications.
DEMAND_NO_ORDER_WINDOW_MIN = 20


def _warehouse_chat_id() -> int:
    """Куда шлём: WAREHOUSE_CHAT_ID (env) → константа группы «Склад»."""
    raw = os.getenv("WAREHOUSE_CHAT_ID", "").strip()
    if raw.lstrip("-").isdigit():
        return int(raw)
    return WAREHOUSE_GROUP_CHAT_ID


async def _candidate_orders_for_agent(agent_href: str, headers: dict) -> list:
    """Заказы этого контрагента с плановой отгрузкой ±3 дня — подсказка складу.

    Что именно надо было взять основанием, бот не знает; отдаёт короткий список,
    решение за кладовщиком.
    """
    from datetime import timedelta
    import aiohttp
    if not agent_href:
        return []
    lo = (_now_msk_naive() - timedelta(days=3)).strftime("%Y-%m-%d 00:00:00")
    hi = (_now_msk_naive() + timedelta(days=3)).strftime("%Y-%m-%d 23:59:59")
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder",
                headers=headers,
                params={
                    "filter": (
                        f"agent={agent_href};"
                        f"deliveryPlannedMoment>={lo};deliveryPlannedMoment<={hi}"
                    ),
                    "expand": "state",
                    "limit": 5,
                    "order": "deliveryPlannedMoment,asc",
                },
            ) as r:
                if r.status != 200:
                    return []
                data = await r.json()
    except Exception as e:
        logger.warning(f"_candidate_orders_for_agent: {e}")
        return []
    out = []
    for o in data.get("rows", []) or []:
        out.append({
            "name": o.get("name", ""),
            "state": (o.get("state") or {}).get("name", ""),
            "date": (o.get("deliveryPlannedMoment") or "")[:10],
        })
    return out


# Типы позиций, которые вообще могут держать резерв. Отгрузки, где только
# услуги (авиаперевозка, терминальная обработка, ветконтроль — коды 800xx),
# резерв не трогают и заказом не оформляются: по ним молчим (собственник,
# 19.08.2026, после первых двух алертов по 03287/03288 ГК Фугу).
GOODS_ASSORTMENT_TYPES = {"product", "variant", "bundle", "consignment"}


async def _demand_has_goods(demand_id: str, headers: dict) -> bool:
    """Есть ли в отгрузке хоть одна товарная позиция (не только услуги).

    При недоступности позиций возвращает True — лучше лишний алерт, чем
    пропущенная отгрузка мимо заказа.
    """
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/demand/{demand_id}/positions",
                headers=headers,
                params={"expand": "assortment", "limit": 100},
            ) as r:
                if r.status != 200:
                    logger.warning(f"_demand_has_goods({demand_id}): {r.status}")
                    return True
                data = await r.json()
    except Exception as e:
        logger.warning(f"_demand_has_goods({demand_id}): {e}")
        return True
    for pos in data.get("rows", []) or []:
        a_type = ((pos.get("assortment") or {}).get("meta") or {}).get("type", "")
        if a_type in GOODS_ASSORTMENT_TYPES:
            return True
    return False


async def _send_demand_no_order_alert(bot, *, demand_id: str, demand_name: str,
                                      agent_name: str, owner_name: str,
                                      store_name: str, total: float,
                                      moment, candidates: list):
    """Сообщение в группу «Склад». Только HTML с экранированием — имена товаров
    и контрагентов из МС ломают Markdown (см. память по алертам PRO)."""
    import html as _html

    chat_id = _warehouse_chat_id()
    if not chat_id:
        logger.error("demand_no_order: некому слать (нет WAREHOUSE_CHAT_ID)")
        return

    def h(v) -> str:
        return _html.escape(str(v), quote=False)

    url = f"https://online.moysklad.ru/app/#demand/edit?id={demand_id}"
    sum_str = f"{total:,.0f}".replace(",", " ")
    lines = [
        "⚠️ Отгрузка создана не на основании заказа",
        "",
        f"📄 Отгрузка <a href=\"{url}\">{h(demand_name)}</a> · {moment.strftime('%H:%M')}",
        f"🏢 {h(agent_name)}",
        f"🏬 {h(store_name)} · {sum_str} ₽",
        f"🧍 Оформил: {h(owner_name)}",
        "",
        "Если это отгрузка по заказу — переделайте её из карточки заказа:",
        "иначе резерв не снимется и «Доступно» уйдёт в минус.",
    ]
    if candidates:
        lines.append("")
        lines.append("Подходящие заказы клиента:")
        for c in candidates:
            lines.append(f"• {h(c['name'])} · {h(c['state'])} · отгрузка {h(c['date'])}")
    text = "\n".join(lines)
    try:
        await bot.send_message(
            chat_id=chat_id, text=text, parse_mode="HTML",
            disable_web_page_preview=True,
        )
        logger.info(f"demand_no_order: {demand_name} ({agent_name}) → Склад")
    except Exception as e:
        logger.error(f"demand_no_order: отправка упала для {demand_name}: {e}", exc_info=True)


async def sweep_demands_without_order(bot, db):
    """Свежие отгрузки без привязки к заказу → предупреждение в группу «Склад».

    Вебхуков на demand у нас нет, а вебхуки МС теряются окнами по 30+ минут,
    поэтому детект — периодический скан по created. Дедуп — атомарный claim
    demand_no_order_notifications (одна отгрузка = один алерт навсегда).
    """
    try:
        from moysklad import get_headers
        from datetime import timedelta
        import aiohttp

        headers = get_headers()
        since = (_now_msk_naive() - timedelta(minutes=DEMAND_NO_ORDER_WINDOW_MIN)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/demand",
                headers=headers,
                params={
                    "filter": f"created>={since}",
                    "expand": "agent,store,owner",
                    "limit": 50,
                    "order": "created,desc",
                },
            ) as r:
                if r.status != 200:
                    body = await r.text()
                    logger.warning(f"sweep_demands_without_order: список {r.status}: {body[:200]}")
                    return
                data = await r.json()

        sent = 0
        for d in data.get("rows", []) or []:
            if d.get("customerOrder"):
                continue
            demand_id = d.get("id") or ""
            if not demand_id:
                continue
            # Только услуги (логистика ГК Фугу и т.п.) — резерва не держат, молчим.
            if not await _demand_has_goods(demand_id, headers):
                logger.info(f"demand_no_order: {d.get('name')} — только услуги, пропуск")
                continue
            if not db.try_claim_demand_no_order(demand_id):
                continue

            agent = d.get("agent") or {}
            moment = _parse_ms_moment(d.get("moment", "")) or _now_msk_naive()
            candidates = await _candidate_orders_for_agent(
                (agent.get("meta") or {}).get("href", "").split("?")[0], headers
            )
            await _send_demand_no_order_alert(
                bot,
                demand_id=demand_id,
                demand_name=d.get("name", demand_id),
                agent_name=agent.get("name", "—"),
                owner_name=(d.get("owner") or {}).get("name", "—"),
                store_name=(d.get("store") or {}).get("name", "—"),
                total=(d.get("sum") or 0) / 100,
                moment=moment,
                candidates=candidates,
            )
            sent += 1

        if sent:
            logger.info(f"sweep_demands_without_order: отправлено {sent}")
    except Exception as e:
        logger.error(f"sweep_demands_without_order: {e}", exc_info=True)
