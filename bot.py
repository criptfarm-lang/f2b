"""
F2B PRO — Telegram Bot
Ассистент отдела продаж: фото, прайсы, задачи
"""

import asyncio
import functools
import logging
import os
import re
import time as _time
from datetime import datetime

from telegram import Update, Message, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application,
    ApplicationHandlerStop,
    ExtBot,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    TypeHandler,
    ContextTypes,
    BusinessConnectionHandler,
    filters,
)
from telegram.error import TimedOut, NetworkError, BadRequest
from telegram.request import HTTPXRequest

from database import Database
from notifier import check_order_agreed  # рассылка при согласовании — не трогать!
from notifier import check_bulk_production_order  # алерт «крупный заказ готовой продукции»
from notifier import check_order_not_agreed  # пинг менеджеру: НЕ СОГЛ. ЦЕНА / ОПЛАТА
from scheduler import setup_scheduler, get_group_chat_id, pdz_catch_up_missed_jobs
from claude_ai import dispatch, smart_answer, parse_product_query
from amocrm import check_connection as amo_check  # оставляем для совместимости
from amo_alarms import (
    handle_amo_webhook,
    handle_take_callback,
    handle_amo_link_callback,
    cmd_myamoid,
    cmd_amo_setup,
)
from moysklad import (search_products, search_products_filtered, get_price_list, format_products,
    format_price_list, get_product_image, download_image, get_image_download_url,
    get_counterparty_balance, get_all_debtors, format_debtors_ms, format_counterparty_balance,
    find_counterparty_info, format_counterparty_info,
    get_debtors_by_tag, get_clients_by_tag, resolve_tag,
    format_debtors_by_tag, format_clients_by_tag,
    get_overdue_demands, format_overdue_demands, format_overdue_summary,
    format_reminders_for_manager, format_debt_reminder, fmt_money,
    list_employees, invalidate_employees_cache)
from claude_ai import parse_task_draft

# ─── Владелец бота — TG-id, гейтит админские команды и адрес утренних сводок ─
_owner_chat_id_raw = os.getenv("OWNER_CHAT_ID")
if not _owner_chat_id_raw:
    raise RuntimeError(
        "OWNER_CHAT_ID env not set. "
        "Задай числовой Telegram-id владельца в Railway → Variables."
    )
OWNER_CHAT_ID = int(_owner_chat_id_raw)

# ─── Партнёр — TG-id, второй руководитель (декоратор leads_only) ────────────
_partner_chat_id_raw = os.getenv("PARTNER_CHAT_ID")
if not _partner_chat_id_raw:
    raise RuntimeError(
        "PARTNER_CHAT_ID env not set. "
        "Задай TG-id партнёра (Александр) в Railway → Variables."
    )
PARTNER_CHAT_ID = int(_partner_chat_id_raw)

# ─── Словарь сотрудников — варианты имён и склонений ─────────────────────────
EMPLOYEES = {
    "Белякова Александра": [
        "александра", "александры", "александре", "александру",
        "белякова", "беляковой", "белякову",
        "саша", "саши", "саше", "сашу",
    ],
    "Ирина Дьяченко": [
        "ирина", "ирины", "ирине", "ирину", "ириной",
        "дьяченко",
    ],
    "Инесса Скляр": [
        "инесса", "инессы", "инессе", "инессу", "инессой",
        "скляр",
    ],
    "Маланчук Александр": [
        "маланчук", "маланчука", "маланчуку",
    ],
    "Карина Баласанян": [
        "карина", "карины", "карине", "карину", "кариной",
        "баласанян",
    ],
    "Руслан Белов": [
        "руслан", "руслана", "руслану", "русланом",
        "белов", "белова", "белову", "беловым",
    ],
    "Денис Коликов": [
        "денис", "дениса", "денису", "денисом",
        "коликов", "коликова", "коликову",
    ],
}

# Менеджеры отдела продаж — "всем менеджерам"
MOP_MANAGERS = [
    "Карина Баласанян",
    "Руслан Белов",
    "Инесса Скляр",
    "Ирина Дьяченко",
    "Денис Коликов",
]

def find_employee(query: str) -> str | None:
    """Ищет сотрудника по любому варианту имени/фамилии в запросе."""
    query_lower = query.lower()
    # Сначала ищем точное совпадение слова
    for full_name, variants in EMPLOYEES.items():
        for variant in variants:
            # Проверяем что вариант встречается как отдельное слово
            import re as _re
            if _re.search(r"\b" + _re.escape(variant) + r"\b", query_lower):
                return full_name
    return None

# ─── Логирование ────────────────────────────────────────────────────────────
logging.basicConfig(
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# ─── Ответ на нажатие кнопки не должен обрывать обработчик ──────────────────
# query.answer() только убирает «часики» у кнопки. Когда Telegram отвечает
# таймаутом или «Query is too old», исключение обрывало весь обработчик: статус
# «Согласован» в МС не ставился, кнопка «не прожималась» (14.10.2026, ~40 обрывов
# за 11–14.10). Глушим здесь – для всех кнопок бота сразу.
from telegram import CallbackQuery as _CallbackQuery
from telegram.error import TelegramError as _TelegramError
_orig_cq_answer = _CallbackQuery.answer


async def _safe_cq_answer(self, *args, **kwargs):
    try:
        return await _orig_cq_answer(self, *args, **kwargs)
    except _TelegramError as e:
        logger.warning(f"query.answer проигнорирован ({(self.data or '')[:40]}): {e}")
        return False


_CallbackQuery.answer = _safe_cq_answer

# ─── Квиз — URL сервиса викторины ────────────────────────────────────────────
QUIZ_BASE_URL = os.getenv("QUIZ_BASE_URL", "")  # https://викторина-xxxx.up.railway.app

# ─── Инициализация БД ────────────────────────────────────────────────────────
db = Database()
try:
    db.start_gate_init()  # вход в бот по паролю (17.12.2026)
except Exception as _e:
    logging.getLogger(__name__).error(f"start_gate_init: {_e}")

# ─── Определяем обращение к боту ─────────────────────────────────────────────
BOT_TRIGGERS = ["эф,", "эф ", "бот,", "бот ", "@эф", "bot,", "bot ", "@f2b_assistant_bot", "@f2b_assistant"]

def is_bot_addressed(text: str) -> bool:
    """Проверяет, обращаются ли к боту."""
    if not text:
        return False
    text_lower = text.lower().strip()
    # Реагируем на обращение в начале или @mention в любом месте
    if any(text_lower.startswith(t) for t in BOT_TRIGGERS):
        return True
    # @mention может быть в любом месте сообщения
    if "@f2b_assistant" in text_lower or "эф," in text_lower or text_lower.startswith("эф "):
        return True
    return False

def clean_query(text: str) -> str:
    """Убирает обращение к боту из текста."""
    text_lower = text.lower()
    for trigger in BOT_TRIGGERS:
        if text_lower.startswith(trigger):
            return text[len(trigger):].strip()
    return text.strip()

# ─── Команды ─────────────────────────────────────────────────────────────────

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat_id = update.effective_chat.id
    # Блокировка (уволенные) раньше закрывала только свободный текст — /start отдавал
    # меню как ни в чём не бывало. Закрываем и вход в меню (собственник, 2026-08-04).
    _drv_invite = bool(context.args and context.args[0].startswith("drv_"))
    if user and db.is_user_blocked(user.id) and not _drv_invite:  # приглашение логиста снимает блок
        await update.message.reply_text("⛔ Доступ ограничен. Обратитесь к руководителю.")
        return
    # Личная ссылка водителя из «Развозки» (17.12.2026): /start drv_<код>.
    if user and chat_id == user.id and context.args and context.args[0].startswith("drv_"):
        import driver_invite
        res = driver_invite.bind(db, context.args[0][4:], user)
        if not res:
            await update.message.reply_text(
                "Ссылка устарела или уже использована. Попросите логиста прислать новую.")
            return
        import driver_checklist as _dc
        await update.message.reply_text(
            f"👋 {res['fio']}, вы подключены как водитель машины.\n"
            "Рейс и реестр развоза – в меню ниже. Команды: /рейс, /реестр.",
            reply_markup=_dc.driver_menu_keyboard())
        try:
            await context.bot.send_message(
                int(os.getenv("LOGIST_CHAT_ID", "1296942948")),
                f"✅ Водитель {res['fio']} (@{user.username or user.id}) подключился к боту "
                f"и привязан к машине {__import__('route_registry').unit_title(res['unit_id'])}.")
        except Exception as e:
            logger.warning(f"driver_invite: уведомление логисту не ушло: {e}")
        return
    # Вход по паролю (17.12.2026): посторонний без пароля в бот не попадает.
    if user and chat_id == user.id:
        import driver_checklist as _dc
        known = db.is_start_ok(user.id) or _dc.is_registered_driver(user.id)
        if not known:
            pwd = db.start_password()
            given = (context.args[0] if context.args else "").strip()
            if not pwd or given != pwd:
                logger.warning(f"cmd_start: отказ без пароля chat_id={chat_id} "
                               f"name={user.full_name} username={user.username}")
                await update.message.reply_text(
                    "Бот только для сотрудников F2B. Вход: /start пароль – пароль у руководителя.")
                return
            db.set_start_ok(user.id, user.full_name)
            logger.info(f"cmd_start: вход по паролю chat_id={chat_id} name={user.full_name}")
        db.save_manager_chat_id(user.id, user.full_name)
        logger.info(f"cmd_start: сохранён chat_id={chat_id} name={user.full_name}")
    # Диплинк из QR реестра: /start chk_<demand_id> → сразу карточка точки (приёмка)
    if context.args and context.args[0].startswith("chk_"):
        try:
            import driver_checklist
            await driver_checklist.open_from_deeplink(update, context, context.args[0][4:])
        except Exception as e:
            logger.error(f"driver_checklist deeplink упал: {e}")
            await update.message.reply_text("Не удалось открыть точку по QR.")
        return
    # Водителю развозки меню ОП не нужно — у него свой набор (рейс + реестр).
    if user is not None:
        try:
            import driver_checklist as dc
            if dc.is_registered_driver(user.id):
                await update.message.reply_text(
                    f"👋 Привет, *{user.full_name}*! Я Эф — ассистент F2B PRO.\n\n"
                    "Твой рейс и реестр развоза — в меню ниже.\n"
                    "Команды: /рейс — точки на сегодня, /реестр — PDF развоза.",
                    parse_mode="Markdown",
                    reply_markup=dc.driver_menu_keyboard(),
                )
                return
        except Exception as e:
            logger.warning(f"cmd_start: проверка водителя упала, отдаю общее меню: {e}")
    # Единственный ответ, который бот вообще даёт на обращение (27.08.2026).
    await update.message.reply_text(
        f"👋 Привет, *{user.full_name if user else 'друг'}*! Я Эф.\n\n"
        f"{BOT_NOTIFY_ONLY_MSG}",
        parse_mode="Markdown",
    )

# Генерация договоров переехала из бота в дашборд менеджера (2026-07-14),
# 12.08.2026 функция заглушена полностью — код визарда, переиздания и сборки
# PDF из бота удалён. Все входы («Эф, договор X», кнопка «Сформировать договор»,
# /reissue_contract, /refresh_contract) отвечают этой заглушкой.
# Единственное, что осталось от договоров в боте — присвоение номера
# (contract_generator.get_contract_number) при одобрении документа из сервиса.
CONTRACT_MOVED_MSG = (
    "📄 Договоры теперь оформляются в *дашборде менеджера*.\n\n"
    "Открой свой дашборд → кнопка *«Сервисы»* → вкладка *«Документы»* — "
    "там собирается договор поставки по контрагенту из МойСклад."
)


def leads_only(handler):
    """Команда только для руководителей (Виктор, Александр).

    До 27.08.2026 половина команд не проверяла права вообще: `/op_report` отдавал
    любому написавшему боту часовую ссылку на выручку, планы и АКБ отдела,
    `/aging` — список стареющих клиентов, `/wazzup_export` — выгрузку базы
    контактов в Excel. В боте при этом 26 зарегистрированных чатов, и далеко не
    все они сотрудники.
    """
    @functools.wraps(handler)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user = update.effective_user
        if not user or user.id not in {OWNER_CHAT_ID, PARTNER_CHAT_ID}:
            msg = update.effective_message
            if msg:
                await msg.reply_text("⛔ Команда доступна только руководителям.")
            return
        return await handler(update, context)
    return wrapper


def owner_only(handler):
    """Служебная команда — только собственник (настройка вебхуков, выгрузки, память бота)."""
    @functools.wraps(handler)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user = update.effective_user
        if not user or user.id != OWNER_CHAT_ID:
            msg = update.effective_message
            if msg:
                await msg.reply_text("⛔ Служебная команда.")
            return
        return await handler(update, context)
    return wrapper


def _user_menu_keyboard(include_task_button: bool = False) -> None:
    """Кнопок у обычных пользователей больше нет (27.08.2026).

    Меню собирало три входа, каждый из которых давно живёт в другом месте:
    заявка на закупку — вкладка «Сервисы» в дашборде менеджера, задачи — доска
    YouGile, поиск фото упразднён совсем. А «Отчёт ОП» вообще не спрашивал
    прав: кнопку видел каждый, кто написал боту, и получал часовую ссылку на
    выручку, планы и АКБ всего отдела. Вскрылось, когда бота запустил Дубинин.

    Функция оставлена и возвращает None, чтобы не переписывать десяток
    `reply_markup=...` по коду: None — это «без клавиатуры».
    """
    return None

BOT_NOTIFY_ONLY_MSG = "Я только присылаю уведомления. Вопросы не принимаю."

MENU_RETIRED_MSG = (
    "Меню отключено — всё переехало.\n\n"
    "• заявка на закупку — дашборд менеджера → «Сервисы»\n"
    "• задачи — доска руководителей в YouGile\n"
    "• отчёты и планы — дашборд менеджера\n\n"
    "Я только присылаю уведомления."
)


async def cmd_user_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/usermenu — меню упразднено 27.08.2026, отвечаем куда идти."""
    await update.message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")

async def handle_user_menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик общего меню пользователей."""
    query = update.callback_query
    await query.answer()
    user = query.from_user
    action = query.data

    if user and db.is_user_blocked(user.id):
        await query.message.reply_text("⛔ Доступ ограничен. Обратитесь к руководителю.")
        return

    # Кнопок больше нет, но старые сообщения с ними остались в чатах.
    await query.message.reply_text(BOT_NOTIFY_ONLY_MSG, parse_mode="Markdown")
    return

    if action == "user_photo":
        await query.message.reply_text(
            "📸 Напиши название товара — пришлю фото.\n"
            "Например: _форель охл трим С_",
            parse_mode="Markdown"
        )
        _user_awaiting[query.from_user.id] = "photo"

    elif action == "user_contract":
        # Договоры переехали в дашборд менеджера (2026-07-14) — не ставим awaiting.
        await query.message.reply_text(CONTRACT_MOVED_MSG, parse_mode="Markdown")

    elif action == "user_op_report":
        # Кнопки больше нет, но старые сообщения с ней остались в чатах.
        if not user or user.id not in {OWNER_CHAT_ID, PARTNER_CHAT_ID}:
            await query.message.reply_text("⛔ Отчёт доступен только руководителям.")
            return
        await cmd_op_report(update, context)

    elif action == "user_req_new":
        await query.message.reply_text(
            "📝 Вставь запрос клиента *как есть* — я распарсу и покажу превью.\n\n"
            "*Минимум для заявки:* вид/категория, объём, цена для клиента.\n\n"
            "_Пример (рыба): «Лосось ПБГ 5-6 охл 200 кг, клиенту по 720 ₽, к четвергу»._\n"
            "_Пример (сопутка): «Сыр творожный 30 кг, клиенту по 410 ₽, к субботе. Филадельфия»._",
            parse_mode="Markdown"
        )
        _user_awaiting[query.from_user.id] = "request_text"

    elif action == "user_reconciliation":
        await query.message.reply_text(
            "📊 Напиши название компании — сформирую акт сверки.\n"
            "Например: _Атмосфера_ или _ИТФИШ_",
            parse_mode="Markdown"
        )
        _user_awaiting[query.from_user.id] = "reconciliation"


async def handle_request_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Подтверждение / дополнение / отмена черновика заявки на закупку (Phase 3.2)."""
    query = update.callback_query
    await query.answer()
    user = query.from_user
    action = query.data

    drafts = _draft_requests.get(user.id)
    if not drafts:
        await query.message.reply_text(
            "⚠️ Черновик заявки не найден (возможно, бот перезапускался). "
            "Создай заявку заново через меню.",
        )
        return

    if action == "req_cancel":
        _draft_requests.pop(user.id, None)
        _user_awaiting.pop(user.id, None)
        await query.edit_message_reply_markup(reply_markup=None)
        await query.message.reply_text(
            "❌ Заявка отменена.",
            reply_markup=_user_menu_keyboard()
        )
        return

    if action == "req_amend":
        _user_awaiting[user.id] = "request_text_amend"
        # Считаем что не хватает по всем позициям — покажем менеджеру конкретно.
        from request_handler import validate_request
        missing_req, missing_rec = [], []
        for parsed, _a in drafts:
            mr, mrec = validate_request(parsed)
            missing_req += [m for m in mr if m not in missing_req]
            missing_rec += [m for m in mrec if m not in missing_rec]
        gaps_line = ""
        if missing_req:
            gaps_line = f"\n\n*Не хватает обязательного:* {', '.join(missing_req)}."
        elif missing_rec:
            gaps_line = f"\n\n*Желательно добавить:* {', '.join(missing_rec)}."
        await query.edit_message_reply_markup(reply_markup=None)
        await query.message.reply_text(
            "➕ Пришли ещё одно сообщение с недостающими данными — я склею с тем, "
            "что уже прислал, и покажу превью заново."
            f"{gaps_line}"
            "\n\n_Пример: «200 кг, продаём клиенту по 720 ₽/кг, к четвергу»_",
            parse_mode="Markdown",
        )
        return

    if action == "req_confirm":
        from request_handler import (
            insert_request, format_assignee_notification,
            validate_request, ASSIGNEE_TG, UNCLASSIFIED_NOTIFY_TG,
        )
        # Защита: пересчитать обязательные на момент confirm по всем позициям.
        all_missing = []
        for parsed, _a in drafts:
            mr, _ = validate_request(parsed)
            all_missing += [m for m in mr if m not in all_missing]
        if all_missing:
            await query.message.reply_text(
                f"❌ Всё ещё не хватает обязательного: {', '.join(all_missing)}.\n"
                "Жми «➕ Дополнить» и допиши.",
            )
            return

        _draft_requests.pop(user.id, None)
        _user_awaiting.pop(user.id, None)

        assignee_disp_map = {
            "belyakova": "Александре Беляковой",
            "kristina":  "Кристине Павленко",
            "victor":    "Виктору",
            None:        "обоим закупщикам + Виктору (не определён вид)",
        }

        created = []   # (request_id, assigned_to)
        for parsed, assigned_to in drafts:
            try:
                request_id = insert_request(
                    db, parsed, user.id, user.full_name or "", assigned_to,
                )
            except Exception as e:
                logger.exception(f"insert_request failed: {e}")
                await query.message.reply_text(
                    f"⚠️ Не удалось сохранить заявку ({parsed.species or '?'}): {e}"
                )
                continue

            # Кому слать TG: если assigned_to=None — обоим закупщикам + Виктору.
            if assigned_to is None:
                recipients = list(UNCLASSIFIED_NOTIFY_TG)
            else:
                recipients = [ASSIGNEE_TG.get(assigned_to)]
            recipients = [r for r in recipients if r]

            notif = format_assignee_notification(request_id, parsed, user.full_name or "")
            for chat_id in recipients:
                try:
                    await context.bot.send_message(
                        chat_id=chat_id, text=notif,
                        parse_mode="Markdown", disable_web_page_preview=True,
                    )
                except Exception as e:
                    logger.error(f"send to assignee {chat_id} failed: {e}")
            created.append((request_id, assigned_to))

        await query.edit_message_reply_markup(reply_markup=None)
        if not created:
            await query.message.reply_text(
                "⚠️ Ни одной заявки сохранить не удалось.",
                reply_markup=_user_menu_keyboard()
            )
            return
        if len(created) == 1:
            rid, a = created[0]
            summary = f"✅ Заявка №{rid} создана и ушла {assignee_disp_map.get(a)}."
        else:
            lines = "\n".join(
                f"• №{rid} → {assignee_disp_map.get(a)}" for rid, a in created
            )
            summary = f"✅ Создано заявок: {len(created)}\n{lines}"
        await query.message.reply_text(summary, reply_markup=_user_menu_keyboard())


async def cmd_mychatid(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показывает chat_id пользователя."""
    user = update.effective_user
    chat_id = update.effective_chat.id
    if user and chat_id == user.id:
        db.save_manager_chat_id(user.id, user.full_name)
    await update.message.reply_text(
        f"👤 *{user.full_name if user else 'Неизвестный'}*\n"
        f"Твой chat_id: `{chat_id}`",
        parse_mode="Markdown"
    )

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        BOT_NOTIFY_ONLY_MSG,
        parse_mode="Markdown"
    )

async def cmd_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Панель управления — с 27.08.2026 просто текст, без кнопок."""
    user = update.effective_user
    if not user:
        return

    # Не-руководитель — кнопок нет вовсе (27.08.2026).
    if user.id != OWNER_CHAT_ID:
        await update.message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")
        return

    # OWNER — кнопок тоже нет (27.08.2026, решение собственника «убрать все»).
    # Всё, что они запускали, живёт в другом месте: задачи — доска YouGile,
    # заявка на закупку — «Сервисы» дашборда, отчёты и планы — дашборд.
    keyboard = None

    await update.message.reply_text(
        "🎛 *Панель управления Эф*\n\n"
        "/svetofor <ИНН> — светофор надёжности контрагента\n"
        "/маршруты, /реестр, /склад, /ход, /статусы — логистика\n\n"
        "_Отчёты и планы — дашборд, задачи — доска YouGile, "
        "заявка на закупку — «Сервисы» в дашборде._",
        parse_mode="Markdown",
        reply_markup=keyboard
    )

async def handle_menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик кнопок панели управления."""
    query = update.callback_query
    await query.answer()

    if not query.from_user or query.from_user.id != OWNER_CHAT_ID:
        await query.answer("⛔ Только для руководителя.", show_alert=True)
        return

    action = query.data

    if action == "menu_noop":
        return  # разделитель — ничего не делаем

    elif action == "user_photo":
        await query.message.reply_text(
            "📸 Напиши название товара — пришлю фото.\nНапример: _форель охл трим С_",
            parse_mode="Markdown"
        )
        _user_awaiting[query.from_user.id] = "photo"

    elif action == "menu_evening":
        await cmd_op_report(update, context)

    elif action == "menu_aging":
        await cmd_aging(update, context)

    elif action == "menu_activity":
        await query.message.reply_text(
            "📊 Активность менеджеров:\nНапиши *Эф, активность за 7 дней*",
            parse_mode="Markdown"
        )

    elif action == "menu_report":
        await query.message.reply_text("⏳ Формирую отчёт...")
        context2 = db.get_context_summary()
        from claude_ai import smart_answer
        text = await smart_answer("Дай краткий недельный отчёт по задачам команды", context2)
        await query.message.reply_text(text, parse_mode="Markdown")

    elif action == "menu_test":
        await query.message.reply_text("🔍 Запускаю диагностику...")
        fake_update = update
        await cmd_test(fake_update, context)

    elif action == "menu_contacts":
        lines = ["📞 *Контакты менеджеров:*\n"]
        for name, contact in MANAGERS_CONTACTS.items():
            lines.append(f"• {name}: {contact}")
        await query.message.reply_text("\n".join(lines), parse_mode="Markdown")

    elif action == "menu_stats":
        stats = db.get_usage_stats()
        if not stats:
            await query.message.reply_text("📭 Статистики пока нет.")
        else:
            lines = ["📊 *Статистика использования бота*\n"]
            for s in stats:
                blocked = " 🔒" if s.get("is_blocked") else ""
                last = s.get("last_seen")
                last_str = last.strftime("%d.%m %H:%M") if last else "—"
                lines.append(
                    f"👤 *{s.get('full_name','?')}*{blocked}\n"
                    f"   `{s.get('user_id')}` · {s.get('request_count',0)} зап. · {last_str}"
                )
            await query.message.reply_text("\n".join(lines), parse_mode="Markdown")

    elif action == "menu_block":
        stats = db.get_usage_stats()
        if not stats:
            await query.message.reply_text("Нет пользователей.")
            return
        buttons = []
        for s in stats:
            if s.get("user_id") == OWNER_CHAT_ID:
                continue
            status = "🔒" if s.get("is_blocked") else "✅"
            cb = f"menu_toggleblock|{s['user_id']}"
            buttons.append([InlineKeyboardButton(
                f"{status} {s.get('full_name','?')} ({s.get('request_count',0)} зап.)",
                callback_data=cb
            )])
        buttons.append([InlineKeyboardButton("◀️ Назад", callback_data="menu_cancel")])
        await query.message.reply_text(
            "🔒 *Управление доступом*\nНажми на пользователя чтобы заблокировать/разблокировать:",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(buttons)
        )

    elif action.startswith("menu_toggleblock|"):
        uid = int(action.split("|")[1])
        row = db._fetchone("SELECT full_name, is_blocked FROM manager_chats WHERE user_id=%s", (uid,))
        if row:
            if row.get("is_blocked"):
                db.unblock_user(uid)
                await query.answer(f"🔓 {row['full_name']} разблокирован")
            else:
                db.block_user(uid)
                await query.answer(f"🔒 {row['full_name']} заблокирован")
        await query.message.delete()

    elif action == "menu_cancel":
        await query.message.delete()

async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "📋 *Что доступно:*\n\n"
        "*Логистика:* /маршруты, /реестр, /склад, /ход, /статусы\n"
        "*Водителю:* /рейс, /лист\n\n"
        "Остальное — уведомления. Отчёты и планы в дашборде, "
        "задачи на доске YouGile.",
        parse_mode="Markdown"
    )

# Кэш уже отправленных уведомлений об идентификации — chat_id → True
_wazzup_notified: set = set()

# Кэш «этого chat_id в МойСкладе нет» — chat_id → ts последней неудачной проверки.
# Без него вебхук Wazzup шёл в МС на КАЖДОЕ сообщение непривязанного контакта
# (191 чат / 1501 сообщение за неделю = ~215 запросов в день), потому что защита
# `_wazzup_notified` пополняется внутри блока карточек, отключённого 2026-07-17.
_wazzup_ms_miss: dict = {}
_WAZZUP_MS_MISS_TTL = 6 * 3600

_pending_links: dict = {}
_user_awaiting: dict = {}  # user_id → "photo" | "contract" | "reconciliation" | "request_text"
_draft_requests: dict = {}  # user_id → list[(ParsedRequest, assigned_to)]. Phase 3.2.
_pending_price_comments: dict = {}  # manager_user_id → {alert_id, order_id, mgr_name, alert_type?, approver_chat_id?}
_pending_approver_input: dict = {}  # approver_chat_id → {alert_id, order_name, client_name, manager_name, manager_user_id}
_pending_patrol_comment: dict = {}  # owner_id → id кадра патруля, ждём текст поправки (22.10.2026)


def _save_patrol_comment(patrol_id: int, comment: str) -> bool:
    """Поправка собственника к разбору кадра патруля → production.cctv_feedback.

    f2b-production подмешивает эти поправки в промпт следующих разборов (cctv_patrol.lessons).
    """
    row = db._fetchone(
        "SELECT camera, zone, spec FROM production.cctv_patrol WHERE id = %s", (patrol_id,))
    if not row:
        return False
    spec = row.get("spec") or []
    if isinstance(spec, str):
        import json
        spec = json.loads(spec)
    item = spec[0] if spec else {}
    db._execute(
        "INSERT INTO production.cctv_feedback (patrol_id, camera, zone, ref, seen, comment) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (patrol_id, row.get("camera"), row.get("zone"), item.get("ref"), item.get("seen"),
         comment.strip()[:2000]))
    return True


async def handle_wazzup_ignore_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Помечает контакт как 'не наш клиент' — больше не присылать уведомления."""
    query = update.callback_query
    await query.answer()
    parts = query.data.split("|")
    chat_id_val = parts[1] if len(parts) > 1 else ""
    if chat_id_val:
        db.link_wazzup_contact(
            chat_id=chat_id_val,
            chat_type="telegram",
            channel_id="",
            company_name="__ignore__",
            wazzup_name="",
            role="игнор",
        )
    await query.message.edit_text("🚫 Контакт помечен как 'не наш клиент'. Уведомления больше не придут.")

# UUID полей контрагентов в МойСклад для рассылок
MS_ATTR_TELEGRAM = "15052610-34d7-11f1-0a80-1489000ec44a"
MS_ATTR_WHATSAPP = "1505270f-34d7-11f1-0a80-1489000ec44b"
MS_ATTR_MAX      = "1505236e-34d7-11f1-0a80-1489000ec449"
MS_ATTR_BY_TYPE  = {
    "telegram": MS_ATTR_TELEGRAM,
    "tgapi":    MS_ATTR_TELEGRAM,
    "whatsapp": MS_ATTR_WHATSAPP,
    "max":      MS_ATTR_MAX,
}

async def _write_contact_to_ms(agent_href: str, chat_type: str, chat_id: str) -> bool:
    """Записывает chat_id в поле контрагента в МойСклад."""
    import aiohttp
    from moysklad import get_headers
    attr_id = MS_ATTR_BY_TYPE.get(chat_type.lower())
    if not attr_id:
        return False
    MS_BASE_URL = "https://api.moysklad.ru/api/remap/1.2"
    payload = {"attributes": [{"meta": {
        "href": f"{MS_BASE_URL}/entity/counterparty/metadata/attributes/{attr_id}",
        "type": "attributemetadata",
        "mediaType": "application/json"
    }, "value": str(chat_id)}]}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.put(agent_href, headers=get_headers(), json=payload) as r:
                return r.status in (200, 201)
    except Exception as e:
        logger.warning(f"_write_contact_to_ms: {e}")
        return False


async def handle_wazzup_link_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обрабатывает нажатие кнопки привязки Telegram контакта к компании."""
    query = update.callback_query
    await query.answer()

    parts = query.data.split("|")

    # Новый контакт для рассылок: wazzup_mailing|link_key
    if parts[0] == "wazzup_mailing":
        if len(parts) < 2:
            return
        link_key = parts[1]
        pending = _pending_links.get(link_key)
        if not pending:
            await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
            return
        # Помечаем как "для рассылок"
        pending["for_mailing"] = True
        _pending_links[link_key] = pending
        # Добавляем в стек пользователя
        if query.from_user.id not in _pending_links:
            _pending_links[query.from_user.id] = []
        existing_keys = [p.get("link_key") for p in _pending_links[query.from_user.id]] if isinstance(_pending_links.get(query.from_user.id), list) else []
        if link_key not in existing_keys:
            entry = {**pending, "link_key": link_key}
            if isinstance(_pending_links[query.from_user.id], list):
                _pending_links[query.from_user.id].append(entry)
            else:
                _pending_links[query.from_user.id] = [entry]
        CHANNEL_NAMES = {"telegram": "Telegram", "tgapi": "Telegram", "max": "Max", "whatsapp": "WhatsApp"}
        channel_label = CHANNEL_NAMES.get(pending.get("chat_type", ""), "")
        await query.message.edit_text(
            f"✅ Контакт для рассылок ({channel_label})\n\n"
            f"👤 *{pending['wazzup_name']}*\n\n"
            f"Как называется компания в МойСклад?\n"
            f"_(напиши название или часть)_",
            parse_mode="Markdown"
        )
        return

    # Выбор компании из списка похожих: wazzup_pick|index|link_key
    if parts[0] == "wazzup_pick":
        idx = int(parts[1])
        link_key = parts[2]
        pending = _pending_links.get(link_key) or _pending_links.get(query.from_user.id)
        if not pending:
            await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
            return
        suggestions = pending.get("suggestions", [])
        if idx >= len(suggestions):
            await query.message.edit_text("❌ Ошибка выбора, попробуй снова.")
            return
        cp_name = suggestions[idx]
        _pending_links.pop(link_key, None)
        db.delete_pending_link(link_key)
        _pending_links.pop(query.from_user.id, None)
        ok = db.link_wazzup_contact(
            chat_id=pending["chat_id"],
            chat_type=pending["chat_type"],
            channel_id=pending["channel_id"],
            company_name=cp_name,
            wazzup_name=pending["wazzup_name"],
            role="рассылка",
        )
        if ok:
            _wazzup_notified.discard(pending["chat_id"])
            try:
                from moysklad import find_counterparty_info
                cp_list = await find_counterparty_info(cp_name)
                if cp_list:
                    cp_data = cp_list[0]
                    db.update_wazzup_contact_tags(
                        chat_id=pending["chat_id"],
                        tags=cp_data.get("tags", []),
                        manager=cp_data.get("manager", ""),
                        segment=cp_data.get("buyer_type", ""),
                    )
                    # Записываем chat_id в МойСклад
                    agent_href = cp_data.get("href", "")
                    if agent_href and pending.get("chat_type"):
                        ms_ok = await _write_contact_to_ms(
                            agent_href=agent_href,
                            chat_type=pending["chat_type"],
                            chat_id=pending["chat_id"],
                        )
                        if ms_ok:
                            logger.info(f"_write_contact_to_ms: {pending['chat_id']} ({pending['chat_type']}) → {cp_name}")
                        else:
                            logger.warning(f"_write_contact_to_ms: не удалось записать {pending['chat_id']} → {cp_name}")
            except Exception as e:
                logger.warning(f"Теги МойСклад: {e}")
            await query.message.edit_text(
                f"✅ *{pending['wazzup_name']}* → *{cp_name}*\nЭф запомнил!",
                parse_mode="Markdown"
            )
            await asyncio.sleep(3)
            try:
                await query.message.delete()
            except Exception:
                pass
        return

    # Выбор сегмента: wazzup_seg|сегмент|link_key
    if parts[0] == "wazzup_seg":
        segment = parts[1]
        link_key = parts[2]
        pending = _pending_links.get(link_key)
        if not pending:
            for uid, v in _pending_links.items():
                if isinstance(uid, int) and v.get("link_key") == link_key:
                    pending = v
                    break
        if not pending:
            await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
            return
        pending["segment"] = segment
        # Спрашиваем менеджера
        MANAGERS = ["Баласанян К.", "Дьяченко И.", "Белов Р.", "Скляр И.", "Иванов А."]
        buttons = [[InlineKeyboardButton(m, callback_data=f"wazzup_mgr|{m}|{link_key}")] for m in MANAGERS]
        await query.message.edit_text(
            f"✅ Сегмент: *{segment}*\n\nОтветственный менеджер?",
            parse_mode="Markdown",
            reply_markup=InlineKeyboardMarkup(buttons)
        )
        return

    # Выбор менеджера: wazzup_mgr|менеджер|link_key
    if parts[0] == "wazzup_mgr":
        manager = parts[1]
        link_key = parts[2]
        pending = _pending_links.get(link_key)
        if not pending:
            for uid, v in _pending_links.items():
                if isinstance(uid, int) and v.get("link_key") == link_key:
                    pending = v
                    break
        if not pending or "company_name" not in pending:
            await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
            return
        # Очищаем
        _pending_links.pop(link_key, None)
        db.delete_pending_link(link_key)
        for uid in [k for k, v in list(_pending_links.items()) if isinstance(k, int) and v.get("link_key") == link_key]:
            _pending_links.pop(uid, None)
        ok = db.link_wazzup_contact(
            chat_id=pending["chat_id"],
            chat_type=pending["chat_type"],
            channel_id=pending["channel_id"],
            company_name=pending["company_name"],
            wazzup_name=pending["wazzup_name"],
            role=role,
        )
        if ok:
            # Подтягиваем теги из МойСклад
            try:
                from moysklad import find_counterparty_info
                cp_list = await find_counterparty_info(pending["company_name"])
                if cp_list:
                    cp = cp_list[0]
                    tags = cp.get("tags", [])
                    manager_tag = cp.get("manager", "")
                    buyer_type = cp.get("buyer_type", "")
                    db.update_wazzup_contact_tags(
                        chat_id=pending["chat_id"],
                        tags=tags,
                        manager=manager_tag,
                        segment=buyer_type,
                    )
            except Exception as e:
                logger.warning(f"Не удалось подтянуть теги из МойСклад: {e}")
        if ok:
            _wazzup_notified.discard(pending["chat_id"])
            await query.message.edit_text(
                f"✅ *{pending['wazzup_name']}* → *{pending['company_name']}* ({role})\nЭф запомнил!",
                parse_mode="Markdown"
            )
            await asyncio.sleep(3)
            try:
                await query.message.delete()
            except Exception:
                pass
        return

    # Выбор роли: wazzup_role|роль|link_key
    if parts[0] == "wazzup_role":
        role = parts[1]
        link_key = parts[2]

        # Отмена
        if role == "отмена":
            pending_data = _pending_links.get(link_key, {})
            _wazzup_notified.discard(pending_data.get("chat_id", ""))
            _pending_links.pop(link_key, None)
            db.delete_pending_link(link_key)
            for uid in [k for k, v in list(_pending_links.items()) if v.get("link_key") == link_key]:
                _pending_links.pop(uid, None)
            await query.message.delete()
            return
        pending = _pending_links.get(link_key)
        # Если не нашли по link_key — ищем по user_id среди всех pending
        if not pending or "company_name" not in pending:
            for uid, v in _pending_links.items():
                if isinstance(uid, int) and v.get("link_key") == link_key and "company_name" in v:
                    pending = v
                    break
        if not pending or "company_name" not in pending:
            await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
            return
        # После выбора роли — спрашиваем сегмент
        pending["role"] = role
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("🍣 Хорека", callback_data=f"wazzup_seg|хорека|{link_key}"),
            InlineKeyboardButton("📦 Опт", callback_data=f"wazzup_seg|опт|{link_key}"),
            InlineKeyboardButton("🚚 Поставщик", callback_data=f"wazzup_seg|поставщик|{link_key}"),
        ]])
        await query.message.edit_text(
            f"✅ Роль: *{role}*\n\nСегмент клиента?",
            parse_mode="Markdown",
            reply_markup=keyboard
        )
        return

    # Откладываем идентификацию на 24 часа: wazzup_later|link_key
    if parts[0] == "wazzup_later":
        link_key = parts[1] if len(parts) > 1 else ""
        if link_key:
            db.postpone_pending_ident(link_key, hours=24)
            _wazzup_notified.discard(_pending_links.get(link_key, {}).get("chat_id", ""))
        await query.message.edit_text("⏰ Напомню через 24 часа.")
        return

    # Первое нажатие — запрашиваем название компании: wazzup_link|link_key
    if len(parts) < 2:
        return
    link_key = parts[1]
    pending = _pending_links.get(link_key)
    if not pending:
        await query.message.edit_text("❌ Сессия истекла, попробуй снова.")
        return

    # Помечаем что ждём ввода от этого пользователя — добавляем в стек
    if query.from_user.id not in _pending_links:
        _pending_links[query.from_user.id] = []
    # Если уже есть такой link_key — не дублируем
    existing_keys = [p.get("link_key") for p in _pending_links[query.from_user.id]] if isinstance(_pending_links.get(query.from_user.id), list) else []
    if link_key not in existing_keys:
        entry = {**pending, "link_key": link_key}
        if isinstance(_pending_links[query.from_user.id], list):
            _pending_links[query.from_user.id].append(entry)
        else:
            _pending_links[query.from_user.id] = [entry]
    _pending_links[link_key] = {**pending, "link_key": link_key}

    # Берём последний ожидающий контакт
    current = _pending_links[query.from_user.id][-1] if isinstance(_pending_links[query.from_user.id], list) else _pending_links[query.from_user.id]

    await query.message.edit_text(
        f"👤 Контакт: *{current['wazzup_name']}*\n\n"
        f"Как этот клиент называется в МойСклад?\n"
        f"_(напиши название или часть названия)_",
        parse_mode="Markdown"
    )

async def cmd_clear_wazzup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Удаляет запись из wazzup_contact_map по chat_id. Только для руководителя."""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return
    chat_id_val = context.args[0] if context.args else ""
    if not chat_id_val:
        await update.message.reply_text("Укажи chat_id: /clearwazzup <id>")
        return
    try:
        with db.conn.cursor() as cur:
            cur.execute("DELETE FROM wazzup_contact_map WHERE chat_id=%s", (chat_id_val,))
            cur.execute("DELETE FROM wazzup_contacts WHERE chat_id=%s", (chat_id_val,))
        db.conn.commit()
        await update.message.reply_text(f"✅ Запись {chat_id_val} удалена.")
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")

async def cmd_wazzup_enrich(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обогащает базу контактов тегами из МойСклад. /wazzup_enrich"""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return

    rows = db._fetchall("SELECT chat_id, company_name FROM wazzup_contact_map WHERE company_name IS NOT NULL AND company_name != '__ignore__'")
    if not rows:
        await update.message.reply_text("База контактов пуста.")
        return

    await update.message.reply_text(f"🔍 Обогащаю {len(rows)} контактов из МойСклад...")
    from moysklad import find_counterparty_info
    updated = 0
    for r in rows:
        try:
            cp_list = await find_counterparty_info(r["company_name"])
            if cp_list:
                cp = cp_list[0]
                db.update_wazzup_contact_tags(
                    chat_id=r["chat_id"],
                    tags=cp.get("tags", []),
                    manager=cp.get("manager", ""),
                    segment=cp.get("buyer_type", ""),
                )
                updated += 1
        except Exception as e:
            logger.warning(f"wazzup_enrich {r['company_name']}: {e}")

    await update.message.reply_text(f"✅ Обновлено: {updated}/{len(rows)} контактов.")

async def cmd_wazzup_export(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Выгружает базу идентифицированных контактов в Excel. /wazzup_export"""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return

    rows = db._fetchall("SELECT company_name, wazzup_name, chat_type, manager, segment, tags, created_at FROM wazzup_contact_map WHERE company_name != '__ignore__' ORDER BY company_name")

    if not rows:
        await update.message.reply_text("База контактов пуста.")
        return

    import io, csv
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["Компания", "Имя в мессенджере", "Канал", "Менеджер", "Сегмент", "Теги", "Дата"])
    for r in rows:
        writer.writerow([
            r.get("company_name", ""),
            r.get("wazzup_name", ""),
            r.get("chat_type", ""),
            r.get("manager", ""),
            r.get("segment", ""),
            r.get("tags", ""),
            str(r.get("created_at", ""))[:10],
        ])

    output.seek(0)
    await update.message.reply_document(
        document=io.BytesIO(output.getvalue().encode("utf-8-sig")),
        filename="wazzup_contacts.csv",
        caption=f"📋 База контактов — {len(rows)} записей"
    )

async def cmd_wazzup_reset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Сбрасывает привязку Wazzup контакта. /wazzup_reset <chat_id>"""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return
    args = context.args
    if not args:
        await update.message.reply_text("Использование: /wazzup_reset <chat_id>")
        return
    chat_id_val = args[0]
    try:
        with db.conn.cursor() as cur:
            cur.execute("DELETE FROM wazzup_contact_map WHERE chat_id = %s", (chat_id_val,))
        db.conn.commit()
        await update.message.reply_text(f"✅ Привязка для `{chat_id_val}` сброшена.", parse_mode="Markdown")
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")

async def cmd_wazzup_channels(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показывает список каналов Wazzup с их ID."""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return

    api_key = os.getenv("WAZZUP_API_KEY", "")
    import aiohttp
    async with aiohttp.ClientSession() as session:
        async with session.get(
            "https://api.wazzup24.com/v3/channels",
            headers={"Authorization": f"Bearer {api_key}"}
        ) as resp:
            if resp.status != 200:
                text = await resp.text()
                await update.message.reply_text(f"❌ Ошибка: {resp.status} {text[:200]}")
                return
            data = await resp.json()

    channels = data.get("channels", data) if isinstance(data, dict) else data
    if not channels:
        await update.message.reply_text("Каналов не найдено.")
        return

    lines = ["📡 *Каналы Wazzup:*\n"]
    for ch in channels if isinstance(channels, list) else [channels]:
        ch_id = ch.get("id", ch.get("channelId", "?"))
        name = ch.get("name", "")
        transport = ch.get("transport", "")
        status = ch.get("state", ch.get("status", ""))
        lines.append(f"• `{ch_id}`\n  transport: *{transport}* name: {name} status: {status}\n")

    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def cmd_wazzup_setup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Настраивает вебхук Wazzup. /wazzup_setup"""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return

    api_key = os.getenv("WAZZUP_API_KEY", "")
    if not api_key:
        await update.message.reply_text("❌ WAZZUP_API_KEY не задан в Railway.")
        return

    import aiohttp
    _public_domain = os.getenv("RAILWAY_PUBLIC_DOMAIN", "f2b-production.up.railway.app")
    webhook_url = f"https://{_public_domain}/webhook/wazzup"

    async with aiohttp.ClientSession() as session:
        # Устанавливаем вебхук
        async with session.patch(
            "https://api.wazzup24.com/v3/webhooks",
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            json={"webhooksUri": webhook_url, "subscriptions": {"messagesAndStatuses": True}}
        ) as resp:
            if resp.status == 200:
                await update.message.reply_text(
                    f"✅ Wazzup вебхук настроен!\n"
                    f"📡 URL: `{webhook_url}`\n\n"
                    f"Теперь все сообщения менеджеров будут сохраняться автоматически.",
                    parse_mode="Markdown"
                )
            else:
                text = await resp.text()
                await update.message.reply_text(f"❌ Ошибка: {resp.status} {text[:200]}")

async def cmd_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Проверяет все основные функции Эфа. Только для руководителя."""
    user = update.effective_user
    manager_ids = [int(x) for x in os.getenv("MANAGER_IDS", "").split(",") if x.strip()]
    if user.id not in manager_ids:
        return

    await update.message.reply_text("🔍 Запускаю диагностику...", parse_mode="Markdown")

    results = []

    async def check(name: str, coro, timeout: int = 8):
        try:
            result = await asyncio.wait_for(coro, timeout=timeout)
            if result:
                results.append(f"✅ {name}")
            else:
                results.append(f"⚠️ {name} — пустой результат")
        except asyncio.TimeoutError:
            results.append(f"⚠️ {name} — таймаут (>{timeout}с)")
        except Exception as e:
            results.append(f"❌ {name} — {str(e)[:60]}")

    # 1. БД — базовая проверка
    try:
        db._ensure_connection()
        results.append("✅ База данных — соединение OK")
    except Exception as e:
        results.append(f"❌ База данных — {e}")

    # 2. МойСклад — токен и базовый запрос
    async def test_ms():
        from moysklad import get_headers, MS_BASE
        import aiohttp
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{MS_BASE}/entity/organization", headers=get_headers()) as resp:
                return resp.status == 200
    await check("МойСклад API", test_ms())

    # 3. МойСклад — поиск товара
    async def test_ms_search():
        from moysklad import search_products
        rows = await search_products("лосось")
        return len(rows) > 0
    await check("МойСклад поиск товаров", test_ms_search())

    # 4. МойСклад — баланс контрагента
    async def test_ms_balance():
        from moysklad import get_counterparty_balance
        rows = await get_counterparty_balance("джи")
        return len(rows) > 0
    await check("МойСклад баланс контрагента", test_ms_balance())

    # 5. МойСклад — ПДЗ (лёгкая проверка — просто один запрос)
    async def test_pdz():
        from moysklad import get_headers, MS_BASE
        import aiohttp
        async with aiohttp.ClientSession() as session:
            url = f"{MS_BASE}/entity/customerorder?limit=1&expand=attributes"
            async with session.get(url, headers=get_headers()) as resp:
                return resp.status == 200
    await check("МойСклад ПДЗ (заказы)", test_pdz())

    # 6. Claude API — диспетчер
    async def test_claude():
        from claude_ai import dispatch
        result = await dispatch("привет", "Test")
        return result.get("action") is not None
    await check("Claude AI диспетчер", test_claude())

    # 7. Поиск фото
    async def test_photo():
        photos = db.search_media("лосось", media_type="photo")
        return True  # просто проверяем что БД отвечает
    await check("Поиск фото (канал Контент)", test_photo())

    # 8. Геокодер
    async def test_geocoder():
        from moysklad import geocode_address
        coords = await geocode_address("Истра, Московская область")
        return coords is not None
    await check("Яндекс геокодер", test_geocoder())

    # 9. Webhook сервер
    try:
        import aiohttp
        async with aiohttp.ClientSession() as session:
            _public_domain = os.getenv("RAILWAY_PUBLIC_DOMAIN", "f2b-production.up.railway.app")
            async with session.get(f"https://{_public_domain}/health") as resp:
                if resp.status == 200:
                    results.append("✅ Webhook сервер")
                else:
                    results.append(f"⚠️ Webhook сервер — статус {resp.status}")
    except Exception as e:
        results.append(f"❌ Webhook сервер — {e}")

    # Итог
    ok = sum(1 for r in results if r.startswith("✅"))
    warn = sum(1 for r in results if r.startswith("⚠️"))
    err = sum(1 for r in results if r.startswith("❌"))

    header = f"📊 Диагностика Эфа\n✅ {ok} ок  ⚠️ {warn} предупреждений  ❌ {err} ошибок\n\n"
    await update.message.reply_text(header + "\n".join(results))

async def cmd_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Недельный отчёт по команде."""
    stats = db.get_weekly_stats()

    lines = ["📊 *Отчёт за неделю:*\n"]
    for user, s in stats.items():
        pct = int(s['done'] / s['total'] * 100) if s['total'] > 0 else 0
        bar = "█" * (pct // 10) + "░" * (10 - pct // 10)
        lines.append(
            f"*{user}*\n"
            f"  {bar} {pct}%\n"
            f"  ✅ {s['done']} выполнено  🔴 {s['overdue']} просрочено  📋 {s['total']} всего\n"
        )

    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def cmd_price(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Последний актуальный прайс."""
    price = db.get_latest_price()
    if price:
        await update.message.reply_document(
            document=price['file_id'],
            caption=f"📄 Прайс от {price['date']}"
        )
    else:
        await update.message.reply_text("Прайс пока не загружен в базу. Скинь прайс в чат и я его сохраню!")

async def cmd_contact(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Поиск контакта."""
    query = " ".join(context.args) if context.args else ""
    if not query:
        await update.message.reply_text("Укажи имя: /contact Малахов")
        return

    contacts = db.search_contacts(query)
    if not contacts:
        await update.message.reply_text(f"Контакт '{query}' не найден в базе.")
        return

    lines = [f"📞 *Контакты по запросу '{query}':*\n"]
    for c in contacts:
        lines.append(f"• *{c['name']}* — {c['phone']} ({c.get('company', '')})")

    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

# ─── Обработка обычных сообщений ──────────────────────────────────────────────

async def process_sipuni_call(call_id: str, src_num: str, dst_num: str,
                              short_dst: str, tree_name: str, record_link: str,
                              call_start: str, call_answer: str, bot):
    """Скачивает запись звонка и транскрибирует через Whisper. Сохраняет в БД."""
    import aiohttp, tempfile, os as _os

    openai_key = _os.getenv("OPENAI_API_KEY", "")
    if not openai_key:
        logger.warning("process_sipuni_call: OPENAI_API_KEY не задан")
        return

    try:
        manager_name = tree_name or short_dst or dst_num

        # Длительность
        duration_sec = 0
        try:
            if call_start and call_answer and call_answer != "0":
                duration_sec = int(call_answer) - int(call_start)
                if duration_sec < 0:
                    duration_sec = 0
        except Exception:
            pass

        logger.info(f"Sipuni: транскрибирую звонок {call_id} от {src_num} ({duration_sec}с)")

        # 1. Скачиваем запись
        async with aiohttp.ClientSession() as session:
            async with session.get(record_link) as resp:
                if resp.status != 200:
                    logger.warning(f"Sipuni: не удалось скачать запись {resp.status}")
                    return
                audio_data = await resp.read()

        if len(audio_data) < 1000:
            logger.warning(f"Sipuni: запись слишком короткая ({len(audio_data)} байт)")
            return

        # 2. Транскрипция через OpenAI Whisper
        with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as tmp:
            tmp.write(audio_data)
            tmp_path = tmp.name

        try:
            async with aiohttp.ClientSession() as session:
                with open(tmp_path, "rb") as f:
                    form = aiohttp.FormData()
                    form.add_field("file", f, filename="call.mp3", content_type="audio/mpeg")
                    form.add_field("model", "whisper-1")
                    form.add_field("language", "ru")
                    async with session.post(
                        "https://api.openai.com/v1/audio/transcriptions",
                        headers={"Authorization": f"Bearer {openai_key}"},
                        data=form
                    ) as resp:
                        if resp.status != 200:
                            body = await resp.text()
                            logger.warning(f"Whisper error {resp.status}: {body[:200]}")
                            return
                        result = await resp.json()
                        transcript = result.get("text", "")
        finally:
            _os.unlink(tmp_path)

        if not transcript:
            logger.warning("Sipuni: транскрипция пустая")
            return

        # 3. Сохраняем в БД
        saved = db.save_call_transcript(
            call_id=call_id,
            src_num=src_num,
            dst_num=dst_num,
            manager_name=manager_name,
            tree_name=tree_name,
            transcript=transcript,
            duration_sec=duration_sec,
        )
        logger.info(f"Sipuni: транскрипция сохранена call_id={call_id} saved={saved} ({len(transcript)} символов)")

    except Exception as e:
        logger.error(f"process_sipuni_call: {e}", exc_info=True)

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Главный обработчик всех сообщений."""
    message = update.message
    if not message:
        return

    # Диагностика входящих апдейтов: тип + chat + user
    _u = message.from_user
    _mt = ("video" if message.video else "video-doc" if (message.document and (message.document.mime_type or "").startswith("video/")) else "photo" if message.photo else "doc" if message.document else "text" if message.text else "other")
    logger.info(f"HM-IN: chat={message.chat_id} type={_mt} user={_u.id if _u else None} user_name={_u.full_name if _u else '-'}")

    # Видео от собственника/партнёра в личке → сохраняем в media до всех остальных return'ов
    if _u and _u.id in {OWNER_CHAT_ID, PARTNER_CHAT_ID}:
        if message.video:
            await save_media(message, "video")
            return
        if message.document and (message.document.mime_type or "").startswith("video/"):
            # видео отправленное как файл (большое или несжатое)
            file_id = message.document.file_id
            caption = message.caption or message.document.file_name or ""
            db.save_media(
                file_id=file_id,
                media_type="video",
                caption=caption,
                chat_id=message.chat_id,
                uploader=_u.full_name,
                date=datetime.now().isoformat()
            )
            await message.reply_text("Видео-файл сохранён в базу.")
            return

    # Уценка из претензии менеджера: руководитель нажал «✏️ Другая цена» и пишет число
    if _u and message.text and message.chat_id == _u.id and _u.id in (OWNER_CHAT_ID, PARTNER_CHAT_ID):
        try:
            import manager_claim_actions as mca
            handled, done = await mca.price_input(
                message, context, db, "Виктор" if _u.id == OWNER_CHAT_ID else "Маланчук")
            if done:
                await _claim_finalize(context.bot, done, mca.manager_push(done))
            if handled:
                return
        except Exception as e:
            logger.warning(f"manager claim price input: {e}")

    # Ценовое согласование: согласующий (собственник или закупщик) нажал «✏️ Другая цена» и пишет число
    if _u and message.text and message.chat_id == _u.id:
        try:
            from price_requests import owner_price_input, approver_ids
            if _u.id in approver_ids() and await owner_price_input(message, context):
                return
        except Exception as e:
            logger.warning(f"price request approver input: {e}")

    # Образцы: фраза менеджера «кто клиент и что сказал» после кнопки итога или ответом
    # на карточку (план 2026-12-03-обратная-связь-по-образцам)
    if (_u and message.text and message.chat_id == _u.id and not message.text.startswith("/")):
        try:
            import samples_feedback as _smp
            _r = message.reply_to_message
            _name = _smp.take_text(_u.id, _r.message_id if _r else None, message.text)
            if _name:
                await message.reply_text(f"Записал по образцу {_name}. Спасибо.")
                return
        except Exception as e:
            logger.warning(f"samples feedback text: {e}")

    async def safe_reply(text, **kwargs):
        """Отправляет ответ, при ошибке цитаты — без неё."""
        try:
            return await message.reply_text(text, **kwargs)
        except Exception:
            try:
                return await context.bot.send_message(
                    chat_id=message.chat_id, text=text,
                    parse_mode=kwargs.get("parse_mode"),
                    reply_markup=kwargs.get("reply_markup")
                )
            except Exception as e:
                logger.warning(f"safe_reply failed: {e}")

    # Команды обрабатываются отдельными CommandHandler — пропускаем
    if message.text and message.text.startswith("/"):
        return

    chat_id = message.chat_id
    user = message.from_user
    text = message.text or message.caption or ""

    # Проверяем блокировку
    if user and db.is_user_blocked(user.id):
        await message.reply_text("⛔ Доступ ограничен. Обратитесь к руководителю.")
        return

    # Логируем запрос
    if user and text:
        db.log_usage(user.id, user.full_name, text[:100], chat_id)

    # Excel-файл от сотрудника в личке (кроме собственника и партнёра) —
    # сохраняем в media и подтверждаем получение. Ниже по потоку файл с подписью
    # или пересланный не сохранялся, а без подписи сохранялся молча. Так сотрудники
    # сдают заполненные списки (проверка контактов клиентов и т.п.).
    if (user and chat_id == user.id and chat_id not in (OWNER_CHAT_ID, PARTNER_CHAT_ID)
            and message.document):
        _fname = message.document.file_name or ""
        # 01.10.2026: + PDF и сканы/фото файлом – сотрудники сдают подписанные документы
        # (NDA, ДИ). Раньше PDF из лички с подписью к файлу не сохранялся вовсе.
        if (_fname.lower().endswith((".xlsx", ".xls", ".pdf", ".jpg", ".jpeg", ".png", ".heic"))
                and not any(w in _fname.lower() for w in ("прайс", "price"))):
            db.save_media(
                file_id=message.document.file_id,
                media_type="document",
                caption=_fname + (f" | {message.caption}" if message.caption else ""),
                chat_id=chat_id,
                uploader=user.full_name,
                date=datetime.now().isoformat(),
            )
            logger.info(f"файл от сотрудника сохранён: user={user.id} file={_fname}")
            await message.reply_text(f"Файл «{_fname}» получен, спасибо.")
            return

    # Фото (сжатое) от сотрудника в личке – скан подписанного документа. Сохраняем
    # самое крупное разрешение, подтверждаем получение (01.10.2026).
    if (user and chat_id == user.id and chat_id not in (OWNER_CHAT_ID, PARTNER_CHAT_ID)
            and message.photo):
        db.save_media(
            file_id=message.photo[-1].file_id,
            media_type="photo",
            caption="фото" + (f" | {message.caption}" if message.caption else ""),
            chat_id=chat_id,
            uploader=user.full_name,
            date=datetime.now().isoformat(),
        )
        logger.info(f"фото от сотрудника сохранено: user={user.id}")
        await message.reply_text("Фото получено, спасибо.")
        return

    # Поправка собственника к кадру патруля камер: после кнопки «Комментарий»
    # или ответом (reply) на сам кадр (22.10.2026)
    if user and user.id == OWNER_CHAT_ID and chat_id == user.id and text and not text.startswith("/"):
        patrol_id = _pending_patrol_comment.pop(user.id, None)
        reply = message.reply_to_message
        if patrol_id is None and reply and reply.photo:
            hit = db._fetchone(
                "SELECT id FROM production.cctv_patrol WHERE owner_msg_id = %s", (reply.message_id,))
            patrol_id = hit and hit["id"]
        if patrol_id:
            try:
                ok = _save_patrol_comment(patrol_id, text)
            except Exception as exc:
                logger.exception("патруль: не записал комментарий")
                await message.reply_text(f"Не записал комментарий: {exc}")
                return
            await message.reply_text(
                "Записал. Учту в разборе со следующего обхода." if ok
                else f"Кадр патруля {patrol_id} не нашёл, комментарий не записан.")
            return

    # Обработка ожидаемого ввода из меню (фото / ПДЗ клиента)
    awaiting = _user_awaiting.get(user.id) if user else None
    if awaiting and user and text and not text.startswith("/"):
        _user_awaiting.pop(user.id, None)

        if awaiting in ("request_text", "request_text_amend"):
            await message.reply_chat_action("typing")
            try:
                from request_handler import (
                    parse_request_text, route_request, format_multi_preview,
                )
                # Amend — соединяем с предыдущим raw_text, чтобы LLM видел всё вместе.
                if awaiting == "request_text_amend":
                    prev = _draft_requests.get(user.id)
                    base_text = prev[0][0].raw_text if prev else ""
                    combined = (base_text + "\n" + text).strip() if base_text else text
                else:
                    combined = text
                parsed_list = await parse_request_text(combined)
            except Exception as e:
                logger.exception(f"request_text parse failed: {e}")
                await message.reply_text(
                    f"⚠️ Не удалось разобрать заявку: {e}\n\nПопробуй ещё раз через меню.",
                )
                await message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")
                return
            drafts = [(p, route_request(p.species)) for p in parsed_list]
            _draft_requests[user.id] = drafts
            preview, any_missing = format_multi_preview(drafts)

            # Без обязательных полей — нет «Подтвердить», только «Дополнить»+«Отменить».
            if any_missing:
                kb = InlineKeyboardMarkup([[
                    InlineKeyboardButton("➕ Дополнить", callback_data="req_amend"),
                    InlineKeyboardButton("❌ Отменить",  callback_data="req_cancel"),
                ]])
            else:
                kb = InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Подтвердить", callback_data="req_confirm"),
                    InlineKeyboardButton("➕ Дополнить",  callback_data="req_amend"),
                    InlineKeyboardButton("❌ Отменить",   callback_data="req_cancel"),
                ]])
            await message.reply_text(preview, parse_mode="Markdown", reply_markup=kb)
            return


        elif awaiting == "reconciliation":
            await message.reply_chat_action("typing")
            from datetime import datetime as _datetime
            buyer_query = text
            counterparties = await get_counterparty_balance(buyer_query)
            if not counterparties:
                await message.reply_text(
                    f"❌ Компания *{buyer_query}* не найдена в МойСклад.",
                    parse_mode="Markdown"
                )
                await message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")
                return
            cp = counterparties[0]
            cp_id = cp.get("id", "")
            cp_name = cp.get("name", buyer_query)
            date_from = f"{_datetime.now().year}-01-01"
            date_to = _datetime.now().strftime("%Y-%m-%d")
            await message.reply_text(
                f"📊 Формирую акт сверки *{cp_name}*\n"
                f"📅 Период: {date_from} — {date_to}\n"
                f"⏳ Запрашиваю данные из МойСклад...",
                parse_mode="Markdown"
            )
            try:
                import io as _io
                from reconciliation_generator import generate_reconciliation_pdf
                from moysklad import get_reconciliation_data
                rec_data = await get_reconciliation_data(cp_id, date_from, date_to)
                if not rec_data or not rec_data.get("rows"):
                    await message.reply_text(
                        f"😕 За период {date_from} — {date_to} операций с *{cp_name}* не найдено.",
                        parse_mode="Markdown"
                    )
                    return
                pdf_bytes = generate_reconciliation_pdf(rec_data)
                closing = rec_data.get("closing_balance", 0)
                if closing > 0:
                    balance_str = f"💰 Долг клиента: *{closing:,.2f} руб.*"
                elif closing < 0:
                    balance_str = f"💰 Переплата: *{abs(closing):,.2f} руб.*"
                else:
                    balance_str = "✅ Взаиморасчёты согласованы"
                caption = (
                    f"📊 *Акт сверки — {cp_name}*\n"
                    f"📅 {date_from} — {date_to}\n"
                    f"{balance_str}"
                )
                await message.reply_document(
                    document=_io.BytesIO(pdf_bytes),
                    filename=f"Акт_сверки_{cp_name[:30]}_{date_to}.pdf",
                    caption=caption,
                    parse_mode="Markdown"
                )
            except Exception as e:
                logger.error(f"reconciliation awaiting error: {e}", exc_info=True)
                await message.reply_text(f"❌ Ошибка формирования акта: {e}")
            await message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")
            return

        elif awaiting == "contract":
            # Договоры оформляются только в сервисе «Документы» (см. CONTRACT_MOVED_MSG).
            await message.reply_text(CONTRACT_MOVED_MSG, parse_mode="Markdown")
            await message.reply_text(MENU_RETIRED_MSG, parse_mode="Markdown")
            return

    # Ответ менеджера на алерт цены в личке — пересылаем Виктору
    # Согласующий — обычно сам собственник, поэтому этот шаг НЕ под гейтом
    # «не владелец» ниже: иначе его комментарий падал в «только уведомления» (22.10.2026).
    if user and chat_id == user.id and text:

        # 1. Approver написал текст комментария для менеджера (approval-алерт)
        if user.id in _pending_approver_input:
            pending = _pending_approver_input.pop(user.id)
            mgr_uid = pending.get("manager_user_id") or 0
            alert_id = pending["alert_id"]
            order_name = pending.get("order_name", "")
            client_name = pending.get("client_name", "")
            mgr_name = pending.get("manager_name", "?")

            # Fallback: если в БД остался mgr_user_id=0 (из-за старого бага
            # db.get_manager_chat_id), пробуем дорезолвить через
            # PDZ_MANAGER_TG_IDS на лету.
            if not mgr_uid and mgr_name and mgr_name != "?":
                from moysklad import PDZ_MANAGER_TG_IDS
                for part in mgr_name.split():
                    key = part.lower().strip(".,").rstrip()
                    if key in PDZ_MANAGER_TG_IDS:
                        mgr_uid = PDZ_MANAGER_TG_IDS[key]
                        logger.info(
                            f"appr_comment fallback: {mgr_name} → {mgr_uid} "
                            f"через PDZ_MANAGER_TG_IDS"
                        )
                        break

            if mgr_uid:
                try:
                    await context.bot.send_message(
                        chat_id=mgr_uid,
                        text=(
                            f"💬 *Вопрос по заказу {order_name} ({client_name})*\n\n"
                            f"{text}\n\n"
                            f"_Ответь в этот чат — ответ уйдёт обратно._"
                        ),
                        parse_mode="Markdown",
                    )
                    # Ждём reply менеджера → отправим обратно approver'у через _pending_price_comments
                    _pending_price_comments[mgr_uid] = {
                        "alert_id": alert_id,
                        "alert_type": "approval",
                        "approver_chat_id": user.id,
                        "order_id": pending.get("order_name", ""),
                        "order_name": order_name,
                        "client_name": client_name,
                        "mgr_name": mgr_name,
                    }
                    await message.reply_text("✅ Уйдёт менеджеру; жду его ответ.")
                except Exception as e:
                    logger.error(f"appr_comment forward: {e}")
                    await message.reply_text(f"❌ Не удалось отправить: {e}")
            else:
                await message.reply_text(
                    f"❌ Chat_id менеджера {mgr_name} не известен боту. "
                    f"Напишите ему напрямую."
                )
            return

    if user and chat_id == user.id and chat_id != OWNER_CHAT_ID and text:

        # 2. Ответ на запрос комментария по цене (price_*) ИЛИ от менеджера на approval
        if user.id in _pending_price_comments:
            pending = _pending_price_comments.pop(user.id)
            alert_id = pending.get("alert_id", 0)
            order_id = pending.get("order_id", "")
            order_name = pending.get("order_name", "")
            client_name = pending.get("client_name", "")
            mgr_name = pending.get("mgr_name", user.full_name)
            alert_type = pending.get("alert_type", "price")

            if alert_type == "approval":
                # Reply менеджера на approval-комментарий → шлём approver'у с шапкой заказа
                approver_chat_id = pending.get("approver_chat_id", OWNER_CHAT_ID)
                if alert_id:
                    # Не закрываем: закрытый алерт блокировал кнопку «Согласовано».
                    db.set_approval_comment(alert_id, text)
                await context.bot.send_message(
                    chat_id=approver_chat_id,
                    text=(
                        f"💬 *Ответ по заказу {order_name} ({client_name})*\n"
                        f"👤 Менеджер: *{mgr_name}*\n\n"
                        f"{text}"
                    ),
                    parse_mode="Markdown",
                )
                await message.reply_text("✅ Ответ передан.")
                return

            # Старый flow для price_alerts
            if alert_id:
                db.close_price_alert(alert_id, text)
            await context.bot.send_message(
                chat_id=OWNER_CHAT_ID,
                text=(
                    f"💬 *Комментарий по занижению цены*\n"
                    f"👤 Менеджер: *{mgr_name}*\n\n"
                    f"{text}"
                ),
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Согласовано", callback_data=f"price_ok|{order_id}"),
                ]])
            )
            await message.reply_text("✅ Комментарий отправлен руководителю.")
            return

        # 3. Ответ на алерт цены через reply
        replied = message.reply_to_message
        if replied and replied.text and "#price_alert_" in replied.text:
            import re
            m = re.search(r"#price_alert_(\d+)", replied.text)
            if m:
                alert_id = int(m.group(1))
                alert_data = db.get_price_alert(alert_id)
                if alert_data:
                    db.close_price_alert(alert_id, text)
                    order_name = alert_data.get("order_name", "")
                    mgr_name = alert_data.get("manager_name", user.full_name)
                    await context.bot.send_message(
                        chat_id=OWNER_CHAT_ID,
                        text=(
                            f"💬 *Ответ по алерту цены*\n"
                            f"👤 Менеджер: *{mgr_name}*\n"
                            f"📋 Заказ: {order_name or 'см. выше'}\n\n"
                            f"{text}"
                        ),
                        parse_mode="Markdown"
                    )
                    await message.reply_text("✅ Ответ отправлен руководителю.")
                    return

        # Прочие сообщения в личке — бот не реагирует, но пишем их в историю:
        # иначе ответы сотрудников в личку теряются (30.09.2026: проверка холдингов,
        # план 2026-09-30-сохранение-личных-сообщений-сотрудников.md).
        try:
            db.save_message(chat_id=chat_id, user_id=user.id,
                            user_name=user.full_name, text=text[:1000])
        except Exception as e:
            logger.warning(f"save_message (личка сотрудника): {e}")
        return

    if message.forward_origin and chat_id == (user.id if user else None):
        origin = message.forward_origin
        logger.info(f"forward_origin type={type(origin).__name__} data={origin}")

        fwd_id = None
        fwd_name = None
        chat_type = "telegram"

        # Обычный пользователь с открытым профилем
        fwd_user = getattr(origin, "sender_user", None)
        if fwd_user:
            fwd_id = str(fwd_user.id)
            fwd_name = fwd_user.full_name or str(fwd_user.id)

        # Скрытый пользователь — нет ID, писать нельзя
        if not fwd_id:
            fwd_name = getattr(origin, "sender_user_name", None)
            if fwd_name:
                await message.reply_text(
                    f"😕 У контакта *{fwd_name}* закрыт профиль в Telegram.\n"
                    f"Написать ему через бота не получится.",
                    parse_mode="Markdown"
                )
            return

        # Канал или чат
        fwd_chat = getattr(origin, "sender_chat", None) or getattr(origin, "chat", None)
        if not fwd_id and fwd_chat:
            fwd_id = str(fwd_chat.id)
            fwd_name = fwd_chat.title or fwd_chat.username or str(fwd_chat.id)

        if not fwd_id or not fwd_name:
            await message.reply_text("😕 Не удалось определить контакт — возможно у него закрыта приватность.")
            return

        if db.is_wazzup_contact_known(fwd_id):
            rows = db._fetchall("SELECT company_name FROM wazzup_contact_map WHERE chat_id=%s", (fwd_id,))
            if rows:
                await message.reply_text(f"✅ Контакт *{fwd_name}* уже привязан к *{rows[0]['company_name']}*", parse_mode="Markdown")
            return

        import uuid as _uuid_fwd
        link_key = str(_uuid_fwd.uuid4())[:8]
        entry = {
            "chat_id": fwd_id,
            "channel_id": "ddd24a95-9304-4098-a320-3e47fcd1020a",
            "wazzup_name": fwd_name,
            "chat_type": chat_type,
            "link_key": link_key,
        }
        _pending_links[link_key] = entry
        # Используем стек как и везде
        if user.id not in _pending_links or not isinstance(_pending_links.get(user.id), list):
            _pending_links[user.id] = []
        _pending_links[user.id].append(entry)
        await message.reply_text(
            f"👤 Контакт: *{fwd_name}*\n\nКак этот клиент называется в МойСклад?\n_(напиши название или часть названия)_",
            parse_mode="Markdown"
        )
        return

    # В группе ИДЕНТИФИКАЦИЯ — обрабатываем ввод названия компании
    wazzup_id_chat = int(os.getenv("WAZZUP_ID_CHAT_ID", "0"))
    if wazzup_id_chat and chat_id == wazzup_id_chat:
        if not text or text.startswith("/"):
            return
        # Удаляем сообщение менеджера чтобы не засорять группу
        try:
            await message.delete()
        except Exception:
            pass
        # Если у этого пользователя нет pending — ищем любой активный pending в группе
        if user and user.id not in _pending_links:
            for uid, pl in list(_pending_links.items()):
                if isinstance(uid, int) and isinstance(pl, list) and pl:
                    _pending_links[user.id] = pl
                    break
                elif isinstance(uid, int) and isinstance(pl, dict) and "wazzup_name" in pl:
                    _pending_links[user.id] = [pl]
                    break
        logger.info(f"ИДЕНТИФИКАЦИЯ: user={user.id if user else None} pending={user.id in _pending_links if user else False} all_keys={[k for k in _pending_links.keys() if isinstance(k, int)]}")
        if user and user.id not in _pending_links:
            return

    # Сохраняем все сообщения в историю чата
    if text and user:
        db.save_message(
            chat_id=chat_id,
            user_id=user.id,
            user_name=user.full_name,
            text=text[:1000],  # обрезаем очень длинные
        )

    # 1. Сохраняем документы в базу (фото берём из МойСклад)
    if message.document:
        fname = message.document.file_name or ""
        if any(fname.lower().endswith(ext) for ext in [".pdf", ".xlsx", ".xls", ".docx"]):
            await save_media(message, "document")
            # Если это прайс — помечаем отдельно
            if any(w in fname.lower() for w in ["прайс", "price", "price-list"]):
                db.save_price(
                    file_id=message.document.file_id,
                    filename=fname,
                    chat_id=chat_id,
                    uploader=user.full_name
                )
                await message.reply_text("✅ Прайс сохранён в базу!")

    # Видео-форварды от собственника/партнёра → сохраняем как контент
    if message.video and user and user.id in {OWNER_CHAT_ID, PARTNER_CHAT_ID}:
        await save_media(message, "video")

    if not text:
        return

    # 2. Автоматическое извлечение задач (анализируем ВСЕ сообщения руководителя)
    # Список ID руководителей — добавь в .env
    manager_ids_str = os.getenv("MANAGER_IDS", "")
    manager_ids = [int(x) for x in manager_ids_str.split(",") if x.strip()]

    # Логируем ID для диагностики
    logger.info(f"Message from user.id={user.id}, name={user.full_name}, chat_id={message.chat_id}, manager_ids={manager_ids}")

    # ── Ассистент выключен для ВСЕХ, включая собственника (27.08.2026) ──────
    # Решение собственника: бот только рассылает согласованные уведомления,
    # на обращения не отвечает никому. Диспетчер Claude, интент-роутер и все
    # ответы ниже больше не вызываются — код оставлен, чтобы включение было
    # снятием этого блока, а не восстановлением по истории.
    # Стоит ПОСЛЕ сохранения истории и медиа: утренние сводки, дайджест
    # переписок и база документов питаются из сообщений в группах.
    # Водителей и логистов не касается — у них свои handler'ы
    # (driver_checklist, route_*), они отрабатывают раньше общего.
    if chat_id == (user.id if user else 0):   # в личке — одна строка, в группах молчим
        await safe_reply(BOT_NOTIFY_ONLY_MSG, parse_mode="Markdown")
    return

    # 4. Реагируем на обращение к боту
    # Автоматически реагируем на IT-проблемы даже без обращения "Эф,"
    IT_KEYWORDS = [
        "телеграм не", "telegram не", "амо не", "амосрм", "amocrm",
        "crm не", "срм не", "не отправляется", "не загружается",
        "не проходят звонки", "звонки не", "почта не", "не приходит письмо",
        "не работает телеграм", "не работает амо", "не работает crm",
        "слетела интеграция", "нет сообщений в амо", "не открывается амо",
    ]
    text_lower_it = text.lower()
    if not is_bot_addressed(text) and any(kw in text_lower_it for kw in IT_KEYWORDS):
        await message.reply_text(
            "По техническим вопросам (Telegram, amoCRM, звонки, почта) "
            "пишите в группу **IT8 & ОП ФИШ ТУ БИЗНЕС** 🛠",
            parse_mode="Markdown"
        )
        return


    if not is_bot_addressed(text):
        return

    query = clean_query(text)

    # ── Всё через Claude — он сам разбирается что нужно ──
    # typing — косметика; сетевой дёрг к api.telegram.org не должен ронять весь handler
    # (24.06.2026 — ConnectTimeout здесь убил ответ на «Эф, когда доставка в Красногорск»)
    try:
        await message.reply_chat_action("typing")
    except Exception as e:
        logger.warning(f"reply_chat_action(typing) failed (non-fatal): {e}")
    context_data = db.get_context_summary()
    chat_history = db.format_history(chat_id, limit=40)
    memories = db.format_memories()

    logger.info(f"Dispatching query='{query}' from '{user.full_name}'")
    result = await dispatch(query, user.full_name, context_data,
                            chat_history=chat_history, memories=memories)
    logger.info(f"Dispatch result: {result}")
    action = result.get("action", "answer")
    params = result.get("params", {})

    if action == "get_report":
        await cmd_report(update, context)

    elif action == "get_debtors":
        await message.reply_chat_action("typing")
        debtors = await get_all_debtors()
        text = format_debtors_ms(debtors)
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "get_debt":
        debt_query = params.get("query", "")
        await message.reply_chat_action("typing")
        counterparties = await get_counterparty_balance(debt_query)
        text = format_counterparty_balance(counterparties, debt_query)
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "find_counterparty":
        cp_query = params.get("query", "")
        await message.reply_chat_action("typing")
        counterparties = await find_counterparty_info(cp_query)
        text = format_counterparty_info(counterparties, cp_query)
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "get_group_debts":
        raw_tag = params.get("tag", "")
        tag = resolve_tag(raw_tag)
        await message.reply_chat_action("typing")
        items = await get_debtors_by_tag(tag)
        text = format_debtors_by_tag(items, tag)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...уточни запрос_"
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "get_group_clients":
        raw_tag = params.get("tag", "")
        tag = resolve_tag(raw_tag)
        await message.reply_chat_action("typing")
        items = await get_clients_by_tag(tag)
        text = format_clients_by_tag(items, tag)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...слишком много, уточни_"
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "get_overdue_debt":
        raw_tag = params.get("tag", "")
        raw_query = params.get("query", "")
        brief = params.get("brief", False)
        tag = resolve_tag(raw_tag) if raw_tag else None
        await message.reply_chat_action("typing")
        items = await get_overdue_demands(tag=tag, query=raw_query)

        # None означает что клиент не найден в МойСклад
        if items is None:
            await message.reply_text(
                f"❌ Клиент *{raw_query}* не найден в МойСклад.\n"
                f"Уточни название — например, часть названия компании.",
                parse_mode="Markdown"
            )
            return

        label = raw_query or (tag or None)
        if brief and not raw_query:
            text = format_overdue_summary(items)
        else:
            text = format_overdue_demands(items, tag=label)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...уточни запрос_"
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "prepare_reminders":
        USER_MANAGER_TAGS = {
            "карина": "баласанян", "баласанян": "баласанян",
            "инесса": "скляр", "скляр": "скляр",
            "руслан": "белов", "белов": "белов",
                        "ирина": "дьяченко", "дьяченко": "дьяченко",
        }
        USER_MANAGER_DISPLAY = {
            "баласанян": "Карина Баласанян",
            "скляр": "Инесса Скляр",
            "белов": "Руслан Белов",
            "дьяченко": "Ирина Дьяченко",
        }
        full_name_lower = user.full_name.lower()
        manager_tag = None
        manager_display = user.full_name
        for key, tag in USER_MANAGER_TAGS.items():
            if key in full_name_lower:
                manager_tag = tag
                manager_display = USER_MANAGER_DISPLAY.get(tag, user.full_name)
                break
        # Руководитель может указать тег явно
        if not manager_tag and params.get("tag"):
            manager_tag = resolve_tag(params["tag"])
            manager_display = USER_MANAGER_DISPLAY.get(manager_tag, params["tag"].capitalize())
        raw_query = params.get("query", "")
        await message.reply_chat_action("typing")
        items = await get_overdue_demands(tag=manager_tag, query=raw_query)
        if not items:
            await message.reply_text("✅ Просроченных клиентов нет — напоминания не нужны.")
        else:
            header = (
                f"📋 *Напоминания об оплате — {manager_display}*\n"
                f"{len(items)} клиентов · скопируй и отправь каждому"
            )
            await message.reply_text(header, parse_mode="Markdown")
            for c in sorted(items, key=lambda x: x["overdue_sum"], reverse=True):
                reminder = format_debt_reminder(c)
                label = f"💬 {c['name']} — {fmt_money(c['overdue_sum'])}\n\n{reminder}"
                await message.reply_text(label)

    elif action == "find_photo":
        photo_query = params.get("query", query)
        await search_and_send_photo(update, context, photo_query)

    elif action == "get_price":
        # Сначала пробуем МойСклад
        ms_token = os.getenv("MOYSKLAD_TOKEN")
        if ms_token:
            await message.reply_chat_action("typing")
            products = await get_price_list(limit=50)
            if products:
                text = format_price_list(products)
                # Telegram ограничивает 4096 символов
                if len(text) > 4000:
                    text = text[:3900] + "\n\n_...показаны первые позиции_"
                await message.reply_text(text, parse_mode="Markdown")
                return
        await cmd_price(update, context)

    elif action == "ms_search":
        # Поиск товара в МойСклад — Claude разбирает запрос на фильтры
        ms_query = params.get("query", query)
        await message.reply_chat_action("typing")
        parsed = await parse_product_query(ms_query)
        logger.info(f"parse_product_query result: {parsed}")
        
        # Принудительный in_stock если пользователь явно спросил "в наличии" / "есть на складе"
        stock_keywords = ["в наличии", "на складе", "есть ли", "что есть", "имеется"]
        if any(kw in ms_query.lower() for kw in stock_keywords):
            parsed.setdefault("filters", {})["in_stock"] = True
            logger.info("Forced in_stock=True based on query keywords")
        
        products = await search_products_filtered(parsed)
        if not products:
            products = await search_products(ms_query)
        text = format_products(products, ms_query)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...слишком много результатов, уточни запрос_"
        await message.reply_text(text, parse_mode="Markdown")

        # Если один товар и есть фото — пробуем прислать
        if len(products) == 1 and products[0].get("image_href"):
            try:
                img_bytes = await download_image(products[0]["image_href"])
                if img_bytes:
                    import io as _io
                    await message.reply_photo(
                        photo=_io.BytesIO(img_bytes),
                        caption=f"📸 {products[0]['name']}"
                    )
            except Exception as e:
                logger.warning(f"Не удалось отправить фото из МойСклад: {e}")

    elif action == "find_buyers":
        product = params.get("product", "")
        period_days = params.get("period_days", 30)
        if not product:
            await message.reply_text("❌ Не указан товар.")
            return
        await message.reply_chat_action("typing")
        await message.reply_text(f"🔍 Ищу покупателей *{product}* за последние {period_days} дней...", parse_mode="Markdown")
        from moysklad import get_buyers_by_product
        result = await get_buyers_by_product(product, period_days=period_days)
        buyers = result.get("buyers", []) if isinstance(result, dict) else result
        found_name = result.get("product_name", product) if isinstance(result, dict) else product
        if not buyers:
            await message.reply_text(
                f"❌ Покупателей *{found_name}* за последние {period_days} дней не найдено.\n"
                f"_Искал товар: {found_name}_", parse_mode="Markdown")
            return
        lines = [f"👥 *Покупатели {found_name}* за {period_days} дней ({len(buyers)}):\n"]

        MANAGER_TAG_MAP = {
            "баласанян": "Карина Баласанян", "белов": "Руслан Белов",
            "скляр": "Инесса Скляр", "дьяченко": "Ирина Дьяченко",
        }
        SPEC_TAGS = {"опт", "хорека", "розница"}

        for b in buyers:
            tags = b.get("tags", [])
            tags_lower = [t.lower() for t in tags]
            spec = next((t.capitalize() for t in tags_lower if t in SPEC_TAGS), "—")
            manager = next((MANAGER_TAG_MAP[t] for t in tags_lower if t in MANAGER_TAG_MAP), "Не назначен")
            lines.append(
                f"👤 *{b['name']}*\n"
                f"   👔 Менеджер: {manager}\n"
                f"   🏷 Категория: {spec}"
            )
        text = "\n\n".join(lines)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...и ещё_"
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "get_delivery_days":
        address = params.get("address", "")
        if not address:
            await message.reply_text("❌ Укажи адрес или город.")
            return
        await message.reply_chat_action("typing")
        from moysklad import check_delivery_schedule, DELIVERY_CITIES_COORDS, _CITY_INDEX, WEEKDAYS_RU, geocode_address, _haversine, MOSCOW_AGGLOMERATION_KEYWORDS

        # Текстовый поиск по городу
        address_lower = address.lower()
        found_keyword = None
        for keyword in sorted(_CITY_INDEX.keys(), key=len, reverse=True):
            if keyword in address_lower:
                found_keyword = keyword
                break

        if found_keyword:
            info = _CITY_INDEX[found_keyword]
            canonical = info["canonical"]
            days = [WEEKDAYS_RU[d] for d in sorted(info["days"])]
            days_str = ", ".join(days)
            await message.reply_text(
                f"🚛 *{canonical}*\n📅 Дни доставки: *{days_str}*",
                parse_mode="Markdown"
            )
            return

        # Московский адрес?
        if "москва" in address_lower or "moscow" in address_lower:
            await message.reply_text("🚛 *Москва* — доставляем в любой рабочий день.", parse_mode="Markdown")
            return

        # Ближняя агломерация (Красногорск, Реутов, Балашиха и т.п.) — до геокодера,
        # т.к. Яндекс по голому названию города часто отдаёт пустой результат
        for kw, canonical in MOSCOW_AGGLOMERATION_KEYWORDS.items():
            if kw in address_lower:
                await message.reply_text(
                    f"🚛 *{canonical}* — московская агломерация, доставляем в любой рабочий день.",
                    parse_mode="Markdown"
                )
                return

        # Геокодируем
        coords = await geocode_address(address)
        if not coords:
            await message.reply_text(f"😕 Не удалось определить направление для адреса: {address}")
            return

        lat, lon = coords
        dist_from_moscow = _haversine(lat, lon, 55.7558, 37.6173)

        # Ищем ближайший маршрутный город (из расписания)
        nearest_city = None
        nearest_dist = float("inf")
        for city, (clat, clon) in DELIVERY_CITIES_COORDS.items():
            dist = _haversine(lat, lon, clat, clon)
            if dist < nearest_dist:
                nearest_dist = dist
                nearest_city = city

        def _days_for(city_name):
            for _kw, _info in _CITY_INDEX.items():
                if _info["canonical"] == city_name:
                    return [WEEKDAYS_RU[d] for d in sorted(_info["days"])]
            return []

        # 1) Очень близко (≤15 км) к маршрутному городу → это его маршрут
        if nearest_city and nearest_dist <= 15:
            days = _days_for(nearest_city)
            days_str = ", ".join(days) if days else "уточни у руководителя"
            await message.reply_text(
                f"🚛 *{address.split(',')[0].strip()}* — направление *{nearest_city}* ({round(nearest_dist)} км)\n"
                f"📅 Дни доставки: *{days_str}*",
                parse_mode="Markdown"
            )
            return

        # 2) В пределах московской агломерации (<35 км от центра) → любой рабочий день
        if dist_from_moscow < 35:
            await message.reply_text("🚛 Адрес в московской агломерации — доставляем в любой рабочий день.", parse_mode="Markdown")
            return

        # 3) Дальний матч до 25 км → выдаём с пометкой «близко к»
        if nearest_city and nearest_dist <= 25:
            days = _days_for(nearest_city)
            days_str = ", ".join(days) if days else "уточни у руководителя"
            await message.reply_text(
                f"🚛 Адрес близко к *{nearest_city}* ({round(nearest_dist)} км)\n"
                f"📅 Дни доставки: *{days_str}*",
                parse_mode="Markdown"
            )
            return

        # 4) Не входит ни в одно направление МО
        await message.reply_text(
            f"😕 Адрес *{address}* не входит ни в одно наше направление МО.\n"
            f"Уточни у руководителя.",
            parse_mode="Markdown"
        )

    elif action == "reconciliation":
        buyer_query = params.get("buyer", "")
        date_from = params.get("date_from", f"{datetime.now().year}-01-01")
        date_to = params.get("date_to", datetime.now().strftime("%Y-%m-%d"))

        await message.reply_chat_action("typing")

        # Ищем контрагента
        counterparties = await get_counterparty_balance(buyer_query)
        if not counterparties:
            await message.reply_text(
                f"❌ Компания *{buyer_query}* не найдена в МойСклад.",
                parse_mode="Markdown"
            )
            return

        cp = counterparties[0]
        cp_id = cp.get("id", "")
        cp_name = cp.get("name", buyer_query)

        await message.reply_text(
            f"📊 Формирую акт сверки *{cp_name}*\n"
            f"📅 Период: {date_from} — {date_to}\n"
            f"⏳ Запрашиваю данные из МойСклад...",
            parse_mode="Markdown"
        )

        try:
            import io as _io
            from reconciliation_generator import generate_reconciliation_pdf
            from moysklad import get_reconciliation_data

            # Получаем данные
            rec_data = await get_reconciliation_data(cp_id, date_from, date_to)

            if not rec_data or not rec_data.get("rows"):
                await message.reply_text(
                    f"😕 За период {date_from} — {date_to} операций с *{cp_name}* не найдено.",
                    parse_mode="Markdown"
                )
                return

            pdf_bytes = generate_reconciliation_pdf(rec_data)

            # Отправляем в группу
            group_chat_id = int(os.getenv("GROUP_CHAT_ID", "0"))
            target = group_chat_id or message.chat_id
            closing = rec_data.get("closing_balance", 0)
            if closing > 0:
                balance_str = f"💰 Долг клиента: *{closing:,.2f} руб.*"
            elif closing < 0:
                balance_str = f"💰 Переплата: *{abs(closing):,.2f} руб.*"
            else:
                balance_str = "✅ Взаиморасчёты согласованы"
            caption = (
                f"📊 *Акт сверки — {cp_name}*\n"
                f"📅 {date_from} — {date_to}\n"
                f"{balance_str}"
            )
            await context.bot.send_document(
                chat_id=target,
                document=_io.BytesIO(pdf_bytes),
                filename=f"Акт_сверки_{cp_name[:30]}_{date_to}.pdf",
                caption=caption,
                parse_mode="Markdown"
            )
            if target != message.chat_id:
                await message.reply_text("✅ Акт сверки отправлен в группу.")

        except Exception as e:
            logger.error(f"reconciliation error: {e}", exc_info=True)
            await message.reply_text(f"❌ Ошибка формирования акта: {e}")
        return

    elif action == "generate_contract":
        # Договоры оформляются только в сервисе «Документы» (см. CONTRACT_MOVED_MSG).
        await message.reply_text(CONTRACT_MOVED_MSG, parse_mode="Markdown")
        return

    elif action == "manager_activity":
        days = int(params.get("days", 7))
        manager_filter = params.get("manager", "")
        if manager_filter.lower() in ("все", "all", ""):
            manager_filter = None

        # Маппинг имён → фамилий для поиска в БД
        NAME_MAP = {
            "инесса": "скляр", "скляр": "скляр", "скляр инесса ионасовна": "скляр",
            "карина": "баласанян", "баласанян": "баласанян", "баласанян карина владимировна": "баласанян",
                        "ирина": "дьяченко", "дьяченко": "дьяченко",
            "руслан": "белов", "белов": "белов", "белов руслан владимирович": "белов",
        }
        if manager_filter:
            manager_filter = NAME_MAP.get(manager_filter.lower(), manager_filter.split()[0].lower() if manager_filter else manager_filter)

        await message.reply_chat_action("typing")
        rows = db.get_manager_activity(days=days, manager_name=manager_filter)

        if not rows:
            await message.reply_text(f"😕 Нет данных за последние {days} дней.")
            return

        from moysklad import get_manager_stats_ms, MANAGER_TAGS

        lines = [f"📊 *Активность менеджеров за {days} дней*\n"]
        for r in rows:
            mgr = r["manager"]
            msg_count = r.get("msg_count", 0)
            msg_clients = r.get("msg_clients", 0)
            call_count = r.get("call_count", 0)
            call_clients = r.get("call_clients", 0)
            avg_dur = r.get("avg_duration", 0)
            avg_str = f" · ср. {avg_dur//60}:{avg_dur%60:02d}" if avg_dur else ""

            # Уникальные клиенты по всем каналам
            total_unique = len(set(list(range(msg_clients)) + list(range(msg_clients, msg_clients + call_clients))))
            # Упрощённо: берём максимум из двух (точнее не посчитать без JOIN)
            total_unique = max(msg_clients, call_clients)

            # Ищем тег менеджера для запроса в МойСклад
            ms_tag = None
            for tag_key, tag_name in MANAGER_TAGS.items():
                if tag_key.lower() in mgr.lower() or mgr.lower() in tag_name.lower():
                    ms_tag = tag_key
                    break

            lines.append(f"👤 *{mgr}*")
            if msg_count:
                lines.append(f"  💬 Сообщений: {msg_count} ({msg_clients} клиентов)")
            if call_count:
                lines.append(f"  📞 Звонков: {call_count} ({call_clients} клиентов){avg_str}")
            lines.append(f"  🤝 Всего контактов за период: {total_unique}")

            # Данные из МойСклад
            if ms_tag:
                try:
                    ms_stats = await get_manager_stats_ms(ms_tag)
                    lines.append(f"  📋 База МойСклад: {ms_stats['total']} компаний")
                    lines.append(f"  🔥 Активных (60 дн): {ms_stats['active']} компаний")
                except Exception:
                    pass
            lines.append("")

        await message.reply_text("\n".join(lines), parse_mode="Markdown")

    elif action == "op_report":
        await cmd_op_report(update, context)
        return

    elif action == "aging":
        await cmd_aging(update, context)
        return

    elif action == "search_mentions":
        product = params.get("product", "")
        days = int(params.get("days", 7))
        manager_filter = params.get("manager", "")

        if not product:
            await message.reply_text("❌ Укажи товар для поиска.")
            return

        await message.reply_chat_action("typing")

        # Разбиваем на несколько товаров если через запятую
        # Добавляем словоформы — обрезаем до основы (первые 5+ символов)
        raw_keywords = [p.strip().lower() for p in product.replace(" и ", ",").split(",") if p.strip()]
        keywords = []
        for kw in raw_keywords:
            keywords.append(kw)
            # Добавляем основу слова если длиннее 5 символов
            if len(kw) > 5:
                keywords.append(kw[:5])
        keywords = list(set(keywords))

        rows = db.search_wazzup_mentions(keywords, days=days, manager_name=manager_filter or None)
        call_rows = db.search_call_mentions(keywords, days=days, manager_name=manager_filter or None)

        if not rows and not call_rows:
            await message.reply_text(
                f"😕 Упоминаний *{product}* за последние {days} дней не найдено.\n"
                f"_Данные накапливаются с момента подключения._",
                parse_mode="Markdown"
            )
            return

        lines = [f"🔍 *Упоминания «{product}»* за {days} дней\n"]

        # Переписки
        if rows:
            by_manager = {}
            unknown = []
            for row in rows:
                mgr = row.get("manager_name") or "Неизвестно"
                if mgr == "Неизвестно":
                    unknown.append(row)
                else:
                    by_manager.setdefault(mgr, []).append(row)

            lines.append("💬 *Переписки:*")
            for mgr, msgs in sorted(by_manager.items()):
                clients = list({r.get("client_name") or r.get("contact_name", "") for r in msgs if r.get("client_name") or r.get("contact_name")})
                lines.append(f"👤 *{mgr}* — {len(msgs)} сообщений, {len(clients)} клиентов:")
                for c in clients[:10]:
                    lines.append(f"  • {c}")
                if len(clients) > 10:
                    lines.append(f"  _...и ещё {len(clients)-10}_")
                lines.append("")

            if unknown:
                clients_unk = list({r.get("client_name") or r.get("contact_name", "") for r in unknown if r.get("client_name") or r.get("contact_name")})
                lines.append(f"❓ *Не идентифицированы* — {len(unknown)} сообщений, {len(clients_unk)} контактов:")
                for c in clients_unk[:10]:
                    lines.append(f"  • {c}")
                if len(clients_unk) > 10:
                    lines.append(f"  _...и ещё {len(clients_unk)-10}_")
                lines.append("")

        # Звонки
        if call_rows:
            by_manager_calls = {}
            for row in call_rows:
                mgr = row.get("manager_name") or "Неизвестно"
                by_manager_calls.setdefault(mgr, []).append(row)

            lines.append("📞 *Звонки:*")
            for mgr, calls in sorted(by_manager_calls.items()):
                clients = list({r.get("src_num", "") for r in calls if r.get("src_num")})
                lines.append(f"👤 *{mgr}* — {len(calls)} звонков, {len(clients)} клиентов:")
                for c in clients[:10]:
                    lines.append(f"  • {c}")
                if len(clients) > 10:
                    lines.append(f"  _...и ещё {len(clients)-10}_")
                lines.append("")

        text = "\n".join(lines)
        if len(text) > 4000:
            text = text[:3900] + "\n\n_...уточни запрос_"
        await message.reply_text(text, parse_mode="Markdown")

    elif action == "find_contact":
        contact_query = params.get("query", "")
        contacts = db.search_contacts(contact_query)
        if contacts:
            lines = [f"📞 *{c['name']}* — {c['phone']} ({c.get('company', '')})" for c in contacts]
            await message.reply_text("\n".join(lines), parse_mode="Markdown")
        else:
            await message.reply_text(f"Контакт '{contact_query}' не найден в базе.")

    elif action == "answer":
        text = params.get("text")
        if text:
            await message.reply_text(text)
        else:
            # Claude не дал готовый ответ — спрашиваем отдельно
            response = await smart_answer(query, user.full_name, context_data)
            await message.reply_text(response)

    else:
        # Неизвестное действие — текстовый ответ
        response = await smart_answer(query, user.full_name, context_data)
        await message.reply_text(response)

# ─── Канал «Мониторинг» — закупочные прайсы поставщиков ────────────────────
# План фичи: F2B второй мозг/plans/2026-05-15-tg-канал-мониторинг-цен-поставщиков.md
# Обработка vision'ом — на стороне Claude Code (скилл update-market-intel),
# бот только сохраняет сырьё в БД и медиа на persistent volume Amvera.
MARKET_INTEL_CHAT_ID = int(os.getenv("MARKET_INTEL_CHAT_ID", "-1002964644525"))
# Публичный канал @fishto_biz («FISHTOBIZ info», id -1001691680651) → зеркалим
# Новости в карточку Яндекс Бизнеса. Ловим channel_post, кладём в БД, публикует
# f2b-publisher. ВНИМАНИЕ: -1002344232944 — это НЕ этот канал, а «FISH TO BUSINESS
# opt» (опт-прайс публикатора, publishers.py OPT_CHANNEL_ID). С 27.07 по 30.07 тут
# по ошибке стоял именно opt-id — посты @fishto_biz не совпадали, в БД не писались,
# карточка не обновлялась. Правильный id новостного канала — -1001691680651.
FISHTOBIZ_CHAT_ID = int(os.getenv("FISHTOBIZ_CHAT_ID", "-1001691680651"))
MARKET_INTEL_DIR = os.getenv("MARKET_INTEL_DIR", "/data/market-intel")


async def handle_market_intel_post(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Сохраняет channel_post из канала «Мониторинг»: текст + медиа."""
    msg = update.channel_post or update.edited_channel_post
    if not msg:
        return
    # Diagnostic: всегда логируем chat_id, чтобы видеть, какие каналы вообще достигают handler'а.
    # При несовпадении с whitelist — выходим, но запись в логе остаётся.
    logger.info(
        f"market_intel: channel_post received chat_id={msg.chat_id} "
        f"chat_title={getattr(msg.chat, 'title', '?')} "
        f"msg_id={msg.message_id} expected_chat_id={MARKET_INTEL_CHAT_ID}"
    )
    # @fishto_biz → Новости на карточку Яндекс Бизнеса (источник вместо t.me/s/).
    # Ветка стоит ДО whitelist «Мониторинга»: handle_market_intel_post —
    # единственный channel_post-handler в group 0, значит через него проходят все
    # посты каналов. Здесь только сохраняем в БД, публикует f2b-publisher.
    if msg.chat_id == FISHTOBIZ_CHAT_ID:
        try:
            photo_file_id = msg.photo[-1].file_id if msg.photo else None
            has_video = bool(msg.video) or bool(
                msg.document and (msg.document.mime_type or "").startswith("video/"))
            db.save_channel_post(
                message_id=msg.message_id,
                channel_chat_id=msg.chat_id,
                text=(msg.text or msg.caption or ""),
                photo_file_id=photo_file_id,
                has_video=has_video,
                media_group_id=getattr(msg, "media_group_id", None),
            )
            logger.info(f"fishto_biz: пост {msg.message_id} сохранён для карточки Яндекс")
        except Exception as e:
            logger.error(f"fishto_biz: не смог сохранить пост {msg.message_id}: {e}")
        return

    if msg.chat_id != MARKET_INTEL_CHAT_ID:
        return  # whitelist по chat_id

    # Тип сообщения и file_id (если есть)
    file_id = None
    file_ext = None
    original_filename = None  # 29.05: сохраняем оригинальное имя файла из TG как контекст для Sonnet
    if msg.photo:
        file_id = msg.photo[-1].file_id  # наибольшее разрешение
        file_ext = "jpg"
        msg_type = "photo"
    elif msg.document:
        file_id = msg.document.file_id
        # выбираем расширение по mime/имени
        fname = msg.document.file_name or ""
        original_filename = fname or None
        if "." in fname:
            file_ext = fname.rsplit(".", 1)[-1].lower()[:8]
        else:
            mime = (msg.document.mime_type or "").lower()
            file_ext = "pdf" if "pdf" in mime else "bin"
        msg_type = "document"
    else:
        msg_type = "text"

    text_raw = msg.text or msg.caption or ""
    # python-telegram-bot 21+: forward_from_chat / forward_sender_name удалены,
    # вместо них единое поле forward_origin (MessageOrigin*).
    forward_from = None
    origin = getattr(msg, "forward_origin", None)
    if origin is not None:
        chat = getattr(origin, "chat", None)
        if chat is not None:
            forward_from = chat.title or chat.username or ""
        else:
            sender_user = getattr(origin, "sender_user", None)
            if sender_user is not None:
                forward_from = sender_user.full_name or sender_user.username or ""
            else:
                forward_from = getattr(origin, "sender_user_name", None) or getattr(origin, "sender_chat", None)
                if hasattr(forward_from, "title"):
                    forward_from = forward_from.title

    # Подпись автора поста. Есть только если в настройках канала включено
    # «Подписывать сообщения» (включено 24.09.2026) — иначе Telegram отдаёт пост
    # от имени канала и различить Кристину с Александрой нечем. Нужна для блока
    # «закупочный контур» в пятничной сводке дисциплины.
    author_signature = (getattr(msg, "author_signature", None) or "").strip() or None

    # Скачиваем медиа на persistent volume (если есть)
    file_path = None
    if file_id:
        try:
            ym = msg.date.strftime("%Y-%m") if msg.date else datetime.utcnow().strftime("%Y-%m")
            month_dir = os.path.join(MARKET_INTEL_DIR, ym)
            os.makedirs(month_dir, exist_ok=True)
            file_path = os.path.join(month_dir, f"{msg.message_id}.{file_ext}")
            tg_file = await context.bot.get_file(file_id)
            await tg_file.download_to_drive(file_path)
        except Exception as e:
            logger.error(f"market_intel: download failed for msg {msg.message_id}: {e}")
            file_path = None  # запись в БД всё равно создаём, но без файла

    saved_id = db.save_market_intel_message(
        tg_msg_id=msg.message_id,
        chat_id=msg.chat_id,
        posted_at=msg.date or datetime.utcnow(),
        msg_type=msg_type,
        text_raw=text_raw,
        file_path=file_path,
        file_ext=file_ext,
        forward_from=forward_from,
        original_filename=original_filename,
        author_signature=author_signature,
    )
    if saved_id:
        logger.info(
            f"market_intel: saved id={saved_id} tg_msg={msg.message_id} type={msg_type} "
            f"file={'yes' if file_path else 'no'} fwd={forward_from or '-'} "
            f"author={author_signature or '-'}"
        )
    else:
        logger.info(f"market_intel: duplicate tg_msg={msg.message_id} skipped")


async def save_media(message: Message, media_type: str):
    """Сохраняет фото/документ в базу с тегами из подписи."""
    caption = message.caption or ""
    chat_id = message.chat_id
    user = message.from_user.full_name if message.from_user else "unknown"

    if media_type == "photo":
        file_id = message.photo[-1].file_id  # берём наибольшее разрешение
        if not caption:
            # Уведомляем что фото сохранено без тега
            await message.reply_text(
                "Фото сохранено в базу без подписи.\n"
                "Чтобы его можно было найти, напиши следующим сообщением название товара — например: форель трим С",
            )
    elif media_type == "video":
        file_id = message.video.file_id
        if not caption:
            await message.reply_text(
                "Видео сохранено в базу без подписи.\n"
                "Чтобы его можно было найти, напиши следующим сообщением название товара.",
            )
    else:
        file_id = message.document.file_id
        caption = caption or message.document.file_name or ""

    db.save_media(
        file_id=file_id,
        media_type=media_type,
        caption=caption,
        chat_id=chat_id,
        uploader=user,
        date=datetime.now().isoformat()
    )

async def search_photo_in_content_channel(context: ContextTypes.DEFAULT_TYPE, query: str) -> list:
    """Ищет фото в канале Контент F2B по ключевым словам."""
    content_chat_id = int(os.getenv("CONTENT_CHAT_ID", "-1001433042091"))
    query_lower = query.lower()
    results = []
    seen = set()

    # Сначала ищем по полному запросу
    photos = db.search_media(query_lower, media_type="photo")
    logger.info(f"search_photo: query='{query_lower}' total_in_db={len(photos)}")
    for p in photos:
        logger.info(f"search_photo: chat_id={p.get('chat_id')} expected={content_chat_id} caption='{(p.get('caption') or '')[:40]}'")
        if p.get("chat_id") == content_chat_id and p["file_id"] not in seen:
            results.append({"file_id": p["file_id"], "caption": p.get("caption", "")})
            seen.add(p["file_id"])

    # Если не нашли — ищем по каждому значимому слову
    if not results:
        words = [w for w in query_lower.split() if len(w) >= 4]
        for word in words:
            photos = db.search_media(word, media_type="photo")
            logger.info(f"search_photo: word='{word}' found={len(photos)}")
            for p in photos:
                if p.get("chat_id") == content_chat_id and p["file_id"] not in seen:
                    results.append({"file_id": p["file_id"], "caption": p.get("caption", "")})
                    seen.add(p["file_id"])
            if results:
                break

    logger.info(f"search_photo: returning {len(results)} for '{query}'")
    return results

async def search_and_send_photo(update: Update, context: ContextTypes.DEFAULT_TYPE, query: str):
    """Ищет фото товара в канале Контент F2B."""
    await update.message.reply_chat_action("upload_photo")

    content_photos = await search_photo_in_content_channel(context, query)
    if content_photos:
        sent = 0
        for p in content_photos[:3]:
            try:
                await update.message.reply_photo(
                    photo=p["file_id"],
                    caption=f"📸 {p['caption']}" if p["caption"] else f"📸 {query}"
                )
                sent += 1
            except Exception as e:
                logger.warning(f"Не удалось отправить фото из Контент: {e}")
        if sent > 0:
            return

    await update.message.reply_text(f"😕 Фото *{query}* не найдено в канале Контент.", parse_mode="Markdown")

async def handle_channel_post(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обрабатывает посты из канала Контент F2B — сохраняет фото в БД."""
    message = update.channel_post
    if not message:
        return

    # Логируем chat_id для диагностики (можно удалить после настройки)
    logger.info(f"channel_post from chat_id={message.chat_id}, title='{message.chat.title}', caption='{message.caption or message.text or ''}'")

    content_chat_id = int(os.getenv("CONTENT_CHAT_ID", "-1001433042091"))
    if message.chat_id != content_chat_id:
        logger.info(f"channel_post: chat_id {message.chat_id} != CONTENT_CHAT_ID {content_chat_id}, пропускаем")
        return

    caption = message.caption or message.text or ""

    if message.photo:
        file_id = message.photo[-1].file_id
        db.save_media(
            file_id=file_id,
            media_type="photo",
            caption=caption,
            chat_id=message.chat_id,
            uploader="Контент F2B",
            date=datetime.now().isoformat()
        )
        logger.info(f"Сохранено фото из канала Контент: '{caption}' file_id={file_id}")

    elif message.document and message.document.mime_type and message.document.mime_type.startswith("image/"):
        file_id = message.document.file_id
        db.save_media(
            file_id=file_id,
            media_type="photo",
            caption=caption or message.document.file_name or "",
            chat_id=message.chat_id,
            uploader="Контент F2B",
            date=datetime.now().isoformat()
        )
        logger.info(f"Сохранено фото-документ из канала Контент: '{caption}'")

    elif message.video:
        file_id = message.video.file_id
        db.save_media(
            file_id=file_id,
            media_type="video",
            caption=caption,
            chat_id=message.chat_id,
            uploader="Контент F2B",
            date=datetime.now().isoformat()
        )
        logger.info(f"Сохранено видео из канала Контент: '{caption}' file_id={file_id}")

    elif message.document and message.document.mime_type and message.document.mime_type.startswith("video/"):
        file_id = message.document.file_id
        db.save_media(
            file_id=file_id,
            media_type="video",
            caption=caption or message.document.file_name or "",
            chat_id=message.chat_id,
            uploader="Контент F2B",
            date=datetime.now().isoformat()
        )
        logger.info(f"Сохранено видео-документ из канала Контент: '{caption}'")

# ─── Запуск ──────────────────────────────────────────────────────────────────

async def cmd_memory(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показывает что Эф помнит."""
    memories = db.get_all_memories()
    if not memories:
        await update.message.reply_text("🧠 Долгосрочная память пуста.")
        return
    lines = ["🧠 *Что я помню:*\n"]
    for m in memories[:20]:
        lines.append(f"• *{m['key']}*: {m['value']}")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def cmd_remember(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Явно запомнить факт: /remember ключ: значение"""
    args = " ".join(context.args) if context.args else ""
    if ":" not in args:
        await update.message.reply_text(
            "Формат: /remember ключ: значение\n"
            "Например: /remember скидка Иванову: 5%"
        )
        return
    key, value = args.split(":", 1)
    db.remember(key.strip(), value.strip())
    await update.message.reply_text(f"✅ Запомнил: *{key.strip()}* → {value.strip()}", parse_mode="Markdown")

async def cmd_add_webhook(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Создаёт вебхуки в МойСклад. /add_webhook"""
    user = update.message.from_user
    manager_ids_str = os.getenv("MANAGER_IDS", "")
    manager_ids = [int(x) for x in manager_ids_str.split(",") if x.strip()]
    if user.id not in manager_ids:
        await update.message.reply_text("⛔ Только для руководителей.")
        return

    import aiohttp
    token = os.getenv("MOYSKLAD_TOKEN")
    _public_domain = os.getenv("RAILWAY_PUBLIC_DOMAIN", "f2b-production.up.railway.app")
    webhook_url = f"https://{_public_domain}/webhook/moysklad"
    api_url = "https://api.moysklad.ru/api/remap/1.2/entity/webhook"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    results = []
    async with aiohttp.ClientSession() as session:
        for action, extra in [("CREATE", {}), ("UPDATE", {"diffType": "NONE"})]:
            payload = {"url": webhook_url, "action": action, "entityType": "customerorder", **extra}
            async with session.post(api_url, headers=headers, json=payload) as resp:
                data = await resp.json()
                if resp.status in (200, 201):
                    results.append(f"✅ customerorder.{action}: id={data.get('id')}")
                else:
                    results.append(f"❌ customerorder.{action}: {data}")

        # counterparty.UPDATE — для алерта об изменении «Дней отсрочки»
        payload_cp = {"url": webhook_url, "action": "UPDATE", "entityType": "counterparty", "diffType": "NONE"}
        async with session.post(api_url, headers=headers, json=payload_cp) as resp:
            data = await resp.json()
            if resp.status in (200, 201):
                results.append(f"✅ counterparty.UPDATE: id={data.get('id')}")
            else:
                results.append(f"❌ counterparty.UPDATE: {data}")

    await update.message.reply_text("Вебхуки МойСклад:\n" + "\n".join(results))

async def cmd_pdz_disabled(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Заглушка для всех старых команд по дебиторке (/pdz, /pdz_results, /pdz_test,
    /pdz_evening, /дебиторка, /debtors). Новая механика — без команд, см. объявление в группе ОП."""
    if update.message:
        await update.message.reply_text(
            "Команда временно отключена. Скоро запустим новую механику работы с дебиторкой — "
            "регламент будет в группе ОП."
        )


async def cmd_pdz_token_check(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Диагностика: проверка какой токен МС в env + жив ли он + есть ли права."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    tok = os.getenv("MOYSKLAD_TOKEN", "")
    if not tok:
        await update.message.reply_text("❌ MOYSKLAD_TOKEN в env не задан!")
        return

    lines = [
        f"🔑 Токен в env: len={len(tok)}",
        f"   prefix={tok[:4]}  suffix={tok[-4:]}",
        "",
    ]

    import aiohttp
    from moysklad import MS_BASE, get_headers
    try:
        async with aiohttp.ClientSession() as session:
            # 1) /context/employee — проверка живого токена
            async with session.get(f"{MS_BASE}/context/employee", headers=get_headers()) as r:
                lines.append(f"/context/employee → {r.status}")
                if r.status == 200:
                    data = await r.json()
                    lines.append(f"   me: {data.get('name', '?')} ({data.get('email', '?')})")

            # 2) /report/counterparty — берём один agent_id и тестируем
            async with session.get(f"{MS_BASE}/entity/customerorder?limit=1", headers=get_headers()) as r:
                if r.status == 200:
                    d = await r.json()
                    if d.get("rows"):
                        href = d["rows"][0]["agent"]["meta"]["href"]
                        aid = href.split("/")[-1]
                        async with session.get(f"{MS_BASE}/report/counterparty/{aid}", headers=get_headers()) as r2:
                            lines.append(f"/report/counterparty/{aid[:8]} → {r2.status}")
                            if r2.status == 200:
                                rd = await r2.json()
                                lines.append(f"   balance: {rd.get('balance')}")
                            else:
                                body = await r2.text()
                                lines.append(f"   body: {body[:200]}")
    except Exception as e:
        lines.append(f"❌ {type(e).__name__}: {e}")

    await update.message.reply_text("\n".join(lines))


async def cmd_pdz_snapshot_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Диагностика Фазы 2 ПДЗ-автоматики: руками запустить снимок и вернуть
    в ЛС количество записей + 3 примера строк. Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    await update.message.reply_text("⏳ Тяну снимок customerorder из МойСклад...")
    try:
        from moysklad import pdz_take_snapshot
        rows = await pdz_take_snapshot(db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка снимка: {e}")
        return

    try:
        inserted = db.save_pdz_snapshot(rows)
    except Exception as e:
        await update.message.reply_text(
            f"⚠️ Снимок получен ({len(rows)} строк), но запись в БД упала: {e}"
        )
        return

    lines = [f"📸 *Снимок ПДЗ*", f"Получено: {len(rows)} · Записано: {inserted}", ""]
    if rows:
        lines.append("*Примеры (первые 3):*")
        for r in rows[:3]:
            bal_raw = r.get("agent_balance")
            bal_str = "—" if bal_raw is None else f"{bal_raw}"
            lines.append(
                f"• `{r.get('order_name','?')}` · {r.get('agent_name','?')} · "
                f"тег={r.get('manager_tag') or '—'} · "
                f"исх={r.get('ppm_initial')} · "
                f"{r.get('payed_sum')}/{r.get('total_sum')} · "
                f"balance={bal_str}"
            )
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def cmd_pdz_events_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Диагностика Фазы 3 ПДЗ-автоматики: руками запускает pdz_process_events_job.
    Отвечает короткой сводкой по событиям и аудиту. Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    await update.message.reply_text("⏳ Запускаю обработку событий обещаний...")
    try:
        from scheduler import pdz_process_events_job
        result = await pdz_process_events_job(context.application, db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    if result is None:
        await update.message.reply_text("⚠️ pdz_process_events_job вернула None")
        return

    err = result.get("error")
    if err:
        await update.message.reply_text(f"⚠️ Job упала: {err}")
        return

    text = (
        f"✅ События: {result.get('events_total', 0)} "
        f"(set:{result.get('set', 0)}, moved:{result.get('moved', 0)}, broken:{result.get('broken', 0)}). "
        f"Аудит ppm_initial: {result.get('initial_changes', 0)} алертов"
    )
    await update.message.reply_text(text)


async def cmd_pdz_html(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """`/pdz_html` — ручной запуск регенерации HTML-отчёта «Дебиторка» (Фаза 5).

    Только собственник (OWNER_CHAT_ID). Запускает pdz_generate_html_job —
    тот рендерит HTML из БД (snapshot + pdz_payment_state, без МС API), кладёт в
    кэш и шлёт собственнику ссылку с токеном TTL 24ч. Команда отвечает
    краткой сводкой результата."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        if update.message:
            await update.message.reply_text("Нет доступа")
        return
    if not update.message:
        return

    await update.message.reply_text("⏳ Регенерирую HTML-отчёт «Дебиторка»...")
    try:
        from scheduler import pdz_generate_html_job
        result = await pdz_generate_html_job(context.application, db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    status = (result or {}).get("status")
    if status == "ok":
        url = result.get("url") or "—"
        size_kb = round(int(result.get("html_size") or 0) / 1024, 1)
        await update.message.reply_text(
            f"✅ Отчёт обновлён ({size_kb} KB)\n{url}",
            disable_web_page_preview=True,
        )
    else:
        err = (result or {}).get("error") or "—"
        await update.message.reply_text(
            f"⚠️ Статус: {status}. Ошибка: {err}"
        )


async def cmd_pdz_overdue_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """`/pdz_overdue_test <тег>` — печатает первые 5 строк просрочки менеджера.
    Тег — фамилия в нижнем регистре (скляр, баласанян, белов, дьяченко, коликов).
    Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    if not context.args:
        await update.message.reply_text(
            "Укажи тег менеджера: `/pdz_overdue_test скляр`",
            parse_mode="Markdown",
        )
        return
    tag = context.args[0].strip().lower()

    await update.message.reply_text(f"⏳ Считаю просрочки для тега «{tag}»...")
    try:
        from moysklad import pdz_overdue_for_manager, fmt_money
        items = await pdz_overdue_for_manager(tag, db=db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    if not items:
        await update.message.reply_text(f"✅ По тегу «{tag}» просрочек нет.")
        return

    # items — список dict, сгруппированный по контрагенту (group_by_agent=True
    # по умолчанию). Показываем ВСЕХ клиентов, разбивая на несколько TG-сообщений
    # по лимиту 3500 символов (запас от лимита Telegram 4096).
    header = f"📋 *Просрочки {tag}* — клиентов: {len(items)}"
    chunks: list[list[str]] = [[header, ""]]
    current_len = len(header) + 2

    def order_word(cnt: int) -> str:
        if cnt % 10 == 1 and cnt % 100 != 11:
            return "заказ"
        if cnt % 10 in (2, 3, 4) and cnt % 100 not in (12, 13, 14):
            return "заказа"
        return "заказов"

    for it in items:
        name = (it.get("agent_name") or "—").replace("*", "").replace("_", "")
        url = it.get("ms_url_first_order") or "#"
        cnt = it.get("orders_count", 0)
        no_pay = it.get("days_no_pay")
        prefix = "🔴 " if (no_pay or 0) >= 21 else ""
        suffix = f" · без платежей {int(no_pay)} дн" if no_pay else ""
        line = (
            f"{prefix}[{name}]({url}) · {cnt} {order_word(cnt)} · "
            f"{it.get('max_days_overdue', 0)} дн · "
            f"{fmt_money(it.get('total_unpaid', 0))}{suffix}"
        )
        if current_len + len(line) + 1 > 3500:
            chunks.append([])
            current_len = 0
        chunks[-1].append(line)
        current_len += len(line) + 1

    for chunk in chunks:
        if not chunk:
            continue
        await update.message.reply_text(
            "\n".join(chunk),
            parse_mode="Markdown",
            disable_web_page_preview=True,
        )


# ─── ПДЗ Фаза 4: тестовые команды ────────────────────────────────────────

# In-memory токен подтверждения для «боевой» рассылки дайджестов.
# Проставляется в cmd_pdz_send_digests_test, сбрасывается через 10 минут
# либо после успешного запуска /pdz_send_digests_test_now.
_PDZ_DIGESTS_CONFIRM_TS = {"ts": None}


async def cmd_pdz_send_digests_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Диагностика Фазы 4: подтверждает намерение разослать боевые дайджесты.
    Ничего не шлёт — только включает окно подтверждения на 10 минут.
    Реальная рассылка — /pdz_send_digests_test_now. Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    from datetime import datetime as _dt
    _PDZ_DIGESTS_CONFIRM_TS["ts"] = _dt.utcnow()
    await update.message.reply_text(
        "⚠️ Сейчас разошлю боевые дайджесты 5 менеджерам. "
        "Подтверди — отправь ещё раз `/pdz_send_digests_test_now`",
        parse_mode="Markdown",
    )


async def cmd_pdz_send_digests_test_now(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Реально запускает pdz_send_digests_job — рассылает боевые дайджесты
    менеджерам в личку. Требует, чтобы перед этим был вызван
    /pdz_send_digests_test (окно подтверждения 10 минут).
    Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    from datetime import datetime as _dt, timedelta as _td
    ts = _PDZ_DIGESTS_CONFIRM_TS.get("ts")
    if not ts or (_dt.utcnow() - ts) > _td(minutes=10):
        await update.message.reply_text(
            "❌ Нет действующего подтверждения. Сначала отправь `/pdz_send_digests_test`",
            parse_mode="Markdown",
        )
        return
    # Сбрасываем токен — повторный вызов потребует нового /pdz_send_digests_test.
    _PDZ_DIGESTS_CONFIRM_TS["ts"] = None

    await update.message.reply_text("⏳ Шлю боевые дайджесты менеджерам...")
    try:
        from scheduler import pdz_send_digests_job
        report = await pdz_send_digests_job(context.application, db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    if not report:
        await update.message.reply_text("⚠️ pdz_send_digests_job вернула пусто")
        return

    lines = ["✅ Дайджесты разосланы. Сводка:"]
    for tag, info in report.items():
        status = info.get("status")
        if status == "ok":
            lines.append(
                f"• {tag} ({info.get('manager','?')}) — {info.get('clients',0)} клиентов, "
                f"{info.get('messages_sent',0)}/{info.get('messages_total',0)} сообщений"
            )
        elif status == "no_overdue":
            lines.append(f"• {tag} — просрочек нет")
        elif status == "no_chat_id":
            lines.append(f"• {tag} ({info.get('manager','?')}) — ⚠️ chat_id не найден ({info.get('clients',0)} клиентов)")
        elif status == "error_fetch":
            lines.append(f"• {tag} — ❌ ошибка получения: {info.get('error','?')}")
        else:
            lines.append(f"• {tag} — {status}")
    await update.message.reply_text("\n".join(lines))


async def cmd_pdz_send_owner_pending_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Диагностика Фазы 4: руками запускает pdz_send_owner_pending_job.
    Результат собственник видит у себя же (job шлёт OWNER_CHAT_ID).
    Доступ — только собственник."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    await update.message.reply_text("⏳ Считаю необработанных клиентов...")
    try:
        from scheduler import pdz_send_owner_pending_job
        result = await pdz_send_owner_pending_job(context.application, db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    if not result:
        await update.message.reply_text("⚠️ pdz_send_owner_pending_job вернула пусто")
        return

    status = result.get("status")
    if status == "all_clear":
        await update.message.reply_text("ℹ️ Сводка: все менеджеры обработали (сообщение отправлено).")
    elif status == "sent":
        await update.message.reply_text(
            f"ℹ️ Сводка: {result.get('managers',0)} менеджеров с необработанными, "
            f"{result.get('messages_sent',0)}/{result.get('messages_total',0)} сообщений отправлено."
        )
    elif status == "no_owner_chat_id":
        await update.message.reply_text("⚠️ OWNER_CHAT_ID не задан в env.")
    elif status == "error":
        await update.message.reply_text(f"❌ Job упал: {result.get('error','?')}")
    else:
        await update.message.reply_text(f"ℹ️ status={status}")


async def cmd_pdz_nopay(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """`/pdz_nopay` — топ-30 должников, дольше всех не плативших.

    Источник — `pdz_payment_state` (приходы paymentin/cashin за окно) плюс
    последний снимок ПДЗ. Долг берём по сальдо контрагента, а не по сумме
    неоплаченных заказов: payedSum в МС не отражает неразнесённые платежи.
    Доступ — только собственник (OWNER_CHAT_ID).

    25.09.2026: заменила `/pdz_breaks` (топ срывов обещаний) — поле «НОВАЯ
    дата оплаты» отменено, журнал обещаний больше не пополняется.
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not update.message:
        return

    from datetime import datetime as _dt
    from zoneinfo import ZoneInfo as _ZI
    from moysklad import PDZ_PAYMENT_WINDOW_DAYS, fmt_money

    today = _dt.now(_ZI("Europe/Moscow")).date()

    try:
        pay_state = db.get_pdz_payment_state() or {}
        latest_snap = db.get_latest_snapshot() or []
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    # Должники по сальдо из снимка + URL любого их заказа.
    agents: dict = {}
    for r in latest_snap:
        aid = r.get("agent_id") or ""
        if not aid:
            continue
        bal_raw = r.get("agent_balance")
        try:
            balance = float(bal_raw) if bal_raw is not None else None
        except Exception:
            balance = None
        if balance is None or balance >= 0:
            continue
        a = agents.setdefault(aid, {
            "name": r.get("agent_name") or "—",
            "tag": r.get("manager_tag") or "—",
            "debt": abs(balance),
            "url": None,
        })
        order_id = r.get("order_id") or ""
        if a["url"] is None and order_id and not order_id.startswith("fifo:"):
            a["url"] = f"https://online.moysklad.ru/app/#customerorder/edit?id={order_id}"

    if not agents:
        await update.message.reply_text("📭 Должников по сальдо нет")
        return

    rows = []
    for aid, a in agents.items():
        last = (pay_state.get(aid) or {}).get("last_payment_date")
        if last:
            try:
                days = (today - last).days
            except Exception:
                days = PDZ_PAYMENT_WINDOW_DAYS
        else:
            days = PDZ_PAYMENT_WINDOW_DAYS  # платежей за всё окно не было
        rows.append({**a, "days_no_pay": days, "has_payment": bool(last)})
    rows.sort(key=lambda x: (-x["days_no_pay"], -x["debt"]))
    rows = rows[:30]

    header = f"🔴 *Без платежей — топ-30* (окно {PDZ_PAYMENT_WINDOW_DAYS} дн)"
    chunks: list[list[str]] = [[header, ""]]
    cur_len = len(header) + 2

    for r in rows:
        name = (r["name"] or "—").replace("*", "").replace("_", "")
        label = f"[{name}]({r['url']})" if r.get("url") else name
        days_str = (f"{r['days_no_pay']} дн"
                    if r["has_payment"] else f"{PDZ_PAYMENT_WINDOW_DAYS}+ дн")
        line = (
            f"{label} · без платежей {days_str} · "
            f"долг {fmt_money(r['debt'])} · менеджер: {r['tag']}"
        )
        if cur_len + len(line) + 1 > 3500:
            chunks.append([])
            cur_len = 0
        chunks[-1].append(line)
        cur_len += len(line) + 1

    for part in ["\n".join(c) for c in chunks if c]:
        await update.message.reply_text(
            part, parse_mode="Markdown", disable_web_page_preview=True
        )

async def cmd_snimi_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """`/snimi_stop <agent_id | часть_имени>` — снять стоп-флаг (Фаза 6).

    Принимает либо UUID контрагента, либо подстроку имени. Если по подстроке
    найдено несколько активных флагов — список выводится и просим уточнить.
    Доступ — только собственник (OWNER_CHAT_ID).
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        if update.message:
            await update.message.reply_text("Нет доступа")
        return
    if not update.message:
        return

    if not context.args:
        await update.message.reply_text(
            "Укажи agent\\_id или часть имени:\n`/snimi_stop <id|имя>`",
            parse_mode="Markdown",
        )
        return

    arg = " ".join(context.args).strip()
    # UUID-эвристика: 4 дефиса, длина 36.
    is_uuid_like = arg.count("-") >= 4 and len(arg) >= 30 and " " not in arg

    target_agent_id = None
    target_name = None
    if is_uuid_like:
        flag = db.get_client_stop_flag(arg)
        if not flag:
            await update.message.reply_text(
                f"❌ Активного стоп-флага по `{arg}` не найдено",
                parse_mode="Markdown",
            )
            return
        target_agent_id = arg
        target_name = flag.get("agent_name") or "—"
    else:
        candidates = db.find_stop_flag_by_name(arg)
        if not candidates:
            await update.message.reply_text(
                f"❌ Активных стоп-флагов по подстроке «{arg}» не найдено"
            )
            return
        if len(candidates) > 1:
            lines = [f"⚠️ Найдено {len(candidates)} активных флагов — уточни:"]
            for c in candidates:
                lines.append(
                    f"• `{c.get('agent_id')}` — {c.get('agent_name') or '—'}"
                    f" [{c.get('status')}]"
                )
            lines.append("\nПовтори с agent\\_id или более точным именем.")
            await update.message.reply_text(
                "\n".join(lines), parse_mode="Markdown"
            )
            return
        target_agent_id = candidates[0].get("agent_id")
        target_name = candidates[0].get("agent_name") or "—"

    username = user.username or str(user.id)
    ok = db.remove_client_stop_flag(target_agent_id, removed_by=f"tg:{username}")
    if not ok:
        await update.message.reply_text(
            f"⚠️ Не удалось снять флаг по `{target_agent_id}`",
            parse_mode="Markdown",
        )
        return

    safe_name = (target_name or "—").replace("*", "").replace("_", "")
    await update.message.reply_text(
        f"✅ Стоп-флаг снят: {safe_name}",
    )


async def cmd_list_stops(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """`/list_stops` — список активных стоп-флагов (Фаза 6).

    Доступ — только собственник.
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        if update.message:
            await update.message.reply_text("Нет доступа")
        return
    if not update.message:
        return

    try:
        flags = db.get_active_stop_flags()
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    if not flags:
        await update.message.reply_text("✅ Активных стоп-флагов нет")
        return

    def _status_label(s: str) -> str:
        if s == "stop_shipments":
            return "🚫 СТОП"
        if s == "prepayment_only":
            return "🚫 ПРЕДОПЛАТА"
        return s or "—"

    lines = [f"📋 *Активные стоп-флаги* — {len(flags)}", ""]
    for f in flags:
        name = (f.get("agent_name") or "—").replace("*", "").replace("_", "")
        aid = f.get("agent_id") or "—"
        status = _status_label(f.get("status") or "")
        reason = (f.get("reason") or "—").replace("*", "").replace("_", "")
        set_by = (f.get("set_by") or "—").replace("*", "").replace("_", "")
        set_at = f.get("set_at")
        try:
            set_at_str = set_at.strftime("%Y-%m-%d %H:%M") if set_at else "—"
        except Exception:
            set_at_str = str(set_at) if set_at else "—"
        lines.append(f"• {status} *{name}*")
        lines.append(f"   `{aid}`")
        lines.append(f"   причина: {reason}")
        lines.append(f"   поставил: {set_by} · {set_at_str}")
        lines.append("")

    text = "\n".join(lines).rstrip()
    await update.message.reply_text(
        text, parse_mode="Markdown", disable_web_page_preview=True
    )


async def cmd_test_group(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/test_group [название группы] — сумма продаж по группе товаров за текущий месяц по менеджерам."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return

    import aiohttp
    from datetime import date
    from moysklad import get_headers
    MS_BASE = "https://api.moysklad.ru/api/remap/1.2"

    group_name_query = " ".join(context.args) if context.args else "ПРИВЛЕЧЕННЫЕ ТОВАРЫ"
    await update.message.reply_text(f"🔍 Ищу группу товаров {group_name_query}...")

    month_start = date.today().replace(day=1).isoformat()
    month_end   = date.today().isoformat()

    TAGS = {
        "скляр":      "Инесса",
        "белов": "Руслан",
        "баласанян":  "Карина",
        "дьяченко":  "Ирина",
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/productfolder",
                headers=get_headers(),
                params={"filter": f"name={group_name_query}", "limit": 10}
            ) as r:
                data = await r.json()

            folders = data.get("rows", [])
            if not folders:
                async with session.get(f"{MS_BASE}/entity/productfolder", headers=get_headers(), params={"limit": 100}) as r:
                    data = await r.json()
                all_folders = [f.get("name","") for f in data.get("rows",[])]
                await update.message.reply_text(f"Группа не найдена. Все группы:\n" + "\n".join(all_folders[:20]))
                return

            folder = folders[0]
            folder_href = folder.get("meta", {}).get("href", "")
            folder_name = folder.get("name", "")
            await update.message.reply_text(f"Группа найдена: {folder_name}\nСчитаю по менеджерам...")

            tag_to_ids = {}
            for tag in TAGS:
                ids = set()
                off = 0
                while True:
                    async with session.get(f"{MS_BASE}/entity/counterparty", headers=get_headers(),
                                           params={"filter": f"tags={tag}", "limit": 100, "offset": off}) as r:
                        d = await r.json()
                    rows = d.get("rows", [])
                    for cp in rows:
                        ids.add(cp.get("id", ""))
                    if len(rows) < 100:
                        break
                    off += 100
                tag_to_ids[tag] = ids

            mgr_sums = {tag: 0.0 for tag in TAGS}
            total_sum = 0.0
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/report/profit/bycounterparty",
                    headers=get_headers(),
                    params={"momentFrom": f"{month_start} 00:00:00", "momentTo": f"{month_end} 23:59:59",
                            "filter": f"productFolder={folder_href}", "limit": 200, "offset": offset}
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    cp_href = row.get("counterparty", {}).get("meta", {}).get("href", "")
                    cp_id = cp_href.split("/")[-1] if cp_href else ""
                    sell_sum = (row.get("sellSum", 0) or 0) / 100
                    total_sum += sell_sum
                    for tag, ids in tag_to_ids.items():
                        if cp_id in ids:
                            mgr_sums[tag] += sell_sum
                            break
                total = data.get("meta", {}).get("size", 0)
                offset += len(rows)
                if offset >= total or len(rows) < 200:
                    break

            lines = [f"📊 *{folder_name}* · март\n", f"Итого: *{total_sum:,.0f} руб.*\n"]
            for tag, short in TAGS.items():
                lines.append(f"  {short}: *{mgr_sums[tag]:,.0f}* руб.")
            await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")


async def cmd_op_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/op_report — временная ссылка на интерактивный отчёт ОП."""
    token = db.create_report_link(mgr_filter=None, ttl_minutes=60)
    base = os.getenv("RAILWAY_PUBLIC_DOMAIN", "f2b-production.up.railway.app")
    url = f"https://{base}/report?token={token}"
    msg = update.effective_message
    if msg:
        await msg.reply_text(f"📊 Отчёт ОП (действует 1 час):\n{url}")
    # Обновляем кэш в фоне если он устарел
    if not db.get_report_cache():
        import asyncio
        asyncio.ensure_future(_refresh_report_cache())

async def cmd_test_fact(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/test_fact [тег] — тест получения отгрузок по тегу за текущий месяц."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    tag = " ".join(context.args).lower() if context.args else "скляр"
    await update.message.reply_text(f"🔍 Считаю отгрузки за март по тегу {tag}...")

    import aiohttp
    from datetime import date
    from moysklad import get_headers
    MS_BASE = "https://api.moysklad.ru/api/remap/1.2"

    month_start = date.today().replace(day=1).isoformat()
    month_end = date.today().isoformat()

    try:
        async with aiohttp.ClientSession() as session:
            cp_ids = set()
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/counterparty",
                    headers=get_headers(),
                    params={"filter": f"tags={tag}", "limit": 100, "offset": offset}
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for cp in rows:
                    cp_ids.add(cp.get("id", ""))
                if len(rows) < 100:
                    break
                offset += 100

            await update.message.reply_text(f"Контрагентов с тегом {tag}: {len(cp_ids)}")

            shipments = 0
            revenue = 0.0
            clients = set()
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"moment>={month_start} 00:00:00;moment<={month_end} 23:59:59",
                        "expand": "agent",
                        "limit": 200,
                        "offset": offset,
                    }
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    agent_href = row.get("agent", {}).get("meta", {}).get("href", "")
                    agent_id = agent_href.split("/")[-1] if agent_href else ""
                    if agent_id in cp_ids:
                        shipments += 1
                        revenue += (row.get("sum", 0) or 0) / 100
                        clients.add(agent_id)
                if len(rows) < 200:
                    break
                offset += 200

            # Имена клиентов
            client_names = []
            for cid in clients:
                async with session.get(
                    f"{MS_BASE}/entity/counterparty/{cid}",
                    headers=get_headers()
                ) as r:
                    cp = await r.json()
                    client_names.append(cp.get("name", cid))
            client_names.sort()

            await update.message.reply_text(
                f"Итог {tag} за март:\nОтгрузок: {shipments}\nВыручка: {revenue:,.0f} руб.\nКлиентов: {len(clients)}\n\n" +
                "\n".join(f"{i+1}. {n}" for i, n in enumerate(client_names))
            )
    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")

    import aiohttp
    from datetime import date
    from moysklad import get_headers
    MS_BASE = "https://api.moysklad.ru/api/remap/1.2"

    month_start = date.today().replace(day=1).isoformat()
    month_end = date.today().isoformat()

    try:
        async with aiohttp.ClientSession() as session:
            # 1. Все контрагенты с тегом менеджера
            cp_ids = set()
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/counterparty",
                    headers=get_headers(),
                    params={"filter": f"tags={tag}", "limit": 100, "offset": offset}
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for cp in rows:
                    cp_ids.add(cp.get("id", ""))
                if len(rows) < 100:
                    break
                offset += 100

            await update.message.reply_text(f"Контрагентов с тегом *{tag}*: {len(cp_ids)}", parse_mode="Markdown")

            # 2. Все отгрузки за период — фильтруем по agent из cp_ids
            shipments = 0
            revenue = 0.0
            clients = set()
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"moment>={month_start} 00:00:00;moment<={month_end} 23:59:59",
                        "expand": "agent",
                        "limit": 200,
                        "offset": offset,
                    }
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    agent = row.get("agent", {})
                    agent_href = agent.get("meta", {}).get("href", "")
                    agent_id = agent_href.split("/")[-1] if agent_href else ""
                    if agent_id in cp_ids:
                        shipments += 1
                        revenue += (row.get("sum", 0) or 0) / 100
                        clients.add(agent_id)
                if len(rows) < 200:
                    break
                offset += 200

            await update.message.reply_text(
                f"📊 *Итог по тегу {tag} за март:*\n"
                f"🚚 Отгрузок: *{shipments}*\n"
                f"💰 Выручка: *{revenue:,.0f} руб.*\n"
                f"👥 Клиентов: *{len(clients)}*",
                parse_mode="Markdown"
            )
    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")


# Временные токены для веб-отчёта: token → {expires, user_id, mgr_filter}
_report_tokens: dict = {}


async def cmd_refresh_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/refresh_history — принудительно обновить историю менеджеров."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("🔄 Собираю историю по месяцам, это займёт несколько минут...")
    try:
        from moysklad import get_manager_monthly_history
        TAGS = {
            "скляр": "Инесса Скляр",
            "белов": "Руслан Белов",
            "баласанян": "Карина Баласанян",
            "дьяченко": "Ирина Дьяченко",
        }
        for tag, mgr_name in TAGS.items():
            hist = await get_manager_monthly_history(tag, mgr_name)
            db.set_mgr_history_cache(tag, hist)
            await update.message.reply_text(f"✅ {mgr_name}: {len(hist)} месяцев")
        # Сбрасываем кэш отчёта чтобы следующий запрос подхватил историю
        db._execute("DELETE FROM report_cache")
        await update.message.reply_text("✅ История обновлена. Запроси /web_report для нового отчёта.")
    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")


async def cmd_reissue_contract(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/reissue_contract — заглушка: переиздание договоров живёт в сервисе «Документы»."""
    await update.message.reply_text(CONTRACT_MOVED_MSG, parse_mode="Markdown")


async def cmd_refresh_contract(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/refresh_contract — заглушка: переиздание договоров живёт в сервисе «Документы»."""
    await update.message.reply_text(CONTRACT_MOVED_MSG, parse_mode="Markdown")


async def cmd_refresh_cache(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/refresh_cache — принудительно обновить кэш отчёта ОП."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("🔄 Собираю данные из МойСклад... (3-5 мин)")
    try:
        # Сначала удаляем старый кэш
        db._execute("DELETE FROM report_cache")
        # Собираем синхронно — ждём результата
        data = await _build_report_data()
        db.set_report_cache(data)
        from datetime import datetime
        ts = datetime.now().strftime("%d.%m %H:%M")
        await update.message.reply_text(f"✅ Кэш обновлён · {ts}")
    except Exception as e:
        logger.error(f"cmd_refresh_cache: {e}", exc_info=True)
        await update.message.reply_text(f"❌ Ошибка: {e}")


async def cmd_web_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/web_report — временная ссылка на интерактивный отчёт ОП (1 час)."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    token = db.create_report_link(mgr_filter=None, ttl_minutes=60)
    base = os.getenv("RAILWAY_PUBLIC_DOMAIN", "f2b-production.up.railway.app")
    url = f"https://{base}/report?token={token}"
    await update.effective_message.reply_text(
        f"📊 Отчёт ОП (ссылка действует 1 час):\n{url}"
    )


async def cmd_lost_clients(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/lost_clients — клиенты которые грузились в прошлом месяце но не грузились в этом."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return

    await update.message.reply_text("🔍 Ищу выбывших клиентов...")

    import aiohttp
    from datetime import date
    from moysklad import get_headers, MS_BASE

    today = date.today()
    # Текущий месяц
    month_start = today.replace(day=1).isoformat()
    # Прошлый месяц
    if today.month == 1:
        prev_month_start = date(today.year - 1, 12, 1).isoformat()
        prev_month_end = date(today.year, 1, 1).isoformat()
    else:
        prev_month_start = date(today.year, today.month - 1, 1).isoformat()
        prev_month_end = month_start

    MANAGERS = {
        "скляр":      "Инесса",
        "белов": "Руслан",
        "баласанян":  "Карина",
        "дьяченко":  "Ирина",
    }

    try:
        async with aiohttp.ClientSession() as session:
            # Контрагенты каждого менеджера
            tag_to_ids = {}
            for tag in MANAGERS:
                ids = set()
                off = 0
                while True:
                    async with session.get(
                        f"{MS_BASE}/entity/counterparty",
                        headers=get_headers(),
                        params={"filter": f"tags={tag}", "limit": 100, "offset": off}
                    ) as r:
                        data = await r.json()
                    rows = data.get("rows", [])
                    for cp in rows:
                        ids.add(cp.get("id", ""))
                    if len(rows) < 100:
                        break
                    off += 100
                tag_to_ids[tag] = ids

            all_mgr_ids = set().union(*tag_to_ids.values())

            # Клиенты у кого были отгрузки в ПРОШЛОМ месяце
            prev_clients = {}  # agent_id → href
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"moment>={prev_month_start} 00:00:00;moment<{prev_month_end} 00:00:00",
                        "expand": "agent",
                        "limit": 200,
                        "offset": offset,
                    }
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    agent_href = row.get("agent", {}).get("meta", {}).get("href", "")
                    agent_id = agent_href.split("/")[-1] if agent_href else ""
                    if agent_id and agent_id in all_mgr_ids:
                        prev_clients[agent_id] = agent_href
                if len(rows) < 200:
                    break
                offset += 200

            # Клиенты у кого были отгрузки в ТЕКУЩЕМ месяце
            curr_clients = set()
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"moment>={month_start} 00:00:00;moment<={today.isoformat()} 23:59:59",
                        "expand": "agent",
                        "limit": 200,
                        "offset": offset,
                    }
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    agent_href = row.get("agent", {}).get("meta", {}).get("href", "")
                    agent_id = agent_href.split("/")[-1] if agent_href else ""
                    if agent_id:
                        curr_clients.add(agent_id)
                if len(rows) < 200:
                    break
                offset += 200

            # Выбывшие = были в прошлом месяце но нет в текущем
            lost_ids = {aid: href for aid, href in prev_clients.items() if aid not in curr_clients}

            if not lost_ids:
                await update.message.reply_text("✅ Выбывших клиентов нет.")
                return

            # Получаем имена и группируем по менеджеру
            by_mgr = {}
            for agent_id, agent_href in lost_ids.items():
                mgr = "Без менеджера"
                for tag, short in MANAGERS.items():
                    if agent_id in tag_to_ids.get(tag, set()):
                        mgr = short
                        break
                async with session.get(agent_href, headers=get_headers()) as r:
                    cp = await r.json()
                name = cp.get("name", agent_id)
                by_mgr.setdefault(mgr, []).append(name)

            total = sum(len(v) for v in by_mgr.values())
            prev_label = date(today.year, today.month - 1 if today.month > 1 else 12, 1).strftime("%B")
            lines = [f"📉 *Выбывшие клиенты* (грузились в {prev_label}, нет в марте) — {total} чел.\n"]
            for mgr, names in sorted(by_mgr.items()):
                lines.append(f"*{mgr}* ({len(names)}):")
                for n in sorted(names):
                    lines.append(f"  • {n}")
                lines.append("")

            await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")


async def cmd_new_clients(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/new_clients — список новых клиентов текущего месяца."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return

    await update.message.reply_text("🔍 Ищу новых клиентов за текущий месяц...")

    import aiohttp
    from datetime import date
    from moysklad import get_headers, MS_BASE

    today = date.today()
    month_start = today.replace(day=1).isoformat()

    MANAGERS = {
        "скляр":      "Инесса",
        "белов": "Руслан",
        "баласанян":  "Карина",
        "дьяченко":  "Ирина",
    }

    try:
        async with aiohttp.ClientSession() as session:
            # Собираем контрагентов каждого менеджера
            tag_to_ids = {}
            for tag in MANAGERS:
                ids = set()
                off = 0
                while True:
                    async with session.get(
                        f"{MS_BASE}/entity/counterparty",
                        headers=get_headers(),
                        params={"filter": f"tags={tag}", "limit": 100, "offset": off}
                    ) as r:
                        data = await r.json()
                    rows = data.get("rows", [])
                    for cp in rows:
                        ids.add(cp.get("id", ""))
                    if len(rows) < 100:
                        break
                    off += 100
                tag_to_ids[tag] = ids

            # Клиенты у кого были отгрузки в текущем месяце
            month_clients = {}  # agent_id → agent_href
            offset = 0
            while True:
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"moment>={month_start} 00:00:00;moment<={today.isoformat()} 23:59:59",
                        "expand": "agent",
                        "limit": 200,
                        "offset": offset,
                    }
                ) as r:
                    data = await r.json()
                rows = data.get("rows", [])
                for row in rows:
                    agent_href = row.get("agent", {}).get("meta", {}).get("href", "")
                    agent_id = agent_href.split("/")[-1] if agent_href else ""
                    if agent_id:
                        month_clients[agent_id] = agent_href
                if len(rows) < 200:
                    break
                offset += 200

            # Проверяем у кого не было отгрузок до месяца
            by_mgr = {}
            for agent_id, agent_href in month_clients.items():
                async with session.get(
                    f"{MS_BASE}/entity/demand",
                    headers=get_headers(),
                    params={
                        "filter": f"agent={agent_href};moment<{month_start} 00:00:00",
                        "limit": 1,
                    }
                ) as r:
                    prev = await r.json()
                if prev.get("meta", {}).get("size", 0) == 0:
                    # Новый клиент — определяем менеджера
                    mgr = "Без менеджера"
                    for tag, short in MANAGERS.items():
                        if agent_id in tag_to_ids.get(tag, set()):
                            mgr = short
                            break
                    # Получаем имя
                    async with session.get(agent_href, headers=get_headers()) as r2:
                        cp = await r2.json()
                    name = cp.get("name", agent_id)
                    by_mgr.setdefault(mgr, []).append(name)

            if not by_mgr:
                await update.message.reply_text("Новых клиентов не найдено.")
                return

            total = sum(len(v) for v in by_mgr.values())
            lines = [f"🆕 *Новые клиенты за {today.strftime('%B')}* — {total} чел.\n"]
            for mgr, names in sorted(by_mgr.items()):
                lines.append(f"*{mgr}* ({len(names)}):")
                for n in sorted(names):
                    lines.append(f"  • {n}")
                lines.append("")

            await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")


async def cmd_test_publink(update, context):
    """/test_publink — создаём публичную ссылку на PDF заказа."""
    import aiohttp
    from moysklad import get_headers, MS_BASE
    from telegram.ext import ContextTypes
    from telegram import Update

    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return

    order_id = context.args[0] if context.args else "ff0588e7-2766-11f1-0a80-01a1000aa0eb"
    await update.message.reply_text("🔍 Создаю публичную ссылку на PDF заказа...")

    try:
        async with aiohttp.ClientSession() as session:
            tmpl_href = f"{MS_BASE}/entity/customerorder/metadata/embeddedtemplate/ff0ad2ff-1883-4bc2-ba2f-6fe91686fc1b"

            async with session.post(
                f"{MS_BASE}/entity/customerorder/{order_id}/publications",
                headers=get_headers(),
                json={"template": {"meta": {
                    "href": tmpl_href,
                    "type": "embeddedtemplate",
                    "mediaType": "application/json"
                }}}
            ) as r:
                status = r.status
                body = await r.json() if r.status in (200, 201) else await r.text()

            await update.message.reply_text(f"Статус: {status}\n{str(body)[:500]}")

            if status in (200, 201) and isinstance(body, dict):
                pub_href = body.get("href", "")
                await update.message.reply_text(f"Публичная ссылка:\n{pub_href}")

    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")

async def cmd_unlink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/unlink [chat_id или имя контакта] — удаляет контакт из базы идентификации."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not context.args:
        await update.message.reply_text("Использование: /unlink [chat_id]\nПример: /unlink 1293122998")
        return

    query_val = " ".join(context.args)

    # Ищем по chat_id, contact_name, wazzup_name, company_name
    rows = db._fetchall(
        """SELECT chat_id, wazzup_name, company_name 
           FROM wazzup_contact_map 
           WHERE chat_id::text = %s 
              OR LOWER(wazzup_name) LIKE LOWER(%s)
              OR LOWER(company_name) LIKE LOWER(%s)""",
        (query_val, f"%{query_val}%", f"%{query_val}%")
    )
    if not rows:
        # Показываем последние 5 записей для диагностики
        recent = db._fetchall(
            "SELECT chat_id, wazzup_name, company_name FROM wazzup_contact_map ORDER BY created_at DESC LIMIT 5"
        )
        hint = "\n".join([f"• {r['wazzup_name']} / {r['company_name']} ({r['chat_id']})" for r in recent]) if recent else "—"
        await update.message.reply_text(
            f"❌ Контакт не найден: {query_val}\n\n"
            f"Последние 5 записей в базе:\n{hint}"
        )
        return

    for r in rows:
        db._execute("DELETE FROM wazzup_contact_map WHERE chat_id=%s", (r["chat_id"],))
        await update.message.reply_text(
            f"✅ Удалён: {r['wazzup_name']} / {r['company_name']} (chat_id: {r['chat_id']})"
        )

async def cmd_relink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/relink [chat_id] [новое имя компании] — перепривязывает контакт к другой компании."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if len(context.args) < 2:
        await update.message.reply_text(
            "Использование: /relink [chat_id] [название компании]\n"
            "Пример: /relink 1293122998 ИП Махнев"
        )
        return

    chat_id = context.args[0]
    company_name = " ".join(context.args[1:])

    # Обновляем company_name в wazzup_contact_map
    db._execute(
        "UPDATE wazzup_contact_map SET company_name=%s WHERE chat_id=%s",
        (company_name, chat_id)
    )
    rows = db._fetchall(
        "SELECT chat_id, contact_name, company_name, manager FROM wazzup_contact_map WHERE chat_id=%s",
        (chat_id,)
    )
    if rows:
        r = rows[0]
        await update.message.reply_text(
            f"✅ Контакт перепривязан:\n"
            f"chat_id: {r['chat_id']}\n"
            f"Контакт: {r['wazzup_name']}\n"
            f"Компания: {r['company_name']}\n"
            f"Менеджер: {r['manager']}"
        )
    else:
        await update.message.reply_text(f"❌ Контакт с chat_id={chat_id} не найден")

async def cmd_sync_managers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/sync_managers — обновляет менеджеров в базе по тегам МойСклад."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return

    await update.message.reply_text("🔄 Синхронизирую менеджеров...")
    updated = await sync_contact_managers()
    await update.message.reply_text(f"✅ Обновлено контактов: {updated}")

async def sync_contact_managers() -> int:
    """Обновляет поле manager в wazzup_contact_map по тегам из МойСклад."""
    import aiohttp
    from moysklad import get_headers, MS_BASE

    TAG_TO_NAME = {
        "скляр":      "Инесса Скляр",
        "белов": "Руслан Белов",
        "баласанян":  "Карина Баласанян",
        "дьяченко":   "Ирина Дьяченко",
    }

    updated = 0
    try:
        # Берём все контакты из нашей БД
        contacts = db.get_all_contacts_with_company()
        if not contacts:
            return 0

        async with aiohttp.ClientSession() as session:
            for contact in contacts:
                company_name = contact.get("company_name", "")
                if not company_name:
                    continue
                # Ищем в МойСклад
                async with session.get(
                    f"{MS_BASE}/entity/counterparty",
                    headers=get_headers(),
                    params={"search": company_name, "limit": 1}
                ) as r:
                    if r.status != 200:
                        continue
                    data = await r.json()
                rows = data.get("rows", [])
                if not rows:
                    continue
                tags = [t.lower() for t in rows[0].get("tags", [])]
                mgr = next((TAG_TO_NAME[t] for t in tags if t in TAG_TO_NAME), None)
                if mgr and mgr != contact.get("manager"):
                    db.update_contact_manager(company_name, mgr)
                    updated += 1
                    logger.info(f"sync_managers: {company_name} → {mgr}")

    except Exception as e:
        logger.error(f"sync_contact_managers: {e}", exc_info=True)

    return updated

async def cmd_search_msg(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/search_msg [слово] — ищет сообщения в БД без ограничения по дате."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    query = " ".join(context.args).lower() if context.args else ""
    if not query:
        await update.message.reply_text("Использование: /search_msg [слово]")
        return

    rows = db._fetchall(
        """SELECT manager_name, contact_name, text, sent_at, is_outbound
           FROM wazzup_messages
           WHERE LOWER(text) LIKE %s
           ORDER BY sent_at DESC LIMIT 10""",
        (f"%{query}%",)
    )
    if not rows:
        await update.message.reply_text(f"В БД нет сообщений со словом '{query}'")
        return

    lines = [f"Найдено {len(rows)} сообщений со словом '{query}':\n"]
    for r in rows:
        direction = "→" if r["is_outbound"] else "←"
        lines.append(f"{direction} {r['manager_name'] or '?'} / {r['wazzup_name']} [{r['sent_at']}]\n  {r['text'][:80]}")
    await update.message.reply_text("\n".join(lines))

async def cmd_aging(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/aging — показать список стареющих клиентов (40+ дней без отгрузок)."""
    msg = update.effective_message
    if not msg:
        return

    await msg.reply_text("🔍 Ищу стареющих клиентов...")

    from moysklad import get_aging_clients
    MANAGER_TAG_MAP = {
        "баласанян": "Карина", "белов": "Руслан",
        "скляр": "Инесса", "дьяченко": "Ирина",
    }

    try:
        clients = await get_aging_clients(days=40)
        if not clients:
            await msg.reply_text("✅ Стареющих клиентов нет.")
            return

        # Группируем по менеджеру
        by_mgr = {}
        for c in clients:
            mgr = "Без менеджера"
            for tag in c.get("tags", []):
                if tag.lower() in MANAGER_TAG_MAP:
                    mgr = MANAGER_TAG_MAP[tag.lower()]
                    break
            by_mgr.setdefault(mgr, []).append(c)

        lines = [f"⚠️ *Стареющие клиенты (40+ дней)* — {len(clients)} чел.\n"]
        for mgr, cl_list in sorted(by_mgr.items()):
            lines.append(f"*{mgr}* ({len(cl_list)}):")
            for c in sorted(cl_list, key=lambda x: -x.get("days", 0)):
                days = c.get("days", c.get("days_ago", "?"))
                lines.append(f"  • {c['name']} — {days} дн.")
            lines.append("")

        text = "\n".join(lines)
        if len(text) > 4000:
            for i in range(0, len(text), 4000):
                await msg.reply_text(text[i:i+4000], parse_mode="Markdown")
        else:
            await msg.reply_text(text, parse_mode="Markdown")

    except Exception as e:
        await msg.reply_text(f"Ошибка: {e}")

async def cmd_block_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/block [user_id] — заблокировать пользователя."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if not context.args:
        await update.message.reply_text("Использование: /block [user_id]")
        return
    try:
        uid = int(context.args[0])
        db.block_user(uid)
        await update.message.reply_text(f"🔒 Пользователь {uid} заблокирован.")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")

async def cmd_unblock_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/unblock [user_id] — разблокировать пользователя."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if not context.args:
        await update.message.reply_text("Использование: /unblock [user_id]")
        return
    try:
        uid = int(context.args[0])
        db.unblock_user(uid)
        await update.message.reply_text(f"🔓 Пользователь {uid} разблокирован.")
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")

async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/stats — статистика использования бота."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    stats = db.get_usage_stats()
    if not stats:
        await update.message.reply_text("📭 Статистики пока нет.")
        return
    lines = ["📊 *Статистика использования бота*\n"]
    for s in stats:
        blocked = " 🔒" if s.get("is_blocked") else ""
        last = s.get("last_seen")
        last_str = last.strftime("%d.%m %H:%M") if last else "—"
        lines.append(
            f"👤 *{s.get('full_name','?')}*{blocked}\n"
            f"   ID: `{s.get('user_id')}` · Запросов: {s.get('request_count',0)} · "
            f"Был: {last_str}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")

async def handle_price_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обрабатывает нажатия кнопок на алерте о цене."""
    query = update.callback_query
    await query.answer()

    user = query.from_user

    # Только руководители могут нажимать
    manager_ids_str = os.getenv("MANAGER_IDS", "")
    manager_ids = [int(x) for x in manager_ids_str.split(",") if x.strip()]
    if user.id not in manager_ids:
        await query.answer("⛔ Только для руководителей.", show_alert=True)
        return

    parts = query.data.split("|")
    action = parts[0]
    order_href = parts[1] if len(parts) > 1 else ""

    # Имя менеджера берём из текста сообщения (строка "Менеджер: ...")
    manager_name = ""
    for line in query.message.text.split("\n"):
        if line.startswith("Менеджер:"):
            manager_name = line.replace("Менеджер:", "").strip()
            break

    group_chat_id = int(os.getenv("GROUP_CHAT_ID", "0"))

    MS_STATE_AGREED = "005f3651-9a9a-11f0-0a80-03a900027474"

    if action == "price_ok":
        from moysklad import set_order_state
        order_id = parts[1] if len(parts) > 1 else ""
        if order_id:
            await set_order_state(order_id, MS_STATE_AGREED)
        await query.message.delete()

    elif action == "price_comment":
        order_id_val = parts[1] if len(parts) > 1 else ""
        alert_id = int(parts[2]) if len(parts) > 2 else 0
        alert_data = db.get_price_alert(alert_id) if alert_id else {}
        mgr_name = alert_data.get("manager_name", "") if alert_data else manager_name

        # Ищем chat_id менеджера
        mgr_chat_id = None
        if mgr_name:
            # Пробуем найти по фамилии
            for part in mgr_name.split():
                cid = db.get_manager_chat_id(part)
                if cid:
                    mgr_chat_id = cid
                    break

        alert_text = query.message.text

        if mgr_chat_id:
            await context.bot.send_message(
                chat_id=mgr_chat_id,
                text=(
                    f"⚠️ *Виктор просит пояснить занижение цены:*\n\n"
                    f"{alert_text}\n\n"
                    f"Напиши пояснение — оно уйдёт Виктору."
                ),
                parse_mode="Markdown"
            )
            # Сохраняем ожидание ответа
            _pending_price_comments[mgr_chat_id] = {
                "alert_id": alert_id,
                "order_id": order_id_val,
                "mgr_name": mgr_name,
            }
            await query.edit_message_text(
                query.message.text + f"\n\n💬 *Запрошен комментарий у {mgr_name}*",
                parse_mode="Markdown"
            )
        else:
            # Нет chat_id — пишем в группу
            group_chat_id_val = int(os.getenv("GROUP_CHAT_ID", "0"))
            if group_chat_id_val:
                contact = MANAGERS_CONTACTS.get(mgr_name, f"*{mgr_name}*")
                await context.bot.send_message(
                    chat_id=group_chat_id_val,
                    text=f"{contact}, Виктор просит пояснить занижение цены по заказу.",
                    parse_mode="Markdown"
                )
            await query.edit_message_text(
                query.message.text + f"\n\n💬 *Запрошен комментарий у {mgr_name}*",
                parse_mode="Markdown"
            )

async def handle_doc_approval_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Согласование документов (письма/договоры) из приложения quiz-game.
    Callbacks: doc_approve:{id} | doc_reject:{id}.
    Таблица documents в общей f2b-postgres. План: 2026-07-01-документы-договоры-и-telegram-согласование.md, Фаза 2.
    """
    query = update.callback_query
    try:
        await query.answer()
    except BadRequest as e:
        # «Query is too old» (12.10.2026, резерв): нажатие дошло поздно – решение всё равно применяем
        logger.warning("doc_approval: answer не прошёл (%s), продолжаю", e)
    data = query.data or ""
    try:
        action, sid = data.split(":", 1)
        doc_id = int(sid)
    except (ValueError, TypeError):
        return

    doc = db.get_document(doc_id)
    if not doc:
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        await query.message.reply_text(f"⚠️ Документ №{doc_id} не найден в базе.")
        return

    if doc.get("status") != "pending":
        await query.answer(f"Уже обработан: {doc.get('status')}", show_alert=True)
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    is_contract = doc.get("doc_type") == "contract"
    cp = doc.get("counterparty_name") or "—"
    dtype = "договор" if is_contract else "письмо"

    if action == "doc_reject":
        db.decide_document(doc_id, "rejected")
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        await query.message.reply_text(f"❌ Отклонено — {dtype} №{doc_id} ({cp}). Документ не выпущен.")
        return

    # ── Одобрение ────────────────────────────────────────────────────────────
    contract_number = None
    ms_ok = False
    if is_contract:
        # Присваиваем № (ДДММГГ + /N), пишем в documents, в реестр contracts и в карточку МС
        from contract_generator import get_contract_number
        from datetime import datetime as _dt
        payload = doc.get("payload") or {}
        if isinstance(payload, str):
            import json as _json
            payload = _json.loads(payload)
        buyer_name = payload.get("buyer_name") or cp
        # Номер договора с контрагентом присваивается ОДИН раз: если он уже есть
        # (пришёл в payload из карточки МС) — перевыпуск идёт под тем же номером,
        # новый не генерим и в МС не переписываем. Решение собственника 04.08.2026.
        existing_number = str(payload.get("contract_number") or "").strip()
        if existing_number and existing_number != "проект":
            contract_number = existing_number
        else:
            try:
                contract_number = get_contract_number(_dt.now(), db)
            except Exception as e:
                logger.error(f"doc approve: get_contract_number fail: {e}")
                contract_number = _dt.now().strftime("%d%m%y")
        # Атомарно: статус + номер (только из pending)
        db._execute(
            "UPDATE documents SET status='approved', decided_at=NOW(), contract_number=%s WHERE id=%s AND status='pending'",
            (contract_number, doc_id),
        )
        try:
            db.save_contract(contract_number, buyer_name, "Эф-согласование", buyer_data=payload)
        except Exception as e:
            logger.error(f"doc approve: save_contract fail: {e}")
        agent_id = doc.get("counterparty_id")
        reissue = bool(existing_number and existing_number != "проект")
        if reissue:
            ms_ok = True  # номер в карточке МС уже стоит — переписывать нечего
        elif agent_id:
            try:
                import moysklad
                ms_ok = await moysklad.set_counterparty_contract_number(agent_id, contract_number)
            except Exception as e:
                logger.error(f"doc approve: set МС number fail: {e}")
    else:
        db.decide_document(doc_id, "approved")

    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except Exception:
        pass

    if is_contract:
        if reissue:
            num_note = f"Перевыпущен под прежним № {contract_number}."
            ms_note = ""
        else:
            num_note = f"Присвоен № {contract_number}."
            ms_note = " № записан в карточку МС." if ms_ok else " ⚠️ № в карточку МС записать не удалось — проверь вручную."
        await query.message.reply_text(
            f"✅ Одобрено — договор №{doc_id} ({cp}). {num_note}{ms_note}\n"
            f"Подписанный PDF доступен в приложении (архив).",
        )
    else:
        note = await _claim_control_task_note(doc, cp)
        await query.message.reply_text(
            f"✅ Одобрено — письмо №{doc_id} ({cp}).\n"
            f"Подписанный PDF доступен в приложении (архив, у создателя — сразу к скачиванию)."
            + note,
        )


async def _claim_control_task_note(doc: dict, cp: str) -> str:
    """Для претензий по оплате ставит контрольную карточку на доску «Претензии»
    и возвращает строку для ответа собственнику. Часы претензионной работы идут
    с момента согласования — поэтому задача создаётся здесь, а не после отправки."""
    import claim_tasks
    letter_type = doc.get("letter_type") or ""
    if letter_type not in claim_tasks.DEADLINE_WORKDAYS:
        return ""

    agent_id = doc.get("counterparty_id")
    manager_tag, debt, ms_url = "", 0.0, ""
    if agent_id:
        ms_url = f"https://online.moysklad.ru/app/#counterparty/edit?id={agent_id}"
        try:
            import aiohttp
            import moysklad
            async with aiohttp.ClientSession() as s:
                # Ответственный менеджер — тег контрагента (источник правды по МС).
                async with s.get(f"{moysklad.MS_BASE}/entity/counterparty/{agent_id}",
                                 headers=moysklad.get_headers()) as r:
                    if r.status == 200:
                        tags = [t.lower() for t in ((await r.json()).get("tags") or [])
                                if t.lower() not in ("покупатели", "хорека", "опт", "поставщики")]
                        manager_tag = tags[0] if tags else ""
                # Долг — из взаиморасчётов, отрицательный баланс значит нам должны.
                async with s.get(f"{moysklad.MS_BASE}/report/counterparty/{agent_id}",
                                 headers=moysklad.get_headers()) as r:
                    if r.status == 200:
                        bal = ((await r.json()).get("balance") or 0) / 100
                        debt = -bal if bal < 0 else 0.0
        except Exception as e:
            logger.error(f"claim control task: данные контрагента не получены: {e}")

    res = await claim_tasks.create_claim_control_card(
        letter_type, cp, manager_tag, debt, ms_url=ms_url)
    if not res.get("ok"):
        return f"\n⚠️ Контрольная задача не поставлена: {res.get('error')}. Поставь вручную."

    # Реестр цикла: по нему идёт автозакрытие при погашении и эскалация по срокам.
    try:
        claim_tasks.ensure_schema(db)
        # Начало цепочки наследуется от открытой претензии того же контрагента:
        # порог ст. 91.1 отсчитывается от ПЕРВОЙ претензии, а не от письма №2.
        db._execute(
            """INSERT INTO claim_control
                   (doc_id, agent_id, counterparty, letter_type, manager_tag, card_id, debt,
                    deadline, chain_started_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,
                       COALESCE((SELECT MIN(COALESCE(chain_started_at, approved_at))
                                   FROM claim_control
                                  WHERE agent_id=%s AND closed_at IS NULL), NOW()))
               ON CONFLICT (doc_id) DO UPDATE SET card_id=EXCLUDED.card_id,
                   deadline=EXCLUDED.deadline, debt=EXCLUDED.debt, closed_at=NULL""",
            (doc.get("id"), agent_id, cp, letter_type, manager_tag,
             res.get("id"), debt, res.get("deadline"), agent_id))
    except Exception as e:
        logger.error(f"claim control task: реестр не обновлён: {e}")
    who = f" на {manager_tag.capitalize()}" if res.get("assigned") else " (без исполнителя — проставь на доске)"
    return (f"\n🗂 Контрольная задача{who} — доска «Претензии», "
            f"срок {res['deadline']:%d.%m.%Y}. В МойСклад уедет на ближайшем тике коннектора.")


# ── Претензии менеджеров (из quiz-game) ──────────────────────────────────────
# Callbacks: mclaim_finance | mclaim_fix | mclaim_resolved (претензия) и mclaim_ack
# (замечание), везде :{id}. Таблица manager_claims в общей
# f2b-postgres (создаёт дашборд). План: 2026-07-29-претензии-вкладка-в-сервисах.md (v2).
_CLAIM_STATUS_RU = {
    "pending": "ожидает решения", "resolved": "решено без последствий",
    "fix_docs": "исправление документов", "finance": "финансовое решение",
    "acked": "принято",
    "accepted": "возврат принимаем", "declined": "возврат не принимаем",
    "approved": "уценка согласована", "counter": "согласована другая цена",
    "awaiting_price": "руководитель вводит цену",
}

# Решение по кнопке: статус, заметка менеджеру в дашборде, подпись в чате
# руководителя, ТГ-пуш менеджеру. Претензия требует выбора, что делаем
# (деньги / документы / ничего), замечание руководитель просто принимает.
_CLAIM_DECISIONS = {
    "mclaim_finance": {
        "status": "finance",
        "note": ("Принято решение: финансовое. Согласуйте с руководителем сумму и форму "
                 "компенсации (возврат, скидка, кредит-нота) и отразите договорённость в amoCRM."),
        "label": "💰 Финансовое решение",
        "push": ("💰 По вашей претензии №{id} (клиент «{cli}») принято решение: *финансовое*.\n\n"
                 "Согласуйте с руководителем сумму и форму компенсации (возврат, скидка, "
                 "кредит-нота) и отразите договорённость в amoCRM."),
    },
    "mclaim_fix": {
        "status": "fix_docs",
        "note": ("Принято решение: исправить документы. "
                 "Напишите в amoCRM согласование на исправление документов."),
        "label": "📝 Исправление документов",
        "push": ("📝 По вашей претензии №{id} (клиент «{cli}») принято решение: "
                 "*исправить документы*.\n\nНапишите в amoCRM согласование на исправление документов."),
    },
    "mclaim_resolved": {
        "status": "resolved",
        "note": "Принято решение: претензия решена без последствий.",
        "label": "✅ Решено без последствий",
        "push": "✅ По вашей претензии №{id} (клиент «{cli}») принято решение: *решено без последствий*.",
    },
    # Возврат и уценка – решение и рассылку делает manager_claim_actions.
    "mclaim_accept": {"new_flow": True},
    "mclaim_decline": {"new_flow": True},
    "mclaim_approve": {"new_flow": True},
    "mclaim_counter": {"new_flow": True},
    "mclaim_ack": {
        "status": "acked",
        "note": "Замечание принято к сведению руководством.",
        "label": "✅ Принято",
        "push": "✅ Ваше замечание №{id} (клиент «{cli}») принято к сведению руководством.",
    },
}
async def _claim_finalize(bot, row: dict, push_text: str) -> None:
    """Итог по возврату/уценке: снять кнопки во всех копиях и написать менеджеру."""
    tg_messages = row.get("tg_messages") or []
    if isinstance(tg_messages, str):
        import json as _json
        try:
            tg_messages = _json.loads(tg_messages)
        except Exception:
            tg_messages = []
    for m in tg_messages:
        try:
            await bot.edit_message_reply_markup(
                chat_id=m["chat_id"], message_id=m["message_id"], reply_markup=None)
        except Exception:
            pass
    mgr_chat = _resolve_manager_chat(row.get("manager_tag"))
    if mgr_chat and push_text:
        try:
            await bot.send_message(chat_id=mgr_chat, text=push_text)
        except Exception as e:
            logger.warning("claim %s: не уведомил менеджера %s: %r", row.get("id"), row.get("manager_tag"), e)
    elif not mgr_chat:
        logger.warning("claim %s: chat_id менеджера '%s' не найден – пуш пропущен",
                       row.get("id"), row.get("manager_tag"))


def _resolve_manager_chat(tag: str):
    """chat_id менеджера по тегу претензии. None если тег неизвестен.

    Источник — PDZ_MANAGER_TG_IDS (канон состава ОП, тег → chat_id). Раньше здесь
    был резолв тег→фамилия→`manager_chats` LIKE по имени, и он молча промахивался:
    у Ирины Дьяченко в TG-профиле фамилии нет, записи «Дьяченко» в manager_chats
    не существует — решение по её претензии меняло статус, но пуш ей не уходил
    (проверено 11.08.2026: резолвились 4 тега из 5)."""
    from moysklad import PDZ_MANAGER_TG_IDS
    return PDZ_MANAGER_TG_IDS.get((tag or "").lower())


async def handle_claim_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    uid = update.effective_user.id if update.effective_user else 0
    # Гейт: решать по претензии могут только собственник и партнёр.
    if uid not in (OWNER_CHAT_ID, PARTNER_CHAT_ID):
        await query.answer("Только для руководителей.", show_alert=True)
        return
    await query.answer()
    data = query.data or ""
    try:
        action, sid = data.split(":", 1)
        claim_id = int(sid)
    except (ValueError, TypeError):
        return

    decision = _CLAIM_DECISIONS.get(action)
    if not decision:
        return

    row = db._fetchone("SELECT * FROM manager_claims WHERE id=%s", (claim_id,))
    if not row:
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        await query.message.reply_text(f"⚠️ Обращение №{claim_id} не найдено в базе.")
        return

    what = "Замечание" if (row.get("kind") or "claim") == "remark" else "Претензия"

    # awaiting_price – по уценке нажали «Другая цена», но цену ещё не ввели: кнопки живы.
    if row.get("status") not in ("pending", "awaiting_price"):
        await query.answer(
            f"Уже обработано: {_CLAIM_STATUS_RU.get(row.get('status'), row.get('status'))}",
            show_alert=True)
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        return

    decided_by = "Виктор" if uid == OWNER_CHAT_ID else "Маланчук"
    if decision.get("new_flow"):
        # Возврат и уценка (план 2026-11-06-претензии-возврат-уценка): склад, Руднева, протокол.
        import manager_claim_actions as mca
        reply, done = await mca.decide(context.bot, db, row, action, uid, decided_by)
        if done:
            await _claim_finalize(context.bot, done, mca.manager_push(done))
        await query.message.reply_text(reply)
        return
    new_status, note = decision["status"], decision["note"]

    # Идемпотентно: меняем только из pending (защита от двойного клика второй копией).
    db._execute(
        "UPDATE manager_claims SET status=%s, decision_note=%s, decided_by=%s, decided_at=NOW() "
        "WHERE id=%s AND status='pending'",
        (new_status, note, decided_by, claim_id),
    )

    cli = row.get("client_name") or "—"
    label = decision["label"]

    # Снимаем кнопки во всех копиях сообщения (Виктор + Маланчук).
    tg_messages = row.get("tg_messages") or []
    if isinstance(tg_messages, str):
        import json as _json
        try:
            tg_messages = _json.loads(tg_messages)
        except Exception:
            tg_messages = []
    for m in tg_messages:
        try:
            await context.bot.edit_message_reply_markup(
                chat_id=m["chat_id"], message_id=m["message_id"], reply_markup=None)
        except Exception:
            pass

    await query.message.reply_text(
        f"{label} — {what.lower()} №{claim_id} ({cli}). Решил: {decided_by}.")

    # Уведомляем менеджера (в дашборде статус уже сменился, плюс ТГ-пуш).
    mgr_chat = _resolve_manager_chat(row.get("manager_tag"))
    if mgr_chat:
        mtext = decision["push"].format(id=claim_id, cli=cli)
        try:
            await context.bot.send_message(chat_id=mgr_chat, text=mtext, parse_mode="Markdown")
        except Exception as e:
            logger.warning("claim %s: не уведомил менеджера %s: %r", claim_id, row.get("manager_tag"), e)
    else:
        logger.warning("claim %s: chat_id менеджера '%s' не найден — ТГ-пуш пропущен",
                       claim_id, row.get("manager_tag"))


# ─── Двухступенчатое согласование: привлечённые товары (закупщик) + собственник ──
# План: 2026-09-22-согласование-цен-привлечённых-кристиной.md
MS_STATE_AGREED_ID = "005f3651-9a9a-11f0-0a80-03a900027474"
_OWNER_WAIT_MARK = "\n\n☑️"   # хвост «собственник согласовал, ждём закупщика»

# Статусы конвейера ПОСЛЕ «Согласован». Если заказ уже там (его двигали руками,
# пока ждали второе «да») — ставить «Согласован» нельзя, это откат назад.
# Кейс 04293 от 23.09.2026: заказ дошёл до «Документы готовы», кнопка закупщика
# вернула его в «Согласован». По имени, а не UUID — устойчиво к смене UUID.
MS_STATES_AFTER_AGREED = {"Собирается", "Собран", "Документы готовы", "Отгружен"}


def _msk_hhmm() -> str:
    from datetime import datetime, timezone, timedelta
    return datetime.now(timezone(timedelta(hours=3))).strftime("%H:%M")


def _approval_kb(alert_id: int, with_ok: bool = True):
    from notifier import approval_keyboard
    return approval_keyboard(alert_id, with_ok=with_ok)


def _owner_msgs(alert_row: dict) -> list:
    v = alert_row.get("owner_messages") or []
    if isinstance(v, str):
        import json as _json
        try:
            v = _json.loads(v)
        except Exception:
            v = []
    return [m for m in v if isinstance(m, (list, tuple)) and len(m) == 2]


async def _edit_owner_messages(bot, alert_row: dict, text: str, reply_markup=None) -> int:
    """Правит светофор у всех согласующих. Возвращает, скольким получилось."""
    done = 0
    for chat_id, message_id in _owner_msgs(alert_row):
        try:
            await bot.edit_message_text(
                chat_id=chat_id, message_id=message_id, text=text,
                parse_mode="Markdown", reply_markup=reply_markup,
            )
            done += 1
        except Exception as e:
            if "parse entities" in str(e):
                # Сломанная разметка не должна оставлять кнопки на месте – правим без неё.
                try:
                    await bot.edit_message_text(chat_id=chat_id, message_id=message_id,
                                                text=text, reply_markup=reply_markup)
                    done += 1
                    continue
                except Exception as e2:
                    e = e2
            logger.warning(f"approval: правка сообщения {chat_id}/{message_id} → {e}")
    return done


async def _notify_owners(bot, alert_row: dict, text: str):
    """Короткий ответ на светофор (чтобы пришло уведомление – правка его не даёт)."""
    msgs = _owner_msgs(alert_row)
    if not msgs:
        from notifier import _parse_approvers_chat_ids
        msgs = [[c, None] for c in _parse_approvers_chat_ids()]
    for chat_id, message_id in msgs:
        try:
            await bot.send_message(chat_id=chat_id, text=text,
                                   reply_to_message_id=message_id,
                                   allow_sending_without_reply=True)
        except Exception as e:
            logger.warning(f"approval: уведомление {chat_id} → {e}")


async def _agree_order_in_ms(order_id: str) -> tuple:
    """Ставит заказу «Согласован». Возвращает (код, имя_текущего_статуса):
    'already' – уже стоял, 'ahead' – заказ ушёл дальше по конвейеру (не трогаем),
    'ok' – поставили, 'fail' – не смогли."""
    from moysklad import set_order_state, get_headers, MS_BASE
    import aiohttp
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder/{order_id}",
                headers=get_headers(), params={"expand": "state"},
            ) as r:
                if r.status == 200:
                    ord_data = await r.json()
                    st = ord_data.get("state") or {}
                    cur = st.get("meta", {}).get("href", "").split("/")[-1]
                    name = (st.get("name") or "").strip()
                    if cur == MS_STATE_AGREED_ID:
                        return "already", name
                    if name in MS_STATES_AFTER_AGREED:
                        logger.info(f"_agree_order_in_ms: заказ {order_id} уже «{name}» – статус не трогаем")
                        return "ahead", name
    except Exception as e:
        logger.warning(f"_agree_order_in_ms idempotency check: {e}")
    return ("ok" if await set_order_state(order_id, MS_STATE_AGREED_ID) else "fail"), ""


async def _reject_order(query, context, alert_id: int, alert_data: dict, reason: str):
    """Кнопки светофора «❌ Не согл. цена / оплата»: ставим статус в МС и закрываем
    светофор у всех согласующих. Пинг менеджеру шлёт вебхук смены статуса
    (check_order_not_agreed) – один путь и для кнопки, и для ручной смены в МС.
    План: 2026-09-28-не-согласован-цена-оплата.md"""
    from notifier import (MS_STATE_NOT_AGREED_PRICE, MS_STATE_NOT_AGREED_PAY,
                          MS_STATE_NOT_AGREED_INFO, _md)
    from moysklad import set_order_state, get_headers, MS_BASE
    import aiohttp
    user = query.from_user
    state_id, label = {"price": (MS_STATE_NOT_AGREED_PRICE, "цена"),
                       "pay": (MS_STATE_NOT_AGREED_PAY, "оплата"),
                       "info": (MS_STATE_NOT_AGREED_INFO, "информация")}[reason]
    if alert_data.get("closed_at"):
        await query.answer("Алерт уже закрыт.", show_alert=True)
        return
    order_id = alert_data["order_id"]
    # Заказ уже ушёл дальше по конвейеру (собирают/отгрузили) – откатывать нельзя.
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{MS_BASE}/entity/customerorder/{order_id}",
                                   headers=get_headers(), params={"expand": "state"}) as r:
                if r.status == 200:
                    cur = ((await r.json()).get("state") or {}).get("name", "").strip()
                    if cur in MS_STATES_AFTER_AGREED:
                        await query.answer(f"Заказ уже «{cur}» – статус не меняю.", show_alert=True)
                        return
    except Exception as e:
        logger.warning(f"_reject_order: проверка статуса {order_id} → {e}")
    if not await set_order_state(order_id, state_id):
        await query.message.reply_text(
            f"❌ Статус «Не согласован ({label})» в МС не поставился – нажмите ещё раз.")
        return
    db.close_approval_alert(alert_id, closed_by=user.id, comment=f"не согласован: {label}")
    base = (alert_data.get("alert_text") or "").split(_OWNER_WAIT_MARK)[0]
    text = base + (f"\n\n❌ Не согласовано ({label}): {_md(user.full_name)} в {_msk_hhmm()}"
                   f" · менеджеру уйдёт пинг")
    db.set_approval_alert_text(alert_id, text)
    if not await _edit_owner_messages(context.bot, alert_data, text):
        try:
            await query.edit_message_text(text, parse_mode="Markdown")
        except Exception:
            await query.message.reply_text(f"❌ Не согласовано ({label})")
    # Закупщику ждать больше нечего – убираем его кнопку.
    if alert_data.get("buyer_chat_id") and alert_data.get("buyer_message_id") \
            and not alert_data.get("buyer_approved_at"):
        try:
            await context.bot.edit_message_text(
                chat_id=alert_data["buyer_chat_id"], message_id=alert_data["buyer_message_id"],
                text=(alert_data.get("buyer_text") or "") + f"\n\n❌ Заказ не согласован ({label}) – согласовывать не нужно",
                parse_mode="Markdown")
        except Exception as e:
            logger.warning(f"_reject_order: правка сообщения закупщика → {e}")


async def _handle_buyer_approval(query, context, alert_id: int):
    """Кнопка закупщика «✅ Согласовать» по привлечённым товарам. Сама статус в МС
    не меняет; меняет, только если собственник уже согласовал раньше."""
    from notifier import (mark_attracted_approved_in_text, ATTRACTED_APPROVER_DONE)
    user = query.from_user
    alert = db.get_approval_alert(alert_id)
    if not alert or user.id != alert.get("buyer_chat_id"):
        await query.answer("⛔ Это согласование не ваше.", show_alert=True)
        return
    buyer_text = alert.get("buyer_text") or query.message.text_markdown or ""
    if alert.get("buyer_approved_at"):
        await query.answer("Уже согласовано ✓")
        return
    if alert.get("closed_at"):
        # Заказ уже согласован (статус поставили руками в МС) – ждать нечего.
        try:
            await query.edit_message_text(buyer_text + "\n\n✅ Заказ уже согласован",
                                          parse_mode="Markdown")
        except Exception:
            pass
        return

    row = db.mark_approval_buyer(alert_id) or alert
    t = _msk_hhmm()
    try:
        await query.edit_message_text(buyer_text + f"\n\n✅ Согласовано вами в {t}",
                                      parse_mode="Markdown")
    except Exception as e:
        logger.warning(f"appr_buyer: правка сообщения закупщика → {e}")
        try:
            # Без разметки, иначе кнопка «Согласовать» остаётся и кажется, что не сработала.
            await query.edit_message_text(buyer_text + f"\n\n✅ Согласовано вами в {t}")
        except Exception as e2:
            logger.warning(f"appr_buyer: правка без разметки → {e2}")

    order_name = row.get("order_name") or ""
    client_name = row.get("client_name") or ""
    full = row.get("alert_text") or ""
    base = full.split(_OWNER_WAIT_MARK)[0]
    tail = full[len(base):]
    new_base = mark_attracted_approved_in_text(base, t)

    if not row.get("owner_approved_at"):
        text = new_base + tail
        db.set_approval_alert_text(alert_id, text)
        await _edit_owner_messages(context.bot, row, text, _approval_kb(alert_id))
        await _notify_owners(context.bot, row,
            f"🟢 {ATTRACTED_APPROVER_DONE} привлечённые по заказу {order_name} "
            f"({client_name}) – ждём вашего согласования")
        return

    # Собственник согласовал раньше – теперь оба «да», меняем статус.
    res, cur_state = await _agree_order_in_ms(row["order_id"])
    if res == "ahead":
        # Заказ за время ожидания уже ушёл дальше по конвейеру – откатывать нельзя.
        db.close_approval_alert(alert_id, closed_by=row.get("owner_approved_by") or user.id)
        text = new_base + f"\n\n✅ Согласовано обоими в {t} · заказ уже «{cur_state}», статус в МС не меняли"
        db.set_approval_alert_text(alert_id, text)
        await _edit_owner_messages(context.bot, row, text)
        await _notify_owners(context.bot, row,
            f"🟢 {ATTRACTED_APPROVER_DONE} привлечённые по заказу {order_name} "
            f"({client_name}) – заказ уже «{cur_state}», статус в МС не меняли")
        return
    if res == "fail":
        text = new_base + tail
        db.set_approval_alert_text(alert_id, text)
        if not await _edit_owner_messages(context.bot, row, text, _approval_kb(alert_id)):
            # Сообщение в личке собственника уже удалено после его «да» – шлём заново с кнопками.
            try:
                await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=text,
                                               parse_mode="Markdown",
                                               reply_markup=_approval_kb(alert_id))
            except Exception as e:
                logger.warning(f"appr_buyer: переотправка светофора → {e}")
        await _notify_owners(context.bot, row,
            f"❌ {ATTRACTED_APPROVER_DONE} привлечённые по заказу {order_name}, но статус "
            f"в МС сменить не удалось – нажмите «Согласовано» ещё раз")
        return
    db.close_approval_alert(alert_id, closed_by=row.get("owner_approved_by") or user.id)
    text = new_base + f"\n\n✅ Согласовано в МС в {t}"
    db.set_approval_alert_text(alert_id, text)
    await _edit_owner_messages(context.bot, row, text)
    await _notify_owners(context.bot, row,
        f"✅ {ATTRACTED_APPROVER_DONE} привлечённые – заказ {order_name} "
        f"({client_name}) согласован в МС")


async def _finalize_two_step(query, context, alert_id: int, row: dict):
    """Собственник жмёт «Согласовано», закупщик уже согласовал – ставим статус
    и правим светофор у всех согласующих."""
    from notifier import _md
    user = query.from_user
    res, cur_state = await _agree_order_in_ms(row["order_id"])
    if res == "fail":
        await query.message.reply_text(
            "❌ Статус «Согласован» в МС не поставился – нажмите «Согласовано» ещё раз.")
        return
    db.close_approval_alert(alert_id, closed_by=user.id)
    base = (row.get("alert_text") or "").split(_OWNER_WAIT_MARK)[0]
    tail = (f" · заказ уже «{cur_state}», статус в МС не меняли" if res == "ahead" else "")
    text = base + f"\n\n✅ Согласовал: {_md(user.full_name)} в {_msk_hhmm()}{tail}"
    db.set_approval_alert_text(alert_id, text)
    if not await _edit_owner_messages(context.bot, row, text):
        try:
            await query.edit_message_text(text, parse_mode="Markdown")
        except Exception:
            await query.message.reply_text("✅ Согласовано")


async def handle_approval_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Обрабатывает нажатия на кнопки объединённого алерта «На согласовании / ЗА ЛИМИТОМ».
    Callbacks: appr_ok | appr_confirm | appr_cancel | appr_comment (старые сообщения) | appr_rej_price | appr_rej_pay | appr_rej_info.
    План: 2026-05-21-объединённый-алерт-на-согласование.md, Фаза 3.
    """
    query = update.callback_query
    await query.answer()
    user = query.from_user

    parts = query.data.split("|")
    action = parts[0]
    try:
        alert_id = int(parts[1]) if len(parts) > 1 else 0
    except (ValueError, IndexError):
        alert_id = 0
    if not alert_id:
        return

    # Закупщик согласует свои привлечённые – он не в APPROVERS_CHAT_IDS,
    # права проверяются по buyer_chat_id самого алерта.
    if action == "appr_buyer":
        await _handle_buyer_approval(query, context, alert_id)
        return

    # Авторизация: пользователь должен быть в APPROVERS_CHAT_IDS (или дефолтный OWNER)
    raw_approvers = os.getenv("APPROVERS_CHAT_IDS", "").strip()
    if raw_approvers:
        approvers = [int(x.strip()) for x in raw_approvers.split(",")
                     if x.strip().lstrip("-").isdigit()]
    else:
        approvers = [OWNER_CHAT_ID]
    if user.id not in approvers:
        await query.answer("⛔ Только для согласующих.", show_alert=True)
        return

    alert_data = db.get_approval_alert(alert_id)
    if not alert_data:
        await query.answer("Алерт не найден или закрыт.", show_alert=True)
        return

    order_id = alert_data["order_id"]
    colors = alert_data.get("colors_json") or {}
    if isinstance(colors, str):
        import json as _json
        try:
            colors = _json.loads(colors)
        except Exception:
            colors = {}

    # --- appr_ok ---
    if action == "appr_ok":
        # Если уже закрыт — молча подтверждаем
        if alert_data.get("closed_at"):
            await query.answer("Уже согласовано ✓", show_alert=False)
            return
        # Confirmation-step убран по запросу Виктора 2026-05-25 — раз нажал
        # «✅ Согласовано», значит решение принял; цвета светофора уже в самом
        # сообщении, лишний шаг «Точно?» только тормозит.
        action = "appr_confirm"

    # --- appr_confirm ---
    # Привлечённые ещё не согласованы закупщиком → фиксируем «да» собственника,
    # статус в МС не трогаем: его поставит кнопка закупщика (решение 22.09.2026).
    if action == "appr_confirm" and alert_data.get("buyer_chat_id"):
        from notifier import ATTRACTED_APPROVER_GEN, _md
        row = db.mark_approval_owner(alert_id, user.id) or alert_data
        if not row.get("buyer_approved_at"):
            base = (row.get("alert_text") or "").split(_OWNER_WAIT_MARK)[0]
            text = (base + f"{_OWNER_WAIT_MARK} Согласовал {_md(user.full_name)} "
                    f"в {_msk_hhmm()} – статус в МС сменится после {ATTRACTED_APPROVER_GEN}")
            db.set_approval_alert_text(alert_id, text)
            kb = _approval_kb(alert_id, with_ok=False)
            if not await _edit_owner_messages(context.bot, row, text, kb):
                try:
                    await query.edit_message_text(text, parse_mode="Markdown", reply_markup=kb)
                except Exception as e:
                    logger.warning(f"appr_confirm: правка ожидания → {e}")
            # Свою часть собственник отработал – в его личке сообщение убираем
            # (07.10.2026), итог по Кристине придёт отдельным ответом.
            if query.message.chat.id == OWNER_CHAT_ID:
                try:
                    await query.message.delete()
                except Exception as e:
                    logger.warning(f"appr_confirm: удаление в личке → {e}")
            return
        # Закупщик уже согласовал – оба «да», меняем статус.
        await _finalize_two_step(query, context, alert_id, row)
        return

    if action == "appr_confirm":
        # Одна ступень (привлечённых в заказе нет). Идемпотентность и защита от
        # отката назад — в _agree_order_in_ms (единая точка правды).
        res, cur_state = await _agree_order_in_ms(order_id)
        if res == "already":
            db.close_approval_alert(alert_id, closed_by=user.id)
            await query.answer("Уже согласовано ✓", show_alert=False)
            return
        if res == "fail":
            # Всплывашку уже не показать – на нажатие ответили в начале обработчика.
            await query.message.reply_text(
                f"❌ Статус «Согласован» в МС не поставился ({alert_data.get('order_name', '')}). "
                f"Нажмите «Согласовано» ещё раз или поставьте вручную."
            )
            return
        db.close_approval_alert(alert_id, closed_by=user.id)
        tail =(f" · заказ уже «{cur_state}», статус в МС не меняли" if res == "ahead" else "")
        try:
            await query.edit_message_text(
                query.message.text + f"\n\n✅ Согласовал: {user.full_name} в {_msk_hhmm()}{tail}",
                parse_mode="Markdown",
            )
        except Exception:
            # Если это confirmation-сообщение (без кнопок ниже) — просто отвечаем
            await query.message.reply_text("✅ Согласовано" + tail)
        return

    # --- appr_rej_price / appr_rej_pay ---
    if action in ("appr_rej_price", "appr_rej_pay", "appr_rej_info"):
        await _reject_order(query, context, alert_id, alert_data, action[len("appr_rej_"):])
        return

    # --- appr_cancel ---
    if action == "appr_cancel":
        try:
            await query.message.delete()
        except Exception:
            pass
        return

    # --- appr_comment ---
    if action == "appr_comment":
        if alert_data.get("closed_at"):
            await query.answer("Алерт уже закрыт.", show_alert=True)
            return
        _pending_approver_input[user.id] = {
            "alert_id": alert_id,
            "order_name": alert_data.get("order_name", ""),
            "client_name": alert_data.get("client_name", ""),
            "manager_name": alert_data.get("manager_name", ""),
            "manager_user_id": alert_data.get("manager_user_id", 0),
        }
        mgr_name = alert_data.get("manager_name", "?")
        await query.message.reply_text(
            f"💬 Напишите вопрос/инструкцию менеджеру *{mgr_name}* одним сообщением. "
            f"Уйдёт ему в личку.",
            parse_mode="Markdown",
        )
        return


async def _refresh_report_cache():
    """Фоновое обновление кэша отчёта."""
    try:
        logger.info("_refresh_report_cache: начинаю сбор данных...")
        data = await _build_report_data()
        db.set_report_cache(data)
        logger.info("_refresh_report_cache: кэш обновлён")
    except Exception as e:
        logger.error(f"_refresh_report_cache: {e}", exc_info=True)


async def _build_report_data() -> dict:
    """Собирает все данные для отчёта ОП из МойСклад."""
    from datetime import date
    from moysklad import get_manager_shipments, get_attracted_goods_by_manager, get_lost_clients_by_manager, get_headers, MS_BASE
    import aiohttp

    # Дата — по Москве: контейнер Amvera живёт в UTC, и с 00:00 до 03:00 МСК отчёт
    # считался по вчерашнему дню, а 1-го числа — за прошлый месяц.
    from datetime import datetime as _dt
    from zoneinfo import ZoneInfo as _ZI
    today = _dt.now(_ZI("Europe/Moscow")).date()
    month_start = today.replace(day=1).isoformat()
    month_end = today.isoformat()

    shipments_details: dict = {}
    facts = await get_manager_shipments(month_start, month_end, details=shipments_details)
    # Новые клиенты считаются там же, по ИНН (как в дашбордах мотивации).
    new_client_names = {mgr: f.pop("new_client_names", []) for mgr, f in facts.items()}
    attracted = await get_attracted_goods_by_manager(month_start, month_end)
    lost = await get_lost_clients_by_manager(month_start, month_end)

    for mgr_name in facts:
        facts[mgr_name]["attracted"] = attracted.get(mgr_name, 0.0)
        facts[mgr_name]["lost_clients"] = lost.get(mgr_name, 0)

    TAGS = {"скляр":"Инесса Скляр","белов":"Руслан Белов","баласанян":"Карина Баласанян","дьяченко":"Ирина Дьяченко","коликов":"Денис Коликов"}

    # История по месяцам (кэшируется раз в месяц)
    from moysklad import get_manager_monthly_history
    mgr_history = {}
    for tag, mgr_name in TAGS.items():
        cached_hist = db.get_mgr_history_cache(tag)
        if cached_hist is not None:
            mgr_history[mgr_name] = cached_hist
            logger.info(f"_build_report_data: история {mgr_name} из кэша")
        else:
            logger.info(f"_build_report_data: считаю историю {mgr_name}...")
            hist = await get_manager_monthly_history(tag, mgr_name)
            db.set_mgr_history_cache(tag, hist)
            mgr_history[mgr_name] = hist

    async with aiohttp.ClientSession() as session:
        # «Выбывшие» — клиенты менеджера (по ИНН), отгружавшиеся в прошлом месяце и
        # без отгрузки в этом. Ключ клиента и текущий АКБ — из get_manager_shipments,
        # чтобы вторая карточка того же ЮЛ не считалась ушедшей (кейс ООО «ТЕСЛА»).
        if today.month==1:
            prev_start = f"{today.year-1}-12-01"
        else:
            prev_start = f"{today.year}-{today.month-1:02d}-01"
        prev_ids = set()
        all_mgr_ids = set().union(*(d["card_key"].keys() for d in shipments_details.values()))
        off = 0
        while True:
            async with session.get(f"{MS_BASE}/entity/demand", headers=get_headers(), params={"filter":f"moment>={prev_start} 00:00:00;moment<{month_start} 00:00:00;applicable=true","limit":100,"offset":off}) as r:
                r.raise_for_status()
                d = await r.json()
            rows = d.get("rows",[])
            for row in rows:
                href = row.get("agent",{}).get("meta",{}).get("href","")
                aid = href.split("/")[-1] if href else ""
                if aid and aid in all_mgr_ids: prev_ids.add(aid)
            if len(rows)<100: break
            off+=100

        EXCLUDED_STATUSES = {"закрылся", "переименован"}
        lost_client_names = {}
        for mgr, det in shipments_details.items():
            card_key, curr_keys = det["card_key"], det["curr_keys"]
            seen_keys = set()
            for aid in sorted(prev_ids & set(card_key)):
                key = card_key[aid]
                if key in curr_keys or key in seen_keys:
                    continue
                async with session.get(f"{MS_BASE}/entity/counterparty/{aid}", headers=get_headers()) as r:
                    cp = await r.json()
                if (cp.get("name") or "").strip().lower().startswith("розничный покупатель"):
                    continue
                # Архивная карточка — собственник сам убрал её из работы (как и раньше,
                # когда архивные в выборку по тегу не попадали вовсе).
                if cp.get("archived"):
                    continue
                # Исключаем закрытых и переименованных
                cp_status = (cp.get("state") or {}).get("name", "").lower().strip()
                if cp_status in EXCLUDED_STATUSES:
                    logger.info(f"lost_clients: исключён {cp.get('name')} — статус '{cp_status}'")
                    continue
                # Проверяем что клиент всё ещё принадлежит этому менеджеру по тегу
                # Если тег сменился — клиент не выбывший, просто перешёл к другому менеджеру
                cp_tags = [t.lower() for t in cp.get("tags", [])]
                mgr_tag = next((t for t, m in TAGS.items() if m == mgr), None)
                if mgr_tag and mgr_tag not in cp_tags:
                    logger.info(f"Skipping lost client {cp.get('name')} for {mgr} — tag changed to {cp_tags}")
                    continue
                seen_keys.add(key)
                lost_client_names.setdefault(mgr, []).append(cp.get("name", aid))

    MONTHLY_PLANS = {
        "2026-05": {
            "Инесса Скляр":     {"shipments": 210, "revenue": 22_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 180, "revenue": 6_000_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Елена Мерзлякова": {"shipments": 67,  "revenue": 6_500_000,  "clients": 23, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 4,   "revenue": 500_000,    "clients": 2,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 15,  "revenue": 1_000_000,  "clients": 12, "new_clients": 5, "attracted": 50_000},
        },
        # 2026-06 — из БД-оверрайдов (revenue/shipments/clients), new/attracted перенесены с мая
        "2026-06": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 18_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 6_000_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Елена Мерзлякова": {"shipments": 55,  "revenue": 5_000_000,  "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 1_000_000,  "clients": 5,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 2_500_000,  "clients": 15, "new_clients": 5, "attracted": 50_000},
        },
        # 2026-07..12 — собственник продиктовал ТОЛЬКО выручку (сессия 2026-06-29).
        # Прочие метрики несены флэтом с июня (shipments/clients) и мая (new/attracted).
        "2026-07": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 19_000_000, "clients": 26, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 5_000_000,  "clients": 50, "new_clients": 5, "attracted": 1_200_000},
            "Елена Мерзлякова": {"shipments": 55,  "revenue": 5_000_000,  "clients": 20, "new_clients": 5, "attracted": 200_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 1_500_000,  "clients": 10, "new_clients": 1, "attracted": 20_000},
            "Денис Коликов":    {"shipments": 30,  "revenue": 4_800_000,  "clients": 20, "new_clients": 5, "attracted": 80_000},
        },
        "2026-08": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 20_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 5_500_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Елена Мерзлякова": {"shipments": 55,  "revenue": 6_000_000,  "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 2_700_000,  "clients": 5,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 7_000_000,  "clients": 15, "new_clients": 5, "attracted": 50_000},
        },
        # АКБ на сентябрь сверен с админкой «Планы ОП» (op_plans) 07.09.2026 — там его
        # ведёт собственник, и хардкод отставал: Карина 44→60, Ирина 5→20, Денис 15→20,
        # Инесса 28→29. Выручка сходилась до рубля и не менялась. У Инессы план полный,
        # с Фугу: op_plans[скляр] + op_plans[фугу] = 9+12 млн и АКБ 25+4.
        # Отгрузки, новые клиенты и привл. товары в админке не хранятся вовсе —
        # остаются на прежних значениях, их источник только здесь.
        "2026-09": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 21_000_000, "clients": 29, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 6_000_000,  "clients": 60, "new_clients": 5, "attracted": 1_100_000},
            "Елена Мерзлякова": {"shipments": 55,  "revenue": 6_700_000,  "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 3_500_000,  "clients": 20, "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 10_000_000, "clients": 20, "new_clients": 5, "attracted": 50_000},
            # Первый месяц Антона в отчёте. Выручка и АКБ — из op_plans (собственник
            # задал их в админке «Планы ОП»). Отгрузки / новые / привл. товары он не
            # ставил: держим 0, а не выдуманное число. Метрики с планом 0 не входят
            # в средний процент (см. avgPct в report_html.py).
            "Антон Кормилицын": {"shipments": 0,   "revenue": 300_000,    "clients": 10, "new_clients": 0, "attracted": 0},
        },
        "2026-10": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 22_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 6_500_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Руслан Белов":     {"shipments": 55,  "revenue": 8_000_000,  "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 4_500_000,  "clients": 5,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 11_000_000, "clients": 15, "new_clients": 5, "attracted": 50_000},
        },
        "2026-11": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 23_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 7_000_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Руслан Белов":     {"shipments": 55,  "revenue": 10_000_000, "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 5_500_000,  "clients": 5,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 12_000_000, "clients": 15, "new_clients": 5, "attracted": 50_000},
        },
        "2026-12": {
            "Инесса Скляр":     {"shipments": 170, "revenue": 24_000_000, "clients": 28, "new_clients": 5, "attracted": 1_000_000},
            "Карина Баласанян": {"shipments": 170, "revenue": 7_500_000,  "clients": 44, "new_clients": 5, "attracted": 1_100_000},
            "Руслан Белов":     {"shipments": 55,  "revenue": 12_000_000, "clients": 20, "new_clients": 5, "attracted": 300_000},
            "Ирина Дьяченко":   {"shipments": 10,  "revenue": 6_500_000,  "clients": 5,  "new_clients": 1, "attracted": 12_500},
            "Денис Коликов":    {"shipments": 30,  "revenue": 13_000_000, "clients": 15, "new_clients": 5, "attracted": 50_000},
        },
    }
    current_month_key = today.strftime("%Y-%m")
    if current_month_key in MONTHLY_PLANS:
        PLANS = {mgr: dict(v) for mgr, v in MONTHLY_PLANS[current_month_key].items()}
    else:
        latest_month = max(MONTHLY_PLANS.keys())
        logger.warning(f"План на {current_month_key} не задан в MONTHLY_PLANS, использую {latest_month} как fallback (override из БД ниже)")
        PLANS = {mgr: dict(v) for mgr, v in MONTHLY_PLANS[latest_month].items()}
    # Перекрытие из БД: monthly_target_{period}_{mgr}_{metric} (set_monthly / set_monthly_bulk)
    for mgr_name in list(PLANS.keys()):
        for metric in ("revenue", "shipments", "clients", "new_clients", "attracted"):
            try:
                row = db._fetchone(
                    "SELECT value FROM bot_settings WHERE key=%s",
                    (f"monthly_target_{current_month_key}_{mgr_name}_{metric}",)
                )
                if row:
                    PLANS[mgr_name][metric] = float(row["value"])
            except Exception:
                pass
    # Выручка и АКБ — живьём из админки «План ОП» (op_plans): по этим двум метрикам
    # источник правды она, её же читают дашборды менеджеров. Хардкод выше —
    # только запасной вариант, если строки в админке нет. До 21.09.2026 план
    # переписывали руками в MONTHLY_PLANS, и он молча отставал: в сентябре у Антона
    # стояло 300 тыс против 600 тыс в админке, план отдела в /op_report был
    # 47,5 млн вместо 47,8. У Инессы план в отчёте полный — её строка плюс «фугу».
    try:
        op_rows = {r["manager_tag"]: r for r in db._fetchall(
            "SELECT manager_tag, revenue_plan_rub, akb_plan_count FROM op_plans WHERE period=%s",
            (current_month_key,))}
    except Exception as e:
        logger.warning(f"_build_report_data: op_plans не прочитан, план из хардкода: {e}")
        op_rows = {}
    for tag, mgr_name in TAGS.items():
        r = op_rows.get(tag)
        if not r:
            continue
        subs = [op_rows.get("фугу")] if tag == "скляр" else []
        plan_mgr = PLANS.setdefault(mgr_name, {"shipments": 0, "revenue": 0, "clients": 0,
                                               "new_clients": 0, "attracted": 0})
        for col, metric in (("revenue_plan_rub", "revenue"), ("akb_plan_count", "clients")):
            if r[col] is None:
                continue
            plan_mgr[metric] = float(r[col]) + sum(float(s[col] or 0) for s in subs if s)
    WEEKLY_PLANS = {
        "Инесса Скляр":     {"shipments": 25,  "revenue": 2_000_000,  "clients": 10, "new_clients": 1, "attracted": 250_000},
        "Карина Баласанян": {"shipments": 40,  "revenue": 1_200_000,  "clients": 16, "new_clients": 1, "attracted": 275_000},
        "Руслан Белов":     {"shipments": 10,  "revenue": 1_000_000,  "clients": 5,  "new_clients": 1, "attracted": 75_000},
        "Ирина Дьяченко":   {"shipments": 1,   "revenue": 50_000,     "clients": 1,  "new_clients": 1, "attracted": 12_500},
        "Денис Коликов":    {"shipments": 1,   "revenue": 50_000,     "clients": 1,  "new_clients": 1, "attracted": 12_500},
    }
    SHORT_NAMES = {"Инесса Скляр":"Инесса","Карина Баласанян":"Карина","Руслан Белов":"Руслан","Ирина Дьяченко":"Ирина","Денис Коликов":"Денис","Антон Кормилицын":"Антон"}

    # Загружаем накопительные недельные цели из БД (set_weekly) — перекрывают WEEKLY_PLANS
    weekly_targets = {}
    METRICS_KEYS = ["revenue", "shipments", "clients", "new_clients", "attracted"]
    all_mgr_names = list(PLANS.keys())
    for mgr_name in all_mgr_names:
        targets = {}
        for metric in METRICS_KEYS:
            try:
                row = db._fetchone(
                    "SELECT value FROM bot_settings WHERE key=%s",
                    (f"weekly_target_{mgr_name}_{metric}",)
                )
                if row:
                    targets[metric] = float(row["value"])
            except Exception:
                pass
        # Fallback на WEEKLY_PLANS если в БД нет данных
        if targets:
            weekly_targets[mgr_name] = targets
        else:
            weekly_targets[mgr_name] = WEEKLY_PLANS.get(mgr_name, {})

    # Аттестация из БД
    attestation = {}
    for mgr_name in all_mgr_names:
        att = {}
        for kind in ["general", "akb"]:
            try:
                row = db._fetchone(
                    "SELECT value FROM bot_settings WHERE key=%s",
                    (f"attestation_{kind}_{mgr_name}",)
                )
                if row:
                    att[kind] = int(row["value"])
            except Exception:
                pass
        if att:
            attestation[mgr_name] = att

    # Синхронизируем счётчики с реальными списками имён
    for mgr_name in facts:
        facts[mgr_name]["new_clients"] = len(new_client_names.get(mgr_name, []))
        facts[mgr_name]["lost_clients"] = len(lost_client_names.get(mgr_name, []))

    # Кнопка «Дашборд мотивации» с токен-ссылкой убрана из отчёта ОП 2026-07-15:
    # дашборды переехали на вход по логину/паролю (/manager/login), ссылки-с-токеном
    # больше не раздаём. План: plans/2026-07-15-логин-пароль-для-дашбордов-менеджеров.md.

    return {
        "date": today.strftime("%d.%m.%Y"),
        "facts": facts,
        "plans": PLANS,
        "weekly_plans": WEEKLY_PLANS,
        "weekly_targets": weekly_targets,
        "attestation": attestation,
        "short_names": SHORT_NAMES,
        "new_client_names": new_client_names,
        "lost_client_names": lost_client_names,
        "mgr_history": mgr_history,
    }


async def cmd_reset_agreed(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/reset_agreed [номер заказа] — сбросить флаг отправки уведомления."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not context.args:
        await update.message.reply_text("Использование: /reset_agreed [номер заказа, например 01645]")
        return
    query_val = " ".join(context.args)
    if len(query_val) > 20 and "-" in query_val:
        db._execute("DELETE FROM agreed_notifications WHERE order_id=%s", (query_val,))
        await update.message.reply_text(f"✅ Флаг сброшен для `{query_val}`", parse_mode="Markdown")
        return
    try:
        import aiohttp
        from moysklad import get_headers, MS_BASE
        await update.message.reply_text(f"🔍 Ищу заказ №{query_val}...")
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder",
                headers=get_headers(),
                params={"filter": f"name~{query_val}", "limit": 5}
            ) as resp:
                data = await resp.json()
        rows = data.get("rows", [])
        if not rows:
            await update.message.reply_text(f"❌ Заказ №{query_val} не найден в МойСклад.")
            return
        results = []
        for row in rows:
            order_id = row["id"]
            order_name = row.get("name", "")
            agent_name = row.get("agent", {}).get("name", "")
            db._execute("DELETE FROM agreed_notifications WHERE order_id=%s", (order_id,))
            results.append(f"✅ №{order_name} — {agent_name}\n   ID: `{order_id}`")
        await update.message.reply_text(
            "Флаги сброшены:\n\n" + "\n".join(results) +
            "\n\nТеперь смени статус заказа на «Согласовано» — уведомление отправится.",
            parse_mode="Markdown"
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")


async def cmd_fishki_remind_dry(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Собрать preview FISHки-reminder в таблицу fishki_reminders."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("🔍 Собираю превью FISHки-reminder…")
    try:
        from fishki_reminder import build_preview
        result = await build_preview(db)
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка превью: {e}")
        return

    ready = result["ready"]
    skipped = result["skipped"]
    header = f"📋 Превью готово: {len(ready)} к отправке, {len(skipped)} пропущено.\n"
    lines = [
        f"• {x['company']} — № {x['order_name']} ({x['days_left']} дн.) → {x['chat_type']}"
        for x in ready
    ]
    body = "\n".join(lines)
    skipped_txt = ""
    if skipped:
        skipped_txt = "\n\n⏭ Пропущены:\n" + "\n".join(
            f"• {x['company']} — {x['reason']}" for x in skipped
        )
    footer = "\n\nОдобрить → /fishki_remind_send\nОтменить/прервать → /fishki_remind_stop"
    full = header + "\n" + body + skipped_txt + footer

    for start in range(0, len(full), 3500):
        await update.message.reply_text(full[start:start + 3500])

    if ready:
        await update.message.reply_text(
            f"Пример полного сообщения ({ready[0]['company']}):\n\n{ready[0]['msg']}"
        )


async def cmd_fishki_remind_send(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Запустить отправку preview-сообщений через Wazzup, плавно."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("🚀 Запускаю плавную рассылку (90–120 сек/сообщение).")
    from fishki_reminder import send_burst

    owner_id = user.id
    tg_bot = context.bot

    async def progress_cb(idx, total, ok, failed):
        try:
            await tg_bot.send_message(
                owner_id, f"📤 {idx}/{total} (✅ {ok} / ❌ {failed})"
            )
        except Exception:
            pass

    try:
        result = await send_burst(db, progress_cb=progress_cb)
    except Exception as e:
        await update.message.reply_text(f"❌ Сбой рассылки: {e}")
        return

    if "error" in result:
        await update.message.reply_text(f"❌ {result['error']}")
        return
    await update.message.reply_text(
        f"🏁 Готово. Всего {result['total']} | ✅ {result['sent']} | ❌ {result['failed']}"
        + (" | прервано" if result.get("stopped") else "")
    )


async def cmd_fishki_remind_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Прервать текущую рассылку (после очередного сообщения)."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    from fishki_reminder import STOP_EVENT
    STOP_EVENT.set()
    await update.message.reply_text("🛑 Stop-флаг выставлен. Текущая рассылка завершится.")


async def _send_long(message, text: str):
    """Отправить длинный текст, разбивая по лимиту Telegram (4096)."""
    limit = 3800
    if len(text) <= limit:
        await message.reply_text(text, parse_mode="Markdown")
        return
    chunk, ln = [], 0
    for line in text.split("\n"):
        if ln + len(line) + 1 > limit and chunk:
            await message.reply_text("\n".join(chunk), parse_mode="Markdown")
            chunk, ln = [], 0
        chunk.append(line)
        ln += len(line) + 1
    if chunk:
        await message.reply_text("\n".join(chunk), parse_mode="Markdown")


async def cmd_digest_today(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/digest_today [часы] — анализ переписок за сутки (по умолч.) / за N часов.

    Обезличивает диалоги, классифицирует сигналы через Claude, шлёт дайджест.
    Только собственник.
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    hours = 24
    if context.args:
        try:
            hours = max(1, min(168, int(context.args[0])))
        except ValueError:
            pass
    await update.message.reply_text(f"🔍 Анализирую переписки за {hours} ч…")
    try:
        from chat_digest import analyze, save_signals, render_digest
        signals = await analyze(db, hours=hours)
        try:
            save_signals(db, signals)
        except Exception as e:
            logger.warning(f"chat_digest: save_signals: {e}")
        label = "за сутки" if hours == 24 else f"за {hours} ч"
        await _send_long(update.message, render_digest(signals, label))
    except Exception as e:
        logger.error(f"cmd_digest_today: {e}", exc_info=True)
        await update.message.reply_text(f"❌ Ошибка анализа: {e}")


async def cmd_control_list(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/control_list — состав листа контроля дебиторки (план 2026-09-09)."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    rows = db.get_control_list()
    if not rows:
        await update.message.reply_text("Лист контроля пуст. Добавить: /control_add <ИНН или часть названия>")
        return
    seen, lines = set(), []
    for r in rows:
        key = r.get("group_key") or r["agent_id"]
        if key in seen:
            continue
        seen.add(key)
        note = f" — {r['note']}" if r.get("note") else ""
        lines.append(f"• {r.get('group_name') or r['agent_name']}{note}")
    await update.message.reply_text(
        f"📋 Лист контроля ({len(seen)} клиентов):\n" + "\n".join(lines) +
        "\n\nСводка приходит в 16:00. Разово: /control_now"
    )


async def cmd_control_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/control_add <ИНН или часть названия> [; примечание]"""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    raw = " ".join(context.args or []).strip()
    if not raw:
        await update.message.reply_text("Использование: /control_add <ИНН или часть названия> [; примечание]")
        return
    query, _, note = raw.partition(";")
    query, note = query.strip(), note.strip()

    from moysklad import find_counterparties_by_query
    try:
        found = await find_counterparties_by_query(query)
    except Exception as e:
        await update.message.reply_text(f"Ошибка поиска в МойСклад: {e}")
        return
    if not found:
        await update.message.reply_text(f"В МойСклад никого не нашёл по «{query}».")
        return
    if len(found) > 8:
        await update.message.reply_text(
            f"По «{query}» нашлось {len(found)} контрагентов — уточните запрос."
        )
        return

    added = []
    for cp in found:
        inn = (cp.get("inn") or "").strip()
        db.add_to_control_list(
            agent_id=cp["id"], agent_name=cp["name"], inn=inn,
            group_key=inn or cp["id"], group_name=cp["name"],
            manager_tag=cp.get("manager_tag") or "", note=note,
        )
        added.append(cp["name"])
    # Несколько карточек с одним ИНН — это дубли одного ЮЛ, в сводке они
    # схлопнутся в строку по group_key. Предупреждаем, чтобы не выглядело багом.
    tail = ""
    if len({(c.get("inn") or "").strip() for c in found}) == 1 and len(found) > 1:
        tail = f"\n({len(found)} карточки одного ИНН — в сводке одной строкой)"
    await update.message.reply_text("Добавил в лист контроля:\n" + "\n".join(f"• {a}" for a in added) + tail)


async def cmd_control_del(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/control_del <часть названия> — убрать клиента из листа."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    query = " ".join(context.args or []).strip().lower()
    if not query:
        await update.message.reply_text("Использование: /control_del <часть названия>")
        return
    hits = [r for r in db.get_control_list() if query in r["agent_name"].lower()]
    if not hits:
        await update.message.reply_text(f"В листе нет никого по «{query}».")
        return
    for r in hits:
        db.remove_from_control_list(r["agent_id"])
    names = sorted({r.get("group_name") or r["agent_name"] for r in hits})
    await update.message.reply_text("Убрал из листа:\n" + "\n".join(f"• {n}" for n in names))


async def cmd_control_now(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/control_now — сводка по листу контроля прямо сейчас, вне расписания.

    Снимок дня она НЕ перезаписывает: иначе дневная дельта в 16:00 схлопнется
    в ноль, если сводку дёрнули руками за пять минут до неё.
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("Считаю лист контроля…")
    try:
        from datetime import datetime as _dt
        from zoneinfo import ZoneInfo as _ZI
        from control_list import collect_snapshot, build_summary
        rows = await collect_snapshot(db)
        if not rows:
            await update.message.reply_text("Лист контроля пуст.")
            return
        prev = db.get_last_control_snapshot(_dt.now(_ZI("Europe/Moscow")).date())
        await update.message.reply_text(build_summary(rows, prev), parse_mode="Markdown")
    except Exception as e:
        logger.error(f"cmd_control_now: {e}", exc_info=True)
        await update.message.reply_text(f"Ошибка: {e}")


async def cmd_svetofor(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/svetofor <ИНН> — светофор надёжности контрагента (DaData + ГИР БО).
    План (второй мозг): plans/2026-07-29-svetofor-nadezhnosti-kontragenta.md — Фаза 2."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    args = context.args or []
    if not args:
        await update.message.reply_text("Использование: /svetofor <ИНН>")
        return
    inn = args[0].strip()
    await update.message.reply_text(f"🔍 Проверяю контрагента по ИНН {inn}...")
    try:
        from counterparty_svetofor import check_counterparty
        res = await check_counterparty(inn)
    except Exception as e:
        await update.message.reply_text(f"Ошибка проверки: {e}")
        return
    icon = {"green": "🟢", "yellow": "🟡", "red": "🔴", "unknown": "⚪"}.get(res["color"], "⚪")
    flags = res.get("flags") or {}

    def _m(v):
        return f"{v/1_000_000:.1f} млн ₽" if isinstance(v, (int, float)) else "—"

    lines = [f"{icon} {res.get('name') or inn} — {res['color'].upper()}", f"ИНН {inn}"]
    if flags.get("egrul_status"):
        lines.append(f"Статус ЕГРЮЛ: {flags['egrul_status']}")
    if flags.get("disqualified"):
        lines.append("Руководитель дисквалифицирован")
    fin = flags.get("finance")
    if isinstance(fin, dict):
        lines.append(
            f"Финансы {fin.get('year') or ''}: выручка {_m(fin.get('revenue'))}, "
            f"прибыль {_m(fin.get('profit'))}, чист.активы {_m(fin.get('equity'))}"
        )
    else:
        lines.append("Финансы: не проверено")
    for r in (flags.get("red_reasons") or []):
        lines.append(f"🔴 {r}")
    for r in (flags.get("yellow_reasons") or []):
        lines.append(f"🟡 {r}")
    lines.append("Долги ФССП / иски-ответчик: не проверено (ручная досверка)")
    await update.message.reply_text("\n".join(lines))


async def cmd_svetofor_batch(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/svetofor_batch — прогон светофора по всем контрагентам с отгрузкой за 3 мес.
    План (второй мозг): plans/2026-07-29-svetofor-nadezhnosti-kontragenta.md — Фаза 3."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    # Батч запускаем ПЕРВЫМ делом — иначе при деградации связи Amvera↔Telegram
    # первый же await reply_text падает по Timed out и роняет хендлер до запуска батча.
    from counterparty_svetofor import weekly_batch_job
    logger.info("cmd_svetofor_batch: запускаю фоновый батч светофора")
    asyncio.create_task(weekly_batch_job(context.application))
    try:
        await update.message.reply_text(
            "🚦 Батч запущен в фоне. Пришлю сводку по готовности (несколько минут)."
        )
    except Exception as e:
        logger.warning("cmd_svetofor_batch: ответ не ушёл (%s), батч уже запущен", e)


async def cmd_direct_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/direct_report — сводка по рекламе Я.Директ по требованию.

    Тот же расчёт, что уходит сам по ПН 09:30 (scheduler.direct_weekly_report_job).
    План: 2026-08-10-еженедельная-сводка-директа-в-боте.md.
    """
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("Собираю сводку по Я.Директ, минуту...")
    try:
        from direct_report import build_report, split_for_telegram
        text = await build_report()
        for chunk in split_for_telegram(text):
            await update.message.reply_text(chunk, disable_web_page_preview=True)
    except Exception as e:
        logger.error(f"cmd_direct_report: {e}", exc_info=True)
        await update.message.reply_text(f"Не собралось: {e}")


async def cmd_notifier_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/notifier_status — заказы за сегодня которым не ушла рассылка."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    await update.message.reply_text("🔍 Проверяю заказы за сегодня...")
    try:
        import aiohttp
        from moysklad import get_headers, MS_BASE
        from datetime import date
        today = date.today().isoformat()
        MS_STATE_AGREED = "005f3651-9a9a-11f0-0a80-03a900027474"
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{MS_BASE}/entity/customerorder",
                headers=get_headers(),
                params={
                    "filter": f"state={MS_BASE}/entity/customerorderstatus/{MS_STATE_AGREED};moment>={today} 00:00:00",
                    "expand": "agent,state",
                    "limit": 100,
                }
            ) as resp:
                data = await resp.json()
        rows = data.get("rows", [])
        if not rows:
            await update.message.reply_text("✅ Сегодня согласованных заказов нет.")
            return
        sent, not_sent = [], []
        for row in rows:
            order_id = row["id"]
            order_name = row.get("name", "")
            agent_name = row.get("agent", {}).get("name", "")
            notified = db._fetchone("SELECT order_id FROM agreed_notifications WHERE order_id=%s", (order_id,))
            if notified:
                sent.append(f"  ✅ №{order_name} — {agent_name}")
            else:
                contact = db._fetchone(
                    "SELECT chat_id FROM wazzup_contact_map WHERE LOWER(company_name) LIKE LOWER(%s) LIMIT 1",
                    (f"%{agent_name}%",)
                )
                reason = "нет контакта в базе" if not contact else "неизвестно"
                not_sent.append(f"  ❌ №{order_name} — {agent_name} ({reason})")
        lines = [f"📊 Рассылка за {today} — всего {len(rows)} заказов\n"]
        if not_sent:
            lines.append(f"Не получили ({len(not_sent)}):")
            lines.extend(not_sent)
            lines.append("\nЧтобы дослать: /reset_agreed [номер заказа]")
        else:
            lines.append("✅ Все получили рассылку!")
        if sent:
            lines.append(f"\nПолучили ({len(sent)}):")
            lines.extend(sent)
        await update.message.reply_text("\n".join(lines))
    except Exception as e:
        logger.error(f"cmd_notifier_status: {e}", exc_info=True)
        await update.message.reply_text(f"❌ Ошибка: {e}")


async def cmd_set_attestation(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/set_attestation [имя] [общая|акб] [процент] — задать аттестацию менеджера."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if len(context.args) < 3:
        await update.message.reply_text(
            "Использование: /set_attestation [имя] [общая|акб] [процент]\n"
            "Пример: /set_attestation Карина общая 35"
        )
        return
    name_part = context.args[0].lower()
    kind = context.args[1].lower()
    try:
        value = int(context.args[2])
    except ValueError:
        await update.message.reply_text("❌ Процент должен быть целым числом")
        return
    NAME_MAP = {
        "инесса": "Инесса Скляр", "скляр": "Инесса Скляр",
        "карина": "Карина Баласанян", "баласанян": "Карина Баласанян",
        "руслан": "Руслан Белов", "белов": "Руслан Белов",
        "ирина": "Ирина Дьяченко", "дьяченко": "Ирина Дьяченко",
        "денис": "Денис Коликов", "коликов": "Денис Коликов",
    }
    mgr_name = NAME_MAP.get(name_part)
    if not mgr_name:
        await update.message.reply_text(f"❌ Менеджер '{context.args[0]}' не найден.")
        return
    if kind in ("общая", "general"):
        key = f"attestation_general_{mgr_name}"
        label = "общая"
    elif kind in ("акб", "akb"):
        key = f"attestation_akb_{mgr_name}"
        label = "АКБ"
    else:
        await update.message.reply_text("❌ Тип должен быть 'общая' или 'акб'")
        return
    db._execute(
        "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
        (key, str(value), str(value))
    )
    await update.message.reply_text(f"✅ Аттестация {label} для {mgr_name}: {value}%")


async def cmd_attestation_cta(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/attestation_cta on|off - открыть/закрыть окно одноразовой аттестации для всех 5 менеджеров ОП.

    `on`: сжигает все предыдущие токены (status='expired') и выставляет флаг,
    при следующем открытии дашборда менеджер получит свежий issued-токен и CTA.
    `off`: убирает флаг + сжигает issued/opened токены (completed не трогаем — там
    результат уже зафиксирован). Сохранённая менеджером ссылка перестаёт работать."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if not context.args or context.args[0].lower() not in ("on", "off"):
        await update.message.reply_text(
            "Использование: /attestation_cta on|off\n"
            "on  - открыть окно (новые токены всем 5 менеджерам, CTA появится на дашбордах)\n"
            "off - закрыть окно (CTA скроется + issued/opened токены сжигаются)"
        )
        return
    mode = context.args[0].lower()
    db._execute(
        "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
        ("attestation_cta_open", mode, mode),
    )
    if mode == "on":
        db._execute(
            "UPDATE manager_attestations SET status='expired' "
            "WHERE status IN ('issued','opened','completed')"
        )
        await update.message.reply_text(
            "✅ Окно аттестации открыто.\n"
            "При следующем открытии дашборда у 5 менеджеров появится кнопка «Пройти аттестацию».\n"
            "Напомни им: открыл - проходи сразу до конца, закрытие вкладки = использованная попытка."
        )
    else:
        # Сжигаем issued/opened, чтобы сохранённая менеджером ссылка перестала работать.
        # completed не трогаем - результат уже зафиксирован.
        db._execute(
            "UPDATE manager_attestations SET status='expired' "
            "WHERE status IN ('issued','opened')"
        )
        await update.message.reply_text("✅ Окно аттестации закрыто. CTA скрыта у всех + неиспользованные токены сожжены.")


def get_weekly_targets(mgr_name: str) -> dict:
    """Возвращает накопительные недельные цели менеджера из БД."""
    result = {}
    for metric in ["revenue", "shipments", "clients", "new_clients", "attracted"]:
        try:
            row = db._fetchone("SELECT value FROM bot_settings WHERE key=%s", (f"weekly_target_{mgr_name}_{metric}",))
            if row:
                result[metric] = float(row["value"])
        except Exception:
            pass
    return result


# ─── Карты менеджеров и метрик для /set_weekly и /set_weekly_bulk ────────────
_MGR_NAME_MAP = {
    "инесса": "Инесса Скляр", "скляр": "Инесса Скляр",
    "карина": "Карина Баласанян", "баласанян": "Карина Баласанян",
    "руслан": "Руслан Белов", "белов": "Руслан Белов",
    "ирина": "Ирина Дьяченко", "дьяченко": "Ирина Дьяченко",
    "денис": "Денис Коликов", "коликов": "Денис Коликов",
}
_WEEKLY_METRIC_MAP = {
    "выручка": "revenue", "выручки": "revenue", "выручку": "revenue", "revenue": "revenue",
    "отгрузки": "shipments", "отгрузка": "shipments", "отгрузок": "shipments", "отгрузке": "shipments", "shipments": "shipments",
    "акб": "clients", "клиенты": "clients", "клиент": "clients", "клиента": "clients", "клиентов": "clients", "clients": "clients",
    "новые": "new_clients", "новых": "new_clients", "новый": "new_clients", "новых_клиентов": "new_clients", "new_clients": "new_clients",
    "привл": "attracted", "привлеченные": "attracted", "привлеч": "attracted", "привлеченных": "attracted", "attracted": "attracted",
}
_WEEKLY_METRIC_LABELS = {
    "revenue": "Выручка",
    "shipments": "Отгрузки",
    "clients": "АКБ",
    "new_clients": "Новые",
    "attracted": "Привл. товары",
}


def _parse_weekly_value(s: str) -> float:
    """Парсит '12500000', '12 500 000', '12,5 млн', '860 тыс', '500к' → float."""
    s = s.strip().lower().replace('₽', '').replace('руб', '').replace('р.', '').strip()
    s = s.replace(' ', '').replace(' ', '').replace(',', '.')
    m = re.match(r'^([\d.]+)(млн|млрд|тыс|m|k|кк)?$', s)
    if not m:
        raise ValueError(f"некорректное число «{s}»")
    v = float(m.group(1))
    suffix = m.group(2)
    if suffix in ('млн', 'm', 'кк'):
        v *= 1_000_000
    elif suffix == 'млрд':
        v *= 1_000_000_000
    elif suffix in ('тыс', 'k'):
        v *= 1_000
    return v


def _parse_weekly_chunk(chunk: str) -> tuple[str, float]:
    """Парсит 'выручка 12,5 млн' либо '12,5 млн выручка' → (metric_key, value)."""
    tokens = chunk.split()
    if len(tokens) < 2:
        raise ValueError(f"ожидается «метрика значение», получено «{chunk}»")
    metric_idx = None
    for i, tok in enumerate(tokens):
        if tok.lower() in _WEEKLY_METRIC_MAP:
            metric_idx = i
            break
    if metric_idx is None:
        raise ValueError(f"метрика не найдена в «{chunk}»")
    metric_key = _WEEKLY_METRIC_MAP[tokens[metric_idx].lower()]
    value_tokens = tokens[:metric_idx] + tokens[metric_idx + 1:]
    if not value_tokens:
        raise ValueError(f"нет числа в «{chunk}»")
    return metric_key, _parse_weekly_value(' '.join(value_tokens))


def _parse_weekly_bulk(text: str) -> tuple[list, list]:
    """Разбирает многострочный ввод. Возвращает (успехи, ошибки).

    Успехи: [(mgr_name, metric_key, value), ...]
    Ошибки: [(контекст, сообщение), ...]

    Поддерживает:
    - «Имя:» или просто «Имя» в начале строки — старт блока менеджера.
    - В блоке: пары «метрика значение» через запятую, точку с запятой или « — ».
    - Числа: «12500000», «12 500 000», «12,5 млн», «860 тыс», «500к».
    - Склонения: «отгрузок», «клиентов» и т.п.
    - Пустые строки и строки с «#» в начале игнорируются.
    """
    successes: list = []
    errors: list = []
    blocks: list = []
    current_mgr = None
    current_data: list = []

    for raw_line in text.split('\n'):
        line = raw_line.strip()
        if not line or line.startswith('#'):
            continue
        before, sep, after = line.partition(':')
        if sep and _MGR_NAME_MAP.get(before.strip().lower()):
            if current_mgr is not None:
                blocks.append((current_mgr, ' , '.join(current_data)))
            current_mgr = _MGR_NAME_MAP[before.strip().lower()]
            current_data = [after.strip()] if after.strip() else []
            continue
        if _MGR_NAME_MAP.get(line.lower()):
            if current_mgr is not None:
                blocks.append((current_mgr, ' , '.join(current_data)))
            current_mgr = _MGR_NAME_MAP[line.lower()]
            current_data = []
            continue
        if current_mgr is None:
            errors.append((line, "ожидался «Имя:» или строка только с именем менеджера"))
            continue
        current_data.append(line)
    if current_mgr is not None:
        blocks.append((current_mgr, ' , '.join(current_data)))

    for mgr_name, data_str in blocks:
        if not data_str.strip():
            errors.append((mgr_name, "нет данных по менеджеру"))
            continue
        normalized = re.sub(r'\s+[-—–;]\s+', ' , ', data_str)
        normalized = re.sub(r'(\d),(\d)', r'\1.\2', normalized)
        for chunk in normalized.split(','):
            chunk = chunk.strip()
            if not chunk:
                continue
            try:
                metric_key, value = _parse_weekly_chunk(chunk)
                successes.append((mgr_name, metric_key, value))
            except ValueError as e:
                errors.append((f"{mgr_name}: {chunk}", str(e)))

    return successes, errors


async def cmd_set_weekly(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/set_weekly [имя] [показатель] [значение] — задать накопительный недельный план."""
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if len(context.args) < 3:
        await update.message.reply_text(
            "Использование: /set_weekly [имя] [показатель] [значение]\n"
            "Показатели: выручка, отгрузки, акб, новые, привл\n"
            "Пример: /set_weekly Инесса выручка 4000000\n\n"
            "Для нескольких значений сразу — /set_weekly_bulk"
        )
        return
    name_part = context.args[0].lower()
    metric_part = context.args[1].lower()
    try:
        value = float(context.args[2].replace(',', '.'))
    except ValueError:
        await update.message.reply_text("❌ Значение должно быть числом")
        return
    mgr_name = _MGR_NAME_MAP.get(name_part)
    if not mgr_name:
        await update.message.reply_text(f"❌ Менеджер '{context.args[0]}' не найден.")
        return
    metric_key = _WEEKLY_METRIC_MAP.get(metric_part)
    if not metric_key:
        await update.message.reply_text(f"❌ Показатель '{context.args[1]}' не найден.\nДоступные: выручка, отгрузки, акб, новые, привл")
        return
    key = f"weekly_target_{mgr_name}_{metric_key}"
    db._execute(
        "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
        (key, str(value), str(value))
    )
    label = _WEEKLY_METRIC_LABELS.get(metric_key, metric_key)
    await update.message.reply_text(f"✅ Недельный план *{label}* для *{mgr_name}*: {value:,.0f}", parse_mode="Markdown")


async def cmd_set_weekly_bulk(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/set_weekly_bulk — задать накопительные недельные планы списком (многострочно).

    Форматы (можно смешивать):
        /set_weekly_bulk
        Инесса: выручка 12,5 млн, отгрузки 110, акб 26
        Лена: 3 млн выручка, 32 отгрузок, 20 клиентов

    или с именем на отдельной строке:
        /set_weekly_bulk
        Инесса
        12,5 млн выручка — 110 отгрузок — 26 клиентов

    Числа: «12500000», «12 500 000», «12,5 млн», «860 тыс», «500к».
    Метрики: выручка, отгрузки, акб, новые, привл (склонения распознаются).
    """
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    raw_text = update.message.text or ''
    lines = raw_text.split('\n')
    first_stripped = re.sub(r'^/\S+\s*', '', lines[0]) if lines else ''
    body = '\n'.join(([first_stripped] if first_stripped.strip() else []) + lines[1:])

    if not body.strip():
        await update.message.reply_text(
            "Использование: пришли команду + список менеджеров (одна строка на менеджера).\n\n"
            "Пример:\n"
            "/set_weekly_bulk\n"
            "Инесса: выручка 12,5 млн, отгрузки 110, акб 26\n"
            "Лена: выручка 3 млн, отгрузки 32, акб 20\n"
            "Карина: выручка 3,8 млн, отгрузки 100, акб 36\n"
            "Ирина: выручка 500 тыс, отгрузки 2, акб 2\n"
            "Денис: выручка 860 тыс, отгрузки 6, акб 6\n\n"
            "Метрики: выручка, отгрузки, акб, новые, привл.\n"
            "Числа: 12500000, 12,5 млн, 860 тыс — все ок."
        )
        return

    successes, errors = _parse_weekly_bulk(body)

    applied: list = []
    for mgr_name, metric_key, value in successes:
        try:
            db._execute(
                "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
                (f"weekly_target_{mgr_name}_{metric_key}", str(value), str(value))
            )
            applied.append((mgr_name, metric_key, value))
        except Exception as e:
            errors.append((f"{mgr_name} {metric_key}={value}", f"DB-ошибка: {e}"))

    msg_parts: list = []
    if applied:
        from collections import OrderedDict
        by_mgr: "OrderedDict[str, list]" = OrderedDict()
        for mgr, metric, val in applied:
            by_mgr.setdefault(mgr, []).append((metric, val))
        msg_parts.append(f"✅ Обновлено целей: {len(applied)}")
        for mgr, items in by_mgr.items():
            parts = []
            for metric, val in items:
                label = _WEEKLY_METRIC_LABELS.get(metric, metric)
                num = f"{val:,.0f}".replace(',', ' ')
                parts.append(f"{label} {num}")
            msg_parts.append(f"• {mgr}: {', '.join(parts)}")
    if errors:
        msg_parts.append(f"\n❌ Ошибок: {len(errors)}")
        for ctx_str, err in errors:
            msg_parts.append(f"• {ctx_str} → {err}")
    if not msg_parts:
        msg_parts = ["Нечего обновлять."]
    await update.message.reply_text('\n'.join(msg_parts))


_PERIOD_RE = re.compile(r'^(20\d{2})-(0[1-9]|1[0-2])$')


def _parse_monthly_period(token: str) -> str | None:
    """'2026-06' → '2026-06'. Иначе None."""
    return token if _PERIOD_RE.match(token) else None


def _parse_monthly_bulk(text: str) -> tuple[str | None, list, list]:
    """Как _parse_weekly_bulk, но первая значимая строка может быть периодом YYYY-MM.

    Возвращает (period_or_None, успехи, ошибки).
    Если период не указан — period_or_None=None, вызывающий проставляет текущий месяц.
    """
    lines = text.split('\n')
    period: str | None = None
    rest_lines = lines
    for i, raw in enumerate(lines):
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        parsed = _parse_monthly_period(line)
        if parsed:
            period = parsed
            rest_lines = lines[:i] + lines[i + 1:]
        break
    successes, errors = _parse_weekly_bulk('\n'.join(rest_lines))
    return period, successes, errors


async def cmd_set_monthly(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/set_monthly [имя] [показатель] [значение] [YYYY-MM?] — задать месячный план.

    Без 4-го аргумента — текущий месяц.
    Показатели: выручка, отгрузки, акб, новые, привл.
    """
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    if len(context.args) < 3:
        await update.message.reply_text(
            "Использование: /set_monthly [имя] [показатель] [значение] [YYYY-MM]\n"
            "Показатели: выручка, отгрузки, акб, новые, привл\n"
            "Пример: /set_monthly Карина выручка 6000000\n"
            "Пример с месяцем: /set_monthly Карина выручка 6000000 2026-07\n\n"
            "Для нескольких значений сразу — /set_monthly_bulk"
        )
        return
    name_part = context.args[0].lower()
    metric_part = context.args[1].lower()
    try:
        value = float(context.args[2].replace(',', '.'))
    except ValueError:
        await update.message.reply_text("❌ Значение должно быть числом")
        return
    period = datetime.now().strftime("%Y-%m")
    if len(context.args) >= 4:
        parsed = _parse_monthly_period(context.args[3])
        if not parsed:
            await update.message.reply_text(f"❌ Период '{context.args[3]}' не похож на YYYY-MM")
            return
        period = parsed
    mgr_name = _MGR_NAME_MAP.get(name_part)
    if not mgr_name:
        await update.message.reply_text(f"❌ Менеджер '{context.args[0]}' не найден.")
        return
    metric_key = _WEEKLY_METRIC_MAP.get(metric_part)
    if not metric_key:
        await update.message.reply_text(f"❌ Показатель '{context.args[1]}' не найден.\nДоступные: выручка, отгрузки, акб, новые, привл")
        return
    if metric_key in ("revenue", "clients"):
        # Выручку и АКБ /op_report берёт из админки «План ОП» (op_plans) — запись
        # сюда молча перекрылась бы ею. Не делаем вид, что план поменялся.
        await update.message.reply_text(
            "Выручку и АКБ бот берёт из админки «План ОП» – поменяй там, "
            "тогда цифра сойдётся и в /op_report, и на дашбордах менеджеров.")
        return
    key = f"monthly_target_{period}_{mgr_name}_{metric_key}"
    db._execute(
        "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
        (key, str(value), str(value))
    )
    label = _WEEKLY_METRIC_LABELS.get(metric_key, metric_key)
    await update.message.reply_text(f"✅ Месячный план *{label}* {period} для *{mgr_name}*: {value:,.0f}", parse_mode="Markdown")


async def cmd_set_monthly_bulk(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/set_monthly_bulk — задать месячные планы списком (многострочно).

    Первая строка может быть периодом YYYY-MM (по умолчанию — текущий месяц).

    Пример:
        /set_monthly_bulk
        2026-06
        Карина: выручка 6 млн, отгрузки 170, акб 44
        Лена: выручка 5 млн, отгрузки 55, акб 20

    Метрики и формат чисел — как в /set_weekly_bulk.
    """
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        return
    raw_text = update.message.text or ''
    lines = raw_text.split('\n')
    first_stripped = re.sub(r'^/\S+\s*', '', lines[0]) if lines else ''
    body = '\n'.join(([first_stripped] if first_stripped.strip() else []) + lines[1:])

    if not body.strip():
        await update.message.reply_text(
            "Использование: пришли команду + (опц.) период YYYY-MM + список менеджеров.\n\n"
            "Пример:\n"
            "/set_monthly_bulk\n"
            "2026-06\n"
            "Инесса: выручка 22 млн, отгрузки 210, акб 28\n"
            "Карина: выручка 6 млн, отгрузки 170, акб 44\n"
            "Лена: выручка 5 млн, отгрузки 55, акб 20\n"
            "Ирина: выручка 1 млн, отгрузки 10, акб 5\n"
            "Денис: выручка 2,5 млн, отгрузки 30, акб 15\n\n"
            "Без строки YYYY-MM — применится к текущему месяцу.\n"
            "Метрики: выручка, отгрузки, акб, новые, привл."
        )
        return

    period, successes, errors = _parse_monthly_bulk(body)
    if period is None:
        period = datetime.now().strftime("%Y-%m")

    applied: list = []
    for mgr_name, metric_key, value in successes:
        if metric_key in ("revenue", "clients"):
            # Выручку и АКБ /op_report берёт из админки «План ОП» (см. cmd_set_monthly).
            errors.append((f"{mgr_name} {metric_key}={value:,.0f}".replace(',', ' '),
                           "выручка и АКБ – только в админке «План ОП»"))
            continue
        try:
            db._execute(
                "INSERT INTO bot_settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value=%s",
                (f"monthly_target_{period}_{mgr_name}_{metric_key}", str(value), str(value))
            )
            applied.append((mgr_name, metric_key, value))
        except Exception as e:
            errors.append((f"{mgr_name} {metric_key}={value}", f"DB-ошибка: {e}"))

    msg_parts: list = [f"📅 Период: *{period}*"]
    if applied:
        from collections import OrderedDict
        by_mgr: "OrderedDict[str, list]" = OrderedDict()
        for mgr, metric, val in applied:
            by_mgr.setdefault(mgr, []).append((metric, val))
        msg_parts.append(f"✅ Обновлено целей: {len(applied)}")
        for mgr, items in by_mgr.items():
            parts = []
            for metric, val in items:
                label = _WEEKLY_METRIC_LABELS.get(metric, metric)
                num = f"{val:,.0f}".replace(',', ' ')
                parts.append(f"{label} {num}")
            msg_parts.append(f"• {mgr}: {', '.join(parts)}")
    if errors:
        msg_parts.append(f"\n❌ Ошибок: {len(errors)}")
        for ctx_str, err in errors:
            msg_parts.append(f"• {ctx_str} → {err}")
    if not applied and not errors:
        msg_parts.append("Нечего обновлять.")
    await update.message.reply_text('\n'.join(msg_parts), parse_mode="Markdown")


async def cmd_managers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/managers — показать всех зарегистрированных пользователей и их chat_id."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    rows = db._fetchall(
        "SELECT user_id, full_name, is_blocked FROM manager_chats ORDER BY full_name"
    )
    if not rows:
        await update.message.reply_text("❌ Пользователи не найдены.")
        return
    lines = ["👥 *Зарегистрированные пользователи:*\n"]
    for r in rows:
        blocked = " 🚫" if r.get("is_blocked") else ""
        lines.append(f"• {r['full_name']}{blocked}\n  ID: `{r['user_id']}`")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


async def cmd_ms_attributes(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/ms_attributes — показать UUID дополнительных полей контрагентов."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    import aiohttp
    from moysklad import get_headers
    async with aiohttp.ClientSession() as session:
        async with session.get(
            "https://api.moysklad.ru/api/remap/1.2/entity/counterparty/metadata/attributes",
            headers=get_headers()
        ) as r:
            data = await r.json()
    rows = data.get("rows", [])
    lines = ["Дополнительные поля контрагентов:\n"]
    for row in rows:
        lines.append(f"{row.get('name')} — {row.get('id')}")
    await update.message.reply_text("\n".join(lines))


async def cmd_del_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/del_user [user_id] — полностью удалить пользователя из базы."""
    user = update.effective_user
    if not user or user.id != OWNER_CHAT_ID:
        return
    if not context.args:
        await update.message.reply_text("Использование: /del_user [user_id]\nПример: /del_user 1337598287")
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("❌ user_id должен быть числом.")
        return
    try:
        row = db._fetchone("SELECT full_name FROM manager_chats WHERE user_id=%s", (target_id,))
        if not row:
            await update.message.reply_text(f"❌ Пользователь {target_id} не найден в базе.")
            return
        name = row["full_name"]
        db._execute("DELETE FROM manager_chats WHERE user_id=%s", (target_id,))
        await update.message.reply_text(f"✅ Удалён: {name} (ID: {target_id})")
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")


# ─── Telegram Business: приём BusinessConnection (для TG Stories Publisher) ───
async def handle_business_connection(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """
    Ловит подключение/отключение бота в Telegram Business → Chatbots.
    Сохраняет business_connection_id в bot_settings и шлёт алерт собственнику.
    План: plans/2026-05-14-tg-stories-publisher-mvp.md (Фаза 0/1).
    """
    bc = update.business_connection
    if bc is None:
        return

    rights_repr = None
    try:
        if getattr(bc, "rights", None) is not None:
            rights_repr = str(bc.rights.to_dict()) if hasattr(bc.rights, "to_dict") else str(bc.rights)
    except Exception:
        rights_repr = "<unparseable>"

    payload = {
        "id": bc.id,
        "user_chat_id": bc.user_chat_id,
        "user_id": bc.user.id if bc.user else None,
        "is_enabled": bc.is_enabled,
        "rights": rights_repr,
        "date": bc.date.isoformat() if bc.date else None,
    }
    logger.info(f"📣 BusinessConnection update: {payload}")

    try:
        db._execute(
            """INSERT INTO bot_settings (key, value) VALUES (%s, %s)
               ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value""",
            ("business_connection_id_ftb_mob", bc.id if bc.is_enabled else "")
        )
        db._execute(
            """INSERT INTO bot_settings (key, value) VALUES (%s, %s)
               ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value""",
            ("business_connection_payload_ftb_mob", str(payload))
        )
    except Exception as e:
        logger.error(f"Не удалось сохранить business_connection в bot_settings: {e}")

    try:
        status_emoji = "🟢" if bc.is_enabled else "🔴"
        text = (
            f"{status_emoji} Business Connection {'подключён' if bc.is_enabled else 'отключён'}\n"
            f"business_connection_id: {bc.id}\n"
            f"От user: {payload['user_id']}\n"
            f"Права: {rights_repr}"
        )
        await context.bot.send_message(chat_id=OWNER_CHAT_ID, text=text)
    except Exception as e:
        logger.error(f"Не удалось отправить алерт собственнику: {e}")


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Глобальный обработчик исключений PTB.

    До него исключения в хендлерах молча логировались как
    «No error handlers are registered» без трейсбека (наблюдалось 22.07.2026 во
    время шторма Telegram-таймаутов). Теперь: полный трейсбек в лог + при
    сетевом фейле на нажатии кнопки best-effort даём пользователю обратную
    связь, чтобы кнопка не выглядела «мёртвой».
    """
    err = context.error
    logger.error("Необработанное исключение при обработке апдейта", exc_info=err)
    # Сетевой лаг/таймаут при нажатии inline-кнопки — подсказать «нажми ещё раз».
    if isinstance(err, (TimedOut, NetworkError)):
        q = getattr(update, "callback_query", None)
        if q is not None:
            try:
                await q.answer("Telegram лагает, нажми ещё раз", show_alert=False)
            except Exception:
                pass  # если и это упало — сеть совсем легла, молча выходим


TG_CONNECT_RETRIES = 5


class RetryingHTTPXRequest(HTTPXRequest):
    """HTTPXRequest, в котором httpx сам переустанавливает НЕудавшееся соединение.

    Telegram-егресс Amvera из региона Москва_0 периодически отваливается
    (`ConnectError: All connection attempts failed`, инцидент 11.08.2026 —
    дашборд потерял уведомления о претензиях). У бота исходящих отправок больше
    сотни, и обвешивать каждую ретраями смысла нет: `retries` у httpx-транспорта
    лечит ровно этот класс сбоя один раз для всех.

    Важно: httpx повторяет ТОЛЬКО неудачное установление соединения. Запрос,
    который уже ушёл в Telegram, не переотправляется — двойных сообщений не будет.
    """

    def _build_client(self) -> "httpx.AsyncClient":
        import httpx
        kw = dict(self._client_kwargs)
        if kw.get("transport") is None:
            # limits/http-версию отдаём транспорту руками: свой transport
            # отменяет одноимённые аргументы AsyncClient (иначе тихо потеряли бы
            # настроенный пул на 64 соединения).
            kw["transport"] = httpx.AsyncHTTPTransport(
                retries=TG_CONNECT_RETRIES,
                limits=kw.get("limits"),
                http1=kw.get("http1", True),
                http2=kw.get("http2", False),
                proxy=kw.get("proxy"),
            )
        return httpx.AsyncClient(**kw)


class SafeBot(ExtBot):
    """Bot, у которого сломанная Markdown-разметка не съедает сообщение.

    В текст подставляются данные из МойСклад и amoCRM — названия вроде
    «Розничный покупатель*** (Инесса)» или SKU с подчёркиванием. Telegram
    отвечает 400 «Can't parse entities», и одноразовое уведомление пропадает:
    11.08.2026 так потерялись два алерта согласования заказа (в логе
    `check_approval_needed: send to 360092495 failed: Can't parse entities`).
    Отправок с parse_mode="Markdown" в проекте больше 170 — экранировать в каждой
    невозможно, поэтому фолбэк один на всех: то же сообщение без разметки.
    Лучше уведомление без звёздочек, чем никакого."""

    async def send_message(self, *args, **kwargs):
        try:
            return await super().send_message(*args, **kwargs)
        except BadRequest as e:
            # parse_mode позиционным аргументом не передаём нигде — если он не в
            # kwargs, снимать нечего, ошибка идёт наверх как раньше.
            if "parse entities" not in str(e).lower() or not kwargs.get("parse_mode"):
                raise
            kwargs.pop("parse_mode")
            logger.warning("SafeBot: разметка сломана (%s) — отправляю без Markdown", e)
            return await super().send_message(*args, **kwargs)


def _tg_request(**kwargs) -> HTTPXRequest:
    """Транспорт для Bot API с ретраями подключения. Если PTB при обновлении
    переименует внутренности (`_build_client` / `_client_kwargs`) — падаем на
    штатный HTTPXRequest, но громко пишем в лог, чтобы не думать, что ретраи есть."""
    if hasattr(HTTPXRequest, "_build_client") and hasattr(HTTPXRequest, "_client_kwargs"):
        return RetryingHTTPXRequest(**kwargs)
    logger.error("PTB изменил внутренности HTTPXRequest — ретраи подключения к Telegram ОТКЛЮЧЕНЫ")
    return HTTPXRequest(**kwargs)


def main():
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise ValueError("Не задан TELEGRAM_BOT_TOKEN в переменных окружения!")

    # Таймауты httpx подняты против троттлинга Telegram API из региона Amvera
    # Москва_0. Дефолты PTB жёсткие (connect/read/write=5с, pool=1с) — при
    # деградации связи 22.07.2026 это дало шторм `Timed out`/`PoolTimeout` на
    # каждый send/answer: хендлеры отрабатывали, но ответ Telegram висел →
    # кнопки «не реагировали» весь день. Более щедрые таймауты + больший пул
    # сглаживают лаги (не лечат сам троттлинг, но убирают ложные фейлы).
    # Таймауты заданы внутри HTTPXRequest, а не сеттерами билдера: PTB запрещает
    # сочетать .request() с .connect_timeout()/.read_timeout() и т.п. Значения — те же,
    # что стояли сеттерами до 11.08.2026; добавились ретраи подключения.
    bot = SafeBot(
        token=token,
        request=_tg_request(
            connection_pool_size=64,  # дефолт 1; апдейты + scheduler конкурируют за пул
            # Резерв Timeweb, 13.10.2026: часть соединений к api.telegram.org не открывается
            # вовсе (SYN без ответа). С 20 с на попытку ответ на кнопку опаздывал за 15 с
            # окна Telegram («Query is too old», 31 раз за 11–12.10). Нормальное соединение
            # открывается за 0,05 с – 4 с хватает с запасом, остальное добирают ретраи.
            connect_timeout=4.0,
            read_timeout=20.0,
            write_timeout=30.0,       # send_document (PDF-реестры) — с запасом
            pool_timeout=10.0,        # дефолт 1с → PoolTimeout под нагрузкой
        ),
        get_updates_request=_tg_request(
            connection_pool_size=1,
            connect_timeout=4.0,      # то же: долгий connect задерживал приход нажатий
            read_timeout=30.0,
        ),
    )
    app = (
        Application.builder()
        .bot(bot)                     # свой Bot → и токен, и транспорт задаются в нём
        .concurrent_updates(256)      # дефолт PTB = последовательно: медленный МС-колбэк
                                      # (тап по точке маршрута → запросы в МойСклад) блокировал
                                      # очередь, тапы висели и Telegram их переотправлял →
                                      # «кнопка срабатывает с 3–4 раза, бот зависает». Теперь
                                      # апдейты обрабатываются параллельно, до 256 одновременно.
        .build()
    )
    app.add_error_handler(on_error)

    # Восстанавливаем ожидающие идентификации из БД после рестарта
    try:
        pending_rows = db.get_pending_idents()
        for row in pending_rows:
            lk = row["link_key"]
            _pending_links[lk] = {
                "chat_id": row["chat_id"],
                "channel_id": row["channel_id"],
                "wazzup_name": row["wazzup_name"],
                "chat_type": row["chat_type"],
                "link_key": lk,
            }
        if pending_rows:
            logger.info(f"Восстановлено {len(pending_rows)} ожидающих идентификаций из БД")
    except Exception as e:
        logger.warning(f"Не удалось восстановить pending_idents: {e}")

    # ─── Команды выключены (27.08.2026) ─────────────────────────────────────
    # Решение собственника: бот только рассылает согласованные уведомления.
    # Перехват стоит в группе -1, то есть срабатывает раньше всех остальных
    # handler'ов и прерывает обработку (ApplicationHandlerStop). Так не нужно
    # снимать полсотни регистраций по одной: включение обратно — снятие блока.
    # Исключения — /start (им сотрудник регистрирует chat_id, без этого пуши
    # до него не дойдут) и рабочие инструменты развозки: это не «ответы
    # ассистента», без них встаёт логистика.
    #
    # 28.08.2026: в первый же день после блока логист не смог собрать развозку —
    # перехват съел весь логистический контур, а не только ответы ассистента.
    # Возвращены целиком: сборка и подтверждение маршрутов, реестр/листы склада,
    # ход развоза, превью статусов отгрузки. Права внутри самих команд остались
    # (route_dispatch._allowed, route_registry._allowed, delivery_statuses) —
    # логист, водители и владелец; постороннему команда ответит отказом.
    # Кириллические алиасы обязательны: у логиста в ходу именно они.
    ALLOWED_COMMANDS = {
        "/day_plan",  # ежедневный план Белова – просмотр собственником
        "/start",
        # собственник: ключ агента Руслана (фильтр по id – в ads_gate)
        "/ads_gate",
        # водитель
        "/reis", "/рейс", "/shipmentlist", "/лист",
        # логист: маршруты на подтверждение, реестр, листы склада, ход, статусы
        "/routes", "/маршруты",
        # аварийная раскладка без Логистики (09.09.2026): без неё в закрытом
        # Wialon логист вообще не может собрать маршрут — команда обязана жить.
        "/dispatch", "/раскладка",
        # дашборд развозки (автораспределение по машинам, 01.10.2026): личная ссылка
        "/razvozka", "/развозка",
        "/registry", "/реестр",
        "/sklad", "/склад",
        "/progress", "/ход",
        "/statuses", "/статусы",
        # владелец: проверка контрагента перед отгрузкой (внутри owner_only-гейт)
        "/svetofor", "/svetofor_batch",
        # владелец: должники, которые дольше всех не платят (owner_only внутри)
        "/pdz_nopay",
        # владелец: опрос менеджеров по образцам и сводка (owner-гейт внутри)
        "/samples_ask", "/samples_summary",
        # владелец: калькулятор себестоимости ГП (owner-гейт внутри, 12.12.2026)
        "/cost", "/себес",
    }

    async def _commands_disabled(update: Update, context: ContextTypes.DEFAULT_TYPE):
        msg = update.effective_message
        if not msg or not msg.text:
            return
        cmd = msg.text.split(maxsplit=1)[0].split("@")[0].lower()
        if cmd in ALLOWED_COMMANDS:
            return
        if msg.chat_id == (msg.from_user.id if msg.from_user else 0):
            await msg.reply_text(BOT_NOTIFY_ONLY_MSG)
        raise ApplicationHandlerStop

    # Фильтр по «/» в начале, а не filters.COMMAND: Telegram размечает как
    # bot_command только латиницу, а в боте есть кириллические входы
    # (/задача, /поставить, /отмена, /дебиторка) — через COMMAND они бы
    # проскочили мимо перехвата.
    app.add_handler(MessageHandler(filters.Regex(r"^/"), _commands_disabled), group=-1)

    # Telegram Business: подключение бота к бизнес-аккаунту (Stories Publisher)
    app.add_handler(BusinessConnectionHandler(handle_business_connection))

    # ─── Канал «Мониторинг» — закупочные прайсы поставщиков ─────────────────
    # Регистрируем ДО любых других handler'ов на channel_post, чтобы whitelist
    # по chat_id отработал первым. В функции стоит ранний return, если чат не наш.
    app.add_handler(MessageHandler(
        filters.UpdateType.CHANNEL_POST | filters.UpdateType.EDITED_CHANNEL_POST,
        handle_market_intel_post,
    ))

    # Команды
    app.add_handler(CommandHandler("op_report", leads_only(cmd_op_report)))
    app.add_handler(CommandHandler("test_group", cmd_test_group))
    app.add_handler(CommandHandler("test_fact", cmd_test_fact))
    app.add_handler(CommandHandler("refresh_history", cmd_refresh_history))
    app.add_handler(CommandHandler("reissue_contract", leads_only(cmd_reissue_contract)))
    app.add_handler(CommandHandler("refresh_contract", leads_only(cmd_refresh_contract)))
    app.add_handler(CommandHandler("refresh_cache", cmd_refresh_cache))
    app.add_handler(CommandHandler("web_report", cmd_web_report))
    app.add_handler(CommandHandler("lost_clients", cmd_lost_clients))
    app.add_handler(CommandHandler("new_clients", cmd_new_clients))
    app.add_handler(CommandHandler("test_publink", cmd_test_publink))
    app.add_handler(CommandHandler("unlink", cmd_unlink))
    app.add_handler(CommandHandler("relink", cmd_relink))
    app.add_handler(CommandHandler("sync_managers", cmd_sync_managers))
    app.add_handler(CommandHandler("managers", cmd_managers))
    app.add_handler(CommandHandler("search_msg", cmd_search_msg))
    app.add_handler(CommandHandler("aging", leads_only(cmd_aging)))
    app.add_handler(CommandHandler("block", cmd_block_user))
    app.add_handler(CommandHandler("unblock", cmd_unblock_user))
    app.add_handler(CommandHandler("del_user", cmd_del_user))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("usermenu", cmd_user_menu))
    app.add_handler(CallbackQueryHandler(handle_user_menu_callback, pattern="^user_"))
    app.add_handler(CallbackQueryHandler(handle_request_callback, pattern="^req_"))
    app.add_handler(CommandHandler("menu", cmd_menu))
    app.add_handler(CallbackQueryHandler(handle_menu_callback, pattern="^menu_"))
    app.add_handler(CommandHandler("mychatid", cmd_mychatid))
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("clearwazzup", owner_only(cmd_clear_wazzup)))
    app.add_handler(CommandHandler("wazzup_enrich", owner_only(cmd_wazzup_enrich)))
    app.add_handler(CommandHandler("wazzup_export", owner_only(cmd_wazzup_export)))
    app.add_handler(CommandHandler("wazzup_reset", owner_only(cmd_wazzup_reset)))
    app.add_handler(CommandHandler("wazzup_channels", owner_only(cmd_wazzup_channels)))
    app.add_handler(CommandHandler("wazzup_setup", owner_only(cmd_wazzup_setup)))
    app.add_handler(CommandHandler("test", owner_only(cmd_test)))
    app.add_handler(MessageHandler(filters.StatusUpdate.MESSAGE_AUTO_DELETE_TIMER_CHANGED, handle_message))
    app.add_handler(CommandHandler("report", leads_only(cmd_report)))
    app.add_handler(CommandHandler("price", leads_only(cmd_price)))
    app.add_handler(CommandHandler("contact", leads_only(cmd_contact)))
    app.add_handler(CommandHandler("memory", owner_only(cmd_memory)))
    app.add_handler(CommandHandler("remember", owner_only(cmd_remember)))
    app.add_handler(CommandHandler("add_webhook", owner_only(cmd_add_webhook)))
    # ── Заглушки для старых ПДЗ-команд (Фаза 1: чистка старой механики) ──
    # Команды отключены, новая механика дебиторки описывается в группе ОП.
    app.add_handler(CommandHandler("pdz", cmd_pdz_disabled))
    app.add_handler(CommandHandler("pdz_results", cmd_pdz_disabled))
    app.add_handler(CommandHandler("pdz_test", cmd_pdz_disabled))
    app.add_handler(CommandHandler("pdz_evening", cmd_pdz_disabled))
    app.add_handler(CommandHandler("debtors", cmd_pdz_disabled))
    app.add_handler(CommandHandler("debts", cmd_pdz_disabled))
    app.add_handler(MessageHandler(
        filters.Regex(r"^/дебиторка(@\w+)?(\s|$)"),
        cmd_pdz_disabled,
    ))
    # Диагностика Фазы 2 ПДЗ-автоматики (только собственник).
    app.add_handler(CommandHandler("pdz_snapshot_test", cmd_pdz_snapshot_test))
    app.add_handler(CommandHandler("pdz_token_check", cmd_pdz_token_check))
    # Диагностика Фазы 3 (только собственник).
    app.add_handler(CommandHandler("pdz_events_test", cmd_pdz_events_test))
    app.add_handler(CommandHandler("pdz_overdue_test", cmd_pdz_overdue_test))
    # Диагностика Фазы 4: TG-дайджесты менеджерам + пинг собственнику.
    app.add_handler(CommandHandler("pdz_send_digests_test", cmd_pdz_send_digests_test))
    app.add_handler(CommandHandler("pdz_send_digests_test_now", cmd_pdz_send_digests_test_now))
    app.add_handler(CommandHandler("pdz_send_owner_pending_test", cmd_pdz_send_owner_pending_test))
    # Фаза 4.5: топ-30 клиентов по срывам обещаний за 90 дней (только собственник).
    app.add_handler(CommandHandler("pdz_nopay", cmd_pdz_nopay))
    # ПДЗ Фаза 6 — управление стоп-флагами (только OWNER_CHAT_ID).
    app.add_handler(CommandHandler("snimi_stop", cmd_snimi_stop))
    app.add_handler(CommandHandler("list_stops", cmd_list_stops))
    # Фаза 5: HTML-отчёт «Дебиторка» — ручной запуск регенерации (только собственник).
    app.add_handler(CommandHandler("pdz_html", cmd_pdz_html))
    app.add_handler(CommandHandler("set_attestation", cmd_set_attestation))
    app.add_handler(CommandHandler("attestation_cta", cmd_attestation_cta))
    app.add_handler(CommandHandler("set_weekly", cmd_set_weekly))
    app.add_handler(CommandHandler("set_weekly_bulk", cmd_set_weekly_bulk))
    app.add_handler(CommandHandler("set_monthly", cmd_set_monthly))
    app.add_handler(CommandHandler("set_monthly_bulk", cmd_set_monthly_bulk))
    app.add_handler(CommandHandler("reset_agreed", cmd_reset_agreed))
    app.add_handler(CommandHandler("ms_attributes", cmd_ms_attributes))
    app.add_handler(CommandHandler("notifier_status", cmd_notifier_status))
    app.add_handler(CommandHandler("direct_report", cmd_direct_report))
    app.add_handler(CommandHandler("svetofor", cmd_svetofor))
    app.add_handler(CommandHandler("control_list", cmd_control_list))
    app.add_handler(CommandHandler("control_add", cmd_control_add))
    app.add_handler(CommandHandler("control_del", cmd_control_del))
    app.add_handler(CommandHandler("control_now", cmd_control_now))
    app.add_handler(CommandHandler("svetofor_batch", cmd_svetofor_batch))
    app.add_handler(CommandHandler("digest_today", cmd_digest_today))
    app.add_handler(CommandHandler("fishki_remind_dry", cmd_fishki_remind_dry))
    app.add_handler(CommandHandler("fishki_remind_send", cmd_fishki_remind_send))
    app.add_handler(CommandHandler("fishki_remind_stop", cmd_fishki_remind_stop))
    # План 2026-05-20-автоподстановка-исходной-даты-оплаты, Фазы 2-3
    app.add_handler(CommandHandler("payment_planned_autofill_test", cmd_payment_planned_autofill_test))
    app.add_handler(CommandHandler("payment_planned_history", cmd_payment_planned_history))
    app.add_handler(CallbackQueryHandler(handle_price_callback, pattern="^(price_|pdz_)"))
    app.add_handler(CallbackQueryHandler(handle_approval_callback, pattern="^appr_"))
    from processing_svetofor import handle_svetofor_callback
    app.add_handler(CallbackQueryHandler(handle_svetofor_callback, pattern="^svf:"))
    from supply_svetofor import handle_supply_approval_callback, handle_supply_info_callback
    app.add_handler(CallbackQueryHandler(handle_supply_approval_callback, pattern="^sappr:"))
    app.add_handler(CallbackQueryHandler(handle_supply_info_callback, pattern="^sinfo:"))
    from supply_svetofor import handle_chz_callback
    app.add_handler(CallbackQueryHandler(handle_chz_callback, pattern="^chz:"))
    app.add_handler(CallbackQueryHandler(handle_doc_approval_callback, pattern="^doc_(approve|reject):"))
    app.add_handler(CallbackQueryHandler(handle_claim_callback,
                                         pattern="^mclaim_(resolved|fix|finance|ack|accept|decline|approve|counter):"))
    # Ценовое согласование из дашборда менеджера (quiz-game) – светофор «ЗАПРОС ЦЕНЫ»
    from price_requests import handle_price_request_callback
    app.add_handler(CallbackQueryHandler(handle_price_request_callback, pattern="^preq_(ok|other|all|done|at):"))
    app.add_handler(CallbackQueryHandler(handle_wazzup_link_callback, pattern="^(wazzup_link|wazzup_role|wazzup_pick|wazzup_seg|wazzup_mgr|wazzup_mailing|wazzup_later)"))
    app.add_handler(CallbackQueryHandler(handle_wazzup_ignore_callback, pattern="^wazzup_ignore"))

    # ─── Wazzup classifier — кнопки на TG-алертах запроса по номенклатуре ──
    async def handle_wzc_callback(update, context):
        q = update.callback_query
        await q.answer()
        try:
            _, action, message_id = q.data.split(":", 2)
        except ValueError:
            return
        if action == "ctl":
            # «🔎 Контроль» отключён 06.10.2026 (собственник: вкладка «Контроль» больше
            # не нужна). Кнопка осталась только на старых карточках в чате.
            await q.edit_message_text(q.message.text + "\n\n🔎 Контроль отключён.", parse_mode=None)
            return
        if action == "our":
            # «🐟 Наш ас-т» = это наш ассортимент, ничего делать не нужно —
            # просто отбрасываем (как «Ложный») и удаляем сообщение из бота.
            # Классификатор сработал верно → feedback='confirmed' для re-train.
            db._execute(
                """UPDATE procurement.assortment_requests
                   SET status='dismissed', status_changed_at=NOW(),
                       status_changed_by=%s
                   WHERE wazzup_message_id = %s""",
                (q.from_user.full_name or "owner", message_id),
            )
            db._execute(
                """UPDATE wazzup_classifications
                   SET feedback = 'confirmed'
                   WHERE message_id = %s""",
                (message_id,),
            )
            try:
                await q.message.delete()
            except Exception:
                await q.edit_message_text(
                    q.message.text + "\n\n🐟 Наш ассортимент — отброшено.",
                    parse_mode=None,
                )
            return
        if action == "fp":
            # Ложно-позитивный → пишем feedback для re-train и удаляем сообщение.
            db._execute(
                """UPDATE wazzup_classifications
                   SET feedback = 'false_positive'
                   WHERE message_id = %s""",
                (message_id,),
            )
            try:
                await q.message.delete()
            except Exception:
                await q.edit_message_text(
                    q.message.text + "\n\n👎 Помечено как ложный — пойдёт в re-train.",
                    parse_mode=None,
                )
        elif action in ("ok", "req"):
            # «✅ В работу» = подтверждение классификатора + создание заявки
            # закупщику в одном клике. `req` — legacy-алиас для старых сообщений
            # в чате (до 2026-06-18 кнопка была отдельной). См. план
            # plans/2026-06-18-wzc-merge-ok-req.md.
            #
            # Идемпотентность: assortment_requests.status='converted' блокирует
            # повторное создание; на повторный клик показываем номер существующей.
            db._execute(
                """UPDATE wazzup_classifications
                   SET feedback = 'confirmed'
                   WHERE message_id = %s""",
                (message_id,),
            )
            try:
                ar = db._fetchone(
                    """SELECT id, chat_id, contact_name, raw_text, species_normalized,
                              sku_or_description, urgency, llm_confidence, status,
                              converted_request_id
                       FROM procurement.assortment_requests
                       WHERE wazzup_message_id = %s""",
                    (message_id,),
                )
                if not ar:
                    await q.edit_message_text(
                        q.message.text + "\n\n⚠️ Запрос не найден в sink.",
                        parse_mode=None,
                    )
                    return
                if ar["status"] == "converted":
                    rid = ar["converted_request_id"]
                    await q.edit_message_text(
                        q.message.text + f"\n\n📋 Уже создана заявка #{rid}.",
                        parse_mode=None,
                    )
                    return
                row = db._fetchone(
                    """INSERT INTO procurement.requests
                       (created_by_tg, created_by_name, raw_text,
                        species, llm_confidence, client_name, status, comment)
                       VALUES (%s,%s,%s,%s,%s,%s,'новая',%s)
                       RETURNING request_id""",
                    (
                        q.from_user.id,
                        q.from_user.full_name or "owner",
                        ar["raw_text"],
                        ar["species_normalized"],
                        ar["llm_confidence"],
                        ar["contact_name"],
                        f"Авто из Wazzup-классификатора. {ar['sku_or_description'] or ''}",
                    ),
                )
                rid = row["request_id"]
                db._execute(
                    """UPDATE procurement.assortment_requests
                       SET status='converted', converted_request_id=%s,
                           status_changed_at=NOW(), status_changed_by=%s
                       WHERE id=%s""",
                    (rid, q.from_user.full_name or "owner", ar["id"]),
                )
                db._execute(
                    """INSERT INTO procurement.request_events
                       (request_id, actor, event_type, payload)
                       VALUES (%s, %s, 'created_from_wazzup', %s::jsonb)""",
                    (
                        rid, q.from_user.full_name or "owner",
                        f'{{"assortment_request_id": {ar["id"]}, "source": "wazzup_classifier"}}',
                    ),
                )
                # TG-уведомление закупщику о поступлении новой заявки (без кнопок,
                # просто уведомление). Роутинг по виду как в манагер-флоу:
                # классифицированная → ответственному, неопределённая → обоим+Виктору.
                # Раньше Wazzup-путь создавал заявку молча («увидит в дашборде»).
                try:
                    from request_handler import (
                        route_request, ASSIGNEE_TG, UNCLASSIFIED_NOTIFY_TG,
                    )
                    owner = route_request(ar["species_normalized"])
                    buyer_chats = (list(UNCLASSIFIED_NOTIFY_TG) if owner is None
                                   else [ASSIGNEE_TG.get(owner)])
                    buyer_chats = [c for c in buyer_chats if c]
                    base_url = os.getenv(
                        "PROCUREMENT_APP_URL",
                        "https://f2b-procurement-victor03.amvera.io",
                    )
                    species_disp = ar["species_normalized"] or "вид не определён"
                    client_disp = f"\nКлиент: {ar['contact_name']}" if ar["contact_name"] else ""
                    snippet = (ar["raw_text"] or "").strip()
                    if len(snippet) > 300:
                        snippet = snippet[:300] + "…"
                    notif_text = (
                        f"🆕 Новая заявка №{rid} ({species_disp})"
                        f"{client_disp}\n\n"
                        f"{snippet}\n\n"
                        f"Открыть: {base_url}/requests/{rid}"
                    )
                    for chat_id in buyer_chats:
                        try:
                            await context.bot.send_message(
                                chat_id=chat_id, text=notif_text,
                                disable_web_page_preview=True,
                            )
                        except Exception as e:
                            logger.error(f"wzc buyer notify {chat_id} failed: {e}")
                except Exception as e:
                    logger.error(f"wzc buyer notification block failed: {e}")
                await q.edit_message_text(
                    q.message.text + f"\n\n✅ Заявка #{rid} создана, закупщик уведомлён.",
                    parse_mode=None,
                )
            except Exception as e:
                logger.error(f"handle_wzc_callback ok: {e}", exc_info=True)
                await q.edit_message_text(
                    q.message.text + f"\n\n⚠️ Ошибка создания заявки: {type(e).__name__}",
                    parse_mode=None,
                )

    app.add_handler(CallbackQueryHandler(handle_wzc_callback, pattern="^wzc:"))
    # Сверка «Наш ас-т» за месяц (только собственник) — Фаза B плана 2026-07-01.

    # ─── DashaMail weekly: «Запланировать» из cron-уведомления ──────────────
    async def handle_dashamail_callback(update, context):
        q = update.callback_query
        await q.answer()
        if not q.from_user or q.from_user.id != OWNER_CHAT_ID:
            await q.answer("⛔ Только для руководителя.", show_alert=True)
            return
        try:
            _, action, cid_str = q.data.split(":", 2)
            cid = int(cid_str)
        except Exception:
            await q.edit_message_text(q.message.text + "\n\n⚠️ Неверный callback_data")
            return
        if action != "schedule":
            return
        from dashamail_scheduler import schedule_campaign
        await q.edit_message_text(q.message.text + f"\n\n⏳ Планирую CID={cid}…")
        try:
            res = await asyncio.to_thread(schedule_campaign, cid)
        except Exception as e:
            logger.error(f"dashamail schedule_campaign exception: {e}", exc_info=True)
            await q.edit_message_text(q.message.text + f"\n\n❌ Исключение: {type(e).__name__}: {e}")
            return
        if res.get("ok"):
            await q.edit_message_text(
                q.message.text + f"\n\n✅ Запланировано на {res['scheduled_at']}"
            )
        else:
            await q.edit_message_text(
                q.message.text + (
                    f"\n\n⚠️ Не удалось запланировать: {res.get('err')}"
                    f"\nДобей вручную: {res.get('wizard_url')}"
                )
            )

    app.add_handler(CallbackQueryHandler(handle_dashamail_callback, pattern="^dashamail:"))

    # ─── Покрытие ГП на завтра: Маланчук нажал «Решено» (доработка №15) ──────
    async def handle_gp_coverage_resolved(update, context):
        """Кнопка «Решено» под «ГП не покрыта» и «На контроле» под предварительной сверкой 16:00. Повторы шлёт f2b-production
        (chilled_coverage), он перестаёт, увидев эту метку в production.app_settings."""
        q = update.callback_query
        if not q.from_user or q.from_user.id not in (OWNER_CHAT_ID, PARTNER_CHAT_ID):
            await q.answer("⛔ Только для руководителя.", show_alert=True)
            return
        token = q.data.split(":", 1)[1]
        try:
            db._execute(
                "INSERT INTO production.app_settings (key, value, updated_at) "
                "VALUES ('chilled_cov_resolved', %s, now()) "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
                (token,),
            )
        except Exception as exc:
            logger.exception("покрытие ГП: не записал «Решено»")
            await q.answer(f"Не записал: {exc}", show_alert=True)
            return
        ctl = q.data.startswith("chctl:")
        await q.answer("Взято на контроль, повторов больше не будет" if ctl else "Принято, повторов больше не будет")
        try:
            await q.edit_message_reply_markup(InlineKeyboardMarkup(
                [[InlineKeyboardButton("На контроле – принято" if ctl else "Решено – принято",
                                       callback_data="chcov:done")]]))
        except Exception:
            pass

    app.add_handler(CallbackQueryHandler(handle_gp_coverage_resolved, pattern=r"^(chcov|chctl):\d{12}$"))

    # ─── Патруль камер: выбор пункта для публикации ──────────────────────────
    async def handle_patrol_callback(update, context):
        """Кнопка «Публикуем N» под кадром патруля.

        Бот только записывает выбор: кадр, отрисовку и публикацию в САНКОНТРОЛЬ
        делает f2b-production (модуль cctv_patrol), он же следит за таблицей.
        """
        q = update.callback_query
        if not q.from_user or q.from_user.id != OWNER_CHAT_ID:
            await q.answer("⛔ Только для руководителя.", show_alert=True)
            return
        try:
            _, pid_str, choice_str = q.data.split(":", 2)
            pid, choice = int(pid_str), int(choice_str)
        except Exception:
            await q.answer("Не разобрал кнопку")
            return
        try:
            db._execute(
                "UPDATE production.cctv_patrol SET chosen = %s, chosen_at = now() "
                "WHERE id = %s AND chosen IS NULL",
                (choice, pid),
            )
        except Exception as exc:
            logger.exception("патруль: не записал выбор")
            await q.answer(f"Не записал выбор: {exc}", show_alert=True)
            return
        await q.answer("Ничего не публикуем" if choice == 0 else f"Публикую пункт {choice}")

    app.add_handler(CallbackQueryHandler(handle_patrol_callback, pattern=r"^patrol:\d+:\d+$"))

    async def handle_patrol_comment_callback(update, context):
        """Кнопка «Комментарий» под кадром патруля: ждём от собственника текст поправки."""
        q = update.callback_query
        if not q.from_user or q.from_user.id != OWNER_CHAT_ID:
            await q.answer("⛔ Только для руководителя.", show_alert=True)
            return
        pid = int(q.data.split(":", 1)[1])
        _pending_patrol_comment[q.from_user.id] = pid
        await q.answer()
        await q.message.reply_text(
            "Напишите одним сообщением, что агент определил не так и как надо было. "
            "Учту в следующих разборах.")

    app.add_handler(CallbackQueryHandler(handle_patrol_comment_callback, pattern=r"^patrolc:\d+$"))

    # ─── Образцы: итог менеджера по кнопке (план 2026-12-03-обратная-связь-по-образцам) ───
    import samples_feedback as _smp
    app.add_handler(CallbackQueryHandler(_smp.on_button, pattern=r"^smp:[otnx]:[0-9a-f-]{36}$"))

    async def cmd_samples_ask(update, context):
        if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
            return
        arg = context.args[0] if context.args else None
        try:
            y, m = _smp.parse_period(arg)
            st = await _smp.ask_month(context.bot, OWNER_CHAT_ID, y, m)
        except Exception as exc:
            logger.exception("samples_ask")
            await update.message.reply_text(f"Не получилось: {exc}")
            return
        await update.message.reply_text(
            f"Образцы {m:02d}.{y}: найдено {st['found']}, отправлено {st['sent']} "
            f"(из них вам {st['to_owner']}), ошибок {st['failed']}.")

    async def cmd_samples_summary(update, context):
        if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
            return
        y, m = _smp.parse_period(context.args[0] if context.args else None)
        await update.message.reply_text(_smp.summary_text(f"{y}-{m:02d}"), parse_mode="HTML")

    app.add_handler(CommandHandler("samples_ask", cmd_samples_ask))
    app.add_handler(CommandHandler("samples_summary", cmd_samples_summary))

    # ─── Калькулятор себестоимости ГП (план 2026-12-12-калькулятор-себестоимости-в-боте) ───
    import cost_calc as _cc
    _cc.register(app, OWNER_CHAT_ID)

    # ─── Алармы amoCRM ───────────────────────────────────────────────────────
    app.add_handler(CommandHandler("myamoid", leads_only(lambda u, c: cmd_myamoid(u, c, db))))
    app.add_handler(CommandHandler("amo_setup", cmd_amo_setup))
    app.add_handler(CallbackQueryHandler(
        lambda u, c: handle_take_callback(u.callback_query, db),
        pattern="^amo_alarm_take\\|"
    ))
    app.add_handler(CallbackQueryHandler(
        lambda u, c: handle_amo_link_callback(u.callback_query, db),
        pattern="^amo_link\\|"
    ))
    # ─── /needs_review: подтверждение needs-review лотов (план 2026-05-28 Под-фаза 2) ──
    from needs_review_handler import cmd_needs_review, cb_needs_review

    async def _nr_guard_and_cmd(u, c):
        if not u.effective_user or u.effective_user.id != OWNER_CHAT_ID:
            await u.message.reply_text("⛔ Команда доступна только владельцу (bench-режим).")
            return
        await cmd_needs_review(u, c, db)

    async def _nr_guard_and_cb(u, c):
        if not u.callback_query or not u.callback_query.from_user \
                or u.callback_query.from_user.id != OWNER_CHAT_ID:
            await u.callback_query.answer("⛔ Нет доступа.", show_alert=True)
            return
        await cb_needs_review(u, c, db)

    app.add_handler(CommandHandler("needs_review", _nr_guard_and_cmd))
    app.add_handler(CallbackQueryHandler(_nr_guard_and_cb, pattern=r"^nr_"))
    # ─── Чеклист водителя (/рейс) — план 2026-07-14 ──────────────────────────
    # Регистрируем ДО catch-all handle_message, чтобы текст/фото претензии
    # ловились активным фильтром, а не общим обработчиком.
    try:
        import driver_checklist
        driver_checklist.register(app, db)
        try:
            import client_returns
            client_returns.register(app, db)
        except Exception as e:
            logger.exception(f"client_returns.register упал: {e}")
    except Exception as e:
        logger.exception(f"driver_checklist.register упал: {e}")
    # Контроль производства: замеры температуры по расписанию в группе.
    # План: 2026-08-25-сбор-ручных-замеров-температуры-в-тг (репо «второй мозг»).
    # С 05.11.2026 замеры температуры в боте выключены (собственник): тузлук и сырьё на разделке
    # пишутся на карте цеха, в протокол идут оттуда. Модуль production_control не подключаем.
    # Недельные протоколы: «Опубликовать» / «Доработка» в личке собственника.
    # План: 2026-09-21-протоколы-на-утверждение-собственнику (репо «второй мозг»).
    try:
        import protocol_approval
        protocol_approval.register(app, db)
    except Exception as e:
        logger.exception(f"protocol_approval.register упал: {e}")
    # Уборка (07.10.2026): нажал кнопку в личке собственника, обработчик снял
    # кнопки – сообщение удаляется, висят только необработанные.
    try:
        import button_cleanup
        button_cleanup.register(app, OWNER_CHAT_ID)
    except Exception as e:
        logger.exception(f"button_cleanup.register упал: {e}")
    # Аварийный протокол (18.11.2026): «авария» от собственника → всё на офисную коробочку
    try:
        import alarm_failover
        alarm_failover.register(app, OWNER_CHAT_ID)
    except Exception as e:
        logger.exception(f"alarm_failover.register упал: {e}")
    # Накопитель доработок (07.10.2026): «ДОРАБОТКА …» от собственника в личке →
    # таблица dev_backlog, разбирает сессия Claude (скилл f2b-dorabotka).
    try:
        import dev_backlog
        dev_backlog.register(app, db, OWNER_CHAT_ID)
    except Exception as e:
        logger.exception(f"dev_backlog.register упал: {e}")
    # Сверка пломб по фото в группе «F2B СКЛАД» (доработка №56, 11.12.2026).
    try:
        import seal_watch
        seal_watch.register(app, db)
    except Exception as e:
        logger.exception(f"seal_watch.register упал: {e}")
    # Ежедневный план работы Белова в 09:00 (пока вслепую – собственнику), 15.12.2026.
    try:
        import manager_day_plan
        manager_day_plan.register(app, db, OWNER_CHAT_ID)
    except Exception as e:
        logger.exception(f"manager_day_plan.register упал: {e}")
    # Согласия с форм сайта в карточку amo и журнал (21.12.2026).
    try:
        import site_consent
        site_consent.register(app, db)
    except Exception as e:
        logger.exception(f"site_consent.register упал: {e}")
    try:
        import site_lead
        site_lead.register(app, db)
    except Exception as e:
        logger.exception(f"site_lead.register упал: {e}")
    # Посредник для ИИ-агента Руслана: реклама и обезличенные лиды (доработка №55).
    try:
        import ads_gate
        ads_gate.register(app, db, OWNER_CHAT_ID)
    except Exception as e:
        logger.exception(f"ads_gate.register упал: {e}")
    # Сторис-студия: фото/видео собственника в личке → очередь сторис (ДО catch-all
    # handle_message). Включается ключом bot_settings.stories_studio_enabled = '1'.
    # План: 2026-09-22-сторис-студия-в-боте (репо «второй мозг»).
    try:
        import stories_studio
        stories_studio.register(app, db)
    except Exception as e:
        logger.exception(f"stories_studio.register упал: {e}")
    # Акционные объявления по вторникам (17.11.2026): ОПТ 2 + HoReCa 4 карточки собственнику,
    # кнопки «Другая цена / Другая / Другое фото / Опубликовать» → каналы opt / horeca.
    # План: 2026-11-17-акционные-объявления-по-вторникам (репо «второй мозг»).
    try:
        import weekly_promo
        weekly_promo.register(app, db)
    except Exception as e:
        logger.exception(f"weekly_promo.register упал: {e}")
    try:
        import route_registry
        route_registry.register(app)
    except Exception as e:
        logger.exception(f"route_registry.register упал: {e}")
    try:
        import route_dispatch
        route_dispatch.register(app, db)
    except Exception as e:
        logger.exception(f"route_dispatch.register упал: {e}")
    try:
        import manual_route
        manual_route.register(app, db)
    except Exception as e:
        logger.exception(f"manual_route.register упал: {e}")
    try:
        import dispatch_link
        dispatch_link.register(app)
    except Exception as e:
        logger.exception(f"dispatch_link.register упал: {e}")
    try:
        import delivery_statuses
        delivery_statuses.register(app, db)
    except Exception as e:
        logger.exception(f"delivery_statuses.register упал: {e}")
    try:
        import razvozka_evening
        razvozka_evening.register(app, db)
    except Exception as e:
        logger.exception(f"razvozka_evening.register упал: {e}")
    try:
        import logi_morning_check
        logi_morning_check.register(db)
    except Exception as e:
        logger.exception(f"logi_morning_check.register упал: {e}")
    try:
        import delivery_window_check
        delivery_window_check.ensure_schema(db)
    except Exception as e:
        logger.exception(f"delivery_window_check.ensure_schema отложено (БД не готова?): {e}")

    app.add_handler(MessageHandler(filters.UpdateType.CHANNEL_POSTS, handle_channel_post))
    app.add_handler(MessageHandler(filters.ALL & ~filters.UpdateType.CHANNEL_POSTS, handle_message))

    # Планировщик — НЕ здесь. setup_scheduler() поднимает AsyncIOScheduler, а он
    # на старте цепляется к текущему event loop. main() синхронная и выполняется
    # ДО asyncio.run(run_all()), поэтому scheduler привязывался к петле, которая
    # никогда не крутится: джобы логировались как «Added job», но «Running job»
    # не наступало никогда (подтверждено логами 29.07-03.08.2026 — ни одного
    # исполнения morning_summary, ПДЗ-дайджесты жили только на catch-up при
    # рестарте контейнера, воскресное FISHки-напоминание 02.08 не ушло).
    # Отсюда же росла легенда «AsyncIOScheduler на Amvera теряет interval-тики» —
    # он не терял, он вообще не работал. Вызов перенесён в run_all().

    # Алерт собственнику при приближении к авто-блоку JSON API МС.
    # Инциденты 29.05 и 01.06.2026: МС блокирует при >200 ответов 429/мин или
    # >400 ответов 429/час. Шлём TG-алерт заранее (порог 50/мин или 100/час).
    try:
        from moysklad import set_429_alert_callback

        async def _ms_429_owner_alert(cnt_min: int, cnt_hour: int):
            text = (
                f"⚠️ МС API: 429-шторм\n"
                f"• {cnt_min}/мин (авто-блок при 200)\n"
                f"• {cnt_hour}/час (авто-блок при 400)\n\n"
                f"Бот сам ушёл в long-sleep 30 с после каждой 429. "
                f"Если шторм не утихнет — поможет рестарт бота или временно "
                f"остановить тяжёлые отчёты."
            )
            try:
                await app.bot.send_message(chat_id=OWNER_CHAT_ID, text=text)
            except Exception as _e:
                logger.warning(f"_ms_429_owner_alert send_message: {_e}")

        set_429_alert_callback(_ms_429_owner_alert)
        logger.info("✅ МС 429-алерт собственнику зарегистрирован")
    except Exception as _e:
        logger.warning(f"Не удалось зарегистрировать MS 429-алерт: {_e}")

    async def retry_pending_idents(context):
        """Каждый час проверяем отложенные идентификации и повторяем запрос."""
        try:
            rows = db.get_retry_idents()
            if not rows:
                return
            # Карточки идентификации отключены (собственник, 2026-07-17) — не пересылаем.
            group_chat_id = 0
            if not group_chat_id:
                return
            import uuid as _uuid3
            for row in rows:
                old_link_key = row["link_key"]
                chat_id_val = row["chat_id"]
                channel_id_val = row.get("channel_id", "")
                wazzup_name = row.get("wazzup_name", "")
                chat_type = row.get("chat_type", "telegram")

                # Создаём новый link_key
                link_key = str(_uuid3.uuid4())[:8]
                _pending_links[link_key] = {
                    "chat_id": chat_id_val,
                    "channel_id": channel_id_val,
                    "wazzup_name": wazzup_name,
                    "chat_type": chat_type,
                }
                db.save_pending_link(link_key, chat_id_val, channel_id_val, wazzup_name, chat_type)
                db.delete_pending_ident(old_link_key)

                CHANNEL_NAMES = {"telegram": "Telegram", "tgapi": "Telegram", "max": "Max", "whatsapp": "WhatsApp"}
                channel_label = CHANNEL_NAMES.get(chat_type, chat_type)
                keyboard = InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("✅ Для рассылок", callback_data=f"wazzup_mailing|{link_key}"),
                        InlineKeyboardButton("👤 Просто контакт", callback_data=f"wazzup_link|{link_key}"),
                    ],
                    [
                        InlineKeyboardButton("⏰ Привязать позже", callback_data=f"wazzup_later|{link_key}"),
                    ]
                ])
                await context.bot.send_message(
                    chat_id=group_chat_id,
                    text=(
                        f"🔔 *Напоминание — {channel_label}*\n\n"
                        f"👤 *{wazzup_name}* ещё не привязан к компании.\n\n"
                        f"Этот контакт для рассылок при согласовании заказов?"
                    ),
                    parse_mode="Markdown",
                    reply_markup=keyboard,
                )
                logger.info(f"retry_pending_idents: повторный запрос для {wazzup_name} ({chat_id_val})")
        except Exception as e:
            logger.error(f"retry_pending_idents: {e}", exc_info=True)

    app.job_queue.run_repeating(retry_pending_idents, interval=3600, first=300)

    # market_intel — через PTB JobQueue (а не AsyncIOScheduler, который 28-29.05
    # дважды зависал после первого tick'а). PTB JobQueue работает стабильно
    # (retry_pending_idents подтверждён в логах каждый час).
    from market_intel_processor import market_intel_cron_job as _market_intel_cron

    async def _market_intel_job_wrapper(context):
        try:
            await _market_intel_cron(app, db)
        except Exception as e:
            logger.error(f"market_intel job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_market_intel_job_wrapper, interval=1800, first=30)

    # Автоподстановка «Дата планируемой оплаты» — каждые 10 мин. Перенесена из
    # AsyncIOScheduler 16.06.2026: tick 15:56 МСК пропустился без ошибок (тот же
    # паттерн, что с market_intel 28-29.05). Сам job стартует только при
    # PAYMENT_PLANNED_AUTOFILL_ENABLED=1 (env-gating внутри функции).
    from scheduler import payment_planned_autofill_job as _payment_planned_autofill

    async def _payment_planned_autofill_wrapper(context):
        try:
            await _payment_planned_autofill(app, db)
        except Exception as e:
            logger.error(f"payment_planned_autofill job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_payment_planned_autofill_wrapper, interval=600, first=60)

    # ────────────────────────────────────────────────────────────────────
    # Wazzup AI-классификатор: запросы клиентов по номенклатуре. Фаза 3
    # плана 2026-05-25. Раз в 15 мин в окне 09-19 МСК Пн-Пт. Сейчас только
    # копит данные в wazzup_classifications, без TG-алертов (Фазы 4-6 —
    # после юр-проверки 152-ФЗ + согласования с командой ОП).
    # Offline F1=0.97 (эксперимент 2026-06-04).
    # ────────────────────────────────────────────────────────────────────
    async def _wazzup_classifier_job(context):
        try:
            from wazzup_classifier import run_classification_batch
            stats = await run_classification_batch(db, bot_app=app)
            if stats.get("processed", 0) > 0:
                logger.info(f"wazzup_classifier job: {stats}")
        except Exception as e:
            logger.error(f"wazzup_classifier job: {e}", exc_info=True)

    app.job_queue.run_repeating(_wazzup_classifier_job, interval=900, first=120)

    # Светофор техопераций — каждые 30 мин. Перенесён из AsyncIOScheduler
    # (scheduler.py) в PTB JobQueue 2026-07-03: в AsyncIOScheduler джоба ни разу
    # не исполнялась (тик дропался, тот же баг, что market_intel/payment_planned).
    # План: светофор-техопераций-эф. first=60 → сразу сид после старта.
    from processing_svetofor import poll_job as _processing_svetofor_poll

    async def _processing_svetofor_wrapper(context):
        try:
            await _processing_svetofor_poll(app, db)
        except Exception as e:
            logger.error(f"processing_svetofor job wrapper: {e}", exc_info=True)

    # 08.10.2026: 5 мин вместо 30 – карточки собственнику в реальном времени.
    app.job_queue.run_repeating(_processing_svetofor_wrapper, interval=300, first=60)

    from datetime import time as _svf_time, timezone as _svf_tz

    # Проблемные выпуски Маланчуку («Проверить выход» + «Разобраться») – ПН–ПТ
    # 10:00 МСК = 07:00 UTC (08.10.2026). PTB ≥20: days 0=ВС … 6=СБ.
    from processing_svetofor import problems_job as _processing_svetofor_problems

    async def _processing_svetofor_problems_wrapper(context):
        try:
            await _processing_svetofor_problems(app)
        except Exception as e:
            logger.error(f"processing_svetofor problems: {e}", exc_info=True)

    app.job_queue.run_daily(
        _processing_svetofor_problems_wrapper,
        time=_svf_time(hour=7, minute=0, tzinfo=_svf_tz.utc),
        days=(1, 2, 3, 4, 5),
    )

    # ────────────────────────────────────────────────────────────────────
    # Светофор Заказа поставщику — polling каждые 10 мин (webhook по
    # purchaseorder МС не шлёт). План: 2026-07-09-светофор-заказа-поставщику.
    # first=90 → сид лога вскоре после старта (без рассылки на первом прогоне).
    # ────────────────────────────────────────────────────────────────────
    from supply_svetofor import poll_job as _supply_svetofor_poll

    async def _supply_svetofor_wrapper(context):
        try:
            await _supply_svetofor_poll(app, db)
        except Exception as e:
            logger.error(f"supply_svetofor job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_supply_svetofor_wrapper, interval=600, first=90)

    # ────────────────────────────────────────────────────────────────────
    # Цикл претензионной работы — раз в час. Гасит цепочку задач при
    # погашении долга и эскалирует на собственника, когда сроки по
    # претензиям вышли, но не раньше порога ст. 91.1 (14 дней).
    # План: 2026-08-10-регламент-претензионной-работы-по-оплатам.md, Фазы 5–6.
    # ────────────────────────────────────────────────────────────────────
    from claim_tasks import poll_job as _claim_poll

    async def _claim_poll_wrapper(context):
        try:
            await _claim_poll(app, db)
        except Exception as e:
            logger.error(f"claim workflow job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_claim_poll_wrapper, interval=3600, first=180)

    # ────────────────────────────────────────────────────────────────────
    # Прогрев снимков живого реестра водителя — каждую минуту в рабочие часы.
    # Страница /route/<uid>/<дата> читает готовый снимок и отдаётся мгновенно; без
    # прогрева её строил своим кликом сам водитель и упирался в троттл МС (при 429 —
    # sleep 30 c), телефон рвал соединение. План 2026-08-07-живой-реестр-водителя.
    # ────────────────────────────────────────────────────────────────────
    import route_web as _route_web

    async def _route_web_warm(context):
        try:
            from scheduler import MSK as _MSK_TZ
            if not (5 <= datetime.now(_MSK_TZ).hour < 22):
                return   # ночью маршрутов нет, МС дёргать незачем
            await _route_web.warm_all()
        except Exception as e:
            logger.error(f"route_web warm job: {e}", exc_info=True)

    app.job_queue.run_repeating(_route_web_warm, interval=60, first=20)

    # ────────────────────────────────────────────────────────────────────
    # Утренняя проверка логистики — заявки на сегодня без машины и машины
    # с точками, но без подтверждённого маршрута. Логистам в личку, окно
    # 08:00–13:00 МСК (гейт внутри модуля), повтор только при новом составе.
    # План: 2026-08-31-алерт-логисту-заявки-без-машины.
    # ────────────────────────────────────────────────────────────────────
    from logi_morning_check import poll_job as _logi_check_poll

    async def _logi_morning_check_wrapper(context):
        try:
            stats = await _logi_check_poll(app, db)
            if stats:
                logger.info(f"logi_morning_check job: {stats}")
        except Exception as e:
            logger.error(f"logi_morning_check job wrapper: {e}", exc_info=True)

    # Выключено 17.11.2026 по решению собственника: ложные «без машины» по брошенным
    # заявкам Логистики (05427), раскладка теперь в «Развозке» – лишнее логисту.
    # app.job_queue.run_repeating(_logi_morning_check_wrapper, interval=1800, first=90)

    # ────────────────────────────────────────────────────────────────────
    # Время приёмки не проставлено в заказе — пинг ответственному менеджеру
    # в личку. Каждые 30 мин, окно 10:00–18:00 МСК (гейт внутри модуля),
    # горизонт — отгрузка сегодня/завтра. Добивка к webhook-проверке на
    # статусе «Согласован»: дедуп у них общий, менеджер получает один пинг.
    # План: 2026-09-11-алерт-менеджеру-время-приёмки-не-проставлено.
    # ────────────────────────────────────────────────────────────────────
    from delivery_window_check import poll_job as _delivery_window_poll

    async def _delivery_window_wrapper(context):
        try:
            stats = await _delivery_window_poll(app, db)
            if stats:
                logger.info(f"delivery_window_check job: {stats}")
        except Exception as e:
            logger.error(f"delivery_window_check job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_delivery_window_wrapper, interval=1800, first=150)

    # ────────────────────────────────────────────────────────────────────
    # Реактивация сайт-лидов предложением «Спец.» через MAX/Telegram — тик раз в минуту,
    # не больше одного сообщения за тик. Ничего не делает, пока кампания в bot_settings
    # (ключ reactivation:<кампания>) не включена. Окно, лимит и интервалы — в настройках.
    # План: 2026-09-17-реактивация-сайт-лидов-спеццена-мессенджеры.
    # ────────────────────────────────────────────────────────────────────
    from reactivation_campaign import tick as _reactivation_tick

    async def _reactivation_wrapper(context):
        try:
            await _reactivation_tick(app, db)
        except Exception as e:
            logger.error(f"reactivation job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_reactivation_wrapper, interval=60, first=180)

    # ────────────────────────────────────────────────────────────────────
    # Агент ведёт переписку с лидом (воронка «Эф»): тик раз в минуту, черновик
    # ответа от имени Инессы уходит собственнику на кнопку. Без нажатия клиенту
    # НИЧЕГО не отправляется. Спит, пока кампания в bot_settings
    # (ключ sales_dialog:<кампания>) выключена.
    # План: 2026-09-23-агент-ведёт-переписку-с-лидом.
    # ────────────────────────────────────────────────────────────────────
    import sales_dialog as _sales_dialog

    _sales_dialog.register(app, db)

    async def _sales_dialog_wrapper(context):
        try:
            await _sales_dialog.tick(app, db)
        except Exception as e:
            logger.error(f"sales_dialog job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_sales_dialog_wrapper, interval=60, first=240)

    # ────────────────────────────────────────────────────────────────────
    # Пинг зависших лидов на «Неразобранном» воронки ПРИВЛЕЧЕНИЕ — каждые 30 мин.
    # Личка ответственному при возрасте ≥5ч в статусе, окно 09-20 МСК, повтор ≤3ч.
    # PTB JobQueue (не AsyncIOScheduler). План: 2026-07-14-пинг-зависших-лидов-неразобранное.
    # ────────────────────────────────────────────────────────────────────
    from stuck_leads import poll_job as _stuck_leads_poll

    async def _stuck_leads_wrapper(context):
        try:
            await _stuck_leads_poll(app, db)
        except Exception as e:
            logger.error(f"stuck_leads job wrapper: {e}", exc_info=True)

    # interval=600 (10 мин): эскалация 1ч→2ч→3ч требует более частого тика, чем
    # прежние 30 мин, иначе пинг/штраф опаздывают. План 2026-07-28-штраф-зависание.
    app.job_queue.run_repeating(_stuck_leads_wrapper, interval=600, first=120)

    # ────────────────────────────────────────────────────────────────────
    # Дослыка FISHки-рассылки по пропущенным согласованным заказам — каждые 2 ч.
    # Ловит заказы, у которых webhook «Согласован» потерян или обработан после
    # ухода заказа дальше по конвейеру. Дедуп по order_id → без задвоений.
    # План: 2026-07-29-дослыка-fishki-по-пропущенным-согласованным.
    # ────────────────────────────────────────────────────────────────────
    from notifier import sweep_missed_fishki as _sweep_missed_fishki

    async def _fishki_sweep_wrapper(context):
        try:
            await _sweep_missed_fishki(app.bot, db)
        except Exception as e:
            logger.error(f"fishki_sweep job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_fishki_sweep_wrapper, interval=7200, first=180)

    # ────────────────────────────────────────────────────────────────────
    # FISHки: автоотметка «Приз отправлен» по отгрузке 12040 по 0 (раз в день 15:00 МСК)
    # и просьба об отзыве на Яндекс.Картах назавтра в 12:00 МСК (тик 15 мин,
    # окно 12–18 МСК). План: 2026-09-29-fishki-автоотметка-приза-и-просьба-об-отзыве.
    # ────────────────────────────────────────────────────────────────────
    import fishki_prize_watch as _fishki_prize
    from datetime import time as _fp_time, timezone as _fp_tz

    async def _fishki_prize_sweep_wrapper(context):
        try:
            stats = await _fishki_prize.sweep(app.bot)
            if stats.get("matched") or stats.get("alerts"):
                logger.info(f"fishki_prize sweep: {stats}")
        except Exception as e:
            logger.error(f"fishki_prize sweep wrapper: {e}", exc_info=True)

    async def _fishki_review_ask_wrapper(context):
        try:
            stats = await _fishki_prize.send_due_review_asks(app.bot)
            if stats.get("sent") or stats.get("failed"):
                logger.info(f"fishki_prize review_ask: {stats}")
        except Exception as e:
            logger.error(f"fishki_prize review_ask wrapper: {e}", exc_info=True)

    app.job_queue.run_daily(
        _fishki_prize_sweep_wrapper,
        time=_fp_time(hour=12, minute=0, tzinfo=_fp_tz.utc),   # 15:00 МСК
    )
    app.job_queue.run_repeating(_fishki_review_ask_wrapper, interval=900, first=260)

    # Образцы: опрос менеджеров в последний день месяца 15:00 МСК, напоминание и сводка 12:00 МСК
    async def _samples_month_end_wrapper(context):
        try:
            st = await _smp.month_end_tick(app.bot, OWNER_CHAT_ID)
            if st:
                logger.info(f"samples_feedback month_end: {st}")
        except Exception as e:
            logger.error(f"samples_feedback month_end: {e}", exc_info=True)

    async def _samples_remind_wrapper(context):
        try:
            st = await _smp.remind_and_summarize(app.bot, OWNER_CHAT_ID)
            if st.get("reminded") or st.get("summaries"):
                logger.info(f"samples_feedback remind: {st}")
        except Exception as e:
            logger.error(f"samples_feedback remind: {e}", exc_info=True)

    app.job_queue.run_daily(_samples_month_end_wrapper, time=_fp_time(hour=12, minute=0, tzinfo=_fp_tz.utc))
    app.job_queue.run_daily(_samples_remind_wrapper, time=_fp_time(hour=9, minute=0, tzinfo=_fp_tz.utc))

    # ────────────────────────────────────────────────────────────────────
    # ЭДО: неподписанные документы в Диадоке – синхронизация раз в 2 часа
    # (строка «ЭДО» в светофоре заказа), сводка Рудневой по понедельникам 09:30 МСК.
    # План: 2026-10-15-чз-эдо-неподписанные-документы.
    # ────────────────────────────────────────────────────────────────────
    import edo_unsigned as _edo

    async def _edo_sync_wrapper(context):
        await _edo.sync_job(app)

    async def _edo_weekly_wrapper(context):
        try:
            await _edo.weekly_job(app)
        except Exception as e:
            logger.error(f"edo_unsigned weekly: {e}", exc_info=True)

    app.job_queue.run_repeating(_edo_sync_wrapper, interval=7200, first=300)

    # ЧЗ: GTIN из входящих УПД Диадока → штрихкод в карточке МС, 10:00 МСК ежедневно;
    # по понедельникам главбуху ещё список маркируемых товаров без GTIN.
    # План: 2026-10-15-чз-gtin-из-входящих-упд.
    import edo_gtin as _edo_gtin

    async def _edo_gtin_wrapper(context):
        from datetime import datetime as _dt, timezone as _tz, timedelta as _td
        monday = _dt.now(_tz(_td(hours=3))).weekday() == 0
        try:
            await _edo_gtin.job(app, weekly_missing=monday)
        except Exception as e:
            logger.error(f"edo_gtin: {e}", exc_info=True)

    app.job_queue.run_daily(
        _edo_gtin_wrapper,
        time=_fp_time(hour=7, minute=0, tzinfo=_fp_tz.utc),   # 10:00 МСК
    )
    app.job_queue.run_daily(
        _edo_weekly_wrapper,
        time=_fp_time(hour=6, minute=30, tzinfo=_fp_tz.utc),   # ПН 09:30 МСК
        days=(1,),   # PTB: 0 = воскресенье, 1 = понедельник
    )

    # ────────────────────────────────────────────────────────────────────
    # Сторож «заказ ниже прайса без согласования» – добор каждые 30 мин
    # (вебхуки МС теряются). Первый прогон – тихая разметка текущих заказов.
    # План: 2026-09-22-сторож-заказ-ниже-прайса-без-согласования.
    # ────────────────────────────────────────────────────────────────────
    from price_watch import sweep as _price_watch_sweep

    async def _price_watch_wrapper(context):
        try:
            await _price_watch_sweep(app.bot)
        except Exception as e:
            logger.error(f"price_watch job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_price_watch_wrapper, interval=1800, first=120)

    # ────────────────────────────────────────────────────────────────────
    # Safety-net к алерту «позиция удалена при сборке» — каждые 15 мин.
    # Ловит удаления, по которым webhook МС потерялся. Дедуп общий с
    # webhook-путём (position_removed_notifications) → без задвоений.
    # План: 2026-08-19-алерт-удалена-позиция-при-сборке.
    # ────────────────────────────────────────────────────────────────────
    from notifier import sweep_positions_removed as _sweep_positions_removed

    async def _positions_removed_sweep_wrapper(context):
        try:
            await _sweep_positions_removed(app.bot, db)
        except Exception as e:
            logger.error(f"positions_removed_sweep job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_positions_removed_sweep_wrapper, interval=900, first=240)

    # ────────────────────────────────────────────────────────────────────
    # Алерт «отгрузка создана не на основании заказа» → группа «Склад»,
    # каждые 10 мин. Такой документ не снимает резерв заказа, «Доступно»
    # уходит в минус. Дедуп — demand_no_order_notifications.
    # План: 2026-08-19-алерт-отгрузка-без-заказа.
    # ────────────────────────────────────────────────────────────────────
    from notifier import sweep_demands_without_order as _sweep_demands_no_order

    async def _demands_no_order_wrapper(context):
        try:
            await _sweep_demands_no_order(app.bot, db)
        except Exception as e:
            logger.error(f"demands_no_order job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_demands_no_order_wrapper, interval=600, first=120)

    # ────────────────────────────────────────────────────────────────────
    # Недельный обзор рынка в канал «Мониторинг» — пятница с 16:00 МСК.
    # Тик раз в 30 мин, окно и «один раз за неделю» проверяет сам модуль,
    # поэтому рестарт бота в 16:00 не теряет неделю.
    # План: 2026-09-29-недельный-обзор-рынка-в-мониторинг.
    # ────────────────────────────────────────────────────────────────────
    from weekly_market_report import run_job as _weekly_market_run

    async def _weekly_market_wrapper(context):
        try:
            await _weekly_market_run(app, db, MARKET_INTEL_CHAT_ID, OWNER_CHAT_ID)
        except Exception as e:
            logger.error(f"weekly_market job wrapper: {e}", exc_info=True)

    app.job_queue.run_repeating(_weekly_market_wrapper, interval=1800, first=300)

    # ────────────────────────────────────────────────────────────────────
    # Wazzup classifier — дневная сводка собственнику 17:00 МСК.
    # Счётчик за день + топ-5 срочных. Если 0 — «0 запросов, всё тихо».
    # ────────────────────────────────────────────────────────────────────
    from wazzup_classifier import URGENCY_EMOJI

    async def _wazzup_daily_summary(context):
        from datetime import datetime, timezone, timedelta
        now_msk = datetime.now(timezone(timedelta(hours=3)))
        if now_msk.weekday() >= 5:
            return
        try:
            total = db._fetchone("""
                SELECT COUNT(*) AS n
                FROM wazzup_classifications c
                JOIN wazzup_messages m ON m.message_id=c.message_id
                WHERE c.is_nomenclature_request = TRUE
                  AND m.sent_at::date = (NOW() AT TIME ZONE 'Europe/Moscow')::date
            """)["n"]
            urgent = db._fetchall("""
                SELECT m.contact_name, c.sku_or_description, c.urgency,
                       c.species_normalized
                FROM wazzup_classifications c
                JOIN wazzup_messages m ON m.message_id=c.message_id
                WHERE c.is_nomenclature_request = TRUE
                  AND m.sent_at::date = (NOW() AT TIME ZONE 'Europe/Moscow')::date
                ORDER BY CASE c.urgency
                            WHEN 'срочно' THEN 1
                            WHEN 'уточнение' THEN 2
                            ELSE 3 END,
                         m.sent_at DESC
                LIMIT 5
            """)
            if total == 0:
                text = "📊 *Wazzup-сводка за день*\n\n0 запросов по номенклатуре — всё тихо."
            else:
                lines = [f"📊 *Wazzup-сводка за день*\n\nВсего запросов: *{total}*\n\nТоп-5:"]
                for r in urgent:
                    em = URGENCY_EMOJI.get(r["urgency"], "⚪")
                    sku = (r["sku_or_description"] or "—")[:80]
                    contact = (r["contact_name"] or "?")[:25]
                    lines.append(f"{em} {contact}: {sku}")
                text = "\n".join(lines)
            await context.bot.send_message(
                OWNER_CHAT_ID, text, parse_mode="Markdown",
            )
        except Exception as e:
            logger.error(f"_wazzup_daily_summary: {e}", exc_info=True)

    # 17:00 МСК = 14:00 UTC
    from datetime import time as _dt_time, timezone as _tz_for_job
    # ОТКЛЮЧЕНО 2026-08-21 по просьбе собственника: дневная сводка Wazzup
    # оказалась шумом (список запросов без действия). Сам классификатор и
    # алерты закупщикам/менеджерам продолжают работать.
    # app.job_queue.run_daily(
    #     _wazzup_daily_summary,
    #     time=_dt_time(hour=14, minute=0, tzinfo=_tz_for_job.utc),
    # )

    # Анализ переписок — ежедневный дайджест проблемных сигналов Виктору.
    # 08:00 МСК = 05:00 UTC. План: 2026-04-29-анализ-переписок-фундамент.
    async def _chat_digest_job(context):
        try:
            from chat_digest import analyze, save_signals, render_digest
            signals = await analyze(db, hours=24)
            try:
                save_signals(db, signals)
            except Exception as e:
                logger.warning(f"chat_digest job: save_signals: {e}")
            # 05.10.2026: без сигналов не пишем (опись сообщений, п. 9).
            if not signals:
                logger.info("chat_digest job: сигналов нет, сообщение не шлём")
                return
            text = render_digest(signals, "за сутки")
            # доставка Виктору (чанкинг по лимиту Telegram)
            limit = 3800
            parts, chunk, ln = [], [], 0
            for line in text.split("\n"):
                if ln + len(line) + 1 > limit and chunk:
                    parts.append("\n".join(chunk)); chunk, ln = [], 0
                chunk.append(line); ln += len(line) + 1
            if chunk:
                parts.append("\n".join(chunk))
            for p in parts:
                await app.bot.send_message(OWNER_CHAT_ID, p, parse_mode="Markdown")
            logger.info(f"chat_digest job: {len(signals)} сигналов отправлено")
        except Exception as e:
            logger.error(f"chat_digest job: {e}", exc_info=True)

    app.job_queue.run_daily(
        _chat_digest_job,
        time=_dt_time(hour=5, minute=0, tzinfo=_tz_for_job.utc),
    )

    # ────────────────────────────────────────────────────────────────────
    # Пинг по просроченным задачам МойСклад — 09:30 МСК Пн–Пт (в выходные
    # молчит сам модуль). Личный список исполнителю по карте MS_TASK_PING_MAP
    # (сейчас только Белякова), копия собственнику при просрочке > 3 дней.
    # План: 2026-08-12-пинг-просроченных-задач-моисклад.
    # ────────────────────────────────────────────────────────────────────
    from ms_task_pings import poll_job as _ms_task_pings_poll

    async def _ms_task_pings_job(context):
        try:
            # 05.10.2026: копия «затянувшихся просрочек» собственнику выключена
            # (опись сообщений, п. 10) – исполнители получают свои списки сами.
            stats = await _ms_task_pings_poll(app, owner_chat_id=None)
            if stats:
                logger.info(f"ms_task_pings job: {stats}")
        except Exception as e:
            logger.error(f"ms_task_pings job wrapper: {e}", exc_info=True)

    app.job_queue.run_daily(
        _ms_task_pings_job,
        time=_dt_time(hour=6, minute=30, tzinfo=_tz_for_job.utc),
    )

    # ────────────────────────────────────────────────────────────────────
    # Приход по заказу поставщику не заведён на остатки — 20:00 МСК ежедневно
    # в группу «F2B СКЛАД». Только сырьё, пищевые добавки, упаковка и
    # привлечённые товары. План: 2026-09-07-алерт-склад-приход-не-заведён-
    # на-остатки.
    # ────────────────────────────────────────────────────────────────────
    from arrival_check import poll_job as _arrival_check_poll

    async def _arrival_check_job(context):
        stats = await _arrival_check_poll(app)
        if stats:
            logger.info(f"arrival_check job: {stats}")

    app.job_queue.run_daily(
        _arrival_check_job,
        time=_dt_time(hour=17, minute=0, tzinfo=_tz_for_job.utc),
    )
    logger.info("arrival_check: джоба зарегистрирована на 20:00 МСК")

    # ────────────────────────────────────────────────────────────────────
    # Приход сырья/привлечённых без одобрения технолога – 10:00 МСК ежедневно
    # в личку Беляковой (сырьё) и Павленко (привлечённые), с записью штрафа
    # в public.tech_approval_penalty. План: 2026-10-23-
    # одобрение-технологом-приход-сырья.
    # ────────────────────────────────────────────────────────────────────
    from tech_approval_watch import poll_job as _tech_approval_poll

    async def _tech_approval_job(context):
        stats = await _tech_approval_poll(app)
        if stats:
            logger.info(f"tech_approval job: {stats}")

    app.job_queue.run_daily(
        _tech_approval_job,
        time=_dt_time(hour=7, minute=0, tzinfo=_tz_for_job.utc),
    )
    logger.info("tech_approval: джоба зарегистрирована на 10:00 МСК")

    # ────────────────────────────────────────────────────────────────────
    # Контроль производства — окна замеров температуры в группе.
    # 09:00 / 11:00 / 12:50 (регламент) / 14:30 / 16:00 / 17:30 МСК, Пн–Пт.
    # Ответ мастера reply'ем разбирается в quality.temp_readings.
    # ────────────────────────────────────────────────────────────────────
    # окна замеров температуры выключены 05.11.2026 – см. выше, замеры на карте цеха

    # ────────────────────────────────────────────────────────────────────
    # Wazzup freshness watchdog: алерт собственнику если БД молчит >2ч в
    # рабочее время. Защита от повторного перехвата webhook AMGROUP-style
    # (см. retrospectives/2026-06-03-аудит-инфраструктуры-wazzup-amgbp.md).
    # Бьёт раз в час 09-19 МСК Пн-Пт. Анти-спам: 1 алерт за 6 часов.
    # ────────────────────────────────────────────────────────────────────
    _wazzup_alert_last_ts = [0]  # mutable closure cell

    async def _wazzup_freshness_check(context):
        from datetime import datetime, timezone, timedelta
        import time as _time
        now_msk = datetime.now(timezone(timedelta(hours=3)))
        if now_msk.weekday() >= 5:
            return
        if not (9 <= now_msk.hour < 19):
            return
        try:
            row = db._fetchone(
                "SELECT MAX(sent_at) AS last FROM wazzup_messages"
            )
            last = row.get("last") if row else None
            if last is None:
                gap_h = 999
            else:
                if last.tzinfo is None:
                    last = last.replace(tzinfo=timezone.utc)
                gap_h = (datetime.now(timezone.utc) - last).total_seconds() / 3600
            if gap_h < 2:
                return
            if _time.time() - _wazzup_alert_last_ts[0] < 6 * 3600:
                return
            _wazzup_alert_last_ts[0] = _time.time()
            await context.bot.send_message(
                OWNER_CHAT_ID,
                f"⚠️ Wazzup БД молчит {gap_h:.1f}ч (последнее: {last}).\n\n"
                f"Возможные причины:\n"
                f"• AMGROUP опять перехватили webhook (cms.amgbp.ru).\n"
                f"• Сам Wazzup24 отвалил канал/пайплайн.\n\n"
                f"Команда для верификации в этом чате:\n"
                f"«проверь Wazzup webhook»",
            )
            logger.warning(
                f"wazzup_freshness: gap={gap_h:.1f}h, alert sent to OWNER"
            )
        except Exception as e:
            logger.error(f"wazzup_freshness_check: {e}", exc_info=True)

    app.job_queue.run_repeating(_wazzup_freshness_check, interval=3600, first=600)


    # Запускаем webhook-сервер и polling параллельно
    import aiohttp.web as web

    async def handle_sipuni_webhook(request):
        """Принимает события от Sipuni АТС."""
        try:
            params = dict(request.rel_url.query)
            event = params.get("event", "")
            call_id = params.get("call_id", "")
            src_num = params.get("src_num", "")
            dst_num = params.get("dst_num", "")
            short_dst = params.get("short_dst_num", "")
            tree_name = params.get("treeName", "")
            status = params.get("status", "")
            record_link = params.get("call_record_link", "")
            call_start = params.get("call_start_timestamp", "")
            call_answer = params.get("call_answer_timestamp", "0")

            logger.info(f"Sipuni event={event} call_id={call_id} src={src_num} dst={dst_num} tree={tree_name} status={status}")

            # event=2 — звонок завершён
            if event == "2" and record_link and status == "ANSWER":
                asyncio.create_task(process_sipuni_call(
                    call_id=call_id,
                    src_num=src_num,
                    dst_num=dst_num,
                    short_dst=short_dst,
                    tree_name=tree_name,
                    record_link=record_link,
                    call_start=call_start,
                    call_answer=call_answer,
                    bot=app.bot,
                ))

            return web.Response(text="ok")
        except Exception as e:
            logger.error(f"Sipuni webhook error: {e}")
            return web.Response(text="error", status=500)

    async def handle_wazzup_webhook(request):
        """Принимает webhook от Wazzup — сохраняет сообщения и chatId клиентов."""
        try:
            data = await request.json()
            messages = data.get("messages", [])
            saved = 0
            for msg in messages:
                text = msg.get("text", "")
                # Вложение без подписи: раньше такие сообщения терялись целиком,
                # и фото от клиента не попадало в переписку (24.09.2026).
                content_uri = msg.get("contentUri") or ""
                if not text and content_uri:
                    kind = (msg.get("type") or "").lower()
                    text = {"image": "[фото]", "video": "[видео]", "audio": "[голосовое]",
                            "document": "[документ]"}.get(kind, "[вложение]")
                chat_type = msg.get("chatType", "")
                chat_id_val = msg.get("chatId", "")
                channel_id_val = msg.get("channelId", "")
                contact = msg.get("contact", {})
                contact_name = contact.get("name", chat_id_val)
                is_outbound = msg.get("isEcho", False)
                manager_id = msg.get("crmUserId", "")
                manager_name = WAZZUP_MANAGERS.get(manager_id, manager_id)
                raw_dt = msg.get("dateTime", "")
                try:
                    from datetime import datetime, timezone
                    if raw_dt and str(raw_dt).isdigit():
                        sent_at = datetime.fromtimestamp(int(raw_dt), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    else:
                        sent_at = str(raw_dt)
                except Exception:
                    sent_at = str(raw_dt)

                logger.info(f"Wazzup msg: isEcho={is_outbound} channel={channel_id_val} chatType={chat_type} chatId={chat_id_val} contact='{contact_name}' text='{text[:60]}'")

                # Сохраняем маппинг контакта → chatId/channel для последующей отправки
                if chat_id_val and contact_name and not is_outbound:
                    db.save_wazzup_contact(
                        contact_name=contact_name,
                        chat_id=chat_id_val,
                        chat_type=chat_type,
                        channel_id=channel_id_val,
                    )

                # Для исходящих — тоже проверяем идентификацию
                if chat_id_val and contact_name and is_outbound:
                    db.save_wazzup_contact(
                        contact_name=contact_name,
                        chat_id=chat_id_val,
                        chat_type=chat_type,
                        channel_id=channel_id_val,
                    )

                # Уведомляем если контакт неизвестен (для любых сообщений)
                if chat_id_val and contact_name:
                    is_known = db.is_wazzup_contact_known(chat_id_val)
                    logger.info(f"Wazzup: chat_id={chat_id_val} is_known={is_known}")
                    if chat_type in ("telegram", "tgapi", "max") and not is_known and chat_id_val not in _wazzup_notified:
                        # Проверяем что контакт не помечен как игнорируемый
                        ignored = db._fetchone(
                            "SELECT id FROM wazzup_contact_map WHERE chat_id=%s AND company_name='__ignore__'",
                            (chat_id_val,)
                        )
                        if ignored:
                            continue
                        # Проверяем есть ли уже chat_id в МойСклад — если да, идентификация не нужна.
                        # Отрицательный результат кэшируем на _WAZZUP_MS_MISS_TTL: иначе каждое
                        # сообщение непривязанного контакта = поход в МС без таймаута, а при
                        # деградации сети такой вызов вешает обработку вебхука.
                        _miss_ts = _wazzup_ms_miss.get(chat_id_val)
                        _skip_ms = _miss_ts is not None and (_time.time() - _miss_ts) < _WAZZUP_MS_MISS_TTL
                        try:
                            from moysklad import get_headers
                            import aiohttp as _aiohttp
                            _attr_id = MS_ATTR_BY_TYPE.get(chat_type.lower(), "")
                            if _attr_id and not _skip_ms:
                                _ms_url = f"https://api.moysklad.ru/api/remap/1.2/entity/counterparty"
                                _found = False
                                async with _aiohttp.ClientSession(
                                    timeout=_aiohttp.ClientTimeout(total=15)
                                ) as _s:
                                    async with _s.get(
                                        _ms_url,
                                        headers=get_headers(),
                                        params={"filter": f"attributes.{_attr_id}={chat_id_val}", "limit": 1}
                                    ) as _r:
                                        if _r.status == 200:
                                            _data = await _r.json()
                                            _found = bool(_data.get("rows"))
                                            if _data.get("rows"):
                                                _cp_name = _data["rows"][0].get("name", "")
                                                logger.info(f"Wazzup: {chat_id_val} уже в МойСклад ({_cp_name}), идентификация не нужна")
                                                db.link_wazzup_contact(
                                                    chat_id=chat_id_val,
                                                    chat_type=chat_type,
                                                    channel_id=channel_id_val,
                                                    company_name=_cp_name,
                                                    wazzup_name=contact_name,
                                                    role="рассылка",
                                                )
                                                continue
                                if not _found:
                                    # В МС нет — не спрашиваем повторно ближайшие 6 часов.
                                    _wazzup_ms_miss[chat_id_val] = _time.time()
                        except Exception as _e:
                            logger.warning(f"Wazzup: проверка МойСклад не удалась: {_e}")
                        # Карточки идентификации новых Wazzup-контактов ОТКЛЮЧЕНЫ
                        # (решение собственника 2026-07-17: убрать эту рассылку).
                        # Контрагенты из МС автопривязываются выше, входящие сохраняются ниже —
                        # отключение касается только карточки-предложения «привязать для рассылок».
                        group_chat_id = 0
                        if group_chat_id:
                            try:
                                import uuid as _uuid2
                                link_key = str(_uuid2.uuid4())[:8]
                                _pending_links[link_key] = {
                                    "chat_id": chat_id_val,
                                    "channel_id": channel_id_val,
                                    "wazzup_name": contact_name,
                                    "chat_type": chat_type,
                                }
                                # Сохраняем в БД чтобы пережить рестарт
                                db.save_pending_link(
                                    link_key=link_key,
                                    chat_id=chat_id_val,
                                    channel_id=channel_id_val,
                                    wazzup_name=contact_name,
                                    chat_type=chat_type,
                                )
                                keyboard = InlineKeyboardMarkup([
                                    [
                                        InlineKeyboardButton("✅ Для рассылок", callback_data=f"wazzup_mailing|{link_key}"),
                                        InlineKeyboardButton("👤 Просто контакт", callback_data=f"wazzup_link|{link_key}"),
                                    ],
                                    [
                                        InlineKeyboardButton("⏰ Привязать позже", callback_data=f"wazzup_later|{link_key}"),
                                    ]
                                ])
                                preview = (text or "").replace("\n", " ").strip()
                                if len(preview) > 120:
                                    preview = preview[:120] + "..."
                                CHANNEL_NAMES = {"telegram": "Telegram", "tgapi": "Telegram", "max": "Max", "whatsapp": "WhatsApp"}
                                channel_label = CHANNEL_NAMES.get(chat_type, chat_type)
                                await app.bot.send_message(
                                    chat_id=group_chat_id,
                                    text=(
                                        f"📩 *Новый контакт — {channel_label}*\n\n"
                                        f"👤 Имя: *{contact_name}*\n"
                                        f"💬 _{preview}_\n\n"
                                        f"Этот контакт для рассылок при согласовании заказов?"
                                    ),
                                    parse_mode="Markdown",
                                    reply_markup=keyboard
                                )
                                _wazzup_notified.add(chat_id_val)
                            except Exception as e:
                                logger.error(f"Не удалось отправить уведомление в группу: {e}", exc_info=True)

                if not text:
                    continue
                ok = db.save_wazzup_message(
                    message_id=msg.get("messageId", ""),
                    channel_id=channel_id_val,
                    chat_type=chat_type,
                    chat_id=chat_id_val,
                    contact_name=contact_name,
                    manager_id=manager_id,
                    manager_name=manager_name,
                    text=text,
                    is_outbound=is_outbound,
                    sent_at=sent_at,
                    content_uri=content_uri,
                )
                if ok:
                    saved += 1
                    if not is_outbound:
                        # сообщение по акции со страницы офера → тег на сделку в amoCRM
                        try:
                            import promo_offers
                            promo_offers.on_message(db, chat_type, chat_id_val, contact_name,
                                                    text, msg.get("messageId", ""))
                        except Exception as _pe:
                            logger.error(f"promo_offers: {_pe}")
            logger.info(f"Wazzup webhook: получено {len(messages)} сообщений, сохранено {saved}")
            return web.Response(text="ok")
        except Exception as e:
            logger.error(f"Wazzup webhook error: {e}")
            return web.Response(text="error", status=500)

    async def handle_ms_webhook(request):
        """Принимает webhook от МойСклад — новые/обновлённые заказы."""
        try:
            data = await request.json()
            asyncio.create_task(process_ms_webhook(data, app.bot))
            return web.Response(text="ok")
        except Exception as e:
            logger.error(f"Webhook error: {e}")
            return web.Response(text="error", status=500)

    async def handle_health(request):
        return web.Response(text="ok")

    async def handle_web_report(request):
        """Интерактивный веб-отчёт ОП."""
        token = request.query.get("token", "")
        link = db.get_report_link(token)
        if not link:
            return web.Response(
                text="<html><body style='font-family:sans-serif;padding:40px;color:#6b7280'><h2>Ссылка истекла или недействительна</h2><p>Запроси новую через /web_report в боте.</p></body></html>",
                content_type="text/html", status=403
            )

        try:
            import json, pathlib
            from datetime import date

            # Проверяем кэш
            cached = db.get_report_cache()
            if cached:
                report_data = cached
                logger.info("handle_web_report: отдаём из кэша")
            else:
                report_data = await _build_report_data()
                db.set_report_cache(report_data)

            # Снимок «% работы на новых» (op_new_share) читается ОТДЕЛЬНО,
            # вне report_cache (TTL 5 ч). План: 2026-05-21-виджет-..., Фаза 3.
            # Пишется cron-job пятница 08:00 МСК + CLI --backfill.
            report_data["new_share"] = db.get_new_share_snapshot()

            tpl_path = pathlib.Path(__file__).parent / "report_template.html"
            if tpl_path.exists():
                html = tpl_path.read_text(encoding="utf-8")
            else:
                from report_html import REPORT_HTML_TEMPLATE
                html = REPORT_HTML_TEMPLATE
            html = html.replace("__REPORT_DATA__", json.dumps(report_data, ensure_ascii=False))
            return web.Response(text=html, content_type="text/html", charset="utf-8")

        except Exception as e:
            logger.error(f"handle_web_report: {e}", exc_info=True)
            return web.Response(text=f"Ошибка: {e}", status=500)

    async def handle_pdz_html(request):
        """HTML-отчёт «Дебиторка» (Фаза 5 плана 2026-05-20-пдз-автоматика).

        Доступ — только по токену из `report_links` с mgr_filter='pdz'.
        Отдаёт закэшированный HTML (cron 14:15 МСК пишет в bot_settings.pdz_html_cache).
        Если кэш пуст — рендерит на лету из последнего snapshot + pdz_payment_state.
        НЕ дёргает МойСклад API.
        """
        token = request.query.get("token", "")
        link = db.get_report_link(token)
        if not link or (link.get("mgr_filter") or "") != "pdz":
            return web.Response(
                text="<html><body style='font-family:sans-serif;padding:40px;color:#6b7280'>"
                     "<h2>Ссылка истекла или недействительна</h2>"
                     "<p>Запроси новую через /pdz_html в боте.</p></body></html>",
                content_type="text/html", status=403, charset="utf-8",
            )
        try:
            cached = db.get_pdz_html_cache()
            if cached:
                html_text = cached
                logger.info("handle_pdz_html: отдаём из кэша")
            else:
                from pdz_report_html import render_pdz_html_from_db
                html_text = render_pdz_html_from_db(db)
                try:
                    db.set_pdz_html_cache(html_text)
                except Exception as e:
                    logger.warning(f"handle_pdz_html: set_pdz_html_cache: {e}")
            return web.Response(text=html_text, content_type="text/html", charset="utf-8")
        except Exception as e:
            logger.error(f"handle_pdz_html: {e}", exc_info=True)
            return web.Response(text=f"Ошибка: {e}", status=500, charset="utf-8")

    async def handle_pdz_embed(request):
        """Embed-версия PDZ HTML для единого дашборда F2B (plans/2026-05-21-…).

        Отличия от handle_pdz_html:
          - аутентификация через постоянный shared-secret из env DASHBOARD_PDZ_SECRET
            (не через report_links с TTL — иначе дашборд должен бы каждые 24ч
            получать новый токен от собственника);
          - возвращает «голый» HTML-фрагмент (то же содержимое), который
            quiz-game встроит в свою вкладку «Дебиторка».
        """
        # Захардкоженный default — синхронизирован с quiz-game main.py (там тот же
        # default). Env DASHBOARD_PDZ_SECRET переопределяет, если нужно ротировать.
        embed_secret = os.getenv("DASHBOARD_PDZ_SECRET", "UY-2J7VujDgbFVEg26WJvqCpS1qY_5pm8x56qZ-O_uE")
        if request.query.get("secret", "") != embed_secret:
            return web.Response(text="forbidden", status=403, charset="utf-8")
        try:
            cached = db.get_pdz_html_cache()
            if cached:
                html_text = cached
            else:
                from pdz_report_html import render_pdz_html_from_db
                html_text = render_pdz_html_from_db(db)
                try:
                    db.set_pdz_html_cache(html_text)
                except Exception as e:
                    logger.warning(f"handle_pdz_embed: set_pdz_html_cache: {e}")
            return web.Response(text=html_text, content_type="text/html", charset="utf-8")
        except Exception as e:
            logger.error(f"handle_pdz_embed: {e}", exc_info=True)
            return web.Response(text=f"Ошибка: {e}", status=500, charset="utf-8")

    async def handle_pdz_manager_json(request):
        """JSON-список просрочки конкретного менеджера для дашборда мотивации.
        Тот же shared-secret что и /pdz/embed."""
        embed_secret = os.getenv("DASHBOARD_PDZ_SECRET", "UY-2J7VujDgbFVEg26WJvqCpS1qY_5pm8x56qZ-O_uE")
        if request.query.get("secret", "") != embed_secret:
            return web.json_response({"error": "forbidden"}, status=403)
        manager_tag = (request.match_info.get("tag") or "").strip().lower()
        if not manager_tag:
            return web.json_response({"error": "tag required"}, status=400)
        try:
            from moysklad import (pdz_overdue_for_manager, PDZ_PENALTY_EXCLUDE,
                                   PDZ_PENALTY_EXCLUDE_TAG, agent_ids_with_tag_live)
            items = await pdz_overdue_for_manager(manager_tag, db=db, group_by_agent=True)
            # Живой набор клиентов с тегом «суд» — они автоматически вне штрафа.
            court_ids = await agent_ids_with_tag_live(PDZ_PENALTY_EXCLUDE_TAG)
            pdz_list = [{
                # agent_id — чтобы дашборд исключал Фугу/суд по карточке, а не по
                # имени (переименование карточки иначе молча сломало бы фильтр).
                "agent_id":         x.get("agent_id"),
                "name":             x.get("agent_name") or "—",
                "days_overdue":     int(x.get("max_days_overdue") or 0),
                "amount_rub":       round(float(x.get("total_unpaid") or 0), 2),
                "orders_count":     int(x.get("orders_count") or 0),
                "days_no_pay":      x.get("days_no_pay"),
                "ms_url":           x.get("ms_url_first_order"),
                # Вне штрафа: тег «суд» (живой) ИЛИ точечный список — блёкло, не в расчёт.
                "penalty_excluded": ((x.get("agent_id") or "") in court_ids
                                     or (x.get("agent_id") or "") in PDZ_PENALTY_EXCLUDE),
            } for x in items]
            return web.json_response({"manager_tag": manager_tag, "pdz_list": pdz_list})
        except Exception as e:
            logger.error(f"handle_pdz_manager_json: {e}", exc_info=True)
            return web.json_response({"error": str(e)}, status=500)

    async def handle_pdz_take_snapshot(request):
        """Триггер снимка ПДЗ извне (надёжный крон f2b-publisher каждые 30 мин).
        In-process AsyncIOScheduler бота теряет tick при пересборках Amvera —
        внешний триггер гарантирует ежедневный снимок. Идемпотентно (ON CONFLICT)."""
        embed_secret = os.getenv("DASHBOARD_PDZ_SECRET", "UY-2J7VujDgbFVEg26WJvqCpS1qY_5pm8x56qZ-O_uE")
        if request.query.get("secret", "") != embed_secret:
            return web.json_response({"error": "forbidden"}, status=403)
        try:
            from moysklad import pdz_take_snapshot
            rows = await pdz_take_snapshot(db)
            inserted = db.save_pdz_snapshot(rows)
            try:
                from scheduler import MSK as _MSK
                db.set_pdz_job_last_run("pdz_snapshot_1245", datetime.now(_MSK).date())
            except Exception:
                pass
            snap_date = rows[0].get("snap_date") if rows else None
            logger.info(f"handle_pdz_take_snapshot: вставлено {inserted} строк, snap_date={snap_date}")
            return web.json_response({"ok": True, "inserted": inserted, "snap_date": str(snap_date)})
        except Exception as e:
            logger.error(f"handle_pdz_take_snapshot: {e}", exc_info=True)
            return web.json_response({"error": str(e)}, status=500)

    async def run_web():
        # 15 МБ: фото этикеток из формы возврата водителя (client_returns.py), по умолчанию aiohttp – 1 МБ
        web_app = web.Application(client_max_size=15 * 1024 ** 2)
        web_app.router.add_post("/webhook/moysklad", handle_ms_webhook)
        web_app.router.add_post("/webhook/wazzup", handle_wazzup_webhook)
        web_app.router.add_get("/webhook/sipuni", handle_sipuni_webhook)
        web_app.router.add_post("/webhook/sipuni", handle_sipuni_webhook)
        web_app.router.add_get("/health", handle_health)
        web_app.router.add_get("/report", handle_web_report)

        # Живой HTML-маршрут водителю (план 2026-07-23). Токен в query, данные —
        # из Wialon в реальном времени. Приёмка — НАТИВНО на странице (POST /submit),
        # мимо Telegram (блокировки ТГ ломали inline-кнопки бота). Бот — запаска.
        import route_web
        async def handle_route_page(request):
            return await route_web.handle(request, db, app.bot)
        async def handle_route_submit(request):
            return await route_web.handle_submit(request, db, app.bot)
        web_app.router.add_get("/route/{uid}/{date}", handle_route_page)
        web_app.router.add_post("/route/{uid}/{date}/submit", handle_route_submit)
        # «Клиент вернул» на странице маршрута (план 2026-10-20-возвраты-гп)
        async def handle_route_returns_get(request):
            return await route_web.handle_returns_options(request, db, app.bot)
        async def handle_route_returns_post(request):
            return await route_web.handle_returns_submit(request, db, app.bot)
        web_app.router.add_get("/route/{uid}/{date}/returns", handle_route_returns_get)
        web_app.router.add_post("/route/{uid}/{date}/returns", handle_route_returns_post)
        web_app.router.add_get("/route-static/zxing.min.js", route_web.handle_zxing)

        # Аварийная раскладка логиста, когда Логистика (Wialon) недоступна
        # (план 2026-09-09): страница со списком заказов дня → машина + порядок.
        import manual_route as _manual_route
        async def handle_dispatch_page(request):
            return await _manual_route.handle(request)
        async def handle_dispatch_save(request):
            return await _manual_route.handle_save(request)
        web_app.router.add_get("/dispatch/{date}", handle_dispatch_page)
        web_app.router.add_post("/dispatch/{date}", handle_dispatch_save)

        web_app.router.add_get("/pdz", handle_pdz_html)
        web_app.router.add_get("/pdz/embed", handle_pdz_embed)
        web_app.router.add_get("/pdz/manager-json/{tag}", handle_pdz_manager_json)
        web_app.router.add_post("/pdz/take-snapshot", handle_pdz_take_snapshot)
        # ─── amoCRM алармы ───────────────────────────────────────────────────
        async def handle_amo_webhook_route(request):
            await handle_amo_webhook(request, app, db)
            return web.Response(text="ok")
        web_app.router.add_post("/webhook/amocrm", handle_amo_webhook_route)
        # Приём заявок с собственной формы сайта (23.12.2026).
        try:
            import site_lead
            site_lead.add_routes(web_app, db)
        except Exception as e:
            logger.exception(f"site_lead.add_routes упал: {e}")

        # ─── Market Intel: эндпоинты для скилла update-market-intel ──────────
        market_intel_token = os.getenv("MARKET_INTEL_TOKEN", "")

        def _check_market_intel_auth(request) -> bool:
            if not market_intel_token:
                return False
            auth = request.headers.get("Authorization", "")
            return auth == f"Bearer {market_intel_token}"

        async def handle_market_intel_file(request):
            if not _check_market_intel_auth(request):
                return web.Response(text="forbidden", status=403)
            try:
                msg_id = int(request.match_info["id"])
            except (KeyError, ValueError):
                return web.Response(text="bad id", status=400)
            row = db.get_market_intel_message(msg_id)
            if not row or not row.get("file_path"):
                return web.Response(text="not found", status=404)
            path = row["file_path"]
            if not os.path.exists(path):
                return web.Response(text="file missing on disk", status=410)
            return web.FileResponse(path)

        async def handle_market_intel_processed(request):
            if not _check_market_intel_auth(request):
                return web.Response(text="forbidden", status=403)
            try:
                data = await request.json()
                msg_id = int(data["id"])
            except Exception:
                return web.Response(text="bad body", status=400)
            db.mark_market_intel_processed(msg_id)
            return web.json_response({"ok": True, "id": msg_id})

        async def handle_market_intel_unprocessed(request):
            """Возвращает список необработанных сообщений из канала «Мониторинг»
            для скилла update-market-intel и cloud-routine."""
            if not _check_market_intel_auth(request):
                return web.Response(text="forbidden", status=403)
            try:
                limit = int(request.query.get("limit", "100"))
            except ValueError:
                limit = 100
            rows = db.get_unprocessed_market_intel(limit=limit)
            # сериализуем datetime в isoformat для JSON
            for r in rows:
                for k in ("posted_at", "created_at"):
                    v = r.get(k)
                    if v is not None and hasattr(v, "isoformat"):
                        r[k] = v.isoformat()
            counts = db.get_market_intel_count()
            return web.json_response({
                "ok": True,
                "limit": limit,
                "returned": len(rows),
                "total": counts.get("total", 0),
                "unprocessed_total": counts.get("unprocessed", 0),
                "messages": rows,
            })

        async def handle_market_intel_alert(request):
            """Принимает {"text": "..."} и шлёт его в OWNER_CHAT_ID (Виктор)
            от лица бота «Эф» — для алертов «кандидат на замену сырья»."""
            if not _check_market_intel_auth(request):
                return web.Response(text="forbidden", status=403)
            try:
                data = await request.json()
                text = (data.get("text") or "").strip()
            except Exception:
                return web.Response(text="bad body", status=400)
            if not text:
                return web.Response(text="empty text", status=400)
            try:
                sent = await app.bot.send_message(
                    chat_id=OWNER_CHAT_ID,
                    text=text,
                    parse_mode="Markdown",
                    disable_web_page_preview=True,
                )
            except Exception as e:
                logger.error(f"market_intel_alert send failed: {e}")
                # fallback без Markdown — в случае ошибки парсинга
                try:
                    sent = await app.bot.send_message(
                        chat_id=OWNER_CHAT_ID,
                        text=text,
                        disable_web_page_preview=True,
                    )
                except Exception as e2:
                    return web.json_response({"ok": False, "error": str(e2)}, status=500)
            return web.json_response({"ok": True, "message_id": sent.message_id})

        web_app.router.add_get("/market-intel/files/{id}", handle_market_intel_file)
        web_app.router.add_get("/market-intel/unprocessed", handle_market_intel_unprocessed)
        web_app.router.add_post("/market-intel/processed", handle_market_intel_processed)
        web_app.router.add_post("/market-intel/alert", handle_market_intel_alert)

        # Накопитель доработок: очередь «ДОРАБОТКА» для скилла f2b-dorabotka.
        try:
            import dev_backlog
            dev_backlog.add_routes(web_app, db, app.bot, market_intel_token)
        except Exception as e:
            logger.exception(f"dev_backlog.add_routes упал: {e}")
        try:
            import ads_gate
            ads_gate.add_routes(web_app, db, app.bot, OWNER_CHAT_ID)
        except Exception as e:
            logger.exception(f"ads_gate.add_routes упал: {e}")

        # ─── Internal notify_manager (procurement webapp → бот) ───────────────
        # План: F2B второй мозг/plans/2026-05-28-дашборд-закупщика-с-матчером.md, Фаза 4.
        # Webapp procurement_app пишет в outbox и POSTит сюда. Мы пересылаем
        # сообщение менеджеру в TG. Защита: X-Internal-Secret = BOT_INTERNAL_NOTIFY_SECRET.
        # Идемпотентность: in-process set {(request_id, text_hash)} переживает retry,
        # но сбрасывается при рестарте контейнера — это OK, webapp ставит delivered_at
        # только на ответ 200, дубль доставляется максимум один раз.
        import hashlib as _hashlib
        _notify_delivered_keys: set = set()
        _notify_delivered_keys_limit = 5000  # защита от бесконечного роста памяти

        async def handle_internal_notify_manager(request):
            import secrets as _secrets
            expected = os.getenv("BOT_INTERNAL_NOTIFY_SECRET", "")
            got = request.headers.get("X-Internal-Secret", "")
            # constant-time сравнение, как в procurement_app/main.py verify_csrf
            if not expected or not _secrets.compare_digest(got, expected):
                return web.Response(text="forbidden", status=403)
            try:
                data = await request.json()
                request_id = int(data["request_id"])
                manager_tg_id = int(data["manager_tg_id"])
                text = str(data["text"])
            except Exception as e:
                return web.json_response({"ok": False, "error": f"bad body: {e}"}, status=400)
            if not text.strip():
                return web.json_response({"ok": False, "error": "empty text"}, status=400)

            text_hash = _hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
            key = (request_id, text_hash)
            if key in _notify_delivered_keys:
                # уже доставляли — webapp получит 200 и не будет ретраить.
                return web.json_response({"ok": True, "idempotent": True})

            try:
                sent = await app.bot.send_message(
                    chat_id=manager_tg_id,
                    text=text,
                    disable_web_page_preview=True,
                )
            except Exception as e:
                logger.error(f"internal_notify_manager send failed: req={request_id} mgr={manager_tg_id} err={e}")
                return web.json_response({"ok": False, "error": str(e)[:300]}, status=500)

            # успех — фиксируем идемпотентность; чистим самые старые если превысили лимит.
            if len(_notify_delivered_keys) >= _notify_delivered_keys_limit:
                _notify_delivered_keys.clear()
            _notify_delivered_keys.add(key)
            return web.json_response({"ok": True, "message_id": sent.message_id})

        web_app.router.add_post("/internal/notify_manager", handle_internal_notify_manager)

        port = int(os.getenv("PORT", "8080"))
        runner = web.AppRunner(web_app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", port)
        await site.start()
        logger.info(f"🌐 Webhook сервер запущен на порту {port}")

    async def run_all():
        await run_web()
        await app.initialize()
        await app.start()

        # Планировщик поднимаем ВНУТРИ работающего event loop (см. комментарий
        # на месте прежнего вызова в main()). Только так AsyncIOScheduler цепляет
        # живую петлю и cron-джобы реально исполняются.
        setup_scheduler(app, db)

        # Лист контроля дебиторки — сид стартового состава ТОЛЬКО в пустую
        # таблицу. Иначе рестарт контейнера возвращал бы клиентов, которых
        # собственник убрал через /control_del.
        try:
            if not db.get_control_list():
                from control_list import seed_control_list
                logger.info(f"control_list: засеян стартовый состав, {seed_control_list(db)} карточек")
        except Exception as e:
            logger.error(f"control_list seed: {e}", exc_info=True)

        # Catch-up пропущенных PDZ-cron'ов: fire-and-forget в фон. Иначе
        # snapshot тянет МС API ~3 мин и блокирует start_polling — бот не
        # отвечает на команды до окончания catch-up (наблюдалось 2026-05-27
        # 17:50, когда я повторно ронял контейнер push'ами и polling никак
        # не стартовал). Catch-up догонит в фоне, polling работает сразу.
        import asyncio as _asyncio
        async def _catchup_in_bg():
            try:
                await pdz_catch_up_missed_jobs(app, db)
            except Exception as e:
                logger.error(f"pdz_catch_up_missed_jobs failed: {e}", exc_info=True)
        _asyncio.create_task(_catchup_in_bg())

        # Catch-up для market_intel: при rebuild'ах чаще 30 мин IntervalTrigger
        # никогда не успевает дёрнуться. Прогоняем разбор сразу на старте.
        try:
            from market_intel_processor import market_intel_cron_job
            await market_intel_cron_job(app, db)
        except Exception as e:
            logger.error(f"market_intel startup catch-up failed: {e}", exc_info=True)

        # Ждём завершения старого инстанса и сбрасываем webhook.
        # drop_pending_updates=False - чтобы Telegram отдал накопленное
        # за время rebuild'а (иначе теряем channel_post канала «Мониторинг»,
        # подтверждено окнами потерь 28.05 13:01 и 29.05 15:02-15:03).
        import asyncio as _asyncio
        for attempt in range(5):
            try:
                await app.bot.delete_webhook(drop_pending_updates=False)
                break
            except Exception as e:
                logger.warning(f"delete_webhook attempt {attempt+1}: {e}")
                await _asyncio.sleep(2)

        await app.updater.start_polling(
            drop_pending_updates=False,
            allowed_updates=["message", "channel_post", "edited_message", "edited_channel_post", "callback_query", "business_connection"]
        )
        logger.info("🤖 Бот запущен!")
        # Загружаем менеджеров Wazzup
        await load_wazzup_managers()
        # Восстанавливаем pending_links из БД после рестарта
        try:
            pending_rows = db.load_pending_links()
            for row in pending_rows:
                lk = row["link_key"]
                entry = {
                    "link_key": lk,
                    "chat_id": row["chat_id"],
                    "channel_id": row["channel_id"],
                    "wazzup_name": row["wazzup_name"],
                    "chat_type": row["chat_type"],
                }
                _pending_links[lk] = entry
            if pending_rows:
                logger.info(f"Восстановлено {len(pending_rows)} pending_links из БД")
        except Exception as e:
            logger.warning(f"load_pending_links: {e}")
        # Держим бота запущенным
        try:
            import signal
            loop = asyncio.get_event_loop()
            stop = loop.create_future()
            loop.add_signal_handler(signal.SIGTERM, stop.set_result, None)
            loop.add_signal_handler(signal.SIGINT, stop.set_result, None)
            await stop
        finally:
            await app.updater.stop()
            await app.stop()
            await app.shutdown()

    asyncio.run(run_all())

# Маппинг менеджеров МойСклад → Telegram (username или телефон)
MANAGERS_CONTACTS = {
    "Баласанян Карина Владимировна":   "@fatbob183",
    "Скляр Инесса Ионасовна":          "+79622522903",
}

# Маппинг crmUserId Wazzup → имя менеджера (заполним после первых вебхуков)
WAZZUP_MANAGERS: dict = {}

async def load_wazzup_managers():
    """Загружает список менеджеров из Wazzup API."""
    import aiohttp
    api_key = os.getenv("WAZZUP_API_KEY", "")
    if not api_key:
        return
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                "https://api.wazzup24.com/v3/users",
                headers={"Authorization": f"Bearer {api_key}"}
            ) as r:
                if r.status == 200:
                    data = await r.json()
                    for u in data.get("users", []):
                        uid = u.get("userId") or u.get("id", "")
                        name = u.get("name", "") or f"{u.get('firstName','')} {u.get('lastName','')}".strip()
                        if uid and name:
                            WAZZUP_MANAGERS[str(uid)] = name
                    logger.info(f"Wazzup managers loaded: {len(WAZZUP_MANAGERS)} — {list(WAZZUP_MANAGERS.values())}")
    except Exception as e:
        logger.warning(f"load_wazzup_managers: {e}")
# Кэш для дедупликации webhook — order_id → timestamp последней проверки
_price_check_cache: dict = {}


# Функция check_debtor_alert удалена в Фазе 5 (план 2026-05-21).
# Её роль (алертить о новом заказе клиента с просрочкой) перенесена в
# объединённый approval-алерт через notifier.check_approval_needed,
# который собирает 6-блочный светофор включая просрочку и шлёт в личку
# собственнику, а не в групповой чат.

async def process_ms_webhook(data: dict, bot):
    """Обрабатывает webhook от МойСклад — триггерит approval-алерт и логистику."""
    import time
    try:
        group_chat_id = int(os.getenv("GROUP_CHAT_ID", "0"))
        if not group_chat_id:
            return

        events = data.get("events", [])
        for event in events:
            meta = event.get("meta", {})
            entity_type = meta.get("type", "")

            # counterparty.UPDATE — отдельная ветка: алерт собственнику об
            # изменении «Дней отсрочки» (не связан со светофором заказов).
            if entity_type == "counterparty":
                cp_href = meta.get("href", "")
                if cp_href and event.get("action") == "UPDATE":
                    try:
                        await check_counterparty_delay_change(cp_href, bot, db)
                    except Exception as ex_cd:
                        logger.warning(f"check_counterparty_delay_change: {ex_cd}")
                continue

            if entity_type != "customerorder":
                continue

            order_href = meta.get("href", "")
            if not order_href:
                continue

            # Дедупликация — один заказ не чаще раза в 10 секунд
            order_id = order_href.split("/")[-1]
            now = time.time()
            last_check = _price_check_cache.get(order_id, 0)
            already_checked = now - last_check < 10
            _price_check_cache[order_id] = now

            action = event.get("action", "")
            logger.info(f"Webhook: заказ {order_id} action={action} already_checked={already_checked}")

            # Смена статуса на "Согласовано" (UPDATE) или создание сразу
            # в этом статусе (CREATE — например, через API/импорт/Salesbot)
            # → отправляем клиенту. Notifier проверяет state внутри и делает
            # атомарный claim через agreed_notifications.
            if action in ("UPDATE", "CREATE"):
                await check_order_agreed(order_href, bot, db)

            # Алерт «крупный заказ готовой продукции» (≥300 кг / ≥200 шт по
            # одной позиции из группы ГОТОВАЯ ПРОДУКЦИЯ) → Маланчуку в личку.
            # Notifier сам проверяет статус СОГЛАСОВАНО и делает атомарный дедуп.
            # План: 2026-07-15-алерт-крупный-заказ-готовая-продукция.md
            if action in ("UPDATE", "CREATE"):
                await check_bulk_production_order(order_href, bot, db)

            # Пинг ответственному менеджеру при переводе заказа в «НЕ СОГЛ. ЦЕНА / ОПЛАТА / информация».
            # Notifier сам проверяет state и делает атомарный дедуп через
            # not_agreed_notifications (UNIQUE order_id+sum_hash).
            # План: 2026-07-16-алерт-заказ-не-согласован.md
            if action in ("UPDATE", "CREATE"):
                await check_order_not_agreed(order_href, bot, db)

            # Объединённый алерт «На согласовании» / «ЗА ЛИМИТОМ» — собственнику
            # (план 2026-05-21, Фаза 3). Notifier сам проверяет state и делает
            # атомарный дедуп через pending_approval_alerts (UNIQUE order_id+sum_hash).
            # Заменил собой старые check_debtor_alert (в группу PRO) и self-standing
            # check_order_prices alert (в личку) — оба выпилены в Фазе 5.
            # 16.06.2026: задержка 60 сек, чтобы webhook-autofill «Даты планируемой
            # оплаты» успел отработать, и светофор уходил собственнику с уже
            # заполненной датой. Дубли при CREATE+UPDATE гасит UNIQUE pending_approval_alerts.
            if action in ("UPDATE", "CREATE"):
                from notifier import check_approval_needed
                async def _delayed_approval(href=order_href):
                    try:
                        await asyncio.sleep(60)
                        await check_approval_needed(href, bot, db)
                    except Exception as ex_app:
                        logger.warning(f"delayed check_approval_needed({order_id}): {ex_app}")
                asyncio.create_task(_delayed_approval())

            # Сторож: заказ ниже прайса ушёл в работу без согласования собственника.
            # Через 90 сек – чтобы кнопка «Согласовано» светофора успела отметиться.
            # План: 2026-09-22-сторож-заказ-ниже-прайса-без-согласования.md
            if action == "UPDATE":
                from price_watch import check_order_href as _price_watch_check
                async def _delayed_price_watch(href=order_href, oid=order_id):
                    try:
                        await asyncio.sleep(90)
                        await _price_watch_check(href, bot)
                    except Exception as ex_pw:
                        logger.warning(f"delayed price_watch({oid}): {ex_pw}")
                asyncio.create_task(_delayed_price_watch())

            # Позиция удалена из заказа, который уже собирается → в группу PRO.
            # Задержка 45 сек: аудит МС пишется чуть позже webhook'а. Дедуп —
            # position_removed_notifications (order_id + момент правки + позиция).
            # План: 2026-08-19-алерт-удалена-позиция-при-сборке.md
            if action == "UPDATE":
                from notifier import check_positions_removed, check_rollback
                async def _delayed_removed(href=order_href, oid=order_id):
                    try:
                        await asyncio.sleep(45)
                        await check_positions_removed(href, bot, db)
                        await check_rollback(href, bot, db)
                    except Exception as ex_pr:
                        logger.warning(f"delayed check_positions_removed({oid}): {ex_pr}")
                asyncio.create_task(_delayed_removed())

            # Проверяем логистику — при создании И при правках заказа.
            # CREATE-only не работал: при создании адрес и дата отгрузки обычно
            # ещё пустые, менеджер заполняет их следующим сохранением.
            # Дедуп внутри (logistics_validity_notifications) гасит повторы.
            if action in ("CREATE", "UPDATE"):
                async def _logi_check(href=order_href):
                    try:
                        await check_order_logistics_validity(href, bot, group_chat_id)
                    except Exception as ex_lg:
                        logger.warning(f"check_order_logistics_validity({order_id}): {ex_lg}")
                asyncio.create_task(_logi_check())

            # Время приёмки не проставлено → пинг менеджеру в личку. Модуль сам
            # проверяет статус: реагируем только на «Согласован» (заказ сформирован),
            # иначе бот пинал бы менеджера прямо во время заполнения заказа.
            # Дедуп общий с крон-джобой (delivery_window_alerts).
            # План: 2026-09-11-алерт-менеджеру-время-приёмки-не-проставлено.
            if action in ("CREATE", "UPDATE"):
                from delivery_window_check import check_one as _window_check_one
                async def _window_check(href=order_href):
                    try:
                        await _window_check_one(href, bot, db)
                    except Exception as ex_w:
                        logger.warning(f"delivery_window_check({order_id}): {ex_w}")
                asyncio.create_task(_window_check())

            # Реактивная автоподстановка «Даты планируемой оплаты» — сразу
            # после сохранения заказа (16.06.2026). Cron в JobQueue остаётся
            # safety-net на 10 мин против потерь webhook'а.
            if action in ("UPDATE", "CREATE") and os.getenv("PAYMENT_PLANNED_AUTOFILL_ENABLED", "").strip().lower() in {"1","true","yes"}:
                try:
                    from moysklad import payment_planned_autofill_tick
                    res_af = await payment_planned_autofill_tick(db, order_id=order_id)
                    if res_af.get("patched", 0) > 0:
                        logger.info(f"payment_planned_autofill webhook({order_id}): {res_af}")
                except Exception as ex_af:
                    logger.warning(f"payment_planned_autofill webhook({order_id}): {ex_af}")

            # Аудит «Дата планируемой оплаты» (план 2026-05-20-автоподстановка, Фаза 3).
            # Включается env-флагом PAYMENT_PLANNED_AUTOFILL_ENABLED. Слой 1 — self-write
            # маркер не алертит на собственный PATCH. Слой 2 — запись в audit. Слой 3 — TG.
            if action == "UPDATE" and os.getenv("PAYMENT_PLANNED_AUTOFILL_ENABLED", "").strip().lower() in {"1","true","yes"}:
                try:
                    await check_payment_planned_audit(order_href, bot, db)
                except Exception as ex_aud:
                    logger.warning(f"check_payment_planned_audit({order_id}): {ex_aud}")

    except Exception as e:
        logger.error(f"process_ms_webhook: {e}")


async def check_counterparty_delay_change(cp_href: str, bot, db):
    """При UPDATE контрагента: если «Дней отсрочки» сменилось vs snapshot — TG-алерт.

    Первый encounter (snapshot отсутствует) = baseline без алерта.
    Кто менял — берём из /entity/counterparty/{id}/audit.
    """
    from moysklad import get_headers, MS_BASE, _DAYS_DELAY_ATTR_NAME
    import aiohttp

    cp_url = cp_href.split("?")[0]
    agent_id = cp_url.rstrip("/").split("/")[-1]

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{cp_url}?expand=attributes", headers=get_headers()) as resp:
            if resp.status != 200:
                return
            cp = await resp.json()

        agent_name = cp.get("name") or ""
        new_delay = None
        for a in cp.get("attributes", []) or []:
            if a.get("name") == _DAYS_DELAY_ATTR_NAME:
                v = a.get("value")
                if isinstance(v, (int, float)):
                    new_delay = int(v)
                break

        if new_delay is None:
            return  # отсрочка не задана — не трекаем

        try:
            old_delay = db.get_counterparty_delay_snapshot(agent_id)
        except Exception as ex:
            logger.warning(f"get_counterparty_delay_snapshot({agent_id}): {ex}")
            return

        # Baseline: первый раз видим контрагента — записываем без алерта
        if old_delay is None:
            try:
                db.upsert_counterparty_delay_snapshot(agent_id, agent_name, new_delay)
            except Exception as ex:
                logger.warning(f"upsert_counterparty_delay_snapshot baseline({agent_id}): {ex}")
            return

        if old_delay == new_delay:
            return  # ничего не изменилось

        # Изменение → определяем кто менял (best-effort)
        changed_by = "unknown"
        try:
            async with session.get(f"{MS_BASE}/entity/counterparty/{agent_id}/audit", headers=get_headers()) as resp_a:
                if resp_a.status == 200:
                    adata = await resp_a.json()
                    rows = adata.get("rows", []) or []
                    if rows:
                        emp = (rows[0].get("employee") or {})
                        changed_by = emp.get("name") or "unknown"
        except Exception:
            pass

        # TG-алерт собственнику
        try:
            owner_id = int(os.getenv("OWNER_CHAT_ID", "0") or 0)
            if owner_id:
                text = (
                    f"📋 *Контрагент:* [{agent_name}]"
                    f"(https://online.moysklad.ru/app/#company/edit?id={agent_id})\n"
                    f"«Дней отсрочки» изменено: *{old_delay} → {new_delay}* дн.\n"
                    f"Изменил: {changed_by}"
                )
                await bot.send_message(chat_id=owner_id, text=text, parse_mode="Markdown", disable_web_page_preview=True)
        except Exception as ex:
            logger.warning(f"counterparty_delay alert send: {ex}")

        # Обновляем snapshot
        try:
            db.upsert_counterparty_delay_snapshot(agent_id, agent_name, new_delay)
        except Exception as ex:
            logger.warning(f"upsert_counterparty_delay_snapshot after-alert({agent_id}): {ex}")


async def _find_ppm_change_author(session, order_id: str, current_date):
    """Кто поставил текущую «Дату планируемой оплаты» — из аудита МС.

    Возвращает (who, old_date) — ФИО сотрудника и предыдущее значение даты,
    либо ("unknown", None) если событие не нашлось.

    ВАЖНО: в строках `/entity/customerorder/{id}/audit` НЕТ объекта `employee`
    (проверено 07.09.2026, даже с `expand=employee` — null). Есть только `uid`
    вида `karina@vicpure`. Прежний код читал `employee.name` → в алерте всегда
    было «менеджером unknown». Резолвим uid через справочник сотрудников.
    """
    from moysklad import get_headers, MS_BASE, _PPM_INITIAL_ATTR_NAME
    from notifier import _employee_name_by_uid
    from datetime import datetime as _dt

    def _parse(v):
        # В diff аудита кастомная дата приходит как «2026-09-21T15:40».
        if not v:
            return None
        try:
            return _dt.strptime(str(v)[:16], "%Y-%m-%dT%H:%M").date()
        except Exception:
            try:
                return _dt.strptime(str(v)[:19], "%Y-%m-%d %H:%M:%S").date()
            except Exception:
                return None

    headers = get_headers()
    try:
        async with session.get(
            f"{MS_BASE}/entity/customerorder/{order_id}/audit",
            headers=headers, params={"limit": 100},
        ) as resp:
            if resp.status != 200:
                return "unknown", None
            rows = (await resp.json()).get("rows", []) or []
    except Exception:
        return "unknown", None

    for row in rows:  # rows отсортированы от свежих к старым
        diff = (row.get("diff") or {}).get(_PPM_INITIAL_ATTR_NAME)
        if not isinstance(diff, dict):
            continue
        new_date = _parse(diff.get("newValue"))
        if current_date is not None and new_date != current_date:
            continue  # правка более старая, чем текущее значение поля
        who = await _employee_name_by_uid(row.get("uid", ""), headers)
        return who, _parse(diff.get("oldValue"))
    return "unknown", None


async def _ppm_follow_delivery_move(session, db, order, agent_id, current_date,
                                    last_entry, base_dt, delay, expected_dt):
    """Бот поставил дату оплаты, потом перенесли отгрузку — пересчитываем.

    Решено 08.10.2026 (заказ 04519: бот поставил 20.10 от отгрузки 06.10,
    отгрузку перенесли на 08.10, по договору стало 22.10). Пересчёт только
    если последняя запись журнала — автоподстановка бота с этой же датой
    (ручную правку менеджера не трогаем) и сдвинулась именно отгрузка:
    база, от которой бот считал (дата − отсрочка из записи), ≠ текущей.
    Смена «Дней отсрочки» у клиента по-прежнему не пересчитывает.
    """
    import re
    from datetime import timedelta
    from moysklad import (MS_BASE, get_headers, _PPM_INITIAL_ATTR_NAME,
                          _autofill_get_attr_meta, _autofill_fmt_ms_dt)

    if not last_entry or "autofill" not in (last_entry.get("source") or ""):
        return
    if last_entry.get("new_date") != current_date:
        return
    m = re.search(r"delay=(\d+)", last_entry.get("changed_by") or "")
    if not m:
        return
    old_base = current_date - timedelta(days=int(m.group(1)))
    if old_base == base_dt.date() or expected_dt.date() == current_date:
        return

    order_id_v = order.get("id")
    meta = await _autofill_get_attr_meta(session, "customerorder", _PPM_INITIAL_ATTR_NAME)
    if not meta:
        return
    value = _autofill_fmt_ms_dt(expected_dt)
    db.mark_bot_self_write(order_id_v, "ppm_initial", value)
    headers = dict(get_headers())
    headers["X-Lognex-WebHook-Disable"] = "1"
    body = {"attributes": [{
        "meta": {
            "href": f"{MS_BASE}/entity/customerorder/metadata/attributes/{meta.get('id')}",
            "type": "attributemetadata", "mediaType": "application/json",
        },
        "value": value,
    }]}
    async with session.put(f"{MS_BASE}/entity/customerorder/{order_id_v}",
                           headers=headers, json=body) as resp:
        if resp.status not in (200, 201):
            logger.error(f"ppm follow delivery {order_id_v}: {resp.status} {(await resp.text())[:200]}")
            return
    db.log_payment_planned_audit(
        order_id=order_id_v, order_name=order.get("name"),
        agent_id=agent_id, agent_name=((order.get("agent") or {}).get("name") or ""),
        old_date=current_date, new_date=expected_dt.date(),
        expected_date=expected_dt.date(),
        changed_by=f"bot:autofill(delay={delay})",
        source="webhook_autofill_delivery_move",
    )
    logger.info(f"ppm {order.get('name')}: {current_date} → {expected_dt.date()} (отгрузка перенесена с {old_base})")


async def check_payment_planned_audit(order_href: str, bot, db):
    """Проверяет «Дату планируемой оплаты» после UPDATE-webhook'а.

    Если значение отличается от расчётного (counterparty.days_delay + order.moment),
    и это не самопатч бота (см. слой 1) — алерт собственнику + запись в audit log.
    Без авто-revert — alert-only (план Фаза 3, решение #8).
    """
    from moysklad import get_headers, MS_BASE, _PPM_INITIAL_ATTR_NAME, _DAYS_DELAY_ATTR_NAME, _autofill_fmt_ms_dt
    import aiohttp
    from datetime import datetime, timedelta

    order_url = order_href.split("?")[0]
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{order_url}?expand=agent,attributes", headers=get_headers()) as resp:
            if resp.status != 200:
                return
            order = await resp.json()

        order_id_v = order.get("id")
        order_name = order.get("name")
        agent = order.get("agent") or {}
        agent_id = agent.get("id")
        if not agent_id:
            href = (agent.get("meta") or {}).get("href") or ""
            if href:
                agent_id = href.rstrip("/").split("/")[-1] or None
        if not agent_id:
            return

        current_raw = None
        for a in order.get("attributes", []) or []:
            if a.get("name") == _PPM_INITIAL_ATTR_NAME:
                current_raw = a.get("value")
                break
        if not current_raw:
            return  # поле пустое, ничего сверять

        # Исторические заказы — бот не имел контроля над ними до 16.06.2026.
        # Если в payment_planned_audit нет ни одной записи cron/webhook_autofill
        # по этому order_id — менеджер когда-то поставил дату руками, и сверять
        # её с расчётной по сегодняшней отсрочке бессмысленно. Поймали на
        # ООО Фелиса (заказ от апреля).
        # База недоступна — молчим: без неё не работает ни дедуп, ни «это бот
        # сам ставил», и каждое сохранение заказа даёт алерт. 08.10.2026 при
        # перезапуске PostgreSQL Amvera заказ 04519 прислал 4 одинаковых.
        try:
            if not db.has_bot_autofill_for_order(order_id_v):
                return
        except Exception as ex:
            logger.warning(f"has_bot_autofill_for_order({order_id_v}): {ex} — алерт пропущен")
            return

        # Слой 1: если это наш самопатч — гасим без алерта
        try:
            if db.consume_bot_self_write(order_id_v, "ppm_initial", str(current_raw), ttl_seconds=60):
                return
        except Exception as ex:
            logger.warning(f"consume_self_write({order_id_v}): {ex}")

        # Считаем expected
        async with session.get(f"{MS_BASE}/entity/counterparty/{agent_id}?expand=attributes", headers=get_headers()) as resp_cp:
            if resp_cp.status != 200:
                return
            cp = await resp_cp.json()
        delay = 0
        delay_filled = False
        for a in cp.get("attributes", []) or []:
            if a.get("name") == _DAYS_DELAY_ATTR_NAME:
                v = a.get("value")
                if isinstance(v, (int, float)):
                    delay = int(v)
                    delay_filled = True
                break

        # База расчёта — План.дата отгрузки (deliveryPlannedMoment); фолбэк на moment.
        # Решено 16.06.2026: отсрочка считается от факта отгрузки.
        base_raw = order.get("deliveryPlannedMoment") or order.get("moment") or ""
        try:
            base_dt = datetime.strptime(base_raw[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            return
        expected_dt = base_dt + timedelta(days=delay)
        expected_value = _autofill_fmt_ms_dt(expected_dt)

        # Сравниваем по дате, не по строке — иначе любой UPDATE заказа (позиции,
        # комментарий, статус) на котором МС перепишет time-компонент даты с
        # «20:00:00.000» на «14:43:00.000» поднимает ложный алерт. 16.06.2026
        # поймали на заказе 02571 (Скляр→Дубинин редактировали позиции).
        current_date_cmp = None
        try:
            current_dt_cmp = datetime.strptime(str(current_raw)[:19], "%Y-%m-%d %H:%M:%S")
            current_date_cmp = current_dt_cmp.date()
        except Exception:
            pass

        # Что мы в последний раз видели/логировали по этому заказу. Дедуп строим
        # на значении даты, а не на факте webhook'а: расхождение с расчётной
        # живёт до конца жизни заказа, а UPDATE прилетает на каждое сохранение
        # (статус, позиции, комментарий) — иначе одна правка алертит по разу
        # на каждое сохранение (07.09.2026, заказы 03951/03952).
        last_entry = None
        try:
            last_entry = db.get_last_payment_planned_entry(order_id_v)
        except Exception as ex:
            logger.warning(f"get_last_payment_planned_entry({order_id_v}): {ex}")
        last_logged_date = (last_entry or {}).get("new_date")

        if current_date_cmp is not None and current_date_cmp == expected_dt.date():
            # Дата совпадает — алертить не о чем. Но если раньше она была
            # «неправильной», фиксируем возврат к расчётной: иначе следующая
            # такая же правка утонет в дедупе.
            if last_logged_date is not None and last_logged_date != current_date_cmp:
                try:
                    db.log_payment_planned_audit(
                        order_id=order_id_v, order_name=order_name,
                        agent_id=agent_id, agent_name=(agent.get("name") or ""),
                        old_date=last_logged_date, new_date=current_date_cmp,
                        expected_date=expected_dt.date(), changed_by="—",
                        source="webhook_match",
                    )
                except Exception as ex:
                    logger.warning(f"audit log match({order_id_v}): {ex}")
            return

        # Дата отличается от expected, но если бот сам когда-либо ставил это
        # значение — значит у контрагента позже изменилась отсрочка, реальной
        # правки от менеджера не было. Не алертим (история есть в audit-логе).
        # Поймали 16.06.2026 на ООО Печи: бот поставил 01.07 при отсрочке 14
        # дн, потом отсрочка стала 21 дн, expected стал 08.07 — но менеджер
        # дату не трогал.
        if current_date_cmp is not None:
            try:
                if db.was_payment_planned_set_by_bot(order_id_v, current_date_cmp):
                    await _ppm_follow_delivery_move(
                        session, db, order, agent_id, current_date_cmp,
                        last_entry, base_dt, delay, expected_dt,
                    )
                    return
            except Exception as ex:
                logger.warning(f"was_payment_planned_set_by_bot({order_id_v}): {ex}")

        # Про это значение уже алертили — молчим. Повторный алерт имеет смысл
        # только когда менеджер поставил НОВУЮ дату.
        if current_date_cmp is not None and last_logged_date == current_date_cmp:
            return

        current_date = current_date_cmp
        agent_name = agent.get("name") or ""

        # Кто менял: uid из аудита → ФИО. Поля employee в строках аудита нет.
        changed_by, old_date = await _find_ppm_change_author(
            session, order_id_v, current_date,
        )
        if old_date is None:
            old_date = last_logged_date

        try:
            db.log_payment_planned_audit(
                order_id=order_id_v,
                order_name=order_name,
                agent_id=agent_id,
                agent_name=agent_name,
                old_date=old_date,
                new_date=current_date,
                expected_date=expected_dt.date(),
                changed_by=changed_by,
                source="webhook_update",
            )
        except Exception as ex:
            logger.warning(f"audit log({order_id_v}): {ex}")

        # TG-алерт собственнику
        try:
            owner_id_raw = os.getenv("OWNER_CHAT_ID", "")
            owner_id = int(owner_id_raw) if owner_id_raw else None
        except ValueError:
            owner_id = None
        if not owner_id:
            return

        href_order = f"https://online.moysklad.ru/app/#customerorder/edit?id={order_id_v}"
        # Подчёркивания экранируем: parse_mode=Markdown делал из
        # /payment_planned_history курсив «/payment*planned*history».
        delay_note = (
            f"отсрочка {delay} дн."
            if delay_filled
            else "«Дней отсрочки» в карточке контрагента не заполнено, считаем 0"
        )
        text = (
            f"⚠️ Заказ {order_name or '—'} [{agent_name or '—'}]({href_order}): "
            f"«Дата планируемой оплаты» изменена\n"
            f"Кто менял: {changed_by}\n"
            f"Было: {old_date.strftime('%d.%m.%Y') if old_date else '—'} → "
            f"стало: {current_date.strftime('%d.%m.%Y') if current_date else '—'}\n"
            f"Ожидалось по договору: {expected_dt.date().strftime('%d.%m.%Y')} ({delay_note})\n"
            f"История: /payment\\_planned\\_history {order_id_v}"
        )
        try:
            await bot.send_message(
                chat_id=owner_id, text=text, parse_mode="Markdown",
                disable_web_page_preview=True,
            )
        except Exception as ex:
            logger.warning(f"check_payment_planned_audit: TG send failed: {ex}")


async def cmd_payment_planned_autofill_test(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """OWNER-only. Тест cron-tick'а автоподстановки «Дата планируемой оплаты».

    /payment_planned_autofill_test                — dry-run за 24ч (без PATCH)
    /payment_planned_autofill_test <order_id>     — dry-run одного заказа
    /payment_planned_autofill_test live           — реальный PATCH за 24ч
    /payment_planned_autofill_test live <order_id> — реальный PATCH одного заказа
    """
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        await update.message.reply_text("⛔ Только для руководителя.")
        return

    args = list(context.args or [])
    live = False
    target_order_id = None
    if args and args[0].lower() == "live":
        live = True
        args.pop(0)
    if args:
        target_order_id = args[0]

    from moysklad import payment_planned_autofill_tick
    await update.message.reply_text(
        f"⏳ Запускаю autofill_tick {'(LIVE PATCH)' if live else '(dry-run)'}"
        + (f" для заказа {target_order_id}" if target_order_id else " за 24ч окно")
    )
    try:
        res = await payment_planned_autofill_tick(
            db, hours_back=24, order_id=target_order_id, dry_run=not live,
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")
        return

    lines = [
        f"Результат autofill_tick {'(LIVE)' if live else '(dry-run)'}:",
        f"  обработано: {res.get('processed')}",
        f"  PATCH: {res.get('patched')}",
        f"  skip filled: {res.get('skipped_filled')}",
        f"  skip no agent: {res.get('skipped_no_agent')}",
        f"  PATCH failed: {res.get('skipped_patch_failed')}",
        f"  zero-delay alerts: {len(res.get('zero_alerts') or [])}",
    ]
    if res.get("errors"):
        lines.append("Errors:")
        for e in (res.get("errors") or [])[:5]:
            lines.append(f"  {e}")
    alerts = res.get("zero_alerts") or []
    if alerts:
        lines.append("")
        lines.append("Заказы без отсрочки (топ 10):")
        for a in alerts[:10]:
            lines.append(
                f"  • {a.get('agent_name') or '—'} — {a.get('sum_rub'):,.0f} ₽  ({a.get('order_id')})".replace(",", " ")
            )
    await update.message.reply_text("\n".join(lines))


async def cmd_payment_planned_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """OWNER-only. История изменений «Дата планируемой оплаты» по заказу.

    /payment_planned_history <order_id>
    """
    if not update.effective_user or update.effective_user.id != OWNER_CHAT_ID:
        await update.message.reply_text("⛔ Только для руководителя.")
        return
    if not context.args:
        await update.message.reply_text("Формат: /payment_planned_history <order_id>")
        return
    order_id_q = context.args[0].strip()
    rows = db.get_payment_planned_history(order_id_q, limit=50)
    if not rows:
        await update.message.reply_text(f"По заказу {order_id_q} истории нет.")
        return
    lines = [f"История «Даты планируемой оплаты» — заказ {order_id_q}"]
    name_set = False
    for r in rows:
        if not name_set and (r.get("agent_name") or r.get("order_name")):
            lines.append(f"Клиент: {r.get('agent_name') or '—'} · заказ: {r.get('order_name') or '—'}")
            name_set = True
        ts = r.get("ts")
        ts_s = ts.strftime("%d.%m.%Y %H:%M") if ts else "—"
        nd = r.get("new_date")
        nd_s = nd.strftime("%d.%m.%Y") if nd else "—"
        exp = r.get("expected_date")
        exp_s = exp.strftime("%d.%m.%Y") if exp else "—"
        lines.append(
            f"{ts_s} · {r.get('source') or '—'} · {r.get('changed_by') or '—'} · "
            f"new={nd_s} (ожид={exp_s})"
        )
    await update.message.reply_text("\n".join(lines))

async def check_order_logistics_validity(order_href: str, bot, group_chat_id: int):
    """Проверяет заказ при сохранении на две ошибки формирования логистики.

    (1) Маршрутный день — город адреса доставки vs день недели даты отгрузки
        (Истра/Красногорск/Звенигород едут по понедельникам и т.д., справочник
        DELIVERY_SCHEDULE_RAW в moysklad.py).
    (2) Протухшая граница «Окна доставки с/до (время)» — дата в поле не равна
        дате отгрузки, значит значение осталось от прошлого заказа клиента
        (кейс 03729: окно «с» 14.07 при отгрузке 25.08). Мост логистики такую
        границу игнорирует и разворачивает окно на весь день — узкий слот
        приёмки теряется и у логиста, и у водителя. Править поле в МойСкладе
        агенту нельзя (МС read-only), поэтому лечим пингом менеджеру.

    Висит на CREATE и UPDATE. Раньше проверка дня стояла только на CREATE, а
    при создании заказа адрес и дата отгрузки, как правило, ещё пустые —
    менеджер заполняет их следующим сохранением, и проверка молча выходила.

    Дедуп — logistics_validity_notifications, ключ (заказ, вид проверки,
    отпечаток данных): повторные UPDATE по тем же данным молчат, а правка
    даты/адреса/окна меняет отпечаток — при новой ошибке алерт придёт снова.

    План: 2026-08-25-логистика-валидация-формирования-заказов.md
    """
    try:
        from moysklad import check_delivery_schedule, get_headers, MS_BASE
        import aiohttp

        async with aiohttp.ClientSession() as session:
            url = order_href.split("?")[0]
            async with session.get(url, headers=get_headers()) as resp:
                if resp.status != 200:
                    return
                order = await resp.json()

        address = order.get("shipmentAddress", "")
        delivery_date = order.get("deliveryPlannedMoment", "")
        order_name = order.get("name", "")
        order_id = order.get("id", "")

        if not delivery_date:
            logger.info(f"logistics_validity: заказ {order_name} — нет даты отгрузки, пропускаем")
            return

        # Не алертим старые заказы (старше 3 дней)
        from datetime import datetime, timezone, timedelta
        try:
            delivery_dt = datetime.fromisoformat(delivery_date.replace("Z", "+00:00"))
            if delivery_dt.tzinfo is None:
                delivery_dt = delivery_dt.replace(tzinfo=timezone.utc)
            if delivery_dt < datetime.now(timezone.utc) - timedelta(days=3):
                logger.info(f"logistics_validity: заказ {order_name} старый ({delivery_date}), пропускаем")
                return
        except Exception:
            pass

        deliv_day = delivery_date[:10]
        MONTHS = ["янв","фев","мар","апр","май","июн","июл","авг","сен","окт","ноя","дек"]

        def _fmt_day(iso_day: str) -> str:
            from datetime import date as _date
            try:
                d = _date.fromisoformat(iso_day)
                return f"{d.day} {MONTHS[d.month-1]}"
            except Exception:
                return iso_day

        blocks = []          # тексты блоков алерта
        claims = []          # (issue_kind, fingerprint) — клеймим только если есть что слать

        # --- Проверка 1: маршрутный день города ---
        if address:
            day_res = await check_delivery_schedule(address, delivery_date)
            if not day_res.get("ok"):
                city = day_res["city"].capitalize()
                weekday = day_res["weekday"]
                # «по понедельникам» вместо склонения названия города: падежи
                # городов из справочника не нагибаем, дни — фиксированный набор.
                WEEKDAY_PLURAL = {
                    "понедельник": "понедельникам",
                    "вторник": "вторникам",
                    "среда": "средам",
                    "четверг": "четвергам",
                    "пятница": "пятницам",
                    "суббота": "субботам",
                    "воскресенье": "воскресеньям",
                }
                allowed_pl = ", ".join(WEEKDAY_PLURAL.get(d.lower(), d)
                                       for d in day_res["allowed_days"])
                allowed_txt = (f"возим по {allowed_pl}" if allowed_pl
                               else "маршрутный день не задан")
                blocks.append(
                    f"📅 Отгрузка: *{_fmt_day(day_res['date'])}, {weekday}*\n"
                    f"❌ {city} — {allowed_txt}"
                )
                claims.append(("day", f"{deliv_day}|{address.strip().lower()}"))

        # --- Проверка 2: границы окна доставки на чужую дату ---
        # Значения атрибутов МС — строки вида «2026-07-14 08:01:00.000».
        win_raw = {}
        for a in order.get("attributes", []) or []:
            nm = a.get("name")
            if nm == "Окно доставки с (время)":
                win_raw["с"] = (a.get("value") or "")
            elif nm == "Окно доставки до (время)":
                win_raw["до"] = (a.get("value") or "")

        stale = []
        for label in ("с", "до"):
            val = (win_raw.get(label) or "").strip()
            if not val:
                continue
            if val[:10] != deliv_day:
                stale.append((label, val))

        if stale:
            lines = [f"⏰ *Окно доставки стоит на другую дату*"]
            # Показываем только ДАТУ границы: время в атрибутах МС приходит из
            # API в своей таймзоне и может расходиться с тем, что менеджер видит
            # в вебе на час — суть алерта в дате, её и печатаем.
            for label, val in stale:
                lines.append(f"«{label}»: {_fmt_day(val[:10])}")
            lines.append(f"Отгрузка: *{_fmt_day(deliv_day)}*")
            lines.append("Поле осталось от прошлого заказа. Логистика такую границу "
                         "не берёт — окно разворачивается на весь день, слот приёмки теряется.")
            blocks.append("\n".join(lines))
            claims.append(("window", f"{deliv_day}|{win_raw.get('с','')}|{win_raw.get('до','')}"))

        if not blocks:
            return

        # Клеймим — шлём, только если хотя бы один вид проверки ещё не отправлялся
        fresh = []
        for kind, fp in claims:
            try:
                if db.try_claim_logistics_validity(order_id, kind, fp):
                    fresh.append(kind)
            except Exception as ex_db:
                logger.warning(f"logistics_validity claim({order_name}, {kind}): {ex_db}")
                fresh.append(kind)   # БД недоступна — лучше продублировать, чем промолчать
        if not fresh:
            logger.info(f"logistics_validity: заказ {order_name} — уже алертили, молчим")
            return
        blocks = [b for (kind, _), b in zip(claims, blocks) if kind in fresh]

        # Имя клиента и менеджера — только когда алерт реально уходит
        agent_href = order.get("agent", {}).get("meta", {}).get("href", "")
        owner_href = order.get("owner", {}).get("meta", {}).get("href", "")
        client_name = ""
        manager_name = ""

        async with aiohttp.ClientSession() as session:
            from moysklad import get_headers
            if agent_href:
                async with session.get(agent_href, headers=get_headers()) as r:
                    if r.status == 200:
                        d = await r.json()
                        client_name = d.get("name", "")
            if owner_href:
                async with session.get(owner_href, headers=get_headers()) as r:
                    if r.status == 200:
                        d = await r.json()
                        manager_name = d.get("name", "")

        head = (
            f"🚛 *Несоответствие логистики*\n\n"
            f"👤 {client_name} | Заказ №{order_name}\n"
            f"👔 Менеджер: {manager_name}\n"
            f"📍 Адрес: {address or '—'}"
        )
        text = head + "\n\n" + "\n\n".join(blocks)

        await bot.send_message(
            chat_id=group_chat_id,
            text=text,
            parse_mode="Markdown"
        )
        logger.info(f"Логистика алерт: заказ {order_name}, виды: {', '.join(fresh)}")

    except Exception as e:
        logger.error(f"check_order_logistics_validity: {e}", exc_info=True)

if __name__ == "__main__":
    main()
