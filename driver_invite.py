"""Привязка водителя к машине по личной ссылке из «Развозки» (17.12.2026).

Логист на razvozka.f2b.group/drivers жмёт «Пригласить» → ссылка t.me/<бот>?start=drv_<код>.
Водитель жмёт «Запустить» → эта функция: код живой (7 дней, не использован) →
прежние водители машины сняты, этот – активный водитель машины, вход в бот без пароля.
Таблицы: driver_invites (создаёт «Развозка»), drivers. План:
plans/2026-12-17-водители-машин-в-развозке.md (второй мозг).
"""
import logging

logger = logging.getLogger(__name__)
INVITE_DAYS = 7


def bind(db, code: str, user) -> dict | None:
    """Возвращает {'unit_id', 'fio'} при успехе, None – код не найден/просрочен/использован."""
    inv = db._fetchone(
        "SELECT code, unit_id, fio FROM driver_invites WHERE code=%s AND used_at IS NULL "
        "AND created_at > now() - make_interval(days => %s)", (code, INVITE_DAYS))
    if not inv:
        return None
    uid, fio = inv["unit_id"], inv["fio"]
    db._execute("ALTER TABLE drivers ADD COLUMN IF NOT EXISTS fio TEXT")
    db._execute("ALTER TABLE drivers ADD COLUMN IF NOT EXISTS tg_username TEXT")
    db._execute("ALTER TABLE drivers ADD COLUMN IF NOT EXISTS bound_at TIMESTAMPTZ")
    db._execute("UPDATE drivers SET active=false WHERE unit_id=%s AND chat_id<>%s", (uid, user.id))
    db._execute(
        """INSERT INTO drivers (chat_id, name, active, unit_id, fio, tg_username, bound_at)
           VALUES (%s, %s, TRUE, %s, %s, %s, now())
           ON CONFLICT (chat_id) DO UPDATE SET name=EXCLUDED.name, active=TRUE,
             unit_id=EXCLUDED.unit_id, fio=EXCLUDED.fio, tg_username=EXCLUDED.tg_username,
             bound_at=now()""",
        (user.id, fio, uid, fio, user.username or None))
    db._execute("UPDATE driver_invites SET used_chat_id=%s, used_at=now() WHERE code=%s",
                (user.id, code))
    # Логист явно пригласил – снимаем блок, если он был (водитель важнее старой отметки).
    db._execute("UPDATE manager_chats SET is_blocked=FALSE WHERE user_id=%s", (user.id,))
    db.set_start_ok(user.id, user.full_name)
    logger.info(f"driver_invite: {user.id} @{user.username} → unit {uid} ({fio})")
    return {"unit_id": uid, "fio": fio}
