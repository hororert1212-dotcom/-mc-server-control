import asyncio
import hashlib
import hmac
import json
import logging
import os
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton, LabeledPrice, PreCheckoutQuery,
)
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("mcsc")

BOT_TOKEN = os.environ["BOT_TOKEN"]
DATABASE_URL = os.environ["DATABASE_URL"]
PUBLIC_URL = os.environ["RENDER_EXTERNAL_URL"].rstrip("/")
WEBHOOK_SECRET = os.environ["WEBHOOK_SECRET"]
ADMIN_TELEGRAM_ID = int(os.environ["ADMIN_TELEGRAM_ID"])
PORT = int(os.getenv("PORT", "10000"))
WEBHOOK_PATH = f"/telegram/{WEBHOOK_SECRET}"
WEBHOOK_URL = PUBLIC_URL + WEBHOOK_PATH

FREE_REFRESH_SECONDS = 60
PRO_REFRESH_SECONDS = 5
PRO_MONTH_SECONDS = 2_592_000

bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
pool: Optional[asyncpg.Pool] = None
pending_server_names = {}
pending_grants = {}

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
  telegram_id BIGINT PRIMARY KEY,
  username TEXT,
  first_name TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS servers (
  id BIGSERIAL PRIMARY KEY,
  owner_id BIGINT NOT NULL REFERENCES users(telegram_id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  agent_token_hash TEXT NOT NULL UNIQUE,
  agent_last_seen TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  is_active BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE TABLE IF NOT EXISTS server_members (
  server_id BIGINT NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
  user_id BIGINT NOT NULL REFERENCES users(telegram_id) ON DELETE CASCADE,
  role TEXT NOT NULL CHECK (role IN ('owner','admin','operator','viewer')),
  added_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(server_id, user_id)
);
CREATE TABLE IF NOT EXISTS invitations (
  id BIGSERIAL PRIMARY KEY,
  server_id BIGINT NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
  token_hash TEXT NOT NULL UNIQUE,
  role TEXT NOT NULL DEFAULT 'viewer' CHECK (role IN ('admin','operator','viewer')),
  expires_at TIMESTAMPTZ NOT NULL,
  used_by BIGINT,
  created_by BIGINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS subscriptions (
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(telegram_id) ON DELETE CASCADE,
  plan TEXT NOT NULL CHECK (plan IN ('free','pro')),
  source TEXT NOT NULL DEFAULT 'system',
  starts_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ,
  active BOOLEAN NOT NULL DEFAULT TRUE,
  granted_by BIGINT,
  note TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS subscriptions_user_active_idx ON subscriptions(user_id, active, expires_at);
CREATE TABLE IF NOT EXISTS payments (
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT NOT NULL REFERENCES users(telegram_id) ON DELETE CASCADE,
  telegram_charge_id TEXT UNIQUE NOT NULL,
  provider_charge_id TEXT,
  plan_code TEXT NOT NULL,
  stars INTEGER NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS alert_settings (
  server_id BIGINT PRIMARY KEY REFERENCES servers(id) ON DELETE CASCADE,
  cpu_warning INTEGER NOT NULL DEFAULT 80,
  cpu_critical INTEGER NOT NULL DEFAULT 90,
  ram_warning INTEGER NOT NULL DEFAULT 80,
  ram_critical INTEGER NOT NULL DEFAULT 90,
  disk_warning INTEGER NOT NULL DEFAULT 85,
  enabled BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE TABLE IF NOT EXISTS latest_metrics (
  server_id BIGINT PRIMARY KEY REFERENCES servers(id) ON DELETE CASCADE,
  cpu REAL, ram REAL, disk REAL, players INTEGER,
  online BOOLEAN NOT NULL DEFAULT FALSE,
  tps REAL,
  sampled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS alert_state (
  server_id BIGINT NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
  metric TEXT NOT NULL,
  severity TEXT NOT NULL,
  last_sent_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(server_id, metric)
);
CREATE TABLE IF NOT EXISTS events (
  id BIGSERIAL PRIMARY KEY,
  user_id BIGINT,
  server_id BIGINT,
  event_type TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS performance_samples (
  id BIGSERIAL PRIMARY KEY,
  update_type TEXT NOT NULL,
  duration_ms REAL NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS command_queue (
  id BIGSERIAL PRIMARY KEY,
  server_id BIGINT NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
  command TEXT NOT NULL,
  requested_by BIGINT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  result TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ
);
"""

def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()

def is_admin(user_id: int) -> bool:
    return user_id == ADMIN_TELEGRAM_ID

async def db():
    if pool is None:
        raise RuntimeError("Database is not ready")
    return pool

async def ensure_user(user):
    p = await db()
    await p.execute(
        """INSERT INTO users(telegram_id, username, first_name)
           VALUES($1,$2,$3)
           ON CONFLICT(telegram_id) DO UPDATE SET
             username=EXCLUDED.username, first_name=EXCLUDED.first_name,
             last_seen_at=now()""",
        user.id, user.username, user.first_name
    )
    await p.execute(
        """INSERT INTO subscriptions(user_id, plan, source)
           SELECT $1,'free','default'
           WHERE NOT EXISTS (
             SELECT 1 FROM subscriptions
             WHERE user_id=$1 AND active=TRUE
               AND (expires_at IS NULL OR expires_at>now())
           )""", user.id
    )

async def current_plan(user_id: int) -> str:
    p = await db()
    row = await p.fetchrow(
        """SELECT plan FROM subscriptions
           WHERE user_id=$1 AND active=TRUE
             AND (expires_at IS NULL OR expires_at > now())
           ORDER BY CASE WHEN plan='pro' THEN 0 ELSE 1 END, starts_at DESC
           LIMIT 1""", user_id
    )
    return row["plan"] if row else "free"

async def record_event(user_id, event_type, server_id=None, details=None):
    p = await db()
    await p.execute(
        "INSERT INTO events(user_id,server_id,event_type,details) VALUES($1,$2,$3,$4::jsonb)",
        user_id, server_id, event_type, json.dumps(details or {})
    )

def main_menu(user_id: int):
    rows = [
        [KeyboardButton(text="📊 Мониторинг"), KeyboardButton(text="🖥 Мои серверы")],
        [KeyboardButton(text="⌨️ Консоль"), KeyboardButton(text="👥 Игроки")],
        [KeyboardButton(text="🔔 Уведомления"), KeyboardButton(text="📜 Журнал")],
        [KeyboardButton(text="💎 Тарифы")],
    ]
    if is_admin(user_id):
        rows.append([KeyboardButton(text="🛠 Админ-панель")])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)

def admin_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📈 Общая статистика", callback_data="adm:stats")],
        [InlineKeyboardButton(text="⚡ Производительность", callback_data="adm:perf")],
        [InlineKeyboardButton(text="🎟 Выдать подписку", callback_data="adm:grant_help")],
        [InlineKeyboardButton(text="⛔ Отозвать Pro", callback_data="adm:revoke_help")],
    ])

async def user_servers(user_id: int):
    p = await db()
    return await p.fetch(
        """SELECT s.id,s.name,s.agent_last_seen,s.owner_id,m.role
           FROM servers s JOIN server_members m ON m.server_id=s.id
           WHERE m.user_id=$1 AND s.is_active=TRUE ORDER BY s.id""", user_id
    )

@dp.message(CommandStart())
async def start(message: Message):
    await ensure_user(message.from_user)
    await record_event(message.from_user.id, "start")
    # Telegram deep-link invitations use /start join_CODE.
    payload = message.text.partition(" ")[2].strip() if message.text else ""
    if payload.startswith("join_"):
        raw_code = payload[5:]
        p = await db()
        inv = await p.fetchrow(
            "SELECT * FROM invitations WHERE token_hash=$1 AND used_by IS NULL AND expires_at>now()",
            digest(raw_code)
        )
        if inv:
            async with p.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """INSERT INTO server_members(server_id,user_id,role) VALUES($1,$2,$3)
                           ON CONFLICT(server_id,user_id) DO NOTHING""",
                        inv["server_id"], message.from_user.id, inv["role"]
                    )
                    await conn.execute("UPDATE invitations SET used_by=$1 WHERE id=$2", message.from_user.id, inv["id"])
            await record_event(message.from_user.id, "invitation_accepted", inv["server_id"])
            await message.answer("Приглашение принято! Сервер добавлен с ролью viewer.", reply_markup=main_menu(message.from_user.id))
            return
        await message.answer("Ссылка-приглашение недействительна или истекла.")
    await message.answer(
        "Привет! Это <b>MC Server Control v4</b>.\n"
        "Здесь можно подключать Minecraft-серверы, следить за состоянием и управлять доступом.",
        reply_markup=main_menu(message.from_user.id)
    )

@dp.message(Command("help"))
async def help_cmd(message: Message):
    await message.answer(
        "<b>Команды</b>\n"
        "/start — главное меню\n"
        "/addserver Название — добавить сервер\n"
        "/invite ID_СЕРВЕРА — создать приглашение (владелец/админ)\n"
        "/join КОД — принять приглашение\n"
        "/grant ID ДНИ — выдать Pro (только администратор)\n"
        "/revoke ID — отозвать Pro (только администратор)\n"
        "/admin — админ-панель"
    )

@dp.message(Command("addserver"))
async def add_server(message: Message):
    await ensure_user(message.from_user)
    name = message.text.partition(" ")[2].strip()
    if not name:
        pending_server_names[message.from_user.id] = True
        await message.answer("Напиши название сервера следующим сообщением.")
        return
    await create_server(message, name)

async def create_server(message: Message, name: str):
    if len(name) > 48:
        await message.answer("Название слишком длинное. Максимум 48 символов.")
        return
    p = await db()
    plan = await current_plan(message.from_user.id)
    count = await p.fetchval("SELECT count(*) FROM servers WHERE owner_id=$1 AND is_active=TRUE", message.from_user.id)
    limit = 5 if plan == "pro" else 1
    if count >= limit:
        await message.answer(f"Лимит тарифа {plan.upper()}: {limit} сервер(а).")
        return
    raw_token = secrets.token_urlsafe(32)
    async with p.acquire() as conn:
        async with conn.transaction():
            sid = await conn.fetchval(
                "INSERT INTO servers(owner_id,name,agent_token_hash) VALUES($1,$2,$3) RETURNING id",
                message.from_user.id, name, digest(raw_token)
            )
            await conn.execute(
                "INSERT INTO server_members(server_id,user_id,role) VALUES($1,$2,'owner')",
                sid, message.from_user.id
            )
            await conn.execute("INSERT INTO alert_settings(server_id) VALUES($1)", sid)
    await record_event(message.from_user.id, "server_added", sid, {"name": name})
    await message.answer(
        f"✅ Сервер <b>{name}</b> создан. ID: <code>{sid}</code>\n\n"
        "Ключ подключения агента показывается только один раз:\n"
        f"<code>{raw_token}</code>\n\n"
        "Не отправляй его посторонним. Следующий этап — установить Windows Agent на ПК с сервером."
    )

@dp.message(F.text)
async def text_router(message: Message):
    uid = message.from_user.id
    if uid in pending_server_names:
        pending_server_names.pop(uid, None)
        await create_server(message, message.text.strip())
        return
    text_value = message.text.strip()
    if text_value == "📊 Мониторинг":
        servers = await user_servers(uid)
        if not servers:
            await message.answer("Пока нет подключённых серверов. Добавь сервер командой /addserver Название.")
            return
        p = await db()
        lines = ["<b>Мониторинг</b>"]
        for s in servers:
            m = await p.fetchrow("SELECT * FROM latest_metrics WHERE server_id=$1", s["id"])
            if m:
                status = "🟢 Онлайн" if m["online"] else "🔴 Оффлайн"
                lines.append(
                    f"\n<b>{s['name']}</b> — {status}\n"
                    f"CPU: {m['cpu'] if m['cpu'] is not None else '—'}% | "
                    f"RAM: {m['ram'] if m['ram'] is not None else '—'}% | "
                    f"Диск: {m['disk'] if m['disk'] is not None else '—'}%"
                )
            else:
                lines.append(f"\n<b>{s['name']}</b> — агент ещё не передавал данные.")
        await message.answer("\n".join(lines))
    elif text_value == "🖥 Мои серверы":
        servers = await user_servers(uid)
        if not servers:
            await message.answer("Серверов пока нет. Добавить: /addserver Название")
        else:
            lines = ["<b>Мои серверы</b>"]
            for s in servers:
                seen = s["agent_last_seen"].strftime("%d.%m %H:%M UTC") if s["agent_last_seen"] else "агент не подключён"
                lines.append(f"• <b>{s['name']}</b> — ID <code>{s['id']}</code>, роль: {s['role']}, {seen}")
            lines.append("\nДобавить сервер: /addserver Название\nПригласить участника: /invite ID_СЕРВЕРА")
            await message.answer("\n".join(lines))
    elif text_value == "⌨️ Консоль":
        await message.answer("Консоль появится после подключения Windows Agent. Выполнение команд будет доступно только Pro и участникам с ролью operator/admin/owner.")
    elif text_value == "👥 Игроки":
        await message.answer("Список игроков появится после подключения Windows Agent.")
    elif text_value == "🔔 Уведомления":
        await message.answer("Автоуведомления: CPU 80% / 90%, RAM 80% / 90%, диск 85%, сервер offline/online. Настройки порогов будут добавлены в следующем этапе агента.")
    elif text_value == "📜 Журнал":
        p = await db()
        rows = await p.fetch(
            "SELECT event_type,created_at FROM events WHERE user_id=$1 ORDER BY id DESC LIMIT 10", uid
        )
        if not rows:
            await message.answer("Журнал пока пуст.")
        else:
            await message.answer("<b>Последние события</b>\n" + "\n".join(
                f"• {r['created_at'].strftime('%d.%m %H:%M')} — {r['event_type']}" for r in rows
            ))
    elif text_value == "💎 Тарифы":
        plan = await current_plan(uid)
        await message.answer(
            f"Текущий тариф: <b>{plan.upper()}</b>\n\n"
            "<b>Free — 0 ⭐</b>\n"
            "• 1 сервер\n• Обновление метрик раз в 60 секунд\n• Мониторинг CPU/RAM/диска\n"
            "• Игроки и просмотр консоли\n• Базовые уведомления\n• История событий 24 часа\n\n"
            "<b>Pro — 49 ⭐ / 7 дней</b> (разовая покупка)\n"
            "<b>Pro — 199 ⭐ / 30 дней</b> (подписка с автопродлением, если доступна в Telegram)\n"
            "• До 5 серверов\n• Обновление метрик раз в 5 секунд при доступном агенте\n"
            "• Выполнение команд в консоли\n• Настраиваемые уведомления\n• История 30 дней\n• До 10 участников\n\n"
            "Покупки Stars будут включены после отдельного теста платежей. Администратор может выдать Pro вручную."
        )
    elif text_value == "🛠 Админ-панель":
        if not is_admin(uid):
            await message.answer("Доступ запрещён.")
            return
        await message.answer("Панель администратора:", reply_markup=admin_keyboard())

@dp.message(Command("invite"))
async def invite(message: Message):
    await ensure_user(message.from_user)
    parts = message.text.split()
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: /invite ID_СЕРВЕРА")
        return
    sid = int(parts[1])
    p = await db()
    role = await p.fetchval("SELECT role FROM server_members WHERE server_id=$1 AND user_id=$2", sid, message.from_user.id)
    if role not in ("owner", "admin"):
        await message.answer("Создавать приглашения могут только владелец и администратор сервера.")
        return
    if await current_plan(message.from_user.id) != "pro":
        await message.answer("Приглашения участников доступны в тарифе Pro.")
        return
    member_count = await p.fetchval("SELECT count(*) FROM server_members WHERE server_id=$1", sid)
    if member_count >= 10:
        await message.answer("В Pro можно добавить до 10 участников на сервер.")
        return
    raw = secrets.token_urlsafe(18)
    await p.execute(
        "INSERT INTO invitations(server_id,token_hash,role,expires_at,created_by) VALUES($1,$2,'viewer',$3,$4)",
        sid, digest(raw), datetime.now(timezone.utc) + timedelta(hours=24), message.from_user.id
    )
    me = await bot.get_me()
    await message.answer(f"Приглашение на 24 часа (роль viewer):\nhttps://t.me/{me.username}?start=join_{raw}")

@dp.message(Command("join"))
async def join(message: Message):
    await ensure_user(message.from_user)
    parts = message.text.split(maxsplit=1)
    if len(parts) != 2:
        await message.answer("Формат: /join КОД")
        return
    p = await db()
    inv = await p.fetchrow(
        "SELECT * FROM invitations WHERE token_hash=$1 AND used_by IS NULL AND expires_at>now()",
        digest(parts[1].strip())
    )
    if not inv:
        await message.answer("Приглашение недействительно или истекло.")
        return
    async with p.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO server_members(server_id,user_id,role) VALUES($1,$2,$3)
                   ON CONFLICT(server_id,user_id) DO NOTHING""",
                inv["server_id"], message.from_user.id, inv["role"]
            )
            await conn.execute("UPDATE invitations SET used_by=$1 WHERE id=$2", message.from_user.id, inv["id"])
    await record_event(message.from_user.id, "invitation_accepted", inv["server_id"])
    await message.answer("Готово! Сервер добавлен в твой список с ролью viewer.")

@dp.message(Command("grant"))
async def grant(message: Message):
    if not is_admin(message.from_user.id):
        await message.answer("Доступ запрещён.")
        return
    parts = message.text.split(maxsplit=2)
    if len(parts) < 3 or not parts[1].isdigit() or not parts[2].split()[0].isdigit():
        await message.answer("Формат: /grant TELEGRAM_ID ДНИ [примечание]")
        return
    target, days = int(parts[1]), int(parts[2].split()[0])
    if days < 1 or days > 3650:
        await message.answer("Срок должен быть от 1 до 3650 дней.")
        return
    note = parts[2][len(str(days)):].strip() or "Выдано администратором"
    p = await db()
    exists = await p.fetchval("SELECT 1 FROM users WHERE telegram_id=$1", target)
    if not exists:
        await message.answer("Пользователь ещё не запускал бота. Попроси его нажать /start, затем повтори.")
        return
    async with p.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE subscriptions SET active=FALSE WHERE user_id=$1 AND plan='pro' AND active=TRUE", target
            )
            await conn.execute(
                """INSERT INTO subscriptions(user_id,plan,source,starts_at,expires_at,granted_by,note)
                   VALUES($1,'pro','admin',now(),now()+($2 * interval '1 day'),$3,$4)""",
                target, days, message.from_user.id, note
            )
            await conn.execute(
                "INSERT INTO events(user_id,event_type,details) VALUES($1,'admin_grant', $2::jsonb)",
                target, json.dumps({"days": days, "admin": message.from_user.id, "note": note})
            )
    await message.answer(f"✅ Pro выдан пользователю <code>{target}</code> на {days} дн.")
    try:
        await bot.send_message(target, f"🎉 Администратор выдал тебе Pro на {days} дней.")
    except Exception:
        pass

@dp.message(Command("revoke"))
async def revoke(message: Message):
    if not is_admin(message.from_user.id):
        await message.answer("Доступ запрещён.")
        return
    parts = message.text.split(maxsplit=1)
    if len(parts) != 2 or not parts[1].isdigit():
        await message.answer("Формат: /revoke TELEGRAM_ID")
        return
    target = int(parts[1])
    p = await db()
    result = await p.execute(
        "UPDATE subscriptions SET active=FALSE WHERE user_id=$1 AND plan='pro' AND active=TRUE", target
    )
    await record_event(message.from_user.id, "admin_revoke", details={"target": target})
    await message.answer(f"Операция выполнена: {result}.")
    try:
        await bot.send_message(target, "ℹ️ Твоя подписка Pro была отключена администратором.")
    except Exception:
        pass

@dp.message(Command("admin"))
async def admin_cmd(message: Message):
    if not is_admin(message.from_user.id):
        await message.answer("Доступ запрещён.")
        return
    await message.answer("Панель администратора:", reply_markup=admin_keyboard())

@dp.callback_query(F.data.startswith("adm:"))
async def admin_callbacks(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        await callback.answer("Доступ запрещён", show_alert=True)
        return
    action = callback.data.split(":", 1)[1]
    p = await db()
    if action == "stats":
        total_users = await p.fetchval("SELECT count(*) FROM users")
        users_with_servers = await p.fetchval("SELECT count(DISTINCT owner_id) FROM servers WHERE is_active=TRUE")
        servers = await p.fetchval("SELECT count(*) FROM servers WHERE is_active=TRUE")
        pro = await p.fetchval("""SELECT count(DISTINCT user_id) FROM subscriptions
          WHERE plan='pro' AND active=TRUE AND (expires_at IS NULL OR expires_at>now())""")
        free = max(0, total_users - pro)
        payments = await p.fetchrow("SELECT count(*) AS n, coalesce(sum(stars),0) AS stars FROM payments")
        daily = await p.fetchrow("SELECT count(*) n, coalesce(sum(stars),0) stars FROM payments WHERE created_at>now()-interval '1 day'")
        weekly = await p.fetchrow("SELECT count(*) n, coalesce(sum(stars),0) stars FROM payments WHERE created_at>now()-interval '7 days'")
        monthly = await p.fetchrow("SELECT count(*) n, coalesce(sum(stars),0) stars FROM payments WHERE created_at>now()-interval '30 days'")
        starts = await p.fetchval("SELECT count(*) FROM events WHERE event_type='start'")
        dau = await p.fetchval("SELECT count(*) FROM users WHERE last_seen_at>now()-interval '1 day'")
        wau = await p.fetchval("SELECT count(*) FROM users WHERE last_seen_at>now()-interval '7 days'")
        await callback.message.answer(
            "<b>Статистика проекта</b>\\n"
            f"Запусков /start: {starts}\\nУникальных пользователей: {total_users}\\n"
            f"Пользователей с серверами: {users_with_servers}\\nСерверов: {servers}\\n"
            f"Free: {free} | Pro: {pro}\\nАктивные за 24 ч / 7 дн.: {dau} / {wau}\\n\\n"
            f"Покупки всего: {payments['n']} на {payments['stars']} ⭐\\n"
            f"За сутки: {daily['n']} на {daily['stars']} ⭐\\n"
            f"За 7 дней: {weekly['n']} на {weekly['stars']} ⭐\\n"
            f"За 30 дней: {monthly['n']} на {monthly['stars']} ⭐"
        )
    elif action == "perf":
        row = await p.fetchrow(
            """SELECT count(*) n, coalesce(round(avg(duration_ms)::numeric,1),0) avg_ms,
                      coalesce(round(percentile_cont(0.95) within group(order by duration_ms)::numeric,1),0) p95_ms
               FROM performance_samples WHERE created_at>now()-interval '24 hours'"""
        )
        await callback.message.answer(
            "<b>Производительность за 24 часа</b>\n"
            f"Измерений: {row['n']}\nСреднее время обработки: {row['avg_ms']} мс\n"
            f"P95: {row['p95_ms']} мс\n"
            "CPU/RAM Render, Telegram API и БД будут отображаться после подключения расширенных измерителей."
        )
    elif action == "grant_help":
        await callback.message.answer("Выдать Pro: <code>/grant TELEGRAM_ID ДНИ примечание</code>")
    elif action == "revoke_help":
        await callback.message.answer("Отозвать Pro: <code>/revoke TELEGRAM_ID</code>")
    await callback.answer()

@dp.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    await query.answer(ok=False, error_message="Оплата Stars будет включена после завершения тестирования v4.")

@dp.message(F.successful_payment)
async def successful_payment(message: Message):
    # Fail closed until payment products and Telegram subscription lifecycle are fully verified.
    await message.answer("Платёж получен, но автоматическая активация пока отключена. Обратись к администратору.")
    log.warning("Unexpected successful payment from %s", message.from_user.id)

@web.middleware
async def timing_middleware(request, handler):
    started = time.perf_counter()
    try:
        return await handler(request)
    finally:
        if request.path.startswith("/telegram/"):
            elapsed = (time.perf_counter() - started) * 1000
            try:
                p = await db()
                await p.execute(
                    "INSERT INTO performance_samples(update_type,duration_ms) VALUES($1,$2)",
                    "telegram_http", elapsed
                )
            except Exception:
                log.exception("Could not save performance sample")

async def health(request):
    return web.json_response({"status": "ok", "service": "mc-server-control-v4"})

async def agent_auth(request):
    token = request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
    if not token:
        raise web.HTTPUnauthorized()
    p = await db()
    row = await p.fetchrow("SELECT id FROM servers WHERE agent_token_hash=$1 AND is_active=TRUE", digest(token))
    if not row:
        raise web.HTTPUnauthorized()
    return row["id"]

async def agent_metrics(request):
    sid = await agent_auth(request)
    try:
        data = await request.json()
        cpu = float(data.get("cpu", 0))
        ram = float(data.get("ram", 0))
        disk = float(data.get("disk", 0))
        players = int(data.get("players", 0))
        online = bool(data.get("online", False))
        tps = data.get("tps")
        if any(v < 0 or v > 100 for v in (cpu, ram, disk)) or players < 0:
            raise ValueError("out of range")
    except Exception:
        raise web.HTTPBadRequest(text="Invalid metrics")
    p = await db()
    async with p.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO latest_metrics(server_id,cpu,ram,disk,players,online,tps,sampled_at)
                   VALUES($1,$2,$3,$4,$5,$6,$7,now())
                   ON CONFLICT(server_id) DO UPDATE SET cpu=EXCLUDED.cpu,ram=EXCLUDED.ram,
                   disk=EXCLUDED.disk,players=EXCLUDED.players,online=EXCLUDED.online,
                   tps=EXCLUDED.tps,sampled_at=now()""",
                sid, cpu, ram, disk, players, online, tps
            )
            await conn.execute("UPDATE servers SET agent_last_seen=now() WHERE id=$1", sid)

    # Threshold alerts with per-metric cooldown/state to avoid flooding.
    settings = await p.fetchrow("SELECT * FROM alert_settings WHERE server_id=$1 AND enabled=TRUE", sid)
    if settings:
        checks = [
            ("cpu", cpu, settings["cpu_warning"], settings["cpu_critical"]),
            ("ram", ram, settings["ram_warning"], settings["ram_critical"]),
            ("disk", disk, settings["disk_warning"], 95),
        ]
        server = await p.fetchrow("SELECT name,owner_id FROM servers WHERE id=$1", sid)
        recipients = await p.fetch("SELECT user_id FROM server_members WHERE server_id=$1", sid)
        for metric, value, warning, critical in checks:
            severity = "critical" if value >= critical else ("warning" if value >= warning else "normal")
            previous = await p.fetchrow("SELECT severity,last_sent_at FROM alert_state WHERE server_id=$1 AND metric=$2", sid, metric)
            should_send = severity != "normal" and (
                previous is None or previous["severity"] != severity or
                previous["last_sent_at"] < datetime.now(timezone.utc) - timedelta(minutes=30)
            )
            if severity == "normal" and previous:
                await p.execute("DELETE FROM alert_state WHERE server_id=$1 AND metric=$2", sid, metric)
            elif should_send:
                await p.execute(
                    """INSERT INTO alert_state(server_id,metric,severity,last_sent_at) VALUES($1,$2,$3,now())
                       ON CONFLICT(server_id,metric) DO UPDATE SET severity=EXCLUDED.severity,last_sent_at=now()""",
                    sid, metric, severity
                )
                label = "КРИТИЧЕСКАЯ НАГРУЗКА" if severity == "critical" else "Повышенная нагрузка"
                for recipient in recipients:
                    try:
                        await bot.send_message(
                            recipient["user_id"],
                            f"⚠️ <b>{label}</b> на сервере {server['name']}: {metric.upper()} = {value:.1f}%"
                        )
                    except Exception:
                        log.info("Could not send alert to %s", recipient["user_id"])
    return web.json_response({"ok": True})

async def agent_poll(request):
    sid = await agent_auth(request)
    p = await db()
    row = await p.fetchrow(
        "SELECT id,command FROM command_queue WHERE server_id=$1 AND status='pending' ORDER BY id LIMIT 1",
        sid
    )
    if not row:
        return web.json_response({"command": None})
    await p.execute("UPDATE command_queue SET status='sent' WHERE id=$1", row["id"])
    return web.json_response({"id": row["id"], "command": row["command"]})

async def agent_command_result(request):
    sid = await agent_auth(request)
    data = await request.json()
    cid = int(data.get("id", 0))
    result = str(data.get("result", ""))[:4000]
    p = await db()
    await p.execute(
        """UPDATE command_queue SET status='completed',result=$1,completed_at=now()
           WHERE id=$2 AND server_id=$3 AND status='sent'""", result, cid, sid
    )
    return web.json_response({"ok": True})

async def on_startup(app):
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, command_timeout=15)
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA)
    await bot.set_webhook(WEBHOOK_URL, secret_token=WEBHOOK_SECRET, drop_pending_updates=True)
    log.info("Webhook set: %s", WEBHOOK_URL)

async def on_cleanup(app):
    if pool:
        await pool.close()
    await bot.session.close()

def main():
    app = web.Application(middlewares=[timing_middleware])
    app.router.add_get("/healthz", health)
    app.router.add_post("/api/agent/metrics", agent_metrics)
    app.router.add_get("/api/agent/poll", agent_poll)
    app.router.add_post("/api/agent/command-result", agent_command_result)
    SimpleRequestHandler(dispatcher=dp, bot=bot, secret_token=WEBHOOK_SECRET).register(app, path=WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    web.run_app(app, host="0.0.0.0", port=PORT)

if __name__ == "__main__":
    main()
