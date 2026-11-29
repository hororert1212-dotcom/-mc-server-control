import asyncio, hashlib, json, logging, os, secrets, time, platform, urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Optional
import psutil
from html import escape
import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, CallbackQuery, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

logging.basicConfig(level=os.getenv("LOG_LEVEL","INFO"))
log=logging.getLogger("mcsc-v6")
BOT_TOKEN=os.environ["BOT_TOKEN"]
DATABASE_URL=os.environ["DATABASE_URL"]
PUBLIC_URL=os.environ["RENDER_EXTERNAL_URL"].rstrip("/")
WEBHOOK_SECRET=os.environ["WEBHOOK_SECRET"]
ADMIN_ID=int(os.environ["ADMIN_TELEGRAM_ID"])
PORT=int(os.getenv("PORT","10000"))
GITHUB_TOKEN=os.getenv("GITHUB_TOKEN","")
GITHUB_REPOSITORY=os.getenv("GITHUB_REPOSITORY","") # owner/repo
RENDER_API_KEY=os.getenv("RENDER_API_KEY","")
RENDER_SERVICE_ID=os.getenv("RENDER_SERVICE_ID","")
MONITOR_INTERVAL_DEFAULT=60
SUPPORT_WAIT=set()
MODERATOR_LOOKUP_WAIT=set()
MONITOR_TASKS={}
USER_PAGE_SIZE=8
WEBHOOK_PATH=f"/telegram/{WEBHOOK_SECRET}"
pool: Optional[asyncpg.Pool]=None
bot=Bot(BOT_TOKEN,default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp=Dispatcher()
lookup_wait=set()

SCHEMA="""
CREATE TABLE IF NOT EXISTS users(telegram_id BIGINT PRIMARY KEY,username TEXT,first_name TEXT,created_at TIMESTAMPTZ NOT NULL DEFAULT now(),last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS servers(id BIGSERIAL PRIMARY KEY,owner_id BIGINT NOT NULL REFERENCES users(telegram_id) ON DELETE CASCADE,name TEXT NOT NULL,agent_token_hash TEXT NOT NULL UNIQUE,agent_last_seen TIMESTAMPTZ,created_at TIMESTAMPTZ NOT NULL DEFAULT now(),is_active BOOLEAN NOT NULL DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS server_members(server_id BIGINT REFERENCES servers(id) ON DELETE CASCADE,user_id BIGINT REFERENCES users(telegram_id) ON DELETE CASCADE,role TEXT NOT NULL CHECK(role IN('owner','admin','operator','viewer')),added_at TIMESTAMPTZ DEFAULT now(),PRIMARY KEY(server_id,user_id));
CREATE TABLE IF NOT EXISTS subscriptions(id BIGSERIAL PRIMARY KEY,user_id BIGINT REFERENCES users(telegram_id) ON DELETE CASCADE,plan TEXT NOT NULL CHECK(plan IN('free','pro')),source TEXT DEFAULT 'system',starts_at TIMESTAMPTZ DEFAULT now(),expires_at TIMESTAMPTZ,active BOOLEAN DEFAULT TRUE,granted_by BIGINT,note TEXT,created_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS subscriptions_user_idx ON subscriptions(user_id,active,expires_at);
CREATE TABLE IF NOT EXISTS notification_settings(user_id BIGINT PRIMARY KEY REFERENCES users(telegram_id) ON DELETE CASCADE,enabled BOOLEAN DEFAULT TRUE,subscription_alerts BOOLEAN DEFAULT TRUE,server_alerts BOOLEAN DEFAULT TRUE,resource_alerts BOOLEAN DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS alert_settings(server_id BIGINT PRIMARY KEY REFERENCES servers(id) ON DELETE CASCADE,cpu_warning INT DEFAULT 80,cpu_critical INT DEFAULT 90,ram_warning INT DEFAULT 80,ram_critical INT DEFAULT 90,disk_warning INT DEFAULT 85,enabled BOOLEAN DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS latest_metrics(server_id BIGINT PRIMARY KEY REFERENCES servers(id) ON DELETE CASCADE,cpu REAL,ram REAL,disk REAL,players INT,online BOOLEAN DEFAULT FALSE,tps REAL,sampled_at TIMESTAMPTZ DEFAULT now(),java_pid BIGINT);
ALTER TABLE latest_metrics ADD COLUMN IF NOT EXISTS java_pid BIGINT;
CREATE TABLE IF NOT EXISTS alert_state(server_id BIGINT REFERENCES servers(id) ON DELETE CASCADE,metric TEXT,severity TEXT,last_sent_at TIMESTAMPTZ DEFAULT now(),PRIMARY KEY(server_id,metric));
CREATE TABLE IF NOT EXISTS events(id BIGSERIAL PRIMARY KEY,user_id BIGINT,server_id BIGINT,event_type TEXT,details JSONB DEFAULT '{}'::jsonb,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS audit_log(id BIGSERIAL PRIMARY KEY,actor_id BIGINT,target_user_id BIGINT,server_id BIGINT,action TEXT,details JSONB DEFAULT '{}'::jsonb,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS support_requests(id BIGSERIAL PRIMARY KEY,server_id BIGINT REFERENCES servers(id) ON DELETE CASCADE,owner_id BIGINT,status TEXT DEFAULT 'pending',requested_at TIMESTAMPTZ DEFAULT now(),approved_at TIMESTAMPTZ,expires_at TIMESTAMPTZ,revoked_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS performance_samples(id BIGSERIAL PRIMARY KEY,update_type TEXT,duration_ms REAL,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS app_settings(key TEXT PRIMARY KEY,value TEXT NOT NULL,updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS staff_roles(user_id BIGINT PRIMARY KEY REFERENCES users(telegram_id) ON DELETE CASCADE,role TEXT NOT NULL CHECK(role IN('moderator')),assigned_by BIGINT,created_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS support_tickets(id BIGSERIAL PRIMARY KEY,user_id BIGINT NOT NULL REFERENCES users(telegram_id),username TEXT,subject TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'new' CHECK(status IN('new','in_progress','waiting_user','closed')),assigned_to BIGINT,created_at TIMESTAMPTZ DEFAULT now(),updated_at TIMESTAMPTZ DEFAULT now());
CREATE TABLE IF NOT EXISTS support_messages(id BIGSERIAL PRIMARY KEY,ticket_id BIGINT NOT NULL REFERENCES support_tickets(id) ON DELETE CASCADE,sender_id BIGINT NOT NULL, sender_role TEXT NOT NULL, body TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT now());
CREATE INDEX IF NOT EXISTS support_ticket_user_idx ON support_tickets(user_id,created_at DESC);
CREATE INDEX IF NOT EXISTS support_messages_ticket_idx ON support_messages(ticket_id,id);
INSERT INTO app_settings(key,value) VALUES('monitor_interval','60') ON CONFLICT(key) DO NOTHING;
"""

def digest(x): return hashlib.sha256(x.encode()).hexdigest()
def is_admin(uid): return uid==ADMIN_ID
async def is_moderator(uid):
    if is_admin(uid): return True
    p=await db(); return bool(await p.fetchval("SELECT 1 FROM staff_roles WHERE user_id=$1",uid))
async def staff_ids():
    p=await db(); rows=await p.fetch("SELECT user_id FROM staff_roles")
    return list({ADMIN_ID,*[r['user_id'] for r in rows]})
async def setting(key, default):
    p=await db(); v=await p.fetchval("SELECT value FROM app_settings WHERE key=$1",key)
    return v if v is not None else default
async def set_setting(key,value):
    p=await db(); await p.execute("INSERT INTO app_settings(key,value,updated_at) VALUES($1,$2,now()) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()",key,str(value))
async def db():
    if pool is None: raise RuntimeError("Database is not ready")
    return pool

async def ensure_user(u):
    p=await db()
    await p.execute("""INSERT INTO users(telegram_id,username,first_name) VALUES($1,$2,$3)
    ON CONFLICT(telegram_id) DO UPDATE SET username=EXCLUDED.username,first_name=EXCLUDED.first_name,last_seen_at=now()""",u.id,u.username,u.first_name)
    await p.execute("INSERT INTO notification_settings(user_id) VALUES($1) ON CONFLICT DO NOTHING",u.id)
    await p.execute("""INSERT INTO subscriptions(user_id,plan,source) SELECT $1,'free','default'
    WHERE NOT EXISTS(SELECT 1 FROM subscriptions WHERE user_id=$1 AND active AND (expires_at IS NULL OR expires_at>now()))""",u.id)

async def current_plan(uid):
    p=await db()
    r=await p.fetchrow("""SELECT plan FROM subscriptions WHERE user_id=$1 AND active AND (expires_at IS NULL OR expires_at>now())
    ORDER BY (plan='pro') DESC,starts_at DESC LIMIT 1""",uid)
    return r["plan"] if r else "free"

async def audit(actor,action,target=None,sid=None,details=None):
    p=await db()
    await p.execute("INSERT INTO audit_log(actor_id,target_user_id,server_id,action,details) VALUES($1,$2,$3,$4,$5::jsonb)",actor,target,sid,action,json.dumps(details or {}))

async def notify(uid,text,kind="server"):
    p=await db()
    cfg=await p.fetchrow("SELECT * FROM notification_settings WHERE user_id=$1",uid)
    if cfg and (not cfg["enabled"] or (kind=="subscription" and not cfg["subscription_alerts"]) or (kind=="resource" and not cfg["resource_alerts"]) or (kind=="server" and not cfg["server_alerts"])):
        return
    try: await bot.send_message(uid,text)
    except Exception as e:
        log.warning("Notification failed for %s: %s",uid,type(e).__name__)
        await audit(None,"notification_failed",target=uid,details={"error":type(e).__name__})

def main_menu(uid):
    rows=[[KeyboardButton(text="👤 Профиль"),KeyboardButton(text="📊 Мониторинг")],
    [KeyboardButton(text="🖥 Мои серверы"),KeyboardButton(text="🔔 Уведомления")],
    [KeyboardButton(text="📜 Журнал"),KeyboardButton(text="💎 Тарифы")]]
    rows.append([KeyboardButton(text="🆘 Поддержка")])
    if is_admin(uid): rows.append([KeyboardButton(text="🛠 Админ-панель")])
    return ReplyKeyboardMarkup(keyboard=rows,resize_keyboard=True)

def admin_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
    [InlineKeyboardButton(text="📈 Статистика",callback_data="adm:stats"),InlineKeyboardButton(text="🩺 Диагностика",callback_data="adm:diag")],
    [InlineKeyboardButton(text="🔎 Найти пользователя",callback_data="adm:lookup"),InlineKeyboardButton(text="🖥 Все серверы",callback_data="adm:servers")],
    [InlineKeyboardButton(text="🎟 Выдать Pro",callback_data="adm:grant"),InlineKeyboardButton(text="⛔ Отозвать Pro",callback_data="adm:revoke")],
    [InlineKeyboardButton(text="👥 Все пользователи",callback_data="adm:users:0")],
    [InlineKeyboardButton(text="🖥 Мониторинг бота",callback_data="adm:monitor"),InlineKeyboardButton(text="⏱ Интервал",callback_data="adm:interval")],
    [InlineKeyboardButton(text="🆘 Заявки поддержки",callback_data="adm:tickets")],
    [InlineKeyboardButton(text="🛡 Модераторы",callback_data="adm:mods")]])

async def user_servers(uid):
    p=await db()
    return await p.fetch("""SELECT s.*,m.role FROM servers s JOIN server_members m ON m.server_id=s.id
    WHERE m.user_id=$1 AND s.is_active ORDER BY s.id""",uid)

async def profile(uid):
    p=await db()
    u=await p.fetchrow("SELECT * FROM users WHERE telegram_id=$1",uid)
    if not u: return "Пользователь не найден."
    sub=await p.fetchrow("""SELECT * FROM subscriptions WHERE user_id=$1 AND active AND (expires_at IS NULL OR expires_at>now())
    ORDER BY (plan='pro') DESC,starts_at DESC LIMIT 1""",uid)
    lines=["<b>👤 Профиль</b>",f"ID: <code>{uid}</code>",f"Имя: {u['first_name'] or '—'}",f"Username: @{u['username']}" if u["username"] else "Username: —",
    f"Регистрация: {u['created_at'].strftime('%d.%m.%Y %H:%M UTC')}",f"Последняя активность: {u['last_seen_at'].strftime('%d.%m.%Y %H:%M UTC')}"]
    if sub:
        lines += [f"Тариф: <b>{sub['plan'].upper()}</b>",f"Начало: {sub['starts_at'].strftime('%d.%m.%Y %H:%M UTC')}",
        f"Окончание: {sub['expires_at'].strftime('%d.%m.%Y %H:%M UTC') if sub['expires_at'] else 'без срока'}"]
        if sub["note"]: lines.append(f"Примечание: {sub['note']}")
    else: lines.append("Тариф: FREE")
    ss=await user_servers(uid); lines.append(f"Серверов: {len(ss)}")
    for s in ss:
        m=await p.fetchrow("SELECT * FROM latest_metrics WHERE server_id=$1",s["id"])
        if not m: lines.append(f"• {s['name']} — агент не передавал данные"); continue
        fresh=m["sampled_at"]>datetime.now(timezone.utc)-timedelta(seconds=180)
        st=("🟢 онлайн" if m["online"] else "🔴 оффлайн") if fresh else "🟠 агент не отвечает"
        lines.append(f"• <b>{s['name']}</b> (#{s['id']}, {s['role']}): {st}; CPU {m['cpu']}%, RAM {m['ram']}%, диск {m['disk']}%")
    return "\n".join(lines)

@dp.message(CommandStart())
async def start(m:Message):
    await ensure_user(m.from_user)
    await m.answer("Привет! Это <b>MC Server Control v5</b>.",reply_markup=main_menu(m.from_user.id))

@dp.message(Command("profile"))
async def profile_cmd(m:Message):
    await ensure_user(m.from_user); await m.answer(await profile(m.from_user.id))

@dp.message(Command("addserver"))
async def addserver(m:Message):
    await ensure_user(m.from_user); name=m.text.partition(" ")[2].strip()
    if not name or len(name)>48: await m.answer("Формат: /addserver Название (до 48 символов)"); return
    p=await db(); limit=5 if await current_plan(m.from_user.id)=="pro" else 1
    n=await p.fetchval("SELECT count(*) FROM servers WHERE owner_id=$1 AND is_active",m.from_user.id)
    if n>=limit: await m.answer("Достигнут лимит серверов тарифа."); return
    token=secrets.token_urlsafe(32)
    async with p.acquire() as c:
        async with c.transaction():
            sid=await c.fetchval("INSERT INTO servers(owner_id,name,agent_token_hash) VALUES($1,$2,$3) RETURNING id",m.from_user.id,name,digest(token))
            await c.execute("INSERT INTO server_members(server_id,user_id,role) VALUES($1,$2,'owner')",sid,m.from_user.id)
            await c.execute("INSERT INTO alert_settings(server_id) VALUES($1)",sid)
    await audit(m.from_user.id,"server_created",sid=sid,details={"name":name})
    await m.answer(f"Сервер <b>{name}</b> создан. ID <code>{sid}</code>\nКлюч агента (показывается один раз):\n<code>{token}</code>\nНе передавай его другим.")

@dp.message(Command("grant"))
async def grant(m:Message):
    if not is_admin(m.from_user.id): await m.answer("Доступ запрещён."); return
    a=m.text.split(maxsplit=3)
    if len(a)<3 or not a[1].isdigit() or not a[2].isdigit(): await m.answer("Формат: /grant TELEGRAM_ID ДНИ [примечание]"); return
    uid,days=int(a[1]),int(a[2]); note=a[3] if len(a)>3 else "Выдано администратором"
    if not 1<=days<=3650: await m.answer("Срок должен быть от 1 до 3650 дней."); return
    p=await db()
    async with p.acquire() as c:
        async with c.transaction():
            exists=await c.fetchval("SELECT 1 FROM users WHERE telegram_id=$1 FOR UPDATE",uid)
            if not exists: await m.answer("Пользователь ещё не запускал бота. Сначала попроси его отправить /start."); return
            await c.execute("UPDATE subscriptions SET active=FALSE WHERE user_id=$1 AND plan='pro' AND active",uid)
            exp=await c.fetchval("""INSERT INTO subscriptions(user_id,plan,source,starts_at,expires_at,granted_by,note)
            VALUES($1,'pro','admin',now(),now()+($2*interval '1 day'),$3,$4) RETURNING expires_at""",uid,days,m.from_user.id,note)
            await c.execute("INSERT INTO events(user_id,event_type,details) VALUES($1,'admin_grant',$2::jsonb)",uid,json.dumps({"days":days,"admin":m.from_user.id,"note":note}))
    await audit(m.from_user.id,"subscription_granted",target=uid,details={"days":days,"note":note})
    await m.answer(f"✅ Pro сохранён в БД для <code>{uid}</code> на {days} дней. До {exp.strftime('%d.%m.%Y %H:%M UTC')}.")
    await notify(uid,f"🎉 Тебе выдан Pro на {days} дней. Окончание: {exp.strftime('%d.%m.%Y %H:%M UTC')}.","subscription")

@dp.message(Command("revoke"))
async def revoke(m:Message):
    if not is_admin(m.from_user.id): await m.answer("Доступ запрещён."); return
    a=m.text.split(maxsplit=1)
    if len(a)!=2 or not a[1].isdigit(): await m.answer("Формат: /revoke TELEGRAM_ID"); return
    uid=int(a[1]); p=await db()
    res=await p.execute("UPDATE subscriptions SET active=FALSE WHERE user_id=$1 AND plan='pro' AND active",uid)
    await audit(m.from_user.id,"subscription_revoked",target=uid)
    await m.answer(f"Операция выполнена: {res}")
    await notify(uid,"Подписка Pro отключена администратором.","subscription")

@dp.message(Command("admin"))
async def admin_cmd(m:Message):
    if not is_admin(m.from_user.id): await m.answer("Доступ запрещён."); return
    await m.answer("Админ-панель v6",reply_markup=admin_kb())

async def monitor_report():
    p=await db()
    started=time.perf_counter(); await p.fetchval("SELECT 1"); db_ms=(time.perf_counter()-started)*1000
    counts=await p.fetchrow("""SELECT (SELECT count(*) FROM users) users,
      (SELECT count(*) FROM users WHERE last_seen_at>now()-interval '24 hours') active24,
      (SELECT count(*) FROM servers WHERE is_active) servers,
      (SELECT count(*) FROM subscriptions WHERE plan='pro' AND active AND (expires_at IS NULL OR expires_at>now())) pro,
      (SELECT count(*) FROM support_tickets WHERE status<>'closed') open_tickets,
      (SELECT count(*) FROM support_tickets) tickets,
      (SELECT count(*) FROM support_messages) support_messages,
      (SELECT count(*) FROM latest_metrics) metric_rows,
      (SELECT count(*) FROM events) events""")
    size=await p.fetchrow("""SELECT pg_size_pretty(pg_database_size(current_database())) pretty,
      pg_database_size(current_database()) bytes""")
    tables=await p.fetch("""SELECT relname,pg_total_relation_size(relid) bytes FROM pg_catalog.pg_statio_user_tables ORDER BY bytes DESC LIMIT 5""")
    proc=psutil.Process(os.getpid()); mem=proc.memory_info().rss/1024/1024
    cpu=psutil.cpu_percent(interval=None)
    disk=psutil.disk_usage('/').percent
    uptime=time.time()-psutil.Process(os.getpid()).create_time()
    try:
        me=await bot.get_me(); tg="доступен (@"+(me.username or "bot")+")"
    except Exception: tg="ошибка доступа"
    lines=["<b>🖥 Мониторинг MC Server Control v6</b>",f"CPU процесса/системы: {cpu:.1f}%",f"RAM процесса: {mem:.1f} МБ",f"Диск контейнера: {disk:.1f}%",f"Время работы процесса: {int(uptime//3600)} ч {int((uptime%3600)//60)} мин","", "<b>👥 Пользователи и данные</b>",f"Всего пользователей: {counts['users']}",f"Активны за 24 часа: {counts['active24']}",f"Активных Pro: {counts['pro']}",f"Подключено серверов: {counts['servers']}",f"Заявок поддержки: {counts['tickets']} (открыто {counts['open_tickets']})",f"Сообщений поддержки: {counts['support_messages']}",f"Записей метрик: {counts['metric_rows']}",f"Событий: {counts['events']}","", "<b>🗄 PostgreSQL</b>",f"Размер базы: {size['pretty']} ({size['bytes']:,} байт)",f"Задержка простого запроса: {db_ms:.1f} мс", "Крупнейшие таблицы:"]
    lines += [f"• {r['relname']}: {r['bytes']/1024:.1f} КБ" for r in tables]
    lines += ["",f"Telegram API: {tg}",f"Интервал автообновления: {await setting('monitor_interval','60')} сек",f"Python: {platform.python_version()}"]
    lines += await external_monitor_lines()
    return "\n".join(lines)

async def external_monitor_lines():
    out=["", "<b>☁️ Внешние платформы</b>"]
    if GITHUB_REPOSITORY:
        try:
            headers={"Accept":"application/vnd.github+json"}
            if GITHUB_TOKEN: headers["Authorization"]="Bearer "+GITHUB_TOKEN
            timeout=__import__('aiohttp').ClientTimeout(total=8)
            async with __import__('aiohttp').ClientSession(timeout=timeout) as session:
                async with session.get("https://api.github.com/repos/"+GITHUB_REPOSITORY,headers=headers) as resp:
                    if resp.status==200:
                        d=await resp.json(); out += [f"GitHub: {GITHUB_REPOSITORY}",f"Размер репозитория: {d.get('size',0)/1024:.2f} МБ",f"Открытых issues: {d.get('open_issues_count',0)}",f"Ветка по умолчанию: {d.get('default_branch','—')}"]
                    else: out.append(f"GitHub: API вернул HTTP {resp.status}")
        except Exception as e: out.append("GitHub: недоступен ("+type(e).__name__+")")
    else: out.append("GitHub: не настроен (нужен GITHUB_REPOSITORY)")
    if RENDER_API_KEY and RENDER_SERVICE_ID:
        try:
            headers={"Authorization":"Bearer "+RENDER_API_KEY}
            async with __import__('aiohttp').ClientSession(timeout=__import__('aiohttp').ClientTimeout(total=8)) as session:
                async with session.get("https://api.render.com/v1/services/"+urllib.parse.quote(RENDER_SERVICE_ID,safe=''),headers=headers) as resp:
                    if resp.status==200:
                        d=await resp.json(); out.append("Render API: доступен; сервис "+str(d.get('name','—')))
                    else: out.append(f"Render API: HTTP {resp.status}")
        except Exception as e: out.append("Render API: недоступен ("+type(e).__name__+")")
    else: out.append("Render API: не настроен; CPU/RAM сервиса могут быть недоступны")
    return out

async def users_page(page):
    p=await db(); page=max(0,page); total=await p.fetchval("SELECT count(*) FROM users")
    rows=await p.fetch("""SELECT u.telegram_id,u.username,u.created_at,
      EXISTS(SELECT 1 FROM subscriptions s WHERE s.user_id=u.telegram_id AND s.active AND (s.expires_at IS NULL OR s.expires_at>now())) has_sub,
      (SELECT plan FROM subscriptions s WHERE s.user_id=u.telegram_id AND s.active AND (s.expires_at IS NULL OR s.expires_at>now()) ORDER BY (plan='pro') DESC LIMIT 1) plan,
      (SELECT count(*) FROM servers s JOIN server_members m ON m.server_id=s.id WHERE m.user_id=u.telegram_id AND s.is_active) server_count
      FROM users u ORDER BY u.created_at DESC LIMIT $1 OFFSET $2""",USER_PAGE_SIZE,page*USER_PAGE_SIZE)
    lines=[f"<b>👥 Пользователи — страница {page+1}</b>",f"Всего: {total}",""]
    kb=[]
    for r in rows:
        who='@'+r['username'] if r['username'] else str(r['telegram_id'])
        sub=(r['plan'] or 'FREE').upper() if r['has_sub'] else 'FREE'
        lines.append(f"<b>{escape(who)}</b> · {r['created_at'].strftime('%d.%m.%Y')} · {sub} · серверов: {r['server_count']}")
        kb.append([InlineKeyboardButton(text=f"Открыть {who[:25]}",callback_data=f"adm:user:{r['telegram_id']}")])
    nav=[]
    if page>0: nav.append(InlineKeyboardButton(text="⬅️",callback_data=f"adm:users:{page-1}"))
    if (page+1)*USER_PAGE_SIZE<total: nav.append(InlineKeyboardButton(text="➡️",callback_data=f"adm:users:{page+1}"))
    if nav: kb.append(nav)
    kb.append([InlineKeyboardButton(text="🔎 Поиск",callback_data="adm:lookup")])
    return "\n".join(lines),InlineKeyboardMarkup(inline_keyboard=kb)

async def ticket_notify_staff(ticket_id, user_id, body):
    p=await db(); u=await p.fetchrow("SELECT username FROM users WHERE telegram_id=$1",user_id)
    who='@'+u['username'] if u and u['username'] else str(user_id)
    kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Открыть заявку",callback_data=f"sup:open:{ticket_id}")]])
    for staff in await staff_ids():
        try: await bot.send_message(staff,f"🆘 <b>Новая заявка #{ticket_id}</b>\nОт: {escape(who)}\nID: <code>{user_id}</code>\n\n{escape(body[:2500])}",reply_markup=kb)
        except Exception: log.warning("Support notification failed for %s",staff)

@dp.callback_query(F.data.startswith("adm:"))
async def admin_cb(c:CallbackQuery):
    if not is_admin(c.from_user.id): await c.answer("Доступ запрещён",show_alert=True); return
    p=await db(); act=c.data.split(":")[1]
    if act=="stats":
        u=await p.fetchval("SELECT count(*) FROM users"); s=await p.fetchval("SELECT count(*) FROM servers WHERE is_active")
        pro=await p.fetchval("SELECT count(DISTINCT user_id) FROM subscriptions WHERE plan='pro' AND active AND (expires_at IS NULL OR expires_at>now())")
        await c.message.answer(f"<b>Статистика</b>\nПользователей: {u}\nСерверов: {s}\nАктивных Pro: {pro}")
    elif act=="diag":
        await p.fetchval("SELECT 1"); me=await bot.get_me()
        total=await p.fetchval("SELECT count(*) FROM servers WHERE is_active")
        alive=await p.fetchval("SELECT count(*) FROM servers WHERE is_active AND agent_last_seen>now()-interval '3 minutes'")
        await c.message.answer(f"<b>Диагностика</b>\n✅ PostgreSQL: доступна\n✅ Telegram API: @{me.username}\nАгенты на связи: {alive}/{total}\nПроверено: {datetime.now(timezone.utc).strftime('%d.%m.%Y %H:%M:%S UTC')}")
    elif act=="lookup":
        lookup_wait.add(c.from_user.id); await c.message.answer("Отправь Telegram ID или @username.")
    elif act=="servers":
        rows=await p.fetch("""SELECT s.id,s.name,s.owner_id,s.agent_last_seen,m.online,m.cpu,m.ram,m.disk FROM servers s
        LEFT JOIN latest_metrics m ON m.server_id=s.id WHERE s.is_active ORDER BY s.id LIMIT 40""")
        await c.message.answer("\n".join([f"#{r['id']} {r['name']} | владелец {r['owner_id']} | {'online' if r['online'] else 'offline/нет данных'} | CPU {r['cpu']}% RAM {r['ram']}%" for r in rows]) or "Серверов нет.")
    elif act=="grant": await c.message.answer("Команда: <code>/grant TELEGRAM_ID ДНИ примечание</code>")
    elif act=="revoke": await c.message.answer("Команда: <code>/revoke TELEGRAM_ID</code>")
    elif act=="monitor":
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 Обновить",callback_data="adm:monitor_refresh"),InlineKeyboardButton(text="▶️ Автообновление",callback_data="adm:monitor_auto")]])
        await c.message.answer(await monitor_report(),reply_markup=kb)
    elif act=="monitor_refresh":
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 Обновить",callback_data="adm:monitor_refresh"),InlineKeyboardButton(text="▶️ Автообновление",callback_data="adm:monitor_auto")]])
        await c.message.edit_text(await monitor_report(),reply_markup=kb)
    elif act=="monitor_auto":
        old=MONITOR_TASKS.get(c.from_user.id)
        if old and not old.done(): old.cancel()
        msg=c.message
        async def auto_update():
            try:
                while True:
                    delay=max(10,min(300,int(await setting('monitor_interval','60'))))
                    await asyncio.sleep(delay)
                    kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 Обновить",callback_data="adm:monitor_refresh"),InlineKeyboardButton(text="⏹ Остановить автообновление",callback_data="adm:monitor_stop")]])
                    await msg.edit_text(await monitor_report(),reply_markup=kb)
            except asyncio.CancelledError: pass
            except Exception as e: log.warning("Monitor auto refresh stopped: %s",type(e).__name__)
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 Обновить",callback_data="adm:monitor_refresh"),InlineKeyboardButton(text="⏹ Остановить автообновление",callback_data="adm:monitor_stop")]])
        await c.message.edit_text(await monitor_report()+"\n\n⏱ Автообновление включено.",reply_markup=kb)
        MONITOR_TASKS[c.from_user.id]=asyncio.create_task(auto_update())
    elif act=="monitor_stop":
        task=MONITOR_TASKS.pop(c.from_user.id,None)
        if task: task.cancel()
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 Обновить",callback_data="adm:monitor_refresh"),InlineKeyboardButton(text="▶️ Автообновление",callback_data="adm:monitor_auto")]])
        await c.message.edit_text(await monitor_report()+"\n\n⏹ Автообновление остановлено.",reply_markup=kb)
    elif act=="interval":
        val=int(await setting('monitor_interval','60'))
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=x,callback_data='adm:setinterval:'+x.split()[0]) for x in ['10 сек','30 сек']],[InlineKeyboardButton(text=x,callback_data='adm:setinterval:'+x.split()[0]) for x in ['60 сек','300 сек']]])
        await c.message.answer(f"Текущий интервал: {val} сек. Выбери частоту обновления показателей панели:",reply_markup=kb)
    elif act=="setinterval":
        val=int(c.data.split(':')[2]);
        if val not in (10,30,60,300): await c.answer('Недопустимый интервал',show_alert=True); return
        await set_setting('monitor_interval',val); await c.message.answer(f'Интервал обновления сохранён: {val} сек.')
    elif act=="users":
        page=int(c.data.split(':')[2]) if len(c.data.split(':'))>2 else 0
        msg,kb=await users_page(page); await c.message.answer(msg,reply_markup=kb)
    elif act=="user":
        target=int(c.data.split(':')[2]); await c.message.answer(await profile(target))
    elif act=="tickets":
        rows=await p.fetch("SELECT id,user_id,status,created_at,subject FROM support_tickets WHERE status<>'closed' ORDER BY created_at DESC LIMIT 20")
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=f"#{r['id']} · {r['status']}",callback_data=f"sup:open:{r['id']}")] for r in rows])
        await c.message.answer("<b>Открытые заявки</b>\n"+'\n'.join(f"#{r['id']} · {r['subject'][:60]} · ID {r['user_id']}" for r in rows) or 'Открытых заявок нет.',reply_markup=kb)
    elif act=="mods":
        rows=await p.fetch("SELECT r.user_id,u.username FROM staff_roles r JOIN users u ON u.telegram_id=r.user_id ORDER BY r.created_at")
        await c.message.answer("<b>Модераторы</b>\n"+'\n'.join(f"{('@'+r['username']) if r['username'] else r['user_id']} · {r['user_id']}" for r in rows) or 'Модераторов нет.')
        await c.message.answer('Назначить: /modadd TELEGRAM_ID\nСнять: /moddel TELEGRAM_ID')
    await c.answer()

@dp.message(Command("modadd"))
async def modadd(m:Message):
    if not is_admin(m.from_user.id): await m.answer("Доступ запрещён."); return
    a=m.text.split()
    if len(a)!=2 or not a[1].isdigit(): await m.answer("Формат: /modadd TELEGRAM_ID"); return
    p=await db(); uid=int(a[1]); exists=await p.fetchval("SELECT 1 FROM users WHERE telegram_id=$1",uid)
    if not exists: await m.answer("Пользователь должен сначала запустить бота (/start)."); return
    await p.execute("INSERT INTO staff_roles(user_id,role,assigned_by) VALUES($1,'moderator',$2) ON CONFLICT(user_id) DO UPDATE SET role='moderator',assigned_by=EXCLUDED.assigned_by",uid,m.from_user.id)
    await audit(m.from_user.id,"moderator_assigned",target=uid); await m.answer("Модератор назначен. Доступ только к поддержке.")

@dp.message(Command("moddel"))
async def moddel(m:Message):
    if not is_admin(m.from_user.id): await m.answer("Доступ запрещён."); return
    a=m.text.split()
    if len(a)!=2 or not a[1].isdigit(): await m.answer("Формат: /moddel TELEGRAM_ID"); return
    uid=int(a[1]); p=await db(); await p.execute("DELETE FROM staff_roles WHERE user_id=$1",uid); await audit(m.from_user.id,"moderator_removed",target=uid); await m.answer("Роль модератора снята.")

@dp.callback_query(F.data.startswith("sup:"))
async def support_staff_cb(c:CallbackQuery):
    if not await is_moderator(c.from_user.id): await c.answer("Доступ только администрации и модераторам",show_alert=True); return
    _,action,tid=c.data.split(':'); tid=int(tid); p=await db()
    t=await p.fetchrow("SELECT * FROM support_tickets WHERE id=$1",tid)
    if not t: await c.answer("Заявка не найдена",show_alert=True); return
    if action=='open':
        msgs=await p.fetch("SELECT sender_id,sender_role,body,created_at FROM support_messages WHERE ticket_id=$1 ORDER BY id DESC LIMIT 12",tid)
        await c.message.answer(f"<b>Заявка #{tid}</b>\nСтатус: {t['status']}\nПользователь: <code>{t['user_id']}</code>\nТема: {escape(t['subject'])}\n\n"+'\n'.join(f"[{x['sender_role']}] {escape(x['body'][:700])}" for x in reversed(msgs)) or 'Сообщений пока нет.')
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Взять в работу",callback_data=f"sup:take:{tid}"),InlineKeyboardButton(text="Закрыть",callback_data=f"sup:close:{tid}")]])
        await c.message.answer(f"Чтобы ответить, отправь: /reply {tid} текст ответа",reply_markup=kb)
    elif action=='take':
        await p.execute("UPDATE support_tickets SET status='in_progress',assigned_to=$1,updated_at=now() WHERE id=$2",c.from_user.id,tid)
        await audit(c.from_user.id,"support_taken",target=t['user_id'],details={'ticket_id':tid}); await c.message.answer(f"Заявка #{tid} назначена тебе.")
    elif action=='close':
        await p.execute("UPDATE support_tickets SET status='closed',updated_at=now() WHERE id=$1",tid)
        await audit(c.from_user.id,"support_closed",target=t['user_id'],details={'ticket_id':tid})
        try: await bot.send_message(t['user_id'],f"Заявка #{tid} закрыта. Если проблема осталась, отправь новую заявку через 🆘 Поддержка.")
        except Exception: pass
        await c.message.answer(f"Заявка #{tid} закрыта.")
    await c.answer()

@dp.message(Command("reply"))
async def support_reply(m:Message):
    if not await is_moderator(m.from_user.id): await m.answer("Доступ запрещён."); return
    a=m.text.split(maxsplit=2)
    if len(a)<3 or not a[1].isdigit(): await m.answer("Формат: /reply ID_ЗАЯВКИ текст ответа"); return
    tid=int(a[1]); body=a[2].strip(); p=await db(); t=await p.fetchrow("SELECT * FROM support_tickets WHERE id=$1 AND status<>'closed'",tid)
    if not t: await m.answer("Открытая заявка не найдена."); return
    await p.execute("INSERT INTO support_messages(ticket_id,sender_id,sender_role,body) VALUES($1,$2,'staff',$3)",tid,m.from_user.id,body)
    await p.execute("UPDATE support_tickets SET status='waiting_user',updated_at=now() WHERE id=$1",tid)
    try: await bot.send_message(t['user_id'],f"💬 Ответ по заявке #{tid}:\\n\\n{escape(body)}")
    except Exception:
        await m.answer("Ответ сохранён, но Telegram не доставил его пользователю."); return
    await audit(m.from_user.id,"support_replied",target=t['user_id'],details={'ticket_id':tid}); await m.answer("Ответ отправлен пользователю.")

@dp.message(F.text & ~F.text.startswith("/"))
async def text_router(m:Message):
    uid=m.from_user.id; t=m.text.strip(); p=await db()
    if uid in SUPPORT_WAIT:
        SUPPORT_WAIT.discard(uid)
        body=t[:3000]
        if not body: await m.answer("Опиши проблему текстом."); return
        rid=await p.fetchval("INSERT INTO support_tickets(user_id,username,subject) VALUES($1,$2,$3) RETURNING id",uid,m.from_user.username,body[:120])
        await p.execute("INSERT INTO support_messages(ticket_id,sender_id,sender_role,body) VALUES($1,$2,'user',$3)",rid,uid,body)
        await m.answer(f"✅ Заявка #{rid} создана. Администраторы и модераторы получили уведомление.")
        await ticket_notify_staff(rid,uid,body); return
    if uid in lookup_wait:
        lookup_wait.discard(uid)
        if t.isdigit(): target=int(t)
        elif t.startswith("@"):
            target=await p.fetchval("SELECT telegram_id FROM users WHERE lower(username)=lower($1)",t[1:])
        else: target=None
        await m.answer(await profile(target) if target else "Пользователь не найден (он должен запустить /start)."); return
    if t=="🆘 Поддержка":
        SUPPORT_WAIT.add(uid); await m.answer("Опиши проблему одним сообщением. Заявка будет отправлена администраторам и модераторам."); return
    if t=="👤 Профиль": await m.answer(await profile(uid))
    elif t=="📊 Мониторинг":
        ss=await user_servers(uid); out=["<b>Мониторинг</b>"]
        for s in ss:
            r=await p.fetchrow("SELECT * FROM latest_metrics WHERE server_id=$1",s["id"])
            if not r: out.append(f"{s['name']}: агент не передавал данные"); continue
            fresh=r["sampled_at"]>datetime.now(timezone.utc)-timedelta(seconds=180)
            st=("🟢 онлайн" if r["online"] else "🔴 оффлайн") if fresh else "🟠 агент не отвечает"
            out.append(f"{s['name']}: {st}; CPU {r['cpu']}%, RAM {r['ram']}%, диск {r['disk']}%")
        await m.answer("\n".join(out) if ss else "Серверов пока нет.")
    elif t=="🖥 Мои серверы":
        ss=await user_servers(uid); await m.answer("\n".join(f"#{s['id']} {s['name']} — {s['role']}" for s in ss) or "Серверов пока нет.")
    elif t=="🔔 Уведомления":
        r=await p.fetchrow("SELECT * FROM notification_settings WHERE user_id=$1",uid)
        kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Все",callback_data="nt:enabled")],
        [InlineKeyboardButton(text="Подписки",callback_data="nt:subscription_alerts"),InlineKeyboardButton(text="Серверы",callback_data="nt:server_alerts")],
        [InlineKeyboardButton(text="Нагрузка",callback_data="nt:resource_alerts")]])
        await m.answer(f"Уведомления: {'включены' if r['enabled'] else 'выключены'}",reply_markup=kb)
    elif t=="📜 Журнал":
        rows=await p.fetch("SELECT event_type,created_at FROM events WHERE user_id=$1 ORDER BY id DESC LIMIT 10",uid)
        await m.answer("\n".join(f"{r['created_at'].strftime('%d.%m %H:%M')} — {r['event_type']}" for r in rows) or "Журнал пока пуст.")
    elif t=="💎 Тарифы": await m.answer(f"Текущий тариф: {(await current_plan(uid)).upper()}\nFree — 1 сервер.\nPro — до 5 серверов. Автоматические платежи Stars пока отключены.")
    elif t=="🛠 Админ-панель":
        if is_admin(uid): await m.answer("Админ-панель:",reply_markup=admin_kb())
        else: await m.answer("Доступ запрещён.")

@dp.callback_query(F.data.startswith("nt:"))
async def notif_cb(c:CallbackQuery):
    col=c.data.split(":")[1]
    if col not in ("enabled","subscription_alerts","server_alerts","resource_alerts"): await c.answer(); return
    p=await db(); old=await p.fetchval(f"SELECT {col} FROM notification_settings WHERE user_id=$1",c.from_user.id)
    await p.execute(f"UPDATE notification_settings SET {col}=$1 WHERE user_id=$2",not old,c.from_user.id)
    r=await p.fetchrow("SELECT * FROM notification_settings WHERE user_id=$1",c.from_user.id)
    await c.message.edit_text(f"Все: {r['enabled']}\nПодписки: {r['subscription_alerts']}\nСерверы: {r['server_alerts']}\nНагрузка: {r['resource_alerts']}")
    await c.answer("Настройка обновлена")

@dp.message(Command("support"))
async def support(m:Message):
    a=m.text.split()
    if len(a)!=2 or not a[1].isdigit(): await m.answer("Формат: /support ID_СЕРВЕРА"); return
    sid=int(a[1]); p=await db()
    role=await p.fetchval("SELECT role FROM server_members WHERE server_id=$1 AND user_id=$2",sid,m.from_user.id)
    if role!="owner": await m.answer("Запросить поддержку может только владелец."); return
    rid=await p.fetchval("INSERT INTO support_requests(server_id,owner_id) VALUES($1,$2) RETURNING id",sid,m.from_user.id)
    kb=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Разрешить 30 минут",callback_data=f"sp:yes:{rid}"),InlineKeyboardButton(text="Отклонить",callback_data=f"sp:no:{rid}")]])
    await bot.send_message(ADMIN_ID,f"Запрос поддержки #{rid}, сервер {sid}, владелец {m.from_user.id}",reply_markup=kb)
    await m.answer(f"Запрос #{rid} отправлен администратору.")

@dp.callback_query(F.data.startswith("sp:"))
async def support_cb(c:CallbackQuery):
    if not is_admin(c.from_user.id): await c.answer("Доступ запрещён",show_alert=True); return
    _,choice,rid=c.data.split(":"); p=await db()
    r=await p.fetchrow("SELECT * FROM support_requests WHERE id=$1 AND status='pending'",int(rid))
    if not r: await c.answer("Запрос уже обработан",show_alert=True); return
    if choice=="yes":
        await p.execute("UPDATE support_requests SET status='approved',approved_at=now(),expires_at=now()+interval '30 minutes' WHERE id=$1",int(rid))
        await notify(r["owner_id"],f"Запрос поддержки одобрен на 30 минут для сервера #{r['server_id']}. Пока это разрешение на диагностику в боте; удалённая консоль не реализована.")
    else:
        await p.execute("UPDATE support_requests SET status='denied' WHERE id=$1",int(rid))
        await notify(r["owner_id"],f"Запрос поддержки для сервера #{r['server_id']} отклонён.")
    await audit(ADMIN_ID,"support_"+choice,target=r["owner_id"],sid=r["server_id"],details={"request_id":int(rid)})
    await c.message.answer("Решение сохранено."); await c.answer()

async def expiry_worker():
    while True:
        try:
            p=await db()
            rows=await p.fetch("""UPDATE subscriptions SET active=FALSE WHERE plan='pro' AND active AND expires_at IS NOT NULL AND expires_at<=now() RETURNING user_id""")
            for r in rows:
                await notify(r["user_id"],"Срок подписки Pro закончился. Тариф переключён на Free.","subscription")
                await audit(None,"subscription_expired",target=r["user_id"])
        except Exception: log.exception("Expiry worker error")
        await asyncio.sleep(60)

async def agent_auth(req):
    token=req.headers.get("Authorization","").removeprefix("Bearer ").strip()
    if not token: raise web.HTTPUnauthorized()
    p=await db(); sid=await p.fetchval("SELECT id FROM servers WHERE agent_token_hash=$1 AND is_active",digest(token))
    if not sid: raise web.HTTPUnauthorized()
    return sid

async def agent_metrics(req):
    sid=await agent_auth(req)
    try:
        d=await req.json(); cpu=float(d["cpu"]); ram=float(d["ram"]); disk=float(d["disk"])
        if any(not 0<=v<=100 for v in (cpu,ram,disk)): raise ValueError()
        players=int(d.get("players",0)); online=bool(d.get("online",False)); tps=d.get("tps")
    except Exception: raise web.HTTPBadRequest(text="Invalid metrics")
    p=await db()
    await p.execute("""INSERT INTO latest_metrics(server_id,cpu,ram,disk,players,online,tps,sampled_at,java_pid)
    VALUES($1,$2,$3,$4,$5,$6,$7,now(),$8) ON CONFLICT(server_id) DO UPDATE SET cpu=EXCLUDED.cpu,ram=EXCLUDED.ram,disk=EXCLUDED.disk,
    players=EXCLUDED.players,online=EXCLUDED.online,tps=EXCLUDED.tps,sampled_at=now(),java_pid=EXCLUDED.java_pid""",
    sid,cpu,ram,disk,players,online,tps,d.get("java_pid"))
    await p.execute("UPDATE servers SET agent_last_seen=now() WHERE id=$1",sid)
    cfg=await p.fetchrow("SELECT * FROM alert_settings WHERE server_id=$1 AND enabled",sid)
    if cfg:
        for metric,val,warn,crit in [("cpu",cpu,cfg["cpu_warning"],cfg["cpu_critical"]),("ram",ram,cfg["ram_warning"],cfg["ram_critical"]),("disk",disk,cfg["disk_warning"],95)]:
            sev="critical" if val>=crit else "warning" if val>=warn else "normal"
            prev=await p.fetchrow("SELECT severity,last_sent_at FROM alert_state WHERE server_id=$1 AND metric=$2",sid,metric)
            send=sev!="normal" and (not prev or prev["severity"]!=sev or prev["last_sent_at"]<datetime.now(timezone.utc)-timedelta(minutes=30))
            if sev=="normal" and prev: await p.execute("DELETE FROM alert_state WHERE server_id=$1 AND metric=$2",sid,metric)
            elif send:
                await p.execute("""INSERT INTO alert_state(server_id,metric,severity,last_sent_at) VALUES($1,$2,$3,now())
                ON CONFLICT(server_id,metric) DO UPDATE SET severity=EXCLUDED.severity,last_sent_at=now()""",sid,metric,sev)
                members=await p.fetch("SELECT user_id FROM server_members WHERE server_id=$1",sid)
                name=await p.fetchval("SELECT name FROM servers WHERE id=$1",sid)
                for x in members: await notify(x["user_id"],f"⚠️ {name}: {metric.upper()} {val:.1f}% ({sev})","resource")
    return web.json_response({"ok":True})

async def health(req): return web.json_response({"status":"ok","service":"mc-server-control-v6"})
@web.middleware
async def timing(request, handler):
    start = time.perf_counter()
    try:
        return await handler(request)
    finally:
        if request.path.startswith("/telegram/") and pool:
            try:
                await pool.execute(
                    "INSERT INTO performance_samples(update_type,duration_ms) VALUES('telegram_http',$1)",
                    (time.perf_counter() - start) * 1000
                )
            except Exception:
                log.exception("performance sample failed")

async def startup(app):
    global pool
    pool=await asyncpg.create_pool(DATABASE_URL,min_size=1,max_size=5,command_timeout=15)
    async with pool.acquire() as c: await c.execute(SCHEMA)
    await bot.set_webhook(PUBLIC_URL+WEBHOOK_PATH,secret_token=WEBHOOK_SECRET,drop_pending_updates=True)
    app["expiry_task"]=asyncio.create_task(expiry_worker())
async def cleanup(app):
    app["expiry_task"].cancel()
    if pool: await pool.close()
    await bot.session.close()
def main():
    app=web.Application(middlewares=[timing])
    app.router.add_get("/healthz",health)
    app.router.add_post("/api/agent/metrics",agent_metrics)
    SimpleRequestHandler(dispatcher=dp,bot=bot,secret_token=WEBHOOK_SECRET).register(app,path=WEBHOOK_PATH)
    setup_application(app,dp,bot=bot)
    app.on_startup.append(startup); app.on_cleanup.append(cleanup)
    web.run_app(app,host="0.0.0.0",port=PORT)
if __name__=="__main__": main()
