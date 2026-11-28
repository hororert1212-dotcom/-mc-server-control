import asyncio
import logging
import os
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message, CallbackQuery
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mc_server_control")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
OWNER_ID_RAW = os.getenv("OWNER_ID", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PORT = int(os.getenv("PORT", "10000"))
WEBHOOK_PATH = "/telegram-webhook"

if not BOT_TOKEN:
    raise RuntimeError("Не задана переменная BOT_TOKEN")
if not OWNER_ID_RAW.isdigit():
    raise RuntimeError("OWNER_ID должен быть числовым Telegram ID")
if len(WEBHOOK_SECRET) < 32:
    raise RuntimeError("WEBHOOK_SECRET должен содержать не менее 32 символов")

OWNER_ID = int(OWNER_ID_RAW)
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

notifications_enabled = True
refresh_interval = 30

MAIN_MENU = [
    ("📊 Мониторинг", "monitor"),
    ("⌨️ Консоль", "console"),
    ("📜 Логи и настройки", "logs"),
    ("👥 Игроки", "players"),
]

def main_keyboard():
    from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="📊 Мониторинг", callback_data="monitor"),
            InlineKeyboardButton(text="⌨️ Консоль", callback_data="console"),
        ],
        [
            InlineKeyboardButton(text="📜 Логи и настройки", callback_data="logs"),
            InlineKeyboardButton(text="👥 Игроки", callback_data="players"),
        ],
    ])

def back_keyboard():
    from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")]
    ])

def settings_keyboard():
    from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
    notify_text = "🔔 Уведомления: ВКЛ" if notifications_enabled else "🔕 Уведомления: ВЫКЛ"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=notify_text, callback_data="toggle_notifications")],
        [
            InlineKeyboardButton(text="➖ Интервал", callback_data="interval_down"),
            InlineKeyboardButton(text=f"{refresh_interval} сек.", callback_data="interval_info"),
            InlineKeyboardButton(text="➕ Интервал", callback_data="interval_up"),
        ],
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="home")],
    ])

def is_owner(user_id: int) -> bool:
    return user_id == OWNER_ID

@dp.message(CommandStart())
async def start_handler(message: Message):
    if not message.from_user:
        return
    if not is_owner(message.from_user.id):
        await message.answer(
            "⛔ Доступ закрыт. Этот бот предназначен только для владельца.\n"
            f"Твой Telegram ID: <code>{message.from_user.id}</code>\n"
            "Если ты владелец, внеси этот номер в переменную OWNER_ID в Render."
        , parse_mode="HTML")
        return
    await message.answer(
        "🟩 <b>MC Server Control</b>\n\n"
        "Панель управления Minecraft-сервером.\n"
        "Сейчас включён демонстрационный режим: сервер ещё не подключён.\n\n"
        "Выбери раздел:",
        reply_markup=main_keyboard(),
        parse_mode="HTML",
    )

@dp.callback_query()
async def callback_handler(callback: CallbackQuery):
    global notifications_enabled, refresh_interval

    if not callback.from_user or not is_owner(callback.from_user.id):
        await callback.answer("⛔ Доступ закрыт", show_alert=True)
        return

    data = callback.data or ""
    if data == "home":
        await callback.message.edit_text(
            "🟩 <b>MC Server Control</b>\n\n"
            "Демонстрационный режим — сервер пока не подключён.\nВыбери раздел:",
            reply_markup=main_keyboard(),
            parse_mode="HTML",
        )
    elif data == "monitor":
        await callback.message.edit_text(
            "📊 <b>Мониторинг</b>\n\n"
            "🟡 Статус сервера: НЕ ПОДКЛЮЧЁН\n"
            "CPU: —\nRAM: —\nTPS: —\nДиск: —\nСеть: —\nИгроки онлайн: —\n\n"
            "<i>Показатели появятся после подключения компьютера.</i>",
            reply_markup=back_keyboard(),
            parse_mode="HTML",
        )
    elif data == "console":
        await callback.message.edit_text(
            "⌨️ <b>Консоль</b>\n\n"
            "🟡 Сервер не подключён.\n"
            "В демонстрационном режиме команды не выполняются.\n\n"
            "После подключения добавим безопасную отправку команд только владельцем.",
            reply_markup=back_keyboard(),
            parse_mode="HTML",
        )
    elif data == "logs":
        await callback.message.edit_text(
            "📜 <b>Логи и настройки</b>\n\n"
            "Логи: сервер ещё не подключён.\n"
            "Настройки ниже пока действуют только до перезапуска бота.",
            reply_markup=settings_keyboard(),
            parse_mode="HTML",
        )
    elif data == "players":
        await callback.message.edit_text(
            "👥 <b>Игроки</b>\n\n"
            "🟡 Сервер не подключён.\n"
            "Онлайн: —\nWhitelist: недоступен\nБаны: недоступны\nИстория подключений: пока пуста",
            reply_markup=back_keyboard(),
            parse_mode="HTML",
        )
    elif data == "toggle_notifications":
        notifications_enabled = not notifications_enabled
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())
    elif data == "interval_down":
        refresh_interval = max(10, refresh_interval - 10)
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())
    elif data == "interval_up":
        refresh_interval = min(300, refresh_interval + 10)
        await callback.message.edit_reply_markup(reply_markup=settings_keyboard())
    elif data == "interval_info":
        await callback.answer("Интервал демонстрационный; обновление сервера пока не подключено.")
    else:
        await callback.answer("Неизвестная кнопка")
        return

    await callback.answer()

async def health(request: web.Request):
    return web.Response(text="MC Server Control is running")

async def on_startup(bot: Bot):
    hostname = os.getenv("RENDER_EXTERNAL_HOSTNAME", "").strip()
    if not hostname:
        raise RuntimeError("Render не передал RENDER_EXTERNAL_HOSTNAME")
    webhook_url = f"https://{hostname}{WEBHOOK_PATH}"
    await bot.set_webhook(
        url=webhook_url,
        secret_token=WEBHOOK_SECRET,
        allowed_updates=dp.resolve_used_update_types(),
    )
    logger.info("Webhook установлен: %s", webhook_url)

async def on_shutdown(bot: Bot):
    await bot.session.close()

def main():
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    app = web.Application()
    app.router.add_get("/", health)
    SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=WEBHOOK_SECRET,
    ).register(app, path=WEBHOOK_PATH)
    setup_application(app, dp, bot=bot)

    web.run_app(app, host="0.0.0.0", port=PORT)

if __name__ == "__main__":
    main()
