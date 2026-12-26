import asyncio
import logging
import os
from contextlib import asynccontextmanager
from decimal import Decimal, ROUND_DOWN
from typing import Any, AsyncIterator
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import aiohttp
import asyncpg
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    Update,
)
from fastapi import FastAPI, Header, HTTPException, Query, Request

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("stars_bot_vercel")

# --- Конфигурация из Environment Variables Vercel ---
BOT_TOKEN = os.environ["BOT_TOKEN"]
PIARFLOW_API_KEY = os.environ["PIARFLOW_API_KEY"]
DATABASE_URL = os.environ["DATABASE_URL"]

# Придумайте случайные строки (32+ символа) для защиты вебхука Telegram и /api/setup
TELEGRAM_WEBHOOK_SECRET = os.environ["TELEGRAM_WEBHOOK_SECRET"]
SETUP_SECRET = os.environ["SETUP_SECRET"]

# Поставьте "1", если бот добавлен в PiarFlow БЕЗ токена Telegram-бота
PIARFLOW_WITHOUT_TOKEN = os.getenv("PIARFLOW_WITHOUT_TOKEN", "0") == "1"
MIN_WITHDRAW_STARS = int(os.getenv("MIN_WITHDRAW_STARS", "50"))
MAX_SPONSORS_PER_REQUEST = 5

# Экономика: 50 звёзд = 76 ₽ (1.52 ₽ за звезду), пользователю идёт 80% (минус 20%)
STAR_PRICE_RUB = Decimal("76") / Decimal("50")
USER_SHARE = Decimal("0.80")


# --- Конвертация валюты ---
def price_rub_to_star_hundredths(price_rub: float | int | str | Decimal) -> int:
    """
    Переводит рубли из поля price PiarFlow в сотые доли звезды с вычетом 20%
    и округлением вниз. Пример: 1.5 ₽ -> 0.78 ⭐ -> 78.
    """
    price = Decimal(str(price_rub))
    if price <= 0:
        return 0
    user_rub = price * USER_SHARE
    stars = (user_rub / STAR_PRICE_RUB).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    return int(stars * 100)


def format_stars(hundredths: int) -> str:
    value = Decimal(hundredths) / Decimal(100)
    return f"{value:.2f}"


def sanitize_dsn(raw_dsn: str) -> str:
    """
    Убирает параметры вроде channel_binding (часто добавляет Neon),
    которые могут вызывать ошибки в asyncpg.
    """
    parsed = urlparse(raw_dsn)
    query_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() != "channel_binding"
    ]
    return urlunparse(parsed._replace(query=urlencode(query_params)))


# --- База данных (асинхронный PostgreSQL для Neon / Supabase) ---
class Database:
    def __init__(self, dsn: str) -> None:
        self.dsn = sanitize_dsn(dsn)

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[asyncpg.Connection]:
        # statement_cache_size=0 обязателен для PgBouncer (Neon Pooler / Supabase Pooler)
        conn = await asyncpg.connect(
            dsn=self.dsn,
            statement_cache_size=0,
            timeout=10,
        )
        try:
            yield conn
        finally:
            await conn.close()

    async def init_schema(self) -> None:
        async with self.connection() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    balance_hundredths INTEGER NOT NULL DEFAULT 0,
                    completed_count INTEGER NOT NULL DEFAULT 0,
                    revoked_count INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS user_tasks (
                    id BIGSERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    link TEXT NOT NULL,
                    reward_hundredths INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE (user_id, link)
                );

                CREATE INDEX IF NOT EXISTS idx_user_tasks_lookup
                    ON user_tasks (user_id, status);
                """
            )

    async def ensure_user(self, user_id: int) -> None:
        async with self.connection() as conn:
            await conn.execute(
                "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                user_id,
            )

    async def get_user_stats(self, user_id: int) -> dict[str, int]:
        async with self.connection() as conn:
            await conn.execute(
                "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                user_id,
            )
            row = await conn.fetchrow(
                """
                SELECT balance_hundredths, completed_count, revoked_count
                FROM users
                WHERE user_id = $1
                """,
                user_id,
            )
            return dict(row) if row else {
                "balance_hundredths": 0,
                "completed_count": 0,
                "revoked_count": 0,
            }

    async def upsert_pending_tasks(
        self, user_id: int, items: list[tuple[str, int]]
    ) -> list[dict[str, Any]]:
        """
        Сохраняет пачку выданных заданий за одно подключение к БД.
        Пропускает задания, которые уже были оплачены ранее.
        """
        saved: list[dict[str, Any]] = []
        async with self.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                    user_id,
                )
                for link, reward_hundredths in items:
                    existing_status = await conn.fetchval(
                        "SELECT status FROM user_tasks WHERE user_id = $1 AND link = $2",
                        user_id,
                        link,
                    )
                    if existing_status == "paid":
                        continue

                    await conn.execute(
                        """
                        INSERT INTO user_tasks (user_id, link, reward_hundredths, status)
                        VALUES ($1, $2, $3, 'pending')
                        ON CONFLICT (user_id, link) DO UPDATE SET
                            reward_hundredths = EXCLUDED.reward_hundredths,
                            status = 'pending',
                            updated_at = NOW()
                        WHERE user_tasks.status <> 'paid'
                        """,
                        user_id,
                        link,
                        reward_hundredths,
                    )
                    saved.append({"link": link, "reward_hundredths": reward_hundredths})
        return saved

    async def get_pending_tasks(self, user_id: int) -> list[dict[str, Any]]:
        async with self.connection() as conn:
            rows = await conn.fetch(
                """
                SELECT link, reward_hundredths
                FROM user_tasks
                WHERE user_id = $1 AND status = 'pending'
                ORDER BY id ASC
                """,
                user_id,
            )
            return [dict(r) for r in rows]

    async def apply_check_results(
        self, user_id: int, checked_sponsors: list[dict[str, Any]]
    ) -> tuple[int, int, int]:
        """
        За одну транзакцию обрабатывает ответ POST /sponsors/check.
        Возвращает: (credited_total, credited_count, not_counted_count).
        """
        credited_total = 0
        credited_count = 0
        not_counted_count = 0

        async with self.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                    user_id,
                )
                for item in checked_sponsors:
                    link = str(item["link"])
                    status = item.get("status")

                    if status == "subscribed":
                        reward = await conn.fetchval(
                            """
                            UPDATE user_tasks
                            SET status = 'paid', updated_at = NOW()
                            WHERE user_id = $1 AND link = $2 AND status = 'pending'
                            RETURNING reward_hundredths
                            """,
                            user_id,
                            link,
                        )
                        if reward and reward > 0:
                            await conn.execute(
                                """
                                UPDATE users
                                SET balance_hundredths = balance_hundredths + $1,
                                    completed_count = completed_count + 1
                                WHERE user_id = $2
                                """,
                                reward,
                                user_id,
                            )
                            credited_total += int(reward)
                            credited_count += 1

                    elif status == "not_counted":
                        await conn.execute(
                            """
                            UPDATE user_tasks
                            SET status = 'not_counted', updated_at = NOW()
                            WHERE user_id = $1 AND link = $2 AND status = 'pending'
                            """,
                            user_id,
                            link,
                        )
                        not_counted_count += 1

        return credited_total, credited_count, not_counted_count

    async def revoke_paid_task(self, user_id: int, offer_link: str) -> int:
        """
        Атомарно списывает награду за отписку. Возвращает списанные сотые (0, если не найдено).
        """
        async with self.connection() as conn:
            async with conn.transaction():
                reward = await conn.fetchval(
                    """
                    UPDATE user_tasks
                    SET status = 'revoked', updated_at = NOW()
                    WHERE user_id = $1 AND link = $2 AND status = 'paid'
                    RETURNING reward_hundredths
                    """,
                    user_id,
                    offer_link,
                )
                if not reward or reward <= 0:
                    return 0

                await conn.execute(
                    """
                    UPDATE users
                    SET balance_hundredths = GREATEST(0, balance_hundredths - $1),
                        revoked_count = revoked_count + 1
                    WHERE user_id = $2
                    """,
                    reward,
                    user_id,
                )
                return int(reward)


# --- Клиент PiarFlow API ---
class PiarFlowError(Exception):
    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code
        self.message = message


class PiarFlowClient:
    BASE_URL = "https://piarflow.com/v1"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        timeout = aiohttp.ClientTimeout(total=12)
        async with aiohttp.ClientSession(headers=headers, timeout=timeout) as session:
            async with session.post(f"{self.BASE_URL}{path}", json=payload) as resp:
                try:
                    data = await resp.json()
                except aiohttp.ContentTypeError:
                    text = await resp.text()
                    raise PiarFlowError(resp.status, text or "Invalid JSON response")

                if resp.status >= 400 or data.get("status") == "error":
                    raise PiarFlowError(
                        resp.status, data.get("message", "Unknown API error")
                    )
                return data

    async def get_sponsors(
        self,
        user_id: int,
        chat_id: int,
        max_sponsors: int = MAX_SPONSORS_PER_REQUEST,
        *,
        first_name: str | None = None,
        username: str | None = None,
        language_code: str | None = None,
        bio: str | None = None,
    ) -> list[dict[str, Any]]:
        payload: dict[str, Any] = {
            "user_id": user_id,
            "chat_id": chat_id,
            "max_sponsors": max_sponsors,
        }
        if PIARFLOW_WITHOUT_TOKEN:
            payload.update(
                {
                    "first_name": first_name,
                    "username": username,
                    "language_code": language_code,
                    "bio": bio,
                }
            )
        data = await self._post("/sponsors", payload)
        return data.get("sponsors", [])

    async def check_sponsors(
        self, user_id: int, links: list[str]
    ) -> list[dict[str, Any]]:
        data = await self._post(
            "/sponsors/check",
            {"user_id": user_id, "links": links},
        )
        return data.get("sponsors", [])


# --- Клавиатуры ---
def main_menu_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🎯 Задания")],
            [KeyboardButton(text="💰 Баланс"), KeyboardButton(text="🎁 Вывод")],
        ],
        resize_keyboard=True,
    )


def tasks_inline_kb(tasks: list[dict[str, Any]]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for idx, task in enumerate(tasks, start=1):
        reward_str = format_stars(task["reward_hundredths"])
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"Задание #{idx} — +{reward_str} ⭐",
                    url=task["link"],
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton(
                text="✅ Проверить подписки",
                callback_data="check_tasks",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


# --- Роутер aiogram 3 ---
db = Database(DATABASE_URL)
piarflow = PiarFlowClient(PIARFLOW_API_KEY)
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    if not message.from_user:
        return
    await db.ensure_user(message.from_user.id)
    await message.answer(
        "Привет! Подписывайся на спонсоров и зарабатывай Telegram Stars ⭐\n\n"
        "Нажми «🎯 Задания», чтобы получить доступные подписки.\n"
        "⚠️ Не отписывайся от каналов — за отписку звёзды списываются автоматически.",
        reply_markup=main_menu_kb(),
    )


@router.message(F.text == "🎯 Задания")
async def handle_get_tasks(message: Message) -> None:
    if not message.from_user:
        return
    user = message.from_user

    try:
        sponsors = await piarflow.get_sponsors(
            user_id=user.id,
            chat_id=message.chat.id,
            max_sponsors=MAX_SPONSORS_PER_REQUEST,
            first_name=user.first_name,
            username=user.username,
            language_code=user.language_code,
            bio=None,
        )
    except PiarFlowError as e:
        if e.status_code == 404:
            await message.answer("Сейчас нет доступных заданий. Загляните чуть позже!")
            return
        if e.status_code == 429:
            await message.answer("Слишком много запросов. Попробуйте через пару секунд.")
            return
        logger.error("PiarFlow /sponsors error: %s", e)
        await message.answer("Не удалось загрузить задания. Попробуйте позже.")
        return

    candidates: list[tuple[str, int]] = []
    for item in sponsors:
        if item.get("status") == "subscribed":
            continue
        reward_hundredths = price_rub_to_star_hundredths(item.get("price", 0))
        if reward_hundredths <= 0:
            continue
        candidates.append((str(item["link"]), reward_hundredths))

    available_tasks = (
        await db.upsert_pending_tasks(user.id, candidates) if candidates else []
    )

    if not available_tasks:
        await message.answer("Новых оплачиваемых заданий пока нет. Попробуйте позже!")
        return

    total_possible = sum(t["reward_hundredths"] for t in available_tasks)
    await message.answer(
        f"Доступно заданий: <b>{len(available_tasks)}</b>\n"
        f"Можно заработать: <b>+{format_stars(total_possible)} ⭐</b>\n\n"
        "Подпишитесь на каналы ниже и нажмите «✅ Проверить подписки»:",
        parse_mode="HTML",
        reply_markup=tasks_inline_kb(available_tasks),
    )


@router.callback_query(F.data == "check_tasks")
async def handle_check_tasks(callback: CallbackQuery) -> None:
    user_id = callback.from_user.id
    pending = await db.get_pending_tasks(user_id)

    if not pending:
        await callback.answer("Нет активных заданий для проверки.", show_alert=True)
        return

    links = [t["link"] for t in pending]
    try:
        checked = await piarflow.check_sponsors(user_id=user_id, links=links)
    except PiarFlowError as e:
        logger.error("PiarFlow /sponsors/check error: %s", e)
        await callback.answer(
            "Ошибка проверки. Попробуйте через пару секунд.", show_alert=True
        )
        return

    credited_total, credited_count, not_counted_count = await db.apply_check_results(
        user_id, checked
    )
    remaining = await db.get_pending_tasks(user_id)
    stats = await db.get_user_stats(user_id)

    lines: list[str] = []
    if credited_count > 0:
        lines.append(
            f"✅ Засчитано заданий: <b>{credited_count}</b> "
            f"(<b>+{format_stars(credited_total)} ⭐</b>)"
        )
    else:
        lines.append("⏳ Новых выполненных подписок пока не обнаружено.")

    if not_counted_count > 0:
        lines.append(
            f"⚠️ Не засчитано системой (истёк срок или лимит): <b>{not_counted_count}</b>"
        )

    lines.append(
        f"\n💰 Текущий баланс: <b>{format_stars(stats['balance_hundredths'])} ⭐</b>"
    )

    if remaining:
        lines.append(f"\nОсталось выполнить: <b>{len(remaining)}</b>")
        markup = tasks_inline_kb(remaining)
    else:
        lines.append(
            "\nВсе текущие задания обработаны! Нажмите «🎯 Задания» для новой подборки."
        )
        markup = None

    if callback.message:
        try:
            await callback.message.edit_text(
                "\n".join(lines),
                parse_mode="HTML",
                reply_markup=markup,
            )
        except TelegramBadRequest:
            pass
    await callback.answer()


@router.message(F.text == "💰 Баланс")
async def handle_balance(message: Message) -> None:
    if not message.from_user:
        return
    stats = await db.get_user_stats(message.from_user.id)
    await message.answer(
        f"💰 Ваш баланс: <b>{format_stars(stats['balance_hundredths'])} ⭐</b>\n"
        f"✅ Выполнено заданий: <b>{stats['completed_count']}</b>\n"
        f"🔻 Списаний за отписки: <b>{stats['revoked_count']}</b>",
        parse_mode="HTML",
    )


@router.message(F.text == "🎁 Вывод")
async def handle_withdraw(message: Message) -> None:
    if not message.from_user:
        return
    stats = await db.get_user_stats(message.from_user.id)
    balance_stars = stats["balance_hundredths"] // 100

    if balance_stars < MIN_WITHDRAW_STARS:
        await message.answer(
            f"Минимальная сумма вывода — <b>{MIN_WITHDRAW_STARS} ⭐</b>.\n"
            f"Сейчас на балансе: <b>{format_stars(stats['balance_hundredths'])} ⭐</b>.",
            parse_mode="HTML",
        )
        return

    await message.answer(
        f"Доступно к выводу: <b>{balance_stars} ⭐</b>.\n"
        "Подключите здесь создание заявки на вывод с проверкой холда.",
        parse_mode="HTML",
    )


dp = Dispatcher()
dp.include_router(router)


# --- FastAPI приложение для Vercel ---
app = FastAPI()


@app.get("/")
async def healthcheck() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/setup")
async def setup_bot(
    request: Request,
    secret: str = Query(..., description="Значение SETUP_SECRET из Vercel Env"),
) -> dict[str, Any]:
    """
    Одноразовая инициализация после деплоя:
    1. Создаёт таблицы в PostgreSQL.
    2. Регистрирует вебхук Telegram с secret_token.
    """
    if secret != SETUP_SECRET:
        raise HTTPException(status_code=403, detail="Invalid setup secret")

    await db.init_schema()

    base_url = str(request.base_url).rstrip("/")
    # На Vercel за прокси base_url иногда приходит с http — принудительно ставим https
    if base_url.startswith("http://"):
        base_url = "https://" + base_url[len("http://") :]

    telegram_webhook_url = f"{base_url}/api/telegram"
    piarflow_webhook_url = f"{base_url}/api/piarflow"

    bot = Bot(token=BOT_TOKEN)
    try:
        await bot.set_webhook(
            url=telegram_webhook_url,
            secret_token=TELEGRAM_WEBHOOK_SECRET,
            drop_pending_updates=True,
        )
    finally:
        await bot.session.close()

    return {
        "ok": True,
        "db_initialized": True,
        "telegram_webhook": telegram_webhook_url,
        "piarflow_webhook_to_paste": piarflow_webhook_url,
    }


@app.post("/api/telegram")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: str | None = Header(default=None),
) -> dict[str, bool]:
    if x_telegram_bot_api_secret_token != TELEGRAM_WEBHOOK_SECRET:
        raise HTTPException(status_code=403, detail="Invalid Telegram secret token")

    data = await request.json()
    bot = Bot(token=BOT_TOKEN)
    try:
        update = Update.model_validate(data, context={"bot": bot})
        await dp.feed_update(bot=bot, update=update)
    finally:
        await bot.session.close()

    return {"ok": True}


@app.post("/api/piarflow")
async def piarflow_webhook(request: Request) -> dict[str, bool]:
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    # Тестовый запрос при сохранении URL в боте PiarFlow
    if payload.get("test"):
        logger.info("Received PiarFlow test webhook")
        return {"ok": True}

    if payload.get("status") == "unsubscribed":
        try:
            tg_user_id = int(payload["tg_user_id"])
            offer_link = str(payload["offer_link"])
        except (KeyError, TypeError, ValueError):
            raise HTTPException(status_code=400, detail="Missing required fields")

        revoked = await db.revoke_paid_task(tg_user_id, offer_link)
        if revoked > 0:
            # На Vercel нельзя оставлять фоновые create_task после return —
            # отправляем уведомление с коротким таймаутом ДО ответа PiarFlow.
            bot = Bot(token=BOT_TOKEN)
            try:
                await asyncio.wait_for(
                    bot.send_message(
                        chat_id=tg_user_id,
                        text=(
                            f"🔻 Вы отписались от спонсора — с баланса списано "
                            f"<b>{format_stars(revoked)} ⭐</b>."
                        ),
                        parse_mode="HTML",
                    ),
                    timeout=3.0,
                )
            except Exception as e:
                logger.debug("Could not notify user %s: %s", tg_user_id, e)
            finally:
                await bot.session.close()

    return {"ok": True}
