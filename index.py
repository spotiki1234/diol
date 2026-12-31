import asyncio
import html
import json
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Any, AsyncIterator
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import aiohttp
import asyncpg
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    Update,
    User,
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
TELEGRAM_WEBHOOK_SECRET = os.environ["TELEGRAM_WEBHOOK_SECRET"]
SETUP_SECRET = os.environ["SETUP_SECRET"]

DEFAULT_ADMIN_IDS: set[int] = {6201473520}


def _load_admin_ids() -> set[int]:
    ids = set(DEFAULT_ADMIN_IDS)
    raw = os.getenv("ADMIN_ID", "").strip()
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids


ADMIN_IDS: set[int] = _load_admin_ids()
PIARFLOW_WITHOUT_TOKEN = os.getenv("PIARFLOW_WITHOUT_TOKEN", "0") == "1"
MAX_SPONSORS_PER_REQUEST = 5
ONBOARDING_SPONSORS_COUNT = 3

# Экономика: 50 звёзд = 76 ₽ (1.52 ₽ за звезду), пользователю идёт 80% (минус 20%)
STAR_PRICE_RUB = Decimal("76") / Decimal("50")
USER_SHARE = Decimal("0.80")

WELCOME_TEXT = (
    "Привет! Подписывайся на спонсоров и обменивай звёзды на подарки Telegram 🎁\n\n"
    "Нажми «🎯 Задания», чтобы получить доступные подписки.\n"
    "⚠️ Не отписывайся от каналов — за отписку звёзды списываются автоматически."
)


def is_admin(user_id: int | None) -> bool:
    return bool(user_id and user_id in ADMIN_IDS)


# --- Каталог подарков ---
@dataclass(frozen=True)
class GiftItem:
    key: str
    emoji: str
    title: str
    stars: int


GIFTS: tuple[GiftItem, ...] = (
    GiftItem("bear", "🧸", "Мишка", 15),
    GiftItem("heart", "💗", "Сердце", 15),
    GiftItem("giftbox", "🎁", "Коробка", 25),
    GiftItem("rose", "🌹", "Роза", 25),
    GiftItem("cake", "🎂", "Торт", 50),
    GiftItem("bouquet", "💐", "Букет", 50),
    GiftItem("rocket", "🚀", "Ракета", 50),
    GiftItem("trophy", "🏆", "Кубок", 100),
    GiftItem("ring", "💍", "Кольцо", 100),
)
GIFTS_BY_KEY: dict[str, GiftItem] = {g.key: g for g in GIFTS}


# --- Утилиты ---
def price_rub_to_star_hundredths(price_rub: float | int | str | Decimal) -> int:
    price = Decimal(str(price_rub))
    if price <= 0:
        return 0
    user_rub = price * USER_SHARE
    stars = (user_rub / STAR_PRICE_RUB).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
    return int(stars * 100)


def format_stars(hundredths: int) -> str:
    value = Decimal(hundredths) / Decimal(100)
    return f"{value:.2f}"


def plural_tasks(n: int) -> str:
    if 11 <= n % 100 <= 19:
        return "заданий"
    last = n % 10
    if last == 1:
        return "задание"
    if 2 <= last <= 4:
        return "задания"
    return "заданий"


def sanitize_dsn(raw_dsn: str) -> str:
    parsed = urlparse(raw_dsn)
    query_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() != "channel_binding"
    ]
    return urlunparse(parsed._replace(query=urlencode(query_params)))


# --- База данных (асинхронный PostgreSQL / Neon) ---
class Database:
    def __init__(self, dsn: str) -> None:
        self.dsn = sanitize_dsn(dsn)

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[asyncpg.Connection]:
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
                    onboarding_done BOOLEAN NOT NULL DEFAULT FALSE,
                    onboarding_links TEXT[] NOT NULL DEFAULT '{}',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                ALTER TABLE users
                    ADD COLUMN IF NOT EXISTS onboarding_done BOOLEAN NOT NULL DEFAULT TRUE;
                ALTER TABLE users
                    ALTER COLUMN onboarding_done SET DEFAULT FALSE;
                ALTER TABLE users
                    ADD COLUMN IF NOT EXISTS onboarding_links TEXT[] NOT NULL DEFAULT '{}';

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

                CREATE TABLE IF NOT EXISTS withdrawals (
                    id BIGSERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    username TEXT NOT NULL,
                    gift_key TEXT NOT NULL,
                    gift_title TEXT NOT NULL,
                    gift_emoji TEXT NOT NULL,
                    stars INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    error_text TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    processed_at TIMESTAMPTZ
                );

                CREATE INDEX IF NOT EXISTS idx_withdrawals_status
                    ON withdrawals (status, created_at);
                """
            )

    async def get_admin_stats(self) -> dict[str, int]:
        async with self.connection() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                    (SELECT COUNT(*) FROM users) AS users_count,
                    COALESCE((SELECT SUM(balance_hundredths) FROM users), 0) AS total_balance_hundredths,
                    (SELECT COUNT(*) FROM user_tasks WHERE status = 'paid') AS paid_tasks_count,
                    (SELECT COUNT(*) FROM withdrawals WHERE status = 'pending') AS pending_withdrawals_count
                """
            )
            return {
                "users_count": int(row["users_count"]) if row else 0,
                "total_balance_hundredths": int(row["total_balance_hundredths"]) if row else 0,
                "paid_tasks_count": int(row["paid_tasks_count"]) if row else 0,
                "pending_withdrawals_count": int(row["pending_withdrawals_count"]) if row else 0,
            }

    async def reset_database(self) -> None:
        async with self.connection() as conn:
            async with conn.transaction():
                await conn.execute(
                    "TRUNCATE TABLE withdrawals, user_tasks, users RESTART IDENTITY CASCADE"
                )

    async def get_or_create_onboarding_state(
        self, user_id: int
    ) -> tuple[bool, list[str]]:
        async with self.connection() as conn:
            await conn.execute(
                "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                user_id,
            )
            row = await conn.fetchrow(
                "SELECT onboarding_done, onboarding_links FROM users WHERE user_id = $1",
                user_id,
            )
            if not row:
                return False, []
            return bool(row["onboarding_done"]), list(row["onboarding_links"] or [])

    async def save_onboarding_links(self, user_id: int, links: list[str]) -> None:
        async with self.connection() as conn:
            await conn.execute(
                """
                UPDATE users
                SET onboarding_links = $2
                WHERE user_id = $1
                """,
                user_id,
                links,
            )

    async def complete_onboarding(self, user_id: int) -> None:
        async with self.connection() as conn:
            await conn.execute(
                """
                UPDATE users
                SET onboarding_done = TRUE,
                    onboarding_links = '{}'
                WHERE user_id = $1
                """,
                user_id,
            )

    async def get_user_stats(self, user_id: int) -> dict[str, Any]:
        async with self.connection() as conn:
            await conn.execute(
                "INSERT INTO users (user_id) VALUES ($1) ON CONFLICT (user_id) DO NOTHING",
                user_id,
            )
            row = await conn.fetchrow(
                """
                SELECT
                    u.balance_hundredths,
                    u.completed_count,
                    u.revoked_count,
                    u.onboarding_done,
                    COALESCE((
                        SELECT COUNT(*)
                        FROM withdrawals w
                        WHERE w.user_id = u.user_id AND w.status IN ('pending', 'processing')
                    ), 0) AS pending_withdrawals
                FROM users u
                WHERE u.user_id = $1
                """,
                user_id,
            )
            return dict(row) if row else {
                "balance_hundredths": 0,
                "completed_count": 0,
                "revoked_count": 0,
                "onboarding_done": False,
                "pending_withdrawals": 0,
            }

    async def upsert_pending_tasks(
        self, user_id: int, items: list[tuple[str, int]]
    ) -> list[dict[str, Any]]:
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

    async def apply_check_results_and_fetch(
        self, user_id: int, checked_sponsors: list[dict[str, Any]]
    ) -> tuple[int, int, int, list[dict[str, Any]], int]:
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

            remaining_rows = await conn.fetch(
                """
                SELECT link, reward_hundredths
                FROM user_tasks
                WHERE user_id = $1 AND status = 'pending'
                ORDER BY id ASC
                """,
                user_id,
            )
            balance = await conn.fetchval(
                "SELECT balance_hundredths FROM users WHERE user_id = $1",
                user_id,
            )

        return (
            credited_total,
            credited_count,
            not_counted_count,
            [dict(r) for r in remaining_rows],
            int(balance or 0),
        )

    async def revoke_paid_task(self, user_id: int, offer_link: str) -> int:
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

    async def create_withdrawal(
        self, user_id: int, username: str, gift: GiftItem
    ) -> dict[str, Any] | None:
        cost_hundredths = gift.stars * 100
        async with self.connection() as conn:
            async with conn.transaction():
                new_balance = await conn.fetchval(
                    """
                    UPDATE users
                    SET balance_hundredths = balance_hundredths - $1
                    WHERE user_id = $2 AND balance_hundredths >= $1
                    RETURNING balance_hundredths
                    """,
                    cost_hundredths,
                    user_id,
                )
                if new_balance is None:
                    return None

                wd = await conn.fetchrow(
                    """
                    INSERT INTO withdrawals (user_id, username, gift_key, gift_title, gift_emoji, stars, status)
                    VALUES ($1, $2, $3, $4, $5, $6, 'pending')
                    RETURNING id, user_id, username, gift_key, gift_title, gift_emoji, stars
                    """,
                    user_id,
                    username,
                    gift.key,
                    gift.title,
                    gift.emoji,
                    gift.stars,
                )
                result = dict(wd)
                result["new_balance_hundredths"] = int(new_balance)
                return result

    async def mark_withdrawal_sent_manual(self, wd_id: int) -> dict[str, Any] | None:
        async with self.connection() as conn:
            row = await conn.fetchrow(
                """
                UPDATE withdrawals
                SET status = 'sent', error_text = NULL, processed_at = NOW()
                WHERE id = $1 AND status IN ('pending', 'error')
                RETURNING id, user_id, username, gift_title, gift_emoji, stars
                """,
                wd_id,
            )
            return dict(row) if row else None

    async def reject_withdrawal_and_refund(self, wd_id: int) -> dict[str, Any] | None:
        async with self.connection() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    UPDATE withdrawals
                    SET status = 'rejected', processed_at = NOW()
                    WHERE id = $1 AND status IN ('pending', 'error')
                    RETURNING id, user_id, username, gift_title, gift_emoji, stars
                    """,
                    wd_id,
                )
                if not row:
                    return None

                await conn.execute(
                    """
                    UPDATE users
                    SET balance_hundredths = balance_hundredths + $1
                    WHERE user_id = $2
                    """,
                    int(row["stars"]) * 100,
                    int(row["user_id"]),
                )
                return dict(row)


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
                raw_text = await resp.text()
                logger.info(
                    "PiarFlow %s -> HTTP %s: %s",
                    path,
                    resp.status,
                    raw_text[:1000],
                )
                try:
                    data = json.loads(raw_text)
                except ValueError:
                    raise PiarFlowError(resp.status, raw_text or "Invalid JSON response")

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


# --- Клавиатуры и тексты ---
def main_menu_kb(user_id: int | None = None) -> ReplyKeyboardMarkup:
    rows = [
        [KeyboardButton(text="🎯 Задания")],
        [KeyboardButton(text="💰 Баланс"), KeyboardButton(text="🎁 Вывод")],
    ]
    if is_admin(user_id):
        rows.append([KeyboardButton(text="⚙️ Админ-панель")])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)


def admin_panel_text(stats: dict[str, int]) -> str:
    return (
        "⚙️ <b>Админ-панель</b>\n\n"
        f"👥 Пользователей в БД: <b>{stats['users_count']}</b>\n"
        f"💰 Общий баланс: <b>{format_stars(stats['total_balance_hundredths'])} ⭐</b>\n"
        f"✅ Оплаченных заданий: <b>{stats['paid_tasks_count']}</b>\n"
        f"⏳ Заявок на вывод (pending): <b>{stats['pending_withdrawals_count']}</b>"
    )


def admin_panel_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🔄 Обновить статистику",
                    callback_data="adm_panel",
                )
            ],
            [
                InlineKeyboardButton(
                    text="🗑 Сбросить базу данных",
                    callback_data="adm_reset_ask",
                )
            ],
        ]
    )


def admin_reset_confirm_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Да, очистить всю БД",
                    callback_data="adm_reset_confirm",
                )
            ],
            [
                InlineKeyboardButton(
                    text="❌ Отмена",
                    callback_data="adm_panel",
                )
            ],
        ]
    )


def onboarding_text(count: int) -> str:
    return (
        f"💫 Для продолжения фарма звёзд, пожалуйста, выполни всего "
        f"{count} {plural_tasks(count)} 🫶\n\n"
        "<blockquote>"
        "1️⃣ Подпишись на наших спонсоров (<b>это займёт 5 секунд</b>)\n"
        "2️⃣ Жми кнопку «✅ Проверить подписку»"
        "</blockquote>"
    )


def onboarding_kb(links: list[str]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for link in links:
        row.append(InlineKeyboardButton(text="🧷 Подписаться", url=link))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)

    rows.append(
        [
            InlineKeyboardButton(
                text="✅ Проверить подписку",
                callback_data="check_onboarding",
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)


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


def gifts_catalog_kb() -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for gift in GIFTS:
        row.append(
            InlineKeyboardButton(
                text=f"{gift.emoji} {gift.title} — {gift.stars} ⭐",
                callback_data=f"wd_pick:{gift.key}",
            )
        )
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return InlineKeyboardMarkup(inline_keyboard=rows)


def gift_confirm_kb(gift_key: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Подтвердить вывод",
                    callback_data=f"wd_confirm:{gift_key}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ Назад к подаркам",
                    callback_data="wd_menu",
                )
            ],
        ]
    )


def admin_withdrawal_kb(wd_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Отправил вручную",
                    callback_data=f"adm_done:{wd_id}",
                ),
                InlineKeyboardButton(
                    text="❌ Отклонить",
                    callback_data=f"adm_reject:{wd_id}",
                ),
            ]
        ]
    )


# --- Роутер aiogram 3 ---
db = Database(DATABASE_URL)
piarflow = PiarFlowClient(PIARFLOW_API_KEY)
router = Router()


async def send_onboarding_or_welcome(message: Message, user: User) -> bool:
    onboarding_done, saved_links = await db.get_or_create_onboarding_state(user.id)
    if onboarding_done:
        return True

    links = saved_links
    if not links:
        try:
            sponsors = await piarflow.get_sponsors(
                user_id=user.id,
                chat_id=message.chat.id,
                max_sponsors=ONBOARDING_SPONSORS_COUNT,
                first_name=user.first_name,
                username=user.username,
                language_code=user.language_code,
                bio=None,
            )
            links = [
                str(item["link"])
                for item in sponsors
                if item.get("status") != "subscribed"
            ][:ONBOARDING_SPONSORS_COUNT]
        except PiarFlowError as e:
            if e.status_code == 404:
                links = []
            else:
                logger.error("PiarFlow onboarding /sponsors error: %s", e)
                await message.answer(
                    "Не удалось загрузить задания для входа. Попробуйте нажать /start ещё раз."
                )
                return False

        if not links:
            await db.complete_onboarding(user.id)
            return True

        await db.save_onboarding_links(user.id, links)

    await message.answer(
        onboarding_text(len(links)),
        parse_mode="HTML",
        reply_markup=onboarding_kb(links),
    )
    return False


# --- Админ-панель ---
@router.message(Command("admin"))
@router.message(F.text == "⚙️ Админ-панель")
async def cmd_admin_panel(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    stats = await db.get_admin_stats()
    await message.answer(
        admin_panel_text(stats),
        parse_mode="HTML",
        reply_markup=admin_panel_kb(),
    )


@router.callback_query(F.data == "adm_panel")
async def handle_admin_panel_cb(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    stats = await db.get_admin_stats()
    if callback.message:
        try:
            await callback.message.edit_text(
                admin_panel_text(stats),
                parse_mode="HTML",
                reply_markup=admin_panel_kb(),
            )
        except TelegramBadRequest:
            pass
    await callback.answer("Обновлено")


@router.callback_query(F.data == "adm_reset_ask")
async def handle_admin_reset_ask(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    if callback.message:
        try:
            await callback.message.edit_text(
                "⚠️ <b>Подтверждение сброса базы данных</b>\n\n"
                "Будут безвозвратно удалены:\n"
                "• все пользователи и их балансы\n"
                "• история выполненных заданий\n"
                "• все заявки на вывод\n\n"
                "Вы действительно хотите полностью очистить БД?",
                parse_mode="HTML",
                reply_markup=admin_reset_confirm_kb(),
            )
        except TelegramBadRequest:
            pass
    await callback.answer()


@router.callback_query(F.data == "adm_reset_confirm")
async def handle_admin_reset_confirm(callback: CallbackQuery) -> None:
    if not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    await db.reset_database()
    logger.warning("Database reset executed by admin %s", callback.from_user.id)
    if callback.message:
        try:
            await callback.message.edit_text(
                "✅ <b>База данных полностью очищена.</b>\n"
                "Счётчики ID сброшены. При следующем /start все пользователи будут считаться новыми.",
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(
                    inline_keyboard=[
                        [
                            InlineKeyboardButton(
                                text="⬅️ В админ-панель",
                                callback_data="adm_panel",
                            )
                        ]
                    ]
                ),
            )
        except TelegramBadRequest:
            pass
    await callback.answer("База данных сброшена!", show_alert=True)


# --- Пользовательские хендлеры ---
@router.message(CommandStart())
async def cmd_start(message: Message) -> None:
    if not message.from_user:
        return
    has_access = await send_onboarding_or_welcome(message, message.from_user)
    if has_access:
        await message.answer(
            WELCOME_TEXT, reply_markup=main_menu_kb(message.from_user.id)
        )


@router.callback_query(F.data == "check_onboarding")
async def handle_check_onboarding(callback: CallbackQuery, bot: Bot) -> None:
    user_id = callback.from_user.id
    onboarding_done, links = await db.get_or_create_onboarding_state(user_id)

    if onboarding_done:
        await callback.answer("Доступ уже открыт!")
        await bot.send_message(user_id, WELCOME_TEXT, reply_markup=main_menu_kb(user_id))
        return

    if not links:
        await db.complete_onboarding(user_id)
        await callback.answer("Доступ открыт!")
        if callback.message:
            try:
                await callback.message.edit_text("✅ Доступ к боту открыт!")
            except TelegramBadRequest:
                pass
        await bot.send_message(user_id, WELCOME_TEXT, reply_markup=main_menu_kb(user_id))
        return

    try:
        checked = await piarflow.check_sponsors(user_id=user_id, links=links)
    except PiarFlowError as e:
        logger.error("PiarFlow onboarding /sponsors/check error: %s", e)
        await callback.answer(
            "Ошибка проверки. Попробуйте через пару секунд.", show_alert=True
        )
        return

    status_map = {str(item["link"]): item.get("status") for item in checked}
    remaining_links = [
        link for link in links if status_map.get(link, "unsubscribed") == "unsubscribed"
    ]

    if remaining_links:
        if len(remaining_links) != len(links):
            await db.save_onboarding_links(user_id, remaining_links)
            if callback.message:
                try:
                    await callback.message.edit_text(
                        onboarding_text(len(remaining_links)),
                        parse_mode="HTML",
                        reply_markup=onboarding_kb(remaining_links),
                    )
                except TelegramBadRequest:
                    pass
        await callback.answer(
            "❌ Вы подписались не на всех спонсоров! Подпишитесь на оставшиеся каналы и нажмите ещё раз.",
            show_alert=True,
        )
        return

    await db.complete_onboarding(user_id)
    if callback.message:
        try:
            await callback.message.edit_text(
                "✅ Подписки подтверждены! Доступ к боту открыт."
            )
        except TelegramBadRequest:
            pass
    await callback.answer("Доступ открыт!")
    await bot.send_message(user_id, WELCOME_TEXT, reply_markup=main_menu_kb(user_id))


@router.message(F.text == "🎯 Задания")
async def handle_get_tasks(message: Message) -> None:
    if not message.from_user:
        return
    user = message.from_user
    if not await send_onboarding_or_welcome(message, user):
        return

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

    (
        credited_total,
        credited_count,
        not_counted_count,
        remaining,
        balance_hundredths,
    ) = await db.apply_check_results_and_fetch(user_id, checked)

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

    lines.append(f"\n💰 Текущий баланс: <b>{format_stars(balance_hundredths)} ⭐</b>")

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
    if not await send_onboarding_or_welcome(message, message.from_user):
        return
    stats = await db.get_user_stats(message.from_user.id)
    extra = (
        f"\n⏳ Заявок на вывод в очереди: <b>{stats['pending_withdrawals']}</b>"
        if stats["pending_withdrawals"] > 0
        else ""
    )
    await message.answer(
        f"💰 Ваш баланс: <b>{format_stars(stats['balance_hundredths'])} ⭐</b>\n"
        f"✅ Выполнено заданий: <b>{stats['completed_count']}</b>\n"
        f"🔻 Списаний за отписки: <b>{stats['revoked_count']}</b>{extra}",
        parse_mode="HTML",
    )


def _withdraw_menu_text(balance_hundredths: int, username: str | None) -> str:
    username_note = (
        f"Получатель: <b>@{html.escape(username)}</b>"
        if username
        else "⚠️ Для получения подарка установите <b>@username</b> в настройках Telegram."
    )
    return (
        f"🎁 <b>Вывод подарками Telegram</b>\n\n"
        f"💰 Ваш баланс: <b>{format_stars(balance_hundredths)} ⭐</b>\n"
        f"{username_note}\n\n"
        "Выберите подарок:"
    )


@router.message(F.text == "🎁 Вывод")
async def handle_withdraw(message: Message) -> None:
    if not message.from_user:
        return
    if not await send_onboarding_or_welcome(message, message.from_user):
        return
    stats = await db.get_user_stats(message.from_user.id)
    await message.answer(
        _withdraw_menu_text(stats["balance_hundredths"], message.from_user.username),
        parse_mode="HTML",
        reply_markup=gifts_catalog_kb(),
    )


@router.callback_query(F.data == "wd_menu")
async def handle_withdraw_menu_cb(callback: CallbackQuery) -> None:
    stats = await db.get_user_stats(callback.from_user.id)
    if not stats["onboarding_done"]:
        await callback.answer("Сначала пройдите проверку через /start.", show_alert=True)
        return
    if callback.message:
        try:
            await callback.message.edit_text(
                _withdraw_menu_text(
                    stats["balance_hundredths"], callback.from_user.username
                ),
                parse_mode="HTML",
                reply_markup=gifts_catalog_kb(),
            )
        except TelegramBadRequest:
            pass
    await callback.answer()


@router.callback_query(F.data.startswith("wd_pick:"))
async def handle_withdraw_pick(callback: CallbackQuery) -> None:
    gift_key = callback.data.split(":", 1)[1] if callback.data else ""
    gift = GIFTS_BY_KEY.get(gift_key)
    if not gift:
        await callback.answer("Подарок не найден.", show_alert=True)
        return

    user = callback.from_user
    if not user.username:
        await callback.answer(
            "Сначала задайте @username в настройках профиля Telegram — без него подарок нельзя доставить.",
            show_alert=True,
        )
        return

    stats = await db.get_user_stats(user.id)
    if not stats["onboarding_done"]:
        await callback.answer("Сначала пройдите проверку через /start.", show_alert=True)
        return

    need_hundredths = gift.stars * 100
    if stats["balance_hundredths"] < need_hundredths:
        missing = format_stars(need_hundredths - stats["balance_hundredths"])
        await callback.answer(
            f"Недостаточно звёзд. Не хватает ещё {missing} ⭐",
            show_alert=True,
        )
        return

    if callback.message:
        try:
            await callback.message.edit_text(
                f"🎁 <b>Подтверждение вывода</b>\n\n"
                f"Подарок: <b>{gift.emoji} {gift.title}</b>\n"
                f"Стоимость: <b>{gift.stars} ⭐</b>\n"
                f"Получатель: <b>@{html.escape(user.username)}</b>\n\n"
                "Подтвердить заявку?",
                parse_mode="HTML",
                reply_markup=gift_confirm_kb(gift.key),
            )
        except TelegramBadRequest:
            pass
    await callback.answer()


@router.callback_query(F.data.startswith("wd_confirm:"))
async def handle_withdraw_confirm(callback: CallbackQuery, bot: Bot) -> None:
    gift_key = callback.data.split(":", 1)[1] if callback.data else ""
    gift = GIFTS_BY_KEY.get(gift_key)
    if not gift:
        await callback.answer("Подарок не найден.", show_alert=True)
        return

    user = callback.from_user
    if not user.username:
        await callback.answer(
            "Укажите @username в настройках Telegram и попробуйте снова.",
            show_alert=True,
        )
        return

    wd = await db.create_withdrawal(user.id, user.username, gift)
    if not wd:
        await callback.answer("Недостаточно звёзд на балансе.", show_alert=True)
        return

    if callback.message:
        try:
            await callback.message.edit_text(
                f"✅ <b>Заявка #{wd['id']} создана!</b>\n\n"
                f"Подарок: <b>{gift.emoji} {gift.title} ({gift.stars} ⭐)</b>\n"
                f"Получатель: <b>@{html.escape(user.username)}</b>\n"
                f"Остаток баланса: <b>{format_stars(wd['new_balance_hundredths'])} ⭐</b>\n\n"
                "Подарок придёт в ближайшую волну выплат. Как только отправим — бот пришлёт уведомление!",
                parse_mode="HTML",
            )
        except TelegramBadRequest:
            pass
    await callback.answer("Заявка принята!")

    if ADMIN_IDS:
        stats = await db.get_user_stats(user.id)
        for admin_id in ADMIN_IDS:
            try:
                await asyncio.wait_for(
                    bot.send_message(
                        chat_id=admin_id,
                        text=(
                            f"📥 <b>Новая заявка #{wd['id']}</b>\n\n"
                            f"Подарок: <b>{gift.emoji} {gift.title} ({gift.stars} ⭐)</b>\n"
                            f"Пользователь: @{html.escape(user.username)} (<code>{user.id}</code>)\n"
                            f"Статистика: ✅ {stats['completed_count']} / 🔻 отписок: {stats['revoked_count']}\n\n"
                            "Заявка уже в очереди для скрипта на ПК. При желании можно закрыть или отклонить вручную:"
                        ),
                        parse_mode="HTML",
                        reply_markup=admin_withdrawal_kb(int(wd["id"])),
                    ),
                    timeout=3.0,
                )
            except Exception as e:
                logger.debug("Could not notify admin %s about withdrawal #%s: %s", admin_id, wd["id"], e)


@router.callback_query(F.data.startswith("adm_done:"))
async def handle_admin_done(callback: CallbackQuery, bot: Bot) -> None:
    if not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return

    wd_id = int(callback.data.split(":", 1)[1])
    wd = await db.mark_withdrawal_sent_manual(wd_id)
    if not wd:
        await callback.answer("Заявка уже обработана или отправляется скриптом.", show_alert=True)
        return

    if callback.message:
        try:
            await callback.message.edit_text(
                f"✅ Заявка #{wd_id} отмечена как отправленная вручную.\n"
                f"{wd['gift_emoji']} {wd['gift_title']} ({wd['stars']} ⭐) → @{html.escape(wd['username'])}",
                parse_mode="HTML",
            )
        except TelegramBadRequest:
            pass

    try:
        await asyncio.wait_for(
            bot.send_message(
                chat_id=int(wd["user_id"]),
                text=(
                    f"🎉 Подарок <b>{wd['gift_emoji']} {wd['gift_title']}</b> "
                    f"по заявке #{wd_id} отправлен! Проверьте ваш профиль Telegram."
                ),
                parse_mode="HTML",
            ),
            timeout=3.0,
        )
    except Exception:
        pass
    await callback.answer("Отмечено как отправленное")


@router.callback_query(F.data.startswith("adm_reject:"))
async def handle_admin_reject(callback: CallbackQuery, bot: Bot) -> None:
    if not is_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return

    wd_id = int(callback.data.split(":", 1)[1])
    wd = await db.reject_withdrawal_and_refund(wd_id)
    if not wd:
        await callback.answer("Заявка уже обработана.", show_alert=True)
        return

    if callback.message:
        try:
            await callback.message.edit_text(
                f"❌ Заявка #{wd_id} отклонена, {wd['stars']} ⭐ возвращены пользователю @{html.escape(wd['username'])}.",
                parse_mode="HTML",
            )
        except TelegramBadRequest:
            pass

    try:
        await asyncio.wait_for(
            bot.send_message(
                chat_id=int(wd["user_id"]),
                text=(
                    f"❌ Заявка #{wd_id} ({wd['gift_emoji']} {wd['gift_title']}) отклонена.\n"
                    f"На ваш баланс возвращено <b>{wd['stars']}.00 ⭐</b>."
                ),
                parse_mode="HTML",
            ),
            timeout=3.0,
        )
    except Exception:
        pass
    await callback.answer("Заявка отклонена, звёзды возвращены")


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
    if secret != SETUP_SECRET:
        raise HTTPException(status_code=403, detail="Invalid setup secret")

    await db.init_schema()

    base_url = str(request.base_url).rstrip("/")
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
