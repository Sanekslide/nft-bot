import asyncio
import json
import logging
import os
import re
import time
from io import BytesIO
from typing import Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from telethon import TelegramClient, functions, types
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s - [%(levelname)s] - %(message)s")
logger = logging.getLogger("GiftBotPro")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
STRING_SESSION = os.getenv("STRING_SESSION", "")
ADMIN_ID = int(os.getenv("ADMIN_ID", "6994128871"))
DB_PATH = "gifts.db"

# === ВЕРСИЯ БОТА И СПИСОК ИЗМЕНЕНИЙ ===
BOT_VERSION = "2.1"
RELEASE_NOTES = (
    f"🚀 **Бот обновился до версии {BOT_VERSION}!**\n\n"
    "**Что нового добавилось:**\n"
    "• **Удобные страницы коллекций** — кнопка «Далее» теперь всегда сверху, а списки разбиты на аккуратные страницы\n"
    "• **Мультивыбор коллекций кнопками** и ручной ввод через запятую\n"
    "• **Охота по % редкости модели** (≤ 0.5%, ≤ 1%, ≤ 2%) и фильтр **красивых номеров** (`#1–#99`, `#777`, `#1000`)\n"
    "• **Поиск по узору (Pattern)** и авторасчет выгоды от флора модели (`-58% 🔥`)\n"
    "• **Turbo-снайпер 24/7** и бэкап подписок через `/export`\n\n"
    "Нажмите /start, чтобы открыть обновленное меню!"
)

KNOWN_COLLECTIONS: dict[int, str] = {
    5999277561060787166: "Chill Flame",
    5898012527257715797: "Vice Cream",
    6014591077976114307: "Snoop Dogg",
    5999298447486747746: "Liberty Figure",
    5775966332847654507: "Myth Mask",
    6005564615793050414: "Instant Ramen",
    5170594532177215681: "Lol Pop",
    5913351908466098791: "Mirage Lamp",
    5900177027566142759: "Ice Cream",
    5886756255493523118: "Mood Pack",
    5832644211639321671: "Pool Float",
    6006064678835323371: "Happy Brownie",
    5782984811920491178: "B-Day Candle",
    600376764426076664: "Xmas Stocking",
    6012607142387778152: "Swag Bag",
    6003373314888696650: "Candy Cane",
}

POPULAR_BACKDROPS = ["Black", "Onyx Black", "Midnight Blue", "Gold", "Cyberpunk", "Pure Gold"]
COLLECTIONS_PER_PAGE = 14
BACKGROUND_CYCLE_DELAY = 25
TURBO_CYCLE_DELAY = 6

router = Router()


def is_nice_number(num: int) -> bool:
    if num <= 99:
        return True
    s = str(num)
    if len(set(s)) == 1:
        return True
    if num >= 100 and s[1:] == "0" * (len(s) - 1):
        return True
    if s == s[::-1] and len(s) >= 3:
        return True
    return False


class GiftDatabase:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def init_db(self):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    last_notified_version TEXT,
                    joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            await db.execute("""
                CREATE TABLE IF NOT EXISTS gifts (
                    slug TEXT PRIMARY KEY,
                    base_gift_id INTEGER NOT NULL,
                    title TEXT NOT NULL,
                    num INTEGER NOT NULL,
                    model TEXT,
                    model_rarity REAL,
                    backdrop TEXT,
                    pattern TEXT,
                    price_ton REAL NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            await db.execute("""
                CREATE TABLE IF NOT EXISTS subscriptions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    titles_json TEXT,
                    model TEXT,
                    max_rarity REAL,
                    backdrop TEXT,
                    pattern TEXT,
                    nice_num INTEGER DEFAULT 0,
                    max_price REAL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            await db.execute("""
                CREATE TABLE IF NOT EXISTS notified_gifts (
                    sub_id INTEGER NOT NULL,
                    slug TEXT NOT NULL,
                    price_ton REAL NOT NULL,
                    PRIMARY KEY (sub_id, slug)
                )
            """)
            await db.execute("CREATE INDEX IF NOT EXISTS idx_title ON gifts(title);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_model ON gifts(model);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_rarity ON gifts(model_rarity);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_price ON gifts(price_ton);")
            await db.commit()

    async def register_user(self, user_id: int, username: Optional[str] = None, mark_current_version: bool = False):
        version_val = BOT_VERSION if mark_current_version else None
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("""
                INSERT INTO users (user_id, username, last_notified_version)
                VALUES (?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    username = COALESCE(excluded.username, users.username),
                    last_notified_version = COALESCE(excluded.last_notified_version, users.last_notified_version)
            """, (user_id, username, version_val))
            await db.commit()

    async def get_users_for_version_notify(self, version: str) -> list[int]:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute(
                "SELECT user_id FROM users WHERE last_notified_version IS NULL OR last_notified_version != ?",
                (version,)
            ) as cursor:
                return [row[0] for row in await cursor.fetchall()]

    async def get_all_user_ids(self) -> list[int]:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute("SELECT user_id FROM users") as cursor:
                return [row[0] for row in await cursor.fetchall()]

    async def set_user_notified_version(self, user_id: int, version: str):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("UPDATE users SET last_notified_version = ? WHERE user_id = ?", (version, user_id))
            await db.commit()

    async def sync_collection_listings(self, base_gift_id: int, items: list[dict]):
        async with aiosqlite.connect(self.db_path) as db:
            if items:
                await db.executemany("""
                    INSERT INTO gifts (slug, base_gift_id, title, num, model, model_rarity, backdrop, pattern, price_ton, updated_at)
                    VALUES (:slug, :base_gift_id, :title, :num, :model, :model_rarity, :backdrop, :pattern, :price_ton, CURRENT_TIMESTAMP)
                    ON CONFLICT(slug) DO UPDATE SET price_ton = excluded.price_ton, updated_at = CURRENT_TIMESTAMP
                """, items)
                active_slugs = [item["slug"] for item in items]
                placeholders = ",".join("?" for _ in active_slugs)
                await db.execute(
                    f"DELETE FROM gifts WHERE base_gift_id = ? AND slug NOT IN ({placeholders})",
                    [base_gift_id, *active_slugs]
                )
            else:
                await db.execute("DELETE FROM gifts WHERE base_gift_id = ?", (base_gift_id,))
            await db.commit()

    async def get_model_floor(self, title: str, model: Optional[str]) -> Optional[float]:
        if not title or not model:
            return None
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute(
                "SELECT MIN(price_ton) FROM gifts WHERE title = ? AND model = ?",
                (title, model)
            ) as cursor:
                row = await cursor.fetchone()
                return row[0] if row and row[0] is not None else None

    async def search_gifts(
        self,
        titles: Optional[list[str]] = None,
        model: Optional[str] = None,
        max_rarity: Optional[float] = None,
        backdrop: Optional[str] = None,
        pattern: Optional[str] = None,
        nice_num: bool = False,
        max_price: Optional[float] = None,
        limit: int = 12
    ) -> list[dict]:
        query = "SELECT slug, title, num, model, model_rarity, backdrop, pattern, price_ton FROM gifts WHERE 1=1"
        params = []

        if titles:
            title_clauses = ["LOWER(title) LIKE LOWER(?)" for _ in titles]
            query += f" AND ({' OR '.join(title_clauses)})"
            params.extend([f"%{t.strip()}%" for t in titles])

        if model:
            query += " AND LOWER(model) LIKE LOWER(?)"
            params.append(f"%{model.strip()}%")

        if max_rarity is not None:
            query += " AND model_rarity IS NOT NULL AND model_rarity <= ?"
            params.append(max_rarity)

        if backdrop:
            query += " AND LOWER(backdrop) LIKE LOWER(?)"
            params.append(f"%{backdrop.strip()}%")

        if pattern:
            query += " AND LOWER(pattern) LIKE LOWER(?)"
            params.append(f"%{pattern.strip()}%")

        if max_price is not None:
            query += " AND price_ton <= ?"
            params.append(max_price)

        query += " ORDER BY price_ton ASC LIMIT ?"
        fetch_limit = limit * 5 if nice_num else limit
        params.append(fetch_limit)

        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute(query, params) as cursor:
                rows = [dict(row) for row in await cursor.fetchall()]

        if nice_num:
            rows = [r for r in rows if is_nice_number(r["num"])][:limit]

        for r in rows:
            floor = await self.get_model_floor(r["title"], r["model"])
            r["model_floor"] = floor
        return rows

    async def add_subscription(self, user_id: int, filters: dict) -> int:
        await self.register_user(user_id)
        titles = filters.get("titles")
        titles_json = json.dumps(titles, ensure_ascii=False) if titles else None
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                """
                INSERT INTO subscriptions (user_id, titles_json, model, max_rarity, backdrop, pattern, nice_num, max_price)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    user_id,
                    titles_json,
                    filters.get("model"),
                    filters.get("max_rarity"),
                    filters.get("backdrop"),
                    filters.get("pattern"),
                    1 if filters.get("nice_num") else 0,
                    filters.get("max_price"),
                )
            )
            sub_id = cursor.lastrowid
            existing = await self.search_gifts(
                titles=titles,
                model=filters.get("model"),
                max_rarity=filters.get("max_rarity"),
                backdrop=filters.get("backdrop"),
                pattern=filters.get("pattern"),
                nice_num=bool(filters.get("nice_num")),
                max_price=filters.get("max_price"),
                limit=250
            )
            if existing:
                await db.executemany(
                    "INSERT OR IGNORE INTO notified_gifts (sub_id, slug, price_ton) VALUES (?, ?, ?)",
                    [(sub_id, item["slug"], item["price_ton"]) for item in existing]
                )
            await db.commit()
            return sub_id

    async def get_user_subscriptions(self, user_id: int) -> list[dict]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute(
                "SELECT * FROM subscriptions WHERE user_id = ? ORDER BY id DESC",
                (user_id,)
            ) as cursor:
                rows = [dict(row) for row in await cursor.fetchall()]
                for r in rows:
                    r["titles"] = json.loads(r["titles_json"]) if r["titles_json"] else None
                return rows

    async def delete_subscription(self, sub_id: int, user_id: int):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("DELETE FROM subscriptions WHERE id = ? AND user_id = ?", (sub_id, user_id))
            await db.execute("DELETE FROM notified_gifts WHERE sub_id = ?", (sub_id,))
            await db.commit()

    async def get_all_subscriptions(self) -> list[dict]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT * FROM subscriptions") as cursor:
                rows = [dict(row) for row in await cursor.fetchall()]
                for r in rows:
                    r["titles"] = json.loads(r["titles_json"]) if r["titles_json"] else None
                return rows

    async def filter_new_matches(self, sub_id: int, matches: list[dict]) -> list[dict]:
        if not matches:
            return []
        new_items = []
        async with aiosqlite.connect(self.db_path) as db:
            for item in matches:
                async with db.execute(
                    "SELECT price_ton FROM notified_gifts WHERE sub_id = ? AND slug = ?",
                    (sub_id, item["slug"])
                ) as cursor:
                    row = await cursor.fetchone()
                if row is None or item["price_ton"] < row[0]:
                    new_items.append(item)
                    await db.execute("""
                        INSERT INTO notified_gifts (sub_id, slug, price_ton)
                        VALUES (?, ?, ?)
                        ON CONFLICT(sub_id, slug) DO UPDATE SET price_ton = excluded.price_ton
                    """, (sub_id, item["slug"], item["price_ton"]))
            await db.commit()
        return new_items


db = GiftDatabase(DB_PATH)


async def broadcast_release_notes(bot: Bot):
    user_ids = await db.get_users_for_version_notify(BOT_VERSION)
    if not user_ids:
        return
    logger.info(f"Начинаю авто-рассылку версии {BOT_VERSION} для {len(user_ids)} пользователей...")
    sent = 0
    for uid in user_ids:
        try:
            await bot.send_message(
                chat_id=uid,
                text=RELEASE_NOTES,
                parse_mode="Markdown",
                reply_markup=get_main_keyboard()
            )
            await db.set_user_notified_version(uid, BOT_VERSION)
            sent += 1
            await asyncio.sleep(0.05)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except TelegramForbiddenError:
            await db.set_user_notified_version(uid, BOT_VERSION)
        except Exception as e:
            logger.warning(f"Ошибка отправки обновления пользователю {uid}: {e}")
    logger.info(f"Авто-рассылка версии {BOT_VERSION} завершена. Доставлено: {sent}.")


def parse_gift_attributes(attributes: list) -> dict:
    parsed = {"model": None, "model_rarity": None, "backdrop": None, "pattern": None}
    for attr in attributes:
        if isinstance(attr, types.StarGiftAttributeModel):
            parsed["model"] = attr.name
            permille = getattr(attr, "rarity_permille", None) or getattr(getattr(attr, "rarity", None), "permille", None)
            parsed["model_rarity"] = round(permille / 10, 2) if permille else None
        elif isinstance(attr, types.StarGiftAttributeBackdrop):
            parsed["backdrop"] = attr.name
        elif isinstance(attr, types.StarGiftAttributePattern):
            parsed["pattern"] = attr.name
    return parsed


def extract_ton_price(resell_amount) -> Optional[float]:
    if not resell_amount:
        return None
    amounts = resell_amount if isinstance(resell_amount, list) else [resell_amount]
    for amt in amounts:
        if isinstance(amt, types.StarsTonAmount):
            return round(amt.amount / 1_000_000_000, 2)
    return None


async def refresh_available_collections(client: TelegramClient):
    try:
        res = await client(functions.payments.GetStarGiftsRequest(hash=0))
        gifts = getattr(res, "gifts", [])
        added = 0
        for g in gifts:
            title = getattr(g, "title", None)
            gid = getattr(g, "id", None)
            if gid and title and gid not in KNOWN_COLLECTIONS:
                KNOWN_COLLECTIONS[gid] = title
                added += 1
        if added:
            logger.info(f"Автоматически добавлено новых коллекций: {added}")
    except Exception as e:
        logger.warning(f"Не удалось автообновить список коллекций: {e}")


async def fetch_collection(client: TelegramClient, base_gift_id: int) -> list[dict]:
    offset = ""
    collected = []
    while True:
        try:
            result = await client(
                functions.payments.GetResaleStarGiftsRequest(
                    gift_id=base_gift_id, offset=offset, limit=50, sort_by_price=True
                )
            )
        except FloodWaitError as e:
            logger.warning(f"FloodWait {e.seconds} сек.")
            await asyncio.sleep(e.seconds + 1)
            continue
        except Exception as e:
            logger.error(f"Ошибка коллекции {base_gift_id}: {e}")
            break
        if not result.gifts:
            break
        for gift in result.gifts:
            if not isinstance(gift, types.StarGiftUnique):
                continue
            price_ton = extract_ton_price(gift.resell_amount)
            if price_ton is None:
                continue
            attrs = parse_gift_attributes(gift.attributes)
            collected.append({
                "slug": gift.slug,
                "base_gift_id": base_gift_id,
                "title": gift.title,
                "num": gift.num,
                "model": attrs["model"],
                "model_rarity": attrs["model_rarity"],
                "backdrop": attrs["backdrop"],
                "pattern": attrs["pattern"],
                "price_ton": price_ton,
            })
        if getattr(result, "next_offset", None):
            offset = result.next_offset
            await asyncio.sleep(1.2)
        else:
            break
    return collected


def format_gift_line(item: dict) -> str:
    rarity = f" ({item['model_rarity']}%)" if item.get("model_rarity") else ""
    nice_badge = " 🔢" if is_nice_number(item["num"]) else ""
    profit_str = ""
    floor = item.get("model_floor")
    if floor and floor > item["price_ton"] * 1.15:
        discount = int(round((1 - item["price_ton"] / floor) * 100))
        profit_str = f" | Флор модели: ~{floor} TON (**-{discount}%** 🔥)"
    elif floor:
        profit_str = f" | Флор: ~{floor} TON"

    pattern_part = f" | Узор: `{item['pattern']}`" if item.get("pattern") else ""
    return (
        f"🎁 [{item['title']} #{item['num']}](https://t.me/nft/{item['slug']}){nice_badge} — **{item['price_ton']} TON**{profit_str}\n"
        f"   └ Модель: `{item['model']}`{rarity} | Фон: `{item['backdrop']}`{pattern_part}"
    )


def format_filter_summary(f: dict) -> str:
    titles_str = ", ".join(f["titles"]) if f.get("titles") else "Все"
    model_str = f.get("model") or "Любая"
    if f.get("max_rarity") is not None:
        model_str += f" (≤{f['max_rarity']}%)"
    backdrop_str = f.get("backdrop") or "Любой"
    pattern_str = f.get("pattern") or "Любой"
    nice_str = "Да" if f.get("nice_num") else "Нет"
    price_str = f"до {f['max_price']} TON" if f.get("max_price") else "Без лимита"
    return (
        f"• Коллекции: {titles_str}\n"
        f"• Модель: {model_str}\n"
        f"• Фон: {backdrop_str} | Узор: {pattern_str}\n"
        f"• Красивый номер: {nice_str} | Цена: {price_str}"
    )


async def check_and_notify_subscriptions(bot: Bot):
    subs = await db.get_all_subscriptions()
    if not subs:
        return
    for sub in subs:
        matches = await db.search_gifts(
            titles=sub.get("titles"),
            model=sub.get("model"),
            max_rarity=sub.get("max_rarity"),
            backdrop=sub.get("backdrop"),
            pattern=sub.get("pattern"),
            nice_num=bool(sub.get("nice_num")),
            max_price=sub.get("max_price"),
            limit=12
        )
        new_items = await db.filter_new_matches(sub["id"], matches)
        if not new_items:
            continue

        lines = [f"🚨 **Снайпер поймал новый лот!** (Подписка #{sub['id']})\n"]
        for item in new_items[:8]:
            lines.append(format_gift_line(item))
        try:
            await bot.send_message(
                chat_id=sub["user_id"],
                text="\n".join(lines),
                parse_mode="Markdown",
                disable_web_page_preview=True,
                reply_markup=get_main_keyboard()
            )
        except Exception as e:
            logger.error(f"Ошибка отправки уведомления {sub['user_id']}: {e}")


async def get_priority_gift_ids() -> list[int]:
    subs = await db.get_all_subscriptions()
    if not subs:
        return []
    priority_ids = set()
    for sub in subs:
        titles = sub.get("titles")
        if not titles:
            return list(KNOWN_COLLECTIONS.keys())
        for t in titles:
            for gid, name in KNOWN_COLLECTIONS.items():
                if t.lower() in name.lower():
                    priority_ids.add(gid)
    return list(priority_ids)


async def run_parser(bot: Bot):
    client = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)
    await client.start()
    logger.info("MTProto парсер Pro запущен.")
    last_catalog_refresh = 0.0
    bg_index = 0

    try:
        while True:
            now = time.time()
            if now - last_catalog_refresh > 43200:
                await refresh_available_collections(client)
                last_catalog_refresh = now

            all_ids = list(KNOWN_COLLECTIONS.keys())
            priority_ids = await get_priority_gift_ids()

            if priority_ids:
                for gid in priority_ids:
                    items = await fetch_collection(client, gid)
                    await db.sync_collection_listings(gid, items)
                    await check_and_notify_subscriptions(bot)
                    await asyncio.sleep(1.2)
                for _ in range(2):
                    if all_ids:
                        bg_gid = all_ids[bg_index % len(all_ids)]
                        bg_index += 1
                        if bg_gid not in priority_ids:
                            items = await fetch_collection(client, bg_gid)
                            await db.sync_collection_listings(bg_gid, items)
                            await asyncio.sleep(1.5)
                await asyncio.sleep(TURBO_CYCLE_DELAY)
            else:
                for gid in all_ids:
                    items = await fetch_collection(client, gid)
                    await db.sync_collection_listings(gid, items)
                    await asyncio.sleep(1.5)
                await asyncio.sleep(BACKGROUND_CYCLE_DELAY)
    finally:
        await client.disconnect()


class SearchStates(StatesGroup):
    selecting_collections = State()
    waiting_manual_title = State()
    waiting_model_and_rarity = State()
    selecting_backdrop = State()
    waiting_pattern = State()
    selecting_nice_num = State()
    waiting_max_price = State()


def get_main_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔍 Найти подарок / Настроить снайпер", callback_data="start_search")],
        [InlineKeyboardButton(text="📋 Мои подписки (24/7)", callback_data="list_subs")],
        [InlineKeyboardButton(text="💾 Бэкап подписок и базы (/export)", callback_data="export_subs")],
    ])


def get_collections_keyboard(selected: list[str], page: int = 0) -> InlineKeyboardMarkup:
    names = sorted(set(KNOWN_COLLECTIONS.values()))
    total_pages = max(1, (len(names) + COLLECTIONS_PER_PAGE - 1) // COLLECTIONS_PER_PAGE)
    page = max(0, min(page, total_pages - 1))

    # Кнопка "Далее" закреплена в самом верху, чтобы не пришлось листать вниз
    done_label = f"➡️ Далее ({len(selected)} выбр.)" if selected else "➡️ Далее (Все)"
    rows = [[InlineKeyboardButton(text=done_label, callback_data="done_cols")]]

    start_idx = page * COLLECTIONS_PER_PAGE
    page_items = names[start_idx : start_idx + COLLECTIONS_PER_PAGE]

    row = []
    for name in page_items:
        mark = "✅ " if name in selected else ""
        row.append(InlineKeyboardButton(text=f"{mark}{name}", callback_data=f"tog_col:{name}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)

    if total_pages > 1:
        nav_row = []
        if page > 0:
            nav_row.append(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"col_page:{page - 1}"))
        nav_row.append(InlineKeyboardButton(text=f"📄 {page + 1}/{total_pages}", callback_data="noop"))
        if page < total_pages - 1:
            nav_row.append(InlineKeyboardButton(text="Вперед ➡️", callback_data=f"col_page:{page + 1}"))
        rows.append(nav_row)

    rows.append([
        InlineKeyboardButton(text="✍️ Ввести текстом", callback_data="manual_col"),
        InlineKeyboardButton(text="🌐 Все коллекции", callback_data="all_cols"),
    ])
    rows.append([InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def get_model_rarity_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🔥 Редкость ≤ 0.5%", callback_data="rarity:0.5"),
            InlineKeyboardButton(text="💎 Редкость ≤ 1.0%", callback_data="rarity:1.0"),
        ],
        [
            InlineKeyboardButton(text="✨ Редкость ≤ 2.0%", callback_data="rarity:2.0"),
            InlineKeyboardButton(text="⏭ Любая модель", callback_data="skip:model"),
        ],
        [InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")],
    ])


def get_backdrop_keyboard() -> InlineKeyboardMarkup:
    rows = []
    row = []
    for bg in POPULAR_BACKDROPS:
        row.append(InlineKeyboardButton(text=bg, callback_data=f"pick_bg:{bg}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton(text="⏭ Пропустить (Любой фон)", callback_data="skip:backdrop")])
    rows.append([InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def get_nice_num_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔢 Только красивые (#1-99, #777, #1000)", callback_data="nice:1")],
        [InlineKeyboardButton(text="⏭ Любой номер", callback_data="nice:0")],
        [InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")],
    ])


def get_skip_keyboard(step: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⏭ Пропустить", callback_data=f"skip:{step}")],
        [InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")],
    ])


def get_results_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔔 Включить снайпер 24/7 по этому запросу", callback_data="subscribe_last")],
        [InlineKeyboardButton(text="🔍 Новый поиск", callback_data="start_search")],
        [InlineKeyboardButton(text="📋 Мои подписки (24/7)", callback_data="list_subs")],
    ])


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await db.register_user(message.from_user.id, message.from_user.username, mark_current_version=True)
    await message.answer(
        f"Привет! Это **Gift Sniper Pro** (версия `{BOT_VERSION}`).\n\n"
        "• Мультивыбор коллекций кнопками\n"
        "• Фильтр по % редкости модели, фону, узору и красивым номерам\n"
        "• Авторасчет выгоды от флора модели\n"
        "• Turbo-мониторинг подписок 24/7 и бэкап через `/export`",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard()
    )


@router.message(Command("update"))
async def cmd_broadcast_update(message: Message, bot: Bot):
    if message.from_user.id != ADMIN_ID:
        return
    parts = message.text.split(maxsplit=1)
    text_to_send = parts[1].strip() if len(parts) > 1 else RELEASE_NOTES

    user_ids = await db.get_all_user_ids()
    if not user_ids:
        await message.answer("В базе пока нет ни одного пользователя.")
        return

    status_msg = await message.answer(f"⏳ Начинаю рассылку для **{len(user_ids)}** пользователей...", parse_mode="Markdown")
    sent = 0
    for uid in user_ids:
        try:
            await bot.send_message(
                chat_id=uid,
                text=text_to_send,
                parse_mode="Markdown",
                reply_markup=get_main_keyboard()
            )
            await db.set_user_notified_version(uid, BOT_VERSION)
            sent += 1
            await asyncio.sleep(0.05)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
        except Exception:
            pass

    await status_msg.edit_text(f"✅ Рассылка завершена! Уведомлено пользователей: **{sent} из {len(user_ids)}**.", parse_mode="Markdown")


@router.callback_query(F.data == "noop")
async def noop_callback(callback: CallbackQuery):
    await callback.answer()


@router.callback_query(F.data == "cancel_search")
async def cancel_search(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text("Поиск отменен.", reply_markup=get_main_keyboard())
    await callback.answer()


# --- ШАГ 1: Коллекции (мультивыбор кнопками со страницами или текстом) ---
@router.callback_query(F.data == "start_search")
async def start_search(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await db.register_user(callback.from_user.id, callback.from_user.username)
    await state.set_state(SearchStates.selecting_collections)
    await state.update_data(titles=[], col_page=0)
    await callback.message.edit_text(
        "**Шаг 1/6. Выберите одну или несколько коллекций:**\n(Нажимайте на кнопки ниже или нажмите «Далее» вверху, чтобы искать по всем)",
        parse_mode="Markdown",
        reply_markup=get_collections_keyboard([], page=0)
    )
    await callback.answer()


@router.callback_query(SearchStates.selecting_collections, F.data.startswith("col_page:"))
async def change_collection_page(callback: CallbackQuery, state: FSMContext):
    page = int(callback.data.split(":", 1)[1])
    data = await state.get_data()
    selected: list[str] = data.get("titles", [])
    await state.update_data(col_page=page)
    await callback.message.edit_reply_markup(reply_markup=get_collections_keyboard(selected, page=page))
    await callback.answer()


@router.callback_query(SearchStates.selecting_collections, F.data.startswith("tog_col:"))
async def toggle_collection(callback: CallbackQuery, state: FSMContext):
    col_name = callback.data.split(":", 1)[1]
    data = await state.get_data()
    selected: list[str] = data.get("titles", [])
    page: int = data.get("col_page", 0)
    if col_name in selected:
        selected.remove(col_name)
    else:
        selected.append(col_name)
    await state.update_data(titles=selected)
    await callback.message.edit_reply_markup(reply_markup=get_collections_keyboard(selected, page=page))
    await callback.answer()


@router.callback_query(SearchStates.selecting_collections, F.data == "all_cols")
async def select_all_collections(callback: CallbackQuery, state: FSMContext):
    await state.update_data(titles=None)
    await ask_model_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.callback_query(SearchStates.selecting_collections, F.data == "done_cols")
async def done_collections(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    selected = data.get("titles") or None
    await state.update_data(titles=selected)
    await ask_model_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.callback_query(SearchStates.selecting_collections, F.data == "manual_col")
async def manual_collection_prompt(callback: CallbackQuery, state: FSMContext):
    await state.set_state(SearchStates.waiting_manual_title)
    await callback.message.edit_text(
        "Введите название коллекции текстом (можно несколько через запятую, например: `Snoop Dogg, Lol Pop`):",
        parse_mode="Markdown",
        reply_markup=get_skip_keyboard("title")
    )
    await callback.answer()


@router.message(SearchStates.waiting_manual_title)
async def process_manual_title(message: Message, state: FSMContext):
    parts = [p.strip() for p in message.text.split(",") if p.strip()]
    await state.update_data(titles=parts or None)
    await ask_model_step(message, state)


@router.callback_query(SearchStates.waiting_manual_title, F.data == "skip:title")
async def skip_manual_title(callback: CallbackQuery, state: FSMContext):
    await state.update_data(titles=None)
    await ask_model_step(callback.message, state, is_edit=True)
    await callback.answer()


# --- ШАГ 2: Модель или порог редкости ---
async def ask_model_step(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_model_and_rarity)
    text = (
        "**Шаг 2/6. Модель или % редкости:**\n"
        "• Выберите порог редкости кнопкой ниже (ловит **все** редкие модели)\n"
        "• Или напишите название модели текстом (например: `Goldizzle`)\n"
        "• Или напишите свой процент (например: `0.8%`)"
    )
    kb = get_model_rarity_keyboard()
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.callback_query(SearchStates.waiting_model_and_rarity, F.data.startswith("rarity:"))
async def pick_rarity(callback: CallbackQuery, state: FSMContext):
    val = float(callback.data.split(":")[1])
    await state.update_data(model=None, max_rarity=val)
    await ask_backdrop_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.callback_query(SearchStates.waiting_model_and_rarity, F.data == "skip:model")
async def skip_model(callback: CallbackQuery, state: FSMContext):
    await state.update_data(model=None, max_rarity=None)
    await ask_backdrop_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.message(SearchStates.waiting_model_and_rarity)
async def process_model_or_rarity_text(message: Message, state: FSMContext):
    txt = message.text.strip()
    m = re.match(r"^(\d+(?:[.,]\d+)?)\s*%$", txt)
    if m:
        rarity_val = float(m.group(1).replace(",", "."))
        await state.update_data(model=None, max_rarity=rarity_val)
    else:
        await state.update_data(model=txt, max_rarity=None)
    await ask_backdrop_step(message, state)


# --- ШАГ 3: Фон (Backdrop) ---
async def ask_backdrop_step(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.selecting_backdrop)
    text = "**Шаг 3/6. Выберите фон (Backdrop):**\nНажмите популярный фон кнопкой или введите свой текстом:"
    kb = get_backdrop_keyboard()
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.callback_query(SearchStates.selecting_backdrop, F.data.startswith("pick_bg:"))
async def pick_backdrop(callback: CallbackQuery, state: FSMContext):
    bg = callback.data.split(":", 1)[1]
    await state.update_data(backdrop=bg)
    await ask_pattern_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.callback_query(SearchStates.selecting_backdrop, F.data == "skip:backdrop")
async def skip_backdrop(callback: CallbackQuery, state: FSMContext):
    await state.update_data(backdrop=None)
    await ask_pattern_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.message(SearchStates.selecting_backdrop)
async def process_backdrop_text(message: Message, state: FSMContext):
    await state.update_data(backdrop=message.text.strip())
    await ask_pattern_step(message, state)


# --- ШАГ 4: Узор (Pattern) ---
async def ask_pattern_step(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_pattern)
    text = "**Шаг 4/6. Введите узор/символ (Pattern)** или нажмите «Пропустить»:"
    kb = get_skip_keyboard("pattern")
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.callback_query(SearchStates.waiting_pattern, F.data == "skip:pattern")
async def skip_pattern(callback: CallbackQuery, state: FSMContext):
    await state.update_data(pattern=None)
    await ask_nice_num_step(callback.message, state, is_edit=True)
    await callback.answer()


@router.message(SearchStates.waiting_pattern)
async def process_pattern(message: Message, state: FSMContext):
    await state.update_data(pattern=message.text.strip())
    await ask_nice_num_step(message, state)


# --- ШАГ 5: Красивые номера ---
async def ask_nice_num_step(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.selecting_nice_num)
    text = "**Шаг 5/6. Фильтр по номеру подарка:**"
    kb = get_nice_num_keyboard()
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.callback_query(SearchStates.selecting_nice_num, F.data.startswith("nice:"))
async def pick_nice_num(callback: CallbackQuery, state: FSMContext):
    val = callback.data.split(":")[1] == "1"
    await state.update_data(nice_num=val)
    await ask_price_step(callback.message, state, is_edit=True)
    await callback.answer()


# --- ШАГ 6: Максимальная цена ---
async def ask_price_step(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_max_price)
    text = "**Шаг 6/6. Введите максимальную цену в TON** (например: `10.5`) или нажмите «Пропустить»:"
    kb = get_skip_keyboard("price")
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.message(SearchStates.waiting_max_price)
async def process_price(message: Message, state: FSMContext):
    try:
        max_price = float(message.text.replace(",", ".").strip())
        if max_price <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введите положительное число (например: `9.5`):", parse_mode="Markdown")
        return
    await state.update_data(max_price=max_price)
    await execute_search_and_reply(message, state)


@router.callback_query(SearchStates.waiting_max_price, F.data == "skip:price")
async def skip_price(callback: CallbackQuery, state: FSMContext):
    await state.update_data(max_price=None)
    await execute_search_and_reply(callback.message, state, is_edit=True)
    await callback.answer()


async def execute_search_and_reply(message: Message, state: FSMContext, is_edit: bool = False):
    data = await state.get_data()
    await state.set_state(None)
    await state.update_data(last_search=data)

    results = await db.search_gifts(
        titles=data.get("titles"),
        model=data.get("model"),
        max_rarity=data.get("max_rarity"),
        backdrop=data.get("backdrop"),
        pattern=data.get("pattern"),
        nice_num=bool(data.get("nice_num")),
        max_price=data.get("max_price"),
        limit=10
    )

    header = f"**Параметры поиска:**\n{format_filter_summary(data)}\n\n"
    if not results:
        text = header + "😔 Сейчас подходящих лотов нет, но вы можете включить Turbo-снайпер 24/7 кнопкой ниже:"
    else:
        lines = [header + f"**Найдено сейчас: {len(results)}**\n"]
        for item in results:
            lines.append(format_gift_line(item))
        text = "\n".join(lines)

    if is_edit:
        await message.edit_text(text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_results_keyboard())
    else:
        await message.answer(text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_results_keyboard())


# --- ПОДПИСКИ И БЭКАП ---
@router.callback_query(F.data == "subscribe_last")
async def subscribe_last_search(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    last_search = data.get("last_search")
    if not last_search:
        await callback.answer("Сначала выполните поиск.", show_alert=True)
        return

    sub_id = await db.add_subscription(callback.from_user.id, last_search)
    await callback.message.answer(
        f"✅ **Turbo-снайпер 24/7 включен! (Подписка #{sub_id})**\n\n"
        f"{format_filter_summary(last_search)}\n\n"
        f"Коллекции из этой подписки переведены в приоритетный опрос. Как только появится новый лот — я сразу пришлю его сюда.",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard()
    )
    await callback.answer("Подписка оформлена!")


@router.callback_query(F.data == "list_subs")
async def list_subscriptions(callback: CallbackQuery):
    subs = await db.get_user_subscriptions(callback.from_user.id)
    if not subs:
        await callback.message.edit_text(
            "Активных автопоисков пока нет.\n\nНажмите **«Найти подарок»**, задайте фильтры и включите отслеживание.",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard()
        )
        await callback.answer()
        return

    lines = ["📋 **Активные подписки Turbo-снайпера (24/7):**\n"]
    buttons = []
    for s in subs:
        titles_str = ", ".join(s["titles"]) if s.get("titles") else "Все"
        model_str = s.get("model") or (f"≤{s['max_rarity']}%" if s.get("max_rarity") else "Любая")
        price_str = f"до {s['max_price']} TON" if s.get("max_price") else "любая цена"
        nice_str = " | 🔢" if s.get("nice_num") else ""
        lines.append(f"🔹 **#{s['id']}** — `{titles_str}` | `{model_str}` | `{s.get('backdrop') or 'Любой'}`{nice_str} ({price_str})")
        buttons.append([InlineKeyboardButton(text=f"❌ Удалить #{s['id']}", callback_data=f"del_sub:{s['id']}")])

    buttons.append([InlineKeyboardButton(text="💾 Скачать бэкап подписок и базы", callback_data="export_subs")])
    buttons.append([InlineKeyboardButton(text="🔍 Новый поиск", callback_data="start_search")])
    await callback.message.edit_text(
        "\n".join(lines),
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons)
    )
    await callback.answer()


@router.callback_query(F.data.startswith("del_sub:"))
async def delete_subscription_handler(callback: CallbackQuery):
    sub_id = int(callback.data.split(":")[1])
    await db.delete_subscription(sub_id, callback.from_user.id)
    await callback.answer(f"Подписка #{sub_id} удалена")
    await list_subscriptions(callback)


async def send_backup_file(bot: Bot, chat_id: int, user_id: int):
    subs = await db.get_user_subscriptions(user_id)
    export_subs = [
        {
            "titles": s.get("titles"),
            "model": s.get("model"),
            "max_rarity": s.get("max_rarity"),
            "backdrop": s.get("backdrop"),
            "pattern": s.get("pattern"),
            "nice_num": bool(s.get("nice_num")),
            "max_price": s.get("max_price"),
        }
        for s in subs
    ]
    backup_obj = {"subscriptions": export_subs}
    if user_id == ADMIN_ID:
        backup_obj["users"] = await db.get_all_user_ids()

    payload = json.dumps(backup_obj, ensure_ascii=False, indent=2).encode("utf-8")
    doc = BufferedInputFile(payload, filename="sniper_backup.json")
    await bot.send_document(
        chat_id=chat_id,
        document=doc,
        caption=f"💾 Сохранено подписок: **{len(export_subs)}**.\nЧтобы восстановить данные после перезапуска сервера — просто отправьте этот файл боту.",
        parse_mode="Markdown"
    )


@router.message(Command("export"))
async def cmd_export(message: Message, bot: Bot):
    await send_backup_file(bot, message.chat.id, message.from_user.id)


@router.callback_query(F.data == "export_subs")
async def cb_export(callback: CallbackQuery, bot: Bot):
    await send_backup_file(bot, callback.message.chat.id, callback.from_user.id)
    await callback.answer()


@router.message(F.document)
async def import_backup_file(message: Message, bot: Bot):
    if not message.document.file_name or not message.document.file_name.endswith(".json"):
        return
    buf = BytesIO()
    await bot.download(message.document, destination=buf)
    try:
        raw = json.loads(buf.getvalue().decode("utf-8"))
        subs_list = raw.get("subscriptions", []) if isinstance(raw, dict) else (raw if isinstance(raw, list) else [])
        restored = 0
        for f in subs_list:
            if isinstance(f, dict):
                await db.add_subscription(message.from_user.id, f)
                restored += 1

        restored_users = 0
        if message.from_user.id == ADMIN_ID and isinstance(raw, dict) and isinstance(raw.get("users"), list):
            for uid in raw["users"]:
                if isinstance(uid, int):
                    await db.register_user(uid)
                    restored_users += 1

        extra = f"\n👥 Восстановлено пользователей в базе: **{restored_users}**" if restored_users else ""
        await message.answer(
            f"✅ Успешно восстановлено подписок: **{restored}**!{extra}",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard()
        )
    except Exception:
        await message.answer("❌ Не удалось прочитать файл бэкапа. Убедитесь, что это файл из `/export`.")


async def main():
    await db.init_db()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    await bot.delete_webhook(drop_pending_updates=True)
    logger.info(f"Aiogram бот Pro v{BOT_VERSION} запущен.")

    await broadcast_release_notes(bot)

    await asyncio.gather(run_parser(bot), dp.start_polling(bot))


if __name__ == "__main__":
    asyncio.run(main())
