import asyncio
import logging
import os
from typing import Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from telethon import TelegramClient, functions, types
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s - [%(levelname)s] - %(message)s")
logger = logging.getLogger("GiftBot")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
STRING_SESSION = os.getenv("STRING_SESSION", "")
DB_PATH = "gifts.db"

TARGET_GIFT_IDS = [
    5999277561060787166,  # Chill Flame
    5898012527257715797,  # Vice Cream
    6014591077976114307,  # Snoop Dogg
    5999298447486747746,  # Liberty Figure
    5775966332847654507,  # Myth Mask
    6005564615793050414,  # Instant Ramen
    5170594532177215681,  # Lol Pop
    5913351908466098791,  # Mirage Lamp
    5900177027566142759,  # Ice Cream
    5886756255493523118,  # Mood Pack
    5832644211639321671,  # Pool Float
    6006064678835323371,  # Happy Brownie
    5782984811920491178,  # B-Day Candle
    600376764426076664,   # Xmas Stocking
    6012607142387778152,  # Swag Bag
    6003373314888696650,  # Candy Cane
]
PARSE_INTERVAL_SECONDS = 45
router = Router()


class GiftDatabase:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def init_db(self):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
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
                    title TEXT,
                    model TEXT,
                    backdrop TEXT,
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
            await db.execute("CREATE INDEX IF NOT EXISTS idx_backdrop ON gifts(backdrop);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_price ON gifts(price_ton);")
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

    async def search_gifts(
        self,
        title: Optional[str] = None,
        model: Optional[str] = None,
        backdrop: Optional[str] = None,
        max_price: Optional[float] = None,
        limit: int = 10
    ) -> list[dict]:
        query = "SELECT slug, title, num, model, model_rarity, backdrop, pattern, price_ton FROM gifts WHERE 1=1"
        params = []
        if title:
            query += " AND LOWER(title) LIKE LOWER(?)"
            params.append(f"%{title.strip()}%")
        if model:
            query += " AND LOWER(model) LIKE LOWER(?)"
            params.append(f"%{model.strip()}%")
        if backdrop:
            query += " AND LOWER(backdrop) LIKE LOWER(?)"
            params.append(f"%{backdrop.strip()}%")
        if max_price is not None:
            query += " AND price_ton <= ?"
            params.append(max_price)
        query += " ORDER BY price_ton ASC LIMIT ?"
        params.append(limit)
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute(query, params) as cursor:
                return [dict(row) for row in await cursor.fetchall()]

    async def add_subscription(
        self,
        user_id: int,
        title: Optional[str],
        model: Optional[str],
        backdrop: Optional[str],
        max_price: Optional[float]
    ) -> int:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "INSERT INTO subscriptions (user_id, title, model, backdrop, max_price) VALUES (?, ?, ?, ?, ?)",
                (user_id, title, model, backdrop, max_price)
            )
            sub_id = cursor.lastrowid
            # Запоминаем текущие лоты, чтобы не спамить тем, что уже показали в поиске
            existing = await self.search_gifts(title, model, backdrop, max_price, limit=200)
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
                "SELECT id, title, model, backdrop, max_price FROM subscriptions WHERE user_id = ? ORDER BY id DESC",
                (user_id,)
            ) as cursor:
                return [dict(row) for row in await cursor.fetchall()]

    async def delete_subscription(self, sub_id: int, user_id: int):
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("DELETE FROM subscriptions WHERE id = ? AND user_id = ?", (sub_id, user_id))
            await db.execute("DELETE FROM notified_gifts WHERE sub_id = ?", (sub_id,))
            await db.commit()

    async def get_all_subscriptions(self) -> list[dict]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT id, user_id, title, model, backdrop, max_price FROM subscriptions") as cursor:
                return [dict(row) for row in await cursor.fetchall()]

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
                # Уведомляем, если лот новый ИЛИ его цена упала ниже той, о которой уже сообщали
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
            await asyncio.sleep(1.5)
        else:
            break
    return collected


async def check_and_notify_subscriptions(bot: Bot):
    subs = await db.get_all_subscriptions()
    if not subs:
        return
    for sub in subs:
        matches = await db.search_gifts(
            sub["title"], sub["model"], sub["backdrop"], sub["max_price"], limit=15
        )
        new_items = await db.filter_new_matches(sub["id"], matches)
        if not new_items:
            continue

        price_label = f"до {sub['max_price']} TON" if sub["max_price"] else "любая цена"
        filter_desc = f"{sub['title'] or 'Любая'} | {sub['model'] or 'Любая'} | {sub['backdrop'] or 'Любой'} ({price_label})"
        lines = [f"🚨 **Снайпер нашел новый лот!**\n🔎 Подписка #{sub['id']}: `{filter_desc}`\n"]
        for item in new_items[:10]:
            rarity = f" ({item['model_rarity']}%)" if item["model_rarity"] else ""
            lines.append(
                f"🎁 [{item['title']} #{item['num']}](https://t.me/nft/{item['slug']}) — **{item['price_ton']} TON**\n"
                f"   └ Модель: `{item['model']}`{rarity} | Фон: `{item['backdrop']}`"
            )
        try:
            await bot.send_message(
                chat_id=sub["user_id"],
                text="\n".join(lines),
                parse_mode="Markdown",
                disable_web_page_preview=True,
                reply_markup=get_main_keyboard()
            )
        except Exception as e:
            logger.error(f"Не удалось отправить уведомление пользователю {sub['user_id']}: {e}")


async def run_parser(bot: Bot):
    client = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH)
    await client.start()
    logger.info("MTProto парсер запущен.")
    try:
        while True:
            for gift_id in TARGET_GIFT_IDS:
                items = await fetch_collection(client, gift_id)
                await db.sync_collection_listings(gift_id, items)
                await check_and_notify_subscriptions(bot)
                await asyncio.sleep(2.0)
            await asyncio.sleep(PARSE_INTERVAL_SECONDS)
    finally:
        await client.disconnect()


class SearchStates(StatesGroup):
    waiting_for_title = State()
    waiting_for_model = State()
    waiting_for_backdrop = State()
    waiting_for_max_price = State()


def get_skip_keyboard(step_name: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⏭ Пропустить", callback_data=f"skip:{step_name}")],
        [InlineKeyboardButton(text="❌ Отменить", callback_data="cancel_search")],
    ])


def get_main_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔍 Найти подарок", callback_data="start_search")],
        [InlineKeyboardButton(text="📋 Мои подписки (24/7)", callback_data="list_subs")],
    ])


def get_results_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔔 Следить за этим запросом 24/7", callback_data="subscribe_last")],
        [InlineKeyboardButton(text="🔍 Новый поиск", callback_data="start_search")],
        [InlineKeyboardButton(text="📋 Мои подписки (24/7)", callback_data="list_subs")],
    ])


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await message.answer(
        "Привет! Я мониторю маркет Telegram-подарков 24/7.\n\n"
        "Нажми **«Найти подарок»**, задай фильтры и включи уведомления — я сразу напишу, как только появится нужный лот:",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard()
    )


@router.callback_query(F.data == "cancel_search")
async def cancel_search(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.message.edit_text("Поиск отменен.", reply_markup=get_main_keyboard())
    await callback.answer()


@router.callback_query(F.data == "start_search")
async def start_search(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(SearchStates.waiting_for_title)
    await callback.message.edit_text(
        "Шаг 1/4. Введите **коллекцию** (например: `Snoop Dogg` или `Chill Flame`):",
        parse_mode="Markdown",
        reply_markup=get_skip_keyboard("title")
    )
    await callback.answer()


@router.message(SearchStates.waiting_for_title)
async def process_title(message: Message, state: FSMContext):
    await state.update_data(title=message.text.strip())
    await ask_model(message, state)


@router.callback_query(SearchStates.waiting_for_title, F.data == "skip:title")
async def skip_title(callback: CallbackQuery, state: FSMContext):
    await state.update_data(title=None)
    await ask_model(callback.message, state, True)
    await callback.answer()


async def ask_model(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_model)
    text, kb = "Шаг 2/4. Введите **модель** подарка:", get_skip_keyboard("model")
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.message(SearchStates.waiting_for_model)
async def process_model(message: Message, state: FSMContext):
    await state.update_data(model=message.text.strip())
    await ask_backdrop(message, state)


@router.callback_query(SearchStates.waiting_for_model, F.data == "skip:model")
async def skip_model(callback: CallbackQuery, state: FSMContext):
    await state.update_data(model=None)
    await ask_backdrop(callback.message, state, True)
    await callback.answer()


async def ask_backdrop(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_backdrop)
    text, kb = "Шаг 3/4. Введите **фон (backdrop)**:", get_skip_keyboard("backdrop")
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.message(SearchStates.waiting_for_backdrop)
async def process_backdrop(message: Message, state: FSMContext):
    await state.update_data(backdrop=message.text.strip())
    await ask_price(message, state)


@router.callback_query(SearchStates.waiting_for_backdrop, F.data == "skip:backdrop")
async def skip_backdrop(callback: CallbackQuery, state: FSMContext):
    await state.update_data(backdrop=None)
    await ask_price(callback.message, state, True)
    await callback.answer()


async def ask_price(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_max_price)
    text, kb = "Шаг 4/4. Введите **максимальную цену в TON** (число):", get_skip_keyboard("price")
    await (message.edit_text(text, parse_mode="Markdown", reply_markup=kb) if is_edit else message.answer(text, parse_mode="Markdown", reply_markup=kb))


@router.message(SearchStates.waiting_for_max_price)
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


@router.callback_query(SearchStates.waiting_for_max_price, F.data == "skip:price")
async def skip_price(callback: CallbackQuery, state: FSMContext):
    await state.update_data(max_price=None)
    await execute_search_and_reply(callback.message, state, True)
    await callback.answer()


async def execute_search_and_reply(message: Message, state: FSMContext, is_edit: bool = False):
    data = await state.get_data()
    # Сбрасываем шаг ввода, но сохраняем параметры последнего поиска для кнопки подписки
    await state.set_state(None)
    await state.update_data(last_search=data)

    results = await db.search_gifts(data.get("title"), data.get("model"), data.get("backdrop"), data.get("max_price"))
    price_label = f"{data.get('max_price')} TON" if data.get("max_price") else "Не ограничена"
    header = (
        f"**Параметры поиска:**\n"
        f"• Коллекция: {data.get('title') or 'Любая'}\n"
        f"• Модель: {data.get('model') or 'Любая'}\n"
        f"• Фон: {data.get('backdrop') or 'Любой'}\n"
        f"• Макс. цена: {price_label}\n\n"
    )
    if not results:
        text = header + "😔 Сейчас таких лотов нет, но ты можешь включить автопоиск 24/7 кнопкой ниже:"
    else:
        lines = [header + f"**Найдено сейчас: {len(results)}**\n"]
        for item in results:
            rarity = f" ({item['model_rarity']}%)" if item["model_rarity"] else ""
            lines.append(
                f"🎁 [{item['title']} #{item['num']}](https://t.me/nft/{item['slug']}) — **{item['price_ton']} TON**\n"
                f"   └ Модель: `{item['model']}`{rarity} | Фон: `{item['backdrop']}`"
            )
        text = "\n".join(lines)

    if is_edit:
        await message.edit_text(text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_results_keyboard())
    else:
        await message.answer(text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_results_keyboard())


@router.callback_query(F.data == "subscribe_last")
async def subscribe_last_search(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    last_search = data.get("last_search")
    if not last_search:
        await callback.answer("Сначала выполните поиск.", show_alert=True)
        return

    sub_id = await db.add_subscription(
        user_id=callback.from_user.id,
        title=last_search.get("title"),
        model=last_search.get("model"),
        backdrop=last_search.get("backdrop"),
        max_price=last_search.get("max_price"),
    )
    price_label = f"до {last_search.get('max_price')} TON" if last_search.get("max_price") else "без лимита"
    await callback.message.answer(
        f"✅ **Автопоиск 24/7 включен! (Подписка #{sub_id})**\n\n"
        f"• Коллекция: {last_search.get('title') or 'Любая'}\n"
        f"• Модель: {last_search.get('model') or 'Любая'}\n"
        f"• Фон: {last_search.get('backdrop') or 'Любой'}\n"
        f"• Цена: {price_label}\n\n"
        f"Как только появится новый лот (или снизится цена), я сразу пришлю его сюда.",
        parse_mode="Markdown",
        reply_markup=get_main_keyboard()
    )
    await callback.answer("Подписка оформлена!")


@router.callback_query(F.data == "list_subs")
async def list_subscriptions(callback: CallbackQuery):
    subs = await db.get_user_subscriptions(callback.from_user.id)
    if not subs:
        await callback.message.edit_text(
            "У тебя пока нет активных автопоисков 24/7.\n\nНажми **«Найти подарок»**, задай фильтры и включи отслеживание.",
            parse_mode="Markdown",
            reply_markup=get_main_keyboard()
        )
        await callback.answer()
        return

    lines = ["📋 **Твои активные автопоиски (24/7):**\n"]
    buttons = []
    for s in subs:
        price_str = f"до {s['max_price']} TON" if s["max_price"] else "любая цена"
        desc = f"{s['title'] or 'Все'} | {s['model'] or 'Любая'} | {s['backdrop'] or 'Любой'} ({price_str})"
        lines.append(f"🔹 **#{s['id']}** — {desc}")
        buttons.append([InlineKeyboardButton(text=f"❌ Удалить #{s['id']}", callback_data=f"del_sub:{s['id']}")])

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


async def main():
    await db.init_db()
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)
    await bot.delete_webhook(drop_pending_updates=True)
    logger.info("Aiogram бот запущен.")
    await asyncio.gather(run_parser(bot), dp.start_polling(bot))


if __name__ == "__main__":
    asyncio.run(main())
