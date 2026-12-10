import asyncio
import logging
from typing import Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from telethon import TelegramClient, functions, types
from telethon.errors import FloodWaitError

# --- НАСТРОЙКИ ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(name)s - %(message)s",
)
logger = logging.getLogger("GiftBot")

BOT_TOKEN = "9238011472:AAFDVgkgkrA7D79vS8U9ej7_dPT-ut8dax0"
API_ID = 39594065
API_HASH = "1ca78c9972e82f5ebf508b24de54cff9"
SESSION_NAME = "gift_parser_session"
DB_PATH = "gifts.db"

# ID коллекций для парсинга (узнать можно через GetStarGiftsRequest)
# Пример: Plush Pepe, Durov's Cap и др. Замените на актуальные ID
TARGET_GIFT_IDS = [
    5170145012310081615,
]
PARSE_INTERVAL_SECONDS = 30  # Пауза между полными кругами парсинга

router = Router()


# --- 1. БАЗА ДАННЫХ (ОБЩАЯ ДЛЯ ПАРСЕРА И БОТА) ---
class GiftDatabase:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def init_db(self):
        """Инициализирует таблицу, индексы и режим WAL для конкурентного доступа."""
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute(
                """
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
                """
            )
            await db.execute("CREATE INDEX IF NOT EXISTS idx_title ON gifts(title);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_model ON gifts(model);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_backdrop ON gifts(backdrop);")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_price ON gifts(price_ton);")
            await db.commit()

    async def sync_collection_listings(self, base_gift_id: int, items: list[dict]):
        """Обновляет цены текущих лотов и удаляет те, что уже купили."""
        async with aiosqlite.connect(self.db_path) as db:
            if items:
                await db.executemany(
                    """
                    INSERT INTO gifts (slug, base_gift_id, title, num, model, model_rarity, backdrop, pattern, price_ton, updated_at)
                    VALUES (:slug, :base_gift_id, :title, :num, :model, :model_rarity, :backdrop, :pattern, :price_ton, CURRENT_TIMESTAMP)
                    ON CONFLICT(slug) DO UPDATE SET
                        price_ton = excluded.price_ton,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    items,
                )
                # Удаляем лоты этой коллекции, которых больше нет в продаже
                active_slugs = [item["slug"] for item in items]
                placeholders = ",".join("?" for _ in active_slugs)
                await db.execute(
                    f"DELETE FROM gifts WHERE base_gift_id = ? AND slug NOT IN ({placeholders})",
                    [base_gift_id, *active_slugs],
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
        limit: int = 10,
    ) -> list[dict]:
        """Поиск подарков по фильтрам."""
        query = """
            SELECT slug, title, num, model, model_rarity, backdrop, pattern, price_ton
            FROM gifts WHERE 1=1
        """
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
                rows = await cursor.fetchall()
                return [dict(row) for row in rows]


db = GiftDatabase(DB_PATH)


# --- 2. ФОНОВЫЙ ПАРСЕР TELETHON ---
def parse_gift_attributes(attributes: list) -> dict:
    parsed = {"model": None, "model_rarity": None, "backdrop": None, "pattern": None}
    for attr in attributes:
        if isinstance(attr, types.StarGiftAttributeModel):
            parsed["model"] = attr.name
            parsed["model_rarity"] = attr.rarity_permille / 10
        elif isinstance(attr, types.StarGiftAttributeBackdrop):
            parsed["backdrop"] = attr.name
        elif isinstance(attr, types.StarGiftAttributePattern):
            parsed["pattern"] = attr.name
    return parsed


def extract_ton_price(resell_amount) -> Optional[float]:
    """Извлекает цену в TON (включая конвертацию, если указана в нанотонах)."""
    if not resell_amount:
        return None
    amounts = resell_amount if isinstance(resell_amount, list) else [resell_amount]
    for amt in amounts:
        if isinstance(amt, types.StarsTonAmount):
            return round(amt.amount / 1_000_000_000, 2)
    return None


async def fetch_collection(client: TelegramClient, base_gift_id: int) -> list[dict]:
    """Собирает все активные лоты для одной коллекции."""
    offset = ""
    collected = []

    while True:
        try:
            result = await client(
                functions.payments.GetResaleStarGiftsRequest(
                    gift_id=base_gift_id,
                    offset=offset,
                    limit=50,
                    sort_by_price=True,
                )
            )
        except FloodWaitError as e:
            logger.warning(f"FloodWait при парсинге {base_gift_id}: пауза {e.seconds} сек.")
            await asyncio.sleep(e.seconds + 1)
            continue
        except Exception as e:
            logger.error(f"Ошибка запроса коллекции {base_gift_id}: {e}")
            break

        if not result.gifts:
            break

        for gift in result.gifts:
            if not isinstance(gift, types.StarGiftUnique):
                continue
            price_ton = extract_ton_price(gift.resell_amount)
            if price_ton is None:
                continue  # Пропускаем лоты без цены в TON

            attrs = parse_gift_attributes(gift.attributes)
            collected.append(
                {
                    "slug": gift.slug,
                    "base_gift_id": base_gift_id,
                    "title": gift.title,
                    "num": gift.num,
                    "model": attrs["model"],
                    "model_rarity": attrs["model_rarity"],
                    "backdrop": attrs["backdrop"],
                    "pattern": attrs["pattern"],
                    "price_ton": price_ton,
                }
            )

        if getattr(result, "next_offset", None):
            offset = result.next_offset
            await asyncio.sleep(1.5)
        else:
            break

    return collected


async def run_parser():
    """Бесконечный фоновый цикл парсера."""
    client = TelegramClient(SESSION_NAME, API_ID, API_HASH)
    await client.start()
    logger.info("MTProto парсер успешно запущен.")

    try:
        while True:
            for gift_id in TARGET_GIFT_IDS:
                logger.info(f"Обновляю коллекцию ID: {gift_id}...")
                items = await fetch_collection(client, gift_id)
                await db.sync_collection_listings(gift_id, items)
                logger.info(f"Коллекция {gift_id}: сохранено {len(items)} лотов.")
                await asyncio.sleep(2.0)

            await asyncio.sleep(PARSE_INTERVAL_SECONDS)
    finally:
        await client.disconnect()


# --- 3. ИНТЕРФЕЙС БОТА AIOGRAM 3 ---
class SearchStates(StatesGroup):
    waiting_for_title = State()
    waiting_for_model = State()
    waiting_for_backdrop = State()
    waiting_for_max_price = State()


def get_skip_keyboard(step_name: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⏭ Пропустить", callback_data=f"skip:{step_name}")],
            [InlineKeyboardButton(text="❌ Отменить поиск", callback_data="cancel_search")],
        ]
    )


def get_main_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔍 Найти подарок", callback_data="start_search")]
        ]
    )


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await message.answer(
        "Привет! Я ищу коллекционные подарки Telegram по актуальной базе маркета.\n"
        "Нажмите кнопку ниже, чтобы задать параметры поиска:",
        reply_markup=get_main_keyboard(),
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
        "Шаг 1/4. Введите **название коллекции** (например: `Plush Pepe`):",
        parse_mode="Markdown",
        reply_markup=get_skip_keyboard("title"),
    )
    await callback.answer()


@router.message(SearchStates.waiting_for_title)
async def process_title(message: Message, state: FSMContext):
    await state.update_data(title=message.text)
    await ask_model(message, state)


@router.callback_query(SearchStates.waiting_for_title, F.data == "skip:title")
async def skip_title(callback: CallbackQuery, state: FSMContext):
    await state.update_data(title=None)
    await ask_model(callback.message, state, is_edit=True)
    await callback.answer()


async def ask_model(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_model)
    text = "Шаг 2/4. Введите **модель** подарка (например: `Onyx` или `Gold`):"
    kb = get_skip_keyboard("model")
    if is_edit:
        await message.edit_text(text, parse_mode="Markdown", reply_markup=kb)
    else:
        await message.answer(text, parse_mode="Markdown", reply_markup=kb)


@router.message(SearchStates.waiting_for_model)
async def process_model(message: Message, state: FSMContext):
    await state.update_data(model=message.text)
    await ask_backdrop(message, state)


@router.callback_query(SearchStates.waiting_for_model, F.data == "skip:model")
async def skip_model(callback: CallbackQuery, state: FSMContext):
    await state.update_data(model=None)
    await ask_backdrop(callback.message, state, is_edit=True)
    await callback.answer()


async def ask_backdrop(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_backdrop)
    text = "Шаг 3/4. Введите **фон (backdrop)** (например: `Emerald`):"
    kb = get_skip_keyboard("backdrop")
    if is_edit:
        await message.edit_text(text, parse_mode="Markdown", reply_markup=kb)
    else:
        await message.answer(text, parse_mode="Markdown", reply_markup=kb)


@router.message(SearchStates.waiting_for_backdrop)
async def process_backdrop(message: Message, state: FSMContext):
    await state.update_data(backdrop=message.text)
    await ask_price(message, state)


@router.callback_query(SearchStates.waiting_for_backdrop, F.data == "skip:backdrop")
async def skip_backdrop(callback: CallbackQuery, state: FSMContext):
    await state.update_data(backdrop=None)
    await ask_price(callback.message, state, is_edit=True)
    await callback.answer()


async def ask_price(message: Message, state: FSMContext, is_edit: bool = False):
    await state.set_state(SearchStates.waiting_for_max_price)
    text = "Шаг 4/4. Введите **максимальную цену в TON** (например: `50`):"
    kb = get_skip_keyboard("price")
    if is_edit:
        await message.edit_text(text, parse_mode="Markdown", reply_markup=kb)
    else:
        await message.answer(text, parse_mode="Markdown", reply_markup=kb)


@router.message(SearchStates.waiting_for_max_price)
async def process_price(message: Message, state: FSMContext):
    raw_price = message.text.replace(",", ".").strip()
    try:
        max_price = float(raw_price)
        if max_price <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введите корректное положительное число (например: `45.5`):", parse_mode="Markdown")
        return

    await state.update_data(max_price=max_price)
    await execute_search_and_reply(message, state)


@router.callback_query(SearchStates.waiting_for_max_price, F.data == "skip:price")
async def skip_price(callback: CallbackQuery, state: FSMContext):
    await state.update_data(max_price=None)
    await execute_search_and_reply(callback.message, state, is_edit=True)
    await callback.answer()


async def execute_search_and_reply(message: Message, state: FSMContext, is_edit: bool = False):
    data = await state.get_data()
    await state.clear()

    results = await db.search_gifts(
        title=data.get("title"),
        model=data.get("model"),
        backdrop=data.get("backdrop"),
        max_price=data.get("max_price"),
    )

    filters_summary = [
        f"• Коллекция: {data.get('title') or 'Любая'}",
        f"• Модель: {data.get('model') or 'Любая'}",
        f"• Фон: {data.get('backdrop') or 'Любой'}",
        f"• Макс. цена: {f'{data.get("max_price")} TON' if data.get('max_price') else 'Не ограничена'}",
    ]
    header = "**Параметры поиска:**\n" + "\n".join(filters_summary) + "\n\n"

    if not results:
        text = header + "😔 Подходящих подарков сейчас нет в продаже."
    else:
        lines = [header + f"**Найдено лотов: {len(results)}**\n"]
        for item in results:
            nft_url = f"https://t.me/nft/{item['slug']}"
            rarity_txt = f" ({item['model_rarity']}%)" if item["model_rarity"] else ""
            lines.append(
                f"🎁 [{item['title']} #{item['num']}]({nft_url}) — **{item['price_ton']} TON**\n"
                f"   └ Модель: `{item['model']}`{rarity_txt} | Фон: `{item['backdrop']}`"
            )
        text = "\n".join(lines)

    if is_edit:
        await message.edit_text(
            text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_main_keyboard()
        )
    else:
        await message.answer(
            text, parse_mode="Markdown", disable_web_page_preview=True, reply_markup=get_main_keyboard()
        )


async def run_bot():
    """Запуск поллинга Aiogram."""
    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    await bot.delete_webhook(drop_pending_updates=True)
    logger.info("Aiogram бот успешно запущен.")
    await dp.start_polling(bot)


# --- 4. ТОЧКА ВХОДА ---
async def main():
    await db.init_db()
    # Запускаем парсер и бота параллельно в одном цикле событий
    await asyncio.gather(
        run_parser(),
        run_bot(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Работа скрипта остановлена.")
