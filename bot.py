# bot.py — Portals Gift Tracker (asyncio-only, 429 backoff, NFT id in messages)
import os
import sqlite3
import logging
import asyncio
from typing import Optional, List, Dict, Any, Iterable

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ApplicationBuilder, CommandHandler, MessageHandler, ContextTypes, filters

from portalsmp import search, update_auth  # библиотека PortalsMP

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("portals-bot")

DB = "bot.db"
CHECK_INTERVAL = 30  # секунд

# ---- RATE LIMIT ----
_MIN_SPACING = 1.2  # минимум секунд между вызовами search()
_last_call_ts: float = 0.0
_rl_lock = asyncio.Lock()

_monitor_task = None  # ссылка на фоновую задачу


async def _rate_limit_wait():
    """Глобальный троттлинг: не чаще X сек на все вызовы search()."""
    global _last_call_ts
    async with _rl_lock:
        now = asyncio.get_running_loop().time()
        wait_sec = _MIN_SPACING - (now - _last_call_ts)
        if wait_sec > 0:
            await asyncio.sleep(wait_sec)
            now = asyncio.get_running_loop().time()
        _last_call_ts = now


async def portals_search_with_backoff(**kwargs) -> List[Dict[str, Any]]:
    """
    Обёртка над portalsmp.search с:
     - глобальным троттлингом;
     - экспоненциальным бэкоффом на 429.
    """
    max_attempts = 6
    base_sleep = 0.8
    jitter = 0.3

    for attempt in range(1, max_attempts + 1):
        await _rate_limit_wait()
        try:
            items = search(**kwargs) or []
            return items
        except Exception as e:
            msg = str(e)
            if "429" in msg or "too many requests" in msg.lower():
                # экспоненциальный бэкофф + джиттер
                import random
                sleep_s = base_sleep * (2 ** (attempt - 1)) + (jitter * (0.5 - random.random()))
                sleep_s = max(0.5, sleep_s)
                log.warning("Rate limit (429) attempt %s/%s → sleep %.2fs", attempt, max_attempts, sleep_s)
                await asyncio.sleep(sleep_s)
                continue
            log.error("search() error: %s", e)
            return []
    log.error("search(): too many 429, giving up after %s attempts", max_attempts)
    return []


# -------------------- УТИЛИТЫ --------------------
def chunked(seq: Iterable, n: int) -> Iterable[List]:
    buf = []
    for item in seq:
        buf.append(item)
        if len(buf) >= n:
            yield buf
            buf = []
    if buf:
        yield buf

def best_portals_link(item: Dict[str, Any]) -> Optional[str]:
    """Пытаемся получить прямую ссылку на лот. Иначе — фолбэк через gift_<id>."""
    for k in ("permalink", "external_link", "url", "link"):
        val = item.get(k)
        if isinstance(val, str) and val.startswith("http"):
            return val
    lot_id = item.get("id") or item.get("nft_id") or item.get("gift_id")
    if lot_id:
        return f"https://t.me/portals?start=gift_{lot_id}"
    col = item.get("external_collection_number")
    if col:
        return f"https://t.me/nft/{col}"
    return None


# -------------------- БАЗА ДАННЫХ --------------------
def db_init():
    con = sqlite3.connect(DB)
    cur = con.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS users(
      user_id INTEGER PRIMARY KEY,
      auth_data TEXT
    )""")
    cur.execute("""
    CREATE TABLE IF NOT EXISTS watches(
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL,
      gift_name TEXT NOT NULL,
      max_price REAL NOT NULL,
      min_price REAL DEFAULT 0,
      background TEXT DEFAULT '',
      model TEXT DEFAULT '',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )""")
    cur.execute("""
    CREATE TABLE IF NOT EXISTS seen(
      user_id INTEGER NOT NULL,
      nft_id TEXT NOT NULL,
      PRIMARY KEY(user_id, nft_id)
    )""")
    con.commit()
    con.close()

def db_set_auth(user_id: int, auth: str):
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("""
      INSERT INTO users(user_id, auth_data) VALUES(?,?)
      ON CONFLICT(user_id) DO UPDATE SET auth_data=excluded.auth_data
    """, (user_id, auth))
    con.commit(); con.close()

def db_get_auth(user_id: int) -> Optional[str]:
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("SELECT auth_data FROM users WHERE user_id=?", (user_id,))
    row = cur.fetchone(); con.close()
    return row[0] if row else None

def db_add_watch(user_id: int, gift_name: str, max_price: float, min_price: float = 0.0,
                 background: str = "", model: str = ""):
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute(
        "INSERT INTO watches(user_id, gift_name, max_price, min_price, background, model) VALUES(?,?,?,?,?,?)",
        (user_id, gift_name, max_price, min_price, background, model)
    )
    con.commit(); con.close()

def db_list_watches(user_id: int) -> List[tuple]:
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("""
        SELECT id, gift_name, max_price, COALESCE(min_price,0), COALESCE(background,''), COALESCE(model,'')
        FROM watches WHERE user_id=? ORDER BY id
    """, (user_id,))
    rows = cur.fetchall(); con.close()
    return rows

def db_del_watch(user_id: int, wid: int) -> bool:
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("DELETE FROM watches WHERE id=? AND user_id=?", (wid, user_id))
    con.commit(); ok = cur.rowcount > 0; con.close()
    return ok

def db_mark_seen(user_id: int, nft_id: str):
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("INSERT OR IGNORE INTO seen(user_id, nft_id) VALUES(?,?)", (user_id, nft_id))
    con.commit(); con.close()

def db_is_seen(user_id: int, nft_id: str) -> bool:
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("SELECT 1 FROM seen WHERE user_id=? AND nft_id=?", (user_id, nft_id))
    row = cur.fetchone(); con.close()
    return row is not None


# -------------------- AUTH / PORTALS --------------------
def get_env(name: str) -> Optional[str]:
    val = os.getenv(name)
    return val.strip() if val else None

def get_auth_data_for_user(user_id: int) -> Optional[str]:
    current = db_get_auth(user_id)
    if current:
        return current
    api_id = get_env("TG_API_ID")
    api_hash = get_env("TG_API_HASH")
    if api_id and api_hash:
        try:
            token = update_auth(int(api_id), api_hash)
            db_set_auth(user_id, token)
            return token
        except Exception as e:
            log.warning("update_auth() failed: %s", e)
            return None
    return None

async def portals_find(auth_data: str, gift_name: str, max_price: float,
                 min_price: float = 0.0, background: str = "", model: str = "") -> List[Dict[str, Any]]:
    """
    Запрос к Portals + фильтрация по цене/фону/модели. Возвращаем ВСЕ подходящие.
    С защитой от 429 (глобальный троттлинг + backoff).
    """
    try:
        items = await portals_search_with_backoff(
            gift_name=gift_name,
            model=model or "",
            backdrop=background or "",
            min_price=int(min_price) if min_price else 0,
            max_price=int(max_price) if max_price else 0,
            authData=auth_data
        )
        res = []
        for it in items or []:
            try:
                price = float(it.get("price", 0))
                if min_price and price < min_price: continue
                if max_price and price > max_price: continue
                if background:
                    it_bg = (it.get("backdrop") or it.get("background") or "").lower()
                    if it_bg != background.lower(): continue
                if model:
                    it_model = (it.get("model") or "").lower()
                    if it_model != model.lower(): continue
                res.append(it)
            except Exception:
                continue
        return res
    except Exception as e:
        log.error("search() error: %s", e)
        return []


# -------------------- ПАРСИНГ /add --------------------
def parse_add_args(args: List[str]) -> tuple[str, float, float, str, str]:
    if len(args) < 2:
        raise ValueError("Недостаточно аргументов")

    background = ""
    model = ""

    tokens = []
    for tok in args:
        if tok.lower().startswith("bg="):
            background = tok.split("=", 1)[1].strip('" ')
        elif tok.lower().startswith("model="):
            model = tok.split("=", 1)[1].strip('" ')
        else:
            tokens.append(tok)

    if len(tokens) < 2:
        raise ValueError("Нужно указать название и цену/диапазон")

    price_token = tokens[-1].replace(",", ".")
    name_tokens = tokens[:-1]

    min_price = 0.0
    max_price = 0.0
    if "-" in price_token:
        p1, p2 = price_token.split("-", 1)
        min_price = float(p1); max_price = float(p2)
        if min_price > max_price: min_price, max_price = max_price, min_price
    else:
        max_price = float(price_token)

    gift_name = " ".join(name_tokens).strip('" ')
    if not gift_name:
        raise ValueError("Не удалось разобрать название подарка")

    return gift_name, max_price, min_price, background, model


# -------------------- ХЕНДЛЕРЫ --------------------
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Привет! Я мониторю Portals по твоим правилам.\n\n"
        "Команды:\n"
        "/add <название> <цена|min-max> [bg=<фон>] [model=<модель>]\n"
        "/list — список правил\n"
        "/del <id> — удалить правило\n"
        "/probe — проверка вручную (все лоты)\n"
        "/setauth <tma_token> — сохранить authData\n"
        "/ping — проверка связи"
    )

async def ping_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("pong ✅")

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await start_cmd(update, context)

async def setauth_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    token = " ".join(context.args) if context.args else ""
    if not token.startswith("tma "):
        await update.message.reply_text("Токен должен начинаться с 'tma '")
        return
    db_set_auth(update.effective_user.id, token)
    await update.message.reply_text("✅ authData сохранён. Попробуй /probe")

async def add_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        gift_name, max_price, min_price, background, model = parse_add_args(context.args)
    except Exception as e:
        await update.message.reply_text(f"Ошибка: {e}")
        return
    db_add_watch(update.effective_user.id, gift_name, max_price, min_price, background, model)
    part = f"{min_price}-{max_price}" if min_price else f"≤ {max_price}"
    extras = []
    if background: extras.append(f"фон: {background}")
    if model: extras.append(f"модель: {model}")
    await update.message.reply_text("✅ Добавлено правило: "
                                    f"{gift_name}, {part} TON" + (", " + ", ".join(extras) if extras else ""))

async def list_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    items = db_list_watches(update.effective_user.id)
    if not items:
        await update.message.reply_text("Пока пусто.")
        return
    lines = []
    for (wid, gift, max_p, min_p, bg, mdl) in items:
        part = f"{min_p}-{max_p}" if min_p else f"≤ {max_p}"
        extras = []
        if bg: extras.append(f"фон: {bg}")
        if mdl: extras.append(f"модель: {mdl}")
        lines.append(f"{wid}. {gift}: {part} TON" + (", " + ", ".join(extras) if extras else ""))
    await update.message.reply_text("\n".join(lines))

async def del_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args or not context.args[0].isdigit():
        await update.message.reply_text("Формат: /del <id>")
        return
    ok = db_del_watch(update.effective_user.id, int(context.args[0]))
    await update.message.reply_text("🗑 Удалено." if ok else "Не найдено.")

async def probe_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    auth = get_auth_data_for_user(user_id)
    if not auth:
        await update.message.reply_text("Нет authData. Установи через /setauth tma ...")
        return

    items = db_list_watches(user_id)
    if not items:
        await update.message.reply_text("Нет правил. Добавь через /add ...")
        return

    for wid, gift_name, max_price, min_price, background, model in items:
        matches = await portals_find(auth, gift_name, max_price, min_price, background, model)
        if not matches:
            await update.message.reply_text(f"🔍 {gift_name}: ничего не найдено.")
            continue

        rows = []
        for it in matches:
            name = it.get("name", gift_name)
            price = it.get("price", "?")
            nft_id = str(it.get("id") or "")
            link = best_portals_link(it)
            line = f"• {name} — {price} TON (NFT #{nft_id})" if nft_id else f"• {name} — {price} TON"
            rows.append((line, link))

        for pack in chunked(rows, 10):
            text = "\n".join(l for l, _ in pack)
            kb = None
            if len(pack) == 1 and pack[0][1]:
                kb = InlineKeyboardMarkup([[InlineKeyboardButton("Открыть лот", url=pack[0][1])]])
            await update.message.reply_text(text, reply_markup=kb)
        await asyncio.sleep(0.6)  # пауза между правилами


# -------------------- МОНИТОР (asyncio-only) --------------------
async def monitor_once_send_all(app_ctx):
    con = sqlite3.connect(DB); cur = con.cursor()
    cur.execute("SELECT DISTINCT user_id FROM watches")
    users = [row[0] for row in cur.fetchall()]
    con.close()

    for user_id in users:
        auth = get_auth_data_for_user(user_id)
        if not auth:
            continue
        items = db_list_watches(user_id)
        for _, gift_name, max_price, min_price, background, model in items:
            matches = await portals_find(auth, gift_name, max_price, min_price, background, model)
            for it in matches:
                nft_id = str(it.get("id") or "")
                if not nft_id or db_is_seen(user_id, nft_id):
                    continue

                name = it.get("name", gift_name)
                price = it.get("price", "?")
                link = best_portals_link(it)
                kb = InlineKeyboardMarkup([[InlineKeyboardButton("Открыть лот", url=link)]]) if link else None

                # Добавили NFT id
                text = f"🎁 Новый лот!\nНазвание: {name}\nЦена: {price} TON\nNFT #{nft_id}"
                try:
                    await app_ctx.bot.send_message(chat_id=user_id, text=text, reply_markup=kb)
                except Exception as e:
                    log.error("send_message error: %s", e)

                db_mark_seen(user_id, nft_id)
            await asyncio.sleep(0.6)  # пауза между правилами

async def monitor_loop(app_ctx):
    log.info("Asyncio monitor started. Every %s sec", CHECK_INTERVAL)
    try:
        while True:
            await monitor_once_send_all(app_ctx)
            await asyncio.sleep(CHECK_INTERVAL)
    except asyncio.CancelledError:
        log.info("Asyncio monitor cancelled.")


# -------------------- MAIN --------------------
async def _post_init(app):
    global _monitor_task
    _monitor_task = asyncio.create_task(monitor_loop(app))

def main():
    db_init()
    token = os.getenv("BOT_TOKEN")
    if not token:
        raise RuntimeError("Не найден BOT_TOKEN в переменных окружения.")

    app = ApplicationBuilder().token(token).post_init(_post_init).build()

    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("ping", ping_cmd))
    app.add_handler(CommandHandler("setauth", setauth_cmd))
    app.add_handler(CommandHandler("add", add_cmd))
    app.add_handler(CommandHandler("list", list_cmd))
    app.add_handler(CommandHandler("del", del_cmd))
    app.add_handler(CommandHandler("probe", probe_cmd))

    async def unknown_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
        await update.message.reply_text("Команда не распознана. Попробуй /help")
    app.add_handler(MessageHandler(filters.COMMAND, unknown_cmd))

    log.info("Bot is running (asyncio-only, 429-safe). Press Ctrl+C to stop.")
    app.run_polling()

if __name__ == "__main__":
    main()
