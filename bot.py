import asyncio
import sqlite3
import time
import ssl
import socket
import io
import httpx
from datetime import datetime, timezone, timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.client.default import DefaultBotProperties

# ================== НАСТРОЙКИ ==================
import os
TOKEN = "9095529491:AAEWpwvYSX1bcDkKJkxVjYgKBtyDfp6GzlM"

HEADERS = {"User-Agent": "Mozilla/5.0 (RAGTIN Monitor bot)"}
TIMEOUT = 15
CHECK_INTERVAL = 300       # 5 минут
URGENT_INTERVAL = 300      # 5 минут для срочных
MSK = timezone(timedelta(hours=3))
MAX_SITES = 10
SLOW_THRESHOLD = 3.0       # > 3 сек — «тормоз»

# ================================================

bot = Bot(token=TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()
last_msg: dict[int, int] = {}
last_user_msg: dict[int, int] = {}
urgent_tasks: dict[int, asyncio.Task] = {}


# ================== БАЗА ==================
def db():
    conn = sqlite3.connect("sites.db")
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = db()
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS users (
        user_id INTEGER PRIMARY KEY, username TEXT, created_at INTEGER)""")
    c.execute("""CREATE TABLE IF NOT EXISTS sites (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER, url TEXT, name TEXT,
        last_status TEXT, last_code INTEGER, last_speed REAL,
        last_check INTEGER, last_change INTEGER, ssl_days INTEGER,
        urgent INTEGER DEFAULT 0,
        active INTEGER DEFAULT 1, created_at INTEGER)""")
    c.execute("""CREATE TABLE IF NOT EXISTS checks (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        site_id INTEGER, ok INTEGER, code INTEGER, speed REAL, created_at INTEGER)""")
    conn.commit()
    # миграция: добавить urgent, если старой базы
    try:
        conn.execute("ALTER TABLE sites ADD COLUMN urgent INTEGER DEFAULT 0")
        conn.commit()
    except Exception:
        pass
    conn.close()


def ensure_user(user_id: int, username: str = ""):
    conn = db()
    conn.execute("INSERT OR IGNORE INTO users (user_id, username, created_at) VALUES (?,?,?)",
                 (user_id, username, int(time.time())))
    conn.commit()
    conn.close()


def count_sites(user_id: int) -> int:
    conn = db()
    row = conn.execute("SELECT COUNT(*) as c FROM sites WHERE user_id=? AND active=1", (user_id,)).fetchone()
    conn.close()
    return row["c"]


def add_site(user_id: int, url: str, name: str = "") -> int:
    conn = db()
    cur = conn.execute("INSERT INTO sites (user_id, url, name, active, created_at) VALUES (?,?,?,1,?)",
                       (user_id, url, name or url, int(time.time())))
    conn.commit()
    site_id = cur.lastrowid
    conn.close()
    return site_id


def get_sites(user_id: int):
    conn = db()
    rows = conn.execute("SELECT * FROM sites WHERE user_id=? AND active=1 ORDER BY id DESC", (user_id,)).fetchall()
    conn.close()
    return rows


def get_site(user_id: int, url: str):
    conn = db()
    row = conn.execute("SELECT * FROM sites WHERE user_id=? AND url=? AND active=1", (user_id, url)).fetchone()
    conn.close()
    return row


def get_site_by_id(site_id: int):
    conn = db()
    row = conn.execute("SELECT * FROM sites WHERE id=? AND active=1", (site_id,)).fetchone()
    conn.close()
    return row


def get_all_active_sites():
    conn = db()
    rows = conn.execute("SELECT * FROM sites WHERE active=1").fetchall()
    conn.close()
    return rows


def set_urgent(site_id: int, urgent: int):
    conn = db()
    conn.execute("UPDATE sites SET urgent=? WHERE id=?", (urgent, site_id))
    conn.commit()
    conn.close()


def update_site(site_id: int, status: str, code: int, speed: float, ssl_days: int, changed: int):
    conn = db()
    conn.execute("""UPDATE sites SET last_status=?, last_code=?, last_speed=?,
                    last_check=?, ssl_days=?, last_change=? WHERE id=?""",
                 (status, code, speed, int(time.time()), ssl_days, changed, site_id))
    conn.commit()
    conn.close()


def add_check(site_id: int, ok: int, code: int, speed: float):
    conn = db()
    conn.execute("INSERT INTO checks (site_id, ok, code, speed, created_at) VALUES (?,?,?,?,?)",
                 (site_id, ok, code, speed, int(time.time())))
    conn.commit()
    conn.close()


def get_stats(site_id: int, hours: int = 24):
    since = int(time.time()) - hours * 3600
    conn = db()
    row = conn.execute("""SELECT COUNT(*) as total,
        SUM(CASE WHEN ok=1 THEN 1 ELSE 0 END) as ok_count,
        AVG(speed) as avg_speed FROM checks WHERE site_id=? AND created_at>=?""",
                       (site_id, since)).fetchone()
    conn.close()
    return row


def get_problem_sites(user_id: int, days: int = 7):
    since = int(time.time()) - days * 86400
    conn = db()
    rows = conn.execute("""SELECT s.*, COUNT(c.id) as fails FROM sites s
        JOIN checks c ON c.site_id = s.id
        WHERE s.user_id=? AND s.active=1 AND c.ok=0 AND c.created_at>=?
        GROUP BY s.id ORDER BY fails DESC""", (user_id, since)).fetchall()
    conn.close()
    return rows


def delete_site(user_id: int, url: str) -> bool:
    conn = db()
    cur = conn.execute("UPDATE sites SET active=0 WHERE user_id=? AND url=?", (user_id, url))
    conn.commit()
    deleted = cur.rowcount > 0
    conn.close()
    return deleted


# ================== СЕТЬ ==================
async def delete_prev(user_id: int):
    mid = last_msg.get(user_id)
    if mid:
        try:
            await bot.delete_message(chat_id=user_id, message_id=mid)
        except Exception:
            pass
        last_msg.pop(user_id, None)


async def delete_user_prev(user_id: int):
    mid = last_user_msg.get(user_id)
    if mid:
        try:
            await bot.delete_message(chat_id=user_id, message_id=mid)
        except Exception:
            pass
        last_user_msg.pop(user_id, None)


async def send_new(message: types.Message, text: str, reply_markup=None):
    uid = message.from_user.id
    await delete_prev(uid)
    await delete_user_prev(uid)
    sent = await message.answer(text, reply_markup=reply_markup)
    last_msg[uid] = sent.message_id
    return sent


def get_ssl_days(host: str) -> int:
    try:
        ctx = ssl.create_default_context()
        with socket.create_connection((host, 443), timeout=5) as sock:
            with ctx.wrap_socket(sock, server_hostname=host) as ssock:
                cert = ssock.getpeercert()
                expire = cert.get("notAfter")
                if not expire:
                    return -1
                exp_dt = datetime.strptime(expire, "%b %d %H:%M:%S %Y %Z").replace(tzinfo=timezone.utc)
                return (exp_dt - datetime.now(timezone.utc)).days
    except Exception:
        return -1


async def check_site(site):
    url = site["url"]
    if not url.startswith("http"):
        url = "https://" + url
    start = time.time()
    status = "up"
    code = 0
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT, headers=HEADERS, verify=False, follow_redirects=True) as c:
            r = await c.get(url)
            code = r.status_code
            speed = time.time() - start
            status = "up" if 200 <= code < 400 else "down"
    except Exception as e:
        print("check error:", url, e)
        status = "down"
        code = 0
        speed = time.time() - start
    host = url.replace("https://", "").replace("http://", "").split("/")[0]
    ssl_days = get_ssl_days(host)
    prev = site["last_status"] or "up"
    changed = int(status != prev)
    update_site(site["id"], status, code, speed, ssl_days, changed)
    add_check(site["id"], 1 if status == "up" else 0, code, speed)
    return status, code, speed, ssl_days, changed, prev


# ================== КЛАВИАТУРЫ ==================
def main_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить сайт", callback_data="menu_add")],
        [InlineKeyboardButton(text="📋 Мои сайты", callback_data="menu_sites")],
        [InlineKeyboardButton(text="🚨 Проблемные", callback_data="menu_problems")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="menu_stats")],
        [InlineKeyboardButton(text="ℹ️ Помощь", callback_data="menu_help")],
    ])


def back_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="menu_back")],
    ])


# ================== ФОРМАТИРОВАНИЕ ==================
def status_emoji(status: str) -> str:
    return "🟢" if status == "up" else "🔴"


def msk(ts: int) -> str:
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m %H:%M")


async def build_site_card(site) -> str:
    stats = get_stats(site["id"], hours=24)
    total = stats["total"] or 0
    ok = stats["ok_count"] or 0
    uptime = (ok / total * 100) if total else 0
    avg_speed = stats["avg_speed"] or 0
    emoji = status_emoji(site["last_status"] or "up")
    ssl_text = f"{site['ssl_days']} дн." if site["ssl_days"] and site["ssl_days"] > 0 else "—"
    urgent = "🔔 срочный" if site["urgent"] else ""
    text = (
        f"{emoji} <b>{site['url']}</b> {urgent}\n"
        f"━━━━━━━━━━━━━━━\n"
        f"Статус: <b>{'РАБОТАЕТ' if site['last_status'] == 'up' else 'НЕ РАБОТАЕТ'}</b>\n"
        f"Код: {site['last_code'] or '—'}\n"
        f"Скорость: {(site['last_speed'] or 0) * 1000:.0f} мс\n"
        f"SSL: {ssl_text}\n"
        f"Проверено: {msk(site['last_check']) if site['last_check'] else '—'} МСК\n"
        f"━━━━━━━━━━━━━━━\n"
        f"📊 Аптайм 24ч: <b>{uptime:.1f}%</b>\n"
        f"⏱ Средняя скорость: <b>{avg_speed * 1000:.0f} мс</b>\n"
        f"📉 Проверок: {total}"
    )
    if site["last_status"] != "up":
        text += "\n\n🌴 Сайт ушёл в отпуск. Скоро вернётся."
    elif (site["last_speed"] or 0) > SLOW_THRESHOLD:
        text += "\n\n🐢 Он там на калькуляторе считает? Слишком долго."
    return text


# ================== ХЕНДЛЕРЫ ==================
@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    ensure_user(message.from_user.id, message.from_user.username or "")
    await send_new(message,
        f"👋 Привет, <b>{message.from_user.first_name}</b>!\n\n"
        "Я — <b>RAGTIN | Мониторинг сайтов</b>.\n"
        "Слежу за сайтами 24/7: статус, скорость, SSL.\n\n"
        "Добавь сайт: <code>/add example.com</code>\n"
        "Или выбери действие 👇", reply_markup=main_kb())


@dp.message(Command("menu"))
async def cmd_menu(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    await send_new(message, "📋 <b>Главное меню</b>", reply_markup=main_kb())


@dp.message(Command("help"))
async def cmd_help(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    await send_new(message,
        "📖 <b>Помощь</b>\n\n"
        "/add example.com — добавить сайт\n"
        "/sites — мои сайты\n"
        "/check example.com — проверить сейчас\n"
        "/del example.com — удалить\n"
        "/stats example.com — статистика\n"
        "/problems — проблемные за неделю\n"
        "/screenshot example.com — скриншот\n"
        "/compare site1 site2 — сравнить\n"
        "/graph example.com — график скорости\n"
        "/urgent example.com — срочный режим (повтор каждые 5 мин)")


@dp.message(Command("add"))
async def cmd_add(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/add example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    if "." not in url:
        await send_new(message, "❌ Это не похоже на сайт. Пример: <code>example.com</code>")
        return
    ensure_user(message.from_user.id)
    if count_sites(message.from_user.id) >= MAX_SITES:
        await send_new(message, f"❌ Максимум {MAX_SITES} сайтов. Удали что-то: /del")
        return
    if get_site(message.from_user.id, url):
        await send_new(message, "❌ Этот сайт уже отслеживается")
        return
    add_site(message.from_user.id, url)
    site = get_site(message.from_user.id, url)
    await send_new(message, f"⏳ Проверяю <b>{url}</b>...")
    status, code, speed, ssl_days, changed, prev = await check_site(site)
    if status == "up":
        text = f"🟢 <b>{url}</b> работает!\nКод: {code}\nСкорость: {speed * 1000:.0f} мс"
        if speed > SLOW_THRESHOLD:
            text += "\n🐢 Он там на калькуляторе считает? Слишком долго."
    else:
        text = f"🔴 <b>{url}</b> НЕ работает!\nКод: {code or 'ошибка'}\n\n🌴 Сайт ушёл в отпуск."
    if ssl_days and ssl_days >= 0:
        text += f"\nSSL: {ssl_days} дн."
    await send_new(message, text, reply_markup=main_kb())


@dp.message(Command("sites"))
async def cmd_sites(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    ensure_user(message.from_user.id)
    sites = get_sites(message.from_user.id)
    if not sites:
        await send_new(message, "📋 <b>Сайтов нет</b>\nДобавь: <code>/add example.com</code>", reply_markup=main_kb())
        return
    lines = [f"📋 <b>Мои сайты ({len(sites)})</b>\n━━━━━━━━━━━━━━━"]
    for s in sites:
        emoji = status_emoji(s["last_status"] or "up")
        speed = f"{(s['last_speed'] or 0) * 1000:.0f} мс" if s["last_speed"] else "—"
        urgent = " 🔔" if s["urgent"] else ""
        lines.append(f"{emoji} <b>{s['url']}</b> — {speed}{urgent}")
    await send_new(message, "\n".join(lines), reply_markup=main_kb())


@dp.message(Command("check"))
async def cmd_check(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/check example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    site = get_site(message.from_user.id, url)
    if not site:
        await send_new(message, f"❌ <b>{url}</b> не в списке. Добавь: <code>/add {url}</code>")
        return
    await send_new(message, f"⏳ Проверяю <b>{url}</b>...")
    await check_site(site)
    site = get_site(message.from_user.id, url)
    card = await build_site_card(site)
    await send_new(message, card, reply_markup=main_kb())


@dp.message(Command("del"))
async def cmd_del(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/del example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ok = delete_site(message.from_user.id, url)
    if ok:
        await send_new(message, f"🗑 Удалено: <b>{url}</b>", reply_markup=main_kb())
    else:
        await send_new(message, f"❌ <b>{url}</b> не найден", reply_markup=main_kb())


@dp.message(Command("stats"))
async def cmd_stats(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/stats example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    site = get_site(message.from_user.id, url)
    if not site:
        await send_new(message, f"❌ <b>{url}</b> не в списке")
        return
    card = await build_site_card(site)
    await send_new(message, card, reply_markup=main_kb())


@dp.message(Command("problems"))
async def cmd_problems(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    ensure_user(message.from_user.id)
    sites = get_problem_sites(message.from_user.id, days=7)
    if not sites:
        await send_new(message, "✅ <b>Проблемных сайтов нет</b> за неделю", reply_markup=main_kb())
        return
    lines = ["🚨 <b>Проблемные сайты (7 дней)</b>\n━━━━━━━━━━━━━━━"]
    for s in sites:
        lines.append(f"🔴 <b>{s['url']}</b> — падений: {s['fails']}")
    await send_new(message, "\n".join(lines), reply_markup=main_kb())


@dp.message(Command("compare"))
async def cmd_compare(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split()
    if len(args) < 3:
        await send_new(message, "Формат: <code>/compare site1.com site2.com</code>")
        return
    u1 = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    u2 = args[2].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    s1 = get_site(message.from_user.id, u1)
    s2 = get_site(message.from_user.id, u2)
    if not s1 or not s2:
        await send_new(message, "❌ Оба сайта должны быть в списке. Добавь через /add")
        return
    await send_new(message, f"⏳ Сравниваю <b>{u1}</b> и <b>{u2}</b>...")
    await check_site(s1); await check_site(s2)
    s1 = get_site(message.from_user.id, u1); s2 = get_site(message.from_user.id, u2)
    text = (
        f"⚖️ <b>Сравнение</b>\n━━━━━━━━━━━━━━━\n"
        f"🟢 <b>{u1}</b>: {s1['last_code'] or '—'} | {(s1['last_speed'] or 0)*1000:.0f} мс | SSL: {s1['ssl_days'] if s1['ssl_days'] and s1['ssl_days']>0 else '—'}\n"
        f"🟢 <b>{u2}</b>: {s2['last_code'] or '—'} | {(s2['last_speed'] or 0)*1000:.0f} мс | SSL: {s2['ssl_days'] if s2['ssl_days'] and s2['ssl_days']>0 else '—'}\n"
        f"━━━━━━━━━━━━━━━\n"
    )
    if (s1["last_speed"] or 0) < (s2["last_speed"] or 0):
        text += f"🏆 Быстрее: <b>{u1}</b>"
    else:
        text += f"🏆 Быстрее: <b>{u2}</b>"
    await send_new(message, text, reply_markup=main_kb())


@dp.message(Command("urgent"))
async def cmd_urgent(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/urgent example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    site = get_site(message.from_user.id, url)
    if not site:
        await send_new(message, f"❌ <b>{url}</b> не в списке. Добавь: <code>/add {url}</code>")
        return
    new_val = 0 if site["urgent"] else 1
    set_urgent(site["id"], new_val)
    if new_val:
        await send_new(message, f"🔔 <b>{url}</b> — срочный режим включён.\nЕсли упадёт — буду писать каждые 5 минут, пока не поднимется.", reply_markup=main_kb())
    else:
        await send_new(message, f"🔕 <b>{url}</b> — срочный режим выключен.", reply_markup=main_kb())


@dp.message(Command("graph"))
async def cmd_graph(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/graph example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    site = get_site(message.from_user.id, url)
    if not site:
        await send_new(message, f"❌ <b>{url}</b> не в списке")
        return
    since = int(time.time()) - 7 * 86400
    conn = db()
    rows = conn.execute("SELECT speed, created_at FROM checks WHERE site_id=? AND created_at>=? ORDER BY created_at",
                        (site["id"], since)).fetchall()
    conn.close()
    if len(rows) < 2:
        await send_new(message, "❌ Мало данных для графика (нужно ≥ 2 проверок)")
        return
    times = [datetime.fromtimestamp(r["created_at"], MSK) for r in rows]
    speeds = [r["speed"] * 1000 for r in rows]
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(times, speeds, marker="o", color="#A855F7", linewidth=2)
    ax.set_title(f"{url} — скорость ответа (7 дней)")
    ax.set_ylabel("мс")
    ax.grid(True, alpha=0.3)
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout()
    buf = io.BytesIO()
    plt.savefig(buf, format="png", dpi=120)
    buf.seek(0)
    plt.close("all")
    await delete_prev(message.from_user.id)
    await delete_user_prev(message.from_user.id)
    sent = await message.answer_photo(
        types.BufferedInputFile(buf.read(), filename=f"{url}.png"),
        caption=f"📈 <b>{url}</b> — скорость за 7 дней")
    last_msg[message.from_user.id] = sent.message_id


@dp.message(Command("screenshot"))
async def cmd_screenshot(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await send_new(message, "Формат: <code>/screenshot example.com</code>")
        return
    url = args[1].strip().lower().replace("https://", "").replace("http://", "").split("/")[0]
    ensure_user(message.from_user.id)
    site = get_site(message.from_user.id, url)
    if not site:
        await send_new(message, f"❌ <b>{url}</b> не в списке. Добавь: <code>/add {url}</code>")
        return
    await send_new(message, f"📸 Делаю скриншот <b>{url}</b>...")
    shot_url = f"https://image.thum.io/get/width/900/{site['url']}"
    try:
        async with httpx.AsyncClient(timeout=40, headers=HEADERS, verify=False, follow_redirects=True) as c:
            r = await c.get(shot_url)
            if r.status_code != 200:
                await send_new(message, f"❌ Не удалось сделать скриншот (код {r.status_code})")
                return
            await delete_prev(message.from_user.id)
            sent = await message.answer_photo(
                types.BufferedInputFile(r.content, filename=f"{url}.png"),
                caption=f"📸 <b>{url}</b>")
            last_msg[message.from_user.id] = sent.message_id
    except Exception as e:
        print("screenshot error:", e)
        await send_new(message, "❌ Ошибка скриншота")


# ================== CALLBACK ==================
@dp.callback_query(lambda c: c.data.startswith("menu_"))
async def handle_menu(cb: types.CallbackQuery):
    d = cb.data
    if d == "menu_add":
        await cb.message.edit_text(
            "➕ <b>Добавить сайт</b>\n\nНапиши: <code>/add example.com</code>\n\n"
            "Можно без https:// — бот сам добавит.", reply_markup=back_kb())
    elif d == "menu_sites":
        sites = get_sites(cb.from_user.id)
        if not sites:
            await cb.message.edit_text("📋 <b>Сайтов нет</b>\nДобавь: <code>/add example.com</code>", reply_markup=back_kb())
        else:
            lines = [f"📋 <b>Мои сайты ({len(sites)})</b>\n━━━━━━━━━━━━━━━"]
            for s in sites:
                emoji = status_emoji(s["last_status"] or "up")
                speed = f"{(s['last_speed'] or 0) * 1000:.0f} мс" if s["last_speed"] else "—"
                urgent = " 🔔" if s["urgent"] else ""
                lines.append(f"{emoji} <b>{s['url']}</b> — {speed}{urgent}")
            await cb.message.edit_text("\n".join(lines), reply_markup=back_kb())
    elif d == "menu_problems":
        sites = get_problem_sites(cb.from_user.id, days=7)
        if not sites:
            await cb.message.edit_text("✅ <b>Проблемных сайтов нет</b> за неделю", reply_markup=back_kb())
        else:
            lines = ["🚨 <b>Проблемные сайты (7 дней)</b>\n━━━━━━━━━━━━━━━"]
            for s in sites:
                lines.append(f"🔴 <b>{s['url']}</b> — падений: {s['fails']}")
            await cb.message.edit_text("\n".join(lines), reply_markup=back_kb())
    elif d == "menu_stats":
        sites = get_sites(cb.from_user.id)
        if not sites:
            await cb.message.edit_text("📊 <b>Статистики нет</b>\nДобавь сайт: <code>/add example.com</code>", reply_markup=back_kb())
        else:
            card = await build_site_card(sites[0])
            await cb.message.edit_text(card, reply_markup=back_kb())
    elif d == "menu_help":
        await cb.message.edit_text(
            "📖 <b>Помощь</b>\n\n"
            "/add /sites /check /del /stats\n"
            "/problems /compare /graph\n"
            "/screenshot /urgent", reply_markup=back_kb())
    elif d == "menu_back":
        await cb.message.edit_text("📋 <b>Главное меню</b>", reply_markup=main_kb())
    await cb.answer()


# ================== ФОН ==================
async def check_loop():
    while True:
        try:
            sites = get_all_active_sites()
            for site in sites:
                status, code, speed, ssl_days, changed, prev = await check_site(site)
                if changed:
                    if status == "up":
                        emoji, phrase = "🟢😊", "снова работает!"
                    else:
                        emoji, phrase = "🔴😢", "УПАЛ!\n\n🌴 Сайт ушёл в отпуск."
                    text = (f"{emoji} <b>{site['url']}</b> {phrase}\n"
                            f"Код: {code or 'ошибка'}\n"
                            f"Скорость: {speed * 1000:.0f} мс")
                    try:
                        await bot.send_message(site["user_id"], text)
                    except Exception:
                        pass
                elif ssl_days is not None and 0 <= ssl_days <= 7:
                    try:
                        await bot.send_message(site["user_id"],
                            f"⚠️ <b>SSL истекает</b>\n{site['url']}: осталось {ssl_days} дн.")
                    except Exception:
                        pass
                # срочный режим — если сайт упал и urgent=1, шлём повтор
                if site["urgent"] and status == "down":
                    try:
                        await bot.send_message(site["user_id"],
                            f"🚨 <b>СРОЧНО: {site['url']} всё ещё не работает!</b>\n"
                            f"Код: {code or 'ошибка'}\n"
                            f"Проверено: {msk(int(time.time()))} МСК")
                    except Exception:
                        pass
        except Exception as e:
            print("check_loop error:", e)
        await asyncio.sleep(CHECK_INTERVAL)


@dp.message()
async def fallback(message: types.Message):
    last_user_msg[message.from_user.id] = message.message_id
    await send_new(message, "🤖 Не понял. Используй /menu", reply_markup=main_kb())


async def main():
    init_db()
    asyncio.create_task(check_loop())
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())