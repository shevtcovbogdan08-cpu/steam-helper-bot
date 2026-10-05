"""
Steam Helper Bot — Telegram-бот для статистики Steam-профилей.
Просто кидай ссылку или SteamID — бот покажет меню действий.
"""

import asyncio
import logging
import io
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import requests

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    Message, BufferedInputFile, InlineKeyboardMarkup, InlineKeyboardButton,
    CallbackQuery,
)
from aiogram.client.default import DefaultBotProperties

import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure

from PIL import Image, ImageDraw, ImageFont


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamBot")


BOT_TOKEN = os.getenv("BOT_TOKEN")
STEAM_API_KEY = os.getenv("STEAM_API_KEY")

if not BOT_TOKEN:
    raise ValueError("Не задана переменная окружения BOT_TOKEN")
if not STEAM_API_KEY:
    raise ValueError("Не задана переменная окружения STEAM_API_KEY")

REGION = "kz"
MAX_GAMES_TO_SCAN = 300
MAX_GAMES_FOR_PRICES = 100
MAX_INVENTORY_TO_PRICE = 25
ACH_WORKERS = 5
PRICE_WORKERS = 3
PRICE_DELAY = 0.4
MARKET_DELAY = 1.5
HISTORY_LIMIT = 10

user_history = {}   # user_id -> [(steam_id, name), ...]
last_ids = {}       # user_id -> steam_id


# ============================================================
# STEAM API
# ============================================================
class SteamAPI:
    BASE = "https://api.steampowered.com"
    STORE = "https://store.steampowered.com/api"
    COMMUNITY = "https://steamcommunity.com"
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/120.0.0.0 Safari/537.36"
    }

    def __init__(self, api_key):
        self.key = api_key

    def _req(self, url, params=None, retries=3, timeout=15):
        params = dict(params or {})
        params["key"] = self.key
        last = None
        for attempt in range(retries):
            try:
                r = requests.get(url, params=params, timeout=timeout,
                                  headers=self.HEADERS)
                if r.status_code in (429, 503):
                    time.sleep(2 ** attempt)
                    continue
                return r
            except requests.exceptions.RequestException as e:
                last = e
                time.sleep(1 + attempt)
        if last:
            raise last
        return r

    def _get(self, url, params=None):
        r = self._req(url, params)
        if r.status_code == 401:
            raise Exception("Неверный API-ключ Steam")
        if r.status_code == 403:
            raise Exception("Профиль приватный")
        r.raise_for_status()
        return r.json()

    def resolve_vanity(self, vanity):
        url = f"{self.BASE}/ISteamUser/ResolveVanityURL/v1/"
        data = self._get(url, {"vanityurl": vanity})
        resp = data.get("response", {})
        if resp.get("success") != 1:
            raise Exception("Пользователь не найден")
        return resp["steamid"]

    def get_player_summary(self, steamid):
        url = f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/"
        data = self._get(url, {"steamids": steamid})
        players = data.get("response", {}).get("players", [])
        if not players:
            raise Exception("Пользователь не найден")
        return players[0]

    def get_player_bans(self, steamid):
        url = f"{self.BASE}/ISteamUser/GetPlayerBans/v1/"
        data = self._get(url, {"steamids": steamid})
        players = data.get("players", [])
        return players[0] if players else {
            "VACBanned": False, "NumberOfVACBans": 0,
            "DaysSinceLastBan": 0, "NumberOfGameBans": 0,
        }

    def get_owned_games(self, steamid):
        url = f"{self.BASE}/IPlayerService/GetOwnedGames/v1/"
        params = {
            "steamid": steamid, "include_appinfo": 1,
            "include_played_free_games": 1, "include_free_sub": 1,
            "skip_unvetted_apps": "false", "format": "json",
        }
        data = self._get(url, params)
        resp = data.get("response", {})
        return resp.get("games", []), resp.get("game_count", 0)

    def get_friend_list(self, steamid):
        url = f"{self.BASE}/ISteamUser/GetFriendList/v1/"
        try:
            data = self._get(url, {"steamid": steamid, "relationship": "friend"})
            return data.get("friendslist", {}).get("friends", [])
        except Exception:
            return []

    def get_friend_summaries(self, steamids):
        if not steamids:
            return []
        url = f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/"
        try:
            data = self._get(url, {"steamids": ",".join(steamids[:100])})
            return data.get("response", {}).get("players", [])
        except Exception:
            return []

    def get_player_achievements(self, steamid, appid):
        url = f"{self.BASE}/ISteamUserStats/GetPlayerAchievements/v1/"
        try:
            data = self._get(url, {"steamid": steamid, "appid": appid, "l": "russian"})
            return data.get("playerstats", {}).get("achievements", [])
        except Exception:
            return []

    def get_global_achievement_percentages(self, appid):
        url = f"{self.BASE}/ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2/"
        try:
            r = requests.get(url, params={"gameid": appid},
                              timeout=15, headers=self.HEADERS)
            r.raise_for_status()
            return r.json().get("achievementpercentages", {}).get("achievements", [])
        except Exception:
            return []

    def get_app_details_full(self, appid, cc="kz"):
        url = f"{self.STORE}/appdetails"
        try:
            r = requests.get(url,
                params={"appids": appid, "cc": cc},
                headers=self.HEADERS, timeout=15)
            if r.status_code != 200:
                return 0.0, False, False
            app_data = r.json().get(str(appid), {})
            if not app_data.get("success"):
                return 0.0, False, False
            info = app_data.get("data", {})
            if info.get("is_free"):
                return 0.0, True, True
            pi = info.get("price_overview")
            if not pi:
                return 0.0, False, True
            return pi.get("initial", 0) / 100.0, False, True
        except Exception:
            return 0.0, False, False

    def get_cs2_inventory(self, steamid, appid=730, contextid=2):
        url = f"{self.COMMUNITY}/inventory/{steamid}/{appid}/{contextid}"
        try:
            r = requests.get(url, params={"l": "russian", "count": 500},
                              timeout=20, headers=self.HEADERS)
            if r.status_code != 200:
                return []
            data = r.json()
            assets = data.get("assets", [])
            descriptions = data.get("descriptions", [])
            if not assets or not descriptions:
                return []
            desc_map = {}
            for d in descriptions:
                key = f"{d.get('classid')}_{d.get('instanceid')}"
                desc_map[key] = {
                    "name": d.get("market_hash_name") or d.get("name", "Unknown"),
                    "type": d.get("type", ""),
                }
            items = []
            for a in assets:
                key = f"{a.get('classid')}_{a.get('instanceid')}"
                info = desc_map.get(key, {})
                items.append({
                    "name": info.get("name", "Unknown"),
                    "type": info.get("type", ""),
                    "amount": int(a.get("amount", 1)),
                })
            return items
        except Exception:
            return []

    def get_market_price(self, market_hash_name, appid=730, currency=5):
        url = f"{self.COMMUNITY}/market/priceoverview/"
        try:
            r = requests.get(url, params={
                "appid": appid, "currency": currency,
                "market_hash_name": market_hash_name,
            }, timeout=15, headers=self.HEADERS)
            if r.status_code != 200:
                return 0.0, None
            data = r.json()
            if not data.get("success"):
                return 0.0, None
            price_str = data.get("lowest_price") or data.get("median_price")
            if not price_str:
                return 0.0, None
            clean = price_str.replace(" ", "").replace("₽", "").replace(",", ".")
            clean = clean.replace("p.", "").replace("руб.", "")
            try:
                return float(clean), "RUB"
            except ValueError:
                return 0.0, None
        except Exception:
            return 0.0, None


bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()
api = SteamAPI(STEAM_API_KEY)


# ============================================================
# УТИЛИТЫ
# ============================================================
def resolve_id(text: str) -> str:
    text = text.strip()
    if "steamcommunity.com" in text:
        if "/id/" in text:
            vanity = text.split("/id/")[-1].strip("/").split("/")[0]
            return api.resolve_vanity(vanity)
        if "/profiles/" in text:
            return text.split("/profiles/")[-1].strip("/").split("/")[0]
    return text


def get_kzt_to_rub() -> float:
    try:
        r = requests.get("https://open.er-api.com/v6/latest/KZT", timeout=10)
        data = r.json()
        if data.get("result") == "success":
            return data["rates"].get("RUB", 0.19)
    except Exception:
        pass
    return 0.19


def get_rub_to_kzt() -> float:
    r = get_kzt_to_rub()
    return 1.0 / r if r else 5.26


def divider() -> str:
    return "▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬"


def add_to_history(user_id: int, steam_id: str, name: str):
    hist = user_history.get(user_id, [])
    hist = [(sid, n) for (sid, n) in hist if sid != steam_id]
    hist.insert(0, (steam_id, name))
    user_history[user_id] = hist[:HISTORY_LIMIT]
    last_ids[user_id] = steam_id


def make_games_chart(games: list, top_n: int = 10) -> bytes:
    sorted_g = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:top_n]
    names = [(g.get("name") or "—")[:25] for g in sorted_g]
    values = [round(g.get("playtime_forever", 0) / 60, 1) for g in sorted_g]

    fig = Figure(figsize=(8, 4.5), dpi=100, facecolor="#1a1a2e")
    ax = fig.add_subplot(111, facecolor="#1a1a2e")
    bars = ax.barh(names, values, color="#e94560")
    ax.invert_yaxis()
    ax.set_xlabel("Часы", color="#ffffff")
    ax.set_title("Топ игр по времени", color="#ffffff")
    for b, v in zip(bars, values):
        ax.text(b.get_width() + max(values) * 0.01,
                b.get_y() + b.get_height() / 2,
                f"{v} ч", va="center", color="#ffffff", fontsize=9)
    ax.tick_params(colors="#ffffff")
    for spine in ax.spines.values():
        spine.set_color("#2a2a4a")
    ax.grid(True, alpha=0.2, color="#2a2a4a")
    fig.tight_layout()

    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor="#1a1a2e")
    buf.seek(0)
    return buf.read()


def make_rare_chart(rare_list: list) -> bytes:
    names = [a["name"][:28] for a in rare_list[:10]]
    values = [a["percent"] for a in rare_list[:10]]

    fig = Figure(figsize=(8, 4.5), dpi=100, facecolor="#1a1a2e")
    ax = fig.add_subplot(111, facecolor="#1a1a2e")
    bars = ax.barh(names, values, color="#e74c3c")
    ax.invert_yaxis()
    ax.set_xlabel("% игроков получили", color="#ffffff")
    ax.set_title("Самые редкие достижения", color="#ffffff")
    for b, v in zip(bars, values):
        ax.text(b.get_width() + 0.05,
                b.get_y() + b.get_height() / 2,
                f"{v:.2f}%", va="center", color="#ffffff", fontsize=9)
    ax.tick_params(colors="#ffffff")
    for spine in ax.spines.values():
        spine.set_color("#2a2a4a")
    ax.grid(True, alpha=0.2, color="#2a2a4a")
    fig.tight_layout()

    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor="#1a1a2e")
    buf.seek(0)
    return buf.read()


def _get_font(size, bold=False):
    candidates = [
        "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf",
        "arialbd.ttf" if bold else "arial.ttf",
        "arial.ttf",
    ]
    for name in candidates:
        try:
            return ImageFont.truetype(name, size)
        except Exception:
            continue
    return ImageFont.load_default()


def make_wrapped_card(profile: dict, games: list, stats: dict) -> bytes:
    W, H = 900, 1200
    img = Image.new("RGB", (W, H), "#0f0f1e")
    draw = ImageDraw.Draw(img)

    for y in range(H):
        t = y / H
        r = int(15 + 20 * t)
        g = int(15 + 5 * t)
        b = int(30 + 30 * t)
        draw.line([(0, y), (W, y)], fill=(r, g, b))

    font_title = _get_font(72, bold=True)
    font_h1 = _get_font(42, bold=True)
    font_h2 = _get_font(32, bold=True)
    font_body = _get_font(26)
    font_small = _get_font(22)

    draw.text((50, 50), "STEAM", fill="#e94560", font=font_title)
    draw.text((50, 130), "WRAPPED", fill="#ffffff", font=font_title)

    draw.text((50, 240), profile.get("personaname", "—")[:30],
              fill="#ffffff", font=font_h1)
    draw.text((50, 300), f"SteamID: {profile.get('steamid', '—')}",
              fill="#a0a0b0", font=font_small)

    if stats.get("vac_banned"):
        vac_text = "⚠️ VAC-БАН: ЕСТЬ"
        vac_color = "#e74c3c"
    else:
        vac_text = "✅ VAC: НЕТ"
        vac_color = "#2ecc71"
    draw.text((50, 340), vac_text, fill=vac_color, font=font_small)

    draw.line([(50, 400), (W - 50, 400)], fill="#2a2a4a", width=2)

    y = 430
    stats_items = [
        ("🎮 Игр в библиотеке", f"{stats.get('game_count', 0)}"),
        ("🏆 Всего достижений", f"{stats.get('total_achievements', 0)}"),
        ("💎 Платин (100%)", f"{stats.get('platinums', 0)}"),
        ("⏱️ Всего часов", f"{stats.get('total_hours', 0):,.0f}"),
        ("🔥 За 2 недели", f"{stats.get('hours_2weeks', 0)} ч"),
        ("💰 Стоимость", f"{stats.get('total_kzt', 0):,.0f} ₸"),
        ("💳 В рублях", f"{stats.get('total_rub', 0):,.0f} ₽"),
    ]
    for label, value in stats_items:
        draw.text((50, y), label, fill="#a0a0b0", font=font_body)
        draw.text((W - 60 - len(value) * 16, y), value, fill="#e94560", font=font_h2)
        y += 55

    y += 20
    draw.line([(50, y), (W - 50, y)], fill="#2a2a4a", width=2)
    y += 30

    draw.text((50, y), "🎯 ТОП-5 ИГР", fill="#f39c12", font=font_h2)
    y += 55

    top5 = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:5]
    for i, g in enumerate(top5, 1):
        name = (g.get("name") or "—")[:38]
        hours = round(g.get("playtime_forever", 0) / 60, 1)
        draw.text((70, y), f"{i}. {name}", fill="#ffffff", font=font_body)
        draw.text((W - 160, y), f"{hours} ч", fill="#2ecc71", font=font_body)
        y += 42

    draw.text((50, H - 70), "🎮 Steam Stats", fill="#e94560", font=font_small)
    draw.text((W - 320, H - 70), datetime.now().strftime("%d.%m.%Y"),
              fill="#a0a0b0", font=font_small)

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)
    return buf.read()


def split_text(text: str, limit: int = 3800):
    if len(text) <= limit:
        return [text]
    chunks = []
    current = ""
    for line in text.split("\n"):
        if len(current) + len(line) + 1 > limit:
            chunks.append(current)
            current = line
        else:
            current += ("\n" if current else "") + line
    if current:
        chunks.append(current)
    return chunks


def action_keyboard(steam_id: str, has_history: bool = False) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="🎮 Игры", callback_data=f"games:{steam_id}"),
            InlineKeyboardButton(text="📊 Отчёт", callback_data=f"report:{steam_id}"),
        ],
        [
            InlineKeyboardButton(text="👥 Друзья", callback_data=f"friends:{steam_id}"),
            InlineKeyboardButton(text="🟢 Онлайн", callback_data=f"online:{steam_id}"),
        ],
        [
            InlineKeyboardButton(text="🎒 Инвентарь", callback_data=f"inventory:{steam_id}"),
            InlineKeyboardButton(text="🎨 Wrapped", callback_data=f"wrapped:{steam_id}"),
        ],
    ]
    if has_history:
        rows.append([
            InlineKeyboardButton(text="🕘 История профилей", callback_data="history"),
        ])
    rows.append([
        InlineKeyboardButton(text="🌐 Открыть в Steam",
                              url=f"https://steamcommunity.com/profiles/{steam_id}"),
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


# ============================================================
# ОСНОВНЫЕ ФУНКЦИИ (вызываются из команд и callback)
# ============================================================
async def do_steam(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ Анализирую профиль...")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)

        with ThreadPoolExecutor(max_workers=4) as ex:
            f_profile = ex.submit(api.get_player_summary, steam_id)
            f_bans = ex.submit(api.get_player_bans, steam_id)
            f_games = ex.submit(api.get_owned_games, steam_id)
            f_friends = ex.submit(api.get_friend_list, steam_id)

            profile = f_profile.result()
            bans = f_bans.result()
            games, game_count = f_games.result()
            friends = f_friends.result()

        nickname = profile.get("personaname", "—")
        add_to_history(user_id, steam_id, nickname)

        hours_2weeks = round(sum(g.get("playtime_2weeks", 0) for g in games) / 60, 1)
        total_hours = round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1)

        vac = "❌ <b>ЕСТЬ</b>" if bans.get("VACBanned") else "✅ Нет"
        if bans.get("NumberOfVACBans", 0) > 0:
            vac += f" ({bans['NumberOfVACBans']} шт.)"

        text = (
            f"🎮 <b>{nickname}</b>\n"
            f"🆔 <code>{steam_id}</code>\n"
            f"🌍 Страна: {profile.get('loccountrycode', '—')}\n\n"
            f"🎮 Игр: <b>{game_count}</b>\n"
            f"👥 Друзей: <b>{len(friends)}</b>\n"
            f"⏱️ Всего часов: <b>{total_hours}</b>\n"
            f"⏱️ За 2 недели: <b>{hours_2weeks} ч</b>\n"
            f"⚠️ VAC-бан: {vac}\n\n"
            f"👇 <b>Выбери, что показать:</b>"
        )

        has_hist = len(user_history.get(user_id, [])) > 1
        await status.edit_text(text,
            reply_markup=action_keyboard(steam_id, has_hist))

    except Exception as e:
        log.exception("steam lookup error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_games(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ Загружаю игры...")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            await status.edit_text("❌ Библиотека пуста или скрыта.")
            return

        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:10]
        text = f"🎮 <b>Топ-10 игр</b> (всего: {count})\n\n"
        for i, g in enumerate(top, 1):
            h = round(g.get("playtime_forever", 0) / 60, 1)
            text += f"{i}. {g.get('name', '?')} — <b>{h} ч</b>\n"

        await status.edit_text(text)
        png = await asyncio.to_thread(make_games_chart, games)
        photo = BufferedInputFile(png, filename="games.png")
        await message.answer_photo(photo, caption="📊 Топ игр по времени")

    except Exception as e:
        log.exception("games error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_friends(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ Загружаю друзей...")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)
        friends = await asyncio.to_thread(api.get_friend_list, steam_id)

        if not friends:
            await status.edit_text("❌ Список друзей пуст или скрыт.")
            return

        total = len(friends)
        ids = [f["steamid"] for f in friends[:100]]
        profiles = await asyncio.to_thread(api.get_friend_summaries, ids)

        state_map = {
            0: "Не в сети", 1: "В сети", 2: "Занят", 3: "Отошёл",
            4: "Спит", 5: "Хочет обменяться", 6: "Хочет играть"
        }

        online = []
        offline = []
        for p in profiles:
            name = p.get("personaname", "—")
            state = state_map.get(p.get("personastate", 0), "—")
            game = p.get("gameextrainfo", "")
            entry = {"name": name, "state": state, "game": game}
            if state == "В сети" or game:
                online.append(entry)
            else:
                offline.append(entry)

        text = f"👥 <b>Друзья</b>\nВсего: <b>{total}</b>"
        if total > 100:
            text += f" (загружено {len(profiles)})"
        text += f"\n🟢 В сети: <b>{len(online)}</b>"
        text += f"\n⚫ Не в сети: <b>{len(offline)}</b>\n"
        text += divider() + "\n\n"

        if online:
            text += "🟢 <b>Сейчас онлайн:</b>\n"
            for f in online[:30]:
                line = f"• {f['name']}"
                if f['game']:
                    line += f" — 🎮 {f['game']}"
                text += line + "\n"
            if len(online) > 30:
                text += f"...и ещё {len(online) - 30}\n"
            text += "\n"

        if offline:
            text += "⚫ <b>Не в сети:</b>\n"
            for f in offline[:30]:
                text += f"• {f['name']}\n"
            if len(offline) > 30:
                text += f"...и ещё {len(offline) - 30}\n"

        chunks = split_text(text, limit=3800)
        try:
            await status.delete()
        except Exception:
            pass
        for chunk in chunks:
            await message.answer(chunk)
            await asyncio.sleep(0.5)

    except Exception as e:
        log.exception("friends error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_online(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ Проверяю, кто онлайн...")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)
        friends = await asyncio.to_thread(api.get_friend_list, steam_id)

        if not friends:
            await status.edit_text("❌ Друзья скрыты.")
            return

        ids = [f["steamid"] for f in friends[:100]]
        profiles = await asyncio.to_thread(api.get_friend_summaries, ids)

        playing = []
        online_idle = []

        for p in profiles:
            name = p.get("personaname", "—")
            game = p.get("gameextrainfo", "")
            state = p.get("personastate", 0)
            if game:
                playing.append({"name": name, "game": game})
            elif state == 1:
                online_idle.append({"name": name})

        if not playing and not online_idle:
            await status.edit_text("😴 <b>Никто из друзей сейчас не в сети.</b>")
            return

        text = "🟢 <b>СЕЙЧАС ОНЛАЙН</b>\n"
        text += divider() + "\n\n"

        if playing:
            text += f"🎮 <b>Играют ({len(playing)}):</b>\n\n"
            for f in playing[:30]:
                text += f"• <b>{f['name']}</b>\n"
                text += f"   🎯 {f['game']}\n\n"
            if len(playing) > 30:
                text += f"...и ещё {len(playing) - 30}\n"

        if online_idle:
            text += f"\n💤 <b>Просто онлайн ({len(online_idle)}):</b>\n"
            for f in online_idle[:20]:
                text += f"• {f['name']}\n"
            if len(online_idle) > 20:
                text += f"...и ещё {len(online_idle) - 20}\n"

        chunks = split_text(text, limit=3800)
        try:
            await status.delete()
        except Exception:
            pass
        for chunk in chunks:
            await message.answer(chunk)
            await asyncio.sleep(0.5)

    except Exception as e:
        log.exception("online error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_inventory(message: Message, raw: str, user_id: int):
    status = await message.answer(
        f"⏳ Загружаю инвентарь CS2...\n\n"
        f"Проверю цены топ-{MAX_INVENTORY_TO_PRICE} предметов — 1–2 мин."
    )
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)
        items = await asyncio.to_thread(api.get_cs2_inventory, steam_id, 730, 2)

        if not items:
            await status.edit_text(
                "❌ Инвентарь CS2 пуст или скрыт.\n\n"
                "Проверь: Профиль → Приватность → Инвентарь = Открыто"
            )
            return

        total_count = sum(i["amount"] for i in items)

        def importance(item):
            name = item["name"].lower()
            score = 0
            if "★" in item["name"] or "knife" in name:
                score += 100
            if "stattrak" in name:
                score += 50
            if "gloves" in name:
                score += 80
            if "awp" in name or "ak-47" in name or "m4a" in name:
                score += 20
            return -score

        items_sorted = sorted(items, key=importance)
        unique_names = []
        seen = set()
        for it in items_sorted:
            if it["name"] not in seen:
                seen.add(it["name"])
                unique_names.append(it)
                if len(unique_names) >= MAX_INVENTORY_TO_PRICE:
                    break

        await status.edit_text(
            f"💰 Найдено {total_count} предметов. "
            f"Проверяю цены {len(unique_names)} уникальных..."
        )

        prices = {}

        def fetch_price(it):
            price_rub, currency = api.get_market_price(it["name"], appid=730, currency=5)
            time.sleep(MARKET_DELAY)
            return it["name"], price_rub, it["amount"]

        with ThreadPoolExecutor(max_workers=2) as ex:
            futures = [ex.submit(fetch_price, it) for it in unique_names]
            done = 0
            for fut in as_completed(futures):
                try:
                    name, price_rub, amount = fut.result()
                except Exception:
                    continue
                prices[name] = (price_rub, amount)
                done += 1
                if done % 5 == 0:
                    try:
                        await status.edit_text(
                            f"💰 Проверено {done}/{len(unique_names)}..."
                        )
                    except Exception:
                        pass

        kzt_rate = await asyncio.to_thread(get_rub_to_kzt)

        total_rub = 0.0
        priced_items = []
        for name, (price, amount) in prices.items():
            if price > 0:
                total_rub += price * amount
                priced_items.append({
                    "name": name, "price_rub": price, "amount": amount,
                })

        priced_items.sort(key=lambda x: x["price_rub"] * x["amount"], reverse=True)
        total_kzt = total_rub * kzt_rate

        lines = [
            "🎒 <b>ИНВЕНТАРЬ CS2</b>",
            divider(),
            f"📦 Всего предметов: <b>{total_count}</b>",
            f"💎 Уникальных: <b>{len(items)}</b>",
            f"💰 Проверено на цену: <b>{len(prices)}</b>",
            "",
            f"💵 Стоимость: <b>{total_kzt:,.0f} ₸</b>",
            f"💳 В рублях: <b>{total_rub:,.0f} ₽</b>",
            f"💱 Курс: 1 ₽ = {kzt_rate:.2f} ₸",
            "",
            divider(),
            "🔥 <b>ТОП-15 САМЫХ ДОРОГИХ:</b>",
            divider(),
        ]

        for i, it in enumerate(priced_items[:15], 1):
            price_total = it["price_rub"] * it["amount"]
            lines.append(f"{i}. {it['name'][:45]}")
            if it["amount"] > 1:
                lines.append(f"   x{it['amount']} • {price_total:.0f} ₽")
            else:
                lines.append(f"   {price_total:.0f} ₽")
            lines.append("")

        if not priced_items:
            lines.append("Цены получить не удалось (Steam Market недоступен)")

        chunks = split_text("\n".join(lines), limit=3800)
        try:
            await status.delete()
        except Exception:
            pass
        for chunk in chunks:
            await message.answer(chunk)
            await asyncio.sleep(0.5)

    except Exception as e:
        log.exception("inventory error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_wrapped(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ Собираю данные для карточки...\n\n2–4 минуты.")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)

        profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            await status.edit_text("❌ Библиотека пуста или скрыта.")
            return

        games_with_appid = [g for g in games if g.get("appid")]
        kzt_to_rub = await asyncio.to_thread(get_kzt_to_rub)

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60

        await status.edit_text("🎯 Считаю достижения и платины...")
        top_games = sorted(games_with_appid,
                            key=lambda g: g.get("playtime_forever", 0),
                            reverse=True)[:50]

        platinums = 0
        total_achievements = 0

        def scan(g):
            appid = g["appid"]
            try:
                achs = api.get_player_achievements(steam_id, appid)
                if not achs:
                    return 0, False
                total = len(achs)
                achieved = sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                return achieved, (total > 0 and achieved == total)
            except Exception:
                return 0, False

        with ThreadPoolExecutor(max_workers=5) as ex:
            for result in ex.map(scan, top_games):
                ach, is_plat = result
                total_achievements += ach
                if is_plat:
                    platinums += 1

        await status.edit_text("💰 Считаю стоимость топ-50 игр...")
        top_for_prices = top_games[:50]

        def price_worker(g):
            try:
                price, is_free, has_data = api.get_app_details_full(g["appid"], REGION)
                time.sleep(PRICE_DELAY)
                return price
            except Exception:
                return 0.0

        total_kzt = 0.0
        with ThreadPoolExecutor(max_workers=3) as ex:
            for p in ex.map(price_worker, top_for_prices):
                total_kzt += p

        total_rub = total_kzt * kzt_to_rub

        stats = {
            "game_count": game_count,
            "total_achievements": total_achievements,
            "platinums": platinums,
            "total_hours": total_hours,
            "hours_2weeks": round(hours_2weeks, 1),
            "total_kzt": total_kzt,
            "total_rub": total_rub,
            "vac_banned": bans.get("VACBanned", False),
        }

        profile["steamid"] = steam_id

        await status.edit_text("🎨 Рисую карточку...")
        png = await asyncio.to_thread(make_wrapped_card, profile, games, stats)

        photo = BufferedInputFile(png, filename="wrapped.png")

        caption = (
            f"🎮 <b>Steam Wrapped</b>\n\n"
            f"👤 {profile.get('personaname', '—')}\n"
            f"🎯 Игр: <b>{game_count}</b> • "
            f"🏆 Ачивок: <b>{total_achievements}</b> • "
            f"💎 Платин: <b>{platinums}</b>\n"
            f"⏱️ Всего часов: <b>{total_hours:,.0f}</b>\n"
            f"💰 Стоимость: <b>{total_kzt:,.0f} ₸</b> / <b>{total_rub:,.0f} ₽</b>"
        )

        try:
            await status.delete()
        except Exception:
            pass

        await message.answer_photo(photo, caption=caption)

    except Exception as e:
        log.exception("wrapped error")
        await status.edit_text(f"❌ Ошибка: {e}")


async def do_report(message: Message, raw: str, user_id: int):
    status = await message.answer("⏳ <b>Запускаю полный отчёт...</b>\n\n3–5 минут.")
    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)

        profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        if not games:
            await status.edit_text("❌ Библиотека пуста или скрыта.")
            return

        games_with_appid = [g for g in games if g.get("appid")]
        kzt_to_rub = await asyncio.to_thread(get_kzt_to_rub)

        stats = {
            "total_kzt": 0.0, "priced_count": 0, "free_count": 0,
            "unavailable_count": 0, "checked_prices": 0,
            "total_achievements": 0, "platinum_games": [],
            "rare_achievements": [], "done_achievements": 0,
            "prices_checked_for": 0,
        }

        top_by_time = sorted(games_with_appid,
                              key=lambda g: g.get("playtime_forever", 0),
                              reverse=True)
        games_for_prices = top_by_time[:MAX_GAMES_FOR_PRICES]
        stats["prices_checked_for"] = len(games_for_prices)

        def price_worker(g):
            try:
                price, is_free, has_data = api.get_app_details_full(g["appid"], REGION)
                time.sleep(PRICE_DELAY)
                if is_free:
                    return "free", 0
                if price > 0:
                    return "paid", price
                if has_data:
                    return "unavailable", 0
                return "error", 0
            except Exception:
                return "error", 0

        def load_prices():
            with ThreadPoolExecutor(max_workers=PRICE_WORKERS) as ex:
                for fut in as_completed([ex.submit(price_worker, g) for g in games_for_prices]):
                    try:
                        kind, pk = fut.result()
                    except Exception:
                        continue
                    stats["checked_prices"] += 1
                    if kind == "paid":
                        stats["total_kzt"] += pk
                        stats["priced_count"] += 1
                    elif kind == "free":
                        stats["free_count"] += 1
                    elif kind == "unavailable":
                        stats["unavailable_count"] += 1

        def process_ach(g):
            appid = g["appid"]
            try:
                achs = api.get_player_achievements(steam_id, appid)
                if not achs:
                    return None
                total = len(achs)
                achieved_list = [a for a in achs if a.get("achieved") in (1, True, "1")]
                achieved = len(achieved_list)
                percs = {}
                try:
                    pl = api.get_global_achievement_percentages(appid)
                    percs = {p.get("name", ""): p.get("percent", 100.0) for p in pl}
                except Exception:
                    pass
                game_rare = [{
                    "game": g.get("name", "—"),
                    "name": a.get("name") or a.get("apiname", ""),
                    "percent": float(percs.get(a.get("apiname", ""), 100.0)),
                } for a in achieved_list]
                return {
                    "name": g.get("name", "—"),
                    "total": total, "achieved": achieved,
                    "is_platinum": (total > 0 and achieved == total),
                    "rare": game_rare,
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                }
            except Exception:
                return None

        def load_ach():
            played = [g for g in games_with_appid if g.get("playtime_forever", 0) >= 1]
            played = sorted(played, key=lambda g: g.get("playtime_forever", 0),
                             reverse=True)[:MAX_GAMES_TO_SCAN]
            with ThreadPoolExecutor(max_workers=ACH_WORKERS) as ex:
                for fut in as_completed([ex.submit(process_ach, g) for g in played]):
                    try:
                        r = fut.result()
                    except Exception:
                        r = None
                    stats["done_achievements"] += 1
                    if r:
                        stats["total_achievements"] += r["achieved"]
                        if r["is_platinum"]:
                            stats["platinum_games"].append({
                                "name": r["name"], "achieved": r["achieved"],
                                "total": r["total"], "hours": r["hours"],
                            })
                        stats["rare_achievements"].extend(r["rare"])

        loop = asyncio.get_event_loop()
        start = time.time()

        pt = loop.run_in_executor(None, load_prices)
        while not pt.done():
            el = int(time.time() - start)
            try:
                await status.edit_text(
                    f"⏳ <b>Этап 1/2: цены</b>\n\n"
                    f"💰 {stats['checked_prices']}/{stats['prices_checked_for']}\n"
                    f"⏱️ {el} сек."
                )
            except Exception:
                pass
            await asyncio.sleep(10)
        await pt

        at = loop.run_in_executor(None, load_ach)
        while not at.done():
            el = int(time.time() - start)
            try:
                await status.edit_text(
                    f"⏳ <b>Этап 2/2: достижения</b>\n\n"
                    f"🏆 {stats['done_achievements']}/{MAX_GAMES_TO_SCAN}\n"
                    f"💎 Платин: {len(stats['platinum_games'])}\n"
                    f"⏱️ {el} сек."
                )
            except Exception:
                pass
            await asyncio.sleep(10)
        await at

        stats["rare_achievements"].sort(key=lambda x: x["percent"])
        top_rare = stats["rare_achievements"][:5]
        stats["platinum_games"].sort(key=lambda x: x["hours"], reverse=True)

        total_rub = stats["total_kzt"] * kzt_to_rub

        lines = [
            "📊 <b>ПОЛНЫЙ ОТЧЁТ STEAM</b>",
            divider(),
            f"🎮 {profile.get('personaname', '—')}",
            f"🆔 <code>{steam_id}</code>",
            "",
            f"🏆 Достижений: <b>{stats['total_achievements']}</b>",
            f"💰 Цен найдено: <b>{stats['priced_count']}</b> из {stats['prices_checked_for']}",
            f"🆓 Бесплатных: {stats['free_count']}",
            f"❓ Без цены: {stats['unavailable_count']}",
            "",
            f"💵 Стоимость: <b>{stats['total_kzt']:,.0f} ₸</b>",
            f"💳 В рублях: <b>{total_rub:,.0f} ₽</b>",
            f"💱 Курс: 1 ₸ = {kzt_to_rub:.4f} ₽",
            "",
            divider(),
            f"🌟 <b>ПЛАТИНЫ: {len(stats['platinum_games'])}</b>",
            divider(),
        ]

        if stats["platinum_games"]:
            for i, p in enumerate(stats["platinum_games"][:30], 1):
                lines.append(f"✅ {i}. {p['name']} ({p['achieved']}/{p['total']})")
        else:
            lines.append("Пока нет ни одной платины 🤷")

        lines += ["", divider(), "🔥 <b>ТОП-5 РЕДКИХ АЧИВОК</b>", divider()]

        if top_rare:
            for i, a in enumerate(top_rare, 1):
                lines.append(f"{i}. [{a['game']}] {a['name']}")
                lines.append(f"   ⭐ У {a['percent']:.2f}% игроков")
        else:
            lines.append("Не найдено.")

        chunks = split_text("\n".join(lines), limit=3800)
        try:
            await status.delete()
        except Exception:
            pass
        for chunk in chunks:
            await message.answer(chunk)
            await asyncio.sleep(0.5)

        if top_rare and len(top_rare) >= 3:
            try:
                png = await asyncio.to_thread(make_rare_chart, stats["rare_achievements"][:10])
                photo = BufferedInputFile(png, filename="rare.png")
                await message.answer_photo(photo, caption="📈 Топ редких ачивок")
            except Exception as e:
                log.error(f"Chart error: {e}")

    except Exception as e:
        log.exception("report error")
        try:
            await status.edit_text(f"❌ Ошибка: {e}")
        except Exception:
            pass


async def do_compare(message: Message, raw1: str, raw2: str, user_id: int):
    status = await message.answer("⏳ Сравниваю...")
    try:
        id1 = await asyncio.to_thread(resolve_id, raw1)
        id2 = await asyncio.to_thread(resolve_id, raw2)

        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(lambda: (
                api.get_player_summary(id1), api.get_player_bans(id1),
                api.get_owned_games(id1)))
            f2 = ex.submit(lambda: (
                api.get_player_summary(id2), api.get_player_bans(id2),
                api.get_owned_games(id2)))
            p1, b1, (g1, c1) = f1.result()
            p2, b2, (g2, c2) = f2.result()

        h1 = round(sum(g.get("playtime_forever", 0) for g in g1) / 60, 1)
        h2 = round(sum(g.get("playtime_forever", 0) for g in g2) / 60, 1)

        wg = (p1.get("personaname") if c1 > c2
              else p2.get("personaname") if c2 > c1 else "Ничья")
        wh = (p1.get("personaname") if h1 > h2
              else p2.get("personaname") if h2 > h1 else "Ничья")

        text = (
            f"⚖️ <b>Сравнение</b>\n\n"
            f"<b>{p1.get('personaname', '—')}</b>\n"
            f"  🎮 Игр: {c1}\n  ⏱️ Часов: {h1}\n"
            f"  ⚠️ VAC: {'❌' if b1.get('VACBanned') else '✅'}\n\n"
            f"<b>{p2.get('personaname', '—')}</b>\n"
            f"  🎮 Игр: {c2}\n  ⏱️ Часов: {h2}\n"
            f"  ⚠️ VAC: {'❌' if b2.get('VACBanned') else '✅'}\n\n"
            f"🏆 По играм: <b>{wg}</b>\n"
            f"⏱️ По часам: <b>{wh}</b>"
        )
        await status.edit_text(text)

    except Exception as e:
        log.exception("compare error")
        await status.edit_text(f"❌ Ошибка: {e}")


# ============================================================
# КОМАНДЫ
# ============================================================
@dp.message(CommandStart())
async def cmd_start(message: Message):
    await message.answer(
        "👋 Привет! Я <b>Steam Stats</b>.\n\n"
        "🚀 <b>Кидай ссылку или SteamID</b> — покажу меню действий.\n\n"
        "📖 /help — все команды\n"
        "🕘 /history — последние профили"
    )


@dp.message(Command("help"))
async def cmd_help(message: Message):
    await message.answer(
        "📖 <b>Steam Stats — команды</b>\n\n"
        "🔗 <b>Кидай ссылку или SteamID без команды</b> — "
        "покажу профиль и меню действий\n\n"
        "<b>Команды:</b>\n"
        "/steam &lt;ID&gt; — карточка профиля\n"
        "/games &lt;ID&gt; — топ-10 игр + график\n"
        "/report &lt;ID&gt; — полный отчёт (3–5 мин)\n"
        "/friends &lt;ID&gt; — список друзей\n"
        "/online &lt;ID&gt; — кто сейчас играет\n"
        "/inventory &lt;ID&gt; — инвентарь CS2\n"
        "/wrapped &lt;ID&gt; — PNG-карточка итогов\n"
        "/compare &lt;ID1&gt; &lt;ID2&gt; — сравнить профили\n"
        "/history — последние профили\n\n"
        "💡 Команды без ID используют последний профиль."
    )


@dp.message(Command("history"))
async def cmd_history(message: Message):
    hist = user_history.get(message.from_user.id, [])
    if not hist:
        await message.answer("📭 История пуста. Кидай ссылку или SteamID.")
        return

    rows = []
    for sid, name in hist:
        label = f"🎮 {name[:25]}"
        rows.append([InlineKeyboardButton(text=label, callback_data=f"pick:{sid}")])
    rows.append([InlineKeyboardButton(text="❌ Очистить", callback_data="hist_clear")])

    await message.answer(
        f"🕘 <b>Последние профили ({len(hist)})</b>\n\nВыбери один:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows)
    )


@dp.message(Command("steam"))
async def cmd_steam(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        uid = last_ids.get(message.from_user.id)
        if uid:
            await do_steam(message, uid, message.from_user.id)
        else:
            await message.answer(
                "💡 Просто кидай ссылку или SteamID.\n"
                "Пример: <code>76561199266533112</code>"
            )
        return
    await do_steam(message, parts[1].strip(), message.from_user.id)


@dp.message(Command("games"))
async def cmd_games(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/games 76561198000000000</code>")
        return
    await do_games(message, raw, message.from_user.id)


@dp.message(Command("friends"))
async def cmd_friends(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/friends 76561198000000000</code>")
        return
    await do_friends(message, raw, message.from_user.id)


@dp.message(Command("online"))
async def cmd_online(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/online 76561198000000000</code>")
        return
    await do_online(message, raw, message.from_user.id)


@dp.message(Command("inventory"))
async def cmd_inventory(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/inventory 76561198000000000</code>")
        return
    await do_inventory(message, raw, message.from_user.id)


@dp.message(Command("wrapped"))
async def cmd_wrapped(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/wrapped 76561198000000000</code>")
        return
    await do_wrapped(message, raw, message.from_user.id)


@dp.message(Command("report"))
async def cmd_report(message: Message):
    parts = message.text.split(maxsplit=1)
    raw = parts[1].strip() if len(parts) > 1 else last_ids.get(message.from_user.id)
    if not raw:
        await message.answer("❌ Пример: <code>/report 76561198000000000</code>")
        return
    await do_report(message, raw, message.from_user.id)


@dp.message(Command("compare"))
async def cmd_compare(message: Message):
    parts = message.text.split(maxsplit=2)
    if len(parts) < 3:
        await message.answer(
            "❌ Пример: <code>/compare 76561198000000000 76561198000000001</code>"
        )
        return
    await do_compare(message, parts[1].strip(), parts[2].strip(), message.from_user.id)


# ============================================================
# CALLBACK-КНОПКИ (исправлено)
# ============================================================
@dp.callback_query(F.data.startswith("games:"))
async def cb_games(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Загружаю игры...")
    await do_games(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data.startswith("report:"))
async def cb_report(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Запускаю отчёт...")
    await do_report(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data.startswith("friends:"))
async def cb_friends(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Загружаю друзей...")
    await do_friends(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data.startswith("online:"))
async def cb_online(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Проверяю...")
    await do_online(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data.startswith("inventory:"))
async def cb_inventory(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Загружаю инвентарь...")
    await do_inventory(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data.startswith("wrapped:"))
async def cb_wrapped(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Собираю карточку...")
    await do_wrapped(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data == "history")
async def cb_history(call: CallbackQuery):
    await call.answer()
    hist = user_history.get(call.from_user.id, [])
    if not hist:
        await call.message.answer("📭 История пуста.")
        return
    rows = []
    for sid, name in hist:
        label = f"🎮 {name[:25]}"
        rows.append([InlineKeyboardButton(text=label, callback_data=f"pick:{sid}")])
    rows.append([InlineKeyboardButton(text="❌ Очистить", callback_data="hist_clear")])
    await call.message.answer(
        f"🕘 <b>Последние профили ({len(hist)})</b>\n\nВыбери:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows)
    )


@dp.callback_query(F.data.startswith("pick:"))
async def cb_pick(call: CallbackQuery):
    steam_id = call.data.split(":", 1)[1]
    await call.answer("Загружаю профиль...")
    await do_steam(call.message, steam_id, call.from_user.id)


@dp.callback_query(F.data == "hist_clear")
async def cb_hist_clear(call: CallbackQuery):
    user_history[call.from_user.id] = []
    await call.answer("История очищена")
    try:
        await call.message.delete()
    except Exception:
        pass


# ============================================================
# АВТООБРАБОТКА
# ============================================================
@dp.message(F.text.regexp(r"^(https?://)?(www\.)?steamcommunity\.com/(id|profiles)/\S+"))
async def auto_steam_link(message: Message):
    await do_steam(message, message.text.strip(), message.from_user.id)


@dp.message(F.text.regexp(r"^\d{17}$"))
async def auto_steam_id(message: Message):
    await do_steam(message, message.text.strip(), message.from_user.id)


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    log.info("Бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
