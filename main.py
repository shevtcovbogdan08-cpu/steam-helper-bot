"""
Steam Helper Bot — Telegram-бот для статистики Steam-профилей.
Команды: /start, /steam, /games, /report, /friends, /compare
"""

import asyncio
import logging
import io
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

from aiogram import Bot, Dispatcher
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, BufferedInputFile, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.client.default import DefaultBotProperties

import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure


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
ACH_WORKERS = 5
PRICE_WORKERS = 3
PRICE_DELAY = 0.4


# ============================================================
# STEAM API
# ============================================================
class SteamAPI:
    BASE = "https://api.steampowered.com"
    STORE = "https://store.steampowered.com/api"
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
            r = requests.get(
                url,
                params={"appids": appid, "cc": cc},
                headers=self.HEADERS,
                timeout=15,
            )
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


def divider() -> str:
    return "▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬▬"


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


# ============================================================
# КОМАНДЫ
# ============================================================
@dp.message(CommandStart())
async def cmd_start(message: Message):
    await message.answer(
        "🎮 <b>Steam Helper Bot</b>\n\n"
        "Показываю статистику Steam-профилей.\n\n"
        "<b>Команды:</b>\n"
        "/steam &lt;SteamID или ссылка&gt; — карточка профиля\n"
        "/games &lt;SteamID&gt; — топ-10 игр + график\n"
        "/report &lt;SteamID&gt; — полный отчёт (стоимость, платины, редкие)\n"
        "/friends &lt;SteamID&gt; — список друзей с онлайн-статусом\n"
        "/compare &lt;ID1&gt; &lt;ID2&gt; — сравнить два профиля\n"
        "/help — эта справка\n\n"
        "Пример:\n"
        "<code>/report 76561198000000000</code>\n\n"
        "⚠️ Полный отчёт может занять 3–5 минут."
    )


@dp.message(Command("help"))
async def cmd_help(message: Message):
    await cmd_start(message)


@dp.message(Command("steam"))
async def cmd_steam(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("❌ Укажи SteamID или ссылку.\n"
                              "Пример: <code>/steam 76561198000000000</code>")
        return

    raw = parts[1].strip()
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

        hours_2weeks = round(sum(g.get("playtime_2weeks", 0) for g in games) / 60, 1)
        total_hours = round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1)

        vac = "❌ <b>ЕСТЬ</b>" if bans.get("VACBanned") else "✅ Нет"
        if bans.get("NumberOfVACBans", 0) > 0:
            vac += f" ({bans['NumberOfVACBans']} шт.)"

        text = (
            f"🎮 <b>{profile.get('personaname', '—')}</b>\n"
            f"🆔 <code>{steam_id}</code>\n"
            f"🌍 Страна: {profile.get('loccountrycode', '—')}\n\n"
            f"🎮 Игр: <b>{game_count}</b>\n"
            f"👥 Друзей: <b>{len(friends)}</b>\n"
            f"⏱️ Всего часов: <b>{total_hours}</b>\n"
            f"⏱️ За 2 недели: <b>{hours_2weeks} ч</b>\n"
            f"⚠️ VAC-бан: {vac}"
        )

        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(
                text="🌐 Открыть в Steam",
                url=f"https://steamcommunity.com/profiles/{steam_id}"
            )
        ]])

        await status.edit_text(text, reply_markup=kb)

    except Exception as e:
        log.exception("steam cmd error")
        await status.edit_text(f"❌ Ошибка: {e}")


@dp.message(Command("games"))
async def cmd_games(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("❌ Укажи SteamID.\nПример: <code>/games 76561198000000000</code>")
        return

    raw = parts[1].strip()
    status = await message.answer("⏳ Загружаю игры...")

    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            await status.edit_text("❌ Библиотека пуста или скрыта.")
            return

        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:10]
        text = f"🎮 <b>Топ-10 игр</b> (всего в библиотеке: {count})\n\n"
        for i, g in enumerate(top, 1):
            h = round(g.get("playtime_forever", 0) / 60, 1)
            text += f"{i}. {g.get('name', '?')} — <b>{h} ч</b>\n"

        await status.edit_text(text)

        png = await asyncio.to_thread(make_games_chart, games)
        photo = BufferedInputFile(png, filename="games.png")
        await message.answer_photo(photo, caption="📊 Топ игр по времени")

    except Exception as e:
        log.exception("games cmd error")
        await status.edit_text(f"❌ Ошибка: {e}")


# ------------------------------------------------------------
# /friends — список друзей с онлайн-статусом
# ------------------------------------------------------------
@dp.message(Command("friends"))
async def cmd_friends(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer("❌ Пример: <code>/friends 76561198000000000</code>")
        return

    raw = parts[1].strip()
    status = await message.answer("⏳ Загружаю друзей...")

    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)

        friends = await asyncio.to_thread(api.get_friend_list, steam_id)

        if not friends:
            await status.edit_text(
                "❌ Список друзей пуст или скрыт в настройках приватности Steam."
            )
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

        text = "👥 <b>Друзья</b>\n"
        text += f"Всего: <b>{total}</b>"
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
        log.exception("friends cmd error")
        await status.edit_text(f"❌ Ошибка: {e}")


# ------------------------------------------------------------
# /report
# ------------------------------------------------------------
@dp.message(Command("report"))
async def cmd_report(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer(
            "❌ Укажи SteamID.\n"
            "Пример: <code>/report 76561198000000000</code>\n\n"
            "⚠️ Отчёт может занять 3–5 минут."
        )
        return

    raw = parts[1].strip()
    status = await message.answer(
        "⏳ <b>Запускаю полный отчёт...</b>\n\n"
        f"• Цены: топ-{MAX_GAMES_FOR_PRICES} игр\n"
        f"• Достижения: до {MAX_GAMES_TO_SCAN} игр\n\n"
        "Это займёт 3–5 минут."
    )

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
            "total_kzt": 0.0,
            "priced_count": 0,
            "free_count": 0,
            "unavailable_count": 0,
            "checked_prices": 0,
            "total_achievements": 0,
            "platinum_games": [],
            "rare_achievements": [],
            "done_achievements": 0,
            "prices_checked_for": 0,
        }

        # ЭТАП 1: ЦЕНЫ — топ-100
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
                futures = [ex.submit(price_worker, g) for g in games_for_prices]
                for fut in as_completed(futures):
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

        # ЭТАП 2: ДОСТИЖЕНИЯ
        def process_achievements(g):
            appid = g["appid"]
            try:
                achs = api.get_player_achievements(steam_id, appid)
                if not achs:
                    return None

                total = len(achs)
                achieved_list = [a for a in achs if a.get("achieved") in (1, True, "1")]
                achieved = len(achieved_list)

                global_percents = {}
                try:
                    perc_list = api.get_global_achievement_percentages(appid)
                    global_percents = {p.get("name", ""): p.get("percent", 100.0)
                                       for p in perc_list}
                except Exception:
                    pass

                game_rare = []
                for a in achieved_list:
                    apiname = a.get("apiname", "")
                    p = float(global_percents.get(apiname, 100.0))
                    game_rare.append({
                        "game": g.get("name", "—"),
                        "name": a.get("name") or apiname,
                        "percent": p,
                    })

                is_platinum = (total > 0 and achieved == total)

                return {
                    "appid": appid,
                    "name": g.get("name", "—"),
                    "total": total,
                    "achieved": achieved,
                    "is_platinum": is_platinum,
                    "rare": game_rare,
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                }
            except Exception:
                return None

        def load_achievements():
            played = [g for g in games_with_appid if g.get("playtime_forever", 0) >= 1]
            played = sorted(played, key=lambda g: g.get("playtime_forever", 0), reverse=True)
            played = played[:MAX_GAMES_TO_SCAN]

            with ThreadPoolExecutor(max_workers=ACH_WORKERS) as ex:
                futures = [ex.submit(process_achievements, g) for g in played]
                for fut in as_completed(futures):
                    try:
                        result = fut.result()
                    except Exception:
                        result = None
                    stats["done_achievements"] += 1
                    if result:
                        stats["total_achievements"] += result["achieved"]
                        if result["is_platinum"]:
                            stats["platinum_games"].append({
                                "name": result["name"],
                                "achieved": result["achieved"],
                                "total": result["total"],
                                "hours": result["hours"],
                            })
                        stats["rare_achievements"].extend(result["rare"])

        loop = asyncio.get_event_loop()
        start_time = time.time()

        prices_task = loop.run_in_executor(None, load_prices)
        while not prices_task.done():
            elapsed = int(time.time() - start_time)
            try:
                await status.edit_text(
                    f"⏳ <b>Этап 1/2: цены</b>\n\n"
                    f"💰 Проверено: {stats['checked_prices']}/{stats['prices_checked_for']}\n"
                    f"⏱️ Прошло: {elapsed} сек."
                )
            except Exception:
                pass
            await asyncio.sleep(10)
        await prices_task

        achs_start = time.time()
        achs_task = loop.run_in_executor(None, load_achievements)
        while not achs_task.done():
            elapsed = int(time.time() - achs_start)
            try:
                await status.edit_text(
                    f"⏳ <b>Этап 2/2: достижения</b>\n\n"
                    f"🏆 Проверено: {stats['done_achievements']}/{MAX_GAMES_TO_SCAN}\n"
                    f"💎 Платин найдено: {len(stats['platinum_games'])}\n"
                    f"⏱️ Прошло: {elapsed} сек."
                )
            except Exception:
                pass
            await asyncio.sleep(10)
        await achs_task

        stats["rare_achievements"].sort(key=lambda x: x["percent"])
        top_rare = stats["rare_achievements"][:5]
        stats["platinum_games"].sort(key=lambda x: x["hours"], reverse=True)

        total_rub = stats["total_kzt"] * kzt_to_rub

        lines = []
        lines.append("📊 <b>ПОЛНЫЙ ОТЧЁТ STEAM</b>")
        lines.append(divider())
        lines.append(f"🎮 Профиль: <b>{profile.get('personaname', '—')}</b>")
        lines.append(f"🆔 <code>{steam_id}</code>")
        lines.append("")

        lines.append(f"🏆 Всего достижений: <b>{stats['total_achievements']}</b>")
        lines.append(f"💰 Цены проверены: <b>{stats['priced_count']}</b> из {stats['prices_checked_for']}")
        lines.append(f"🆓 Бесплатных: {stats['free_count']}")
        lines.append(f"❓ Без цены (DLC, софт): {stats['unavailable_count']}")
        lines.append("")

        lines.append(f"💵 Стоимость топ-{MAX_GAMES_FOR_PRICES}: <b>{stats['total_kzt']:,.0f} ₸</b>")
        lines.append(f"💳 В рублях: <b>{total_rub:,.0f} ₽</b>")
        lines.append(f"💱 Курс: 1 ₸ = {kzt_to_rub:.4f} ₽")
        lines.append(f"<i>Учтены топ-{MAX_GAMES_FOR_PRICES} игр по времени (~90% стоимости)</i>")

        lines.append("")
        lines.append(divider())
        lines.append(f"🌟 <b>ИДЕАЛЬНЫЕ ИГРЫ (100%): {len(stats['platinum_games'])}</b>")
        lines.append(divider())

        if stats["platinum_games"]:
            for i, p in enumerate(stats["platinum_games"][:30], 1):
                lines.append(f"✅ {i}. {p['name']} ({p['achieved']}/{p['total']})")
            if len(stats["platinum_games"]) > 30:
                lines.append(f"...и ещё {len(stats['platinum_games']) - 30}")
        else:
            lines.append("Пока нет ни одной платины 🤷")

        lines.append("")
        lines.append(divider())
        lines.append("🔥 <b>ТОП-5 САМЫХ РЕДКИХ АЧИВОК</b>")
        lines.append(divider())

        if top_rare:
            for i, a in enumerate(top_rare, 1):
                lines.append(f"{i}. [{a['game']}] {a['name']}")
                lines.append(f"   ⭐ У {a['percent']:.2f}% игроков")
                lines.append("")
        else:
            lines.append("Редких ачивок не найдено.")

        full_text = "\n".join(lines)
        chunks = split_text(full_text, limit=3800)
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
                await message.answer_photo(photo, caption="📈 Топ редких достижений")
            except Exception as e:
                log.error(f"Chart error: {e}")

    except Exception as e:
        log.exception("report cmd error")
        try:
            await status.edit_text(f"❌ Ошибка: {e}")
        except Exception:
            pass


# ------------------------------------------------------------
# /compare
# ------------------------------------------------------------
@dp.message(Command("compare"))
async def cmd_compare(message: Message):
    parts = message.text.split(maxsplit=2)
    if len(parts) < 3:
        await message.answer(
            "❌ Нужно два ID.\n"
            "Пример: <code>/compare 76561198000000000 76561198000000001</code>"
        )
        return

    raw1, raw2 = parts[1].strip(), parts[2].strip()
    status = await message.answer("⏳ Сравниваю два профиля...")

    try:
        id1 = await asyncio.to_thread(resolve_id, raw1)
        id2 = await asyncio.to_thread(resolve_id, raw2)

        with ThreadPoolExecutor(max_workers=2) as ex:
            f1 = ex.submit(lambda: (
                api.get_player_summary(id1),
                api.get_player_bans(id1),
                api.get_owned_games(id1),
            ))
            f2 = ex.submit(lambda: (
                api.get_player_summary(id2),
                api.get_player_bans(id2),
                api.get_owned_games(id2),
            ))
            p1, b1, (g1, c1) = f1.result()
            p2, b2, (g2, c2) = f2.result()

        h1 = round(sum(g.get("playtime_forever", 0) for g in g1) / 60, 1)
        h2 = round(sum(g.get("playtime_forever", 0) for g in g2) / 60, 1)

        winner_games = (p1.get("personaname") if c1 > c2
                        else p2.get("personaname") if c2 > c1 else "Ничья")
        winner_hours = (p1.get("personaname") if h1 > h2
                        else p2.get("personaname") if h2 > h1 else "Ничья")

        text = (
            f"⚖️ <b>Сравнение профилей</b>\n\n"
            f"<b>{p1.get('personaname', '—')}</b>\n"
            f"  🎮 Игр: {c1}\n"
            f"  ⏱️ Часов: {h1}\n"
            f"  ⚠️ VAC: {'❌' if b1.get('VACBanned') else '✅'}\n\n"
            f"<b>{p2.get('personaname', '—')}</b>\n"
            f"  🎮 Игр: {c2}\n"
            f"  ⏱️ Часов: {h2}\n"
            f"  ⚠️ VAC: {'❌' if b2.get('VACBanned') else '✅'}\n\n"
            f"🏆 По играм: <b>{winner_games}</b>\n"
            f"⏱️ По часам: <b>{winner_hours}</b>"
        )
        await status.edit_text(text)

    except Exception as e:
        log.exception("compare cmd error")
        await status.edit_text(f"❌ Ошибка: {e}")


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    log.info("Бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
