"""
Steam Helper Bot — Telegram-бот для статистики Steam-профилей.
Работает на BotHost с переменными окружения BOT_TOKEN и STEAM_API_KEY.
"""

import asyncio
import logging
import io
import os
import time

import requests

from aiogram import Bot, Dispatcher
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, BufferedInputFile, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.client.default import DefaultBotProperties

import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure
from concurrent.futures import ThreadPoolExecutor


logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamBot")


BOT_TOKEN = os.getenv("BOT_TOKEN")
STEAM_API_KEY = os.getenv("STEAM_API_KEY")

if not BOT_TOKEN:
    raise ValueError("Не задана переменная окружения BOT_TOKEN")
if not STEAM_API_KEY:
    raise ValueError("Не задана переменная окружения STEAM_API_KEY")

REGION = "kz"


class SteamAPI:
    BASE = "https://api.steampowered.com"
    STORE = "https://store.steampowered.com/api"

    def __init__(self, api_key):
        self.key = api_key

    def _req(self, url, params=None, retries=3, timeout=15):
        params = dict(params or {})
        params["key"] = self.key
        last = None
        for attempt in range(retries):
            try:
                r = requests.get(url, params=params, timeout=timeout)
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


bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()
api = SteamAPI(STEAM_API_KEY)


def resolve_id(text: str) -> str:
    text = text.strip()
    if "steamcommunity.com" in text:
        if "/id/" in text:
            vanity = text.split("/id/")[-1].strip("/").split("/")[0]
            return api.resolve_vanity(vanity)
        if "/profiles/" in text:
            return text.split("/profiles/")[-1].strip("/").split("/")[0]
    return text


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


@dp.message(CommandStart())
async def cmd_start(message: Message):
    await message.answer(
        "🎮 <b>Steam Helper Bot</b>\n\n"
        "Показываю статистику Steam-профилей.\n\n"
        "<b>Команды:</b>\n"
        "/steam &lt;SteamID или ссылка&gt; — карточка профиля\n"
        "/games &lt;SteamID&gt; — топ-10 игр + график\n"
        "/compare &lt;ID1&gt; &lt;ID2&gt; — сравнить два профиля\n"
        "/help — эта справка\n\n"
        "Пример:\n"
        "<code>/steam 76561198000000000</code>"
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


async def main():
    log.info("Бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())