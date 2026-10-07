"""
Steam Mini App — бот + веб-сервер в одном файле.
Запускает aiogram (polling) и FastAPI (uvicorn) параллельно.
"""

import asyncio
import os
import io
import time
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import uvicorn
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart
from aiogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from aiogram.client.default import DefaultBotProperties

import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure


# ============================================================
# НАСТРОЙКИ
# ============================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")  # например https://bot1234.bothost.tech
PORT = int(os.getenv("PORT", "8000"))
REGION = "kz"

if not BOT_TOKEN:
    raise ValueError("Не задана переменная BOT_TOKEN")
if not STEAM_API_KEY:
    raise ValueError("Не задана переменная STEAM_API_KEY")
if not WEBAPP_URL:
    raise ValueError("Не задана переменная WEBAPP_URL")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamMiniApp")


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

    def get_player_achievements(self, steamid, appid):
        url = f"{self.BASE}/ISteamUserStats/GetPlayerAchievements/v1/"
        try:
            data = self._get(url, {"steamid": steamid, "appid": appid, "l": "russian"})
            return data.get("playerstats", {}).get("achievements", [])
        except Exception:
            return []


api = SteamAPI(STEAM_API_KEY)


# ============================================================
# ХЕЛПЕРЫ
# ============================================================
def resolve_id(text: str) -> str:
    """Ссылка или SteamID → SteamID64."""
    text = text.strip()
    if "steamcommunity.com" in text:
        if "/id/" in text:
            vanity = text.split("/id/")[-1].strip("/").split("/")[0]
            return api.resolve_vanity(vanity)
        if "/profiles/" in text:
            return text.split("/profiles/")[-1].strip("/").split("/")[0]
    return text


# ============================================================
# BOT (aiogram)
# ============================================================
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()


@dp.message(CommandStart())
async def cmd_start(message: Message):
    web_app = WebAppInfo(url=WEBAPP_URL)
    button = InlineKeyboardButton(text="🚀 Открыть статистику Steam", web_app=web_app)
    keyboard = InlineKeyboardMarkup(inline_keyboard=[[button]])

    await message.answer(
        "👋 Привет! Я <b>Steam Stats</b>.\n\n"
        "Нажми на кнопку ниже, чтобы открыть полноценное веб-приложение "
        "со статистикой любого Steam-профиля.\n\n"
        "📊 Что внутри:\n"
        "• Профиль (ник, страна, VAC)\n"
        "• Игры и часы\n"
        "• Достижения и платины\n"
        "• Топ игр по времени",
        reply_markup=keyboard,
    )


async def start_bot():
    log.info("Telegram-бот запущен")
    await dp.start_polling(bot)


# ============================================================
# FASTAPI
# ============================================================
app = FastAPI(title="Steam Mini App")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    """Отдаёт index.html."""
    try:
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return HTMLResponse(
            "<h1>index.html не найден</h1>"
            "<p>Загрузите index.html рядом с main.py</p>",
            status_code=500,
        )


@app.get("/health")
async def health():
    return {"status": "ok", "time": int(time.time())}


@app.post("/api/profile")
async def api_profile(request: Request):
    """Основная информация о профиле."""
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)

        return JSONResponse({
            "steam_id": steam_id,
            "nickname": profile.get("personaname", "—"),
            "avatar": profile.get("avatarfull", ""),
            "profile_url": profile.get("profileurl", ""),
            "country": profile.get("loccountrycode", "—"),
            "is_public": profile.get("communityvisibilitystate", 1) == 3,
            "vac_banned": bans.get("VACBanned", False),
            "vac_count": bans.get("NumberOfVACBans", 0),
            "game_bans": bans.get("NumberOfGameBans", 0),
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_profile error")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/games")
async def api_games(request: Request):
    """Список игр с топом по времени."""
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            return JSONResponse({
                "total": 0, "top": [],
                "hours_total": 0, "hours_2weeks": 0,
            })

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60

        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]

        return JSONResponse({
            "total": count,
            "hours_total": round(total_hours, 1),
            "hours_2weeks": round(hours_2weeks, 1),
            "top": [
                {
                    "name": g.get("name", "—"),
                    "appid": g.get("appid"),
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                    "hours_2weeks": round(g.get("playtime_2weeks", 0) / 60, 1),
                }
                for g in top
            ],
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_games error")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/achievements")
async def api_achievements(request: Request):
    """Платины и топ редких достижений (топ-100 игр по времени)."""
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, _ = await asyncio.to_thread(api.get_owned_games, steam_id)

        games_with_appid = [g for g in games if g.get("appid")]
        played = [g for g in games_with_appid if g.get("playtime_forever", 0) >= 1]
        played = sorted(played, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:100]

        plats = []
        total_achievements = 0

        def process(g):
            try:
                achs = api.get_player_achievements(steam_id, g["appid"])
                if not achs:
                    return None
                achieved = sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                total = len(achs)
                if total > 0 and achieved == total:
                    return {
                        "name": g.get("name", "—"),
                        "achieved": achieved,
                        "total": total,
                    }
                return None
            except Exception:
                return None

        with ThreadPoolExecutor(max_workers=5) as ex:
            for result in ex.map(process, played):
                if result:
                    plats.append(result)
                    total_achievements += result["achieved"]

        return JSONResponse({
            "platinums": len(plats),
            "total_achievements": total_achievements,
            "list": plats[:30],
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_achievements error")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="info")
    server = uvicorn.Server(config)

    log.info(f"Запуск веб-сервера на порту {PORT}")
    log.info(f"WebApp URL: {WEBAPP_URL}")

    # Запускаем и бота, и сервер одновременно
    await asyncio.gather(
        server.serve(),
        start_bot(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
