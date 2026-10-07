"""
Steam Mini App — бот + веб-сервер в одном файле.
+ Блок друзей: в игре / в сети / не в сети.
"""

import asyncio
import os
import time
import logging
from concurrent.futures import ThreadPoolExecutor

import requests
import uvicorn
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart
from aiogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from aiogram.client.default import DefaultBotProperties


BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
PORT = int(os.getenv("PORT", "3000"))
REGION = "ru"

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
    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/120.0.0.0 Safari/537.36"
    }

    def __init__(self, api_key):
        self.key = api_key

    def _req(self, url, params=None, retries=3, timeout=15):
        params = dict(params or {})
        if "key" not in params and "api.steampowered" in url:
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
        """Batch по 100 ID — Steam принимает максимум 100 за запрос."""
        if not steamids:
            return []
        result = []
        for i in range(0, len(steamids), 100):
            chunk = steamids[i:i + 100]
            url = f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/"
            try:
                data = self._get(url, {"steamids": ",".join(chunk)})
                result.extend(data.get("response", {}).get("players", []))
            except Exception as e:
                log.warning(f"Friend batch error: {e}")
            time.sleep(0.3)
        return result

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

    def get_game_price_rub(self, appid, cc="ru"):
        url = f"{self.STORE}/appdetails"
        try:
            r = requests.get(url,
                params={"appids": appid, "cc": cc},
                headers=self.HEADERS, timeout=15)
            if r.status_code != 200:
                return 0.0, False
            app_data = r.json().get(str(appid), {})
            if not app_data.get("success"):
                return 0.0, False
            info = app_data.get("data", {})
            if info.get("is_free"):
                return 0.0, True
            pi = info.get("price_overview")
            if not pi:
                return 0.0, False
            return pi.get("initial", 0) / 100.0, False
        except Exception:
            return 0.0, False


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


# ============================================================
# BOT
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
        "Нажми кнопку ниже — открою красивое приложение со статистикой.\n\n"
        "📊 Что внутри:\n"
        "• Профиль, VAC-бан\n"
        "• Игры и часы\n"
        "• Достижения и платины\n"
        "• Стоимость библиотеки\n"
        "• Друзья: кто играет, кто онлайн, кто нет",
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
    allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    try:
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return HTMLResponse("<h1>index.html не найден</h1>", status_code=500)


@app.get("/health")
async def health():
    return {"status": "ok", "time": int(time.time())}


@app.post("/api/profile")
async def api_profile(request: Request):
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
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            return JSONResponse({"total": game_count, "top": [],
                                  "hours_total": 0, "hours_2weeks": 0})

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]

        return JSONResponse({
            "total": game_count,
            "shown": len(games),
            "hours_total": round(total_hours, 1),
            "hours_2weeks": round(hours_2weeks, 1),
            "top": [
                {
                    "name": g.get("name", "—"),
                    "appid": g.get("appid"),
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                }
                for g in top
            ],
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_games error")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friends")
async def api_friends(request: Request):
    """
    Возвращает:
    - total: общее количество друзей (из GetFriendList)
    - in_game: список тех, кто играет сейчас
    - online: список тех, кто в сети, но не в игре
    - offline: список не в сети
    """
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        friends = await asyncio.to_thread(api.get_friend_list, steam_id)

        total = len(friends)
        if not friends:
            return JSONResponse({
                "total": 0, "in_game": [], "online": [], "offline": [],
                "in_game_count": 0, "online_count": 0, "offline_count": 0,
                "loaded": 0,
            })

        ids = [f["steamid"] for f in friends]
        profiles = await asyncio.to_thread(api.get_friend_summaries, ids)

        in_game = []
        online = []
        offline = []

        for p in profiles:
            name = p.get("personaname", "—")
            avatar = p.get("avatar", "")
            state = p.get("personastate", 0)
            game = p.get("gameextrainfo", "")

            if game:
                in_game.append({
                    "name": name,
                    "avatar": avatar,
                    "game": game,
                })
            elif state == 1:
                online.append({"name": name, "avatar": avatar})
            else:
                offline.append({"name": name, "avatar": avatar})

        # Сортировка по имени
        in_game.sort(key=lambda x: x["name"].lower())
        online.sort(key=lambda x: x["name"].lower())
        offline.sort(key=lambda x: x["name"].lower())

        return JSONResponse({
            "total": total,
            "loaded": len(profiles),
            "in_game": in_game[:50],
            "online": online[:50],
            "offline": offline[:50],
            "in_game_count": len(in_game),
            "online_count": len(online),
            "offline_count": len(offline),
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_friends error")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/achievements")
async def api_achievements(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            return JSONResponse({
                "platinums": 0, "total_achievements": 0,
                "scanned_games": 0, "total_games": game_count,
                "list": [], "rare": [],
            })

        games_with_appid = [g for g in games if g.get("appid")]
        played = sorted(games_with_appid,
                         key=lambda g: g.get("playtime_forever", 0), reverse=True)

        plats = []
        total_achievements = 0
        rare_all = []
        total = len(played)
        errors = 0

        def process(g):
            appid = g["appid"]
            for attempt in range(3):
                try:
                    achs = api.get_player_achievements(steam_id, appid)
                    if not achs:
                        return None
                    achieved_list = [a for a in achs if a.get("achieved") in (1, True, "1")]
                    achieved = len(achieved_list)
                    total_ach = len(achs)

                    rare_local = []
                    try:
                        perc_list = api.get_global_achievement_percentages(appid)
                        perc_map = {p.get("name", ""): p.get("percent", 100.0)
                                     for p in perc_list}
                    except Exception:
                        perc_map = {}

                    for a in achieved_list:
                        apiname = a.get("apiname", "")
                        p = float(perc_map.get(apiname, 100.0))
                        rare_local.append({
                            "game": g.get("name", "—"),
                            "name": a.get("name") or apiname,
                            "percent": p,
                        })

                    is_platinum = (total_ach > 0 and achieved == total_ach)
                    return {
                        "achieved": achieved,
                        "total_ach": total_ach,
                        "is_platinum": is_platinum,
                        "game_name": g.get("name", "—"),
                        "hours": round(g.get("playtime_forever", 0) / 60, 1),
                        "rare": rare_local,
                    }
                except Exception as e:
                    err = str(e).lower()
                    if "403" in err or "приватный" in err or "forbidden" in err:
                        return None
                    if attempt < 2:
                        time.sleep(1.5)
                        continue
                    return None

        with ThreadPoolExecutor(max_workers=10) as ex:
            for result in ex.map(process, played):
                if not result:
                    errors += 1
                    continue
                total_achievements += result["achieved"]
                if result["is_platinum"]:
                    plats.append({
                        "name": result["game_name"],
                        "achieved": result["achieved"],
                        "total": result["total_ach"],
                        "hours": result["hours"],
                    })
                rare_all.extend(result["rare"])

        plats.sort(key=lambda x: x["hours"], reverse=True)
        rare_all.sort(key=lambda x: x["percent"])
        rare_top = rare_all[:10]

        return JSONResponse({
            "platinums": len(plats),
            "total_achievements": total_achievements,
            "scanned_games": total,
            "total_games": game_count,
            "skipped": errors,
            "list": plats[:50],
            "rare": rare_top,
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_achievements error")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/prices")
async def api_prices(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, _ = await asyncio.to_thread(api.get_owned_games, steam_id)
        games_with_appid = [g for g in games if g.get("appid")]
        all_games = sorted(games_with_appid,
                            key=lambda g: g.get("playtime_forever", 0), reverse=True)

        total_rub = 0.0
        priced = free = unavailable = 0

        def fetch(g):
            try:
                price, is_free = api.get_game_price_rub(g["appid"], cc=REGION)
                time.sleep(0.35)
                if is_free:
                    return "free", 0.0
                if price > 0:
                    return "paid", price
                return "unavailable", 0.0
            except Exception:
                return "error", 0.0

        with ThreadPoolExecutor(max_workers=3) as ex:
            for kind, pk in ex.map(fetch, all_games):
                if kind == "paid":
                    total_rub += pk
                    priced += 1
                elif kind == "free":
                    free += 1
                elif kind == "unavailable":
                    unavailable += 1

        return JSONResponse({
            "total_rub": round(total_rub, 2),
            "priced": priced,
            "free": free,
            "unavailable": unavailable,
            "checked": len(all_games),
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_prices error")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="info")
    server = uvicorn.Server(config)
    log.info(f"Запуск веб-сервера на порту {PORT}")
    log.info(f"WebApp URL: {WEBAPP_URL}")
    await asyncio.gather(server.serve(), start_bot())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
