"""
Steam Mini App — бот + веб-сервер.
Функции: профиль, игры, друзья, достижения, платины, инвентарь CS2,
wishlist, сравнение 3-5, Steam Wrapped, CS2/Dota статистика, редкость.
"""

import asyncio
import os
import time
import random
import logging
from concurrent.futures import ThreadPoolExecutor

import requests
import uvicorn
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart
from aiogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from aiogram.client.default import DefaultBotProperties


BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
PORT = int(os.getenv("PORT", "3000"))

REGIONS_ORDER = ["ru", "kz", "us"]

if not BOT_TOKEN:
    raise ValueError("Не задана BOT_TOKEN")
if not STEAM_API_KEY:
    raise ValueError("Не задана STEAM_API_KEY")
if not WEBAPP_URL:
    raise ValueError("Не задана WEBAPP_URL")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamMiniApp")


USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Safari/605.1.15",
]


def get_random_headers():
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
        "Referer": "https://store.steampowered.com/",
        "Origin": "https://store.steampowered.com",
    }


_price_cache = {}
_PRICE_TTL = 86400
_rates_cache = {"ts": 0, "usd_to_rub": 95.0, "kzt_to_rub": 0.20, "eur_to_rub": 100.0}


def update_rates():
    now = time.time()
    if now - _rates_cache["ts"] < 3600:
        return
    try:
        r = requests.get("https://open.er-api.com/v6/latest/USD", timeout=10)
        data = r.json()
        if data.get("result") == "success":
            rub = data["rates"].get("RUB", 95.0)
            eur = data["rates"].get("EUR", 0.92)
            _rates_cache["usd_to_rub"] = rub
            _rates_cache["eur_to_rub"] = rub / eur if eur else 100.0
        r2 = requests.get("https://open.er-api.com/v6/latest/KZT", timeout=10)
        data2 = r2.json()
        if data2.get("result") == "success":
            _rates_cache["kzt_to_rub"] = data2["rates"].get("RUB", 0.20)
        _rates_cache["ts"] = now
    except Exception as e:
        log.warning(f"Ошибка курса: {e}")
        _rates_cache["ts"] = now


class SteamAPI:
    BASE = "https://api.steampowered.com"
    STORE = "https://store.steampowered.com/api"
    COMMUNITY = "https://steamcommunity.com"

    def __init__(self, api_key):
        self.key = api_key

    def _req(self, url, params=None, retries=3, timeout=15, headers=None):
        params = dict(params or {})
        if "key" not in params and "api.steampowered" in url:
            params["key"] = self.key
        last = None
        for attempt in range(retries):
            try:
                h = headers or get_random_headers()
                r = requests.get(url, params=params, timeout=timeout, headers=h)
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
            raise Exception("Неверный API-ключ")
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
                              timeout=15, headers=get_random_headers())
            r.raise_for_status()
            return r.json().get("achievementpercentages", {}).get("achievements", [])
        except Exception:
            return []

    def get_user_stats_for_game(self, steamid, appid):
        """CS2 / Dota 2 статистика."""
        url = f"{self.BASE}/ISteamUserStats/GetUserStatsForGame/v2/"
        try:
            r = self._req("GET", url, {"steamid": steamid, "appid": appid})
            if r.status_code != 200:
                return None
            j = r.json()
            ps = j.get("playerstats", {})
            if not ps.get("stats"):
                return None
            return {s.get("name"): s.get("value") for s in ps["stats"]}
        except Exception:
            return None

    def get_game_price_rub(self, appid):
        cached = _price_cache.get(appid)
        if cached and time.time() - cached[2] < _PRICE_TTL:
            return cached[0], cached[1], "cache"

        url = f"{self.STORE}/appdetails"

        for cc in REGIONS_ORDER:
            for _ in range(2):
                try:
                    r = requests.get(
                        url,
                        params={"appids": appid, "cc": cc, "l": "russian"},
                        timeout=12,
                        headers=get_random_headers(),
                    )
                    if r.status_code != 200:
                        time.sleep(0.5)
                        continue
                    app_data = r.json().get(str(appid), {})
                    if not app_data.get("success"):
                        break
                    info = app_data.get("data", {})
                    if info.get("is_free"):
                        _price_cache[appid] = (0.0, True, time.time())
                        return 0.0, True, cc
                    pi = info.get("price_overview")
                    if not pi:
                        break
                    currency = pi.get("currency", "")
                    initial = pi.get("initial", 0) / 100.0
                    if initial <= 0:
                        break

                    if currency == "RUB":
                        price_rub = initial
                    elif currency == "USD":
                        price_rub = initial * _rates_cache["usd_to_rub"]
                    elif currency == "KZT":
                        price_rub = initial * _rates_cache["kzt_to_rub"]
                    elif currency == "EUR":
                        price_rub = initial * _rates_cache["eur_to_rub"]
                    else:
                        price_rub = 0.0

                    if price_rub > 0:
                        _price_cache[appid] = (price_rub, False, time.time())
                        return price_rub, False, cc
                    break
                except Exception:
                    time.sleep(0.5)
                    continue

        try:
            r = requests.get(
                f"https://steamspy.com/api.php?request=appdetails&appid={appid}",
                timeout=10,
                headers=get_random_headers(),
            )
            if r.status_code == 200:
                data = r.json()
                price_cents = data.get("price", 0)
                if price_cents and int(price_cents) > 0:
                    price_rub = (int(price_cents) / 100.0) * _rates_cache["usd_to_rub"]
                    _price_cache[appid] = (price_rub, False, time.time())
                    return price_rub, False, "steamspy"
        except Exception:
            pass

        _price_cache[appid] = (0.0, False, time.time())
        return 0.0, False, None

    def get_inventory_items(self, steamid, appid=730, contextid=2):
        url = f"{self.COMMUNITY}/inventory/{steamid}/{appid}/{contextid}"
        try:
            r = requests.get(url, params={"l": "russian", "count": 500},
                              timeout=20, headers=get_random_headers())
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
                    "icon": d.get("icon_url", ""),
                }
            items = []
            for a in assets:
                key = f"{a.get('classid')}_{a.get('instanceid')}"
                info = desc_map.get(key, {})
                items.append({
                    "name": info.get("name", "Unknown"),
                    "type": info.get("type", ""),
                    "icon": info.get("icon", ""),
                    "amount": int(a.get("amount", 1)),
                })
            return items
        except Exception:
            return []

    def get_market_price_rub(self, market_hash_name, appid=730, currency=5):
        url = f"{self.COMMUNITY}/market/priceoverview/"
        try:
            r = requests.get(url, params={
                "appid": appid, "currency": currency,
                "market_hash_name": market_hash_name,
            }, timeout=15, headers=get_random_headers())
            if r.status_code != 200:
                return 0.0
            data = r.json()
            if not data.get("success"):
                return 0.0
            price_str = data.get("lowest_price") or data.get("median_price")
            if not price_str:
                return 0.0
            clean = price_str.replace(" ", "").replace("₽", "").replace(",", ".")
            clean = clean.replace("p.", "").replace("руб.", "")
            try:
                return float(clean)
            except ValueError:
                return 0.0
        except Exception:
            return 0.0

    def get_wishlist(self, steamid):
        url = f"https://store.steampowered.com/wishlist/profiles/{steamid}/wishlistdata/"
        try:
            r = requests.get(url, params={"p": 0}, timeout=15, headers=get_random_headers())
            if r.status_code != 200:
                return {}
            return r.json()
        except Exception:
            return {}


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


def _get_font_safe(size, bold=False):
    from PIL import ImageFont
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
        "Нажми кнопку — открою приложение со статистикой Steam.",
        reply_markup=keyboard,
    )


async def start_bot():
    log.info("Telegram-бот запущен")
    await dp.start_polling(bot)


# ============================================================
# FASTAPI
# ============================================================
app = FastAPI(title="Steam Mini App")
app.add_middleware(CORSMiddleware, allow_origins=["*"],
                    allow_methods=["*"], allow_headers=["*"])


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    try:
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return HTMLResponse("<h1>index.html не найден</h1>", status_code=500)


@app.get("/health")
async def health():
    update_rates()
    return {
        "status": "ok",
        "usd_to_rub": round(_rates_cache["usd_to_rub"], 2),
        "kzt_to_rub": round(_rates_cache["kzt_to_rub"], 4),
        "price_cache_size": len(_price_cache),
    }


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
        log.exception("api_profile")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/games")
async def api_games(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            return JSONResponse({"total": game_count, "top": [],
                                  "hours_total": 0, "hours_2weeks": 0})

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]

        return JSONResponse({
            "total": game_count, "shown": len(games),
            "hours_total": round(total_hours, 1),
            "hours_2weeks": round(hours_2weeks, 1),
            "top": [{"name": g.get("name", "—"), "appid": g.get("appid"),
                     "hours": round(g.get("playtime_forever", 0) / 60, 1)}
                     for g in top],
        })
    except Exception as e:
        log.exception("api_games")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friends")
async def api_friends(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        friends = await asyncio.to_thread(api.get_friend_list, steam_id)

        if not friends:
            return JSONResponse({"total": 0, "in_game": [], "online": [],
                                  "offline": [], "in_game_count": 0,
                                  "online_count": 0, "offline_count": 0})

        ids = [f["steamid"] for f in friends]
        profiles = await asyncio.to_thread(api.get_friend_summaries, ids)

        in_game, online, offline = [], [], []
        for p in profiles:
            sid = p.get("steamid", "")
            name = p.get("personaname", "—")
            avatar = p.get("avatar", "")
            state = p.get("personastate", 0)
            game = p.get("gameextrainfo", "")
            entry = {"steam_id": sid, "name": name, "avatar": avatar}
            if game:
                in_game.append({**entry, "game": game})
            elif state == 1:
                online.append(entry)
            else:
                offline.append(entry)

        in_game.sort(key=lambda x: x["name"].lower())
        online.sort(key=lambda x: x["name"].lower())
        offline.sort(key=lambda x: x["name"].lower())

        return JSONResponse({
            "total": len(friends), "loaded": len(profiles),
            "in_game": in_game[:500],
            "online": online[:500],
            "offline": offline[:500],
            "in_game_count": len(in_game),
            "online_count": len(online),
            "offline_count": len(offline),
        })
    except Exception as e:
        log.exception("api_friends")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/achievements")
async def api_achievements(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            return JSONResponse({"platinums": 0, "total_achievements": 0,
                                  "scanned_games": 0, "total_games": game_count,
                                  "list": [], "rare": []})

        games_with_appid = [g for g in games if g.get("appid")]
        played = sorted(games_with_appid,
                         key=lambda g: g.get("playtime_forever", 0), reverse=True)

        plats, rare_all = [], []
        total_achievements = 0
        total = len(played)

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
                        rare_local.append({"game": g.get("name", "—"),
                                            "name": a.get("name") or apiname,
                                            "percent": p})

                    is_platinum = (total_ach > 0 and achieved == total_ach)
                    return {"achieved": achieved, "total_ach": total_ach,
                             "is_platinum": is_platinum, "game_name": g.get("name", "—"),
                             "hours": round(g.get("playtime_forever", 0) / 60, 1),
                             "rare": rare_local}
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
                    continue
                total_achievements += result["achieved"]
                if result["is_platinum"]:
                    plats.append({"name": result["game_name"],
                                   "achieved": result["achieved"],
                                   "total": result["total_ach"],
                                   "hours": result["hours"]})
                rare_all.extend(result["rare"])

        plats.sort(key=lambda x: x["hours"], reverse=True)
        rare_all.sort(key=lambda x: x["percent"])

        return JSONResponse({
            "platinums": len(plats),
            "total_achievements": total_achievements,
            "scanned_games": total, "total_games": game_count,
            "list": plats[:50], "rare": rare_all[:10],
        })
    except Exception as e:
        log.exception("api_achievements")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/prices")
async def api_prices(request: Request):
    try:
        update_rates()

        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        games, _ = await asyncio.to_thread(api.get_owned_games, steam_id)
        games_with_appid = [g for g in games if g.get("appid")]
        all_games = sorted(games_with_appid,
                            key=lambda g: g.get("playtime_forever", 0), reverse=True)

        if not all_games:
            return JSONResponse({"total_rub": 0.0, "priced": 0, "free": 0,
                                  "unavailable": 0, "checked": 0})

        total_rub = 0.0
        priced = free = unavailable = 0

        def fetch(g):
            try:
                price, is_free, cc = api.get_game_price_rub(g["appid"])
                time.sleep(0.3 + random.random() * 0.4)
                return price, is_free, cc
            except Exception:
                return 0.0, False, None

        with ThreadPoolExecutor(max_workers=2) as ex:
            for price, is_free, cc in ex.map(fetch, all_games):
                if is_free:
                    free += 1
                elif price > 0:
                    total_rub += price
                    priced += 1
                else:
                    unavailable += 1

        hint = None
        if priced == 0 and unavailable > 0:
            hint = "Steam Store API недоступен с сервера"

        return JSONResponse({
            "total_rub": round(total_rub, 2),
            "priced": priced, "free": free,
            "unavailable": unavailable, "checked": len(all_games),
            "hint": hint,
        })
    except Exception as e:
        log.exception("api_prices")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/inventory")
async def api_inventory(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        items = await asyncio.to_thread(api.get_inventory_items, steam_id, 730, 2)

        if not items:
            return JSONResponse({"total_count": 0, "unique_count": 0,
                                  "priced_count": 0, "total_rub": 0.0, "top": []})

        total_count = sum(i["amount"] for i in items)

        def importance(it):
            name = it["name"].lower()
            score = 0
            if "★" in it["name"] or "knife" in name: score += 100
            if "stattrak" in name: score += 50
            if "gloves" in name or "перчатки" in name: score += 80
            if "awp" in name or "ak-47" in name or "m4a" in name: score += 20
            return -score

        items_sorted = sorted(items, key=importance)
        unique, seen = [], set()
        for it in items_sorted:
            if it["name"] not in seen:
                seen.add(it["name"])
                unique.append(it)
                if len(unique) >= 30:
                    break

        prices = {}

        def fetch_price(it):
            price = api.get_market_price_rub(it["name"], appid=730, currency=5)
            time.sleep(1.2)
            return it["name"], price, it["amount"], it.get("icon", "")

        with ThreadPoolExecutor(max_workers=2) as ex:
            for name, price, amount, icon in ex.map(fetch_price, unique):
                if price > 0:
                    prices[name] = {"price": price, "amount": amount, "icon": icon}

        total_rub = sum(v["price"] * v["amount"] for v in prices.values())

        top = [{"name": k, "price": v["price"], "amount": v["amount"],
                "icon": v["icon"], "total": v["price"] * v["amount"]}
                for k, v in prices.items()]
        top.sort(key=lambda x: x["total"], reverse=True)

        return JSONResponse({
            "total_count": total_count,
            "unique_count": len(items),
            "priced_count": len(prices),
            "total_rub": round(total_rub, 2),
            "top": top[:20],
        })
    except Exception as e:
        log.exception("api_inventory")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/wishlist")
async def api_wishlist(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)
        wl = await asyncio.to_thread(api.get_wishlist, steam_id)

        if not wl:
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0})

        items_raw = []
        for appid, info in list(wl.items())[:15]:
            items_raw.append({"appid": appid,
                               "name": info.get("name", f"App {appid}")})

        def fetch_price(item):
            try:
                price, is_free, _ = api.get_game_price_rub(item["appid"])
                time.sleep(0.3)
                return item["name"], price, is_free
            except Exception:
                return item["name"], 0.0, False

        items = []
        total_rub = 0.0

        with ThreadPoolExecutor(max_workers=2) as ex:
            for name, price, is_free in ex.map(fetch_price, items_raw):
                items.append({"name": name, "price": price, "is_free": is_free})
                if price > 0:
                    total_rub += price

        items.sort(key=lambda x: x["price"], reverse=True)

        return JSONResponse({
            "count": len(wl),
            "shown": len(items),
            "items": items,
            "total_rub": round(total_rub, 2),
        })
    except Exception as e:
        log.exception("api_wishlist")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# 📊 CS2 / DOTA 2 СТАТИСТИКА
# ============================================================
@app.post("/api/cs2_stats")
async def api_cs2_stats(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)

        games_meta = {
            730: {
                "name": "CS2",
                "fields": [
                    ("total_kills", "🔫 Убийств"),
                    ("total_deaths", "💀 Смертей"),
                    ("total_wins", "🏆 Побед"),
                    ("total_matches_played", "🎮 Матчей"),
                    ("total_damage_done", "💥 Урона"),
                    ("total_headshot_kills", "🎯 Хедшотов"),
                    ("total_rounds_played", "⏱️ Раундов"),
                    ("total_bombs_planted", "💣 Бомб заложено"),
                ],
            },
            570: {
                "name": "Dota 2",
                "fields": [
                    ("victory", "🏆 Побед"),
                    ("losses", "💀 Поражений"),
                    ("kills", "🔫 Убийств"),
                    ("deaths", "⚰️ Смертей"),
                    ("assists", "🤝 Ассистов"),
                    ("gold", "💰 Всего золота"),
                    ("last_hits", "🎯 Добиваний"),
                ],
            },
        }

        result = []

        def load_stats(appid, meta):
            stats_map = api.get_user_stats_for_game(steam_id, appid)
            if not stats_map:
                return None
            return {"name": meta["name"], "stats": stats_map}

        with ThreadPoolExecutor(max_workers=2) as ex:
            futures = {appid: ex.submit(load_stats, appid, meta)
                        for appid, meta in games_meta.items()}
            for appid, fut in futures.items():
                res = fut.result()
                if not res:
                    continue
                meta = games_meta[appid]
                fields = []
                for key, label in meta["fields"]:
                    if key in res["stats"]:
                        fields.append({"label": label, "value": res["stats"][key]})
                if appid == 730:
                    k = res["stats"].get("total_kills", 0)
                    d = res["stats"].get("total_deaths", 1) or 1
                    hs = res["stats"].get("total_headshot_kills", 0)
                    fields.append({"label": "⚡ K/D", "value": round(k / d, 2)})
                    if k:
                        fields.append({"label": "🎯 HS %", "value": f"{round(hs / k * 100, 1)}%"})
                result.append({"name": meta["name"], "fields": fields})

        return JSONResponse({"games": result})
    except Exception as e:
        log.exception("api_cs2_stats")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# 🏅 РЕДКОСТЬ АККАУНТА
# ============================================================
@app.post("/api/rarity")
async def api_rarity(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)

        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        if not games:
            return JSONResponse({
                "score": 0, "percentile": 0, "rank": "Обычный",
                "games": 0, "hours": 0, "achievements": 0, "platinums": 0,
            })

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60

        played = sorted([g for g in games if g.get("appid")],
                         key=lambda g: g.get("playtime_forever", 0), reverse=True)[:100]
        total_ach = 0
        plats = 0

        def process(g):
            try:
                achs = api.get_player_achievements(steam_id, g["appid"])
                if not achs:
                    return (0, 0)
                achieved = sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                is_plat = (len(achs) > 0 and achieved == len(achs))
                return (achieved, 1 if is_plat else 0)
            except Exception:
                return (0, 0)

        with ThreadPoolExecutor(max_workers=10) as ex:
            for ach, pl in ex.map(process, played):
                total_ach += ach
                plats += pl

        score = game_count + total_hours * 0.3 + total_ach * 0.5 + plats * 20

        if score < 100:
            percentile, rank = 10, "🐣 Новичок"
        elif score < 500:
            percentile, rank = 40, "🎮 Обычный"
        elif score < 1500:
            percentile, rank = 70, "🔥 Активный"
        elif score < 5000:
            percentile, rank = 90, "💪 Хардкор"
        elif score < 15000:
            percentile, rank = 98, "🏆 Профи"
        else:
            percentile, rank = 99.9, "👑 Легенда Steam"

        return JSONResponse({
            "score": round(score, 1),
            "percentile": percentile,
            "rank": rank,
            "games": game_count,
            "hours": round(total_hours, 1),
            "achievements": total_ach,
            "platinums": plats,
        })
    except Exception as e:
        log.exception("api_rarity")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# 🎬 STEAM WRAPPED PNG
# ============================================================
@app.post("/api/wrapped")
async def api_wrapped(request: Request):
    from PIL import Image, ImageDraw
    import io as _io
    from datetime import datetime as _dt

    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        steam_id = await asyncio.to_thread(resolve_id, raw)

        profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)

        if not games:
            raise HTTPException(status_code=404, detail="Библиотека пуста")

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60

        games_with_appid = [g for g in games if g.get("appid")]
        top_games = sorted(games_with_appid,
                            key=lambda g: g.get("playtime_forever", 0),
                            reverse=True)[:50]

        platinums = 0
        total_ach = 0

        def scan(g):
            try:
                achs = api.get_player_achievements(steam_id, g["appid"])
                if not achs:
                    return (0, 0)
                achieved = sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                is_plat = (len(achs) > 0 and achieved == len(achs))
                return (achieved, 1 if is_plat else 0)
            except Exception:
                return (0, 0)

        with ThreadPoolExecutor(max_workers=10) as ex:
            for ach, pl in ex.map(scan, top_games):
                total_ach += ach
                platinums += pl

        W, H = 900, 1300
        img = Image.new("RGB", (W, H), "#0f0f1e")
        draw = ImageDraw.Draw(img)

        for y in range(H):
            t = y / H
            r = int(15 + 20 * t)
            g = int(15 + 5 * t)
            b = int(30 + 35 * t)
            draw.line([(0, y), (W, y)], fill=(r, g, b))

        fb = _get_font_safe(80, True)
        fh1 = _get_font_safe(44, True)
        fh2 = _get_font_safe(34, True)
        fbody = _get_font_safe(26)
        fsmall = _get_font_safe(22)

        draw.text((50, 50), "STEAM", fill="#e94560", font=fb)
        draw.text((50, 140), "WRAPPED", fill="#ffffff", font=fb)

        nickname = profile.get("personaname", "—")[:30]
        draw.text((50, 260), nickname, fill="#ffffff", font=fh1)
        draw.text((50, 320), f"SteamID: {steam_id}", fill="#a0a0b0", font=fsmall)

        vac_text = "⚠️ VAC-БАН: ЕСТЬ" if bans.get("VACBanned") else "✅ VAC: НЕТ"
        vac_color = "#e74c3c" if bans.get("VACBanned") else "#2ecc71"
        draw.text((50, 360), vac_text, fill=vac_color, font=fsmall)

        draw.line([(50, 420), (W - 50, 420)], fill="#2a2a4a", width=2)

        y = 460
        stats_items = [
            ("🎮 Игр в библиотеке", f"{game_count}"),
            ("🏆 Всего достижений", f"{total_ach}"),
            ("💎 Платин (100%)", f"{platinums}"),
            ("⏱️ Всего часов", f"{int(total_hours):,}"),
            ("🔥 За 2 недели", f"{int(hours_2weeks)} ч"),
        ]
        for label, value in stats_items:
            draw.text((50, y), label, fill="#a0a0b0", font=fbody)
            draw.text((W - 60 - len(value) * 18, y), value, fill="#e94560", font=fh2)
            y += 60

        y += 20
        draw.line([(50, y), (W - 50, y)], fill="#2a2a4a", width=2)
        y += 40

        draw.text((50, y), "🎯 ТОП-5 ИГР", fill="#f39c12", font=fh2)
        y += 65

        top5 = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:5]
        for i, g in enumerate(top5, 1):
            name = (g.get("name") or "—")[:40]
            hours = round(g.get("playtime_forever", 0) / 60, 1)
            draw.text((70, y), f"{i}. {name}", fill="#ffffff", font=fbody)
            draw.text((W - 200, y), f"{hours} ч", fill="#2ecc71", font=fbody)
            y += 46

        draw.text((50, H - 70), "🎮 Steam Stats Bot", fill="#e94560", font=fsmall)
        draw.text((W - 300, H - 70), _dt.now().strftime("%d.%m.%Y"),
                  fill="#a0a0b0", font=fsmall)

        buf = _io.BytesIO()
        img.save(buf, format="PNG")
        buf.seek(0)

        return Response(content=buf.read(), media_type="image/png",
                        headers={"Content-Disposition": f"inline; filename=wrapped_{steam_id}.png"})

    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_wrapped")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ⚔️ СРАВНЕНИЕ 3-5 ПРОФИЛЕЙ
# ============================================================
@app.post("/api/compare_multi")
async def api_compare_multi(request: Request):
    try:
        data = await request.json()
        ids_raw = data.get("steam_ids") or []
        if not isinstance(ids_raw, list) or len(ids_raw) < 2:
            raise HTTPException(status_code=400, detail="Нужно минимум 2 SteamID")
        if len(ids_raw) > 5:
            ids_raw = ids_raw[:5]

        def load(raw):
            try:
                sid = resolve_id(raw)
                p = api.get_player_summary(sid)
                b = api.get_player_bans(sid)
                g, c = api.get_owned_games(sid)
                h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
                h2 = round(sum(x.get("playtime_2weeks", 0) for x in g) / 60, 1)
                return {
                    "steam_id": sid,
                    "nickname": p.get("personaname", "—"),
                    "avatar": p.get("avatarfull", ""),
                    "games": c, "hours": h, "hours_2weeks": h2,
                    "vac": b.get("VACBanned", False),
                }
            except Exception as e:
                return {"error": str(e), "nickname": raw[:20], "games": 0, "hours": 0}

        with ThreadPoolExecutor(max_workers=5) as ex:
            profiles = list(ex.map(load, ids_raw))

        valid = [p for p in profiles if "error" not in p]
        winner_games = max(valid, key=lambda p: p["games"]) if valid else None
        winner_hours = max(valid, key=lambda p: p["hours"]) if valid else None

        return JSONResponse({
            "profiles": profiles,
            "winner_games": winner_games["nickname"] if winner_games else None,
            "winner_hours": winner_hours["nickname"] if winner_hours else None,
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_compare_multi")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    update_rates()
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="info")
    server = uvicorn.Server(config)
    log.info(f"Запуск на порту {PORT}")
    log.info(f"WebApp URL: {WEBAPP_URL}")
    await asyncio.gather(server.serve(), start_bot())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
