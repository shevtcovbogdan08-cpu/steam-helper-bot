"""
Steam Stats — Backend + Telegram Bot
Deps: fastapi uvicorn aiohttp aiogram>=3.4
Run:  python main.py
ENV:  BOT_TOKEN, STEAM_API_KEY, WEBAPP_URL=https://...
Канал для обязательной подписки: константы CHANNEL_ID, CHANNEL_NAME и CHANNEL_URL ниже.
"""
import asyncio, hashlib, hmac, json, logging, os, re, sqlite3, time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional
from urllib.parse import parse_qsl

import aiohttp
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ParseMode
from aiogram.filters import CommandStart
from aiogram.types import (
    CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
    MenuButtonWebApp, Message, TelegramObject, WebAppInfo,
)
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

BOT_TOKEN     = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
CHANNEL_ID    = -1006002925181
CHANNEL_NAME  = "VibeCoder"
CHANNEL_URL   = "https://t.me/+rUIRd9FHov5jYzcy"
WEBAPP_URL    = os.getenv("WEBAPP_URL", "https://your-domain.com/")
DB_PATH       = os.getenv("DB_PATH", "steam_stats.db")
HOST          = os.getenv("HOST", "0.0.0.0")
PORT          = int(os.getenv("PORT", 8080))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
log = logging.getLogger("steam")

# ───────── HTTP ─────────
_http: Optional[aiohttp.ClientSession] = None
async def http() -> aiohttp.ClientSession:
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20),
            headers={"User-Agent": "SteamStatsBot/1.0"},
        )
    return _http


class SteamError(Exception): pass


async def steam_call(endpoint: str, params: Dict[str, Any], timeout: float = 15) -> Dict[str, Any]:
    s = await http()
    params = {**params, "key": STEAM_API_KEY, "format": "json"}
    url = f"https://api.steampowered.com/{endpoint}"
    try:
        async with s.get(url, params=params, timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            if r.status == 403: raise SteamError("403: доступ запрещён (скрытая статистика)")
            if r.status == 404: raise SteamError("404: не найдено")
            if r.status != 200: raise SteamError(f"HTTP {r.status}")
            try:
                return await r.json(content_type=None)
            except Exception:
                txt = await r.text()
                raise SteamError(f"Некорректный JSON: {txt[:120]}")
    except asyncio.TimeoutError:
        raise SteamError("Таймаут Steam API")
    except aiohttp.ClientError as e:
        raise SteamError(f"Сетевая ошибка: {e}")


# ───────── SteamID resolution ─────────
def parse_steam_input(text: str):
    text = (text or "").strip()
    if not text: return None
    m = re.match(r'^https?://(?:www\.)?steamcommunity\.com/profiles/(\d{17})/?', text, re.I)
    if m: return ("id64", m.group(1))
    m = re.match(r'^https?://(?:www\.)?steamcommunity\.com/id/([A-Za-z0-9_\-.]+)/?', text, re.I)
    if m: return ("vanity", m.group(1))
    m = re.search(r'(\d{17})', text)
    if m: return ("id64", m.group(1))
    if re.match(r'^[A-Za-z0-9_\-.]{2,64}$', text):
        return ("vanity", text)
    return None


async def resolve_steamid(text: str) -> str:
    p = parse_steam_input(text)
    if not p: raise SteamError("Некорректный SteamID или ссылка")
    kind, val = p
    if kind == "id64": return val
    d = await steam_call("ISteamUser/ResolveVanityURL/v1/", {"vanityurl": val})
    r = d.get("response", {})
    if r.get("success") != 1 or not r.get("steamid"):
        raise SteamError("Профиль не найден — проверьте ссылку или ник")
    return r["steamid"]


# ───────── Basic fetchers ─────────
async def get_summary(steamid: str) -> Optional[Dict[str, Any]]:
    d = await steam_call("ISteamUser/GetPlayerSummaries/v2/", {"steamids": steamid})
    p = d.get("response", {}).get("players", [])
    return p[0] if p else None


async def get_summaries(steamids: List[str]) -> List[Dict[str, Any]]:
    if not steamids: return []
    out = []
    for i in range(0, len(steamids), 100):
        try:
            d = await steam_call("ISteamUser/GetPlayerSummaries/v2/",
                                 {"steamids": ",".join(steamids[i:i+100])})
            out.extend(d.get("response", {}).get("players", []))
        except SteamError:
            continue
    return out


async def get_games(steamid: str) -> List[Dict[str, Any]]:
    try:
        d = await steam_call("IPlayerService/GetOwnedGames/v1/", {
            "steamid": steamid, "include_appinfo": 1, "include_played_free_games": 1,
        }, timeout=20)
        return d.get("response", {}).get("games", []) or []
    except SteamError as e:
        log.warning(f"games {steamid}: {e}")
        return []


async def get_bans(steamid: str) -> Dict[str, Any]:
    try:
        d = await steam_call("ISteamUser/GetPlayerBans/v1/", {"steamids": steamid})
        p = d.get("players", [])
        return p[0] if p else {}
    except SteamError:
        return {}


async def get_level_and_badges(steamid: str) -> Dict[str, Any]:
    try:
        d = await steam_call("IPlayerService/GetBadges/v1/", {"steamid": steamid})
        r = d.get("response", {})
        raw = r.get("badges", [])
        badges = []
        for b in raw[:24]:
            badges.append({
                "badgeid": b.get("badgeid"), "appid": b.get("appid"),
                "level": b.get("level", 1), "xp": b.get("xp", 0),
                "completion_time": b.get("completion_time", 0),
                "scarcity": b.get("scarcity", 0),
                "title": b.get("title") or _badge_default_title(b),
                "icon": b.get("icon_url") or "",
                "tier": _badge_tier(b.get("scarcity", 0), b.get("level", 1)),
            })
        return {
            "player_level": r.get("player_level", 0),
            "player_xp": r.get("player_xp", 0),
            "player_xp_needed_to_level_up": r.get("player_xp_needed_to_level_up", 0),
            "player_xp_needed_current_level": r.get("player_xp_needed_current_level", 0),
            "badges": badges,
        }
    except SteamError as e:
        log.warning(f"badges {steamid}: {e}")
        return {"player_level": 0, "player_xp": 0,
                "player_xp_needed_to_level_up": 0, "player_xp_needed_current_level": 0,
                "badges": []}


def _badge_default_title(b: Dict[str, Any]) -> str:
    if b.get("appid"): return f"Игра {b['appid']}"
    return f"Значок #{b.get('badgeid', '?')}"


def _badge_tier(scarcity: float, level: int) -> str:
    if scarcity >= 30: return "gold"
    if scarcity >= 15: return "purple"
    if scarcity >= 5:  return "blue"
    if scarcity > 0:   return "green"
    return "grey"


async def get_friends_ids(steamid: str) -> List[str]:
    try:
        d = await steam_call("ISteamUser/GetFriendList/v1/", {"steamid": steamid, "relationship": "friend"})
        return [f["steamid"] for f in d.get("friendslist", {}).get("friends", []) if f.get("steamid")]
    except SteamError:
        return []


# ════════════ ACHIEVEMENTS ════════════
_ach_cache: Dict[tuple, tuple] = {}
_ACH_TTL = 3600


async def fetch_achievements_for_game(steamid: str, appid: int,
                                     sem: asyncio.Semaphore) -> Optional[Dict[str, Any]]:
    key = (steamid, appid)
    now = time.time()
    if key in _ach_cache:
        data, exp = _ach_cache[key]
        if exp > now:
            return data

    async with sem:
        # 1) player achievements
        try:
            pd = await steam_call("ISteamUserStats/GetPlayerAchievements/v1/",
                                  {"steamid": steamid, "appid": appid, "l": "russian"}, timeout=10)
        except SteamError:
            return None
        ps = pd.get("playerstats", {})
        if not ps.get("success"):
            return None
        achs = ps.get("achievements") or []
        if not achs:
            return None

        # 2) schema — key by lowercase name (schema uses "name")
        schema_by_name: Dict[str, Any] = {}
        try:
            sd = await steam_call("ISteamUserStats/GetSchemaForGame/v2/",
                                  {"appid": appid, "l": "russian"}, timeout=10)
            for a in sd.get("game", {}).get("availableGameStats", {}).get("achievements", []):
                n = (a.get("name") or "").strip().lower()
                if n:
                    schema_by_name[n] = a
        except SteamError:
            pass

        # 3) global percentages — gameid (not appid!), key by lowercase name
        global_pct: Dict[str, float] = {}
        try:
            gd = await steam_call("ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2/",
                                  {"gameid": appid}, timeout=8)
            for a in gd.get("achievementpercentages", {}).get("achievements", []):
                n = (a.get("name") or "").strip().lower()
                if not n:
                    continue
                try:
                    global_pct[n] = float(a.get("percent", 100))
                except (ValueError, TypeError):
                    pass
        except SteamError:
            pass

        # 4) merge — GetPlayerAchievements returns "apiname"!
        total = len(achs)
        obtained = 0
        out_items = []
        for a in achs:
            api_name = (a.get("apiname") or a.get("name") or "").strip()
            api_key = api_name.lower()
            achieved = bool(a.get("achieved"))
            if achieved:
                obtained += 1
            s = schema_by_name.get(api_key, {})
            pct = global_pct.get(api_key, 100.0)
            out_items.append({
                "apiname": api_name,
                "achieved": achieved,
                "unlocktime": a.get("unlocktime", 0),
                "name": s.get("displayName") or api_name or "—",
                "description": s.get("description", ""),
                "icon": s.get("icon", ""),
                "icongray": s.get("icongray", ""),
                "percent": round(pct, 2),
                "has_pct": api_key in global_pct,
            })

        result = {
            "appid": appid,
            "total": total,
            "obtained": obtained,
            "perfect": obtained == total and total > 0,
            "achievements": out_items,
        }
        _ach_cache[key] = (result, now + _ACH_TTL)
        return result


async def fetch_achievements_bulk(steamid: str, games: List[Dict[str, Any]],
                                  top_n: int = 15) -> Dict[str, Any]:
    # name dict from owned games (GetOwnedGames include_appinfo=1)
    game_names: Dict[Any, str] = {g["appid"]: (g.get("name") or f"App {g['appid']}") for g in games}

    sorted_games = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:top_n]
    sem = asyncio.Semaphore(5)
    tasks = [fetch_achievements_for_game(steamid, g["appid"], sem) for g in sorted_games]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    games_data = [r for r in results if isinstance(r, dict) and r]
    total_ach = sum(g["obtained"] for g in games_data)
    total_all = sum(g["total"] for g in games_data)

    common = rare = ultra = 0
    rare_list: List[Dict[str, Any]] = []
    for g in games_data:
        gname = game_names.get(g["appid"], f"App {g['appid']}")
        for a in g["achievements"]:
            if not a["achieved"]:
                continue
            p = a["percent"]
            if p < 10:   ultra += 1
            elif p < 50: rare  += 1
            else:        common += 1
            if p < 10:
                rare_list.append({
                    "name": a["name"],
                    "appid": g["appid"],
                    "game": gname,
                    "percent": p,
                    "icon": a["icon"],
                    "description": a["description"],
                })
    rare_list.sort(key=lambda x: x["percent"])

    # plats with real name (fallback to "App {id}" — enrich in build_profile via appdetails)
    plats = [
        {"appid": g["appid"], "achievements": g["total"],
         "name": game_names.get(g["appid"], f"App {g['appid']}")}
        for g in games_data if g["perfect"]
    ]

    return {
        "status": "ok" if games_data else "no_data",
        "top_n": top_n,
        "total_achievements": total_ach,
        "total_possible": total_all,
        "games_count": len(games_data),
        "rarity": {"common": common, "rare": rare, "ultra_rare": ultra,
                   "total": common + rare + ultra},
        "plats": plats,
        "rare": rare_list[:30],
    }


# ════════════ APP DETAILS (cached) ════════════
_app_cache: Dict[int, tuple] = {}
_APP_TTL = 86400

async def get_app_details(appid: int) -> Optional[Dict[str, Any]]:
    now = time.time()
    if appid in _app_cache:
        d, exp = _app_cache[appid]
        if exp > now:
            return d
    s = await http()
    url = f"https://store.steampowered.com/api/appdetails?appids={appid}&l=russian"
    try:
        async with s.get(url, timeout=aiohttp.ClientTimeout(total=8)) as r:
            if r.status != 200:
                return None
            data = await r.json(content_type=None)
    except (asyncio.TimeoutError, aiohttp.ClientError):
        return None
    entry = data.get(str(appid), {})
    if not entry.get("success"):
        _app_cache[appid] = (None, now + 3600)
        return None
    d = entry.get("data", {})
    _app_cache[appid] = (d, now + _APP_TTL)
    return d


async def _enrich_app_name(appid: int, current_name: str) -> str:
    if current_name and not re.match(r'^App \d+$', current_name):
        return current_name
    try:
        d = await get_app_details(appid)
        if d and d.get("name"):
            return d["name"]
    except Exception:
        pass
    return current_name or f"App {appid}"


async def build_genres(games: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:10]
    sem = asyncio.Semaphore(4)

    async def one(g):
        async with sem:
            return g, await get_app_details(g["appid"])

    results = await asyncio.gather(*[one(g) for g in top], return_exceptions=True)
    by_genre: Dict[str, Dict[str, Any]] = {}
    for item in results:
        if isinstance(item, Exception) or not item:
            continue
        g, d = item
        if not d:
            continue
        hours = g.get("playtime_forever", 0) / 60
        for gen in d.get("genres", []) or []:
            name = gen.get("description")
            if not name:
                continue
            slot = by_genre.setdefault(name, {"name": name, "count": 0, "hours": 0.0})
            slot["count"] += 1
            slot["hours"] += hours
    out = list(by_genre.values())
    out.sort(key=lambda x: (x["hours"], x["count"]), reverse=True)
    for x in out:
        x["hours"] = round(x["hours"], 1)
    return out[:10]


# ════════════ CS2 INVENTORY (cached) ════════════
CS2_RARITY_COLORS = {
    "Промышленное качество": "#B0C3D9",
    "Армейское качество":    "#5E98D9",
    "Запрещённое":           "#4B69FF",
    "Засекреченное":         "#8847FF",
    "Тайное":                "#D32CE6",
    "Исключительное":        "#EB4B4B",
    "Контрабанда":           "#FFD700",
    "Consumer Grade":        "#B0C3D9",
    "Industrial Grade":      "#5E98D9",
    "Mil-Spec":              "#4B69FF",
    "Restricted":            "#8847FF",
    "Classified":            "#D32CE6",
    "Covert":                "#EB4B4B",
    "Contraband":            "#FFD700",
}

_inv_cache: Dict[str, tuple] = {}
_INV_TTL_OK = 600     # 10 min
_INV_TTL_ERR = 120    # 2 min
_INV_TTL_PRIV = 300   # 5 min
_INV_TTL_429 = 60     # 1 min


async def get_cs2_inventory(steamid: str) -> Dict[str, Any]:
    now = time.time()
    if steamid in _inv_cache:
        data, exp = _inv_cache[steamid]
        if exp > now:
            return data

    s = await http()
    url = f"https://steamcommunity.com/inventory/{steamid}/730/2?l=russian&count=75"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
        "Referer": f"https://steamcommunity.com/profiles/{steamid}/inventory/",
        "Origin": "https://steamcommunity.com",
        "X-Requested-With": "XMLHttpRequest",
        "Connection": "keep-alive",
    }
    try:
        async with s.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=15)) as r:
            if r.status == 403:
                result = {"status": "private", "items": [], "total": 0}
                _inv_cache[steamid] = (result, now + _INV_TTL_PRIV)
                return result
            if r.status == 429:
                result = {"status": "rate_limited", "items": [], "total": 0}
                _inv_cache[steamid] = (result, now + _INV_TTL_429)
                return result
            if r.status != 200:
                result = {"status": "error", "items": [], "total": 0, "http": r.status}
                _inv_cache[steamid] = (result, now + _INV_TTL_ERR)
                return result
            try:
                data = await r.json(content_type=None)
            except Exception:
                result = {"status": "error", "items": [], "total": 0}
                _inv_cache[steamid] = (result, now + _INV_TTL_ERR)
                return result
    except (asyncio.TimeoutError, aiohttp.ClientError):
        result = {"status": "error", "items": [], "total": 0}
        _inv_cache[steamid] = (result, now + _INV_TTL_ERR)
        return result

    if not data.get("success"):
        result = {"status": "private", "items": [], "total": 0}
        _inv_cache[steamid] = (result, now + _INV_TTL_PRIV)
        return result

    descriptions = {f"{d['classid']}_{d['instanceid']}": d for d in data.get("descriptions", [])}
    items = []
    for asset in data.get("assets", [])[:25]:
        k = f"{asset['classid']}_{asset['instanceid']}"
        d = descriptions.get(k)
        if not d:
            continue
        type_line = d.get("type", "")
        rarity_name = ""
        for rk in CS2_RARITY_COLORS:
            if rk.lower() in type_line.lower():
                rarity_name = rk
                break
        items.append({
            "name": d.get("market_hash_name") or d.get("name") or "—",
            "type": type_line,
            "rarity": rarity_name,
            "color": CS2_RARITY_COLORS.get(rarity_name, "#9CA3B3"),
            "icon": f"https://community.cloudflare.steamstatic.com/economy/image/{d['icon_url']}"
                    if d.get("icon_url") else "",
        })
    result = {
        "status": "ok",
        "items": items,
        "total": data.get("total_inventory_count", len(items)),
    }
    _inv_cache[steamid] = (result, now + _INV_TTL_OK)
    return result


# ════════════ CS2 STATS ════════════
async def get_cs2_stats(steamid: str) -> Optional[Dict[str, Any]]:
    try:
        d = await steam_call("ISteamUserStats/GetUserStatsForGame/v2/",
                             {"steamid": steamid, "appid": 730}, timeout=12)
    except SteamError:
        return None
    ps = d.get("playerstats", {})
    if not ps or not ps.get("stats"):
        return None
    stats = {s["name"]: s["value"] for s in ps["stats"]}
    kills = int(stats.get("total_kills", 0))
    deaths = int(stats.get("total_deaths", 0))
    hs = int(stats.get("total_kills_headshot", 0))
    wins = int(stats.get("total_wins", 0))
    matches = int(stats.get("total_matches_played", 0))
    rounds = int(stats.get("total_rounds_played", 0))
    kd = round(kills / deaths, 2) if deaths else 0
    hs_pct = round(hs / kills * 100, 1) if kills else 0
    return {
        "kills": kills, "deaths": deaths, "hs": hs, "hs_pct": hs_pct,
        "wins": wins, "matches": matches, "rounds": rounds, "kd": kd,
    }


# ════════════ WISHLIST ════════════
async def get_wishlist(steamid: str) -> Dict[str, Any]:
    s = await http()
    url = "https://api.steampowered.com/IWishlistService/GetWishlist/v1/"
    try:
        async with s.get(url, params={"key": STEAM_API_KEY, "steamid": steamid},
                         timeout=aiohttp.ClientTimeout(total=10)) as r:
            if r.status != 200:
                return {"status": "error", "items": []}
            data = await r.json(content_type=None)
    except (asyncio.TimeoutError, aiohttp.ClientError):
        return {"status": "error", "items": []}

    raw = data.get("response", {}).get("items") or []
    if not raw:
        return {"status": "ok", "items": []}

    top = raw[:20]
    sem = asyncio.Semaphore(4)

    async def enrich(it):
        async with sem:
            appid = it.get("appid")
            d = await get_app_details(appid) if appid else None
            return {
                "appid": appid,
                "name": (d or {}).get("name", f"App {appid}") if appid else "—",
                "header": f"https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/{appid}/header.jpg" if appid else "",
                "price": _format_price(d.get("price_overview") if d else None),
                "priority": it.get("priority", 0),
            }

    items = await asyncio.gather(*[enrich(i) for i in top], return_exceptions=True)
    return {"status": "ok", "items": [x for x in items if isinstance(x, dict)]}


def _format_price(po: Optional[Dict[str, Any]]) -> str:
    if not po: return ""
    try:
        return f"{po.get('final', 0) / 100:.0f} ₽"
    except (TypeError, ValueError):
        return ""


# ════════════ FRIENDS RANKING ════════════
async def get_friends_ranking(steamid: str) -> List[Dict[str, Any]]:
    ids = await get_friends_ids(steamid)
    if not ids: return []
    ids = ids[:20]
    summaries = await get_summaries(ids)
    sem = asyncio.Semaphore(4)

    async def one(sm):
        async with sem:
            try:
                d = await steam_call("IPlayerService/GetOwnedGames/v1/", {
                    "steamid": sm["steamid"], "include_appinfo": 0, "include_played_free_games": 0,
                }, timeout=8)
                games = d.get("response", {}).get("games", []) or []
                return {
                    "steamid": sm["steamid"],
                    "personaname": sm.get("personaname", "—"),
                    "avatar": sm.get("avatarmedium") or sm.get("avatar", ""),
                    "total_hours": round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1),
                    "total_games": len(games),
                }
            except SteamError:
                return {
                    "steamid": sm["steamid"],
                    "personaname": sm.get("personaname", "—"),
                    "avatar": sm.get("avatarmedium") or sm.get("avatar", ""),
                    "total_hours": 0, "total_games": 0,
                }

    results = await asyncio.gather(*[one(s) for s in summaries], return_exceptions=True)
    clean = [r for r in results if isinstance(r, dict)]
    clean.sort(key=lambda x: x["total_hours"], reverse=True)
    for i, r in enumerate(clean, 1):
        r["rank"] = i
    return clean[:15]


# ════════════ DB ════════════
SCHEMA = """
CREATE TABLE IF NOT EXISTS subscriptions (
    user_id INTEGER NOT NULL, steam_id TEXT NOT NULL,
    watch_online INTEGER DEFAULT 0, watch_games INTEGER DEFAULT 0,
    watch_ach INTEGER DEFAULT 0, watch_vac INTEGER DEFAULT 0,
    last_state TEXT, last_ach_check INTEGER DEFAULT 0,
    updated_at INTEGER, PRIMARY KEY (user_id, steam_id)
);
CREATE TABLE IF NOT EXISTS snapshots (
    user_id INTEGER NOT NULL, steam_id TEXT NOT NULL,
    data TEXT NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (user_id, steam_id)
);
"""
_db: Optional[sqlite3.Connection] = None
_db_lock = asyncio.Lock()

def _init_db_sync():
    global _db
    _db = sqlite3.connect(DB_PATH, check_same_thread=False)
    _db.row_factory = sqlite3.Row
    _db.executescript(SCHEMA)
    _db.commit()

def _db_exec_sync(q, p): cur = _db.execute(q, p); _db.commit(); return cur
def _db_all_sync(q, p):  return _db.execute(q, p).fetchall()
def _db_one_sync(q, p):  return _db.execute(q, p).fetchone()

async def db_exec(q, p=()):
    async with _db_lock: return await asyncio.to_thread(_db_exec_sync, q, p)
async def db_all(q, p=()):
    async with _db_lock: return await asyncio.to_thread(_db_all_sync, q, p)
async def db_one(q, p=()):
    async with _db_lock: return await asyncio.to_thread(_db_one_sync, q, p)


async def get_snapshot(user_id: int, steamid: str) -> Optional[Dict[str, Any]]:
    row = await db_one("SELECT data FROM snapshots WHERE user_id=? AND steam_id=?", (user_id, steamid))
    if not row: return None
    try: return json.loads(row["data"])
    except Exception: return None


async def save_snapshot(user_id: int, steamid: str, data: Dict[str, Any]):
    payload = json.dumps(data, ensure_ascii=False)
    await db_exec(
        "INSERT INTO snapshots (user_id, steam_id, data, created_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(user_id, steam_id) DO UPDATE SET data=excluded.data, created_at=excluded.created_at",
        (user_id, steamid, payload, int(time.time())),
    )


def compute_history_diff(prev, cur):
    if not prev: return {"items": []}
    items = []
    prev_games = prev.get("games", {}) or {}
    cur_games = cur.get("games", {}) or {}
    names = cur.get("names", {}) or prev.get("names", {}) or {}
    deltas = []
    for appid, h in cur_games.items():
        old = float(prev_games.get(appid, 0))
        delta = float(h) - old
        if appid in prev_games:
            if delta >= 0.1:
                deltas.append((delta, appid, names.get(appid) or names.get(str(appid)) or f"App {appid}", "hours"))
        else:
            deltas.append((float(h), appid, names.get(appid) or names.get(str(appid)) or f"App {appid}", "new_game"))
    deltas.sort(reverse=True)
    for delta, appid, name, kind in deltas[:8]:
        items.append({"label": name, "delta": round(delta, 1), "unit": "ч", "kind": kind})
    lvl_d = int(cur.get("level", 0)) - int(prev.get("level", 0))
    if lvl_d != 0:
        items.append({"label": "Уровень Steam", "delta": lvl_d, "unit": "", "kind": "level"})
    ach_d = int(cur.get("achievements", 0)) - int(prev.get("achievements", 0))
    if ach_d != 0:
        items.append({"label": "Достижения", "delta": ach_d, "unit": "", "kind": "ach"})
    return {"items": items}


# ════════════ Build profile ════════════
def hd_image(appid: int) -> str:
    return f"https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/{appid}/header.jpg"

def capsule_image(appid: int) -> str:
    return f"https://cdn.cloudflare.steamstatic.com/steam/apps/{appid}/capsule_184x69.jpg"


async def build_profile(steamid: str, user_id: int = 0) -> Dict[str, Any]:
    summary = await get_summary(steamid)
    if not summary:
        raise SteamError("Профиль не найден или скрыт")

    games, bans, badges_data, friend_ids = await asyncio.gather(
        get_games(steamid), get_bans(steamid),
        get_level_and_badges(steamid), get_friends_ids(steamid),
    )

    games_sorted = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)
    total_hours = round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1)
    hours_2w = round(sum(g.get("playtime_2weeks", 0) for g in games) / 60, 1)

    games_payload = [{
        "appid": g["appid"],
        "name": g.get("name") or f"App {g['appid']}",
        "playtime_forever": round(g.get("playtime_forever", 0) / 60, 1),
        "playtime_2weeks": round(g.get("playtime_2weeks", 0) / 60, 1),
        "img_icon_url": hd_image(g["appid"]),
        "img_fallback": capsule_image(g["appid"]),
    } for g in games_sorted[:200]]

    friends_summaries = await get_summaries(friend_ids) if friend_ids else []
    friends_payload = [{
        "steamid": f.get("steamid"),
        "personaname": f.get("personaname", "—"),
        "avatar": f.get("avatarmedium") or f.get("avatar", ""),
        "personastate": f.get("personastate", 0),
        "gameextrainfo": f.get("gameextrainfo", ""),
    } for f in friends_summaries]

    ach_task = fetch_achievements_bulk(steamid, games_sorted, top_n=15)
    genres_task = build_genres(games_sorted)
    friends_rank_task = get_friends_ranking(steamid)
    inventory_task = get_cs2_inventory(steamid)
    cs2_task = get_cs2_stats(steamid)
    wishlist_task = get_wishlist(steamid)

    ach_res, genres_res, friends_rank_res, inv_res, cs2_res, wl_res = await asyncio.gather(
        ach_task, genres_task, friends_rank_task, inventory_task, cs2_task, wishlist_task,
        return_exceptions=True,
    )

    if isinstance(ach_res, Exception):
        log.error(f"ach: {ach_res}")
        ach_res = {"status": "error", "top_n": 15, "total_achievements": 0,
                   "total_possible": 0, "games_count": 0,
                   "rarity": {"common": 0, "rare": 0, "ultra_rare": 0, "total": 0},
                   "plats": [], "rare": []}
    if isinstance(genres_res, Exception): genres_res = []
    if isinstance(friends_rank_res, Exception): friends_rank_res = []
    if isinstance(inv_res, Exception): inv_res = {"status": "error", "items": [], "total": 0}
    if isinstance(cs2_res, Exception): cs2_res = None
    if isinstance(wl_res, Exception): wl_res = {"status": "error", "items": []}

    # CS2 hours from owned games
    cs2_hours = 0.0
    for g in games_sorted:
        if g["appid"] == 730:
            cs2_hours = round(g.get("playtime_forever", 0) / 60, 1)
            break
    if cs2_res:
        cs2_res["hours"] = cs2_hours
    else:
        cs2_res = {"hours": cs2_hours, "stats": None}

    # ── Enrich plats: real names + icons, appdetails fallback if "App {id}"
    plats = ach_res.get("plats", []) or []
    if plats:
        names = await asyncio.gather(
            *[_enrich_app_name(p["appid"], p.get("name") or "") for p in plats],
            return_exceptions=True,
        )
        for p, name in zip(plats, names):
            if isinstance(name, str) and name:
                p["name"] = name
            p["icon"] = hd_image(p["appid"])
            p["fallback"] = capsule_image(p["appid"])
        ach_res["plats"] = plats

    # Rarity color class
    for a in ach_res.get("rare", []):
        a["color_class"] = "danger" if a["percent"] < 5 else "warning"

    visibility = summary.get("communityvisibilitystate", 0)
    private_reason = None if visibility == 3 else "Скрыто настройками приватности Steam"

    current_snapshot = {
        "games": {str(g["appid"]): g["playtime_forever"] for g in games_payload},
        "names": {str(g["appid"]): g["name"] for g in games_payload},
        "level": badges_data.get("player_level", 0),
        "achievements": ach_res.get("total_achievements", 0),
        "friends_count": len(friends_payload),
        "timestamp": int(time.time()),
    }
    prev_snapshot = await get_snapshot(user_id, steamid) if user_id else None
    history_diff = compute_history_diff(prev_snapshot, current_snapshot)
    if user_id:
        await save_snapshot(user_id, steamid, current_snapshot)

    watching = {"online": False, "games": False, "ach": False, "vac": False}
    if user_id:
        row = await db_one(
            "SELECT watch_online, watch_games, watch_ach, watch_vac FROM subscriptions "
            "WHERE user_id=? AND steam_id=?", (user_id, steamid))
        if row:
            watching = {"online": bool(row["watch_online"]), "games": bool(row["watch_games"]),
                        "ach": bool(row["watch_ach"]), "vac": bool(row["watch_vac"])}

    return {
        "profile": {
            "steamid": summary.get("steamid"),
            "personaname": summary.get("personaname", "—"),
            "avatarfull": summary.get("avatarfull", ""),
            "avatarmedium": summary.get("avatarmedium", ""),
            "avatar": summary.get("avatar", ""),
            "profileurl": summary.get("profileurl",
                                      f"https://steamcommunity.com/profiles/{steamid}"),
            "loccountrycode": summary.get("loccountrycode", ""),
            "personastate": summary.get("personastate", 0),
            "gameextrainfo": summary.get("gameextrainfo", ""),
            "timecreated": summary.get("timecreated", 0),
            "visibility": visibility,
            "private_reason": private_reason,
            "vac_banned": bool(bans.get("VACBanned", False)) or bool(bans.get("NumberOfGameBans", 0)),
            "total_games": len(games),
            "total_hours": total_hours,
            "hours_2weeks": hours_2w,
            "total_achievements": ach_res.get("total_achievements", 0),
            "achievements_status": ach_res.get("status", "no_data"),
        },
        "games": games_payload,
        "friends": friends_payload,
        "friends_top": friends_rank_res,
        "level": {
            "level": badges_data.get("player_level", 0),
            "xp": badges_data.get("player_xp", 0),
            "xp_needed": badges_data.get("player_xp_needed_to_level_up", 0),
            "xp_current_level": badges_data.get("player_xp_needed_current_level", 0),
            "badges": badges_data.get("badges", []),
        },
        "achievements": {
            "status": ach_res.get("status", "no_data"),
            "top_n": ach_res.get("top_n", 15),
            "total": ach_res.get("total_achievements", 0),
            "total_possible": ach_res.get("total_possible", 0),
            "games_count": ach_res.get("games_count", 0),
        },
        "plats": ach_res.get("plats", []),
        "rare": ach_res.get("rare", []),
        "rarity": ach_res.get("rarity", {"common": 0, "rare": 0, "ultra_rare": 0, "total": 0}),
        "genres": genres_res if isinstance(genres_res, list) else [],
        "inventory": inv_res,
        "cs2": cs2_res,
        "wishlist": wl_res,
        "history_diff": history_diff,
        "watching": watching,
    }


# ════════════ BOT ════════════
bot: Optional[Bot] = None
dp: Optional[Dispatcher] = None

_sub_cache: Dict[int, tuple] = {}
_SUB_TTL = 15


async def check_user_subscription(user_id: int) -> bool:
    """True, если пользователь состоит в канале. Результат кэшируется на _SUB_TTL секунд."""
    if not bot:
        log.error(f"проверка подписки user_id={user_id}: бот не запущен (проверьте BOT_TOKEN)")
        return False
    now = time.time()
    cached = _sub_cache.get(user_id)
    if cached and now - cached[1] < _SUB_TTL:
        return cached[0]
    try:
        m = await bot.get_chat_member(chat_id=CHANNEL_ID, user_id=user_id)
    except Exception as e:
        # Ошибки не кэшируются: после исправления прав проверка заработает сразу
        log.error(f"get_chat_member chat_id={CHANNEL_ID} user_id={user_id}: {type(e).__name__}: {e}")
        return False
    ok = m.status in (ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.MEMBER) or (
        m.status == ChatMemberStatus.RESTRICTED and bool(getattr(m, "is_member", False)))
    log.info(f"подписка user_id={user_id}: status={m.status}, subscribed={ok}")
    _sub_cache[user_id] = (ok, now)
    return ok


SUB_REQUIRED_TEXT = (
    "🔒 Доступ закрыт. Чтобы пользоваться ботом, подпишитесь на наш закрытый канал "
    f"{CHANNEL_NAME} по кнопке ниже и нажмите «Я подписался»."
)
CHECK_SUB_DATA = "check_sub"


def sub_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"📢 Подписаться на {CHANNEL_NAME}", url=CHANNEL_URL)],
        [InlineKeyboardButton(text="✅ Я подписался", callback_data=CHECK_SUB_DATA)],
    ])


class SubscriptionMiddleware(BaseMiddleware):
    """Не пропускает к хендлерам сообщения и нажатия кнопок от неподписанных."""

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        user = data.get("event_from_user")
        if user is None or user.is_bot:
            return await handler(event, data)

        # Кнопка «Я подписался» должна доходить до своего хендлера
        if isinstance(event, CallbackQuery) and event.data == CHECK_SUB_DATA:
            return await handler(event, data)

        if await check_user_subscription(user.id):
            return await handler(event, data)

        try:
            if isinstance(event, Message):
                await event.answer(SUB_REQUIRED_TEXT, reply_markup=sub_kb())
            elif isinstance(event, CallbackQuery):
                await event.answer()
                chat_id = event.message.chat.id if event.message else user.id
                await event.bot.send_message(chat_id, SUB_REQUIRED_TEXT, reply_markup=sub_kb())
        except Exception as e:
            log.warning(f"subscription prompt {user.id}: {e}")
        return None


def webapp_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Открыть Steam Stats", web_app=WebAppInfo(url=WEBAPP_URL))],
    ])


def setup_bot():
    b = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    d = Dispatcher()

    # Глобальная проверка подписки: срабатывает раньше фильтров и хендлеров
    d.message.outer_middleware(SubscriptionMiddleware())
    d.callback_query.outer_middleware(SubscriptionMiddleware())

    async def send_main_menu(chat_id: int):
        await b.send_message(
            chat_id,
            "<b>Steam Stats</b>\n\nОткрой приложение — введи SteamID/ссылку и получи полную статистику.",
            reply_markup=webapp_kb())

    @d.message(CommandStart())
    async def cmd_start(message: Message):
        await send_main_menu(message.chat.id)

    @d.callback_query(F.data == CHECK_SUB_DATA)
    async def cb_check(callback: CallbackQuery):
        _sub_cache.pop(callback.from_user.id, None)
        if not await check_user_subscription(callback.from_user.id):
            await callback.answer(
                f"❌ Вы ещё не подписались на канал {CHANNEL_NAME}!",
                show_alert=True)
            return
        await callback.answer()
        chat_id = callback.message.chat.id if callback.message else callback.from_user.id
        try:
            await callback.message.delete()
        except Exception as e:
            log.warning(f"delete sub prompt: {e}")
        await b.send_message(chat_id, "✅ Подписка подтверждена! Добро пожаловать.")
        await send_main_menu(chat_id)

    return b, d


def verify_init_data(init_data: str) -> Optional[Dict[str, Any]]:
    if not init_data or not BOT_TOKEN: return None
    try:
        parsed = dict(parse_qsl(init_data))
        h = parsed.pop("hash", None)
        if not h: return None
        check = "\n".join(f"{k}={v}" for k, v in sorted(parsed.items()))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        computed = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
        return parsed if hmac.compare_digest(computed, h) else None
    except Exception as e:
        log.error(f"initData: {e}")
        return None


def initdata_uid(init_data: str) -> Optional[int]:
    p = verify_init_data(init_data)
    if not p: return None
    try: return int(json.loads(p.get("user", "{}")).get("id"))
    except Exception: return None


# ════════════ NOTIFICATION WORKER ════════════
async def notification_worker():
    await asyncio.sleep(30)
    while True:
        try:
            await check_all_subscriptions()
        except Exception as e:
            log.error(f"notif worker: {e}")
        await asyncio.sleep(180)


async def check_all_subscriptions():
    if not bot: return
    rows = await db_all(
        "SELECT user_id, steam_id, watch_online, watch_games, watch_ach, watch_vac, "
        "last_state, last_ach_check FROM subscriptions "
        "WHERE watch_online=1 OR watch_games=1 OR watch_ach=1 OR watch_vac=1")
    if not rows: return
    by_steam: Dict[str, List[sqlite3.Row]] = {}
    for r in rows:
        by_steam.setdefault(r["steam_id"], []).append(r)

    now = int(time.time())
    for steamid, subs in by_steam.items():
        try:
            summary = await get_summary(steamid)
        except SteamError:
            continue
        if not summary: continue
        try: games = await get_games(steamid)
        except Exception: games = []
        game_count = len(games)
        try: bans = await get_bans(steamid)
        except Exception: bans = {}
        vac = bool(bans.get("VACBanned", False))
        for sub in subs:
            try:
                await process_sub(sub, summary, game_count, vac, now)
            except Exception as e:
                log.warning(f"process_sub {sub['user_id']}/{steamid}: {e}")


async def process_sub(sub, summary, game_count: int, vac: bool, now: int):
    uid = sub["user_id"]; steamid = sub["steam_id"]
    personastate = summary.get("personastate", 0)
    game_extra = summary.get("gameextrainfo", "")
    try: last = json.loads(sub["last_state"] or "{}")
    except Exception: last = {}
    name = summary.get("personaname", steamid)
    messages: List[str] = []

    if sub["watch_online"]:
        if game_extra and game_extra != last.get("gameextrainfo", ""):
            messages.append(f"<b>{name}</b> начал играть в <b>{game_extra}</b>")
        elif personastate > 0 and int(last.get("personastate", 0) or 0) == 0:
            messages.append(f"<b>{name}</b> в сети")

    if sub["watch_games"] and last:
        old = int(last.get("game_count", game_count) or game_count)
        if game_count > old:
            messages.append(f"<b>{name}</b> пополнил библиотеку: {game_count} игр (+{game_count - old})")

    if sub["watch_vac"] and last:
        if vac and not last.get("vac", False):
            messages.append(f"<b>{name}</b> получил VAC-бан")
        elif not vac and last.get("vac", False):
            messages.append(f"<b>{name}</b>: VAC-бан снят")

    ach_to_save = last.get("ach")
    if sub["watch_ach"] and (now - int(sub["last_ach_check"] or 0)) > 1800:
        try:
            games_list = await get_games(steamid)
            ach_data = await fetch_achievements_bulk(steamid, games_list, top_n=10)
            new_total = ach_data.get("total_achievements", 0)
            old_total = int(last.get("ach", new_total) or new_total)
            if last and new_total > old_total:
                messages.append(f"<b>{name}</b> получил достижения: +{new_total - old_total} (всего {new_total})")
            ach_to_save = new_total
        except Exception as e:
            log.warning(f"ach check {steamid}: {e}")

    for m in messages:
        try:
            await bot.send_message(uid, m, disable_web_page_preview=True)
        except Exception as e:
            log.warning(f"send to {uid}: {e}")

    new_state = {
        "personastate": personastate, "gameextrainfo": game_extra,
        "game_count": game_count, "vac": vac, "ach": ach_to_save,
    }
    last_ach_check = now if (sub["watch_ach"] and (now - int(sub["last_ach_check"] or 0)) > 1800) else (sub["last_ach_check"] or 0)
    await db_exec(
        "UPDATE subscriptions SET last_state=?, last_ach_check=?, updated_at=? "
        "WHERE user_id=? AND steam_id=?",
        (json.dumps(new_state, ensure_ascii=False), int(last_ach_check), now, uid, steamid))


# ════════════ FastAPI ════════════
class SteamReq(BaseModel):
    steamid: str
    initData: Optional[str] = None

class CommonReq(BaseModel):
    steamid: str
    other: str

class CompareReq(BaseModel):
    ids: List[str]

class WatchReq(BaseModel):
    steamid: str
    field: str
    value: bool
    initData: Optional[str] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global bot, dp
    _init_db_sync()
    log.info(f"DB ready: {DB_PATH}")
    polling_task = notif_task = None
    if BOT_TOKEN:
        bot, dp = setup_bot()
        try:
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(text="Steam Stats", web_app=WebAppInfo(url=WEBAPP_URL)))
        except Exception as e:
            log.warning(f"menu button: {e}")
        polling_task = asyncio.create_task(_polling())
        notif_task = asyncio.create_task(notification_worker())
        log.info("Bot started")
    yield
    for t in (polling_task, notif_task):
        if t:
            t.cancel()
            try: await t
            except Exception: pass
    if bot: await bot.session.close()
    if _http and not _http.closed: await _http.close()


async def _polling():
    try: await dp.start_polling(bot, handle_signals=False)
    except Exception as e: log.error(f"polling: {e}")


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def root():
    idx = Path(__file__).parent / "index.html"
    if not idx.exists(): raise HTTPException(500, "index.html not found")
    return FileResponse(idx, media_type="text/html")


@app.get("/health")
async def health(): return {"ok": True}


def _extract_uid(req_init, request):
    init_data = req_init or request.headers.get("X-Telegram-Init-Data", "")
    return initdata_uid(init_data) if init_data else None


class SubCheckReq(BaseModel):
    user_id: int
    initData: Optional[str] = None
    force: bool = False


@app.post("/api/check-subscription")
async def api_check_subscription(req: SubCheckReq, request: Request):
    # user_id из тела запроса можно подделать, поэтому он обязан совпасть с подписанным initData
    uid = _extract_uid(req.initData, request)
    if not uid or uid != req.user_id:
        log.warning(f"check-subscription user_id={req.user_id}: initData отсутствует или не прошёл проверку")
        raise HTTPException(401, "Откройте приложение заново через Telegram-бота")
    if req.force:
        _sub_cache.pop(uid, None)
    if await check_user_subscription(uid):
        return {"subscribed": True}
    return {"subscribed": False, "channel_url": CHANNEL_URL}


async def require_subscriber(request: Request, init_data: Optional[str] = None) -> int:
    uid = _extract_uid(init_data, request)
    if not uid:
        raise HTTPException(401, "Откройте приложение через Telegram-бота")
    if not await check_user_subscription(uid):
        raise HTTPException(403, f"Подпишитесь на канал {CHANNEL_NAME}")
    return uid


@app.post("/api/steam")
async def api_steam(req: SteamReq, request: Request):
    uid = await require_subscriber(request, req.initData)
    try:
        resolved = await resolve_steamid(req.steamid)
        return JSONResponse(await build_profile(resolved, uid))
    except SteamError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        log.exception("api_steam")
        raise HTTPException(500, f"Внутренняя ошибка: {e}")


@app.post("/api/common")
async def api_common(req: CommonReq, request: Request):
    await require_subscriber(request)
    try:
        a = await resolve_steamid(req.steamid)
        b = await resolve_steamid(req.other)
        g1, g2 = await asyncio.gather(get_games(a), get_games(b))
        m1 = {g["appid"]: g for g in g1}
        m2 = {g["appid"]: g for g in g2}
        common = [{
            "appid": appid,
            "name": m1[appid].get("name") or f"App {appid}",
            "playtime_forever": round(m1[appid].get("playtime_forever", 0) / 60, 1),
        } for appid in set(m1) & set(m2)]
        common.sort(key=lambda x: x["playtime_forever"], reverse=True)
        return {"common": common[:30]}
    except SteamError as e:
        raise HTTPException(400, str(e))


@app.post("/api/compare")
async def api_compare(req: CompareReq, request: Request):
    await require_subscriber(request)
    if not req.ids: raise HTTPException(400, "Пустой список")
    out = []
    for sid in req.ids[:5]:
        try:
            rid = await resolve_steamid(sid)
            summary, games, lvl_data = await asyncio.gather(
                get_summary(rid), get_games(rid), get_level_and_badges(rid))
            if not summary:
                out.append({"steamid": rid, "error": "не найден"}); continue
            out.append({
                "steamid": rid,
                "personaname": summary.get("personaname", "—"),
                "avatar": summary.get("avatarmedium") or summary.get("avatar", ""),
                "total_games": len(games),
                "total_hours": round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1),
                "level": lvl_data.get("player_level", 0),
            })
        except Exception as e:
            out.append({"steamid": sid, "error": str(e)})
    return {"profiles": out}


WATCH_COLS = {"online": "watch_online", "games": "watch_games",
              "ach": "watch_ach", "vac": "watch_vac"}


@app.post("/api/watch")
async def api_watch(req: WatchReq, request: Request):
    uid = _extract_uid(req.initData, request)
    if not uid: raise HTTPException(401, "Нет Telegram initData — откройте через Telegram")
    col = WATCH_COLS.get(req.field)
    if not col: raise HTTPException(400, "Неизвестное поле")
    if not await check_user_subscription(uid):
        raise HTTPException(403, f"Подпишитесь на канал {CHANNEL_NAME}")
    steamid = await resolve_steamid(req.steamid)
    now = int(time.time())
    await db_exec(
        "INSERT INTO subscriptions (user_id, steam_id, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(user_id, steam_id) DO NOTHING", (uid, steamid, now))
    await db_exec(
        f"UPDATE subscriptions SET {col}=?, updated_at=? WHERE user_id=? AND steam_id=?",
        (1 if req.value else 0, now, uid, steamid))
    row = await db_one(
        "SELECT watch_online, watch_games, watch_ach, watch_vac FROM subscriptions "
        "WHERE user_id=? AND steam_id=?", (uid, steamid))
    return {"watching": {
        "online": bool(row["watch_online"]), "games": bool(row["watch_games"]),
        "ach": bool(row["watch_ach"]), "vac": bool(row["watch_vac"]),
    }}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host=HOST, port=PORT, log_level="info")