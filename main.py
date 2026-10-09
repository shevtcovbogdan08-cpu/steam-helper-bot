"""
Steam Mini App — v10.
Добавлено: timecreated в profile, /api/badges (значки Steam + XP).
"""

import asyncio
import os
import time
import random
import sqlite3
import logging
import threading
import json as _json
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import requests
from requests.adapters import HTTPAdapter
import uvicorn
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart, Command
from aiogram.types import Message, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from aiogram.client.default import DefaultBotProperties


BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
PORT = int(os.getenv("PORT", "3000"))
MONITOR_INTERVAL = int(os.getenv("MONITOR_INTERVAL", "600"))
REGIONS_ORDER = ["ru", "kz", "us"]
REGION = "ru"
DB_FILE = "steam_monitor.db"

if not BOT_TOKEN:
    raise ValueError("Не задана BOT_TOKEN")
if not STEAM_API_KEY:
    raise ValueError("Не задана STEAM_API_KEY")
if not WEBAPP_URL:
    raise ValueError("Не задана WEBAPP_URL")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamMiniApp")


# ============================================================
# CIRCUIT BREAKER ДЛЯ STORE API
# ============================================================
class StoreCircuitBreaker:
    def __init__(self, threshold=5, cooldown=15 * 60):
        self.threshold = threshold
        self.cooldown = cooldown
        self.consecutive_429 = 0
        self.blocked_until = 0
        self._lock = threading.Lock()

    def is_blocked(self):
        with self._lock:
            return time.time() < self.blocked_until

    def record_429(self):
        with self._lock:
            self.consecutive_429 += 1
            if self.consecutive_429 >= self.threshold and time.time() >= self.blocked_until:
                self.blocked_until = time.time() + self.cooldown
                log.warning(
                    f"⚠️ Store API забанен (429 × {self.consecutive_429}) → "
                    f"пауза {self.cooldown // 60} мин, работаем через SteamSpy"
                )
                self.consecutive_429 = 0

    def record_ok(self):
        with self._lock:
            if self.consecutive_429 > 0:
                self.consecutive_429 = 0

    def remaining(self):
        with self._lock:
            r = self.blocked_until - time.time()
            return max(0, int(r))


_store_breaker = StoreCircuitBreaker(threshold=5, cooldown=15 * 60)


# ============================================================
# ИСКЛЮЧЕНИЕ ДЛЯ ПРИВАТНЫХ ПРОФИЛЕЙ
# ============================================================
class PrivateProfile(Exception):
    pass


def _is_private_error(e):
    err = str(e).lower()
    return ("приватный" in err or "403" in err or "private" in err)


def private_response(msg="Профиль скрыт настройками приватности Steam"):
    return JSONResponse({"error": msg, "private": True}, status_code=403)


# ============================================================
# СЕССИЯ + ДИСК-КЭШ
# ============================================================
_session = requests.Session()
_adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64, max_retries=2)
_session.mount("https://", _adapter)
_session.mount("http://", _adapter)

_DISK_CACHE_FILE = "steam_cache.json"
_disk_cache = {}
_disk_lock = threading.Lock()
_disk_loaded = False
_disk_dirty = False


def _load_disk_cache():
    global _disk_cache, _disk_loaded
    if _disk_loaded:
        return
    with _disk_lock:
        if _disk_loaded:
            return
        try:
            if os.path.exists(_DISK_CACHE_FILE):
                with open(_DISK_CACHE_FILE, "r", encoding="utf-8") as f:
                    _disk_cache = _json.load(f)
                log.info(f"Диск-кэш загружен: {len(_disk_cache)} записей")
        except Exception as e:
            log.warning(f"disk cache load: {e}")
            _disk_cache = {}
        _disk_loaded = True


def disk_cache_get(key, ttl):
    _load_disk_cache()
    v = _disk_cache.get(key)
    if not v:
        return None
    if time.time() - v.get("ts", 0) > ttl:
        return None
    return v.get("data")


def disk_cache_set(key, data):
    global _disk_dirty
    _load_disk_cache()
    with _disk_lock:
        _disk_cache[key] = {"ts": time.time(), "data": data}
        _disk_dirty = True


async def _disk_cache_saver():
    global _disk_dirty
    while True:
        await asyncio.sleep(30)
        if not _disk_dirty:
            continue
        try:
            with _disk_lock:
                snapshot = dict(_disk_cache)
                _disk_dirty = False
            tmp = _DISK_CACHE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                _json.dump(snapshot, f, ensure_ascii=False)
            os.replace(tmp, _DISK_CACHE_FILE)
        except Exception as e:
            log.warning(f"disk cache save: {e}")


# ============================================================
# БД
# ============================================================
_db_lock = threading.Lock()


def init_db():
    with _db_lock:
        conn = sqlite3.connect(DB_FILE)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS subscriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                steam_id TEXT NOT NULL,
                nickname TEXT DEFAULT '',
                watch_vac INTEGER DEFAULT 0,
                watch_ach INTEGER DEFAULT 0,
                last_vac_status INTEGER DEFAULT 0,
                last_achievements INTEGER DEFAULT 0,
                last_games_count INTEGER DEFAULT 0,
                last_check INTEGER DEFAULT 0,
                created_at INTEGER NOT NULL,
                UNIQUE(chat_id, steam_id)
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_steam_id ON subscriptions(steam_id)")
        conn.commit()
        conn.close()
        log.info("БД инициализирована")


def db_query(sql, params=(), fetch=False):
    with _db_lock:
        conn = sqlite3.connect(DB_FILE)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(sql, params)
        result = [dict(r) for r in cur.fetchall()] if fetch else cur.lastrowid
        conn.commit()
        conn.close()
        return result


def add_or_update_subscription(chat_id, steam_id, nickname, watch_vac=None, watch_ach=None):
    existing = db_query("SELECT * FROM subscriptions WHERE chat_id=? AND steam_id=?",
                        (chat_id, steam_id), fetch=True)
    if existing:
        sets, vals = ["nickname=?"], [nickname]
        if watch_vac is not None:
            sets.append("watch_vac=?"); vals.append(1 if watch_vac else 0)
        if watch_ach is not None:
            sets.append("watch_ach=?"); vals.append(1 if watch_ach else 0)
        vals.extend([chat_id, steam_id])
        db_query(f"UPDATE subscriptions SET {','.join(sets)} WHERE chat_id=? AND steam_id=?",
                 tuple(vals))
    else:
        db_query("""INSERT INTO subscriptions
                    (chat_id, steam_id, nickname, watch_vac, watch_ach, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)""",
                 (chat_id, steam_id, nickname, 1 if watch_vac else 0,
                  1 if watch_ach else 0, int(time.time())))


def remove_subscription(chat_id, steam_id):
    db_query("DELETE FROM subscriptions WHERE chat_id=? AND steam_id=?",
             (chat_id, steam_id))


def get_user_subscriptions(chat_id):
    return db_query("SELECT * FROM subscriptions WHERE chat_id=?",
                    (chat_id,), fetch=True)


def get_all_subscriptions():
    return db_query("SELECT * FROM subscriptions", fetch=True)


# ============================================================
# USER-AGENT
# ============================================================
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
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
        r = _session.get("https://open.er-api.com/v6/latest/USD", timeout=10)
        data = r.json()
        if data.get("result") == "success":
            rub = data["rates"].get("RUB", 95.0)
            eur = data["rates"].get("EUR", 0.92)
            _rates_cache["usd_to_rub"] = rub
            _rates_cache["eur_to_rub"] = rub / eur if eur else 100.0
        r2 = _session.get("https://open.er-api.com/v6/latest/KZT", timeout=10)
        data2 = r2.json()
        if data2.get("result") == "success":
            _rates_cache["kzt_to_rub"] = data2["rates"].get("RUB", 0.20)
        _rates_cache["ts"] = now
    except Exception as e:
        log.warning(f"Ошибка курса: {e}")
        _rates_cache["ts"] = now


# ============================================================
# ШРИФТЫ
# ============================================================
_FONT_PATHS_BOLD = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "DejaVuSans-Bold.ttf",
    "arialbd.ttf",
    "Arial Bold.ttf",
]
_FONT_PATHS_REGULAR = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/TTF/DejaVuSans.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "DejaVuSans.ttf",
    "arial.ttf",
    "Arial.ttf",
]


def _load_font(size, bold=False):
    from PIL import ImageFont
    for p in (_FONT_PATHS_BOLD if bold else _FONT_PATHS_REGULAR):
        try:
            return ImageFont.truetype(p, size)
        except Exception:
            continue
    return ImageFont.load_default()


# ============================================================
# STEAM API
# ============================================================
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
        r = None
        for attempt in range(retries):
            try:
                h = headers or get_random_headers()
                r = _session.get(url, params=params, timeout=timeout, headers=h)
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
        data = self._get(f"{self.BASE}/ISteamUser/ResolveVanityURL/v1/",
                         {"vanityurl": vanity})
        resp = data.get("response", {})
        if resp.get("success") != 1:
            raise Exception("Пользователь не найден")
        return resp["steamid"]

    def get_player_summary(self, steamid):
        data = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/",
                         {"steamids": steamid})
        players = data.get("response", {}).get("players", [])
        if not players:
            raise Exception("Пользователь не найден")
        return players[0]

    def get_player_bans(self, steamid):
        try:
            data = self._get(f"{self.BASE}/ISteamUser/GetPlayerBans/v1/",
                             {"steamids": steamid})
            players = data.get("players", [])
            return players[0] if players else {
                "VACBanned": False, "NumberOfVACBans": 0,
                "DaysSinceLastBan": 0, "NumberOfGameBans": 0,
            }
        except Exception:
            return {"VACBanned": False, "NumberOfVACBans": 0,
                    "DaysSinceLastBan": 0, "NumberOfGameBans": 0}

    def get_owned_games(self, steamid):
        data = self._get(f"{self.BASE}/IPlayerService/GetOwnedGames/v1/", {
            "steamid": steamid, "include_appinfo": 1,
            "include_played_free_games": 1, "include_free_sub": 1,
            "skip_unvetted_apps": "false", "format": "json",
        })
        resp = data.get("response", {})
        return resp.get("games", []), resp.get("game_count", 0)

    def get_friend_list(self, steamid):
        try:
            data = self._get(f"{self.BASE}/ISteamUser/GetFriendList/v1/",
                             {"steamid": steamid, "relationship": "friend"})
            friends = data.get("friendslist", {}).get("friends", [])
            return friends, None
        except Exception as e:
            err = str(e).lower()
            if "403" in err or "приватный" in err or "private" in err:
                return [], "Список друзей скрыт настройками приватности Steam"
            return [], "Не удалось загрузить список друзей"

    def get_friend_summaries(self, steamids):
        if not steamids:
            return []
        result = []
        for i in range(0, len(steamids), 100):
            chunk = steamids[i:i + 100]
            try:
                data = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/",
                                 {"steamids": ",".join(chunk)})
                result.extend(data.get("response", {}).get("players", []))
            except Exception as e:
                log.warning(f"Friend batch ({len(chunk)} шт) упал: {e} — перехожу на поштучно")
                for sid in chunk:
                    try:
                        d = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/",
                                      {"steamids": sid})
                        result.extend(d.get("response", {}).get("players", []))
                    except Exception:
                        continue
                    time.sleep(0.05)
        return result

    def get_player_achievements(self, steamid, appid, retries=2):
        for attempt in range(retries):
            try:
                data = self._get(f"{self.BASE}/ISteamUserStats/GetPlayerAchievements/v1/",
                                 {"steamid": steamid, "appid": appid, "l": "russian"})
                ps = data.get("playerstats", {})
                if ps.get("success") is False:
                    return []
                return ps.get("achievements", [])
            except Exception:
                if attempt < retries - 1:
                    time.sleep(0.5 + attempt)
                    continue
                return []

    def get_global_achievement_percentages(self, appid):
        try:
            r = _session.get(
                f"{self.BASE}/ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2/",
                params={"gameid": appid}, timeout=15,
                headers=get_random_headers()
            )
            r.raise_for_status()
            return r.json().get("achievementpercentages", {}).get("achievements", [])
        except Exception:
            return []

    def get_user_stats_for_game(self, steamid, appid):
        try:
            r = self._req(f"{self.BASE}/ISteamUserStats/GetUserStatsForGame/v2/",
                          {"steamid": steamid, "appid": appid})
            if r.status_code != 200:
                return None
            ps = r.json().get("playerstats", {})
            if not ps.get("stats"):
                return None
            return {s.get("name"): s.get("value") for s in ps["stats"]}
        except Exception:
            return None

    def get_steam_level_details(self, steamid):
        url = f"{self.BASE}/IPlayerService/GetBadges/v1/"
        try:
            data = self._get(url, {"steamid": steamid})
            resp = data.get("response", {})
            return {
                "player_level": resp.get("player_level", 0),
                "player_xp": resp.get("player_xp", 0),
                "xp_needed_to_level_up": resp.get("player_xp_needed_to_level_up", 0),
                "xp_needed_current_level": resp.get("player_xp_needed_current_level", 0),
                "badges": resp.get("badges", []) or [],
            }
        except Exception as e:
            log.warning(f"Steam level error for {steamid}: {e}")
            return None

    def _price_from_overview(self, pi):
        if not pi:
            return None
        cur = pi.get("currency", "")
        val = pi.get("initial", 0) / 100.0
        if val <= 0:
            return None
        if cur == "RUB":   return val
        if cur == "USD":   return val * _rates_cache["usd_to_rub"]
        if cur == "KZT":   return val * _rates_cache["kzt_to_rub"]
        if cur == "EUR":   return val * _rates_cache["eur_to_rub"]
        return None

    def _steamspy_price(self, appid):
        cache_key = f"spy_{appid}"
        cached = disk_cache_get(cache_key, _PRICE_TTL)
        if cached is not None:
            return cached
        try:
            r = _session.get(
                f"https://steamspy.com/api.php?request=appdetails&appid={appid}",
                timeout=10, headers=get_random_headers())
            if r.status_code != 200:
                return None
            data = r.json()
            price_cents = data.get("price", 0)
            if price_cents and int(price_cents) > 0:
                price_rub = (int(price_cents) / 100.0) * _rates_cache["usd_to_rub"]
                result = (price_rub, False)
                disk_cache_set(cache_key, result)
                return result
            if data.get("price") == 0 and data.get("owners"):
                result = (0.0, True)
                disk_cache_set(cache_key, result)
                return result
        except Exception:
            pass
        return None

    def get_game_price_rub(self, appid):
        cached = _price_cache.get(appid)
        if cached and time.time() - cached[2] < _PRICE_TTL:
            return cached[0], cached[1], "cache"

        if _store_breaker.is_blocked():
            spy = self._steamspy_price(appid)
            if spy is not None:
                _price_cache[appid] = (spy[0], spy[1], time.time())
                return spy[0], spy[1], "steamspy"
            _price_cache[appid] = (0.0, False, time.time())
            return 0.0, False, None

        url = f"{self.STORE}/appdetails"
        for cc in REGIONS_ORDER:
            for _ in range(2):
                try:
                    r = _session.get(url,
                                     params={"appids": appid, "cc": cc, "l": "russian"},
                                     timeout=12, headers=get_random_headers())
                    if r.status_code == 429:
                        _store_breaker.record_429()
                        time.sleep(1)
                        break
                    if r.status_code != 200:
                        time.sleep(0.5)
                        continue
                    app_data = r.json().get(str(appid), {})
                    if not app_data.get("success"):
                        break
                    info = app_data.get("data", {})
                    if info.get("is_free"):
                        _price_cache[appid] = (0.0, True, time.time())
                        _store_breaker.record_ok()
                        return 0.0, True, cc
                    price_rub = self._price_from_overview(info.get("price_overview"))
                    if price_rub:
                        _price_cache[appid] = (price_rub, False, time.time())
                        _store_breaker.record_ok()
                        return price_rub, False, cc
                    break
                except Exception:
                    time.sleep(0.5)
                    continue

        spy = self._steamspy_price(appid)
        if spy is not None:
            _price_cache[appid] = (spy[0], spy[1], time.time())
            return spy[0], spy[1], "steamspy"
        _price_cache[appid] = (0.0, False, time.time())
        return 0.0, False, None

    def _fetch_prices_chunk(self, chunk, cc, max_retries=2):
        for attempt in range(max_retries):
            try:
                r = _session.get(
                    f"{self.STORE}/appdetails",
                    params={
                        "appids": ",".join(map(str, chunk)),
                        "cc": cc, "l": "russian",
                        "filters": "price_overview,basic",
                    },
                    timeout=30, headers=get_random_headers())

                if r.status_code == 429:
                    _store_breaker.record_429()
                    time.sleep(2 + attempt * 2)
                    continue

                if r.status_code != 200:
                    time.sleep(1)
                    continue

                data = r.json()
                out = {}
                for appid in chunk:
                    item = data.get(str(appid), {})
                    if not item.get("success"):
                        continue
                    info = item.get("data", {}) or {}
                    if info.get("is_free"):
                        out[appid] = (0.0, True)
                        continue
                    price = self._price_from_overview(info.get("price_overview"))
                    if price and price > 0:
                        out[appid] = (price, False)
                _store_breaker.record_ok()
                return out
            except Exception as e:
                log.debug(f"batch {cc} err: {e}")
                time.sleep(2 + attempt)
        return {}

    def get_game_prices_batch(self, appids):
        appids = [a for a in appids if a]
        if not appids:
            return {}

        out = {}
        missing = []

        for a in appids:
            cached = _price_cache.get(a)
            if cached and time.time() - cached[2] < _PRICE_TTL:
                out[a] = (cached[0], cached[1], "cache")
            else:
                missing.append(a)

        still_missing = []
        for a in missing:
            disk_val = disk_cache_get(f"price_{a}", _PRICE_TTL)
            if disk_val is not None:
                out[a] = (disk_val[0], disk_val[1], "disk")
                _price_cache[a] = (disk_val[0], disk_val[1], time.time())
            else:
                still_missing.append(a)
        missing = still_missing

        if not _store_breaker.is_blocked() and missing:
            for cc in REGIONS_ORDER:
                if _store_breaker.is_blocked():
                    log.info("Store API отвалился в процессе — переходим на SteamSpy")
                    break
                still = [a for a in missing if a not in out]
                if not still:
                    break
                chunks = [still[i:i + 100] for i in range(0, len(still), 100)]
                for idx, chunk in enumerate(chunks):
                    if _store_breaker.is_blocked():
                        break
                    got = self._fetch_prices_chunk(chunk, cc)
                    for appid, (price, is_free) in got.items():
                        out[appid] = (price, is_free, cc)
                    if idx < len(chunks) - 1 and not _store_breaker.is_blocked():
                        time.sleep(1.0)

        still_missing = [a for a in appids if a not in out]
        if still_missing:
            if _store_breaker.is_blocked():
                log.info(f"SteamSpy режим: {len(still_missing)} игр через SteamSpy")
            else:
                log.info(f"SteamSpy fallback: {len(still_missing)} игр")

            def fetch_spy(appid):
                try:
                    spy = self._steamspy_price(appid)
                    if spy is not None:
                        return appid, spy[0], spy[1]
                except Exception:
                    pass
                return appid, 0.0, False

            with ThreadPoolExecutor(max_workers=6) as ex:
                for appid, price, is_free in ex.map(fetch_spy, still_missing):
                    out[appid] = (price, is_free, "steamspy")
                    if price > 0 or is_free:
                        _price_cache[appid] = (price, is_free, time.time())
                        disk_cache_set(f"price_{appid}", (price, is_free))

        for a in appids:
            out.setdefault(a, (0.0, False, None))

        for appid, (price, is_free, _) in out.items():
            _price_cache[appid] = (price, is_free, time.time())
            disk_cache_set(f"price_{appid}", (price, is_free))

        return out

    def get_inventory_items(self, steamid, appid=730, contextid=2):
        cache_key = f"inv_{steamid}_{appid}_{contextid}"
        cached = disk_cache_get(cache_key, 30 * 60)
        if cached is not None:
            return cached

        for attempt in range(3):
            try:
                r = _session.get(
                    f"{self.COMMUNITY}/inventory/{steamid}/{appid}/{contextid}",
                    params={"l": "russian", "count": 500}, timeout=20,
                    headers=get_random_headers())
                if r.status_code == 429:
                    time.sleep(2 + attempt * 2)
                    continue
                if r.status_code != 200:
                    return []
                data = r.json()
                assets = data.get("assets", [])
                descriptions = data.get("descriptions", [])
                if not assets or not descriptions:
                    disk_cache_set(cache_key, [])
                    return []
                desc_map = {}
                for d in descriptions:
                    key = f"{d.get('classid')}_{d.get('instanceid')}"
                    desc_map[key] = {
                        "name": d.get("market_hash_name") or d.get("name", "Unknown"),
                        "icon": d.get("icon_url", ""),
                    }
                items = []
                for a in assets:
                    key = f"{a.get('classid')}_{a.get('instanceid')}"
                    info = desc_map.get(key, {})
                    items.append({
                        "name": info.get("name", "Unknown"),
                        "icon": info.get("icon", ""),
                        "amount": int(a.get("amount", 1)),
                    })
                disk_cache_set(cache_key, items)
                return items
            except Exception:
                time.sleep(1 + attempt)
                continue
        return []

    def get_market_price_rub(self, market_hash_name, appid=730, currency=5):
        key = f"mkt_{appid}_{market_hash_name}"
        cached = disk_cache_get(key, 6 * 3600)
        if cached is not None:
            return cached
        try:
            r = _session.get(f"{self.COMMUNITY}/market/priceoverview/",
                             params={"appid": appid, "currency": currency,
                                      "market_hash_name": market_hash_name},
                             timeout=15, headers=get_random_headers())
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
                val = float(clean)
                disk_cache_set(key, val)
                return val
            except ValueError:
                return 0.0
        except Exception:
            return 0.0


api = SteamAPI(STEAM_API_KEY)


def resolve_id(text: str) -> str:
    text = (text or "").strip().rstrip("/")
    if not text:
        return text

    if "steamcommunity.com" in text:
        if "/id/" in text:
            vanity = text.split("/id/")[-1].strip("/").split("/")[0]
            try:
                return api.resolve_vanity(vanity)
            except Exception:
                return vanity
        if "/profiles/" in text:
            return text.split("/profiles/")[-1].strip("/").split("/")[0]

    if text.isdigit() and len(text) == 17:
        return text

    try:
        return api.resolve_vanity(text)
    except Exception:
        return text


# ============================================================
# ЕДИНЫЙ СКАН ДОСТИЖЕНИЙ
# ============================================================
_scan_cache = {}
_SCAN_TTL = 6 * 3600


def scan_achievements_cached(steam_id, games, max_games=None, force_all=False):
    key = f"scan_v3_{steam_id}_{max_games or 'all'}"
    v = _scan_cache.get(key)
    if v and time.time() - v[0] < _SCAN_TTL:
        return v[1]
    disk_v = disk_cache_get(key, _SCAN_TTL)
    if disk_v is not None:
        _scan_cache[key] = (time.time(), disk_v)
        return disk_v

    all_games = [g for g in games if g.get("appid")]
    played = sorted([g for g in all_games if g.get("playtime_forever", 0) > 0],
                    key=lambda g: g.get("playtime_forever", 0), reverse=True)
    unplayed = [g for g in all_games if g.get("playtime_forever", 0) == 0]

    if max_games:
        played = played[:max_games]

    if force_all or len(all_games) <= 400:
        to_scan = played + unplayed
    else:
        to_scan = played

    result = {
        "platinums": [], "rare": [], "total_achievements": 0,
        "per_game": {}, "scanned_games": 0, "failed_games": 0,
    }

    def process(g):
        appid = g["appid"]
        try:
            achs = api.get_player_achievements(steam_id, appid, retries=2)
            if not achs:
                return {"_skip": True}
            achieved_list = [a for a in achs if a.get("achieved") in (1, True, "1")]
            achieved = len(achieved_list)
            total = len(achs)
            is_plat = total > 0 and achieved == total

            rare_local = []
            if 0 < achieved < total:
                try:
                    perc_list = api.get_global_achievement_percentages(appid)
                    perc_map = {p.get("name", ""): p.get("percent", 100.0)
                                for p in perc_list}
                    for a in achieved_list:
                        api_n = a.get("apiname", "")
                        p = float(perc_map.get(api_n, 100.0))
                        if p < 5.0:
                            rare_local.append({
                                "game": g.get("name", "—"),
                                "name": a.get("name") or api_n,
                                "percent": p,
                            })
                except Exception:
                    pass

            return {
                "appid": appid,
                "name": g.get("name", "—"),
                "hours": round(g.get("playtime_forever", 0) / 60, 1),
                "achieved": achieved, "total": total,
                "is_platinum": is_plat, "rare": rare_local,
                "percent": round(achieved / total * 100, 1) if total else 0.0,
            }
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=32) as ex:
        for r in ex.map(process, to_scan):
            if not r:
                result["failed_games"] += 1
                continue
            if r.get("_skip"):
                continue
            result["scanned_games"] += 1
            result["total_achievements"] += r["achieved"]
            result["per_game"][str(r["appid"])] = r
            if r["is_platinum"]:
                result["platinums"].append({
                    "name": r["name"], "achieved": r["achieved"],
                    "total": r["total"], "hours": r["hours"],
                })
            result["rare"].extend(r["rare"])

    result["platinums"].sort(key=lambda x: x["hours"], reverse=True)
    result["rare"].sort(key=lambda x: x["percent"])
    _scan_cache[key] = (time.time(), result)
    disk_cache_set(key, result)
    return result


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
        "Нажми кнопку — открою приложение.\n\n"
        "🔔 Внутри можно подписаться на:\n"
        "• 🛡 VAC-мониторинг\n"
        "• 🏆 Уведомления о достижениях\n\n"
        "📋 Команды:\n"
        "/my_watch — твои подписки",
        reply_markup=keyboard,
    )


@dp.message(Command("my_watch"))
async def cmd_my_watch(message: Message):
    subs = get_user_subscriptions(message.chat.id)
    if not subs:
        await message.answer("📭 У тебя нет подписок.\n\n"
                              "Открой мини-приложение → кнопки в профиле")
        return
    text = "🔔 <b>Твои подписки:</b>\n\n"
    for s in subs:
        marks = []
        if s["watch_vac"]: marks.append("🛡 VAC")
        if s["watch_ach"]: marks.append("🏆 Достижения")
        text += f"• <b>{s['nickname']}</b>\n   {', '.join(marks)}\n\n"
    await message.answer(text)


async def start_bot():
    try:
        await bot.delete_webhook(drop_pending_updates=True)
    except Exception:
        pass
    log.info("Telegram-бот запущен")
    await dp.start_polling(bot, allowed_updates=["message", "callback_query"])


# ============================================================
# МОНИТОРИНГ
# ============================================================
async def monitor_subscriptions():
    log.info(f"Мониторинг запущен, интервал {MONITOR_INTERVAL} сек")
    while True:
        try:
            await asyncio.sleep(MONITOR_INTERVAL)
            subs = await asyncio.to_thread(get_all_subscriptions)
            if not subs:
                continue
            log.info(f"Проверяю {len(subs)} подписок...")
            by_steam = {}
            for s in subs:
                by_steam.setdefault(s["steam_id"], []).append(s)
            for steam_id, user_subs in by_steam.items():
                try:
                    bans = await asyncio.to_thread(api.get_player_bans, steam_id)
                    vac_now = 1 if bans.get("VACBanned") else 0
                    try:
                        games, games_count = await asyncio.to_thread(api.get_owned_games, steam_id)
                    except Exception as e:
                        if _is_private_error(e):
                            continue
                        raise
                    games_count = games_count or 0
                    need_ach = any(u["watch_ach"] for u in user_subs)
                    ach_count = None
                    if need_ach and games:
                        top = sorted([g for g in games if g.get("appid")],
                                     key=lambda g: g.get("playtime_forever", 0),
                                     reverse=True)[:30]
                        def count_ach(g):
                            try:
                                achs = api.get_player_achievements(steam_id, g["appid"])
                                return sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                            except Exception:
                                return 0
                        with ThreadPoolExecutor(max_workers=10) as ex:
                            ach_count = sum(ex.map(count_ach, top))
                    for s in user_subs:
                        if s["watch_vac"]:
                            if vac_now == 1 and not s["last_vac_status"]:
                                await bot.send_message(s["chat_id"],
                                    f"🚨 <b>VAC-БАН!</b>\n\n👤 {s['nickname']}\n"
                                    f"🆔 <code>{steam_id}</code>\n\n"
                                    f"⚠️ Появился VAC-бан ({bans.get('NumberOfVACBans', 0)} шт.)")
                            elif vac_now == 0 and s["last_vac_status"]:
                                await bot.send_message(s["chat_id"],
                                    f"✅ <b>VAC снят</b>\n\n👤 {s['nickname']}")
                        if s["watch_ach"] and ach_count is not None:
                            if s["last_achievements"] and ach_count > s["last_achievements"]:
                                diff = ach_count - s["last_achievements"]
                                await bot.send_message(s["chat_id"],
                                    f"🏆 <b>Новые достижения!</b>\n\n"
                                    f"👤 {s['nickname']}\n➕ +{diff} (всего: {ach_count})")
                        if s["last_games_count"] and games_count > s["last_games_count"]:
                            diff = games_count - s["last_games_count"]
                            await bot.send_message(s["chat_id"],
                                f"🎮 <b>+{diff} игр в библиотеке</b>\n\n👤 {s['nickname']}")
                        db_query("""UPDATE subscriptions
                                   SET last_vac_status=?, last_achievements=?,
                                       last_games_count=?, last_check=?, nickname=?
                                   WHERE id=?""",
                                 (vac_now, ach_count if ach_count is not None else s["last_achievements"],
                                  games_count, int(time.time()), s["nickname"], s["id"]))
                except Exception as e:
                    log.warning(f"Monitor {steam_id}: {e}")
        except Exception as e:
            log.error(f"Monitor loop: {e}")
            await asyncio.sleep(60)


# ============================================================
# FASTAPI
# ============================================================
app = FastAPI(title="Steam Mini App")
app.add_middleware(CORSMiddleware, allow_origins=["*"],
                    allow_methods=["*"], allow_headers=["*"])


def get_chat_id(init_data: str):
    try:
        from urllib.parse import parse_qs
        import json as _json2
        params = parse_qs(init_data)
        user_json = params.get("user", [None])[0]
        if not user_json:
            return None
        return int(_json2.loads(user_json).get("id"))
    except Exception:
        return None


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    try:
        with open("index.html", "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return HTMLResponse("<h1>index.html не найден</h1>", status_code=500)


@app.get("/favicon.ico")
async def favicon():
    return Response(status_code=204)


@app.get("/health")
async def health():
    return {"status": "ok",
            "usd_to_rub": round(_rates_cache["usd_to_rub"], 2),
            "price_cache_size": len(_price_cache),
            "scan_cache_size": len(_scan_cache),
            "disk_cache_size": len(_disk_cache),
            "store_api_blocked": _store_breaker.is_blocked(),
            "store_api_unblock_in": _store_breaker.remaining(),
            "subscriptions": len(get_all_subscriptions())}


# ============================================================
# ПОДПИСКИ
# ============================================================
@app.post("/api/subscribe")
async def api_subscribe(request: Request):
    try:
        data = await request.json()
        init_data = data.get("initData", "")
        raw = (data.get("steam_id") or "").strip()
        watch_vac = bool(data.get("watch_vac", False))
        watch_ach = bool(data.get("watch_ach", False))
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")
        chat_id = get_chat_id(init_data)
        if not chat_id:
            raise HTTPException(status_code=400, detail="Нет Telegram user")
        steam_id = await asyncio.to_thread(resolve_id, raw)
        profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        nickname = profile.get("personaname", "—")
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)
        vac_now = 1 if bans.get("VACBanned") else 0
        try:
            games, games_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception:
            games, games_count = [], 0
        games_count = games_count or 0
        ach_count = 0
        if watch_ach and games:
            top = sorted([g for g in games if g.get("appid")],
                         key=lambda g: g.get("playtime_forever", 0),
                         reverse=True)[:30]
            def count_ach(g):
                try:
                    achs = api.get_player_achievements(steam_id, g["appid"])
                    return sum(1 for a in achs if a.get("achieved") in (1, True, "1"))
                except Exception:
                    return 0
            with ThreadPoolExecutor(max_workers=10) as ex:
                ach_count = sum(ex.map(count_ach, top))
        add_or_update_subscription(chat_id, steam_id, nickname, watch_vac, watch_ach)
        db_query("""UPDATE subscriptions
                   SET last_vac_status=?, last_achievements=?, last_games_count=?, last_check=?
                   WHERE chat_id=? AND steam_id=?""",
                 (vac_now, ach_count, games_count, int(time.time()), chat_id, steam_id))
        return JSONResponse({"status": "ok", "nickname": nickname,
                              "watch_vac": watch_vac, "watch_ach": watch_ach,
                              "current": {"vac": bool(vac_now),
                                           "achievements": ach_count,
                                           "games": games_count}})
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_subscribe")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/unsubscribe")
async def api_unsubscribe(request: Request):
    try:
        data = await request.json()
        chat_id = get_chat_id(data.get("initData", ""))
        raw = (data.get("steam_id") or "").strip()
        if not chat_id:
            raise HTTPException(status_code=400, detail="Нет chat_id")
        steam_id = await asyncio.to_thread(resolve_id, raw)
        remove_subscription(chat_id, steam_id)
        return JSONResponse({"status": "ok"})
    except HTTPException:
        raise
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ПРОФИЛЬ (+ timecreated)
# ============================================================
@app.post("/api/profile")
async def api_profile(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(status_code=400, detail="steam_id обязателен")
        steam_id = await asyncio.to_thread(resolve_id, raw)
        try:
            profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        except Exception as e:
            err = str(e).lower()
            if "приватный" in err or "403" in err:
                return private_response()
            return JSONResponse({"error": "Профиль не найден. Проверь SteamID или ссылку"},
                                 status_code=404)
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)
        chat_id = get_chat_id(data.get("initData", ""))
        sub_vac = sub_ach = False
        if chat_id:
            for s in get_user_subscriptions(chat_id):
                if s["steam_id"] == steam_id:
                    sub_vac = bool(s["watch_vac"])
                    sub_ach = bool(s["watch_ach"])
                    break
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
            "watch_vac": sub_vac, "watch_ach": sub_ach,
            "timecreated": profile.get("timecreated", 0),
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
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        if not games:
            return JSONResponse({"total": game_count, "top": [], "hours_total": 0, "hours_2weeks": 0})
        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]
        return JSONResponse({
            "total": game_count, "shown": len(games),
            "hours_total": round(total_hours, 1),
            "hours_2weeks": round(hours_2weeks, 1),
            "top": [{"name": g.get("name", "—"), "appid": g.get("appid"),
                     "hours": round(g.get("playtime_forever", 0) / 60, 1)} for g in top],
        })
    except Exception as e:
        log.exception("api_games")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ДРУЗЬЯ
# ============================================================
@app.post("/api/friends")
async def api_friends(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        friends, error_hint = await asyncio.to_thread(api.get_friend_list, steam_id)

        if not friends:
            return JSONResponse({
                "total": 0, "loaded": 0,
                "in_game": [], "online": [], "offline": [],
                "in_game_count": 0, "online_count": 0, "offline_count": 0,
                "hint": error_hint or "Список друзей пуст",
            })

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
            if game: in_game.append({**entry, "game": game})
            elif state == 1: online.append(entry)
            else: offline.append(entry)
        for lst in (in_game, online, offline):
            lst.sort(key=lambda x: x["name"].lower())

        return JSONResponse({
            "total": len(friends), "loaded": len(profiles),
            "in_game": in_game[:500], "online": online[:500], "offline": offline[:500],
            "in_game_count": len(in_game), "online_count": len(online),
            "offline_count": len(offline),
        })
    except Exception as e:
        log.exception("api_friends")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friends_top")
async def api_friends_top(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        friends, _hint = await asyncio.to_thread(api.get_friend_list, steam_id)
        if not friends:
            return JSONResponse({"top": []})
        friend_ids = [f["steamid"] for f in friends[:20]]
        def load_hours(fid):
            try:
                p = api.get_player_summary(fid)
                g, c = api.get_owned_games(fid)
                h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
                return {"steam_id": fid, "nickname": p.get("personaname", "—"),
                         "avatar": p.get("avatar", ""), "hours": h, "games": c}
            except Exception:
                return None
        with ThreadPoolExecutor(max_workers=10) as ex:
            results = list(ex.map(load_hours, friend_ids))
        top = [r for r in results if r][:20]
        top.sort(key=lambda x: x["hours"], reverse=True)
        return JSONResponse({"top": top})
    except Exception as e:
        log.exception("api_friends_top")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЦЕЛИ
# ============================================================
@app.post("/api/goals")
async def api_goals(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        if not games:
            return JSONResponse({"goals": []})

        goals = []
        abandoned = [g for g in games if g.get("playtime_forever", 0) == 0]
        if abandoned:
            goals.append({
                "icon": "🎮", "title": "Заброшенные игры",
                "current": 0, "target": min(5, len(abandoned)),
                "unit": f"из {len(abandoned)} не запускал",
                "hint": "Пройди хотя бы 5 игр из заброшенных",
            })
        played_recent = [g for g in games if g.get("playtime_2weeks", 0) > 0]
        if played_recent:
            goals.append({
                "icon": "🔥", "title": "Серия активности",
                "current": len(played_recent), "target": 7,
                "unit": "из 7 (за 2 недели)",
                "hint": "Играй в 7+ игр за 2 недели",
            })

        level_data = await asyncio.to_thread(api.get_steam_level_details, steam_id)
        if level_data:
            current_lvl = level_data["player_level"]
            xp_current = level_data["player_xp"]
            xp_current_floor = level_data["xp_needed_current_level"]
            xp_next_ceiling = level_data["xp_needed_to_level_up"]
            xp_in_level = xp_current - xp_current_floor
            xp_needed = xp_next_ceiling - xp_current_floor
            percent = round(xp_in_level / xp_needed * 100, 1) if xp_needed > 0 else 0
            xp_left = xp_next_ceiling - xp_current
            goals.append({
                "icon": "🎖️",
                "title": f"Уровень Steam: {current_lvl}",
                "current": xp_in_level, "target": xp_needed,
                "unit": f"XP (осталось {xp_left})",
                "hint": f"Прогресс: {percent}% • всего XP: {xp_current}",
            })

        scan = await asyncio.to_thread(scan_achievements_cached, steam_id, games, 100)
        high = []
        for g in scan["per_game"].values():
            if 0 < g["achieved"] < g["total"] and g["percent"] >= 50:
                high.append({
                    "name": g["name"], "achieved": g["achieved"],
                    "total": g["total"], "percent": g["percent"],
                    "left": g["total"] - g["achieved"],
                })
        high.sort(key=lambda x: x["percent"], reverse=True)
        for hp in high[:5]:
            goals.append({
                "icon": "🎯",
                "title": f"До 100% в {hp['name'][:30]}",
                "current": hp["achieved"], "target": hp["total"],
                "unit": f"осталось {hp['left']}",
                "hint": f"Прогресс: {hp['percent']}%",
            })
        return JSONResponse({"goals": goals})
    except Exception as e:
        log.exception("api_goals")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ДОСТИЖЕНИЯ
# ============================================================
@app.post("/api/achievements")
async def api_achievements(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        if not games:
            return JSONResponse({"platinums": 0, "total_achievements": 0,
                                  "scanned_games": 0, "total_games": game_count,
                                  "list": [], "rare": []})
        scan = await asyncio.to_thread(scan_achievements_cached, steam_id, games)
        return JSONResponse({
            "platinums": len(scan["platinums"]),
            "total_achievements": scan["total_achievements"],
            "scanned_games": scan["scanned_games"],
            "total_games": game_count,
            "list": scan["platinums"][:50],
            "rare": scan["rare"][:10],
        })
    except Exception as e:
        log.exception("api_achievements")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЦЕНЫ
# ============================================================
@app.post("/api/prices")
async def api_prices(request: Request):
    try:
        update_rates()
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, _ = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        appids = [g["appid"] for g in games if g.get("appid")]
        if not appids:
            return JSONResponse({"total_rub": 0.0, "priced": 0, "free": 0,
                                  "unavailable": 0, "checked": 0})

        prices = await asyncio.to_thread(api.get_game_prices_batch, appids)

        total_rub = 0.0
        priced = free = unavailable = 0
        for appid in appids:
            price, is_free, _src = prices.get(appid, (0.0, False, None))
            if is_free:
                free += 1
            elif price > 0:
                total_rub += price
                priced += 1
            else:
                unavailable += 1

        hint = None
        if _store_breaker.is_blocked() and priced > 0:
            hint = "Steam Store временно недоступен — цены через SteamSpy (приблизительно)"

        return JSONResponse({
            "total_rub": round(total_rub, 2),
            "priced": priced, "free": free,
            "unavailable": unavailable, "checked": len(appids),
            "hint": hint,
        })
    except Exception as e:
        log.exception("api_prices")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ИНВЕНТАРЬ
# ============================================================
@app.post("/api/inventory")
async def api_inventory(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        items = await asyncio.to_thread(api.get_inventory_items, steam_id, 730, 2)
        if not items:
            return JSONResponse({"total_count": 0, "unique_count": 0,
                                  "priced_count": 0, "total_rub": 0.0, "top": [],
                                  "hint": "Инвентарь пуст или скрыт"})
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
                seen.add(it["name"]); unique.append(it)
                if len(unique) >= 30: break
        prices = {}
        def fetch_price(it):
            price = api.get_market_price_rub(it["name"], appid=730, currency=5)
            time.sleep(0.8)
            return it["name"], price, it["amount"], it.get("icon", "")
        with ThreadPoolExecutor(max_workers=3) as ex:
            for name, price, amount, icon in ex.map(fetch_price, unique):
                if price > 0:
                    prices[name] = {"price": price, "amount": amount, "icon": icon}
        total_rub = sum(v["price"] * v["amount"] for v in prices.values())
        top = [{"name": k, "price": v["price"], "amount": v["amount"],
                "icon": v["icon"], "total": v["price"] * v["amount"]}
                for k, v in prices.items()]
        top.sort(key=lambda x: x["total"], reverse=True)
        return JSONResponse({
            "total_count": total_count, "unique_count": len(items),
            "priced_count": len(prices), "total_rub": round(total_rub, 2),
            "top": top[:20],
        })
    except Exception as e:
        log.exception("api_inventory")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# WISHLIST
# ============================================================
@app.post("/api/wishlist")
async def api_wishlist(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not steam_id:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        url = f"{api.BASE}/IWishlistService/GetWishlist/v1/"
        try:
            r = api._req(url, {"steamid": steam_id})
            if r.status_code != 200:
                return JSONResponse({"count": 0, "items": [], "total_rub": 0.0,
                                      "hint": "Wishlist недоступен или скрыт в настройках Steam"})
            json_data = r.json()
        except Exception as e:
            log.warning(f"Wishlist API error: {e}")
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0,
                                  "hint": "Wishlist недоступен"})

        if not isinstance(json_data, dict):
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0,
                                  "hint": "Wishlist пуст или скрыт"})
        resp = json_data.get("response", {})
        if not isinstance(resp, dict):
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0,
                                  "hint": "Wishlist пуст или скрыт"})
        items_raw = resp.get("items", [])
        if not isinstance(items_raw, list):
            items_raw = []
        if not items_raw:
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0,
                                  "hint": "Wishlist пуст или скрыт"})

        def get_priority(x):
            if not isinstance(x, dict):
                return 999
            p = x.get("priority", 999)
            return p if isinstance(p, int) else 999

        items_raw.sort(key=get_priority)
        top_items = [x for x in items_raw[:20] if isinstance(x, dict)]

        def fetch_item_info(item):
            appid = item.get("appid")
            if not appid:
                return None

            cache_key = f"wl_v2_{appid}"
            cached = disk_cache_get(cache_key, 24 * 3600)
            if cached is not None:
                return cached

            name = f"App {appid}"
            price = 0.0
            is_free = False

            if not _store_breaker.is_blocked():
                for cc in ["ru", "kz", "us"]:
                    try:
                        r = _session.get(
                            f"{api.STORE}/appdetails",
                            params={"appids": appid, "cc": cc, "l": "russian"},
                            timeout=10, headers=get_random_headers()
                        )
                        if r.status_code == 429:
                            _store_breaker.record_429()
                            break
                        if r.status_code != 200:
                            continue
                        d = r.json().get(str(appid), {})
                        if not d.get("success"):
                            continue
                        db = d.get("data", {}) or {}
                        real_name = db.get("name")
                        if real_name:
                            name = real_name
                        if db.get("is_free"):
                            is_free = True
                            price = 0.0
                            break
                        pi = db.get("price_overview")
                        if pi:
                            p = api._price_from_overview(pi)
                            if p and p > 0:
                                price = p
                                break
                    except Exception as e:
                        log.debug(f"wishlist {appid} cc={cc}: {e}")
                        continue

            if price == 0 and not is_free:
                spy = api._steamspy_price(appid)
                if spy is not None:
                    price, is_free = spy

            result = {"name": name, "price": round(price, 2), "is_free": is_free}
            disk_cache_set(cache_key, result)
            return result

        results = []
        with ThreadPoolExecutor(max_workers=5) as ex:
            for res in ex.map(fetch_item_info, top_items):
                if res:
                    results.append(res)

        total_rub = sum(x["price"] for x in results if x["price"] > 0)
        results.sort(key=lambda x: (x["price"] == 0, -x["price"]))

        return JSONResponse({
            "count": len(items_raw),
            "shown": len(results),
            "items": results,
            "total_rub": round(total_rub, 2),
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_wishlist")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЗНАЧКИ STEAM + УРОВЕНЬ
# ============================================================
@app.post("/api/badges")
async def api_badges(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not steam_id:
            raise HTTPException(status_code=400, detail="steam_id обязателен")

        lvl = await asyncio.to_thread(api.get_steam_level_details, steam_id) or {}
        level = lvl.get("player_level", 0)
        xp = lvl.get("player_xp", 0)
        xp_floor = lvl.get("xp_needed_current_level", 0)
        xp_top = lvl.get("xp_needed_to_level_up", 0)
        xp_in_level = max(0, xp - xp_floor)
        xp_needed = max(1, xp_top - xp_floor)
        progress = round(xp_in_level / xp_needed * 100, 1) if xp_needed else 0

        badges_raw = lvl.get("badges", []) or []
        badges = []
        for b in badges_raw:
            bid = int(b.get("badgeid", 0) or 0)
            if bid <= 0:
                continue
            badges.append({
                "badgeid": bid,
                "level": int(b.get("level", 1) or 1),
                "xp": int(b.get("xp", 0) or 0),
                "scarcity": int(b.get("scarcity", 0) or 0),
            })
        badges.sort(key=lambda x: (x["xp"], x["level"]), reverse=True)
        total_xp = sum(b["xp"] for b in badges)

        return JSONResponse({
            "level": level,
            "xp": xp,
            "xp_in_level": xp_in_level,
            "xp_needed": xp_needed,
            "progress": progress,
            "badges_count": len(badges),
            "total_xp": total_xp,
            "badges": badges[:30],
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_badges")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# CS2 STATS
# ============================================================
@app.post("/api/cs2_stats")
async def api_cs2_stats(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())

        stats_map = api.get_user_stats_for_game(steam_id, 730)
        if not stats_map:
            return JSONResponse({"games": []})

        fields_map = [
            ("total_kills", "🔫 Убийств"),
            ("total_deaths", "💀 Смертей"),
            ("total_wins", "🏆 Побед"),
            ("total_matches_played", "🎮 Матчей"),
            ("total_damage_done", "💥 Урона"),
            ("total_headshot_kills", "🎯 Хедшотов"),
            ("total_rounds_played", "⏱️ Раундов"),
            ("total_bombs_planted", "💣 Бомб заложено"),
            ("total_bombs_defused", "🧯 Бомб разминировано"),
            ("total_mvps", "⭐ MVP"),
            ("total_weapons_donated", "🎁 Оружия отдано"),
            ("total_money_earned", "💰 Денег заработано"),
            ("total_kills_knife", "🔪 Убийств ножом"),
            ("total_kills_taser", "⚡ Убийств тазером"),
            ("total_shots_fired", "🔫 Выстрелов сделано"),
            ("total_shots_hit", "🎯 Выстрелов в цель"),
        ]

        fields = [{"label": lbl, "value": stats_map[k]}
                  for k, lbl in fields_map if k in stats_map]

        k = stats_map.get("total_kills", 0)
        d = stats_map.get("total_deaths", 1) or 1
        hs = stats_map.get("total_headshot_kills", 0)
        if k or d > 1:
            fields.append({"label": "⚡ K/D", "value": round(k / d, 2)})
        if k:
            fields.append({"label": "🎯 HS %", "value": f"{round(hs / k * 100, 1)}%"})

        sf = stats_map.get("total_shots_fired", 0)
        sh = stats_map.get("total_shots_hit", 0)
        if sf and sh:
            fields.append({"label": "🎯 Точность", "value": f"{round(sh / sf * 100, 1)}%"})

        matches = stats_map.get("total_matches_played", 0)
        wins = stats_map.get("total_wins", 0)
        if matches:
            fields.append({"label": "🏅 Winrate", "value": f"{round(wins / matches * 100, 1)}%"})

        result = [{"name": "CS2", "fields": fields}]
        return JSONResponse({"games": result})
    except Exception as e:
        log.exception("api_cs2_stats")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# РЕДКОСТЬ
# ============================================================
@app.post("/api/rarity")
async def api_rarity(request: Request):
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        if not games:
            return JSONResponse({"score": 0, "percentile": 0, "rank": "Обычный",
                                  "games": 0, "hours": 0, "achievements": 0, "platinums": 0})
        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        scan = await asyncio.to_thread(scan_achievements_cached, steam_id, games, 100)
        total_ach = scan["total_achievements"]
        plats = len(scan["platinums"])
        score = game_count + total_hours * 0.3 + total_ach * 0.5 + plats * 20
        if score < 100: p, r = 10, "🐣 Новичок"
        elif score < 500: p, r = 40, "🎮 Обычный"
        elif score < 1500: p, r = 70, "🔥 Активный"
        elif score < 5000: p, r = 90, "💪 Хардкор"
        elif score < 15000: p, r = 98, "🏆 Профи"
        else: p, r = 99.9, "👑 Легенда Steam"
        return JSONResponse({"score": round(score, 1), "percentile": p, "rank": r,
                              "games": game_count, "hours": round(total_hours, 1),
                              "achievements": total_ach, "platinums": plats})
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# WRAPPED PNG
# ============================================================
@app.post("/api/wrapped")
async def api_wrapped(request: Request):
    from PIL import Image, ImageDraw
    import io as _io
    from datetime import datetime as _dt
    try:
        data = await request.json()
        steam_id = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            profile = await asyncio.to_thread(api.get_player_summary, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response()
            return JSONResponse({"error": "Профиль не найден"}, status_code=404)
        bans = await asyncio.to_thread(api.get_player_bans, steam_id)
        try:
            games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта настройками приватности")
            raise
        if not games:
            raise HTTPException(status_code=404, detail="Библиотека пуста")

        total_hours = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60

        scan = await asyncio.to_thread(scan_achievements_cached, steam_id, games, None)
        total_ach = scan["total_achievements"]
        platinums = len(scan["platinums"])

        W, H = 1200, 1800
        img = Image.new("RGB", (W, H), "#0f0f1e")
        draw = ImageDraw.Draw(img)

        for y in range(H):
            t = y / H
            draw.line([(0, y), (W, y)],
                       fill=(int(15 + 20 * t), int(15 + 5 * t), int(30 + 40 * t)))

        f_hero = _load_font(110, True)
        f_title = _load_font(64, True)
        f_sub = _load_font(36, True)
        f_body = _load_font(34)
        f_label = _load_font(30)
        f_small = _load_font(26)
        f_stat_val = _load_font(64, True)

        draw.text((60, 60), "STEAM", fill="#e94560", font=f_hero)
        draw.text((60, 190), "WRAPPED", fill="#ffffff", font=f_hero)
        draw.line([(60, 360), (W - 60, 360)], fill="#2a2a4a", width=3)

        draw.text((60, 410), profile.get("personaname", "—")[:30],
                   fill="#ffffff", font=f_title)
        draw.text((60, 500), f"SteamID: {steam_id}", fill="#a0a0b0", font=f_small)

        vac_banned = bans.get("VACBanned", False)
        vac_text = "VAC-БАН: ЕСТЬ" if vac_banned else "VAC: НЕТ"
        vac_color = "#e74c3c" if vac_banned else "#2ecc71"
        pad_x, pad_y = 24, 12
        bbox = draw.textbbox((0, 0), vac_text, font=f_small)
        bw = bbox[2] - bbox[0] + pad_x * 2
        bh = bbox[3] - bbox[1] + pad_y * 2
        draw.rounded_rectangle([(60, 560), (60 + bw, 560 + bh)],
                                radius=14, fill=vac_color)
        draw.text((60 + pad_x, 560 + pad_y - 2), vac_text, fill="#ffffff", font=f_small)

        draw.line([(60, 640), (W - 60, 640)], fill="#2a2a4a", width=3)

        stat_y0 = 700
        box_w = (W - 60 * 3) // 2
        box_h = 160
        stats = [
            ("Игр в библиотеке", f"{game_count}", "#e94560"),
            ("Всего часов", f"{int(total_hours):,}".replace(",", " "), "#2ecc71"),
            ("Достижений", f"{total_ach}", "#f39c12"),
            ("Платин (100%)", f"{platinums}", "#00b4ff"),
        ]
        for i, (label, value, color) in enumerate(stats):
            row = i // 2
            col = i % 2
            x = 60 + col * (box_w + 60)
            y = stat_y0 + row * (box_h + 30)
            draw.rounded_rectangle([(x, y), (x + box_w, y + box_h)],
                                    radius=20, fill="#1a1a2e",
                                    outline="#2a2a4a", width=2)
            draw.text((x + 40, y + 32), label, fill="#a0a0b0", font=f_label)
            draw.text((x + box_w - 40, y + 80), value,
                       fill=color, font=f_stat_val, anchor="ra")

        top_y = stat_y0 + 2 * (box_h + 30) + 40
        draw.text((60, top_y), "ТОП-5 ИГР ПО ЧАСАМ",
                   fill="#f39c12", font=f_sub)
        top_y += 70
        draw.line([(60, top_y), (W - 60, top_y)], fill="#2a2a4a", width=2)
        top_y += 30

        top5 = sorted(games, key=lambda g: g.get("playtime_forever", 0),
                       reverse=True)[:5]
        for i, g in enumerate(top5, 1):
            name = (g.get("name") or "—")[:42]
            hours = round(g.get("playtime_forever", 0) / 60, 1)
            y = top_y + (i - 1) * 78
            draw.text((60, y), f"{i}.", fill="#e94560", font=f_body)
            draw.text((120, y), name, fill="#ffffff", font=f_body)
            draw.text((W - 60, y), f"{hours} ч",
                       fill="#2ecc71", font=f_body, anchor="ra")

        draw.line([(60, H - 140), (W - 60, H - 140)], fill="#2a2a4a", width=2)
        draw.text((60, H - 100), "Steam Stats Bot",
                   fill="#e94560", font=f_small)
        draw.text((W - 60, H - 100), _dt.now().strftime("%d.%m.%Y"),
                   fill="#a0a0b0", font=f_small, anchor="ra")

        buf = _io.BytesIO()
        img.save(buf, format="PNG", optimize=True)
        buf.seek(0)
        return Response(
            content=buf.read(),
            media_type="image/png",
            headers={"Content-Disposition": f"inline; filename=wrapped_{steam_id}.png"},
        )
    except HTTPException:
        raise
    except Exception as e:
        log.exception("api_wrapped")
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# СРАВНЕНИЕ
# ============================================================
@app.post("/api/compare_multi")
async def api_compare_multi(request: Request):
    try:
        data = await request.json()
        ids_raw = data.get("steam_ids") or []
        if len(ids_raw) < 2:
            raise HTTPException(status_code=400, detail="Нужно минимум 2 SteamID")
        ids_raw = ids_raw[:5]
        def load(raw):
            try:
                sid = resolve_id(raw)
                p = api.get_player_summary(sid)
                b = api.get_player_bans(sid)
                try:
                    g, c = api.get_owned_games(sid)
                except Exception:
                    g, c = [], 0
                h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
                h2 = round(sum(x.get("playtime_2weeks", 0) for x in g) / 60, 1)
                return {"steam_id": sid, "nickname": p.get("personaname", "—"),
                         "avatar": p.get("avatarfull", ""), "games": c,
                         "hours": h, "hours_2weeks": h2,
                         "vac": b.get("VACBanned", False)}
            except Exception as e:
                return {"error": str(e), "nickname": raw[:20], "games": 0, "hours": 0}
        with ThreadPoolExecutor(max_workers=5) as ex:
            profiles = list(ex.map(load, ids_raw))
        valid = [p for p in profiles if "error" not in p]
        wg = max(valid, key=lambda p: p["games"]) if valid else None
        wh = max(valid, key=lambda p: p["hours"]) if valid else None
        return JSONResponse({"profiles": profiles,
                              "winner_games": wg["nickname"] if wg else None,
                              "winner_hours": wh["nickname"] if wh else None})
    except HTTPException:
        raise
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


# ============================================================
# ЗАПУСК
# ============================================================
async def main():
    init_db()
    _load_disk_cache()
    asyncio.create_task(asyncio.to_thread(update_rates))
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="warning")
    server = uvicorn.Server(config)
    log.info(f"Запуск на порту {PORT}")
    log.info(f"WebApp URL: {WEBAPP_URL}")
    await asyncio.gather(
        start_bot(),
        server.serve(),
        monitor_subscriptions(),
        _disk_cache_saver(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
