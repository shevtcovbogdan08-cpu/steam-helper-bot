"""Steam Mini App — исправленная версия."""
import asyncio, os, time, random, sqlite3, logging, threading, json as _json, csv, io
import hmac, hashlib
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from urllib.parse import parse_qsl, unquote

import requests
from requests.adapters import HTTPAdapter
import uvicorn
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from aiogram import Bot, Dispatcher
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message, InlineKeyboardButton, InlineKeyboardMarkup,
    WebAppInfo, MenuButtonWebApp,
)
from aiogram.client.default import DefaultBotProperties

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
PORT = int(os.getenv("PORT", "3000"))

MONITOR_INTERVAL  = int(os.getenv("MONITOR_INTERVAL", "3600"))
FAST_INTERVAL     = int(os.getenv("FAST_INTERVAL", "1800"))
SLOW_INTERVAL     = int(os.getenv("SLOW_INTERVAL", "21600"))
DIGEST_HOUR       = int(os.getenv("DIGEST_HOUR", "10"))
DISCOUNT_INTERVAL = int(os.getenv("DISCOUNT_INTERVAL", "86400"))

REGIONS_ORDER = ["ru", "kz", "us"]
DB_FILE = "steam_monitor.db"
MAX_GAMES_PER_PROFILE  = 3000
MAX_STEAMSPY_PER_BATCH = 300
MAX_ACH_SCAN           = 1000

# ✅ FIX #9: лимиты размеров in-memory кэшей
_MAX_PRICE_CACHE = 50_000
_MAX_SCAN_CACHE  = 500
_MAX_SCAN_PROGRESS = 500

# ====== RATE LIMITER ======
_rate_lock = threading.Lock()
_rate_window = []
RATE_LIMIT_PER_MIN = 300
RATE_LIMIT_WINDOW = 60


def _rate_limit_wait():
    # ✅ FIX #2: sleep ВНЕ лока, чтобы не блокировать пул
    wait = 0.0
    with _rate_lock:
        now = time.time()
        while _rate_window and _rate_window[0] < now - RATE_LIMIT_WINDOW:
            _rate_window.pop(0)
        if len(_rate_window) >= RATE_LIMIT_PER_MIN:
            wait = _rate_window[0] + RATE_LIMIT_WINDOW - now
    if wait > 0:
        time.sleep(wait)
        return _rate_limit_wait()  # рекурсивно перепроверить после ожидания
    with _rate_lock:
        _rate_window.append(time.time())


class _RateLimitedAdapter(HTTPAdapter):
    def send(self, request, **kwargs):
        try:
            if "steampowered.com" in (request.url or ""):
                _rate_limit_wait()
        except Exception:
            pass
        return super().send(request, **kwargs)


# ====== STEAM WAF ======
_steam_block_until = 0
_steam_block_lock = threading.Lock()
STEAM_BLOCK_SECONDS = 1800


class SteamBlockedError(Exception):
    pass


def _steam_is_blocked():
    with _steam_block_lock:
        return time.time() < _steam_block_until


def _steam_blocked_remaining():
    # ✅ FIX #16: читать _steam_block_until под локом
    with _steam_block_lock:
        return max(0, int(_steam_block_until - time.time()))


def _mark_steam_blocked(seconds=STEAM_BLOCK_SECONDS):
    global _steam_block_until
    with _steam_block_lock:
        now = time.time()
        if now < _steam_block_until:
            return False
        _steam_block_until = now + seconds
        log.error(f"🚫 Steam API ЗАБЛОКИРОВАН (WAF). Пауза {seconds // 60} мин.")
        return True


def _looks_like_waf_block(r):
    try:
        ctype = (r.headers.get("Content-Type") or "").lower()
        if "html" not in ctype:
            return False
        body = r.text[:2000].lower()
        return "access denied" in body or "you don't have permission" in body
    except Exception:
        return False


if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN missing")
if not STEAM_API_KEY:
    raise ValueError("STEAM_API_KEY missing")
if not WEBAPP_URL:
    raise ValueError("WEBAPP_URL missing")
if not WEBAPP_URL.startswith("https://"):
    raise ValueError("WEBAPP_URL must be https://")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("SteamMiniApp")


# ✅ FIX #1: валидация initData через HMAC
def _validate_init_data(init_data: str, max_age: int = 86400):
    """Проверяет подпись Telegram WebApp initData. Возвращает dict user или None."""
    if not init_data or not BOT_TOKEN:
        return None
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
        received_hash = pairs.pop("hash", None)
        if not received_hash:
            return None
        data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        computed = hmac.new(secret_key, data_check_string.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(computed, received_hash):
            return None
        # Дополнительно проверяем auth_date
        try:
            auth_date = int(pairs.get("auth_date", "0"))
            if auth_date and time.time() - auth_date > max_age:
                return None
        except Exception:
            pass
        user_raw = pairs.get("user")
        if not user_raw:
            return None
        return _json.loads(user_raw)
    except Exception:
        return None


def _limit_games(games, sid=""):
    if not games:
        return games
    if len(games) > MAX_GAMES_PER_PROFILE:
        log.warning(f"⚠️ {sid}: {len(games)} игр — обрезаю до {MAX_GAMES_PER_PROFILE}")
        return sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:MAX_GAMES_PER_PROFILE]
    return games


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
                self.consecutive_429 = 0

    def record_ok(self):
        with self._lock:
            if self.consecutive_429 > 0:
                self.consecutive_429 = 0


_store_breaker = StoreCircuitBreaker(5, 15 * 60)


def _is_private_error(e):
    if isinstance(e, SteamBlockedError):
        return False
    err = str(e).lower()
    return ("приватный" in err or "403" in err or "private" in err)


def private_response(msg="Профиль скрыт настройками приватности Steam"):
    return JSONResponse({"error": msg, "private": True}, status_code=403)


def blocked_response(msg="Steam временно недоступен. Попробуйте позже."):
    return JSONResponse({"error": msg, "blocked": True}, status_code=503)


_session = requests.Session()
_adapter = _RateLimitedAdapter(pool_connections=64, pool_maxsize=64, max_retries=1)
_session.mount("https://", _adapter)
# ✅ FIX #19: убран бесполезный mount http://

_DISK_CACHE_FILE = "steam_cache.json"
_disk_cache = {}
_disk_lock = threading.Lock()
_disk_loaded = False
_disk_dirty = False


def _load_disk_cache():
    global _disk_cache, _disk_loaded
    # ✅ FIX #17: флаг внутри лока
    with _disk_lock:
        if _disk_loaded:
            return
        try:
            if os.path.exists(_DISK_CACHE_FILE):
                with open(_DISK_CACHE_FILE, "r", encoding="utf-8") as f:
                    _disk_cache = _json.load(f)
        except Exception:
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
        # ✅ FIX #5: сбрасываем _disk_dirty ТОЛЬКО после успешной записи
        try:
            with _disk_lock:
                snapshot = dict(_disk_cache)
            tmp = _DISK_CACHE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                _json.dump(snapshot, f, ensure_ascii=False)
            os.replace(tmp, _DISK_CACHE_FILE)
            with _disk_lock:
                # Сбросить флаг только если за время записи новых изменений не появилось
                if snapshot.keys() == _disk_cache.keys():
                    _disk_dirty = False
        except Exception as e:
            log.warning(f"disk saver: {e}")


_db_lock = threading.Lock()


def init_db():
    with _db_lock:
        conn = sqlite3.connect(DB_FILE)
        cur = conn.cursor()
        cur.execute("""CREATE TABLE IF NOT EXISTS subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, steam_id TEXT NOT NULL,
            nickname TEXT DEFAULT '', watch_vac INTEGER DEFAULT 0, watch_ach INTEGER DEFAULT 0,
            last_vac_status INTEGER DEFAULT 0, last_achievements INTEGER DEFAULT 0,
            last_games_count INTEGER DEFAULT 0, last_check INTEGER DEFAULT 0, created_at INTEGER NOT NULL,
            UNIQUE(chat_id, steam_id))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS friend_watch (
            id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, steam_id TEXT NOT NULL,
            nickname TEXT DEFAULT '', watch_online INTEGER DEFAULT 1, watch_games INTEGER DEFAULT 1,
            watch_ach INTEGER DEFAULT 1, created_at INTEGER NOT NULL, UNIQUE(chat_id, steam_id))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS friend_state (
            chat_id INTEGER NOT NULL, steam_id TEXT NOT NULL, friend_id TEXT NOT NULL,
            personastate INTEGER DEFAULT 0, game TEXT DEFAULT '', games_count INTEGER DEFAULT 0,
            ach_count INTEGER DEFAULT 0, updated_at INTEGER,
            PRIMARY KEY (chat_id, steam_id, friend_id))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT, steam_id TEXT NOT NULL, ts INTEGER NOT NULL,
            games_count INTEGER, hours REAL, ach INTEGER, plats INTEGER, payload TEXT)""")
        cur.execute("""CREATE TABLE IF NOT EXISTS wishlist_discounts (
            chat_id INTEGER NOT NULL, steam_id TEXT NOT NULL, appid INTEGER NOT NULL, name TEXT,
            last_discount INTEGER DEFAULT 0, last_price REAL DEFAULT 0, updated_at INTEGER,
            PRIMARY KEY (chat_id, steam_id, appid))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS user_settings (
            chat_id INTEGER PRIMARY KEY, digest INTEGER DEFAULT 0, created_at INTEGER)""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_sid ON subscriptions(steam_id)")
        # ✅ FIX #15: удалён мёртвый DELETE FROM friend_state
        conn.commit()
        conn.close()
        log.info("БД готова")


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


USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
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
_PRICE_TTL = 3 * 86400
_SCAN_TTL  = 48 * 3600
_rates_cache = {"ts": 0, "usd_to_rub": 95.0, "kzt_to_rub": 0.20, "eur_to_rub": 100.0}

_MAX_PRICES_LOADING = set()
_ach_scan_running = set()
_scan_progress = {}


# ✅ FIX #9: обрезка кэшей
def _trim_dict(d, max_size):
    if len(d) <= max_size:
        return
    to_del = len(d) - max_size
    for k in list(d.keys())[:to_del]:
        d.pop(k, None)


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
        d2 = r2.json()
        if d2.get("result") == "success":
            _rates_cache["kzt_to_rub"] = d2["rates"].get("RUB", 0.20)
        _rates_cache["ts"] = now
    except Exception:
        _rates_cache["ts"] = now


class SteamAPI:
    BASE = "https://api.steampowered.com"
    STORE = "https://store.steampowered.com/api"
    COMMUNITY = "https://steamcommunity.com"

    def __init__(self, key):
        self.key = key

    def _req(self, url, params=None, retries=2, timeout=15, headers=None):
        if _steam_is_blocked() and "api.steampowered" in url:
            raise SteamBlockedError("Steam API заблокирован")
        params = dict(params or {})
        if "key" not in params and "api.steampowered" in url:
            params["key"] = self.key
        last = None
        r = None
        for attempt in range(retries):
            try:
                h = headers or get_random_headers()
                r = _session.get(url, params=params, timeout=timeout, headers=h)
                if r.status_code == 403 and _looks_like_waf_block(r):
                    _mark_steam_blocked()
                    raise SteamBlockedError("Steam WAF Access Denied")
                if r.status_code in (429, 503):
                    time.sleep(2 ** attempt)
                    continue
                return r
            except SteamBlockedError:
                raise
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

    def resolve_vanity(self, v):
        d = self._get(f"{self.BASE}/ISteamUser/ResolveVanityURL/v1/", {"vanityurl": v})
        r = d.get("response", {})
        if r.get("success") != 1:
            raise Exception("Не найден")
        return r["steamid"]

    def get_player_summary(self, sid):
        ck = f"ps_{sid}"
        c = disk_cache_get(ck, 600)
        if c is not None:
            return c
        d = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/", {"steamids": sid})
        p = d.get("response", {}).get("players", [])
        if not p:
            raise Exception("Не найден")
        disk_cache_set(ck, p[0])
        return p[0]

    def get_player_bans(self, sid):
        try:
            d = self._get(f"{self.BASE}/ISteamUser/GetPlayerBans/v1/", {"steamids": sid})
            p = d.get("players", [])
            return p[0] if p else {"VACBanned": False, "NumberOfVACBans": 0, "NumberOfGameBans": 0}
        except SteamBlockedError:
            raise
        except Exception:
            return {"VACBanned": False, "NumberOfVACBans": 0, "NumberOfGameBans": 0}

    def get_owned_games(self, sid, include_unlimited=False):
        ck = f"owned_{sid}"
        c = disk_cache_get(ck, 600)
        if c is not None:
            g, gc = c
            return (g if include_unlimited else _limit_games(g, sid)), gc
        d = self._get(f"{self.BASE}/IPlayerService/GetOwnedGames/v1/", {
            "steamid": sid, "include_appinfo": 1, "include_played_free_games": 1,
            "include_free_sub": 1, "skip_unvetted_apps": "false", "format": "json"})
        r = d.get("response", {})
        games = r.get("games", [])
        gc = r.get("game_count", 0)
        disk_cache_set(ck, (games, gc))
        return (games if include_unlimited else _limit_games(games, sid)), gc

    def get_friend_list(self, sid):
        try:
            d = self._get(f"{self.BASE}/ISteamUser/GetFriendList/v1/",
                          {"steamid": sid, "relationship": "friend"})
            return d.get("friendslist", {}).get("friends", []), None
        except SteamBlockedError:
            raise
        except Exception as e:
            err = str(e).lower()
            if "403" in err or "приватный" in err or "private" in err:
                return [], "Список друзей скрыт"
            return [], "Не удалось загрузить"

    def get_friend_summaries(self, ids):
        if not ids:
            return []
        res = []
        for i in range(0, len(ids), 100):
            chunk = ids[i:i + 100]
            try:
                d = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/",
                              {"steamids": ",".join(chunk)})
                res.extend(d.get("response", {}).get("players", []))
            except SteamBlockedError:
                raise
            except Exception:
                for sid in chunk:
                    try:
                        d = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/", {"steamids": sid})
                        res.extend(d.get("response", {}).get("players", []))
                    except SteamBlockedError:
                        raise
                    except Exception:
                        continue
                    time.sleep(0.1)
        return res

    def get_player_achievements(self, sid, appid, retries=2):
        for attempt in range(retries):
            try:
                r = self._req(f"{self.BASE}/ISteamUserStats/GetPlayerAchievements/v1/",
                              {"steamid": sid, "appid": appid, "l": "russian"})
                if r.status_code == 403:
                    return [], True
                if r.status_code != 200:
                    time.sleep(0.5)
                    continue
                try:
                    d = r.json()
                except Exception:
                    return [], False
                ps = d.get("playerstats", {})
                if ps.get("success") is False:
                    err = str(ps.get("error", "")).lower()
                    if "not public" in err or "private" in err:
                        return [], True
                    return [], False
                return ps.get("achievements", []), False
            except SteamBlockedError:
                raise
            except Exception:
                if attempt < retries - 1:
                    time.sleep(0.5 + attempt)
                    continue
                return [], False
        return [], False

    def get_global_ach_pct(self, appid):
        ck = f"globpct_{appid}"
        c = disk_cache_get(ck, 30 * 24 * 3600)
        if c is not None:
            return c
        try:
            r = _session.get(f"{self.BASE}/ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2/",
                             params={"gameid": appid}, timeout=15, headers=get_random_headers())
            if r.status_code == 403 and _looks_like_waf_block(r):
                _mark_steam_blocked()
                raise SteamBlockedError("Steam WAF")
            r.raise_for_status()
            result = r.json().get("achievementpercentages", {}).get("achievements", [])
            disk_cache_set(ck, result)
            return result
        except SteamBlockedError:
            raise
        except Exception:
            return []

    def get_user_stats(self, sid, appid):
        try:
            r = self._req(f"{self.BASE}/ISteamUserStats/GetUserStatsForGame/v2/",
                          {"steamid": sid, "appid": appid})
            if r.status_code != 200:
                return None
            ps = r.json().get("playerstats", {})
            if not ps.get("stats"):
                return None
            return {s.get("name"): s.get("value") for s in ps["stats"]}
        except SteamBlockedError:
            raise
        except Exception:
            return None

    def get_badges(self, sid):
        try:
            d = self._get(f"{self.BASE}/IPlayerService/GetBadges/v1/", {"steamid": sid})
            r = d.get("response", {})
            return {
                "player_level": r.get("player_level", 0),
                "player_xp": r.get("player_xp", 0),
                "xp_needed_to_level_up": r.get("player_xp_needed_to_level_up", 0),
                "xp_needed_current_level": r.get("player_xp_needed_current_level", 0),
                "badges": r.get("badges", []) or [],
            }
        except SteamBlockedError:
            raise
        except Exception:
            return None

    def _get_badges_icons_xml(self, sid):
        icons = {}
        if _steam_is_blocked():
            return icons
        headers = {
            "User-Agent": random.choice(USER_AGENTS),
            "Accept": "application/xml, text/xml, */*",
            "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
            "Referer": f"https://steamcommunity.com/profiles/{sid}/badges",
        }
        try:
            r = _session.get(
                f"{self.COMMUNITY}/profiles/{sid}/badges",
                params={"l": "russian", "xml": "1"},
                timeout=15, headers=headers, allow_redirects=True,
            )
            if r.status_code == 403 and _looks_like_waf_block(r):
                return icons
            if r.status_code != 200:
                return icons
            content = r.content
            idx = content.find(b"<")
            if idx < 0:
                return icons
            try:
                root = ET.fromstring(content[idx:])
            except ET.ParseError:
                return icons
            for b in root.iter("badge"):
                try:
                    bid = int(b.get("badgeid", 0) or 0)
                except ValueError:
                    continue
                if bid <= 0:
                    continue
                icon_el = b.find("icon")
                title_el = b.find("title")
                icon_url = (icon_el.text or "").strip() if (icon_el is not None and icon_el.text) else ""
                title = (title_el.text or "").strip() if (title_el is not None and title_el.text) else ""
                icons[bid] = {"icon": icon_url, "title": title}
        except Exception:
            pass
        return icons

    def get_badges_full(self, sid):
        b = self.get_badges(sid)
        if not b:
            return None
        icons = self._get_badges_icons_xml(sid)

        level = int(b.get("player_level", 0) or 0)
        xp = int(b.get("player_xp", 0) or 0)
        xf = int(b.get("xp_needed_current_level", 0) or 0)
        xt = int(b.get("xp_needed_to_level_up", 0) or 0)
        xp_in_level = max(0, xp - xf)
        xp_for_level = max(1, xt - xf)
        progress = round(xp_in_level / xp_for_level * 100, 1) if xp_for_level else 0

        CDN = "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/badges"

        def _fallback_icon_url(bid, lvl, appid):
            if bid == 1: return f"{CDN}/1/{lvl}.png"
            if bid == 2: return f"{CDN}/2/{lvl}.png"
            if bid == 3: return f"{CDN}/3/1.png"
            if bid == 4: return f"{CDN}/4/1.png"
            if bid == 5: return f"{CDN}/5/1.png"
            if bid == 6: return f"{CDN}/6/1.png"
            if bid == 7: return f"{CDN}/7/1.png"
            if bid == 8: return f"{CDN}/8/1.png"
            if appid: return f"https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/apps/{appid}/logo.png"
            return ""

        badges_list = []
        for bd in b.get("badges", []) or []:
            try:
                bid = int(bd.get("badgeid", 0) or 0)
            except (TypeError, ValueError):
                continue
            if bid <= 0:
                continue
            lvl = int(bd.get("level", 1) or 1)
            xp_b = int(bd.get("xp", 0) or 0)
            scarcity = int(bd.get("scarcity", 0) or 0)
            appid = int(bd.get("appid", 0) or 0)
            info = icons.get(bid, {})
            icon_url = info.get("icon", "") or _fallback_icon_url(bid, lvl, appid)

            if scarcity <= 0: tier = "grey"
            elif scarcity < 5: tier = "gold"
            elif scarcity < 15: tier = "purple"
            elif scarcity < 30: tier = "blue"
            else: tier = "green"

            title = info.get("title", "") or (f"App {appid}" if appid else f"Badge #{bid}")
            if bid == 1: title = f"Уровень Steam {lvl}"
            elif bid == 2: title = f"Лет в Steam: {lvl}"

            badges_list.append({
                "badgeid": bid, "level": lvl, "xp": xp_b,
                "scarcity": scarcity, "appid": appid, "tier": tier,
                "icon": icon_url, "title": title,
            })

        badges_list.sort(key=lambda x: (not bool(x["icon"]), -x["xp"], -x["level"]))
        total_xp = sum(x["xp"] for x in badges_list)
        awards_ids = {4, 8, 12, 13, 14, 17, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33}
        awards = [x for x in badges_list if x["badgeid"] in awards_ids]

        return {
            "level": level, "xp": xp,
            "xp_in_level": xp_in_level, "xp_needed": xp_for_level,
            "xp_left": max(0, xp_for_level - xp_in_level),
            "progress": progress, "next_level": level + 1,
            "badges_count": len(badges_list),
            "total_xp": total_xp,
            "badges": badges_list[:60],
            "awards": awards[:20],
        }

    def _price_from(self, pi):
        if not pi:
            return None
        cur = pi.get("currency", "")
        val = pi.get("initial", 0) / 100.0
        if val <= 0:
            return None
        if cur == "RUB": return val
        if cur == "USD": return val * _rates_cache["usd_to_rub"]
        if cur == "KZT": return val * _rates_cache["kzt_to_rub"]
        if cur == "EUR": return val * _rates_cache["eur_to_rub"]
        return None

    def _steamspy_price(self, appid):
        ck = f"spy_{appid}"
        cached = disk_cache_get(ck, _PRICE_TTL)
        if cached is not None:
            return cached
        try:
            r = _session.get(f"https://steamspy.com/api.php?request=appdetails&appid={appid}",
                             timeout=20, headers=get_random_headers())
            if r.status_code != 200:
                return None
            d = r.json()
            pc = d.get("price", 0)
            if pc and int(pc) > 0:
                pr = (int(pc) / 100.0) * _rates_cache["usd_to_rub"]
                res = (pr, False); disk_cache_set(ck, res); return res
            if d.get("price") == 0 and d.get("owners"):
                res = (0.0, True); disk_cache_set(ck, res); return res
        except Exception:
            pass
        return None

    def _fetch_prices_chunk(self, chunk, cc, retries=2):
        for attempt in range(retries):
            try:
                r = _session.get(f"{self.STORE}/appdetails",
                                 params={"appids": ",".join(map(str, chunk)), "cc": cc,
                                         "l": "russian", "filters": "price_overview,basic"},
                                 timeout=30, headers=get_random_headers())
                if r.status_code == 403 and _looks_like_waf_block(r):
                    _mark_steam_blocked()
                    raise SteamBlockedError("Store WAF")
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
                        out[appid] = (0.0, True); continue
                    pr = self._price_from(info.get("price_overview"))
                    if pr and pr > 0:
                        out[appid] = (pr, False)
                _store_breaker.record_ok()
                return out
            except SteamBlockedError:
                raise
            except Exception:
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
        still = []
        for a in missing:
            dv = disk_cache_get(f"price_{a}", _PRICE_TTL)
            if dv is not None:
                out[a] = (dv[0], dv[1], "disk")
                _price_cache[a] = (dv[0], dv[1], time.time())
            else:
                still.append(a)
        missing = still
        if not _store_breaker.is_blocked() and missing and not _steam_is_blocked():
            for cc in REGIONS_ORDER:
                if _store_breaker.is_blocked() or _steam_is_blocked():
                    break
                still = [a for a in missing if a not in out]
                if not still:
                    break
                chunks = [still[i:i + 100] for i in range(0, len(still), 100)]
                for idx, chunk in enumerate(chunks):
                    if _store_breaker.is_blocked() or _steam_is_blocked():
                        break
                    try:
                        got = self._fetch_prices_chunk(chunk, cc)
                    except SteamBlockedError:
                        break
                    for appid, (price, is_free) in got.items():
                        out[appid] = (price, is_free, cc)
                    if idx < len(chunks) - 1 and not _store_breaker.is_blocked():
                        time.sleep(1.5)
        still = [a for a in appids if a not in out]
        if len(still) > MAX_STEAMSPY_PER_BATCH:
            still = still[:MAX_STEAMSPY_PER_BATCH]
        if still:
            def fetch_spy(appid):
                try:
                    spy = self._steamspy_price(appid)
                    if spy:
                        return appid, spy[0], spy[1]
                except Exception:
                    pass
                return appid, 0.0, False

            with ThreadPoolExecutor(max_workers=3) as ex:
                for appid, price, is_free in ex.map(fetch_spy, still):
                    out[appid] = (price, is_free, "steamspy")
        for a in appids:
            out.setdefault(a, (0.0, False, None))
        for appid, (price, is_free, _) in out.items():
            _price_cache[appid] = (price, is_free, time.time())
            disk_cache_set(f"price_{appid}", (price, is_free))
        # ✅ FIX #9: обрезать кэш цен
        _trim_dict(_price_cache, _MAX_PRICE_CACHE)
        return out

    def get_inventory(self, sid, appid=730, contextid=2):
        ck = f"inv_{sid}_{appid}_{contextid}"
        cached = disk_cache_get(ck, 12 * 3600)
        if cached is not None:
            return cached
        for attempt in range(3):
            try:
                r = _session.get(f"{self.COMMUNITY}/inventory/{sid}/{appid}/{contextid}",
                                 params={"l": "russian", "count": 500}, timeout=20,
                                 headers=get_random_headers())
                if r.status_code == 429:
                    time.sleep(2 + attempt * 2)
                    continue
                if r.status_code != 200:
                    return []
                data = r.json()
                assets = data.get("assets", [])
                descs = data.get("descriptions", [])
                if not assets or not descs:
                    disk_cache_set(ck, []); return []
                dm = {}
                for d in descs:
                    k = f"{d.get('classid')}_{d.get('instanceid')}"
                    dm[k] = {"name": d.get("market_hash_name") or d.get("name", "Unknown"),
                             "icon": d.get("icon_url", "")}
                items = []
                for a in assets:
                    k = f"{a.get('classid')}_{a.get('instanceid')}"
                    info = dm.get(k, {})
                    items.append({"name": info.get("name", "Unknown"),
                                  "icon": info.get("icon", ""),
                                  "amount": int(a.get("amount", 1))})
                disk_cache_set(ck, items); return items
            except Exception:
                time.sleep(1 + attempt)
        return []

    def get_market_price(self, mhn, appid=730, currency=5):
        k = f"mkt_{appid}_{mhn}"
        c = disk_cache_get(k, 12 * 3600)
        if c is not None:
            return c
        try:
            r = _session.get(f"{self.COMMUNITY}/market/priceoverview/",
                             params={"appid": appid, "currency": currency, "market_hash_name": mhn},
                             timeout=15, headers=get_random_headers())
            if r.status_code != 200:
                return 0.0
            d = r.json()
            if not d.get("success"):
                return 0.0
            ps = d.get("lowest_price") or d.get("median_price")
            if not ps:
                return 0.0
            cl = ps.replace(" ", "").replace("₽", "").replace(",", ".").replace("p.", "").replace("руб.", "")
            try:
                val = float(cl); disk_cache_set(k, val); return val
            except ValueError:
                return 0.0
        except Exception:
            return 0.0

    def get_genres(self, appids):
        genres = {}
        for appid in appids[:30]:
            ck = f"tags_{appid}"
            cached = disk_cache_get(ck, 14 * 24 * 3600)
            if cached is not None:
                genres[appid] = cached; continue
            try:
                r = _session.get(f"{self.STORE}/appdetails",
                                 params={"appids": appid, "l": "russian"},
                                 timeout=10, headers=get_random_headers())
                if r.status_code == 403 and _looks_like_waf_block(r):
                    _mark_steam_blocked(); break
                if r.status_code != 200:
                    continue
                d = r.json().get(str(appid), {})
                if not d.get("success"):
                    continue
                cats = d.get("data", {}).get("genres", [])
                names = [c.get("description", "") for c in cats if c.get("description")]
                genres[appid] = names; disk_cache_set(ck, names)
            except Exception:
                continue
        return genres


api = SteamAPI(STEAM_API_KEY)


def resolve_id(text: str) -> str:
    text = (text or "").strip().rstrip("/")
    if not text:
        return text
    if "steamcommunity.com" in text:
        if "/id/" in text:
            v = text.split("/id/")[-1].strip("/").split("/")[0]
            try:
                return api.resolve_vanity(v)
            except Exception:
                return v
        if "/profiles/" in text:
            return text.split("/profiles/")[-1].strip("/").split("/")[0]
    if text.isdigit() and len(text) == 17:
        return text
    try:
        return api.resolve_vanity(text)
    except Exception:
        return text


# ✅ FIX #10: строгая валидация SteamID64 после resolve_id
def is_valid_steam_id(sid: str) -> bool:
    return bool(sid) and sid.isdigit() and len(sid) == 17


_scan_cache = {}


def scan_achievements_cached(steam_id, games, max_games=None):
    key = f"scan_{steam_id}_full"
    v = _scan_cache.get(key)
    data = None
    if v and time.time() - v[0] < _SCAN_TTL:
        data = v[1]
    else:
        dv = disk_cache_get(key, _SCAN_TTL)
        if dv is not None:
            _scan_cache[key] = (time.time(), dv)
            data = dv
    # ✅ FIX #3: НЕ возвращать фейковые данные, если кэша нет
    if data is None:
        return None
    # ✅ FIX #14: max_games наконец работает (обрезает per_game до топ-N по часам)
    if max_games and max_games > 0 and "per_game" in data:
        per = data.get("per_game", {})
        if len(per) > max_games:
            top_keys = sorted(per.keys(),
                              key=lambda k: per[k].get("hours", 0), reverse=True)[:max_games]
            trimmed = dict(data)
            trimmed["per_game"] = {k: per[k] for k in top_keys}
            return trimmed
    return data


def _do_full_scan(steam_id, games):
    games = _limit_games(games, steam_id)
    all_games = [g for g in games if g.get("appid")]
    played = sorted([g for g in all_games if g.get("playtime_forever", 0) > 0],
                    key=lambda g: g.get("playtime_forever", 0), reverse=True)
    unplayed = [g for g in all_games if g.get("playtime_forever", 0) == 0]
    to_scan = played + unplayed
    if len(to_scan) > MAX_ACH_SCAN:
        to_scan = to_scan[:MAX_ACH_SCAN]

    _scan_progress[steam_id] = {"done": 0, "total": len(to_scan), "finished": False}
    _trim_dict(_scan_progress, _MAX_SCAN_PROGRESS)

    result = {"platinums": [], "rare": [], "total_achievements": 0,
              "per_game": {}, "scanned_games": 0, "status": "ok"}
    private_hits = [0]
    private_total = [0]
    checked = [0]
    stop_scan = [False]
    lock = threading.Lock()
    counter = [0]

    def process(g):
        if stop_scan[0] or _steam_is_blocked():
            return None
        appid = g["appid"]
        try:
            achs, is_private = api.get_player_achievements(steam_id, appid, retries=1)
            with lock:
                counter[0] += 1
                checked[0] += 1
                if counter[0] % 20 == 0:
                    _scan_progress[steam_id]["done"] = counter[0]
            if is_private:
                # ✅ FIX #11: останавливаемся при 100 подряд ИЛИ >50% приватных после 100 проверенных
                with lock:
                    private_hits[0] += 1
                    private_total[0] += 1
                    if private_hits[0] >= 100:
                        stop_scan[0] = True
                    elif checked[0] >= 100 and private_total[0] > checked[0] * 0.5:
                        stop_scan[0] = True
                return None
            else:
                with lock:
                    private_hits[0] = 0
            if not achs:
                return None
            al = [a for a in achs if a.get("achieved") in (1, True, "1")]
            achieved = len(al)
            total = len(achs)
            is_plat = total > 0 and achieved == total
            rare_local = []
            if 0 < achieved < total and not _steam_is_blocked():
                try:
                    pl = api.get_global_ach_pct(appid)
                    pm = {p.get("name", ""): p.get("percent", 100.0) for p in pl}
                    for a in al:
                        api_n = a.get("apiname", "")
                        p = float(pm.get(api_n, 100.0))
                        if p < 5.0:
                            rare_local.append({"game": g.get("name", "—"),
                                               "name": a.get("name") or api_n, "percent": p})
                except Exception:
                    pass
            return {"appid": appid, "name": g.get("name", "—"),
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                    "achieved": achieved, "total": total, "is_platinum": is_plat,
                    "rare": rare_local,
                    "percent": round(achieved / total * 100, 1) if total else 0.0}
        except SteamBlockedError:
            stop_scan[0] = True
            return None
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=24) as ex:
        for r in ex.map(process, to_scan):
            if not r:
                continue
            result["scanned_games"] += 1
            result["total_achievements"] += r["achieved"]
            result["per_game"][str(r["appid"])] = r
            if r["is_platinum"]:
                result["platinums"].append({"name": r["name"], "achieved": r["achieved"],
                                             "total": r["total"], "hours": r["hours"],
                                             "appid": r["appid"]})
            result["rare"].extend(r["rare"])
    result["platinums"].sort(key=lambda x: x["hours"], reverse=True)
    result["rare"].sort(key=lambda x: x["percent"])
    _scan_progress[steam_id] = {"done": len(to_scan), "total": len(to_scan), "finished": True}
    return result


async def _scan_achievements_background(steam_id: str, games: list):
    key = f"scan_{steam_id}_full"
    try:
        result = await asyncio.to_thread(_do_full_scan, steam_id, games)
        disk_cache_set(key, result)
        _scan_cache[key] = (time.time(), result)
        # ✅ FIX #9: обрезать _scan_cache
        _trim_dict(_scan_cache, _MAX_SCAN_CACHE)
        log.info(f"✅ Скан {steam_id}: {result['scanned_games']} игр, "
                 f"{result['total_achievements']} ачивок, {len(result['platinums'])} платин")
    except Exception as e:
        log.warning(f"⚠️ Скан {steam_id} упал: {e}")
    finally:
        _ach_scan_running.discard(steam_id)


async def _load_prices_background(sid: str, appids: list):
    try:
        log.info(f"💰 Начинаю загрузку цен для {sid}: {len(appids)} игр")
        priority_appids = appids[:300]
        rest_appids = appids[300:]

        prices_priority = await asyncio.to_thread(api.get_game_prices_batch, priority_appids)
        total = 0.0; pr = fr = un = 0
        for appid in priority_appids:
            p, f, _ = prices_priority.get(appid, (0.0, False, None))
            if f: fr += 1
            elif p > 0: total += p; pr += 1
            else: un += 1

        partial = {"total_rub": round(total, 2), "priced": pr, "free": fr,
                   "unavailable": un, "checked": len(priority_appids),
                   "hint": f"⏳ Ещё {len(rest_appids)} игр..."}
        disk_cache_set(f"prices_partial_{sid}", partial)

        if rest_appids and not _steam_is_blocked():
            prices_rest = await asyncio.to_thread(api.get_game_prices_batch, rest_appids)
            for appid in rest_appids:
                p, f, _ = prices_rest.get(appid, (0.0, False, None))
                if f: fr += 1
                elif p > 0: total += p; pr += 1
                else: un += 1

        hint = None
        if _store_breaker.is_blocked() and pr > 0:
            hint = "Store API недоступен — SteamSpy"
        if _steam_is_blocked() and pr == 0:
            hint = "🚫 Steam WAF"

        result = {"total_rub": round(total, 2), "priced": pr, "free": fr,
                  "unavailable": un, "checked": len(appids), "hint": hint}
        disk_cache_set(f"prices_full_{sid}", result)
        log.info(f"✅ Цены для {sid}: {round(total,2)}₽ ({pr} платных)")
    except Exception as e:
        log.warning(f"⚠️ Цены {sid}: {e}")
    finally:
        _MAX_PRICES_LOADING.discard(sid)


# ============ BOT ============
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()


def kb_webapp():
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🚀 Открыть", web_app=WebAppInfo(url=WEBAPP_URL))]])


@dp.message(CommandStart())
async def cmd_start(message: Message):
    await message.answer(
        "👋 <b>Steam Stats</b>\n\nСтатистика любого профиля Steam.\n\n"
        "📋 Команды:\n/help\n/my_watch\n/stats\n/top_games [id]\n/price [id]\n/find [ник]\n/settings",
        reply_markup=kb_webapp())


@dp.message(Command("help"))
async def cmd_help(message: Message):
    await message.answer("/my_watch\n/stats\n/top_games [id]\n/price [id]\n/find [ник]\n/digest_on / /digest_off\n/stop", reply_markup=kb_webapp())


@dp.message(Command("stats"))
async def cmd_stats(message: Message):
    subs = db_query("SELECT COUNT(*) as c FROM subscriptions WHERE chat_id=?", (message.chat.id,), fetch=True)
    fw = db_query("SELECT COUNT(*) as c FROM friend_watch WHERE chat_id=?", (message.chat.id,), fetch=True)
    digs = db_query("SELECT digest FROM user_settings WHERE chat_id=?", (message.chat.id,), fetch=True)
    d = "вкл ✅" if (digs and digs[0]["digest"]) else "выкл ❌"
    b = "🚫 ДА" if _steam_is_blocked() else "✅ Нет"
    await message.answer(f"📊 Профилей: <b>{subs[0]['c'] if subs else 0}</b>\n👥 Слежу: <b>{fw[0]['c'] if fw else 0}</b>\n📬 Дайджест: <b>{d}</b>\n🚫 WAF: <b>{b}</b>", reply_markup=kb_webapp())


@dp.message(Command("my_watch"))
async def cmd_my_watch(message: Message):
    subs = db_query("SELECT * FROM subscriptions WHERE chat_id=?", (message.chat.id,), fetch=True)
    fw = db_query("SELECT * FROM friend_watch WHERE chat_id=?", (message.chat.id,), fetch=True)
    if not subs and not fw:
        await message.answer("📭 Пусто.", reply_markup=kb_webapp()); return
    text = ""
    if subs:
        text += "🔔 <b>Профили:</b>\n\n"
        for s in subs:
            marks = []
            if s["watch_vac"]: marks.append("🛡")
            if s["watch_ach"]: marks.append("🏆")
            text += f"• <b>{s['nickname']}</b> — {' '.join(marks) or '—'}\n"
    if fw:
        text += "\n👥 <b>Слежу за:</b>\n\n"
        for f in fw:
            marks = []
            if f["watch_online"]: marks.append("🟢")
            if f["watch_games"]: marks.append("🎮")
            if f["watch_ach"]: marks.append("🏆")
            text += f"• <b>{f['nickname']}</b> — {' '.join(marks) or '—'}\n"
    await message.answer(text, reply_markup=kb_webapp())


@dp.message(Command("top_games"))
async def cmd_top_games(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен."); return
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await message.answer("Использование: <code>/top_games 7656119...</code>", reply_markup=kb_webapp()); return
    await message.answer("⏳ Загружаю...")
    try:
        sid = await asyncio.to_thread(resolve_id, args[1])
        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        if not games:
            await message.answer("Пусто или скрыто"); return
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:10]
        th = sum(g.get("playtime_forever", 0) for g in games) / 60
        text = f"🎮 <b>Топ-10</b>\n\nВсего: {gc} игр • {int(th)} ч\n\n"
        for i, g in enumerate(top, 1):
            h = g.get("playtime_forever", 0) / 60
            text += f"{i}. {g.get('name', '—')} — <b>{h:.1f} ч</b>\n"
        await message.answer(text, reply_markup=kb_webapp())
    except Exception as e:
        await message.answer(f"❌ {e}")


@dp.message(Command("price"))
async def cmd_price(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен."); return
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await message.answer("Использование: <code>/price 7656119...</code>", reply_markup=kb_webapp()); return
    await message.answer("⏳ Считаю...")
    try:
        sid = await asyncio.to_thread(resolve_id, args[1])
        games, _ = await asyncio.to_thread(api.get_owned_games, sid)
        if not games:
            await message.answer("Пусто или скрыто"); return
        appids = [g["appid"] for g in games if g.get("appid")]
        prices = await asyncio.to_thread(api.get_game_prices_batch, appids)
        total = 0.0; pr = fr = un = 0
        for a in appids:
            p, f, _s = prices.get(a, (0.0, False, None))
            if f: fr += 1
            elif p > 0: total += p; pr += 1
            else: un += 1
        total_str = f"{int(total):,}".replace(",", " ")
        await message.answer(f"💰 Итого: <b>{total_str} ₽</b>\n\n✅ {pr} платных\n🆓 {fr} бесплатных\n❓ {un} неизвестно", reply_markup=kb_webapp())
    except Exception as e:
        await message.answer(f"❌ {e}")


@dp.message(Command("find"))
async def cmd_find(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен."); return
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await message.answer("Использование: <code>/find username</code>", reply_markup=kb_webapp()); return
    try:
        sid = await asyncio.to_thread(api.resolve_vanity, args[1])
        p = await asyncio.to_thread(api.get_player_summary, sid)
        await message.answer(f"✅ <b>{p.get('personaname', '—')}</b>\n🆔 <code>{sid}</code>\n🌍 {p.get('loccountrycode', '—')}", reply_markup=kb_webapp())
    except Exception:
        await message.answer("❌ Не найден")


@dp.message(Command("settings"))
async def cmd_settings(message: Message):
    row = db_query("SELECT digest FROM user_settings WHERE chat_id=?", (message.chat.id,), fetch=True)
    d = "вкл ✅" if (row and row[0]["digest"]) else "выкл ❌"
    await message.answer(f"⚙️ Дайджест: <b>{d}</b>\n\n/digest_on / /digest_off", reply_markup=kb_webapp())


@dp.message(Command("digest_on"))
async def cmd_digest_on(message: Message):
    db_query("""INSERT INTO user_settings (chat_id, digest, created_at) VALUES (?, 1, ?)
                ON CONFLICT(chat_id) DO UPDATE SET digest=1""", (message.chat.id, int(time.time())))
    await message.answer("✅ Дайджест вкл")


@dp.message(Command("digest_off"))
async def cmd_digest_off(message: Message):
    db_query("""INSERT INTO user_settings (chat_id, digest, created_at) VALUES (?, 0, ?)
                ON CONFLICT(chat_id) DO UPDATE SET digest=0""", (message.chat.id, int(time.time())))
    await message.answer("❌ Дайджест выкл")


@dp.message(Command("stop"))
async def cmd_stop(message: Message):
    db_query("DELETE FROM subscriptions WHERE chat_id=?", (message.chat.id,))
    db_query("DELETE FROM friend_watch WHERE chat_id=?", (message.chat.id,))
    db_query("DELETE FROM friend_state WHERE chat_id=?", (message.chat.id,))
    await message.answer("🗑 Удалено", reply_markup=kb_webapp())


async def start_bot():
    try:
        await bot.delete_webhook(drop_pending_updates=True)
    except Exception as e:
        log.warning(f"delete_webhook: {e}")
    try:
        await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(
            text="🎮 Steam Stats", web_app=WebAppInfo(url=WEBAPP_URL)))
        log.info("✅ Menu button установлена")
    except Exception as e:
        log.warning(f"⚠️ Menu button: {e}")
    log.info("Бот запущен")
    await dp.start_polling(bot, allowed_updates=["message", "callback_query"])


# ============ ФОНОВЫЕ ============
async def monitor_subscriptions():
    log.info(f"Мониторинг: {MONITOR_INTERVAL}с")
    while True:
        try:
            if _steam_is_blocked():
                await asyncio.sleep(60); continue
            await asyncio.sleep(MONITOR_INTERVAL)
            if _steam_is_blocked():
                continue
            subs = await asyncio.to_thread(lambda: db_query("SELECT * FROM subscriptions", fetch=True))
            if not subs:
                continue
            by_steam = {}
            for s in subs:
                by_steam.setdefault(s["steam_id"], []).append(s)
            for steam_id, us in by_steam.items():
                if _steam_is_blocked():
                    break
                try:
                    bans = await asyncio.to_thread(api.get_player_bans, steam_id)
                    vac_now = 1 if bans.get("VACBanned") else 0
                    try:
                        games, gc = await asyncio.to_thread(api.get_owned_games, steam_id)
                    except SteamBlockedError:
                        break
                    except Exception as e:
                        if _is_private_error(e):
                            continue
                        raise
                    gc = gc or 0
                    need_ach = any(u["watch_ach"] for u in us)
                    ac = None
                    if need_ach and games and not _steam_is_blocked():
                        cached_scan = disk_cache_get(f"scan_{steam_id}_full", _SCAN_TTL)
                        if cached_scan:
                            ac = cached_scan.get("total_achievements")
                    for s in us:
                        if s["watch_vac"]:
                            if vac_now == 1 and not s["last_vac_status"]:
                                await bot.send_message(s["chat_id"],
                                    f"🚨 <b>VAC-БАН!</b>\n\n👤 {s['nickname']}\n🆔 <code>{steam_id}</code>")
                            elif vac_now == 0 and s["last_vac_status"]:
                                await bot.send_message(s["chat_id"], f"✅ <b>VAC снят</b>\n\n👤 {s['nickname']}")
                        if s["watch_ach"] and ac is not None and s["last_achievements"] and ac > s["last_achievements"]:
                            diff = ac - s["last_achievements"]
                            await bot.send_message(s["chat_id"],
                                f"🏆 <b>+{diff} достижений!</b>\n\n👤 {s['nickname']}\nВсего: {ac}")
                        if s["last_games_count"] and gc > s["last_games_count"]:
                            diff = gc - s["last_games_count"]
                            await bot.send_message(s["chat_id"],
                                f"🎮 <b>+{diff} игр(ы)</b>\n\n👤 {s['nickname']}")
                        db_query("""UPDATE subscriptions SET last_vac_status=?, last_achievements=?,
                                    last_games_count=?, last_check=?, nickname=? WHERE id=?""",
                                 (vac_now, ac if ac is not None else s["last_achievements"],
                                  gc, int(time.time()), s["nickname"], s["id"]))
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"Monitor {steam_id}: {e}")
        except Exception as e:
            log.error(f"Monitor: {e}")
            await asyncio.sleep(60)


async def friend_watch_loop():
    log.info(f"Friend-watch: {FAST_INTERVAL}с")
    await asyncio.sleep(30)
    while True:
        try:
            if _steam_is_blocked():
                await asyncio.sleep(60); continue
            fw = await asyncio.to_thread(lambda: db_query("SELECT * FROM friend_watch", fetch=True))
            if not fw:
                await asyncio.sleep(FAST_INTERVAL); continue
            by_steam = {}
            for f in fw:
                by_steam.setdefault(f["steam_id"], []).append(f)
            for sid, watchers in by_steam.items():
                if _steam_is_blocked():
                    break
                try:
                    profiles = await asyncio.to_thread(api.get_friend_summaries, [sid])
                    if not profiles:
                        continue
                    p = profiles[0]
                    new_state = p.get("personastate", 0)
                    new_game = p.get("gameextrainfo", "") or ""
                    personaname = p.get("personaname", "—")
                    for watcher in watchers:
                        cid = watcher["chat_id"]
                        prev = await asyncio.to_thread(lambda: db_query(
                            "SELECT * FROM friend_state WHERE chat_id=? AND steam_id=? AND friend_id=?",
                            (cid, sid, sid), fetch=True))
                        prev_state = prev[0] if prev else None
                        if watcher["watch_online"] and prev_state is not None:
                            old_state = prev_state["personastate"] or 0
                            old_game = prev_state["game"] or ""
                            if old_state == 0 and new_state == 1 and not new_game:
                                await bot.send_message(cid, f"🟢 <b>{personaname}</b> зашёл в Steam")
                            if new_game and new_game != old_game:
                                await bot.send_message(cid, f"🎮 <b>{personaname}</b> играет в <i>{new_game}</i>")
                            if old_game and not new_game:
                                await bot.send_message(cid, f"⏹ <b>{personaname}</b> вышел из <i>{old_game}</i>")
                        await asyncio.to_thread(lambda: db_query("""
                            INSERT INTO friend_state (chat_id, steam_id, friend_id, personastate, game, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(chat_id, steam_id, friend_id) DO UPDATE SET
                                personastate=excluded.personastate, game=excluded.game,
                                updated_at=excluded.updated_at
                        """, (cid, sid, sid, new_state, new_game, int(time.time()))))
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"FW {sid}: {e}")
        except Exception as e:
            log.error(f"FW: {e}")
        await asyncio.sleep(FAST_INTERVAL)


async def friend_library_loop():
    log.info(f"Friend-lib: {SLOW_INTERVAL}с")
    await asyncio.sleep(60)
    while True:
        try:
            if _steam_is_blocked():
                await asyncio.sleep(60); continue
            fw = await asyncio.to_thread(lambda: db_query(
                "SELECT * FROM friend_watch WHERE watch_games=1 OR watch_ach=1", fetch=True))
            if not fw:
                await asyncio.sleep(SLOW_INTERVAL); continue
            by_steam = {}
            for f in fw:
                by_steam.setdefault(f["steam_id"], []).append(f)
            for sid, watchers in by_steam.items():
                if _steam_is_blocked():
                    break
                try:
                    profiles = await asyncio.to_thread(api.get_friend_summaries, [sid])
                    if not profiles:
                        continue
                    p = profiles[0]
                    personaname = p.get("personaname", "—")
                    try:
                        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
                    except SteamBlockedError:
                        break
                    except Exception:
                        continue
                    gc = gc or 0
                    ac = None
                    if any(w["watch_ach"] for w in watchers) and games and not _steam_is_blocked():
                        cached_scan = disk_cache_get(f"scan_{sid}_full", _SCAN_TTL)
                        if cached_scan:
                            ac = cached_scan.get("total_achievements")
                    for w in watchers:
                        cid = w["chat_id"]
                        prev = await asyncio.to_thread(lambda: db_query(
                            "SELECT * FROM friend_state WHERE chat_id=? AND steam_id=? AND friend_id=?",
                            (cid, sid, sid), fetch=True))
                        ps = prev[0] if prev else None
                        if ps and w["watch_games"] and (ps["games_count"] or 0) and gc > ps["games_count"]:
                            diff = gc - ps["games_count"]
                            await bot.send_message(cid, f"🎮 <b>{personaname}</b> купил(а) <b>{diff}</b> игр(ы)\nВсего: {gc}")
                        if ps and w["watch_ach"] and ac is not None and (ps["ach_count"] or 0) and ac > ps["ach_count"]:
                            diff = ac - ps["ach_count"]
                            await bot.send_message(cid, f"🏆 <b>{personaname}</b> +{diff} достижений\nВсего: {ac}")
                        await asyncio.to_thread(lambda: db_query("""
                            INSERT INTO friend_state (chat_id, steam_id, friend_id, games_count, ach_count, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(chat_id, steam_id, friend_id) DO UPDATE SET
                                games_count=excluded.games_count, ach_count=excluded.ach_count,
                                updated_at=excluded.updated_at
                        """, (cid, sid, sid, gc, ac or 0, int(time.time()))))
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"FL {sid}: {e}")
        except Exception as e:
            log.error(f"FL: {e}")
        await asyncio.sleep(SLOW_INTERVAL)


async def daily_snapshot_loop():
    log.info("Snapshot loop")
    while True:
        try:
            now = datetime.now()
            target = now.replace(hour=4, minute=0, second=0, microsecond=0)
            if target <= now:
                target += timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            if _steam_is_blocked():
                continue
            subs = await asyncio.to_thread(lambda: db_query(
                "SELECT DISTINCT steam_id FROM subscriptions", fetch=True))
            for s in subs:
                if _steam_is_blocked():
                    break
                sid = s["steam_id"]
                try:
                    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
                    if not games:
                        continue
                    th = sum(g.get("playtime_forever", 0) for g in games) / 60
                    scan = await asyncio.to_thread(scan_achievements_cached, sid, games, 100)
                    # ✅ FIX #3: если кэша нет — не пишем фейковые 0, пропускаем снапшот
                    if scan is None:
                        continue
                    await asyncio.to_thread(lambda: db_query(
                        "INSERT INTO snapshots (steam_id, ts, games_count, hours, ach, plats, payload) VALUES (?,?,?,?,?,?,?)",
                        (sid, int(time.time()), gc, th, scan["total_achievements"],
                         len(scan["platinums"]), "{}")))
                except SteamBlockedError:
                    break
                except Exception:
                    pass
        except Exception as e:
            log.error(f"Snap: {e}")
            await asyncio.sleep(3600)


async def daily_digest_loop():
    log.info("Digest loop")
    while True:
        try:
            now = datetime.now()
            target = now.replace(hour=DIGEST_HOUR, minute=0, second=0, microsecond=0)
            if target <= now:
                target += timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            if _steam_is_blocked():
                continue
            users = await asyncio.to_thread(lambda: db_query(
                "SELECT chat_id FROM user_settings WHERE digest=1", fetch=True))
            for u in users:
                if _steam_is_blocked():
                    break
                cid = u["chat_id"]
                try:
                    subs = await asyncio.to_thread(lambda: db_query(
                        "SELECT steam_id, nickname FROM subscriptions WHERE chat_id=?",
                        (cid,), fetch=True))
                    if not subs:
                        continue
                    text = "☀️ <b>Доброе утро!</b>\n\n📊 Дайджест:\n\n"
                    for s in subs[:3]:
                        if _steam_is_blocked():
                            break
                        sid = s["steam_id"]; nick = s["nickname"]
                        try:
                            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
                            if not games:
                                continue
                            th = sum(g.get("playtime_forever", 0) for g in games) / 60
                            h2 = sum(g.get("playtime_2weeks", 0) for g in games) / 60
                            text += f"👤 <b>{nick}</b>\n🎮 {gc} игр • ⏱️ {int(th)} ч\n"
                            if h2 > 0:
                                text += f"🔥 За 2 нед: {h2:.1f} ч\n"
                            text += "\n"
                        except SteamBlockedError:
                            break
                        except Exception:
                            continue
                    await bot.send_message(cid, text, reply_markup=kb_webapp())
                except Exception:
                    pass
        except Exception:
            await asyncio.sleep(3600)


async def discount_watch_loop():
    log.info(f"Discount: {DISCOUNT_INTERVAL}с")
    await asyncio.sleep(120)
    while True:
        try:
            if _steam_is_blocked():
                await asyncio.sleep(60); continue
            subs = await asyncio.to_thread(lambda: db_query(
                "SELECT DISTINCT chat_id, steam_id FROM subscriptions", fetch=True))
            for s in subs:
                if _steam_is_blocked():
                    break
                cid = s["chat_id"]; sid = s["steam_id"]
                try:
                    r = await asyncio.to_thread(api._req,
                        f"{api.BASE}/IWishlistService/GetWishlist/v1/", {"steamid": sid})
                    if r.status_code != 200:
                        continue
                    jd = r.json().get("response", {})
                    if not isinstance(jd, dict):
                        continue
                    items = jd.get("items", [])
                    if not isinstance(items, list):
                        continue
                    for item in items[:20]:
                        if _steam_is_blocked():
                            break
                        appid = item.get("appid")
                        if not appid:
                            continue
                        try:
                            rr = await asyncio.to_thread(_session.get,
                                f"{api.STORE}/appdetails",
                                params={"appids": appid, "cc": "ru", "l": "russian"})
                            if rr.status_code == 403 and _looks_like_waf_block(rr):
                                _mark_steam_blocked(); break
                            if rr.status_code != 200:
                                continue
                            d = rr.json().get(str(appid), {})
                            if not d.get("success"):
                                continue
                            info = d.get("data", {})
                            pi = info.get("price_overview")
                            if not pi:
                                continue
                            disc = pi.get("discount_percent", 0)
                            final = pi.get("final", 0) / 100.0
                            name = info.get("name", f"App {appid}")
                            if disc <= 0:
                                continue
                            prev = await asyncio.to_thread(lambda: db_query(
                                "SELECT last_discount FROM wishlist_discounts WHERE chat_id=? AND steam_id=? AND appid=?",
                                (cid, sid, appid), fetch=True))
                            old_disc = prev[0]["last_discount"] if prev else 0
                            if disc > old_disc:
                                await bot.send_message(cid,
                                    f"💰 <b>Скидка!</b>\n\n🎮 {name}\n🔥 -{disc}%\n💵 {int(final)} ₽",
                                    reply_markup=kb_webapp())
                            await asyncio.to_thread(lambda: db_query("""
                                INSERT INTO wishlist_discounts (chat_id, steam_id, appid, name, last_discount, last_price, updated_at)
                                VALUES (?,?,?,?,?,?,?)
                                ON CONFLICT(chat_id, steam_id, appid) DO UPDATE SET
                                    last_discount=excluded.last_discount, last_price=excluded.last_price,
                                    updated_at=excluded.updated_at
                            """, (cid, sid, appid, name, disc, final, int(time.time()))))
                        except Exception:
                            continue
                except SteamBlockedError:
                    break
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(DISCOUNT_INTERVAL)


# ============ API ============
app = FastAPI(title="Steam Mini App")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def get_chat_id(init_data: str):
    # ✅ FIX #1: сначала HMAC, потом user.id
    try:
        user = _validate_init_data(init_data)
        if user is None:
            return None
        uid = user.get("id")
        return int(uid) if uid is not None else None
    except Exception:
        return None


# ✅ FIX #4: хелпер запуска блокирующих ThreadPool-задач в executor
async def _run_in_thread(func, *args):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, func, *args)


@app.get("/", response_class=HTMLResponse)
async def root():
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
    return {
        "status": "ok",
        "store_blocked": _store_breaker.is_blocked(),
        "steam_blocked": _steam_is_blocked(),
        "steam_unblock_in": _steam_blocked_remaining(),  # ✅ FIX #16
    }


@app.post("/api/refresh_cache")
async def api_refresh_cache(request: Request):
    try:
        data = await request.json()
        sid = (data.get("steam_id") or "").strip()
        if not sid:
            return JSONResponse({"status": "ok"})
        _load_disk_cache()
        cleared = 0
        with _disk_lock:
            global _disk_dirty
            keys_to_del = [k for k in list(_disk_cache.keys())
                           if sid in k and (k.startswith("prices") or k.startswith("scan_") or k.startswith("price_"))]
            for k in keys_to_del:
                _disk_cache.pop(k, None)
                cleared += 1
            _disk_dirty = True
        # ✅ FIX #6: чистим in-memory _price_cache (полностью по appid)
        _price_cache.clear()
        # ✅ FIX #12: прерываем текущий скан, чистим running/progress
        _ach_scan_running.discard(sid)
        _scan_progress.pop(sid, None)
        for k in list(_scan_cache.keys()):
            if sid in k:
                _scan_cache.pop(k, None)
        return JSONResponse({"status": "ok", "cleared": cleared})
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/scan_progress")
async def api_scan_progress(request: Request):
    try:
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        sid = raw if is_valid_steam_id(raw) else await asyncio.to_thread(resolve_id, raw)
        p = _scan_progress.get(sid, {"done": 0, "total": 0, "finished": False})
        return JSONResponse(p)
    except Exception:
        return JSONResponse({"done": 0, "total": 0, "finished": False})


@app.post("/api/subscribe")
async def api_subscribe(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        init_data = data.get("initData", "")
        raw = (data.get("steam_id") or "").strip()
        wv = bool(data.get("watch_vac", False))
        wa = bool(data.get("watch_ach", False))
        if not raw:
            raise HTTPException(400, "steam_id обязателен")
        cid = get_chat_id(init_data)
        if not cid:
            raise HTTPException(400, "Нет Telegram user")
        sid = await asyncio.to_thread(resolve_id, raw)
        if not is_valid_steam_id(sid):
            raise HTTPException(400, "Неверный SteamID")
        try:
            profile = await asyncio.to_thread(api.get_player_summary, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return JSONResponse({"error": "Профиль скрыт", "private": True}, status_code=403)
            return JSONResponse({"error": str(e)}, status_code=500)
        nick = profile.get("personaname", "—")
        bans = await asyncio.to_thread(api.get_player_bans, sid)
        vn = 1 if bans.get("VACBanned") else 0
        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        except Exception:
            games, gc = [], 0
        gc = gc or 0
        ac = 0
        cached_scan = disk_cache_get(f"scan_{sid}_full", _SCAN_TTL)
        if cached_scan:
            ac = cached_scan.get("total_achievements", 0)
        existing = db_query("SELECT * FROM subscriptions WHERE chat_id=? AND steam_id=?", (cid, sid), fetch=True)
        if existing:
            db_query("UPDATE subscriptions SET nickname=?, watch_vac=?, watch_ach=? WHERE chat_id=? AND steam_id=?",
                     (nick, 1 if wv else 0, 1 if wa else 0, cid, sid))
        else:
            db_query("INSERT INTO subscriptions (chat_id, steam_id, nickname, watch_vac, watch_ach, created_at) VALUES (?,?,?,?,?,?)",
                     (cid, sid, nick, 1 if wv else 0, 1 if wa else 0, int(time.time())))
        db_query("""UPDATE subscriptions SET last_vac_status=?, last_achievements=?, last_games_count=?, last_check=?
                    WHERE chat_id=? AND steam_id=?""",
                 (vn, ac, gc, int(time.time()), cid, sid))
        return JSONResponse({"status": "ok", "nickname": nick})
    except HTTPException:
        raise
    except Exception as e:
        log.exception("subscribe")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friend_watch")
async def api_friend_watch(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        init_data = data.get("initData", "")
        raw = (data.get("steam_id") or "").strip()
        # ✅ FIX #7: проверка пустого raw
        if not raw:
            raise HTTPException(400, "steam_id обязателен")
        wo = bool(data.get("watch_online", True))
        wg = bool(data.get("watch_games", True))
        wa = bool(data.get("watch_ach", True))
        cid = get_chat_id(init_data)
        if not cid:
            raise HTTPException(400, "Нет Telegram user")
        sid = await asyncio.to_thread(resolve_id, raw)
        if not is_valid_steam_id(sid):
            raise HTTPException(400, "Неверный SteamID")
        try:
            profile = await asyncio.to_thread(api.get_player_summary, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return JSONResponse({"error": "Профиль скрыт", "private": True}, status_code=403)
            return JSONResponse({"error": str(e)}, status_code=500)
        nick = profile.get("personaname", "—")
        existing = db_query("SELECT * FROM friend_watch WHERE chat_id=? AND steam_id=?", (cid, sid), fetch=True)
        if existing:
            db_query("UPDATE friend_watch SET nickname=?, watch_online=?, watch_games=?, watch_ach=? WHERE chat_id=? AND steam_id=?",
                     (nick, 1 if wo else 0, 1 if wg else 0, 1 if wa else 0, cid, sid))
        else:
            db_query("INSERT INTO friend_watch (chat_id, steam_id, nickname, watch_online, watch_games, watch_ach, created_at) VALUES (?,?,?,?,?,?,?)",
                     (cid, sid, nick, 1 if wo else 0, 1 if wg else 0, 1 if wa else 0, int(time.time())))
        return JSONResponse({"status": "ok", "nickname": nick})
    except HTTPException:
        raise
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/my_watch_status")
async def api_my_watch_status(request: Request):
    try:
        data = await request.json()
        cid = get_chat_id(data.get("initData", ""))
        raw_id = (data.get("steam_id") or "").strip()
        sid = raw_id if is_valid_steam_id(raw_id) else await asyncio.to_thread(resolve_id, raw_id)
        if not cid:
            return JSONResponse({"sub_vac": False, "sub_ach": False, "fw_online": False,
                                  "fw_games": False, "fw_ach": False, "error": "no_user"})
        s = db_query("SELECT * FROM subscriptions WHERE chat_id=? AND steam_id=?", (cid, sid), fetch=True)
        f = db_query("SELECT * FROM friend_watch WHERE chat_id=? AND steam_id=?", (cid, sid), fetch=True)
        return JSONResponse({
            "sub_vac": bool(s[0]["watch_vac"]) if s else False,
            "sub_ach": bool(s[0]["watch_ach"]) if s else False,
            "fw_online": bool(f[0]["watch_online"]) if f else False,
            "fw_games": bool(f[0]["watch_games"]) if f else False,
            "fw_ach": bool(f[0]["watch_ach"]) if f else False,
        })
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/profile")
async def api_profile(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        raw = (data.get("steam_id") or "").strip()
        if not raw:
            raise HTTPException(400, "steam_id обязателен")
        sid = await asyncio.to_thread(resolve_id, raw)
        if not is_valid_steam_id(sid):
            raise HTTPException(400, "Неверный SteamID")
        try:
            profile = await asyncio.to_thread(api.get_player_summary, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response()
            return JSONResponse({"error": "Профиль не найден"}, status_code=404)
        bans = await asyncio.to_thread(api.get_player_bans, sid)
        games_count = 0; hours_total = 0.0; hours_2weeks = 0.0
        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
            # ✅ FIX #8: используем gc, а не len(games) если библиотека обрезана
            games_count = gc or (len(games) if games else 0)
            hours_total = sum(g.get("playtime_forever", 0) for g in games) / 60
            hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
        except SteamBlockedError:
            pass
        except Exception:
            pass
        cid = get_chat_id(data.get("initData", ""))
        sv = sa = False
        if cid:
            for s in await asyncio.to_thread(lambda: db_query(
                "SELECT * FROM subscriptions WHERE chat_id=?", (cid,), fetch=True)):
                if s["steam_id"] == sid:
                    sv = bool(s["watch_vac"]); sa = bool(s["watch_ach"]); break
        personastate = profile.get("personastate", 0)
        lastlogoff = profile.get("lastlogoff", 0)
        if personastate == 0 and lastlogoff and (time.time() - lastlogoff) < 300:
            personastate = 1
        return JSONResponse({
            "steam_id": sid, "nickname": profile.get("personaname", "—"),
            "avatar": profile.get("avatarfull", ""), "profile_url": profile.get("profileurl", ""),
            "country": profile.get("loccountrycode", "—"),
            "is_public": profile.get("communityvisibilitystate", 1) == 3,
            "vac_banned": bans.get("VACBanned", False), "vac_count": bans.get("NumberOfVACBans", 0),
            "game_bans": bans.get("NumberOfGameBans", 0),
            "watch_vac": sv, "watch_ach": sa,
            "timecreated": profile.get("timecreated", 0),
            "status": personastate,
            "game_extrainfo": profile.get("gameextrainfo", ""),
            "games_count": games_count,
            "hours_total": round(hours_total, 1),
            "hours_2weeks": round(hours_2weeks, 1),
        })
    except HTTPException:
        raise
    except Exception as e:
        log.exception("profile")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/games")
async def api_games(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not is_valid_steam_id(sid):
            raise HTTPException(400, "Неверный SteamID")
        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise
        if not games:
            return JSONResponse({"total": gc, "top": [], "hours_total": 0, "hours_2weeks": 0})
        th = sum(g.get("playtime_forever", 0) for g in games) / 60
        h2 = sum(g.get("playtime_2weeks", 0) for g in games) / 60
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]
        return JSONResponse({"total": gc or len(games), "shown": len(games),  # ✅ FIX #8
                              "hours_total": round(th, 1), "hours_2weeks": round(h2, 1),
                              "top": [{"name": g.get("name", "—"), "appid": g.get("appid"),
                                       "hours": round(g.get("playtime_forever", 0) / 60, 1),
                                       "hours_2weeks": round(g.get("playtime_2weeks", 0) / 60, 1)} for g in top]})
    except HTTPException:
        raise
    except Exception as e:
        log.exception("games")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friends")
async def api_friends(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        friends, hint = await asyncio.to_thread(api.get_friend_list, sid)
        if not friends:
            return JSONResponse({"total": 0, "in_game": [], "online": [], "offline": [],
                                  "in_game_count": 0, "online_count": 0, "offline_count": 0,
                                  "hint": hint or "Список друзей пуст"})
        ids = [f["steamid"] for f in friends]
        profiles = await asyncio.to_thread(api.get_friend_summaries, ids)
        ing, on, off = [], [], []
        for p in profiles:
            s = p.get("steamid", ""); n = p.get("personaname", "—"); a = p.get("avatar", "")
            st = p.get("personastate", 0); g = p.get("gameextrainfo", ""); lo = p.get("lastlogoff", 0)
            if st == 0 and lo and (time.time() - lo) < 300:
                st = 1
            e = {"steam_id": s, "name": n, "avatar": a}
            if g: ing.append({**e, "game": g})
            elif st == 1: on.append(e)
            else: off.append(e)
        for l in (ing, on, off):
            l.sort(key=lambda x: x["name"].lower())
        return JSONResponse({"total": len(friends), "loaded": len(profiles),
                              "in_game": ing[:500], "online": on[:500], "offline": off[:500],
                              "in_game_count": len(ing), "online_count": len(on), "offline_count": len(off)})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        log.exception("friends")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/friends_top")
async def api_friends_top(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        friends, _ = await asyncio.to_thread(api.get_friend_list, sid)
        if not friends:
            return JSONResponse({"top": []})
        fids = [f["steamid"] for f in friends[:10]]  # ✅ FIX #18: срез [:20] убран, было [:10]

        def lh(fid):
            try:
                p = api.get_player_summary(fid)
                g, c = api.get_owned_games(fid)
                h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
                return {"steam_id": fid, "nickname": p.get("personaname", "—"),
                        "avatar": p.get("avatar", ""), "hours": h, "games": len(g) if g else c}
            except Exception:
                return None

        # ✅ FIX #4: не блокируем event loop
        results = await _run_in_thread(lambda: list(ThreadPoolExecutor(max_workers=4).map(lh, fids)))
        top = [r for r in results if r]
        top.sort(key=lambda x: x["hours"], reverse=True)
        return JSONResponse({"top": top})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/goals")
async def api_goals(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise
        if not games:
            return JSONResponse({"goals": []})
        goals = []
        ab = [g for g in games if g.get("playtime_forever", 0) == 0]
        if ab:
            goals.append({"icon": "🎮", "title": "Заброшенные игры", "current": 0,
                          "target": min(5, len(ab)), "unit": f"из {len(ab)} не запускал",
                          "hint": "Пройди хотя бы 5 игр"})
        pr = [g for g in games if g.get("playtime_2weeks", 0) > 0]
        if pr:
            goals.append({"icon": "🔥", "title": "Серия активности", "current": len(pr),
                          "target": 7, "unit": "из 7 (за 2 недели)", "hint": "Играй в 7+ игр"})
        ld = await asyncio.to_thread(api.get_badges, sid)
        if ld:
            cl = ld["player_level"]; xc = ld["player_xp"]
            xf = ld["xp_needed_current_level"]; xt = ld["xp_needed_to_level_up"]
            xin = xc - xf; xn = xt - xf
            pct = round(xin / xn * 100, 1) if xn > 0 else 0
            goals.append({"icon": "🎖️", "title": f"Уровень Steam: {cl}", "current": xin,
                          "target": xn, "unit": f"XP (осталось {xt - xc})",
                          "hint": f"Прогресс: {pct}%"})
        return JSONResponse({"goals": goals})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        log.exception("goals")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/achievements")
async def api_achievements(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())

        cached = disk_cache_get(f"scan_{sid}_full", _SCAN_TTL)
        if cached:
            # ✅ FIX #13: добавляем total_games из кэша
            return JSONResponse({
                "platinums": len(cached["platinums"]),
                "total_achievements": cached["total_achievements"],
                "scanned_games": cached["scanned_games"],
                "total_games": cached.get("total_games", 0),
                "list": cached["platinums"][:300],
                "rare": cached["rare"][:50],
                "status": "ok",
            })

        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise

        if not games:
            return JSONResponse({"platinums": 0, "total_achievements": 0,
                                  "scanned_games": 0, "total_games": gc,
                                  "list": [], "rare": [], "status": "ok"})

        if sid not in _ach_scan_running:
            _ach_scan_running.add(sid)
            asyncio.create_task(_scan_achievements_background(sid, games))

        prog = _scan_progress.get(sid, {"done": 0, "total": 0, "finished": False})
        return JSONResponse({
            "platinums": 0, "total_achievements": 0, "scanned_games": 0,
            "total_games": gc or len(games),  # ✅ FIX #8
            "list": [], "rare": [],
            "status": "loading",
            "progress": prog,
        })
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        log.exception("achievements")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/prices")
async def api_prices(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not sid:
            raise HTTPException(400, "steam_id обязателен")

        cached = disk_cache_get(f"prices_full_{sid}", _PRICE_TTL)
        if cached:
            return JSONResponse(cached)

        partial = disk_cache_get(f"prices_partial_{sid}", 3600)
        if partial:
            if sid not in _MAX_PRICES_LOADING:
                try:
                    games, _ = await asyncio.to_thread(api.get_owned_games, sid)
                    appids = [g["appid"] for g in games if g.get("appid")]
                    _MAX_PRICES_LOADING.add(sid)
                    asyncio.create_task(_load_prices_background(sid, appids))
                except Exception:
                    pass
            return JSONResponse(partial)

        if sid in _MAX_PRICES_LOADING:
            return JSONResponse({"total_rub": 0, "priced": 0, "free": 0,
                                  "unavailable": 0, "checked": 0,
                                  "status": "loading", "hint": "⏳ Загружается..."})

        try:
            games, _ = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise

        appids = [g["appid"] for g in games if g.get("appid")]
        if not appids:
            return JSONResponse({"total_rub": 0, "priced": 0, "free": 0,
                                  "unavailable": 0, "checked": 0})

        _MAX_PRICES_LOADING.add(sid)
        asyncio.create_task(_load_prices_background(sid, appids))

        return JSONResponse({"total_rub": 0, "priced": 0, "free": 0,
                              "unavailable": 0, "checked": 0,
                              "status": "loading", "hint": "⏳ Загружается..."})
    except HTTPException:
        raise
    except Exception as e:
        log.exception("prices")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/inventory")
async def api_inventory(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        items = await asyncio.to_thread(api.get_inventory, sid, 730, 2)
        if not items:
            return JSONResponse({"total_count": 0, "unique_count": 0, "priced_count": 0,
                                  "total_rub": 0.0, "top": [], "hint": "Инвентарь пуст или скрыт"})
        tc = sum(i["amount"] for i in items)

        def imp(it):
            n = it["name"].lower(); s = 0
            if "★" in it["name"] or "knife" in n: s += 100
            if "stattrak" in n: s += 50
            if "gloves" in n or "перчатки" in n: s += 80
            if "awp" in n or "ak-47" in n or "m4a" in n: s += 20
            return -s

        sorted_items = sorted(items, key=imp)
        uniq, seen = [], set()
        for it in sorted_items:
            if it["name"] not in seen:
                seen.add(it["name"]); uniq.append(it)
                if len(uniq) >= 20: break
        prices = {}

        # ✅ FIX #22: try/except внутри, и запускаем в executor (не блокируем loop)
        def fp(it):
            try:
                p = api.get_market_price(it["name"], 730, 5)
            except Exception:
                p = 0.0
            time.sleep(1.0)
            return it["name"], p, it["amount"], it.get("icon", "")

        results = await _run_in_thread(
            lambda: list(ThreadPoolExecutor(max_workers=2).map(fp, uniq))
        )
        for n, p, a, ic in results:
            if p > 0:
                prices[n] = {"price": p, "amount": a, "icon": ic}
        tr = sum(v["price"] * v["amount"] for v in prices.values())
        top = [{"name": k, "price": v["price"], "amount": v["amount"], "icon": v["icon"],
                "total": v["price"] * v["amount"]} for k, v in prices.items()]
        top.sort(key=lambda x: x["total"], reverse=True)
        return JSONResponse({"total_count": tc, "unique_count": len(items),
                              "priced_count": len(prices), "total_rub": round(tr, 2), "top": top[:20]})
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/wishlist")
async def api_wishlist(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not sid:
            raise HTTPException(400, "steam_id обязателен")
        try:
            r = api._req(f"{api.BASE}/IWishlistService/GetWishlist/v1/", {"steamid": sid})
            if r.status_code != 200:
                return JSONResponse({"count": 0, "items": [], "total_rub": 0.0, "hint": "Wishlist недоступен"})
            jd = r.json()
        except SteamBlockedError:
            return blocked_response()
        except Exception:
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0, "hint": "Wishlist недоступен"})
        if not isinstance(jd, dict):
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0, "hint": "Пусто"})
        resp = jd.get("response", {})
        if not isinstance(resp, dict):
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0, "hint": "Пусто"})
        items = resp.get("items", [])
        if not isinstance(items, list): items = []
        if not items:
            return JSONResponse({"count": 0, "items": [], "total_rub": 0.0, "hint": "Wishlist пуст"})

        def prio(x):
            if not isinstance(x, dict): return 999
            p = x.get("priority", 999)
            return p if isinstance(p, int) else 999

        items.sort(key=prio)
        top = [x for x in items[:20] if isinstance(x, dict)]

        def fii(item):
            appid = item.get("appid")
            if not appid: return None
            ck = f"wl_{appid}"
            cached = disk_cache_get(ck, 3 * 24 * 3600)
            if cached is not None: return cached
            name = f"App {appid}"; price = 0.0; is_free = False; discount = 0
            if not _store_breaker.is_blocked() and not _steam_is_blocked():
                for cc in ["ru", "kz", "us"]:
                    try:
                        r = _session.get(f"{api.STORE}/appdetails",
                                         params={"appids": appid, "cc": cc, "l": "russian"},
                                         timeout=10, headers=get_random_headers())
                        if r.status_code == 403 and _looks_like_waf_block(r):
                            _mark_steam_blocked(); break
                        if r.status_code == 429:
                            _store_breaker.record_429(); break
                        if r.status_code != 200: continue
                        d = r.json().get(str(appid), {})
                        if not d.get("success"): continue
                        db = d.get("data", {}) or {}
                        rn = db.get("name")
                        if rn: name = rn
                        if db.get("is_free"): is_free = True; price = 0; break
                        pi = db.get("price_overview")
                        if pi:
                            p = api._price_from(pi)
                            discount = pi.get("discount_percent", 0)
                            if p and p > 0: price = p; break
                    except Exception: continue
            if price == 0 and not is_free:
                spy = api._steamspy_price(appid)
                if spy: price, is_free = spy
            res = {"name": name, "price": round(price, 2), "is_free": is_free, "discount_percent": discount}
            disk_cache_set(ck, res)
            return res

        # ✅ FIX #4: не блокируем loop
        raw_results = await _run_in_thread(
            lambda: list(ThreadPoolExecutor(max_workers=3).map(fii, top))
        )
        results = [r for r in raw_results if r]
        tr = sum(x["price"] for x in results if x["price"] > 0)
        results.sort(key=lambda x: (x["price"] == 0, -x["price"]))
        return JSONResponse({"count": len(items), "shown": len(results),
                              "items": results, "total_rub": round(tr, 2)})
    except HTTPException:
        raise
    except Exception as e:
        log.exception("wishlist")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/badges")
async def api_badges(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        if not sid:
            raise HTTPException(400, "steam_id обязателен")
        b = await asyncio.to_thread(api.get_badges_full, sid)
        if not b:
            return JSONResponse({"level": 0, "xp": 0, "xp_in_level": 0, "xp_needed": 1,
                                  "xp_left": 1, "progress": 0, "next_level": 1,
                                  "badges_count": 0, "total_xp": 0, "badges": [], "awards": []})
        return JSONResponse(b)
    except SteamBlockedError:
        return blocked_response()
    except HTTPException:
        raise
    except Exception as e:
        log.exception("badges")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/cs2_stats")
async def api_cs2_stats(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        sm = await asyncio.to_thread(api.get_user_stats, sid, 730)
        
        if not sm:
            return JSONResponse({"games": []})

        # Безопасное приведение к int (Steam иногда отдаёт строки)
        def gv(k): 
            try: return int(sm.get(k, 0))
            except: return 0

        k = gv("total_kills")
        d = gv("total_deaths")
        w = gv("total_wins")
        m = gv("total_matches_played")
        
        # ✅ ФИКС HS: В CS2 ключ называется total_kills_headshot (а не total_headshot_kills)
        hs = gv("total_kills_headshot") or gv("total_headshot_kills")
        
        sf = gv("total_shots_fired")
        sh = gv("total_shots_hit")

        # Список полей для вывода
        fm = [
            ("total_kills", "🔫 Убийств"),
            ("total_deaths", "💀 Смертей"),
            ("total_wins", "🏆 Побед"),
            ("total_matches_played", "🎮 Матчей"),
            ("total_damage_done", "💥 Урона"),
            ("total_rounds_played", "⏱️ Раундов"), 
            ("total_bombs_planted", "💣 Бомб заложено"),
            ("total_bombs_defused", "🧯 Бомб разминировано"), 
            ("total_mvps", "⭐ MVP"),
            ("total_weapons_donated", "🎁 Оружия отдано"),
            ("total_money_earned", "💰 Денег заработано"),
            ("total_kills_knife", "🔪 Убийств ножом"), 
            ("total_kills_taser", "⚡ Убийств тазером"),
            ("total_shots_fired", "🔫 Выстрелов сделано"), 
            ("total_shots_hit", "🎯 Выстрелов в цель")
        ]
        
        fields = [{"label": l, "value": gv(key)} for key, l in fm if key in sm and gv(key) > 0]

        # ✅ ФИКС K/D
        if k > 0 or d > 0:
            fields.append({"label": "⚡ K/D", "value": round(k / max(1, d), 2)})
        
        # ✅ ФИКС HS %
        if k > 0 and hs > 0:
            fields.append({"label": "🎯 HS %", "value": f"{round(hs / k * 100, 1)}%"})
        
        # ✅ ФИКС Точность
        if sf > 0 and sh > 0:
            fields.append({"label": "🎯 Точность", "value": f"{round(sh / sf * 100, 1)}%"})
        
        # ✅ ФИКС Winrate (не может быть больше 100%)
        if m > 0 and w > 0:
            wr = min(100.0, round(w / m * 100, 1))
            fields.append({"label": "🏅 Winrate", "value": f"{wr}%"})
        elif m == 0 and w > 0:
            fields.append({"label": "🏅 Побед (всего)", "value": w})

        return JSONResponse({"games": [{"name": "CS2", "fields": fields}]})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/rarity")
async def api_rarity(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise
        if not games:
            return JSONResponse({"score": 0, "percentile": 0, "rank": "Обычный",
                                  "games": 0, "hours": 0, "achievements": 0, "platinums": 0,
                                  "percentile_str": "0%"})

        scan = disk_cache_get(f"scan_{sid}_full", _SCAN_TTL)
        if not scan:
            scan = {"platinums": [], "total_achievements": 0, "scanned_games": 0, "per_game": {}}

        games_count = len(games)
        th = sum(g.get("playtime_forever", 0) for g in games) / 60
        ta = scan.get("total_achievements", 0)
        pl = len(scan.get("platinums", []))

        score = games_count + th * 0.3 + ta * 0.7 + pl * 50

        if score < 100:   pct = 10.0;  rank = "🐣 Новичок"
        elif score < 500: pct = 25.0;  rank = "🎮 Маленькая библиотека"
        elif score < 1500: pct = 50.0; rank = "🕹 Обычный"
        elif score < 3000: pct = 70.0; rank = "🔥 Активный"
        elif score < 6000: pct = 85.0; rank = "💪 Хардкор"
        elif score < 12000: pct = 95.0; rank = "🏆 Профи"
        else: pct = 99.5; rank = "👑 Легенда Steam"

        if score < 500 and score >= 100:
            pct = 10 + (score - 100) / 400 * 15
        elif score < 1500 and score >= 500:
            pct = 25 + (score - 500) / 1000 * 25
        elif score < 3000 and score >= 1500:
            pct = 50 + (score - 1500) / 1500 * 20
        elif score < 6000 and score >= 3000:
            pct = 70 + (score - 3000) / 3000 * 15
        elif score < 12000 and score >= 6000:
            pct = 85 + (score - 6000) / 6000 * 10
        elif score >= 12000:
            pct = 95 + min(4.5, (score - 12000) / 10000)

        pct = round(pct, 1)
        pct_str = f"{pct:.1f}%".replace(".0%", "%")

        return JSONResponse({
            "score": round(score, 1),
            "percentile": pct,
            "percentile_str": pct_str,
            "rank": rank,
            "games": games_count,
            "hours": round(th, 1),
            "achievements": ta,
            "platinums": pl,
            "scanned": scan.get("scanned_games", 0),
        })
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        log.exception("rarity")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/common_games")
async def api_common_games(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid1 = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        sid2 = await asyncio.to_thread(resolve_id, (data.get("steam_id2") or "").strip())
        if not sid1 or not sid2:
            raise HTTPException(400, "Нужны оба SteamID")
        try:
            # ✅ FIX #21: берём полные библиотеки без _limit_games для точности
            g1, _ = await asyncio.to_thread(api.get_owned_games, sid1, True)
            g2, _ = await asyncio.to_thread(api.get_owned_games, sid2, True)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Одна из библиотек скрыта")
            raise
        map2 = {g["appid"]: g for g in g2 if g.get("appid")}
        common = []
        for g in g1:
            aid = g.get("appid")
            if aid in map2:
                h1 = round(g.get("playtime_forever", 0) / 60, 1)
                h2 = round(map2[aid].get("playtime_forever", 0) / 60, 1)
                common.append({"appid": aid, "name": g.get("name", "—"),
                                "hours_1": h1, "hours_2": h2, "hours_total": h1 + h2})
        common.sort(key=lambda x: x["hours_total"], reverse=True)
        return JSONResponse({"count": len(common), "items": common[:50],
                              "games_1": len(g1), "games_2": len(g2)})
    except HTTPException:
        raise
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/genres")
async def api_genres(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        try:
            games, _ = await asyncio.to_thread(api.get_owned_games, sid)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Библиотека скрыта")
            raise
        if not games:
            return JSONResponse({"genres": []})
        top = sorted([g for g in games if g.get("playtime_forever", 0) > 0],
                     key=lambda g: g.get("playtime_forever", 0), reverse=True)[:30]
        appids = [g["appid"] for g in top if g.get("appid")]
        gmap = await asyncio.to_thread(api.get_genres, appids)
        counter = {}
        for g in top:
            aid = g.get("appid"); genres = gmap.get(aid, [])
            hours = g.get("playtime_forever", 0) / 60
            for gen in genres:
                counter.setdefault(gen, {"games": 0, "hours": 0.0})
                counter[gen]["games"] += 1
                counter[gen]["hours"] += hours
        result = [{"genre": k, "games": v["games"], "hours": round(v["hours"], 1)} for k, v in counter.items()]
        result.sort(key=lambda x: x["hours"], reverse=True)
        return JSONResponse({"genres": result[:15]})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/history")
async def api_history(request: Request):
    try:
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        rows = await asyncio.to_thread(lambda: db_query(
            "SELECT ts, games_count, hours, ach, plats FROM snapshots WHERE steam_id=? ORDER BY ts ASC LIMIT 90",
            (sid,), fetch=True))
        if not rows:
            return JSONResponse({"snapshots": [], "diff": None, "hint": "История появится позже"})
        latest = rows[-1]
        week_ago = int(time.time()) - 7 * 86400
        prev = None
        for r in rows:
            if r["ts"] <= week_ago:
                prev = r
        diff = None
        if prev:
            diff = {"games": (latest["games_count"] or 0) - (prev["games_count"] or 0),
                    "hours": round((latest["hours"] or 0) - (prev["hours"] or 0), 1),
                    "ach": (latest["ach"] or 0) - (prev["ach"] or 0),
                    "plats": (latest["plats"] or 0) - (prev["plats"] or 0),
                    "days": round((latest["ts"] - prev["ts"]) / 86400)}
        return JSONResponse({"snapshots": rows[-30:], "diff": diff})
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/export/csv")
async def api_export_csv(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        # ✅ FIX #20: приватный ответ вместо 500
        try:
            profile = await asyncio.to_thread(api.get_player_summary, sid)
            games, gc = await asyncio.to_thread(api.get_owned_games, sid, True)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Профиль или библиотека скрыта")
            raise
        buf = io.StringIO()
        w = csv.writer(buf, delimiter=';')
        w.writerow(["SteamID", sid])
        w.writerow(["Ник", profile.get("personaname", "—")])
        w.writerow(["Страна", profile.get("loccountrycode", "—")])
        w.writerow(["Игр", len(games)])
        w.writerow([])
        w.writerow(["AppID", "Название", "Часов", "За 2 недели", "Последняя игра"])
        for g in sorted(games, key=lambda x: x.get("playtime_forever", 0), reverse=True):
            w.writerow([g.get("appid", ""), g.get("name", ""), round(g.get("playtime_forever", 0) / 60, 1),
                        round(g.get("playtime_2weeks", 0) / 60, 1), g.get("rtime_last_played", "")])
        content = buf.getvalue().encode("utf-8-sig")
        return Response(content=content, media_type="text/csv",
                        headers={"Content-Disposition": f"attachment; filename=steam_{sid}.csv"})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/export/json")
async def api_export_json(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        sid = await asyncio.to_thread(resolve_id, (data.get("steam_id") or "").strip())
        # ✅ FIX #20: приватный ответ вместо 500
        try:
            profile = await asyncio.to_thread(api.get_player_summary, sid)
            bans = await asyncio.to_thread(api.get_player_bans, sid)
            games, gc = await asyncio.to_thread(api.get_owned_games, sid, True)
        except SteamBlockedError:
            return blocked_response()
        except Exception as e:
            if _is_private_error(e):
                return private_response("Профиль или библиотека скрыта")
            raise
        scan = disk_cache_get(f"scan_{sid}_full", _SCAN_TTL) or {"platinums": [], "rare": [], "total_achievements": 0}
        payload = {"profile": {"steam_id": sid, "nickname": profile.get("personaname"),
                                "country": profile.get("loccountrycode"),
                                "created": profile.get("timecreated")},
                    "vac": bans, "games_count": gc or len(games),  # ✅ FIX #8
                    "hours_total": round(sum(g.get("playtime_forever", 0) for g in games) / 60, 1),
                    "hours_2weeks": round(sum(g.get("playtime_2weeks", 0) for g in games) / 60, 1),
                    "achievements": scan["total_achievements"],
                    "platinums": scan["platinums"][:50],
                    "rare": scan["rare"][:20],
                    "games": [{"appid": g.get("appid"), "name": g.get("name"),
                               "hours": round(g.get("playtime_forever", 0) / 60, 1)}
                              for g in sorted(games, key=lambda x: x.get("playtime_forever", 0), reverse=True)[:200]],
                    "exported_at": datetime.now().isoformat()}
        content = _json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        return Response(content=content, media_type="application/json",
                        headers={"Content-Disposition": f"attachment; filename=steam_{sid}.json"})
    except SteamBlockedError:
        return blocked_response()
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/compare_multi")
async def api_compare_multi(request: Request):
    try:
        if _steam_is_blocked():
            return blocked_response()
        data = await request.json()
        ids = data.get("steam_ids") or []
        if len(ids) < 2:
            raise HTTPException(400, "Нужно 2+ SteamID")
        ids = ids[:5]

        def load(raw):
            try:
                s = resolve_id(raw)
                p = api.get_player_summary(s)
                b = api.get_player_bans(s)
                try:
                    g, c = api.get_owned_games(s)
                except Exception:
                    g, c = [], 0
                h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
                h2 = round(sum(x.get("playtime_2weeks", 0) for x in g) / 60, 1)
                return {"steam_id": s, "nickname": p.get("personaname", "—"),
                        "avatar": p.get("avatarfull", ""), "games": c or len(g),  # ✅ FIX #8
                        "hours": h, "hours_2weeks": h2, "vac": b.get("VACBanned", False)}
            except SteamBlockedError:
                return {"error": "Steam WAF", "nickname": raw[:20], "games": 0, "hours": 0}
            except Exception as e:
                return {"error": str(e), "nickname": raw[:20], "games": 0, "hours": 0}

        # ✅ FIX #4: не блокируем loop
        profiles = await _run_in_thread(
            lambda: list(ThreadPoolExecutor(max_workers=3).map(load, ids))
        )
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


async def main():
    init_db()
    _load_disk_cache()
    asyncio.create_task(asyncio.to_thread(update_rates))
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="warning")
    server = uvicorn.Server(config)
    log.info(f"Порт {PORT}")
    log.info(f"⚙️ Rate limit: {RATE_LIMIT_PER_MIN}/мин")
    log.info(f"⚙️ MAX_ACH_SCAN={MAX_ACH_SCAN}, TTL scan={_SCAN_TTL}s, TTL price={_PRICE_TTL}s")
    await asyncio.gather(
        start_bot(),
        server.serve(),
        monitor_subscriptions(),
        friend_watch_loop(),
        friend_library_loop(),
        daily_snapshot_loop(),
        daily_digest_loop(),
        discount_watch_loop(),
        _disk_cache_saver(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
