"""Steam Mini App — версия 2 (исправлены все найденные баги)."""
import asyncio, os, re, time, random, sqlite3, logging, threading, functools
import json as _json, csv, io, hmac, hashlib
import xml.etree.ElementTree as ET
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from html import escape as esc
from urllib.parse import parse_qsl, urlparse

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
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
PORT = int(os.getenv("PORT", "3000"))

MONITOR_INTERVAL  = int(os.getenv("MONITOR_INTERVAL", "3600"))
FAST_INTERVAL     = int(os.getenv("FAST_INTERVAL", "300"))     # было 1800; теперь запросы батчатся
SLOW_INTERVAL     = int(os.getenv("SLOW_INTERVAL", "21600"))
DIGEST_HOUR       = int(os.getenv("DIGEST_HOUR", "10"))
DISCOUNT_INTERVAL = int(os.getenv("DISCOUNT_INTERVAL", "86400"))
SCAN_UNPLAYED     = os.getenv("SCAN_UNPLAYED", "0") == "1"

REGIONS_ORDER = ["ru", "kz", "us"]
DB_FILE = os.getenv("DB_FILE", "steam_monitor.db")
MAX_GAMES_PER_PROFILE  = 3000
MAX_STEAMSPY_PER_BATCH = 300
MAX_ACH_SCAN           = 1000
MAX_CONCURRENT_SCANS   = 2
MAX_SUBS_PER_USER      = 10
MAX_FRIEND_WATCH_PER_USER = 20

_MAX_PRICE_CACHE   = 50_000
_MAX_SCAN_PROGRESS = 500

if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN missing")
if not STEAM_API_KEY:
    raise ValueError("STEAM_API_KEY missing")
if not WEBAPP_URL:
    raise ValueError("WEBAPP_URL missing")
if not WEBAPP_URL.startswith("https://"):
    raise ValueError("WEBAPP_URL must be https://")

_p = urlparse(WEBAPP_URL)
WEBAPP_ORIGIN = f"{_p.scheme}://{_p.netloc}"

try:
    from zoneinfo import ZoneInfo
    _TZ = ZoneInfo(os.getenv("TZ_NAME", "Europe/Moscow"))
except Exception:
    _TZ = timezone(timedelta(hours=3))


def _now_local():
    return datetime.now(_TZ)


# ====== ЛОГИ (с вырезанием секретов) ======
_SECRETS = [s for s in (BOT_TOKEN, STEAM_API_KEY) if s]


class _ScrubFormatter(logging.Formatter):
    def format(self, record):
        s = super().format(record)
        for sec in _SECRETS:
            s = s.replace(sec, "***")
        return s


_h = logging.StreamHandler()
_h.setFormatter(_ScrubFormatter("%(asctime)s [%(levelname)s] %(message)s"))
logging.basicConfig(level=logging.INFO, handlers=[_h])
log = logging.getLogger("SteamMiniApp")


# ====== ИСКЛЮЧЕНИЯ (тексты безопасны для показа пользователю) ======
class SteamBlockedError(Exception):
    pass


class SteamError(Exception):
    pass


class SteamNetworkError(SteamError):
    pass


class SteamHTTPError(SteamError):
    def __init__(self, status):
        super().__init__(f"Ошибка Steam API ({status})")
        self.status = status


class PrivateProfileError(SteamError):
    pass


class SteamNotFound(SteamError):
    pass


class InvalidSteamID(SteamError):
    pass


class RateLimited(Exception):
    pass


def _is_private_error(e):
    return isinstance(e, PrivateProfileError)


def _user_msg(e):
    return str(e) if isinstance(e, SteamError) else "Ошибка, попробуйте позже"


# ====== ФОНОВЫЕ ЗАДАЧИ (держим ссылки, чтобы GC не убил) ======
_bg_tasks = set()


def spawn(coro):
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_bg_tasks.discard)
    return t


# ====== RATE LIMITERS ======
class _RateBucket:
    def __init__(self, limit, window):
        self.limit = limit
        self.window = window
        self.q = deque()
        self.lock = threading.Lock()

    def wait(self):
        while True:
            with self.lock:
                now = time.time()
                while self.q and self.q[0] < now - self.window:
                    self.q.popleft()
                if len(self.q) < self.limit:
                    self.q.append(now)
                    return
                delay = self.q[0] + self.window - now
            time.sleep(max(0.05, delay))


class _KeyLimiter:
    """Скользящее окно на ключ (пользователь/IP)."""
    def __init__(self, limit, window):
        self.limit = limit
        self.window = window
        self._hits = {}
        self._lock = threading.Lock()

    def allow(self, key):
        now = time.time()
        with self._lock:
            q = self._hits.get(key)
            if q is None:
                if len(self._hits) > 20000:
                    self._hits = {k: v for k, v in self._hits.items()
                                  if v and v[-1] > now - self.window}
                q = self._hits[key] = deque()
            while q and q[0] < now - self.window:
                q.popleft()
            if len(q) >= self.limit:
                return False
            q.append(now)
            return True


RATE_LIMIT_PER_MIN = 300
BULK_LIMIT_PER_MIN = 200     # массовые сканы не могут занять весь общий лимит
_global_bucket = _RateBucket(RATE_LIMIT_PER_MIN, 60)
_bulk_bucket = _RateBucket(BULK_LIMIT_PER_MIN, 60)
_tl = threading.local()

_api_limiter = _KeyLimiter(120, 60)
_heavy_limiter = _KeyLimiter(15, 60)
_scan_start_limiter = _KeyLimiter(4, 600)


class _RateLimitedAdapter(HTTPAdapter):
    def send(self, request, **kwargs):
        if "steampowered.com" in (request.url or ""):
            if getattr(_tl, "bulk", False):
                _bulk_bucket.wait()
            _global_bucket.wait()
        return super().send(request, **kwargs)


# ====== STEAM WAF ======
_steam_block_until = 0
_steam_block_lock = threading.Lock()
STEAM_BLOCK_SECONDS = 1800


def _steam_is_blocked():
    with _steam_block_lock:
        return time.time() < _steam_block_until


def _steam_blocked_remaining():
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


async def _wait_unblocked(max_wait=None):
    waited = 0
    while _steam_is_blocked():
        await asyncio.sleep(60)
        waited += 60
        if max_wait and waited >= max_wait:
            break


# ====== TELEGRAM initData ======
def _validate_init_data(init_data: str, max_age: int = 86400):
    """Проверяет подпись Telegram WebApp initData. Возвращает dict user или None."""
    if not init_data or not isinstance(init_data, str):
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
        auth_date = int(pairs.get("auth_date", "0") or 0)
        if not auth_date or time.time() - auth_date > max_age:
            return None
        user_raw = pairs.get("user")
        if not user_raw:
            return None
        return _json.loads(user_raw)
    except Exception:
        return None


def get_chat_id(init_data: str):
    user = _validate_init_data(init_data)
    if not isinstance(user, dict):
        return None
    uid = user.get("id")
    try:
        return int(uid) if uid is not None else None
    except (TypeError, ValueError):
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
            self.consecutive_429 = 0


_store_breaker = StoreCircuitBreaker(5, 15 * 60)


def private_response(msg="Профиль скрыт настройками приватности Steam"):
    return JSONResponse({"error": msg, "private": True}, status_code=403)


def blocked_response(msg="Steam временно недоступен. Попробуйте позже."):
    return JSONResponse({"error": msg, "blocked": True}, status_code=503)


_session = requests.Session()
_adapter = _RateLimitedAdapter(pool_connections=64, pool_maxsize=64, max_retries=1)
_session.mount("https://", _adapter)

# ====== ДИСКОВЫЙ КЭШ ======
_DISK_CACHE_FILE = os.getenv("DISK_CACHE_FILE", "steam_cache.json")
_DISK_MAX_AGE = 30 * 86400
_DISK_MAX_ENTRIES = 100_000
_PREFIX_MAX_AGE = {
    "owned_": 3 * 3600, "ps_": 3 * 3600, "inv_": 86400, "mkt_": 86400,
    "prices_partial_": 86400, "vanity_": 7 * 86400, "friends_top_": 3600,
    "scan_": 3 * 86400, "price_": 4 * 86400, "spy_": 4 * 86400,
    "prices_full_": 4 * 86400, "wl_": 4 * 86400,
}
_disk_cache = {}
_disk_lock = threading.Lock()
_disk_loaded = False
_disk_version = 0
_disk_saved_version = 0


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
                    loaded = _json.load(f)
                    if isinstance(loaded, dict):
                        _disk_cache = loaded
        except Exception:
            _disk_cache = {}
        _disk_loaded = True


def disk_cache_entry(key):
    """(ts, data) или None, без проверки TTL."""
    _load_disk_cache()
    v = _disk_cache.get(key)
    if not isinstance(v, dict) or "data" not in v:
        return None
    return v.get("ts", 0), v["data"]


def disk_cache_get(key, ttl):
    e = disk_cache_entry(key)
    if not e:
        return None
    ts, data = e
    if time.time() - ts > ttl:
        return None
    return data


def disk_cache_set(key, data):
    global _disk_version
    _load_disk_cache()
    with _disk_lock:
        _disk_cache[key] = {"ts": time.time(), "data": data}
        _disk_version += 1


def disk_cache_delete_prefixes(prefixes):
    global _disk_version
    _load_disk_cache()
    n = 0
    with _disk_lock:
        for k in list(_disk_cache.keys()):
            if k.startswith(tuple(prefixes)):
                _disk_cache.pop(k, None)
                n += 1
        if n:
            _disk_version += 1
    return n


def _purge_disk_cache():
    global _disk_version
    _load_disk_cache()
    now = time.time()
    removed = 0
    with _disk_lock:
        for k in list(_disk_cache.keys()):
            v = _disk_cache[k]
            ts = v.get("ts", 0) if isinstance(v, dict) else 0
            max_age = _DISK_MAX_AGE
            for p, a in _PREFIX_MAX_AGE.items():
                if k.startswith(p):
                    max_age = a
                    break
            if now - ts > max_age:
                del _disk_cache[k]
                removed += 1
        excess = len(_disk_cache) - _DISK_MAX_ENTRIES
        if excess > 0:
            oldest = sorted(_disk_cache.items(), key=lambda kv: kv[1].get("ts", 0))[:excess]
            for k, _ in oldest:
                del _disk_cache[k]
                removed += 1
        if removed:
            _disk_version += 1
    if removed:
        log.info(f"🧹 Кэш: удалено {removed} устаревших записей")


def _save_disk_cache_sync():
    global _disk_saved_version
    with _disk_lock:
        ver = _disk_version
        if ver == _disk_saved_version:
            return
        snapshot = dict(_disk_cache)
    tmp = _DISK_CACHE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        _json.dump(snapshot, f, ensure_ascii=False)
    os.replace(tmp, _DISK_CACHE_FILE)
    with _disk_lock:
        _disk_saved_version = ver


async def _disk_cache_saver():
    ticks = 0
    while True:
        await asyncio.sleep(30)
        ticks += 1
        try:
            if ticks % 20 == 0:
                await asyncio.to_thread(_purge_disk_cache)
            await asyncio.to_thread(_save_disk_cache_sync)
        except Exception as e:
            log.warning(f"disk saver: {e}")


# ====== БД ======
_db_lock = threading.Lock()


def _connect():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with _db_lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL")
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
            cur.execute("CREATE INDEX IF NOT EXISTS idx_sub_chat ON subscriptions(chat_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_fw_chat ON friend_watch(chat_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_snap ON snapshots(steam_id, ts)")
            conn.commit()
        finally:
            conn.close()
    log.info("БД готова")


def db_query(sql, params=(), fetch=False):
    with _db_lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            result = [dict(r) for r in cur.fetchall()] if fetch else cur.lastrowid
            conn.commit()
            return result
        finally:
            conn.close()


async def adb(sql, params=(), fetch=False):
    return await asyncio.to_thread(db_query, sql, params, fetch)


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
_SCAN_TTL = 48 * 3600
_PARTIAL_SCAN_TTL = 1800
_rates_cache = {"ts": 0, "usd_to_rub": 95.0, "kzt_to_rub": 0.20, "eur_to_rub": 100.0}

_prices_loading = set()
_ach_scan_running = set()
_scan_cancel = set()
_scan_progress = {}
_refresh_cooldown = {}


def _trim_dict(d, max_size):
    if len(d) <= max_size:
        return
    for k in list(d.keys())[:len(d) - max_size]:
        d.pop(k, None)


def _set_progress(sid, done, total, finished):
    _scan_progress[sid] = {"done": done, "total": total, "finished": finished}
    _trim_dict(_scan_progress, _MAX_SCAN_PROGRESS)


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
        # повторить через ~5 минут, а не через час
        _rates_cache["ts"] = now - 3300


async def rates_loop():
    while True:
        try:
            await asyncio.to_thread(update_rates)
        except Exception as e:
            log.warning(f"rates: {e}")
        await asyncio.sleep(600)


# ====== SPYSTEAM throttle ======
_spy_lock = threading.Lock()
_spy_next = 0.0
SPY_INTERVAL = 1.0


def _spy_throttle():
    global _spy_next
    with _spy_lock:
        now = time.time()
        wait = max(0.0, _spy_next - now)
        _spy_next = max(now, _spy_next) + SPY_INTERVAL
    if wait:
        time.sleep(wait)


def is_valid_steam_id(sid) -> bool:
    return (isinstance(sid, str) and sid.isdigit() and len(sid) == 17
            and sid.startswith("7656119"))


_VANITY_RE = re.compile(r"^[A-Za-z0-9_\-]{2,64}$")


def _parse_market_price(s):
    """'1 234,56 руб.' / '$1,234.56' -> float (0.0 при неудаче)."""
    if not s:
        return 0.0
    t = re.sub(r"[^\d,.]", "", str(s)).strip(".,")
    if not t:
        return 0.0
    if "," in t and "." in t:
        if t.rfind(",") > t.rfind("."):
            t = t.replace(".", "").replace(",", ".")
        else:
            t = t.replace(",", "")
    elif "," in t:
        t = t.replace(",", ".")
    if t.count(".") > 1:
        head, _, tail = t.rpartition(".")
        t = head.replace(".", "") + "." + tail
    try:
        return float(t)
    except ValueError:
        return 0.0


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
        r = None
        for attempt in range(retries):
            try:
                h = headers or get_random_headers()
                r = _session.get(url, params=params, timeout=timeout, headers=h)
                if r.status_code == 403 and _looks_like_waf_block(r):
                    _mark_steam_blocked()
                    raise SteamBlockedError("Steam WAF Access Denied")
                if r.status_code in (429, 503):
                    if attempt < retries - 1:
                        time.sleep(2 ** attempt)
                    continue
                return r
            except SteamBlockedError:
                raise
            except requests.exceptions.RequestException as e:
                log.debug(f"request error: {type(e).__name__}")   # текст e может содержать ключ
                time.sleep(1 + attempt)
        if r is not None:
            return r
        raise SteamNetworkError("Сеть Steam недоступна")

    def _get(self, url, params=None):
        r = self._req(url, params)
        if r.status_code == 403:
            raise PrivateProfileError("Профиль приватный")
        if r.status_code >= 400:
            raise SteamHTTPError(r.status_code)
        try:
            return r.json()
        except ValueError:
            raise SteamError("Некорректный ответ Steam")

    def resolve_vanity(self, v):
        v = (v or "").strip()
        if not _VANITY_RE.match(v):
            raise InvalidSteamID("Неверный SteamID или ник")
        ck = f"vanity_{v.lower()}"
        c = disk_cache_get(ck, 7 * 86400)
        if c:
            return c
        d = self._get(f"{self.BASE}/ISteamUser/ResolveVanityURL/v1/", {"vanityurl": v})
        r = d.get("response", {})
        if r.get("success") != 1 or not r.get("steamid"):
            raise SteamNotFound("Профиль не найден")
        disk_cache_set(ck, r["steamid"])
        return r["steamid"]

    def get_player_summary(self, sid):
        ck = f"ps_{sid}"
        c = disk_cache_get(ck, 600)
        if c is not None:
            return c
        d = self._get(f"{self.BASE}/ISteamUser/GetPlayerSummaries/v2/", {"steamids": sid})
        p = d.get("response", {}).get("players", [])
        if not p:
            raise SteamNotFound("Профиль не найден")
        disk_cache_set(ck, p[0])
        return p[0]

    def get_player_bans(self, sid):
        """Бросает исключение при ошибке (нужно для мониторинга VAC)."""
        d = self._get(f"{self.BASE}/ISteamUser/GetPlayerBans/v1/", {"steamids": sid})
        p = d.get("players", [])
        return p[0] if p else {"VACBanned": False, "NumberOfVACBans": 0, "NumberOfGameBans": 0}

    def get_player_bans_safe(self, sid):
        """Для отображения: при ошибке дефолт (но блокировку пробрасываем)."""
        try:
            return self.get_player_bans(sid)
        except SteamBlockedError:
            raise
        except Exception:
            return {"VACBanned": False, "NumberOfVACBans": 0, "NumberOfGameBans": 0}

    def get_owned_games(self, sid, include_unlimited=False, use_cache=True):
        ck = f"owned_{sid}"
        if use_cache:
            c = disk_cache_get(ck, 600)
            if c is not None:
                g, gc = c
                return (g if include_unlimited else _limit_games(g, sid)), gc
        d = self._get(f"{self.BASE}/IPlayerService/GetOwnedGames/v1/", {
            "steamid": sid, "include_appinfo": 1, "include_played_free_games": 1,
            "include_free_sub": 1, "skip_unvetted_apps": "false", "format": "json"})
        r = d.get("response") or {}
        if not r:
            # приватная библиотека Steam отдаёт 200 с пустым response
            raise PrivateProfileError("Библиотека скрыта или пуста")
        games = r.get("games", []) or []
        gc = r.get("game_count", len(games)) or 0
        if use_cache:
            disk_cache_set(ck, (games, gc))
        return (games if include_unlimited else _limit_games(games, sid)), gc

    def get_friend_list(self, sid):
        try:
            d = self._get(f"{self.BASE}/ISteamUser/GetFriendList/v1/",
                          {"steamid": sid, "relationship": "friend"})
            return d.get("friendslist", {}).get("friends", []), None
        except SteamBlockedError:
            raise
        except PrivateProfileError:
            return [], "Список друзей скрыт"
        except SteamHTTPError as e:
            if e.status == 401:
                return [], "Список друзей скрыт"
            return [], "Не удалось загрузить"
        except Exception:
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
                if r.status_code == 400:
                    return [], False          # у игры нет статистики — без пауз и ретраев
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
                "xp_needed_to_level_up": r.get("player_xp_needed_to_level_up", 0),   # сколько ОСТАЛОСЬ
                "xp_needed_current_level": r.get("player_xp_needed_current_level", 0),  # порог текущего уровня
                "badges": r.get("badges", []) or [],
            }
        except SteamBlockedError:
            raise
        except Exception:
            return None

    @staticmethod
    def xp_progress(b):
        """Корректный расчёт XP: needed_to_level_up — это остаток, а не порог."""
        xp = int(b.get("player_xp", 0) or 0)
        floor_xp = int(b.get("xp_needed_current_level", 0) or 0)
        left = max(0, int(b.get("xp_needed_to_level_up", 0) or 0))
        in_level = max(0, xp - floor_xp)
        span = max(1, in_level + left)
        return {"xp_in_level": in_level, "xp_left": left, "xp_span": span,
                "progress": round(in_level / span * 100, 1)}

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
            if r.status_code != 200:
                return icons
            content = r.content
            idx = content.find(b"<")
            if idx < 0 or b"<!ENTITY" in content:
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
        xpp = self.xp_progress(b)

        CDN = "https://cdn.cloudflare.steamstatic.com/steamcommunity/public/images/badges"

        def _fallback_icon_url(bid, lvl, appid):
            if bid == 1: return f"{CDN}/1/{lvl}.png"
            if bid == 2: return f"{CDN}/2/{lvl}.png"
            if bid in (3, 4, 5, 6, 7, 8): return f"{CDN}/{bid}/1.png"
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
            "xp_in_level": xpp["xp_in_level"], "xp_needed": xpp["xp_span"],
            "xp_left": xpp["xp_left"],
            "progress": xpp["progress"], "next_level": level + 1,
            "badges_count": len(badges_list),
            "total_xp": total_xp,
            "badges": badges_list[:60],
            "awards": awards[:20],
        }

    def _price_from(self, pi):
        if not pi:
            return None
        cur = pi.get("currency", "")
        val = (pi.get("initial", 0) or 0) / 100.0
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
            _spy_throttle()
            r = _session.get(f"https://steamspy.com/api.php?request=appdetails&appid={appid}",
                             timeout=20, headers=get_random_headers())
            if r.status_code != 200:
                return None
            d = r.json()
            if not isinstance(d, dict):
                return None
            raw = d.get("initialprice") or d.get("price") or 0
            try:
                pc = int(str(raw).strip() or 0)      # SteamSpy отдаёт цену строкой
            except ValueError:
                pc = 0
            if pc > 0:
                res = ((pc / 100.0) * _rates_cache["usd_to_rub"], False)
                disk_cache_set(ck, res)
                return res
            if d.get("name") and (d.get("owners") or d.get("developer")):
                res = (0.0, True)
                disk_cache_set(ck, res)
                return res
        except Exception:
            pass
        return None

    def store_app(self, appid, cc, timeout=10):
        """dict с data приложения (может быть пустым) или None при неудаче."""
        r = _session.get(f"{self.STORE}/appdetails",
                         params={"appids": appid, "cc": cc, "l": "russian"},
                         timeout=timeout, headers=get_random_headers())
        if r.status_code == 403 and _looks_like_waf_block(r):
            _mark_steam_blocked()
            raise SteamBlockedError("Store WAF")
        if r.status_code == 429:
            _store_breaker.record_429()
            return None
        if r.status_code != 200:
            return None
        body = r.json()
        d = body.get(str(appid)) if isinstance(body, dict) else None
        if not isinstance(d, dict) or not d.get("success"):
            return None
        _store_breaker.record_ok()
        data = d.get("data")
        return data if isinstance(data, dict) else {}

    def _fetch_prices_chunk(self, chunk, cc, retries=2):
        """Возвращает (цены {appid: (price, is_free)}, nosale {appid}).
        Несколько appid Store принимает только с filters=price_overview."""
        for attempt in range(retries):
            try:
                r = _session.get(f"{self.STORE}/appdetails",
                                 params={"appids": ",".join(map(str, chunk)), "cc": cc,
                                         "filters": "price_overview"},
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
                if not isinstance(data, dict):
                    return {}, set()
                out, nosale = {}, set()
                for appid in chunk:
                    item = data.get(str(appid))
                    if not isinstance(item, dict) or not item.get("success"):
                        continue           # нет в этом регионе — попробуем следующий
                    info = item.get("data")
                    pi = info.get("price_overview") if isinstance(info, dict) else None
                    pr = self._price_from(pi)
                    if pr and pr > 0:
                        out[appid] = (pr, False)
                    else:
                        nosale.add(appid)  # бесплатная или без цены — уточним через SteamSpy
                _store_breaker.record_ok()
                return out, nosale
            except SteamBlockedError:
                raise
            except Exception:
                time.sleep(2 + attempt)
        return {}, set()

    def get_game_prices_batch(self, appids):
        appids = list(dict.fromkeys(a for a in appids if a))
        if not appids:
            return {}
        out = {}
        now = time.time()
        missing = []
        for a in appids:
            c = _price_cache.get(a)
            if c and now - c[2] < _PRICE_TTL:
                out[a] = (c[0], c[1], "cache")
                continue
            dv = disk_cache_get(f"price_{a}", _PRICE_TTL)
            if dv is not None:
                out[a] = (dv[0], dv[1], "disk")
                _price_cache[a] = (dv[0], dv[1], now)
            else:
                missing.append(a)

        fresh = {}        # только УСПЕШНЫЕ результаты — только они кэшируются
        nosale = set()
        if missing and not _store_breaker.is_blocked() and not _steam_is_blocked():
            for cc in REGIONS_ORDER:
                if _store_breaker.is_blocked() or _steam_is_blocked():
                    break
                pending = [a for a in missing if a not in fresh and a not in nosale]
                if not pending:
                    break
                chunks = [pending[i:i + 100] for i in range(0, len(pending), 100)]
                stop = False
                for idx, chunk in enumerate(chunks):
                    if _store_breaker.is_blocked() or _steam_is_blocked():
                        break
                    try:
                        got, ns = self._fetch_prices_chunk(chunk, cc)
                    except SteamBlockedError:
                        stop = True
                        break
                    for appid, (price, is_free) in got.items():
                        fresh[appid] = (price, is_free, cc)
                    nosale |= ns
                    if idx < len(chunks) - 1 and not _store_breaker.is_blocked():
                        time.sleep(1.5)
                if stop:
                    break

        still = [a for a in missing if a not in fresh][:MAX_STEAMSPY_PER_BATCH]
        if still:
            def fetch_spy(appid):
                try:
                    spy = self._steamspy_price(appid)
                    if spy:
                        return appid, spy[0], spy[1]
                except Exception:
                    pass
                return None

            with ThreadPoolExecutor(max_workers=3) as ex:
                for res in ex.map(fetch_spy, still):
                    if res:
                        fresh[res[0]] = (res[1], res[2], "steamspy")

        ts = time.time()
        for appid, (price, is_free, src) in fresh.items():
            out[appid] = (price, is_free, src)
            _price_cache[appid] = (price, is_free, ts)
            disk_cache_set(f"price_{appid}", (price, is_free))
        for a in appids:
            out.setdefault(a, (0.0, False, None))      # неизвестные НЕ кэшируем
        _trim_dict(_price_cache, _MAX_PRICE_CACHE)
        return out

    def get_inventory(self, sid, appid=730, contextid=2, max_pages=4):
        ck = f"inv_{sid}_{appid}_{contextid}"
        cached = disk_cache_get(ck, 12 * 3600)
        if cached is not None:
            return cached
        agg = {}
        start = None
        for page in range(max_pages):
            params = {"l": "russian", "count": 500}
            if start:
                params["start_assetid"] = start
            data = None
            for attempt in range(3):
                try:
                    r = _session.get(f"{self.COMMUNITY}/inventory/{sid}/{appid}/{contextid}",
                                     params=params, timeout=20, headers=get_random_headers())
                    if r.status_code == 429:
                        time.sleep(2 + attempt * 2)
                        continue
                    if r.status_code != 200:
                        break
                    data = r.json()
                    break
                except Exception:
                    time.sleep(1 + attempt)
            if not isinstance(data, dict):
                if page == 0:
                    return []
                break
            assets = data.get("assets") or []
            descs = data.get("descriptions") or []
            if not assets or not descs:
                break
            dm = {}
            for d in descs:
                k = f"{d.get('classid')}_{d.get('instanceid')}"
                dm[k] = {"name": d.get("market_hash_name") or d.get("name", "Unknown"),
                         "icon": d.get("icon_url", "")}
            for a in assets:
                info = dm.get(f"{a.get('classid')}_{a.get('instanceid')}", {})
                name = info.get("name", "Unknown")
                try:
                    amt = int(a.get("amount", 1))
                except (TypeError, ValueError):
                    amt = 1
                e = agg.setdefault(name, {"name": name, "icon": info.get("icon", ""), "amount": 0})
                e["amount"] += amt
            if data.get("more_items") and data.get("last_assetid"):
                start = data["last_assetid"]
                time.sleep(1.0)
            else:
                break
        items = list(agg.values())
        disk_cache_set(ck, items)
        return items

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
            val = _parse_market_price(d.get("lowest_price") or d.get("median_price"))
            if val > 0:
                disk_cache_set(k, val)
            return val
        except Exception:
            return 0.0

    def get_genres(self, appids):
        genres = {}
        todo = []
        for appid in appids[:30]:
            cached = disk_cache_get(f"tags_{appid}", 14 * 24 * 3600)
            if cached is not None:
                genres[appid] = cached
            else:
                todo.append(appid)

        def fetch(appid):
            if _steam_is_blocked() or _store_breaker.is_blocked():
                return appid, None
            try:
                r = _session.get(f"{self.STORE}/appdetails",
                                 params={"appids": appid, "l": "russian"},
                                 timeout=10, headers=get_random_headers())
                if r.status_code == 403 and _looks_like_waf_block(r):
                    _mark_steam_blocked()
                    return appid, None
                if r.status_code == 429:
                    _store_breaker.record_429()
                    return appid, None
                if r.status_code != 200:
                    return appid, None
                body = r.json()
                d = body.get(str(appid)) if isinstance(body, dict) else None
                if not isinstance(d, dict):
                    return appid, None
                names = []
                if d.get("success"):
                    data = d.get("data")
                    cats = data.get("genres", []) if isinstance(data, dict) else []
                    names = [c.get("description", "") for c in cats if c.get("description")]
                disk_cache_set(f"tags_{appid}", names)
                return appid, names
            except Exception:
                return appid, None

        if todo:
            with ThreadPoolExecutor(max_workers=3) as ex:
                for appid, names in ex.map(fetch, todo):
                    if names is not None:
                        genres[appid] = names
        return genres


api = SteamAPI(STEAM_API_KEY)


def resolve_id(text: str) -> str:
    """Возвращает ВАЛИДНЫЙ SteamID64 или бросает InvalidSteamID/SteamNotFound/SteamBlockedError."""
    text = (text or "").strip().rstrip("/")
    if not text or len(text) > 200:
        raise InvalidSteamID("Неверный SteamID")
    if "steamcommunity.com" in text:
        if "/profiles/" in text:
            sid = text.split("/profiles/")[-1].strip("/").split("/")[0].split("?")[0]
            if is_valid_steam_id(sid):
                return sid
            raise InvalidSteamID("Неверный SteamID")
        if "/id/" in text:
            v = text.split("/id/")[-1].strip("/").split("/")[0].split("?")[0]
            return api.resolve_vanity(v)
        raise InvalidSteamID("Неверная ссылка на профиль")
    if text.isdigit() and len(text) == 17:
        if is_valid_steam_id(text):
            return text
        raise InvalidSteamID("Неверный SteamID")
    return api.resolve_vanity(text)


# ====== СКАН ДОСТИЖЕНИЙ ======
def get_scan(sid):
    """Скан из кэша или None. Неполные (прерванные) сканы живут всего 30 минут."""
    e = disk_cache_entry(f"scan_{sid}_full")
    if not e:
        return None
    ts, data = e
    if not isinstance(data, dict):
        return None
    age = time.time() - ts
    if age > _SCAN_TTL:
        return None
    if not data.get("complete", True) and age > _PARTIAL_SCAN_TTL:
        return None
    return data


def _do_full_scan(steam_id, games):
    games = _limit_games(games, steam_id)
    all_games = [g for g in games if g.get("appid")]
    played = sorted([g for g in all_games if g.get("playtime_forever", 0) > 0],
                    key=lambda g: g.get("playtime_forever", 0), reverse=True)
    unplayed = [g for g in all_games if g.get("playtime_forever", 0) == 0]
    to_scan = (played + unplayed) if SCAN_UNPLAYED else played
    to_scan = to_scan[:MAX_ACH_SCAN]
    total = len(to_scan)
    _set_progress(steam_id, 0, total, False)

    result = {"platinums": [], "rare": [], "total_achievements": 0,
              "per_game": {}, "scanned_games": 0, "status": "ok",
              "total_games": len(all_games), "complete": True, "stop_reason": None}
    lock = threading.Lock()
    st = {"streak": 0, "private": 0, "checked": 0, "done": 0, "stop": None}

    def process(g):
        _tl.bulk = True
        try:
            if st["stop"]:
                return None
            if steam_id in _scan_cancel:
                st["stop"] = "cancelled"
                return None
            if _steam_is_blocked():
                st["stop"] = st["stop"] or "blocked"
                return None
            appid = g["appid"]
            achs, is_private = api.get_player_achievements(steam_id, appid, retries=1)
            with lock:
                st["done"] += 1
                st["checked"] += 1
                if st["done"] % 20 == 0:
                    _set_progress(steam_id, st["done"], total, False)
                if is_private:
                    st["streak"] += 1
                    st["private"] += 1
                    if st["streak"] >= 100:
                        st["stop"] = st["stop"] or "private"
                    elif st["checked"] >= 100 and st["private"] > st["checked"] * 0.5:
                        st["stop"] = st["stop"] or "private"
                else:
                    st["streak"] = 0
            if is_private or not achs:
                return None
            al = [a for a in achs if a.get("achieved") in (1, True, "1")]
            achieved = len(al)
            n_total = len(achs)
            is_plat = n_total > 0 and achieved == n_total
            rare_local = []
            if achieved > 0 and not _steam_is_blocked():     # редкие считаем и в 100%-играх
                try:
                    pl = api.get_global_ach_pct(appid)
                    pm = {p.get("name", ""): p.get("percent", 100.0) for p in pl}
                    for a in al:
                        api_n = a.get("apiname", "")
                        try:
                            p = float(pm.get(api_n, 100.0))
                        except (TypeError, ValueError):
                            continue
                        if p < 5.0:
                            rare_local.append({"game": g.get("name", "—"), "appid": appid,
                                               "name": a.get("name") or api_n, "percent": p})
                except SteamBlockedError:
                    st["stop"] = st["stop"] or "blocked"
                except Exception:
                    pass
            return {"appid": appid, "name": g.get("name", "—"),
                    "hours": round(g.get("playtime_forever", 0) / 60, 1),
                    "achieved": achieved, "total": n_total, "is_platinum": is_plat,
                    "rare": rare_local,
                    "percent": round(achieved / n_total * 100, 1) if n_total else 0.0}
        except SteamBlockedError:
            st["stop"] = st["stop"] or "blocked"
            return None
        except Exception:
            return None
        finally:
            _tl.bulk = False

    with ThreadPoolExecutor(max_workers=16) as ex:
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
    result["stop_reason"] = st["stop"]
    # "private" — это нормальный итог (статистика скрыта), "blocked"/"cancelled" — неполный
    result["complete"] = st["stop"] in (None, "private")
    _set_progress(steam_id, st["done"], total, True)
    return result


async def _scan_achievements_background(steam_id: str, games: list):
    key = f"scan_{steam_id}_full"
    try:
        result = await asyncio.to_thread(_do_full_scan, steam_id, games)
        if result.get("stop_reason") != "cancelled":
            disk_cache_set(key, result)
        log.info(f"✅ Скан {steam_id}: {result['scanned_games']} игр, "
                 f"{result['total_achievements']} ачивок, {len(result['platinums'])} платин"
                 f"{'' if result['complete'] else ' (неполный: ' + str(result['stop_reason']) + ')'}")
    except Exception as e:
        log.warning(f"⚠️ Скан {steam_id} упал: {type(e).__name__}")
        _set_progress(steam_id, 0, 0, True)
    finally:
        _ach_scan_running.discard(steam_id)
        _scan_cancel.discard(steam_id)


def maybe_start_scan(sid, games):
    """Запускает фоновый скан, если нет кэша, нет такого же скана и не превышен лимит."""
    if not games or sid in _ach_scan_running or _steam_is_blocked():
        return False
    if len(_ach_scan_running) >= MAX_CONCURRENT_SCANS:
        return False
    _ach_scan_running.add(sid)
    spawn(_scan_achievements_background(sid, games))
    return True


# ====== ЦЕНЫ ======
def _summarize_prices(appids, prices):
    total = 0.0
    pr = fr = un = 0
    for appid in appids:
        p, f, _ = prices.get(appid, (0.0, False, None))
        if f:
            fr += 1
        elif p > 0:
            total += p
            pr += 1
        else:
            un += 1
    return total, pr, fr, un


def _price_text(res):
    total_str = f"{int(res.get('total_rub', 0)):,}".replace(",", " ")
    return (f"💰 Итого: <b>{total_str} ₽</b>\n\n✅ {res.get('priced', 0)} платных\n"
            f"🆓 {res.get('free', 0)} бесплатных\n❓ {res.get('unavailable', 0)} неизвестно")


async def _load_prices_background(sid: str, appids: list, notify_chat=None):
    try:
        log.info(f"💰 Загрузка цен для {sid}: {len(appids)} игр")
        priority_appids = appids[:300]
        rest_appids = appids[300:]

        prices_priority = await asyncio.to_thread(api.get_game_prices_batch, priority_appids)
        total, pr, fr, un = _summarize_prices(priority_appids, prices_priority)

        partial = {"total_rub": round(total, 2), "priced": pr, "free": fr,
                   "unavailable": un, "checked": len(priority_appids),
                   "status": "loading", "hint": f"⏳ Ещё {len(rest_appids)} игр..."}
        disk_cache_set(f"prices_partial_{sid}", partial)

        if rest_appids and not _steam_is_blocked():
            prices_rest = await asyncio.to_thread(api.get_game_prices_batch, rest_appids)
            t2, p2, f2, u2 = _summarize_prices(rest_appids, prices_rest)
            total += t2; pr += p2; fr += f2; un += u2

        hint = None
        if _store_breaker.is_blocked() and pr > 0:
            hint = "Store API недоступен — SteamSpy"
        if _steam_is_blocked() and pr == 0:
            hint = "🚫 Steam WAF"

        result = {"total_rub": round(total, 2), "priced": pr, "free": fr,
                  "unavailable": un, "checked": len(appids), "status": "ok", "hint": hint}
        disk_cache_set(f"prices_full_{sid}", result)
        log.info(f"✅ Цены для {sid}: {round(total, 2)}₽ ({pr} платных)")
        if notify_chat:
            await safe_send(notify_chat, _price_text(result), reply_markup=kb_webapp())
    except Exception as e:
        log.warning(f"⚠️ Цены {sid}: {type(e).__name__}")
        if notify_chat:
            await safe_send(notify_chat, "❌ Не удалось посчитать стоимость, попробуйте позже")
    finally:
        _prices_loading.discard(sid)


def start_price_load(sid, appids, notify_chat=None):
    if sid in _prices_loading:
        return False
    _prices_loading.add(sid)
    spawn(_load_prices_background(sid, appids, notify_chat))
    return True


# ============ BOT ============
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode="HTML"))
dp = Dispatcher()


def kb_webapp():
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🚀 Открыть", web_app=WebAppInfo(url=WEBAPP_URL))]])


async def _cleanup_chat(chat_id):
    for t in ("subscriptions", "friend_watch", "friend_state", "wishlist_discounts", "user_settings"):
        try:
            await adb(f"DELETE FROM {t} WHERE chat_id=?", (chat_id,))
        except Exception:
            pass


async def safe_send(chat_id, text, **kw):
    """Отправка, которая никогда не бросает исключений. Возвращает True/False."""
    for attempt in range(2):
        try:
            await bot.send_message(chat_id, text, **kw)
            return True
        except TelegramForbiddenError:
            log.info(f"chat {chat_id} заблокировал бота — удаляю его подписки")
            await _cleanup_chat(chat_id)
            return False
        except TelegramRetryAfter as e:
            if attempt == 0:
                await asyncio.sleep(min(int(e.retry_after) + 1, 60))
                continue
            return False
        except Exception as e:
            log.warning(f"send {chat_id}: {type(e).__name__}")
            return False
    return False


def _arg(message: Message):
    parts = (message.text or "").split(maxsplit=1)
    return parts[1].strip() if len(parts) > 1 else ""


@dp.message(CommandStart())
async def cmd_start(message: Message):
    await message.answer(
        "👋 <b>Steam Stats</b>\n\nСтатистика любого профиля Steam.\n\n"
        "📋 Команды:\n/help\n/my_watch\n/stats\n/top_games [id]\n/price [id]\n/find [ник]\n/settings",
        reply_markup=kb_webapp())


@dp.message(Command("help"))
async def cmd_help(message: Message):
    await message.answer("/my_watch\n/stats\n/top_games [id]\n/price [id]\n/find [ник]\n/digest_on / /digest_off\n/stop",
                         reply_markup=kb_webapp())


@dp.message(Command("stats"))
async def cmd_stats(message: Message):
    subs = await adb("SELECT COUNT(*) as c FROM subscriptions WHERE chat_id=?", (message.chat.id,), True)
    fw = await adb("SELECT COUNT(*) as c FROM friend_watch WHERE chat_id=?", (message.chat.id,), True)
    digs = await adb("SELECT digest FROM user_settings WHERE chat_id=?", (message.chat.id,), True)
    d = "вкл ✅" if (digs and digs[0]["digest"]) else "выкл ❌"
    b = "🚫 ДА" if _steam_is_blocked() else "✅ Нет"
    await message.answer(
        f"📊 Профилей: <b>{subs[0]['c'] if subs else 0}</b>\n👥 Слежу: <b>{fw[0]['c'] if fw else 0}</b>\n"
        f"📬 Дайджест: <b>{d}</b>\n🚫 WAF: <b>{b}</b>", reply_markup=kb_webapp())


@dp.message(Command("my_watch"))
async def cmd_my_watch(message: Message):
    subs = await adb("SELECT * FROM subscriptions WHERE chat_id=?", (message.chat.id,), True)
    fw = await adb("SELECT * FROM friend_watch WHERE chat_id=?", (message.chat.id,), True)
    if not subs and not fw:
        await message.answer("📭 Пусто.", reply_markup=kb_webapp())
        return
    text = ""
    if subs:
        text += "🔔 <b>Профили:</b>\n\n"
        for s in subs:
            marks = []
            if s["watch_vac"]: marks.append("🛡")
            if s["watch_ach"]: marks.append("🏆")
            text += f"• <b>{esc(s['nickname'] or '—')}</b> — {' '.join(marks) or '—'}\n"
    if fw:
        text += "\n👥 <b>Слежу за:</b>\n\n"
        for f in fw:
            marks = []
            if f["watch_online"]: marks.append("🟢")
            if f["watch_games"]: marks.append("🎮")
            if f["watch_ach"]: marks.append("🏆")
            text += f"• <b>{esc(f['nickname'] or '—')}</b> — {' '.join(marks) or '—'}\n"
    await message.answer(text, reply_markup=kb_webapp())


@dp.message(Command("top_games"))
async def cmd_top_games(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен.")
        return
    arg = _arg(message)
    if not arg:
        await message.answer("Использование: <code>/top_games 7656119...</code>", reply_markup=kb_webapp())
        return
    await message.answer("⏳ Загружаю...")
    try:
        sid = await asyncio.to_thread(resolve_id, arg)
        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        if not games:
            await message.answer("Пусто или скрыто")
            return
        top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:10]
        th = sum(g.get("playtime_forever", 0) for g in games) / 60
        text = f"🎮 <b>Топ-10</b>\n\nВсего: {gc} игр • {int(th)} ч\n\n"
        for i, g in enumerate(top, 1):
            h = g.get("playtime_forever", 0) / 60
            text += f"{i}. {esc(g.get('name', '—'))} — <b>{h:.1f} ч</b>\n"
        await message.answer(text, reply_markup=kb_webapp())
    except Exception as e:
        if not isinstance(e, (SteamError, SteamBlockedError)):
            log.exception("top_games")
        await message.answer(f"❌ {esc(_user_msg(e))}")


@dp.message(Command("price"))
async def cmd_price(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен.")
        return
    arg = _arg(message)
    if not arg:
        await message.answer("Использование: <code>/price 7656119...</code>", reply_markup=kb_webapp())
        return
    try:
        sid = await asyncio.to_thread(resolve_id, arg)
        cached = disk_cache_get(f"prices_full_{sid}", _PRICE_TTL)
        if cached:
            await message.answer(_price_text(cached), reply_markup=kb_webapp())
            return
        games, _ = await asyncio.to_thread(api.get_owned_games, sid)
        appids = [g["appid"] for g in games if g.get("appid")]
        if not appids:
            await message.answer("Пусто или скрыто")
            return
        if sid in _prices_loading:
            await message.answer("⏳ Уже считаю, результат придёт отдельным сообщением")
            return
        start_price_load(sid, appids, notify_chat=message.chat.id)
        await message.answer("⏳ Считаю в фоне — пришлю результат, когда будет готово")
    except Exception as e:
        if not isinstance(e, (SteamError, SteamBlockedError)):
            log.exception("price")
        await message.answer(f"❌ {esc(_user_msg(e))}")


@dp.message(Command("find"))
async def cmd_find(message: Message):
    if _steam_is_blocked():
        await message.answer("⚠️ Steam временно недоступен.")
        return
    arg = _arg(message)
    if not arg:
        await message.answer("Использование: <code>/find username</code>", reply_markup=kb_webapp())
        return
    try:
        sid = await asyncio.to_thread(resolve_id, arg)
        p = await asyncio.to_thread(api.get_player_summary, sid)
        await message.answer(
            f"✅ <b>{esc(p.get('personaname', '—'))}</b>\n🆔 <code>{sid}</code>\n🌍 {esc(p.get('loccountrycode', '—'))}",
            reply_markup=kb_webapp())
    except Exception:
        await message.answer("❌ Не найден")


@dp.message(Command("settings"))
async def cmd_settings(message: Message):
    row = await adb("SELECT digest FROM user_settings WHERE chat_id=?", (message.chat.id,), True)
    d = "вкл ✅" if (row and row[0]["digest"]) else "выкл ❌"
    await message.answer(f"⚙️ Дайджест: <b>{d}</b>\n\n/digest_on / /digest_off", reply_markup=kb_webapp())


@dp.message(Command("digest_on"))
async def cmd_digest_on(message: Message):
    await adb("""INSERT INTO user_settings (chat_id, digest, created_at) VALUES (?, 1, ?)
                 ON CONFLICT(chat_id) DO UPDATE SET digest=1""", (message.chat.id, int(time.time())))
    await message.answer("✅ Дайджест вкл")


@dp.message(Command("digest_off"))
async def cmd_digest_off(message: Message):
    await adb("""INSERT INTO user_settings (chat_id, digest, created_at) VALUES (?, 0, ?)
                 ON CONFLICT(chat_id) DO UPDATE SET digest=0""", (message.chat.id, int(time.time())))
    await message.answer("❌ Дайджест выкл")


@dp.message(Command("stop"))
async def cmd_stop(message: Message):
    for t in ("subscriptions", "friend_watch", "friend_state", "wishlist_discounts"):
        await adb(f"DELETE FROM {t} WHERE chat_id=?", (message.chat.id,))
    await message.answer("🗑 Удалено", reply_markup=kb_webapp())


async def start_bot():
    try:
        await bot.delete_webhook(drop_pending_updates=True)
    except Exception as e:
        log.warning(f"delete_webhook: {type(e).__name__}")
    try:
        await bot.set_chat_menu_button(menu_button=MenuButtonWebApp(
            text="🎮 Steam Stats", web_app=WebAppInfo(url=WEBAPP_URL)))
        log.info("✅ Menu button установлена")
    except Exception as e:
        log.warning(f"⚠️ Menu button: {type(e).__name__}")
    log.info("Бот запущен")
    await dp.start_polling(bot, allowed_updates=["message", "callback_query"])


# ============ ФОНОВЫЕ ============
async def _check_subscription(steam_id, us):
    # при ошибке исключение уходит наверх — НЕ подменяем статус дефолтом
    bans = await asyncio.to_thread(api.get_player_bans, steam_id)
    vac_now = 1 if bans.get("VACBanned") else 0
    games, gc = [], None
    try:
        games, gc = await asyncio.to_thread(api.get_owned_games, steam_id)
    except SteamBlockedError:
        raise
    except Exception as e:
        if not _is_private_error(e):
            raise
        # библиотека скрыта: VAC проверяем, количество игр не трогаем
    ac = None
    if any(u["watch_ach"] for u in us):
        scan = get_scan(steam_id)
        if scan and scan.get("complete", True):
            ac = scan.get("total_achievements")
        elif games:
            maybe_start_scan(steam_id, games)

    for s in us:
        nick = esc(s["nickname"] or "—")
        if s["watch_vac"]:
            if vac_now == 1 and not s["last_vac_status"]:
                await safe_send(s["chat_id"], f"🚨 <b>VAC-БАН!</b>\n\n👤 {nick}\n🆔 <code>{steam_id}</code>")
            elif vac_now == 0 and s["last_vac_status"]:
                await safe_send(s["chat_id"], f"✅ <b>VAC снят</b>\n\n👤 {nick}")
        if s["watch_ach"] and ac is not None and s["last_achievements"] and ac > s["last_achievements"]:
            await safe_send(s["chat_id"],
                            f"🏆 <b>+{ac - s['last_achievements']} достижений!</b>\n\n👤 {nick}\nВсего: {ac}")
        new_gc = s["last_games_count"]
        if gc:    # gc==0/None — данные ненадёжны, не затираем и не шлём «+N игр»
            if s["last_games_count"] and gc > s["last_games_count"]:
                await safe_send(s["chat_id"], f"🎮 <b>+{gc - s['last_games_count']} игр(ы)</b>\n\n👤 {nick}")
            new_gc = gc
        await adb("""UPDATE subscriptions SET last_vac_status=?, last_achievements=?,
                     last_games_count=?, last_check=? WHERE id=?""",
                  (vac_now, ac if ac is not None else s["last_achievements"],
                   new_gc, int(time.time()), s["id"]))


async def monitor_subscriptions():
    log.info(f"Мониторинг: {MONITOR_INTERVAL}с")
    while True:
        try:
            await asyncio.sleep(MONITOR_INTERVAL)
            await _wait_unblocked()
            subs = await adb("SELECT * FROM subscriptions", fetch=True)
            by_steam = {}
            for s in subs:
                by_steam.setdefault(s["steam_id"], []).append(s)
            for steam_id, us in by_steam.items():
                if _steam_is_blocked():
                    break
                try:
                    await _check_subscription(steam_id, us)
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"Monitor {steam_id}: {type(e).__name__}: {_user_msg(e)}")
        except Exception as e:
            log.error(f"Monitor: {type(e).__name__}")
            await asyncio.sleep(60)


async def friend_watch_loop():
    log.info(f"Friend-watch: {FAST_INTERVAL}с")
    await asyncio.sleep(30)
    while True:
        try:
            await _wait_unblocked()
            fw = await adb("SELECT * FROM friend_watch", fetch=True)
            if not fw:
                await asyncio.sleep(FAST_INTERVAL)
                continue
            by_steam = {}
            for f in fw:
                by_steam.setdefault(f["steam_id"], []).append(f)
            try:
                # один батч-запрос на 100 профилей
                profiles = await asyncio.to_thread(api.get_friend_summaries, list(by_steam.keys()))
            except SteamBlockedError:
                continue
            pmap = {p.get("steamid"): p for p in profiles}
            for sid, watchers in by_steam.items():
                p = pmap.get(sid)
                if not p:
                    continue
                try:
                    new_state = p.get("personastate", 0) or 0
                    new_game = p.get("gameextrainfo", "") or ""
                    pname = esc(p.get("personaname", "—"))
                    for w in watchers:
                        cid = w["chat_id"]
                        prev = await adb(
                            "SELECT * FROM friend_state WHERE chat_id=? AND steam_id=? AND friend_id=?",
                            (cid, sid, sid), True)
                        ps = prev[0] if prev else None
                        if w["watch_online"] and ps is not None:
                            old_state = ps["personastate"] or 0
                            old_game = ps["game"] or ""
                            if old_state == 0 and new_state > 0 and not new_game:
                                await safe_send(cid, f"🟢 <b>{pname}</b> зашёл в Steam")
                            if new_game and new_game != old_game:
                                await safe_send(cid, f"🎮 <b>{pname}</b> играет в <i>{esc(new_game)}</i>")
                            if old_game and not new_game:
                                await safe_send(cid, f"⏹ <b>{pname}</b> вышел из <i>{esc(old_game)}</i>")
                        await adb("""
                            INSERT INTO friend_state (chat_id, steam_id, friend_id, personastate, game, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(chat_id, steam_id, friend_id) DO UPDATE SET
                                personastate=excluded.personastate, game=excluded.game,
                                updated_at=excluded.updated_at
                        """, (cid, sid, sid, new_state, new_game, int(time.time())))
                except Exception as e:
                    log.warning(f"FW {sid}: {type(e).__name__}")
        except Exception as e:
            log.error(f"FW: {type(e).__name__}")
        await asyncio.sleep(FAST_INTERVAL)


async def friend_library_loop():
    log.info(f"Friend-lib: {SLOW_INTERVAL}с")
    await asyncio.sleep(60)
    while True:
        try:
            await _wait_unblocked()
            fw = await adb("SELECT * FROM friend_watch WHERE watch_games=1 OR watch_ach=1", fetch=True)
            if not fw:
                await asyncio.sleep(SLOW_INTERVAL)
                continue
            by_steam = {}
            for f in fw:
                by_steam.setdefault(f["steam_id"], []).append(f)
            for sid, watchers in by_steam.items():
                if _steam_is_blocked():
                    break
                try:
                    try:
                        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
                    except SteamBlockedError:
                        break
                    except Exception:
                        continue
                    gc = gc or 0
                    ac = None
                    if any(w["watch_ach"] for w in watchers):
                        scan = get_scan(sid)
                        if scan and scan.get("complete", True):
                            ac = scan.get("total_achievements")
                        elif games:
                            maybe_start_scan(sid, games)
                    for w in watchers:
                        cid = w["chat_id"]
                        pname = esc(w["nickname"] or "—")
                        prev = await adb(
                            "SELECT * FROM friend_state WHERE chat_id=? AND steam_id=? AND friend_id=?",
                            (cid, sid, sid), True)
                        ps = prev[0] if prev else None
                        if ps and w["watch_games"] and (ps["games_count"] or 0) and gc > ps["games_count"]:
                            await safe_send(cid, f"🎮 <b>{pname}</b> купил(а) <b>{gc - ps['games_count']}</b> игр(ы)\nВсего: {gc}")
                        if (ps and w["watch_ach"] and ac is not None and (ps["ach_count"] or 0)
                                and ac > ps["ach_count"]):
                            await safe_send(cid, f"🏆 <b>{pname}</b> +{ac - ps['ach_count']} достижений\nВсего: {ac}")
                        if gc <= 0:
                            continue
                        if ac is not None:
                            await adb("""
                                INSERT INTO friend_state (chat_id, steam_id, friend_id, games_count, ach_count, updated_at)
                                VALUES (?, ?, ?, ?, ?, ?)
                                ON CONFLICT(chat_id, steam_id, friend_id) DO UPDATE SET
                                    games_count=excluded.games_count, ach_count=excluded.ach_count,
                                    updated_at=excluded.updated_at
                            """, (cid, sid, sid, gc, ac, int(time.time())))
                        else:   # ачивки неизвестны — не затираем прежнее значение нулём
                            await adb("""
                                INSERT INTO friend_state (chat_id, steam_id, friend_id, games_count, updated_at)
                                VALUES (?, ?, ?, ?, ?)
                                ON CONFLICT(chat_id, steam_id, friend_id) DO UPDATE SET
                                    games_count=excluded.games_count, updated_at=excluded.updated_at
                            """, (cid, sid, sid, gc, int(time.time())))
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"FL {sid}: {type(e).__name__}")
        except Exception as e:
            log.error(f"FL: {type(e).__name__}")
        await asyncio.sleep(SLOW_INTERVAL)


async def _sleep_until_local(hour):
    now = _now_local()
    target = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    await asyncio.sleep((target - now).total_seconds())


async def daily_snapshot_loop():
    log.info("Snapshot loop")
    while True:
        try:
            await _sleep_until_local(4)
            await _wait_unblocked(max_wait=3600)
            subs = await adb("SELECT DISTINCT steam_id FROM subscriptions", fetch=True)
            for s in subs:
                if _steam_is_blocked():
                    break
                sid = s["steam_id"]
                try:
                    last = await adb("SELECT MAX(ts) AS t FROM snapshots WHERE steam_id=?", (sid,), True)
                    if last and last[0]["t"] and time.time() - last[0]["t"] < 20 * 3600:
                        continue
                    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
                    if not games:
                        continue
                    th = sum(g.get("playtime_forever", 0) for g in games) / 60
                    scan = get_scan(sid)
                    if not scan or not scan.get("complete", True):
                        maybe_start_scan(sid, games)     # снимок будет при следующем запуске
                        continue
                    await adb(
                        "INSERT INTO snapshots (steam_id, ts, games_count, hours, ach, plats, payload) VALUES (?,?,?,?,?,?,?)",
                        (sid, int(time.time()), gc, th, scan["total_achievements"],
                         len(scan["platinums"]), "{}"))
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"Snap {sid}: {type(e).__name__}")
            await adb("DELETE FROM snapshots WHERE ts < ?", (int(time.time()) - 400 * 86400,))
            await asyncio.sleep(61)      # гарантированно уходим за точку запуска
        except Exception as e:
            log.error(f"Snap: {type(e).__name__}")
            await asyncio.sleep(3600)


async def daily_digest_loop():
    log.info("Digest loop")
    while True:
        try:
            await _sleep_until_local(DIGEST_HOUR)
            await _wait_unblocked(max_wait=3600)
            users = await adb("SELECT chat_id FROM user_settings WHERE digest=1", fetch=True)
            for u in users:
                if _steam_is_blocked():
                    break
                cid = u["chat_id"]
                try:
                    subs = await adb("SELECT steam_id, nickname FROM subscriptions WHERE chat_id=?", (cid,), True)
                    if not subs:
                        continue
                    text = "☀️ <b>Доброе утро!</b>\n\n📊 Дайджест:\n\n"
                    for s in subs[:3]:
                        if _steam_is_blocked():
                            break
                        try:
                            games, gc = await asyncio.to_thread(api.get_owned_games, s["steam_id"])
                            if not games:
                                continue
                            th = sum(g.get("playtime_forever", 0) for g in games) / 60
                            h2 = sum(g.get("playtime_2weeks", 0) for g in games) / 60
                            text += f"👤 <b>{esc(s['nickname'] or '—')}</b>\n🎮 {gc} игр • ⏱️ {int(th)} ч\n"
                            if h2 > 0:
                                text += f"🔥 За 2 нед: {h2:.1f} ч\n"
                            text += "\n"
                        except SteamBlockedError:
                            break
                        except Exception:
                            continue
                    await safe_send(cid, text, reply_markup=kb_webapp())
                except Exception as e:
                    log.warning(f"Digest {cid}: {type(e).__name__}")
            await asyncio.sleep(61)
        except Exception as e:
            log.error(f"Digest: {type(e).__name__}")
            await asyncio.sleep(3600)


async def discount_watch_loop():
    log.info(f"Discount: {DISCOUNT_INTERVAL}с")
    await asyncio.sleep(120)
    while True:
        try:
            await _wait_unblocked()
            subs = await adb("SELECT chat_id, steam_id FROM subscriptions", fetch=True)
            by_sid = {}
            for s in subs:
                by_sid.setdefault(s["steam_id"], []).append(s["chat_id"])
            for sid, chats in by_sid.items():
                if _steam_is_blocked():
                    break
                try:
                    r = await asyncio.to_thread(api._req, f"{api.BASE}/IWishlistService/GetWishlist/v1/",
                                                {"steamid": sid})
                    if r.status_code != 200:
                        continue
                    jd = r.json()
                    resp = jd.get("response") if isinstance(jd, dict) else None
                    items = resp.get("items") if isinstance(resp, dict) else None
                    if not isinstance(items, list):
                        continue
                    for item in items[:20]:
                        if _steam_is_blocked():
                            break
                        appid = item.get("appid") if isinstance(item, dict) else None
                        if not appid:
                            continue
                        try:
                            data = await asyncio.to_thread(api.store_app, appid, "ru")
                        except SteamBlockedError:
                            raise
                        except Exception:
                            continue
                        if data is None:
                            continue
                        name = data.get("name") or f"App {appid}"
                        pi = data.get("price_overview")
                        disc = int(pi.get("discount_percent", 0) or 0) if isinstance(pi, dict) else 0
                        final = ((pi.get("final", 0) or 0) / 100.0) if isinstance(pi, dict) else 0.0
                        for cid in chats:
                            prev = await adb(
                                "SELECT last_discount FROM wishlist_discounts WHERE chat_id=? AND steam_id=? AND appid=?",
                                (cid, sid, appid), True)
                            old_disc = prev[0]["last_discount"] if prev else 0
                            if disc > 0 and disc > (old_disc or 0):
                                await safe_send(cid,
                                    f"💰 <b>Скидка!</b>\n\n🎮 {esc(name)}\n🔥 -{disc}%\n💵 {int(final)} ₽",
                                    reply_markup=kb_webapp())
                            # пишем и 0 — иначе следующая распродажа не даст уведомления
                            await adb("""
                                INSERT INTO wishlist_discounts (chat_id, steam_id, appid, name, last_discount, last_price, updated_at)
                                VALUES (?,?,?,?,?,?,?)
                                ON CONFLICT(chat_id, steam_id, appid) DO UPDATE SET
                                    name=excluded.name, last_discount=excluded.last_discount,
                                    last_price=excluded.last_price, updated_at=excluded.updated_at
                            """, (cid, sid, appid, name, disc, final, int(time.time())))
                        await asyncio.sleep(0.5)
                except SteamBlockedError:
                    break
                except Exception as e:
                    log.warning(f"Discount {sid}: {type(e).__name__}")
        except Exception as e:
            log.error(f"Discount: {type(e).__name__}")
        await asyncio.sleep(DISCOUNT_INTERVAL)


# ============ API ============
app = FastAPI(title="Steam Mini App")
app.add_middleware(CORSMiddleware, allow_origins=[WEBAPP_ORIGIN],
                   allow_methods=["GET", "POST"], allow_headers=["*"])


def endpoint(name):
    """Единая обработка ошибок: наружу уходят только безопасные тексты, детали — в лог."""
    def deco(fn):
        @functools.wraps(fn)
        async def wrapper(request: Request):
            try:
                return await fn(request)
            except HTTPException:
                raise
            except SteamBlockedError:
                return blocked_response()
            except RateLimited:
                return JSONResponse({"error": "Слишком много запросов, подождите минуту",
                                     "rate_limited": True}, status_code=429)
            except PrivateProfileError as e:
                return private_response(str(e) or "Профиль скрыт настройками приватности Steam")
            except InvalidSteamID as e:
                return JSONResponse({"error": str(e)}, status_code=400)
            except SteamNotFound:
                return JSONResponse({"error": "Профиль не найден"}, status_code=404)
            except SteamError as e:
                log.warning(f"{name}: {type(e).__name__}: {e}")
                return JSONResponse({"error": str(e)}, status_code=502)
            except Exception:
                log.exception(name)
                return JSONResponse({"error": "Внутренняя ошибка сервера"}, status_code=500)
        return wrapper
    return deco


def _client_ip(request):
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip()[:64]
    return request.client.host if request.client else "?"


async def _prep(request, heavy=False, needs_steam=True):
    """Разбор JSON, определение пользователя, rate-limit. Возвращает (data, cid, key)."""
    if needs_steam and _steam_is_blocked():
        raise SteamBlockedError("blocked")
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(400, "Некорректный JSON")
    if not isinstance(data, dict):
        raise HTTPException(400, "Некорректный JSON")
    cid = get_chat_id(data.get("initData", ""))
    key = f"u{cid}" if cid else f"ip{_client_ip(request)}"
    if not _api_limiter.allow(key) or (heavy and not _heavy_limiter.allow(key)):
        raise RateLimited()
    return data, cid, key


async def _sid(data, field="steam_id"):
    raw = str(data.get(field) or "").strip()
    if not raw:
        raise HTTPException(400, "steam_id обязателен")
    return await asyncio.to_thread(resolve_id, raw)


def _csv_safe(v):
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + v
    return v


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
        "steam_unblock_in": _steam_blocked_remaining(),
    }


@app.post("/api/refresh_cache")
@endpoint("refresh_cache")
async def api_refresh_cache(request: Request):
    data, cid, key = await _prep(request, needs_steam=False)
    if not str(data.get("steam_id") or "").strip():
        return JSONResponse({"status": "ok"})
    sid = await _sid(data)
    now = time.time()
    if now - _refresh_cooldown.get(sid, 0) < 30:
        return JSONResponse({"status": "ok", "cleared": 0, "throttled": True})
    _refresh_cooldown[sid] = now
    _trim_dict(_refresh_cooldown, 2000)
    cleared = disk_cache_delete_prefixes((
        f"prices_full_{sid}", f"prices_partial_{sid}", f"scan_{sid}_full",
        f"owned_{sid}", f"ps_{sid}", f"inv_{sid}_", f"friends_top_{sid}"))
    if sid in _ach_scan_running:
        _scan_cancel.add(sid)       # поток скана увидит флаг и остановится
    _scan_progress.pop(sid, None)
    return JSONResponse({"status": "ok", "cleared": cleared})


@app.post("/api/scan_progress")
@endpoint("scan_progress")
async def api_scan_progress(request: Request):
    data, cid, key = await _prep(request, needs_steam=False)
    sid = await _sid(data)
    return JSONResponse(_scan_progress.get(sid, {"done": 0, "total": 0, "finished": False}))


@app.post("/api/subscribe")
@endpoint("subscribe")
async def api_subscribe(request: Request):
    data, cid, key = await _prep(request)
    if not cid:
        raise HTTPException(400, "Нет Telegram user")
    wv = bool(data.get("watch_vac", False))
    wa = bool(data.get("watch_ach", False))
    sid = await _sid(data)
    profile = await asyncio.to_thread(api.get_player_summary, sid)
    nick = profile.get("personaname", "—")
    bans = await asyncio.to_thread(api.get_player_bans, sid)     # ошибка → не ставим ложную базу
    vn = 1 if bans.get("VACBanned") else 0
    games, gc = [], 0
    try:
        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
    except SteamBlockedError:
        raise
    except Exception:
        pass
    gc = gc or 0
    ac = 0
    scan = get_scan(sid)
    if scan and scan.get("complete", True):
        ac = scan.get("total_achievements", 0)
    elif wa and games:
        maybe_start_scan(sid, games)

    existing = await adb("SELECT id FROM subscriptions WHERE chat_id=? AND steam_id=?", (cid, sid), True)
    if not existing:
        cnt = (await adb("SELECT COUNT(*) AS c FROM subscriptions WHERE chat_id=?", (cid,), True))[0]["c"]
        if cnt >= MAX_SUBS_PER_USER:
            return JSONResponse({"error": f"Максимум {MAX_SUBS_PER_USER} профилей на пользователя"}, status_code=400)
    ts = int(time.time())
    await adb("""
        INSERT INTO subscriptions (chat_id, steam_id, nickname, watch_vac, watch_ach,
                                   last_vac_status, last_achievements, last_games_count, last_check, created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(chat_id, steam_id) DO UPDATE SET
            nickname=excluded.nickname, watch_vac=excluded.watch_vac, watch_ach=excluded.watch_ach,
            last_vac_status=excluded.last_vac_status, last_achievements=excluded.last_achievements,
            last_games_count=excluded.last_games_count, last_check=excluded.last_check
    """, (cid, sid, nick, int(wv), int(wa), vn, ac, gc, ts, ts))
    return JSONResponse({"status": "ok", "nickname": nick})


@app.post("/api/friend_watch")
@endpoint("friend_watch")
async def api_friend_watch(request: Request):
    data, cid, key = await _prep(request)
    if not cid:
        raise HTTPException(400, "Нет Telegram user")
    wo = bool(data.get("watch_online", True))
    wg = bool(data.get("watch_games", True))
    wa = bool(data.get("watch_ach", True))
    sid = await _sid(data)
    profile = await asyncio.to_thread(api.get_player_summary, sid)
    nick = profile.get("personaname", "—")
    existing = await adb("SELECT id FROM friend_watch WHERE chat_id=? AND steam_id=?", (cid, sid), True)
    if not existing:
        cnt = (await adb("SELECT COUNT(*) AS c FROM friend_watch WHERE chat_id=?", (cid,), True))[0]["c"]
        if cnt >= MAX_FRIEND_WATCH_PER_USER:
            return JSONResponse({"error": f"Максимум {MAX_FRIEND_WATCH_PER_USER} профилей для слежки"}, status_code=400)
    await adb("""
        INSERT INTO friend_watch (chat_id, steam_id, nickname, watch_online, watch_games, watch_ach, created_at)
        VALUES (?,?,?,?,?,?,?)
        ON CONFLICT(chat_id, steam_id) DO UPDATE SET
            nickname=excluded.nickname, watch_online=excluded.watch_online,
            watch_games=excluded.watch_games, watch_ach=excluded.watch_ach
    """, (cid, sid, nick, int(wo), int(wg), int(wa), int(time.time())))
    return JSONResponse({"status": "ok", "nickname": nick})


@app.post("/api/my_watch_status")
@endpoint("my_watch_status")
async def api_my_watch_status(request: Request):
    data, cid, key = await _prep(request, needs_steam=False)
    if not cid:
        return JSONResponse({"sub_vac": False, "sub_ach": False, "fw_online": False,
                             "fw_games": False, "fw_ach": False, "error": "no_user"})
    sid = await _sid(data)
    s = await adb("SELECT * FROM subscriptions WHERE chat_id=? AND steam_id=?", (cid, sid), True)
    f = await adb("SELECT * FROM friend_watch WHERE chat_id=? AND steam_id=?", (cid, sid), True)
    return JSONResponse({
        "sub_vac": bool(s[0]["watch_vac"]) if s else False,
        "sub_ach": bool(s[0]["watch_ach"]) if s else False,
        "fw_online": bool(f[0]["watch_online"]) if f else False,
        "fw_games": bool(f[0]["watch_games"]) if f else False,
        "fw_ach": bool(f[0]["watch_ach"]) if f else False,
    })


@app.post("/api/profile")
@endpoint("profile")
async def api_profile(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    profile = await asyncio.to_thread(api.get_player_summary, sid)
    bans = await asyncio.to_thread(api.get_player_bans_safe, sid)
    games_count = 0
    hours_total = hours_2weeks = 0.0
    try:
        games, gc = await asyncio.to_thread(api.get_owned_games, sid)
        games_count = gc or (len(games) if games else 0)
        hours_total = sum(g.get("playtime_forever", 0) for g in games) / 60
        hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
    except Exception:
        pass
    sv = sa = False
    if cid:
        rows = await adb("SELECT watch_vac, watch_ach FROM subscriptions WHERE chat_id=? AND steam_id=?",
                         (cid, sid), True)
        if rows:
            sv, sa = bool(rows[0]["watch_vac"]), bool(rows[0]["watch_ach"])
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


@app.post("/api/games")
@endpoint("games")
async def api_games(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
    if not games:
        return JSONResponse({"total": gc, "top": [], "hours_total": 0, "hours_2weeks": 0})
    th = sum(g.get("playtime_forever", 0) for g in games) / 60
    h2 = sum(g.get("playtime_2weeks", 0) for g in games) / 60
    top = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)[:20]
    return JSONResponse({"total": gc or len(games), "shown": len(games),
                         "hours_total": round(th, 1), "hours_2weeks": round(h2, 1),
                         "top": [{"name": g.get("name", "—"), "appid": g.get("appid"),
                                  "hours": round(g.get("playtime_forever", 0) / 60, 1),
                                  "hours_2weeks": round(g.get("playtime_2weeks", 0) / 60, 1)} for g in top]})


@app.post("/api/friends")
@endpoint("friends")
async def api_friends(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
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
    for lst in (ing, on, off):
        lst.sort(key=lambda x: x["name"].lower())
    return JSONResponse({"total": len(friends), "loaded": len(profiles),
                         "in_game": ing[:500], "online": on[:500], "offline": off[:500],
                         "in_game_count": len(ing), "online_count": len(on), "offline_count": len(off)})


@app.post("/api/friends_top")
@endpoint("friends_top")
async def api_friends_top(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    ck = f"friends_top_{sid}"
    cached = disk_cache_get(ck, 1800)
    if cached is not None:
        return JSONResponse({"top": cached})
    friends, _ = await asyncio.to_thread(api.get_friend_list, sid)
    if not friends:
        return JSONResponse({"top": []})
    fids = [f["steamid"] for f in friends[:10]]

    def lh(fid):
        try:
            p = api.get_player_summary(fid)
            g, c = api.get_owned_games(fid, False, False)    # не засоряем кэш чужими библиотеками
            h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
            return {"steam_id": fid, "nickname": p.get("personaname", "—"),
                    "avatar": p.get("avatar", ""), "hours": h, "games": c or len(g)}
        except Exception:
            return None

    def run():
        with ThreadPoolExecutor(max_workers=4) as ex:
            return list(ex.map(lh, fids))

    results = await asyncio.to_thread(run)
    top = [r for r in results if r]
    top.sort(key=lambda x: x["hours"], reverse=True)
    if top:
        disk_cache_set(ck, top)
    return JSONResponse({"top": top})


@app.post("/api/goals")
@endpoint("goals")
async def api_goals(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
    if not games:
        return JSONResponse({"goals": []})
    goals = []
    ab = [g for g in games if g.get("playtime_forever", 0) == 0]
    if ab:
        # «начатые» игры = всё время наиграно за последние 2 недели
        started = [g for g in games if g.get("playtime_forever", 0) > 0
                   and g.get("playtime_forever", 0) == g.get("playtime_2weeks", 0)]
        goals.append({"icon": "🎮", "title": "Заброшенные игры", "current": min(5, len(started)),
                      "target": min(5, len(ab)), "unit": f"из {len(ab)} не запускал",
                      "hint": "Запусти хотя бы 5 новых игр"})
    pr = [g for g in games if g.get("playtime_2weeks", 0) > 0]
    if pr:
        goals.append({"icon": "🔥", "title": "Игры за 2 недели", "current": len(pr),
                      "target": 7, "unit": "из 7 (за 2 недели)", "hint": "Поиграй в 7+ игр"})
    ld = await asyncio.to_thread(api.get_badges, sid)
    if ld:
        xpp = api.xp_progress(ld)
        goals.append({"icon": "🎖️", "title": f"Уровень Steam: {ld['player_level']}",
                      "current": xpp["xp_in_level"], "target": xpp["xp_span"],
                      "unit": f"XP (осталось {xpp['xp_left']})",
                      "hint": f"Прогресс: {xpp['progress']}%"})
    return JSONResponse({"goals": goals})


@app.post("/api/achievements")
@endpoint("achievements")
async def api_achievements(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)

    cached = get_scan(sid)
    if cached:
        return JSONResponse({
            "platinums": len(cached["platinums"]),
            "total_achievements": cached["total_achievements"],
            "scanned_games": cached["scanned_games"],
            "total_games": cached.get("total_games", 0),
            "list": cached["platinums"][:300],
            "rare": cached["rare"][:50],
            "partial": not cached.get("complete", True),
            "status": "ok",
        })

    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
    if not games:
        return JSONResponse({"platinums": 0, "total_achievements": 0, "scanned_games": 0,
                             "total_games": gc, "list": [], "rare": [], "status": "ok"})

    hint = None
    if sid not in _ach_scan_running:
        if not _scan_start_limiter.allow(key):
            raise RateLimited()
        if not maybe_start_scan(sid, games):
            hint = "В очереди: сейчас идут другие сканирования"
    prog = _scan_progress.get(sid, {"done": 0, "total": 0, "finished": False})
    return JSONResponse({
        "platinums": 0, "total_achievements": 0, "scanned_games": 0,
        "total_games": gc or len(games),
        "list": [], "rare": [], "status": "loading", "progress": prog, "hint": hint,
    })


@app.post("/api/prices")
@endpoint("prices")
async def api_prices(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)

    cached = disk_cache_get(f"prices_full_{sid}", _PRICE_TTL)
    if cached:
        return JSONResponse({**cached, "status": "ok"})

    loading_resp = {"total_rub": 0, "priced": 0, "free": 0, "unavailable": 0, "checked": 0,
                    "status": "loading", "hint": "⏳ Загружается..."}
    partial = disk_cache_get(f"prices_partial_{sid}", 3600)

    if sid not in _prices_loading:
        games, _ = await asyncio.to_thread(api.get_owned_games, sid)
        appids = [g["appid"] for g in games if g.get("appid")]
        if not appids:
            return JSONResponse({"total_rub": 0, "priced": 0, "free": 0,
                                 "unavailable": 0, "checked": 0, "status": "ok"})
        start_price_load(sid, appids)
    return JSONResponse({**partial, "status": "loading"} if partial else loading_resp)


@app.post("/api/inventory")
@endpoint("inventory")
async def api_inventory(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    items = await asyncio.to_thread(api.get_inventory, sid, 730, 2)
    if not items:
        return JSONResponse({"total_count": 0, "unique_count": 0, "priced_count": 0,
                             "total_rub": 0.0, "top": [], "hint": "Инвентарь пуст или скрыт"})
    tc = sum(i["amount"] for i in items)

    def imp(it):
        n = it["name"].lower()
        s = 0
        if "★" in it["name"] or "knife" in n: s += 100
        if "stattrak" in n: s += 50
        if "gloves" in n or "перчатки" in n: s += 80
        if "awp" in n or "ak-47" in n or "m4a" in n: s += 20
        return -s

    uniq = sorted(items, key=imp)[:20]      # items уже агрегированы по имени

    def fp(it):
        try:
            p = api.get_market_price(it["name"], 730, 5)
        except Exception:
            p = 0.0
        time.sleep(1.0)
        return it["name"], p, it["amount"], it.get("icon", "")

    def run():
        with ThreadPoolExecutor(max_workers=2) as ex:
            return list(ex.map(fp, uniq))

    results = await asyncio.to_thread(run)
    prices = {n: {"price": p, "amount": a, "icon": ic} for n, p, a, ic in results if p > 0}
    tr = sum(v["price"] * v["amount"] for v in prices.values())
    top = [{"name": k, "price": v["price"], "amount": v["amount"], "icon": v["icon"],
            "total": v["price"] * v["amount"]} for k, v in prices.items()]
    top.sort(key=lambda x: x["total"], reverse=True)
    return JSONResponse({"total_count": tc, "unique_count": len(items),
                         "priced_count": len(prices), "total_rub": round(tr, 2), "top": top[:20],
                         "estimated": len(items) > len(uniq),
                         "hint": f"Оценка по {len(uniq)} самым ценным уникальным предметам из {len(items)}"
                                 if len(items) > len(uniq) else None})


@app.post("/api/wishlist")
@endpoint("wishlist")
async def api_wishlist(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    empty = {"count": 0, "items": [], "total_rub": 0.0}
    try:
        r = await asyncio.to_thread(api._req, f"{api.BASE}/IWishlistService/GetWishlist/v1/", {"steamid": sid})
        if r.status_code != 200:
            return JSONResponse({**empty, "hint": "Wishlist недоступен"})
        jd = r.json()
    except SteamBlockedError:
        raise
    except Exception:
        return JSONResponse({**empty, "hint": "Wishlist недоступен"})
    resp = jd.get("response", {}) if isinstance(jd, dict) else {}
    items = resp.get("items", []) if isinstance(resp, dict) else []
    if not isinstance(items, list) or not items:
        return JSONResponse({**empty, "hint": "Wishlist пуст"})

    def prio(x):
        if not isinstance(x, dict): return 999
        p = x.get("priority", 999)
        return p if isinstance(p, int) else 999

    items.sort(key=prio)
    top = [x for x in items[:20] if isinstance(x, dict)]

    def fii(item):
        appid = item.get("appid")
        if not appid:
            return None
        ck = f"wl_{appid}"
        cached = disk_cache_get(ck, 3 * 24 * 3600)
        if cached is not None:
            return cached
        name = f"App {appid}"; price = 0.0; is_free = False; discount = 0
        if not _store_breaker.is_blocked() and not _steam_is_blocked():
            for cc in REGIONS_ORDER:
                if _store_breaker.is_blocked():
                    break
                try:
                    db = api.store_app(appid, cc)
                except SteamBlockedError:
                    break
                except Exception:
                    continue
                if db is None:
                    continue
                if db.get("name"):
                    name = db["name"]
                if db.get("is_free"):
                    is_free = True; price = 0.0
                    break
                pi = db.get("price_overview")
                if pi:
                    p = api._price_from(pi)
                    discount = pi.get("discount_percent", 0)
                    if p and p > 0:
                        price = p
                        break
        if price == 0 and not is_free:
            spy = api._steamspy_price(appid)
            if spy:
                price, is_free = spy
        res = {"name": name, "price": round(price, 2), "is_free": is_free, "discount_percent": discount}
        if price > 0 or is_free:       # неудачи не кэшируем
            disk_cache_set(ck, res)
        return res

    def run():
        with ThreadPoolExecutor(max_workers=3) as ex:
            return list(ex.map(fii, top))

    results = [r for r in await asyncio.to_thread(run) if r]
    tr = sum(x["price"] for x in results if x["price"] > 0)
    results.sort(key=lambda x: (x["price"] == 0, -x["price"]))
    return JSONResponse({"count": len(items), "shown": len(results),
                         "items": results, "total_rub": round(tr, 2)})


@app.post("/api/badges")
@endpoint("badges")
async def api_badges(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    b = await asyncio.to_thread(api.get_badges_full, sid)
    if not b:
        return JSONResponse({"level": 0, "xp": 0, "xp_in_level": 0, "xp_needed": 1,
                             "xp_left": 1, "progress": 0, "next_level": 1,
                             "badges_count": 0, "total_xp": 0, "badges": [], "awards": []})
    return JSONResponse(b)


@app.post("/api/cs2_stats")
@endpoint("cs2_stats")
async def api_cs2_stats(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    sm = await asyncio.to_thread(api.get_user_stats, sid, 730)
    if not sm:
        return JSONResponse({"games": []})

    def gv(k):
        try:
            return int(sm.get(k, 0))
        except (TypeError, ValueError):
            return 0

    k = gv("total_kills"); d = gv("total_deaths"); w = gv("total_wins")
    m = gv("total_matches_played")
    hs = gv("total_kills_headshot") or gv("total_headshot_kills")
    sf = gv("total_shots_fired"); sh = gv("total_shots_hit")

    fm = [
        ("total_kills", "🔫 Убийств"), ("total_deaths", "💀 Смертей"),
        ("total_wins", "🏆 Побед"), ("total_matches_played", "🎮 Матчей"),
        ("total_damage_done", "💥 Урона"), ("total_rounds_played", "⏱️ Раундов"),
        ("total_bombs_planted", "💣 Бомб заложено"), ("total_bombs_defused", "🧯 Бомб разминировано"),
        ("total_mvps", "⭐ MVP"), ("total_weapons_donated", "🎁 Оружия отдано"),
        ("total_money_earned", "💰 Денег заработано"), ("total_kills_knife", "🔪 Убийств ножом"),
        ("total_kills_taser", "⚡ Убийств тазером"), ("total_shots_fired", "🔫 Выстрелов сделано"),
        ("total_shots_hit", "🎯 Выстрелов в цель"),
    ]
    fields = [{"label": l, "value": gv(key_)} for key_, l in fm if key_ in sm and gv(key_) > 0]
    if k > 0 or d > 0:
        fields.append({"label": "⚡ K/D", "value": round(k / max(1, d), 2)})
    if k > 0 and hs > 0:
        fields.append({"label": "🎯 HS %", "value": f"{round(hs / k * 100, 1)}%"})
    if sf > 0 and sh > 0:
        fields.append({"label": "🎯 Точность", "value": f"{round(sh / sf * 100, 1)}%"})
    if m > 0 and w > 0:
        fields.append({"label": "🏅 Winrate", "value": f"{min(100.0, round(w / m * 100, 1))}%"})
    elif m == 0 and w > 0:
        fields.append({"label": "🏅 Побед (всего)", "value": w})
    return JSONResponse({"games": [{"name": "CS2", "fields": fields}]})


@app.post("/api/rarity")
@endpoint("rarity")
async def api_rarity(request: Request):
    data, cid, key = await _prep(request)
    sid = await _sid(data)
    games, gc = await asyncio.to_thread(api.get_owned_games, sid)
    if not games:
        return JSONResponse({"score": 0, "percentile": 0, "rank": "Обычный",
                             "games": 0, "hours": 0, "achievements": 0, "platinums": 0,
                             "percentile_str": "0%", "approximate": True, "scan_ready": False})
    scan = get_scan(sid)
    scan_ready = bool(scan)
    if not scan:
        scan = {"platinums": [], "total_achievements": 0, "scanned_games": 0}

    games_count = gc or len(games)
    th = sum(g.get("playtime_forever", 0) for g in games) / 60
    ta = scan.get("total_achievements", 0)
    pl = len(scan.get("platinums", []))
    score = games_count + th * 0.3 + ta * 0.7 + pl * 50

    if score < 100:
        pct = 10.0 * score / 100; rank = "🐣 Новичок"
    elif score < 500:
        pct = 10 + (score - 100) / 400 * 15; rank = "🎮 Маленькая библиотека"
    elif score < 1500:
        pct = 25 + (score - 500) / 1000 * 25; rank = "🕹 Обычный"
    elif score < 3000:
        pct = 50 + (score - 1500) / 1500 * 20; rank = "🔥 Активный"
    elif score < 6000:
        pct = 70 + (score - 3000) / 3000 * 15; rank = "💪 Хардкор"
    elif score < 12000:
        pct = 85 + (score - 6000) / 6000 * 10; rank = "🏆 Профи"
    else:
        pct = 95 + min(4.5, (score - 12000) / 10000); rank = "👑 Легенда Steam"

    pct = round(pct, 1)
    return JSONResponse({
        "score": round(score, 1), "percentile": pct,
        "percentile_str": f"{pct:.1f}%".replace(".0%", "%"),
        "rank": rank, "games": games_count, "hours": round(th, 1),
        "achievements": ta, "platinums": pl, "scanned": scan.get("scanned_games", 0),
        "approximate": True,          # оценка по шкале, а не по реальной базе игроков
        "scan_ready": scan_ready,     # False — ачивки/платины ещё не посчитаны
    })


@app.post("/api/common_games")
@endpoint("common_games")
async def api_common_games(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid1 = await _sid(data, "steam_id")
    sid2 = await _sid(data, "steam_id2")
    g1, _ = await asyncio.to_thread(api.get_owned_games, sid1, True)
    g2, _ = await asyncio.to_thread(api.get_owned_games, sid2, True)
    map2 = {g["appid"]: g for g in g2 if g.get("appid")}
    common = []
    for g in g1:
        aid = g.get("appid")
        if aid in map2:
            h1 = round(g.get("playtime_forever", 0) / 60, 1)
            h2 = round(map2[aid].get("playtime_forever", 0) / 60, 1)
            common.append({"appid": aid, "name": g.get("name", "—"),
                           "hours_1": h1, "hours_2": h2, "hours_total": round(h1 + h2, 1)})
    common.sort(key=lambda x: x["hours_total"], reverse=True)
    return JSONResponse({"count": len(common), "items": common[:50],
                         "games_1": len(g1), "games_2": len(g2)})


@app.post("/api/genres")
@endpoint("genres")
async def api_genres(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    games, _ = await asyncio.to_thread(api.get_owned_games, sid)
    if not games:
        return JSONResponse({"genres": []})
    top = sorted([g for g in games if g.get("playtime_forever", 0) > 0],
                 key=lambda g: g.get("playtime_forever", 0), reverse=True)[:30]
    appids = [g["appid"] for g in top if g.get("appid")]
    gmap = await asyncio.to_thread(api.get_genres, appids)
    counter = {}
    for g in top:
        hours = g.get("playtime_forever", 0) / 60
        for gen in gmap.get(g.get("appid"), []):
            c = counter.setdefault(gen, {"games": 0, "hours": 0.0})
            c["games"] += 1
            c["hours"] += hours
    result = [{"genre": k, "games": v["games"], "hours": round(v["hours"], 1)} for k, v in counter.items()]
    result.sort(key=lambda x: x["hours"], reverse=True)
    return JSONResponse({"genres": result[:15]})


@app.post("/api/history")
@endpoint("history")
async def api_history(request: Request):
    data, cid, key = await _prep(request, needs_steam=False)
    sid = await _sid(data)
    rows = await adb(
        "SELECT ts, games_count, hours, ach, plats FROM snapshots WHERE steam_id=? ORDER BY ts DESC LIMIT 90",
        (sid,), True)
    rows.reverse()     # самые СВЕЖИЕ 90, в хронологическом порядке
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


@app.post("/api/export/csv")
@endpoint("export_csv")
async def api_export_csv(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    profile = await asyncio.to_thread(api.get_player_summary, sid)
    games, gc = await asyncio.to_thread(api.get_owned_games, sid, True)
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=';')
    w.writerow(["SteamID", sid])
    w.writerow(["Ник", _csv_safe(profile.get("personaname", "—"))])
    w.writerow(["Страна", _csv_safe(profile.get("loccountrycode", "—"))])
    w.writerow(["Игр", gc or len(games)])
    w.writerow([])
    w.writerow(["AppID", "Название", "Часов", "За 2 недели", "Последняя игра"])
    for g in sorted(games, key=lambda x: x.get("playtime_forever", 0), reverse=True):
        w.writerow([g.get("appid", ""), _csv_safe(g.get("name", "")),
                    round(g.get("playtime_forever", 0) / 60, 1),
                    round(g.get("playtime_2weeks", 0) / 60, 1), g.get("rtime_last_played", "")])
    content = buf.getvalue().encode("utf-8-sig")
    return Response(content=content, media_type="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=steam_{sid}.csv"})


@app.post("/api/export/json")
@endpoint("export_json")
async def api_export_json(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    sid = await _sid(data)
    profile = await asyncio.to_thread(api.get_player_summary, sid)
    bans = await asyncio.to_thread(api.get_player_bans_safe, sid)
    games, gc = await asyncio.to_thread(api.get_owned_games, sid, True)
    scan = get_scan(sid) or {"platinums": [], "rare": [], "total_achievements": 0}
    payload = {"profile": {"steam_id": sid, "nickname": profile.get("personaname"),
                           "country": profile.get("loccountrycode"),
                           "created": profile.get("timecreated")},
               "vac": bans, "games_count": gc or len(games),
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


@app.post("/api/compare_multi")
@endpoint("compare_multi")
async def api_compare_multi(request: Request):
    data, cid, key = await _prep(request, heavy=True)
    ids = data.get("steam_ids")
    if not isinstance(ids, list):
        raise HTTPException(400, "steam_ids должен быть списком")
    ids = [s.strip() for s in ids if isinstance(s, str) and s.strip() and len(s) <= 200]
    ids = list(dict.fromkeys(ids))
    if len(ids) < 2:
        raise HTTPException(400, "Нужно 2+ SteamID")
    ids = ids[:5]

    def load(raw):
        try:
            s = resolve_id(raw)
            p = api.get_player_summary(s)
            b = api.get_player_bans_safe(s)
            try:
                g, c = api.get_owned_games(s)
            except SteamBlockedError:
                raise
            except Exception:
                g, c = [], 0
            h = round(sum(x.get("playtime_forever", 0) for x in g) / 60, 1)
            h2 = round(sum(x.get("playtime_2weeks", 0) for x in g) / 60, 1)
            return {"steam_id": s, "nickname": p.get("personaname", "—"),
                    "avatar": p.get("avatarfull", ""), "games": c or len(g),
                    "hours": h, "hours_2weeks": h2, "vac": b.get("VACBanned", False)}
        except SteamBlockedError:
            return {"error": "Steam WAF", "nickname": raw[:20], "games": 0, "hours": 0}
        except Exception as e:
            return {"error": _user_msg(e), "nickname": raw[:20], "games": 0, "hours": 0}

    def run():
        with ThreadPoolExecutor(max_workers=3) as ex:
            return list(ex.map(load, ids))

    profiles = await asyncio.to_thread(run)
    valid = [p for p in profiles if "error" not in p]
    wg = max(valid, key=lambda p: p["games"]) if valid else None
    wh = max(valid, key=lambda p: p["hours"]) if valid else None
    return JSONResponse({"profiles": profiles,
                         "winner_games": wg["nickname"] if wg else None,
                         "winner_hours": wh["nickname"] if wh else None})


async def main():
    init_db()
    _load_disk_cache()
    spawn(asyncio.to_thread(update_rates))
    config = uvicorn.Config(app, host="0.0.0.0", port=PORT, log_level="warning")
    server = uvicorn.Server(config)
    log.info(f"Порт {PORT}")
    log.info(f"⚙️ Rate limit: {RATE_LIMIT_PER_MIN}/мин (массовые сканы ≤ {BULK_LIMIT_PER_MIN}/мин)")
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
        rates_loop(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Остановлено")
    finally:
        try:
            _save_disk_cache_sync()
        except Exception:
            pass
