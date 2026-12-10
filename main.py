"""
Steam Stats — Telegram Bot + Web App
Один файл: FastAPI (API + раздача index.html) + aiogram 3.x (бот).
Переменные окружения: BOT_TOKEN, STEAM_API_KEY, WEBAPP_URL, CHANNEL_ID, CHANNEL_LINK
"""
import asyncio, hashlib, hmac, json, logging, os, re
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qsl

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ParseMode
from aiogram.filters import CommandStart
from aiogram.types import (CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup,
                           MenuButtonWebApp, Message, WebAppInfo)
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

# ───── Config ─────
BOT_TOKEN     = os.getenv("BOT_TOKEN", "")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
CHANNEL_ID    = os.getenv("CHANNEL_ID", "@vibecoder_bots")
CHANNEL_LINK  = os.getenv("CHANNEL_LINK", "https://t.me/vibecoder_bots")
WEBAPP_URL    = os.getenv("WEBAPP_URL", "https://your-domain.com/")
HOST          = os.getenv("HOST", "0.0.0.0")
PORT          = int(os.getenv("PORT", 8080))

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
log = logging.getLogger("steam-bot")

# ───── shared aiohttp ─────
_http: Optional[aiohttp.ClientSession] = None

async def get_http() -> aiohttp.ClientSession:
    global _http
    if _http is None or _http.closed:
        _http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20),
            headers={"User-Agent": "SteamStatsBot/1.0"})
    return _http

# ───── Steam API ─────
class SteamError(Exception): ...

async def steam_call(endpoint: str, params: Dict[str, Any], timeout: float = 15) -> Dict[str, Any]:
    session = await get_http()
    params = {**params, "key": STEAM_API_KEY, "format": "json"}
    url = f"https://api.steampowered.com/{endpoint}"
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            if r.status == 403:
                raise SteamError("Steam API: ключ недействителен или доступ запрещён")
            if r.status == 404:
                raise SteamError("Steam API: не найдено")
            if r.status != 200:
                raise SteamError(f"Steam API HTTP {r.status}")
            try:
                return await r.json(content_type=None)
            except Exception:
                txt = await r.text()
                raise SteamError(f"Steam API: некорректный ответ: {txt[:120]}")
    except asyncio.TimeoutError:
        raise SteamError("Steam API: таймаут — Steam не ответил")
    except aiohttp.ClientError as e:
        raise SteamError(f"Steam API: сетевая ошибка: {e}")

# ───── SteamID resolution ─────
def parse_steam_input(text: str):
    text = (text or "").strip()
    if not text:
        return None
    m = re.match(r'^https?://(?:www\.)?steamcommunity\.com/profiles/(\d{17})/?', text, re.I)
    if m: return ("steamid", m.group(1))
    m = re.match(r'^https?://(?:www\.)?steamcommunity\.com/id/([A-Za-z0-9_\-.]+)/?', text, re.I)
    if m: return ("vanity", m.group(1))
    m = re.search(r'(\d{17})', text)
    if m: return ("steamid", m.group(1))
    if re.match(r'^[A-Za-z0-9_\-. ]{2,64}$', text):
        return ("vanity", text.strip())
    return None

async def resolve_steamid(text: str) -> str:
    parsed = parse_steam_input(text)
    if not parsed:
        raise SteamError("Некорректный SteamID или ссылка")
    kind, value = parsed
    if kind == "steamid":
        return value
    data = await steam_call("ISteamUser/ResolveVanityURL/v1/", {"vanityurl": value})
    resp = data.get("response", {})
    if resp.get("success") != 1 or not resp.get("steamid"):
        raise SteamError("Профиль не найден — ссылка/ник не резолвится")
    return resp["steamid"]

# ───── Fetchers ─────
async def get_summary(steamid: str) -> Optional[Dict[str, Any]]:
    data = await steam_call("ISteamUser/GetPlayerSummaries/v2/", {"steamids": steamid})
    players = data.get("response", {}).get("players", [])
    return players[0] if players else None

async def get_games(steamid: str) -> List[Dict[str, Any]]:
    try:
        d = await steam_call("IPlayerService/GetOwnedGames/v1/",
                             {"steamid": steamid, "include_appinfo": 1,
                              "include_played_free_games": 1})
        return d.get("response", {}).get("games", []) or []
    except SteamError as e:
        log.warning(f"games failed for {steamid}: {e}")
        return []

async def get_bans(steamid: str) -> Dict[str, Any]:
    try:
        d = await steam_call("ISteamUser/GetPlayerBans/v1/", {"steamids": steamid})
        p = d.get("players", [])
        return p[0] if p else {}
    except SteamError:
        return {}

async def get_level(steamid: str) -> int:
    try:
        d = await steam_call("IPlayerService/GetSteamLevel/v1/", {"steamid": steamid})
        return int(d.get("response", {}).get("player_level", 0))
    except SteamError:
        return 0

async def get_friends_ids(steamid: str) -> List[str]:
    try:
        d = await steam_call("ISteamUser/GetFriendList/v1/",
                             {"steamid": steamid, "relationship": "friend"})
        return [f["steamid"] for f in d.get("friendslist", {}).get("friends", [])
                if f.get("steamid")]
    except SteamError:
        return []

async def get_summaries_bulk(ids: List[str]) -> List[Dict[str, Any]]:
    if not ids: return []
    out = []
    for i in range(0, len(ids), 100):
        try:
            d = await steam_call("ISteamUser/GetPlayerSummaries/v2/",
                                 {"steamids": ",".join(ids[i:i+100])})
            out.extend(d.get("response", {}).get("players", []))
        except SteamError:
            continue
    return out

# ───── Profile build ─────
def _media_icon(appid, hash_: str) -> str:
    if not hash_: return ""
    return f"https://media.steampowered.com/steamcommunity/public/images/apps/{appid}/{hash_}.jpg"

async def build_profile(steamid: str) -> Dict[str, Any]:
    summary = await get_summary(steamid)
    if not summary:
        raise SteamError("Профиль не найден или скрыт")

    games, bans, level, fids = await asyncio.gather(
        get_games(steamid), get_bans(steamid), get_level(steamid), get_friends_ids(steamid),
        return_exceptions=False)

    total_hours  = sum(g.get("playtime_forever", 0) for g in games) / 60
    hours_2weeks = sum(g.get("playtime_2weeks", 0) for g in games) / 60
    games_sorted = sorted(games, key=lambda g: g.get("playtime_forever", 0), reverse=True)

    friend_summaries = await get_summaries_bulk(fids) if fids else []

    profile = {
        "steamid":          summary.get("steamid"),
        "personaname":      summary.get("personaname", "—"),
        "avatarfull":       summary.get("avatarfull", ""),
        "avatarmedium":     summary.get("avatarmedium", ""),
        "avatar":           summary.get("avatar", ""),
        "profileurl":       summary.get("profileurl",
                             f"https://steamcommunity.com/profiles/{steamid}"),
        "loccountrycode":   summary.get("loccountrycode", ""),
        "personastate":     summary.get("personastate", 0),
        "gameextrainfo":    summary.get("gameextrainfo", ""),
        "timecreated":      summary.get("timecreated", 0),
        "vac_banned":       bool(bans.get("VACBanned", False)) or
                            bool(bans.get("NumberOfGameBans", 0)),
        "total_games":      len(games),
        "total_hours":      round(total_hours, 1),
        "hours_2weeks":     round(hours_2weeks, 1),
        "total_achievements": 0,
        "level":            level,
        "library_price":    None,
        "library_price_sub": None,
    }

    games_payload = [{
        "appid":             g.get("appid"),
        "name":              g.get("name", f"App {g.get('appid')}"),
        "playtime_forever":  round(g.get("playtime_forever", 0) / 60, 1),
        "playtime_2weeks":   round(g.get("playtime_2weeks", 0) / 60, 1),
        "img_icon_url":      _media_icon(g.get("appid"), g.get("img_icon_url", "")),
    } for g in games_sorted[:200]]

    friends_payload = [{
        "steamid":       f.get("steamid"),
        "personaname":   f.get("personaname", "—"),
        "avatar":        f.get("avatarmedium") or f.get("avatar", ""),
        "personastate":  f.get("personastate", 0),
        "gameextrainfo": f.get("gameextrainfo", ""),
    } for f in friend_summaries]

    return {
        "profile":      profile,
        "games":        games_payload,
        "friends":      friends_payload,
        "level":        {"level": level, "xp": 0, "xp_needed": 0, "badges": []},
        "achievements": [],
        "genres":       [],
        "rarity":       [],
        "plats":        [],
        "rare":         [],
        "inventory":    {"items": [], "total_value": 0},
        "wishlist":     {"items": []},
        "cs2":          None,
        "history_diff": {"items": []},
        "friends_top":  [],
    }

# ───── Common games ─────
async def find_common(a: str, b: str) -> List[Dict[str, Any]]:
    id1 = await resolve_steamid(a)
    id2 = await resolve_steamid(b)
    g1, g2 = await asyncio.gather(get_games(id1), get_games(id2))
    m1 = {g["appid"]: g for g in g1}
    m2 = {g["appid"]: g for g in g2}
    out = [{
        "appid":             appid,
        "name":              m1[appid].get("name", ""),
        "playtime_forever":  round(m1[appid].get("playtime_forever", 0) / 60, 1),
    } for appid in (set(m1) & set(m2))]
    out.sort(key=lambda x: x["playtime_forever"], reverse=True)
    return out

# ───── Bot ─────
bot: Optional[Bot] = None
dp: Optional[Dispatcher] = None

async def check_subscription(user_id: int) -> bool:
    if not bot: return False
    try:
        m = await bot.get_chat_member(chat_id=CHANNEL_ID, user_id=user_id)
        return m.status in (ChatMemberStatus.CREATOR,
                            ChatMemberStatus.ADMINISTRATOR,
                            ChatMemberStatus.MEMBER)
    except Exception as e:
        log.error(f"get_chat_member failed: {e}")
        return False

def sub_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📢 Подписаться на канал", url=CHANNEL_LINK)],
        [InlineKeyboardButton(text="✅ Я подписался", callback_data="check_sub")],
    ])

def webapp_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎮 Открыть Steam Stats",
                              web_app=WebAppInfo(url=WEBAPP_URL))],
    ])

def setup_bot():
    b = Bot(token=BOT_TOKEN,
            default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    d = Dispatcher()

    @d.message(CommandStart())
    async def cmd_start(message: Message):
        if not await check_subscription(message.from_user.id):
            await message.answer(
                "👋 Привет!\n\nДля использования бота подпишись на канал:",
                reply_markup=sub_kb())
            return
        await message.answer(
            "🎮 <b>Steam Stats</b>\n\n"
            "Открой приложение — введи SteamID/ссылку и получи полную статистику.",
            reply_markup=webapp_kb())

    @d.callback_query(F.data == "check_sub")
    async def cb_check(callback: CallbackQuery):
        if await check_subscription(callback.from_user.id):
            await callback.message.edit_text(
                "✅ Подписка подтверждена!\n\n🎮 <b>Steam Stats</b>\n\n"
                "Открой приложение и проверяй любой профиль Steam.",
                reply_markup=webapp_kb())
            await callback.answer("✅ Подписка подтверждена")
        else:
            await callback.answer("❌ Ты ещё не подписался на канал", show_alert=True)

    return b, d

# ───── initData verification ─────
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
        log.error(f"initData verify: {e}")
        return None

def initdata_uid(init_data: str) -> Optional[int]:
    p = verify_init_data(init_data)
    if not p: return None
    try: return int(json.loads(p.get("user", "{}")).get("id"))
    except Exception: return None

# ───── FastAPI ─────
class SteamReq(BaseModel):
    steamid: str
    initData: Optional[str] = None

class CommonReq(BaseModel):
    steamid: str
    other: str

class CompareReq(BaseModel):
    ids: List[str]

@asynccontextmanager
async def lifespan(app: FastAPI):
    global bot, dp
    polling_task = None
    if BOT_TOKEN:
        bot, dp = setup_bot()
        try:
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(
                    text="Steam Stats",
                    web_app=WebAppInfo(url=WEBAPP_URL)))
        except Exception as e:
            log.warning(f"menu button: {e}")
        polling_task = asyncio.create_task(_polling())
        log.info("Bot polling started")
    else:
        log.warning("BOT_TOKEN not set — bot disabled")
    yield
    if polling_task:
        polling_task.cancel()
        try: await polling_task
        except Exception: pass
    if bot: await bot.session.close()
    if _http and not _http.closed: await _http.close()

async def _polling():
    try:
        await dp.start_polling(bot, handle_signals=False)
    except Exception as e:
        log.error(f"polling error: {e}")

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def root():
    idx = Path(__file__).parent / "index.html"
    if not idx.exists():
        raise HTTPException(500, "index.html not found")
    return FileResponse(idx, media_type="text/html")

@app.get("/health")
async def health(): return {"ok": True}

@app.post("/api/steam")
async def api_steam(req: SteamReq, request: Request):
    init_data = req.initData or request.headers.get("X-Telegram-Init-Data", "")
    uid = initdata_uid(init_data) if init_data else None
    if uid and bot and not await check_subscription(uid):
        raise HTTPException(403, "Подпишитесь на канал @vibecoder_bots")
    try:
        resolved = await resolve_steamid(req.steamid)
        return JSONResponse(await build_profile(resolved))
    except SteamError as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        log.exception("api_steam")
        raise HTTPException(500, f"Внутренняя ошибка: {e}")

@app.post("/api/common")
async def api_common(req: CommonReq):
    try:
        return JSONResponse({"common": await find_common(req.steamid, req.other)})
    except SteamError as e:
        raise HTTPException(400, str(e))

@app.post("/api/compare")
async def api_compare(req: CompareReq):
    if not req.ids: raise HTTPException(400, "Empty ids")
    out = []
    for sid in req.ids:
        try:
            rid = await resolve_steamid(sid)
            summary, games, level = await asyncio.gather(
                get_summary(rid), get_games(rid), get_level(rid))
            if not summary:
                out.append({"steamid": rid, "error": "not found"})
                continue
            out.append({
                "steamid":      rid,
                "personaname":  summary.get("personaname", "—"),
                "avatar":       summary.get("avatarmedium") or summary.get("avatar", ""),
                "total_games":  len(games),
                "total_hours":  round(sum(g.get("playtime_forever", 0)
                                          for g in games) / 60, 1),
                "level":        level,
            })
        except Exception as e:
            out.append({"steamid": sid, "error": str(e)})
    return JSONResponse({"profiles": out})

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host=HOST, port=PORT, log_level="info")