"""
Steam Helper Bot — Telegram-бот для статистики Steam-профилей.
Команды: /start, /steam, /games, /compare, /report
Работает на BotHost с переменными окружения BOT_TOKEN и STEAM_API_KEY.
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

REGION = "kz"  # регион цен: kz / ru / us


# ============================================================
# STEAM API
# ============================================================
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

    # --- Профиль ---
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

    # --- Игры ---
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

    # --- Друзья ---
    def get_friend_list(self, steamid):
        url = f"{self.BASE}/ISteamUser/GetFriendList/v1/"
        try:
            data = self._get(url, {"steamid": steamid, "relationship": "friend"})
            return data.get("friendslist", {}).get("friends", [])
        except Exception:
            return []

    # --- Достижения ---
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
            r = requests.get(url, params={"gameid": appid}, timeout=15)
            r.raise_for_status()
            return r.json().get("achievementpercentages", {}).get("achievements", [])
        except Exception:
            return []

    # --- Цены ---
    def get_game_price(self, appid, cc="kz"):
        url = f"{self.STORE}/appdetails"
        try:
            r = requests.get(url, params={
                "appids": appid, "cc": cc, "filters": "price_overview"
            }, timeout=10)
            if r.status_code != 200:
                return 0.0
            app_data = r.json().get(str(appid), {})
            if not app_data.get("success"):
                return 0.0
            pi = app_data.get("data", {}).get("price_overview")
            if not pi:
                return 0.0
            return pi.get("initial", 0) / 100.0
        except Exception:
            return 0.0

    def is_free_game(self, appid, cc="kz"):
        url = f"{self.STORE}/appdetails"
        try:
            r = requests.get(url, params={
                "appids": appid, "cc": cc, "filters": "basic"
            }, timeout=8)
            data = r.json().get(str(appid), {})
            return bool(data.get("success") and data.get("data", {}).get("is_free"))
        except Exception:
            return False


# ============================================================
# ИНИЦИАЛИЗАЦИЯ
# ============================================================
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
    """Получить живой курс KZT → RUB."""
    try:
        r = requests.get("https://open.er-api.com/v6/latest/KZT", timeout=10)
        data = r.json()
        if data.get("result") == "success":
            return data["rates"].get("RUB", 0.19)
    except Exception:
        pass
    return 0.19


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
    """График редких ачивок."""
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
        "/report &lt;SteamID&gt; — полный отчёт (стоимость, платины, редкие ачивки)\n"
        "/compare &lt;ID1&gt; &lt;ID2&gt; — сравнить два профиля\n"
        "/help — эта справка\n\n"
        "Пример:\n"
        "<code>/report 76561198000000000</code>\n\n"
        "⚠️ Полный отчёт может занять 2–5 минут."
    )


@dp.message(Command("help"))
async def cmd_help(message: Message):
    await cmd_start(message)


# ------------------------------------------------------------
# /steam — карточка профиля
# ------------------------------------------------------------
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


# ------------------------------------------------------------
# /games — топ игр с графиком
# ------------------------------------------------------------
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
# /report — ПОЛНЫЙ ОТЧЁТ (стоимость + платины + редкие ачивки)
# ------------------------------------------------------------
@dp.message(Command("report"))
async def cmd_report(message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.answer(
            "❌ Укажи SteamID.\n"
            "Пример: <code>/report 76561198000000000</code>\n\n"
            "⚠️ Отчёт может занять 2–5 минут — бот соберёт данные по всем играм."
        )
        return

    raw = parts[1].strip()
    status = await message.answer(
        "⏳ <b>Запускаю полный отчёт...</b>\n\n"
        "Это займёт 2–5 минут. Бот проверит каждую игру:\n"
        "• стоимость\n"
        "• достижения\n"
        "• платины\n\n"
        "Я сообщу, когда будет готово."
    )

    try:
        steam_id = await asyncio.to_thread(resolve_id, raw)

        # 1. Профиль
        profile = await asyncio.to_thread(api.get_player_summary, steam_id)

        # 2. Библиотека
        games, game_count = await asyncio.to_thread(api.get_owned_games, steam_id)
        if not games:
            await status.edit_text("❌ Библиотека пуста или скрыта.")
            return

        games_with_appid = [g for g in games if g.get("appid")]

        # 3. Курс валют
        kzt_to_rub = await asyncio.to_thread(get_kzt_to_rub)

        # ============================================================
        # ПАРАЛЛЕЛЬНАЯ ЗАГРУЗКА: цены + достижения
        # ============================================================
        total_kzt = 0.0
        priced_count = 0
        free_count = 0
        unavailable_count = 0
        checked_prices = 0

        total_achievements = 0
        platinum_games = []
        rare_achievements = []  # все полученные ачивки с процентом

        done_achievements = 0
        total_achievements_tasks = len(games_with_appid)

        # --- Цены (5 потоков) ---
        def fetch_price(g):
            appid = g["appid"]
            pk = api.get_game_price(appid, cc=REGION)
            if pk > 0:
                return appid, pk, "paid"
            if api.is_free_game(appid, cc=REGION):
                return appid, 0, "free"
            return appid, 0, "unavailable"

        async def update_status(msg_text):
            try:
                await status.edit_text(msg_text)
            except Exception:
                pass

        # Запускаем цены в фоне
        def load_prices():
            nonlocal total_kzt, priced_count, free_count, unavailable_count, checked_prices
            with ThreadPoolExecutor(max_workers=5) as ex:
                futures = [ex.submit(fetch_price, g) for g in games_with_appid]
                for fut in as_completed(futures):
                    try:
                        appid, pk, status_type = fut.result()
                    except Exception:
                        continue
                    checked_prices += 1
                    if pk > 0:
                        total_kzt += pk
                        priced_count += 1
                    elif status_type == "free":
                        free_count += 1
                    else:
                        unavailable_count += 1

        # Запускаем достижения в фоне (10 потоков, до 100 игр)
        def load_achievements():
            nonlocal total_achievements, platinum_games, rare_achievements, done_achievements

            # Берём игры, где играли хоть немного
            played = [g for g in games_with_appid if g.get("playtime_forever", 0) >= 1]
            played = sorted(played, key=lambda g: g.get("playtime_forever", 0), reverse=True)
            # Ограничим 100 играми, чтобы не ждать вечность
            played = played[:100]

            def process(g):
                appid = g["appid"]
                try:
                    achs = api.get_player_achievements(steam_id, appid)
                    if not achs:
                        return None

                    total = len(achs)
                    achieved_list = [a for a in achs if a.get("achieved") in (1, True, "1")]
                    achieved = len(achieved_list)

                    # Глобальные проценты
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

            with ThreadPoolExecutor(max_workers=10) as ex:
                futures = [ex.submit(process, g) for g in played]
                for fut in as_completed(futures):
                    try:
                        result = fut.result()
                    except Exception:
                        result = None
                    done_achievements += 1
                    if result:
                        total_achievements += result["achieved"]
                        if result["is_platinum"]:
                            platinum_games.append({
                                "name": result["name"],
                                "achieved": result["achieved"],
                                "total": result["total"],
                                "hours": result["hours"],
                            })
                        rare_achievements.extend(result["rare"])

        # Запускаем обе задачи параллельно
        loop = asyncio.get_event_loop()
        prices_task = loop.run_in_executor(None, load_prices)
        achs_task = loop.run_in_executor(None, load_achievements)

        # Обновляем прогресс каждые 10 секунд
        start_time = time.time()
        while not (prices_task.done() and achs_task.done()):
            elapsed = int(time.time() - start_time)
            if elapsed % 10 < 2:
                try:
                    await status.edit_text(
                        f"⏳ <b>Собираю данные...</b>\n\n"
                        f"💰 Цены: {checked_prices}/{len(games_with_appid)}\n"
                        f"🏆 Достижения: {done_achievements}/{len(games_with_appid)}\n"
                        f"⏱️ Прошло: {elapsed} сек."
                    )
                except Exception:
                    pass
            await asyncio.sleep(3)

        # Ждём завершения (на всякий случай)
        await prices_task
        await achs_task

        # Сортировка редких ачивок
        rare_achievements.sort(key=lambda x: x["percent"])
        top_rare = rare_achievements[:5]
        platinum_games.sort(key=lambda x: x["hours"], reverse=True)

        # ============================================================
        # СБОРКА ОТЧЁТА
        # ============================================================
        total_rub = total_kzt * kzt_to_rub

        text = "📊 <b>ПОЛНЫЙ ОТЧЁТ STEAM</b>\n"
        text += "━" * 20 + "\n"
        text += f"🎮 Профиль: <b>{profile.get('personaname', '—')}</b>\n"
        text += f"🆔 <code>{steam_id}</code>\n\n"

        text += f"🏆 Всего полученных достижений: <b>{total_achievements}</b>\n"
        text += f"💰 Найдено цен: <b>{priced_count}</b> из {len(games_with_appid)}\n"
        text += f"🆓 Бесплатных: {free_count}\n"
        text += f"❓ Недоступно: {unavailable_count}\n\n"

        text += f"💵 Стоимость в тенге: <b>{total_kzt:,.0f} ₸</b>\n"
        text += f"💳 Стоимость в рублях: <b>{total_rub:,.0f} ₽</b>\n"
        text += f"💱 Курс: 1 ₸ = {kzt_to_rub:.4f} ₽\n"

        # Платины
        text += "\n━" * 20 + "\n"
        text += f"🌟 <b>ИДЕАЛЬНЫЕ ИГРЫ (100%):</b> {len(platinum_games)}\n"
        text += "━" * 20 + "\n"

        if platinum_games:
            for i, p in enumerate(platinum_games[:15], 1):
                text += f"✅ {i}. {p['name']} ({p['achieved']}/{p['total']})\n"
            if len(platinum_games) > 15:
                text += f"...и ещё {len(platinum_games) - 15}\n"
        else:
            text += "Пока нет ни одной платины 🤷\n"

        # Редкие ачивки
        text += "\n━" * 20 + "\n"
        text += "🔥 <b>ТОП-5 САМЫХ РЕДКИХ АЧИВОК</b>\n"
        text += "━" * 20 + "\n"

        if top_rare:
            for i, a in enumerate(top_rare, 1):
                text += f"{i}. [{a['game']}] {a['name']}\n"
                text += f"   ⭐ У {a['percent']:.2f}% игроков\n"
        else:
            text += "Редких ачивок не найдено.\n"

        # Разбиваем на части, если текст слишком длинный
        if len(text) > 4000:
            chunks = [text[i:i + 4000] for i in range(0, len(text), 4000)]
            await status.delete()
            for i, chunk in enumerate(chunks):
                await message.answer(chunk)
        else:
            await status.edit_text(text)

        # Если есть редкие ачивки — отправляем график
        if top_rare and len(top_rare) >= 3:
            try:
                png = await asyncio.to_thread(make_rare_chart, top_rare)
                photo = BufferedInputFile(png, filename="rare.png")
                await message.answer_photo(
                    photo,
                    caption="📈 Топ редких достижений (график)"
                )
            except Exception as e:
                log.error(f"Chart error: {e}")

    except Exception as e:
        log.exception("report cmd error")
        try:
            await status.edit_text(f"❌ Ошибка: {e}")
        except Exception:
            pass


# ------------------------------------------------------------
# /compare — сравнение двух профилей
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
