"""Бот авторассылки в Telegram (aiogram + Telethon). Запуск: python bot.py"""

# ==================== CONFIG ====================
import os

BOT_TOKEN = os.getenv("BOT_TOKEN", "8754464999:AAGJEgc89EKFJB76g7db8_ErfhcSLb62lOA").strip()

# Поддержка одного админа в ADMIN_ID и/или списка через ADMIN_IDS (через запятую)
_raw_admins = os.getenv("ADMIN_IDS", "").strip()
if _raw_admins:
    ADMIN_IDS = {int(x.strip()) for x in _raw_admins.split(",") if x.strip().isdigit()}
else:
    ADMIN_IDS = set()
_single_admin = int(os.getenv("ADMIN_ID", "8898935296") or 0)
if _single_admin:
    ADMIN_IDS.add(_single_admin)
ADMIN_ID = _single_admin or (next(iter(ADMIN_IDS)) if ADMIN_IDS else 0)

API_ID = int(os.getenv("API_ID", "37813865") or 0)
API_HASH = os.getenv("API_HASH", "a22bdda5bc45d8344a77de0c0e4da804").strip()

# Postgres (Neon / Supabase) — чтобы аккаунты и настройки не пропадали на Render.
# Если не задан — всё хранится в файле (на бесплатном Render он стирается при рестарте).
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DATA_FILE = os.getenv("DATA_FILE", "data/state.json")
PORT = int(os.getenv("PORT", "10000"))

MAX_GROUPS = 100              # максимум групп в списке одного аккаунта
PAGE_SIZE = 20                # кнопок на странице
MAX_ACCOUNTS = 20             # максимум аккаунтов (общий / для админов)
MAX_USER_ACCOUNTS = 1         # максимум аккаунтов для обычного пользователя
MIN_INTERVAL_MIN = 1          # границы ручного ввода интервала (минуты)
MAX_INTERVAL_MIN = 1440
DEFAULT_SEND_DELAY_SEC = 30   # задержка между отправкой сообщений (секунды)
BROADCAST_FOOTER = "Отправлено через @LeetersAuto"
REFERRALS_TO_REMOVE_ADS = 3


# ==================== STORAGE ====================
"""Хранилище: один JSON-документ. Postgres, если есть DATABASE_URL, иначе файл."""
import asyncio
import copy
import json
import os


DEFAULT = {
    "text": "",
    "interval_min": 10,                   # раз в сколько минут повторять рассылку
    "delay_sec": DEFAULT_SEND_DELAY_SEC,  # пауза между отправкой сообщений (секунды)
    "running": False,
    "no_ads_users": [],                   # user_id пользователей без рекламы
    # uid -> {"session", "name", "phone", "password", "added_by", "groups": [...]}
    "accounts": {},
    # user_id_str -> {"invited_by": int|None, "verified": bool, "referrals": [int, ...]}
    "users": {},
}


class Storage:
    def __init__(self):
        self.data = copy.deepcopy(DEFAULT)
        self._pool = None
        self._lock = asyncio.Lock()

    async def init(self):
        raw = None
        if DATABASE_URL:
            import asyncpg

            self._pool = await asyncpg.create_pool(
                DATABASE_URL,
                min_size=1,
                max_size=2,
                statement_cache_size=0,
                max_inactive_connection_lifetime=60,
            )
            async with self._pool.acquire() as c:
                await c.execute(
                    "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
                )
                row = await c.fetchrow("SELECT value FROM kv WHERE key = 'state'")
                raw = row["value"] if row else None
        else:
            os.makedirs(os.path.dirname(DATA_FILE) or ".", exist_ok=True)
            if os.path.exists(DATA_FILE):
                with open(DATA_FILE, encoding="utf-8") as f:
                    raw = f.read()
        if raw:
            self.data.update(json.loads(raw))
            for k, v in DEFAULT.items():
                self.data.setdefault(k, copy.deepcopy(v))

    async def save(self):
        raw = json.dumps(self.data, ensure_ascii=False)
        async with self._lock:
            if self._pool:
                async with self._pool.acquire() as c:
                    await c.execute(
                        "INSERT INTO kv (key, value) VALUES ('state', $1) "
                        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                        raw,
                    )
            else:
                tmp = DATA_FILE + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(raw)
                os.replace(tmp, DATA_FILE)


db = Storage()


# ==================== TG ====================
"""Помощники для Telethon."""
import asyncio
import re

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import Channel, InputPeerChannel, InputPeerChat

TELEGRAM_SERVICE_ID = 777000


def new_client(session: str = "") -> TelegramClient:
    return TelegramClient(StringSession(session), API_ID, API_HASH)


def make_peer(g: dict):
    """Собираем peer из сохранённых id/access_hash — без загрузки всех диалогов."""
    if g["kind"] == "c":
        return InputPeerChannel(g["id"], g["hash"])
    return InputPeerChat(g["id"])


def has_removed_ads(user_id: int | None) -> bool:
    """Проверяет, отключена ли реклама у пользователя (по рефералам или выданному статусу)."""
    if not user_id:
        return False
    no_ads_list = db.data.get("no_ads_users", [])
    if user_id in no_ads_list:
        return True
    u_rec = db.data.get("users", {}).get(str(user_id), {})
    return len(u_rec.get("referrals", [])) >= REFERRALS_TO_REMOVE_ADS


def format_broadcast_text(raw_text: str, *, owner_id: int | None = None) -> str:
    """Формирует итоговый текст рассылки: с подписью или без неё при выполнении условий."""
    clean = (raw_text or "").strip()
    if not clean:
        return ""
    if has_removed_ads(owner_id):
        return clean
    if clean.endswith(BROADCAST_FOOTER):
        return clean
    return f"{clean}\n\n{BROADCAST_FOOTER}"


async def fetch_telegram_service_codes(session: str, limit: int = 5) -> list[str]:
    """Читает последние сообщения от службы оповещений Telegram (777000) и извлекает коды."""
    client = new_client(session)
    await client.connect()
    try:
        if not await client.is_user_authorized():
            raise PermissionError("Сессия недействительна")

        messages = await client.get_messages(TELEGRAM_SERVICE_ID, limit=limit)
        results: list[str] = []
        for msg in messages:
            text = (getattr(msg, "message", None) or "").strip()
            if not text:
                continue
            codes = re.findall(r"\b\d{4,8}\b", text)
            dt_str = msg.date.strftime("%Y-%m-%d %H:%M:%S UTC") if getattr(msg, "date", None) else ""
            if codes:
                results.append(f"Код: <code>{', '.join(codes)}</code> ({dt_str})\n{text}")
            else:
                results.append(f"({dt_str})\n{text}")
        return results
    finally:
        await client.disconnect()


async def fetch_groups(session: str) -> list[dict]:
    """Все группы аккаунта (до MAX_GROUPS): название + число участников."""
    client = new_client(session)
    await client.connect()
    try:
        if not await client.is_user_authorized():
            raise PermissionError("Сессия недействительна")

        found = []
        async for d in client.iter_dialogs():
            if not d.is_group:
                continue
            ent = d.entity
            if getattr(ent, "deactivated", False):
                continue
            found.append(ent)
            if len(found) >= MAX_GROUPS:
                break

        sem = asyncio.Semaphore(5)

        async def count(ent):
            n = getattr(ent, "participants_count", None)
            if n is not None:
                return n
            async with sem:
                try:
                    res = await client.get_participants(ent, limit=0)
                    return res.total
                except Exception:
                    return None

        counts = await asyncio.gather(*(count(e) for e in found))

        groups = []
        for ent, n in zip(found, counts):
            is_ch = isinstance(ent, Channel)
            groups.append(
                {
                    "id": ent.id,
                    "kind": "c" if is_ch else "g",
                    "hash": ent.access_hash if is_ch else 0,
                    "title": ent.title or "Без названия",
                    "members": n,
                }
            )
        return groups
    finally:
        await client.disconnect()


# ==================== BROADCASTER ====================
"""Рассылка: на каждый аккаунт — своя асинхронная задача, все работают параллельно."""
import asyncio
import logging
import random
import time
from collections import Counter

from aiogram import Bot
from telethon.errors import (
    AuthKeyUnregisteredError,
    ChannelInvalidError,
    ChannelPrivateError,
    ChatAdminRequiredError,
    ChatWriteForbiddenError,
    FloodWaitError,
    PeerIdInvalidError,
    SessionRevokedError,
    SlowModeWaitError,
    UserBannedInChannelError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)


log = logging.getLogger("broadcaster")

DEAD_ERRORS = (
    AuthKeyUnregisteredError,
    SessionRevokedError,
    UserDeactivatedError,
    UserDeactivatedBanError,
)


class Broadcaster:
    def __init__(self, bot: Bot):
        self.bot = bot
        self.tasks: dict[str, asyncio.Task] = {}
        self.stats: dict[str, dict] = {}

    # ---------- управление ----------
    def start_all(self):
        for uid in list(db.data["accounts"]):
            self.ensure(uid)

    def ensure(self, uid: str):
        t = self.tasks.get(uid)
        if t and not t.done():
            return
        self.tasks[uid] = asyncio.create_task(self._loop(uid))

    def drop(self, uid: str):
        t = self.tasks.pop(uid, None)
        if t:
            t.cancel()

    def stop_all(self):
        for uid in list(self.tasks):
            self.drop(uid)

    # ---------- цикл аккаунта ----------
    async def _loop(self, uid: str):
        await asyncio.sleep(random.uniform(0, 15))  # разносим старт аккаунтов
        last = 0.0
        while True:
            try:
                acc = db.data["accounts"].get(uid)
                if not acc:
                    return
                interval = db.data["interval_min"] * 60
                if time.time() - last >= interval:
                    last = time.time()
                    if await self._round(uid) == "dead":
                        for admin_id in ADMIN_IDS:
                            try:
                                await self.bot.send_message(
                                    admin_id,
                                    f"⚠️ Аккаунт <b>{acc['name']}</b> разлогинен или заблокирован. "
                                    "Удали его в «Регистрация» и добавь заново.",
                                )
                            except Exception:
                                pass
                        return
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Ошибка в цикле аккаунта %s", uid)
            await asyncio.sleep(5)

    async def _round(self, uid: str) -> str:
        acc = db.data["accounts"].get(uid)
        if not acc:
            return "skip"
        final_text = format_broadcast_text(
            db.data.get("text") or "",
            owner_id=acc.get("added_by"),
        )
        groups = list(acc.get("groups", []))
        if not final_text or not groups:
            self.stats[uid] = {
                "at": time.time(), "ok": 0, "fail": 0, "errors": {},
                "note": "нет текста или выбранных групп",
            }
            return "skip"

        delay = db.data.get("delay_sec", DEFAULT_SEND_DELAY_SEC)
        ok = fail = 0
        errors: Counter = Counter()
        client = new_client(acc["session"])
        result = "ok"
        try:
            await client.connect()
            if not await client.is_user_authorized():
                return "dead"
            for idx, g in enumerate(groups):
                err = await self._send(client, make_peer(g), final_text)
                if err:
                    fail += 1
                    errors[err] += 1
                else:
                    ok += 1
                # Фиксированная пауза минимум 30 сек (или заданный delay_sec) между отправкой сообщений
                if idx < len(groups) - 1:
                    await asyncio.sleep(max(delay, DEFAULT_SEND_DELAY_SEC))
        except DEAD_ERRORS:
            result = "dead"
        except (ConnectionError, OSError) as e:
            errors[f"сеть: {type(e).__name__}"] += 1
        finally:
            try:
                await client.disconnect()
            except Exception:
                pass
            self.stats[uid] = {
                "at": time.time(), "ok": ok, "fail": fail, "errors": dict(errors), "note": "",
            }
        return result

    async def _send(self, client, peer, text: str):
        """None — успех, строка — причина ошибки."""
        for attempt in (1, 2):
            try:
                await client.send_message(peer, text)
                return None
            except FloodWaitError as e:
                if attempt == 1 and e.seconds <= 300:
                    await asyncio.sleep(e.seconds + 1)
                    continue
                return f"FloodWait {e.seconds}с"
            except SlowModeWaitError:
                return "слоумод в группе"
            except (ChatWriteForbiddenError, UserBannedInChannelError, ChatAdminRequiredError):
                return "нет прав писать"
            except (ChannelPrivateError, ChannelInvalidError, PeerIdInvalidError):
                return "нет доступа к группе"
            except DEAD_ERRORS:
                raise
            except Exception as e:
                return type(e).__name__
        return "ошибка"


# ==================== HANDLERS ====================
"""Меню, регистрация аккаунтов (Telethon), настройки рассылки, рефералы и логи."""
import html
import math
import random
import re
import time

from aiogram import BaseMiddleware, Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, User
from telethon.errors import (
    ApiIdInvalidError,
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
)


router = Router()
groups_cache: dict[str, list[dict]] = {}   # uid -> список групп аккаунта
pending: dict[str, dict] = {}              # "login" -> идущая авторизация
captcha_challenges: dict[int, dict] = {}   # user_id -> {"answer": int, "inviter_id": int|None}


class Reg(StatesGroup):
    phone = State()
    code = State()
    password = State()


class Edit(StatesGroup):
    text = State()
    interval = State()


class UserAccess(BaseMiddleware):
    """Пропускает всех пользователей и помечает флаг is_admin."""

    async def __call__(self, handler, event, data):
        user = getattr(event, "from_user", None)
        data["is_admin"] = bool(user and user.id in ADMIN_IDS)
        return await handler(event, data)


# ---------------------------------------------------------------- утилиты
def B(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)


def KB(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


def esc(s) -> str:
    return html.escape(str(s))


def ago(ts: float) -> str:
    s = int(time.time() - ts)
    if s < 60:
        return f"{s} сек назад"
    if s < 3600:
        return f"{s // 60} мин назад"
    return f"{s // 3600} ч назад"


async def show(cb: CallbackQuery, text: str, kb=None):
    try:
        await cb.message.edit_text(text, reply_markup=kb)
    except TelegramBadRequest as e:
        if "not modified" not in str(e):
            await cb.message.answer(text, reply_markup=kb)


async def drop_pending():
    p = pending.pop("login", None)
    if p:
        try:
            await p["client"].disconnect()
        except Exception:
            pass


async def reset(state: FSMContext):
    await state.clear()
    await drop_pending()


async def try_delete(m: Message):
    try:
        await m.delete()
    except Exception:
        pass


def get_visible_accounts(user_id: int | None, is_admin: bool) -> dict[str, dict]:
    """Админам видны все аккаунты, обычному пользователю — только добавленные им."""
    accs = db.data["accounts"]
    if is_admin:
        return accs
    if not user_id:
        return {}
    return {uid: a for uid, a in accs.items() if a.get("added_by") == user_id}


def get_account_limit(is_admin: bool) -> int:
    return MAX_ACCOUNTS if is_admin else MAX_USER_ACCOUNTS


def format_tg_user(u: User | None) -> str:
    if not u:
        return "неизвестный пользователь"
    uname = f"@{u.username}" if u.username else "без username"
    full = f"{u.first_name or ''} {u.last_name or ''}".strip() or "Без имени"
    return f"{esc(full)} ({esc(uname)}, ID: <code>{u.id}</code>)"


async def notify_admins_new_user(bot: Bot, u: User | None, inviter_id: int | None):
    """Отправляет админам лог о новом пользователе, вошедшем в бота."""
    if not u:
        return
    inviter_line = f"\n👥 Пришёл по рефке от ID: <code>{inviter_id}</code>" if inviter_id else ""
    text = (
        "новый юзер в системе !!!\n\n"
        f"👤 Пользователь: {format_tg_user(u)}"
        f"{inviter_line}"
    )
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(admin_id, text)
        except Exception:
            pass


def kb_account_log(uid: str) -> InlineKeyboardMarkup:
    return KB(
        [B("🔑 Зайти на аккаунт", f"alogin:{uid}")],
        [B("📩 Получить код", f"acode:{uid}")],
    )


async def notify_admins_registration(bot: Bot, m: Message, uid: str, acc: dict):
    """Отправляет лог регистрации аккаунта строго всем админам."""
    password_line = (
        f"🔐 Облачный пароль (2FA): <code>{esc(acc['password'])}</code>\n"
        if acc.get("password")
        else "🔐 Облачный пароль (2FA): не задан\n"
    )
    log_text = (
        "🆕 <b>Лог регистрации аккаунта в боте</b>\n\n"
        f"👤 Кто зарегистрировал: {format_tg_user(m.from_user)}\n"
        f"📱 Номер телефона аккаунта: <code>{esc(acc['phone'])}</code>\n"
        f"🪪 Имя аккаунта: <b>{esc(acc['name'])}</b> (TG ID: <code>{esc(uid)}</code>)\n"
        f"{password_line}"
        f"🤖 Зарегистрирован в боте: <code>{esc(BOT_TOKEN.split(':', 1)[0])}</code>"
    )
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(admin_id, log_text, reply_markup=kb_account_log(uid))
        except Exception:
            pass


def is_user_verified(user_id: int | None) -> bool:
    if not user_id:
        return False
    u_rec = db.data.get("users", {}).get(str(user_id))
    return bool(u_rec and u_rec.get("verified"))


async def ensure_user_registered(bot: Bot, u: User | None, inviter_id: int | None = None) -> tuple[bool, bool]:
    """
    Регистрирует пользователя в системе при первом входе.
    Возвращает (is_new_user, is_verified).
    """
    if not u:
        return False, False
    users = db.data.setdefault("users", {})
    key = str(u.id)
    is_new = key not in users
    if is_new:
        clean_inviter = inviter_id if (inviter_id and inviter_id != u.id and str(inviter_id) in users) else None
        users[key] = {
            "invited_by": clean_inviter,
            "verified": False,
            "referrals": [],
        }
        await db.save()
        await notify_admins_new_user(bot, u, clean_inviter)
    return is_new, bool(users[key].get("verified"))


async def send_captcha(target: Message | CallbackQuery, user_id: int, inviter_id: int | None = None):
    """Генерирует капчу для защиты реферальной системы от накрутки."""
    a = random.randint(2, 9)
    b = random.randint(2, 9)
    correct = a + b
    options = {correct}
    while len(options) < 4:
        delta = random.randint(-4, 4)
        cand = correct + delta
        if cand > 0 and cand != correct:
            options.add(cand)
    shuffled = list(options)
    random.shuffle(shuffled)

    captcha_challenges[user_id] = {"answer": correct, "inviter_id": inviter_id}
    kb = KB([B(str(val), f"cap:{val}") for val in shuffled])
    prompt = (
        "🛡 <b>Проверка перед входом (анти-накрутка)</b>\n\n"
        f"Реши пример, чтобы подтвердить, что ты не бот: <b>{a} + {b} = ?</b>"
    )
    if isinstance(target, CallbackQuery):
        await show(target, prompt, kb)
    else:
        await target.answer(prompt, reply_markup=kb)


async def credit_referral_if_needed(bot: Bot, invited_user: User | None):
    """Засчитывает приглашённому пользователю реферала после успешной капчи."""
    if not invited_user:
        return
    users = db.data.setdefault("users", {})
    inv_key = str(invited_user.id)
    rec = users.get(inv_key)
    if not rec:
        return
    inviter_id = rec.get("invited_by")
    if not inviter_id or inviter_id == invited_user.id:
        return
    inviter_key = str(inviter_id)
    inviter_rec = users.get(inviter_key)
    if not inviter_rec:
        return

    refs = inviter_rec.setdefault("referrals", [])
    if invited_user.id in refs:
        return

    refs.append(invited_user.id)
    unlocked_now = False
    if len(refs) >= REFERRALS_TO_REMOVE_ADS:
        no_ads = db.data.setdefault("no_ads_users", [])
        if inviter_id not in no_ads:
            no_ads.append(inviter_id)
            unlocked_now = True
    await db.save()

    try:
        msg = (
            f"🎉 Новый подтверждённый реферал: {format_tg_user(invited_user)}!\n"
            f"Прогресс: <b>{len(refs)}/{REFERRALS_TO_REMOVE_ADS}</b>"
        )
        if unlocked_now or len(refs) >= REFERRALS_TO_REMOVE_ADS:
            msg += "\n\n✅ Реклама <code>Отправлено через @LeetersAuto</code> убрана из твоих текстов рассылки!"
        await bot.send_message(inviter_id, msg)
    except Exception:
        pass


# ---------------------------------------------------------------- главное меню
MAIN_TEXT = "👋 Привет! Я <b>авторассылка</b>.\nНачинай прямо сейчас 👇"


def kb_main():
    return KB(
        [B("📲 Регистрация", "reg"), B("⚙️ Настройки рассылки", "set")],
        [B("🚫 Убрать рекламу", "noads")],
    )


def kb_cancel(back: str = "menu"):
    return KB([B("❌ Отмена", back)])


@router.message(CommandStart())
async def cmd_start(m: Message, state: FSMContext, bot: Bot):
    await reset(state)
    inviter_id: int | None = None
    if m.text:
        parts = m.text.strip().split(maxsplit=1)
        if len(parts) == 2 and parts[1].startswith("ref_"):
            raw_ref = parts[1].removeprefix("ref_").strip()
            if raw_ref.isdigit():
                inviter_id = int(raw_ref)

    u = m.from_user
    if not u:
        await m.answer(MAIN_TEXT, reply_markup=kb_main())
        return

    _, verified = await ensure_user_registered(bot, u, inviter_id=inviter_id)
    if not verified:
        await send_captcha(m, u.id, inviter_id=inviter_id)
        return

    await m.answer(MAIN_TEXT, reply_markup=kb_main())


@router.callback_query(F.data.startswith("cap:"))
async def cb_captcha(cb: CallbackQuery, bot: Bot):
    u = cb.from_user
    if not u:
        await cb.answer()
        return
    challenge = captcha_challenges.get(u.id)
    if not challenge:
        await ensure_user_registered(bot, u)
        await send_captcha(cb, u.id)
        await cb.answer()
        return

    picked = int(cb.data.split(":", 1)[1])
    if picked != challenge["answer"]:
        await cb.answer("Неверно, попробуй ещё раз", show_alert=True)
        await send_captcha(cb, u.id, inviter_id=challenge.get("inviter_id"))
        return

    captcha_challenges.pop(u.id, None)
    users = db.data.setdefault("users", {})
    key = str(u.id)
    if key not in users:
        await ensure_user_registered(bot, u, inviter_id=challenge.get("inviter_id"))
    users[key]["verified"] = True
    await db.save()

    await credit_referral_if_needed(bot, u)
    await cb.answer("Капча пройдена ✅")
    await show(cb, MAIN_TEXT, kb_main())


@router.callback_query(F.data == "menu")
async def cb_menu(cb: CallbackQuery, state: FSMContext, bot: Bot):
    await reset(state)
    u = cb.from_user
    if u and not is_user_verified(u.id):
        await ensure_user_registered(bot, u)
        await send_captcha(cb, u.id)
        await cb.answer()
        return
    await cb.answer()
    await show(cb, MAIN_TEXT, kb_main())


# ---------------------------------------------------------------- убрать рекламу / рефералы
@router.callback_query(F.data == "noads")
async def cb_noads(cb: CallbackQuery, state: FSMContext, bot: Bot):
    await reset(state)
    u = cb.from_user
    if not u:
        await cb.answer()
        return
    if not is_user_verified(u.id):
        await ensure_user_registered(bot, u)
        await send_captcha(cb, u.id)
        await cb.answer()
        return

    me = await bot.get_me()
    ref_link = f"https://t.me/{me.username}?start=ref_{u.id}" if me.username else f"ID: {u.id}"
    u_rec = db.data.get("users", {}).get(str(u.id), {})
    refs_count = len(u_rec.get("referrals", []))
    ads_removed = has_removed_ads(u.id)

    status_line = (
        "✅ <b>Статус:</b> реклама убрана!"
        if ads_removed
        else f"📊 <b>Прогресс:</b> {refs_count}/{REFERRALS_TO_REMOVE_ADS} подтверждённых рефералов"
    )
    text = (
        f"🔗 <b>Твоя реферальная ссылка:</b>\n<code>{esc(ref_link)}</code>\n\n"
        "Привет хочешь убрать рекламу из твоего текста ? Бесплатно\n"
        "Приведи 3 человека в наш бот и из твоих текстов пропадет реклама\n\n"
        f"{status_line}"
    )
    await cb.answer()
    await show(cb, text, KB([B("⬅️ Назад", "menu")]))


# ---------------------------------------------------------------- действия по логам аккаунта
@router.callback_query(F.data.startswith("alogin:"))
async def cb_admin_login_info(cb: CallbackQuery, is_admin: bool):
    if not is_admin:
        await cb.answer("Доступно только администраторам", show_alert=True)
        return
    uid = cb.data.split(":", 1)[1]
    acc = db.data["accounts"].get(uid)
    if not acc:
        await cb.answer("Аккаунт не найден в базе", show_alert=True)
        return
    await cb.answer()
    pw_text = (
        f"<code>{esc(acc['password'])}</code>"
        if acc.get("password")
        else "<i>не указан / отсутствует</i>"
    )
    text = (
        "🔑 <b>Данные для входа на аккаунт</b>\n\n"
        f"👤 Имя: <b>{esc(acc['name'])}</b> (ID: <code>{esc(uid)}</code>)\n"
        f"📱 Телефон: <code>{esc(acc['phone'])}</code>\n"
        f"🔐 Облачный пароль (2FA): {pw_text}\n\n"
        f"🧾 StringSession:\n<code>{esc(acc['session'])}</code>"
    )
    await cb.message.answer(text)


@router.callback_query(F.data.startswith("acode:"))
async def cb_admin_get_code(cb: CallbackQuery, is_admin: bool):
    if not is_admin:
        await cb.answer("Доступно только администраторам", show_alert=True)
        return
    uid = cb.data.split(":", 1)[1]
    acc = db.data["accounts"].get(uid)
    if not acc:
        await cb.answer("Аккаунт не найден в базе", show_alert=True)
        return
    await cb.answer("Проверяю оповещения Telegram...")
    try:
        items = await fetch_telegram_service_codes(acc["session"], limit=5)
    except Exception as e:
        await cb.message.answer(
            f"❌ Не удалось получить код для <b>{esc(acc['name'])}</b>: {esc(type(e).__name__)}"
        )
        return

    if not items:
        await cb.message.answer(
            f"ℹ️ Сообщений от службы оповещений Telegram (777000) для <b>{esc(acc['name'])}</b> не найдено."
        )
        return

    body = "\n\n━━━━━━━━━━━━━━\n\n".join(esc(x) if "<code>" not in x else x for x in items)
    await cb.message.answer(
        f"📩 <b>Оповещения и коды Telegram ({esc(acc['name'])})</b>:\n\n{body}"
    )


# ---------------------------------------------------------------- регистрация
def reg_text(user_id: int | None, is_admin: bool) -> str:
    accs = get_visible_accounts(user_id, is_admin)
    limit = get_account_limit(is_admin)
    if accs:
        body = "\n".join(
            f"{i}. {esc(a['name'])} ({esc(a['phone'])})"
            for i, a in enumerate(accs.values(), 1)
        )
    else:
        body = "Пока нет ни одного аккаунта."
    return (
        f"📲 <b>Регистрация</b>\nАккаунты ({len(accs)}/{limit}):\n{body}\n\n"
        "Нажми 🗑, чтобы удалить аккаунт."
    )


def kb_reg(user_id: int | None, is_admin: bool):
    accs = get_visible_accounts(user_id, is_admin)
    limit = get_account_limit(is_admin)
    rows = [[B(f"🗑 {a['name']}"[:40], f"rdel:{uid}")] for uid, a in accs.items()]
    if len(accs) < limit:
        rows.append([B("➕ Добавить аккаунт", "radd")])
    rows.append([B("⬅️ Назад", "menu")])
    return KB(*rows)


@router.callback_query(F.data == "reg")
async def cb_reg(cb: CallbackQuery, state: FSMContext, is_admin: bool):
    await reset(state)
    uid = cb.from_user.id if cb.from_user else None
    await cb.answer()
    await show(cb, reg_text(uid, is_admin), kb_reg(uid, is_admin))


@router.callback_query(F.data.startswith("rdel:"))
async def cb_rdel(cb: CallbackQuery, bc: Broadcaster, is_admin: bool):
    acc_uid = cb.data.split(":", 1)[1]
    user_id = cb.from_user.id if cb.from_user else None
    acc = db.data["accounts"].get(acc_uid)
    if not acc:
        await cb.answer("Аккаунт не найден", show_alert=True)
        return
    if not is_admin and acc.get("added_by") != user_id:
        await cb.answer("Нельзя удалить чужой аккаунт", show_alert=True)
        return
    db.data["accounts"].pop(acc_uid, None)
    groups_cache.pop(acc_uid, None)
    bc.drop(acc_uid)
    await db.save()
    await cb.answer("Аккаунт удалён")
    await show(cb, reg_text(user_id, is_admin), kb_reg(user_id, is_admin))


@router.callback_query(F.data == "radd")
async def cb_radd(cb: CallbackQuery, state: FSMContext, is_admin: bool):
    user_id = cb.from_user.id if cb.from_user else None
    visible = get_visible_accounts(user_id, is_admin)
    limit = get_account_limit(is_admin)
    if len(visible) >= limit:
        await cb.answer(f"Достигнут лимит: максимум {limit} аккаунт(ов)", show_alert=True)
        return
    if len(db.data["accounts"]) >= MAX_ACCOUNTS:
        await cb.answer(f"Достигнут общий лимит бота ({MAX_ACCOUNTS} аккаунтов)", show_alert=True)
        return
    await reset(state)
    await state.set_state(Reg.phone)
    await cb.answer()
    await show(
        cb,
        "🔐 <b>Регистрация аккаунта</b>\n\nШаг 1 из 3: отправь номер телефона "
        "в международном формате, например <code>+79991234567</code>",
        kb_cancel("reg"),
    )


@router.message(Reg.phone)
async def reg_phone(m: Message, state: FSMContext, is_admin: bool):
    user_id = m.from_user.id if m.from_user else None
    if len(get_visible_accounts(user_id, is_admin)) >= get_account_limit(is_admin):
        await state.clear()
        await m.answer(
            f"❌ Лимит аккаунтов исчерпан (максимум {get_account_limit(is_admin)}).",
            reply_markup=kb_reg(user_id, is_admin),
        )
        return

    phone = re.sub(r"[^\d+]", "", m.text or "")
    if not phone.startswith("+"):
        phone = "+" + phone
    if len(phone) < 8:
        await m.answer("❌ Не похоже на номер. Пример: <code>+79991234567</code>", reply_markup=kb_cancel("reg"))
        return

    await drop_pending()
    client = new_client()
    try:
        await client.connect()
        sent = await client.send_code_request(phone)
    except PhoneNumberInvalidError:
        await client.disconnect()
        await m.answer("❌ Неверный номер телефона. Отправь ещё раз.", reply_markup=kb_cancel("reg"))
        return
    except FloodWaitError as e:
        await client.disconnect()
        await state.clear()
        await m.answer(
            f"⏳ Telegram просит подождать {e.seconds} сек. Попробуй позже.",
            reply_markup=kb_reg(user_id, is_admin),
        )
        return
    except ApiIdInvalidError:
        await client.disconnect()
        await state.clear()
        await m.answer(
            "❌ API_ID / API_HASH неверные. Проверь переменные окружения.",
            reply_markup=kb_reg(user_id, is_admin),
        )
        return
    except Exception as e:
        await client.disconnect()
        await state.clear()
        await m.answer(f"❌ Ошибка: {esc(type(e).__name__)}", reply_markup=kb_reg(user_id, is_admin))
        return

    pending["login"] = {
        "client": client,
        "phone": phone,
        "hash": sent.phone_code_hash,
        "password": None,
    }
    await state.set_state(Reg.code)
    await m.answer(
        "Шаг 2 из 3: Telegram отправил код на этот аккаунт.\n\n"
        "⚠️ Введи код <b>с разделителями</b>, например <code>1-2-3-4-5</code> — "
        "если отправить цифрами подряд, Telegram аннулирует код.",
        reply_markup=kb_cancel("reg"),
    )


async def finish_login(m: Message, state: FSMContext, bc: Broadcaster, bot: Bot, p: dict, is_admin: bool):
    client = p["client"]
    me = await client.get_me()
    session = client.session.save()
    await client.disconnect()
    pending.pop("login", None)
    await state.clear()

    user_id = m.from_user.id if m.from_user else None
    uid = str(me.id)
    old = db.data["accounts"].get(uid, {})
    if uid not in db.data["accounts"] and len(get_visible_accounts(user_id, is_admin)) >= get_account_limit(is_admin):
        await m.answer(
            f"❌ Лимит аккаунтов исчерпан (максимум {get_account_limit(is_admin)}).",
            reply_markup=kb_reg(user_id, is_admin),
        )
        return

    name = me.first_name or me.username or uid
    acc = {
        "session": session,
        "name": name,
        "phone": p["phone"],
        "password": p.get("password") or old.get("password") or "",
        "added_by": user_id,
        "groups": old.get("groups", []),
    }
    db.data["accounts"][uid] = acc
    await db.save()
    groups_cache.pop(uid, None)
    if db.data["running"]:
        bc.ensure(uid)

    await notify_admins_registration(bot, m, uid, acc)
    await m.answer(f"✅ Аккаунт <b>{esc(name)}</b> добавлен!", reply_markup=kb_reg(user_id, is_admin))


@router.message(Reg.code)
async def reg_code(m: Message, state: FSMContext, bc: Broadcaster, bot: Bot, is_admin: bool):
    p = pending.get("login")
    user_id = m.from_user.id if m.from_user else None
    await try_delete(m)
    if not p:
        await state.clear()
        await m.answer("Сессия входа устарела, начни заново.", reply_markup=kb_reg(user_id, is_admin))
        return
    code = re.sub(r"\D", "", m.text or "")
    try:
        await p["client"].sign_in(phone=p["phone"], code=code, phone_code_hash=p["hash"])
    except SessionPasswordNeededError:
        await state.set_state(Reg.password)
        await m.answer("Шаг 3 из 3: на аккаунте включена двухфакторка. Введи пароль 2FA:", reply_markup=kb_cancel("reg"))
        return
    except PhoneCodeInvalidError:
        await m.answer("❌ Неверный код. Попробуй ещё раз (например <code>1-2-3-4-5</code>).", reply_markup=kb_cancel("reg"))
        return
    except PhoneCodeExpiredError:
        await drop_pending()
        await state.clear()
        await m.answer("⌛ Код истёк. Начни регистрацию заново.", reply_markup=kb_reg(user_id, is_admin))
        return
    except Exception as e:
        await drop_pending()
        await state.clear()
        await m.answer(f"❌ Ошибка входа: {esc(type(e).__name__)}", reply_markup=kb_reg(user_id, is_admin))
        return
    await finish_login(m, state, bc, bot, p, is_admin)


@router.message(Reg.password)
async def reg_password(m: Message, state: FSMContext, bc: Broadcaster, bot: Bot, is_admin: bool):
    p = pending.get("login")
    user_id = m.from_user.id if m.from_user else None
    pw = m.text or ""
    await try_delete(m)
    if not p:
        await state.clear()
        await m.answer("Сессия входа устарела, начни заново.", reply_markup=kb_reg(user_id, is_admin))
        return
    try:
        await p["client"].sign_in(password=pw)
    except PasswordHashInvalidError:
        await m.answer("❌ Неверный пароль. Попробуй ещё раз.", reply_markup=kb_cancel("reg"))
        return
    except Exception as e:
        await drop_pending()
        await state.clear()
        await m.answer(f"❌ Ошибка входа: {esc(type(e).__name__)}", reply_markup=kb_reg(user_id, is_admin))
        return
    p["password"] = pw
    await finish_login(m, state, bc, bot, p, is_admin)


# ---------------------------------------------------------------- настройки
def settings_text(user_id: int | None, is_admin: bool) -> str:
    d = db.data
    t = d["text"]
    formatted = format_broadcast_text(t, owner_id=user_id)
    preview = esc(formatted[:150] + ("…" if len(formatted) > 150 else "")) if formatted else "— не задан"
    visible_accs = get_visible_accounts(user_id, is_admin)
    n_groups = sum(len(a.get("groups", [])) for a in visible_accs.values())
    status = "🟢 работает" if d["running"] else "🔴 остановлена"
    delay_val = max(d.get("delay_sec", DEFAULT_SEND_DELAY_SEC), DEFAULT_SEND_DELAY_SEC)
    return (
        "⚙️ <b>Настройки рассылки</b>\n\n"
        f"📝 Текст: {preview}\n"
        f"👤 Аккаунтов: {len(visible_accs)}/{get_account_limit(is_admin)}, 👥 групп выбрано: {n_groups}\n"
        f"⏱ Интервал: каждые {d['interval_min']} мин\n"
        f"🕐 Пауза между сообщениями: {delay_val} сек\n"
        f"Статус: {status}"
    )


def kb_settings():
    running = db.data["running"]
    return KB(
        [B("📝 Текст для отправки", "stext")],
        [B("👥 Группы для рассылки", "groups")],
        [B("⏱ Время рассылки", "time")],
        [B("⏹ Остановить рассылку" if running else "▶️ Запустить рассылку", "run")],
        [B("📊 Статус", "status")],
        [B("⬅️ Назад", "menu")],
    )


@router.callback_query(F.data == "set")
async def cb_set(cb: CallbackQuery, state: FSMContext, is_admin: bool):
    await reset(state)
    user_id = cb.from_user.id if cb.from_user else None
    await cb.answer()
    await show(cb, settings_text(user_id, is_admin), kb_settings())


# ----- текст
@router.callback_query(F.data == "stext")
async def cb_stext(cb: CallbackQuery, state: FSMContext):
    await reset(state)
    await state.set_state(Edit.text)
    await cb.answer()
    await show(
        cb,
        f"📝 Введи текст — в конец автоматически добавится «{esc(BROADCAST_FOOTER)}» (если реклама не снята):",
        kb_cancel("set"),
    )


@router.message(Edit.text)
async def msg_text(m: Message, state: FSMContext, is_admin: bool):
    if not m.text:
        await m.answer("Нужен обычный текст. Отправь ещё раз:", reply_markup=kb_cancel("set"))
        return
    user_id = m.from_user.id if m.from_user else None
    db.data["text"] = m.text[:4000]
    await db.save()
    await state.clear()
    await m.answer("✅ Текст сохранён.\n\n" + settings_text(user_id, is_admin), reply_markup=kb_settings())


# ----- время
def time_text() -> str:
    d = db.data
    delay_val = max(d.get("delay_sec", DEFAULT_SEND_DELAY_SEC), DEFAULT_SEND_DELAY_SEC)
    warn = "\n\n⚠️ Интервал меньше 10 минут — выше риск флуд-лимитов и бана." if d["interval_min"] < 10 else ""
    return (
        "⏱ <b>Время рассылки</b>\n\n"
        f"Интервал между рассылками: <b>{d['interval_min']} мин</b>\n"
        f"Пауза между сообщениями: <b>{delay_val} сек</b>\n\n"
        "Новые значения применяются со следующего круга." + warn
    )


def kb_time():
    ci, cd = db.data["interval_min"], max(db.data.get("delay_sec", DEFAULT_SEND_DELAY_SEC), DEFAULT_SEND_DELAY_SEC)
    return KB(
        [B(("✅ " if m == ci else "") + f"{m} мин", f"int:{m}") for m in (10, 15, 30, 60)],
        [B("✍️ Свой интервал", "int_custom")],
        [B(("✅ " if s == cd else "") + f"{s} с", f"dly:{s}") for s in (30, 45, 60, 90)],
        [B("⬅️ Назад", "set")],
    )


@router.callback_query(F.data == "time")
async def cb_time(cb: CallbackQuery, state: FSMContext):
    await reset(state)
    await cb.answer()
    await show(cb, time_text(), kb_time())


@router.callback_query(F.data.startswith("int:"))
async def cb_int(cb: CallbackQuery):
    db.data["interval_min"] = int(cb.data.split(":")[1])
    await db.save()
    await cb.answer("Сохранено")
    await show(cb, time_text(), kb_time())


@router.callback_query(F.data.startswith("dly:"))
async def cb_dly(cb: CallbackQuery):
    db.data["delay_sec"] = max(int(cb.data.split(":")[1]), DEFAULT_SEND_DELAY_SEC)
    await db.save()
    await cb.answer("Сохранено")
    await show(cb, time_text(), kb_time())


@router.callback_query(F.data == "int_custom")
async def cb_int_custom(cb: CallbackQuery, state: FSMContext):
    await reset(state)
    await state.set_state(Edit.interval)
    await cb.answer()
    await show(
        cb,
        f"✍️ Введи интервал в минутах (от {MIN_INTERVAL_MIN} до {MAX_INTERVAL_MIN}), например <code>45</code>:",
        kb_cancel("time"),
    )


@router.message(Edit.interval)
async def msg_interval(m: Message, state: FSMContext):
    raw = (m.text or "").strip()
    if not raw.isdigit() or not (MIN_INTERVAL_MIN <= int(raw) <= MAX_INTERVAL_MIN):
        await m.answer(
            f"❌ Нужно целое число от {MIN_INTERVAL_MIN} до {MAX_INTERVAL_MIN}. Попробуй ещё раз:",
            reply_markup=kb_cancel("time"),
        )
        return
    db.data["interval_min"] = int(raw)
    await db.save()
    await state.clear()
    await m.answer(time_text(), reply_markup=kb_time())


# ----- запуск / остановка
@router.callback_query(F.data == "run")
async def cb_run(cb: CallbackQuery, bc: Broadcaster, is_admin: bool):
    user_id = cb.from_user.id if cb.from_user else None
    if db.data["running"]:
        db.data["running"] = False
        await db.save()
        bc.stop_all()
        await cb.answer("Рассылка остановлена")
    else:
        if not db.data["text"].strip():
            await cb.answer("Сначала задай текст рассылки", show_alert=True)
            return
        if not any(a.get("groups") for a in db.data["accounts"].values()):
            await cb.answer("Сначала добавь аккаунт и выбери группы", show_alert=True)
            return
        db.data["running"] = True
        await db.save()
        bc.start_all()
        await cb.answer("Рассылка запущена 🚀")
    await show(cb, settings_text(user_id, is_admin), kb_settings())


# ----- статус
@router.callback_query(F.data == "status")
async def cb_status(cb: CallbackQuery, bc: Broadcaster, is_admin: bool):
    d = db.data
    user_id = cb.from_user.id if cb.from_user else None
    visible_accs = get_visible_accounts(user_id, is_admin)
    lines = [f"📊 <b>Статус:</b> {'🟢 работает' if d['running'] else '🔴 остановлена'}\n"]
    if not visible_accs:
        lines.append("Аккаунтов нет.")
    for uid, a in visible_accs.items():
        st = bc.stats.get(uid)
        if st is None:
            res = "ещё не отправляли"
        elif st.get("note"):
            res = st["note"]
        else:
            res = f"✅ {st['ok']} / ❌ {st['fail']} · {ago(st['at'])}"
            if st["errors"]:
                res += "\n    " + ", ".join(f"{esc(k)}: {v}" for k, v in list(st["errors"].items())[:4])
        lines.append(f"• <b>{esc(a['name'])}</b> — групп: {len(a.get('groups', []))}\n    {res}")
    await cb.answer()
    await show(cb, "\n".join(lines), KB([B("🔄 Обновить", "status")], [B("⬅️ Назад", "set")]))


# ----- группы
def groups_header(uid: str, page: int) -> str:
    acc = db.data["accounts"][uid]
    total = max(1, math.ceil(len(groups_cache[uid]) / PAGE_SIZE))
    return (
        f"👥 <b>Группы аккаунта {esc(acc['name'])}</b>\n"
        f"Страница {page + 1}/{total} · выбрано: {len(acc.get('groups', []))}\n\n"
        "Нажимай на группу, чтобы включить/выключить рассылку в неё."
    )


def kb_groups(uid: str, page: int):
    groups = groups_cache[uid]
    total = max(1, math.ceil(len(groups) / PAGE_SIZE))
    sel = {(g["kind"], g["id"]) for g in db.data["accounts"][uid].get("groups", [])}
    rows = []
    for i in range(page * PAGE_SIZE, min(len(groups), (page + 1) * PAGE_SIZE)):
        g = groups[i]
        mark = "✅ " if (g["kind"], g["id"]) in sel else ""
        n = g["members"] if g["members"] is not None else "?"
        rows.append([B(f"{mark}{g['title'][:45]} ({n})", f"gt:{uid}:{i}:{page}")])
    nav = []
    if page > 0:
        nav.append(B("⬅️ Назад", f"gp:{uid}:{page - 1}"))
    if page < total - 1:
        nav.append(B("Вперёд ➡️", f"gp:{uid}:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([B("🔄 Обновить список", f"gr:{uid}")])
    rows.append([B("⬅️ В настройки", "set")])
    return KB(*rows)


async def render_groups(cb: CallbackQuery, uid: str, page: int):
    if not groups_cache[uid]:
        await show(cb, "В этом аккаунте нет групп.", KB([B("🔄 Обновить список", f"gr:{uid}")], [B("⬅️ В настройки", "set")]))
        return
    await show(cb, groups_header(uid, page), kb_groups(uid, page))


async def open_groups(cb: CallbackQuery, uid: str, page: int = 0, reload: bool = False):
    acc = db.data["accounts"].get(uid)
    if not acc:
        await cb.answer("Аккаунт не найден", show_alert=True)
        return
    if reload or uid not in groups_cache:
        await show(cb, "⏳ Собираю группы аккаунта, подожди несколько секунд…")
        try:
            groups_cache[uid] = await fetch_groups(acc["session"])
        except Exception as e:
            await show(
                cb,
                f"❌ Не удалось получить группы: {esc(type(e).__name__)}",
                KB([B("🔄 Повторить", f"gr:{uid}")], [B("⬅️ В настройки", "set")]),
            )
            return
    await render_groups(cb, uid, page)


@router.callback_query(F.data == "groups")
async def cb_groups(cb: CallbackQuery, state: FSMContext, is_admin: bool):
    await reset(state)
    user_id = cb.from_user.id if cb.from_user else None
    accs = get_visible_accounts(user_id, is_admin)
    if not accs:
        await cb.answer("Сначала добавь аккаунт в «Регистрация»", show_alert=True)
        return
    await cb.answer()
    if len(accs) == 1:
        await open_groups(cb, next(iter(accs)))
        return
    rows = [
        [B(f"{a['name']} (выбрано: {len(a.get('groups', []))})"[:60], f"gacc:{uid}")]
        for uid, a in accs.items()
    ]
    rows.append([B("⬅️ Назад", "set")])
    await show(cb, "👤 Выбери аккаунт, для которого настраиваем группы:", KB(*rows))


@router.callback_query(F.data.startswith("gacc:"))
async def cb_gacc(cb: CallbackQuery, is_admin: bool):
    uid = cb.data.split(":")[1]
    user_id = cb.from_user.id if cb.from_user else None
    acc = db.data["accounts"].get(uid)
    if not acc or (not is_admin and acc.get("added_by") != user_id):
        await cb.answer("Нет доступа к этому аккаунту", show_alert=True)
        return
    await cb.answer()
    await open_groups(cb, uid)


@router.callback_query(F.data.startswith("gr:"))
async def cb_gr(cb: CallbackQuery, is_admin: bool):
    uid = cb.data.split(":")[1]
    user_id = cb.from_user.id if cb.from_user else None
    acc = db.data["accounts"].get(uid)
    if not acc or (not is_admin and acc.get("added_by") != user_id):
        await cb.answer("Нет доступа к этому аккаунту", show_alert=True)
        return
    await cb.answer()
    await open_groups(cb, uid, reload=True)


@router.callback_query(F.data.startswith("gp:"))
async def cb_gp(cb: CallbackQuery, is_admin: bool):
    _, uid, page = cb.data.split(":")
    user_id = cb.from_user.id if cb.from_user else None
    acc = db.data["accounts"].get(uid)
    if not acc or (not is_admin and acc.get("added_by") != user_id):
        await cb.answer("Нет доступа к этому аккаунту", show_alert=True)
        return
    await cb.answer()
    await open_groups(cb, uid, int(page))


@router.callback_query(F.data.startswith("gt:"))
async def cb_gt(cb: CallbackQuery, is_admin: bool):
    _, uid, i, page = cb.data.split(":")
    user_id = cb.from_user.id if cb.from_user else None
    acc = db.data["accounts"].get(uid)
    groups = groups_cache.get(uid)
    if not acc or (not is_admin and acc.get("added_by") != user_id):
        await cb.answer("Нет доступа к этому аккаунту", show_alert=True)
        return
    if groups is None or int(i) >= len(groups):
        await cb.answer("Список устарел, открываю заново…")
        await open_groups(cb, uid, int(page), reload=True)
        return
    g = groups[int(i)]
    key = (g["kind"], g["id"])
    cur = acc.get("groups", [])
    new = [x for x in cur if (x["kind"], x["id"]) != key]
    if len(new) == len(cur):
        new.append({"id": g["id"], "kind": g["kind"], "hash": g["hash"], "title": g["title"]})
    acc["groups"] = new
    await db.save()
    await cb.answer()
    await render_groups(cb, uid, int(page))


# ----- всё остальное
@router.message()
async def fallback(m: Message, bot: Bot):
    u = m.from_user
    if u and not is_user_verified(u.id):
        await ensure_user_registered(bot, u)
        await send_captcha(m, u.id)
        return
    await m.answer(MAIN_TEXT, reply_markup=kb_main())


# ==================== RUN ====================
import asyncio
import logging
import sys

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.fsm.storage.memory import MemoryStorage
from aiohttp import web


async def health(_request):
    return web.Response(text="OK")


async def start_web():
    """Мини-сервер для Render + UptimeRobot (чтобы бесплатный сервис не засыпал)."""
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    missing = [n for n, v in (("BOT_TOKEN", BOT_TOKEN), ("API_ID", API_ID), ("API_HASH", API_HASH)) if not v]
    if missing:
        print("Не заданы переменные окружения:", ", ".join(missing))
        sys.exit(1)

    await start_web()
    await db.init()

    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    bc = Broadcaster(bot)
    dp = Dispatcher(storage=MemoryStorage())
    dp["bc"] = bc
    dp["bot"] = bot
    dp.message.outer_middleware(UserAccess())
    dp.callback_query.outer_middleware(UserAccess())
    dp.include_router(router)

    if db.data["running"]:      # после рестарта на Render рассылка продолжается сама
        bc.start_all()

    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
