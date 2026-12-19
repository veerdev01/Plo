import os, re, json, logging, aiohttp, asyncio
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ReturnDocument
from html import escape as he
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

load_dotenv()

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, ContextTypes, filters,
)
from telegram.constants import ParseMode
from telegram.error import BadRequest

# ══════════════════════════════════════════════════════════════════
#  ⚙️  CONFIG (HARDCODED)
# ══════════════════════════════════════════════════════════════════
BOT_TOKEN      = "8794125671:AAEJltnbzbA9ITaN09wuZ0byV0QDqVZXAAY"
OWNER_ID       = 7302427268
OWNER_USERNAME = "l_Smoke_ll"
MONGO_URI      = "mongodb+srv://yb131567_db_user:R8zxuvc9Qn999Arg@cluster0.drjaxl8.mongodb.net/telegram_bot?retryWrites=true&w=majority"
SUPPORT_GROUP  = "https://t.me/+6JT140NC2VtkODk1"
LOG_GROUP_ID   = 0

# ── APIs ──
TG2PHONE_API_URL  = "https://project-fawn-eight-95.vercel.app/tg2phone/api"
TG2PHONE_API_KEY  = "yadav"   # Hardcoded key

# ── Phone Lookup API ──
PHONE_API_URL     = "https://nmdllpezcocquamhgpmb.supabase.co/functions/v1/lookup"

# ── Force Subscribe Channels ──
REQUIRED_CHANNELS = ["@datacheak", "@Josap03"]

# ── Daily Limit ──
DAILY_LIMIT = 10
SHARE_BONUS = 3

logging.basicConfig(format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)
HTML = ParseMode.HTML


# ══════════════════════════════════════════════════════════════════
#  🛡️  SAFE HELPERS
# ══════════════════════════════════════════════════════════════════
def strip_html(text: str) -> str:
    return re.sub(r"<[^>]+>", "", text)

async def safe_send(fn, text: str, reply_markup=None, parse_mode=HTML):
    try:
        return await fn(text, parse_mode=parse_mode, reply_markup=reply_markup)
    except BadRequest as e:
        if any(x in str(e).lower() for x in ("can't parse", "bad request", "invalid", "entities")):
            logger.warning("HTML rejected, retrying plain: %s", e)
            try:
                return await fn(strip_html(text), parse_mode=None, reply_markup=reply_markup)
            except Exception as e2:
                logger.error("Plain fallback failed: %s", e2)
        else:
            raise

async def safe_edit(msg, text: str, reply_markup=None, parse_mode=HTML):
    try:
        await msg.edit_text(text, parse_mode=parse_mode, reply_markup=reply_markup)
    except BadRequest as e:
        err = str(e).lower()
        if any(x in err for x in ("can't parse", "bad request", "invalid", "entities")):
            logger.warning("HTML rejected in edit, retrying plain: %s", e)
            try:
                await msg.edit_text(strip_html(text), parse_mode=None, reply_markup=reply_markup)
            except Exception as e2:
                logger.error("Plain edit fallback failed: %s", e2)
        elif "message to edit not found" in err:
            try:
                await msg.reply_text(text, parse_mode=parse_mode, reply_markup=reply_markup)
            except Exception as e2:
                logger.error("safe_edit reply fallback: %s", e2)
        elif "message is not modified" in err:
            pass
        else:
            logger.error("safe_edit error: %s", e)


# ══════════════════════════════════════════════════════════════════
#  🗄️  DATABASE
# ══════════════════════════════════════════════════════════════════
_mongo_client = None
_mdb          = None

def get_db():
    return _mdb

async def init_db():
    global _mongo_client, _mdb
    _mongo_client = AsyncIOMotorClient(MONGO_URI)
    _mdb          = _mongo_client.get_default_database()
    await _mdb.users.create_index("user_id", unique=True)
    await _mdb.lookup_history.create_index("user_id")
    logger.info("✅ MongoDB connected")

def _default_user(uid, username="", full_name="", language_code=""):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    today = datetime.now().strftime("%Y-%m-%d")
    return {
        "user_id": uid,
        "username": username,
        "full_name": full_name,
        "language_code": language_code,
        "total_lookups": 0,
        "total_phone_lookups": 0,
        "last_seen": now,
        "joined_at": now,
        "daily_lookups": 0,
        "last_reset_date": today,
        "extra_lookups": 0,
        "has_shared_bonus": False,
    }

async def upsert_user(u):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    today = datetime.now().strftime("%Y-%m-%d")
    default = _default_user(u.id, u.username or "", u.full_name or "", u.language_code or "")
    set_fields = {
        "username": u.username or "",
        "full_name": u.full_name or "",
        "language_code": u.language_code or "",
        "last_seen": now,
    }
    on_insert = {k: v for k, v in default.items() if k not in set_fields}
    await _mdb.users.update_one(
        {"user_id": u.id},
        {"$set": set_fields, "$setOnInsert": on_insert},
        upsert=True,
    )

async def save_lookup(user_id, query, ltype, result_name="", result_id="", phone=""):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    await _mdb.lookup_history.insert_one({
        "user_id": user_id, "query": query, "type": ltype,
        "result_name": result_name, "result_id": result_id,
        "phone": phone, "searched_at": now,
    })
    col = "total_phone_lookups" if ltype == "phone" else "total_lookups"
    await _mdb.users.update_one({"user_id": user_id}, {"$inc": {col: 1}})

async def get_user(user_id):
    return await _mdb.users.find_one({"user_id": user_id}, {"_id": 0})

async def get_all_users():
    cursor = _mdb.users.find({}, {"_id": 0}).sort("joined_at", -1)
    return await cursor.to_list(length=None)

async def get_user_history(user_id, limit=10):
    cursor = _mdb.lookup_history.find(
        {"user_id": user_id}, {"_id": 0}
    ).sort("searched_at", -1).limit(limit)
    return await cursor.to_list(length=None)

def is_owner(user_id):
    return user_id == OWNER_ID


# ══════════════════════════════════════════════════════════════════
#  🔒  DAILY LIMIT SYSTEM
# ══════════════════════════════════════════════════════════════════
async def check_and_increment_lookup(user_id: int) -> tuple:
    today = datetime.now().strftime("%Y-%m-%d")
    user = await get_user(user_id)
    if not user:
        return False, "User not found", None

    if user.get("last_reset_date") != today:
        await _mdb.users.update_one(
            {"user_id": user_id},
            {"$set": {"daily_lookups": 0, "last_reset_date": today}}
        )
        user["daily_lookups"] = 0
        user["last_reset_date"] = today

    daily = user.get("daily_lookups", 0)
    extra = user.get("extra_lookups", 0)
    limit = DAILY_LIMIT + extra

    if daily >= limit:
        kb = None
        if not user.get("has_shared_bonus", False):
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Share & Get +3", callback_data="share_bonus")]
            ])
        msg = f"❌ <b>Daily limit reached!</b>\n\n" \
              f"📊 You used <code>{daily}</code> out of <code>{limit}</code> lookups today.\n" \
              f"🔁 Limit resets at midnight.\n"
        if not user.get("has_shared_bonus"):
            msg += "\n💡 <b>Share this bot</b> to get +3 extra lookups!"
        return False, msg, kb

    await _mdb.users.update_one(
        {"user_id": user_id},
        {"$inc": {"daily_lookups": 1}}
    )
    return True, None, None


# ══════════════════════════════════════════════════════════════════
#  🌐  API CALLS
# ══════════════════════════════════════════════════════════════════
async def fetch_info(query: str) -> dict:
    """Only tg2phone API"""
    logger.info("Fetching info for: %s", query)
    try:
        timeout = aiohttp.ClientTimeout(total=15, connect=5)
        async with aiohttp.ClientSession() as s:
            async with s.get(TG2PHONE_API_URL, params={"key": TG2PHONE_API_KEY, "q": query}, timeout=timeout) as r:
                if r.status != 200:
                    return {"success": False, "message": f"API Error {r.status}"}
                data = await r.json(content_type=None)

                if not data or not data.get("result", {}).get("success"):
                    return {"success": False, "message": "Not found in API"}

                result = data.get("result", {})
                record = result.get("record", {})

                # Get latest name
                name = "—"
                name_history = record.get("name_history", [])
                if name_history and isinstance(name_history, list):
                    latest = name_history[-1]
                    names = latest.get("usernames_and_names", [])
                    if names:
                        for n in names:
                            if not n.startswith("@"):
                                name = n
                                break

                formatted = {
                    "success": True,
                    "user_id": result.get("tg_id"),
                    "username": result.get("usernames", [""])[0] if result.get("usernames") else "",
                    "full_name": name,
                    "first_name": name,
                    "phone_info": {
                        "success": True,
                        "number": result.get("number") or record.get("phone"),
                        "country": result.get("country") or "—",
                        "country_code": result.get("country_code") or "—",
                    },
                    "is_bot": False,
                    "is_verified": False,
                    "is_premium": False,
                    "is_scam": False,
                    "is_fake": False,
                    "is_restricted": False,
                    "status": "offline",
                    "dc_id": None,
                    "common_chats_count": 0,
                    "_extra": {
                        "contact_links": record.get("contact_links", []),
                        "groups": record.get("groups", []),
                        "interested_users_count": record.get("interested_users_count", 0),
                        "interests": record.get("interests", []),
                    }
                }
                return formatted

    except Exception as e:
        logger.exception("tg2phone API failed")
        return {"success": False, "message": str(e)}

async def fetch_phone_info(number: str) -> dict:
    timeout = aiohttp.ClientTimeout(total=15, connect=5)
    async with aiohttp.ClientSession() as s:
        async with s.get(PHONE_API_URL, params={"number": number}, timeout=timeout) as r:
            if r.status != 200:
                return {"success": False, "message": f"API Error {r.status}"}
            return await r.json(content_type=None)


# ══════════════════════════════════════════════════════════════════
#  🔐  FORCE SUBSCRIBE
# ══════════════════════════════════════════════════════════════════
async def ensure_membership(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    user_id = update.effective_user.id
    if is_owner(user_id):
        return True
    if context.user_data.get("verified_membership"):
        return True

    not_joined = []
    for channel in REQUIRED_CHANNELS:
        try:
            member = await context.bot.get_chat_member(chat_id=channel, user_id=user_id)
            if member.status not in ("member", "administrator", "creator"):
                not_joined.append(channel)
        except Exception:
            not_joined.append(channel)

    if not_joined:
        text = "⚠️ <b>Please join our channels to use this bot:</b>\n\n"
        keyboard = []
        for ch in not_joined:
            text += f"🔹 <a href='https://t.me/{ch[1:]}'>{ch}</a>\n"
            keyboard.append([InlineKeyboardButton(f"Join {ch}", url=f"https://t.me/{ch[1:]}")])
        keyboard.append([InlineKeyboardButton("✅ I have joined", callback_data="verify_membership")])
        await safe_send(
            update.effective_message.reply_text,
            text,
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return False

    context.user_data["verified_membership"] = True
    return True


# ══════════════════════════════════════════════════════════════════
#  🎨  HELPERS & KEYBOARDS (same as before)
# ══════════════════════════════════════════════════════════════════
def hv(val, fallback="—", maxlen=300) -> str:
    if val is None or str(val).strip().lower() in ("", "null", "none"):
        return fallback
    s = str(val).strip()
    return he(s[:maxlen] + "…" if len(s) > maxlen else s)

STATUS_MAP = {
    "recently":      "🟡 Recently",
    "online":        "🟢 Online",
    "offline":       "🔴 Offline",
    "long_time_ago": "⚫ Long ago",
    "within_week":   "🟠 Within week",
    "within_month":  "🔵 Within month",
}
DC_MAP = {1:"DC1 🇺🇸 Miami", 2:"DC2 🇳🇱 Amsterdam",
          3:"DC3 🇺🇸 Miami", 4:"DC4 🇳🇱 Amsterdam", 5:"DC5 🇸🇬 Singapore"}
def bi(v): return "✅" if v else "❌"

def format_tg_result(d: dict) -> str:
    uname  = d.get("username") or ""
    uid    = d.get("user_id") or "—"
    fname  = d.get("full_name") or d.get("first_name") or "—"
    bio    = d.get("bio")
    status = STATUS_MAP.get(d.get("status",""), hv(d.get("status","")))
    dc_id  = d.get("dc_id")
    dc     = DC_MAP.get(dc_id, "—") if dc_id else "—"
    cc     = d.get("common_chats_count") or 0
    ph     = d.get("phone_info") or {}
    phone_line = ""
    if isinstance(ph, dict) and ph.get("success") and ph.get("number"):
        phone_line = (
            "\n📞 <b>Phone</b>\n"
            f"├ Number  : <code>{hv(ph.get('number'))}</code>\n"
            f"└ Country : {hv(ph.get('country'))} {hv(ph.get('country_code',''))}\n"
        )
    flags = []
    if d.get("is_scam"):       flags.append("🚨 Scam")
    if d.get("is_fake"):       flags.append("⚠️ Fake")
    if d.get("is_restricted"): flags.append("🔒 Restricted")
    flags_line = "\n⚠️ " + " | ".join(flags) + "\n" if flags else ""
    name_line = f"👤 <b>{hv(fname)}</b>"
    if uname:
        name_line += f" | @{he(uname)}"

    extra = d.get("_extra", {})
    extra_lines = ""
    if extra.get("contact_links"):
        extra_lines += "\n📇 <b>Other Contacts</b>\n"
        for link in extra["contact_links"][:5]:
            extra_lines += f"└ {he(link)}\n"
    if extra.get("groups"):
        extra_lines += "\n👥 <b>Groups</b>\n"
        for g in extra["groups"][:5]:
            extra_lines += f"└ {he(g[:60])}…\n"
    if extra.get("interested_users_count"):
        extra_lines += f"\n👀 Interested Users: {extra['interested_users_count']}\n"
    if extra.get("interests"):
        extra_lines += f"🏷 Interests: {', '.join(he(i) for i in extra['interests'][:5])}\n"

    return (
        f"{name_line}\n"
        f"🆔 <code>{uid}</code>\n"
        f"👁 Status  : {status}\n"
        f"🖥 DC      : {dc}\n"
        + (f"💬 Common : {cc}\n" if cc else "")
        + (f"📝 Bio    : <i>{hv(bio, maxlen=150)}</i>\n" if bio else "")
        + "\n"
        + f"🤖 Bot     : {bi(d.get('is_bot'))}\n"
        + f"✅ Verified: {bi(d.get('is_verified'))}\n"
        + f"⭐ Premium : {bi(d.get('is_premium'))}\n"
        + flags_line
        + phone_line
        + extra_lines
        + f"\n✦ <b>Made by @{OWNER_USERNAME}</b>"
    )

def format_phone_result(data: dict, number: str) -> str:
    ICONS = {
        "name": "👤",
        "father_name": "👨",
        "address": "🏠",
        "alternate": "📞",
        "circle": "📡",
        "aadhar": "🪪",
        "email": "📧",
        "mobile": "📱",
    }
    SKIP = {"mobile", "success", "cached", "proxyused", "attempt",
            "credit", "developer", "status", "count", "search_time", "tag"}

    lines = f"📱 <b>{he(number)}</b>\n\n"

    results = []
    if data.get("success"):
        outer_result = data.get("result") or {}
        if outer_result.get("success"):
            inner_result = outer_result.get("result") or {}
            results = inner_result.get("results") or []

    if not results:
        lines += "❌ <b>No data found</b>\n"
    else:
        seen = set()
        unique = []
        for r in results:
            key = (r.get("name", ""), r.get("father_name", ""), r.get("address", ""))
            if key not in seen:
                seen.add(key)
                unique.append(r)

        for i, r in enumerate(unique):
            if i > 0:
                lines += "─────────────────────\n"
            for k, v in r.items():
                if k.lower() in SKIP:
                    continue
                if not v or str(v).strip() in ("", "null", "none", "0"):
                    continue
                icon = ICONS.get(k.lower(), "•")
                label = k.replace("_", " ").title()
                lines += f"{icon} <b>{label}</b> : {hv(str(v), maxlen=300)}\n"
        lines += "\n"

    lines += f"✦ <b>Made by @{OWNER_USERNAME}</b>"
    return lines


def main_menu_kb(user_id=None):
    kb = [
        [InlineKeyboardButton("📊 My Profile",    callback_data="my_account"),
         InlineKeyboardButton("📜 History",       callback_data="my_history")],
        [InlineKeyboardButton("💬 Support",        url=SUPPORT_GROUP),
         InlineKeyboardButton("👑 Contact Owner",  url=f"https://t.me/{OWNER_USERNAME}")],
    ]
    if user_id and is_owner(user_id):
        kb.append([InlineKeyboardButton("🛠 Owner Panel", callback_data="owner_panel")])
    return InlineKeyboardMarkup(kb)

def two_button_kb(query: str):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📱 Telegram",    callback_data=f"search_tg:{query}"),
         InlineKeyboardButton("📞 Number Info", callback_data=f"search_ph:{query}")],
    ])

def back_kb():
    return InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data="main_menu")]])

def cancel_kb():
    return InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="main_menu")]])

def owner_panel_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("👥 All Users",      callback_data="owner_users"),
         InlineKeyboardButton("📊 Stats",          callback_data="owner_stats")],
        [InlineKeyboardButton("📢 Broadcast",      callback_data="owner_broadcast")],
        [InlineKeyboardButton("🏠 Main Menu",      callback_data="main_menu")],
    ])

async def user_profile_text(user_id: int, full_name: str) -> str:
    u = await get_user(user_id)
    fname  = he(full_name or "User")
    role   = "👑 Owner" if is_owner(user_id) else "👤 User"

    today = datetime.now().strftime("%Y-%m-%d")
    if u.get("last_reset_date") != today:
        daily = 0
    else:
        daily = u.get("daily_lookups", 0)
    extra = u.get("extra_lookups", 0)
    limit = DAILY_LIMIT + extra
    remaining = limit - daily if limit > daily else 0

    return (
        f"{role}  |  👤 <b>{fname}</b>  |  🆔 <code>{user_id}</code>\n\n"
        f"📊 <b>Today's Lookups</b>\n"
        f"├ Used  : {daily} / {limit}\n"
        f"└ Extra : +{extra}\n\n"
        f"📈 <b>Total Stats</b>\n"
        f"├ Username Lookups : {(u['total_lookups'] if u else 0)}\n"
        f"├ Phone Lookups    : {(u['total_phone_lookups'] if u else 0)}\n"
        f"└ Joined           : {(u['joined_at'] or '')[:10] if u else '—'}\n\n"
        f"✦ <b>Made by @{OWNER_USERNAME}</b>"
    )


# ══════════════════════════════════════════════════════════════════
#  🔎  CORE LOOKUPS
# ══════════════════════════════════════════════════════════════════
async def perform_lookup(update: Update, ctx: ContextTypes.DEFAULT_TYPE, query: str):
    user_id = update.effective_user.id
    await upsert_user(update.effective_user)

    allowed, msg, kb = await check_and_increment_lookup(user_id)
    if not allowed:
        reply_fn = update.message.reply_text if update.message else update.callba
