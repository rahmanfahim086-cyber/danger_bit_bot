"""
Rose-এর মতো গ্রুপ ম্যানেজমেন্ট টেলিগ্রাম বট।

ফিচার: ওয়েলকাম/গুডবাই, ব্ল্যাকলিস্ট, ফিল্টার (অটো রিপ্লাই), রুলস, ওয়ার্ন,
ব্যান/টেম্প ব্যান/কিক/মিউট (সময়সহ), লক, অ্যান্টি-ফ্লাড, প্রমোট/ডিমোট, পিন, পার্জ,
রিপোর্ট, এবং যেকোনো গ্রুপে "/" কমান্ড মেনু বাটন।

কমান্ড তিনভাবে দেওয়া যায়: /ban  !ban  অথবা শুধু  Ban @username  (বড়/ছোট হাতের অক্ষর সমস্যা নেই)
"""
import asyncio
import copy
import json
import threading
import hashlib
import html
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from functools import wraps

from telegram import (
    BotCommand,
    BotCommandScopeAllGroupChats,
    BotCommandScopeDefault,
    ChatPermissions,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    MenuButtonCommands,
    MessageEntity,
    Update,
)
from telegram.constants import ChatMemberStatus, ChatType, ParseMode
from telegram.error import BadRequest, TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    PrefixHandler,
    TypeHandler,
    filters,
)


logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("groupbot")


# =====================================================================
#   ডাটা সেভ — MONGO_URI থাকলে MongoDB, না থাকলে data/db.json ফাইল
#   (Render free তে ফাইল রিস্টার্টে মুছে যেতে পারে, তাই MongoDB ভালো)
# =====================================================================
DEFAULTS = {
    "welcome": None,        # None = ডিফল্ট ওয়েলকাম
    "welcome_on": True,
    "goodbye": None,
    "goodbye_on": False,
    "blacklist": [],
    "rules": None,
    "warns": {},            # {"user_id": ["কারণ", ...]}
    "warn_limit": 3,
    "warn_mode": "ban",     # ban | kick | mute
    "filters": [],          # [{"k": "keyword", "r": "reply html"}]
    "locks": [],            # ["link", "sticker", ...]
    "flood": 0,             # 0 = বন্ধ
}


def _with_defaults(doc: dict) -> dict:
    data = copy.deepcopy(DEFAULTS)
    data.update({k: v for k, v in (doc or {}).items() if k != "_id"})
    return data


class JsonStorage:
    def __init__(self, path: str = "data/db.json"):
        self.path = path
        self.lock = threading.Lock()
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        try:
            with open(path, encoding="utf-8") as f:
                self.data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            self.data = {}
        self.data.setdefault("_users", {})

    def _save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.path)

    # ---- chat ----
    def get_chat(self, chat_id: int) -> dict:
        return _with_defaults(self.data.get(str(chat_id), {}))

    def update_chat(self, chat_id: int, **fields):
        with self.lock:
            self.data.setdefault(str(chat_id), {}).update(copy.deepcopy(fields))
            self._save()

    def add_blacklist(self, chat_id: int, words: list[str]) -> list[str]:
        current = self.get_chat(chat_id)["blacklist"]
        existing = {w.casefold() for w in current}
        added = []
        for w in words:
            if w.casefold() not in existing:
                existing.add(w.casefold())
                added.append(w)
        if added:
            self.update_chat(chat_id, blacklist=current + added)
        return added

    def remove_blacklist(self, chat_id: int, words: list[str]) -> list[str]:
        current = self.get_chat(chat_id)["blacklist"]
        targets = {w.casefold() for w in words}
        removed = [w for w in current if w.casefold() in targets]
        if removed:
            self.update_chat(chat_id, blacklist=[w for w in current if w.casefold() not in targets])
        return removed

    # ---- users (username -> id) ----
    def save_user(self, user_id: int, username: str | None, name: str):
        if not username:
            return
        with self.lock:
            self.data["_users"][username.lower()] = {"id": user_id, "name": name}
            self._save()

    def find_user(self, username: str):
        return self.data["_users"].get(username.lower().lstrip("@"))


class MongoStorage(JsonStorage):
    """একই ফাংশন, শুধু MongoDB তে সেভ হয়।"""

    def __init__(self, uri: str):
        from pymongo import MongoClient

        client = MongoClient(uri, serverSelectionTimeoutMS=8000, connectTimeoutMS=8000)
        client.admin.command("ping")  # কানেক্ট না হলে এখানেই error দেবে
        db = client["groupbot"]
        self.chats = db["chats"]
        self.users = db["users"]

    def get_chat(self, chat_id: int) -> dict:
        return _with_defaults(self.chats.find_one({"_id": chat_id}))

    def update_chat(self, chat_id: int, **fields):
        self.chats.update_one({"_id": chat_id}, {"$set": fields}, upsert=True)

    def save_user(self, user_id: int, username: str | None, name: str):
        if not username:
            return
        self.users.update_one(
            {"_id": username.lower()}, {"$set": {"id": user_id, "name": name}}, upsert=True
        )

    def find_user(self, username: str):
        return self.users.find_one({"_id": username.lower().lstrip("@")})


STORAGE_STATUS = ""


def get_storage():
    """MongoDB তে কানেক্ট করার চেষ্টা করে; না পারলে কারণ লগে লিখে JSON দিয়ে চালু রাখে,
    যাতে বট চুপচাপ আটকে না যায়।"""
    global STORAGE_STATUS
    uri = os.environ.get("MONGO_URI", "").strip()
    if uri:
        if "<" in uri or ">" in uri:
            STORAGE_STATUS = "❌ MONGO_URI তে এখনো <db_password> রয়ে গেছে — ওখানে আসল পাসওয়ার্ড বসান"
            log.error(STORAGE_STATUS)
        else:
            try:
                store = MongoStorage(uri)
                STORAGE_STATUS = "✅ MongoDB কানেক্টেড"
                log.info("MongoDB storage ব্যবহার হচ্ছে — কানেকশন ঠিক আছে ✅")
                return store
            except Exception as e:  # noqa: BLE001
                reason = str(e)
                if "auth" in reason.lower():
                    hint = "পাসওয়ার্ড বা ইউজারনেম ভুল"
                elif "timed out" in reason.lower() or "timeout" in reason.lower():
                    hint = "MongoDB তে Network Access এ 0.0.0.0/0 অ্যালাও করা নেই (বা এখনো Pending)"
                else:
                    hint = "MONGO_URI লিংকটা ঠিক আছে কিনা দেখুন"
                STORAGE_STATUS = f"❌ MongoDB কানেক্ট হয়নি — {hint}"
                log.error("%s | আসল error: %s", STORAGE_STATUS, reason[:300])
        log.warning("আপাতত JSON ফাইলে সেভ হচ্ছে")
        return JsonStorage()
    STORAGE_STATUS = "⚠️ MONGO_URI দেওয়া নেই — JSON ফাইলে সেভ হচ্ছে (রিস্টার্টে মুছে যাবে)"
    log.warning(STORAGE_STATUS)
    return JsonStorage()


TOKEN = (os.environ.get("BOT_TOKEN") or "8210763689:AAHmx9kNfmb6hM1U30Y-r005v6cLnpEiC1M").strip()
db = get_storage()

# ---------- আপনার তথ্য (চাইলে এখানে বদলাবেন) ----------
START_IMAGE = "https://i.ibb.co/bRYGfBzj/1000008591.jpg"
ADMIN_USERNAME = "Danger_Bit"                 # @ ছাড়া
GROUP_LINK = "https://t.me/danger_bit0"
# বট ব্যবহার করতে যে চ্যানেল/গ্রুপে জয়েন বাধ্যতামূলক (ভেরিফাই এখানেই হবে)।
# ডিফল্ট: GROUP_LINK এর @username। অন্য চ্যানেল চাইলে Render এ REQUIRED_CHANNEL=@আপনার_চ্যানেল দিন।
# জরুরি: বটকে ওই চ্যানেল/গ্রুপে অ্যাডমিন বানাতে হবে, নইলে সদস্য চেক করতে পারবে না।
REQUIRED_CHANNEL = os.environ.get("REQUIRED_CHANNEL", "").strip() or "@danger_bit0"
JOIN_LINK = os.environ.get("JOIN_LINK", "").strip() or GROUP_LINK
DEVELOPER_NAME = "DEVELOPER PYTHON TMX"
# গ্রুপে অ্যাড করার সময় এই পারমিশনগুলো আগে থেকেই সিলেক্ট করা থাকবে
ADMIN_RIGHTS = "change_info+delete_messages+restrict_members+invite_users+pin_messages+promote_members+manage_chat"

DEFAULT_WELCOME = (
    "╭════════════════╮\n"
    "🎉 স্বাগতম {mention}!\n\n"
    "আমাদের <b>{chatname}</b> গ্রুপে আপনাকে স্বাগতম! 👋\n\n"
    "⚠️ গ্রুপে কেউ কোনো প্রকার লিংক বা স্প্যাম শেয়ার করবেন না। নিয়ম মেনে আমাদের সাথে থাকুন।\n\n"
    "👉 আমাদের অফিসিয়াল ওয়েবসাইট: https://fahim-web.vercel.app/\n"
    "╰════════════════❤️‍🩹"
)
DEFAULT_GOODBYE = "{first} গ্রুপ ছেড়ে চলে গেছে। 👋"
DEFAULT_MUTE_SECONDS = 2 * 3600       # শুধু /mute দিলে ২ ঘণ্টা
FLOOD_MUTE_SECONDS = 3600             # ফ্লাড করলে ১ ঘণ্টা মিউট
ANON_ADMIN_BOT_ID = 1087968824        # GroupAnonymousBot

# ---------- কমান্ড মেনু ("/" বাটনে যা দেখাবে) ----------
GROUP_COMMANDS = [
    ("help", "সব কমান্ডের তালিকা"),
    ("status", "বট ঠিকমতো সেটআপ আছে কিনা চেক করুন"),
    ("rules", "গ্রুপের নিয়ম দেখুন"),
    ("report", "অ্যাডমিনদের রিপোর্ট করুন (রিপ্লাই দিয়ে)"),
    ("complaint", "অ্যাডমিনকে অভিযোগ জানান"),
    ("info", "ইউজারের তথ্য"),
    ("id", "ইউজার/চ্যাট আইডি"),
    ("adminlist", "অ্যাডমিন তালিকা"),
    ("setwelcome", "ওয়েলকাম মেসেজ সেট করুন"),
    ("welcome", "ওয়েলকাম দেখুন / on / off"),
    ("resetwelcome", "ডিফল্ট ওয়েলকাম"),
    ("setgoodbye", "গুডবাই মেসেজ সেট করুন"),
    ("goodbye", "গুডবাই দেখুন / on / off"),
    ("ban", "ব্যান — /ban @user [1d]"),
    ("tban", "সময়সহ ব্যান — /tban @user 1d"),
    ("unban", "আনব্যান"),
    ("kick", "গ্রুপ থেকে বের করুন"),
    ("mute", "মিউট — ডিফল্ট ২ ঘণ্টা, /mute @user 1d"),
    ("unmute", "আনমিউট"),
    ("warn", "ওয়ার্ন দিন"),
    ("warns", "ওয়ার্ন দেখুন"),
    ("rmwarn", "একটা ওয়ার্ন সরান"),
    ("resetwarns", "সব ওয়ার্ন মুছুন"),
    ("setwarnlimit", "ওয়ার্ন লিমিট সেট"),
    ("setwarnmode", "লিমিট পার হলে ban/kick/mute"),
    ("blacklist", "ব্ল্যাকলিস্টে যোগ / তালিকা"),
    ("unblacklist", "ব্ল্যাকলিস্ট থেকে সরান"),
    ("clearblacklist", "পুরো ব্ল্যাকলিস্ট মুছুন"),
    ("filter", "অটো রিপ্লাই সেট — /filter hi হ্যালো!"),
    ("filters", "সব ফিল্টার দেখুন"),
    ("stop", "ফিল্টার মুছুন"),
    ("lock", "লক — link/sticker/gif/media/all…"),
    ("unlock", "আনলক"),
    ("locks", "কী কী লক আছে দেখুন"),
    ("setflood", "অ্যান্টি-ফ্লাড — /setflood 5 (0 = বন্ধ)"),
    ("setrules", "গ্রুপের নিয়ম সেট"),
    ("promote", "অ্যাডমিন বানান"),
    ("demote", "অ্যাডমিন থেকে সরান"),
    ("pin", "মেসেজ পিন"),
    ("unpin", "আনপিন"),
    ("del", "রিপ্লাই করা মেসেজ ডিলিট"),
    ("purge", "রিপ্লাই থেকে এখন পর্যন্ত সব ডিলিট"),
]
PRIVATE_COMMANDS = [("start", "বট চালু করুন"), ("help", "সব কমান্ডের তালিকা"), ("status", "বট স্ট্যাটাস চেক")]

HELP_TEXT = """<b>📖 কমান্ড তালিকা</b>
কমান্ড <code>/ban</code>, <code>!ban</code> বা শুধু <code>Ban @user</code> — যেকোনোভাবে দেওয়া যায়, বড়/ছোট হাতের অক্ষর সমস্যা নেই।
ইউজার বোঝাতে: তার মেসেজে <b>রিপ্লাই</b>, অথবা <code>@username</code>, অথবা ইউজার আইডি।

<b>👋 ওয়েলকাম / গুডবাই</b>
/setwelcome হ্যালো {first}, {chatname} এ স্বাগতম!
/welcome · /welcome on|off · /resetwelcome
/setgoodbye · /goodbye on|off
নামের জায়গায় যা লিখবেন:
<code>{first}</code> নাম · <code>{last}</code> শেষ নাম · <code>{fullname}</code> পুরো নাম
<code>{username}</code> @ইউজারনেম · <code>{mention}</code> ক্লিকযোগ্য নাম
<code>{id}</code> আইডি · <code>{chatname}</code> গ্রুপের নাম · <code>{count}</code> মেম্বার সংখ্যা

<b>🔨 ব্যান / মিউট</b>
/ban @user — স্থায়ী ব্যান · /ban @user 1d — ১ দিনের ব্যান
/tban @user 2h · /unban @user · /kick @user
/mute @user — ২ ঘণ্টা মিউট
/mute @user 1d — ১ দিন · <code>30m</code> <code>6h</code> <code>1w</code> <code>forever</code>
/unmute @user
সময়: m=মিনিট, h=ঘণ্টা, d=দিন, w=সপ্তাহ (যেমন <code>1d</code>, <code>1 day</code>, <code>one day</code>, <code>১ দিন</code>)

<b>⚠️ ওয়ার্ন</b>
/warn @user [কারণ] · /warns @user · /rmwarn @user · /resetwarns @user
/setwarnlimit 3 · /setwarnmode ban|kick|mute

<b>🚫 ব্ল্যাকলিস্ট</b> (শব্দ লিখলে মেসেজ অটো ডিলিট)
/blacklist শব্দ · /blacklist · /unblacklist শব্দ · /clearblacklist

<b>💬 ফিল্টার</b> (অটো রিপ্লাই)
/filter hi হ্যালো! কেমন আছো?
/filter "good night" শুভ রাত্রি 🌙
/filters · /stop hi

<b>🔒 লক</b>
/lock link · /unlock link · /locks
টাইপ: all, link, sticker, gif, photo, video, voice, audio, document, forward, poll, media

<b>🌊 অ্যান্টি-ফ্লাড</b>
/setflood 5 — পরপর ৫টার বেশি মেসেজ দিলে ১ ঘণ্টা মিউট (0 = বন্ধ)

<b>🛡 অন্যান্য</b>
/rules · /setrules · /promote · /demote · /adminlist
/pin · /unpin · /del · /purge · /report · /info · /id
/complaint আপনার অভিযোগ — অ্যাডমিনদের ইনবক্সে পাঠানো হয়
/status — বট ঠিকমতো সেটআপ আছে কিনা চেক করুন"""


# =====================================================================
#                              হেল্পার
# =====================================================================
_admin_cache: dict[tuple[int, int], tuple[bool, float]] = {}
ADMIN_CACHE_SECONDS = 60
_seen_users: dict[int, tuple] = {}
_flood_state: dict[int, list] = {}


async def is_admin(update: Update, context: ContextTypes.DEFAULT_TYPE, user_id: int | None = None) -> bool:
    chat = update.effective_chat
    msg = update.effective_message
    if chat.type == ChatType.PRIVATE:
        return True
    if user_id is None:
        if msg and msg.sender_chat and msg.sender_chat.id == chat.id:
            return True  # অ্যানোনিমাস অ্যাডমিন
        if not update.effective_user:
            return False
        user_id = update.effective_user.id
    if user_id == ANON_ADMIN_BOT_ID:
        return True
    key = (chat.id, user_id)
    cached = _admin_cache.get(key)
    # শুধু "হ্যাঁ অ্যাডমিন" ক্যাশ হয় (৬০ সেকেন্ড); "না" বা এরর ক্যাশ হয় না,
    # তাই নতুন অ্যাডমিন বানানোর সাথে সাথেই কমান্ড চালাতে পারবে।
    if cached and cached[0] and time.time() - cached[1] < ADMIN_CACHE_SECONDS:
        return True
    try:
        member = await context.bot.get_chat_member(chat.id, user_id)
    except TelegramError as e:
        log.warning("get_chat_member failed (chat=%s user=%s): %s", chat.id, user_id, e)
        return False
    result = member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    if result:
        _admin_cache[key] = (True, time.time())
    else:
        _admin_cache.pop(key, None)
    return result


def admin_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        msg = update.effective_message
        if update.effective_chat.type == ChatType.PRIVATE:
            await msg.reply_text("এই কমান্ডটা শুধু গ্রুপে কাজ করে।")
            return
        if not await is_admin(update, context):
            await msg.reply_text("⛔ শুধু অ্যাডমিনরা এই কমান্ড ব্যবহার করতে পারবে।")
            return
        return await func(update, context)

    return wrapper


def group_only(func):
    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        if update.effective_chat.type == ChatType.PRIVATE:
            await update.effective_message.reply_text("এই কমান্ডটা শুধু গ্রুপে কাজ করে।")
            return
        return await func(update, context)

    return wrapper


def bare_word(func):
    """'/' ছাড়া শুধু 'Ban @user' লিখলে — শুধু অ্যাডমিন হলে আর ইউজার বলা থাকলে চলবে,
    নইলে চুপচাপ ইগনোর (সাধারণ আড্ডার মেসেজে যেন রিপ্লাই না দেয়)।"""

    @wraps(func)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        msg = update.effective_message
        if update.effective_chat.type == ChatType.PRIVATE:
            return
        if not (msg.reply_to_message or context.args):
            return
        if not await is_admin(update, context):
            return
        return await func(update, context)

    return wrapper


def command_text(msg, html_mode: bool = False) -> str:
    """কমান্ডের পরের লেখাটুকু (ফরম্যাটিং সহ যদি html_mode)।"""
    text = (msg.text_html if html_mode else msg.text) or ""
    parts = text.split(None, 1)
    return parts[1].strip() if len(parts) > 1 else ""


async def send_html(msg, text: str, reply_markup=None):
    """HTML দিয়ে পাঠায়; ট্যাগে ভুল থাকলে সাধারণ লেখা হিসেবে পাঠায়।"""
    try:
        return await msg.reply_text(
            text,
            parse_mode=ParseMode.HTML,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
            reply_markup=reply_markup,
        )
    except BadRequest as e:
        log.warning("HTML send failed (%s), plain text এ পাঠাচ্ছি", e)
        return await msg.reply_text(re.sub(r"<[^>]+>", "", text), reply_markup=reply_markup)


def mention_html(user_id: int, name: str) -> str:
    return f'<a href="tg://user?id={user_id}">{html.escape(name or str(user_id))}</a>'


# ---------- সময় পার্স ----------
BN_DIGITS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
WORD_NUMS = {
    "a": 1, "an": 1, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "ten": 10, "এক": 1, "দুই": 2, "তিন": 3, "চার": 4, "পাঁচ": 5,
}
UNITS = {
    **dict.fromkeys(["m", "min", "mins", "minute", "minutes", "মিনিট"], 60),
    **dict.fromkeys(["h", "hr", "hrs", "hour", "hours", "ঘন্টা", "ঘণ্টা"], 3600),
    **dict.fromkeys(["d", "day", "days", "দিন"], 86400),
    **dict.fromkeys(["w", "week", "weeks", "সপ্তাহ"], 604800),
}
FOREVER_WORDS = {"forever", "perm", "permanent", "স্থায়ী", "সবসময়"}


def parse_duration(tokens: list[str]):
    """('1d' | '1 day' | 'one day' | '১ দিন' | 'forever') -> (সেকেন্ড বা 0=স্থায়ী বা None, কয়টা শব্দ নিলো)"""
    if not tokens:
        return None, 0
    t0 = tokens[0].lower().translate(BN_DIGITS)
    if t0 in FOREVER_WORDS:
        return 0, 1
    m = re.fullmatch(r"(\d+)([^\d]+)", t0)
    if m and m.group(2) in UNITS:
        return int(m.group(1)) * UNITS[m.group(2)], 1
    if len(tokens) >= 2:
        n = int(t0) if t0.isdigit() else WORD_NUMS.get(t0)
        unit = tokens[1].lower()
        if n and unit in UNITS:
            return n * UNITS[unit], 2
    if t0 in UNITS:  # শুধু "day"
        return UNITS[t0], 1
    return None, 0


def fmt_duration(seconds: int) -> str:
    if not seconds:
        return "স্থায়ীভাবে"
    parts = []
    for size, name in ((604800, "সপ্তাহ"), (86400, "দিন"), (3600, "ঘণ্টা"), (60, "মিনিট")):
        if seconds >= size:
            parts.append(f"{seconds // size} {name}")
            seconds %= size
    return " ".join(parts) or "১ মিনিটের কম"


def until(seconds: int):
    return datetime.now(timezone.utc) + timedelta(seconds=seconds) if seconds else None


# ---------- ইউজার খোঁজা (@username -> id) ----------
def remember_user(user):
    if not user or user.is_bot:
        return
    sig = (user.username, user.full_name)
    if _seen_users.get(user.id) != sig:
        _seen_users[user.id] = sig
        try:
            db.save_user(user.id, user.username, user.full_name)
        except Exception as e:  # noqa: BLE001
            log.warning("save_user failed: %s", e)


async def record_users(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    remember_user(update.effective_user)
    if msg:
        if msg.reply_to_message:
            remember_user(msg.reply_to_message.from_user)
        for u in msg.new_chat_members or []:
            remember_user(u)


async def resolve_username(context, username: str):
    found = db.find_user(username)
    if found:
        return found["id"], found.get("name") or username
    try:
        chat = await context.bot.get_chat("@" + username.lstrip("@"))
        return chat.id, chat.full_name or chat.title or username
    except TelegramError:
        return None


async def get_target(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """টার্গেট ইউজার বের করে: (id, নাম, বাকি_শব্দগুলো) — না পেলে None।"""
    msg = update.effective_message
    text = msg.text or ""
    args = list(context.args or [])

    # ১) @username বা ক্লিকযোগ্য নাম (text_mention)
    for ent in msg.entities or []:
        if ent.type not in (MessageEntity.MENTION, MessageEntity.TEXT_MENTION):
            continue
        ent_text = msg.parse_entity(ent)
        idx = text.find(ent_text)
        rest = text[idx + len(ent_text):].split() if idx >= 0 else args[1:]
        if ent.type == MessageEntity.TEXT_MENTION and ent.user:
            return ent.user.id, ent.user.full_name, rest
        found = await resolve_username(context, ent_text)
        if found:
            return found[0], found[1], rest
        await send_html(
            msg,
            f"❓ {html.escape(ent_text)} কে খুঁজে পাইনি।\n"
            "টেলিগ্রাম বটকে সরাসরি username থেকে আইডি দেয় না, তাই এই ইউজার গ্রুপে অন্তত একটা মেসেজ দিলে তবেই চিনতে পারব। "
            "এখনকার জন্য তার কোনো মেসেজে <b>রিপ্লাই</b> দিয়ে কমান্ড দিন।",
        )
        return None

    # ২) ইউজার আইডি
    if args and args[0].lstrip("-").isdigit():
        uid = int(args[0])
        try:
            member = await context.bot.get_chat_member(update.effective_chat.id, uid)
            name = member.user.full_name
        except TelegramError:
            name = str(uid)
        return uid, name, args[1:]

    # ৩) রিপ্লাই
    reply = msg.reply_to_message
    if reply and reply.from_user and not reply.sender_chat:
        return reply.from_user.id, reply.from_user.full_name, args

    await msg.reply_text("কোনো ইউজারের মেসেজে রিপ্লাই দিয়ে, অথবা @username / ইউজার আইডি দিয়ে কমান্ডটা দিন।")
    return None


async def guard_target(update, context, uid) -> bool:
    msg = update.effective_message
    if uid == context.bot.id:
        await msg.reply_text("নিজেকে তো আর এটা করতে পারি না 😅")
        return False
    if await is_admin(update, context, uid):
        await msg.reply_text("অ্যাডমিনের উপর এই কমান্ড চলবে না।")
        return False
    return True


async def run_action(update, coro, ok_text: str) -> bool:
    try:
        await coro
        await send_html(update.effective_message, ok_text)
        return True
    except TelegramError as e:
        await update.effective_message.reply_text(
            f"❌ পারলাম না: {e.message}\n(আমার কি প্রয়োজনীয় অ্যাডমিন পারমিশন আছে?)"
        )
        return False


def reason_text(tokens: list[str]) -> str:
    r = " ".join(tokens).strip()
    return f"\n📝 কারণ: {html.escape(r)}" if r else ""


async def get_count(context, chat_id):
    try:
        return await context.bot.get_chat_member_count(chat_id)
    except TelegramError:
        return "?"


# =====================================================================
#                           সাধারণ কমান্ড
# =====================================================================
async def is_joined(context, user_id: int) -> bool:
    """ইউজার REQUIRED_CHANNEL এ জয়েন করেছে কিনা। চেক করতে না পারলে (বট অ্যাডমিন নয় ইত্যাদি)
    লগে কারণ লিখে ঢুকতে দেয়, যাতে সবাই আটকে না যায়।"""
    try:
        m = await context.bot.get_chat_member(REQUIRED_CHANNEL, user_id)
    except TelegramError as e:
        log.error("জয়েন চেক করা যায়নি (%s) — বটকে %s এ অ্যাডমিন বানান: %s", REQUIRED_CHANNEL, REQUIRED_CHANNEL, e)
        return True
    if m.status in (ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER):
        return True
    return m.status == ChatMemberStatus.RESTRICTED and bool(getattr(m, "is_member", False))


async def send_join_gate(msg):
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📢 জয়েন চ্যানেল 1", url=JOIN_LINK)],
        [InlineKeyboardButton("✅ ভেরিফাই", callback_data="verify_join")],
    ])
    await send_html(
        msg,
        "🔐 <b>বটটি ব্যবহার করতে প্রথমে আমাদের টেলিগ্রাম চ্যানেলে জয়েন করতে হবে।</b>\n\n"
        "১) নিচের <b>জয়েন চ্যানেল 1</b> বাটনে চাপ দিয়ে জয়েন করুন\n"
        "২) ফিরে এসে <b>ভেরিফাই</b> বাটনে চাপুন",
        reply_markup=kb,
    )


async def gate_private(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """প্রাইভেট চ্যাটে জয়েন না করা থাকলে গেট দেখায় এবং False দেয়। গ্রুপে সবসময় True।"""
    if update.effective_chat.type != ChatType.PRIVATE or not update.effective_user:
        return True
    if await is_joined(context, update.effective_user.id):
        return True
    await send_join_gate(update.effective_message)
    return False


async def verify_join(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if await is_joined(context, q.from_user.id):
        await q.answer("✅ ভেরিফাই সফল!")
        await send_main_menu(q.message, context, q.from_user)
        try:
            await q.message.delete()  # জয়েন গেটের মেসেজ সরিয়ে দিই
        except TelegramError:
            pass
    else:
        await q.answer("❌ আপনি এখনো জয়েন করেননি! আগে চ্যানেলে জয়েন করুন, তারপর ভেরিফাই চাপুন।", show_alert=True)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if update.effective_chat.type != ChatType.PRIVATE:
        await msg.reply_text("আমি চালু আছি ✅ সব কমান্ড দেখতে /help দিন।")
        return
    if not await gate_private(update, context):
        return
    await send_main_menu(msg, context, update.effective_user)


async def send_main_menu(msg, context, user):
    me = await context.bot.get_me()
    caption = (
        f"🌸 <b>স্বাগতম, {mention_html(user.id, user.first_name)}!</b>\n\n"
        f"🤖 আমি <b>{html.escape(me.first_name)}</b> — আপনার টেলিগ্রাম গ্রুপের বিশ্বস্ত পাহারাদার।\n\n"
        "<b>✨ আমি যা যা করতে পারি:</b>\n"
        "👋 নতুন মেম্বারকে নাম ধরে স্বাগত জানাই\n"
        "🚫 খারাপ শব্দ লিখলে মেসেজ নিজে থেকে ডিলিট করি\n"
        "🔨 ব্যান, মিউট, কিক ও ওয়ার্ন দিই\n"
        "🔒 লিংক, স্টিকার, মিডিয়া লক করি\n"
        "🌊 স্প্যাম ও ফ্লাড আটকাই\n"
        "💬 নির্দিষ্ট শব্দে অটো রিপ্লাই দিই\n\n"
        "🎁 <b>সম্পূর্ণ ফ্রি!</b>\n\n"
        f"👤 <b>অ্যাডমিন আইডি:</b> @{ADMIN_USERNAME}\n"
        "কোনো সমস্যা হলে এখানে জানাবেন।\n\n"
        f"💬 <b>আমাদের টেলিগ্রাম গ্রুপের লিংক:</b>\n{GROUP_LINK}\n"
        "আমাদের গ্রুপে জয়েন করে পাশে থাকুন ❤️"
    )
    # ১) ছবি + পরিচিতি
    try:
        await msg.reply_photo(START_IMAGE, caption=caption, parse_mode=ParseMode.HTML)
    except TelegramError as e:
        log.warning("স্টার্ট ছবি পাঠানো যায়নি: %s", e)
        await send_html(msg, caption)

    # ২) সব কমান্ড + নিচে বাটন
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(
            "➕ আমাকে আপনার গ্রুপে অ্যাড করুন ➕",
            url=f"https://t.me/{me.username}?startgroup=true&admin={ADMIN_RIGHTS}",
        )],
        [
            InlineKeyboardButton("👤 অ্যাডমিন", url=f"https://t.me/{ADMIN_USERNAME}"),
            InlineKeyboardButton("💬 আমাদের গ্রুপ", url=GROUP_LINK),
        ],
    ])
    await send_html(msg, HELP_TEXT, reply_markup=kb)


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await gate_private(update, context):
        return
    await send_html(update.effective_message, HELP_TEXT)


async def id_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await gate_private(update, context):
        return
    msg = update.effective_message
    lines = [f"💬 চ্যাট আইডি: <code>{update.effective_chat.id}</code>"]
    if update.effective_user:
        lines.append(f"🙋 আপনার আইডি: <code>{update.effective_user.id}</code>")
    if msg.reply_to_message and msg.reply_to_message.from_user:
        u = msg.reply_to_message.from_user
        lines.append(f"👤 {html.escape(u.full_name)}: <code>{u.id}</code>")
    await send_html(msg, "\n".join(lines))


@group_only
async def info_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if msg.reply_to_message or context.args:
        target = await get_target(update, context)
        if not target:
            return
        uid = target[0]
    else:
        uid = update.effective_user.id
    try:
        member = await context.bot.get_chat_member(update.effective_chat.id, uid)
    except TelegramError as e:
        await msg.reply_text(f"❌ তথ্য পাওয়া যায়নি: {e.message}")
        return
    u = member.user
    status_bn = {
        "creator": "👑 মালিক", "administrator": "⭐ অ্যাডমিন", "member": "মেম্বার",
        "restricted": "🔇 রেস্ট্রিক্টেড", "left": "গ্রুপে নেই", "kicked": "🔨 ব্যান",
    }.get(member.status, member.status)
    warns = db.get_chat(update.effective_chat.id)["warns"].get(str(uid), [])
    limit = db.get_chat(update.effective_chat.id)["warn_limit"]
    await send_html(
        msg,
        f"<b>👤 ইউজার তথ্য</b>\n"
        f"নাম: {mention_html(u.id, u.full_name)}\n"
        f"আইডি: <code>{u.id}</code>\n"
        f"ইউজারনেম: {'@' + u.username if u.username else '—'}\n"
        f"স্ট্যাটাস: {status_bn}\n"
        f"ওয়ার্ন: {len(warns)}/{limit}",
    )


@group_only
async def adminlist(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        admins = await context.bot.get_chat_administrators(update.effective_chat.id)
    except TelegramError as e:
        await update.effective_message.reply_text(f"❌ {e.message}")
        return
    lines = []
    for a in admins:
        if a.user.is_bot:
            continue
        icon = "👑" if a.status == ChatMemberStatus.OWNER else "⭐"
        title = f" — <i>{html.escape(a.custom_title)}</i>" if getattr(a, "custom_title", None) else ""
        lines.append(f"{icon} {mention_html(a.user.id, a.user.full_name)}{title}")
    await send_html(update.effective_message, "<b>অ্যাডমিন তালিকা:</b>\n" + "\n".join(lines))


@group_only
async def report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg.reply_to_message:
        await msg.reply_text("যে মেসেজ রিপোর্ট করতে চান সেটাতে রিপ্লাই দিয়ে /report দিন।")
        return
    try:
        admins = await context.bot.get_chat_administrators(update.effective_chat.id)
    except TelegramError:
        admins = []
    tags = "".join(f'<a href="tg://user?id={a.user.id}">​</a>' for a in admins if not a.user.is_bot)
    await msg.reply_to_message.reply_text(
        f"🚨 রিপোর্ট করা হয়েছে! অ্যাডমিনদের জানানো হলো।{tags}", parse_mode=ParseMode.HTML
    )


# =====================================================================
#                          ওয়েলকাম / গুডবাই
# =====================================================================
def format_greeting(template: str, user, chat, count) -> str:
    values = {
        "{first}": html.escape(user.first_name or ""),
        "{name}": html.escape(user.first_name or ""),
        "{last}": html.escape(user.last_name or ""),
        "{fullname}": html.escape(user.full_name),
        "{username}": f"@{user.username}" if user.username else mention_html(user.id, user.first_name),
        "{mention}": mention_html(user.id, user.first_name),
        "{id}": str(user.id),
        "{chatname}": html.escape(chat.title or ""),
        "{count}": str(count),
    }
    for k, v in values.items():
        template = template.replace(k, v)
    return template


_welcomed: dict[tuple[int, int], float] = {}


def _already_welcomed(chat_id: int, user_id: int) -> bool:
    """একই ইউজারকে ৬০ সেকেন্ডের মধ্যে দুইবার ওয়েলকাম দেবে না
    (new_chat_members আর chat_member দুটোই এলে ডুপ্লিকেট আটকানোর জন্য)।"""
    now = time.time()
    for k in [k for k, t in _welcomed.items() if now - t > 60]:
        _welcomed.pop(k, None)
    if (chat_id, user_id) in _welcomed:
        return True
    _welcomed[(chat_id, user_id)] = now
    return False


async def _send_welcome(context, chat, user, reply_to=None):
    data = db.get_chat(chat.id)
    if user.is_bot or not data["welcome_on"]:
        return
    if _already_welcomed(chat.id, user.id):
        return
    count = await get_count(context, chat.id)
    log.info("welcome chat=%s user=%s custom=%s storage=%s", chat.id, user.id, bool(data["welcome"]), STORAGE_STATUS[:2])
    text = format_greeting(data["welcome"] or DEFAULT_WELCOME, user, chat, count)
    opts = dict(
        parse_mode=ParseMode.HTML,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    try:
        if reply_to is not None:
            await reply_to.reply_text(text, **opts)
        else:
            await context.bot.send_message(chat.id, text, **opts)
    except BadRequest as e:
        log.warning("welcome HTML failed (%s), plain text এ পাঠাচ্ছি", e)
        plain = re.sub(r"<[^>]+>", "", text)
        if reply_to is not None:
            await reply_to.reply_text(plain)
        else:
            await context.bot.send_message(chat.id, plain)


async def on_new_members(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    for user in msg.new_chat_members:
        if user.id == context.bot.id:
            await send_html(
                msg,
                f"🎉 <b>{html.escape(chat.title or 'এই গ্রুপে')}</b> এ আমাকে অ্যাড করার জন্য ধন্যবাদ!\n\n"
                "ঠিকমতো কাজ করতে আমাকে <b>অ্যাডমিন</b> বানাতে হবে এবং এই পারমিশনগুলো চালু করতে হবে:\n\n"
                "✅ <b>Delete messages</b> — খারাপ মেসেজ ডিলিট করতে\n"
                "✅ <b>Ban users</b> — ব্যান, মিউট, কিক করতে\n"
                "✅ <b>Pin messages</b> — মেসেজ পিন করতে\n"
                "✅ <b>Invite users via link</b> — মেম্বার আনতে\n"
                "✅ <b>Add new admins</b> — /promote কমান্ডের জন্য\n"
                "☑️ <b>Change group info</b> — ঐচ্ছিক\n\n"
                "<b>কীভাবে অ্যাডমিন বানাবেন:</b>\n"
                "গ্রুপের নামে চাপুন → ✏️ Edit → Administrators → Add Admin → আমাকে সিলেক্ট করুন → "
                "উপরের পারমিশনগুলো চালু করে ✔️ Save করুন।\n\n"
                "অ্যাডমিন হয়ে গেলে মেসেজ বক্সের পাশের <b>/</b> বাটনে চাপলে সব কমান্ড দেখতে পাবেন, অথবা /help দিন।\n\n"
                f"কোনো সমস্যা হলে জানান: @{ADMIN_USERNAME}",
            )
            continue
        await _send_welcome(context, chat, user, reply_to=msg)


async def on_chat_member(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """ব্যাকআপ: জয়েন সার্ভিস মেসেজ লুকানো/মুছে ফেলা থাকলেও (বা অন্য বট ডিলিট করলেও) ওয়েলকাম দেবে।"""
    cm = update.chat_member
    if not cm:
        return
    was = cm.old_chat_member.status
    now = cm.new_chat_member.status
    joined = now in (ChatMemberStatus.MEMBER, ChatMemberStatus.RESTRICTED) and was in (
        ChatMemberStatus.LEFT, ChatMemberStatus.BANNED
    )
    if not joined:
        return
    await _send_welcome(context, cm.chat, cm.new_chat_member.user)


async def on_left_member(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    user = msg.left_chat_member
    if not user or user.is_bot:
        return
    data = db.get_chat(update.effective_chat.id)
    if not data["goodbye_on"]:
        return
    count = await get_count(context, update.effective_chat.id)
    await send_html(msg, format_greeting(data["goodbye"] or DEFAULT_GOODBYE, user, update.effective_chat, count))


def _greeting_text(msg) -> str:
    text = command_text(msg, html_mode=True)
    if not text and msg.reply_to_message:
        r = msg.reply_to_message
        text = (r.text_html or r.caption_html or "").strip()
    return text


@admin_only
async def setwelcome(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    text = _greeting_text(msg)
    if not text:
        await send_html(
            msg,
            "<b>ব্যবহার:</b>\n<code>/setwelcome হ্যালো {first}, {chatname} গ্রুপে স্বাগতম! তুমি আমাদের {count} নম্বর মেম্বার।</code>\n\n"
            "নতুন কেউ জয়েন করলে <code>{first}</code> এর জায়গায় তার নাম বসে যাবে।\n"
            "আরও: <code>{last}</code> <code>{fullname}</code> <code>{username}</code> <code>{mention}</code> "
            "<code>{id}</code> <code>{chatname}</code> <code>{count}</code>",
        )
        return
    if len(text) > 3800:
        await msg.reply_text("❌ মেসেজটা খুব বড় হয়ে গেছে, একটু ছোট করুন।")
        return
    chat_id = update.effective_chat.id
    db.update_chat(chat_id, welcome=text, welcome_on=True)
    # সত্যিই সেভ হয়েছে কিনা ডাটাবেস থেকে আবার পড়ে মিলিয়ে দেখি
    if db.get_chat(chat_id)["welcome"] != text:
        await msg.reply_text("❌ ওয়েলকাম সেভ হয়নি — ডাটাবেসে সমস্যা আছে। /status দিয়ে চেক করুন।")
        return
    note = ""
    if not STORAGE_STATUS.startswith("✅"):
        note = "\n\n⚠️ ডাটাবেস কানেক্টেড নয়, তাই বট রিস্টার্ট হলে এটা মুছে যাবে! /status দিয়ে ডাটাবেস ঠিক করুন।"
    await msg.reply_text(
        "✅ ওয়েলকাম মেসেজ সেট হয়ে গেছে! এখন থেকে নতুন কেউ গ্রুপে ঢুকলেই এটা দেখাবে।\nপ্রিভিউ 👇" + note
    )
    count = await get_count(context, update.effective_chat.id)
    await send_html(msg, format_greeting(text, update.effective_user, update.effective_chat, count))


@admin_only
async def welcome_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _greeting_toggle(update, context, "welcome", DEFAULT_WELCOME, "ওয়েলকাম")


@admin_only
async def resetwelcome(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db.update_chat(update.effective_chat.id, welcome=None)
    await update.effective_message.reply_text("♻️ ওয়েলকাম মেসেজ ডিফল্টে ফেরত গেছে।")


@admin_only
async def setgoodbye(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    text = _greeting_text(msg)
    if not text:
        await send_html(msg, "ব্যবহার: <code>/setgoodbye {first} চলে গেল, ভালো থেকো!</code>")
        return
    db.update_chat(update.effective_chat.id, goodbye=text, goodbye_on=True)
    await msg.reply_text("✅ গুডবাই মেসেজ সেট ও চালু হয়েছে।")


@admin_only
async def goodbye_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _greeting_toggle(update, context, "goodbye", DEFAULT_GOODBYE, "গুডবাই")


@admin_only
async def resetgoodbye(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db.update_chat(update.effective_chat.id, goodbye=None)
    await update.effective_message.reply_text("♻️ গুডবাই মেসেজ ডিফল্টে ফেরত গেছে।")


async def _greeting_toggle(update, context, key, default, label):
    msg = update.effective_message
    chat = update.effective_chat
    arg = context.args[0].lower() if context.args else ""
    if arg in ("on", "yes", "চালু"):
        db.update_chat(chat.id, **{f"{key}_on": True})
        await msg.reply_text(f"✅ {label} মেসেজ চালু করা হলো।")
        return
    if arg in ("off", "no", "বন্ধ"):
        db.update_chat(chat.id, **{f"{key}_on": False})
        await msg.reply_text(f"🔕 {label} মেসেজ বন্ধ করা হলো।")
        return
    data = db.get_chat(chat.id)
    status = "চালু ✅" if data[f"{key}_on"] else "বন্ধ 🔕"
    kind = "আপনার সেট করা ✅" if data[key] else "ডিফল্ট (কিছু সেট করা নেই)"
    await send_html(msg, f"{label}: <b>{status}</b> · ধরন: <b>{kind}</b>\nনিচে প্রিভিউ 👇")
    count = await get_count(context, chat.id)
    await send_html(msg, format_greeting(data[key] or default, update.effective_user, chat, count))


# =====================================================================
#                         ব্যান / কিক / মিউট
# =====================================================================
@admin_only
async def ban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target or not await guard_target(update, context, target[0]):
        return
    uid, name, rest = target
    secs, used = parse_duration(rest)
    secs = secs or 0
    when = "" if not secs else f" ({fmt_duration(secs)} এর জন্য)"
    await run_action(
        update,
        context.bot.ban_chat_member(update.effective_chat.id, uid, until_date=until(secs)),
        f"🔨 {mention_html(uid, name)} কে ব্যান করা হয়েছে{when}।{reason_text(rest[used:])}",
    )


@admin_only
async def tban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target or not await guard_target(update, context, target[0]):
        return
    uid, name, rest = target
    secs, used = parse_duration(rest)
    if not secs:
        await send_html(update.effective_message, "সময় দিন, যেমন: <code>/tban @user 1d</code> (m/h/d/w)")
        return
    await run_action(
        update,
        context.bot.ban_chat_member(update.effective_chat.id, uid, until_date=until(secs)),
        f"⏳ {mention_html(uid, name)} কে {fmt_duration(secs)} এর জন্য ব্যান করা হয়েছে।{reason_text(rest[used:])}",
    )


@admin_only
async def unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, _ = target
    await run_action(
        update,
        context.bot.unban_chat_member(update.effective_chat.id, uid, only_if_banned=True),
        f"✅ {mention_html(uid, name)} কে আনব্যান করা হয়েছে। এখন আবার জয়েন করতে পারবে।",
    )


async def _kick(context, chat_id, uid):
    await context.bot.ban_chat_member(chat_id, uid)
    await context.bot.unban_chat_member(chat_id, uid, only_if_banned=True)


@admin_only
async def kick(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target or not await guard_target(update, context, target[0]):
        return
    uid, name, rest = target
    await run_action(
        update,
        _kick(context, update.effective_chat.id, uid),
        f"👢 {mention_html(uid, name)} কে গ্রুপ থেকে বের করা হয়েছে।{reason_text(rest)}",
    )


@admin_only
async def mute(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target or not await guard_target(update, context, target[0]):
        return
    uid, name, rest = target
    secs, used = parse_duration(rest)
    if secs is None:
        secs = DEFAULT_MUTE_SECONDS  # কিছু না দিলে ২ ঘণ্টা
    await run_action(
        update,
        context.bot.restrict_chat_member(
            update.effective_chat.id, uid, ChatPermissions.no_permissions(), until_date=until(secs)
        ),
        f"🔇 {mention_html(uid, name)} কে {fmt_duration(secs)}"
        f"{'' if not secs else ' এর জন্য'} মিউট করা হয়েছে।{reason_text(rest[used:])}",
    )


async def _default_perms(context, chat_id) -> ChatPermissions:
    try:
        chat = await context.bot.get_chat(chat_id)
        if chat.permissions:
            return chat.permissions
    except TelegramError:
        pass
    return OPEN_PERMS


@admin_only
async def unmute(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, _ = target
    chat_id = update.effective_chat.id
    perms = await _default_perms(context, chat_id)
    await run_action(
        update,
        context.bot.restrict_chat_member(chat_id, uid, perms),
        f"🔊 {mention_html(uid, name)} কে আনমিউট করা হয়েছে।",
    )


# =====================================================================
#                               ওয়ার্ন
# =====================================================================
async def _apply_warn_action(context, chat_id, uid, mode):
    if mode == "kick":
        await _kick(context, chat_id, uid)
        return "গ্রুপ থেকে বের করা হয়েছে 👢"
    if mode == "mute":
        await context.bot.restrict_chat_member(
            chat_id, uid, ChatPermissions.no_permissions(), until_date=until(86400)
        )
        return "১ দিনের জন্য মিউট করা হয়েছে 🔇"
    await context.bot.ban_chat_member(chat_id, uid)
    return "ব্যান করা হয়েছে 🔨"


@admin_only
async def warn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target or not await guard_target(update, context, target[0]):
        return
    uid, name, rest = target
    chat_id = update.effective_chat.id
    data = db.get_chat(chat_id)
    warns = data["warns"]
    reasons = warns.get(str(uid), [])
    reasons.append(" ".join(rest).strip())
    limit = data["warn_limit"]
    msg = update.effective_message

    if len(reasons) >= limit:
        warns.pop(str(uid), None)
        db.update_chat(chat_id, warns=warns)
        try:
            result = await _apply_warn_action(context, chat_id, uid, data["warn_mode"])
            await send_html(msg, f"⚠️ {mention_html(uid, name)} {limit}/{limit} ওয়ার্ন পেয়েছে — {result}")
        except TelegramError as e:
            await msg.reply_text(f"লিমিট পার হয়েছে, কিন্তু অ্যাকশন নিতে পারলাম না: {e.message}")
        return

    warns[str(uid)] = reasons
    db.update_chat(chat_id, warns=warns)
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ ওয়ার্ন সরান (অ্যাডমিন)", callback_data=f"rmwarn:{uid}")]])
    await send_html(
        msg,
        f"⚠️ {mention_html(uid, name)} ওয়ার্ন পেয়েছে ({len(reasons)}/{limit}){reason_text(rest)}",
        reply_markup=kb,
    )


async def rmwarn_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not await is_admin(update, context):
        await query.answer("শুধু অ্যাডমিনরা এটা করতে পারবে।", show_alert=True)
        return
    uid = query.data.split(":", 1)[1]
    chat_id = update.effective_chat.id
    warns = db.get_chat(chat_id)["warns"]
    reasons = warns.get(uid, [])
    if reasons:
        reasons.pop()
        if reasons:
            warns[uid] = reasons
        else:
            warns.pop(uid, None)
        db.update_chat(chat_id, warns=warns)
    await query.answer("ওয়ার্ন সরানো হয়েছে")
    await query.edit_message_text(
        f"✅ ওয়ার্ন সরিয়েছেন {mention_html(query.from_user.id, query.from_user.full_name)}।",
        parse_mode=ParseMode.HTML,
    )


@group_only
async def warns_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if msg.reply_to_message or context.args:
        target = await get_target(update, context)
        if not target:
            return
        uid, name, _ = target
    else:
        uid, name = update.effective_user.id, update.effective_user.full_name
    data = db.get_chat(update.effective_chat.id)
    reasons = data["warns"].get(str(uid), [])
    if not reasons:
        await send_html(msg, f"{mention_html(uid, name)} এর কোনো ওয়ার্ন নেই ✅")
        return
    lines = "\n".join(f"{i}. {html.escape(r) or '—'}" for i, r in enumerate(reasons, 1))
    await send_html(msg, f"{mention_html(uid, name)} এর ওয়ার্ন: {len(reasons)}/{data['warn_limit']}\n{lines}")


@admin_only
async def rmwarn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, _ = target
    chat_id = update.effective_chat.id
    warns = db.get_chat(chat_id)["warns"]
    reasons = warns.get(str(uid), [])
    if not reasons:
        await send_html(update.effective_message, f"{mention_html(uid, name)} এর কোনো ওয়ার্ন নেই।")
        return
    reasons.pop()
    if reasons:
        warns[str(uid)] = reasons
    else:
        warns.pop(str(uid), None)
    db.update_chat(chat_id, warns=warns)
    await send_html(update.effective_message, f"✅ {mention_html(uid, name)} এর একটা ওয়ার্ন সরানো হয়েছে ({len(reasons)} বাকি)।")


@admin_only
async def resetwarns(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, _ = target
    chat_id = update.effective_chat.id
    warns = db.get_chat(chat_id)["warns"]
    warns.pop(str(uid), None)
    db.update_chat(chat_id, warns=warns)
    await send_html(update.effective_message, f"♻️ {mention_html(uid, name)} এর সব ওয়ার্ন মুছে ফেলা হয়েছে।")


@admin_only
async def setwarnlimit(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    arg = (context.args[0].translate(BN_DIGITS) if context.args else "")
    if not arg.isdigit() or not 1 <= int(arg) <= 20:
        await msg.reply_text(f"ব্যবহার: /setwarnlimit 3  (১ থেকে ২০)\nএখনকার লিমিট: {db.get_chat(update.effective_chat.id)['warn_limit']}")
        return
    db.update_chat(update.effective_chat.id, warn_limit=int(arg))
    await msg.reply_text(f"✅ ওয়ার্ন লিমিট {arg} সেট হয়েছে।")


@admin_only
async def setwarnmode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    mode = context.args[0].lower() if context.args else ""
    if mode not in ("ban", "kick", "mute"):
        await msg.reply_text(f"ব্যবহার: /setwarnmode ban | kick | mute\nএখন: {db.get_chat(update.effective_chat.id)['warn_mode']}")
        return
    db.update_chat(update.effective_chat.id, warn_mode=mode)
    await msg.reply_text(f"✅ লিমিট পার হলে এখন থেকে: {mode}")


# =====================================================================
#                            ব্ল্যাকলিস্ট
# =====================================================================
def parse_words(text: str) -> list[str]:
    """/blacklist spam link  -> ['spam', 'link']   (স্পেস, কমা বা নতুন লাইন দিয়ে আলাদা)
    /blacklist "free money"  -> ['free money']      (পুরো বাক্য রাখতে কোটেশনে লিখুন)"""
    words = []
    for m in re.finditer(r'["“]([^"”]+)["”]|([^\s,]+)', text):
        w = (m.group(1) or m.group(2) or "").strip()
        if w:
            words.append(w)
    return words


@admin_only
async def blacklist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    words = parse_words(command_text(msg))
    if not words:
        current = db.get_chat(chat.id)["blacklist"]
        if not current:
            await msg.reply_text("এই গ্রুপে কোনো ব্ল্যাকলিস্ট নেই।\nযোগ করতে: /blacklist শব্দ১ শব্দ২\nবাক্য দিতে: /blacklist \"free money\"\n(অ্যাডমিনদের মেসেজ ডিলিট হয় না — টেস্ট করতে সাধারণ মেম্বার দিয়ে দেখুন)")
            return
        items = "\n".join(f"• <code>{html.escape(w)}</code>" for w in current)
        await send_html(msg, f"<b>🚫 ব্ল্যাকলিস্ট ({len(current)}টি):</b>\n{items}")
        return
    added = db.add_blacklist(chat.id, words)
    if added:
        items = ", ".join(f"<code>{html.escape(w)}</code>" for w in added)
        await send_html(msg, f"✅ ব্ল্যাকলিস্টে যোগ হয়েছে: {items}")
    else:
        await msg.reply_text("এগুলো আগে থেকেই ব্ল্যাকলিস্টে আছে।")


@admin_only
async def unblacklist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    words = parse_words(command_text(msg))
    if not words:
        await msg.reply_text("ব্যবহার: /unblacklist শব্দ")
        return
    removed = db.remove_blacklist(update.effective_chat.id, words)
    if removed:
        items = ", ".join(f"<code>{html.escape(w)}</code>" for w in removed)
        await send_html(msg, f"🗑 ব্ল্যাকলিস্ট থেকে সরানো হয়েছে: {items}")
    else:
        await msg.reply_text("এই শব্দ ব্ল্যাকলিস্টে নেই।")


@admin_only
async def clearblacklist(update: Update, context: ContextTypes.DEFAULT_TYPE):
    db.update_chat(update.effective_chat.id, blacklist=[])
    await update.effective_message.reply_text("🧹 পুরো ব্ল্যাকলিস্ট মুছে ফেলা হয়েছে।")


# =====================================================================
#                         ফিল্টার (অটো রিপ্লাই)
# =====================================================================
def split_keyword(text: str):
    """'"good night" reply' বা 'hi reply' -> (keyword, reply)"""
    text = text.strip()
    m = re.match(r'^["“](.+?)["”]\s*(.*)$', text, re.S)
    if m:
        return m.group(1).strip(), m.group(2).strip()
    parts = text.split(None, 1)
    return (parts[0], parts[1].strip()) if len(parts) == 2 else (parts[0] if parts else "", "")


@admin_only
async def filter_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    keyword, _ = split_keyword(command_text(msg))
    # রিপ্লাইটা HTML সহ নিই যাতে বোল্ড/লিংক থাকে
    _, reply_html = split_keyword(command_text(msg, html_mode=True))
    if not reply_html and msg.reply_to_message:
        reply_html = (msg.reply_to_message.text_html or msg.reply_to_message.caption_html or "").strip()
    if not keyword or not reply_html:
        await send_html(
            msg,
            "ব্যবহার:\n<code>/filter hi হ্যালো! কেমন আছো?</code>\n"
            "<code>/filter \"good night\" শুভ রাত্রি 🌙</code>\n"
            "কেউ মেসেজে ওই শব্দ লিখলে বট নিজে থেকে রিপ্লাই দেবে।",
        )
        return
    chat_id = update.effective_chat.id
    flt = [f for f in db.get_chat(chat_id)["filters"] if f["k"].casefold() != keyword.casefold()]
    flt.append({"k": keyword, "r": reply_html})
    db.update_chat(chat_id, filters=flt)
    await send_html(msg, f"✅ ফিল্টার সেভ হয়েছে: <code>{html.escape(keyword)}</code>")


@group_only
async def filters_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    flt = db.get_chat(update.effective_chat.id)["filters"]
    if not flt:
        await update.effective_message.reply_text("কোনো ফিল্টার নেই। যোগ করতে: /filter শব্দ রিপ্লাই")
        return
    items = "\n".join(f"• <code>{html.escape(f['k'])}</code>" for f in flt)
    await send_html(update.effective_message, f"<b>💬 ফিল্টার ({len(flt)}টি):</b>\n{items}")


@admin_only
async def stop_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    keyword, _ = split_keyword(command_text(msg))
    if not keyword:
        await msg.reply_text("ব্যবহার: /stop শব্দ")
        return
    chat_id = update.effective_chat.id
    flt = db.get_chat(chat_id)["filters"]
    new = [f for f in flt if f["k"].casefold() != keyword.casefold()]
    if len(new) == len(flt):
        await msg.reply_text("এই নামে কোনো ফিল্টার নেই।")
        return
    db.update_chat(chat_id, filters=new)
    await send_html(msg, f"🗑 ফিল্টার মুছে ফেলা হয়েছে: <code>{html.escape(keyword)}</code>")


# =====================================================================
#                                 লক
# =====================================================================
LOCK_TYPES = ["all", "link", "sticker", "gif", "photo", "video", "voice", "audio",
              "document", "forward", "poll", "media"]
MEDIA_TYPES = {"photo", "video", "voice", "audio", "document", "gif", "videonote"}
OPEN_PERMS = ChatPermissions(
    can_send_messages=True, can_send_audios=True, can_send_documents=True, can_send_photos=True,
    can_send_videos=True, can_send_video_notes=True, can_send_voice_notes=True, can_send_polls=True,
    can_send_other_messages=True, can_add_web_page_previews=True, can_invite_users=True,
)


def message_types(msg) -> set[str]:
    t = set()
    if msg.sticker:
        t.add("sticker")
    if msg.animation:
        t.add("gif")
    elif msg.document:
        t.add("document")
    if msg.photo:
        t.add("photo")
    if msg.video:
        t.add("video")
    if msg.video_note:
        t.add("videonote")
    if msg.voice:
        t.add("voice")
    if msg.audio:
        t.add("audio")
    if msg.poll:
        t.add("poll")
    if msg.forward_origin:
        t.add("forward")
    for ent in list(msg.entities or []) + list(msg.caption_entities or []):
        if ent.type in (MessageEntity.URL, MessageEntity.TEXT_LINK):
            t.add("link")
    if t & MEDIA_TYPES:
        t.add("media")
    return t


@admin_only
async def lock_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _set_lock(update, context, True)


@admin_only
async def unlock_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await _set_lock(update, context, False)


async def _set_lock(update, context, locking: bool):
    msg = update.effective_message
    chat_id = update.effective_chat.id
    types = [a.lower() for a in context.args or []]
    bad = [t for t in types if t not in LOCK_TYPES]
    if not types or bad:
        await send_html(
            msg,
            f"ব্যবহার: <code>/{'lock' if locking else 'unlock'} link</code>\n"
            f"টাইপ: {', '.join(LOCK_TYPES)}",
        )
        return
    if "all" in types:
        perms = ChatPermissions.no_permissions() if locking else await _default_perms_open(context, chat_id)
        ok = await run_action(
            update, context.bot.set_chat_permissions(chat_id, perms),
            "🔒 পুরো গ্রুপ লক — এখন শুধু অ্যাডমিনরা মেসেজ দিতে পারবে।" if locking else "🔓 গ্রুপ আনলক করা হয়েছে।",
        )
        if not ok:
            return
        types = [t for t in types if t != "all"]
        if not types:
            return
    locks = set(db.get_chat(chat_id)["locks"])
    locks = locks | set(types) if locking else locks - set(types)
    db.update_chat(chat_id, locks=sorted(locks))
    icon = "🔒" if locking else "🔓"
    await msg.reply_text(f"{icon} {'লক' if locking else 'আনলক'} করা হয়েছে: {', '.join(types)}")


async def _default_perms_open(context, chat_id):
    return OPEN_PERMS


@group_only
async def locks_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    locks = db.get_chat(update.effective_chat.id)["locks"]
    lines = [f"{'🔒' if t in locks else '🔓'} {t}" for t in LOCK_TYPES if t != "all"]
    await update.effective_message.reply_text("লক অবস্থা:\n" + "\n".join(lines))


# =====================================================================
#                            অ্যান্টি-ফ্লাড
# =====================================================================
@admin_only
async def setflood(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    arg = context.args[0].lower().translate(BN_DIGITS) if context.args else ""
    if arg in ("off", "no", "বন্ধ"):
        arg = "0"
    if not arg.isdigit() or (int(arg) != 0 and int(arg) < 3):
        cur = db.get_chat(update.effective_chat.id)["flood"]
        await msg.reply_text(f"ব্যবহার: /setflood 5  (কমপক্ষে ৩, বন্ধ করতে 0)\nএখন: {cur or 'বন্ধ'}")
        return
    db.update_chat(update.effective_chat.id, flood=int(arg))
    if int(arg):
        await msg.reply_text(f"✅ অ্যান্টি-ফ্লাড চালু: পরপর {arg}টার বেশি মেসেজ দিলে ১ ঘণ্টা মিউট।")
    else:
        await msg.reply_text("🔕 অ্যান্টি-ফ্লাড বন্ধ।")


# =====================================================================
#                   সব মেসেজ চেক (ব্ল্যাকলিস্ট/লক/ফ্লাড/ফিল্টার)
# =====================================================================
async def guard_messages(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    if not msg or not update.effective_user:
        return
    data = db.get_chat(chat.id)
    text = msg.text or msg.caption or ""
    uid = update.effective_user.id

    # ১) লক
    locked = set(data["locks"]) & message_types(msg)
    # ২) ব্ল্যাকলিস্ট
    # টেক্সটের সাথে লুকানো লিংকের URL-ও চেক হবে
    hidden = " ".join(
        e.url for e in list(msg.entities or []) + list(msg.caption_entities or [])
        if e.type == MessageEntity.TEXT_LINK and e.url
    )
    low = f"{text} {hidden}".casefold()
    bl_hit = any(w.casefold() in low for w in data["blacklist"] if w.strip())
    if (locked or bl_hit) and not await is_admin(update, context):
        try:
            await msg.delete()
        except TelegramError as e:
            log.warning("মেসেজ ডিলিট করা যায়নি (বটকে 'Delete messages' পারমিশন দিন): %s", e)
            return
        if bl_hit:
            try:
                note = await context.bot.send_message(
                    chat.id,
                    f"🚫 {mention_html(uid, update.effective_user.full_name)}, ব্ল্যাকলিস্টেড শব্দ থাকায় আপনার মেসেজ ডিলিট করা হয়েছে।",
                    parse_mode=ParseMode.HTML,
                )

                async def _rm():
                    await asyncio.sleep(6)
                    try:
                        await note.delete()
                    except TelegramError:
                        pass

                context.application.create_task(_rm())
            except TelegramError:
                pass
        return

    # ৩) ফ্লাড
    limit = data["flood"]
    if limit and update.message:  # এডিট করা মেসেজ গোনা হবে না
        state = _flood_state.get(chat.id)
        if state and state[0] == uid:
            state[1] += 1
        else:
            state = [uid, 1]
            _flood_state[chat.id] = state
        if state[1] > limit and not await is_admin(update, context):
            _flood_state.pop(chat.id, None)
            try:
                await context.bot.restrict_chat_member(
                    chat.id, uid, ChatPermissions.no_permissions(), until_date=until(FLOOD_MUTE_SECONDS)
                )
                await send_html(
                    msg, f"🌊 {mention_html(uid, update.effective_user.full_name)} ফ্লাড করছিল — ১ ঘণ্টার জন্য মিউট।"
                )
            except TelegramError as e:
                log.warning("flood mute failed: %s", e)
            return

    # ৪) ফিল্টার (অটো রিপ্লাই)
    if text and not text.startswith(("/", "!")):
        for f in data["filters"]:
            if f["k"].casefold() in low:
                await send_html(msg, f["r"])
                break


# =====================================================================
#                      প্রমোট / পিন / ডিলিট / রুলস
# =====================================================================
@admin_only
async def promote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, rest = target
    chat_id = update.effective_chat.id
    title = " ".join(rest)[:16]

    async def do():
        await context.bot.promote_chat_member(
            chat_id, uid,
            can_manage_chat=True, can_delete_messages=True, can_restrict_members=True,
            can_pin_messages=True, can_invite_users=True, can_manage_video_chats=True,
            can_change_info=False, can_promote_members=False,
        )
        if title:
            try:
                await context.bot.set_chat_administrator_custom_title(chat_id, uid, title)
            except TelegramError:
                pass

    if await run_action(update, do(), f"⭐ {mention_html(uid, name)} কে অ্যাডমিন বানানো হয়েছে।"):
        _admin_cache.pop((chat_id, uid), None)


@admin_only
async def demote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    target = await get_target(update, context)
    if not target:
        return
    uid, name, _ = target
    chat_id = update.effective_chat.id
    coro = context.bot.promote_chat_member(
        chat_id, uid,
        can_manage_chat=False, can_delete_messages=False, can_restrict_members=False,
        can_pin_messages=False, can_invite_users=False, can_manage_video_chats=False,
        can_change_info=False, can_promote_members=False,
    )
    if await run_action(update, coro, f"⬇️ {mention_html(uid, name)} কে অ্যাডমিন থেকে সরানো হয়েছে।"):
        _admin_cache.pop((chat_id, uid), None)


@admin_only
async def pin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg.reply_to_message:
        await msg.reply_text("যে মেসেজ পিন করতে চান সেটাতে রিপ্লাই দিয়ে /pin দিন।")
        return
    loud = bool(context.args and context.args[0].lower() in ("loud", "notify"))
    await run_action(update, msg.reply_to_message.pin(disable_notification=not loud), "📌 পিন করা হয়েছে।")


@admin_only
async def unpin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    coro = msg.reply_to_message.unpin() if msg.reply_to_message else context.bot.unpin_chat_message(update.effective_chat.id)
    await run_action(update, coro, "📍 আনপিন করা হয়েছে।")


@admin_only
async def del_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg.reply_to_message:
        await msg.reply_text("যে মেসেজ ডিলিট করতে চান সেটাতে রিপ্লাই দিয়ে /del দিন।")
        return
    try:
        await msg.reply_to_message.delete()
        await msg.delete()
    except TelegramError as e:
        await msg.reply_text(f"❌ ডিলিট করা যায়নি: {e.message}")


@admin_only
async def purge(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg.reply_to_message:
        await msg.reply_text("যেখান থেকে ডিলিট শুরু করতে চান সেই মেসেজে রিপ্লাই দিয়ে /purge দিন।")
        return
    chat_id = update.effective_chat.id
    ids = list(range(msg.reply_to_message.message_id, msg.message_id + 1))
    for i in range(0, len(ids), 100):
        try:
            await context.bot.delete_messages(chat_id, ids[i:i + 100])
        except TelegramError as e:
            log.warning("purge error: %s", e)
    done = await context.bot.send_message(chat_id, f"🧹 {len(ids)}টি মেসেজ পার্জ করা হয়েছে।")

    async def cleanup():
        await asyncio.sleep(4)
        try:
            await done.delete()
        except TelegramError:
            pass

    context.application.create_task(cleanup())


@admin_only
async def setrules(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    text = _greeting_text(msg)
    if not text:
        await msg.reply_text("ব্যবহার: /setrules এখানে নিয়মগুলো লিখুন")
        return
    db.update_chat(update.effective_chat.id, rules=text)
    await msg.reply_text("✅ রুলস সেট হয়েছে। দেখতে /rules")


@group_only
async def rules_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    rules = db.get_chat(update.effective_chat.id)["rules"]
    if not rules:
        await msg.reply_text("এই গ্রুপে এখনো কোনো রুলস সেট করা হয়নি।")
        return
    await send_html(msg, f"<b>📜 {html.escape(update.effective_chat.title or '')} — নিয়মাবলি</b>\n\n{rules}")


# =====================================================================
#                 /complaint — অ্যাডমিনদের ইনবক্সে অভিযোগ পাঠানো
# =====================================================================
_complaint_last: dict[tuple[int, int], float] = {}
# অতিরিক্ত যাদের ইনবক্সে অভিযোগ যাবে (ঐচ্ছিক): Render এ COMPLAINT_CHAT_IDS=123456,789012
EXTRA_COMPLAINT_IDS = [
    int(x) for x in re.split(r"[,\s]+", os.environ.get("COMPLAINT_CHAT_IDS", "")) if x.strip().lstrip("-").isdigit()
]


def _who(u) -> str:
    if not u:
        return "অজানা (চ্যানেল/অ্যানোনিমাস)"
    uname = f"@{html.escape(u.username)}" if u.username else "নেই"
    return (
        f"{mention_html(u.id, u.full_name)}\n"
        f"   ইউজারনেম: {uname}\n"
        f"   ইউজার আইডি: <code>{u.id}</code>"
    )


@group_only
async def complaint(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    text = command_text(msg)
    rep = msg.reply_to_message
    if not text and not rep:
        await send_html(
            msg,
            "📝 <b>অ্যাডমিনকে অভিযোগ জানাতে</b> লিখুন:\n"
            "<code>/complaint আপনার সমস্যা বা অভিযোগ</code>\n\n"
            "কারো মেসেজ নিয়ে অভিযোগ থাকলে সেই মেসেজে <b>রিপ্লাই</b> দিয়ে লিখুন:\n"
            "<code>/complaint কারণ</code>",
        )
        return
    now = time.time()
    if now - _complaint_last.get((chat.id, user.id), 0) < 60:
        await msg.reply_text("⏳ একটু অপেক্ষা করুন, ১ মিনিট পর আবার অভিযোগ পাঠাতে পারবেন।")
        return
    _complaint_last[(chat.id, user.id)] = now

    bd_time = datetime.now(timezone(timedelta(hours=6))).strftime("%d-%m-%Y %I:%M %p")
    body = (
        "🚨 <b>নতুন অভিযোগ</b>\n\n"
        f"👥 গ্রুপ: <b>{html.escape(chat.title or '')}</b>\n"
        f"🆔 গ্রুপ আইডি: <code>{chat.id}</code>\n"
        f"🕒 সময়: {bd_time} (BD)\n\n"
        f"👤 <b>অভিযোগকারী:</b>\n{_who(user)}\n\n"
        f"📝 <b>অভিযোগ:</b>\n{html.escape(text) if text else '—'}"
    )
    if rep:
        snippet = (rep.text or rep.caption or "[মিডিয়া/অন্য ধরনের মেসেজ]")[:300]
        body += (
            f"\n\n🎯 <b>যে মেসেজ নিয়ে অভিযোগ:</b>\n"
            f"পাঠিয়েছে: {_who(rep.from_user)}\n"
            f"মেসেজ: {html.escape(snippet)}"
        )
    link = (rep or msg).link
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("💬 মেসেজে যান", url=link)]]) if link else None

    try:
        admins = await context.bot.get_chat_administrators(chat.id)
    except TelegramError:
        admins = []
    recipients = {a.user.id for a in admins if not a.user.is_bot} | set(EXTRA_COMPLAINT_IDS)
    delivered = 0
    for rid in recipients:
        try:
            await context.bot.send_message(
                rid, body, parse_mode=ParseMode.HTML,
                link_preview_options=LinkPreviewOptions(is_disabled=True), reply_markup=kb,
            )
            delivered += 1
        except TelegramError:
            pass  # ওই অ্যাডমিন বটে এখনো /start দেননি

    if delivered:
        await msg.reply_text(f"✅ আপনার অভিযোগ {delivered} জন অ্যাডমিনের ইনবক্সে পাঠানো হয়েছে। ধন্যবাদ!")
    else:
        tags = "".join(f'<a href="tg://user?id={a.user.id}">​</a>' for a in admins if not a.user.is_bot)
        await send_html(
            msg,
            "🚨 অভিযোগ গ্রহণ করা হয়েছে, অ্যাডমিনদের জানানো হলো।" + tags,
        )
        log.warning("complaint: কারো ইনবক্সে পাঠানো যায়নি — অ্যাডমিনদের বটে /start দিতে হবে")


# =====================================================================
#                 "তোমাকে কে তৈরি করেছে?" — বটের মেসেজে রিপ্লাই দিলে
# =====================================================================
_ASK_BN = ("তৈরি", "বানিয়", "বানাইছ", "বানাল", "বানান", "ডেভেলপ", "মালিক", "ক্রিয়েট")
_ASK_EN = ("who made", "who created", "who built", "who developed", "who is your", "who's your",
           "your developer", "your creator", "your owner", "made you", "created you", "built you")


async def creator_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    r = msg.reply_to_message
    if not msg.text or not r or not r.from_user or r.from_user.id != context.bot.id:
        return
    low = msg.text.casefold()
    bn_hit = any(w in low for w in _ASK_BN) and ("কে" in low or "কার" in low or "কোন" in low)
    if bn_hit or any(p in low for p in _ASK_EN):
        await send_html(msg, f"🤖 আমাকে <b>{DEVELOPER_NAME}</b> তৈরি করেছে।")


# =====================================================================
#                              স্টার্টআপ
# =====================================================================
async def post_init(app: Application):
    await app.bot.set_my_commands([BotCommand(c, d) for c, d in PRIVATE_COMMANDS], scope=BotCommandScopeDefault())
    # যেকোনো গ্রুপে "/" বাটনে সব কমান্ড দেখাবে
    await app.bot.set_my_commands([BotCommand(c, d) for c, d in GROUP_COMMANDS], scope=BotCommandScopeAllGroupChats())
    await app.bot.set_chat_menu_button(menu_button=MenuButtonCommands())
    me = await app.bot.get_me()
    log.info("বট চালু হয়েছে: @%s", me.username)


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    """কোনো কমান্ডে সমস্যা হলে চুপ না থেকে চ্যাটে জানায়।"""
    log.error("Error while handling update", exc_info=context.error)
    if isinstance(update, Update) and update.effective_message:
        err = context.error
        try:
            await update.effective_message.reply_text(
                f"⚠️ কমান্ডটা চালাতে সমস্যা হয়েছে:\n{type(err).__name__}: {str(err)[:200]}\n\n"
                f"/status দিয়ে চেক করুন, অথবা অ্যাডমিনকে জানান: @{ADMIN_USERNAME}"
            )
        except TelegramError:
            pass


async def status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """বট ঠিকমতো সেটআপ হয়েছে কিনা চেক করে।"""
    if not await gate_private(update, context):
        return
    msg = update.effective_message
    chat = update.effective_chat
    me = await context.bot.get_me()
    lines = ["<b>🩺 বট স্ট্যাটাস</b>", "", f"💾 ডাটাবেস: {html.escape(STORAGE_STATUS)}"]
    if me.can_read_all_group_messages:
        lines.append("👁 Privacy mode: ✅ বন্ধ (সব মেসেজ পড়তে পারি)")
    else:
        lines.append("👁 Privacy mode: ⚠️ চালু — @BotFather এ /setprivacy → Disable করুন, "
                     "অথবা আমাকে অ্যাডমিন বানান (নইলে ব্ল্যাকলিস্ট/ফিল্টার কাজ করবে না)")
    if chat.type != ChatType.PRIVATE:
        try:
            m = await context.bot.get_chat_member(chat.id, me.id)
        except TelegramError as e:
            m = None
            lines.append(f"❌ নিজের পারমিশন দেখতে পারিনি: {html.escape(e.message)}")
        if m is not None:
            if m.status != ChatMemberStatus.ADMINISTRATOR:
                lines.append("⭐ অ্যাডমিন: ❌ আমি এই গ্রুপে অ্যাডমিন নই! আগে অ্যাডমিন বানান।")
            else:
                def ok(v):
                    return "✅" if v else "❌"
                lines += [
                    "⭐ অ্যাডমিন: ✅",
                    f"   {ok(m.can_delete_messages)} Delete messages",
                    f"   {ok(m.can_restrict_members)} Ban users",
                    f"   {ok(m.can_pin_messages)} Pin messages",
                    f"   {ok(m.can_invite_users)} Invite users",
                    f"   {ok(m.can_promote_members)} Add new admins",
                ]
        you_admin = await is_admin(update, context)
        lines.append(f"🙋 আপনি অ্যাডমিন: {'✅' if you_admin else '❌ (মডারেশন কমান্ড শুধু অ্যাডমিনদের জন্য)'}")
    await send_html(msg, "\n".join(lines))


COMMANDS = {
    "start": start, "help": help_cmd, "id": id_cmd, "info": info_cmd, "status": status_cmd,
    "adminlist": adminlist, "admins": adminlist, "report": report, "complaint": complaint, "complain": complaint,
    "setwelcome": setwelcome, "welcome": welcome_cmd, "resetwelcome": resetwelcome,
    "setgoodbye": setgoodbye, "goodbye": goodbye_cmd, "resetgoodbye": resetgoodbye,
    "ban": ban, "tban": tban, "unban": unban, "kick": kick,
    "mute": mute, "tmute": mute, "unmute": unmute,
    "warn": warn, "warns": warns_cmd, "rmwarn": rmwarn, "unwarn": rmwarn,
    "resetwarns": resetwarns, "setwarnlimit": setwarnlimit, "setwarnmode": setwarnmode,
    "blacklist": blacklist_cmd, "addblacklist": blacklist_cmd,
    "unblacklist": unblacklist_cmd, "rmblacklist": unblacklist_cmd, "clearblacklist": clearblacklist,
    "filter": filter_cmd, "filters": filters_cmd, "stop": stop_cmd,
    "lock": lock_cmd, "unlock": unlock_cmd, "locks": locks_cmd, "setflood": setflood,
    "promote": promote, "demote": demote,
    "addadmin": promote, "setadmin": promote, "makeadmin": promote,
    "removeadmin": demote, "unadmin": demote, "rmadmin": demote,
    "pin": pin, "unpin": unpin, "del": del_cmd, "purge": purge,
    "setrules": setrules, "rules": rules_cmd,
}
# '/' ছাড়া শুধু শব্দ লিখলেও যেগুলো কাজ করবে (যেমন: Ban @user, Mute @user 1d)
BARE_WORD_COMMANDS = ["ban", "tban", "unban", "kick", "mute", "unmute", "warn", "promote", "demote",
                      "addadmin", "removeadmin"]


def main():
    if not TOKEN:
        raise SystemExit("BOT_TOKEN environment variable সেট করা নেই!")

    app = ApplicationBuilder().token(TOKEN).post_init(post_init).build()

    # ইউজারনেম মনে রাখা — সবার আগে, অন্য হ্যান্ডলার আটকায় না
    app.add_handler(TypeHandler(Update, record_users), group=-1)

    # /ban (বড়/ছোট হাতের অক্ষর যেকোনো) এবং !ban
    for name, fn in COMMANDS.items():
        app.add_handler(CommandHandler(name, fn))
    app.add_handler(PrefixHandler("!", list(COMMANDS), _dispatch_prefix))
    # শুধু "Ban @user"
    app.add_handler(PrefixHandler("", BARE_WORD_COMMANDS, bare_word(_dispatch_prefix)))

    app.add_handler(CallbackQueryHandler(rmwarn_button, pattern=r"^rmwarn:\d+$"))
    app.add_handler(CallbackQueryHandler(verify_join, pattern=r"^verify_join$"))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND & filters.REPLY, creator_reply), group=2
    )
    app.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, on_new_members))
    app.add_handler(MessageHandler(filters.StatusUpdate.LEFT_CHAT_MEMBER, on_left_member))
    app.add_handler(ChatMemberHandler(on_chat_member, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(
        MessageHandler(filters.ChatType.GROUPS & ~filters.StatusUpdate.ALL, guard_messages), group=1
    )
    app.add_error_handler(on_error)

    base_url = os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("WEBHOOK_URL")
    if base_url:
        asyncio.run(run_webhook_server(app, base_url.rstrip("/")))
    else:
        log.info("Polling মোডে চলছে (লোকাল টেস্ট)")
        app.run_polling(allowed_updates=Update.ALL_TYPES)


async def run_webhook_server(app: Application, base_url: str):
    """নিজস্ব ওয়েব সার্ভার:
    /         -> "Bot is running" (cron-job.org দিয়ে পিং করলে বট ঘুমাবে না)
    /webhook  -> টেলিগ্রামের আপডেট
    """
    import tornado.httpserver
    import tornado.web

    port = int(os.environ.get("PORT", "10000"))
    secret = hashlib.sha256(TOKEN.encode()).hexdigest()[:32]

    class Health(tornado.web.RequestHandler):
        def get(self):
            self.write("Bot is running ✅")

        def head(self):
            self.set_status(200)

    class Hook(tornado.web.RequestHandler):
        async def post(self):
            if self.request.headers.get("X-Telegram-Bot-Api-Secret-Token") != secret:
                self.set_status(403)
                return
            try:
                data = json.loads(self.request.body)
                await app.update_queue.put(Update.de_json(data, app.bot))
            except Exception as e:  # noqa: BLE001
                log.warning("খারাপ আপডেট: %s", e)
            self.write("ok")

    web = tornado.web.Application([(r"/", Health), (r"/webhook", Hook)])
    server = tornado.httpserver.HTTPServer(web)
    server.listen(port, address="0.0.0.0")

    async with app:
        await post_init(app)
        await app.bot.set_webhook(
            url=f"{base_url}/webhook", secret_token=secret, allowed_updates=Update.ALL_TYPES
        )
        await app.start()
        log.info("Webhook মোডে চলছে: %s (port %s)", base_url, port)
        try:
            await asyncio.Event().wait()  # সবসময় চালু থাকবে
        finally:
            await app.stop()
            server.stop()


async def _dispatch_prefix(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """!ban বা Ban — প্রথম শব্দ দেখে সঠিক কমান্ড চালায়।"""
    word = (update.effective_message.text or "").split()[0].lstrip("!").lower()
    fn = COMMANDS.get(word)
    if fn:
        await fn(update, context)


if __name__ == "__main__":
    main()
