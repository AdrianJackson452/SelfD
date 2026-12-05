import asyncio
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import aiosqlite
from telethon import TelegramClient, events, Button
from telethon.errors import (
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
)
from telethon.sessions import StringSession
from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument

# ---------- Config ----------
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
DATABASE_PATH = os.environ.get("DATABASE_PATH", "downloader.db")
TEMP_DIR = Path(os.environ.get("TEMP_DIR", "temp_media"))

BOT_API_ID = int(os.environ.get("BOT_API_ID", "2040"))
BOT_API_HASH = os.environ.get("BOT_API_HASH", "b18441a1ff607e10a989891a5462e627")

DEFAULT_SAVE_TARGET = "me"
PENDING_TTL_SECONDS = 30 * 60
TEMP_FILE_TTL_SECONDS = 24 * 3600

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN env var is required")
if not OWNER_ID:
    raise RuntimeError("OWNER_ID env var is required")

TEMP_DIR.mkdir(exist_ok=True, parents=True)
Path(DATABASE_PATH).parent.mkdir(exist_ok=True, parents=True)
LOGIN_LOCK = asyncio.Lock()


# ---------- Health server ----------
async def health_server():
    """Tiny HTTP server so Render Web Service is satisfied.
       NOT a webhook — Telegram never calls this."""
    from aiohttp import web

    async def root(request):
        return web.Response(text="OK")

    async def health(request):
        return web.json_response({
            "ok": True,
            "user_logged_in": state.user_client is not None,
            "pending": len(state.pendings),
        })

    app = web.Application()
    app.router.add_get("/", root)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", "8000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"[health] HTTP listening on 0.0.0.0:{port}")


# ---------- Database ----------
DB_INIT_SQL = """
CREATE TABLE IF NOT EXISTS session (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    api_id INTEGER NOT NULL,
    api_hash TEXT NOT NULL,
    phone TEXT NOT NULL,
    session_string TEXT NOT NULL,
    password TEXT,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pending_media (
    unique_id TEXT PRIMARY KEY,
    sender_id INTEGER,
    sender_name TEXT,
    chat_id INTEGER,
    message_id INTEGER,
    media_type TEXT,
    caption TEXT,
    received_at REAL,
    save_target TEXT
);
"""


async def db_execute(q, p=()):
    async with aiosqlite.connect(DATABASE_PATH) as db:
        await db.execute(q, p)
        await db.commit()


async def db_fetchone(q, p=()):
    async with aiosqlite.connect(DATABASE_PATH) as db:
        async with db.execute(q, p) as cur:
            return await cur.fetchone()


async def db_fetchall(q, p=()):
    async with aiosqlite.connect(DATABASE_PATH) as db:
        async with db.execute(q, p) as cur:
            return await cur.fetchall()


async def init_db():
    async with aiosqlite.connect(DATABASE_PATH) as db:
        await db.executescript(DB_INIT_SQL)
        await db.commit()


async def save_session_db(api_id, api_hash, phone, session_string, password=None):
    await db_execute(
        "INSERT OR REPLACE INTO session "
        "(id, api_id, api_hash, phone, session_string, password, created_at) "
        "VALUES (1, ?, ?, ?, ?, ?, ?)",
        (api_id, api_hash, phone, session_string, password, time.time()),
    )


async def load_session_db():
    return await db_fetchone(
        "SELECT api_id, api_hash, phone, session_string, password FROM session WHERE id=1"
    )


async def clear_session_db():
    await db_execute("DELETE FROM session WHERE id=1")


async def get_setting(key, default=None):
    row = await db_fetchone("SELECT value FROM settings WHERE key=?", (key,))
    return row[0] if row else default


async def set_setting(key, value):
    await db_execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
        (key, value),
    )


async def add_pending_db(p):
    await db_execute(
        "INSERT OR REPLACE INTO pending_media "
        "(unique_id, sender_id, sender_name, chat_id, message_id, media_type, "
        "caption, received_at, save_target) VALUES (?,?,?,?,?,?,?,?,?)",
        (
            p.unique_id, p.sender_id, p.sender_name, p.chat_id, p.message_id,
            p.media_type, p.caption, p.received_at, p.save_target,
        ),
    )


async def remove_pending_db(uid):
    await db_execute("DELETE FROM pending_media WHERE unique_id=?", (uid,))


async def load_all_pending_db():
    rows = await db_fetchall(
        "SELECT unique_id, sender_id, sender_name, chat_id, message_id, "
        "media_type, caption, received_at, save_target FROM pending_media"
    )
    return [
        PendingMedia(
            unique_id=r[0], sender_id=r[1], sender_name=r[2], chat_id=r[3],
            message_id=r[4], media_type=r[5], caption=r[6],
            received_at=r[7], save_target=r[8],
        )
        for r in rows
    ]


# ---------- State ----------
@dataclass
class PendingMedia:
    unique_id: str
    sender_id: Optional[int]
    sender_name: Optional[str]
    chat_id: int
    message_id: int
    media_type: str
    caption: str
    received_at: float
    save_target: str
    message: Any = None


@dataclass
class Runtime:
    user_client: Optional[TelegramClient] = None
    bot_client: Optional[TelegramClient] = None
    pendings: dict = field(default_factory=dict)
    login_in_progress: bool = False
    login_state: str = ""
    login_data: dict = field(default_factory=dict)
    login_client: Optional[TelegramClient] = None
    prompt_state: str = ""


state = Runtime()


# ---------- Helpers ----------
def is_owner(event) -> bool:
    return event.sender_id == OWNER_ID


def is_ttl_media(event) -> bool:
    if not event.is_private:
        return False
    if event.media is None:
        return False
    return bool(getattr(event.media, "ttl_seconds", None))


def media_kind(event) -> str:
    if isinstance(event.media, MessageMediaPhoto):
        return "photo"
    if isinstance(event.media, MessageMediaDocument):
        doc = event.media.document
        if doc is None:
            return "document"
        for attr in doc.attributes:
            n = type(attr).__name__
            if n == "DocumentAttributeVideo":
                return "video"
            if n == "DocumentAttributeAudio":
                return "voice"
            if n == "DocumentAttributeAnimated":
                return "gif"
        return "document"
    return "media"


def media_size(event) -> Optional[int]:
    m = event.media
    if isinstance(m, MessageMediaDocument) and m.document:
        return m.document.size
    if isinstance(m, MessageMediaPhoto) and m.photo:
        sizes = getattr(m.photo, "sizes", None)
        if sizes:
            best = 0
            for s in sizes:
                sz = getattr(s, "size", 0) or 0
                if sz > best:
                    best = sz
            return best or None
    return None


def sender_name(event) -> str:
    s = event.sender
    if s is None:
        return "Unknown"
    full = f"{getattr(s, 'first_name', '') or ''} {getattr(s, 'last_name', '') or ''}".strip()
    if full:
        return full
    u = getattr(s, "username", None)
    return f"@{u}" if u else str(getattr(s, "id", "Unknown"))


def fmt_size(n) -> str:
    if not n:
        return "unknown"
    n = float(n)
    for u in ["B", "KB", "MB", "GB"]:
        if n < 1024:
            return f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.1f} TB"


# ---------- TTL handler ----------
async def handle_ttl(event):
    bot = state.bot_client
    if bot is None:
        return

    uid = uuid.uuid4().hex
    kind = media_kind(event)
    sname = sender_name(event)
    size = media_size(event)
    caption = event.message.message or ""

    p = PendingMedia(
        unique_id=uid,
        sender_id=getattr(event, "sender_id", None),
        sender_name=sname,
        chat_id=event.chat_id,
        message_id=event.id,
        media_type=kind,
        caption=caption,
        received_at=time.time(),
        save_target=await get_setting("save_target", DEFAULT_SAVE_TARGET),
        message=event.message,
    )
    await add_pending_db(p)

    text = (
        f"📥 **New self-destructive {kind}**\n\n"
        f"👤 From: **{sname}**\n"
        f"📦 Size: `{fmt_size(size)}`\n"
        f"⏰ At: `{time.strftime('%H:%M:%S')}`\n"
    )
    if caption:
        text += f"💬 {caption[:200]}\n"
    text += (
        "\n❓ **Not downloaded yet.**\n"
        "Click ✅ to download & save.\n"
        "⚠️ Telegram expires view-once media after ~30 min."
    )

    try:
        msg = await bot.send_message(
            OWNER_ID, text,
            buttons=[
                [Button.inline("✅ Save", f"save:{uid}".encode())],
                [Button.inline("❌ Discard", f"discard:{uid}".encode())],
            ],
            parse_mode="Markdown",
        )
        state.pendings[uid] = (p, msg.id)
    except Exception as e:
        print(f"[ttl] send prompt failed: {e}")
        await remove_pending_db(uid)


# ---------- Callbacks ----------
async def cb_save(uid: str, event):
    item = state.pendings.get(uid)
    if not item:
        await event.answer("Expired or already handled.", alert=True)
        return
    p, msg_id = item

    client = state.user_client
    if client is None:
        await event.answer("User client not logged in.", alert=True)
        return

    msg = p.message
    if msg is None:
        try:
            msg = await client.get_messages(p.chat_id, ids=p.message_id)
        except Exception as e:
            await event.edit(
                f"❌ Cannot re-fetch message: `{type(e).__name__}: {e}`",
                buttons=None, parse_mode="Markdown",
            )
            return

    if msg is None:
        state.pendings.pop(uid, None)
        await remove_pending_db(uid)
        await event.edit(
            "❌ **Message no longer available.**\n"
            "It was probably viewed in another app, so Telegram removed it.",
            buttons=None, parse_mode="Markdown",
        )
        await event.answer("Media gone", alert=True)
        return

    await event.answer("Downloading...")
    try:
        await event.edit(
            f"⏳ Downloading {p.media_type} from **{p.sender_name}**...",
            buttons=None, parse_mode="Markdown",
        )
    except Exception:
        pass

    path = TEMP_DIR / uid
    try:
        result = await client.download_media(msg, file=str(path))
        if not result:
            raise RuntimeError("download returned empty")
        path = Path(result)
        if not path.exists():
            raise RuntimeError("file missing after download")
    except Exception as e:
        await event.edit(
            f"❌ **Download failed.**\n"
            f"`{type(e).__name__}: {e}`\n\n"
            f"The view-once reference may have expired (~30 min).",
            buttons=[
                [Button.inline("🔁 Retry", f"save:{uid}".encode())],
                [Button.inline("❌ Discard", f"discard:{uid}".encode())],
            ],
            parse_mode="Markdown",
        )
        return

    try:
        await client.send_file(
            p.save_target, str(path),
            caption=f"📥 {p.media_type} from {p.sender_name}",
        )
    except Exception as e:
        await event.edit(
            f"❌ **Send failed.**\n`{type(e).__name__}: {e}`",
            buttons=[
                [Button.inline("🔁 Retry", f"save:{uid}".encode())],
                [Button.inline("❌ Discard", f"discard:{uid}".encode())],
            ],
            parse_mode="Markdown",
        )
        return
    finally:
        try:
            path.unlink(missing_ok=True)
        except Exception:
            pass

    state.pendings.pop(uid, None)
    await remove_pending_db(uid)
    await event.edit(
        f"✅ **Saved** {p.media_type} from **{p.sender_name}** → `{p.save_target}`",
        buttons=None, parse_mode="Markdown",
    )
    await event.answer("Saved ✅")


async def cb_discard(uid: str, event):
    item = state.pendings.pop(uid, None)
    if not item:
        await event.answer("Expired or already handled.", alert=True)
        return
    p, _ = item
    await remove_pending_db(uid)
    await event.edit(
        f"🗑 Discarded {p.media_type} from **{p.sender_name}**",
        buttons=None, parse_mode="Markdown",
    )
    await event.answer("Discarded 🗑")


# ---------- User client ----------
def attach_user_client(client: TelegramClient):
    state.user_client = client

    @client.on(events.NewMessage(incoming=True))
    async def on_new(event):
        if is_ttl_media(event):
            asyncio.create_task(handle_ttl(event))

    print("[user] client attached and listening")


# ---------- Login flow ----------
async def start_login(event):
    if state.user_client is not None:
        await event.respond("⚠️ Already logged in. Use /logout first.")
        return
    if state.login_in_progress:
        await event.respond("⚠️ Login already in progress.")
        return
    state.login_in_progress = True
    state.login_state = "api_id"
    state.login_data = {}
    await event.respond(
        "🔐 **Login flow**\n\n"
        "**Step 1/5:** send your `API_ID` (number).\n\n"
        "/cancel to abort.",
        parse_mode="Markdown",
    )


async def cancel_login(event):
    if state.login_client is not None:
        try:
            await state.login_client.disconnect()
        except Exception:
            pass
        state.login_client = None
    state.login_in_progress = False
    state.login_state = ""
    state.login_data = {}
    await event.respond("❌ Cancelled.")


async def login_step(event, text: str) -> bool:
    if not state.login_in_progress:
        return False
    s = state.login_state

    if s == "api_id":
        if not text.isdigit():
            await event.respond("❌ Must be a number.")
            return True
        state.login_data["api_id"] = int(text)
        state.login_state = "api_hash"
        await event.respond("**Step 2/5:** send your `API_HASH`.", parse_mode="Markdown")
        return True

    if s == "api_hash":
        if len(text) < 20:
            await event.respond("❌ Looks invalid.")
            return True
        state.login_data["api_hash"] = text
        state.login_state = "phone"
        await event.respond(
            "**Step 3/5:** send phone in intl format (`+98912...`).",
            parse_mode="Markdown",
        )
        return True

    if s == "phone":
        if not (text.startswith("+") and text[1:].isdigit()):
            await event.respond(
                "❌ Invalid phone. Use `+98912...`.", parse_mode="Markdown"
            )
            return True
        state.login_data["phone"] = text
        await event.respond("⏳ Sending code...")
        try:
            c = TelegramClient(
                StringSession(),
                state.login_data["api_id"],
                state.login_data["api_hash"],
            )
            await c.connect()
            sent = await c.send_code_request(text)
            state.login_client = c
            state.login_data["phone_code_hash"] = sent.phone_code_hash
            state.login_state = "code"
            await event.respond(
                "**Step 4/5:** send the verification code.",
                parse_mode="Markdown",
            )
        except Exception as e:
            await event.respond(f"❌ `{type(e).__name__}: {e}`", parse_mode="Markdown")
            await cancel_login(event)
        return True

    if s == "code":
        c = state.login_client
        if not c.is_connected():
            await c.connect()
        code = text.replace(" ", "").replace("-", "")
        try:
            await c.sign_in(
                phone=state.login_data["phone"],
                code=code,
                phone_code_hash=state.login_data["phone_code_hash"],
            )
        except SessionPasswordNeededError:
            state.login_state = "2fa"
            await event.respond(
                "**Step 5/5:** 2FA password required.", parse_mode="Markdown"
            )
            return True
        except PhoneCodeInvalidError:
            await event.respond("❌ Invalid code.")
            return True
        except PhoneCodeExpiredError:
            await event.respond("❌ Code expired. /login to restart.")
            await cancel_login(event)
            return True
        except Exception as e:
            await event.respond(f"❌ `{type(e).__name__}: {e}`", parse_mode="Markdown")
            return True
        await finalize_login(event)
        return True

    if s == "2fa":
        c = state.login_client
        if not c.is_connected():
            await c.connect()
        try:
            await c.sign_in(password=text)
        except Exception as e:
            await event.respond(f"❌ `{type(e).__name__}: {e}`", parse_mode="Markdown")
            return True
        await finalize_login(event, password=text)
        return True

    return False


async def finalize_login(event, password=None):
    c = state.login_client
    session_str = c.session.save()
    await save_session_db(
        state.login_data["api_id"], state.login_data["api_hash"],
        state.login_data["phone"], session_str, password,
    )
    state.login_in_progress = False
    state.login_state = ""
    state.login_data = {}
    state.login_client = None
    attach_user_client(c)
    await event.respond(
        "✅ **Logged in!**\nBot is now listening for self-destructive media.",
        parse_mode="Markdown",
    )


# ---------- Commands ----------
async def show_status(event):
    lines = ["**📊 Status**\n"]
    if state.user_client:
        try:
            me = await state.user_client.get_me()
            n = f"{me.first_name or ''} {me.last_name or ''}".strip() or "?"
            u = f"@{me.username}" if me.username else "—"
            lines.append(f"✅ User: **{n}** ({u})")
        except Exception as e:
            lines.append(f"⚠️ User client error: `{e}`")
    else:
        lines.append("❌ User: not logged in")
    st = await get_setting("save_target", DEFAULT_SAVE_TARGET)
    lines.append(f"\n📥 Save target: `{st}`")
    lines.append(f"⏳ Pending confirmations: `{len(state.pendings)}`")
    lines.append(
        "\n**Commands:**\n"
        "/login — login flow\n"
        "/logout — disconnect\n"
        "/status — this message\n"
        "/settarget — set save destination\n"
        "/cancel — cancel current prompt\n"
        "/help — show help"
    )
    await event.respond("\n".join(lines))


async def do_logout(event):
    if not state.user_client:
        await event.respond("Not logged in.")
        return
    try:
        await state.user_client.disconnect()
    except Exception:
        pass
    state.user_client = None
    await clear_session_db()
    for uid, _ in list(state.pendings.items()):
        await remove_pending_db(uid)
    state.pendings.clear()
    await event.respond("✅ Logged out. Session cleared.")


async def prompt_settarget(event):
    state.prompt_state = "save_target"
    await event.respond(
        "Send the target for saved files:\n\n"
        "• `me` — your Saved Messages\n"
        "• `@username` — public channel/group\n"
        "• `-1001234567890` — numeric chat id\n\n"
        "/cancel to abort.",
        parse_mode="Markdown",
    )


async def apply_save_target(event, text: str):
    text = text.strip()
    await set_setting("save_target", text)
    state.prompt_state = ""
    await event.respond(f"✅ Save target set to `{text}`", parse_mode="Markdown")


# ---------- Cleanup ----------
async def cleanup_loop():
    while True:
        try:
            now = time.time()
            for f in TEMP_DIR.glob("*"):
                try:
                    if now - f.stat().st_mtime > TEMP_FILE_TTL_SECONDS:
                        f.unlink(missing_ok=True)
                except Exception:
                    pass
            for uid, (p, msg_id) in list(state.pendings.items()):
                if now - p.received_at > PENDING_TTL_SECONDS:
                    state.pendings.pop(uid, None)
                    await remove_pending_db(uid)
                    if msg_id is not None and state.bot_client:
                        try:
                            await state.bot_client.edit_message(
                                OWNER_ID, msg_id,
                                "⏰ Confirmation expired. Media was not downloaded.",
                                buttons=None,
                            )
                        except Exception:
                            pass
        except Exception as e:
            print(f"[cleanup] {e}")
        await asyncio.sleep(120)


# ---------- Startup ----------
async def startup():
    await init_db()

    asyncio.create_task(health_server())

    bot = TelegramClient("bot_session", BOT_API_ID, BOT_API_HASH)
    await bot.start(bot_token=BOT_TOKEN)
    state.bot_client = bot
    print("[bot] started")

    @bot.on(events.NewMessage(pattern=r"^/start$"))
    async def cmd_start(e):
        if not is_owner(e):
            return
        await e.respond(
            "👋 **Downloader Bot**\n\n"
            f"User account: {'✅ logged in' if state.user_client else '❌ not logged in'}\n\n"
            "Use /login to connect an account.",
            parse_mode="Markdown",
        )

    @bot.on(events.NewMessage(pattern=r"^/help$"))
    async def cmd_help(e):
        if not is_owner(e):
            return
        await e.respond(
            "**Commands:**\n"
            "/login — connect your Telegram account\n"
            "/logout — disconnect\n"
            "/status — current state\n"
            "/settarget — where to save files\n"
            "/cancel — cancel current prompt"
        )

    @bot.on(events.NewMessage(pattern=r"^/login$"))
    async def cmd_login(e):
        if not is_owner(e):
            return
        await start_login(e)

    @bot.on(events.NewMessage(pattern=r"^/logout$"))
    async def cmd_logout(e):
        if not is_owner(e):
            return
        await do_logout(e)

    @bot.on(events.NewMessage(pattern=r"^/status$"))
    async def cmd_status(e):
        if not is_owner(e):
            return
        await show_status(e)

    @bot.on(events.NewMessage(pattern=r"^/settarget$"))
    async def cmd_settarget(e):
        if not is_owner(e):
            return
        await prompt_settarget(e)

    @bot.on(events.NewMessage(pattern=r"^/cancel$"))
    async def cmd_cancel(e):
        if not is_owner(e):
            return
        if state.login_in_progress:
            await cancel_login(e)
        elif state.prompt_state:
            state.prompt_state = ""
            await e.respond("Cancelled.")
        else:
            await e.respond("Nothing to cancel.")

    @bot.on(events.NewMessage)
    async def on_text(e):
        if not e.is_private:
            return
        if not is_owner(e):
            return
        text = (e.raw_text or "").strip()
        if not text or text.startswith("/"):
            return
        async with LOGIN_LOCK:
            if await login_step(e, text):
                return
        if state.prompt_state == "save_target":
            await apply_save_target(e, text)

    @bot.on(events.CallbackQuery)
    async def on_cb(e):
        if e.sender_id != OWNER_ID:
            await e.answer("Not authorized.", alert=True)
            return
        data = e.data.decode()
        if ":" not in data:
            return
        action, uid = data.split(":", 1)
        if action == "save":
            await cb_save(uid, e)
        elif action == "discard":
            await cb_discard(uid, e)

    row = await load_session_db()
    if row:
        api_id, api_hash, phone, session_str, password = row
        try:
            uc = TelegramClient(StringSession(session_str), api_id, api_hash)
            await uc.connect()
            if await uc.is_user_authorized():
                attach_user_client(uc)
                print(f"[user] session restored: {phone}")
            else:
                print("[user] stored session no longer authorized")
                await bot.send_message(
                    OWNER_ID, "⚠️ Stored session is invalid. Use /login."
                )
        except Exception as e:
            print(f"[user] session load error: {e}")
            try:
                await bot.send_message(
                    OWNER_ID, f"⚠️ Session load error: `{e}`", parse_mode="Markdown"
                )
            except Exception:
                pass

    pending_list = await load_all_pending_db()
    restored = 0
    for p in pending_list:
        if time.time() - p.received_at > PENDING_TTL_SECONDS:
            await remove_pending_db(p.unique_id)
            continue
        state.pendings[p.unique_id] = (p, None)
        restored += 1
    if restored:
        print(f"[pending] restored {restored} item(s)")

    asyncio.create_task(cleanup_loop())

    print("[bot] running — waiting for messages")
    try:
        await bot.run_until_disconnected()
    finally:
        if state.user_client:
            try:
                await state.user_client.disconnect()
            except Exception:
                pass
        if state.bot_client:
            try:
                await state.bot_client.disconnect()
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(startup())
