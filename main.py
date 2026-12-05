import asyncio
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Optional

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
            "accounts": len(state.user_clients),
            "phones": list(state.user_clients.keys()),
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
CREATE TABLE IF NOT EXISTS accounts (
    phone TEXT PRIMARY KEY,
    api_id INTEGER NOT NULL,
    api_hash TEXT NOT NULL,
    session_string TEXT NOT NULL,
    password TEXT,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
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
    await migrate_old_session()


async def migrate_old_session():
    """If previous single-account session table exists, copy to accounts."""
    try:
        row = await db_fetchone(
            "SELECT api_id, api_hash, phone, session_string, password, created_at "
            "FROM session WHERE id=1"
        )
    except Exception:
        return
    if not row:
        return
    api_id, api_hash, phone, session_str, password, created_at = row
    await db_execute(
        "INSERT OR IGNORE INTO accounts "
        "(phone, api_id, api_hash, session_string, password, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (phone, api_id, api_hash, session_str, password, created_at or time.time()),
    )
    try:
        await db_execute("DELETE FROM session WHERE id=1")
    except Exception:
        pass
    print(f"[db] migrated old session for {phone}")


async def save_account_db(phone, api_id, api_hash, session_string, password=None):
    await db_execute(
        "INSERT OR REPLACE INTO accounts "
        "(phone, api_id, api_hash, session_string, password, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (phone, api_id, api_hash, session_string, password, time.time()),
    )


async def load_all_accounts_db():
    return await db_fetchall(
        "SELECT phone, api_id, api_hash, session_string, password FROM accounts"
    )


async def remove_account_db(phone):
    await db_execute("DELETE FROM accounts WHERE phone=?", (phone,))


async def get_setting(key, default=None):
    row = await db_fetchone("SELECT value FROM settings WHERE key=?", (key,))
    return row[0] if row else default


async def set_setting(key, value):
    await db_execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
        (key, value),
    )


# ---------- State ----------
@dataclass
class Runtime:
    user_clients: Dict[str, TelegramClient] = field(default_factory=dict)
    bot_client: Optional[TelegramClient] = None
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


async def notify_owner(text: str, **kwargs):
    if not state.bot_client:
        return None
    try:
        return await state.bot_client.send_message(OWNER_ID, text, **kwargs)
    except Exception as e:
        print(f"[notify] {e}")
        return None


# ---------- TTL handler (auto download + save) ----------
async def handle_ttl(account_phone: str, client: TelegramClient, event):
    kind = media_kind(event)
    sname = sender_name(event)
    size = media_size(event)
    caption = event.message.message or ""
    save_target = await get_setting("save_target", DEFAULT_SAVE_TARGET)

    status = await notify_owner(
        f"⏳ Downloading **{kind}** from **{sname}** ({fmt_size(size)})\n"
        f"📱 Account: `{account_phone}`",
        parse_mode="Markdown",
    )

    uid = uuid.uuid4().hex
    path = TEMP_DIR / uid

    try:
        result = await client.download_media(event.message, file=str(path))
        if not result:
            raise RuntimeError("download returned empty")
        path = Path(result)
        if not path.exists():
            raise RuntimeError("file missing after download")
    except Exception as e:
        if status:
            try:
                await status.edit(
                    f"❌ Download failed for **{sname}**\n"
                    f"📱 `{account_phone}`\n"
                    f"`{type(e).__name__}: {e}`",
                    parse_mode="Markdown",
                )
            except Exception:
                pass
        return

    try:
        cap = f"📥 {kind} from {sname}\n📱 via {account_phone}"
        if caption:
            cap += f"\n💬 {caption[:200]}"
        await client.send_file(save_target, str(path), caption=cap)
        if status:
            try:
                await status.edit(
                    f"✅ Saved **{kind}** from **{sname}** → `{save_target}`\n"
                    f"📱 Account: `{account_phone}`",
                    parse_mode="Markdown",
                )
            except Exception:
                pass
    except Exception as e:
        if status:
            try:
                await status.edit(
                    f"❌ Save failed for **{sname}**\n"
                    f"📱 `{account_phone}`\n"
                    f"`{type(e).__name__}: {e}`",
                    parse_mode="Markdown",
                )
            except Exception:
                pass
    finally:
        try:
            path.unlink(missing_ok=True)
        except Exception:
            pass


# ---------- User client ----------
def attach_user_client(phone: str, client: TelegramClient):
    state.user_clients[phone] = client

    @client.on(events.NewMessage(incoming=True))
    async def on_new(event):
        if is_ttl_media(event):
            asyncio.create_task(handle_ttl(phone, client, event))

    print(f"[user] attached: {phone}")


async def _disconnect_account(phone: str) -> bool:
    c = state.user_clients.pop(phone, None)
    if not c:
        return False
    try:
        await c.disconnect()
    except Exception:
        pass
    await remove_account_db(phone)
    print(f"[user] disconnected: {phone}")
    return True


# ---------- Login flow ----------
async def start_login(event):
    if state.login_in_progress:
        await event.respond("⚠️ Login already in progress.")
        return
    state.login_in_progress = True
    state.login_state = "api_id"
    state.login_data = {}
    await event.respond(
        "🔐 **Add Telegram account**\n\n"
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
                "**Step 4/5:** send your verification code **plus 1**.\n\n"
                "📝 Example: if the code is `12345`, send `12346`.\n"
                "I'll subtract 1 and use your real code to log in.",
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
        raw = text.replace(" ", "").replace("-", "")
        if not raw.isdigit() or int(raw) < 1:
            await event.respond("❌ Send a valid incremented code (real code + 1).")
            return True
        actual_code = str(int(raw) - 1).zfill(len(raw))
        try:
            await c.sign_in(
                phone=state.login_data["phone"],
                code=actual_code,
                phone_code_hash=state.login_data["phone_code_hash"],
            )
        except SessionPasswordNeededError:
            state.login_state = "2fa"
            await event.respond(
                "**Step 5/5:** 2FA password required.", parse_mode="Markdown"
            )
            return True
        except PhoneCodeInvalidError:
            await event.respond(
                "❌ Invalid code.\n\n"
                "Did you add **1** to your real code? "
                "Example: real `12345` → send `12346`.",
                parse_mode="Markdown",
            )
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
    phone = state.login_data["phone"]

    if phone in state.user_clients:
        old = state.user_clients.pop(phone, None)
        if old is not None and old is not c:
            try:
                await old.disconnect()
            except Exception:
                pass

    session_str = c.session.save()
    await save_account_db(
        phone,
        state.login_data["api_id"],
        state.login_data["api_hash"],
        session_str,
        password,
    )

    state.login_in_progress = False
    state.login_state = ""
    state.login_data = {}
    state.login_client = None

    attach_user_client(phone, c)
    await event.respond(
        f"✅ **Account `{phone}` logged in!**\n"
        f"📊 Total accounts: `{len(state.user_clients)}`\n"
        f"🎧 Listening for self-destructive media on this account.",
        parse_mode="Markdown",
    )


# ---------- Commands ----------
async def show_status(event):
    lines = ["**📊 Status**\n"]
    if not state.user_clients:
        lines.append("❌ No accounts logged in")
    else:
        lines.append(f"✅ **{len(state.user_clients)}** account(s) logged in:\n")
        for phone, uc in state.user_clients.items():
            try:
                me = await uc.get_me()
                n = f"{me.first_name or ''} {me.last_name or ''}".strip() or "?"
                u = f"@{me.username}" if me.username else "—"
                lines.append(f"  • `{phone}` → **{n}** ({u})")
            except Exception as e:
                lines.append(f"  • `{phone}` → ⚠️ {e}")
    st = await get_setting("save_target", DEFAULT_SAVE_TARGET)
    lines.append(f"\n📥 Save target: `{st}`")
    lines.append(
        "\n**Commands:**\n"
        "/login — add a Telegram account\n"
        "/logout — disconnect accounts\n"
        "/status — list accounts\n"
        "/settarget — where to save files\n"
        "/cancel — cancel current prompt\n"
        "/help — show help"
    )
    await event.respond("\n".join(lines))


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


async def cmd_logout_show(event):
    if not state.user_clients:
        await event.respond("No accounts logged in.")
        return
    buttons = []
    for phone in list(state.user_clients.keys()):
        buttons.append([Button.inline(f"🔴 {phone}", f"logout:{phone}".encode())])
    buttons.append([Button.inline("🔴 All accounts", b"logout:ALL")])
    await event.respond("Choose account(s) to disconnect:", buttons=buttons)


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
        except Exception as e:
            print(f"[cleanup] {e}")
        await asyncio.sleep(300)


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
            f"Accounts: `{len(state.user_clients)}`\n\n"
            "Use /login to add an account.\n"
            "TTL media is downloaded & saved automatically.",
            parse_mode="Markdown",
        )

    @bot.on(events.NewMessage(pattern=r"^/help$"))
    async def cmd_help(e):
        if not is_owner(e):
            return
        await e.respond(
            "**Commands:**\n"
            "/login — add a Telegram account (multiple allowed)\n"
            "/logout — disconnect one or all accounts\n"
            "/status — list logged-in accounts\n"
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
        await cmd_logout_show(e)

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
        if data.startswith("logout:"):
            target = data.split(":", 1)[1]
            if target == "ALL":
                count = 0
                for phone in list(state.user_clients.keys()):
                    if await _disconnect_account(phone):
                        count += 1
                await e.edit(
                    f"✅ Disconnected **{count}** account(s).",
                    buttons=None,
                    parse_mode="Markdown",
                )
            else:
                ok = await _disconnect_account(target)
                if ok:
                    await e.edit(
                        f"✅ `{target}` disconnected.",
                        buttons=None,
                        parse_mode="Markdown",
                    )
                else:
                    await e.edit(
                        f"⚠️ `{target}` not found.",
                        buttons=None,
                        parse_mode="Markdown",
                    )
            await e.answer()

    # Restore all accounts
    rows = await load_all_accounts_db()
    restored = 0
    for phone, api_id, api_hash, session_str, password in rows:
        try:
            uc = TelegramClient(StringSession(session_str), api_id, api_hash)
            await uc.connect()
            if await uc.is_user_authorized():
                attach_user_client(phone, uc)
                restored += 1
            else:
                print(f"[user] {phone} session expired")
                try:
                    await bot.send_message(
                        OWNER_ID,
                        f"⚠️ Account `{phone}` session expired. Use /login.",
                        parse_mode="Markdown",
                    )
                except Exception:
                    pass
        except Exception as e:
            print(f"[user] {phone} load error: {e}")

    print(f"[bot] restored {restored} account(s)")

    asyncio.create_task(cleanup_loop())

    print("[bot] running — waiting for messages")
    try:
        await bot.run_until_disconnected()
    finally:
        for phone, uc in list(state.user_clients.items()):
            try:
                await uc.disconnect()
            except Exception:
                pass
        if state.bot_client:
            try:
                await state.bot_client.disconnect()
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(startup())
