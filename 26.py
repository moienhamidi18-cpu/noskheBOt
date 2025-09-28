#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Unified Telegram bot script derived from the legacy 24.py with numerous
enhancements and refactors.  This script is designed to run on
python‑telegram‑bot version 20 or newer and encapsulates all core
functionality required by the original specification.  Key features
include:

* Reading configuration from environment variables (BOT_TOKEN,
  ADMIN_GROUP_ID, OWNER_USER_IDS, RX_DB_PATH).
* Robust logging and startup/shutdown messages.
* SQLite database with idempotent schema creation and necessary
  indexes, including an index on the prescriptions table for
  status/created_at filtering.
* Member management with a canonical sequential member_id (e.g.,
  PH‑YY‑XXXXX) and upserts on contact.
* Access control helpers for owners and admins with a simple bitmask
  permission model (prescriptions, patients, feedback, stats).
* A patient flow (/rx) that supports both paper and electronic
  prescriptions; collects photos or electronic codes, phone numbers,
  optional notes, and stores them in the database.  Each successful
  submission is posted to the admin group with an inline keyboard for
  claim/detail/gallery actions.
* Admin claim and status management with private live cards for
  administrators; status changes update both the admin card and the
  group caption and optionally notify the patient with rate limiting
  and idempotency windows.
* Owner console (/owner) with Persian help text, admin listing with
  pagination, permission toggling via inline buttons, and block/unblock
  controls for patients.
* Benign error handling for Telegram edit operations to avoid noisy
  exceptions when messages are unchanged or missing.

The script is intended to be a single, self‑contained entry point for
deployment.  Run it directly after setting the required environment
variables.
"""

import asyncio
import json
import logging
import os
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ChatType
from telegram.error import BadRequest, Forbidden
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)


###############################################################################
# Configuration and Logging
###############################################################################

# Read environment variables.  BOT_TOKEN and ADMIN_GROUP_ID are required
# for meaningful operation.  OWNER_USER_IDS is a comma‑separated list of
# numeric Telegram user IDs that will be treated as owners.
BOT_TOKEN: str = os.getenv("BOT_TOKEN", "").strip()
ADMIN_GROUP_ID_ENV = os.getenv("ADMIN_GROUP_ID", "").strip()
RX_DB_PATH: str = os.getenv("RX_DB_PATH", "./data/bot.db")

# Parse OWNER_USER_IDS into a set of integers.  Empty entries are
# ignored.  Invalid integers are silently skipped.
OWNER_USER_IDS_ENV = os.getenv("OWNER_USER_IDS", "").strip()
OWNER_USER_IDS: set[int] = set()
for part in OWNER_USER_IDS_ENV.split(","):
    p = part.strip()
    if p.isdigit():
        try:
            OWNER_USER_IDS.add(int(p))
        except Exception:
            continue

# Convert ADMIN_GROUP_ID to integer if possible.  If conversion fails or
# the value is empty, we default to 0 which disables group posting.
try:
    ADMIN_GROUP_ID: int = int(ADMIN_GROUP_ID_ENV)
except Exception:
    ADMIN_GROUP_ID = 0

# Ensure the directory for the database exists.  This is idempotent.
db_dir = Path(RX_DB_PATH).expanduser().resolve().parent
db_dir.mkdir(parents=True, exist_ok=True)

# Configure logging.  The logger name corresponds to the module name,
# which is typically '__main__' when executed directly.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# Global application reference for functions that need the bot outside of callback scope.
# It will be assigned in main().
context_application: Optional[Application] = None


###############################################################################
# Database Helpers
###############################################################################

# Global SQLite connection.  Using a single connection avoids SQLite
# threading issues.  We set check_same_thread=False because python
# Telegram handlers run in different threads.  PRAGMA foreign_keys=ON
# ensures that cascade deletes function as expected.  We also set
# row_factory to sqlite3.Row to allow dict‑like access.
DB = sqlite3.connect(RX_DB_PATH, check_same_thread=False)
DB.row_factory = sqlite3.Row
DB.execute("PRAGMA foreign_keys = ON")

# Asynchronous lock to protect concurrent access to the DB.  Without
# this lock, concurrent writes could lead to database corruption.
DB_LOCK = asyncio.Lock()


async def ensure_core_schema() -> None:
    """Create core tables and indexes if they do not exist.

    This function may be called multiple times safely.  It creates the
    members, admins, prescriptions, case_events, and feedbacks tables,
    along with necessary columns and indexes.  An additional index on
    prescriptions(status, created_at) helps with filtering by status.
    """
    async with DB_LOCK:
        cur = DB.cursor()
        # Members table: canonical member_id, chat_id, username, phone,
        # first_seen/last_seen, blocked flag and reason.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS members (
                member_id TEXT PRIMARY KEY,
                chat_id INTEGER UNIQUE,
                username TEXT,
                phone TEXT,
                first_seen TEXT,
                last_seen TEXT,
                blocked INTEGER DEFAULT 0,
                blocked_reason TEXT
            )
            """
        )
        # Admins table: TG user ID, display name (optional), permission
        # bitmask, is_owner flag, active flag, created_at timestamp.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS admins (
                tg_user_id INTEGER PRIMARY KEY,
                display_name TEXT,
                permissions INTEGER DEFAULT 0,
                is_owner INTEGER DEFAULT 0,
                active INTEGER DEFAULT 1,
                created_at TEXT
            )
            """
        )
        # Prescriptions table: stores the core prescription record.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS prescriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                member_id TEXT,
                patient_chat_id INTEGER,
                created_at TEXT,
                photos_json TEXT,
                nid TEXT,
                track_code TEXT,
                insurance TEXT,
                phone TEXT,
                note TEXT,
                status TEXT,
                last_note TEXT,
                admin_msg_map TEXT,
                assigned_admin INTEGER,
                patient_msg_id INTEGER,
                patient_live_card_msg_id INTEGER,
                FOREIGN KEY(member_id) REFERENCES members(member_id) ON DELETE SET NULL
            )
            """
        )
        # Case events table: stores a history of actions on prescriptions.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS case_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                prescription_id INTEGER NOT NULL,
                actor_id INTEGER,
                event TEXT NOT NULL,
                payload TEXT,
                created_at TEXT DEFAULT (DATETIME('now')),
                FOREIGN KEY(prescription_id) REFERENCES prescriptions(id) ON DELETE CASCADE
            )
            """
        )
        # Feedbacks table: collects patient feedback for prescriptions.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS feedbacks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                patient_id INTEGER NOT NULL,
                prescription_id INTEGER,
                rating INTEGER,
                comment TEXT,
                status TEXT DEFAULT 'new',
                created_at TEXT DEFAULT (DATETIME('now')),
                updated_at TEXT,
                FOREIGN KEY(prescription_id) REFERENCES prescriptions(id) ON DELETE SET NULL
            )
            """
        )
        # Add additional columns to prescriptions table if they are missing.
        # This logic is idempotent and ensures older DBs gain new columns.
        cur.execute("PRAGMA table_info(prescriptions)")
        existing_cols = {row[1] for row in cur.fetchall()}
        if "phone" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN phone TEXT")
        if "note" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN note TEXT")
        if "last_note" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN last_note TEXT")
        if "admin_msg_map" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN admin_msg_map TEXT")
        if "assigned_admin" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN assigned_admin INTEGER")
        if "patient_msg_id" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN patient_msg_id INTEGER")
        if "patient_live_card_msg_id" not in existing_cols:
            cur.execute("ALTER TABLE prescriptions ADD COLUMN patient_live_card_msg_id INTEGER")
        # Create indexes.  Each index creation is guarded by IF NOT EXISTS.
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_members_chat ON members(chat_id)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_members_member ON members(member_id)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_prescriptions_member ON prescriptions(member_id)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_prescriptions_track ON prescriptions(track_code)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_prescriptions_phone ON prescriptions(phone)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_prescriptions_status_created ON prescriptions(status, created_at)"
        )
        cur.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_case ON case_events(prescription_id)"
        )
        DB.commit()
    log.info("Core database schema ensured.")


async def db_execute(sql: str, params: Tuple[Any, ...] = ()) -> None:
    """Execute a write statement inside the DB lock."""
    async with DB_LOCK:
        DB.execute(sql, params)
        DB.commit()


async def db_fetch_one(sql: str, params: Tuple[Any, ...] = ()) -> Optional[sqlite3.Row]:
    """Fetch a single row from the database with the lock."""
    async with DB_LOCK:
        cur = DB.execute(sql, params)
        row = cur.fetchone()
        return row


async def db_fetch_all(sql: str, params: Tuple[Any, ...] = ()) -> List[sqlite3.Row]:
    """Fetch all rows matching a query."""
    async with DB_LOCK:
        cur = DB.execute(sql, params)
        rows = cur.fetchall()
        return rows


###############################################################################
# ID Generation and Member Management
###############################################################################

# Permission bitmask mapping.  Each permission corresponds to a power of 2.
PERM_PRESCRIPTIONS = 1 << 0
PERM_PATIENTS = 1 << 1
PERM_FEEDBACK = 1 << 2
PERM_STATS = 1 << 3

PERM_MAP: Dict[str, int] = {
    "prescriptions": PERM_PRESCRIPTIONS,
    "patients": PERM_PATIENTS,
    "feedback": PERM_FEEDBACK,
    "stats": PERM_STATS,
}


async def generate_member_id() -> str:
    """Generate a unique sequential member ID of form PH-YY-XXXXX.

    The prefix includes the last two digits of the current year.  The
    sequence number is derived from counting existing members for that
    year.  This method must be called inside the DB lock to avoid
    collisions.
    """
    now = datetime.now()
    prefix = f"PH-{now.strftime('%y')}-"
    # Count existing members with the same year prefix.  Use LIKE.
    row = DB.execute(
        "SELECT COUNT(*) AS cnt FROM members WHERE member_id LIKE ?",
        (f"{prefix}%",),
    ).fetchone()
    cnt = row["cnt"] if row else 0
    seq = cnt + 1
    member_id = f"{prefix}{seq:05d}"
    return member_id


async def ensure_member(chat_id: int, username: Optional[str] = None) -> sqlite3.Row:
    """Ensure a member row exists for the given chat_id.

    If the member already exists, update last_seen and username.  If
    not, create a new row with a sequential member_id.  Returns the
    resulting row.
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    async with DB_LOCK:
        row = DB.execute(
            "SELECT * FROM members WHERE chat_id=?",
            (chat_id,),
        ).fetchone()
        if row:
            # Update last_seen and username if changed
            DB.execute(
                "UPDATE members SET last_seen=?, username=? WHERE chat_id=?",
                (now, username, chat_id),
            )
            DB.commit()
            row = DB.execute(
                "SELECT * FROM members WHERE chat_id=?",
                (chat_id,),
            ).fetchone()
            return row
        # Otherwise, create a new member_id
        member_id = await generate_member_id()
        DB.execute(
            "INSERT INTO members (member_id, chat_id, username, first_seen, last_seen, blocked)"
            " VALUES (?, ?, ?, ?, ?, 0)",
            (member_id, chat_id, username, now, now),
        )
        DB.commit()
        return DB.execute(
            "SELECT * FROM members WHERE chat_id=?",
            (chat_id,),
        ).fetchone()


async def get_member_by_chat(chat_id: int) -> Optional[sqlite3.Row]:
    """Retrieve a member row by chat_id without updating timestamps."""
    return await db_fetch_one("SELECT * FROM members WHERE chat_id=?", (chat_id,))


###############################################################################
# ACL Helpers
###############################################################################

def is_owner(user_id: int) -> bool:
    """Return True if the user_id is explicitly configured as an owner."""
    return user_id in OWNER_USER_IDS


async def is_admin(user_id: int) -> bool:
    """Return True if the user exists in admins with active=1."""
    row = await db_fetch_one(
        "SELECT active FROM admins WHERE tg_user_id=?", (user_id,)
    )
    return bool(row and row["active"])


async def ensure_admin(user_id: int, display_name: Optional[str] = None) -> None:
    """Ensure an admin record exists and is active."""
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    async with DB_LOCK:
        row = DB.execute(
            "SELECT tg_user_id FROM admins WHERE tg_user_id=?", (user_id,)
        ).fetchone()
        if row:
            DB.execute(
                "UPDATE admins SET active=1 WHERE tg_user_id=?", (user_id,)
            )
        else:
            DB.execute(
                "INSERT INTO admins (tg_user_id, display_name, permissions, is_owner, active, created_at)"
                " VALUES (?, ?, 0, 0, 1, ?)",
                (user_id, display_name, now),
            )
        DB.commit()


async def set_admin_active(user_id: int, active: bool) -> None:
    """Activate or deactivate an admin."""
    await db_execute(
        "UPDATE admins SET active=? WHERE tg_user_id=?", (1 if active else 0, user_id)
    )


async def _perm_to_bit(perm: str) -> int:
    """Convert a permission name or bit string to an integer bit."""
    if perm.isdigit():
        return int(perm)
    return PERM_MAP.get(perm, 0)


async def has_perm(user_id: int, perm: str) -> bool:
    """Return True if user is owner or has the given permission."""
    if is_owner(user_id):
        return True
    bit = PERM_MAP.get(perm, 0)
    row = await db_fetch_one(
        "SELECT permissions FROM admins WHERE tg_user_id=? AND active=1", (user_id,)
    )
    if not row:
        return False
    return bool(row["permissions"] & bit)


async def grant_perm(user_id: int, perm: str) -> None:
    """Grant a permission bit to an admin."""
    bit = PERM_MAP.get(perm, 0)
    async with DB_LOCK:
        row = DB.execute(
            "SELECT permissions FROM admins WHERE tg_user_id=?", (user_id,)
        ).fetchone()
        perms = row["permissions"] if row else 0
        new_perms = perms | bit
        DB.execute(
            "UPDATE admins SET permissions=? WHERE tg_user_id=?", (new_perms, user_id)
        )
        DB.commit()


async def revoke_perm(user_id: int, perm: str) -> None:
    """Revoke a permission bit from an admin."""
    bit = PERM_MAP.get(perm, 0)
    async with DB_LOCK:
        row = DB.execute(
            "SELECT permissions FROM admins WHERE tg_user_id=?", (user_id,)
        ).fetchone()
        perms = row["permissions"] if row else 0
        new_perms = perms & (~bit)
        DB.execute(
            "UPDATE admins SET permissions=? WHERE tg_user_id=?", (new_perms, user_id)
        )
        DB.commit()


async def list_admins(offset: int = 0, limit: int = 10) -> List[sqlite3.Row]:
    """Return a list of admins for pagination."""
    return await db_fetch_all(
        "SELECT tg_user_id, display_name, permissions, is_owner, active, created_at"
        " FROM admins ORDER BY tg_user_id LIMIT ? OFFSET ?",
        (limit, offset),
    )


async def block_member(member_id: str, reason: Optional[str] = None) -> bool:
    """Block a member by setting blocked=1 and optional reason."""
    row = await db_fetch_one(
        "SELECT blocked FROM members WHERE member_id=?", (member_id,)
    )
    if not row:
        return False
    await db_execute(
        "UPDATE members SET blocked=1, blocked_reason=? WHERE member_id=?",
        (reason or "", member_id),
    )
    return True


async def unblock_member(member_id: str) -> bool:
    """Unblock a member by setting blocked=0."""
    row = await db_fetch_one(
        "SELECT blocked FROM members WHERE member_id=?", (member_id,)
    )
    if not row:
        return False
    await db_execute(
        "UPDATE members SET blocked=0, blocked_reason=NULL WHERE member_id=?",
        (member_id,),
    )
    return True


###############################################################################
# Utility Functions
###############################################################################

def phone_norm(phone: str) -> str:
    """Normalize phone numbers by removing non‑digits and converting Persian/Arabic digits."""
    if not phone:
        return phone
    # Map Persian/Arabic digits to ASCII digits
    persian_arabic = {
        ord("۰"): "0", ord("۱"): "1", ord("۲"): "2", ord("۳"): "3", ord("۴"): "4",
        ord("۵"): "5", ord("۶"): "6", ord("۷"): "7", ord("۸"): "8", ord("۹"): "9",
        ord("٠"): "0", ord("١"): "1", ord("٢"): "2", ord("٣"): "3", ord("٤"): "4",
        ord("٥"): "5", ord("٦"): "6", ord("٧"): "7", ord("٨"): "8", ord("٩"): "9",
    }
    translated = phone.translate(persian_arabic)
    return re.sub(r"\D+", "", translated)


def safe_reply(func, *args, **kwargs):
    """Wrapper to catch forbidden errors when sending or editing messages.

    Some Telegram API calls fail with BadRequest("message is not modified") or
    if the message is deleted.  This helper suppresses such exceptions.
    """
    try:
        return func(*args, **kwargs)
    except (BadRequest, Forbidden) as exc:
        # Only suppress known benign errors
        if any(
            s in str(exc).lower()
            for s in ["message is not modified", "message to edit not found", "query is too old"]
        ):
            return None
        raise


###############################################################################
# Patient Commands: /start, /ping, /me, /rx
###############################################################################

async def ensure_private(update: Update) -> bool:
    """Return True if the chat is private; otherwise send a message and return False."""
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await update.effective_message.reply_text("⛔ این دستور فقط در گفتگوی خصوصی قابل استفاده است.")
        return False
    return True


async def cmd_ping(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Reply with a simple pong for health checks."""
    if not await ensure_private(update):
        return
    msg = update.effective_message or update.message
    if not msg:
        return
    await msg.reply_text("pong")


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /start command.  Upsert the member and greet."""
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat:
        return
    await ensure_member(chat.id, user.username)
    msg = update.effective_message or update.message
    if not msg:
        return
    await msg.reply_text(
        "سلام! خوش آمدید. از دستور /rx برای ارسال نسخه یا /me برای مشاهده پروفایل خود استفاده کنید.",
        disable_web_page_preview=True,
    )


async def cmd_me(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Show a member's profile summary in private chats."""
    if not await ensure_private(update):
        return
    chat_id = update.effective_chat.id
    row = await get_member_by_chat(chat_id)
    if not row:
        await update.effective_message.reply_text("پروفایل یافت نشد.")
        return
    blocked = bool(row["blocked"])
    lines = [
        "👤 پروفایل شما:",
        f"شناسه عضو: {row['member_id']}",
        f"یوزرنیم: @{row['username'] or '—'}",  # username may be None
        f"چت آیدی: {row['chat_id']}",
        f"اولین بازدید: {row['first_seen']}",
        f"آخرین بازدید: {row['last_seen']}",
        f"وضعیت مسدودسازی: {'بله' if blocked else 'خیر'}",
    ]
    if blocked and row["blocked_reason"]:
        lines.append(f"دلیل مسدودسازی: {row['blocked_reason']}")
    await update.effective_message.reply_text("\n".join(lines), disable_web_page_preview=True)


###############################################################################
# Prescription Intake Flow (/rx)
###############################################################################

# Keys used in context.user_data for the rx flow
KEY_RX_STATE = "rx_state"
KEY_RX = "rx"

# States for the RX flow.  These strings guide the conversation.
STATE_CHOOSE_KIND = "rx_choose_kind"
STATE_PAPER_PHONE = "rx_paper_phone"
STATE_PAPER_PHOTOS = "rx_paper_photos"
STATE_PAPER_NOTE = "rx_paper_note"
STATE_ELECT_NID = "rx_elect_nid"
STATE_ELECT_TRACK = "rx_elect_track"
STATE_ELECT_PHONE = "rx_elect_phone"
STATE_ELECT_NOTE = "rx_elect_note"


async def cmd_rx(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Start the prescription intake process."""
    if not await ensure_private(update):
        return
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat:
        return
    # Initialize the rx state
    context.user_data[KEY_RX] = {}
    context.user_data[KEY_RX_STATE] = STATE_CHOOSE_KIND
    await ensure_member(chat.id, user.username)
    keyboard = [
        [
            InlineKeyboardButton("🧾 نسخه کاغذی", callback_data="rx.kind:paper"),
            InlineKeyboardButton("💊 نسخه الکترونیکی", callback_data="rx.kind:elect"),
        ]
    ]
    await update.effective_message.reply_text(
        "لطفاً نوع نسخه خود را انتخاب کنید:",
        reply_markup=InlineKeyboardMarkup(keyboard),
    )


async def rx_kind_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle selection of prescription kind (paper/electronic)."""
    query = update.callback_query
    await query.answer()
    data = query.data.split(":", 1)
    kind = data[1] if len(data) > 1 else ""
    context.user_data[KEY_RX] = {
        "kind": kind,
        "photos": [],
        "nid": None,
        "track_code": None,
        "phone": None,
        "note": None,
    }
    chat = update.effective_chat
    user = update.effective_user
    await ensure_member(chat.id, user.username)
    if kind == "paper":
        context.user_data[KEY_RX_STATE] = STATE_PAPER_PHONE
        await query.edit_message_text(
            "لطفاً شماره تماس خود را وارد کنید:",
            reply_markup=None,
        )
    elif kind == "elect":
        context.user_data[KEY_RX_STATE] = STATE_ELECT_NID
        await query.edit_message_text(
            "لطفاً کد ملی ۱۰ رقمی خود را وارد کنید:",
            reply_markup=None,
        )
    else:
        await query.edit_message_text("انتخاب نامعتبر.")


async def handle_rx_messages(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle incoming text during the rx flow."""
    if not await ensure_private(update):
        return
    state = context.user_data.get(KEY_RX_STATE)
    if not state:
        return
    # Safely get the incoming message and text
    msg = update.effective_message or update.message
    if not msg:
        return
    text = (msg.text or "").strip()
    # Cancel command for both flows
    if text.lower().startswith("/cancel"):
        context.user_data.pop(KEY_RX_STATE, None)
        context.user_data.pop(KEY_RX, None)
        await msg.reply_text("فرآیند ثبت نسخه لغو شد.")
        return
    # Paper flow: phone
    if state == STATE_PAPER_PHONE:
        phone = phone_norm(text)
        if not phone:
            await msg.reply_text("شماره تماس معتبر نیست. لطفاً دوباره وارد کنید.")
            return
        context.user_data[KEY_RX]["phone"] = phone
        context.user_data[KEY_RX_STATE] = STATE_PAPER_PHOTOS
        await msg.reply_text(
            "لطفاً عکس‌های نسخه را ارسال کنید. پس از ارسال همه عکس‌ها، /finish را بزنید یا /cancel برای لغو.",
        )
        return
    # Paper flow: note
    if state == STATE_PAPER_NOTE:
        # Accept note (optional).  If user sent /skip, treat as empty.
        if text.lower().startswith("/skip"):
            note = None
        else:
            note = text if text else None
        context.user_data[KEY_RX]["note"] = note
        await submit_rx(update, context)
        return
    # Electronic flow: national ID
    if state == STATE_ELECT_NID:
        if not re.fullmatch(r"\d{10}", phone_norm(text)):
            await msg.reply_text("کد ملی باید ۱۰ رقم باشد.")
            return
        context.user_data[KEY_RX]["nid"] = phone_norm(text)
        context.user_data[KEY_RX_STATE] = STATE_ELECT_TRACK
        await msg.reply_text("لطفاً کد رهگیری نسخه (حداقل ۵ رقم) را وارد کنید:")
        return
    # Electronic flow: track code
    if state == STATE_ELECT_TRACK:
        code = phone_norm(text)
        if not code or len(code) < 5:
            await msg.reply_text("کد رهگیری معتبر نیست. حداقل ۵ رقم.")
            return
        context.user_data[KEY_RX]["track_code"] = code
        context.user_data[KEY_RX_STATE] = STATE_ELECT_PHONE
        await msg.reply_text("شماره تماس خود را وارد کنید:")
        return
    # Electronic flow: phone
    if state == STATE_ELECT_PHONE:
        phone = phone_norm(text)
        if not phone:
            await msg.reply_text("شماره تماس معتبر نیست.")
            return
        context.user_data[KEY_RX]["phone"] = phone
        context.user_data[KEY_RX_STATE] = STATE_ELECT_NOTE
        await msg.reply_text("توضیحات (اختیاری) را وارد کنید یا /skip برای بدون توضیح:")
        return
    # Electronic flow: note
    if state == STATE_ELECT_NOTE:
        if text.lower().startswith("/skip"):
            note = None
        else:
            note = text if text else None
        context.user_data[KEY_RX]["note"] = note
        await submit_rx(update, context)
        return


async def handle_rx_photo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle incoming photo messages during the paper flow."""
    if not await ensure_private(update):
        return
    state = context.user_data.get(KEY_RX_STATE)
    if state != STATE_PAPER_PHOTOS:
        return
    # Safely get the incoming message and its photos
    msg = update.effective_message or update.message
    if not msg or not getattr(msg, "photo", None):
        return
    photo = msg.photo[-1]  # highest resolution
    # Save file_id and dimensions
    info = {
        "file_id": photo.file_id,
        "width": photo.width,
        "height": photo.height,
    }
    context.user_data[KEY_RX]["photos"].append(info)
    # Provide quick feedback to user
    await msg.reply_text(f"عکس {len(context.user_data[KEY_RX]['photos'])} ذخیره شد.")


async def cmd_finish(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Signal that the patient has finished sending photos and should enter a note."""
    if not await ensure_private(update):
        return
    state = context.user_data.get(KEY_RX_STATE)
    # Safely get the message
    msg = update.effective_message or update.message
    if not msg:
        return
    if state != STATE_PAPER_PHOTOS:
        await msg.reply_text("دستور در این مرحله مجاز نیست.")
        return
    if not context.user_data[KEY_RX].get("photos"):
        await msg.reply_text("هیچ عکسی دریافت نشد. لطفاً ابتدا عکس ارسال کنید یا /cancel.")
        return
    context.user_data[KEY_RX_STATE] = STATE_PAPER_NOTE
    await msg.reply_text("توضیحات (اختیاری) را وارد کنید یا /skip برای بدون توضیح:")


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Cancel the ongoing prescription flow."""
    if not await ensure_private(update):
        return
    # Safely get the message
    msg = update.effective_message or update.message
    if not msg:
        return
    # Clear any RX state
    if KEY_RX in context.user_data or KEY_RX_STATE in context.user_data:
        context.user_data.pop(KEY_RX, None)
        context.user_data.pop(KEY_RX_STATE, None)
        await msg.reply_text("فرآیند ثبت نسخه لغو شد.")
    else:
        await msg.reply_text("هیچ فرآیند فعالی برای لغو وجود ندارد.")


async def submit_rx(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Finalize and store the prescription, then notify the patient and admin group."""
    data = context.user_data.get(KEY_RX, {})
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user:
        return
    # Ensure member exists and retrieve member_id
    member_row = await ensure_member(chat.id, user.username)
    member_id = member_row["member_id"]
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    # Build fields
    photos_json = json.dumps(data.get("photos") or []) if data.get("photos") else None
    nid = data.get("nid")
    track_code = data.get("track_code")
    phone = data.get("phone")
    note = data.get("note")
    status = "new"
    # Insert into DB
    async with DB_LOCK:
        cur = DB.cursor()
        cur.execute(
            "INSERT INTO prescriptions (member_id, patient_chat_id, created_at, photos_json, nid, track_code, phone, note, status)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                member_id,
                chat.id,
                now,
                photos_json,
                nid,
                track_code,
                phone,
                note,
                status,
            ),
        )
        presc_id = cur.lastrowid
        DB.commit()
    # Clear state
    context.user_data.pop(KEY_RX, None)
    context.user_data.pop(KEY_RX_STATE, None)
    # Notify patient
    msg = update.effective_message or update.message
    if msg:
        await msg.reply_text(
            f"✅ نسخه شما با شناسه #{presc_id} ثبت شد. پس از بررسی اطلاع‌رسانی می‌شود.",
        )
    # Post to admin group if configured
    if ADMIN_GROUP_ID:
        try:
            await send_to_admin_group(presc_id)
        except Exception as exc:
            log.exception("Error posting to admin group: %s", exc)
    else:
        log.warning("ADMIN_GROUP_ID not set; skipping admin group post for case #%s", presc_id)


async def send_to_admin_group(presc_id: int) -> None:
    """Send a new case to the admin group with summary and inline keyboard."""
    # Fetch case and member details
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (presc_id,))
    if not presc:
        return
    member = await db_fetch_one(
        "SELECT member_id, phone FROM members WHERE member_id=?", (presc["member_id"],)
    )
    # Build caption
    parts = [
        f"# پرونده {presc_id}",
        f"وضعیت: {presc['status'] or 'نامشخص'}",
        f"شناسه عضو: {presc['member_id']}",
        f"ایجاد: {presc['created_at']}",
    ]
    if presc["nid"]:
        parts.append(f"کد ملی: {presc['nid']}")
    if presc["track_code"]:
        parts.append(f"رهگیری: {presc['track_code']}")
    if presc["phone"]:
        parts.append(f"تلفن: {presc['phone']}")
    if presc["note"]:
        note_txt = presc["note"]
        # Truncate long notes for the group caption
        if len(note_txt) > 100:
            note_txt = note_txt[:97] + "..."
        parts.append(f"یادداشت: {note_txt}")
    # Count photos
    photos = []
    if presc["photos_json"]:
        try:
            photos = json.loads(presc["photos_json"])
        except Exception:
            photos = []
    if photos:
        parts.append(f"تعداد عکس‌ها: {len(photos)}")
    caption = "\n".join(parts)
    # Build inline keyboard
    buttons = []
    # First row: claim
    buttons.append([
        InlineKeyboardButton("🧩 قبول پرونده", callback_data=f"adm.cases.claim:{presc_id}"),
    ])
    # Second row: gallery (if photos)
    if photos:
        buttons.append([
            InlineKeyboardButton("📷 گالری", callback_data=f"adm.cases.photos:{presc_id}"),
        ])
    # Third row: detail
    buttons.append([
        InlineKeyboardButton("🔎 جزئیات", callback_data=f"adm.cases.detail:{presc_id}"),
    ])
    markup = InlineKeyboardMarkup(buttons)
    # Send message to group
    application = context_application  # type: ignore; defined later
    msg = await application.bot.send_message(
        chat_id=ADMIN_GROUP_ID,
        text=caption,
        reply_markup=markup,
        disable_web_page_preview=True,
    )
    # Store group message id for future edits
    await db_execute(
        "UPDATE prescriptions SET admin_msg_map=? WHERE id=?",
        (json.dumps({str(ADMIN_GROUP_ID): msg.message_id}), presc_id),
    )


###############################################################################
# Admin Case Handlers (claim, photos, detail, status)
###############################################################################

PATIENT_STATUS_MESSAGES: Dict[str, str] = {
    "preparing": "🔔 نسخه شما در حال آماده‌سازی است.",
    "ready": "✅ نسخه شما آماده تحویل است.",
    "delivered": "🚚 نسخه شما تحویل شد.",
    "rejected": "⛔ نسخه شما رد شد.",
}

# In‑memory caches for rate limiting and idempotency of patient notifications
PATIENT_NOTIFY_LAST: Dict[int, float] = {}
PATIENT_STATUS_SENT: Dict[str, float] = {}


async def notify_patient_status(presc: sqlite3.Row, status_key: str) -> None:
    """Notify the patient about a status change, with rate limits and idempotency.

    Uses two caches: PATIENT_STATUS_SENT keyed by case/status to suppress
    duplicate notifications within 120 seconds, and PATIENT_NOTIFY_LAST keyed
    by patient_chat_id to ensure at least 20 seconds between any two
    notifications to the same patient.
    """
    # Build event key for idempotency
    event_key = f"{presc['id']}:{status_key}"
    now_ts = datetime.now().timestamp()
    # Idempotency: same status for same case within 120s
    if event_key in PATIENT_STATUS_SENT:
        if now_ts - PATIENT_STATUS_SENT[event_key] < 120:
            return
    # Rate limit: same patient within 20s
    pid = presc["patient_chat_id"]
    if pid in PATIENT_NOTIFY_LAST:
        if now_ts - PATIENT_NOTIFY_LAST[pid] < 20:
            return
    # Compose message
    msg = PATIENT_STATUS_MESSAGES.get(status_key)
    if not msg:
        return
    try:
        await context_application.bot.send_message(pid, msg)
        PATIENT_NOTIFY_LAST[pid] = now_ts
        PATIENT_STATUS_SENT[event_key] = now_ts
    except Forbidden:
        # Patient blocked the bot; find assigned admin and send a warning
        assigned_admin = presc["assigned_admin"]
        if assigned_admin:
            try:
                await context_application.bot.send_message(
                    assigned_admin,
                    f"⚠️ امکان ارسال پیام به بیمار وجود ندارد. کاربر ربات را مسدود کرده است.",
                )
            except Exception:
                pass
    except Exception as exc:
        log.exception("Error notifying patient: %s", exc)


def build_admin_pv_keyboard(presc_id: int, status: str, photos: bool) -> InlineKeyboardMarkup:
    """Construct inline keyboard for admin PV card."""
    buttons: List[List[InlineKeyboardButton]] = []
    # Row: gallery
    if photos:
        buttons.append([
            InlineKeyboardButton("📷 گالری", callback_data=f"adm.cases.photos:{presc_id}"),
        ])
    # Row: statuses
    buttons.append([
        InlineKeyboardButton("🧩 آماده‌سازی", callback_data=f"adm.cases.status:{presc_id}:preparing"),
        InlineKeyboardButton("✅ آماده", callback_data=f"adm.cases.status:{presc_id}:ready"),
    ])
    buttons.append([
        InlineKeyboardButton("🚚 تحویل", callback_data=f"adm.cases.status:{presc_id}:delivered"),
        InlineKeyboardButton("⛔ رد", callback_data=f"adm.cases.status:{presc_id}:rejected"),
    ])
    return InlineKeyboardMarkup(buttons)


async def adm_cases_claim_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle claim of a case by an admin."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user:
        return
    user_id = user.id
    # Check admin permission
    if not (is_owner(user_id) or await has_perm(user_id, "prescriptions")):
        await query.answer("⛔ اجازه ندارید.", show_alert=True)
        return
    # Extract case ID
    _, case_id_str = query.data.split(":", 1)
    try:
        case_id = int(case_id_str)
    except Exception:
        await query.answer("شناسه نامعتبر است.", show_alert=True)
        return
    # Fetch case
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    if not presc:
        await query.answer("پرونده یافت نشد.", show_alert=True)
        return
    # Check assignment
    assigned = presc["assigned_admin"]
    if assigned and assigned != user_id and not is_owner(user_id):
        await query.answer("این پرونده در دست ادمین دیگری است.", show_alert=True)
        return
    # Assign case if unassigned
    now_status = presc["status"] or "new"
    new_status = "preparing" if now_status == "new" else now_status
    async with DB_LOCK:
        DB.execute(
            "UPDATE prescriptions SET assigned_admin=?, status=? WHERE id=?",
            (user_id, new_status, case_id),
        )
        DB.commit()
    # Record event
    await db_execute(
        "INSERT INTO case_events (prescription_id, actor_id, event, payload)"
        " VALUES (?, ?, ?, ?)",
        (case_id, user_id, "claim", None),
    )
    # Build admin PV card
    photos_exist = bool(presc["photos_json"])
    kb = build_admin_pv_keyboard(case_id, new_status, photos_exist)
    # Compose caption for admin PV card
    lines = [
        f"# پرونده {case_id}",
        f"وضعیت: {new_status}",
        f"شناسه عضو: {presc['member_id']}",
        f"ایجاد: {presc['created_at']}",
    ]
    if presc["nid"]:
        lines.append(f"کد ملی: {presc['nid']}")
    if presc["track_code"]:
        lines.append(f"رهگیری: {presc['track_code']}")
    if presc["phone"]:
        lines.append(f"تلفن: {presc['phone']}")
    if presc["note"]:
        note_txt = presc["note"]
        if len(note_txt) > 200:
            note_txt = note_txt[:197] + "..."
        lines.append(f"یادداشت: {note_txt}")
    caption = "\n".join(lines)
    # Send or edit the admin's PV message
    # We'll always send a new message for simplicity; advanced
    # implementations could reuse previous messages.
    await context.bot.send_message(
        chat_id=user_id,
        text=caption,
        reply_markup=kb,
        disable_web_page_preview=True,
    )
    # Update group caption to reflect assignment and status
    await update_group_caption(case_id)


async def adm_cases_status_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle status change actions for a case."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user:
        return
    user_id = user.id
    # Check permission
    if not (is_owner(user_id) or await has_perm(user_id, "prescriptions")):
        await query.answer("⛔ اجازه ندارید.", show_alert=True)
        return
    # Extract case_id and status
    try:
        _, case_id_str, status_key = query.data.split(":", 2)
        case_id = int(case_id_str)
    except Exception:
        await query.answer("داده نامعتبر است.", show_alert=True)
        return
    # Fetch case
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    if not presc:
        await query.answer("پرونده یافت نشد.", show_alert=True)
        return
    assigned = presc["assigned_admin"]
    # Only owner or assigned admin can change status
    if not is_owner(user_id) and assigned != user_id:
        await query.answer("این پرونده تحت مدیریت شما نیست.", show_alert=True)
        return
    # Update status and record event
    async with DB_LOCK:
        DB.execute(
            "UPDATE prescriptions SET status=? WHERE id=?",
            (status_key, case_id),
        )
        DB.commit()
    await db_execute(
        "INSERT INTO case_events (prescription_id, actor_id, event, payload)"
        " VALUES (?, ?, ?, ?)",
        (case_id, user_id, f"status:{status_key}", None),
    )
    # Fetch updated case
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    # Notify patient
    if presc:
        await notify_patient_status(presc, status_key)
    # Edit group caption
    await update_group_caption(case_id)
    # Edit admin PV card: update caption and keyboard
    photos_exist = bool(presc and presc["photos_json"])
    kb = build_admin_pv_keyboard(case_id, status_key, photos_exist)
    caption_lines = [
        f"# پرونده {case_id}",
        f"وضعیت: {status_key}",
        f"شناسه عضو: {presc['member_id']}",
        f"ایجاد: {presc['created_at']}",
    ]
    if presc["nid"]:
        caption_lines.append(f"کد ملی: {presc['nid']}")
    if presc["track_code"]:
        caption_lines.append(f"رهگیری: {presc['track_code']}")
    if presc["phone"]:
        caption_lines.append(f"تلفن: {presc['phone']}")
    if presc["note"]:
        note_txt = presc["note"]
        if len(note_txt) > 200:
            note_txt = note_txt[:197] + "..."
        caption_lines.append(f"یادداشت: {note_txt}")
    caption = "\n".join(caption_lines)
    # For PV, we edit the message that triggered the callback
    try:
        await query.edit_message_text(
            caption,
            reply_markup=kb,
            disable_web_page_preview=True,
        )
    except Exception:
        # swallow benign edit errors
        pass


async def adm_cases_detail_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Send detailed information about a case to the tapping admin in PV."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user:
        return
    user_id = user.id
    # Check permission
    if not (is_owner(user_id) or await has_perm(user_id, "prescriptions")):
        await query.answer("⛔ اجازه ندارید.", show_alert=True)
        return
    # Extract case id
    try:
        _, case_id_str = query.data.split(":", 1)
        case_id = int(case_id_str)
    except Exception:
        await query.answer("شناسه نامعتبر است.", show_alert=True)
        return
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    if not presc:
        await query.answer("پرونده یافت نشد.", show_alert=True)
        return
    # Build detailed message
    lines = [
        f"# پرونده {case_id}",
        f"شناسه عضو: {presc['member_id']}",
        f"ایجاد: {presc['created_at']}",
        f"وضعیت: {presc['status']}",
    ]
    if presc["nid"]:
        lines.append(f"کد ملی: {presc['nid']}")
    if presc["track_code"]:
        lines.append(f"کد رهگیری: {presc['track_code']}")
    if presc["phone"]:
        lines.append(f"تلفن: {presc['phone']}")
    if presc["note"]:
        lines.append(f"یادداشت: {presc['note']}")
    lines.append("----------------------")
    events = await db_fetch_all(
        "SELECT actor_id, event, payload, created_at FROM case_events WHERE prescription_id=? ORDER BY id DESC LIMIT 10",
        (case_id,),
    )
    if events:
        lines.append("آخرین رویدادها:")
        for ev in events:
            lines.append(f"{ev['created_at']}: {ev['event']} توسط {ev['actor_id']}")
    else:
        lines.append("بدون رویداد")
    await context.bot.send_message(
        chat_id=user_id,
        text="\n".join(lines),
        disable_web_page_preview=True,
    )


async def adm_cases_photos_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Send the prescription photos to the tapping admin in PV."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user:
        return
    user_id = user.id
    # Permission check
    if not (is_owner(user_id) or await has_perm(user_id, "prescriptions")):
        await query.answer("⛔ اجازه ندارید.", show_alert=True)
        return
    # Extract case id
    try:
        _, case_id_str = query.data.split(":", 1)
        case_id = int(case_id_str)
    except Exception:
        await query.answer("شناسه نامعتبر است.", show_alert=True)
        return
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    if not presc:
        await query.answer("پرونده یافت نشد.", show_alert=True)
        return
    # Load photos
    photos = []
    if presc["photos_json"]:
        try:
            photos = json.loads(presc["photos_json"])
        except Exception:
            photos = []
    if not photos:
        await query.answer("عکسی وجود ندارد.", show_alert=True)
        return
    # Send photos one by one
    for idx, info in enumerate(photos):
        try:
            await context.bot.send_photo(
                chat_id=user_id,
                photo=info["file_id"],
                caption=f"عکس {idx + 1} از {len(photos)}",
            )
        except Exception:
            pass


async def update_group_caption(case_id: int) -> None:
    """Edit the caption of the admin group message to reflect current status and assignment."""
    # Fetch case row
    presc = await db_fetch_one("SELECT * FROM prescriptions WHERE id=?", (case_id,))
    if not presc:
        return
    # Determine caption as in send_to_admin_group
    parts = [
        f"# پرونده {case_id}",
        f"وضعیت: {presc['status'] or 'نامشخص'}",
        f"شناسه عضو: {presc['member_id']}",
        f"ایجاد: {presc['created_at']}",
    ]
    if presc["nid"]:
        parts.append(f"کد ملی: {presc['nid']}")
    if presc["track_code"]:
        parts.append(f"رهگیری: {presc['track_code']}")
    if presc["phone"]:
        parts.append(f"تلفن: {presc['phone']}")
    if presc["note"]:
        note_txt = presc["note"]
        if len(note_txt) > 100:
            note_txt = note_txt[:97] + "..."
        parts.append(f"یادداشت: {note_txt}")
    # Photos count
    photos_exist = False
    if presc["photos_json"]:
        try:
            photos = json.loads(presc["photos_json"])
            if photos:
                parts.append(f"تعداد عکس‌ها: {len(photos)}")
                photos_exist = True
        except Exception:
            pass
    caption = "\n".join(parts)
    # Build group keyboard (similar to send_to_admin_group)
    buttons = []
    buttons.append([
        InlineKeyboardButton("🧩 قبول پرونده", callback_data=f"adm.cases.claim:{case_id}"),
    ])
    if photos_exist:
        buttons.append([
            InlineKeyboardButton("📷 گالری", callback_data=f"adm.cases.photos:{case_id}"),
        ])
    buttons.append([
        InlineKeyboardButton("🔎 جزئیات", callback_data=f"adm.cases.detail:{case_id}"),
    ])
    markup = InlineKeyboardMarkup(buttons)
    # Retrieve stored group message id
    msg_map_json = presc["admin_msg_map"]
    if msg_map_json:
        try:
            msg_map = json.loads(msg_map_json)
        except Exception:
            msg_map = {}
    else:
        msg_map = {}
    msg_id = msg_map.get(str(ADMIN_GROUP_ID)) or presc.get("admin_group_message_id")
    if not msg_id:
        return
    # Edit group message
    try:
        await context_application.bot.edit_message_text(
            chat_id=ADMIN_GROUP_ID,
            message_id=msg_id,
            text=caption,
            reply_markup=markup,
            disable_web_page_preview=True,
        )
    except Exception as exc:
        # swallow benign errors
        if isinstance(exc, BadRequest) and (
            "message is not modified" in str(exc).lower() or
            "message to edit not found" in str(exc).lower()
        ):
            return
        log.exception("Error updating group caption: %s", exc)


###############################################################################
# Owner Console
###############################################################################

async def cmd_owner(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle /owner command with subcommands."""
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat:
        return
    if not is_owner(user.id):
        await update.effective_message.reply_text("⛔ این دستور فقط برای مالک است.")
        return
    if getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await update.effective_message.reply_text("⛔ این دستور فقط در گفتگوی خصوصی قابل استفاده است.")
        return
    args = context.args or []
    if not args:
        await update.effective_message.reply_text(
            "دستورات پنل مالک:\n"
            "/owner admins [صفحه] - لیست ادمین‌ها\n"
            "/owner add <uid> - افزودن/فعال‌کردن ادمین\n"
            "/owner del <uid> - غیرفعال کردن ادمین\n"
            "/owner perms <uid> - مدیریت پرمیژن‌ها\n"
            "/owner block <member_id> [reason] - مسدود کردن بیمار\n"
            "/owner unblock <member_id> - رفع مسدودسازی\n"
            "همچنین می‌توانید از دکمه‌های اینلاین برای مدیریت پرمیژن‌ها استفاده کنید.",
            disable_web_page_preview=True,
        )
        return
    sub = args[0].lower()
    if sub == "admins":
        page = 1
        if len(args) > 1 and args[1].isdigit():
            page = max(1, int(args[1]))
        await owner_send_admins(update, context, page)
        return
    if sub == "perms":
        if len(args) < 2 or not args[1].isdigit():
            await update.effective_message.reply_text("فرمت: /owner perms <uid>")
            return
        uid = int(args[1])
        await owner_open_perms(update, context, uid)
        return
    if sub == "add":
        if len(args) < 2 or not args[1].isdigit():
            await update.effective_message.reply_text("فرمت: /owner add <uid>")
            return
        uid = int(args[1])
        await ensure_admin(uid)
        await set_admin_active(uid, True)
        log.info(f"owner {user.id} activated admin {uid}")
        await update.effective_message.reply_text("✅ ادمین فعال شد.")
        return
    if sub == "del":
        if len(args) < 2 or not args[1].isdigit():
            await update.effective_message.reply_text("فرمت: /owner del <uid>")
            return
        uid = int(args[1])
        await set_admin_active(uid, False)
        log.info(f"owner {user.id} deactivated admin {uid}")
        await update.effective_message.reply_text("✅ ادمین غیرفعال شد.")
        return
    if sub == "block":
        if len(args) < 2:
            await update.effective_message.reply_text("فرمت: /owner block <member_id> [reason]")
            return
        member_id = args[1]
        reason = " ".join(args[2:]) if len(args) > 2 else None
        success = await block_member(member_id, reason)
        if success:
            log.info(f"owner {user.id} blocked member {member_id}")
            await update.effective_message.reply_text("✅ مسدود شد.")
        else:
            await update.effective_message.reply_text("❌ عضو یافت نشد.")
        return
    if sub == "unblock":
        if len(args) < 2:
            await update.effective_message.reply_text("فرمت: /owner unblock <member_id>")
            return
        member_id = args[1]
        success = await unblock_member(member_id)
        if success:
            log.info(f"owner {user.id} unblocked member {member_id}")
            await update.effective_message.reply_text("✅ رفع مسدودسازی.")
        else:
            await update.effective_message.reply_text("❌ عضو یافت نشد.")
        return
    await update.effective_message.reply_text("دستور نامعتبر است.")


async def owner_send_admins(update: Update, context: ContextTypes.DEFAULT_TYPE, page: int = 1, query: Optional['CallbackQuery'] = None) -> None:
    """Send a paginated list of admins with inline buttons."""
    limit = 10
    offset = max(0, (page - 1) * limit)
    admins = await list_admins(offset=offset, limit=limit)
    lines = []
    for adm in admins:
        uid = adm["tg_user_id"]
        active = adm["active"]
        created_at = adm.get("created_at") or ""
        lines.append(f"{uid} | {'فعال' if active else 'غیرفعال'} | {created_at}")
    text = f"🧑‍💻 فهرست ادمین‌ها (صفحه {page})\n" + ("\n".join(lines) if lines else "بدون ادمین")
    # Build keyboard
    keyboard: List[List[InlineKeyboardButton]] = []
    for adm in admins:
        uid = adm["tg_user_id"]
        keyboard.append([
            InlineKeyboardButton(
                f"مدیریت پرمیژن‌ها {uid}",
                callback_data=f"own.perm.open:{uid}",
            )
        ])
    nav_row: List[InlineKeyboardButton] = []
    if page > 1:
        nav_row.append(InlineKeyboardButton("« قبلی", callback_data=f"own.admins.page:{page - 1}"))
    # If there might be more admins, show next
    if admins and len(admins) == limit:
        nav_row.append(InlineKeyboardButton("بعدی »", callback_data=f"own.admins.page:{page + 1}"))
    if nav_row:
        keyboard.append(nav_row)
    markup = InlineKeyboardMarkup(keyboard)
    if query:
        try:
            await query.edit_message_text(
                text=text,
                reply_markup=markup,
                disable_web_page_preview=True,
            )
        except Exception:
            pass
    else:
        await update.effective_message.reply_text(
            text=text,
            reply_markup=markup,
            disable_web_page_preview=True,
        )


async def owner_open_perms(update: Update, context: ContextTypes.DEFAULT_TYPE, uid: int, query: Optional['CallbackQuery'] = None) -> None:
    """Open a permissions card for a specific admin."""
    # Fetch permissions
    row = await db_fetch_one(
        "SELECT permissions, is_owner, active FROM admins WHERE tg_user_id=?",
        (uid,),
    )
    if not row:
        if query:
            await query.answer("ادمین یافت نشد", show_alert=True)
        else:
            await update.effective_message.reply_text("ادمین یافت نشد.")
        return
    perms = row["permissions"]
    # Build lines
    lines = [f"🧑‍💼 ادمین: {uid}"]
    for name in ["prescriptions", "patients", "feedback", "stats"]:
        bit = PERM_MAP[name]
        lines.append(f"{name}: {'✅' if (perms & bit) else '❌'}")
    caption = "\n".join(lines)
    # Build buttons: toggles and close
    buttons: List[List[InlineKeyboardButton]] = []
    for name in ["prescriptions", "patients", "feedback", "stats"]:
        current = bool(perms & PERM_MAP[name])
        label = ("✅ " if current else "❌ ") + name
        buttons.append([
            InlineKeyboardButton(
                label,
                callback_data=f"own.perm.toggle:{uid}:{name}",
            )
        ])
    buttons.append([
        InlineKeyboardButton("✖️ بستن", callback_data="own.perm.close"),
    ])
    markup = InlineKeyboardMarkup(buttons)
    if query:
        try:
            await query.edit_message_text(
                caption,
                reply_markup=markup,
                disable_web_page_preview=True,
            )
        except Exception:
            pass
    else:
        await update.effective_message.reply_text(
            caption,
            reply_markup=markup,
            disable_web_page_preview=True,
        )


async def owner_admins_page_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback handler for pagination of admins list."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user or not is_owner(user.id):
        await query.answer("⛔ فقط برای مالک.", show_alert=True)
        return
    # Only in private chat
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await query.answer("⛔ فقط در PV.", show_alert=True)
        return
    try:
        _, page_str = query.data.split(":", 1)
        page = int(page_str)
        if page < 1:
            page = 1
    except Exception:
        page = 1
    await owner_send_admins(update, context, page, query=query)


async def owner_perm_open_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback handler to open perms card for an admin."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user or not is_owner(user.id):
        await query.answer("⛔ فقط برای مالک.", show_alert=True)
        return
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await query.answer("⛔ فقط در PV.", show_alert=True)
        return
    try:
        _, uid_str = query.data.split(":", 1)
        uid = int(uid_str)
    except Exception:
        await query.answer("شناسه نامعتبر", show_alert=True)
        return
    await owner_open_perms(update, context, uid, query=query)


async def owner_perm_toggle_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Toggle a permission for an admin from the perms card."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user or not is_owner(user.id):
        await query.answer("⛔ فقط برای مالک.", show_alert=True)
        return
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await query.answer("⛔ فقط در PV.", show_alert=True)
        return
    try:
        _, uid_str, perm = query.data.split(":", 2)
        uid = int(uid_str)
    except Exception:
        await query.answer("خطای داده", show_alert=True)
        return
    # Toggle the bit
    if await has_perm(uid, perm):
        await revoke_perm(uid, perm)
        log.info(f"owner {user.id} revoked {perm} from {uid}")
    else:
        await grant_perm(uid, perm)
        log.info(f"owner {user.id} granted {perm} to {uid}")
    # Refresh card
    await owner_open_perms(update, context, uid, query=query)


async def owner_perm_close_cb(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Close the permissions card."""
    query = update.callback_query
    await query.answer()
    user = update.effective_user
    if not user or not is_owner(user.id):
        await query.answer("⛔ فقط برای مالک.", show_alert=True)
        return
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "").lower() != ChatType.PRIVATE:
        await query.answer("⛔ فقط در PV.", show_alert=True)
        return
    try:
        await query.delete_message()
    except Exception:
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass


###############################################################################
# Main Bot Application
###############################################################################

def build_application() -> Application:
    """Create and configure the Telegram application."""
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN must be set in environment")
    # Create the application.  Use arbitrary number of worker threads (default=4)
    app = Application.builder().token(BOT_TOKEN).concurrent_updates(True).build()
    return app


async def register_handlers(app: Application) -> None:
    """Register all command, message, and callback handlers."""
    # Basic commands
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("ping", cmd_ping))
    app.add_handler(CommandHandler("me", cmd_me))
    app.add_handler(CommandHandler("rx", cmd_rx))
    app.add_handler(CommandHandler("finish", cmd_finish))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CommandHandler("owner", cmd_owner))
    # Handlers for messages during rx flow
    app.add_handler(MessageHandler(filters.TEXT & (~filters.COMMAND), handle_rx_messages))
    app.add_handler(MessageHandler(filters.PHOTO, handle_rx_photo))
    # Callback query handlers
    app.add_handler(CallbackQueryHandler(rx_kind_callback, pattern=r"^rx\.kind:(.*)$"))
    app.add_handler(CallbackQueryHandler(adm_cases_claim_cb, pattern=r"^adm\.cases\.claim:\d+$"))
    app.add_handler(CallbackQueryHandler(adm_cases_status_cb, pattern=r"^adm\.cases\.status:\d+:\w+$"))
    app.add_handler(CallbackQueryHandler(adm_cases_detail_cb, pattern=r"^adm\.cases\.detail:\d+$"))
    app.add_handler(CallbackQueryHandler(adm_cases_photos_cb, pattern=r"^adm\.cases\.photos:\d+$"))
    # Owner callback patterns
    app.add_handler(CallbackQueryHandler(owner_admins_page_cb, pattern=r"^own\.admins\.page:\d+$"))
    app.add_handler(CallbackQueryHandler(owner_perm_open_cb, pattern=r"^own\.perm\.open:\d+$"))
    app.add_handler(CallbackQueryHandler(owner_perm_toggle_cb, pattern=r"^own\.perm\.toggle:\d+:[a-z]+$"))
    app.add_handler(CallbackQueryHandler(owner_perm_close_cb, pattern=r"^own\.perm\.close$"))


async def on_startup(app: Application) -> None:
    """Called once when the bot starts to ensure schema and add owners."""
    await ensure_core_schema()
    # Insert owners into the admins table with is_owner=1
    for uid in OWNER_USER_IDS:
        async with DB_LOCK:
            row = DB.execute(
                "SELECT tg_user_id FROM admins WHERE tg_user_id=?", (uid,)
            ).fetchone()
            if row:
                DB.execute(
                    "UPDATE admins SET is_owner=1, active=1 WHERE tg_user_id=?",
                    (uid,),
                )
            else:
                now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                DB.execute(
                    "INSERT INTO admins (tg_user_id, display_name, permissions, is_owner, active, created_at)"
                    " VALUES (?, ?, 0, 1, 1, ?)",
                    (uid, None, now),
                )
            DB.commit()
    log.info("Owners ensured in admins table.")


async def main() -> None:
    """Main entry point to start the bot."""
    # Build app
    app = build_application()
    global context_application
    context_application = app  # Expose globally for notify_patient_status
    # Register handlers
    await register_handlers(app)
    # Add startup callback
    app.post_init = on_startup
    # Run polling
    log.info("Bot starting...")
    await app.run_polling()
    log.info("Bot stopped.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        log.info("Bot stopped by user.")