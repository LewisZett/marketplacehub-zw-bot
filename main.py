"""
MarketplaceHub ZW - Python port of the n8n workflow "MarketplaceHub ZW v25"
============================================================================

This is a 1:1 functional port of the 164-node n8n workflow (webhook + Code +
HTTP Request + If/Switch + Wait + Schedule Trigger nodes) into a single
FastAPI application, suitable for deployment on Railway alongside an
existing n8n instance.

WHAT THIS DOES
---------------
Receives WhatsApp webhook events (Green API "incomingMessageReceived"),
parses commands (HAVE / WANT / SEARCH / STATUS / CANCEL / SCORE / BULK /
HELP), matches buyers and sellers against a Supabase Postgres database
(tables: available, wanted, user_sessions), posts qualifying listings to
WhatsApp channels, and runs two background jobs that mirror the original
n8n Schedule Trigger nodes:
  - a 3x/day digest poster (12:00 / 16:00 / 20:00 Africa/Harare)
  - a 23-hour "your match window is closing" reminder, checked every 15 min

NOTES / ASSUMPTIONS CARRIED OVER FROM THE SOURCE WORKFLOW
-----------------------------------------------------------
- The Supabase REST API is used directly (same as the n8n HTTP Request
  nodes), so no DB migration is needed - point this at the same project.
- The workflow's `geminiKey` Config value is never actually called anywhere
  in the workflow (verified by searching all 164 nodes) - "AI compliance
  filtering" in the source is plain keyword/regex matching, not an LLM
  call. This port preserves that (rule-based `compliance_filter`), and
  carries GEMINI_KEY through as an unused/reserved env var for parity.
- Several Config values are defined in the source workflow but never
  referenced by any node: pinPriceUSD, verifyPriceUSD, ecocashNumber,
  ecocashDisplayNum, sellDailyLimit, bulkMinItems, bulkPricePerTen,
  statusMaxListings, dailyChannelLimit. They're kept here as constants
  for parity but have no effect on behavior, exactly as in the source.
- Dedupe and compliance checks (HAVE Is Duplicate / Compliance Filter)
  are only wired in the source workflow behind a branch that is
  structurally unreachable in v25 (the "match not found" path off of an
  EXACT-match check, when EXACT by definition means a match WAS found).
  The functions are implemented here for completeness but, exactly as in
  the source, are not actually called in the live NONE/SUGGEST/EXACT
  routing. This is flagged here rather than silently "fixed".
- "Is Pending Category?" / PENDING_CATEGORY_HAVE / PENDING_CATEGORY_WANT
  session states are checked for but never written anywhere in v25 (the
  "Category-First" flow replaced them). Kept for parity; effectively dead.

DEPLOYMENT (Railway)
---------------------
1. Set the environment variables listed in the Config class below.
2. requirements.txt and Procfile are provided alongside this file.
3. Point Green API's webhook URL at: https://<your-railway-app>/partsbot

SECURITY NOTE
-------------
The source PDF/JSON had live Green API and Supabase credentials embedded
in plaintext. None of those are hardcoded here - everything is read from
environment variables. Strongly recommend rotating the Green API token
and Supabase service key, since they were committed to a document.
"""

import os
import re
import json
import random
import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import httpx
from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.responses import JSONResponse
from zoneinfo import ZoneInfo

try:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
except ImportError:  # pragma: no cover
    AsyncIOScheduler = None

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("marketplacehub")


# ============================================================================
# CONFIG  (mirrors the n8n "Config" / "Digest Config" / "Reminder Config" Set
# nodes - all secrets are pulled from env vars, never hardcoded)
# ============================================================================

class Config:
    # --- Green API (WhatsApp) ---
    GREEN_API_HOST = os.environ.get("GREEN_API_HOST", "")  # e.g. "7107.api.greenapi.com" (per-instance subdomain)
    GREEN_API_INSTANCE = os.environ.get("GREEN_API_INSTANCE", "")
    GREEN_API_TOKEN = os.environ.get("GREEN_API_TOKEN", "")

    # --- Supabase ---
    SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
    SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "")

    # --- Reserved / unused in actual bot logic (carried over for parity -
    #     see module docstring) ---
    GEMINI_KEY = os.environ.get("GEMINI_KEY", "")

    # --- WhatsApp channels (newsletter / channel JIDs) ---
    CHANNEL_PHONES = os.environ.get("CHANNEL_PHONES", "")
    CHANNEL_AUTO = os.environ.get("CHANNEL_AUTO", "")
    CHANNEL_PC = os.environ.get("CHANNEL_PC", "")

    # --- Admin ---
    ADMIN_NUMBER = os.environ.get("ADMIN_NUMBER", "")  # e.g. 263xxxxxxxxx@c.us
    ADMIN_CONTACT_DISPLAY = os.environ.get("ADMIN_CONTACT_DISPLAY", "")

    # --- Business config (matches Config Set node defaults) ---
    BOT_NAME = "MarketplaceHub ZW"
    LISTING_EXPIRY_DAYS = 7
    BULK_LISTING_EXPIRY_DAYS = 20
    CHANNEL_SCORE_THRESHOLD = 70
    DAILY_KNOWN_LIMIT_PER_CHANNEL = 30
    DAILY_MYSTERY_LIMIT_PER_CHANNEL = 30
    TIMEZONE = "Africa/Harare"

    # --- Defined upstream but unused by any node in the source workflow ---
    PIN_PRICE_USD = 3
    VERIFY_PRICE_USD = 15
    ECOCASH_NUMBER = os.environ.get("ECOCASH_NUMBER", "")
    ECOCASH_DISPLAY_NUM = os.environ.get("ECOCASH_DISPLAY_NUM", "")
    SELL_DAILY_LIMIT = 5
    BULK_MIN_ITEMS = 10
    BULK_PRICE_PER_TEN = 1
    STATUS_MAX_LISTINGS = 10
    DAILY_CHANNEL_LIMIT = 15

    CHANNEL_KEY_MAP = {"PHONES": "CHANNEL_PHONES", "AUTO": "CHANNEL_AUTO", "PC": "CHANNEL_PC"}

    @classmethod
    def channel_jid(cls, category: str) -> str:
        attr = cls.CHANNEL_KEY_MAP.get(category, "CHANNEL_PHONES")
        return getattr(cls, attr, "")


CAT_EMOJI = {"PHONES": "📱", "AUTO": "🚗", "PC": "💻"}
CAT_LABEL = {"PHONES": "Phones & Tech", "AUTO": "Auto & Mech", "PC": "PC & Computer"}
CAT_LABEL_SHORT = {"PHONES": "Phones", "AUTO": "Auto", "PC": "PC"}


# ============================================================================
# HTTP CLIENTS
# ============================================================================

_http: Optional[httpx.AsyncClient] = None


def get_http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=20.0)
    return _http


async def supabase_request(
    method: str,
    table: str,
    params: Optional[dict] = None,
    json_body: Any = None,
    prefer: Optional[str] = "resolution=merge-duplicates,return=representation",
    query_string: Optional[str] = None,
) -> list:
    """
    Mirrors the n8n HTTP Request nodes that call the Supabase REST API.
    Returns a list (empty list on failure / no rows), exactly like the
    `$input.all()` semantics the source workflow's If nodes check against
    (`$input.all().length > 0` == success).
    """
    url = f"{Config.SUPABASE_URL}/rest/v1/{table}"
    if query_string:
        url += f"?{query_string}"
    headers = {
        "apikey": Config.SUPABASE_KEY,
        "Authorization": f"Bearer {Config.SUPABASE_KEY}",
    }
    if method in ("POST", "PATCH"):
        headers["Content-Type"] = "application/json"
        if prefer:
            headers["Prefer"] = prefer
    try:
        resp = await get_http().request(method, url, params=params, json=json_body, headers=headers)
        if resp.status_code >= 400:
            log.warning("Supabase %s %s -> %s: %s", method, table, resp.status_code, resp.text[:300])
            return []
        if not resp.content:
            return []
        data = resp.json()
        if isinstance(data, list):
            return data
        return [data]
    except Exception as e:
        log.exception("Supabase request failed: %s %s: %s", method, table, e)
        return []


async def green_api_send_message(chat_id: str, message: str) -> bool:
    if not chat_id:
        return False
    url = f"https://{Config.GREEN_API_HOST}/{Config.GREEN_API_INSTANCE}/sendMessage/{Config.GREEN_API_TOKEN}"
    try:
        resp = await get_http().post(url, json={"chatId": chat_id, "message": message})
        return resp.status_code < 400
    except Exception as e:
        log.exception("Green API sendMessage failed: %s", e)
        return False


async def green_api_send_buttons(chat_id: str, message: str, buttons: list) -> bool:
    if not chat_id:
        return False
    url = f"https://{Config.GREEN_API_HOST}/{Config.GREEN_API_INSTANCE}/sendButtons/{Config.GREEN_API_TOKEN}"
    try:
        resp = await get_http().post(url, json={"chatId": chat_id, "message": message, "buttons": buttons})
        return resp.status_code < 400
    except Exception as e:
        log.exception("Green API sendButtons failed: %s", e)
        return False


# ============================================================================
# SMALL HELPERS
# ============================================================================

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def plus_days_iso(days: int) -> str:
    return (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()


def strip_at_cus(sender: str) -> str:
    return (sender or "").replace("@c.us", "")


def digits_only(s: str) -> str:
    return re.sub(r"\D", "", s or "")


def sanitize(s: Any) -> str:
    return re.sub(r"[\r\n]+", " ", str(s or "")).strip()


def start_of_day_utc_iso(tz_name: str = Config.TIMEZONE) -> str:
    """Equivalent of the n8n 'Compute Today Window' / 'Compute Mystery Today
    Window' code nodes: local midnight in `tz_name`, expressed as UTC ISO."""
    tz = ZoneInfo(tz_name)
    local_now = datetime.now(tz)
    local_midnight = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    return local_midnight.astimezone(timezone.utc).isoformat()


def pacing_delay_seconds() -> int:
    """Matches: Math.floor(Math.random() * (45 - 15 + 1)) + 15"""
    return random.randint(15, 45)


def pacing_delay_seconds_wide() -> int:
    """Matches the Digest/Reminder variant: Math.floor(Math.random()*31)+15"""
    return random.randint(15, 45)


# ============================================================================
# 1. PARSE MESSAGE  (mirrors the "Parse Message" Code node)
# ============================================================================

def parse_message(body: dict) -> Optional[dict]:
    if body.get("typeWebhook") != "incomingMessageReceived":
        return None
    sender_data = body.get("senderData") or {}
    chat_id = sender_data.get("chatId") or sender_data.get("sender") or ""
    if "@g.us" in chat_id:
        return None  # block group messages

    sender_name = sender_data.get("senderName") or ""
    message_data = body.get("messageData") or {}
    msg_type = message_data.get("typeMessage")

    raw_message = ""
    is_image = False
    image_url = ""
    button_id = None

    if msg_type == "buttonsResponseMessage":
        brmd = message_data.get("buttonsResponseMessageData") or {}
        button_id = brmd.get("buttonId")
        raw_message = brmd.get("buttonText") or ""
    elif msg_type == "imageMessage":
        is_image = True
        imd = message_data.get("imageMessageData") or {}
        image_url = imd.get("downloadUrl") or ""
        raw_message = imd.get("caption") or ""
    else:
        etmd = message_data.get("extendedTextMessageData") or {}
        tmd = message_data.get("textMessageData") or {}
        raw_message = (etmd.get("text") or tmd.get("textMessage") or "").strip()

    if not chat_id:
        return None

    verb = ""
    payload = ""

    if is_image:
        cap_first_space = re.search(r"\s", raw_message)
        if cap_first_space:
            cap_first_word = raw_message[: cap_first_space.start()].upper()
            rest = raw_message[cap_first_space.start() + 1 :].strip()
        else:
            cap_first_word = raw_message.upper()
            rest = ""
        if cap_first_word in ("WANT", "WANTED"):
            verb = "WANT"
            payload = rest
        elif cap_first_word == "HAVE":
            verb = "IMAGE"
            payload = rest
        else:
            verb = "IMAGE"
            payload = raw_message
    else:
        first_space = re.search(r"\s", raw_message)
        if first_space:
            verb = raw_message[: first_space.start()].upper()
            payload = raw_message[first_space.start() + 1 :].strip()
        else:
            verb = raw_message.upper()
            payload = ""

    normalized_payload = re.sub(r"\s+", " ", payload.lower())

    return {
        "sender": chat_id,
        "senderName": sender_name,
        "rawMessage": raw_message,
        "verb": verb,
        "payload": payload,
        "normalizedPayload": normalized_payload,
        "isImage": is_image,
        "imageUrl": image_url,
        "buttonId": button_id,
        "body": body,
    }


# ============================================================================
# 2. SESSION STATE  (mirrors Read Session State / Check Pending State /
#    Save Pending Mystery / Save Pending Category-First / Clear Pending State)
# ============================================================================

async def read_session(sender: str) -> Optional[dict]:
    rows = await supabase_request(
        "GET", "user_sessions",
        query_string=f"select=*&phone_number=eq.{sender}&limit=1",
        prefer=None,
    )
    return rows[0] if rows else None


def check_pending_state(session: Optional[dict]) -> dict:
    """Returns flags: isPendingMystery, isPendingCategoryFirst, isPending
    (legacy/dead category state), plus pendingPayload/pendingKind."""
    out = {
        "isPending": False,
        "isPendingMystery": False,
        "isPendingCategoryFirst": False,
    }
    if not session or not session.get("current_state"):
        return out

    state = session["current_state"]
    is_pending_category_state = state in ("PENDING_CATEGORY_HAVE", "PENDING_CATEGORY_WANT")
    is_pending_category_first_state = state in ("PENDING_CATEGORY_FIRST_HAVE", "PENDING_CATEGORY_FIRST_WANT")
    is_pending_mystery_state = state == "PENDING_MYSTERY_CHANNEL"

    if not (is_pending_category_state or is_pending_category_first_state or is_pending_mystery_state):
        return out

    last_interaction = session.get("last_interaction_time")
    try:
        updated = datetime.fromisoformat(last_interaction.replace("Z", "+00:00"))
        if updated.tzinfo is None:
            updated = updated.replace(tzinfo=timezone.utc)
        age = datetime.now(timezone.utc) - updated
    except Exception:
        age = timedelta(0)

    if age > timedelta(hours=1):
        out["hadStalePending"] = True
        return out  # silently drop stale pending state, per source spec

    try:
        pending_payload = json.loads(session.get("pending_payload") or "{}")
    except Exception:
        pending_payload = {}

    if is_pending_mystery_state:
        out["isPendingMystery"] = True
        out["mysteryPendingKind"] = pending_payload.get("mysteryKind", "HAVE")
        out["pendingPayload"] = pending_payload
        return out

    if is_pending_category_first_state:
        out["isPendingCategoryFirst"] = True
        out["pendingKind"] = "HAVE" if state == "PENDING_CATEGORY_FIRST_HAVE" else "WANT"
        out["pendingPayload"] = pending_payload
        return out

    out["isPending"] = True
    out["pendingKind"] = "HAVE" if state == "PENDING_CATEGORY_HAVE" else "WANT"
    out["pendingPayload"] = pending_payload
    return out


async def save_pending_mystery(sender: str, mystery_kind: str, image_url: str, raw_caption: str):
    await supabase_request(
        "POST", "user_sessions",
        json_body={
            "phone_number": sender,
            "last_interaction_time": now_iso(),
            "current_state": "PENDING_MYSTERY_CHANNEL",
            "pending_payload": json.dumps(
                {"mysteryKind": mystery_kind, "imageUrl": image_url or None, "rawCaption": raw_caption or ""}
            ),
        },
    )


async def save_pending_category_first(sender: str, kind: str, payload: str, has_image: bool, has_text: bool, image_url: str):
    state = "PENDING_CATEGORY_FIRST_HAVE" if kind == "HAVE" else "PENDING_CATEGORY_FIRST_WANT"
    await supabase_request(
        "POST", "user_sessions",
        json_body={
            "phone_number": sender,
            "last_interaction_time": now_iso(),
            "current_state": state,
            "pending_payload": json.dumps(
                {"payload": payload, "hasImage": has_image, "hasText": has_text, "imageUrl": image_url or None}
            ),
        },
    )


async def clear_pending_state(sender: str):
    await supabase_request(
        "PATCH", "user_sessions",
        json_body={"current_state": "active", "pending_payload": None},
        query_string=f"phone_number=eq.{sender}",
    )


async def clear_pending_state_after_category_first(sender: str):
    await supabase_request(
        "PATCH", "user_sessions",
        json_body={"current_state": "active"},
        query_string=f"phone_number=eq.{sender}",
        prefer=None,
    )


async def log_24h_interaction(sender: str):
    """Mirrors 'Log 24h Interaction' - upserts a session row to refresh
    last_interaction_time on every inbound message."""
    await supabase_request(
        "POST", "user_sessions",
        json_body={"phone_number": sender, "last_interaction_time": now_iso()},
    )


# ============================================================================
# 3. EXPIRY / REMINDER  (mirrors Read My Listings -> Sort Expiry Status ->
#    Has Reminder? -> Has Expired Listings? -> Archive / Send Expiry Reminder)
# ============================================================================

async def read_my_listings(sender: str) -> list:
    return await supabase_request(
        "GET", "available",
        query_string=f"select=*&contact_number=eq.{strip_at_cus(sender)}&status=eq.OPEN&order=expires_at.asc",
        prefer=None,
    )


def sort_expiry_status(rows: list) -> dict:
    now = datetime.now(timezone.utc)
    soon_cutoff = now + timedelta(hours=24)
    expired, expiring_soon = [], []
    for r in rows:
        if not r.get("expires_at"):
            continue
        try:
            exp = datetime.fromisoformat(r["expires_at"].replace("Z", "+00:00"))
        except Exception:
            continue
        if exp <= now:
            expired.append(r)
        elif exp <= soon_cutoff:
            expiring_soon.append(r)
    return {
        "expiredIds": [r["id"] for r in expired],
        "expiredNames": [r["part_name"] for r in expired],
        "soonNames": [r["part_name"] for r in expiring_soon],
        "hasReminder": bool(expired or expiring_soon),
    }


async def archive_expired_listings(expired_ids: list):
    if not expired_ids:
        return
    ids = ",".join(str(i) for i in expired_ids)
    await supabase_request("PATCH", "available", json_body={"status": "ARCHIVED"}, query_string=f"id=in.({ids})")


async def send_expiry_reminder(sender: str, expired_names: list, soon_names: list):
    parts = []
    if expired_names:
        parts.append(
            "⏰ These listings expired and were archived: " + ", ".join(expired_names)
            + ". Send *HAVE* again to relist.\n"
        )
    if soon_names:
        parts.append(
            "⏳ Expiring within 24h: " + ", ".join(soon_names)
            + ". Send *HAVE* again any time to keep it live."
        )
    message = "\n".join(parts).strip()
    if message:
        await green_api_send_message(sender, message)


# ============================================================================
# 4. VALIDATION  (WANT Validate / HAVE Validate / SEARCH Validate)
# ============================================================================

_COMMAND_WORDS = {"have", "want", "wanted", "pic", "photo", "image"}


def _validate_have_or_want(ctx: dict, mystery_kind: str) -> dict:
    has_text = bool(ctx.get("payload")) and len(ctx["payload"]) >= 2
    has_image = bool(ctx.get("isImage")) and bool(ctx.get("imageUrl"))
    if not has_text and not has_image:
        return {"__invalid": True, "sender": ctx["sender"], "verb": ctx["verb"]}

    trimmed_caption = (ctx.get("payload") or "").lower().strip()
    is_just_command = trimmed_caption in _COMMAND_WORDS or len(trimmed_caption) < 4
    is_mystery = has_image and (not has_text or is_just_command)

    if is_mystery:
        return {**ctx, "hasImage": has_image, "hasText": has_text, "isMystery": True, "mysteryKind": mystery_kind}

    effective_payload = ctx["payload"] if has_text else "(photo - no description)"
    effective_normalized = ctx["normalizedPayload"] if has_text else ""
    return {
        **ctx,
        "payload": effective_payload,
        "normalizedPayload": effective_normalized,
        "hasImage": has_image,
        "hasText": has_text,
        "isMystery": False,
    }


def want_validate(ctx: dict) -> dict:
    return _validate_have_or_want(ctx, "WANT")


def have_validate(ctx: dict) -> dict:
    return _validate_have_or_want(ctx, "HAVE")


def search_validate(ctx: dict) -> dict:
    if not ctx.get("payload") or len(ctx["payload"]) < 2:
        return {"__invalid": True, "sender": ctx["sender"], "verb": ctx["verb"]}
    return ctx


def cancel_parse(ctx: dict) -> dict:
    ref = (ctx.get("payload") or "").strip().upper()
    valid = bool(re.match(r"^#[A-Z]{2}_\d{4}$", ref))
    return {**ctx, "ref": ref, "cancelValid": valid}


# ============================================================================
# 5. SCORING / MATCHING  (Score WANT Candidates / Score HAVE Candidates)
# ============================================================================

_CRITICAL_MODIFIERS = [
    "pro", "max", "mini", "plus", "ultra", "lite",
    "64gb", "128gb", "256gb", "512gb", "1tb", "12", "13", "14", "15",
]


def _score_candidates(rows: list, q: str, bidirectional: bool) -> dict:
    tokens = [t for t in q.split() if t]

    def score_item(raw_name: str) -> int:
        n = str(raw_name or "").lower().strip()
        if not n:
            return 0
        if n == q:
            return 100
        if bidirectional:
            hit = (q in n) or (n in q)
        else:
            hit = q in n
        if hit:
            s = 80
        else:
            if not tokens:
                return 0
            hits = sum(1 for t in tokens if t in n)
            s = round((hits / len(tokens)) * 60)
        for mod in _CRITICAL_MODIFIERS:
            n_has = mod in n
            q_has = mod in q
            if n_has != q_has and s >= 70:
                s = 65
                break
        return s

    ranked = []
    for r in rows:
        if (r.get("status") or "").upper() != "OPEN":
            continue
        ranked.append({
            "partName": str(r.get("part_name") or "").strip()[:80],
            "contact": r.get("contact_number") or "",
            "id": r.get("id"),
            "score": score_item(r.get("part_name") or ""),
        })
    ranked = [r for r in ranked if r["score"] >= 50]
    ranked.sort(key=lambda r: -r["score"])
    ranked = ranked[:5]

    top_score = ranked[0]["score"] if ranked else 0
    if top_score >= 80:
        match_type = "EXACT"
    elif top_score >= 50:
        match_type = "SUGGEST"
    else:
        match_type = "NONE"

    return {
        "topMatch": ranked[0] if ranked else None,
        "optionsList": ranked[:3],
        "matchType": match_type,
    }


def score_want_candidates(rows: list, ctx: dict) -> dict:
    return _score_candidates(rows, ctx["normalizedPayload"], bidirectional=False)


def score_have_candidates(rows: list, ctx: dict) -> dict:
    return _score_candidates(rows, ctx["normalizedPayload"], bidirectional=True)


def score_have_listing(ctx: dict) -> dict:
    """Mirrors 'Score HAVE Listing' - free-text channel-eligibility scoring."""
    text = (ctx.get("payload") or "").lower()
    score = 0

    if ctx.get("hasImage"):
        score += 35

    cbd = ["harare cbd", "bulawayo cbd", "mutare cbd"]
    city = ["harare", "bulawayo", "mutare", "gweru", "kwekwe", "masvingo", "chitungwiza"]
    if any(c in text for c in cbd):
        score += 15
    elif any(c in text for c in city):
        score += 8

    popular_kw = [
        "iphone", "samsung s", "redmi", "tecno", "infinix", "toyota", "honda",
        "mazda", "brake", "engine", "laptop", "ddr4", "ssd", "rtx", "ryzen", "macbook",
    ]
    if any(k in text for k in popular_kw):
        score += 20

    word_count = len(text.split()) if ctx.get("hasText") else 0
    if word_count >= 4:
        score += 15

    if re.search(r"\$|\busd\b|\bzwl\b|\bprice\b", text):
        score += 15

    score = max(0, min(100, score))
    channel_eligible = score >= Config.CHANNEL_SCORE_THRESHOLD
    ref_code = "#GEN_" + str(random.randint(1000, 9999))

    return {**ctx, "score": score, "channelEligible": channel_eligible, "refCode": ref_code}


# Kept for parity with the source workflow (Compliance Filter (HAVE) /
# dedupe check Code nodes). NOT wired into the live routing below, because
# in the source workflow they sit behind a branch that's unreachable from
# the EXACT/SUGGEST/NONE switch - see module docstring.

_BANNED_KEYWORDS = [
    "imei", "unlock", "bypass", "no box no receipt", "inbox me", "inbox for price",
    "telegram", "crack", "stolen", "counterfeit", "fake", "replica", "weapon", "drug", "adult",
]
_SPAM_PATTERNS = [re.compile(r"!!{2,}"), re.compile(r"[A-Z]{7,}"), re.compile(r"https?://"), re.compile(r"t\.me/")]


def compliance_filter(payload: str) -> dict:
    text = (payload or "").lower()
    banned_hit = next((k for k in _BANNED_KEYWORDS if k in text), None)
    spam_hit = next((p for p in _SPAM_PATTERNS if p.search(payload or "")), None)
    is_clean = not banned_hit and not spam_hit
    reject_reason = (
        f'Banned keyword: "{banned_hit}"' if banned_hit
        else "Spam format (excessive caps, external links, or repeated !!)." if spam_hit
        else ""
    )
    return {"isClean": is_clean, "rejectReason": reject_reason}


def fuzzy_dedupe_match(a: str, b: str) -> bool:
    tok_a = [t for t in a.split() if t]
    tok_b = [t for t in b.split() if t]
    if not tok_a or not tok_b:
        return False
    set_b = set(tok_b)
    hits = sum(1 for t in tok_a if t in set_b)
    return hits / max(len(tok_a), len(tok_b)) >= 0.7


# ============================================================================
# 6. CHANNEL POSTING  (Compute Today Window / Evaluate Channel Capacity /
#    Build Categorized Channel Message / Pacing Delay / Post to Correct
#    Channel / Mark Posted)
# ============================================================================

async def evaluate_channel_capacity(category: str) -> dict:
    window_start = start_of_day_utc_iso()
    rows = await supabase_request(
        "GET", "available",
        query_string=f"select=id&queue_status=eq.POSTED&category=eq.{category}&posted_at=gte.{window_start}",
        prefer=None,
    )
    posted_today = len(rows)
    return {"postedToday": posted_today, "channelHasRoom": posted_today < Config.DAILY_KNOWN_LIMIT_PER_CHANNEL}


def build_categorized_channel_message(category: str, payload: str, has_image: bool, ref_code: str) -> str:
    cat_emoji = CAT_EMOJI.get(category, "📦")
    cat_label = CAT_LABEL.get(category, "General")
    photo_line = "\n📷 Photo attached — ask seller to send" if has_image else ""
    return (
        f"{cat_emoji} *NEW LISTING — {cat_label}*\n\n{payload}{photo_line}"
        f"\n\nRef: {ref_code}\n\nDM *MarketplaceHub ZW* to buy\nPosted by MarketplaceHub ZW"
    )


async def mark_available_posted(ref_code: str):
    await supabase_request("PATCH", "available", json_body={"queue_status": "POSTED", "posted_at": now_iso()},
                            query_string=f"ref_code=eq.{ref_code}")


async def post_to_channel_with_pacing(category: str, message: str) -> bool:
    await asyncio.sleep(pacing_delay_seconds())
    chat_id = Config.channel_jid(category)
    return await green_api_send_message(chat_id, message)


REGISTERED_MESSAGE = (
    "✅ *Listing Successfully Registered!*\nYour item is now live and searching in the database.\n\n"
    "🚀 *Direct Match Window: ACTIVE*\nYou will receive instant, direct messages here for the next 24 "
    "hours if a match is found.\n\n⏰ *Reminder:* You'll get a free reminder text *23 hours* from now to "
    "tap and refresh your search for another day.\n\n📡 *Offline Safety Net:* If your phone goes offline, "
    "network drops, or you miss the reminder, don't worry! All matches are compiled and posted daily at "
    "*12:00 PM, 4:00 PM, and 8:00 PM* in your respective category channel. You can check the channel "
    "anytime to see your updates manually!"
)


async def append_available_categorized_and_post(sender: str, ctx: dict):
    """Mirrors: Append AVAILABLE (Categorized) -> Success? -> Compute Today
    Window -> Evaluate Channel Capacity -> Eligible AND Channel Has Room? ->
    Mark Posted -> Build Message -> Pacing Delay -> Post to Channel ->
    Confirm (...)"""
    category = ctx["category"]
    rows = await supabase_request(
        "POST", "available",
        json_body={
            "part_name": ctx["payload"],
            "contact_number": strip_at_cus(sender),
            "status": "OPEN",
            "listing_count": 1,
            "timestamp": now_iso(),
            "expires_at": plus_days_iso(Config.LISTING_EXPIRY_DAYS),
            "listing_type": "STANDARD",
            "score": ctx["score"],
            "qty": 1,
            "queue_status": "QUEUED" if ctx["channelEligible"] else "DB_ONLY",
            "is_bulk": "NO",
            "ref_code": ctx["refCode"],
            "image_url": ctx.get("imageUrl") or None,
            "category": category,
        },
    )
    if not rows:
        await green_api_send_message(sender, "⚠️ Something went wrong saving your listing. Please send *HAVE* again.")
        await clear_pending_state(sender)
        return

    capacity = await evaluate_channel_capacity(category)
    if ctx["channelEligible"] and capacity["channelHasRoom"]:
        await mark_available_posted(ctx["refCode"])
        message = build_categorized_channel_message(category, ctx["payload"], ctx.get("hasImage", False), ctx["refCode"])
        posted = await post_to_channel_with_pacing(category, message)
        if posted:
            await green_api_send_message(sender, REGISTERED_MESSAGE)
        else:
            await green_api_send_message(
                sender,
                f"✅ Listed (Ref: {ctx['refCode']}), but the channel post had an issue — it is still saved and searchable.",
            )
    else:
        await green_api_send_message(sender, REGISTERED_MESSAGE)

    await clear_pending_state(sender)


async def append_wanted_categorized(sender: str, ctx: dict):
    category = ctx["category"]
    rows = await supabase_request(
        "POST", "wanted",
        json_body={
            "timestamp": now_iso(),
            "part_name": ctx["payload"],
            "contact_number": strip_at_cus(sender),
            "status": "OPEN",
            "listing_count": 1,
            "expires_at": plus_days_iso(Config.LISTING_EXPIRY_DAYS),
            "listing_type": "STANDARD",
            "category": category,
        },
    )
    if rows:
        await green_api_send_message(sender, REGISTERED_MESSAGE)
    else:
        await green_api_send_message(sender, "⚠️ Something went wrong saving your request. Please send *WANT* again.")
    await clear_pending_state(sender)


# ============================================================================
# 7. WANT / HAVE INSTANT-MATCH HANDLING
#    (Mark AVAILABLE/WANTED Matched -> Notify Buyer/Seller -> Append
#    counter-listing for HAVE matches)
# ============================================================================

async def handle_want_match_found(sender: str, top_match: dict):
    rows = await supabase_request(
        "PATCH", "available", json_body={"status": "MATCHED"}, query_string=f"id=eq.{top_match['id']}"
    )
    if not rows:
        await green_api_send_message(sender, "❌ Database error: could not mark listing as matched. Please try again later.")
        return

    await green_api_send_message(
        sender,
        f"✅ *Match found!*\n\nSomeone already has *{top_match['partName']}* available.\n\n"
        f"📞 *DM the seller:* {top_match['contact']}\n\n_Listing ref noted. Your WANT request has been closed._",
    )

    contact_digits = digits_only(top_match.get("contact", ""))
    seller_chat_id = contact_digits + "@c.us" if len(contact_digits) >= 10 else "263" + contact_digits[-9:] + "@c.us"
    await green_api_send_message(
        seller_chat_id,
        f"🔔 *Buyer found for your listing!*\n\nPart: *{top_match['partName']}*\n\n"
        f"📞 *DM the buyer:* {strip_at_cus(sender)}\n\n_Deal arranged directly between you._",
    )


async def handle_have_match_found(sender: str, payload: str, image_url: str, category: str, top_match: dict):
    rows = await supabase_request(
        "PATCH", "wanted", json_body={"status": "MATCHED"}, query_string=f"id=eq.{top_match['id']}"
    )
    if not rows:
        await green_api_send_message(sender, "❌ Database error: could not mark WANT as matched. Please try again.")
        return

    await green_api_send_message(
        sender,
        f"✅ *Instant match!*\n\nA buyer is already waiting for *{top_match['partName']}*\n\n"
        f"📞 *DM the buyer:* {top_match['contact']}\n\n_Your listing has been marked as matched._",
    )

    contact_digits = digits_only(top_match.get("contact", ""))
    buyer_chat_id = contact_digits + "@c.us" if len(contact_digits) >= 10 else "263" + contact_digits[-9:] + "@c.us"
    await green_api_send_message(
        buyer_chat_id,
        f"🔔 *Good news! A seller just listed what you need.*\n\nPart: *{top_match['partName']}*\n\n"
        f"📞 *DM the seller:* {strip_at_cus(sender)}\n\n_Deal arranged directly between you._",
    )

    await supabase_request(
        "POST", "available",
        json_body={
            "part_name": payload,
            "contact_number": strip_at_cus(sender),
            "status": "MATCHED",
            "listing_count": 1,
            "timestamp": now_iso(),
            "expires_at": plus_days_iso(Config.LISTING_EXPIRY_DAYS),
            "listing_type": "STANDARD",
            "score": 0,
            "qty": 1,
            "queue_status": "DB_ONLY",
            "is_bulk": "NO",
            "ref_code": f"#MATCH_{top_match['id']}",
            "image_url": image_url or None,
            "category": category,
        },
    )
    await green_api_send_message(
        sender,
        f"📝 *Listing saved & match found!*\n\nListed: *{payload}*\n\n"
        f"✅ Your listing is now searchable in the marketplace.\n⏳ Expires in *7 days*.\n\n_MarketplaceHub ZW_",
    )


async def resume_want_or_have(sender: str, kind: str, payload: str, has_image: bool, has_text: bool, image_url: str, category: str):
    """Mirrors: Merge Category Into Pending -> Resume Kind = HAVE? ->
    Read WANTED (HAVE) / Read AVAILABLE (WANT) -> Score -> Route Match Type"""
    ctx = {
        "sender": sender, "payload": payload, "hasImage": has_image, "hasText": has_text,
        "imageUrl": image_url, "category": category,
        "normalizedPayload": re.sub(r"\s+", " ", payload.lower()),
    }
    if kind == "HAVE":
        rows = await supabase_request(
            "GET", "wanted", query_string=f"select=*&status=eq.OPEN&category=eq.{category}", prefer=None
        )
        result = score_have_candidates(rows, ctx)
        if result["matchType"] == "EXACT" and result["topMatch"]:
            await handle_have_match_found(sender, payload, image_url, category, result["topMatch"])
        elif result["matchType"] == "SUGGEST":
            options = "\n".join(f"{i+1}. {o['partName']}" for i, o in enumerate(result["optionsList"]))
            await green_api_send_message(
                sender,
                f"📦 No exact buyer match for *{payload}*, but these buyers are looking for similar items:\n\n"
                f"{options}\n\nDo any of these match what you have? Reply with the number, or send *HAVE <item>* again.",
            )
            await clear_pending_state(sender)
        else:  # NONE
            scored_ctx = score_have_listing(ctx)
            await append_available_categorized_and_post(sender, scored_ctx)
    else:  # WANT
        rows = await supabase_request(
            "GET", "available", query_string=f"select=*&status=eq.OPEN&category=eq.{category}", prefer=None
        )
        result = score_want_candidates(rows, ctx)
        if result["matchType"] == "EXACT" and result["topMatch"]:
            await handle_want_match_found(sender, result["topMatch"])
            await clear_pending_state(sender)
        elif result["matchType"] == "SUGGEST":
            options = "\n".join(f"{i+1}. {o['partName']}" for i, o in enumerate(result["optionsList"]))
            await green_api_send_message(
                sender,
                f"🔍 No exact match for *{payload}*, but we found these close options:\n\n"
                f"{options}\n\nReply with the number to select, or try a different keyword.",
            )
            await clear_pending_state(sender)
        else:  # NONE
            await append_wanted_categorized(sender, ctx)


# ============================================================================
# 8. CATEGORY-FIRST FLOW  (the prompt every valid HAVE/WANT triggers first)
# ============================================================================

_BUTTON_CATEGORY_MAP = {"btn_tech": "PHONES", "btn_auto": "AUTO", "btn_goods": "PC"}
_NUMBER_CATEGORY_MAP = {"1": "PHONES", "2": "AUTO", "3": "PC"}
_EMOJI_NUMBER_MAP = {"1\u20e3": "1", "2\u20e3": "2", "3\u20e3": "3"}

CATEGORY_BUTTONS = [
    {"buttonId": "btn_tech", "buttonText": {"displayText": "📱 Phones & Tech"}, "type": 0},
    {"buttonId": "btn_auto", "buttonText": {"displayText": "🚗 Auto & Mech"}, "type": 0},
    {"buttonId": "btn_goods", "buttonText": {"displayText": "💻 PC & Computer"}, "type": 0},
]


def parse_category_first_reply(ctx: dict) -> Optional[str]:
    button_id = ctx.get("buttonId")
    if button_id:
        return _BUTTON_CATEGORY_MAP.get(button_id)
    raw = (ctx.get("payload") or ctx.get("rawMessage") or "").strip()
    cleaned = _EMOJI_NUMBER_MAP.get(raw, re.sub(r"[.\)\]:,!]+$", "", raw))
    return _NUMBER_CATEGORY_MAP.get(cleaned)


async def send_category_first_prompt(sender: str, kind: str):
    if kind == "HAVE":
        message = "📦 Got it! Before we search for buyers, which category does this belong to?"
    else:
        message = "🔍 Got it! Before we search for sellers, which category does this belong to?"
    await green_api_send_buttons(sender, message, CATEGORY_BUTTONS)


async def send_category_first_reprompt(sender: str):
    await green_api_send_buttons(
        sender, "Please tap one of the buttons below to choose a category:", CATEGORY_BUTTONS
    )


async def handle_pending_category_first(ctx: dict, pending: dict):
    sender = ctx["sender"]
    pending_kind = pending["pendingKind"]
    category = parse_category_first_reply(ctx)
    if not category:
        await send_category_first_reprompt(sender)
        return

    await clear_pending_state_after_category_first(sender)
    p = pending["pendingPayload"]
    await resume_want_or_have(
        sender, pending_kind, p.get("payload", ""), p.get("hasImage", False),
        p.get("hasText", False), p.get("imageUrl"), category,
    )


# ============================================================================
# 9. MYSTERY CHANNEL FLOW  (photo with no usable caption)
# ============================================================================

MYSTERY_BUTTONS_WANT = [
    {"buttonId": "mystery_tech", "buttonText": {"displayText": "📱 Phones & Tech"}, "type": 0},
    {"buttonId": "mystery_auto", "buttonText": {"displayText": "🚗 Auto & Mech"}, "type": 0},
    {"buttonId": "mystery_goods", "buttonText": {"displayText": "💻 PC & Computer"}, "type": 0},
]

_MYSTERY_BUTTON_CATEGORY_MAP = {"mystery_tech": "PHONES", "mystery_auto": "AUTO", "mystery_goods": "PC"}


async def send_mystery_channel_prompt(sender: str, kind: str):
    if kind == "WANT":
        msg = (
            "🔍 *Mystery Item!*\n\nWe couldn't read a description, but we've got your photo. "
            "Which channel should we post it to so the community can help you find it?"
        )
    else:
        msg = (
            "🔍 *Mystery Item!*\n\nWe couldn't read a description, but we've got your photo. "
            "Which channel should we post it to so the community can help identify it?"
        )
    await green_api_send_buttons(sender, msg, MYSTERY_BUTTONS_WANT)


async def handle_pending_mystery(ctx: dict, pending: dict):
    sender = ctx["sender"]
    button_id = ctx.get("buttonId")
    category = _MYSTERY_BUTTON_CATEGORY_MAP.get(button_id) if button_id else None
    p = pending.get("pendingPayload", {})
    mystery_kind = p.get("mysteryKind", "HAVE")
    image_url = p.get("imageUrl")

    if not category:
        await green_api_send_message(
            sender,
            "Please tap one of the three channel buttons we sent — Phones & Tech, Auto & Mech, "
            "or PC & Computer — so we can post your mystery item.",
        )
        return

    window_start = start_of_day_utc_iso()
    table = "wanted" if mystery_kind == "WANT" else "available"
    rows = await supabase_request(
        "GET", table,
        query_string=f"select=id&status=eq.UNIDENTIFIED&category=eq.{category}&timestamp=gte.{window_start}",
        prefer=None,
    )
    posted_today = len(rows)
    if posted_today >= Config.DAILY_MYSTERY_LIMIT_PER_CHANNEL:
        await green_api_send_message(
            sender,
            f"⚠️ That channel's mystery item slots are full for today (30/30). Your photo is saved and you "
            f"can try posting again tomorrow, or message the admin @{Config.ADMIN_CONTACT_DISPLAY} to feature it sooner.",
        )
        await clear_pending_state(sender)
        return

    if mystery_kind == "WANT":
        body = {
            "timestamp": now_iso(),
            "part_name": "(unidentified item - photo only)",
            "contact_number": strip_at_cus(sender),
            "status": "UNIDENTIFIED",
            "listing_count": 1,
            "expires_at": plus_days_iso(Config.LISTING_EXPIRY_DAYS),
            "listing_type": "MYSTERY",
            "category": category,
            "image_url": image_url or None,
        }
    else:
        body = {
            "part_name": "(unidentified item - photo only)",
            "contact_number": strip_at_cus(sender),
            "status": "UNIDENTIFIED",
            "listing_count": 1,
            "timestamp": now_iso(),
            "expires_at": plus_days_iso(Config.LISTING_EXPIRY_DAYS),
            "listing_type": "MYSTERY",
            "score": 0,
            "qty": 1,
            "queue_status": "POSTED",
            "posted_at": now_iso(),
            "is_bulk": "NO",
            "image_url": image_url or None,
            "category": category,
        }
    saved = await supabase_request("POST", table, json_body=body)
    if not saved:
        await clear_pending_state(sender)
        return

    await asyncio.sleep(pacing_delay_seconds())
    type_label = "WANT" if mystery_kind == "WANT" else "HAVE"
    action_label = "or finding" if mystery_kind == "WANT" else "or selling"
    channel_msg = (
        f"🔍 *PIONEER MYSTERY ITEM!* 🔍\n\nA community member needs help identifying {action_label} this item.\n\n"
        f"*Type:* {type_label}\n*Details:* No description provided — see photo.\n\n"
        "Do you know what this is or have one? Reply to this post or message the admin to connect!"
    )
    await green_api_send_message(Config.channel_jid(category), channel_msg)
    await green_api_send_message(
        sender,
        "✅ Your mystery item photo has been posted to the channel! 🔍\n\nIf someone in the community "
        "recognizes it, they'll reply there or contact you directly. Check the channel anytime to follow up.",
    )
    await clear_pending_state(sender)


# ============================================================================
# 10. STATUS / SCORE / CANCEL / SEARCH / HELP
# ============================================================================

async def handle_status(sender: str):
    rows = await supabase_request(
        "GET", "available",
        query_string=f"select=*&contact_number=eq.{strip_at_cus(sender)}&status=eq.OPEN&order=expires_at.asc&limit=10",
        prefer=None,
    )
    if not rows:
        await green_api_send_message(sender, "📋 *Your Listings*\n\nYou have no active listings.\n\nSend *HAVE <item>* to list something.")
        return
    now = datetime.now(timezone.utc)
    lines = []
    for i, r in enumerate(rows):
        try:
            exp = datetime.fromisoformat(r["expires_at"].replace("Z", "+00:00"))
            # Matches the source: Math.ceil((expires_at - now) / 1 day), floored at 0
            seconds_left = (exp - now).total_seconds()
            days_left = max(0, -(-int(seconds_left) // 86400))  # ceiling division
        except Exception:
            days_left = 0
        score = r.get("score") or 0
        score_band = "🟢" if score >= 70 else "🟡" if score >= 40 else "🔴"
        cat = CAT_EMOJI.get(r.get("category"), "📦")
        bulk = " 🔵BULK" if r.get("is_bulk") == "YES" else ""
        channel = " 📣" if r.get("queue_status") == "POSTED" else " ⏳" if r.get("queue_status") == "QUEUED" else ""
        cat_label = CAT_LABEL_SHORT.get(r.get("category"), "General")
        name = (r.get("part_name") or "")[:40]
        lines.append(
            f"{i+1}. {cat} *{name}*{bulk}{channel}\n   Ref: {r.get('ref_code') or '—'} | "
            f"{score_band}{score}/100 | ⏱{days_left}d | {cat_label}"
        )
    message = (
        f"📋 *Your Active Listings ({len(rows)})*\n\n" + "\n\n".join(lines)
        + "\n\n💡 *SCORE* — see how to improve any listing\n❌ *CANCEL #REF* — remove a listing\n_MarketplaceHub ZW_"
    )
    await green_api_send_message(sender, message)


async def handle_score(sender: str):
    rows = await supabase_request(
        "GET", "available",
        query_string=f"select=*&contact_number=eq.{strip_at_cus(sender)}&status=eq.OPEN&order=timestamp.desc&limit=1",
        prefer=None,
    )
    if not rows:
        await green_api_send_message(sender, "📊 *Score Check*\n\nYou have no active listings.\n\nSend *HAVE* or *SELL* first, then check your score.")
        return
    r = rows[0]
    score = r.get("score") or 0
    band = "🟢 HIGH" if score >= 70 else "🟡 MEDIUM" if score >= 40 else "🔴 LOW"
    threshold = Config.CHANNEL_SCORE_THRESHOLD
    tips = []
    if not r.get("image_url"):
        tips.append("📷 Add a photo (+35 pts) — biggest boost available")
    if not r.get("price"):
        tips.append("💵 Mention a price e.g. $150 (+15 pts)")
    if not r.get("location"):
        tips.append("📍 Add your city e.g. Harare CBD (+8 to +15 pts)")
    if len((r.get("part_name") or "").split()) < 4:
        tips.append("📝 More description words (+15 pts)")
    eligible = score >= threshold
    tips_block = (
        "💡 *To improve your score:*\n" + "\n".join("• " + t for t in tips)
        + "\n\n_CANCEL your listing and re-SELL with these improvements_"
    ) if tips else "🎉 *Your listing is already at max score!*"
    message = (
        f"📊 *Listing Score Report*\n\nItem: *{(r.get('part_name') or '')[:50]}*\nRef: {r.get('ref_code') or '—'}\n\n"
        f"Score: *{score}/100* {band}\nChannel threshold: {threshold}/100\n"
        f"Status: {'✅ Posted to channel 📣' if eligible else '❌ Below threshold — not yet on channel'}\n\n"
        f"{tips_block}\n\n_MarketplaceHub ZW_"
    )
    await green_api_send_message(sender, message)


async def handle_cancel(sender: str, ctx: dict):
    ctx = cancel_parse(ctx)
    if not ctx["cancelValid"]:
        await green_api_send_message(
            sender,
            "⚠️ Please include the ref code.\n\nExample: *CANCEL #PH_1234*\n\nSend *STATUS* to see your listings and ref codes.",
        )
        return
    rows = await supabase_request(
        "PATCH", "available",
        json_body={"status": "CANCELLED", "queue_status": "CANCELLED"},
        query_string=f"ref_code=eq.{ctx['ref']}&contact_number=eq.{strip_at_cus(sender)}&status=eq.OPEN",
    )
    if rows:
        await green_api_send_message(
            sender,
            f"✅ *Listing cancelled.*\n\nRef: *{ctx['ref']}*\n\nRemoved from marketplace.\n\n_Send *SELL* or *HAVE* to relist._",
        )
    else:
        await green_api_send_message(
            sender,
            "❌ Could not cancel. Check the ref code, it may not be yours or is already closed.\n\nSend *STATUS* to see your active listings.",
        )


async def handle_search(sender: str, ctx: dict):
    ctx = search_validate(ctx)
    if ctx.get("__invalid"):
        await green_api_send_message(sender, "⚠️ Please include what to search for, e.g. *SEARCH iPhone 13 screen*")
        return

    q = ctx["normalizedPayload"]
    tokens = [t for t in q.split() if t]
    rows = await supabase_request("GET", "available", query_string="select=*&status=eq.OPEN", prefer=None)
    rows = [r for r in rows if (r.get("status") or "").upper() == "OPEN"]

    def score(name):
        n = (name or "").lower()
        if not n or not tokens:
            return 0
        if n == q:
            return 100
        if q in n:
            return 80
        hits = sum(1 for t in tokens if t in n)
        return round((hits / len(tokens)) * 60)

    scored = [(r, score(r.get("part_name") or "")) for r in rows]
    scored = [x for x in scored if x[1] >= 30]
    scored.sort(key=lambda x: (x[0].get("is_bulk") == "YES", -x[1]))
    matches = [r for r, _ in scored[:10]]

    if not matches:
        message = (
            f'🔍 No matches found for "*{ctx["payload"]}*".\n\n✅ Send *WANT {ctx["payload"]}* to save your '
            "request — you'll be DM'd automatically when someone lists it."
        )
    else:
        lines = []
        for i, r in enumerate(matches):
            ref = sanitize(r.get("ref_code") or "—")
            qty = f' x{r["qty"]}' if (r.get("qty") or 1) > 1 else ""
            bulk = " 🔵" if r.get("is_bulk") == "YES" else ""
            cat = CAT_EMOJI.get(r.get("category"), "📦")
            lines.append(f"{i+1}. {cat} {sanitize(r.get('part_name'))}{qty}{bulk}\n   Ref: {ref}")
        message = (
            f"🔍 *Found {len(matches)} match{'es' if len(matches) > 1 else ''}:*\n\n" + "\n\n".join(lines)
            + "\n\n📞 DM *MarketplaceHub ZW* quoting the Ref to connect with seller.\n_MarketplaceHub ZW_"
        )
    await green_api_send_message(sender, message)


HELP_MESSAGE_TEMPLATE = (
    "🏪 *MarketplaceHub ZW v25*\n\n*List & Sell:*\n• *HAVE <item>* — Quick listing (photo optional)\n"
    "• *CANCEL #REF* — Remove your listing\n\n*Find Parts:*\n• *WANT <item>* — Save a request, get DM'd "
    "when someone lists it\n• *SEARCH <item>* — See what's available right now\n\n*Manage:*\n"
    "• *STATUS* — View your active listings\n• *SCORE* — Get tips to improve your listing score\n"
    "• *HELP* — This menu\n\n🔍 *Mystery Item?*\nSend a photo with just the word *HAVE* or *WANT* as the "
    "caption — we'll post it to the community channel so members can help identify it!\n\n"
    "📌 *Need to post 10+ items or pin a listing?*\nContact the admin directly: *{admin}*\nAdmin posts "
    "bypass daily limits and stay live for 20 days.\n\nListings last 7 days. 📣 High-quality listings "
    "auto-post to our channels.\n\n_MarketplaceHub ZW_"
)


async def handle_help(sender: str):
    await green_api_send_message(sender, HELP_MESSAGE_TEMPLATE.format(admin=Config.ADMIN_CONTACT_DISPLAY))


async def handle_unknown(sender: str):
    await green_api_send_message(
        sender, "❓ Sorry, I didn't catch that. Try *HAVE <item>*, *WANT <item>*, *SEARCH <item>*, or *HELP*."
    )


# ============================================================================
# 11. BULK ADMIN FLOW
# ============================================================================

_BULK_CATEGORY_MAP = {
    "PHONES": "PHONES", "PHONE": "PHONES", "TECH": "PHONES",
    "AUTO": "AUTO", "CAR": "AUTO", "MECH": "AUTO",
    "PC": "PC", "COMPUTER": "PC", "COMP": "PC",
}


def parse_bulk_list(ctx: dict) -> dict:
    raw = ctx.get("payload") or ""
    lines = [l.strip() for l in raw.split("\n") if l.strip()]
    category_line = lines[0] if lines else ""
    category = _BULK_CATEGORY_MAP.get(category_line.upper().strip())
    if not category:
        return {
            "__bulkError": True, "sender": ctx["sender"],
            "errorMsg": (
                "Please include a category on the first line after BULK.\nFormat:\nBULK PHONES\n"
                "1. First item\n2. Second item\n\nCategories: PHONES, AUTO, PC"
            ),
        }

    item_lines = lines[1:]
    items = []
    num_pattern = re.compile(r"^(\d+)[.)\-]\s*(.+)$")
    for line in item_lines:
        m = num_pattern.match(line)
        if m:
            items.append(m.group(2).strip())
        elif len(line) > 3 and not re.match(r"^(BULK|PHONES|AUTO|PC)$", line, re.I):
            items.append(line)

    if not items:
        return {"__bulkError": True, "sender": ctx["sender"], "errorMsg": "No items found. Format:\nBULK PHONES\n1. First item\n2. Second item"}

    expires_at = plus_days_iso(Config.BULK_LISTING_EXPIRY_DAYS)
    ts_suffix = str(int(datetime.now().timestamp()))[-6:]
    output = []
    for idx, item in enumerate(items):
        output.append({
            "sender": ctx["sender"], "category": category, "payload": item,
            "refCode": f"#BULK_{ts_suffix}_{idx+1}", "expiresAt": expires_at,
            "itemIndex": idx + 1, "totalItems": len(items),
        })
    return {"items": output}


async def handle_bulk(sender: str, ctx: dict):
    if sender != Config.ADMIN_NUMBER:
        await green_api_send_message(sender, "🚫 Unauthorized. BULK posting is restricted to the admin account only.")
        return

    parsed = parse_bulk_list(ctx)
    if parsed.get("__bulkError"):
        await green_api_send_message(sender, "❌ Bulk post format error:\n\n" + parsed["errorMsg"])
        return

    items = parsed["items"]
    category = items[0]["category"]
    for item in items:
        saved = await supabase_request(
            "POST", "available",
            json_body={
                "part_name": item["payload"], "contact_number": strip_at_cus(sender), "status": "OPEN",
                "listing_count": 1, "timestamp": now_iso(), "expires_at": item["expiresAt"],
                "listing_type": "ADMIN_BULK", "score": 100, "qty": 1, "queue_status": "QUEUED",
                "is_bulk": "YES", "ref_code": item["refCode"], "image_url": None, "category": item["category"],
            },
        )
        if not saved:
            continue
        await asyncio.sleep(pacing_delay_seconds())
        cat_emoji = CAT_EMOJI.get(item["category"], "📦")
        cat_label = CAT_LABEL.get(item["category"], "General")
        message = (
            f"{cat_emoji} *ADMIN LISTING — {cat_label}*\n\n{item['payload']}\n\nRef: {item['refCode']}\n"
            f"⏳ Active for {Config.BULK_LISTING_EXPIRY_DAYS} days\n\nDM *MarketplaceHub ZW* to buy\nPosted by MarketplaceHub ZW"
        )
        await green_api_send_message(Config.channel_jid(item["category"]), message)
        await mark_available_posted(item["refCode"])

    await green_api_send_message(
        sender,
        f"✅ *Bulk Post Complete!*\n\nAll {len(items)} items have been posted to the {CAT_LABEL.get(category, '')} "
        f"channel and saved as active listings for {Config.BULK_LISTING_EXPIRY_DAYS} days.\n\n📌 Pinning items is "
        "done directly in WhatsApp — tap and hold any posted message in the channel to pin it for 24 hours.",
    )


# ============================================================================
# 12. WANT / HAVE ENTRY POINTS  (post-validation -> mystery or category-first)
# ============================================================================

async def handle_want(ctx: dict):
    sender = ctx["sender"]
    ctx = want_validate(ctx)
    if ctx.get("isMystery"):
        await save_pending_mystery(sender, "WANT", ctx.get("imageUrl", ""), ctx.get("payload", ""))
        await send_mystery_channel_prompt(sender, "WANT")
        return
    if ctx.get("__invalid"):
        await green_api_send_message(sender, "⚠️ Please include the part you need, e.g. *WANT iPhone 13 screen*")
        return
    await save_pending_category_first(sender, "WANT", ctx["payload"], ctx["hasImage"], ctx["hasText"], ctx.get("imageUrl", ""))
    await send_category_first_prompt(sender, "WANT")


async def handle_have(ctx: dict):
    sender = ctx["sender"]
    ctx = have_validate(ctx)
    if ctx.get("isMystery"):
        await save_pending_mystery(sender, "HAVE", ctx.get("imageUrl", ""), ctx.get("payload", ""))
        await send_mystery_channel_prompt(sender, "HAVE")
        return
    if ctx.get("__invalid"):
        await green_api_send_message(sender, "⚠️ Please include the part you have, e.g. *HAVE iPhone 13 screen*")
        return
    await save_pending_category_first(sender, "HAVE", ctx["payload"], ctx["hasImage"], ctx["hasText"], ctx.get("imageUrl", ""))
    await send_category_first_prompt(sender, "HAVE")


# ============================================================================
# 13. TOP-LEVEL DISPATCH  (mirrors the full graph: pending-state checks take
#     priority over expiry/reminder, which takes priority over Route Verb)
# ============================================================================

async def route_verb(ctx: dict):
    sender = ctx["sender"]
    verb = ctx["verb"]
    if verb == "HELP":
        await handle_help(sender)
    elif verb == "WANT":
        await handle_want(ctx)
    elif verb in ("HAVE", "IMAGE"):
        await handle_have(ctx)
    elif verb == "SEARCH":
        await handle_search(sender, ctx)
    elif verb in ("STATUS", "LIST", "MYLISTINGS"):
        await handle_status(sender)
    elif verb == "CANCEL":
        await handle_cancel(sender, ctx)
    elif verb == "SCORE":
        await handle_score(sender)
    elif verb == "BULK":
        await handle_bulk(sender, ctx)
    else:
        await handle_unknown(sender)


async def handle_incoming(body: dict):
    ctx = parse_message(body)
    if not ctx:
        return
    sender = ctx["sender"]

    # Refresh last-interaction timestamp on every inbound message.
    await log_24h_interaction(sender)

    session = await read_session(sender)
    pending = check_pending_state(session)

    # Pending mystery-channel-pick takes top priority.
    if pending["isPendingMystery"]:
        await handle_pending_mystery(ctx, pending)
        return

    # Then pending category-first pick.
    if pending["isPendingCategoryFirst"]:
        await handle_pending_category_first(ctx, pending)
        return

    # Then legacy/dead "pending category" state (never written in v25, kept
    # for parity - see module docstring).
    if pending["isPending"]:
        category = parse_category_first_reply(ctx)  # same parsing rules as Parse Category Reply
        if not category:
            await green_api_send_message(
                sender, "❓ Please reply with just *1*, *2*, or *3* to choose a category:\n1️⃣ Phones & Tech\n2️⃣ Auto & Mech\n3️⃣ PC & Computer"
            )
            return
        p = pending["pendingPayload"]
        if pending["pendingKind"] == "HAVE":
            scored_ctx = score_have_listing({**p, "category": category})
            await append_available_categorized_and_post(sender, scored_ctx)
        else:
            await append_wanted_categorized(sender, {**p, "category": category, "sender": sender})
        return

    # No pending state: run expiry/reminder check, then route the verb.
    my_listings = await read_my_listings(sender)
    expiry = sort_expiry_status(my_listings)
    if expiry["hasReminder"]:
        if expiry["expiredIds"]:
            await archive_expired_listings(expiry["expiredIds"])
        await send_expiry_reminder(sender, expiry["expiredNames"], expiry["soonNames"])

    await route_verb(ctx)


# ============================================================================
# 14. SCHEDULED JOBS  (Digest Schedule Trigger / 23h Reminder Schedule Trigger)
# ============================================================================

async def run_digest_job():
    """Posts a per-category digest of new HAVE/WANT activity to each
    channel. Runs at 12:00, 16:00, 20:00 Africa/Harare."""
    tz = ZoneInfo(Config.TIMEZONE)
    hour = datetime.now(tz).hour
    lookback_hours = 16 if hour == 12 else 4
    slot_label = {12: "12:00 PM", 16: "4:00 PM", 20: "8:00 PM"}.get(hour, f"{hour}:00")
    window_start = (datetime.now(timezone.utc) - timedelta(hours=lookback_hours)).isoformat()

    for category in ("PHONES", "AUTO", "PC"):
        haves = await supabase_request(
            "GET", "available",
            query_string=f"select=*&status=eq.OPEN&category=eq.{category}&timestamp=gte.{window_start}&order=timestamp.asc",
            prefer=None,
        )
        wants = await supabase_request(
            "GET", "wanted",
            query_string=f"select=*&status=eq.OPEN&category=eq.{category}&timestamp=gte.{window_start}&order=timestamp.asc",
            prefer=None,
        )
        cat_emoji = CAT_EMOJI.get(category, "📦")
        cat_label = CAT_LABEL.get(category, "General")
        if not haves and not wants:
            body = "No new listings this period."
        else:
            body = ""
            if haves:
                body += "🟢 *HAVE (Selling)*\n"
                body += "\n".join(f"{i+1}. {h['part_name']}" + (f" ({h['ref_code']})" if h.get("ref_code") else "") for i, h in enumerate(haves))
                body += "\n\n"
            if wants:
                body += "🔴 *WANT (Buying)*\n"
                body += "\n".join(f"{i+1}. {w['part_name']}" for i, w in enumerate(wants))
        channel_msg = (
            f"{cat_emoji} *{cat_label} — Daily Update ({slot_label})*\n\n{body.strip()}\n\n"
            "DM *MarketplaceHub ZW* to connect on any listing.\n_Posted automatically by MarketplaceHub ZW_"
        )
        await asyncio.sleep(pacing_delay_seconds_wide())
        await green_api_send_message(Config.channel_jid(category), channel_msg)


REMINDER_MESSAGE = (
    "⏰ *Quick reminder!*\n\nYour 24-hour direct match window is about to close.\n\nReply with any command "
    "(like *STATUS*, *WANT*, or *HAVE*) to refresh it and keep getting instant match alerts for another day.\n\n_MarketplaceHub ZW_"
)


async def run_23h_reminder_job():
    """Finds sessions whose last_interaction_time is ~23h old and not yet
    reminded, sends the reminder, marks reminder_sent. Runs every 15 min."""
    now = datetime.now(timezone.utc)
    window_start = (now - timedelta(hours=23)).isoformat()
    window_end = (now - timedelta(hours=23) + timedelta(minutes=15)).isoformat()
    sessions = await supabase_request(
        "GET", "user_sessions",
        query_string=(
            f"select=*&last_interaction_time=gte.{window_start}&last_interaction_time=lt.{window_end}"
            "&reminder_sent=eq.false"
        ),
        prefer=None,
    )
    for s in sessions:
        phone = s.get("phone_number")
        if not phone:
            continue
        await asyncio.sleep(pacing_delay_seconds_wide())
        await green_api_send_message(phone, REMINDER_MESSAGE)
        await supabase_request(
            "PATCH", "user_sessions", json_body={"reminder_sent": True},
            query_string=f"phone_number=eq.{phone}", prefer=None,
        )


# ============================================================================
# FASTAPI APP
# ============================================================================

app = FastAPI(title="MarketplaceHub ZW")
_scheduler: Optional["AsyncIOScheduler"] = None


@app.on_event("startup")
async def on_startup():
    global _scheduler
    missing = [k for k in ("GREEN_API_INSTANCE", "GREEN_API_TOKEN", "SUPABASE_URL", "SUPABASE_KEY") if not getattr(Config, k)]
    if missing:
        log.warning("Missing required env vars: %s — webhook will accept requests but sends/DB calls will fail.", missing)

    if AsyncIOScheduler is not None:
        _scheduler = AsyncIOScheduler(timezone=ZoneInfo(Config.TIMEZONE))
        _scheduler.add_job(run_digest_job, "cron", hour=12, minute=0)
        _scheduler.add_job(run_digest_job, "cron", hour=16, minute=0)
        _scheduler.add_job(run_digest_job, "cron", hour=20, minute=0)
        _scheduler.add_job(run_23h_reminder_job, "interval", minutes=15)
        _scheduler.start()
        log.info("Scheduler started: digest @ 12:00/16:00/20:00, reminder every 15 min (%s)", Config.TIMEZONE)
    else:
        log.warning("apscheduler not installed — scheduled digest/reminder jobs will NOT run. pip install apscheduler.")


@app.on_event("shutdown")
async def on_shutdown():
    if _scheduler:
        _scheduler.shutdown(wait=False)
    if _http:
        await _http.aclose()


@app.get("/")
async def health():
    return {"status": "ok", "bot": Config.BOT_NAME}


@app.post("/partsbot")
async def partsbot_webhook(request: Request, background_tasks: BackgroundTasks):
    """Green API webhook target. Returns 200 immediately and processes the
    message in the background (mirrors n8n's async execution model, and
    avoids Green API webhook timeouts during pacing-delay sends)."""
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid json"}, status_code=400)

    background_tasks.add_task(handle_incoming, body)
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
