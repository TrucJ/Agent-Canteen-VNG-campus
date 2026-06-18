"""Zalo Bot Platform integration for the Canteen Campus agent.

Follows the Zalo Bot Creator / Marketplace bot API (bot.zaloplatforms.com), as
documented in OpenClaw's Zalo channel guide. Users chat 1:1 with the bot in Zalo;
Zalo POSTs webhook events to `/api/zalo/webhook` on this app.

Because Zalo cannot run the web UI's JS, `::item::` dish tokens are sent as
separate markdown messages (one bubble per dish) instead of rich cards.

Import-safe when Zalo is not configured; enabled only when ZALO_BOT_TOKEN is set.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

API_BASE = "https://bot-api.zaloplatforms.com/bot"
MAX_TEXT = 2000
_PAIRING_TTL = 3600
_DEDUP_TTL = 120

BOT_TOKEN = os.environ.get("ZALO_BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.environ.get("ZALO_WEBHOOK_SECRET", "").strip()
DM_POLICY = os.environ.get("ZALO_DM_POLICY", "pairing").strip().lower()
ALLOW_FROM_RAW = os.environ.get("ZALO_ALLOW_FROM", "").strip()

_run_agent = None
_run_agent_stream = None  # async generator: (message, user_id, channel) -> yields (kind, payload)
_approved_ids: set[str] = set()
_pending_pairings: dict[str, tuple[str, float]] = {}  # zalo_user_id -> (code, expires_at)
_seen_events: dict[str, float] = {}  # event_name+message_id -> monotonic expiry
_sent_messages: dict[str, tuple[str, float]] = {}  # chat_id:message_id -> (plain text, expiry)
_SENT_CACHE_TTL = 86400
_SENT_CACHE_MAX = 2000
_SENT_CACHE_FILE = Path(__file__).resolve().parent / "data" / "zalo_sent_cache.json"
_QUOTE_KEYS = (
    "reply_to_message",
    "quoted_message",
    "quote",
    "reply_to",
    "parent_message",
    "reference_message",
    "reply",
    "quoted",
    "message_reply",
    "reference",
)
_DEMONSTRATIVE_RE = re.compile(
    r"\b(món này|cái này|món đó|cái đó|nó|đó|this dish|that dish)\b",
    re.IGNORECASE,
)


def zalo_enabled() -> bool:
    return bool(BOT_TOKEN)


def _default_webhook_secret() -> str:
    return hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:32]


def _webhook_secret() -> str:
    return WEBHOOK_SECRET or _default_webhook_secret()


def _api_url(method: str) -> str:
    return f"{API_BASE}{BOT_TOKEN}/{method}"


def _seed_allowlist() -> None:
    global _approved_ids
    if not ALLOW_FROM_RAW:
        return
    if ALLOW_FROM_RAW == "*":
        _approved_ids = {"*"}
        return
    _approved_ids = {x.strip() for x in ALLOW_FROM_RAW.split(",") if x.strip()}


def init(run_agent, run_agent_stream=None) -> None:
    """Register the agent callback(s) and optional webhook with Zalo."""
    global _run_agent, _run_agent_stream
    _run_agent = run_agent
    _run_agent_stream = run_agent_stream
    _seed_allowlist()
    _load_sent_cache()


async def register_webhook(public_base_url: str) -> None:
    """Register this app's webhook URL with Zalo (HTTPS required)."""
    if not zalo_enabled():
        return
    url = public_base_url.rstrip("/") + "/api/zalo/webhook"
    secret = _webhook_secret()
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            _api_url("setWebhook"),
            json={"url": url, "secret_token": secret},
        )
        data = resp.json()
        if not data.get("ok"):
            raise RuntimeError(data.get("description") or data.get("error") or "setWebhook failed")


async def _call(method: str, body: dict | None = None) -> dict:
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(_api_url(method), json=body or {})
        data = resp.json()
    if not data.get("ok"):
        raise RuntimeError(data.get("description") or data.get("error") or f"{method} failed")
    return data


def _unwrap_result(data: dict[str, Any]) -> dict[str, Any]:
    result = data.get("result")
    return result if isinstance(result, dict) else data


def _sent_cache_key(chat_id: str, message_id: str) -> str:
    return f"{chat_id}:{message_id}"


def _load_sent_cache() -> None:
    global _sent_messages
    try:
        raw = json.loads(_SENT_CACHE_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, TypeError):
        return
    if not isinstance(raw, dict):
        return
    now = time.monotonic()
    loaded: dict[str, tuple[str, float]] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not isinstance(value, list) or len(value) != 2:
            continue
        text, expiry = value
        if not isinstance(text, str) or not isinstance(expiry, (int, float)):
            continue
        if expiry <= now:
            continue
        loaded[key] = (text, float(expiry))
    _sent_messages = loaded


def _persist_sent_cache() -> None:
    try:
        _SENT_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        payload = {k: [text, exp] for k, (text, exp) in _sent_messages.items()}
        _SENT_CACHE_FILE.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except OSError as exc:
        print(f"[zalo] sent cache persist failed: {exc}")


def _prune_sent_cache(now: float) -> None:
    stale = [k for k, (_, exp) in _sent_messages.items() if exp <= now]
    for k in stale:
        _sent_messages.pop(k, None)


def _remember_sent_message(chat_id: str, message_id: str, text: str) -> None:
    if not chat_id or not message_id:
        return
    plain = _to_plain_text((text or "").strip())
    if not plain:
        return
    now = time.monotonic()
    _prune_sent_cache(now)
    _sent_messages[_sent_cache_key(chat_id, message_id)] = (plain, now + _SENT_CACHE_TTL)
    if len(_sent_messages) > _SENT_CACHE_MAX:
        oldest = min(_sent_messages, key=lambda k: _sent_messages[k][1])
        _sent_messages.pop(oldest, None)
    _persist_sent_cache()


def _lookup_sent_message(chat_id: str, message_id: str) -> str | None:
    now = time.monotonic()
    _prune_sent_cache(now)
    entry = _sent_messages.get(_sent_cache_key(chat_id, message_id))
    return entry[0] if entry else None


def _text_from_message_obj(obj: dict[str, Any] | None) -> str:
    """Best-effort plain text from a Zalo message / quote object."""
    if not obj:
        return ""
    text = (obj.get("text") or "").strip()
    if text:
        return text
    content = obj.get("content")
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, dict):
        nested = (content.get("text") or content.get("title") or content.get("description") or "").strip()
        if nested:
            return nested
    caption = (obj.get("caption") or "").strip()
    if caption:
        return caption
    quote = obj.get("quote")
    if isinstance(quote, dict):
        return _text_from_message_obj(quote)
    return ""


def _accept_quote_text(candidate: str, current_text: str) -> str | None:
    plain = _to_plain_text((candidate or "").strip())
    if not plain:
        return None
    current_plain = _to_plain_text((current_text or "").strip())
    if plain == current_plain:
        return None
    return plain


def _find_nested_quote_content(node: Any, current_text: str, depth: int = 0) -> str | None:
    """Walk nested objects for Zalo quote records (msgId + content/text)."""
    if depth > 12 or not isinstance(node, dict):
        return None
    msg_id = node.get("message_id") or node.get("msgId") or node.get("msg_id")
    if msg_id:
        for key in ("content", "text", "caption"):
            val = node.get(key)
            if isinstance(val, str):
                text = _accept_quote_text(val, current_text)
                if text:
                    return text
    for value in node.values():
        if isinstance(value, dict):
            found = _find_nested_quote_content(value, current_text, depth + 1)
            if found:
                return found
    return None


def _extract_reply_context(message: dict[str, Any], payload: dict[str, Any] | None = None) -> str | None:
    """Return quoted/replied-to message text when user uses Zalo's reply feature."""
    chat_id = str((message.get("chat") or {}).get("id") or "")
    current_text = (message.get("text") or "").strip()

    for root in (message, payload or {}):
        if not isinstance(root, dict):
            continue
        for key in _QUOTE_KEYS:
            nested = root.get(key)
            if isinstance(nested, dict):
                text = _accept_quote_text(_text_from_message_obj(nested), current_text)
                if text:
                    return text

    reply_id = (
        message.get("reply_to_message_id")
        or message.get("quote_message_id")
        or message.get("quoted_message_id")
    )
    if not reply_id and isinstance(payload, dict):
        reply_id = (
            payload.get("reply_to_message_id")
            or payload.get("quote_message_id")
            or payload.get("quoted_message_id")
        )
    if reply_id and chat_id:
        cached = _lookup_sent_message(chat_id, str(reply_id))
        if cached:
            return cached

    nested = _find_nested_quote_content(message, current_text)
    if nested:
        return nested
    if isinstance(payload, dict):
        nested = _find_nested_quote_content(payload, current_text)
        if nested:
            return nested

    return None


def _log_reply_debug(message: dict[str, Any], text: str, reply_context: str | None) -> None:
    if reply_context:
        print(f"[zalo] reply context: {reply_context[:160]!r}")
        return
    interesting = _DEMONSTRATIVE_RE.search(text) or any(
        "reply" in k.lower() or "quote" in k.lower() for k in message
    )
    if interesting:
        print(f"[zalo] reply missing; raw message={json.dumps(message, ensure_ascii=False)[:2500]}")
    elif os.environ.get("ZALO_DEBUG_WEBHOOK") == "1":
        print(f"[zalo] inbound message={json.dumps(message, ensure_ascii=False)[:2500]}")


def _extract_user_name(from_user: dict[str, Any]) -> str:
    """Best-effort display name from a Zalo 'from' object (field name varies)."""
    if not isinstance(from_user, dict):
        return ""
    for key in ("display_name", "displayName", "name", "full_name", "fullName", "username"):
        v = from_user.get(key)
        if isinstance(v, str) and v.strip():
            return v.strip()
    first = (from_user.get("first_name") or "").strip()
    last = (from_user.get("last_name") or "").strip()
    return (f"{first} {last}").strip()


def _build_agent_message(text: str, reply_context: str | None, user_name: str | None = None) -> str:
    blocks: list[str] = []
    if user_name:
        blocks.append(f"[Tên người dùng: {user_name}]")
    if reply_context:
        blocks.append(
            "[Người dùng đang reply (trích dẫn) một tin nhắn trước đó của bot trên Zalo. "
            "Các từ như \"món này\", \"cái đó\" ám chỉ tin được trích dẫn bên dưới.]\n"
            f"{reply_context}"
        )
        blocks.append(f"[Tin nhắn mới của người dùng:]\n{text}")
    else:
        blocks.append(text)
    return "\n\n".join(blocks)


async def send_message(chat_id: str, text: str, *, use_markdown: bool = True) -> bool:
    """Send text to a Zalo chat. Returns False on API failure (never raises)."""
    safe_text = (text or "").strip() or "..."
    sent = False
    chunks = _chunk_markdown(safe_text, MAX_TEXT) if use_markdown else _chunk_text(safe_text, MAX_TEXT)
    for chunk in chunks:
        chunk = chunk.strip()
        if not chunk:
            continue
        body: dict[str, Any] = {"chat_id": chat_id, "text": chunk}
        if use_markdown:
            body["parse_mode"] = "markdown"
        try:
            data = await _call("sendMessage", body)
            sent = True
            result = _unwrap_result(data)
            msg_id = result.get("message_id")
            if msg_id:
                _remember_sent_message(chat_id, str(msg_id), chunk)
        except Exception as exc:
            if use_markdown:
                fixed = _sanitize_markdown(_close_open_markdown(chunk))
                if fixed != chunk:
                    try:
                        data = await _call(
                            "sendMessage",
                            {"chat_id": chat_id, "text": fixed, "parse_mode": "markdown"},
                        )
                        sent = True
                        result = _unwrap_result(data)
                        msg_id = result.get("message_id")
                        if msg_id:
                            _remember_sent_message(chat_id, str(msg_id), chunk)
                        continue
                    except Exception:
                        pass
                print(f"[zalo] sendMessage markdown failed, retrying plain: {exc}")
                try:
                    plain = _to_plain_text(chunk)
                    data = await _call("sendMessage", {"chat_id": chat_id, "text": plain})
                    sent = True
                    result = _unwrap_result(data)
                    msg_id = result.get("message_id")
                    if msg_id:
                        _remember_sent_message(chat_id, str(msg_id), plain)
                except Exception as exc2:
                    print(f"[zalo] sendMessage failed chat_id={chat_id!r}: {exc2}")
            else:
                print(f"[zalo] sendMessage failed chat_id={chat_id!r}: {exc}")
    return sent


async def send_typing(chat_id: str) -> None:
    try:
        await _call("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    except Exception:
        pass


async def _keep_typing(chat_id: str, stop_event: asyncio.Event, interval: float = 1.0) -> None:
    """Re-send typing action every `interval` seconds until stop_event is set."""
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        if not stop_event.is_set():
            await send_typing(chat_id)


def verify_secret(header_value: str | None) -> bool:
    if not header_value:
        return False
    expected = _webhook_secret()
    return hmac.compare_digest(header_value, expected)


def _prune_dedup(now: float) -> None:
    stale = [k for k, exp in _seen_events.items() if exp <= now]
    for k in stale:
        _seen_events.pop(k, None)


def _is_duplicate(event_name: str, message_id: str | None) -> bool:
    if not message_id:
        return False
    now = time.monotonic()
    _prune_dedup(now)
    key = f"{event_name}:{message_id}"
    if key in _seen_events:
        return True
    _seen_events[key] = now + _DEDUP_TTL
    return False


def _is_allowed(user_id: str) -> bool:
    if DM_POLICY in ("open", ""):
        return True
    if DM_POLICY == "disabled":
        return False
    if "*" in _approved_ids or user_id in _approved_ids:
        return True
    if DM_POLICY == "allowlist":
        return False
    if DM_POLICY == "pairing":
        return user_id in _approved_ids
    return False


def _issue_pairing_code(user_id: str) -> str:
    code = secrets.token_hex(3).upper()
    _pending_pairings[user_id] = (code, time.time() + _PAIRING_TTL)
    return code


def _try_approve_pairing(user_id: str, text: str) -> bool:
    pending = _pending_pairings.get(user_id)
    if not pending:
        return False
    code, expires_at = pending
    if time.time() > expires_at:
        _pending_pairings.pop(user_id, None)
        return False
    if text.strip().upper() != code:
        return False
    _approved_ids.add(user_id)
    _pending_pairings.pop(user_id, None)
    return True


def _escape_md(text: str) -> str:
    """Escape markdown metacharacters in free-form text (dish names, etc.)."""
    return re.sub(r"([\\*_\[\]{}|])", r"\\\1", text or "")


def _escape_url_for_md(url: str) -> str:
    """URLs with underscores break Zalo markdown unless escaped."""
    return re.sub(r"(?<!\\)_", r"\\_", url or "")


def _close_open_markdown(text: str) -> str:
    """Close dangling bold/color tags so a chunk is valid standalone markdown."""
    s = text or ""
    if len(re.findall(r"\*\*", s)) % 2:
        s += "**"
    for color in ("red", "orange", "yellow", "green"):
        open_tag, close_tag = f"{{{color}}}", f"{{/{color}}}"
        if s.count(open_tag) > s.count(close_tag):
            s += close_tag
    return s


def _sanitize_markdown(text: str) -> str:
    """Normalize markdown before send (Zalo parser is strict)."""
    s = text or ""
    s = re.sub(r"_\(([^)]+)\)_", r"*\1*", s)  # _(demo)_ → *(demo)*

    def _url_repl(m: re.Match[str]) -> str:
        return _escape_url_for_md(m.group(0))

    s = re.sub(r"https?://[^\s<>\[\]()]+", _url_repl, s)
    return s


def _to_plain_text(text: str) -> str:
    """Best-effort strip of markdown markup for plain-text fallback."""
    plain = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    plain = re.sub(r"\*(.+?)\*", r"\1", plain)
    plain = re.sub(r"~~(.+?)~~", r"\1", plain)
    plain = re.sub(r"\{[a-z]+\}(.+?)\{/[a-z]+\}", r"\1", plain)
    return plain


def _split_reply_messages(text: str) -> list[tuple[str, str]]:
    """Split agent reply into Zalo messages: preamble blocks + one message per dish.

    Returns list of (text, image_url) tuples. image_url is empty for plain text blocks.
    """
    messages: list[tuple[str, str]] = []
    preamble: list[str] = []

    for line in (text or "").split("\n"):
        s = line.strip()
        sticker_idx = s.find("::sticker::")
        if sticker_idx != -1:
            pre = s[:sticker_idx].strip()
            if pre:
                preamble.append(pre)
            if preamble:
                block = _sanitize_markdown("\n".join(preamble).strip())
                if block:
                    messages.append((_close_open_markdown(block), ""))
                preamble = []
            sticker_id = s[sticker_idx + len("::sticker::"):].split()[0] if s[sticker_idx + len("::sticker::"):].strip() else ""
            if sticker_id:
                messages.append((f"::sticker::{sticker_id}", ""))
            continue

        idx = line.find("::item::")
        if idx == -1:
            preamble.append(line)
            continue

        pre = re.sub(r"^[\s\-*\d.)]+", "", line[:idx]).strip()
        if pre:
            preamble.append(pre)

        if preamble:
            block = _sanitize_markdown("\n".join(preamble).strip())
            if block:
                messages.append((_close_open_markdown(block), ""))
            preamble = []

        raw = line[idx + 8 :]
        parts = raw.split("|||")
        image_url = parts[3] if len(parts) > 3 else ""
        if not re.match(r"^https?://", image_url or ""):
            image_url = ""
        item = _sanitize_markdown(_format_item_line(raw))
        messages.append((_close_open_markdown(item), image_url))

    if preamble:
        block = _sanitize_markdown("\n".join(preamble).strip())
        if block:
            messages.append((_close_open_markdown(block), ""))

    return messages or [("...", "")]


async def send_reply_messages(chat_id: str, reply: str) -> bool:
    """Send agent reply as multiple Zalo messages (intro + one bubble per dish)."""
    sent = False
    for part, image_url in _split_reply_messages(reply):
        if image_url:
            if await send_photo(chat_id, image_url, caption=part):
                sent = True
        elif part.startswith("::sticker::"):
            sticker_id = part[len("::sticker::"):]
            if await send_sticker(chat_id, sticker_id):
                sent = True
        elif await send_message(chat_id, part):
            sent = True
    return sent


async def send_photo(chat_id: str, photo_url: str, caption: str = "") -> bool:
    """Send a photo by URL. Falls back to sending caption as text if the API call fails.

    Caption is stripped of markdown because Zalo photo captions don't render it.
    """
    try:
        body: dict[str, Any] = {"chat_id": chat_id, "photo": photo_url}
        if caption:
            body["caption"] = _to_plain_text(caption)
        await _call("sendPhoto", body)
        return True
    except Exception as exc:
        print(f"[zalo] sendPhoto failed: {exc}")
        if caption:
            return await send_message(chat_id, caption)
        return False


async def send_sticker(chat_id: str, sticker_id: str) -> bool:
    try:
        await _call("sendSticker", {"chat_id": chat_id, "sticker": sticker_id})
        return True
    except Exception as exc:
        print(f"[zalo] sendSticker failed: {exc}")
        return False


async def send_reply_stream(chat_id: str, message: str, user_key: str) -> bool:
    """Stream the agent reply and send each finished segment as its own Zalo message."""
    sent = False
    async for kind, payload in _run_agent_stream(message, user_key, channel="zalo", chat_id=chat_id):
        if kind == "sticker":
            if await send_sticker(chat_id, payload):
                sent = True
        elif kind == "item":
            text = _format_item_line(payload)
            parts = payload.split("|||")
            image_url = parts[3] if len(parts) > 3 else ""
            if image_url and re.match(r"^https?://", image_url):
                if await send_photo(chat_id, image_url, caption=text):
                    sent = True
            elif text and text.strip() and await send_message(chat_id, text):
                sent = True
        else:
            if payload and payload.strip() and await send_message(chat_id, payload):
                sent = True
    return sent


async def deliver(chat_id: str, message: str, user_key: str) -> bool:
    """Run the agent for `message` and push the reply to a Zalo chat (proactive, e.g. reminders).

    Mirrors the normal reply flow: typing indicator → stream/reply → stop typing.
    """
    await send_typing(chat_id)
    stop_typing = asyncio.Event()
    typing_task = asyncio.create_task(_keep_typing(chat_id, stop_typing))
    try:
        if _run_agent_stream is not None:
            ok = await send_reply_stream(chat_id, message, user_key)
        else:
            reply = await _run_agent(message, user_key, channel="zalo", chat_id=chat_id)
            ok = await send_reply_messages(chat_id, reply)
        return ok
    finally:
        stop_typing.set()
        typing_task.cancel()
        try:
            await typing_task
        except asyncio.CancelledError:
            pass


def _format_item_line(raw: str) -> str:
    p = raw.split("|||")
    name = p[0] if len(p) > 0 and p[0] else "Món ăn"
    price = _to_int(p[1] if len(p) > 1 else "0")
    remaining = _to_int(p[2] if len(p) > 2 else "0")
    order_url = p[4] if len(p) > 4 else ""
    canteen = p[5] if len(p) > 5 else ""
    mock = (p[6] == "1") if len(p) > 6 else False

    stock = f"còn {remaining}" if remaining > 0 else "luôn có"
    bits = [f"**🍽️ {_escape_md(name)}**", f"{price:,}đ".replace(",", "."), stock]
    if canteen:
        bits.append(_escape_md(canteen))
    if mock:
        bits.append("*(demo)*")
    line = " · ".join(bits)
    if re.match(r"^https?://", order_url or "", re.I):
        line += f"\n**🛒 Đặt món:** {order_url}"
    return line


def _to_int(v: str) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


def _chunk_text(text: str, limit: int) -> list[str]:
    """Split on line boundaries; keep each chunk valid markdown when possible."""
    if len(text) <= limit:
        return [text]
    chunks: list[str] = []
    buf = ""
    for line in text.split("\n"):
        candidate = line if not buf else f"{buf}\n{line}"
        if len(candidate) <= limit:
            buf = candidate
            continue
        if buf:
            chunks.append(buf)
        while len(line) > limit:
            chunks.append(line[:limit])
            line = line[limit:]
        buf = line
    if buf:
        chunks.append(buf)
    return chunks


def _chunk_markdown(text: str, limit: int) -> list[str]:
    """Chunk markdown for Zalo, closing open tags at each split."""
    sanitized = _sanitize_markdown(text)
    raw_chunks = _chunk_text(sanitized, limit)
    return [_close_open_markdown(c) for c in raw_chunks]


def _unwrap_payload(body: dict[str, Any]) -> dict[str, Any]:
    if isinstance(body.get("result"), dict):
        return body["result"]
    return body


def _extract_text_message(payload: dict[str, Any]) -> tuple[str, str, str] | None:
    """Return (chat_id, user_id, text) for text events, else None."""
    event_name = str(payload.get("event_name") or "")
    if event_name != "message.text.received":
        return None
    message = payload.get("message") or {}
    text = (message.get("text") or "").strip()
    if not text:
        return None
    chat = message.get("chat") or {}
    from_user = message.get("from") or {}
    chat_id = str(chat.get("id") or from_user.get("id") or "")
    user_id = str(from_user.get("id") or chat_id)
    if not chat_id:
        return None
    return chat_id, user_id, text


async def handle_webhook(body: dict[str, Any]) -> None:
    """Process a verified Zalo webhook payload (run in background)."""
    try:
        await _process_webhook(body)
    except Exception as exc:
        import traceback
        print(f"[zalo] webhook handler error: {exc}")
        traceback.print_exc()


async def process_webhook(body: dict[str, Any], secret_header: str | None) -> tuple[int, dict | None]:
    if not zalo_enabled() or _run_agent is None:
        return 503, {"error": "Zalo integration not configured"}
    if not verify_secret(secret_header):
        return 401, {"error": "invalid webhook secret"}
    return 200, {"ok": True}



async def _describe_image(photo_url: str) -> str | None:
    """Describe image content via vision-capable LLM."""
    api_key = os.environ.get("LLM_API_KEY", "")
    base_url = (os.environ.get("LLM_BASE_URL") or "https://api.openai.com/v1").rstrip("/")
    model = os.environ.get("LLM_VISION_MODEL", "minimax/minimax-m2.5")
    if not api_key or not photo_url:
        return None
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(
                f"{base_url}/chat/completions",
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={
                    "model": model,
                    "messages": [{
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "Mô tả ngắn gọn nội dung ảnh này bằng tiếng Việt (1-2 câu)."},
                            {"type": "image_url", "image_url": {"url": photo_url}},
                        ],
                    }],
                    "max_tokens": 200,
                },
            )
            resp.raise_for_status()
            return (resp.json()["choices"][0]["message"]["content"] or "").strip() or None
    except Exception as exc:
        print(f"[zalo] image description failed: {exc}")
        return None


async def _resolve_media_text(event_name: str, message: dict) -> tuple[str | None, str | None]:
    """Convert a media event into (synthetic_text, error_reply).

    Returns (text, None) on success, (None, error_reply) when we should send
    a static fallback instead of running the agent.
    """
    if event_name == "message.sticker.received":
        return "[Người dùng gửi sticker 😄]", None

    if event_name == "message.image.received":
        photo_url = (message.get("photo_url") or message.get("photo") or "").strip()
        if not photo_url:
            return None, "Mình nhận được ảnh nhưng không đọc được link 😅 Bạn mô tả bằng chữ nhé!"
        caption = (message.get("caption") or "").strip()
        description = await _describe_image(photo_url)
        parts = []
        if description:
            parts.append(f"Nội dung ảnh: {description}")
        if caption:
            parts.append(f"Chú thích của người dùng: {caption}")
        if parts:
            return f"[Người dùng gửi ảnh. {' | '.join(parts)}]", None
        if caption:
            return f"[Người dùng gửi ảnh. Chú thích: {caption}]", None
        return None, "Mình nhận được ảnh nhưng chưa xem được nội dung 😅 Bạn mô tả bằng chữ nhé!"

    if event_name == "message.voice.received":
        return None, "Mình chưa đọc được tin nhắn thoại 😅 Bạn gõ chữ hoặc dùng tính năng chuyển giọng nói thành văn bản có sẵn của Zalo rồi gửi lại nhé!"

    return None, None


async def _process_webhook(body: dict[str, Any]) -> None:
    payload = _unwrap_payload(body)
    event_name = str(payload.get("event_name") or "")
    message = payload.get("message") or {}
    message_id = message.get("message_id")

    print(f"[zalo] event={event_name} message_id={message_id} keys={list(message.keys())}", flush=True)

    if _is_duplicate(event_name, str(message_id) if message_id else None):
        return

    # Resolve message text — either from text event or by converting media.
    parsed = _extract_text_message(payload)
    if parsed:
        chat_id, user_id, text = parsed
    else:
        chat_id = str((message.get("chat") or {}).get("id") or (message.get("from") or {}).get("id") or "")
        user_id = str((message.get("from") or {}).get("id") or chat_id)
        if not chat_id:
            return

        _MEDIA_EVENTS = {"message.image.received", "message.voice.received", "message.sticker.received"}
        if event_name in _MEDIA_EVENTS:
            print(f"[zalo] media event={event_name} message_keys={list(message.keys())}")
            text, fallback = await _resolve_media_text(event_name, message)
            if fallback:
                await send_message(chat_id, fallback)
                return
            if text is None:
                return
        elif event_name == "message.unsupported.received":
            await send_message(chat_id, "Mình hiện chỉ hỗ trợ tin nhắn văn bản và hình ảnh. Bạn hãy hỏi lại nhé! 😊")
            return
        else:
            return

    user_name = _extract_user_name(message.get("from") or {})
    reply_context = _extract_reply_context(message, payload)
    _log_reply_debug(message, text, reply_context)
    agent_message = _build_agent_message(text, reply_context, user_name)
    print(f"[zalo] message from user_id={user_id} name={user_name!r} chat_id={chat_id}: {text[:80]!r}")

    if DM_POLICY == "pairing" and _try_approve_pairing(user_id, text):
        hello = f"Đã xác thực! 👋 Chào {user_name}, mình" if user_name else "Đã xác thực! 👋 Mình"
        await send_message(
            chat_id,
            f"{hello} là trợ lý Canteen Campus.\n\n"
            "Hỏi thử: “Menu hôm nay có gì?” hoặc “Gợi ý món cho mình đi” nhé!",
        )
        return

    if not _is_allowed(user_id):
        if DM_POLICY == "pairing":
            code = _issue_pairing_code(user_id)
            await send_message(
                chat_id,
                f"Chào bạn! Để dùng bot, gửi mã xác thực này cho quản trị viên:\n\n"
                f"🔑 {code}\n\n"
                f"Mã hết hạn sau 1 giờ. Sau khi được duyệt, gửi lại đúng mã vào đây để kích hoạt.",
            )
        else:
            await send_message(chat_id, "Bạn chưa được phép chat với bot này.")
        return

    zalo_user_key = user_id.strip().lower()
    await send_typing(chat_id)
    stop_typing = asyncio.Event()
    typing_task = asyncio.create_task(_keep_typing(chat_id, stop_typing))
    try:
        if _run_agent_stream is not None:
            # Stream: send each preamble/dish bubble as soon as it's complete.
            ok = await send_reply_stream(chat_id, agent_message, zalo_user_key)
        else:
            reply = await _run_agent(agent_message, zalo_user_key, channel="zalo", chat_id=chat_id)
            ok = await send_reply_messages(chat_id, reply)
        if not ok:
            await send_message(chat_id, "Xin lỗi, mình không gửi được tin nhắn. Bạn thử lại sau nhé!")
    except Exception as exc:
        import traceback
        print(f"[zalo] agent error user_id={user_id}: {exc}\n{traceback.format_exc()}")
        await send_message(
            chat_id,
            "Xin lỗi, mình đang gặp trục trặc khi xử lý. Bạn thử lại sau nhé! 😅",
        )
    finally:
        stop_typing.set()
        typing_task.cancel()
        try:
            await typing_task
        except asyncio.CancelledError:
            pass
