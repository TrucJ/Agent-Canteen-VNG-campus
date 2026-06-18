"""Durable store for scheduled reminders, backed by the AgentBase Memory service.

Reminders survive redeploys because they live in the cloud Memory store. Each
reminder is a directly-inserted memory record whose text is the reminder JSON.

Reminder schema
---------------
Required:
  channel   : "zalo"
  chat_id   : str
  user_key  : str
  fire_at   : ISO-8601 string (next fire time, VN timezone)
  content   : str

Optional (recurring reminders):
  recurrence: {
      "type"  : "weekly",
      "days"  : [1, 2, 3, 4, 5],   # ISO weekday: 1=Mon … 7=Sun
      "hour"  : 11,
      "minute": 30,
      "tz"    : "Asia/Ho_Chi_Minh"
  }
  When present, after firing the reminder is re-inserted with fire_at advanced
  to the next matching weekday/time. Non-recurring reminders are deleted after
  firing (fire-once behaviour).
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

_DEFAULT_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


def _field(rec: Any, key: str, default: Any = None) -> Any:
    return rec.get(key, default) if isinstance(rec, dict) else getattr(rec, key, default)


def _next_occurrence(rec: dict, after: datetime) -> datetime | None:
    """Compute the next fire_at for a recurring reminder after `after`.

    Returns None if the recurrence config is missing or invalid.
    """
    r = rec.get("recurrence")
    if not isinstance(r, dict) or r.get("type") != "weekly":
        return None
    try:
        days = r["days"]          # list of ISO weekdays (1–7)
        hour = int(r["hour"])
        minute = int(r.get("minute", 0))
        tz = ZoneInfo(r.get("tz", "Asia/Ho_Chi_Minh"))
    except (KeyError, TypeError, ValueError):
        return None

    # Walk forward day by day (max 7 days) until we hit a matching weekday.
    candidate = after.astimezone(tz)
    for delta in range(1, 8):
        candidate = (after + timedelta(days=delta)).astimezone(tz)
        if candidate.isoweekday() in days:
            return candidate.replace(hour=hour, minute=minute, second=0, microsecond=0)
    return None


async def add(client, memory_id: str, namespace: str, reminder: dict, request_cls) -> None:
    text = json.dumps(reminder, ensure_ascii=False)
    await client.insert_memory_records_directly_async(
        id=memory_id, namespace=namespace, request=request_cls(memory_records=[text]),
    )


async def _all(client, memory_id: str, namespace: str) -> list[dict]:
    res = await client.list_memory_records_async(id=memory_id, namespace=namespace)
    items = res if isinstance(res, list) else (
        _field(res, "items") or _field(res, "data") or _field(res, "records") or []
    )
    out = []
    for rec in items or []:
        text = _field(rec, "memory") or ""
        try:
            data = json.loads(text)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(data, dict):
            data["_record_id"] = _field(rec, "id")
            out.append(data)
    return out


async def pop_due(client, memory_id: str, namespace: str, now: datetime, request_cls=None) -> list[dict]:
    """Return reminders whose time has come.

    • Non-recurring: deleted from the store (fire-once).
    • Recurring: re-inserted with the next fire_at, then returned so they still fire.

    Pass request_cls (MemoryRecordInsertDirectlyRequest) when recurring reminders
    are expected; safe to omit if there are no recurring reminders.
    """
    due = []
    for r in await _all(client, memory_id, namespace):
        try:
            fire_at = datetime.fromisoformat(r["fire_at"])
        except (KeyError, ValueError, TypeError):
            continue
        if fire_at <= now:
            due.append(r)

    for r in due:
        rid = r.get("_record_id")
        next_fire = _next_occurrence(r, now)

        if next_fire and request_cls:
            # Recurring: update fire_at and re-insert before deleting old record.
            new_rec = {k: v for k, v in r.items() if not k.startswith("_")}
            new_rec["fire_at"] = next_fire.astimezone(_DEFAULT_TZ).isoformat()
            try:
                await add(client, memory_id, namespace, new_rec, request_cls)
            except Exception as exc:
                print(f"[reminder] re-insert recurring failed: {exc}")

        if rid:
            try:
                await client.delete_memory_record_async(id=memory_id, memoryRecordId=rid)
            except Exception as exc:
                print(f"[reminder] delete record {rid} failed: {exc}")

    return due


async def list_pending(client, memory_id: str, namespace: str, user_key: str) -> list[dict]:
    return [r for r in await _all(client, memory_id, namespace) if r.get("user_key") == user_key]


async def cancel(client, memory_id: str, record_id: str) -> bool:
    """Delete a reminder by its memory record ID. Returns True if deleted."""
    try:
        await client.delete_memory_record_async(id=memory_id, memoryRecordId=record_id)
        return True
    except Exception as exc:
        print(f"[reminder] cancel {record_id} failed: {exc}")
        return False
