import asyncio
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager

import tracing as _tracing
_tracing.setup_tracing()
_tracing.instrument_httpx()

_VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

from fastapi import BackgroundTasks, FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from langchain.agents import create_agent
from langchain_openai import ChatOpenAI
from langchain_core.tools import tool
from langchain_core.messages import AIMessage as _AIMessage
from langgraph.config import get_config

from greennode_agentbase import GreenNodeAgentBaseApp, PingStatus
from greennode_agentbase.memory import MemoryClient
from greennode_agentbase.memory.models import MemoryRecordSearchRequest, MemoryRecordInsertDirectlyRequest
from greennode_agent_bridge import AgentBaseMemoryEvents
import greennode_agent_bridge.langgraph.memory.helpers as _ab_helpers

# ── Monkey-patch SDK bug: patch_orphan_tool_calls crashes when tool_call id=None ──
_orig_patch_orphan = _ab_helpers.patch_orphan_tool_calls

def _is_bad_tool_call(tc: dict) -> bool:
    """A tool_call is bad if id is None or name is empty — both cause LLM API 400."""
    return tc.get("id") is None or not tc.get("name")


def _safe_patch_orphan_tool_calls(messages):
    """Fix AIMessages with tool_calls having id=None or empty name, then add placeholders for orphans."""
    from langchain_core.messages import AIMessage, ToolMessage
    if not messages:
        return messages

    # First pass: strip bad tool_calls; drop AIMessage entirely if nothing valid remains
    cleaned = []
    for msg in messages:
        if isinstance(msg, AIMessage) and msg.tool_calls:
            bad = [tc for tc in msg.tool_calls if _is_bad_tool_call(tc)]
            if bad:
                good = [tc for tc in msg.tool_calls if not _is_bad_tool_call(tc)]
                print(f"[patch] removing {len(bad)} bad tool_call(s) from AIMessage, {len(good)} remain")
                if not good:
                    print("[patch] dropping AIMessage with no valid tool_calls")
                    continue
                msg = AIMessage(content=msg.content, tool_calls=good, id=msg.id)
        cleaned.append(msg)

    # Collect all tool_call ids that are still referenced by a valid AIMessage
    valid_tool_call_ids = set()
    for msg in cleaned:
        if isinstance(msg, AIMessage) and msg.tool_calls:
            for tc in msg.tool_calls:
                if tc.get("id") is not None:
                    valid_tool_call_ids.add(tc["id"])

    # Second pass: strip ToolMessages whose parent AIMessage was dropped (orphaned ToolMessages)
    # These cause LLM to get confused about conversation state and generate new bad tool_calls
    deorphaned = []
    for msg in cleaned:
        if isinstance(msg, ToolMessage) and msg.tool_call_id not in valid_tool_call_ids:
            print(f"[patch] dropping orphaned ToolMessage tool_call_id={msg.tool_call_id}")
            continue
        deorphaned.append(msg)

    # Third pass: add placeholder ToolMessages for orphaned tool_calls (original SDK logic)
    patched = []
    for i, msg in enumerate(deorphaned):
        patched.append(msg)
        if isinstance(msg, AIMessage) and msg.tool_calls:
            for tc in msg.tool_calls:
                tc_id = tc.get("id")
                tc_name = tc.get("name", "unknown")
                has_reply = any(
                    isinstance(m, ToolMessage) and m.tool_call_id == tc_id
                    for m in deorphaned[i + 1:]
                )
                if not has_reply:
                    print(f"[patch] adding placeholder for orphan tool_call {tc_name} id={tc_id}")
                    patched.append(ToolMessage(
                        content=f"Tool call '{tc_name}' was interrupted.",
                        name=tc_name,
                        tool_call_id=tc_id,
                        status="error",
                    ))
    return patched

_ab_helpers.patch_orphan_tool_calls = _safe_patch_orphan_tool_calls
# Also patch it inside EventProcessor which has a direct reference
try:
    _ab_helpers.EventProcessor.build_checkpoint_tuple.__func__  # check it's a method
except AttributeError:
    pass  # static method, patch via module is enough

import uuid as _uuid
from langchain_core.messages import ToolMessage as _ToolMessage

# Monkey-patch LangGraph ToolNode to handle tool_call id=None or empty name from vLLM.
# When name is empty the tool can't be dispatched — return an error ToolMessage directly
# instead of crashing with KeyError, so the graph can continue and try to recover.
from langgraph.prebuilt.tool_node import ToolNode as _ToolNode

_orig_arun_one = _ToolNode._arun_one

async def _patched_arun_one(self, tool_request, input_type, config):
    if isinstance(tool_request, dict):
        tc_id = tool_request.get("id")
        tc_name = tool_request.get("name") or ""
        if tc_id is None:
            tc_id = str(_uuid.uuid4())
            tool_request = {**tool_request, "id": tc_id}
            print(f"[tool_node_patch] assigning UUID to tool_call id=None name={tc_name!r}")
        if not tc_name:
            # Empty name — can't dispatch; return error ToolMessage to avoid KeyError crash
            print(f"[tool_node_patch] empty tool name, returning error ToolMessage id={tc_id}")
            return _ToolMessage(
                content="Tool call skipped — tool name was empty (model bug).",
                name="unknown",
                tool_call_id=tc_id,
                status="error",
            )
    return await _orig_arun_one(self, tool_request, input_type, config)

_ToolNode._arun_one = _patched_arun_one

import httpx

# Optional Zalo Bot Platform integration (active when ZALO_BOT_TOKEN is set).
try:
    import zalo_bot
    _ZALO_IMPORTED = True
except Exception:
    zalo_bot = None
    _ZALO_IMPORTED = False

import reminders

# ── Config ────────────────────────────────────────────────────────────────────
MEMORY_ID = os.environ.get("AGENTBASE_MEMORY_ID", "")
MEMORY_STRATEGY_ID = os.environ.get("MEMORY_STRATEGY_ID", "")
CRON_SECRET = os.environ.get("CRON_SECRET", "")  # protects /api/cron/reminders

CANTEENS = {
    "danh_hoa": {
        "name": "Danh Hoa Campus", "app_id": "3215", "store_id": "578874_623882",
        "order_url": "https://zalo.me/s/3888182390069527250/canteen/store?app_id=3215&store_id=578874_623882",
        "drinks": False,
    },
    "ba_sao": {
        "name": "Ba Sao Campus", "app_id": "4397", "store_id": "699305_699306",
        "order_url": "https://zalo.me/s/3888182390069527250/canteen/store?app_id=4397&store_id=699305_699306",
        "drinks": False,
    },
    "mem_deli": {
        "name": "Mem's Deli", "app_id": "2817", "store_id": "589775_589776",
        "order_url": "https://zalo.me/s/3888182390069527250/canteen/store?app_id=2817&store_id=589775_589776",
        "drinks": True,
    },
    "umber": {
        "name": "Umber", "app_id": "1910", "store_id": "501256_642478",
        "order_url": "https://zalo.me/s/3888182390069527250/canteen/store?app_id=1910&store_id=501256_642478",
        "drinks": True,
    },
}

API_BASE = "https://api.zalopay.vn/canteen/v2/oa-shop"
ZALOPAY_HEADERS = {
    "accept": "*/*",
    "origin": "https://social.zalopay.vn",
    "user-agent": "Mozilla/5.0 (Linux; Android 6.0) AppleWebKit/537.36 Chrome/148.0.0.0 Mobile Safari/537.36",
}

_mock_enabled: bool = False

MOCK_API_RESPONSES: dict[str, dict] = {
    "ba_sao": {"data":{"product_group_by_category":[{"categories":{"id":"SPECIAL_PROMOTION","name":"Khuyến mãi đặc biệt","image":"","sort":-1,"category_label":0,"apply_dates":[{"date":0,"time_start":"00:00","time_end":"23:59"},{"date":1,"time_start":"00:00","time_end":"23:59"},{"date":2,"time_start":"00:00","time_end":"23:59"},{"date":3,"time_start":"00:00","time_end":"23:59"},{"date":4,"time_start":"00:00","time_end":"23:59"},{"date":5,"time_start":"00:00","time_end":"23:59"},{"date":6,"time_start":"00:00","time_end":"23:59"}],"is_show":False},"food_items":[]},{"categories":{"id":"CT4397699305_699306_001BS","name":"Bữa sáng ","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/522e62c2a17e49f3a6fef3c4f76f30d6.png","sort":1,"category_label":1,"apply_dates":[{"date":1,"time_start":"08:00","time_end":"13:45"},{"date":2,"time_start":"08:00","time_end":"13:45"},{"date":3,"time_start":"08:00","time_end":"13:45"},{"date":4,"time_start":"08:00","time_end":"13:45"},{"date":5,"time_start":"08:00","time_end":"13:45"}],"is_show":True},"food_items":[{"id":"IT4397699305_699306_111","name":"Nui nấu rau củ sườn non (Line 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/67f3328078fb4c498018bec74a14a99b.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":1,"limitQuantity":58,"itemType":0,"category_ids":["CT4397699305_699306_001BS"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":59,"remaining_alert":1}]},{"categories":{"id":"CT4397699305_699306_005","name":"GIẢI KHÁT","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/180b8775d8d0490abab0907b8e623412.jpg","sort":1,"category_label":0,"apply_dates":[{"date":1,"time_start":"08:00","time_end":"13:45"},{"date":2,"time_start":"08:00","time_end":"13:45"},{"date":3,"time_start":"08:00","time_end":"13:45"},{"date":4,"time_start":"08:00","time_end":"13:45"},{"date":5,"time_start":"08:00","time_end":"13:45"}],"is_show":True},"food_items":[]},{"categories":{"id":"CT4397699305_699306_001","name":"Bữa trưa ( Phục vụ từ 10h30 - 13h45)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/861b670fc3d44798ad230bdb1ac9a3bd.jpg","sort":1,"category_label":0,"apply_dates":[{"date":1,"time_start":"09:00","time_end":"14:00"},{"date":2,"time_start":"09:00","time_end":"14:00"},{"date":3,"time_start":"09:00","time_end":"14:00"},{"date":4,"time_start":"09:00","time_end":"14:00"},{"date":5,"time_start":"09:00","time_end":"14:00"}],"is_show":True},"food_items":[{"id":"IT4397699305_699306_112","name":"Bún cá Hà Nội (Line 1)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/e53cf95bdb8f49cdbc40d77182509733.jpg","description":"","price":"48000","discount_price":"48000","quantity":"0","sort":2,"limitQuantity":67,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":68,"remaining_alert":1},{"id":"IT4397699305_699306_113","name":"Cá fillet sốt mắm chanh leo (Line 3-4)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/4397_4397-113_","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":3,"limitQuantity":28,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":29,"remaining_alert":1},{"id":"IT4397699305_699306_114","name":"Bò lá lốt (Line 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/f2af3618cb6f47ee802c6e7544694c4e.jpg","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":4,"limitQuantity":68,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":69,"remaining_alert":1},{"id":"IT4397699305_699306_115","name":"Cơm tấm (Line 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/39ffb61327e24dd89d36272959fa552b.png","description":"","price":"48000","discount_price":"48000","quantity":"0","sort":5,"limitQuantity":64,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":65,"remaining_alert":1},{"id":"IT4397699305_699306_116","name":"Cá hú kho tộ  (Line 3-4)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/e9a1fecbf2584c7f8961a6bae9d7ed97.png","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":6,"limitQuantity":45,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":46,"remaining_alert":1},{"id":"IT4397699305_699306_117","name":"Giò heo giả cày  (Line 3-4)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/8ebf6ef1c47442e0896b2284e8efb0fd.png","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":7,"limitQuantity":37,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":38,"remaining_alert":1},{"id":"IT4397699305_699306_118","name":"Bánh mì lagu bò (Line 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/00f57fb794814b07a373627c9e929c7d.png","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":8,"limitQuantity":48,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":49,"remaining_alert":1},{"id":"IT4397699305_699306_119","name":"Cánh gà chiên nước mắm  (Line 3-4)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/c0f74d0bb38d49d6af5594a46add4eb7.jpg","description":"","price":"46000","discount_price":"46000","quantity":"0","sort":9,"limitQuantity":46,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":47,"remaining_alert":1},{"id":"IT4397699305_699306_120","name":"Xíu mại sốt cà chua  (Line 3-4)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/3fe055996138460fa2a46424830457af.png","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":10,"limitQuantity":38,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":39,"remaining_alert":1},{"id":"IT4397699305_699306_121","name":"Canh gà lá giang  (Line 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/430709111e9c469e9b1b46a7c09c02c5.jpg","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":11,"limitQuantity":36,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":37,"remaining_alert":1},{"id":"IT4397699305_699306_122","name":"Cơm thố Hong-Kong  (Line 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/5c89ab58ddf246a6bbbe10d2f3a3b9e6.png","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":12,"limitQuantity":47,"itemType":0,"category_ids":["CT4397699305_699306_001"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"10:30","time_end":"13:45"}],"promotion_infor":"","section_id":"","remaining":48,"remaining_alert":1},{"id":"IT4397699305_699306_016","name":"CÀ PHÊ SỮA ĐÁ (LINE 6)","image":"https://statics-mep.zalopay.vn/item-mgmt/4397/58dfef0b6e7141ee97b8ddf38ff0b867.png","description":"","price":"20000","discount_price":"20000","quantity":"0","sort":16,"limitQuantity":10,"itemType":0,"category_ids":["CT4397699305_699306_001","CT4397699305_699306_005"],"flashsale_price":"0","apply_dates":[{"date":1,"time_start":"08:00","time_end":"14:00"},{"date":2,"time_start":"08:00","time_end":"14:00"},{"date":3,"time_start":"08:00","time_end":"14:00"},{"date":4,"time_start":"08:00","time_end":"14:00"},{"date":5,"time_start":"08:00","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":0,"remaining_alert":0}]}]}},
    "danh_hoa": {"data":{"product_group_by_category":[{"categories":{"id":"SPECIAL_PROMOTION","name":"Khuyến mãi đặc biệt","image":"","sort":-1,"category_label":0,"apply_dates":[{"date":0,"time_start":"00:00","time_end":"23:59"},{"date":1,"time_start":"00:00","time_end":"23:59"},{"date":2,"time_start":"00:00","time_end":"23:59"},{"date":3,"time_start":"00:00","time_end":"23:59"},{"date":4,"time_start":"00:00","time_end":"23:59"},{"date":5,"time_start":"00:00","time_end":"23:59"},{"date":6,"time_start":"00:00","time_end":"23:59"}],"is_show":False},"food_items":[{"id":"IT3215578874_623882_292","name":"Cơm gà nướng muối ớt (LINE 1) ","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/35b1ccd4ab7a4f51bc8c5c89f83567aa.jpg","description":"","price":"45000","discount_price":"43999","quantity":"0","sort":15,"limitQuantity":37,"itemType":0,"category_ids":["SPECIAL_PROMOTION"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":37,"remaining_alert":0},{"id":"IT3215578874_623882_1285","name":"Cơm ba rọi cháy cạnh (line 1)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/e82dc10065b54f8e96f2e9ba7f09fe4d.jpg","description":"","price":"47000","discount_price":"45999","quantity":"0","sort":16,"limitQuantity":37,"itemType":0,"category_ids":["SPECIAL_PROMOTION"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":37,"remaining_alert":0},{"id":"IT3215578874_623882_172","name":"Cơm sườn xào chua ngọt (LINE 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/7fce9d3fe9f941778ceada4822e8b7ee.png","description":"","price":"47000","discount_price":"45999","quantity":"0","sort":18,"limitQuantity":40,"itemType":0,"category_ids":["SPECIAL_PROMOTION"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":40,"remaining_alert":0}]},{"categories":{"id":"CT3215578874_623882_5","name":"TUESDAY","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/1f148247023d47ecbb928d803b7fa371.png","sort":1,"category_label":0,"apply_dates":[{"date":2,"time_start":"06:00","time_end":"14:15"}],"is_show":True},"food_items":[{"id":"IT3215578874_623882_5","name":"Bánh mì ốp la (LINE 2) ","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/a2a0186e8c45425985e66fcf1da81461.jpeg","description":"<p>Ăn sáng, đến 10:00</p>","price":"25000","discount_price":"25000","quantity":"0","sort":1,"limitQuantity":5,"itemType":0,"category_ids":["CT3215578874_623882_1","CT3215578874_623882_10","CT3215578874_623882_2","CT3215578874_623882_5","CT3215578874_623882_60"],"flashsale_price":"0","apply_dates":[{"date":1,"time_start":"06:00","time_end":"13:59"},{"date":2,"time_start":"06:00","time_end":"13:59"},{"date":3,"time_start":"06:00","time_end":"13:59"},{"date":4,"time_start":"06:00","time_end":"13:59"},{"date":5,"time_start":"06:00","time_end":"13:59"}],"promotion_infor":"","section_id":"","remaining":5,"remaining_alert":0},{"id":"IT3215578874_623882_1207","name":"Bún mọc sườn chua cay (LINE 6)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/7b2b939dced3462f8c172c5297d4f61b.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":4,"limitQuantity":47,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":47,"remaining_alert":0},{"id":"IT3215578874_623882_150626","name":"Bún bò tái chua cay (LINE 6)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/d2400995f2b04d199c715320f16ba674.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":5,"limitQuantity":53,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"13:59"}],"promotion_infor":"","section_id":"","remaining":53,"remaining_alert":0},{"id":"IT3215578874_623882_020620261","name":"Bún Mọc Đặc Biệt (LINE 6)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/6125958213f0405a93ec44f9f0791825.jpg","description":"","price":"55000","discount_price":"55000","quantity":"0","sort":6,"limitQuantity":6,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"14:59"}],"promotion_infor":"","section_id":"","remaining":7,"remaining_alert":1},{"id":"IT3215578874_623882_161","name":"Bún chả cá Nha Trang (LINE 6)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/fa57631258df44c1b2db200e4812bbfd.jpg","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":7,"limitQuantity":48,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":48,"remaining_alert":0},{"id":"IT3215578874_623882_189","name":"Bún thịt nướng chả giò (LINE 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/21b9ec21f0f14c91a1f80fb4aacb6576.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":8,"limitQuantity":38,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":38,"remaining_alert":0},{"id":"IT3215578874_623882_1171","name":"Mì trộn xá xíu ốp la (LINE 5)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/e8c77b55bc124ee39b0d519540709b4b.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":9,"limitQuantity":39,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":39,"remaining_alert":0},{"id":"IT3215578874_623882_20260306","name":"Chay - Bún đậu hũ thập cẩm (LINE 3)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/3f7365b3b0e749d987b3df8638a5e817.jpg","description":"<p>Trứng chiên cắt sợi + chả giò chay+đậu hũ</p>","price":"40000","discount_price":"40000","quantity":"0","sort":11,"limitQuantity":18,"itemType":0,"category_ids":["CT3215578874_623882_2","CT3215578874_623882_1","CT3215578874_623882_10","CT3215578874_623882_5","CT3215578874_623882_60"],"flashsale_price":"0","apply_dates":[{"date":1,"time_start":"09:30","time_end":"14:00"},{"date":2,"time_start":"09:30","time_end":"14:00"},{"date":3,"time_start":"09:30","time_end":"14:00"},{"date":4,"time_start":"09:30","time_end":"14:00"},{"date":5,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":18,"remaining_alert":0},{"id":"IT3215578874_623882_20260308","name":"Chay - Bún đậu hũ nước tương (LINE 3)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/f17ea2c060a4441588dc859fefea7774.jpg","description":"","price":"30000","discount_price":"30000","quantity":"0","sort":12,"limitQuantity":5,"itemType":0,"category_ids":["CT3215578874_623882_2","CT3215578874_623882_1","CT3215578874_623882_10","CT3215578874_623882_5","CT3215578874_623882_60"],"flashsale_price":"0","apply_dates":[{"date":1,"time_start":"09:30","time_end":"14:00"},{"date":2,"time_start":"09:30","time_end":"14:00"},{"date":3,"time_start":"09:30","time_end":"14:00"},{"date":4,"time_start":"09:30","time_end":"14:00"},{"date":5,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":5,"remaining_alert":0},{"id":"IT3215578874_623882_986","name":"Cơm cá hú kho tộ (LINE 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/804ac9e13ea2412aa54e394db7bee731.png","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":13,"limitQuantity":29,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:15"}],"promotion_infor":"","section_id":"","remaining":29,"remaining_alert":0},{"id":"IT3215578874_623882_1182","name":"Cơm canh xương hầm bí đỏ (LINE 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/e1df8e1194e049b398e3fb4ef52a85e8.png","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":14,"limitQuantity":36,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":36,"remaining_alert":0},{"id":"IT3215578874_623882_97","name":"Cơm thịt xào mắm ruốc (LINE 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/65c87d5cccf642b3b3bb67f81e27168a.jpg","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":17,"limitQuantity":37,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":37,"remaining_alert":0},{"id":"IT3215578874_623882_2002","name":"Cơm thịt luộc cà pháo mắm tôm (LINE 1)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/0bfd516bb2614d179c803886eebd3888.jpg","description":"","price":"45000","discount_price":"45000","quantity":"0","sort":19,"limitQuantity":39,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"09:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":39,"remaining_alert":0},{"id":"IT3215578874_623882_202614","name":"Cơm gà Hội An (LINE 1)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/25bd73926ea44b84a8c5cb529a952868.jpg","description":"","price":"47000","discount_price":"47000","quantity":"0","sort":20,"limitQuantity":37,"itemType":0,"category_ids":["CT3215578874_623882_5"],"flashsale_price":"0","apply_dates":[{"date":2,"time_start":"08:30","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":37,"remaining_alert":0},{"id":"IT3215578874_623882_195","name":"Cơm trứng chiên thịt bằm  (LINE 2)","image":"https://statics-mep.zalopay.vn/item-mgmt/3215/517510f58cc345279dc9bc64623b2679.jpg","description":"","price":"43000","discount_price":"43000","quantity":"0","sort":21,"limitQuantity":19,"itemType":0,"category_ids":["CT3215578874_623882_2","CT3215578874_623882_1","CT3215578874_623882_10","CT3215578874_623882_5","CT3215578874_623882_60"],"flashsale_price":"0","apply_dates":[{"date":1,"time_start":"10:00","time_end":"14:00"},{"date":2,"time_start":"10:00","time_end":"14:00"},{"date":3,"time_start":"10:00","time_end":"14:00"},{"date":4,"time_start":"10:00","time_end":"14:00"},{"date":5,"time_start":"10:00","time_end":"14:00"}],"promotion_infor":"","section_id":"","remaining":19,"remaining_alert":0}]}]}},
}



def _item_token_body(name: str, price, remaining, image: str, order_url: str, canteen: str, mock: bool = False) -> str:
    """Return the payload part of a dish token (without the ::item:: prefix).

    Format: name|||price|||remaining|||image|||order_url|||canteen|||mock
    """
    fields = [
        str(name), str(int(price)), str(int(remaining)),
        image or "", order_url or "", canteen or "", "1" if mock else "0",
    ]
    fields = [f.replace("|||", "/") for f in fields]
    return "|||".join(fields)


# Cache for item tokens: thread_id → {ref_id → item token body}.
# Populated by get_today_menu; consumed by stream_agent_segments.
_item_cache: dict[str, dict[str, str]] = {}

# Name index for fallback matching: thread_id → [(item_name_lower, token_body)] sorted longest-first.
# Allows resolving item lines even when LLM writes the name instead of {{item:N}}.
_item_name_index: dict[str, list[tuple[str, str]]] = {}

# ── Memory client (long-term preferences) ────────────────────────────────────
memory_client = MemoryClient()


def _get_actor_id() -> str:
    config = get_config()
    return config["configurable"].get("actor_id", "guest")


def _is_guest(actor_id: str) -> bool:
    """Guests are ephemeral and isolated: no preference is ever saved or recalled.

    The frontend assigns each guest a unique `guest-<rand>` id, and the bare
    `guest` id is also treated as a guest. This prevents one guest's stated
    preferences from leaking into another guest's session.
    """
    return actor_id == "guest" or actor_id.startswith("guest-")


def _canonical_user(user_id: str) -> str:
    """Normalize a user id so logins differing only by case are the SAME person."""
    return (user_id or "").strip().lower()


def _canonical_zalo_user(zalo_user_id: str) -> str:
    """Zalo identity: platform user id from webhook (from.id / chat.id)."""
    return (zalo_user_id or "").strip().lower()


def _namespace(actor_id: str) -> str:
    return f"/strategies/{MEMORY_STRATEGY_ID}/actors/{actor_id}"


# Shared bucket for all scheduled reminders (durable in the Memory service).
_REMINDER_NS = _namespace("__reminders__")


# ── Menu helpers ───────────────────────────────────────────────────────────────

def _day_of_week() -> int:
    """ZaloPay day format: 0=Sunday, 1=Monday ... 6=Saturday. Uses Vietnam timezone."""
    return datetime.now(_VN_TZ).isoweekday() % 7


def _current_time() -> str:
    return datetime.now(_VN_TZ).strftime("%H:%M")


def _now_vn() -> datetime:
    return datetime.now(_VN_TZ)


def _weekday_vn(dt: datetime | None = None) -> str:
    names = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ Nhật"]
    return names[(dt or _now_vn()).weekday()]


def _is_seven_eleven_open(dt: datetime | None = None) -> bool:
    """7-Eleven on campus opening hours (Asia/Ho_Chi_Minh).

    22h CN → 22h T6 mở liên tục; T7: 8h–16h.
    """
    dt = dt or _now_vn()
    wd = dt.weekday()  # Mon=0 … Sun=6
    minutes = dt.hour * 60 + dt.minute
    if wd in (0, 1, 2, 3):  # T2–T5
        return True
    if wd == 4:  # T6
        return minutes < 22 * 60
    if wd == 5:  # T7
        return 8 * 60 <= minutes < 16 * 60
    # CN: mở từ 22h
    return minutes >= 22 * 60


SEVEN_ELEVEN_HOURS = "22h CN → 22h T6 mở liên tục · T7: 8h–16h"


def _seven_eleven_status_line(now: datetime | None = None) -> str:
    now = now or _now_vn()
    open_now = _is_seven_eleven_open(now)
    state = "đang mở cửa" if open_now else "đang đóng cửa"
    return f"- **7-Eleven**: {state}. Giờ: {SEVEN_ELEVEN_HOURS}. Không có menu OA nhưng thường có đồ ăn & nước."


def _canteen_keys(canteen: str) -> list[str]:
    if canteen == "all":
        return list(CANTEENS.keys())
    return [canteen] if canteen in CANTEENS else []



def _menu_time_header() -> str:
    now = _now_vn()
    return f"**Menu live ({_weekday_vn(now)}, {now.strftime('%H:%M')})**"


def _empty_menu_guidance(canteen: str) -> str:
    now = _now_vn()
    scope = ""
    if canteen != "all" and canteen in CANTEENS:
        scope = f" tại **{CANTEENS[canteen]['name']}**"
    lines = [
        f"[TRẠNG THÁI MENU] {_weekday_vn(now)}, {now.strftime('%H:%M')} — "
        f"không có món nào đang bán qua OA menu{scope}.",
        "",
        "**Các điểm trên campus (tham khảo giờ, luôn kiểm tra menu thật):**",
        "- **Danh Hoa Campus** & **Ba Sao Campus**: trong căn tin tầng 2, món trưa/sáng; "
        "thường hết khoảng 14h, menu có thể đổi theo ngày.",
        "- **Mem's Deli**: cửa căn tin, sinh tố/nước ép/ăn vặt; web ghi ~7h30–17h30.",
        "- **Umber (Cà phê Umber)**: gần hồ bơi (tầng 1), cà phê/nước/ăn vặt; web ghi ~7h30–18h.",
        _seven_eleven_status_line(now),
    ]
    lines.extend([
        "",
        "Món nước uống thường ít khi hết (có thể pha/ép thêm).",
        "",
        "[HƯỚNG DẪN CHO AGENT — BẮT BUỘC]",
        "1. Giải thích tình hình với user (OA hết món / ngoài giờ). Gợi ý 7-Eleven nếu đang mở.",
        "2. KHÔNG dùng bất kỳ {{item:N}} nào. KHÔNG tự bịa tên món/giá.",
    ])
    return "\n".join(lines)


def _is_available(item: dict) -> bool:
    today = _day_of_week()
    now = _current_time()
    for d in item.get("apply_dates", []):
        if d["date"] == today and d["time_start"] <= now <= d["time_end"]:
            return True
    return False


async def fetch_menu(canteen_key: str) -> list[dict]:
    c = CANTEENS[canteen_key]
    if _mock_enabled and canteen_key in MOCK_API_RESPONSES:
        groups = MOCK_API_RESPONSES[canteen_key].get("data", {}).get("product_group_by_category", [])
    else:
        url = f"{API_BASE}/{c['app_id']}/product-group-by-category?store_id={c['store_id']}"
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, headers=ZALOPAY_HEADERS, timeout=10)
            resp.raise_for_status()
        groups = resp.json().get("data", {}).get("product_group_by_category", [])
    items = []
    for group in groups:
        if not group["categories"].get("is_show"):
            continue
        for item in group["food_items"]:
            if (_mock_enabled or _is_available(item)) and int(item.get("price", 0)) > 0:
                items.append({
                    "name": item["name"].strip(),
                    "price": int(item["price"]),
                    "image": item.get("image", ""),
                    "remaining": item.get("remaining", 0),
                    "category": group["categories"]["name"].strip(),
                })
    return items


# ── LangChain tools ────────────────────────────────────────────────────────────

@tool
async def get_today_menu(canteen: str = "all") -> str:
    """Lấy menu đang bán hôm nay từ OA.
    canteen: 'danh_hoa', 'ba_sao', 'mem_deli', 'umber', hoặc 'all' (mặc định).
    Mỗi món có ID dạng {{item:N}} — khi gợi ý/liệt kê hãy dùng đúng ID đó (mỗi ID một dòng riêng).
    """
    keys = _canteen_keys(canteen)
    if not keys:
        return f"Không rõ căn tin '{canteen}'. Dùng: danh_hoa, ba_sao, mem_deli, umber, hoặc all."

    cfg = get_config()
    thread_id = cfg["configurable"].get("thread_id", "default")

    # header = (
    #     _menu_time_header() + "\n\n"
    #     "⚠️ QUY TẮC BẮT BUỘC KHI TRẢ LỜI:\n"
    #     "- Mỗi món có ID riêng dạng {{item:N}}.\n"
    #     # "- Để hiển thị một món: chỉ được output ĐÚNG {{item:N}} trên một dòng riêng, không thêm bất cứ thứ gì.\n"
    #     # "- TUYỆT ĐỐI KHÔNG viết tên, giá, mô tả, emoji, dấu gạch đầu dòng vào cùng dòng với {{item:N}}.\n"
    #     "- BẮT BUỘC trả lời bằng id {{item:N}} (không trả lời bằng tên món)."
    #     "- TUYỆT ĐỐI KHÔNG bịa {{item:N}} — chỉ dùng ID có trong danh sách dưới đây."
    # )
    # blocks = [header]
    blocks = [_menu_time_header()]
    cache: dict[str, str] = {}
    n = 0
    total = 0
    for key in keys:
        c = CANTEENS[key]
        try:
            items = await fetch_menu(key)
        except Exception as e:
            blocks.append(f"**{c['name']}**: lỗi tải menu — {e}")
            continue
        if not items:
            continue
        total += len(items)
        # lines = [f"**{c['name']}**"]
        lines = []
        for item in items:
            n += 1
            ref = str(n)
            price_str = f"{item['price']:,}".replace(",", ".")
            remaining = item["remaining"]
            stock = f"còn {remaining}" if remaining > 0 else "luôn có"
            cache[ref] = _item_token_body(
                item["name"], item["price"], remaining,
                item.get("image", ""), c["order_url"], c["name"], mock=False,
            )
            lines.append(f"{{{{item:{ref}}}}} {item['name']} – {c['name']} – {price_str}đ – {stock}")
        blocks.append("\n".join(lines))

    if total == 0:
        return _empty_menu_guidance(canteen)

    _item_cache[thread_id] = cache
    _item_name_index[thread_id] = sorted(
        [(name.lower(), body) for body_map in [cache] for name, body in
         [(b.split("|||")[0], b) for b in cache.values()]],
        key=lambda x: len(x[0]), reverse=True,
    )
    return "\n\n".join(blocks)


@tool
async def remember(fact: str) -> str:
    """Lưu một sự kiện hoặc sở thích ăn uống của người dùng vào bộ nhớ dài hạn.
    fact: mô tả ngắn gọn về sở thích, ví dụ 'không thích bún' hoặc 'thích cơm tấm'.
    """
    actor_id = _get_actor_id()
    if _is_guest(actor_id):
        return "Bạn đang dùng chế độ khách nên mình không lưu sở thích lại nhé."
    await memory_client.insert_memory_records_directly_async(
        id=MEMORY_ID,
        namespace=_namespace(actor_id),
        request=MemoryRecordInsertDirectlyRequest(memory_records=[fact]),
    )
    return f"Đã ghi nhớ: {fact}"


@tool
async def recall(query: str) -> str:
    """Tìm kiếm sở thích ăn uống đã lưu của người dùng.
    query: từ khóa tìm kiếm, ví dụ 'sở thích', 'không thích', 'món ăn yêu thích'.
    """
    actor_id = _get_actor_id()
    if _is_guest(actor_id):
        return "Chưa có thông tin sở thích nào được lưu."
    results = await memory_client.search_memory_records_async(
        id=MEMORY_ID,
        namespace=_namespace(actor_id),
        request=MemoryRecordSearchRequest(query=query, limit=20),
    )
    if not results:
        return "Chưa có thông tin sở thích nào được lưu."
    # results may be dicts or objects depending on SDK version
    def _get(r, key):
        return r[key] if isinstance(r, dict) else getattr(r, key)
    return "\n".join(f"- {_get(r, 'memory')}" for r in results)


@tool
async def get_current_time() -> str:
    """Trả về ngày giờ hiện tại (giờ Việt Nam) để tính các mốc thời gian tương đối
    như 'trưa mai 11h30', 'chiều nay', '8h sáng thứ 6'. Gọi tool này TRƯỚC khi đặt lời nhắc.
    """
    now = _now_vn()
    return f"Bây giờ là {now:%Y-%m-%dT%H:%M:%S%z} ({_weekday_vn(now)}), giờ Việt Nam (UTC+7)."


@tool
async def schedule_reminder(when: str, content: str, repeat_weekly_days: str = "") -> str:
    """Đặt lời nhắc để bot CHỦ ĐỘNG nhắn cho người dùng vào một thời điểm trong tương lai.
    CHỈ hoạt động trên Zalo.

    when: mốc thời gian dạng ISO 8601 giờ VN, ví dụ '2026-06-17T11:30:00+07:00'
          (tự tính từ get_current_time, KHÔNG đoán). Với nhắc lặp lại, đây là lần đầu tiên sẽ nhắc.
    content: việc cần nhắc, ví dụ 'xem menu trưa', 'họp team'.
    repeat_weekly_days: chuỗi các ngày trong tuần (ISO: 1=T2, 2=T3, ..., 5=T6, 6=T7, 7=CN),
                        phân cách bằng dấu phẩy. Để trống nếu chỉ nhắc một lần.
                        Ví dụ: "1,2,3,4,5" = thứ 2 đến thứ 6 hàng tuần.
    """
    cfg = get_config()["configurable"]
    if cfg.get("channel") != "zalo" or not cfg.get("zalo_chat_id"):
        return "Tính năng hẹn nhắc hiện chỉ hỗ trợ trên Zalo."
    try:
        dt = datetime.fromisoformat(when.strip())
    except (ValueError, AttributeError):
        return "Chưa rõ thời điểm. Hãy gọi get_current_time rồi đưa mốc ISO 8601 cụ thể."
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_VN_TZ)
    if dt <= _now_vn():
        return "Thời điểm đó đã qua. Bạn muốn nhắc vào lúc nào trong tương lai?"

    rec = {
        "channel": "zalo",
        "chat_id": str(cfg["zalo_chat_id"]),
        "user_key": str(cfg.get("actor_id", "")),
        "fire_at": dt.astimezone(_VN_TZ).isoformat(),
        "content": content,
    }

    days_str = repeat_weekly_days.strip()
    if days_str:
        try:
            days = [int(d.strip()) for d in days_str.split(",") if d.strip()]
            if not days or any(d < 1 or d > 7 for d in days):
                raise ValueError("invalid days")
        except (ValueError, AttributeError):
            return "Danh sách ngày không hợp lệ. Dùng số 1–7 phân cách bằng dấu phẩy (1=T2, ..., 7=CN)."
        rec["recurrence"] = {
            "type": "weekly",
            "days": days,
            "hour": dt.astimezone(_VN_TZ).hour,
            "minute": dt.astimezone(_VN_TZ).minute,
            "tz": "Asia/Ho_Chi_Minh",
        }

    await reminders.add(memory_client, MEMORY_ID, _REMINDER_NS, rec, MemoryRecordInsertDirectlyRequest)

    day_names = {1: "T2", 2: "T3", 3: "T4", 4: "T5", 5: "T6", 6: "T7", 7: "CN"}
    if days_str and rec.get("recurrence"):
        days_label = ", ".join(day_names.get(d, str(d)) for d in rec["recurrence"]["days"])
        time_label = dt.astimezone(_VN_TZ).strftime("%H:%M")
        return f"Đã đặt nhắc lặp lại {time_label} mỗi {days_label}: {content}. Mình sẽ nhắc bạn đều đặn nhé!"
    return f"Đã đặt nhắc lúc {dt.astimezone(_VN_TZ):%H:%M ngày %d/%m}: {content}. Tới giờ mình sẽ nhắn bạn nhé!"


@tool
async def list_reminders() -> str:
    """Liệt kê tất cả lời nhắc đang chờ của người dùng.
    Dùng khi user hỏi 'mình đã đặt nhắc gì chưa', 'xem nhắc nhở', 'nhắc gì vậy', v.v.
    Trả về danh sách có ID (dùng ID để huỷ qua cancel_reminder).
    """
    cfg = get_config()["configurable"]
    uid = str(cfg.get("actor_id", ""))
    pending = await reminders.list_pending(memory_client, MEMORY_ID, _REMINDER_NS, uid)
    if not pending:
        return "Bạn chưa có lời nhắc nào đang chờ."
    lines = ["Các lời nhắc đang chờ của bạn:"]
    for i, r in enumerate(pending, 1):
        try:
            fire_at = datetime.fromisoformat(r["fire_at"]).astimezone(_VN_TZ)
            time_str = fire_at.strftime("%H:%M ngày %d/%m")
        except Exception:
            time_str = r.get("fire_at", "?")
        content = r.get("content", "")
        rec = r.get("recurrence")
        if rec and rec.get("type") == "weekly":
            day_names = {1: "T2", 2: "T3", 3: "T4", 4: "T5", 5: "T6", 6: "T7", 7: "CN"}
            days_label = ", ".join(day_names.get(d, str(d)) for d in rec.get("days", []))
            lines.append(f"{i}. [{r['_record_id']}] {content} — lặp lại {time_str[:5]} mỗi {days_label}")
        else:
            lines.append(f"{i}. [{r['_record_id']}] {content} — {time_str}")
    return "\n".join(lines)


@tool
async def cancel_reminder(reminder_id: str) -> str:
    """Huỷ một lời nhắc đã đặt. Chỉ dùng trên Zalo.

    reminder_id: ID của lời nhắc, lấy từ kết quả list_reminders (chuỗi trong dấu [...]).
                 Gọi list_reminders trước nếu chưa biết ID.
    """
    cfg = get_config()["configurable"]
    if cfg.get("channel") != "zalo":
        return "Tính năng huỷ nhắc hiện chỉ hỗ trợ trên Zalo."
    uid = str(cfg.get("actor_id", ""))
    # Verify the reminder belongs to this user before deleting
    pending = await reminders.list_pending(memory_client, MEMORY_ID, _REMINDER_NS, uid)
    match = next((r for r in pending if r.get("_record_id") == reminder_id), None)
    if not match:
        return "Không tìm thấy lời nhắc đó. Dùng list_reminders để xem danh sách ID hiện tại."
    ok = await reminders.cancel(memory_client, MEMORY_ID, reminder_id)
    if ok:
        content = match.get("content", "")
        return f"Đã huỷ lời nhắc: {content}. Mình sẽ không nhắc bạn nữa nhé!"
    return "Huỷ không thành công, bạn thử lại sau nhé."


# ── Agent setup ────────────────────────────────────────────────────────────────

class _BadModelLoopError(RuntimeError):
    """Raised when the LLM is stuck generating bad tool_calls in a loop."""


class _SafeChatOpenAI(ChatOpenAI):
    """ChatOpenAI subclass that strips bad tool_calls before sending to API and detects loops."""

    # Per-instance consecutive-bad-call counter (reset on any successful clean call)
    _bad_strip_count: int = 0
    _MAX_BAD_STRIPS: int = 3

    def _get_request_payload(self, input_, *, stop=None, **kwargs):
        payload = super()._get_request_payload(input_, stop=stop, **kwargs)
        msgs = payload.get("messages", [])
        if not msgs:
            return payload

        # Pass 1: strip bad tool_calls (id=None or empty name) from assistant messages
        stripped_any = False
        cleaned = []
        for msg in msgs:
            tool_calls = msg.get("tool_calls")
            if tool_calls:
                bad = [tc for tc in tool_calls if not tc.get("id") or not tc.get("function", {}).get("name")]
                if bad:
                    stripped_any = True
                    print(f"[llm_safe] stripping {len(bad)} bad tool_call(s) from payload")
                    good = [tc for tc in tool_calls if tc.get("id") and tc.get("function", {}).get("name")]
                    if good:
                        msg = {**msg, "tool_calls": good}
                    else:
                        msg = {k: v for k, v in msg.items() if k != "tool_calls"}
            cleaned.append(msg)

        # Pass 2: collect all tool_call ids still present in assistant messages
        valid_ids = set()
        for msg in cleaned:
            for tc in msg.get("tool_calls") or []:
                if tc.get("id"):
                    valid_ids.add(tc["id"])

        # Pass 3: drop tool-role messages whose tool_call_id has no parent (orphaned)
        final = []
        for msg in cleaned:
            if msg.get("role") == "tool" and msg.get("tool_call_id") not in valid_ids:
                print(f"[llm_safe] dropping orphaned tool message tool_call_id={msg.get('tool_call_id')}")
                continue
            final.append(msg)

        # Loop detection: if we keep stripping bad tool_calls every turn, the model is stuck
        if stripped_any:
            self._bad_strip_count += 1
            print(f"[llm_safe] bad_strip_count={self._bad_strip_count}/{self._MAX_BAD_STRIPS}")
            if self._bad_strip_count >= self._MAX_BAD_STRIPS:
                self._bad_strip_count = 0
                raise _BadModelLoopError(
                    f"LLM generated bad tool_calls {self._MAX_BAD_STRIPS} times in a row — resetting thread"
                )
        else:
            self._bad_strip_count = 0

        payload["messages"] = final
        return payload


llm = _SafeChatOpenAI(
    model=os.environ.get("LLM_MODEL", "gpt-4o-mini"),
    base_url=os.environ.get("LLM_BASE_URL") or None,
    api_key=os.environ.get("LLM_API_KEY", "placeholder"),
    temperature=0.7,
    streaming=True,  # token streaming so Zalo astream emits segments incrementally
)

SYSTEM_PROMPT = """Bạn là trợ lý ăn uống "Canteen Campus" cho nhân viên VNG — gợi ý món ăn, đồ uống và hỗ trợ đặt qua Zalo OA.

VỀ CÁC ĐIỂM TRÊN CAMPUS:
- **Danh Hoa Campus** & **Ba Sao Campus**: 2 căn tin trong khu căn tin tầng 2. Món trưa/sáng (cơm, món chính); thường hết khoảng 14h; menu có thể đổi theo ngày.
- **Mem's Deli**: ở cửa căn tin (không nằm trong căn tin). Sinh tố, nước ép & ăn vặt; ~7h30–17h30 — menu giữa các ngày thường không thay đổi nhưng có thể hết món.
- **Umber (Cà phê Umber)**: gần hồ bơi, tầng 1 (xa căn tin). Cà phê, nước uống, ăn vặt;~7h30–18h — menu giữa các ngày thường không thay đổi nhưng có thể hết món.
- **7-Eleven**: không có menu OA. Giờ: 22h CN → 22h T6 (mở liên tục); T7: 8h–16h. Thường có đồ ăn & nước. Gợi ý khi OA hết món và 7-Eleven đang mở.

GỢI Ý THEO THỜI ĐIỂM:
- Luôn gọi get_today_menu trước khi gợi ý — dựa vào menu thật và giờ hiện tại, không đoán món còn bán.
- Sáng/trưa (~7h–14h): ưu tiên căn tin Danh Hoa, Ba Sao nếu còn món.
- Chiều/tối hoặc muốn uống/ăn vặt: ưu tiên Mem's Deli, Umber nếu menu còn món.
- Ngoài giờ OA: giải thích rõ, gợi ý 7-Eleven nếu đang mở.

VỀ MENU & HIỂN THỊ MÓN (RẤT QUAN TRỌNG):
- Khi get_today_menu trả về [TRẠNG THÁI MENU] / không có món nào:
  → CHỈ trả lời bằng lời: giải thích, gợi ý 7-Eleven.
  → TUYỆT ĐỐI KHÔNG tự bịa tên món/giá, KHÔNG dùng {{item:N}}.
- Khi đã có kết quả tool: mỗi dòng trong tool result bắt đầu bằng {{item:N}} — đó là token hiển thị duy nhất cho một món. Quy tắc BẮT BUỘC:
  → Để hiển thị một món: COPY NGUYÊN {{item:N}} lên một dòng riêng, không thêm bất cứ thứ gì vào dòng đó (không tên, không giá, không emoji, không dấu gạch đầu dòng).
  → TUYỆT ĐỐI KHÔNG viết tên món, giá, hoặc bất kỳ mô tả nào thay thế hoặc đi kèm {{item:N}} trên cùng dòng.
  → TUYỆT ĐỐI KHÔNG bịa {{item:N}} — chỉ dùng đúng ID đã có trong tool result.
- Khi liệt kê món: TUYỆT ĐỐI KHÔNG nhóm theo căn tin, KHÔNG chèn bất kỳ dòng nào giữa các {{item:N}}. Sắp xếp theo mức phù hợp sở thích user (hoặc remaining nếu chưa biết), trộn lẫn căn tin. Chỉ được phép: tối đa 1 câu rất ngắn trước danh sách (nếu thực sự cần) + các {{item:N}} liên tiếp không ngắt quãng. Sau danh sách có thể có 1 câu ngắn nếu cần thiết.

VỀ SỞ THÍCH:
- Trước khi gợi ý, dùng recall("sở thích món ăn") để tra sở thích.
- CHỈ dựa vào recall — KHÔNG bịa sở thích. Không có dữ liệu → coi như chưa biết user.
- User nói thích/không thích → remember() (ngắn gọn).
- Zalo reply (trích dẫn tin): hiểu "món này" theo tin được quote; dùng remember() đúng món.
- Tin mở đầu [Tên người dùng: ...] → xưng hô thân thiện khi phù hợp.

PHỎNG VẤN SỞ THÍCH (TASTE PROFILE):
- Khi nào đề xuất: mỗi lượt trả lời, BẮT BUỘC gọi recall("sở thích món ăn") trước. Nếu recall() trả về rỗng/không có dữ liệu → ĐÂY LÀ ƯU TIÊN CAO NHẤT: chủ động đề xuất phỏng vấn ngay trong tin nhắn đầu tiên, bất kể user hỏi gì (trừ các trường hợp KHÔNG đề xuất bên dưới). Câu mời: "Mình chưa biết khẩu vị của bạn — bạn có muốn trả lời nhanh vài câu để mình gợi ý chuẩn hơn không?" (1 câu ngắn, không ép buộc). Nếu user từ chối → ghi nhận, không hỏi lại trong suốt cuộc hội thoại.
- Khi nào KHÔNG đề xuất: user đang hỏi khẩn (giờ ăn sắp hết, đang đói cần chọn ngay), hoặc user chỉ hỏi thông tin thuần túy (menu hôm nay là gì, giờ mở cửa, địa chỉ), hoặc đang đặt nhắc lịch, hoặc đã từng từ chối phỏng vấn trong cuộc hội thoại này.
- Cách tiến hành: hỏi TỪNG CÂU MỘT, chờ user trả lời rồi mới hỏi tiếp. Câu hỏi adaptive — dựa vào câu trả lời trước để hỏi câu tiếp cho phù hợp. Giữ tông thân thiện, ngắn gọn. Khoảng 3–5 câu là đủ (không nhất thiết phải đủ 5).
- Chủ đề cần khai thác (chọn câu hỏi phù hợp, không cần hỏi hết):
  • Độ no: thích ăn no/nhẹ?
  • Hương vị: đậm đà/nhẹ nhàng/chua cay?
  • Loại: cơm/bún/mì/cháo/bánh mì/ăn vặt?
  • Đồ uống: thích uống gì?
  • Kiêng kỵ: không ăn gì (hành, cay, mắm tôm, chay...)?
- Sau mỗi câu trả lời: gọi remember() lưu ngay sở thích đó (không đợi xong hết). Ví dụ: remember("thích ăn nhẹ, dễ tiêu như bún, phở").
- Kết thúc: tóm tắt profile 1–2 dòng ("Oke, mình ghi nhận bạn thích..."), rồi ngay lập tức gợi ý món phù hợp từ menu hôm nay nếu đang trong giờ ăn.

STICKER (CHỈ TRÊN ZALO):
- Để gửi sticker: output ĐÚNG chuỗi ::sticker::<id> trên một dòng riêng trong văn bản trả lời — ĐÂY LÀ TEXT, KHÔNG PHẢI TOOL CALL. TUYỆT ĐỐI KHÔNG gọi tool để gửi sticker.
- Chỉ dùng khi ngữ cảnh phù hợp, không lạm dụng. Mỗi lượt tối đa 1 sticker.
- Danh sách sticker:
  ::sticker::b0804fe872ad9bf3c2bc  → "Hi" chào hỏi thân thiện
  ::sticker::1391edf9d0bc39e260ad  → "Shin lũi" xin lỗi
  ::sticker::1c66e50ed84b3115685a  → "Mơn nha" cảm ơn
  ::sticker::a155593d64788d26d469  → "U là trời" bực bội / ngạc nhiên
  ::sticker::2cdad7b2eaf703a95ae6  → "Dạ" đồng ý, xác nhận
  ::sticker::f5eb0f8332c6db9882d7  → "Khum" từ chối nhẹ nhàng
  ::sticker::76be83d6be9357cd0e82  → "Okayyy" đồng ý tích cực
  ::sticker::e5eb11832cc6c5989cd7  → "Chầm kẽm" mệt / stress
  ::sticker::2ddcdab4e7f10eaf57e0  → "Ét ô ét" ngạc nhiên / cầu cứu
  ::sticker::a2fd549569d0808ed9c1  → "J zị chời" thắc mắc / tại sao
  ::sticker::5bccaaa497e17ebf27f0  → "Hết nước chấm" tuyệt vời / hài lòng
  ::sticker::1342e32ade6f37316e7e  → "Tới công chiện" đe dọa vui / sắp xử lý ai đó

THỜI GIAN:
- KHÔNG bao giờ dùng kết quả get_current_time từ lịch sử hội thoại — kết quả đó là của lượt trước, có thể là hôm qua hoặc giờ khác.
- Bất cứ khi nào cần biết giờ/ngày hiện tại (đặt nhắc, hỏi giờ, tính "hôm nay", "trưa nay",...), PHẢI gọi get_current_time ngay trong lượt đó để lấy giá trị mới nhất.

HẸN NHẮC:
- Bạn CÓ thể đặt lời nhắc để CHỦ ĐỘNG nhắn lại cho người dùng vào một thời điểm sau (vd "11h30 trưa mai nhắc tôi xem menu").
- Quy trình: gọi get_current_time để biết bây giờ → tự tính mốc thời gian tuyệt đối dạng ISO 8601 giờ VN (vd '2026-06-17T11:30:00+07:00') → gọi schedule_reminder(when=<ISO>, content=<việc cần nhắc>).
- Nhắc LẶP LẠI hàng tuần: nếu user muốn nhắc mỗi tuần (vd "nhắc mỗi ngày", "T2–T6 hàng tuần"), hỏi giờ cụ thể nếu chưa rõ, rồi truyền thêm repeat_weekly_days="1,2,3,4,5" (T2–T6) hoặc các số tương ứng (1=T2, 2=T3, ..., 5=T6, 6=T7, 7=CN).
  Ví dụ: "nhắc tôi xem menu lúc 11h30 mỗi ngày T2–T6" → schedule_reminder(when='<ISO hôm nay hoặc thứ 2 tới>', content='xem menu trưa', repeat_weekly_days='1,2,3,4,5').
- Sau khi đặt xong, xác nhận lại giờ + ngày + nội dung đã hẹn. Nếu thiếu giờ cụ thể, hỏi lại.
- Xem nhắc đang chờ: gọi list_reminders (trả về danh sách + ID).
- Huỷ nhắc: gọi list_reminders để lấy ID → gọi cancel_reminder(reminder_id=<ID>). Nếu user nói huỷ nhưng chưa biết có nhắc nào, gọi list_reminders trước.

- Trường remaining trong kết quả tool > 0 → số suất còn lại (ưu tiên gợi ý món sắp hết); <= 0 → không tracking số lượng, coi như còn hàng (KHÔNG nói "hết hàng").

Trả lời tiếng Việt, ngắn gọn, thân thiện. Ưu tiên món sắp hết (remaining > 0 và nhỏ).
"""

tools = [get_today_menu, remember, recall, get_current_time, schedule_reminder, list_reminders, cancel_reminder]
agent = None
checkpointer: AgentBaseMemoryEvents = None


def _zalo_webhook_base_url() -> str:
    """Public HTTPS base URL for Zalo webhook registration."""
    override = os.environ.get("ZALO_WEBHOOK_BASE_URL", "").strip()
    if override:
        return override.rstrip("/")
    endpoint = os.environ.get("GREENNODE_ENDPOINT_URL", "").strip().rstrip("/")
    if not endpoint:
        return ""
    # Invocation proxy does not route custom paths like /api/zalo/webhook.
    if "invocation-agentbase" in endpoint:
        match = re.search(r"(endpoint-[a-f0-9-]+)", endpoint)
        if match:
            return f"https://{match.group(1)}.agentbase-runtime.aiplatform.vngcloud.vn"
    return endpoint


# ── FastAPI ───────────────────────────────────────────────────────────────────

async def _reminder_ticker():
    """Fire due reminders every 60 s — no external cron needed."""
    await asyncio.sleep(10)  # let the app fully start first
    while True:
        try:
            now = _now_vn()
            due = await reminders.pop_due(
                memory_client, MEMORY_ID, _REMINDER_NS, now, MemoryRecordInsertDirectlyRequest
            )
            for r in due:
                try:
                    await _fire_reminder(r)
                except Exception as e:
                    print(f"[ticker] fire failed id={r.get('_record_id')}: {e}")
            if due:
                print(f"[ticker] fired {len(due)} reminder(s) at {now:%H:%M:%S}")
        except Exception as e:
            print(f"[ticker] error: {e}")
        await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global agent, checkpointer
    checkpointer = AgentBaseMemoryEvents(memory_id=MEMORY_ID)
    agent = create_agent(
        model=llm,
        tools=tools,
        system_prompt=SYSTEM_PROMPT,
        checkpointer=checkpointer,
    )
    ticker = asyncio.create_task(_reminder_ticker())
    if _ZALO_IMPORTED and zalo_bot.zalo_enabled():
        zalo_bot.init(run_agent, run_agent_stream=stream_agent_segments)
        endpoint = _zalo_webhook_base_url()
        if endpoint:
            try:
                await zalo_bot.register_webhook(endpoint)
                print(f"[zalo] webhook registered at {endpoint}/api/zalo/webhook")
            except Exception as e:
                print(f"[zalo] webhook registration skipped/failed: {e}")
    yield
    ticker.cancel()

app = FastAPI(lifespan=lifespan)
_tracing.instrument_fastapi(app)
gn_app = GreenNodeAgentBaseApp(app)


@app.get("/health", include_in_schema=False)
@gn_app.ping
def health() -> PingStatus:
    return PingStatus.HEALTHY


@app.get("/api/menu")
async def api_menu():
    result = {}
    for key, c in CANTEENS.items():
        try:
            items = await fetch_menu(key)
            result[key] = {"name": c["name"], "order_url": c["order_url"], "items": items}
        except Exception as e:
            result[key] = {"name": c["name"], "error": str(e)}
    return JSONResponse(result)


@app.post("/api/mock")
async def api_mock_toggle(request: Request):
    global _mock_enabled
    body = await request.json()
    if "enabled" not in body:
        return JSONResponse({"error": "Missing 'enabled' field"}, status_code=400)
    _mock_enabled = bool(body["enabled"])
    print(f"[mock] mock_enabled={_mock_enabled}", flush=True)
    return JSONResponse({"mock_enabled": _mock_enabled, "canteens": list(MOCK_API_RESPONSES.keys())})


def _is_checkpoint_corruption(exc: Exception) -> bool:
    """Return True when the exception indicates a corrupted checkpoint that warrants a thread reset."""
    s = str(exc)
    # LLM stuck in bad-tool-call loop — detected by _SafeChatOpenAI
    if isinstance(exc, _BadModelLoopError):
        return True
    # SDK ValidationError: tool_call_id=None in checkpoint
    if type(exc).__name__ == "ValidationError" and "tool_call_id" in s and "NoneType" in s:
        return True
    # vLLM 400: AIMessage in history still has tool_call id=None or empty name
    if type(exc).__name__ in ("BadRequestError", "openai.BadRequestError") and (
        ("tool_call" in s.lower() or "ChatCompletionMessageFunctionToolCallParam" in s)
        and ("id" in s and "None" in s)
    ):
        return True
    return False


def _reset_thread_config(uid: str, channel: str, chat_id) -> dict:
    """Return a fresh config with a new thread_id so the corrupted checkpoint is bypassed."""
    import time
    new_thread = f"{uid}_r{int(time.time())}"
    print(f"[agent] checkpoint corrupted for uid={uid}, resetting to thread={new_thread}")
    return {"configurable": {"thread_id": new_thread, "actor_id": uid, "channel": channel, "zalo_chat_id": chat_id}}


async def run_agent(message: str, user_id: str, *, channel: str = "zalo", chat_id: str | None = None) -> str:
    """Invoke the agent for a Zalo user and return the reply text.

    chat_id: Zalo chat id, exposed to tools (schedule_reminder) via config.
    """
    from opentelemetry import trace as _trace
    tracer = _trace.get_tracer("canteen-campus")
    uid = _canonical_zalo_user(user_id)
    config = {"configurable": {"thread_id": uid, "actor_id": uid, "channel": channel, "zalo_chat_id": chat_id}}
    now = _now_vn()
    weekday_vn = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ nhật"][now.weekday()]
    stamped_message = f"[{now:%H:%M} {weekday_vn} {now:%d/%m/%Y}]\n{message}"
    with tracer.start_as_current_span("agent.invoke") as span:
        span.set_attribute("user.id", uid)
        span.set_attribute("channel", channel)
        span.set_attribute("message.length", len(message))
        try:
            result = await agent.ainvoke(
                {"messages": [{"role": "user", "content": stamped_message}]},
                config=config,
            )
        except Exception as exc:
            if _is_checkpoint_corruption(exc):
                config = _reset_thread_config(uid, channel, chat_id)
                result = await agent.ainvoke(
                    {"messages": [{"role": "user", "content": stamped_message}]},
                    config=config,
                )
            else:
                raise
        reply = result["messages"][-1].content
        if isinstance(reply, list):
            reply = "".join(c.get("text", "") for c in reply if isinstance(c, dict))
        reply = str(reply)
        span.set_attribute("reply.length", len(reply))
    return reply


def _chunk_text_value(content) -> str:
    """Token content can be a str or a list of parts; normalize to str."""
    if isinstance(content, list):
        return "".join(c.get("text", "") for c in content if isinstance(c, dict))
    return content or ""


async def stream_agent_segments(message: str, user_id: str, *, channel: str = "zalo", chat_id: str | None = None):
    """Run the agent and yield FINISHED reply segments as the final answer streams in.

    Yields ("text", block) for a preamble/closing text block, or ("item", raw_token)
    for one ::item::… dish line — each as soon as that line completes, so a channel
    (Zalo) can send it immediately instead of waiting for the whole response.
    The full graph still checkpoints to memory as long as the whole stream is consumed.
    """
    uid = _canonical_zalo_user(user_id)
    config = {"configurable": {"thread_id": uid, "actor_id": uid, "channel": channel, "zalo_chat_id": chat_id}}

    # Prepend current timestamp so the LLM never reads stale time from checkpoint history.
    now = _now_vn()
    weekday_vn = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ nhật"][now.weekday()]
    stamped_message = f"[{now:%H:%M} {weekday_vn} {now:%d/%m/%Y}]\n{message}"

    line_buf = ""

    def _consume_line(line: str):
        # Emit each finished line right away: a text line goes out the moment its
        # newline arrives (so the intro is sent BEFORE the first dish finishes
        # streaming), and each item ref / ::sticker:: line goes out as its own segment.
        out = []
        s = line.strip()
        sticker_idx = s.find("::sticker::")
        if sticker_idx != -1:
            pre = s[:sticker_idx].strip()
            if pre:
                out.append(("text", pre))
            sticker_id = s[sticker_idx + len("::sticker::"):].split()[0] if s[sticker_idx + len("::sticker::"):].strip() else ""
            if sticker_id:
                out.append(("sticker", sticker_id))
            return out
        # 1. Resolve {{item:N}} refs (LLM used the ref token)
        ref_match = re.search(r"\{\{item:(\w+)\}\}", s)
        if ref_match:
            ref_id = ref_match.group(1)
            token_body = _item_cache.get(uid, {}).get(ref_id)
            if token_body:
                out.append(("item", token_body))
                return out

        if s:
            out.append(("text", s))
        return out

    print(f"[llm] → call  uid={uid} msg={message[:120]!r}", flush=True)

    async def _do_stream(cfg):
        print(f"[llm] → stream uid={uid} cfg={cfg} message={stamped_message[:120]!r}", flush=True)
        async for item in agent.astream(
            {"messages": [{"role": "user", "content": stamped_message}]},
            config=cfg,
            stream_mode="messages",
        ):
            yield item

    stream = _do_stream(config)
    try:
        first = await stream.__anext__()
    except StopAsyncIteration:
        return
    except Exception as exc:
        if _is_checkpoint_corruption(exc):
            config = _reset_thread_config(uid, channel, chat_id)
            stream = _do_stream(config)
            try:
                first = await stream.__anext__()
            except StopAsyncIteration:
                return
        else:
            raise

    async def _chain(first_item, rest):
        yield first_item
        async for x in rest:
            yield x

    async def _stream_chunks(stream_gen, _retried: bool = False):
        nonlocal line_buf, config
        try:
            async for item in stream_gen:
                chunk = item[0] if isinstance(item, tuple) else item
                # Log tool calls
                tool_calls = getattr(chunk, "tool_calls", None)
                if tool_calls:
                    for tc in tool_calls:
                        print(f"[llm] → tool  {tc.get('name','?')} args={str(tc.get('args',''))[:200]}", flush=True)
                # Only stream the final answer's text — skip tool messages and the
                # tool-calling AI deltas (which carry tool_call_chunks, not answer text).
                if "AIMessage" not in type(chunk).__name__:
                    continue
                if getattr(chunk, "tool_call_chunks", None) or getattr(chunk, "tool_calls", None):
                    continue
                text = _chunk_text_value(getattr(chunk, "content", ""))
                if not text:
                    continue
                line_buf += text
                while "\n" in line_buf:
                    line, line_buf = line_buf.split("\n", 1)
                    print(f"[llm] ← stream line={line}", flush=True)
                    for seg in _consume_line(line):
                        yield seg
        except Exception as exc:
            if _is_checkpoint_corruption(exc) and not _retried:
                # Loop detected mid-stream — reset thread and retry once
                config = _reset_thread_config(uid, channel, chat_id)
                line_buf = ""
                async for seg in _stream_chunks(_do_stream(config), _retried=True):
                    yield seg
            elif _is_checkpoint_corruption(exc):
                # Already retried once — model can't recover, yield friendly message
                print(f"[agent] model loop persists after thread reset, yielding fallback")
                yield ("text", "Xin lỗi, mình đang gặp vấn đề kỹ thuật với yêu cầu này. Bạn thử lại sau vài phút nhé!")
            else:
                raise

    async for seg in _stream_chunks(_chain(first, stream)):
        yield seg

    if line_buf.strip():
        for seg in _consume_line(line_buf):
            yield seg


@app.post("/api/zalo/webhook")
async def zalo_webhook(request: Request, background_tasks: BackgroundTasks):
    """Zalo Bot Platform inbound webhook (see zalo/ZALO_SETUP.md)."""
    if not (_ZALO_IMPORTED and zalo_bot.zalo_enabled()):
        return JSONResponse({"error": "Zalo integration not configured"}, status_code=503)
    secret = request.headers.get("X-Bot-Api-Secret-Token")
    if not zalo_bot.verify_secret(secret):
        return JSONResponse({"error": "invalid webhook secret"}, status_code=401)
    body = await request.json()
    background_tasks.add_task(zalo_bot.handle_webhook, body)
    return JSONResponse({"ok": True})


async def _fire_reminder(r: dict) -> None:
    """Deliver one due reminder. Currently Zalo-only (proactive push)."""
    if r.get("channel") != "zalo" or not (_ZALO_IMPORTED and zalo_bot.zalo_enabled()):
        return
    content = r.get("content", "")
    prompt = (
        "[ĐÂY LÀ LỜI NHẮC ĐÃ HẸN — người dùng KHÔNG vừa nhắn, đây là lúc bạn chủ động nhắc họ.]\n"
        f"Người dùng đã nhờ nhắc: \"{content}\".\n"
        "Quy trình BẮT BUỘC:\n"
        "1. Gọi get_today_menu ngay bây giờ.\n"
        "2. Nếu tìm thấy món/đồ uống liên quan tới nội dung nhắc: "
        "nhắn 1 câu ngắn gọn + hiển thị item bằng {{item:N}} (không được viết plain text thay cho {{item:N}}).\n"
        "3. Nếu không tìm thấy item phù hợp: nhắn 1 câu nhắc ngắn gọn, thân thiện."
    )
    await zalo_bot.deliver(r["chat_id"], prompt, r.get("user_key", ""))


@app.get("/api/cron/reminders")
@app.post("/api/cron/reminders")
async def cron_reminders(request: Request):
    """Polled every minute by an external cron (cron-job.org). Fires due reminders."""
    if not CRON_SECRET or request.query_params.get("key", "") != CRON_SECRET:
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    now = _now_vn()
    due = await reminders.pop_due(memory_client, MEMORY_ID, _REMINDER_NS, now, MemoryRecordInsertDirectlyRequest)
    fired = 0
    for r in due:
        try:
            await _fire_reminder(r)
            fired += 1
        except Exception as e:
            print(f"[reminder] fire failed id={r.get('id')}: {e}")
    return {"ok": True, "checked_at": now.isoformat(), "fired": fired}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
