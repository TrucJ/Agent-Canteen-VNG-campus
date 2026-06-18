FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Fix SDK bug: patch_orphan_tool_calls crashes when tool_call id=None
RUN python3 - <<'PYEOF'
import re, sys
path = "/usr/local/lib/python3.11/site-packages/greennode_agent_bridge/langgraph/memory/helpers.py"
with open(path) as f:
    src = f.read()

old = "                if corresponding_tool_msg is None:"
new = "                if corresponding_tool_msg is None and tc_id is not None:"

if old not in src:
    print("WARNING: patch target not found — SDK may have changed", file=sys.stderr)
    sys.exit(0)

# Also strip tool_calls with id=None from AIMessage before the loop
old2 = "    patched_messages = []\n\n    for i, msg in enumerate(messages):"
new2 = (
    "    patched_messages = []\n\n"
    "    # Strip tool_calls with id=None — LLM APIs reject them\n"
    "    cleaned = []\n"
    "    for msg in messages:\n"
    "        if isinstance(msg, AIMessage) and msg.tool_calls:\n"
    "            valid = [tc for tc in msg.tool_calls if tc.get('id') is not None]\n"
    "            if len(valid) < len(msg.tool_calls):\n"
    "                logger.warning(f'Stripping {len(msg.tool_calls)-len(valid)} tool_call(s) with id=None')\n"
    "                msg = AIMessage(content=msg.content, tool_calls=valid, id=msg.id)\n"
    "        cleaned.append(msg)\n"
    "    messages = cleaned\n\n"
    "    for i, msg in enumerate(messages):"
)

src = src.replace(old, new)
src = src.replace(old2, new2)
with open(path, "w") as f:
    f.write(src)
print("SDK patch applied OK")
PYEOF

COPY . .

EXPOSE 8080

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
