# Canteen Campus Assistant

**Canteen Campus Assistant** — the assistant that aggregates the menu, recommends dishes to your taste, and reminds you to order every lunchtime at VNG Campus.

---

## The Problem

Every lunch at VNG, ordering food is a small "challenge": to see all the options, employees have to open each restaurant's Zalo OA one by one — Danh Hoa, Ba Sao, Mem's Deli, Umber — and switch back and forth to compare. Run late in a meeting and your favorite dish is already sold out. And every time, you have to mentally "filter out" the long list of dishes you don't eat.

## The Solution

Canteen Campus wipes away that hassle: an AI agent you chat with 1:1 inside Zalo, built for VNG employees. Just ask once, and the agent pulls the live menus of every restaurant into a single chat — each dish a card with photo, price, portions left, and a direct order link.

It also truly knows you: say once "I like chicken rice, no shrimp paste," and the agent remembers it long-term, next time automatically prioritizing your favorites and quietly hiding dishes on your "black list"; new users just answer a few quick questions and the agent gets their taste.

And it proactively looks out for you — set a reminder (one-off or repeating daily), and when the time comes it pulls the menu itself and suggests dishes to your taste, so you never miss a meal even mid-meeting.

This is not a demo on paper: Canteen Campus is already deployed and running live on VNG AgentBase + Zalo. Scan the QR code or tap the link below to chat with it right now — what used to mean browsing multiple OAs every lunch is now just one chat.

---

## Features

- **Unified menu** — pulls live menus from all VNG Campus canteens (Danh Hoa, Ba Sao, Mem's Deli, Umber) in one chat
- **Taste memory** — remembers your preferences and black list long-term across sessions
- **Smart recommendations** — filters and ranks dishes based on your personal taste profile
- **Reminders** — set one-off or daily lunch reminders; the agent proactively fetches the menu and suggests dishes at your chosen time
- **Direct order links** — each dish card includes a ZaloPay order link, photo, price, and remaining portions
- **Zalo native** — runs entirely inside Zalo as a 1:1 chat with the OA

---

## Models Used

| Purpose | Model |
|---------|-------|
| Chat & reasoning | `minimax/minimax-m2.5` |
| Image understanding | `minimax/minimax-m2.5` |
| Long-term memory extraction | Auto-triggered by AgentBase Memory Service |

All models are served via [GreenNode AI Platform](https://aiplatform.console.vngcloud.vn) (OpenAI-compatible endpoint).

---

## Architecture

```
Zalo OA  ←→  FastAPI webhook (zalo_bot.py)
                    ↓
             LangGraph agent (main.py)
                    ↓
        ┌───────────┼───────────┐
        ↓           ↓           ↓
  ZaloPay API   AgentBase    Reminder
  (live menus)   Memory      Scheduler
                (preferences) (/api/cron)
```

- **Runtime**: [GreenNode AgentBase](https://aiplatform.console.vngcloud.vn/agent-runtime) (auto-scales to 0 when idle)
- **Memory**: AgentBase Memory Service (short-term conversation + long-term preference extraction)
- **Reminders**: External 1-minute cron hits `/api/cron/reminders` — no in-process timer needed

---

## Getting Started

### Prerequisites

- Python 3.11+
- A Zalo OA with webhook configured (see [ZALO_SETUP.md](ZALO_SETUP.md))
- GreenNode AgentBase account (for Memory Service)
- LLM API key (GreenNode AI Platform recommended)

### Local Setup

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Fill in your credentials in .env

python main.py
```

### Deploy to AgentBase

```bash
# Build and push Docker image
docker build --platform linux/amd64 -t <your-registry>/canteen-campus:latest .
docker push <your-registry>/canteen-campus:latest

# Create or update runtime via AgentBase Console
# https://aiplatform.console.vngcloud.vn/agent-runtime
```

See [ZALO_SETUP.md](ZALO_SETUP.md) for Zalo OA webhook configuration.

---

## Environment Variables

Copy `.env.example` to `.env` and fill in the values:

| Variable | Description |
|----------|-------------|
| `LLM_API_KEY` | API key for the LLM provider |
| `LLM_BASE_URL` | OpenAI-compatible base URL |
| `LLM_MODEL` | Chat model ID |
| `LLM_VISION_MODEL` | Vision model ID (optional, falls back to `LLM_MODEL`) |
| `AGENTBASE_MEMORY_ID` | AgentBase Memory instance ID |
| `MEMORY_STRATEGY_ID` | Long-term memory strategy ID |
| `ZALO_BOT_TOKEN` | Zalo OA bot token |
| `ZALO_DM_POLICY` | `open` or `allowlist` |
| `CRON_SECRET` | Secret key for the `/api/cron/reminders` endpoint |

> When deployed on AgentBase Runtime, `GREENNODE_CLIENT_ID` and `GREENNODE_CLIENT_SECRET` are injected automatically — do not set these manually.

---

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/zalo` | Zalo OA webhook receiver |
| `GET` | `/api/menu` | Fetch live menu (for debugging) |
| `POST` | `/api/mock` | Toggle mock menu data `{"enabled": true/false}` |
| `GET` | `/api/cron/reminders` | Trigger reminder delivery (called by external cron) |
| `GET` | `/health` | Health check |
