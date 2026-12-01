# Firebase Device Monitor Bot

Telegram bot to monitor online devices across multiple Firebase RTDB sources.

## Deploy on Render

1. Push this folder to a GitHub repo
2. Create a new **Web Service** on Render
3. Set **Start Command**: `python main.py`
4. Set **Environment Variables**:
   - `BOT_TOKEN` — your Telegram bot token (from @BotFather)
   - `ADMIN_ID` — your Telegram numeric user ID (get it from @userinfobot)
5. Deploy — health check hits `/health` automatically

## Local Run

```bash
pip install -r requirements.txt
export BOT_TOKEN=your_token
export ADMIN_ID=your_id
python main.py
```

## Features

- 📡 **Online Devices** — scans all Firebases, shows only active/online devices
- 📱 **Device Detail** — full info: brand, model, IMEI, IP, SIM, battery, location, all metadata
- 💬 **Messages** — paginated message viewer per device (sender + timestamp + body)
- ➕ **Add Firebase** — paste a RTDB URL
- 📄 **Bulk Add** — upload a .txt (one URL per line)
- 🗑 **Remove Dead** — one-click remove Firebases with 0 online devices from last scan
- ❌ **Remove** — remove individual Firebase sources
- 🔒 **Admin-only** — only ADMIN_ID can interact with the bot
