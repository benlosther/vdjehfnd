# Firebase Device Monitor Bot v2

## Deploy on Render

1. Push this folder to GitHub
2. New **Web Service** on Render
3. Start Command: `python main.py`
4. Environment Variables:
   - `BOT_TOKEN` = your bot token
   - `ADMIN_ID`  = your Telegram user ID
5. **Add a Persistent Disk** in Render dashboard:
   - Mount Path: `/data`
   - Size: 1 GB (free tier allows this)
   - This keeps fb_sources.json + scan_results.json alive across restarts

## Features
- 📡 Online Devices — paginated 5 per page
- 📱 Device detail — full info + messages
- ✅ Check — total/active/offline count globally
- ➕ Add / 📄 Bulk Add Firebase sources
- 🗑 Remove Dead — 0-online Firebases
- 🔁 Remove Duplicates — one click
- 👥 Auth Users — admin adds users by @username
- 💾 Persistent storage — survives Render restarts
