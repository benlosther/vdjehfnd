"""
Firebase Device Monitor Bot v3
===============================
• RAM-safe: scan results saved to disk per-firebase, not held in memory
• Messages fetched on-demand when user taps device (not stored in RAM)
• Persistent disk: /data (Render) or cwd fallback
• 5-per-page online device list
• Auth users by @username
• Remove Dead + Remove Duplicates
• Check = global counts
"""

import os, re, json, time, asyncio, logging, traceback, hashlib
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from aiohttp import web as _web
from aiogram import Bot, Dispatcher, F, types
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

# ── CONFIG ────────────────────────────────────────────────────────────────────
BOT_TOKEN = os.getenv("BOT_TOKEN", "9064462182:AAE5_8HDX-zKAN_Ne4snzmcZ5EF4AOF4aYk")
ADMIN_ID  = int(os.getenv("ADMIN_ID", "8693300983"))

_DATA_DIR    = "/data" if os.path.isdir("/data") else "."
_SCAN_DIR    = os.path.join(_DATA_DIR, "scans")   # one json per firebase
FB_LIST_FILE = os.path.join(_DATA_DIR, "fb_sources.json")
AUTH_FILE    = os.path.join(_DATA_DIR, "auth_users.json")
INDEX_FILE   = os.path.join(_DATA_DIR, "dev_index.json")  # [{fb_url,cid,name,phones}]

os.makedirs(_SCAN_DIR, exist_ok=True)

FB_TIMEOUT   = 8
FB_MAX_BYTES = 5 * 1024 * 1024
MSG_BYTES    = 2 * 1024 * 1024
MSG_LIMIT    = 80
RETRY_MAX    = 1
CONCURRENCY  = 50
DEV_PAGE     = 5
MSG_PAGE     = 5

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)

bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp  = Dispatcher(storage=MemoryStorage())

# ── FSM ───────────────────────────────────────────────────────────────────────
class S(StatesGroup):
    WAIT_FB_URL  = State()
    WAIT_FB_TXT  = State()
    WAIT_AUTH_UN = State()

# ── DISK HELPERS ──────────────────────────────────────────────────────────────
def _jload(path, default):
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception: pass
    return default

def _jsave(path, data):
    try:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except Exception as e:
        log.error(f"_jsave({path}): {e}")

def _fb_key(url: str) -> str:
    return hashlib.md5(url.encode()).hexdigest()[:16]

def _scan_path(url: str) -> str:
    return os.path.join(_SCAN_DIR, f"{_fb_key(url)}.json")

def _scan_load_one(url: str) -> Dict:
    return _jload(_scan_path(url), {"online":[], "total":0, "offline":0, "scanned_at":0})

def _scan_save_one(url: str, data: Dict):
    _jsave(_scan_path(url), data)

def _scan_delete_one(url: str):
    try: os.remove(_scan_path(url))
    except Exception: pass

# ── FIREBASE LIST ─────────────────────────────────────────────────────────────
def _fb_load() -> List[Dict]: return _jload(FB_LIST_FILE, [])
def _fb_save(d): _jsave(FB_LIST_FILE, d)

def _normalize(url: str) -> Optional[str]:
    try:
        u = url.strip()
        if not u.startswith("http"): return None
        if "firebaseio.com" not in u and "firebasedatabase.app" not in u: return None
        u = u.rstrip("/")
        while u.endswith(".json"): u = u[:-5].rstrip("/")
        return u
    except Exception: return None

def _short(url: str) -> str:
    try: return url.split("://",1)[-1].split(".",1)[0][:22]
    except: return url[:22]

def _fb_add(url: str) -> str:
    norm = _normalize(url)
    if not norm: return "invalid"
    data = _fb_load()
    if any(x["url"]==norm for x in data): return "duplicate"
    data.append({"url":norm,"added_at":int(time.time())})
    _fb_save(data); return "added"

def _fb_remove_idx(idx: int) -> bool:
    data = _fb_load()
    if 0 <= idx < len(data):
        url = data[idx]["url"]
        data.pop(idx); _fb_save(data)
        _scan_delete_one(url)
        return True
    return False

def _fb_remove_urls(urls):
    data = _fb_load()
    before = len(data)
    removed_urls = [x["url"] for x in data if x["url"] in urls]
    data = [x for x in data if x["url"] not in urls]
    _fb_save(data)
    for u in removed_urls: _scan_delete_one(u)
    return before - len(data)

def _fb_dedup() -> int:
    data = _fb_load(); seen = set(); cleaned = []
    for x in data:
        if x["url"] not in seen: seen.add(x["url"]); cleaned.append(x)
    removed = len(data)-len(cleaned); _fb_save(cleaned); return removed

# ── AUTH USERS ────────────────────────────────────────────────────────────────
def _auth_load(): return _jload(AUTH_FILE, [])
def _auth_save(d): _jsave(AUTH_FILE, d)

def _auth_add(username: str) -> bool:
    un = username.lstrip("@").lower()
    data = _auth_load()
    if any(x["username"]==un for x in data): return False
    data.append({"username":un,"added_at":int(time.time())}); _auth_save(data); return True

def _auth_remove(username: str) -> bool:
    un = username.lstrip("@").lower()
    data = _auth_load(); before=len(data)
    data=[x for x in data if x["username"]!=un]; _auth_save(data)
    return len(data)<before

def _is_authorized(user: types.User) -> bool:
    if user.id == ADMIN_ID: return True
    un = (user.username or "").lower()
    return any(x["username"]==un for x in _auth_load())

# ── DEV INDEX (disk) ──────────────────────────────────────────────────────────
# [{fb_url, cid, name, phones:[...]}]  — lightweight, no messages
def _index_load() -> List[Dict]: return _jload(INDEX_FILE, [])
def _index_save(d): _jsave(INDEX_FILE, d)

_dead_urls: List[str] = []

# ── HTTP ──────────────────────────────────────────────────────────────────────
async def _fb_get(session, url, *, max_bytes=FB_MAX_BYTES, retries=RETRY_MAX):
    attempt = 0
    while attempt <= retries:
        attempt += 1
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=FB_TIMEOUT)) as r:
                if r.status in (401,403): return None,"ACCESS_DENIED"
                if r.status==404: return None,"NOT_FOUND"
                if r.status>=400:
                    if attempt<=retries: await asyncio.sleep(1.5**attempt); continue
                    return None,f"HTTP_{r.status}"
                body=b""
                async for chunk in r.content.iter_chunked(8192):
                    body+=chunk
                    if len(body)>max_bytes: return None,"TOO_LARGE"
                text=body.decode("utf-8",errors="ignore").strip()
                if not text or text=="null": return None,"EMPTY"
                return json.loads(text),"OK"
        except asyncio.TimeoutError:
            if attempt<=retries: await asyncio.sleep(1.5**attempt); continue
            return None,"TIMEOUT"
        except Exception as e:
            if attempt<=retries: await asyncio.sleep(1.5**attempt); continue
            return None,f"ERR:{e}"
    return None,"RETRIES_EXHAUSTED"

def _ep(base, path="", query=""):
    base=base.rstrip("/"); p=path.strip().strip("/")
    url=f"{base}/.json" if not p else f"{base}/{p}/.json"
    if query: url+=f"?{query.lstrip('?')}"
    return url

# ── ONLINE DETECTION ──────────────────────────────────────────────────────────
def _is_online(info):
    if not isinstance(info,dict): return False
    st=info.get("status")
    if st is True or st==1: return True
    if isinstance(st,str) and st.strip().lower() in ("true","online","1","active","yes"): return True
    if info.get("active") is True or info.get("isOnline") is True or info.get("online") is True: return True
    return False

def _device_name(info,cid):
    if not isinstance(info,dict): return cid
    for k in ("modelName","model","deviceName","name","brand"):
        v=info.get(k)
        if v and str(v).strip() not in ("-",""): return str(v).strip()
    return cid[:20]

_PHONE_RE=[re.compile(r'\b(?:\+91|91|0)?([6-9]\d{9})\b'),re.compile(r'\b([6-9]\d{9})\b')]

def _phones(info):
    ph=[]
    if not isinstance(info,dict): return ph
    fields=[info.get(k) for k in ("mobNo","mob_no","mobile","phoneNumber","phone","number",
        "contact","mobileNo","mobileNumber","msisdn","sim1","sim2","sim1Number","sim2Number")]
    for key in ("sim_info","simInfo","sims"):
        node=info.get(key)
        if isinstance(node,(list,dict)):
            items=node if isinstance(node,list) else node.values()
            for item in items:
                if isinstance(item,dict):
                    for k in ("number","phone","mobile","msisdn"):
                        if item.get(k): fields.append(item[k])
    for raw in fields:
        if raw:
            d=re.sub(r"\D","",str(raw))
            if len(d)==12 and d.startswith("91"): d=d[2:]
            elif len(d)==11 and d.startswith("0"): d=d[1:]
            if len(d)==10 and d[0] in "6789" and d not in ph: ph.append(d)
    return ph

def _phones_from_msgs(msgs):
    found=[]
    if not isinstance(msgs,dict): return found
    for msg in msgs.values():
        if not isinstance(msg,dict): continue
        text=str(msg.get("body") or msg.get("message") or msg.get("text") or "")
        for pat in _PHONE_RE:
            for m in pat.findall(text):
                d=re.sub(r"\D","",m)
                if len(d)==12 and d.startswith("91"): d=d[2:]
                if len(d)==10 and d[0] in "6789" and d not in found: found.append(d)
    return found

def _meta(info):
    if not isinstance(info,dict): return {}
    m={}
    MAP={"modelName":"Model","model":"Model","brand":"Brand","manufacturer":"Manufacturer",
         "androidVersion":"Android","osVersion":"OS","deviceName":"Device Name",
         "imei":"IMEI","imei1":"IMEI 1","imei2":"IMEI 2","serialNumber":"Serial",
         "battery":"Battery","batteryLevel":"Battery %","latitude":"Lat","longitude":"Lng",
         "ipAddress":"IP","ip":"IP","networkType":"Network","operator":"Operator",
         "carrier":"Carrier","simOperator":"SIM Op","country":"Country",
         "locale":"Locale","timezone":"TZ","lastSeen":"Last Seen","appVersion":"App Ver"}
    for k,lbl in MAP.items():
        v=info.get(k)
        if v is not None and str(v).strip() not in ("","-","null","None"):
            if lbl not in m: m[lbl]=str(v).strip()
    return m

# ── SCAN ONE FIREBASE ─────────────────────────────────────────────────────────
async def scan_firebase(fb_url: str) -> Dict:
    """
    Returns lightweight result:
    {
      online: [{cid, name, phones, meta}],  # NO messages — fetched on-demand
      total: N,
      offline: N,
      scanned_at: ts
    }
    Saves to disk immediately.
    """
    session = aiohttp.ClientSession()
    try:
        root_data, root_status = await _fb_get(session, _ep(fb_url), max_bytes=FB_MAX_BYTES)
        clients_data = None

        if root_status=="OK" and isinstance(root_data,dict):
            clients_data = root_data.get("clients") or root_data.get("devices")
            if not isinstance(clients_data,dict): clients_data=None

        if clients_data is None:
            c_data,c_st = await _fb_get(session,_ep(fb_url,"clients"),max_bytes=MSG_BYTES)
            if c_st=="OK" and isinstance(c_data,dict): clients_data=c_data
            else: return {"online":[],"total":0,"offline":0,"scanned_at":int(time.time())}

        if not clients_data:
            return {"online":[],"total":0,"offline":0,"scanned_at":int(time.time())}

        total  = len(clients_data)
        online_raw = [(cid,info) for cid,info in clients_data.items()
                      if isinstance(info,dict) and _is_online(info)]
        offline= total - len(online_raw)

        # Build lightweight entries — no message fetch here
        online_list = []
        for cid, info in online_raw:
            ph = _phones(info)
            online_list.append({
                "cid":   cid,
                "name":  _device_name(info, cid),
                "phones": ph,
                "meta":  _meta(info),
            })

        result = {
            "online":     online_list,
            "total":      total,
            "offline":    offline,
            "scanned_at": int(time.time()),
            "fb_url":     fb_url,
        }
        _scan_save_one(fb_url, result)
        return result

    except Exception as e:
        log.error(f"scan_firebase({fb_url}): {e}")
        return {"online":[],"total":0,"offline":0,"scanned_at":int(time.time())}
    finally:
        await session.close()

# ── FETCH MESSAGES ON DEMAND ──────────────────────────────────────────────────
async def fetch_messages(fb_url: str, cid: str) -> Dict:
    session = aiohttp.ClientSession()
    try:
        q = f'orderBy="$key"&limitToLast={MSG_LIMIT}'
        data, st = await _fb_get(session, _ep(fb_url,f"messages/{cid}",q),
                                  max_bytes=MSG_BYTES, retries=1)
        if st=="OK" and isinstance(data,dict): return data
        return {}
    except Exception: return {}
    finally: await session.close()

# ── SCAN ALL FIREBASES ────────────────────────────────────────────────────────
async def run_full_scan(fbs: List[Dict]):
    global _dead_urls
    _dead_urls = []
    sem = asyncio.Semaphore(CONCURRENCY)

    async def _one(fb):
        async with sem:
            return fb["url"], await scan_firebase(fb["url"])

    results = await asyncio.gather(*[asyncio.create_task(_one(fb)) for fb in fbs],
                                   return_exceptions=True)

    # Rebuild disk index
    index = []
    for r in results:
        if isinstance(r, Exception): continue
        fb_url, res = r
        if not res.get("online"):
            _dead_urls.append(fb_url)
        for entry in res.get("online", []):
            index.append({
                "fb_url": fb_url,
                "cid":    entry["cid"],
                "name":   entry["name"],
                "phones": entry["phones"],
            })
    _index_save(index)
    log.info(f"Scan done: {len(index)} online, {len(_dead_urls)} dead")

# ── UI HELPERS ────────────────────────────────────────────────────────────────
BAR = "━━━━━━━━━━━━━━━━━━━━━━"

def _btn(text, cb): return InlineKeyboardButton(text=text, callback_data=cb)

def kb_home():
    return InlineKeyboardMarkup(inline_keyboard=[
        [_btn("📡 Online Devices","online:0"), _btn("🔥 Firebases","fb_list")],
        [_btn("➕ Add Firebase","fb_add"),     _btn("📄 Bulk Add","fb_bulk")],
        [_btn("🗑 Remove Dead","fb_dead"),     _btn("🔁 Remove Dupes","fb_dedup")],
        [_btn("👥 Auth Users","auth_list"),    _btn("✅ Check","check")],
    ])

def kb_back(): return InlineKeyboardMarkup(inline_keyboard=[[_btn("🏠 Home","home")]])

def kb_online(index: List, page: int):
    total = len(index)
    total_pages = max(1,(total+DEV_PAGE-1)//DEV_PAGE)
    start = page*DEV_PAGE
    chunk = index[start:start+DEV_PAGE]
    rows  = []
    for i_local, entry in enumerate(chunk):
        idx    = start + i_local
        name   = entry.get("name","?")[:16]
        phones = entry.get("phones",[])
        ph_str = f"+91{phones[0]}" if phones else "—"
        fb_lbl = _short(entry.get("fb_url",""))
        rows.append([_btn(f"📱 {name}  {ph_str}  [{fb_lbl}]", f"dev_view:{idx}")])
    nav=[]
    if page>0:            nav.append(_btn("⬅️ Prev",f"online:{page-1}"))
    nav.append(_btn(f"{page+1}/{total_pages}","noop"))
    if page<total_pages-1:nav.append(_btn("Next ➡️",f"online:{page+1}"))
    rows.append(nav)
    rows.append([_btn("🔄 Refresh","do_scan"), _btn("🏠 Home","home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def kb_device(dev_idx: int):
    return InlineKeyboardMarkup(inline_keyboard=[
        [_btn("💬 View Messages",f"msg_view:{dev_idx}:0")],
        [_btn("🔙 Online Devices","online:0"), _btn("🏠 Home","home")],
    ])

def kb_msg_pages(dev_idx, page, total_pages):
    nav=[]
    if page>0:             nav.append(_btn("⬅️ Prev",f"msg_view:{dev_idx}:{page-1}"))
    nav.append(_btn(f"{page+1}/{total_pages}","noop"))
    if page<total_pages-1: nav.append(_btn("Next ➡️",f"msg_view:{dev_idx}:{page+1}"))
    rows=[nav] if nav else []
    rows.append([_btn("🔙 Device",f"dev_view:{dev_idx}"), _btn("🏠 Home","home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def kb_fb_list(data):
    rows=[]
    for i,fb in enumerate(data):
        rows.append([_btn(f"🔥 {_short(fb['url'])}",f"fb_detail:{i}"), _btn("❌",f"fb_rm:{i}")])
    rows.append([_btn("🏠 Home","home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def kb_fb_detail(idx):
    return InlineKeyboardMarkup(inline_keyboard=[
        [_btn("📡 Scan Now",f"fb_scan:{idx}"), _btn("❌ Remove",f"fb_rm:{idx}")],
        [_btn("🔙 Back","fb_list"), _btn("🏠 Home","home")],
    ])

def kb_auth_list(data):
    rows=[]
    for i,u in enumerate(data):
        rows.append([_btn(f"@{u['username']}","noop"), _btn("❌",f"auth_rm:{i}")])
    rows.append([_btn("➕ Add User","auth_add"), _btn("🏠 Home","home")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

# ── AUTH GUARD ────────────────────────────────────────────────────────────────
async def _deny(c): await c.answer("⛔ Access denied.", show_alert=True)
async def _deny_msg(m): await m.answer("⛔ Access denied.")

# ── /start + home ─────────────────────────────────────────────────────────────
@dp.message(CommandStart())
async def h_start(m: types.Message, state: FSMContext):
    if not _is_authorized(m.from_user): await _deny_msg(m); return
    await state.clear()
    await m.answer(
        f"<b>🔥 Firebase Device Monitor</b>\n<code>{BAR}</code>\n"
        "Monitor online devices across multiple Firebase sources.",
        reply_markup=kb_home(),
    )

@dp.callback_query(F.data=="home")
async def cb_home(c: types.CallbackQuery, state: FSMContext):
    if not _is_authorized(c.from_user): await _deny(c); return
    await state.clear(); await c.answer()
    await c.message.edit_text(
        f"<b>🔥 Firebase Device Monitor</b>\n<code>{BAR}</code>\n"
        "Monitor online devices across multiple Firebase sources.",
        reply_markup=kb_home(),
    )

@dp.callback_query(F.data=="noop")
async def cb_noop(c: types.CallbackQuery): await c.answer()

# ── CHECK ─────────────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="check")
async def cb_check(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    fbs   = _fb_load()
    index = _index_load()
    total_on = len(index)
    total_de = total_of = total_to = 0
    last_ts  = 0
    for fb in fbs:
        s = _scan_load_one(fb["url"])
        total_to += s.get("total",0)
        total_of += s.get("offline",0)
        if s.get("scanned_at",0) > last_ts: last_ts = s["scanned_at"]
    last_str = time.strftime("%d/%m %H:%M",time.localtime(last_ts)) if last_ts else "never"
    await c.message.edit_text(
        f"<b>✅ Check</b>\n<code>{BAR}</code>\n"
        f"🔥 Firebase sources: <b>{len(fbs)}</b>\n"
        f"📱 Total devices: <b>{total_to}</b>\n"
        f"🟢 Online (active): <b>{total_on}</b>\n"
        f"🔴 Offline: <b>{total_of}</b>\n"
        f"🕐 Last scan: <b>{last_str}</b>\n"
        f"👥 Auth users: <b>{len(_auth_load())}</b>",
        reply_markup=kb_home(),
    )

# ── ONLINE DEVICES ────────────────────────────────────────────────────────────
@dp.callback_query(F.data.startswith("online:"))
async def cb_online(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    page  = int(c.data.split(":")[1])
    fbs   = _fb_load()
    if not fbs:
        await c.message.edit_text("No Firebase sources added yet.", reply_markup=kb_home()); return
    index = _index_load()
    if not index:
        await c.message.edit_text(
            f"⏳ No scan data. Tap Refresh to scan {len(fbs)} sources.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [_btn("🔄 Scan Now","do_scan"), _btn("🏠 Home","home")]
            ])
        ); return
    total = len(index)
    await c.message.edit_text(
        f"<b>📡 Online Devices — {total} active</b>\n<code>{BAR}</code>\nTap a device for full info.",
        reply_markup=kb_online(index, page),
    )

@dp.callback_query(F.data=="do_scan")
async def cb_do_scan(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    fbs = _fb_load()
    if not fbs:
        await c.message.edit_text("No Firebase sources.", reply_markup=kb_home()); return
    await c.message.edit_text(f"⏳ Scanning <b>{len(fbs)}</b> Firebase source(s)…\nResults save to disk as they come in.")
    await run_full_scan(fbs)
    index = _index_load()
    total = len(index)
    await c.message.edit_text(
        f"<b>📡 Online Devices — {total} active</b>\n<code>{BAR}</code>\nTap a device for full info.",
        reply_markup=kb_online(index, 0),
    )

# ── DEVICE DETAIL ─────────────────────────────────────────────────────────────
@dp.callback_query(F.data.startswith("dev_view:"))
async def cb_dev_view(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    dev_idx = int(c.data.split(":")[1])
    index   = _index_load()
    if dev_idx >= len(index):
        await c.message.edit_text("⚠️ Index expired. Refresh Online Devices.", reply_markup=kb_home()); return
    entry  = index[dev_idx]
    fb_url = entry["fb_url"]; cid = entry["cid"]
    name   = entry.get("name", cid)
    ph     = entry.get("phones", [])

    # Pull meta from disk scan
    scan = _scan_load_one(fb_url)
    meta = {}
    for e in scan.get("online",[]):
        if e["cid"]==cid: meta=e.get("meta",{}); break

    lines=[f"<b>📱 {name}</b>",f"<code>{BAR}</code>",
           f"<b>Firebase:</b> <code>{_short(fb_url)}</code>",
           f"<b>Device ID:</b> <code>{cid}</code>",""]
    if ph:
        lines.append("<b>📞 Phone Numbers:</b>")
        for p in ph: lines.append(f"  • <code>+91 {p[:5]} {p[5:]}</code>")
        lines.append("")
    if meta:
        lines.append("<b>🔧 Device Info:</b>")
        priority=["Brand","Model","Manufacturer","Android","OS","IMEI","IMEI 1","IMEI 2",
                  "Serial","Battery","Battery %","IP","Network","Operator","Carrier",
                  "SIM Op","Country","Locale","TZ","Lat","Lng","App Ver","Last Seen"]
        shown=set()
        for lbl in priority:
            if lbl in meta: lines.append(f"  <b>{lbl}:</b> <code>{meta[lbl]}</code>"); shown.add(lbl)
        for lbl,val in meta.items():
            if lbl not in shown: lines.append(f"  <b>{lbl}:</b> <code>{val}</code>")

    await c.message.edit_text("\n".join(lines), reply_markup=kb_device(dev_idx))

# ── MESSAGES (fetched live, not stored in RAM) ────────────────────────────────
# Cache per session in memory — just 1 device at a time, cleared on new device
_msg_cache: Dict[str,Any] = {"key":"","msgs":{}}

@dp.callback_query(F.data.startswith("msg_view:"))
async def cb_msg_view(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    parts=c.data.split(":"); dev_idx=int(parts[1]); page=int(parts[2])
    index=_index_load()
    if dev_idx>=len(index):
        await c.message.edit_text("⚠️ Index expired.", reply_markup=kb_home()); return
    entry=index[dev_idx]; fb_url=entry["fb_url"]; cid=entry["cid"]
    cache_key=f"{fb_url}:{cid}"

    # Fetch only if not cached or different device
    if _msg_cache["key"]!=cache_key:
        await c.message.edit_text("⏳ Fetching messages…")
        msgs=await fetch_messages(fb_url, cid)
        _msg_cache["key"]=cache_key; _msg_cache["msgs"]=msgs
    else:
        msgs=_msg_cache["msgs"]

    name  =entry.get("name",cid)
    ph    =entry.get("phones",[])
    ph_str=", ".join(f"+91{p}" for p in ph) or "—"
    sorted_msgs=sorted(msgs.items(),key=lambda x:x[0],reverse=True)
    total_pages=max(1,(len(sorted_msgs)+MSG_PAGE-1)//MSG_PAGE)
    page=max(0,min(page,total_pages-1))
    chunk=sorted_msgs[page*MSG_PAGE:(page+1)*MSG_PAGE]

    lines=[f"<b>💬 {name} — Messages</b>",f"<code>{BAR}</code>",
           f"<b>Phones:</b> {ph_str}",
           f"<b>Page {page+1}/{total_pages}</b>  ({len(sorted_msgs)} total)",""]
    if not sorted_msgs:
        lines.append("<i>No messages found.</i>")
    for mid,md in chunk:
        if isinstance(md,dict):
            body  =str(md.get("body") or md.get("message") or md.get("text") or "—")
            sender=str(md.get("sender") or md.get("from") or "?")
            ts_raw=md.get("timestamp") or md.get("time") or mid
            try:    ts=time.strftime("%d/%m %H:%M",time.localtime(int(str(ts_raw)[:10])))
            except: ts=str(ts_raw)[:16]
        else:
            body=str(md); sender="?"; ts=mid[:16]
        body=body[:300]+("…" if len(body)>300 else "")
        lines.append(f"<b>[{sender}]</b>  <i>{ts}</i>\n<code>{body}</code>\n")

    await c.message.edit_text("\n".join(lines),
                              reply_markup=kb_msg_pages(dev_idx,page,total_pages))

# ── FIREBASE LIST ─────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="fb_list")
async def cb_fb_list(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    data=_fb_load()
    if not data:
        await c.message.edit_text("No Firebase sources added yet.", reply_markup=kb_home()); return
    await c.message.edit_text(
        f"<b>🔥 Firebase Sources — {len(data)}</b>\n<code>{BAR}</code>",
        reply_markup=kb_fb_list(data),
    )

@dp.callback_query(F.data.startswith("fb_detail:"))
async def cb_fb_detail(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    idx=int(c.data.split(":")[1]); data=_fb_load()
    if idx>=len(data):
        await c.message.edit_text("Not found.",reply_markup=kb_back()); return
    fb=data[idx]
    added=time.strftime("%Y-%m-%d",time.localtime(fb.get("added_at",0)))
    s=_scan_load_one(fb["url"])
    online_c=len(s.get("online",[])); total_c=s.get("total",0); offline_c=s.get("offline",0)
    await c.message.edit_text(
        f"<b>🔥 {_short(fb['url'])}</b>\n<code>{BAR}</code>\n"
        f"<code>{fb['url']}</code>\nAdded: {added}\n"
        f"🟢 Online: <b>{online_c}</b>  🔴 Offline: <b>{offline_c}</b>  📱 Total: <b>{total_c}</b>",
        reply_markup=kb_fb_detail(idx),
    )

@dp.callback_query(F.data.startswith("fb_rm:"))
async def cb_fb_rm(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    idx=int(c.data.split(":")[1]); data=_fb_load()
    if idx>=len(data):
        await c.message.edit_text("Not found.",reply_markup=kb_back()); return
    name=_short(data[idx]["url"]); _fb_remove_idx(idx)
    await c.message.edit_text(f"✅ Removed <b>{name}</b>.", reply_markup=kb_home())

@dp.callback_query(F.data.startswith("fb_scan:"))
async def cb_fb_scan(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    idx=int(c.data.split(":")[1]); data=_fb_load()
    if idx>=len(data):
        await c.message.edit_text("Not found.",reply_markup=kb_back()); return
    fb_url=data[idx]["url"]
    await c.message.edit_text(f"⏳ Scanning <b>{_short(fb_url)}</b>…")
    result=await scan_firebase(fb_url)
    # Merge into index
    index=_index_load()
    index=[e for e in index if e["fb_url"]!=fb_url]
    for entry in result.get("online",[]):
        index.append({"fb_url":fb_url,"cid":entry["cid"],"name":entry["name"],"phones":entry["phones"]})
    _index_save(index)
    online_c=len(result.get("online",[]))
    lines=[f"<b>📡 {_short(fb_url)} — {online_c} online</b>",f"<code>{BAR}</code>"]
    for e in result.get("online",[]):
        ph=", ".join(f"+91{p}" for p in e["phones"]) or "—"
        lines.append(f"• <b>{e['name']}</b>  |  {ph}")
    await c.message.edit_text("\n".join(lines),reply_markup=kb_fb_detail(idx))

# ── ADD FIREBASE ──────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="fb_add")
async def cb_fb_add(c: types.CallbackQuery, state: FSMContext):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer(); await state.set_state(S.WAIT_FB_URL)
    await c.message.edit_text(
        "Send the Firebase RTDB URL.\nExample: <code>https://project-default-rtdb.firebaseio.com</code>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[_btn("❌ Cancel","home")]]),
    )

@dp.message(S.WAIT_FB_URL)
async def h_fb_url(m: types.Message, state: FSMContext):
    if not _is_authorized(m.from_user): await _deny_msg(m); return
    r=_fb_add((m.text or "").strip()); await state.clear()
    msgs={"added":"✅ Added.","duplicate":"⚠️ Already exists.","invalid":"⚠️ Invalid URL."}
    await m.answer(msgs[r], reply_markup=kb_home())

# ── BULK ADD ──────────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="fb_bulk")
async def cb_fb_bulk(c: types.CallbackQuery, state: FSMContext):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer(); await state.set_state(S.WAIT_FB_TXT)
    await c.message.edit_text(
        "Upload a <b>.txt file</b> — one Firebase URL per line.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[_btn("❌ Cancel","home")]]),
    )

@dp.message(S.WAIT_FB_TXT)
async def h_fb_txt(m: types.Message, state: FSMContext):
    if not _is_authorized(m.from_user): await _deny_msg(m); return
    if not m.document: await m.answer("Upload a .txt file."); return
    await state.clear()
    file=await bot.get_file(m.document.file_id)
    buf=await bot.download_file(file.file_path)
    lines=buf.read().decode("utf-8",errors="ignore").splitlines()
    added=dup=inv=0
    for line in lines:
        line=line.strip()
        if not line: continue
        r=_fb_add(line)
        if r=="added": added+=1
        elif r=="duplicate": dup+=1
        else: inv+=1
    await m.answer(
        f"<b>📄 Bulk Import</b>\n<code>{BAR}</code>\n"
        f"✅ Added: <b>{added}</b>\n⏭ Duplicate: <b>{dup}</b>\n❌ Invalid: <b>{inv}</b>",
        reply_markup=kb_home(),
    )

# ── REMOVE DEAD ───────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="fb_dead")
async def cb_fb_dead(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    if not _dead_urls:
        await c.message.edit_text(
            "No dead Firebases tracked.\nRun <b>Online Devices → Refresh</b> first.",
            reply_markup=kb_home()); return
    removed=_fb_remove_urls(list(_dead_urls)); _dead_urls.clear()
    index=_index_load()
    await c.message.edit_text(f"🗑 Removed <b>{removed}</b> dead Firebase source(s).", reply_markup=kb_home())

# ── REMOVE DUPLICATES ─────────────────────────────────────────────────────────
@dp.callback_query(F.data=="fb_dedup")
async def cb_fb_dedup(c: types.CallbackQuery):
    if not _is_authorized(c.from_user): await _deny(c); return
    await c.answer()
    removed=_fb_dedup()
    await c.message.edit_text(f"🔁 Removed <b>{removed}</b> duplicate(s).", reply_markup=kb_home())

# ── AUTH USERS ────────────────────────────────────────────────────────────────
@dp.callback_query(F.data=="auth_list")
async def cb_auth_list(c: types.CallbackQuery):
    if c.from_user.id!=ADMIN_ID: await _deny(c); return
    await c.answer()
    data=_auth_load()
    if not data:
        await c.message.edit_text(
            f"<b>👥 Authorized Users</b>\n<code>{BAR}</code>\nOnly admin has access.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [_btn("➕ Add User","auth_add"), _btn("🏠 Home","home")]
            ])
        ); return
    await c.message.edit_text(
        f"<b>👥 Authorized Users — {len(data)}</b>\n<code>{BAR}</code>",
        reply_markup=kb_auth_list(data)
    )

@dp.callback_query(F.data=="auth_add")
async def cb_auth_add(c: types.CallbackQuery, state: FSMContext):
    if c.from_user.id!=ADMIN_ID: await _deny(c); return
    await c.answer(); await state.set_state(S.WAIT_AUTH_UN)
    await c.message.edit_text(
        "Send Telegram <b>@username</b> to authorize.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[_btn("❌ Cancel","home")]]),
    )

@dp.message(S.WAIT_AUTH_UN)
async def h_auth_un(m: types.Message, state: FSMContext):
    if m.from_user.id!=ADMIN_ID: await _deny_msg(m); return
    un=(m.text or "").strip().lstrip("@"); await state.clear()
    if not un: await m.answer("Invalid.", reply_markup=kb_home()); return
    if _auth_add(un): await m.answer(f"✅ @{un} authorized.", reply_markup=kb_home())
    else:             await m.answer(f"⚠️ @{un} already authorized.", reply_markup=kb_home())

@dp.callback_query(F.data.startswith("auth_rm:"))
async def cb_auth_rm(c: types.CallbackQuery):
    if c.from_user.id!=ADMIN_ID: await _deny(c); return
    await c.answer()
    idx=int(c.data.split(":")[1]); data=_auth_load()
    if idx>=len(data):
        await c.message.edit_text("Not found.",reply_markup=kb_back()); return
    un=data[idx]["username"]; _auth_remove(un)
    await c.message.edit_text(f"✅ Removed @{un}.", reply_markup=kb_home())

# ── HEALTH SERVER ─────────────────────────────────────────────────────────────
async def _health(r): return _web.Response(text="ok")

async def _start_web():
    app=_web.Application()
    app.router.add_get("/",_health); app.router.add_get("/health",_health)
    runner=_web.AppRunner(app); await runner.setup()
    port=int(os.getenv("PORT",10000))
    await _web.TCPSite(runner,"0.0.0.0",port).start()
    log.info(f"Health server :{port}")

# ── ENTRY ─────────────────────────────────────────────────────────────────────
async def _main():
    log.info(f"Firebase Monitor Bot v3 — admin={ADMIN_ID} | data={_DATA_DIR}")
    await bot.delete_webhook(drop_pending_updates=True)
    await dp.start_polling(bot)

async def _run_all():
    await asyncio.gather(_start_web(), _main())

if __name__=="__main__":
    try: asyncio.run(_run_all())
    except (KeyboardInterrupt,SystemExit): pass
    except Exception as e: log.error(f"Fatal: {e}\n{traceback.format_exc()}")
