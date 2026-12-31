#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""T7meel Downloader - public Telegram downloader bot.

Separate process, separate repo, separate hosting from the personal bot.
Webhook mode (the host sleeps when idle, so a 5-minute ping keeps it awake).

Free tier for everyone:
  - 10 downloads per user per day
  - max 20 MB per video file, max 49 MB per audio file
  - one job at a time per user, global queue
"""

import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

# ---------------------------------------------------------------- config
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
if not BOT_TOKEN:
    p = os.environ.get("BOT_TOKEN_FILE", "")
    if p and os.path.exists(p):
        BOT_TOKEN = open(p).read().strip()
if not BOT_TOKEN:
    sys.exit("BOT_TOKEN missing")

API = f"https://api.telegram.org/bot{BOT_TOKEN}"

WORK = os.environ.get("WORK_DIR", "/tmp/t7m")
os.makedirs(WORK, exist_ok=True)

PORT = int(os.environ.get("PORT", "8000"))
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip()
OWNER_ID = int(os.environ.get("OWNER_ID", "0") or 0)

YT_WORKER = os.environ.get("YT_WORKER", "https://t7meel-yt.aawaadd1999.workers.dev/").strip()

MAX_UPLOAD = 49 * 1024 * 1024
FREE_MAX_VIDEO = int(os.environ.get("FREE_MAX_MB", "20")) * 1024 * 1024
FREE_MAX_AUDIO = int(os.environ.get("FREE_MAX_AUDIO_MB", "49")) * 1024 * 1024

DAILY_PER_USER = int(os.environ.get("DAILY_PER_USER", "10"))
GLOBAL_DAILY = int(os.environ.get("GLOBAL_DAILY", "500"))
RATE_SECS = int(os.environ.get("RATE_SECS", "20"))
MAX_CONCURRENT = int(os.environ.get("MAX_CONCURRENT", "2"))

FFMPEG = shutil.which("ffmpeg") or "/usr/bin/ffmpeg"
YTDLP = shutil.which("yt-dlp") or "yt-dlp"

URL_RE = re.compile(r"https?://[^\s<>'\"]+")

# ---------------------------------------------------------------- allowed sites
ALLOWED_HOSTS = [
    "youtube.com", "youtu.be", "tiktok.com", "instagram.com", "facebook.com",
    "fb.watch", "x.com", "twitter.com", "pinterest.com", "pin.it",
    "soundcloud.com", "vimeo.com", "dailymotion.com", "twitch.tv",
    "reddit.com", "redd.it", "threads.net", "threads.com", "snapchat.com",
    "vk.com", "ok.ru", "tumblr.com", "imgur.com", "streamable.com",
]
BLOCKED_HOSTS = [
    "mega.nz", "mega.co.nz", "mediafire.com", "drive.google.com", "docs.google.com",
    "dropbox.com", "4shared.com", "zippyshare.com", "anonfiles.com", "gofile.io",
    "wetransfer.com", "terabox.com", "1fichier.com", "rapidgator.net",
]
BLOCKED_EXT = (".zip", ".rar", ".7z", ".exe", ".apk", ".iso", ".torrent", ".msi", ".dmg")

# ---------------------------------------------------------------- state
USAGE = {}
USAGE_LOCK = threading.Lock()
USAGE_FILE = os.path.join(WORK, "usage.json")
STATS_FILE = os.path.join(WORK, "stats.json")
STATS = {"files": 0, "users": [], "day": "", "day_files": 0, "day_users": []}
JOBS = queue.Queue()
QUEUE_N = {"n": 0}
KA = {"n": 0, "ts": time.time()}


def today():
    return time.strftime("%Y-%m-%d")


def load_usage():
    try:
        with open(USAGE_FILE) as fh:
            d = json.load(fh)
        if d.get("date") == today():
            USAGE.update(d)
    except Exception:
        pass


def save_usage():
    try:
        with open(USAGE_FILE, "w") as fh:
            json.dump(USAGE, fh)
    except Exception:
        pass


def load_stats():
    try:
        with open(STATS_FILE) as fh:
            d = json.load(fh)
        STATS.update(d)
    except Exception:
        pass
    if STATS.get("day") != today():
        STATS["day"] = today()
        STATS["day_files"] = 0
        STATS["day_users"] = []


def save_stats():
    try:
        with open(STATS_FILE, "w") as fh:
            json.dump(STATS, fh)
    except Exception:
        pass


def count_sent(user_id):
    """Only successful deliveries count."""
    with USAGE_LOCK:
        if STATS.get("day") != today():
            STATS["day"] = today()
            STATS["day_files"] = 0
            STATS["day_users"] = []
        STATS["files"] = STATS.get("files", 0) + 1
        users = STATS.setdefault("users", [])
        if user_id not in users:
            users.append(user_id)
        STATS["day_files"] = STATS.get("day_files", 0) + 1
        du = STATS.setdefault("day_users", [])
        if user_id not in du:
            du.append(user_id)
        save_stats()


def stats_line():
    return (f"اتحمل مننا {STATS.get('files', 0)} ملف لـ{len(STATS.get('users', []))} شخص")


def quota_check(user_id):
    """Return (ok, reason)."""
    with USAGE_LOCK:
        if USAGE.get("date") != today():
            USAGE.clear()
            USAGE["date"] = today()
            USAGE["global"] = 0
            USAGE["users"] = {}
        users = USAGE.setdefault("users", {})
        key = str(user_id)
        used = users.get(key, 0)
        if used >= DAILY_PER_USER:
            return False, "quota"
        if USAGE.get("global", 0) >= GLOBAL_DAILY:
            return False, "global"
        users[key] = used + 1
        USAGE["global"] = USAGE.get("global", 0) + 1
        save_usage()
        return True, ""


def quota_left(user_id):
    with USAGE_LOCK:
        if USAGE.get("date") != today():
            return DAILY_PER_USER
        return max(0, DAILY_PER_USER - USAGE.get("users", {}).get(str(user_id), 0))


LAST_REQ = {}
LAST_LOCK = threading.Lock()


def rate_ok(user_id):
    now = time.time()
    with LAST_LOCK:
        last = LAST_REQ.get(user_id, 0)
        if now - last < RATE_SECS:
            return False, int(RATE_SECS - (now - last)) + 1
        LAST_REQ[user_id] = now
        return True, 0


# ---------------------------------------------------------------- telegram
def api(method, **params):
    try:
        r = requests.post(f"{API}/{method}", data=params, timeout=60)
        return r.json()
    except Exception as e:
        return {"ok": False, "description": f"{type(e).__name__}: {e}"[:200]}


def reply(chat_id, text, reply_to=None):
    kw = {"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"}
    if reply_to:
        kw["reply_to_message_id"] = reply_to
        kw["allow_sending_without_reply"] = "true"
    return api("sendMessage", **kw)


def api_upload(method, field, path, chat_id, reply_to=None, **extra):
    try:
        with open(path, "rb") as fh:
            files = {field: (os.path.basename(path), fh)}
            data = {"chat_id": chat_id}
            if reply_to:
                data["reply_to_message_id"] = reply_to
                data["allow_sending_without_reply"] = "true"
            data.update(extra)
            r = requests.post(f"{API}/{method}", data=data, files=files, timeout=900)
            return r.json()
    except Exception as e:
        return {"ok": False, "description": f"{type(e).__name__}: {e}"[:200]}


def upload_via_worker(path, chat_id, kind):
    """Upload through the Cloudflare Worker (host egress to Telegram is slow)."""
    try:
        size = os.path.getsize(path)
        name = urllib.parse.quote(os.path.basename(path))
        with open(path, "rb") as fh:
            r = requests.post(
                YT_WORKER.rstrip("/") + "/upload",
                data=fh,
                headers={
                    "content-type": "application/octet-stream",
                    "x-bot-token": BOT_TOKEN,
                    "x-chat-id": str(chat_id),
                    "x-kind": kind,
                    "x-filename": name,
                },
                timeout=(20, 300),
            )
        d = r.json()
        if d.get("ok"):
            print(f"worker upload {name} size={size} recv_ms={d.get('recv_ms')} "
                  f"send_ms={d.get('send_ms')}", flush=True)
        return d
    except Exception as e:
        return {"ok": False, "description": f"{type(e).__name__}: {e}"[:200]}


# ---------------------------------------------------------------- link checks
def is_private_host(host):
    h = (host or "").lower()
    if not h or h in ("localhost", "localhost.localdomain"):
        return True
    if h.endswith(".local") or h.endswith(".internal"):
        return True
    if re.match(r"^(10|127)\.", h) or re.match(r"^192\.168\.", h) or re.match(r"^169\.254\.", h):
        return True
    m = re.match(r"^172\.(\d+)\.", h)
    if m and 16 <= int(m.group(1)) <= 31:
        return True
    if h in ("::1", "[::1]") or h.startswith("fe80:") or h.startswith("fc") or h.startswith("fd"):
        return True
    return False


def host_ok(host):
    h = (host or "").lower().lstrip(".")
    for b in BLOCKED_HOSTS:
        if h == b or h.endswith("." + b):
            return False, "blocked"
    for a in ALLOWED_HOSTS:
        if h == a or h.endswith("." + a):
            return True, ""
    return False, "unsupported"


def check_url(url):
    try:
        p = urllib.parse.urlparse(url)
    except Exception:
        return False, "bad"
    if p.scheme not in ("http", "https"):
        return False, "bad"
    host = p.hostname or ""
    if is_private_host(host):
        return False, "private"
    if p.path.lower().endswith(BLOCKED_EXT):
        return False, "blocked"
    return host_ok(host)


def is_youtube(url):
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    return host.endswith("youtube.com") or host.endswith("youtu.be")


# ---------------------------------------------------------------- download
def youtube_via_worker(url, mode, attempts=4):
    want = mode if mode in ("audio", "video") else "video"
    last = "worker failed"
    r = None
    for attempt in range(attempts):
        try:
            r = requests.post(YT_WORKER, json={"url": url, "mode": want},
                              timeout=(20, 120), stream=True)
        except Exception as e:
            last = f"worker: {e}"[:200]
            r = None
        else:
            if r.status_code != 200:
                last = f"worker {r.status_code}"
                r = None
            elif "application/json" in (r.headers.get("content-type") or "").lower():
                try:
                    last = str(r.json())[:200]
                except Exception:
                    last = "worker json error"
                r = None
            else:
                break
        if attempt < attempts - 1:
            print(f"worker {want} retry {attempt + 1}: {last}", flush=True)
            time.sleep(1)
    if r is None:
        return {"ok": False, "err": last}

    title = r.headers.get("x-title") or "file"
    try:
        title = urllib.parse.unquote(title)
    except Exception:
        pass
    title = re.sub(r"[^\w\- .]+", "_", title)[:50] or "file"
    ext = ".m4a" if want == "audio" else ".mp4"
    dst = os.path.join(WORK, f"{int(time.time() * 1000)}_{title}{ext}")
    try:
        with open(dst, "wb") as fh:
            for ch in r.iter_content(262144):
                if ch:
                    fh.write(ch)
    except Exception as e:
        return {"ok": False, "err": f"stream: {e}"[:200]}
    if os.path.exists(dst) and os.path.getsize(dst) > 1024:
        return {"ok": True, "file": dst}
    return {"ok": False, "err": "empty media"}


def ytdlp_download(url, mode):
    base = os.path.join(WORK, str(int(time.time() * 1000)))
    if mode == "audio":
        fmt = "ba[ext=m4a]/ba/b"
    else:
        fmt = "b[ext=mp4][filesize<40M]/b[filesize<40M]/b"
    cmd = [YTDLP, "--no-playlist", "--no-warnings", "--no-progress", "-f", fmt,
           "-o", base + ".%(ext)s", url]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=600)
    except Exception as e:
        return {"ok": False, "err": f"yt-dlp: {e}"[:200]}
    for f in sorted(os.listdir(WORK)):
        if f.startswith(os.path.basename(base)) and not f.endswith(".part"):
            path = os.path.join(WORK, f)
            if os.path.getsize(path) > 1024:
                return {"ok": True, "file": path}
    err = (p.stderr or b"").decode("utf-8", "ignore").strip().splitlines()
    return {"ok": False, "err": (err[-1] if err else "yt-dlp failed")[:200]}


def download(url, mode):
    if is_youtube(url):
        r = youtube_via_worker(url, mode)
        if r.get("ok"):
            return r
        return ytdlp_download(url, mode)
    return ytdlp_download(url, mode)


# ---------------------------------------------------------------- job
def handle_job(job):
    url, mode = job["url"], job["mode"]
    chat_id, msg_id, user_id = job["chat_id"], job["msg_id"], job["user_id"]
    t0 = time.time()
    status = api("sendMessage", chat_id=chat_id, text="⏳ بحمّل...",
                 reply_to_message_id=msg_id, allow_sending_without_reply="true")
    try:
        status_id = status["result"]["message_id"]
    except Exception:
        status_id = None
    file_path = None
    try:
        res = download(url, mode)
        if not res.get("ok"):
            if status_id:
                api("deleteMessage", chat_id=chat_id, message_id=status_id)
            reply(chat_id, "مقدرتش أنزّل اللينك ده.\nجرّب لينك تاني أو ابعت تاني بعد شوية.", msg_id)
            print(f"FAIL {url} mode={mode} err={res.get('err')}", flush=True)
            return
        file_path = res["file"]
        size = os.path.getsize(file_path)
        limit = FREE_MAX_AUDIO if mode == "audio" else FREE_MAX_VIDEO
        if size > limit:
            if mode == "video":
                if status_id:
                    api("deleteMessage", chat_id=chat_id, message_id=status_id)
                reply(chat_id,
                      f"الملف {size // (1024 * 1024)} ميجا، والحد المجاني {FREE_MAX_VIDEO // (1024 * 1024)} ميجا للفيديو.\n"
                      f"ابعت اللينك تاني واختار «🎧 صوت» — الصوت بيوصل لحد 49 ميجا.", msg_id)
                print(f"TOO-BIG {url} size={size}", flush=True)
                return
            if status_id:
                api("deleteMessage", chat_id=chat_id, message_id=status_id)
            reply(chat_id, "الملف أكبر من حد تليجرام (50 ميجا).", msg_id)
            return
        if status_id:
            api("editMessageText", chat_id=chat_id, message_id=status_id,
                text="⏳ برفع الملف لتليجرام...")
        kind = "audio" if mode == "audio" else "video"
        sent = False
        if size > 1500000:
            wr = upload_via_worker(file_path, chat_id, kind)
            sent = bool(wr.get("ok"))
        if not sent:
            method = "sendAudio" if kind == "audio" else "sendVideo"
            field = "audio" if kind == "audio" else "video"
            extra = {} if kind == "audio" else {"supports_streaming": "true"}
            r = api_upload(method, field, file_path, chat_id, reply_to=msg_id, **extra)
            sent = bool(r.get("ok"))
            if not sent:
                r = api_upload("sendDocument", "document", file_path, chat_id, reply_to=msg_id)
                sent = bool(r.get("ok"))
        if status_id:
            api("deleteMessage", chat_id=chat_id, message_id=status_id)
        if not sent:
            reply(chat_id, "وصل الملف بس مش قدر يتبعت. جرّب تاني.", msg_id)
        if sent:
            count_sent(user_id)
        print(f"SENT {url} mode={mode} size={size} secs={time.time() - t0:.1f}", flush=True)
    except Exception as e:
        traceback.print_exc()
        reply(chat_id, "حصلت مشكلة عندي في الملف ده. جرّب تاني.", msg_id)
    finally:
        if file_path and os.path.exists(file_path):
            try:
                os.remove(file_path)
            except OSError:
                pass


def worker_loop():
    while True:
        job = JOBS.get()
        try:
            handle_job(job)
        except Exception:
            traceback.print_exc()
        finally:
            JOBS.task_done()


# ---------------------------------------------------------------- updates
def welcome_text():
    return (
        "📥 T7meel Downloader — تحميل فيديوهات وأغاني\n\n"
        "ابعت لينك وأنا أنزّلهولك: يوتيوب، تيك توك، إنستجرام ريلز، فيسبوك، إكس (تويتر)، "
        "بينترست، ساوند كلاود، فيميو وغيرهم.\n\n"
        "تحميل فيديو 🎬 أو تحميل أغنية صوت 🎧 — انت تختار.\n\n"
        f"المجاني: {DAILY_PER_USER} تحميل في اليوم • فيديو لحد "
        f"{FREE_MAX_VIDEO // (1024 * 1024)} ميجا • صوت لحد {FREE_MAX_AUDIO // (1024 * 1024)} ميجا.\n\n"
        f"⭐ {stats_line()}.\n\n"
        "الأوامر: /start /help /stats /limit"
    )


def stats_text():
    return (
        f"⭐ {stats_line()}\n"
        f"النهاردة: {STATS.get('day_files', 0)} ملف لـ{len(STATS.get('day_users', []))} شخص\n"
        f"في الطابور دلوقتي: {JOBS.qsize()}"
    )


def handle_update(upd):
    msg = upd.get("message")
    if msg:
        chat_id = msg["chat"]["id"]
        user_id = msg.get("from", {}).get("id", chat_id)
        msg_id = msg["message_id"]
        text = (msg.get("text") or "").strip()
        if text.startswith("/start") or text.startswith("/help"):
            reply(chat_id, welcome_text(), msg_id)
            return
        if text.startswith("/stats"):
            reply(chat_id, stats_text(), msg_id)
            return
        if text.startswith("/limit") or text.startswith("/quota"):
            reply(chat_id, f"فاضلك {quota_left(user_id)} تحميل النهاردة.", msg_id)
            return
        m = URL_RE.search(text)
        if not m:
            reply(chat_id, "ابعتلي لينك فيديو وأنا أنزّله.", msg_id)
            return
        url = m.group(0).rstrip(").,،")
        ok, why = check_url(url)
        if not ok:
            if why == "blocked":
                reply(chat_id, "اللينك ده مش مدعوم (لينكات ملفات مش فيديوهات).", msg_id)
            elif why == "unsupported":
                reply(chat_id, "الموقع ده مش مدعوم لحد دلوقتي. جرّب يوتيوب/تيك توك/إنستجرام/فيسبوك/إكس.", msg_id)
            else:
                reply(chat_id, "اللينك ده مش صالح.", msg_id)
            return
        r_ok, wait = rate_ok(user_id)
        if not r_ok:
            reply(chat_id, f"استنى {wait} ثانية بين الطلبات.", msg_id)
            return
        q_ok, qwhy = quota_check(user_id)
        if not q_ok:
            if qwhy == "global":
                reply(chat_id, "البوت مشغول جدًا النهاردة ووصل لحد الاستخدام. جرّب بكرة.", msg_id)
            else:
                reply(chat_id, f"خلصت حدك النهاردة ({DAILY_PER_USER} تحميلات). ارجع بكرة 🙏", msg_id)
            return
        api("sendMessage", chat_id=chat_id,
            text="تحب إيه؟ 🎬 فيديو أو 🎧 صوت",
            reply_to_message_id=msg_id, allow_sending_without_reply="true",
            reply_markup=json.dumps({"inline_keyboard": [[
                {"text": "🎬 فيديو", "callback_data": "v|" + url[:180]},
                {"text": "🎧 صوت", "callback_data": "a|" + url[:180]},
            ]]}))
        return

    cb = upd.get("callback_query")
    if cb:
        data = cb.get("data") or ""
        chat_id = cb["message"]["chat"]["id"]
        user_id = cb.get("from", {}).get("id", chat_id)
        msg_id = cb["message"]["message_id"]
        api("answerCallbackQuery", callback_query_id=cb["id"])
        if "|" not in data:
            return
        mode = "audio" if data[0] == "a" else "video"
        url = data[2:]
        if not JOBS.qsize() < 200:
            reply(chat_id, "الطابور مليان، جرّب بعد شوية.", msg_id)
            return
        JOBS.put({"url": url, "mode": mode, "chat_id": chat_id,
                  "msg_id": msg_id, "user_id": user_id})
        QUEUE_N["n"] += 1
        print(f"queued #{QUEUE_N['n']} {url} mode={mode}", flush=True)


# ---------------------------------------------------------------- http
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body=b"ok", ctype="text/plain; charset=utf-8"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/health"):
            return self._send(200, b"t7meel public bot running")
        if self.path.startswith("/ka"):
            KA["n"] += 1
            KA["ts"] = time.time()
            return self._send(200, json.dumps(KA).encode(), "application/json")
        if self.path.startswith("/stats"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if WEBHOOK_SECRET and (q.get("secret") or [""])[0] != WEBHOOK_SECRET:
                return self._send(403, b"no")
            with USAGE_LOCK:
                body = {"usage": USAGE, "stats": STATS, "queue": JOBS.qsize(), "ka": KA}
            return self._send(200, json.dumps(body, ensure_ascii=False).encode(), "application/json")
        return self._send(404, b"not found")

    def do_POST(self):
        if not self.path.startswith("/tg"):
            return self._send(404, b"not found")
        try:
            n = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n) or b"{}"
            upd = json.loads(raw)
        except Exception:
            return self._send(200, b"ok")
        if WEBHOOK_SECRET and not self.path.startswith("/tg/" + WEBHOOK_SECRET):
            return self._send(403, b"no")
        self._send(200, b"ok")
        try:
            handle_update(upd)
        except Exception:
            traceback.print_exc()


def set_webhook(base_url):
    url = f"{base_url.rstrip('/')}/tg/{WEBHOOK_SECRET}"
    r = requests.post(f"{API}/setWebhook", data={
        "url": url,
        "allowed_updates": json.dumps(["message", "callback_query"]),
        "drop_pending_updates": "false",
    }, timeout=30).json()
    print("setWebhook:", r, flush=True)
    return r


def main():
    load_usage()
    load_stats()
    me = api("getMe")
    print("bot:", me.get("result", {}).get("username"), flush=True)
    for _ in range(MAX_CONCURRENT):
        threading.Thread(target=worker_loop, daemon=True).start()
    public = os.environ.get("PUBLIC_URL", "").strip()
    if public:
        set_webhook(public)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print(f"listening on {PORT}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
