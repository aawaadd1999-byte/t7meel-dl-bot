#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""بوت تحميل — Telegram downloader bot (yt-dlp + ffmpeg).

Long-polling bot. Sends a link, gets the file back (video / audio / image).
Free-tier friendly: single process, small health HTTP server for hosts that
need a port, 50 MB Bot API upload limit handled by a format ladder + ffmpeg
re-encode fallback.
"""

import html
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
from http.server import BaseHTTPRequestHandler, HTTPServer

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

_raw_ids = os.environ.get("ALLOWED_IDS", "6806479117")
ALLOWED = {int(x) for x in re.findall(r"\d+", _raw_ids)}  # empty = public bot, everyone allowed

WORK = os.environ.get("WORK_DIR", "/tmp/t7meel")
COOKIES = os.environ.get("COOKIES_FILE", "")
POT_URL = os.environ.get("POT_URL", "http://127.0.0.1:4416")
MAX_UPLOAD = 49 * 1024 * 1024          # Bot API hard limit is 50 MB
FFMPEG = shutil.which("ffmpeg") or "/usr/bin/ffmpeg"
YTDLP = shutil.which("yt-dlp") or "yt-dlp"
PORT = int(os.environ.get("PORT", "7860"))
MAX_CONCURRENT = int(os.environ.get("MAX_CONCURRENT", "2"))
HELPER_SECRET = os.environ.get("HELPER_SECRET", "").strip()
HELPER = {"ts": 0.0}
# --- external services (change here only) -------------------------------
# YouTube download goes through our own Cloudflare Worker first, then the
# public clipto API directly, then the PC helper, then a user-facing message.
# Both are third-party services and can change or go down at any time.
YT_WORKER = os.environ.get("YT_WORKER", "https://t7meel-yt.aawaadd1999.workers.dev/").strip()
CLIPTO_API = os.environ.get("CLIPTO_API", "https://www.clipto.com/api/youtube").strip()
CLIPTO_ON = os.environ.get("CLIPTO", "1") == "1"
YT_HQ_ON = os.environ.get("YT_HQ", "0") == "1"
JOBS_YT = []
INFLIGHT = {}
JOB_SEQ = {"n": 0}

os.makedirs(WORK, exist_ok=True)

URL_RE = re.compile(r"https?://[^\s<>\"']+")

# --- free-tier limits (public bot) -------------------------------------
DAILY_PER_USER = int(os.environ.get("DAILY_PER_USER", "10"))
GLOBAL_DAILY = int(os.environ.get("GLOBAL_DAILY", "500"))
RATE_SECS = int(os.environ.get("RATE_SECS", "20"))
FREE_MAX_MB = int(os.environ.get("FREE_MAX_MB", "20"))
QUOTA_FILE = os.path.join(WORK, "quota.json")
QUOTA = {"date": "", "global": 0, "users": {}, "files": 0, "day_files": 0}
QUOTA_LOCK = threading.Lock()
LAST_REQ = {}


def _today():
    return time.strftime("%Y-%m-%d")


def quota_load():
    try:
        with open(QUOTA_FILE) as fh:
            QUOTA.update(json.load(fh))
    except Exception:
        pass
    if QUOTA.get("date") != _today():
        QUOTA.update({"date": _today(), "global": 0, "users": {}, "day_files": 0})


def quota_save():
    try:
        with open(QUOTA_FILE, "w") as fh:
            json.dump(QUOTA, fh)
    except Exception:
        pass


def quota_take(uid):
    with QUOTA_LOCK:
        if QUOTA.get("date") != _today():
            QUOTA.update({"date": _today(), "global": 0, "users": {}, "day_files": 0})
        users = QUOTA.setdefault("users", {})
        used = users.get(str(uid), 0)
        if used >= DAILY_PER_USER:
            return False, "quota"
        if QUOTA.get("global", 0) >= GLOBAL_DAILY:
            return False, "global"
        users[str(uid)] = used + 1
        QUOTA["global"] = QUOTA.get("global", 0) + 1
        quota_save()
        return True, ""


def quota_left(uid):
    with QUOTA_LOCK:
        if QUOTA.get("date") != _today():
            return DAILY_PER_USER
        return max(0, DAILY_PER_USER - QUOTA.get("users", {}).get(str(uid), 0))


def rate_ok(uid):
    now = time.time()
    if now - LAST_REQ.get(uid, 0) < RATE_SECS:
        return False, int(RATE_SECS - (now - LAST_REQ.get(uid, 0))) + 1
    LAST_REQ[uid] = now
    return True, 0


def stats_text():
    with QUOTA_LOCK:
        return ("⭐ الإجمالي: %d ملف\n📅 النهاردة: %d ملف لـ%d شخص\nالحد اليومي للفرد: %d"
                % (QUOTA.get("files", 0), QUOTA.get("day_files", 0),
                   len(QUOTA.get("users", {})), DAILY_PER_USER))



# ---------------------------------------------------------------- telegram
def api(method, **params):
    """Plain Bot API call (no file upload)."""
    r = requests.post(f"{API}/{method}", data=params, timeout=60)
    try:
        return r.json()
    except Exception:
        return {"ok": False, "description": r.text[:300]}


def upload_via_worker(path, chat_id, kind="video"):
    """Upload through the Cloudflare Worker (its network is much faster than Render's)."""
    name = os.path.basename(path)
    ctype = "video/mp4"
    low = name.lower()
    if low.endswith((".mp3", ".m4a", ".opus", ".ogg")):
        ctype = "audio/mp4"
    elif low.endswith((".jpg", ".jpeg", ".png", ".webp")):
        ctype = "image/jpeg"
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except Exception as e:
        return {"ok": False, "description": f"read: {e}"}
    try:
        r = requests.post(YT_WORKER.rstrip("/") + "/upload", data=data, timeout=900,
                          headers={"x-bot-token": BOT_TOKEN, "x-chat-id": str(chat_id),
                                   "x-kind": kind, "x-filename": urllib.parse.quote(name),
                                   "content-type": ctype})
        d = r.json()
        print(f"worker upload {name} size={len(data)} recv_ms={d.get('recv_ms')} "
              f"send_ms={d.get('send_ms')} ok={d.get('ok')}", flush=True)
        return d
    except Exception as e:
        print("worker upload failed:", e, flush=True)
        return {"ok": False, "description": str(e)[:200]}


def api_upload(method, field, path, **params):
    """Multipart upload of one file."""
    with open(path, "rb") as fh:
        files = {field: (os.path.basename(path), fh)}
        r = requests.post(f"{API}/{method}", data=params, files=files, timeout=900)
    try:
        return r.json()
    except Exception:
        return {"ok": False, "description": r.text[:300]}


def reply(chat_id, text, reply_to=None, keyboard=None, markdown=False):
    p = {"chat_id": chat_id, "text": text[:4000], "disable_web_page_preview": "true"}
    if reply_to:
        p["reply_to_message_id"] = reply_to
        p["allow_sending_without_reply"] = "true"
    if markdown:
        p["parse_mode"] = "HTML"
    if keyboard:
        p["reply_markup"] = json.dumps(keyboard)
    return api("sendMessage", **p)


# ---------------------------------------------------------------- yt-dlp
def ytdlp_cmd(extra):
    cmd = [
        YTDLP, "--no-playlist", "--no-warnings", "--newline", "--no-part",
        "--no-mtime", "--socket-timeout", "25", "--retries", "3",
        "--fragment-retries", "3", "--concurrent-fragments", "4",
        "--ffmpeg-location", FFMPEG,
        "--restrict-filenames", "--trim-filenames", "80",
        "--paths", WORK, "--paths", f"temp:{WORK}",
        "--print", "after_move:__FILE__:%(filepath)s",
        "--print", "before_dl:__TITLE__:%(title)s",
        "--print", "before_dl:__DUR__:%(duration)s",
        "--print", "before_dl:__SIZE__:%(filesize,filesize_approx)s",
    ]
    if COOKIES and os.path.exists(COOKIES):
        cmd += ["--cookies", COOKIES]
    if POT_URL:
        cmd += ["--extractor-args", f"youtubepot-bgutilhttp:base_url={POT_URL}"]
    if shutil.which("node"):
        cmd += ["--js-runtimes", "node"]
    return cmd + extra


def run_ytdlp(url, extra, progress_cb=None):
    """Run yt-dlp, stream progress, return dict(ok, file, title, duration, err)."""
    cmd = ytdlp_cmd(extra + [url])
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1, errors="replace")
    info = {"file": None, "title": None, "duration": None, "size": None}
    err_lines = []
    for line in proc.stdout:
        line = line.rstrip()
        if line.startswith("__FILE__:"):
            info["file"] = line[9:]
        elif line.startswith("__TITLE__:"):
            info["title"] = line[10:]
        elif line.startswith("__DUR__:"):
            try:
                info["duration"] = float(line[8:])
            except ValueError:
                pass
        elif line.startswith("__SIZE__:"):
            try:
                info["size"] = int(float(line[9:]))
            except ValueError:
                pass
        elif line.startswith("[download]") and "%" in line:
            m = re.search(r"(\d{1,3}(?:\.\d)?)%", line)
            if m and progress_cb:
                progress_cb(float(m.group(1)))
        elif line.startswith("ERROR:"):
            err_lines.append(line[6:].strip())
        elif "ERROR:" in line:
            err_lines.append(line)
    proc.wait()
    info["ok"] = proc.returncode == 0 and bool(info["file"]) and os.path.exists(info["file"] or "")
    info["err"] = " | ".join(err_lines[-3:])[:600]
    return info


def probe(url):
    """Get title/duration/size without downloading."""
    cmd = ytdlp_cmd(["-J", "--no-download", url])
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if out.returncode != 0:
            return {"ok": False, "err": (out.stderr or out.stdout or "")[-600:]}
        data = json.loads(out.stdout.strip().splitlines()[-1])
        return {"ok": True, "title": data.get("title"), "duration": data.get("duration"),
                "extractor": data.get("extractor_key") or data.get("extractor")}
    except Exception as e:
        return {"ok": False, "err": str(e)[:300]}


# ---------------------------------------------------------------- media
# one invocation, internal fallbacks: re-running yt-dlp per format re-extracts the
# page each time and gets the IP throttled on YouTube
VIDEO_SELECTOR = (
    "bv*[filesize<40M]+ba[filesize<8M]/b[filesize<40M]"
    "/bv*[height<=720]+ba/b[height<=720]"
    "/bv*[height<=480]+ba/b[height<=480]"
    "/bv*+ba/b/worst"
)
SMALL_VIDEO_SELECTOR = "bv*[height<=360]+ba/b[height<=360]/worst"



# ---------------------------------------------------------------- suno
# Suno blocks yt-dlp outright, and its CDN serves encrypted audio, so the
# bytes on cdn*.suno.com are not playable. This public API returns a real MP3.
SUNO_API = os.environ.get("SUNO_API", "https://sunodownloader.ai/api/download").strip()
SUNO_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
           "(KHTML, like Gecko) Chrome/120 Safari/537.36")


def is_suno(url):
    return "suno.com/" in url or "suno.ai/" in url


def suno_title(url):
    """Song title from the share page: "<title>ورد داخل القلب by Awad khamis | Suno</title>."""
    try:
        r = requests.get(url, timeout=25, headers={"User-Agent": SUNO_UA})
        m = re.search(r"<title>(.*?)</title>", r.text or "", re.S)
        if m:
            t = html.unescape(m.group(1)).split("|")[0]
            t = re.sub(r"\s+by\s+.*$", "", t).strip()
            if t and "Suno" not in t:
                return t
    except Exception as e:
        print("suno title failed:", e, flush=True)
    return ""


def download_suno(url, progress_cb=None):
    last = "suno failed"
    for attempt in range(3):
        try:
            r = requests.get(SUNO_API, params={"url": url}, timeout=300,
                             headers={"User-Agent": SUNO_UA})
            body = r.content or b""
            if r.status_code == 200 and len(body) > 50000 and (body[:3] == b"ID3" or body[4:8] == b"ftyp"):
                title = suno_title(url) or "suno"
                safe = re.sub(r'[\\/:*?"<>|]+', " ", title).strip()[:80] or "suno"
                path = os.path.join(WORK, safe + ".mp3")
                with open(path, "wb") as fh:
                    fh.write(body)
                print(f"suno ok size={len(body)} title={safe}", flush=True)
                return {"ok": True, "file": path, "err": "", "duration": None}
            last = f"http {r.status_code} size {len(body)}"
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
        print(f"suno attempt {attempt + 1} failed: {last}", flush=True)
        time.sleep(2)
    return {"ok": False, "err": last}


# ---------------------------------------------------------------- clipto (free public API)
def _clipto_media(url):
    r = requests.post(CLIPTO_API, json={"url": url},
                      headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json",
                               "Content-Type": "application/json"}, timeout=45)
    d = r.json()
    if not d.get("success"):
        return None, d.get("error") or "clipto failed"
    return d, ""


def _fetch(url, dst, progress_cb=None, expected=None):
    with requests.get(url, stream=True, timeout=120,
                      headers={"User-Agent": "Mozilla/5.0"}) as r:
        r.raise_for_status()
        total = int(r.headers.get("Content-Length") or expected or 0)
        done = 0
        with open(dst, "wb") as fh:
            for chunk in r.iter_content(262144):
                if not chunk:
                    continue
                fh.write(chunk)
                done += len(chunk)
                if progress_cb and total:
                    progress_cb(min(99.0, done * 100.0 / total))
    return os.path.getsize(dst)


def youtube_via_clipto(url, mode, progress_cb=None):
    """Download YouTube without yt-dlp, through a free public API."""
    data, err = _clipto_media(url)
    if not data:
        return {"ok": False, "file": None, "err": err}
    medias = data.get("medias") or []
    audio = [m for m in medias if str(m.get("mimeType", "")).startswith("audio/")]
    video = [m for m in medias if str(m.get("mimeType", "")).startswith("video/")]
    title = re.sub(r"[^\w\- .]+", "_", (data.get("title") or "youtube"))[:60] or "youtube"

    def best_audio():
        pref = [m for m in audio if m.get("mimeType", "").startswith("audio/mp4")] or audio
        return max(pref, key=lambda m: int(m.get("bitrate") or 0)) if pref else None

    if mode == "audio":
        a = best_audio()
        if not a:
            return {"ok": False, "file": None, "err": "no audio stream"}
        raw = os.path.join(WORK, f"{title}.m4a")
        try:
            _fetch(a["url"], raw, progress_cb, a.get("contentLength"))
            out = os.path.join(WORK, f"{title}.mp3")
            subprocess.run([FFMPEG, "-y", "-i", raw, "-vn", "-c:a", "libmp3lame",
                            "-q:a", "4", out], capture_output=True, timeout=1800)
            os.remove(raw)
            if os.path.exists(out):
                return {"ok": True, "file": out, "err": ""}
        except Exception as e:
            return {"ok": False, "file": None, "err": f"audio fetch: {e}"[:200]}
        return {"ok": False, "file": None, "err": "audio convert failed"}

    if not video:
        return {"ok": False, "file": None, "err": "no video stream"}
    # prefer h264 mp4 (plays everywhere), highest bitrate under ~40 MB
    cands = [m for m in video if m.get("mimeType", "").startswith("video/mp4")]
    cands = [m for m in cands if "avc1" in m.get("mimeType", "")] or cands or video
    def size_of(m):
        try:
            return int(m.get("contentLength") or 0)
        except ValueError:
            return 0
    cands.sort(key=lambda m: (size_of(m) > 40 * 1024 * 1024, -int(m.get("bitrate") or 0)))
    v = cands[0]
    a = best_audio()
    vpath = os.path.join(WORK, f"{title}.video.mp4")
    apath = os.path.join(WORK, f"{title}.audio.m4a")
    try:
        _fetch(v["url"], vpath, progress_cb, v.get("contentLength"))
        if a:
            _fetch(a["url"], apath)
            out = os.path.join(WORK, f"{title}.mp4")
            subprocess.run([FFMPEG, "-y", "-i", vpath, "-i", apath, "-c", "copy",
                            "-movflags", "+faststart", out], capture_output=True, timeout=1800)
            for p in (vpath, apath):
                try:
                    os.remove(p)
                except OSError:
                    pass
            if os.path.exists(out):
                return {"ok": True, "file": out, "err": ""}
            return {"ok": False, "file": None, "err": "merge failed"}
        os.rename(vpath, os.path.join(WORK, f"{title}.mp4"))
        return {"ok": True, "file": os.path.join(WORK, f"{title}.mp4"), "err": ""}
    except Exception as e:
        return {"ok": False, "file": None, "err": f"video fetch: {e}"[:200]}


# ---------------------------------------------------------------- cloudflare worker (youtube)
def youtube_via_worker(url, mode, progress_cb=None, timeout=900):
    """Download YouTube through our Cloudflare Worker, which reaches the API from its own IP."""
    want = mode if mode in ("audio", "audio_low", "vhq") else "video"
    # clipto (behind the worker) fails intermittently: "Server error" or "media 403"
    # on roughly a third of calls for some videos. Retry here so a transient upstream
    # hiccup never reaches the user as a failed download.
    r = None
    last = "worker failed"
    for attempt in range(4):
        try:
            r = requests.post(YT_WORKER, json={"url": url, "mode": want}, timeout=(20, 120), stream=True)
        except Exception as e:
            last = f"worker: {e}"[:200]
            r = None
        else:
            if r.status_code != 200:
                last = f"worker {r.status_code}"
                r = None
            else:
                if "application/json" in (r.headers.get("content-type") or "").lower():
                    try:
                        last = str(r.json())[:200]
                    except Exception:
                        last = "worker json error"
                    r = None
                else:
                    break
        if attempt < 3:
            print(f"worker {want} retry {attempt + 1}: {last}", flush=True)
            time.sleep(1)
    if r is None:
        return {"ok": False, "file": None, "err": last}
    ctype = (r.headers.get("content-type") or "").lower()
    deadline = time.time() + (240 if want == "video" else 420)
    try:
        expected = int(r.headers.get("x-size") or 0)
    except Exception:
        expected = 0
    title = r.headers.get("x-title") or "youtube"
    try:
        title = urllib.parse.unquote(title)
    except Exception:
        pass
    title = re.sub(r"[^\w\- .]+", "_", title)[:60] or "youtube"
    if want == "audio":
        raw = os.path.join(WORK, title + ".worker.m4a")
        try:
            with open(raw, "wb") as fh:
                for ch in r.iter_content(262144):
                    if ch:
                        fh.write(ch)
                    if time.time() > deadline:
                        raise TimeoutError("worker stream too slow")
        except Exception as e:
            try:
                os.remove(raw)
            except OSError:
                pass
            return {"ok": False, "file": None, "err": f"worker dl: {e}"[:200]}
        try:
            got = os.path.getsize(raw)
        except OSError:
            got = 0
        if got < 10240:
            try:
                os.remove(raw)
            except OSError:
                pass
            return {"ok": False, "file": None, "err": f"worker sent {got} bytes"}
        out = os.path.join(WORK, title + ".worker.mp3")
        try:
            subprocess.run([FFMPEG, "-y", "-i", raw, "-vn", "-c:a", "libmp3lame",
                            "-q:a", "4", out], capture_output=True, timeout=1800)
        except Exception:
            pass
        try:
            os.remove(raw)
        except OSError:
            pass
        if os.path.exists(out) and os.path.getsize(out) > 1024:
            return {"ok": True, "file": out, "err": ""}
        return {"ok": False, "file": None, "err": "audio convert failed"}
    ext = ".mp4" if "mp4" in ctype else ".webm"
    dst = os.path.join(WORK, f"{title}.{want}{ext}")
    try:
        done = 0
        with open(dst, "wb") as fh:
            for ch in r.iter_content(262144):
                if ch:
                    fh.write(ch)
                    done += len(ch)
                    if progress_cb and expected:
                        progress_cb(min(99.0, done * 100.0 / expected))
                if time.time() > deadline:
                    raise TimeoutError("worker stream too slow")
    except Exception as e:
        return {"ok": False, "file": None, "err": f"worker dl: {e}"[:200]}
    if os.path.exists(dst) and os.path.getsize(dst) > 1024:
        return {"ok": True, "file": dst, "err": "",
                "has_audio": (r.headers.get("x-has-audio") or "1") == "1"}
    return {"ok": False, "file": None, "err": "empty media"}


def _worker_meta(url, mode="vhq"):
    """Ask the worker what it would send (size + itag) without downloading."""
    try:
        r = requests.post(YT_WORKER, json={"url": url, "mode": mode, "meta": True}, timeout=90)
        d = r.json()
        return d if d.get("ok") else {}
    except Exception:
        return {}


def youtube_hq(url, progress_cb):
    """High quality: video-only stream + audio stream, merged locally with ffmpeg."""
    meta = _worker_meta(url, "vhq")
    want = int(meta.get("size") or 0)
    v = youtube_via_worker(url, "vhq", progress_cb, timeout=600)
    if v.get("ok") and want and os.path.getsize(v["file"]) < want * 0.98:
        # incomplete stream (slow host cut it): try once more, then give up honestly
        print("hq incomplete: got", os.path.getsize(v["file"]), "of", want, flush=True)
        try:
            os.remove(v["file"])
        except OSError:
            pass
        v = youtube_via_worker(url, "vhq", progress_cb, timeout=600)
    if v.get("ok") and want and os.path.getsize(v["file"]) < want * 0.98:
        try:
            os.remove(v["file"])
        except OSError:
            pass
        return {"ok": False, "err": f"incomplete {os.path.getsize(v['file']) if os.path.exists(v['file']) else 0}/{want}"}
    if not v.get("ok"):
        return {"ok": False, "err": v.get("err")}
    # audio source: the small m4a track (fast, one extra call)
    a = youtube_via_worker(url, "audio_low", progress_cb, timeout=300)
    if not a.get("ok"):
        try:
            os.remove(v["file"])
        except OSError:
            pass
        return {"ok": False, "err": a.get("err")}
    base = os.path.splitext(v["file"])[0]
    out = base + ".hq.mp4"
    try:
        subprocess.run([FFMPEG, "-y", "-i", v["file"], "-i", a["file"],
                        "-map", "0:v:0", "-map", "1:a:0", "-c", "copy",
                        "-movflags", "+faststart", out],
                       capture_output=True, timeout=1800)
    except Exception as e:
        print("hq merge failed:", e, flush=True)
    for p in (v["file"], a["file"]):
        try:
            os.remove(p)
        except OSError:
            pass
    if os.path.exists(out) and os.path.getsize(out) > 1024:
        return {"ok": True, "file": out, "err": ""}
    return {"ok": False, "err": "merge failed"}


def download_video(url, progress_cb):
    if is_instagram(url):
        ig = instagram_media(url, progress_cb)
        if ig.get("ok"):
            return ig
    if is_youtube(url) and YT_HQ_ON:
        hq = youtube_hq(url, progress_cb)
        if hq.get("ok") and os.path.getsize(hq["file"]) <= MAX_UPLOAD:
            return {"ok": True, "file": hq["file"], "err": "", "duration": None}
        if hq.get("ok"):
            try:
                os.remove(hq["file"])
            except OSError:
                pass
            print("hq too big, falling back", flush=True)
        else:
            print("hq failed:", hq.get("err"), flush=True)
    if is_youtube(url):
        w = youtube_via_worker(url, "video", progress_cb)
        if w.get("ok") and w.get("has_audio", True):
            return {"ok": True, "file": w["file"], "err": "", "duration": None}
        if w.get("ok"):
            # video-only stream (the video has no progressive version): add the audio track
            a = youtube_via_worker(url, "audio_low", progress_cb) or {}
            if not a.get("ok"):
                a = youtube_via_worker(url, "audio", progress_cb)
            if a.get("ok"):
                out = w["file"] + ".merged.mp4"
                try:
                    subprocess.run([FFMPEG, "-y", "-i", w["file"], "-i", a["file"],
                                    "-map", "0:v:0", "-map", "1:a:0", "-c", "copy",
                                    "-movflags", "+faststart", out],
                                   capture_output=True, timeout=900)
                except Exception as e:
                    print("merge failed:", e, flush=True)
                for p2 in (w["file"], a["file"]):
                    try:
                        os.remove(p2)
                    except OSError:
                        pass
                if os.path.exists(out) and os.path.getsize(out) > 1024:
                    return {"ok": True, "file": out, "err": "", "duration": None}
            else:
                print("worker audio failed for merge:", a.get("err"), flush=True)
            try:
                os.remove(w["file"])
            except OSError:
                pass
        else:
            print("worker video failed:", w.get("err"), flush=True)
    if is_youtube(url) and CLIPTO_ON:
        c = youtube_via_clipto(url, "video", progress_cb)
        if c.get("ok"):
            return {"ok": True, "file": c["file"], "err": "", "duration": None}
        print("clipto video failed:", c.get("err"), flush=True)
    res = run_ytdlp(url, ["-f", VIDEO_SELECTOR, "--merge-output-format", "mp4"], progress_cb)
    if res.get("ok") and res.get("file") and os.path.getsize(res["file"]) > MAX_UPLOAD:
        # too big for Telegram: try a small copy, then let the caller compress
        big = res["file"]
        small = run_ytdlp(url, ["-f", SMALL_VIDEO_SELECTOR, "--merge-output-format", "mp4"], progress_cb)
        if small.get("ok") and small.get("file") and os.path.getsize(small["file"]) <= MAX_UPLOAD:
            try:
                os.remove(big)
            except OSError:
                pass
            return small
        return res
    return res


def _mp3_from_file(src, title):
    """Extract the audio track. Remux only (no re-encode) so it is instant on a slow CPU."""
    base = os.path.join(WORK, (title or "audio"))
    m4a = base + ".m4a"
    try:
        subprocess.run([FFMPEG, "-y", "-i", src, "-vn", "-c:a", "copy", m4a],
                       capture_output=True, timeout=600)
    except Exception:
        pass
    if os.path.exists(m4a) and os.path.getsize(m4a) > 1024:
        return {"ok": True, "file": m4a, "err": ""}
    mp3 = base + ".mp3"
    try:
        subprocess.run([FFMPEG, "-y", "-i", src, "-vn", "-c:a", "libmp3lame",
                        "-q:a", "4", mp3], capture_output=True, timeout=1800)
    except Exception as e:
        return {"ok": False, "file": None, "err": f"audio: {e}"[:200]}
    if os.path.exists(mp3) and os.path.getsize(mp3) > 1024:
        return {"ok": True, "file": mp3, "err": ""}
    return {"ok": False, "file": None, "err": "audio convert failed"}


def is_instagram(url):
    return "instagram.com/" in url or "instagr.am/" in url


IG_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
         "(KHTML, like Gecko) Chrome/120 Safari/537.36")


def _ig_code(url):
    m = re.search(r"instagram\.com/(?:[A-Za-z0-9_.]+/)?(?:reel|reels|p|tv|share/reel)/([A-Za-z0-9_-]+)", url)
    return m.group(1) if m else ""


def instagram_media(url, progress_cb=None):
    """Instagram refuses datacenter IPs without a login: try yt-dlp, then the public embed page."""
    code = _ig_code(url)
    res = run_ytdlp(url, ["-f", "mp4/best"], progress_cb)
    if res.get("ok") and res.get("file") and os.path.getsize(res["file"]) > 10240:
        return res
    print("ig ytdlp failed:", str(res.get("err"))[:160], flush=True)
    if not code:
        return {"ok": False, "file": None, "err": "no instagram shortcode in the link"}
    for path in ("https://www.instagram.com/p/%s/embed/captioned/" % code,
                 "https://www.instagram.com/reel/%s/embed/captioned/" % code):
        try:
            r = requests.get(path, timeout=40, headers={"User-Agent": IG_UA,
                                                        "Accept-Language": "en-US,en;q=0.9"})
        except Exception as e:
            print("ig embed page failed:", e, flush=True)
            continue
        body = r.text or ""
        m = re.search(r'https://[^"\\\s]+?\.mp4[^"\\\s]*', body)
        src = m.group(0) if m else ""
        if not src:
            m = re.search(r'"video_url":"(https:[^"]+)"', body)
            src = m.group(1) if m else ""
        src = src.replace("\\u0026", "&").replace("\\/", "/")
        if not src:
            print("ig embed: no media url (%s bytes)" % len(body), flush=True)
            continue
        dst = os.path.join(WORK, "ig_%s.mp4" % code)
        try:
            with requests.get(src, stream=True, timeout=180,
                              headers={"User-Agent": IG_UA}) as vr:
                if vr.status_code != 200:
                    print("ig media http", vr.status_code, flush=True)
                    continue
                with open(dst, "wb") as fh:
                    for ch in vr.iter_content(262144):
                        if ch:
                            fh.write(ch)
            if os.path.getsize(dst) > 10240:
                return {"ok": True, "file": dst, "err": "", "duration": None}
            os.remove(dst)
        except Exception as e:
            print("ig media dl failed:", e, flush=True)
    return {"ok": False, "file": None, "err": "instagram refused every route"}


def _audio_ok(p):
    """A download only counts when the file is really there and not empty."""
    try:
        return bool(p) and os.path.exists(p) and os.path.getsize(p) > 10240
    except OSError:
        return False


def download_audio(url, progress_cb):
    if is_instagram(url):
        ig = instagram_media(url, progress_cb)
        if ig.get("ok"):
            r = _mp3_from_file(ig["file"], "instagram_" + (_ig_code(url) or "clip"))
            try:
                os.remove(ig["file"])
            except OSError:
                pass
            if r.get("ok") and _audio_ok(r.get("file")):
                return r
            print("ig audio extract failed:", r.get("err"), flush=True)
    if is_youtube(url):
        a0 = youtube_via_worker(url, "audio", progress_cb)
        if a0.get("ok") and _audio_ok(a0.get("file")):
            title = re.sub(r"[^\w\- .]+", "_", os.path.splitext(os.path.basename(a0["file"]))[0])[:60]
            r0 = _mp3_from_file(a0["file"], title)
            try:
                os.remove(a0["file"])
            except OSError:
                pass
            if r0.get("ok") and _audio_ok(r0.get("file")):
                return r0
        # fallback: pull the progressive mp4 and extract its audio
        v = youtube_via_worker(url, "video", progress_cb)
        if v.get("ok") and v.get("has_audio", True) and _audio_ok(v.get("file")):
            title = re.sub(r"[^\w\- .]+", "_", os.path.splitext(os.path.basename(v["file"]))[0])[:60]
            r = _mp3_from_file(v["file"], title)
            try:
                os.remove(v["file"])
            except OSError:
                pass
            if r.get("ok") and _audio_ok(r.get("file")):
                return r
        w = youtube_via_worker(url, "audio", progress_cb)
        if w.get("ok") and _audio_ok(w.get("file")):
            return {"ok": True, "file": w["file"], "err": ""}
        print("worker audio failed:", w.get("err"), flush=True)
    if is_youtube(url) and CLIPTO_ON:
        c = youtube_via_clipto(url, "audio", progress_cb)
        if c.get("ok") and _audio_ok(c.get("file")):
            return {"ok": True, "file": c["file"], "err": ""}
        print("clipto audio failed:", c.get("err"), flush=True)
    return run_ytdlp(url, ["-f", "ba/b", "-x", "--audio-format", "mp3",
                           "--audio-quality", "4"], progress_cb)


def download_image(url):
    """Direct image fetch for image links yt-dlp does not handle well."""
    r = requests.get(url, timeout=60, stream=True,
                     headers={"User-Agent": "Mozilla/5.0 (Telegram downloader bot)"})
    ctype = r.headers.get("content-type", "")
    if r.status_code != 200 or not ctype.startswith("image/"):
        return None
    ext = ctype.split("/")[1].split(";")[0].replace("jpeg", "jpg")
    path = os.path.join(WORK, f"img_{int(time.time())}.{ext}")
    with open(path, "wb") as f:
        for chunk in r.iter_content(65536):
            f.write(chunk)
    return path if os.path.getsize(path) > 1000 else None


def compress_to_fit(src, duration, target=46 * 1024 * 1024):
    """Re-encode to roughly fit under the upload limit."""
    if not duration or duration <= 0:
        return None
    total_kbps = (target * 8 / duration) / 1000
    v_kbps = int(max(150, total_kbps - 96 - 8))
    if v_kbps < 120:
        return None
    dst = os.path.splitext(src)[0] + "_small.mp4"
    cmd = [FFMPEG, "-y", "-i", src, "-c:v", "libx264", "-preset", "veryfast",
           "-b:v", f"{v_kbps}k", "-maxrate", f"{int(v_kbps * 1.3)}k",
           "-bufsize", f"{int(v_kbps * 2)}k", "-vf", "scale=-2:min(720\\,ih)",
           "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", dst]
    try:
        subprocess.run(cmd, capture_output=True, timeout=1800)
    except Exception:
        return None
    if os.path.exists(dst) and 0 < os.path.getsize(dst) <= MAX_UPLOAD:
        return dst
    return None


def human(n):
    if not n:
        return "?"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


# ---------------------------------------------------------------- jobs
JOBS = queue.Queue()
JOB_ID = 0


def worker():
    while True:
        job = JOBS.get()
        try:
            handle_job(job)
        except Exception as e:
            traceback.print_exc()
            err = str(e)
            _err = err
            if "403" in err:
                reply(job["chat_id"],
                      "الفيديو ده يوتيوب رافض ينزّل منه دلوقتي (مشكلة من عندهم في الفيديو نفسه).\n"
                      "جرّب لينك تاني، أو لو عايز الأغنية صوت بس قوللي وأنا أحاول أجيبهالك بطريقة تانية.",
                      job["msg_id"])
            elif is_youtube(job.get("url", "")):
                reply(job["chat_id"],
                      "تحميل يوتيوب واقف مؤقتاً عندي (الخدمة اللي بستخدمها وقعت).\n"
                      "هحاول تاني لوحدي، ولو لسه واقف ابعت اللينك بعد نص ساعة.",
                      job["msg_id"])
            elif any(k in err for k in ("Sign in to confirm", "not a bot", "player response")):
                reply(job["chat_id"],
                      "يوتيوب رفض الطلب من السيرفر دلوقتي (حماية البوتات). جرّب تاني بعد دقيقة، "
                      "ولو كرر معاك قوللي وأنا أظبط الحساب.", job["msg_id"])
            else:
                reply(job["chat_id"], f"مقدرتش أنزّل اللينك ده:\n{err[:200]}", job["msg_id"])
        finally:
            JOBS.task_done()


def is_youtube(url):
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    return host.endswith("youtube.com") or host.endswith("youtu.be") or host.endswith("youtube-nocookie.com")


def helper_alive():
    """True when the user's PC helper polled us recently."""
    return time.time() - HELPER["ts"] < 120


def queue_youtube_job(job):
    JOB_SEQ["n"] += 1
    item = {"id": JOB_SEQ["n"], "url": job["url"], "chat_id": job["chat_id"],
            "message_id": job["msg_id"], "mode": job["mode"], "ts": time.time()}
    JOBS_YT.append(item)
    del JOBS_YT[:-20]
    return item["id"]


def handle_job(job):
    url, mode = job["url"], job["mode"]
    chat_id, msg_id = job["chat_id"], job["msg_id"]
    _t0 = time.time()
    files = []
    sent = 0
    _err = ""
    try:
        JOBS_LOG.append({"url": url, "mode": mode, "stage": "start", "ts": time.time()})
        del JOBS_LOG[:-40]
    except Exception:
        pass

    if is_youtube(url) and not os.environ.get("CLIPTO_FIRST", "1") == "1":
        if helper_alive():
            queue_youtube_job(job)
            reply(chat_id, "⏳ بعت الطلب لكمبيوترك، هينزّل ويبعتهولك هنا.", msg_id)
        else:
            reply(chat_id,
                  "يوتيوب محظور على السيرفر، ومحتاج كمبيوترك يكون شغال:\n"
                  "افتح برنامج «T7meel Helper» على الكمبيوتر وسيبه مفتوح، وبعدها ابعت اللينك تاني.",
                  msg_id)
        return

    status_id = api("sendMessage", chat_id=chat_id, text="⏳ بحمّل...",
                    reply_to_message_id=msg_id,
                    allow_sending_without_reply="true")["result"]["message_id"]
    last_edit = [0.0]

    def progress(pct):
        now = time.time()
        if now - last_edit[0] < 4:
            return
        last_edit[0] = now
        bar_len = 10
        filled = int(pct / 100 * bar_len)
        bar = "█" * filled + "░" * (bar_len - filled)
        api("editMessageText", chat_id=chat_id, message_id=status_id,
            text=f"⏳ بحمّل... {bar} {pct:.0f}%")

    files = []
    try:
        if is_suno(url):
            res = download_suno(url, progress)
            if not res.get("ok"):
                raise RuntimeError(res.get("err") or "فشل تحميل الأغنية من سونو")
            files = [res["file"]]
        elif mode == "image":
            path = download_image(url)
            if path:
                files = [path]
            else:
                res = download_video(url, progress)
                if res.get("ok"):
                    files = [res["file"]]
                else:
                    raise RuntimeError(res.get("err") or "تعذر تحميل الصورة")
        elif mode == "audio":
            res = download_audio(url, progress)
            if not res.get("ok"):
                if is_youtube(url) and helper_alive():
                    queue_youtube_job(job)
                    api("deleteMessage", chat_id=chat_id, message_id=status_id)
                    reply(chat_id, "⏳ يوتيوب رفض على السيرفر، بعت الطلب لكمبيوترك.", msg_id)
                    return
                raise RuntimeError(res.get("err") or "فشل التحميل")
            files = [res["file"]]
        else:
            res = download_video(url, progress)
            if not res.get("ok"):
                if is_youtube(url) and helper_alive():
                    queue_youtube_job(job)
                    api("deleteMessage", chat_id=chat_id, message_id=status_id)
                    reply(chat_id, "⏳ يوتيوب رفض على السيرفر، بعت الطلب لكمبيوترك.", msg_id)
                    return
                raise RuntimeError(res.get("err") or "فشل التحميل")
            path = res["file"]
            if os.path.getsize(path) > FREE_MAX_MB * 1024 * 1024:
                try:
                    os.remove(path)
                except OSError:
                    pass
                api("deleteMessage", chat_id=chat_id, message_id=status_id)
                reply(chat_id,
                      f"الملف أكبر من {FREE_MAX_MB} ميجا، وده حد النسخة المجانية.\n"
                      f"ابعت اللينك تاني واختار «🎵 صوت» — الصوت بيوصل لحد 49 ميجا.", msg_id)
                return
            if os.path.getsize(path) > MAX_UPLOAD:
                api("editMessageText", chat_id=chat_id, message_id=status_id,
                    text="⏳ الملف كبير، بضغطه عشان يعدي حد تليجرام (50 ميجا)...")
                small = compress_to_fit(path, res.get("duration"))
                if small:
                    files = [small]
                else:
                    # fall back to audio so he still gets something
                    a = download_audio(url, progress)
                    files = [a["file"]] if a.get("ok") else [path]
            else:
                files = [path]

        api("deleteMessage", chat_id=chat_id, message_id=status_id)
        t_up = time.time()
        try:
            JOBS_LOG.append({"url": url, "mode": mode,
                             "files": [os.path.basename(f) for f in files if f],
                             "size": sum(os.path.getsize(f) for f in files if f and os.path.exists(f)),
                             "dl_secs": round(t_up - _t0, 1), "ts": time.time()})
            del JOBS_LOG[:-40]
        except Exception:
            pass
        try:
            api("editMessageText", chat_id=chat_id, message_id=status_id,
                text="⏳ برفع الملف لتليجرام...")
        except Exception:
            pass
        sent = 0
        for f in files:
            if not f or not os.path.exists(f) or os.path.getsize(f) == 0:
                try:
                    JOBS_LOG.append({"url": url, "mode": mode, "stage": "missing-file",
                                     "file": os.path.basename(f) if f else "",
                                     "ts": time.time()})
                    del JOBS_LOG[:-40]
                except Exception:
                    pass
                print("missing file for", url, f, flush=True)
                continue
            size = os.path.getsize(f)
            name = os.path.basename(f)
            if size > MAX_UPLOAD:
                reply(chat_id, f"الملف {human(size)} أكبر من حد تليجرام 50 ميجا ومقدرتش أصغّره.\n"
                               f"جرّب الصوت بس: /start ثم اللينك واختار «صوت».", msg_id)
                continue
            low = f.lower()
            kind = ("photo" if low.endswith((".jpg", ".jpeg", ".png", ".webp", ".gif"))
                    else "audio" if low.endswith((".mp3", ".m4a", ".opus", ".ogg", ".flac", ".wav"))
                    else "video")
            if size > 1500000:
                wr = upload_via_worker(f, chat_id, kind)
                if wr.get("ok"):
                    sent += 1
                    continue
                print("falling back to direct upload:", wr.get("description"), flush=True)
            if kind == "photo":
                r = api_upload("sendPhoto", "photo", f, chat_id=chat_id,
                               reply_to_message_id=msg_id)
            elif low.endswith((".mp3", ".m4a", ".opus", ".ogg", ".flac", ".wav")):
                r = api_upload("sendAudio", "audio", f, chat_id=chat_id,
                               reply_to_message_id=msg_id)
            else:
                kb = None
                if is_youtube(url) and mode == "video" and len("hq|" + url) <= 64:
                    kb = json.dumps({"inline_keyboard": [[
                        {"text": "⬆️ جودة أعلى", "callback_data": "hq|" + url}]]})
                r = api_upload("sendVideo", "video", f, chat_id=chat_id,
                               reply_to_message_id=msg_id, supports_streaming="true",
                               **({"reply_markup": kb} if kb else {}))
                if not r.get("ok"):
                    r = api_upload("sendDocument", "document", f, chat_id=chat_id,
                                   reply_to_message_id=msg_id)
            if r.get("ok"):
                sent += 1
            else:
                reply(chat_id, f"وصل الملف بس مش قدر يتبعت: {r.get('description', '')[:200]}", msg_id)
        try:
            if sent:
                with QUOTA_LOCK:
                    QUOTA['files'] = QUOTA.get('files', 0) + 1
                    QUOTA['day_files'] = QUOTA.get('day_files', 0) + (1 if QUOTA.get('date') == _today() else 0)
                    quota_save()
            JOBS_LOG.append({"url": url, "mode": mode, "stage": "sent", "sent": sent,
                             "dl_secs": round(t_up - _t0, 1), "up_secs": round(time.time() - t_up, 1),
                             "total": round(time.time() - _t0, 1), "ts": time.time()})
            del JOBS_LOG[:-40]
        except Exception:
            pass
        if not sent:
            if is_instagram(url):
                reply(chat_id,
                      "إنستجرام مش بيرد على السيرفر من غير تسجيل دخول.\n"
                      "اللينكات العامة (ريلز وبوستات) هي اللي بتشتغل، ولو الحساب خاص مش هينفع.", msg_id)
            else:
                reply(chat_id, "مقدرتش أطلع ملف من اللينك ده.", msg_id)
    except Exception as e:
        _err = f"{type(e).__name__}: {e}"
        raise
    finally:
        try:
            if not sent:
                JOBS_LOG.append({"url": url, "mode": mode, "stage": "no-file",
                                 "secs": round(time.time() - _t0, 1), "ts": time.time(),
                                 "err": str(_err)[:180]})
                del JOBS_LOG[:-40]
        except Exception:
            pass
        for f in files:
            if f and os.path.exists(f):
                try:
                    os.remove(f)
                except OSError:
                    pass




# ---------------------------------------------------------------- selftest
YT_CLIENTS = ["", "android_vr", "web_safari", "mweb", "tv", "ios", "android"]


def yt_client_matrix(url):
    """Log which YouTube player clients still work from this host (diagnostic)."""
    for c in YT_CLIENTS:
        extra = ["-J", "--no-download"]
        if c:
            extra = ["--extractor-args", f"youtube:player_client={c}"] + extra
        t0 = time.time()
        try:
            out = subprocess.run(ytdlp_cmd(extra + [url]), capture_output=True, text=True, timeout=120)
            dt = time.time() - t0
            if out.returncode == 0:
                print(f"YTCLIENT OK client={c or 'default'} secs={dt:.1f}", flush=True)
            else:
                err = (out.stderr or out.stdout or "").strip().splitlines()
                print(f"YTCLIENT FAIL client={c or 'default'} secs={dt:.1f} :: {err[-1][:200] if err else ''}", flush=True)
        except Exception as e:
            print(f"YTCLIENT EXC client={c or 'default'} {e}", flush=True)


def self_test():
    """Startup check: can this host actually download? Logs only, no user impact."""
    if os.environ.get("SELFTEST", "1") != "1":
        return
    urls = [u.strip() for u in os.environ.get(
        "SELFTEST_URLS",
        "https://www.youtube.com/watch?v=BaW_jenozKc,https://soundcloud.com/forss/flickermood",
    ).split(",") if u.strip()]
    if os.environ.get("YT_MATRIX", "1") == "1" and urls:
        yt_client_matrix(urls[0])
    for u in urls:
        t0 = time.time()
        try:
            r = download_video(u, lambda p: None)
            dt = time.time() - t0
            if r.get("ok") and r.get("file") and os.path.exists(r["file"]):
                print(f"SELFTEST OK {u} size={os.path.getsize(r['file'])} secs={dt:.1f}", flush=True)
                try:
                    os.remove(r["file"])
                except OSError:
                    pass
            else:
                print(f"SELFTEST FAIL {u} secs={dt:.1f} err={r.get('err')}", flush=True)
        except Exception as e:
            print(f"SELFTEST EXC {u} {e}", flush=True)

JOBS_LOG = []
KA = {"n": 0, "ts": 0.0}

# ---------------------------------------------------------------- handlers
WELCOME = (
    "أهلاً 👋\n\n"
    "أنا بوت تحميل وتنزيل الفيديو والاغاني.\n\n"
    "ابعتلي أي لينك وأنا أنزّله لك:\n"
    "• تحميل فيديو من يوتيوب، فيسبوك، إنستجرام، تيك توك، تويتر/X\n"
    "• تنزيل فيديو تيك توك بدون علامة مائية، وريلز إنستجرام، وشورتس يوتيوب\n"
    "• تحميل اغاني وتنزيل صوت من الفيديو (MP3)\n"
    "• تحميل اغاني سونو (Suno) بجودتها الأصلية\n"
    "• ساوند كلاود، فيميو، ديلي موشن، بنترست، وأغلب مواقع الفيديو والصوت والصور\n\n"
    "هسألك تحب فيديو ولا صوت، وبعدين أبعتلك الملف هنا.\n"
    "الحد الأقصى لتليجرام 50 ميجا، ولو أكبر بضغطه أو أبعتلك الصوت."
)

HELP = (
    "طريقة الاستخدام:\n"
    "1) ابعت اللينك (فيديو أو أغنية أو صورة).\n"
    "2) اختار: 🎬 فيديو / 🎵 صوت.\n"
    "3) استنى الملف.\n\n"
    "المواقع المدعومة: يوتيوب وشورتس، تيك توك بدون علامة مائية، إنستجرام ريلز، "
    "فيسبوك، تويتر/X، بنترست، ساوند كلاود، فيميو، ديلي موشن، سونو، وأغلب مواقع الفيديو.\n\n"
    "أوامر: /start /help /stats /limit\n"
    "لو اللينك مش شغال، ممكن الموقع محتاج تسجيل دخول، قوللي وأنا أشوف."
)


def hq_job(url, chat_id, msg_id):
    """Download a higher-quality YouTube copy in the background and send it."""
    t0 = time.time()
    try:
        r = youtube_hq(url, lambda p: None)
        if not r.get("ok"):
            print("hq job failed:", r.get("err"), flush=True)
            try:
                JOBS_LOG.append({"url": url, "mode": "hq-fail", "err": str(r.get("err"))[:160],
                                 "secs": round(time.time() - t0, 1), "ts": time.time()})
                del JOBS_LOG[:-40]
            except Exception:
                pass
            reply(chat_id, "معلش، الجودة الأعلى فشلت دلوقتي. نسخة 360p اللي فوق زي ما هي.", msg_id)
            return
        f = r["file"]
        size = os.path.getsize(f)
        if size > MAX_UPLOAD:
            reply(chat_id, "الجودة الأعلى حجمها أكبر من حد تليجرام (50 ميجا)، سبتلك نسخة 360p.", msg_id)
            try:
                os.remove(f)
            except OSError:
                pass
            return
        try:
            JOBS_LOG.append({"url": url, "mode": "hq", "files": [os.path.basename(f)],
                             "size": size, "secs": round(time.time() - t0, 1), "ts": time.time()})
            del JOBS_LOG[:-40]
        except Exception:
            pass
        resp = api_upload("sendVideo", "video", f, chat_id=chat_id,
                          reply_to_message_id=msg_id, supports_streaming="true")
        if not resp.get("ok"):
            api_upload("sendDocument", "document", f, chat_id=chat_id,
                       reply_to_message_id=msg_id)
        try:
            os.remove(f)
        except OSError:
            pass
    except Exception as e:
        print("hq job exc:", e, flush=True)
        try:
            JOBS_LOG.append({"url": url, "mode": "hq-exc", "err": f"{type(e).__name__}: {str(e)[:140]}",
                             "secs": round(time.time() - t0, 1), "ts": time.time()})
            del JOBS_LOG[:-40]
        except Exception:
            pass
        try:
            reply(chat_id, "معلش، الجودة الأعلى فشلت دلوقتي. نسخة 360p اللي فوق زي ما هي.", msg_id)
        except Exception:
            pass


def handle_update(u):
    if "callback_query" in u:
        cq = u["callback_query"]
        uid = cq["from"]["id"]
        data = cq.get("data", "")
        if ALLOWED and uid not in ALLOWED:
            api("answerCallbackQuery", callback_query_id=cq["id"], text="البوت ده خاص.")
            return
        mode, _, url = data.partition("|")
        chat_id = cq["message"]["chat"]["id"]
        msg_id = cq["message"]["message_id"]
        if mode == "hq":
            api("answerCallbackQuery", callback_query_id=cq["id"], text="بدأت ✅")
            api("editMessageReplyMarkup", chat_id=chat_id, message_id=msg_id)
            reply(chat_id, "بدأت أجيب الجودة الأعلى — بتاخد نص دقيقة تقريباً. الفيديو الجديد هيوصلك لوحده.", msg_id)
            threading.Thread(target=hq_job, args=(url, chat_id, msg_id), daemon=True).start()
            return
        api("answerCallbackQuery", callback_query_id=cq["id"], text="بدأت ✅")
        api("editMessageReplyMarkup", chat_id=chat_id, message_id=msg_id)
        global JOB_ID
        JOB_ID += 1
        JOBS.put({"url": url, "mode": mode, "chat_id": cq["message"]["chat"]["id"],
                  "msg_id": cq["message"]["message_id"]})
        return

    msg = u.get("message") or u.get("edited_message")
    if not msg:
        return
    chat_id = msg["chat"]["id"]
    uid = msg.get("from", {}).get("id")
    text = (msg.get("text") or msg.get("caption") or "").strip()

    if ALLOWED and uid not in ALLOWED:
        reply(chat_id, "البوت ده خاص بصاحبه 🙏")
        return

    if text.startswith("/start"):
        reply(chat_id, WELCOME)
        return
    if text.startswith("/help"):
        reply(chat_id, HELP)
        return
    if text.strip() == "/diag":
        reply(chat_id, "بجرب التحميل على السيرفر دلوقتي… النتيجة هتوصلك في رسالة.")
        threading.Thread(target=self_test, daemon=True).start()
        return
    if text.startswith("/id"):
        reply(chat_id, f"chat id: {chat_id}")
        return
    if text.startswith("/stats"):
        reply(chat_id, stats_text())
        return
    if text.startswith("/limit") or text.startswith("/quota"):
        reply(chat_id, f"فاضلك {quota_left(uid)} تحميل النهاردة.")
        return

    urls = URL_RE.findall(text)
    if not urls:
        reply(chat_id, "ابعتلي لينك بس وأنا أنزّله لك 👌")
        return

    ok_rate, wait = rate_ok(uid)
    if not ok_rate:
        reply(chat_id, f"استنى {wait} ثانية بين الطلبات.")
        return
    ok_q, why = quota_take(uid)
    if not ok_q:
        if why == 'global':
            reply(chat_id, "البوت وصل لحد الاستخدام النهاردة. جرّب بكرة 🙏")
        else:
            reply(chat_id, f"خلصت حدك النهاردة ({DAILY_PER_USER} تحميلات). ارجع بكرة 🙏")
        return

    url = urls[0].rstrip(").,،؟!")
    if is_suno(url):
        JOB_ID += 1
        JOBS.put({"url": url, "mode": "audio", "chat_id": chat_id, "msg_id": msg["message_id"]})
        return
    kb = {"inline_keyboard": [[
        {"text": "🎬 فيديو", "callback_data": f"video|{url}"},
        {"text": "🎵 صوت", "callback_data": f"audio|{url}"},
    ]]}
    reply(chat_id, f"اللينك:\n{url}\n\nتحب أنزّله إزاي؟", msg["message_id"], keyboard=kb)


def get_updates(offset, timeout=50):
    try:
        r = requests.get(f"{API}/getUpdates",
                         params={"offset": offset, "timeout": timeout,
                                 "allowed_updates": json.dumps(["message", "callback_query"])},
                         timeout=timeout + 20)
        return r.json()
    except Exception:
        return {"ok": False}


# ---------------------------------------------------------------- health
class Health(BaseHTTPRequestHandler):
    def do_POST(self):
        if not (self.path.startswith("/done") or self.path.startswith("/enqueue")):
            self.send_response(404)
            self.end_headers()
            return
        try:
            n = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            body = {}
        if HELPER_SECRET and body.get("secret") != HELPER_SECRET:
            self.send_response(403)
            self.end_headers()
            return
        if self.path.startswith("/enqueue"):
            jid = queue_youtube_job({"url": body.get("url", ""), "chat_id": body.get("chat_id"),
                                     "msg_id": body.get("message_id", 1),
                                     "mode": body.get("mode", "video")})
            print("enqueued:", jid, body.get("url"), flush=True)
        else:
            INFLIGHT.pop(body.get("id"), None)
            print("helper done:", body.get("id"), "ok=", body.get("ok"),
                  (body.get("error") or "")[:120], flush=True)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok":true}')

    def do_GET(self):
        if self.path.startswith("/probe"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if HELPER_SECRET and (q.get("secret") or [""])[0] != HELPER_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            target = (q.get("url") or [""])[0]
            method = (q.get("method") or ["get"])[0].lower()
            data = json.loads((q.get("data") or ["{}"])[0] or "{}")
            out = {"url": target, "method": method}
            try:
                headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122 Safari/537.36",
                           "Accept": "application/json, text/plain, */*"}
                as_json = (q.get("json") or ["0"])[0] == "1"
                if method == "post" and as_json:
                    r = requests.post(target, json=data, headers=headers, timeout=40)
                elif method == "post":
                    r = requests.post(target, data=data, headers=headers, timeout=40)
                else:
                    r = requests.get(target, params=data, headers=headers, timeout=40)
                out["status"] = r.status_code
                out["snippet"] = r.text[:400]
            except Exception as e:
                out["error"] = f"{type(e).__name__}: {str(e)[:160]}"
            body = json.dumps(out, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/health"):
            KA["n"] += 1
            KA["ts"] = time.time()
            body = b"t7meel bot running"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/ka"):
            KA["n"] += 1
            KA["ts"] = time.time()
            body = json.dumps({"count": KA["n"], "ts": KA["ts"]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/last"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if HELPER_SECRET and (q.get("secret") or [""])[0] != HELPER_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            body = json.dumps({"jobs": JOBS_LOG[-10:]}, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/sim"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if HELPER_SECRET and (q.get("secret") or [""])[0] != HELPER_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            job = {"url": (q.get("url") or [""])[0],
                   "mode": (q.get("mode") or ["video"])[0],
                   "chat_id": int((q.get("chat_id") or ["0"])[0] or 0),
                   "msg_id": int((q.get("msg_id") or ["0"])[0] or 0)}
            if job["mode"] == "ig-probe":
                def _probe_ig(u=job["url"]):
                    t0 = time.time()
                    r = download_video(u, None)
                    sz = os.path.getsize(r["file"]) if r.get("ok") and r.get("file") and os.path.exists(r["file"]) else 0
                    try:
                        if r.get("file") and os.path.exists(r["file"]):
                            os.remove(r["file"])
                    except OSError:
                        pass
                    JOBS_LOG.append({"url": u, "mode": "ig-probe", "size": sz,
                                     "err": str(r.get("err"))[:160],
                                     "secs": round(time.time() - t0, 1), "ts": time.time()})
                    del JOBS_LOG[:-40]
                threading.Thread(target=_probe_ig, daemon=True).start()
            elif job["mode"] == "vhq":
                def _probe_vhq(u=job["url"]):
                    t0 = time.time()
                    r = youtube_via_worker(u, "vhq", None, timeout=600)
                    sz = os.path.getsize(r["file"]) if r.get("ok") and r.get("file") and os.path.exists(r["file"]) else 0
                    try:
                        if r.get("file") and os.path.exists(r["file"]):
                            os.remove(r["file"])
                    except OSError:
                        pass
                    JOBS_LOG.append({"url": u, "mode": "vhq-probe", "size": sz,
                                     "err": str(r.get("err"))[:120],
                                     "secs": round(time.time() - t0, 1), "ts": time.time()})
                threading.Thread(target=_probe_vhq, daemon=True).start()
            elif job["mode"] == "hq":
                threading.Thread(target=hq_job, args=(job["url"], job["chat_id"], job["msg_id"]),
                                 daemon=True).start()
            else:
                threading.Thread(target=handle_job, args=(job,), daemon=True).start()
            body = json.dumps({"started": True, "job": job}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/yt"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if HELPER_SECRET and (q.get("secret") or [""])[0] != HELPER_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            target = (q.get("url") or [""])[0]
            mode = (q.get("mode") or ["video"])[0]
            t0 = time.time()
            try:
                r = download_audio(target, lambda p: None) if mode == "audio" else download_video(target, lambda p: None)
                out = {"ok": bool(r.get("ok")), "err": (r.get("err") or "")[:400],
                       "size": os.path.getsize(r["file"]) if r.get("ok") and r.get("file") and os.path.exists(r["file"]) else 0,
                       "secs": round(time.time() - t0, 1)}
                if out["size"]:
                    try:
                        os.remove(r["file"])
                    except OSError:
                        pass
            except Exception as e:
                out = {"ok": False, "err": f"{type(e).__name__}: {str(e)[:300]}", "secs": round(time.time() - t0, 1)}
            body = json.dumps(out, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/pending"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            if HELPER_SECRET and (q.get("secret") or [""])[0] != HELPER_SECRET:
                self.send_response(403)
                self.end_headers()
                return
            HELPER["ts"] = time.time()
            job = JOBS_YT.pop(0) if JOBS_YT else {}
            if job:
                job["tries"] = job.get("tries", 0)
                INFLIGHT[job["id"]] = job
            body = json.dumps(job, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"t7meel bot running")

    def log_message(self, *a):
        pass


def serve_health():
    try:
        HTTPServer(("0.0.0.0", PORT), Health).serve_forever()
    except Exception as e:
        print("health server:", e, flush=True)


# ---------------------------------------------------------------- main
def requeue_sweeper():
    """Put a job back if the helper took it and never reported back (once)."""
    while True:
        time.sleep(120)
        now = time.time()
        for jid, job in list(INFLIGHT.items()):
            if now - job.get("ts", now) > 600:
                INFLIGHT.pop(jid, None)
                if job.get("tries", 0) < 1:
                    job["tries"] = job.get("tries", 0) + 1
                    JOBS_YT.append(job)
                    print("requeued:", jid, flush=True)
                else:
                    print("dropped after retry:", jid, flush=True)


def self_ping(url):
    """Free hosts sleep without inbound traffic; ping our own public URL to stay awake."""
    while True:
        time.sleep(300)
        try:
            requests.get(url.rstrip("/") + "/health", timeout=30)
        except Exception:
            pass


def main():
    quota_load()
    me = api("getMe")
    print("bot:", me.get("result", {}).get("username"), flush=True)
    threading.Thread(target=serve_health, daemon=True).start()
    _pub = (os.environ.get("PUBLIC_URL") or os.environ.get("RENDER_EXTERNAL_URL") or "").strip()
    if _pub:
        threading.Thread(target=self_ping, args=(_pub,), daemon=True).start()
        print("self-ping on", _pub, flush=True)
    for _ in range(MAX_CONCURRENT):
        threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=requeue_sweeper, daemon=True).start()
    threading.Thread(target=self_test, daemon=True).start()

    offset = 0
    while True:
        data = get_updates(offset)
        if not data.get("ok"):
            time.sleep(3)
            continue
        for u in data.get("result", []):
            offset = u["update_id"] + 1
            try:
                handle_update(u)
            except Exception:
                traceback.print_exc()


if __name__ == "__main__":
    main()
