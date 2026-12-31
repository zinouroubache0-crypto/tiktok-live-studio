"""
TikTok Live Studio — streaming server.

Takes videos uploaded through the studio web app, builds an ffmpeg
pipeline (playlist loop + burned-in overlays), and pushes RTMP to TikTok.

Endpoints:
  GET  /                       service info
  GET  /health                 liveness + stream state
  POST /api/upload             multipart video upload
  GET  /api/videos             list uploaded videos (+ probe metadata)
  GET  /api/videos/{id}/file   stream a video back (preview in the studio)
  DELETE /api/videos/{id}
  GET  /api/playlist           current playlist + mode + queue
  POST /api/playlist           set playlist {videos:[ids], mode, queue:[ids]}
  GET  /api/overlays           current overlay config
  POST /api/overlays           set overlay config
  POST /api/logo               upload a logo/watermark image
  DELETE /api/logo
  GET  /api/schedule           scheduled start/stop
  POST /api/schedule           set schedule {start_at, stop_at} (ISO 8601)
  GET  /api/live-source        live-source presets + current selection
  POST /api/live-source        select a live source {kind, url?} (resolves it)
  POST /api/live-source/resolve  force re-resolve of the current live source
  POST /api/stream/start       {rtmp_url, stream_key} (key optional if saved)
  POST /api/stream/stop
  GET  /api/stream/status      state, uptime, bitrate, fps, dropped frames

Live sources (NASA ISS, USGS Kilauea, custom YouTube live / .m3u8) are
resolved server-side with yt-dlp: YouTube live URLs expire and are tied
to this server's IP, so the URL is re-resolved fresh at every GO LIVE
and on every auto-restart. The resolved HLS URL is never returned by
any endpoint. yt-dlp is required (see requirements.txt).

SECURITY: the stream key is stored server-side only (data/stream.json,
mode 0600, or the STREAM_KEY env var). It is NEVER returned by any
endpoint and NEVER written to logs. API responses carry only the RTMP
host (no key). The ffmpeg command line on this host does contain the
key (ffmpeg needs the full RTMP URL); that is visible only to someone
with shell access to this server, never to the studio web app.
"""

import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------- setup
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
UPLOAD_DIR = BASE_DIR / "uploads"
TXT_DIR = BASE_DIR / "txt"
for d in (DATA_DIR, UPLOAD_DIR, TXT_DIR):
    d.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("tiktok-live-studio")

app = FastAPI(title="TikTok Live Studio — streaming server")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

ALLOWED_VIDEO_EXTS = {".mp4", ".mov", ".mkv", ".webm", ".m4v"}
ALLOWED_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp"}
MAX_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024  # 2 GB

FONT_REGULAR = "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf"
FONT_BOLD = "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf"
if not Path(FONT_REGULAR).exists():
    FONT_REGULAR = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
if not Path(FONT_BOLD).exists():
    FONT_BOLD = FONT_REGULAR

# ---------------------------------------------------------------- state
PLAYLIST_FILE = DATA_DIR / "playlist.json"
OVERLAYS_FILE = DATA_DIR / "overlays.json"
SCHEDULE_FILE = DATA_DIR / "schedule.json"
CREDS_FILE = DATA_DIR / "stream.json"
LOGO_FILE = DATA_DIR / "logo.png"
LIVE_SOURCE_FILE = DATA_DIR / "live_source.json"

# Live-source presets. page_url is the pinned official live stream;
# if it ever goes dead the resolver falls back to the channel's live tab
# (NASA) or a live search (USGS). Both are US federal public domain:
# free to reuse with credit, never use the agency logo as your branding.
LIVE_PRESETS = {
    "nasa_iss": {
        "name": "NASA ISS — Earth from Orbit",
        "description": "Live view of Earth from a camera on the International Space Station.",
        "credit": "Footage: NASA",
        "page_url": "https://www.youtube.com/watch?v=-7rurBIgjgw",
        "channel_url": "https://www.youtube.com/@NASA/streams",
        "match": "International Space Station",
    },
    "usgs_kilauea": {
        "name": "USGS Kilauea Volcano",
        "description": "Live volcano cam — Halemaʻumaʻu crater, Kilauea, Hawaii.",
        "credit": "Footage: USGS — U.S. Geological Survey",
        "page_url": "https://www.youtube.com/watch?v=HggWKlZv9yk",
        "search": "Kilauea volcano live USGS",
        "match": "Kilauea",
    },
}
LIVE_CACHE_TTL_S = 3 * 3600  # resolved HLS URLs expire after a few hours

DEFAULT_OVERLAYS = {
    "lower_third": {"enabled": True, "title": "Welcome to the live!", "subtitle": "Follow for more"},
    "ticker": {"enabled": True, "text": "Follow • Share • Send a gift • ", "speed": 120},
    "live_badge": {"enabled": True},
    "logo": {"enabled": False},
    "follower_goal": {"enabled": True, "label": "FOLLOWERS", "current": 0, "target": 1000},
    "gift_goal": {"enabled": False, "label": "GIFT GOAL", "current": 0, "target": 100},
    "cta": {"enabled": True, "messages": ["Tap Follow!", "Share this LIVE!", "Send a gift!"], "interval_s": 8},
    "brb": {"enabled": False},
    "countdown": {"enabled": False, "seconds": 60},
    "cover_bar": {"enabled": False, "position": "bottom", "height": 90},
}

_stream_lock = threading.Lock()
ffmpeg_proc: subprocess.Popen | None = None
stream_state = {
    "state": "offline",  # offline | starting | live | error
    "started_at": None,
    "uptime_s": 0,
    "bitrate_kbps": 0,
    "fps": 0,
    "frames": 0,
    "dropped_frames": 0,
    "restarts": 0,
    "error": None,
    "rtmp_host": None,
    "mode": "playlist",  # playlist | live
    "live_kind": None,
    "live_label": None,
}
_stop_requested = False


def _load_json(path: Path, default):
    try:
        if path.exists():
            return json.loads(path.read_text())
    except Exception:
        log.warning("could not read %s, using defaults", path)
    return default


def _save_json(path: Path, obj, mode: int = 0o644):
    path.write_text(json.dumps(obj, indent=2))
    os.chmod(path, mode)


def get_playlist():
    return _load_json(PLAYLIST_FILE, {"videos": [], "mode": "loop", "queue": []})


def get_overlays():
    saved = _load_json(OVERLAYS_FILE, {})
    merged = json.loads(json.dumps(DEFAULT_OVERLAYS))
    for k, v in saved.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k].update(v)
        else:
            merged[k] = v
    return merged


def get_schedule():
    return _load_json(SCHEDULE_FILE, {"start_at": None, "stop_at": None})


def get_creds():
    """Stream credentials, server-side only. Env vars win over the file."""
    url = os.environ.get("RTMP_URL", "")
    key = os.environ.get("STREAM_KEY", "")
    if CREDS_FILE.exists():
        try:
            saved = json.loads(CREDS_FILE.read_text())
            url = url or saved.get("rtmp_url", "")
            key = key or saved.get("stream_key", "")
        except Exception:
            pass
    return {"rtmp_url": url, "stream_key": key}


def save_creds(rtmp_url: str, stream_key: str):
    _save_json(CREDS_FILE, {"rtmp_url": rtmp_url, "stream_key": stream_key}, mode=0o600)


def mask_host(rtmp_url: str) -> str:
    """Return only the host part of an RTMP URL, never any key material."""
    m = re.match(r"^(rtmps?://[^/]+)", rtmp_url or "")
    return m.group(1) if m else ""


def get_live_source():
    """Saved live-source selection (kind + resolved HLS URL + metadata)."""
    return _load_json(LIVE_SOURCE_FILE, {"kind": None, "url": None, "page_url": None,
                                         "resolved_url": None, "resolved_at": 0,
                                         "name": None, "credit": None})


def save_live_source(live: dict):
    _save_json(LIVE_SOURCE_FILE, live, mode=0o600)


def public_live_info(live: dict) -> dict:
    """What the API may return about a live source — never the resolved URL."""
    return {
        "kind": live.get("kind"),
        "url": live.get("url"),
        "page_url": live.get("page_url"),
        "name": live.get("name"),
        "credit": live.get("credit"),
        "resolved": bool(live.get("resolved_url"))
        and (time.time() - float(live.get("resolved_at") or 0)) < LIVE_CACHE_TTL_S,
        "resolved_at": live.get("resolved_at"),
    }


def _norm(s: str) -> str:
    import unicodedata
    return "".join(c for c in unicodedata.normalize("NFKD", s or "")
                   if not unicodedata.combining(c)).lower()


def _ytdlp_json(args: list, timeout: int = 120) -> dict:
    out = subprocess.run(
        [sys.executable, "-m", "yt_dlp", "--no-warnings", "--no-check-certificates"] + args,
        capture_output=True, text=True, timeout=timeout)
    if out.returncode != 0:
        raise ValueError(f"yt-dlp failed: {(out.stderr or out.stdout).strip()[-300:]}")
    try:
        return json.loads(out.stdout or "{}")
    except Exception:
        raise ValueError("yt-dlp returned unparseable output")


def _ytdlp_get_url(page_url: str, timeout: int = 120) -> str:
    """Resolve a YouTube live page to its direct HLS (.m3u8) URL."""
    out = subprocess.run(
        [sys.executable, "-m", "yt_dlp", "--no-warnings", "--no-check-certificates",
         "-g", "-f", "best[height<=720]/best", page_url],
        capture_output=True, text=True, timeout=timeout)
    if out.returncode != 0:
        raise ValueError(f"could not resolve {page_url}: {(out.stderr or out.stdout).strip()[-300:]}")
    url = (out.stdout or "").strip().splitlines()[0] if (out.stdout or "").strip() else ""
    if not url.startswith("http"):
        raise ValueError(f"resolver returned no playable URL for {page_url}")
    return url


def _find_live_on_channel(channel_url: str, match: str, timeout: int = 120) -> str:
    """First currently-live video on a channel whose title matches."""
    data = _ytdlp_json(["--flat-playlist", "-J", channel_url], timeout=timeout)
    for e in data.get("entries", []) or []:
        if e and e.get("live_status") == "is_live" and _norm(match) in _norm(e.get("title")):
            return f"https://www.youtube.com/watch?v={e['id']}"
    raise ValueError(f"no live stream matching {match!r} on {channel_url}")


def _find_live_by_search(query: str, match: str, timeout: int = 120) -> str:
    data = _ytdlp_json(["--flat-playlist", "-J", f"ytsearch5:{query}"], timeout=timeout)
    for e in data.get("entries", []) or []:
        if e and e.get("live_status") == "is_live" and _norm(match) in _norm(e.get("title")):
            return f"https://www.youtube.com/watch?v={e['id']}"
    raise ValueError(f"no live stream matching {match!r} for search {query!r}")


def probe_stream(url: str, timeout: int = 45) -> dict:
    """ffprobe a remote (HLS) URL. Returns {has_audio, width, height}."""
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries",
             "stream=codec_type,codec_name,width,height",
             "-of", "json", url],
            capture_output=True, text=True, timeout=timeout)
        data = json.loads(out.stdout or "{}")
        streams = data.get("streams", [])
        video = next((s for s in streams if s.get("codec_type") == "video"), {})
        audio = next((s for s in streams if s.get("codec_type") == "audio"), None)
        if not video:
            raise ValueError("no video stream found")
        return {"has_audio": audio is not None, "width": video.get("width"),
                "height": video.get("height")}
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"stream probe failed: {exc}")


def resolve_live_url(kind: str | None = None, url: str | None = None, force: bool = False) -> dict:
    """Resolve a live source to a fresh, verified HLS URL.

    YouTube live URLs expire within hours and are tied to this server's
    IP, so callers must re-resolve (force=True) at every GO LIVE and on
    every auto-restart. With no kind given, the saved selection is used.
    Raises ValueError with an honest message when the source cannot be
    resolved — never returns a dead URL.
    """
    if kind is None:
        saved = get_live_source()
        kind = saved.get("kind")
        url = url or saved.get("url")
    if not kind:
        raise ValueError("no live source selected")
    if kind == "custom_url":
        page_url = (url or "").strip()
        if not page_url:
            raise ValueError("a custom source needs a URL")
        if ".m3u8" in page_url:
            probe_stream(page_url)
            return {"kind": kind, "url": page_url, "page_url": page_url,
                    "resolved_url": page_url, "resolved_at": time.time(),
                    "name": "Custom live stream", "credit": None}
        if "youtube.com" in page_url or "youtu.be" in page_url:
            meta = _ytdlp_json(["-J", "--no-playlist", page_url])
            if meta.get("live_status") != "is_live":
                raise ValueError("that YouTube video is not a live stream right now")
            resolved = _ytdlp_get_url(page_url)
            probe_stream(resolved)
            title = meta.get("title") or "Custom live stream"
            return {"kind": kind, "url": page_url, "page_url": page_url,
                    "resolved_url": resolved, "resolved_at": time.time(),
                    "name": title[:80], "credit": None}
        raise ValueError("custom source must be a YouTube live URL or a direct .m3u8 URL")

    preset = LIVE_PRESETS.get(kind)
    if not preset:
        raise ValueError(f"unknown live source {kind!r}")
    if not force:
        cached = get_live_source()
        if (cached.get("kind") == kind and cached.get("resolved_url")
                and (time.time() - float(cached.get("resolved_at") or 0)) < LIVE_CACHE_TTL_S):
            return cached
    # Pinned official stream first; fall back to the channel/search.
    page_url = preset["page_url"]
    errors = []
    try:
        resolved = _ytdlp_get_url(page_url)
    except ValueError as exc:
        errors.append(str(exc))
        try:
            if preset.get("channel_url"):
                page_url = _find_live_on_channel(preset["channel_url"], preset["match"])
            else:
                page_url = _find_live_by_search(preset["search"], preset["match"])
            resolved = _ytdlp_get_url(page_url)
        except ValueError as exc2:
            errors.append(str(exc2))
            raise ValueError(f"could not resolve {preset['name']}: " + " | ".join(errors))
    probe_stream(resolved)
    return {"kind": kind, "url": None, "page_url": page_url,
            "resolved_url": resolved, "resolved_at": time.time(),
            "name": preset["name"], "credit": preset["credit"]}


# ---------------------------------------------------------------- ffprobe
def probe_video(path: Path):
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries",
             "format=duration,size", "-show_entries",
             "stream=codec_type,codec_name,width,height",
             "-of", "json", str(path)],
            capture_output=True, text=True, timeout=60,
        )
        data = json.loads(out.stdout or "{}")
        fmt = data.get("format", {})
        streams = data.get("streams", [])
        video = next((s for s in streams if s.get("codec_type") == "video"), {})
        audio = next((s for s in streams if s.get("codec_type") == "audio"), None)
        return {
            "duration": float(fmt.get("duration") or 0),
            "size": int(fmt.get("size") or path.stat().st_size),
            "width": video.get("width"),
            "height": video.get("height"),
            "has_audio": audio is not None,
        }
    except Exception as exc:
        log.warning("probe failed for %s: %s", path, exc)
        return {"duration": 0, "size": path.stat().st_size, "width": None,
                "height": None, "has_audio": False}


def video_record(path: Path):
    meta = probe_video(path)
    return {"id": path.stem, "filename": path.name, **meta}


# ---------------------------------------------------------------- overlays
def _write_text_file(name: str, text: str) -> Path:
    p = TXT_DIR / name
    p.write_text(text or "", encoding="utf-8")
    return p


def _esc_filter(s: str) -> str:
    """Escape a value inside an ffmpeg filter option (colons, quotes)."""
    return s.replace("\\", "\\\\").replace("'", "\\'").replace(":", "\\:")


def build_filter(overlays: dict, logo_path: Path | None, credit: str | None = None) -> str:
    """Build the filter_complex video chain. Returns the full -filter_complex
    string (video only; audio is mapped separately)."""
    parts = []
    label = "v0"
    parts.append(
        "[0:v]scale=720:1280:force_original_aspect_ratio=increase,"
        "crop=720:1280,fps=30,format=yuv420p[v0]"
    )
    n = 0

    def nxt():
        nonlocal n
        n += 1
        return f"v{n}"

    # --- Cover bar (hides burned-in source text, e.g. a webcam's caption) ---
    # Applied first so every other overlay draws on top of it.
    cb = overlays.get("cover_bar", {})
    if cb.get("enabled"):
        height = max(40, min(400, int(cb.get("height", 90))))
        y = 0 if cb.get("position") == "top" else 1280 - height
        out = nxt()
        parts.append(
            f"[{label}]drawbox=x=0:y={y}:w=720:h={height}:color=black:t=fill[{out}]"
        )
        label = out

    # --- Be Right Back full-screen (applied at GO LIVE time) ---
    if overlays.get("brb", {}).get("enabled"):
        out = nxt()
        parts.append(
            f"[{label}]drawbox=x=0:y=0:w=720:h=1280:color=black@0.85:t=fill,"
            f"drawtext=fontfile={_esc_filter(FONT_BOLD)}:text='BE RIGHT BACK':"
            f"fontsize=64:fontcolor=white:x=(w-text_w)/2:y=(h-text_h)/2-40,"
            f"drawtext=fontfile={_esc_filter(FONT_REGULAR)}:"
            f"text='The stream continues shortly':fontsize=32:fontcolor=white:"
            f"x=(w-text_w)/2:y=(h-text_h)/2+40[{out}]"
        )
        label = out

    # --- LIVE badge (top-left) ---
    if overlays.get("live_badge", {}).get("enabled", True):
        out = nxt()
        parts.append(
            f"[{label}]drawtext=fontfile={_esc_filter(FONT_BOLD)}:text='• LIVE':"
            f"fontsize=36:fontcolor=white:box=1:boxcolor=red@0.9:boxborderw=16:"
            f"x=30:y=30[{out}]"
        )
        label = out

    # --- Logo watermark (top-right) ---
    if overlays.get("logo", {}).get("enabled") and logo_path and logo_path.exists():
        out = nxt()
        parts.append(f"[1:v]scale=120:-1[logo]")
        parts.append(f"[{label}][logo]overlay=x=W-w-30:y=30[{out}]")
        label = out

    # --- Source credit (live sources only; public-domain attribution) ---
    if credit:
        _write_text_file("credit.txt", str(credit))
        out = nxt()
        parts.append(
            f"[{label}]drawtext=fontfile={_esc_filter(FONT_REGULAR)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'credit.txt'))}':reload=1:"
            f"fontsize=24:fontcolor=white:box=1:boxcolor=black@0.6:boxborderw=10:"
            f"x=w-text_w-30:y=170[{out}]"
        )
        label = out

    # --- Countdown (first N seconds of the stream) ---
    cd = overlays.get("countdown", {})
    if cd.get("enabled") and int(cd.get("seconds", 60)) > 0:
        secs = int(cd["seconds"])
        out = nxt()
        # eif expressions need their colons/commas escaped inside the filter
        mm = f"%{{eif\\:({secs}-t)/60\\:d}}"
        ss = f"%{{eif\\:mod({secs}-t\\,60)\\:d\\:2}}"
        parts.append(
            f"[{label}]drawtext=fontfile={_esc_filter(FONT_BOLD)}:"
            f"text='STARTING IN {mm}\\:{ss}':fontsize=52:fontcolor=white:"
            f"box=1:boxcolor=black@0.6:boxborderw=20:"
            f"x=(w-text_w)/2:y=560:enable='lt(t\\,{secs})'[{out}]"
        )
        label = out

    # --- Follower goal bar ---
    fg = overlays.get("follower_goal", {})
    if fg.get("enabled"):
        cur = float(fg.get("current", 0))
        tgt = float(fg.get("target", 1000)) or 1000
        frac = max(0.0, min(1.0, cur / tgt))
        fill_w = int(300 * frac)
        lab = str(fg.get("label", "FOLLOWERS"))
        _write_text_file("goal_f.txt", f"{lab}  {int(cur)}/{int(tgt)}")
        out = nxt()
        parts.append(
            f"[{label}]drawbox=x=40:y=1010:w=300:h=16:color=black@0.6:t=fill,"
            f"drawbox=x=40:y=1010:w={fill_w}:h=16:color=red:t=fill,"
            f"drawtext=fontfile={_esc_filter(FONT_BOLD)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'goal_f.txt'))}':reload=1:"
            f"fontsize=26:fontcolor=white:x=40:y=975[{out}]"
        )
        label = out

    # --- Gift goal bar ---
    gg = overlays.get("gift_goal", {})
    if gg.get("enabled"):
        cur = float(gg.get("current", 0))
        tgt = float(gg.get("target", 100)) or 100
        frac = max(0.0, min(1.0, cur / tgt))
        fill_w = int(300 * frac)
        lab = str(gg.get("label", "GIFT GOAL"))
        _write_text_file("goal_g.txt", f"{lab}  {int(cur)}/{int(tgt)}")
        out = nxt()
        parts.append(
            f"[{label}]drawbox=x=380:y=1010:w=300:h=16:color=black@0.6:t=fill,"
            f"drawbox=x=380:y=1010:w={fill_w}:h=16:color=gold:t=fill,"
            f"drawtext=fontfile={_esc_filter(FONT_BOLD)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'goal_g.txt'))}':reload=1:"
            f"fontsize=26:fontcolor=white:x=380:y=975[{out}]"
        )
        label = out

    # --- Rotating CTA (text file reloaded; rotator thread rewrites it) ---
    cta = overlays.get("cta", {})
    if cta.get("enabled"):
        msgs = cta.get("messages") or ["Tap Follow!"]
        _write_text_file("cta.txt", str(msgs[0]))
        out = nxt()
        parts.append(
            f"[{label}]drawtext=fontfile={_esc_filter(FONT_BOLD)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'cta.txt'))}':reload=1:"
            f"fontsize=38:fontcolor=white:box=1:boxcolor=black@0.6:boxborderw=16:"
            f"x=(w-text_w)/2:y=900[{out}]"
        )
        label = out

    # --- Lower third ---
    lt = overlays.get("lower_third", {})
    if lt.get("enabled"):
        _write_text_file("lower.txt", str(lt.get("title", "")))
        _write_text_file("lower_sub.txt", str(lt.get("subtitle", "")))
        out = nxt()
        parts.append(
            f"[{label}]drawbox=x=0:y=1080:w=720:h=110:color=black@0.65:t=fill,"
            f"drawtext=fontfile={_esc_filter(FONT_BOLD)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'lower.txt'))}':reload=1:"
            f"fontsize=40:fontcolor=white:x=40:y=1095,"
            f"drawtext=fontfile={_esc_filter(FONT_REGULAR)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'lower_sub.txt'))}':reload=1:"
            f"fontsize=30:fontcolor=white:x=40:y=1145[{out}]"
        )
        label = out

    # --- Scrolling ticker (very bottom) ---
    tk = overlays.get("ticker", {})
    if tk.get("enabled"):
        _write_text_file("ticker.txt", str(tk.get("text", "")))
        speed = int(tk.get("speed", 120))
        out = nxt()
        parts.append(
            f"[{label}]drawtext=fontfile={_esc_filter(FONT_REGULAR)}:"
            f"textfile='{_esc_filter(str(TXT_DIR / 'ticker.txt'))}':reload=1:"
            f"fontsize=34:fontcolor=white:box=1:boxcolor=black@0.7:boxborderw=10:"
            f"x=w-mod(t*{speed}\\,w+tw):y=h-70[{out}]"
        )
        label = out

    parts.append(f"[{label}]null[vout]")
    return ";".join(parts)


# ---------------------------------------------------------------- ffmpeg run
def build_playlist_file(pl: dict) -> Path:
    """Concat list: 'up next' queue first, then the playlist order.
    In shuffle mode the playlist order is shuffled once at GO LIVE."""
    import random

    videos = list(pl.get("videos", []))
    if pl.get("mode") == "shuffle":
        random.shuffle(videos)
    ordered = list(pl.get("queue", [])) + videos
    seen, final = set(), []
    for vid in ordered:
        if vid not in seen:
            seen.add(vid)
            final.append(vid)
    lines = []
    for vid in final:
        p = UPLOAD_DIR / f"{vid}.mp4"
        if not p.exists():
            for ext in ALLOWED_VIDEO_EXTS:
                cand = UPLOAD_DIR / f"{vid}{ext}"
                if cand.exists():
                    p = cand
                    break
        if p.exists():
            lines.append(f"file '{p}'")
    if not lines:
        raise ValueError("playlist is empty — upload a video first")
    lst = TXT_DIR / "playlist.txt"
    lst.write_text("\n".join(lines) + "\n")
    return lst


def build_ffmpeg_cmd(rtmp_url: str, stream_key: str, overlays: dict) -> list:
    pl = get_playlist()
    lst = build_playlist_file(pl)
    logo_path = LOGO_FILE if (overlays.get("logo", {}).get("enabled") and LOGO_FILE.exists()) else None

    inputs = ["ffmpeg", "-hide_banner", "-loglevel", "info"]
    # -re is essential for LIVE: read the playlist at native frame rate.
    # Without it ffmpeg pushes the looped file as fast as it can encode
    # (~2.7x realtime in testing) and floods the RTMP ingest.
    if pl.get("mode") == "loop":
        inputs += ["-re", "-stream_loop", "-1"]
    else:
        inputs += ["-re"]
    inputs += ["-f", "concat", "-safe", "0", "-i", str(lst)]
    if logo_path:
        inputs += ["-i", str(logo_path)]

    # Audio: use the first video's audio track if it has one, else silence.
    # (The concat demuxer needs consistent streams, so we go by clip 1.)
    first_file = None
    for line in lst.read_text().splitlines():
        m = re.match(r"file '(.+)'", line)
        if m:
            first_file = Path(m.group(1))
            break
    has_audio = bool(first_file) and probe_video(first_file).get("has_audio")
    if not has_audio:
        inputs += ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=44100"]

    filt = build_filter(overlays, logo_path)
    cmd = inputs + [
        "-filter_complex", filt,
        "-map", "[vout]",
        "-map", "0:a:0" if has_audio else f"{2 if logo_path else 1}:a:0",
        "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
        "-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "5000k",
        "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100",
        "-f", "flv",
        rtmp_url.rstrip("/") + "/" + stream_key,
    ]
    return cmd


def build_live_ffmpeg_cmd(rtmp_url: str, stream_key: str, overlays: dict, live: dict) -> list:
    """ffmpeg command for a live HLS source. No -re: a live input is
    already realtime. HLS reconnect options keep it alive across
    segment hiccups; the monitor re-resolves the URL on hard failures."""
    resolved = live["resolved_url"]
    meta = probe_stream(resolved)
    logo_path = LOGO_FILE if (overlays.get("logo", {}).get("enabled") and LOGO_FILE.exists()) else None

    inputs = ["ffmpeg", "-hide_banner", "-loglevel", "info",
              "-reconnect", "1", "-reconnect_streamed", "1",
              "-reconnect_delay_max", "5",
              "-i", resolved]
    if logo_path:
        inputs += ["-i", str(logo_path)]
    has_audio = bool(meta.get("has_audio"))
    if not has_audio:
        inputs += ["-f", "lavfi", "-i", "anullsrc=channel_layout=stereo:sample_rate=44100"]

    filt = build_filter(overlays, logo_path, credit=live.get("credit"))
    audio_index = 0 if has_audio else (2 if logo_path else 1)
    cmd = inputs + [
        "-filter_complex", filt,
        "-map", "[vout]",
        "-map", f"{audio_index}:a:0",
        "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
        "-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "5000k",
        "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100",
        "-f", "flv",
        rtmp_url.rstrip("/") + "/" + stream_key,
    ]
    return cmd


def _build_current_cmd(creds: dict) -> list:
    """Build the ffmpeg command for the current stream mode. Live mode
    re-resolves the source URL fresh (tokens expire within hours)."""
    overlays = get_overlays()
    with _stream_lock:
        mode = stream_state.get("mode", "playlist")
    if mode == "live":
        live = resolve_live_url(force=True)
        save_live_source(live)
        return build_live_ffmpeg_cmd(creds["rtmp_url"], creds["stream_key"], overlays, live)
    return build_ffmpeg_cmd(creds["rtmp_url"], creds["stream_key"], overlays)


def _safe_cmd_for_log(cmd: list, stream_key: str) -> str:
    return " ".join(c.replace(stream_key, "***") if stream_key else c for c in cmd)


_PROGRESS_RE = re.compile(
    r"frame=\s*(\d+)\s+fps=\s*([\d.]+).*?time=(\d+:\d+:\d+\.\d+)\s+bitrate=\s*([\d.]+)kbits/s"
)


def _monitor_ffmpeg(proc: subprocess.Popen, cmd_key: str, restarts: int = 0):
    """Read ffmpeg stderr, update stats, auto-restart on unexpected exit."""
    global ffmpeg_proc
    while True:
        line = proc.stderr.readline() if proc.stderr else ""
        if not line:
            break
        m = _PROGRESS_RE.search(line)
        if m:
            with _stream_lock:
                stream_state["frames"] = int(m.group(1))
                try:
                    stream_state["fps"] = float(m.group(2))
                except ValueError:
                    pass
                try:
                    stream_state["bitrate_kbps"] = float(m.group(4))
                except ValueError:
                    pass
                if stream_state.get("started_at"):
                    stream_state["uptime_s"] = int(time.time() - stream_state["started_at"])
        if "drop=" in line:
            dm = re.search(r"drop=(\d+)", line)
            if dm:
                with _stream_lock:
                    stream_state["dropped_frames"] = int(dm.group(1))
    # ffmpeg exited
    rc = proc.wait()
    with _stream_lock:
        intentional = _stop_requested
    if intentional:
        return
    log.warning("ffmpeg exited unexpectedly (rc=%s); auto-restart %d/5", rc, restarts + 1)
    if restarts >= 5:
        with _stream_lock:
            stream_state["state"] = "error"
            stream_state["error"] = f"ffmpeg exited repeatedly (last rc={rc})"
        return
    time.sleep(min(3 * (2 ** restarts), 30))
    with _stream_lock:
        if _stop_requested or stream_state["state"] != "live":
            return
        restarts += 1
        stream_state["restarts"] = restarts
    creds = get_creds()
    overlays = get_overlays()
    try:
        cmd = _build_current_cmd(creds)
    except Exception as exc:
        with _stream_lock:
            stream_state["state"] = "error"
            stream_state["error"] = str(exc)
        return
    proc2 = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                             stderr=subprocess.PIPE, text=True, bufsize=1)
    with _stream_lock:
        globals()["ffmpeg_proc"] = proc2
    _monitor_ffmpeg(proc2, cmd_key, restarts)


def _cta_rotator():
    """Rewrite cta.txt every interval so the on-screen CTA rotates."""
    idx = 0
    while True:
        time.sleep(1)
        with _stream_lock:
            live = stream_state["state"] == "live"
        if not live:
            time.sleep(4)
            continue
        overlays = get_overlays()
        cta = overlays.get("cta", {})
        if not cta.get("enabled"):
            continue
        msgs = cta.get("messages") or ["Tap Follow!"]
        interval = max(3, int(cta.get("interval_s", 8)))
        idx = (idx + 1) % len(msgs)
        _write_text_file("cta.txt", str(msgs[idx]))
        time.sleep(max(1, interval - 1))


def _scheduler():
    """Auto start/stop from the saved schedule (checked every 15 s)."""
    while True:
        try:
            sched = get_schedule()
            start_at, stop_at = sched.get("start_at"), sched.get("stop_at")
            now = datetime.now(timezone.utc)
            with _stream_lock:
                state = stream_state["state"]
            if stop_at and state == "live":
                try:
                    stop_dt = datetime.fromisoformat(stop_at.replace("Z", "+00:00"))
                    if now >= stop_dt:
                        log.info("schedule: stopping stream")
                        _do_stop()
                except ValueError:
                    pass
            if start_at and state in ("offline", "error"):
                try:
                    start_dt = datetime.fromisoformat(start_at.replace("Z", "+00:00"))
                    if start_dt <= now and (not stop_at or now < datetime.fromisoformat(stop_at.replace("Z", "+00:00"))):
                        creds = get_creds()
                        if creds["rtmp_url"] and creds["stream_key"]:
                            log.info("schedule: starting stream")
                            _do_start(creds["rtmp_url"], creds["stream_key"])
                        else:
                            log.warning("schedule: start time reached but no stream credentials saved")
                except ValueError:
                    pass
        except Exception as exc:
            log.warning("scheduler error: %s", exc)
        time.sleep(15)


def _do_start(rtmp_url: str, stream_key: str, mode: str = "playlist"):
    global ffmpeg_proc, _stop_requested
    with _stream_lock:
        if stream_state["state"] == "live":
            raise ValueError("stream is already live")
        stream_state["state"] = "starting"
        stream_state["error"] = None
        _stop_requested = False
    overlays = get_overlays()
    live = None
    if mode == "live":
        live = resolve_live_url(force=True)
        save_live_source(live)
        cmd = build_live_ffmpeg_cmd(rtmp_url, stream_key, overlays, live)
        log.info("starting live ffmpeg: source=%s", live.get("kind"))
    else:
        cmd = build_ffmpeg_cmd(rtmp_url, stream_key, overlays)
    log.info("starting ffmpeg: %s", _safe_cmd_for_log(cmd, stream_key))
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE, text=True, bufsize=1)
    with _stream_lock:
        ffmpeg_proc = proc
        stream_state["state"] = "live"
        stream_state["started_at"] = time.time()
        stream_state["uptime_s"] = 0
        stream_state["bitrate_kbps"] = 0
        stream_state["fps"] = 0
        stream_state["frames"] = 0
        stream_state["dropped_frames"] = 0
        stream_state["restarts"] = 0
        stream_state["rtmp_host"] = mask_host(rtmp_url)
        stream_state["mode"] = mode
        stream_state["live_kind"] = live.get("kind") if live else None
        stream_state["live_label"] = live.get("name") if live else None
    threading.Thread(target=_monitor_ffmpeg, args=(proc, stream_key), daemon=True).start()
    return {"state": "live", "rtmp_host": mask_host(rtmp_url), "mode": mode,
            "live_kind": live.get("kind") if live else None}


def _do_stop():
    global ffmpeg_proc, _stop_requested
    with _stream_lock:
        _stop_requested = True
        proc = ffmpeg_proc
        ffmpeg_proc = None
        stream_state["state"] = "offline"
        stream_state["started_at"] = None
        stream_state["uptime_s"] = 0
        stream_state["bitrate_kbps"] = 0
        stream_state["rtmp_host"] = None
        stream_state["mode"] = "playlist"
        stream_state["live_kind"] = None
        stream_state["live_label"] = None
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    return {"state": "offline"}


threading.Thread(target=_cta_rotator, daemon=True).start()
threading.Thread(target=_scheduler, daemon=True).start()


# ---------------------------------------------------------------- API models
class PlaylistIn(BaseModel):
    videos: list[str] = Field(default_factory=list)
    mode: str = "loop"
    queue: list[str] = Field(default_factory=list)


class OverlaysIn(BaseModel):
    lower_third: dict = Field(default_factory=dict)
    ticker: dict = Field(default_factory=dict)
    live_badge: dict = Field(default_factory=dict)
    logo: dict = Field(default_factory=dict)
    follower_goal: dict = Field(default_factory=dict)
    gift_goal: dict = Field(default_factory=dict)
    cta: dict = Field(default_factory=dict)
    brb: dict = Field(default_factory=dict)
    countdown: dict = Field(default_factory=dict)
    cover_bar: dict = Field(default_factory=dict)


class LiveSourceIn(BaseModel):
    kind: str
    url: str | None = None


class ScheduleIn(BaseModel):
    start_at: str | None = None
    stop_at: str | None = None


class StartIn(BaseModel):
    rtmp_url: str | None = None
    stream_key: str | None = None
    mode: str = "playlist"  # playlist (uploaded videos) or live (live source)


# ---------------------------------------------------------------- API
@app.get("/")
def root():
    return {"service": "tiktok-live-studio", "status": "ok",
            "streaming": stream_state["state"] == "live"}


@app.get("/health")
def health():
    with _stream_lock:
        st = dict(stream_state)
    return {"status": "ok", "streaming": st["state"] == "live", **st}


@app.post("/api/upload")
async def upload_video(file: UploadFile = File(...)):
    ext = Path(file.filename or "").suffix.lower()
    if ext not in ALLOWED_VIDEO_EXTS:
        raise HTTPException(400, f"unsupported video type {ext!r} — use mp4/mov/mkv/webm")
    vid = uuid.uuid4().hex[:12]
    dest = UPLOAD_DIR / f"{vid}{ext}"
    size = 0
    with dest.open("wb") as out:
        while True:
            chunk = await file.read(1024 * 1024)
            if not chunk:
                break
            size += len(chunk)
            if size > MAX_UPLOAD_BYTES:
                dest.unlink(missing_ok=True)
                raise HTTPException(413, "file too large (2 GB max)")
            out.write(chunk)
    rec = video_record(dest)
    return {"ok": True, **rec}


@app.get("/api/videos")
def list_videos():
    out = []
    for p in sorted(UPLOAD_DIR.iterdir()):
        if p.suffix.lower() in ALLOWED_VIDEO_EXTS and p.is_file():
            out.append(video_record(p))
    return {"videos": out}


@app.get("/api/videos/{vid}/file")
def video_file(vid: str):
    for ext in ALLOWED_VIDEO_EXTS:
        p = UPLOAD_DIR / f"{vid}{ext}"
        if p.exists():
            return FileResponse(p, media_type="video/mp4", filename=p.name)
    raise HTTPException(404, "video not found")


@app.delete("/api/videos/{vid}")
def delete_video(vid: str):
    removed = False
    for ext in ALLOWED_VIDEO_EXTS:
        p = UPLOAD_DIR / f"{vid}{ext}"
        if p.exists():
            p.unlink()
            removed = True
    if not removed:
        raise HTTPException(404, "video not found")
    pl = get_playlist()
    pl["videos"] = [v for v in pl["videos"] if v != vid]
    pl["queue"] = [v for v in pl["queue"] if v != vid]
    _save_json(PLAYLIST_FILE, pl)
    return {"ok": True, "deleted": vid}


@app.get("/api/playlist")
def get_playlist_api():
    return get_playlist()


@app.post("/api/playlist")
def set_playlist_api(body: PlaylistIn):
    if body.mode not in ("loop", "shuffle", "once"):
        raise HTTPException(400, "mode must be loop, shuffle or once")
    known = {p.stem for p in UPLOAD_DIR.iterdir()
             if p.suffix.lower() in ALLOWED_VIDEO_EXTS}
    for vid in list(body.videos) + list(body.queue):
        if vid not in known:
            raise HTTPException(400, f"unknown video id {vid!r}")
    pl = {"videos": body.videos, "mode": body.mode, "queue": body.queue}
    _save_json(PLAYLIST_FILE, pl)
    return {"ok": True, **pl}


@app.get("/api/overlays")
def get_overlays_api():
    return get_overlays()


@app.post("/api/overlays")
def set_overlays_api(body: OverlaysIn):
    current = get_overlays()
    for k, v in body.model_dump(exclude_unset=True).items():
        if isinstance(v, dict) and isinstance(current.get(k), dict):
            current[k].update(v)
        else:
            current[k] = v
    _save_json(OVERLAYS_FILE, current)
    return {"ok": True, **current}


@app.post("/api/logo")
async def upload_logo(file: UploadFile = File(...)):
    ext = Path(file.filename or "").suffix.lower()
    if ext not in ALLOWED_IMAGE_EXTS:
        raise HTTPException(400, "logo must be a png/jpg/webp image")
    data = await file.read()
    if len(data) > 10 * 1024 * 1024:
        raise HTTPException(413, "logo too large (10 MB max)")
    LOGO_FILE.write_bytes(data)
    return {"ok": True, "logo": True}


@app.delete("/api/logo")
def delete_logo():
    LOGO_FILE.unlink(missing_ok=True)
    return {"ok": True, "logo": False}


@app.get("/api/schedule")
def get_schedule_api():
    return get_schedule()


@app.post("/api/schedule")
def set_schedule_api(body: ScheduleIn):
    sched = {"start_at": body.start_at, "stop_at": body.stop_at}
    _save_json(SCHEDULE_FILE, sched)
    return {"ok": True, **sched}


@app.get("/api/live-source")
def get_live_source_api():
    presets = [
        {"kind": k, "name": v["name"], "description": v["description"],
         "credit": v["credit"], "page_url": v["page_url"]}
        for k, v in LIVE_PRESETS.items()
    ]
    return {"presets": presets, "current": public_live_info(get_live_source())}


@app.post("/api/live-source")
def set_live_source_api(body: LiveSourceIn):
    if body.kind not in LIVE_PRESETS and body.kind != "custom_url":
        raise HTTPException(400, f"unknown live source {body.kind!r}")
    try:
        live = resolve_live_url(body.kind, body.url, force=True)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:
        raise HTTPException(500, str(exc))
    save_live_source(live)
    return {"ok": True, **public_live_info(live)}


@app.post("/api/live-source/resolve")
def resolve_live_source_api():
    try:
        live = resolve_live_url(force=True)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:
        raise HTTPException(500, str(exc))
    save_live_source(live)
    return {"ok": True, **public_live_info(live)}


@app.post("/api/stream/start")
def start_stream(body: StartIn):
    creds = get_creds()
    rtmp_url = (body.rtmp_url or "").strip() or creds["rtmp_url"]
    stream_key = (body.stream_key or "").strip() or creds["stream_key"]
    if not rtmp_url or not stream_key:
        raise HTTPException(400, "RTMP Stream URL and Stream Key are required")
    if not (rtmp_url.startswith("rtmp://") or rtmp_url.startswith("rtmps://")):
        raise HTTPException(400, "RTMP URL must start with rtmp:// or rtmps://")
    mode = (body.mode or "playlist").strip().lower()
    if mode not in ("playlist", "live"):
        raise HTTPException(400, "mode must be playlist or live")
    if mode == "live" and not get_live_source().get("kind"):
        raise HTTPException(400, "select a live source first (POST /api/live-source)")
    save_creds(rtmp_url, stream_key)
    try:
        return _do_start(rtmp_url, stream_key, mode=mode)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:
        with _stream_lock:
            stream_state["state"] = "error"
            stream_state["error"] = str(exc)
        raise HTTPException(500, str(exc))


@app.post("/api/stream/stop")
def stop_stream():
    return _do_stop()


@app.get("/api/stream/status")
def stream_status():
    with _stream_lock:
        st = dict(stream_state)
    if st.get("started_at"):
        st["uptime_s"] = int(time.time() - st["started_at"])
    # never expose the key or the full URL
    st.pop("rtmp_url", None)
    st.pop("stream_key", None)
    return st


@app.get("/api/stream/credentials")
def credentials_status():
    """Only whether credentials are saved — never the values."""
    creds = get_creds()
    return {"saved": bool(creds["rtmp_url"] and creds["stream_key"]),
            "rtmp_host": mask_host(creds["rtmp_url"])}


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
