# TikTok Live Studio

A professional studio that streams a video you upload LIVE to TikTok.

## What it is

- **Studio web app** (Space: "TikTok Live Studio") — the control room:
  upload videos, build a playlist (loop / shuffle / up-next queue), live
  preview, overlays (lower third, scrolling ticker, LIVE badge, logo
  watermark, follower + gift goal bars, rotating call-to-action,
  Be-Right-Back screen, countdown), stream settings, schedule, stream
  health, and big GO LIVE / STOP buttons. All in English.
- **Streaming server** (`server/`, FastAPI + ffmpeg) — does the actual
  work: loops the playlist, burns in the overlays, and pushes RTMP to
  TikTok at 720x1280, 30 fps. The browser alone cannot push RTMP, so
  the server is a required part of the product.

## 3 steps to go live

1. **Get your Stream URL + Stream Key from TikTok**: open TikTok LIVE
   Studio on your computer (or TikTok Live Center on the web) → go live
   → copy the Stream URL and the Stream Key.
2. **Paste them in the studio**: open TikTok Live Studio → Settings →
   paste the Stream URL and Stream Key → Save. (Or set them as `RTMP_URL`
   / `STREAM_KEY` env vars on the server — then you never paste the key
   anywhere.)
3. **Upload a video and press GO LIVE**: drop a video in, check the
   preview and overlays, press the big red GO LIVE button. Press STOP
   when you are done.

## Deploy the server (Render, free)

1. Push this folder to GitHub as `tiktok-live-studio`.
2. In Render: **New + → Blueprint → pick the repo** (`render.yaml`
   is at the repo root; the Docker image is built from `server/`).
3. Copy the service URL into the studio's **Server URL** setting.

One-click alternative once the repo exists:
`https://render.com/deploy?repo=https://github.com/<your-user>/tiktok-live-studio`

## ⚠️ Important — TikTok and pre-recorded "live" video

TikTok's rules treat streaming a pre-recorded video while presenting it
as live ("fake live") as a violation: the stream can be taken down and
the account can be warned, restricted, or banned. This studio is built
for legitimate uses — re-streaming your own content with real live
segments, premieres, countdowns, and intermissions — not for pretending
a recording is live. The studio shows this warning on screen. Mix in
real live segments, tell viewers when a segment is a replay, and keep
your account safe.

## Verified (2026-12-31, local test)

- All API endpoints exercised (upload, playlist, overlays, start/stop,
  status, schedule, logo).
- ffmpeg pipeline renders every overlay (LIVE badge, countdown 0:29→0:26,
  goal bars, rotating CTA, lower third, scrolling ticker) — verified
  from rendered frames.
- RTMP push sustained against a local RTMP ingest: 30 fps, ~2700 kbps,
  0 dropped frames, 720x1280 + AAC audio.
- Auto-restart proven: killing ffmpeg mid-stream reconnected and resumed
  (2nd ingest connection accepted, frames flowing again).
- Stream key never appears in server logs or API responses (verified by
  grep); stored server-side only (`data/stream.json`, mode 0600).

## Layout

```
tiktok-live-studio/
  render.yaml            Render Blueprint (Docker web service, free plan)
  README.md              this file
  server/
    app.py               FastAPI server + ffmpeg pipeline
    requirements.txt
    Dockerfile           python:3.12-slim + ffmpeg
    .dockerignore
    README.md            API docs + deploy steps
    data/                playlist/overlays/schedule/creds (server-side only)
    uploads/             uploaded videos (ephemeral on Render free)
    txt/                 overlay text files (drawtext reloads them live)
```

## Still to do (needs the parent agent / browser)

- Push this folder to GitHub and deploy the Blueprint on Render
  (the Render account exists; the deploy itself needs the cloud browser).
- Point the studio Space at the deployed Render URL and do one live
  end-to-end check through the Space UI.
- The real TikTok Stream URL + Key can only come from the user's own
  TikTok LIVE Studio — nobody else can fetch them for him.
