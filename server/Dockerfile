# TikTok Live Studio — streaming server
FROM python:3.12-slim

# ffmpeg is required for the stream pipeline (not in the base image)
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg fonts-noto-core \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
# data/ and uploads/ are created by the app at runtime

# Render injects $PORT; default 8000 for local runs
CMD ["sh", "-c", "uvicorn app:app --host 0.0.0.0 --port ${PORT:-8000}"]
