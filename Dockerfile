FROM golang:1.27-bookworm AS builder

WORKDIR /app

# Нужен cgo для github.com/mattn/go-sqlite3
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=1 GOOS=linux go build -o /bot .

FROM debian:bookworm-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    ffmpeg \
    python3 \
    curl \
    && curl -L https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp -o /usr/local/bin/yt-dlp \
    && chmod a+rx /usr/local/bin/yt-dlp \
    && apt-get purge -y curl \
    && apt-get autoremove -y \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /bot /app/bot

ENV DATA_DIR=/app/data \
    DOWNLOAD_DIR=/app/data/downloads \
    DB_PATH=/app/data/bot_data.db \
    SPOTIFY_CACHE_PATH=/app/data/spotify_cache.json \
    COOKIES_FILE_PATH=/app/data/cookies.txt

RUN mkdir -p /app/data/downloads

CMD ["/app/bot"]