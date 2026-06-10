# syntax=docker/dockerfile:1

# ---- build ----
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/logdashy .

# ---- runtime ----
FROM alpine:3.21
RUN addgroup -S app && adduser -S -G app app \
 && mkdir -p /data /var/lib/logdashy \
 && chown -R app:app /data /var/lib/logdashy
COPY --from=build /out/logdashy /usr/local/bin/logdashy
USER app
WORKDIR /home/app

# Access key, listen port and log path all come from the environment.
ENV PORT=8787 \
    LOG_PATH=/data/access.log \
    EXCLUDE_FILE=/var/lib/logdashy/exclude.json \
    RING=100000 \
    POLL_MS=500 \
    ACCESS_KEY=""

EXPOSE 8787
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${PORT:-8787}/api/health" >/dev/null 2>&1 || exit 1
ENTRYPOINT ["logdashy"]
