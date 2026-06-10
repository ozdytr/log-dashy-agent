# log·dashy agent

[![Docker Pulls](https://img.shields.io/docker/pulls/ozdytr/log-dashy-agent)](https://hub.docker.com/r/ozdytr/log-dashy-agent)
[![Docker Image Size](https://img.shields.io/docker/image-size/ozdytr/log-dashy-agent/latest)](https://hub.docker.com/r/ozdytr/log-dashy-agent)
[![Go Version](https://img.shields.io/badge/go-1.26-00ADD8?logo=go)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small, dependency-free Go agent that **tails a Traefik JSON access log in real time** and serves
aggregated analytics over a REST + SSE API. It is the data backend for
[**log·dashy**](https://github.com/ozdytr/log-dashy), a live traffic dashboard.

- **Streams, never slurps** — reads the log in 4 MiB chunks with partial-line buffering, then tails
  it for new lines. Memory stays bounded no matter how large the file grows.
- **Always-accurate global metrics** — totals, success rate, latency percentiles, status/method
  distribution and a per-minute timeseries are maintained incrementally over the *entire* file.
- **Bounded detail window** — the request table, per-request detail, recent errors and recent IPs
  cover the most recent `RING` records (default 100k).
- **Realtime** — new log lines are pushed to clients over Server-Sent Events as they are written.
- **Real client IPs behind Cloudflare** — resolves `Cf-Connecting-Ip` → `X-Real-Ip` →
  `X-Forwarded-For` → connecting edge IP, and keeps both the real and the edge IP.
- **Noise control** — exclude whole hosts or single `host+path` endpoints (health checks, bots);
  aggregates are rebuilt by replaying the log so every metric stays exact.
- **Single static binary** — no CGO, no runtime dependencies; runs as a non-root user in a
  ~10 MB Alpine image.

```
            you enter the agent URL + access key once (stored in your browser)
┌────────────────────┐      HTTPS · CORS · X-Access-Key      ┌──────────────────────────┐
│  log·dashy         │ ────────────────────────────────────▶ │  log-dashy-agent (Go)    │
│  dashboard (SPA)   │ ◀──────────────────────────────────── │  parses + aggregates     │
│  any static host   │            REST + SSE                 │  tails access.log        │
└────────────────────┘                                        └──────────────────────────┘
```

The dashboard is a pure static SPA — the browser talks to this agent **directly**. That means you
can run the dashboard anywhere (locally, on a static host, on another server) and point it at any
agent by entering its URL and access key in the UI.

## Quick start

### Docker (recommended)

```bash
docker run -d --name log-dashy-agent \
  -p 8787:8787 \
  -e ACCESS_KEY="$(openssl rand -hex 24)" \
  -v /var/log/traefik:/logs:ro \
  -e LOG_PATH=/logs/access.log \
  -v logdashy-data:/var/lib/logdashy \
  ozdytr/log-dashy-agent:latest
```

Then open the [dashboard](https://github.com/ozdytr/log-dashy), click the connection settings and
enter `http://your-server:8787` plus the access key.

A ready-made [docker-compose.yml](deploy/docker-compose.yml) (generic) and a
[coolify-compose.yml](deploy/coolify-compose.yml) (one-paste Coolify resource with automatic
HTTPS + generated access key) are included in [`deploy/`](deploy).

### From source

```bash
go install github.com/ozdytr/log-dashy-agent@latest
log-dashy-agent -log /var/log/traefik/access.log -access-key mysecret

# or clone & run
git clone https://github.com/ozdytr/log-dashy-agent.git
cd log-dashy-agent
go run . -log /path/to/access.log
```

## Configuration

Every flag has an environment-variable equivalent (flags win when both are set).

| Flag | Env | Default | Description |
|---|---|---|---|
| `-log` | `LOG_PATH` | `../access.log` | Path of the Traefik JSON access log to tail |
| `-addr` | `ADDR` | `:8787` | HTTP listen address |
| `-port` | `PORT` | — | Listen port (overrides `-addr` when set) |
| `-ring` | `RING` | `100000` | Records kept in memory for table / detail / errors |
| `-errors` | `ERR_RING` | `500` | Recent errors kept |
| `-poll` | `POLL_MS` | `500` | Tail poll interval in milliseconds |
| `-static` | `STATIC_DIR` | `../frontend/dist` | Optional built-dashboard dir to serve (single-binary mode) |
| `-exclude-file` | `EXCLUDE_FILE` | `exclude.json` | File persisting the exclusion list |
| `-access-key` | `ACCESS_KEY` | *(empty)* | Shared access key for `/api/*` — **empty disables auth** |

## Authentication

Set `ACCESS_KEY` to require a shared key on every `/api/*` request (constant-time comparison).
Clients provide it either as:

- the `X-Access-Key` header (used by the dashboard's fetch calls), or
- the `?access_key=` query parameter (needed for SSE, since `EventSource` cannot set headers).

`GET /api/health` is always public (for container health checks), and CORS is open (`*`) so the
static dashboard can call the agent from any origin. With no key configured the API is open —
fine for local use, **don't expose an unauthenticated agent to the internet**.

> **HTTPS note:** if you serve the dashboard over HTTPS, the agent must be reachable over HTTPS
> too, or the browser will block the requests as mixed content. The Coolify compose file and the
> Traefik labels in [`deploy/docker-compose.yml`](deploy/docker-compose.yml) show how to put the
> agent behind your existing proxy with a certificate.

## HTTP API

| Endpoint | Description |
|---|---|
| `GET /api/health` | Liveness probe (always public) |
| `GET /api/meta` | Time range, host list, exclusions, record counts |
| `GET /api/stats` | KPIs, status/method distribution, per-minute timeseries |
| `GET /api/hosts` | Per-host summaries (requests, avg latency, success rate, errors, traffic) |
| `GET /api/hosts/{host}/urls?limit` | Top URLs of one host (count, avg duration, methods, errors) |
| `GET /api/requests?limit&offset` | Filtered request list (paged) |
| `GET /api/requests/{id}` | Full detail of one request, including all `request_*` headers |
| `GET /api/errors?limit` | Recent failed requests (4xx / 5xx / no response) |
| `GET /api/ips?limit` | Recently seen real client IPs |
| `GET /api/exclude` | Current exclusion config |
| `POST /api/exclude` | Replace exclusion config `{"hosts":[…],"paths":[{"host":…,"path":…}]}` |
| `GET /api/stream` | SSE stream: `request` events (new records) + `stats` snapshots (≤1/s) |

**Filter parameters** (accepted by `stats`, `requests`, `errors`, `ips`):
`from` / `to` (unix ms or RFC3339), `host`, `status` (`200`, `2xx`, `error`, `success`),
`method`, `path`, `ip`, and `q` (substring search across path / host / IP / user agent).

## How it stays fast

- **Global aggregates are incremental.** Counters, latency percentiles, distributions and the
  timeseries are updated as lines are parsed — never recomputed from the file — so they stay exact
  and O(1) in memory regardless of log size.
- **Detail data lives in a ring buffer.** The most recent `RING` records back the request table,
  filters and drill-downs. Older lines age out of the *table*, not out of the *metrics*.
- **Rotation-aware tailing.** If the file shrinks (rotation/truncation), the tailer re-reads from
  the start.
- **Exclusions trigger a replay.** Changing the exclusion list re-reads the log once and rebuilds
  every aggregate, so excluded noise disappears from history too — not just from new data. The
  list persists to `exclude.json` (volume-mounted in Docker) and is applied on startup.

## Log format

One JSON object per line, as produced by Traefik's JSON access log:

```yaml
# traefik.yml
accessLog:
  filePath: /var/log/traefik/access.log
  format: json
```

The agent reads the standard fields (`ClientHost`, `RequestHost`, `RequestMethod`, `RequestPath`,
`DownstreamStatus`, `OriginStatus`, `Duration`, `StartUTC`, router/service/TLS metadata) plus all
`request_*` header fields — which requires Traefik to be configured to log request headers if you
want them in the detail view (`fields.headers.defaultMode: keep`). Durations are normalized to
milliseconds; blank or non-JSON lines are skipped.

## License

[MIT](LICENSE) — see the companion dashboard at
[github.com/ozdytr/log-dashy](https://github.com/ozdytr/log-dashy).
