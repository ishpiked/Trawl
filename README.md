# Trawl

Trawl is a lightweight FastAPI service that searches the web with [DDGS](https://pypi.org/project/ddgs/), fetches public HTML pages, and returns readable content in bounded chunks.

## What it does

- `GET /source` searches for source URLs and snippets only.
- `GET /get` fetches and extracts one public HTML page.
- `GET /search` searches, fetches the top results concurrently, and extracts their readable text.
- `GET /health` reports service readiness.

The service is deliberately a public-web scraper, not a general network client. It accepts only HTTP on port 80 and HTTPS on port 443, rejects credentials in URLs, private/special-use addresses, and unsafe redirects. Each new TCP connection is pinned to a DNS-validated public address while retaining the original host for HTTP and TLS validation; this closes the DNS-rebinding gap that a separate DNS pre-check leaves open.

## Requirements

- Python 3.11+ (required by the FastAPI dependency range)

Install the pinned compatible dependency ranges:

```bash
pip install -r requirements.txt
```

`requirements.txt` requires FastAPI 0.163.2 or newer because earlier compatible versions are affected by a request-parameter denial-of-service advisory.

## Run

PowerShell:

```powershell
$env:PYTHONDONTWRITEBYTECODE='1'
python -B -m uvicorn app:app --host 127.0.0.1 --port 8000 --limit-concurrency 100 --timeout-keep-alive 5 --no-access-log
```

The API is then available at `http://127.0.0.1:8000`; interactive documentation is at `/docs`.

For a public deployment, put Trawl behind TLS termination and a reverse proxy with request-line, header, body, and connection limits. The application deliberately does not trust `X-Forwarded-For`; configure a trusted proxy at the infrastructure layer if client-IP rate limiting must work behind one. Network egress rules that deny private and metadata networks remain recommended defense in depth.

## Render deploy

This repo includes `render.yaml` for Render Blueprint deploys.

- **Build:** `pip install -r requirements.txt`
- **Start:** `python -B -m uvicorn app:app --host 0.0.0.0 --port $PORT --timeout-keep-alive 5 --no-access-log`
- **Health check:** `/health`

Render sets `PORT` automatically. The included config also sets `PYTHONDONTWRITEBYTECODE=1`.

## Cloudflare Worker keep-alive (every 10 minutes)

Render free web services can sleep after inactivity. The `worker/` folder contains a small Cloudflare Worker cron job that pings Trawl every 10 minutes.

Files:
- `worker/worker.js` - scheduled + manual ping handler
- `worker/wrangler.toml` - cron trigger (`*/10 * * * *`)

Setup:

1. Install Wrangler (`npm i -g wrangler`) and log in (`wrangler login`).
2. Edit `worker/wrangler.toml` and set `PING_URL` to your deployed health URL, e.g. `https://your-service.onrender.com/health`.
3. Deploy from the worker folder:

```bash
cd worker
wrangler deploy
```

Manual check (after deploy): open the worker URL in a browser; it runs a ping and returns JSON status. The cron runs automatically every 10 minutes.

## API

### `GET /source?q={query}&limit=10`

Returns DDGS results without fetching pages.

- `q`: required, 1-500 characters after validation
- `limit`: optional, 1-10; defaults to 10

Identical query/limit pairs are cached in-process for 30 seconds and concurrent duplicate searches share one lookup. If DDGS returns only unusable links, Trawl requests a wider candidate pool once within the search budget. Repeated unusable results produce a structured 502. An empty provider result remains a successful empty search.

`search_ms` measures how long the request waited for the lookup, including queueing and filtering. `provider_ms` measures time spent calling DDGS. Requests sharing a lookup report the same provider duration. A completed cache hit sets `search_cached` to true and `provider_ms` to zero.

### `GET /get?q={url}`

Fetches one public HTML URL. It returns title, description, readable `content`, bounded `chunks`, final URL, status, and timings.

- `q`: required HTTP/HTTPS public URL; only default ports 80/443 are supported

`fetch_ms` measures the download and `parse_ms` measures local extraction, including dispatch to the parser thread. Both exclude time waiting for admission to their respective concurrency gates. A page-cache hit sets `cached` to true and both durations to zero.

Each download has a 10-second total deadline across redirects and body reads. Trawl streams at most 1.5 MB with `Accept-Encoding: identity` and rejects encoded bodies. Navigation cleanup preserves nested primary content. The response contains up to 40 chunks of 1,200 characters each. The 48,000-character content limit includes the separators between chunks.

### `GET /search?q={query}&limit=10`

Searches, then fetches and extracts result pages with a per-request concurrency of five and service-wide gates for network, parsing, and DDGS work. Failed extraction falls back to the search snippet and is reported in `errors` and the result's `extraction_error` fields.

Timing fields:

- `search_ms`: DDGS/cache lookup wall time. `provider_ms` reports the DDGS portion as on `/source`.
- `fetch_phase_ms` (and backward-compatible `fetch_extract_ms`): wall time for the concurrent fetch/extract phase.
- `upstream_fetch_ms`: sum of successful upstream fetch times.
- `extraction_ms`: sum of successful local parser times.
- `took_ms`: complete endpoint wall time.

Per-result fields also include `cached`, `fetch_ms`, and `parse_ms`.

### Errors

All application errors use this structure; validation errors additionally include a sanitized `detail` list.

```json
{
  "error": "URL must resolve to a public internet address.",
  "code": "invalid_url",
  "status": 400
}
```

Expensive endpoints are limited to 30 requests per minute per direct client address. Saturation returns `503` with `Retry-After`. Rate limiting returns `429` with `Retry-After`. A provider timeout or a timed-out `/get` download returns `504`. On `/search`, individual page failures use the snippet fallback. A search that outlives its caller keeps its worker slot until DDGS finishes. These limits are process-local, so apply network-level rate limiting when running multiple workers.

## Architecture

- `app.py`: API lifecycle, endpoints, timings, and error boundaries.
- `fetch.py`: streamed bounded HTML retrieval, redirect processing, and page cache.
- `guard.py`: URL policy, public-address validation, DNS cache, and DNS-pinned TCP backend.
- `transport.py`: HTTPX/httpcore transport that uses the pinned backend.
- `extract.py`: bounded readable-text extraction and chunking.
- `search.py`: DDGS work offloaded from the event loop with timeout/caching.
- `cache.py`: TTL cache with duplicate-work coalescing.
- `limit.py`: bounded concurrency and process-local request limiting.
- `middleware.py`: early query/header guard before FastAPI parses parameters.
- `errors.py`: shared structured error payloads.
- `config.py`: all service limits and runtime settings.

## Verification

Install pytest in the development environment and run the suite with bytecode and test caches disabled.

```powershell
$env:PYTHONDONTWRITEBYTECODE='1'
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD='1'
python -B -m pip install --no-compile pytest
python -B -m pytest -p no:cacheprovider -q
```

The suite uses pytest alone. Disabling external pytest plugins also prevents locally installed browser-test plugins from creating log directories. Tests cover URL policy, redirects, size limits, timeouts, parser saturation, cache coalescing across endpoints, extraction quality, and timing fields.
