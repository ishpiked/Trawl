# Trawl

Trawl is a lightweight FastAPI service that searches the web with [DDGS](https://pypi.org/project/ddgs/), fetches public HTML pages, and returns readable content in bounded chunks.

## What it does

- `GET /source` searches for source URLs and snippets only.
- `GET /get` fetches and extracts one public HTML page.
- `GET /search` searches, fetches the top results concurrently, and extracts their readable text.
- `GET /health` reports service readiness.

The service is deliberately a public-web scraper, not a general network client. It accepts only HTTP on port 80 and HTTPS on port 443, rejects credentials in URLs, private/special-use addresses, and unsafe redirects. Each new TCP connection is pinned to a DNS-validated public address while retaining the original host for HTTP and TLS validation; this closes the DNS-rebinding gap that a separate DNS pre-check leaves open.

## Requirements

- Python 3.10+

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

Identical query/limit pairs are cached in-process for 30 seconds and concurrent duplicate searches are coalesced. The response includes `search_cached` so callers can distinguish a provider call from a cache hit.

### `GET /get?q={url}`

Fetches one public HTML URL. It returns title, description, readable `content`, bounded `chunks`, final URL, status, and timings.

- `q`: required HTTP/HTTPS public URL; only default ports 80/443 are supported

`fetch_ms` measures upstream request/response time and `parse_ms` measures local extraction separately. `cached` indicates an in-process page-cache hit (when cached, `fetch_ms`/`parse_ms` are 0 and `took_ms` reflects endpoint overhead). Response bodies are streamed with `Accept-Encoding: identity` and rejected once they exceed 1.5 MB; encoded upstream bodies are rejected rather than decompressed without a bound. Returned readable content is capped at 40 chunks x 1,200 characters.

### `GET /search?q={query}&limit=10`

Searches, then fetches and extracts result pages with a per-request concurrency of five and service-wide gates for network, parsing, and DDGS work. Failed extraction falls back to the search snippet and is reported in `errors` and the result's `extraction_error` fields.

Timing fields:

- `search_ms`: DDGS/cache lookup wall time.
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

Expensive endpoints are limited to 30 requests per minute per direct client address, and service-wide capacity is bounded. Saturation returns `503` with `Retry-After`; rate limiting returns `429` with `Retry-After`. These limits are process-local, so apply network-level rate limiting when running multiple workers.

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

Run the test suite without creating pytest cache or Python bytecode:

```powershell
$env:PYTHONDONTWRITEBYTECODE='1'
python -B -m pytest -p no:cacheprovider -q
```

The tests cover URL/SSRF policy, redirect validation, response-size enforcement, output bounds, cache coalescing, structured errors, and split timing fields.
