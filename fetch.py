import asyncio
import time
from typing import Any
from urllib.parse import urljoin

import httpx

from cache import TTLCache
from config import (
    CONNECT_TIMEOUT,
    MAX_HTML_BYTES,
    MAX_REDIRECTS,
    REQUEST_TIMEOUT,
    USER_AGENT,
)
from extract import parse
from guard import URLPolicyError, normalize_url
from limit import ConcurrencyGate
from transport import PinnedTransport


class FetchError(Exception):
    def __init__(self, message: str, *, status: int = 422, code: str = "fetch_failed") -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def _limits() -> httpx.Limits:
    return httpx.Limits(max_connections=20, max_keepalive_connections=10, keepalive_expiry=20.0)


def _timeout() -> httpx.Timeout:
    return httpx.Timeout(REQUEST_TIMEOUT, connect=CONNECT_TIMEOUT)


def make_client() -> httpx.AsyncClient:
    limits = _limits()
    return httpx.AsyncClient(
        timeout=_timeout(),
        limits=limits,
        transport=PinnedTransport(limits),
        follow_redirects=False,
        trust_env=False,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.1",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "identity",
        },
    )


def _looks_like_html(text: str) -> bool:
    head = text.lstrip()[:200].lower()
    return head.startswith(("<!doctype html", "<html", "<head", "<body", "<?xml"))


async def _read_limited(response: httpx.Response) -> bytes:
    header_size = response.headers.get("content-length")
    if header_size is not None and header_size.isdecimal() and int(header_size) > MAX_HTML_BYTES:
        raise FetchError("Upstream response is too large.", status=413, code="response_too_large")

    body = bytearray()
    async for chunk in response.aiter_raw():
        if len(body) + len(chunk) > MAX_HTML_BYTES:
            raise FetchError("Upstream response is too large.", status=413, code="response_too_large")
        body.extend(chunk)
    return bytes(body)


async def _download(url: str, client: httpx.AsyncClient) -> tuple[str, str, int]:
    current_url = normalize_url(url)
    redirects = 0

    while True:
        async with client.stream("GET", current_url) as response:
            if response.status_code in {301, 302, 303, 307, 308}:
                location = response.headers.get("location")
                if not location:
                    raise FetchError("Upstream redirect did not include a location.", status=502, code="bad_redirect")
                redirects += 1
                if redirects > MAX_REDIRECTS:
                    raise FetchError("Upstream redirect limit exceeded.", status=502, code="redirect_limit")
                try:
                    current_url = normalize_url(urljoin(str(response.url), location))
                except URLPolicyError as exc:
                    raise FetchError("Upstream redirect target is not permitted.", status=422, code="unsafe_redirect") from exc
                continue

            if not 200 <= response.status_code < 300:
                raise FetchError("Upstream server returned an unsuccessful response.", status=502, code="upstream_status")

            content_encoding = (response.headers.get("content-encoding") or "identity").lower()
            if content_encoding not in {"", "identity"}:
                raise FetchError(
                    "Upstream response uses an unsupported content encoding.",
                    status=415,
                    code="unsupported_encoding",
                )

            body = await _read_limited(response)
            encoding = response.encoding or "utf-8"
            try:
                html = body.decode(encoding, errors="replace")
            except (LookupError, TypeError):
                html = body.decode("utf-8", errors="replace")

            content_type = (response.headers.get("content-type") or "").lower()
            is_html = (
                "text/html" in content_type
                or "application/xhtml+xml" in content_type
                or _looks_like_html(html)
            )
            if not is_html:
                raise FetchError("URL did not return HTML content.", status=415, code="unsupported_content")
            if not html.strip():
                raise FetchError("Upstream response body is empty.", status=422, code="empty_response")
            return html, str(response.url), response.status_code


async def fetch_page(
    url: str,
    client: httpx.AsyncClient,
    fetch_gate: ConcurrencyGate,
    parse_gate: ConcurrencyGate,
    cache: TTLCache[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    try:
        safe_url = normalize_url(url)
    except URLPolicyError as exc:
        raise FetchError(str(exc), status=400, code="invalid_url") from exc

    async def run() -> dict[str, Any]:
        async with fetch_gate:
            fetch_started = time.perf_counter()
            try:
                html, final_url, status_code = await asyncio.wait_for(
                    _download(safe_url, client), timeout=REQUEST_TIMEOUT
                )
            except URLPolicyError as exc:
                raise FetchError(str(exc), status=422, code="unsafe_destination") from exc
            except (asyncio.TimeoutError, httpx.TimeoutException) as exc:
                raise FetchError("Upstream request timed out.", status=504, code="upstream_timeout") from exc
            except httpx.RequestError as exc:
                raise FetchError("Upstream request failed.", status=502, code="upstream_unavailable") from exc
            fetch_ms = round((time.perf_counter() - fetch_started) * 1000, 2)

        async with parse_gate:
            parse_started = time.perf_counter()
            try:
                data = await asyncio.to_thread(parse, html, final_url)
            except Exception as exc:
                raise FetchError("Content extraction failed.", status=502, code="extraction_failed") from exc
            parse_ms = round((time.perf_counter() - parse_started) * 1000, 2)

        data["status_code"] = status_code
        data["final_url"] = final_url
        data["url"] = safe_url
        data["fetch_ms"] = fetch_ms
        data["parse_ms"] = parse_ms
        data["cached"] = False
        return data

    if cache is None:
        return await run()

    result, hit = await cache.get_or_create(safe_url, run)
    out = dict(result)
    out["cached"] = hit
    if hit:
        out["fetch_ms"] = 0.0
        out["parse_ms"] = 0.0
    return out
