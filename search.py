import asyncio
import time
from math import ceil
from typing import Any
from urllib.parse import parse_qs, urlsplit

from ddgs import DDGS

from cache import TTLCache
from config import MAX_DESCRIPTION_CHARS, MAX_TITLE_CHARS, SEARCH_TIMEOUT
from guard import valid_url
from limit import ConcurrencyGate

SearchResult = tuple[list[dict[str, Any]], float]


def _unwrap_href(href: str) -> str:
    href = href.strip()
    if not href:
        return ""
    if href.startswith("//"):
        href = "https:" + href

    try:
        parsed = urlsplit(href)
    except ValueError:
        return ""
    # DDGS may return relative or absolute DuckDuckGo redirect links.
    host = parsed.hostname or ""
    ddg_host = host == "duckduckgo.com" or host.endswith(".duckduckgo.com")
    if href.startswith("/") or (ddg_host and parsed.path.startswith("/l/")):
        params = parse_qs(parsed.query)
        uddg = params.get("uddg", [])
        if uddg:
            href = uddg[0].strip()
    return href


def _sources(raw: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, dict):
            continue
        href = _unwrap_href(str(item.get("href") or item.get("link") or item.get("url") or ""))
        if not href or not valid_url(href) or href in seen:
            continue
        seen.add(href)
        items.append(
            {
                "title": str(item.get("title") or "").strip()[:MAX_TITLE_CHARS],
                "url": href,
                "snippet": str(item.get("body") or item.get("snippet") or "").strip()[:MAX_DESCRIPTION_CHARS],
            }
        )
        if len(items) >= limit:
            break
    return items


def _search(query: str, limit: int) -> SearchResult:
    deadline = time.perf_counter() + SEARCH_TIMEOUT
    provider_seconds = 0.0
    # Widen the candidate pool once if a provider returns only unusable links.
    for candidates in (limit * 2, max(6, limit * 4)):
        started = time.perf_counter()
        remaining = deadline - started
        if remaining <= 0:
            raise asyncio.TimeoutError("Search provider timed out.")
        with DDGS(timeout=ceil(remaining)) as ddgs:
            raw = ddgs.text(query, max_results=candidates, backend="auto")
        provider_seconds += time.perf_counter() - started
        items = _sources(raw, limit)
        if items or not raw:
            return items, round(provider_seconds * 1000, 2)
    raise ValueError("Search provider returned no usable URLs.")


async def search(
    query: str,
    limit: int,
    search_gate: ConcurrencyGate,
    cache: TTLCache[SearchResult],
) -> tuple[list[dict[str, Any]], bool, float]:
    async def run() -> SearchResult:
        async with search_gate:
            return await asyncio.to_thread(_search, query, limit)

    key = (query.casefold(), limit)
    # Time out the waiter. The shared worker holds its slot until DDGS returns.
    (results, provider_ms), hit = await asyncio.wait_for(
        cache.get_or_create(key, run), timeout=SEARCH_TIMEOUT + 2.0
    )
    # Return copies so callers cannot mutate cached entries.
    return [dict(item) for item in results], hit, 0.0 if hit else provider_ms
