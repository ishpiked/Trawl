import asyncio
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ddgs import DDGS

from cache import TTLCache
from config import MAX_DESCRIPTION_CHARS, MAX_TITLE_CHARS, SEARCH_TIMEOUT
from guard import valid_url
from limit import ConcurrencyGate


def _unwrap_href(href: str) -> str:
    href = href.strip()
    if not href:
        return ""
    if href.startswith("//"):
        href = "https:" + href

    parsed = urlsplit(href)
    # DDGS may return relative or absolute DuckDuckGo redirect links.
    if href.startswith("/") or (parsed.netloc.endswith("duckduckgo.com") and parsed.path.startswith("/l/")):
        params = parse_qs(parsed.query)
        uddg = params.get("uddg", [])
        if uddg:
            href = unquote(uddg[0]).strip()
    return href


def _search(query: str, limit: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    with DDGS(timeout=SEARCH_TIMEOUT) as ddgs:
        raw = ddgs.text(query, max_results=max(limit * 2, limit), backend="auto")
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


async def search(
    query: str,
    limit: int,
    search_gate: ConcurrencyGate,
    cache: TTLCache[list[dict[str, Any]]],
) -> tuple[list[dict[str, Any]], bool]:
    async def run() -> list[dict[str, Any]]:
        async with search_gate:
            return await asyncio.wait_for(
                asyncio.to_thread(_search, query, limit),
                timeout=SEARCH_TIMEOUT + 2.0,
            )

    key = f"{query.casefold()}\x00{limit}"
    results, hit = await cache.get_or_create(key, run)
    # Return copies so callers cannot mutate cached entries.
    return [dict(item) for item in results], hit
