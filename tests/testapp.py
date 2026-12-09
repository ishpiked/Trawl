import asyncio
import threading
from contextlib import asynccontextmanager

import httpx
import pytest

import app as service
import fetch
import search
from cache import TTLCache
from config import MAX_CONTENT_CHARS, MAX_HTML_BYTES
from extract import parse
from fetch import FetchError, _download, _read_limited
from guard import URLPolicyError, normalize_url, resolve_public_addresses
from limit import BusyError, ConcurrencyGate


@asynccontextmanager
async def api_client():
    async with service.app.router.lifespan_context(service.app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=service.app), base_url="http://test"
    ) as client:
        yield client


class ByteStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def __aiter__(self):
        for chunk in self._chunks:
            yield chunk

    async def aclose(self) -> None:
        return None


def test_url_policy_rejects_private_hosts_and_unsafe_syntax() -> None:
    assert normalize_url("https://example.com#fragment") == "https://example.com/"
    for value in (
        "http://127.0.0.1/",
        "https://[::1]/",
        "https://user:pass@example.com/",
        "https://example.com:8443/",
        "file:///etc/passwd",
    ):
        with pytest.raises(URLPolicyError):
            normalize_url(value)


def test_private_dns_answer_is_rejected() -> None:
    with pytest.raises(URLPolicyError):
        asyncio.run(resolve_public_addresses("127.0.0.1", 80, 1.0))


def test_extraction_caps_returned_content() -> None:
    html = "<html><body>" + "".join(f"<p>{'word ' * 400}</p>" for _ in range(100)) + "</body></html>"
    data = parse(html, "https://example.com/")
    assert data["chunk_count"] <= 40
    assert len(data["content"]) <= MAX_CONTENT_CHARS
    assert data["content"] == "\n\n".join(chunk["text"] for chunk in data["chunks"])


def test_chunk_separators_fit_inside_content_budget() -> None:
    data = parse("<p>" + "x" * MAX_CONTENT_CHARS + "</p>", "https://example.com/")
    assert len(data["content"]) == MAX_CONTENT_CHARS
    assert data["content"] == "\n\n".join(chunk["text"] for chunk in data["chunks"])


def test_primary_content_survives_navigation_wrapper() -> None:
    html = """
        <div id="touchnav-wrapper"><nav>Menu</nav>
        <section role="main"><div class="promo">Subscribe</div><p>Documentation</p></section></div>
    """
    assert parse(html, "https://example.com/")["content"] == "Documentation"


def test_streamed_response_limit_is_enforced() -> None:
    async def run() -> None:
        async def handler(_: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                headers={"content-type": "text/html"},
                stream=ByteStream([b"<html>", b"x" * MAX_HTML_BYTES]),
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            async with client.stream("GET", "https://example.com/") as response:
                with pytest.raises(FetchError, match="too large"):
                    await _read_limited(response)

    asyncio.run(run())


def test_redirect_destination_is_validated() -> None:
    async def run() -> None:
        async def handler(_: httpx.Request) -> httpx.Response:
            return httpx.Response(302, headers={"location": "http://127.0.0.1/"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(FetchError) as captured:
                await _download("https://example.com/", client)
        assert captured.value.code == "unsafe_redirect"

    asyncio.run(run())


def test_encoded_upstream_response_is_rejected_before_reading() -> None:
    async def run() -> None:
        async def handler(_: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                headers={"content-type": "text/html", "content-encoding": "gzip"},
                stream=ByteStream([b"not read"]),
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(FetchError) as captured:
                await _download("https://example.com/", client)
        assert captured.value.code == "unsupported_encoding"

    asyncio.run(run())


def test_ttl_cache_coalesces_and_then_hits() -> None:
    async def run() -> None:
        cache: TTLCache[int] = TTLCache(ttl=5.0, max_items=2)
        calls = 0

        async def factory() -> int:
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.01)
            return calls

        values = await asyncio.gather(
            cache.get_or_create("key", factory),
            cache.get_or_create("key", factory),
        )
        value, hit = await cache.get_or_create("key", factory)
        assert values[0][0] == values[1][0] == value == 1
        assert calls == 1
        assert hit is True

    asyncio.run(run())


def test_cache_expiration_and_lru(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    now = 0
    monkeypatch.setattr("cache.time", SimpleNamespace(monotonic=lambda: now))

    async def run() -> None:
        nonlocal now
        cache = TTLCache[int](ttl=5, max_items=2)

        async def value() -> int:
            return now

        assert await cache.get_or_create("first", value) == (0, False)
        now = 2
        assert await cache.get_or_create("second", value) == (2, False)
        assert await cache.get_or_create("first", value) == (0, True)
        now = 5
        assert await cache.get_or_create("third", value) == (5, False)
        assert await cache.get_or_create("second", value) == (2, True)
        assert await cache.get_or_create("first", value) == (5, False)
        assert await cache.get_or_create("third", value) == (5, False)

    asyncio.run(run())


def test_download_deadline_and_parser_saturation(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        downloading = asyncio.Event()
        closed = asyncio.Event()

        async def stalled(*_):
            downloading.set()
            try:
                await asyncio.Event().wait()
            finally:
                closed.set()

        async def downloaded(*_):
            return "<p>Ready</p>", "https://example.com/", 200

        monkeypatch.setattr(fetch, "REQUEST_TIMEOUT", 0.05)
        monkeypatch.setattr(fetch, "_download", stalled)
        async with api_client() as client:
            params = {"q": "https://example.com/"}
            response = await client.get("/get", params=params)
            assert downloading.is_set() and closed.is_set()
            assert response.status_code == 504
            assert response.json()["code"] == "upstream_timeout"

            monkeypatch.setattr(fetch, "_download", downloaded)
            gate = ConcurrencyGate(1, 0.01)
            service.app.state.parse_gate = gate
            async with gate:
                response = await client.get("/get", params=params)
                assert response.status_code == 503
                assert response.headers["retry-after"] == "1"
                assert response.json()["code"] == "service_busy"
            assert (await client.get("/get", params=params)).json()["content"] == "Ready"

    asyncio.run(run())


def test_timed_out_search_keeps_worker_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    release = threading.Event()

    def blocked(*_):
        release.wait(10)
        return [], 5.0

    monkeypatch.setattr(search, "_search", blocked)
    monkeypatch.setattr(search, "SEARCH_TIMEOUT", 0.01)

    async def run() -> None:
        cache = TTLCache[search.SearchResult](ttl=5, max_items=2)
        gate = ConcurrencyGate(1, 0.02)
        try:
            with pytest.raises(asyncio.TimeoutError):
                await search.search("first", 1, gate, cache)
            with pytest.raises(BusyError):
                await search.search("second", 1, gate, cache)
        finally:
            release.set()
            await cache.wait_pending()
        assert await search.search("first", 1, gate, cache) == ([], True, 0.0)

    asyncio.run(run())


def test_search_redirect_preserves_escaped_url() -> None:
    assert search._unwrap_href("/l/?uddg=https%3A%2F%2Fexample.com%2Fa%252Fb") == "https://example.com/a%2Fb"
    assert search._unwrap_href("http://[") == ""


def test_search_retries_only_unusable_result_sets(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import MagicMock

    provider = MagicMock()
    monkeypatch.setattr(search, "DDGS", provider)
    lookup = provider.return_value.__enter__.return_value.text
    opaque = [{"href": "/go/token"}]
    valid = [{"href": "https://example.com/"}]
    lookup.side_effect = [opaque, valid, valid, [], opaque, opaque]
    assert search._search("example", 1)[0][0]["url"] == "https://example.com/"
    assert [call.kwargs["max_results"] for call in lookup.call_args_list] == [2, 6]
    assert len(search._search("example", 1)[0]) == 1
    assert search._search("empty", 1)[0] == []
    with pytest.raises(ValueError, match="no usable URLs"):
        search._search("unusable", 1)
    assert lookup.call_count == 6


def test_concurrent_endpoints_share_search_and_download(monkeypatch: pytest.MonkeyPatch) -> None:
    url = "https://example.com/"
    lookups = downloads = 0

    def lookup(*_):
        nonlocal lookups
        lookups += 1
        return [{"title": "Title", "url": url, "snippet": "Snippet"}], 1.5

    async def download(*_):
        nonlocal downloads
        downloads += 1
        await asyncio.sleep(0.01)
        return "<p>Example content</p>", url, 200

    monkeypatch.setattr(search, "_search", lookup)
    monkeypatch.setattr(fetch, "_download", download)

    async def run() -> None:
        async with api_client() as client:
            routes = [("/source", "example"), ("/search", "example"), ("/get", url)] * 4
            for warm in (False, True):
                responses = await asyncio.gather(*(client.get(path, params={"q": q}) for path, q in routes))
                for (path, _), response in zip(routes, responses):
                    assert response.status_code == 200
                    data = response.json()
                    if path != "/get":
                        assert data["count"] == 1
                        if warm:
                            assert data["search_cached"] and data["provider_ms"] == 0
                    if path != "/source":
                        page = data["results"][0] if path == "/search" else data
                        assert page["content"] == "Example content"
                        if warm:
                            assert page["cached"] and page["fetch_ms"] == page["parse_ms"] == 0
            assert lookups == downloads == 1

    asyncio.run(run())


def test_api_uses_consistent_errors_and_separate_timings(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_search(*_: object) -> tuple[list[dict[str, str]], bool, float]:
        return ([{"title": "Example", "url": "https://example.com/", "snippet": "snippet"}], False, 7.0)

    async def fake_fetch(*_: object) -> dict[str, object]:
        return {
            "url": "https://example.com/",
            "final_url": "https://example.com/",
            "status_code": 200,
            "title": "Example",
            "description": "description",
            "content": "content",
            "chunks": [{"index": 1, "text": "content"}],
            "chunk_count": 1,
            "fetch_ms": 10.0,
            "parse_ms": 2.0,
        }

    monkeypatch.setattr(service, "ddg_search", fake_search)
    monkeypatch.setattr(service, "fetch_page", fake_fetch)

    async def run() -> None:
        async with api_client() as client:
            invalid = await client.get("/get", params={"q": "http://127.0.0.1/"})
            assert invalid.status_code == 400
            assert invalid.json()["code"] == "invalid_url"

            limited = await client.get("/source?q=x" + "&extra=x" * 100)
            assert limited.status_code == 414
            assert limited.json()["code"] == "query_too_large"

            response = await client.get("/search", params={"q": "example", "limit": 1})
            assert response.status_code == 200
            body = response.json()
            assert body["provider_ms"] == 7.0
            assert body["upstream_fetch_ms"] == 10.0
            assert body["extraction_ms"] == 2.0
            assert body["results"][0]["extraction_error"] is None

    asyncio.run(run())
