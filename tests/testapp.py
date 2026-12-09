import asyncio

import httpx
import pytest
from fastapi.testclient import TestClient

import app as service
from cache import TTLCache
from config import MAX_CONTENT_CHARS, MAX_HTML_BYTES
from extract import parse
from fetch import FetchError, _download, _read_limited
from guard import URLPolicyError, normalize_url, resolve_public_addresses
from limit import ConcurrencyGate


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
        await asyncio.sleep(0)
        value, hit = await cache.get_or_create("key", factory)
        assert values[0][0] == values[1][0] == value == 1
        assert calls == 1
        assert hit is True

    asyncio.run(run())


def test_api_uses_consistent_errors_and_separate_timings(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_search(*_: object) -> tuple[list[dict[str, str]], bool]:
        return ([{"title": "Example", "url": "https://example.com/", "snippet": "snippet"}], False)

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
    with TestClient(service.app) as client:
        invalid = client.get("/get", params={"q": "http://127.0.0.1/"})
        assert invalid.status_code == 400
        assert invalid.json()["code"] == "invalid_url"

        limited = client.get("/source?q=x" + "&extra=x" * 100)
        assert limited.status_code == 414
        assert limited.json()["code"] == "query_too_large"

        response = client.get("/search", params={"q": "example", "limit": 1})
        assert response.status_code == 200
        body = response.json()
        assert body["upstream_fetch_ms"] == 10.0
        assert body["extraction_ms"] == 2.0
        assert body["results"][0]["extraction_error"] is None
