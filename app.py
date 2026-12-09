import asyncio
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from ddgs.exceptions import TimeoutException as DDGSTimeout
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from cache import TTLCache
from config import (
    APP_DESCRIPTION,
    APP_NAME,
    APP_VERSION,
    FETCH_CONCURRENCY,
    GZIP_MINIMUM_SIZE,
    MAX_INFLIGHT_FETCHES,
    MAX_INFLIGHT_PARSERS,
    MAX_INFLIGHT_SEARCHES,
    MAX_QUERY_LENGTH,
    MAX_RESULTS,
    MAX_URL_LENGTH,
    PAGE_CACHE_ITEMS,
    PAGE_CACHE_TTL,
    QUEUE_TIMEOUT,
    RATE_LIMIT_CLIENTS,
    RATE_LIMIT_REQUESTS,
    RATE_LIMIT_WINDOW,
    SEARCH_CACHE_ITEMS,
    SEARCH_CACHE_TTL,
)
from errors import error_payload
from fetch import FetchError, fetch_page, make_client
from guard import URLPolicyError, normalize_url
from limit import BusyError, ConcurrencyGate, SlidingWindowLimiter
from middleware import RequestGuardMiddleware
from search import SearchResult, search as ddg_search


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    application.state.client = make_client()
    application.state.fetch_gate = ConcurrencyGate(MAX_INFLIGHT_FETCHES, QUEUE_TIMEOUT)
    application.state.parse_gate = ConcurrencyGate(MAX_INFLIGHT_PARSERS, QUEUE_TIMEOUT)
    application.state.search_gate = ConcurrencyGate(MAX_INFLIGHT_SEARCHES, QUEUE_TIMEOUT)
    application.state.search_cache = TTLCache[SearchResult](
        ttl=SEARCH_CACHE_TTL,
        max_items=SEARCH_CACHE_ITEMS,
    )
    application.state.page_cache = TTLCache[dict[str, Any]](
        ttl=PAGE_CACHE_TTL,
        max_items=PAGE_CACHE_ITEMS,
    )
    application.state.rate_limiter = SlidingWindowLimiter(
        limit=RATE_LIMIT_REQUESTS,
        window=RATE_LIMIT_WINDOW,
        max_clients=RATE_LIMIT_CLIENTS,
    )
    try:
        yield
    finally:
        try:
            await asyncio.gather(
                application.state.search_cache.wait_pending(), application.state.page_cache.wait_pending()
            )
        finally:
            await application.state.client.aclose()


app = FastAPI(title=APP_NAME, description=APP_DESCRIPTION, version=APP_VERSION, lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=GZIP_MINIMUM_SIZE)
app.add_middleware(RequestGuardMiddleware)


def _clean_query(value: str) -> str:
    if not value.isprintable():
        raise HTTPException(status_code=400, detail="Query contains invalid characters.")
    query = " ".join(value.split())
    if not query:
        raise HTTPException(status_code=400, detail="Query 'q' must not be empty.")
    return query


def _http_error_code(status: int) -> str:
    return {
        400: "bad_request",
        404: "not_found",
        405: "method_not_allowed",
        413: "request_too_large",
        422: "validation_error",
        429: "rate_limited",
        502: "upstream_failure",
        503: "service_busy",
        504: "upstream_timeout",
    }.get(status, "request_error")


@app.exception_handler(HTTPException)
async def http_error_handler(_: Request, exc: HTTPException) -> JSONResponse:
    if isinstance(exc.detail, dict) and "message" in exc.detail:
        message = str(exc.detail["message"])
        code = str(exc.detail.get("code", _http_error_code(exc.status_code)))
        detail = exc.detail.get("detail")
    else:
        message = exc.detail if isinstance(exc.detail, str) else "Request error"
        code = _http_error_code(exc.status_code)
        detail = None if isinstance(exc.detail, str) else exc.detail
    return JSONResponse(
        status_code=exc.status_code,
        content=error_payload(exc.status_code, message, code, detail),
    )


@app.exception_handler(StarletteHTTPException)
async def starlette_http_error_handler(_: Request, exc: StarletteHTTPException) -> JSONResponse:
    message = exc.detail if isinstance(exc.detail, str) else "Request error"
    detail = None if isinstance(exc.detail, str) else exc.detail
    return JSONResponse(
        status_code=exc.status_code,
        content=error_payload(exc.status_code, message, _http_error_code(exc.status_code), detail),
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [
        {
            "loc": list(error.get("loc", [])),
            "msg": error.get("msg", "Invalid value"),
            "type": error.get("type", "validation_error"),
        }
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=422,
        content=error_payload(422, "Validation error", "validation_error", errors),
    )


@app.exception_handler(BusyError)
async def busy_error_handler(_: Request, exc: BusyError) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        content=error_payload(503, str(exc), "service_busy"),
        headers={"Retry-After": "1"},
    )


@app.exception_handler(Exception)
async def unhandled_error_handler(_: Request, __: Exception) -> JSONResponse:
    return JSONResponse(status_code=500, content=error_payload(500, "Internal server error", "internal_error"))


@app.get("/", tags=["meta"])
async def root() -> dict[str, Any]:
    return {
        "name": APP_NAME,
        "version": APP_VERSION,
        "description": APP_DESCRIPTION,
        "endpoints": {
            "/search": "Search the web and return extracted content for top results (q, limit).",
            "/get": "Fetch and extract readable content from a public URL (q).",
            "/source": "Return top source URLs for a query (q, limit).",
            "/health": "Service health check.",
        },
    }


@app.get("/health", tags=["meta"])
async def health() -> dict[str, str]:
    return {"status": "ok", "version": APP_VERSION}


async def _search_sources(request: Request, query: str, limit: int) -> tuple[list[dict[str, Any]], bool, float]:
    try:
        return await ddg_search(query, limit, request.app.state.search_gate, request.app.state.search_cache)
    except BusyError:
        raise
    except (asyncio.TimeoutError, DDGSTimeout) as exc:
        raise HTTPException(status_code=504, detail="Search provider timed out.") from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Search provider is unavailable.") from exc


@app.get("/source", tags=["search"])
async def source(
    request: Request,
    q: str = Query(..., min_length=1, max_length=MAX_QUERY_LENGTH, description="Search query"),
    limit: int = Query(MAX_RESULTS, ge=1, le=MAX_RESULTS, description="Number of results (max 10)"),
) -> dict[str, Any]:
    query = _clean_query(q)
    started = time.perf_counter()
    results, cached, provider_ms = await _search_sources(request, query, limit)
    search_ms = round((time.perf_counter() - started) * 1000, 2)
    return {
        "query": query,
        "count": len(results),
        "search_cached": cached,
        "provider_ms": provider_ms,
        "search_ms": search_ms,
        "results": [
            {
                "rank": index + 1,
                "title": item["title"],
                "url": item["url"],
                "snippet": item["snippet"],
            }
            for index, item in enumerate(results)
        ],
        "took_ms": round((time.perf_counter() - started) * 1000, 2),
    }


@app.get("/get", tags=["content"])
async def get_url(
    request: Request,
    q: str = Query(..., min_length=1, max_length=MAX_URL_LENGTH, description="URL to fetch and extract"),
) -> dict[str, Any]:
    try:
        url = normalize_url(q)
    except URLPolicyError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": str(exc), "code": "invalid_url"},
        ) from exc

    started = time.perf_counter()
    try:
        data = await fetch_page(
            url,
            request.app.state.client,
            request.app.state.fetch_gate,
            request.app.state.parse_gate,
            request.app.state.page_cache,
        )
    except FetchError as exc:
        raise HTTPException(
            status_code=exc.status,
            detail={"message": str(exc), "code": exc.code},
        ) from exc

    return {
        "url": data["url"],
        "final_url": data["final_url"],
        "status_code": data["status_code"],
        "title": data["title"],
        "description": data["description"],
        "chunk_count": data["chunk_count"],
        "chunks": data["chunks"],
        "content": data["content"],
        "cached": data.get("cached", False),
        "fetch_ms": data["fetch_ms"],
        "parse_ms": data["parse_ms"],
        "took_ms": round((time.perf_counter() - started) * 1000, 2),
    }


async def _fetch_one(
    item: dict[str, str],
    request: Request,
    sem: asyncio.Semaphore,
) -> dict[str, Any]:
    async with sem:
        try:
            data = await fetch_page(
                item["url"],
                request.app.state.client,
                request.app.state.fetch_gate,
                request.app.state.parse_gate,
                request.app.state.page_cache,
            )
            return {"ok": True, "data": data, "source": item}
        except FetchError as exc:
            return {"ok": False, "error": str(exc), "code": exc.code, "source": item}
        except BusyError as exc:
            return {"ok": False, "error": str(exc), "code": "service_busy", "source": item}
        except Exception:
            return {"ok": False, "error": "Content fetch failed.", "code": "fetch_failed", "source": item}


@app.get("/search", tags=["search"])
async def search(
    request: Request,
    q: str = Query(..., min_length=1, max_length=MAX_QUERY_LENGTH, description="Search query"),
    limit: int = Query(MAX_RESULTS, ge=1, le=MAX_RESULTS, description="Number of results (max 10)"),
) -> dict[str, Any]:
    query = _clean_query(q)
    started = time.perf_counter()

    sources, cached, provider_ms = await _search_sources(request, query, limit)
    search_ms = round((time.perf_counter() - started) * 1000, 2)

    if not sources:
        return {
            "query": query,
            "count": 0,
            "search_cached": cached,
            "provider_ms": provider_ms,
            "search_ms": search_ms,
            "fetch_extract_ms": 0.0,
            "fetch_phase_ms": 0.0,
            "upstream_fetch_ms": 0.0,
            "extraction_ms": 0.0,
            "took_ms": round((time.perf_counter() - started) * 1000, 2),
            "results": [],
            "errors": [],
        }

    fetch_started = time.perf_counter()
    sem = asyncio.Semaphore(FETCH_CONCURRENCY)
    fetched = await asyncio.gather(*[_fetch_one(item, request, sem) for item in sources])
    fetch_phase_ms = round((time.perf_counter() - fetch_started) * 1000, 2)

    results: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    upstream_fetch_ms = 0.0
    extraction_ms = 0.0
    for index, outcome in enumerate(fetched, start=1):
        src = outcome["source"]
        if not outcome["ok"]:
            errors.append(
                {
                    "url": src["url"],
                    "title": src["title"],
                    "error": outcome["error"],
                    "code": outcome["code"],
                }
            )
            results.append(
                {
                    "rank": index,
                    "title": src["title"],
                    "url": src["url"],
                    "snippet": src["snippet"],
                    "status_code": None,
                    "final_url": src["url"],
                    "description": "",
                    "chunk_count": 1 if src["snippet"] else 0,
                    "chunks": ([{"index": 1, "text": src["snippet"]}] if src["snippet"] else []),
                    "content": src["snippet"],
                    "fetch_ms": None,
                    "parse_ms": None,
                    "extraction_error": outcome["error"],
                    "extraction_error_code": outcome["code"],
                }
            )
            continue

        data = outcome["data"]
        upstream_fetch_ms += data["fetch_ms"]
        extraction_ms += data["parse_ms"]
        results.append(
            {
                "rank": index,
                "title": data["title"] or src["title"],
                "url": src["url"],
                "snippet": src["snippet"],
                "status_code": data["status_code"],
                "final_url": data["final_url"],
                "description": data["description"],
                "chunk_count": data["chunk_count"],
                "chunks": data["chunks"],
                "content": data["content"],
                "cached": data.get("cached", False),
                "fetch_ms": data["fetch_ms"],
                "parse_ms": data["parse_ms"],
                "extraction_error": None,
                "extraction_error_code": None,
            }
        )

    return {
        "query": query,
        "count": len(results),
        "search_cached": cached,
        "search_ms": search_ms,
        "provider_ms": provider_ms,
        "fetch_extract_ms": fetch_phase_ms,
        "fetch_phase_ms": fetch_phase_ms,
        "upstream_fetch_ms": round(upstream_fetch_ms, 2),
        "extraction_ms": round(extraction_ms, 2),
        "took_ms": round((time.perf_counter() - started) * 1000, 2),
        "results": results,
        "errors": errors,
    }
