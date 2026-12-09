from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from config import MAX_HEADER_BYTES, MAX_HEADERS, MAX_QUERY_PARAMETERS, MAX_QUERY_STRING_BYTES
from errors import error_payload

_EXPENSIVE_PATHS = frozenset({"/get", "/search", "/source"})


class RequestGuardMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        failure = _request_failure(scope)
        if failure is not None:
            status, message, code = failure
            response = JSONResponse(error_payload(status, message, code), status_code=status)
            await response(scope, receive, send)
            return

        if scope["path"] in _EXPENSIVE_PATHS:
            app = scope["app"]
            client = scope.get("client")
            client_id = client[0] if client else "unknown"
            if not app.state.rate_limiter.allow(client_id):
                response = JSONResponse(
                    error_payload(429, "Rate limit exceeded. Please retry later.", "rate_limited"),
                    status_code=429,
                    headers={"Retry-After": "60"},
                )
                await response(scope, receive, send)
                return

        await self.app(scope, receive, send)


def _request_failure(scope: Scope) -> tuple[int, str, str] | None:
    query = scope.get("query_string", b"")
    if len(query) > MAX_QUERY_STRING_BYTES or query.count(b"&") + bool(query) > MAX_QUERY_PARAMETERS:
        return 414, "Request query is too large.", "query_too_large"

    headers = scope.get("headers", [])
    if len(headers) > MAX_HEADERS or sum(len(name) + len(value) for name, value in headers) > MAX_HEADER_BYTES:
        return 431, "Request headers are too large.", "headers_too_large"
    return None
