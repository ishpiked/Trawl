from typing import Any


def error_payload(status: int, message: str, code: str, detail: Any = None) -> dict[str, Any]:
    payload: dict[str, Any] = {"error": message, "code": code, "status": status}
    if detail is not None:
        payload["detail"] = detail
    return payload
