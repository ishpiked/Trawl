import asyncio
import time
from collections import OrderedDict, deque
from typing import Deque


class BusyError(Exception):
    pass


class ConcurrencyGate:
    def __init__(self, capacity: int, wait_timeout: float) -> None:
        self._semaphore = asyncio.Semaphore(capacity)
        self._wait_timeout = wait_timeout

    async def __aenter__(self) -> "ConcurrencyGate":
        try:
            await asyncio.wait_for(self._semaphore.acquire(), timeout=self._wait_timeout)
        except asyncio.TimeoutError as exc:
            raise BusyError("Service is busy. Please retry shortly.") from exc
        return self

    async def __aexit__(self, *_: object) -> None:
        self._semaphore.release()


class SlidingWindowLimiter:
    def __init__(self, *, limit: int, window: float, max_clients: int) -> None:
        self._limit = limit
        self._window = window
        self._max_clients = max_clients
        self._requests: OrderedDict[str, Deque[float]] = OrderedDict()

    def allow(self, client: str) -> bool:
        now = time.monotonic()
        timestamps = self._requests.get(client)
        if timestamps is None:
            timestamps = deque()
            self._requests[client] = timestamps
        else:
            self._requests.move_to_end(client)

        cutoff = now - self._window
        while timestamps and timestamps[0] <= cutoff:
            timestamps.popleft()
        if len(timestamps) >= self._limit:
            return False

        timestamps.append(now)
        while len(self._requests) > self._max_clients:
            self._requests.popitem(last=False)
        return True
