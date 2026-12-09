import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Generic, TypeVar

T = TypeVar("T")


class TTLCache(Generic[T]):
    """Small in-process TTL cache that coalesces identical concurrent work."""

    def __init__(self, *, ttl: float, max_items: int) -> None:
        self._ttl = ttl
        self._max_items = max_items
        self._entries: OrderedDict[str, tuple[float, T]] = OrderedDict()
        self._inflight: dict[str, asyncio.Task[T]] = {}
        self._lock = asyncio.Lock()

    async def get_or_create(
        self, key: str, factory: Callable[[], Awaitable[T]]
    ) -> tuple[T, bool]:
        now = time.monotonic()
        async with self._lock:
            self._expire(now)
            cached = self._entries.get(key)
            if cached is not None:
                if cached[0] > now:
                    self._entries.move_to_end(key)
                    return cached[1], True
                self._entries.pop(key, None)

            task = self._inflight.get(key)
            if task is None:
                task = asyncio.create_task(factory())
                self._inflight[key] = task
                task.add_done_callback(lambda completed: self._finish(key, completed))

        return await asyncio.shield(task), False

    def _finish(self, key: str, task: asyncio.Task[T]) -> None:
        if task.cancelled() or task.exception() is not None:
            asyncio.create_task(self._discard(key, task))
            return
        asyncio.create_task(self._store(key, task, task.result()))

    async def _discard(self, key: str, task: asyncio.Task[T]) -> None:
        async with self._lock:
            if self._inflight.get(key) is task:
                self._inflight.pop(key, None)

    async def _store(self, key: str, task: asyncio.Task[T], value: T) -> None:
        async with self._lock:
            if self._inflight.get(key) is not task:
                return
            self._inflight.pop(key, None)
            self._entries[key] = (time.monotonic() + self._ttl, value)
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_items:
                self._entries.popitem(last=False)

    def _expire(self, now: float) -> None:
        expired = [key for key, (expires_at, _) in self._entries.items() if expires_at <= now]
        for key in expired:
            self._entries.pop(key, None)
