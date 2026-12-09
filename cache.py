import asyncio
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from typing import Generic, TypeVar

T = TypeVar("T")


class TTLCache(Generic[T]):
    """Bounded TTL/LRU cache owned by one event loop."""

    def __init__(self, *, ttl: float, max_items: int) -> None:
        self._ttl = ttl
        self._max_items = max_items
        self._entries: OrderedDict[Hashable, tuple[float, T]] = OrderedDict()
        self._inflight: dict[Hashable, asyncio.Task[T]] = {}

    async def get_or_create(
        self, key: Hashable, factory: Callable[[], Awaitable[T]]
    ) -> tuple[T, bool]:
        cached = self._entries.get(key)
        if cached is not None:
            if cached[0] > time.monotonic():
                self._entries.move_to_end(key)
                return cached[1], True
            del self._entries[key]

        # Registration is atomic on the owning loop up to the first await.
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(factory())
            self._inflight[key] = task
            task.add_done_callback(lambda completed: self._finish(key, completed))

        return await asyncio.shield(task), False

    def _finish(self, key: Hashable, task: asyncio.Task[T]) -> None:
        del self._inflight[key]
        if task.cancelled() or task.exception() is not None:
            return
        now = time.monotonic()
        if len(self._entries) >= self._max_items:
            expired = [key for key, (expiry, _) in self._entries.items() if expiry <= now]
            for stale in expired:
                del self._entries[stale]
        self._entries[key] = (now + self._ttl, task.result())
        if len(self._entries) > self._max_items:
            self._entries.popitem(last=False)

    async def wait_pending(self) -> None:
        if self._inflight:
            await asyncio.gather(*self._inflight.values(), return_exceptions=True)
