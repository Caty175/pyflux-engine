import asyncio
from collections.abc import Callable
from math import isfinite
from threading import Lock
from time import monotonic


class TokenBucket:
    """Initially full bucket with continuous refill in tokens per second."""

    def __init__(
        self, rate: float, capacity: int = 1, *, clock: Callable[[], float] = monotonic
    ):
        if not isfinite(rate) or rate <= 0:
            raise ValueError("rate must be finite and positive")
        if type(capacity) is not int or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self._rate = rate
        self._capacity = capacity
        self._clock = clock
        self._last = clock()
        self._tokens = float(capacity)
        self._lock = Lock()

    def _take(self) -> float:
        with self._lock:
            now = max(self._clock(), self._last)
            self._tokens = min(
                self._capacity, self._tokens + (now - self._last) * self._rate
            )
            self._last = now
            if self._tokens >= 1:
                self._tokens -= 1
                return 0
            return (1 - self._tokens) / self._rate

    def try_acquire(self) -> bool:
        return self._take() == 0

    async def acquire(self) -> None:
        while delay := self._take():
            await asyncio.sleep(delay)
