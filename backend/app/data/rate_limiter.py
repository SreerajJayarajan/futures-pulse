import asyncio
import time

class AsyncRateLimiter:
    """Conservative local request-weight limiter; Binance headers are authoritative."""
    def __init__(self, weight_per_minute: int = 1200) -> None:
        self.weight_per_minute = max(1, weight_per_minute)
        self.seconds_per_weight = 60.0 / self.weight_per_minute
        self._lock = asyncio.Lock()
        self._next_allowed = 0.0
        self.server_used_weight: int | None = None

    async def acquire(self, weight: int = 1) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = max(0.0, self._next_allowed - now)
            self._next_allowed = max(now, self._next_allowed) + self.seconds_per_weight * max(1, weight)
        if wait:
            await asyncio.sleep(wait)

    def observe_headers(self, headers) -> None:
        value = headers.get("x-mbx-used-weight-1m")
        if value and value.isdigit():
            self.server_used_weight = int(value)
