import asyncio
import time


class TokenBucketLimiter:
    """Per-API-key token bucket: `rate` tokens/second, holding at most `burst` tokens."""

    def __init__(self, rate: float = 50.0, burst: int = 100) -> None:
        self.rate = rate
        self.burst = burst
        self.state: dict[str, tuple[float, float]] = {}
        self.lock = asyncio.Lock()

    async def allow(self, key: str) -> tuple[bool, float]:
        """Return (allowed, seconds_to_wait)."""
        async with self.lock:
            now = time.monotonic()
            tokens, last = self.state.get(key, (float(self.burst), now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            if tokens >= 1:
                self.state[key] = (tokens - 1, now)
                return True, 0.0
            self.state[key] = (tokens, now)
            return False, (1 - tokens) / self.rate
