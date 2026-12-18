"""Failure classification and retry delays.

Transient errors (timeouts, lost connections) are worth retrying; terminal errors (bad data,
unknown event type) will fail again, so they go straight to the dead-letter queue.
"""

import random
from collections.abc import Callable


class TransientError(Exception):
    """A failure that may succeed if retried."""


class TerminalError(Exception):
    """A failure that will not succeed on retry."""


def classify(error: Exception) -> str:
    if isinstance(error, (TransientError, TimeoutError, ConnectionError)):
        return "transient"
    return "terminal"


def backoff(
    attempt: int,
    base: float = 0.2,
    cap: float = 5.0,
    jitter: float = 0.2,
    rng: Callable[[], float] = random.random,
) -> float:
    """Exponential backoff with +/- jitter: base * 2^(attempt-1), capped, randomised by 20%.

    Jitter stops many workers that failed at the same moment from retrying in lock-step.
    """
    raw = min(cap, base * (2 ** max(0, attempt - 1)))
    return raw * (1 - jitter + 2 * jitter * rng())
