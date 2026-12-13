"""Retry with capped exponential backoff and full jitter.

Used around I/O that fails transiently (database restarts, broker unavailability). Errors that will
never succeed on retry (bad data) must not reach here: they are quarantined or dead-lettered instead.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable

log = logging.getLogger(__name__)


def backoff_delay(attempt: int, base: float = 0.2, cap: float = 10.0, rng: random.Random | None = None) -> float:
    """Delay before retry number `attempt` (1-based): uniform in [0, min(cap, base * 2**(attempt-1))]."""
    rng = rng or random
    return rng.uniform(0, min(cap, base * 2 ** (attempt - 1)))


def retry[T](
    fn: Callable[[], T],
    *,
    attempts: int,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
    base: float = 0.2,
    cap: float = 10.0,
    what: str = "operation",
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call `fn` up to `attempts` times; re-raise the last error when all attempts fail."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except retry_on as exc:
            if attempt == attempts:
                log.error("%s failed after %d attempts", what, attempts, extra={"error": repr(exc)})
                raise
            delay = backoff_delay(attempt, base, cap)
            log.warning(
                "%s failed, retrying", what,
                extra={"attempt": attempt, "delay_s": round(delay, 3), "error": repr(exc)},
            )
            sleep(delay)
    raise AssertionError("unreachable")
