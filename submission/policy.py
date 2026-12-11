"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. The starter version runs, but it is naive on purpose:
no retry, no circuit breaker, no per-tenant limit, no load shedding. Measure
it first (`make baseline`, `make chaos`), then improve one hook at a time and
measure again. Keep every change you can justify with a number.

Rules: standard library only; do not import from vlab/; keep hook signatures.
"""
from __future__ import annotations

import random
import threading
import time

# --------------------------------------------------------------------------
# Tunables. The lab reads these; justify each value in REPORT.md.
# --------------------------------------------------------------------------
CONFIG = {
    "primary_model": "main-large",
    "fallback_model": "fallback-small",  # fallback when primary fails/opens
    "max_attempts": 3,               # total tries per model (1 = no retry)
    "request_timeout_s": 10.0,       # per provider call
    "max_inflight": 10,              # gateway concurrency cap (6 slots + 4 queue) (C)
    "tenant_rate_per_s": 9.5,        # token-bucket refill per tenant, requests/s (C)
    "tenant_burst": 15,              # token-bucket capacity per tenant (C)
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker (B)
    "breaker_reset_s": 5.0,          # how long the breaker stays open (B)
}


# --------------------------------------------------------------------------
# B1 · Retry with backoff
# --------------------------------------------------------------------------
def backoff_delay(attempt: int, retry_after_s: float | None, rng: random.Random) -> float:
    """Seconds to wait before retry number `attempt` (1 = first retry).

    `retry_after_s` is the provider's `retry-after` header when it sent a 429,
    else None. Exponential backoff with full jitter, honouring retry-after
    up to a 0.30s cap so retries stay within the TTFT SLO.
    """
    if retry_after_s is not None:
        capped = min(0.30, max(0.0, float(retry_after_s)))
        return rng.uniform(0.10 * min(1.0, capped / 0.30), capped)
    base = 0.05
    cap = 0.40
    upper = min(cap, base * (2 ** max(0, attempt - 1)))
    return rng.uniform(0.0, upper)


def is_retryable(status: int) -> bool:
    """Retry only transient errors: 429 rate-limit, 5xx server/gateway errors."""
    return status in {429, 500, 502, 503, 504}


# --------------------------------------------------------------------------
# B2 · Circuit breaker (one instance per model)
# --------------------------------------------------------------------------
class CircuitBreaker:
    """Three-state circuit breaker: closed -> open after N consecutive failures
    -> half_open after `reset_s` (single probe) -> closed on success / open on failure.
    Thread-safe across concurrent gateway worker threads."""

    def __init__(self, failure_threshold: int, reset_s: float):
        self.failure_threshold = max(1, int(failure_threshold))
        self.reset_s = float(reset_s)
        self.state = "closed"
        self._failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False
        self._lock = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if now() - self._opened_at >= self.reset_s:
                    self.state = "half_open"
                    self._probe_in_flight = True
                    return True
                return False
            # half_open: allow only one concurrent probe request
            if not self._probe_in_flight:
                self._probe_in_flight = True
                return True
            return False

    def record(self, success: bool) -> None:
        with self._lock:
            if success:
                self.state = "closed"
                self._failures = 0
                self._probe_in_flight = False
                return
            if self.state == "half_open":
                self.state = "open"
                self._opened_at = now()
                self._probe_in_flight = False
                return
            self._failures += 1
            if self._failures >= self.failure_threshold:
                self.state = "open"
                self._opened_at = now()


# --------------------------------------------------------------------------
# C1 · Per-tenant token bucket
# --------------------------------------------------------------------------
class TokenBucket:
    """Thread-safe requests-per-second token bucket for one tenant."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = float(rate_per_s)
        self.burst = float(max(1, int(burst)))
        self.tokens = self.burst
        self.last_ts = now()
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            t = now()
            elapsed = max(0.0, t - self.last_ts)
            self.last_ts = t
            self.tokens = min(self.burst, self.tokens + elapsed * self.rate_per_s)
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True
            return False


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Fail fast with 503 when gateway concurrency or recent tail latency indicates
    admitting more work will push queued requests past the 800 ms TTFT SLO."""
    if inflight >= int(CONFIG["max_inflight"]):
        return True
    if recent_p95_ttft_ms is not None and recent_p95_ttft_ms > 700.0 and inflight >= 8:
        return True
    return False


def now() -> float:
    return time.monotonic()
