from __future__ import annotations

import threading

from .model import RunConfig, now_ns


class DropBudget:
    """Token-bucket budget for verifiable frame discards."""

    def __init__(self, rate_per_second: float, burst: int) -> None:
        self.rate = max(0.0, rate_per_second)
        self.capacity = max(1, burst)
        self.tokens = float(self.capacity)
        self.updated_ns = now_ns()
        self.consumed = 0
        self.refused = 0
        self._lock = threading.Lock()

    def try_consume(self) -> bool:
        with self._lock:
            current = now_ns()
            elapsed = max(0, current - self.updated_ns) / 1_000_000_000
            self.updated_ns = current
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                self.consumed += 1
                return True
            self.refused += 1
            return False

    def remaining(self) -> float:
        with self._lock:
            return self.tokens

    def stats(self) -> dict:
        with self._lock:
            return {
                "rate_per_second": self.rate,
                "burst": self.capacity,
                "tokens": round(self.tokens, 3),
                "consumed": self.consumed,
                "refused": self.refused,
            }


class BudgetedLeasePolicy:
    """Choose zero-copy leases or detached copies under bounded resource use."""

    PREVIEW_CONSUMERS = {"preview", "video-preview", "audio-preview"}

    def __init__(self, config: RunConfig) -> None:
        self.config = config
        self.max_leases = max(1, config.max_leases)
        self.preview_drop_budget = DropBudget(
            config.drop_budget_per_second, config.drop_burst
        )
        self.record_drop_budget = DropBudget(
            max(1.0, config.drop_budget_per_second * 0.25), max(2, config.drop_burst // 2)
        )
        self.copy_decisions = 0
        self.lease_decisions = 0

    def choose_retention(
        self,
        *,
        consumer: str,
        queue_depth: int,
        queue_max: int,
        active_leases: int,
        consumer_lag_ms: float = 0.0,
    ) -> tuple[str, str]:
        mode = self.config.retention_mode
        if mode == "copy":
            self.copy_decisions += 1
            return "copy", "configured-copy-only"
        if mode == "lease":
            self.lease_decisions += 1
            return "lease", "configured-lease-only"

        if active_leases >= self.max_leases:
            self.copy_decisions += 1
            return "copy", "lease-budget-full-copy-detaches-callback-buffer"
        if consumer == "video-preview" and consumer_lag_ms > 45.0:
            self.copy_decisions += 1
            return "copy", f"slow-render-lag-{consumer_lag_ms:.0f}ms-copy-to-protect-pool"
        if consumer in self.PREVIEW_CONSUMERS and queue_depth >= max(1, queue_max - 1):
            self.copy_decisions += 1
            return "copy", "queue-near-capacity-copy-avoids-long-lease-hold"
        self.lease_decisions += 1
        return "lease", "consumer-fast-enough-for-zero-copy-lease"

    def budget_for(self, consumer: str) -> DropBudget:
        if consumer in self.PREVIEW_CONSUMERS:
            return self.preview_drop_budget
        return self.record_drop_budget
