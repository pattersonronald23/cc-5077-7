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
    """Choose between device-block leases, detached copies, and skipping.

    The decision is driven by three inputs: the purpose of the consumer
    (a preview is allowed to drop stale frames, an archive must keep order),
    the remaining lease term of a device block, and the pressure signals
    (queue depth, active leases, consumer lag).
    """

    PREVIEW_CONSUMERS = {"preview", "video-preview", "audio-preview"}
    ARCHIVE_CONSUMERS = {"record", "archive", "archive-encode"}

    # How long a preview may hold a device block before it must give it back.
    PREVIEW_LEASE_TERM_MS = 80.0
    # Archive encoding is allowed a longer term but bounded; the block still
    # has to return before the recording watermark stalls.
    ARCHIVE_LEASE_TERM_MS = 250.0

    def __init__(self, config: RunConfig) -> None:
        self.config = config
        self.max_leases = max(1, config.max_leases)
        self.weight_mode = config.weight_mode
        self.preview_drop_budget = DropBudget(
            config.drop_budget_per_second, config.drop_burst
        )
        self.record_drop_budget = DropBudget(
            max(1.0, config.drop_budget_per_second * 0.25), max(2, config.drop_burst // 2)
        )
        self.copy_decisions = 0
        self.lease_decisions = 0
        self.skip_decisions = 0
        self.preview_skips = 0
        self.archive_skips = 0
        self.archive_order_protected = 0
        self.lease_term_expired_decisions = 0

    def purpose_of(self, consumer: str) -> str:
        if consumer in self.ARCHIVE_CONSUMERS:
            return "archive"
        if consumer in self.PREVIEW_CONSUMERS:
            return "preview"
        return "other"

    def lease_term_ns(self, consumer: str) -> int:
        purpose = self.purpose_of(consumer)
        if purpose == "archive":
            ms = self.ARCHIVE_LEASE_TERM_MS
        else:
            ms = self.PREVIEW_LEASE_TERM_MS
        return int(ms * 1_000_000)

    def choose_retention(
        self,
        *,
        consumer: str,
        queue_depth: int,
        queue_max: int,
        active_leases: int,
        consumer_lag_ms: float = 0.0,
        lease_remaining_ms: float | None = None,
        device_slots_available: int | None = None,
        device_slot_count: int | None = None,
    ) -> tuple[str, str]:
        """Return ``(action, reason)`` where action is lease/copy/skip.

        The inputs encode the two facts that matter here:
        * ``lease_remaining_ms`` — the term the device block may be retained.
          A consumer whose own delay exceeds that term cannot profitably lease.
        * ``device_slot_count`` — how many blocks the hardware exposes. With
          two blocks, every consumer that leases one keeps the producer on its
          heels; the policy re-routes to copies instead of asserting zero-copy.
        """
        mode = self.weight_mode
        if self.config.retention_mode != "auto":
            # Legacy selector remains authoritative for forced lease/copy.
            mode = self.config.retention_mode
        purpose = self.purpose_of(consumer)
        if mode == "lease" and purpose == "archive":
            # Binding every consumer to a device block is what the "async lease
            # the capture block" strategy means; but the archive must not be
            # the one that exhausts a two-block device. Lease applies to
            # preview/other consumers; the recorder keeps its own copy pool.
            mode = "copy"
            self.copy_decisions += 1
            return "copy", "lease-strategy-archive-uses-independent-copy-pool"
        scarce = device_slot_count is not None and device_slot_count <= 2
        queue_full = queue_depth >= queue_max
        if lease_remaining_ms is None:
            lease_remaining_ms = (
                self.ARCHIVE_LEASE_TERM_MS if purpose == "archive"
                else self.PREVIEW_LEASE_TERM_MS
            )

        if mode == "copy":
            self.copy_decisions += 1
            return "copy", "configured-copy-only"
        if mode == "lease":
            self.lease_decisions += 1
            return "lease", "configured-lease-only"

        term_shorter_than_lag = (
            lease_remaining_ms is not None
            and consumer_lag_ms > lease_remaining_ms * 0.9
        )
        if term_shorter_than_lag:
            self.lease_term_expired_decisions += 1

        if purpose == "archive":
            # The archive must keep every frame in order. It never skips; it
            # either leases a block it can return in time, or copies into its
            # own independent pool so a slow encoder cannot pin the device.
            if queue_depth >= max(1, queue_max - 1):
                self.copy_decisions += 1
                return "copy", "archive-queue-near-capacity-copy-preserves-order"
            if scarce or term_shorter_than_lag:
                self.copy_decisions += 1
                return "copy", "archive-uses-independent-copy-pool-not-device-blocks"
            if active_leases >= self.max_leases:
                self.copy_decisions += 1
                return "copy", "lease-budget-full-archive-copies"
            self.lease_decisions += 1
            return "lease", "archive-fast-enough-for-zero-copy-lease"

        # Preview is allowed to drop stale frames.
        if scarce and queue_full:
            self.skip_decisions += 1
            self.preview_skips += 1
            return "skip", "source-blocks-scarce-and-preview-queue-full-drop-stale"
        if term_shorter_than_lag:
            self.copy_decisions += 1
            return "copy", (
                f"slow-render-lag-{consumer_lag_ms:.0f}ms-lease-term-"
                f"{lease_remaining_ms:.0f}ms-preview-detaches"
            )
        if scarce:
            self.copy_decisions += 1
            return "copy", "source-blocks-scarce-preview-copies-to-keep-device-free"
        if active_leases >= self.max_leases:
            self.copy_decisions += 1
            return "copy", "lease-budget-full-copy-detaches-callback-buffer"
        if queue_depth >= max(1, queue_max - 1):
            self.copy_decisions += 1
            return "copy", "queue-near-capacity-copy-avoids-long-lease-hold"
        self.lease_decisions += 1
        return "lease", "consumer-fast-enough-for-zero-copy-lease"

    def note_archive_kept(self, count: int = 1) -> None:
        self.archive_order_protected += count

    def budget_for(self, consumer: str) -> DropBudget:
        if consumer in self.PREVIEW_CONSUMERS:
            return self.preview_drop_budget
        return self.record_drop_budget

    def stats(self) -> dict:
        return {
            "weight_mode": self.weight_mode,
            "lease_decisions": self.lease_decisions,
            "copy_decisions": self.copy_decisions,
            "skip_decisions": self.skip_decisions,
            "preview_skips": self.preview_skips,
            "archive_skips": self.archive_skips,
            "archive_order_protected": self.archive_order_protected,
            "lease_term_expired_decisions": self.lease_term_expired_decisions,
        }
