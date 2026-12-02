from __future__ import annotations

import threading
from collections import deque
from typing import Callable, Optional

from .model import Packet, now_ns


class StageQueue:
    """Bounded FIFO with a verifiable overflow policy."""

    def __init__(self, name: str, maxsize: int) -> None:
        if maxsize < 1:
            raise ValueError("queue maxsize must be >= 1")
        self.name = name
        self.maxsize = maxsize
        self._items: deque[Packet] = deque()
        self._condition = threading.Condition()
        self.accepted = 0
        self.dropped_oldest = 0
        self.rejected_full = 0
        self.released_dropped = 0

    def qsize(self) -> int:
        with self._condition:
            return len(self._items)

    def offer(
        self,
        packet: Packet,
        *,
        drop_oldest: bool = False,
        budget_consumer: Optional[object] = None,
    ) -> tuple[str, Optional[Packet]]:
        with self._condition:
            if len(self._items) < self.maxsize:
                self._items.append(packet)
                self.accepted += 1
                self._condition.notify()
                return "queued", None

            if drop_oldest and budget_consumer is not None:
                consume = getattr(budget_consumer, "try_consume", None)
                if callable(consume) and consume():
                    old = self._items.popleft()
                    old.release()
                    self.released_dropped += 1
                    self.dropped_oldest += 1
                    self._items.append(packet)
                    self.accepted += 1
                    self._condition.notify()
                    return "dropped_oldest", old

            self.rejected_full += 1
            return "full", None

    def offer_blocking(
        self, packet: Packet, timeout: float = 2.0
    ) -> tuple[str, Optional[Packet]]:
        """Enqueue, blocking while full instead of dropping.

        Used only by the archive path: losing a recorder frame breaks the
        required order guarantee, so a full recording queue exerts backpressure
        on the callback rather than silently rejecting.
        """
        deadline = now_ns() + int(max(0.0, timeout) * 1_000_000_000)
        with self._condition:
            while len(self._items) >= self.maxsize:
                remaining_ns = deadline - now_ns()
                if remaining_ns <= 0:
                    self.rejected_full += 1
                    return "full_after_timeout", None
                self._condition.wait(remaining_ns / 1_000_000_000)
            self._items.append(packet)
            self.accepted += 1
            self._condition.notify()
            return "queued", None

    def get(self, timeout: float = 0.05) -> Optional[Packet]:
        with self._condition:
            if not self._items:
                self._condition.wait(timeout)
            if not self._items:
                return None
            return self._items.popleft()

    def drain(self) -> int:
        with self._condition:
            count = 0
            while self._items:
                packet = self._items.popleft()
                packet.release()
                count += 1
            return count

    def stats(self) -> dict:
        with self._condition:
            return {
                "name": self.name,
                "depth": len(self._items),
                "maxsize": self.maxsize,
                "accepted": self.accepted,
                "dropped_oldest": self.dropped_oldest,
                "rejected_full": self.rejected_full,
                "released_dropped": self.released_dropped,
            }


class PacketWorker:
    def __init__(
        self,
        name: str,
        queue: StageQueue,
        handler: Callable[[Packet], None],
        on_error: Optional[Callable[[str, Exception], None]] = None,
    ) -> None:
        self.name = name
        self.queue = queue
        self.handler = handler
        self.on_error = on_error
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, name=f"vcapture-{name}", daemon=True)
        self.processed = 0
        self.errors = 0
        self.last_error: Optional[str] = None

    def start(self) -> None:
        self.thread.start()

    def _run(self) -> None:
        while not self.stop_event.is_set() or self.queue.qsize() > 0:
            packet = self.queue.get(timeout=0.05)
            if packet is None:
                continue
            try:
                self.handler(packet)
                self.processed += 1
            except Exception as exc:
                self.errors += 1
                self.last_error = f"{type(exc).__name__}: {exc}"
                if self.on_error is not None:
                    try:
                        self.on_error(self.name, exc)
                    except Exception:
                        pass
            finally:
                packet.release()

    def stop(self, timeout: float = 5.0) -> bool:
        self.stop_event.set()
        self.thread.join(timeout)
        return not self.thread.is_alive()
