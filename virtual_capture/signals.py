from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Callable

from .model import now_ns


@dataclass
class Signal:
    type: str
    payload: dict[str, Any] = field(default_factory=dict)
    ns: int = field(default_factory=now_ns)
    id: int = 0


class SignalBus:
    """Synchronous broadcast bus used by the capture callback kernel."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._listeners: list[Callable[[Signal], None]] = []
        self._next_id = 1
        self.published = 0
        self.publish_errors: list[str] = []

    def subscribe(self, listener: Callable[[Signal], None]) -> Callable[[], None]:
        with self._lock:
            self._listeners.append(listener)

        def unsubscribe() -> None:
            with self._lock:
                try:
                    self._listeners.remove(listener)
                except ValueError:
                    pass

        return unsubscribe

    def publish(self, signal_type: str, payload: dict[str, Any] | None = None) -> Signal:
        with self._lock:
            signal = Signal(type=signal_type, payload=dict(payload or {}), id=self._next_id)
            self._next_id += 1
            self.published += 1
            listeners = list(self._listeners)

        for listener in listeners:
            try:
                listener(signal)
            except Exception as exc:  # A UI bridge failure must not kill capture.
                with self._lock:
                    self.publish_errors.append(f"{type(exc).__name__}: {exc}")
        return signal
