from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional


def now_ns() -> int:
    return time.monotonic_ns()


@dataclass(frozen=True)
class DeviceProfile:
    device_id: str
    display_name: str
    width: int
    height: int
    video_fps: int
    audio_rate: int
    audio_channels: int
    audio_block_ms: int
    video_pool_slots: int = 8
    audio_pool_slots: int = 12
    failure_after_video: int = 0
    description: str = ""

    @property
    def video_frame_size(self) -> int:
        return self.width * self.height * 3

    @property
    def audio_block_bytes(self) -> int:
        samples_per_channel = self.audio_rate * self.audio_block_ms // 1000
        return samples_per_channel * self.audio_channels * 2

    @property
    def audio_samples_per_channel(self) -> int:
        return self.audio_rate * self.audio_block_ms // 1000


@dataclass
class RunConfig:
    device_id: str = "label-320"
    rhythm: str = "steady"
    slow_render_ms: float = 0.0
    preview_queue_max: int = 3
    record_queue_max: int = 64
    retention_mode: str = "auto"
    drop_budget_per_second: float = 8.0
    drop_burst: int = 16
    max_leases: int = 6
    weight_mode: str = "auto"
    consumer_release_lag_ms: float = 0.0
    copy_pool_slots: int = 4
    stop_delay_ms: float = 0.0
    stop_after_video: int = 0
    output_root: str = "runtime_outputs"
    run_id: Optional[str] = None
    enable_recording: bool = True
    open_browser: bool = False

    # Device: how many capture blocks the simulated hardware actually exposes.
    # ``None`` keeps the legacy per-device vendor pool; 1 or 2 exercises the
    # "only two blocks, slow consumer crosses the next callback" scenario.
    device_slots: Optional[int] = None

    # How long the device producer is allowed to wait for a free block. A
    # positive value turns "pool exhausted" into measured callback head-blocking
    # instead of an immediate failure.
    capture_wait_ms: float = 0.0

    # Recording uses its own archive memory; preview borrows device blocks or an
    # independently-budgeted copy pool.
    record_copy_pool_slots: int = 16

    # When set, every eligible video/audio callback re-reads the retained frame
    # after the configured lag to prove ownership (or detect a violation).
    audio_release_lag_ms: float = 0.0

    def output_dir(self) -> Path:
        root = Path(self.output_root)
        run_id = self.run_id or "session"
        return root / run_id


@dataclass
class Packet:
    stream: str
    seq: int
    device_id: str
    captured_ns: int
    arrived_ns: int
    size: int
    checksum: int
    consumer: str
    retention: str
    buffer_id: int = -1
    generation: int = 0
    payload: Optional[bytes] = None
    lease: Any = None
    width: int = 0
    height: int = 0
    sample_rate: int = 0
    channels: int = 0
    samples_per_channel: int = 0
    presentation_ns: Optional[int] = None
    released: bool = False
    # lease: a retained read-only claim on a device block.
    # copy:  a detached byte payload in an independently-budgeted copy pool.
    lease_term_ns: Optional[int] = None
    copy_handle: Optional[int] = None
    release_fn: Any = None
    drop_reason: Optional[str] = None

    def view(self) -> memoryview:
        if self.lease is not None:
            return self.lease.view()
        if self.payload is None:
            raise RuntimeError("packet has no readable payload")
        return memoryview(self.payload)

    def release(self) -> None:
        if self.released:
            return
        self.released = True
        if self.release_fn is not None:
            try:
                self.release_fn(self)
            except Exception:
                pass
        if self.lease is not None:
            self.lease.release()
            self.lease = None
        self.copy_handle = None
        self.payload = None

    @property
    def residency_kind(self) -> str:
        if self.lease is not None:
            return "device-lease"
        if self.payload is not None:
            return "detached-copy"
        return "none"

    def metadata(self) -> dict[str, Any]:
        return {
            "stream": self.stream,
            "seq": self.seq,
            "device_id": self.device_id,
            "captured_ns": self.captured_ns,
            "arrived_ns": self.arrived_ns,
            "presentation_ns": self.presentation_ns,
            "size": self.size,
            "checksum": self.checksum,
            "consumer": self.consumer,
            "retention": self.retention,
            "buffer_id": self.buffer_id,
            "generation": self.generation,
            "width": self.width,
            "height": self.height,
            "sample_rate": self.sample_rate,
            "channels": self.channels,
            "samples_per_channel": self.samples_per_channel,
        }


@dataclass
class RetentionDecision:
    consumer: str
    action: str
    retention: str
    reason: str
    queue_depth: int
    active_leases: int
    budget_remaining: float
    dropped_seq: Optional[int] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "consumer": self.consumer,
            "action": self.action,
            "retention": self.retention,
            "reason": self.reason,
            "queue_depth": self.queue_depth,
            "active_leases": self.active_leases,
            "budget_remaining": self.budget_remaining,
            "dropped_seq": self.dropped_seq,
        }


@dataclass
class CallbackRecord:
    stream: str
    seq: int
    device_id: str
    captured_ns: int
    arrived_ns: int
    buffer_id: int
    generation: int
    size: int
    checksum: int
    rhythm: str
    decisions: list[RetentionDecision] = field(default_factory=list)
    sequence_ok: bool = True
    sequence_message: str = "ok"

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream": self.stream,
            "seq": self.seq,
            "device_id": self.device_id,
            "captured_ns": self.captured_ns,
            "arrived_ns": self.arrived_ns,
            "buffer_id": self.buffer_id,
            "generation": self.generation,
            "size": self.size,
            "checksum": self.checksum,
            "rhythm": self.rhythm,
            "sequence_ok": self.sequence_ok,
            "sequence_message": self.sequence_message,
            "decisions": [d.to_dict() for d in self.decisions],
        }
