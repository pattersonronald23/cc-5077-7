from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass, field

from .buffers import BufferExhausted, BufferPool, BufferRef
from .model import DeviceProfile, now_ns
from .patterns import render_audio_block, render_video_frame


class VirtualDeviceError(RuntimeError):
    pass


class DeviceCallbackFailure(VirtualDeviceError):
    pass


@dataclass
class CallbackObservation:
    """One callback's head/tail timings, used to prove head blocking."""

    stream: str
    seq: int
    checkout_wait_ms: float
    callback_start_ns: int
    callback_end_ns: int
    wait_ns: int

    @property
    def callback_ms(self) -> float:
        return (self.callback_end_ns - self.callback_start_ns) / 1_000_000.0

    @property
    def tail_ms(self) -> float:
        # tail = callback body cost minus the head-block wait spent on a block
        # that was not free when the callback opened.
        return max(0.0, self.callback_ms - self.checkout_wait_ms)


@dataclass
class DeviceRuntime:
    """Observability for the device producer and its callback head."""

    wait_timeout_s: float = 0.0
    observations: list[CallbackObservation] = field(default_factory=list)
    callbacks_started: int = 0
    callbacks_completed: int = 0
    head_blocked: dict[str, int] = field(default_factory=lambda: {"video": 0, "audio": 0})
    head_wait_total_ns: dict[str, int] = field(default_factory=lambda: {"video": 0, "audio": 0})
    head_wait_max_ns: dict[str, int] = field(default_factory=lambda: {"video": 0, "audio": 0})
    exhausted: int = 0

    def record(self, observation: CallbackObservation) -> None:
        self.observations.append(observation)

    def record_wait(self, stream: str, wait_ns: int) -> None:
        # Sub-0.1ms waits are lock jitter, not a callback that crossed into the
        # next interval because all device blocks were retained.
        if wait_ns < 100_000:
            return
        self.head_blocked[stream] += 1
        self.head_wait_total_ns[stream] += wait_ns
        self.head_wait_max_ns[stream] = max(self.head_wait_max_ns[stream], wait_ns)

    def summary(self) -> dict:
        tails = [o.tail_ms for o in self.observations]
        heads = [o.checkout_wait_ms for o in self.observations]
        video_order = [o.seq for o in self.observations if o.stream == "video"]
        audio_order = [o.seq for o in self.observations if o.stream == "audio"]
        out_of_order = [
            stream for stream, order in (("video", video_order), ("audio", audio_order))
            for i in range(1, len(order)) if order[i] <= order[i - 1]
        ]
        return {
            "callbacks_started": self.callbacks_started,
            "callbacks_completed": self.callbacks_completed,
            "head_blocked": dict(self.head_blocked),
            "head_blocked_total": sum(self.head_blocked.values()),
            "head_wait_total_ms": {
                k: round(v / 1_000_000, 3) for k, v in self.head_wait_total_ns.items()
            },
            "head_wait_max_ms": {
                k: round(v / 1_000_000, 3) for k, v in self.head_wait_max_ns.items()
            },
            "callback_tail_p50_ms": round(_percentile(tails, 50), 3) if tails else 0.0,
            "callback_tail_p95_ms": round(_percentile(tails, 95), 3) if tails else 0.0,
            "callback_tail_max_ms": round(max(tails), 3) if tails else 0.0,
            "head_wait_p95_ms": round(_percentile(heads, 95), 3) if heads else 0.0,
            "callback_order_violations": len(out_of_order),
            "waited_callback_samples": [o.seq for o in self.observations if o.wait_ns > 0],
        }


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = (len(ordered) - 1) * (pct / 100.0)
    low = int(rank)
    high = min(len(ordered) - 1, low + 1)
    frac = rank - low
    return ordered[low] + (ordered[high] - ordered[low]) * frac


VIRTUAL_DEVICES: list[DeviceProfile] = [
    DeviceProfile(
        device_id="label-320",
        display_name="虚拟采集卡 VCAP-320 · 带帧号",
        width=320,
        height=180,
        video_fps=20,
        audio_rate=16000,
        audio_channels=2,
        audio_block_ms=20,
        video_pool_slots=8,
        audio_pool_slots=16,
        description="320x180 RGB24 @20fps, 16kHz stereo PCM blocks",
    ),
    DeviceProfile(
        device_id="label-640",
        display_name="虚拟采集卡 VCAP-640 · 高清帧号",
        width=640,
        height=360,
        video_fps=15,
        audio_rate=48000,
        audio_channels=2,
        audio_block_ms=10,
        video_pool_slots=6,
        audio_pool_slots=24,
        description="640x360 RGB24 @15fps, 48kHz stereo PCM blocks",
    ),
    DeviceProfile(
        device_id="rhythm-lab",
        display_name="节奏实验室 VCAP-RHYTHM",
        width=256,
        height=144,
        video_fps=12,
        audio_rate=8000,
        audio_channels=2,
        audio_block_ms=25,
        video_pool_slots=10,
        audio_pool_slots=16,
        description="256x144 with steady/jitter/burst callback rhythms",
    ),
    DeviceProfile(
        device_id="fault-inject",
        display_name="故障注入卡 VCAP-FAULT",
        width=320,
        height=180,
        video_fps=20,
        audio_rate=16000,
        audio_channels=2,
        audio_block_ms=20,
        video_pool_slots=8,
        audio_pool_slots=16,
        failure_after_video=6,
        description="Emits six valid callbacks then fails on the callback kernel",
    ),
]


def get_device_profile(device_id: str) -> DeviceProfile:
    for profile in VIRTUAL_DEVICES:
        if profile.device_id == device_id:
            return profile
    available = ", ".join(p.device_id for p in VIRTUAL_DEVICES)
    raise KeyError(f"unknown virtual device {device_id!r}; available: {available}")


VideoCallback = Callable[[BufferRef, int, int], None]
AudioCallback = Callable[[BufferRef, int, int], None]
DeviceErrorCallback = Callable[[BaseException], None]


def video_interval_seconds(seq: int, rhythm: str, profile: DeviceProfile) -> float:
    if rhythm == "jitter":
        pattern = (0.042, 0.068, 0.031, 0.089, 0.055)
        return pattern[(seq - 1) % len(pattern)]
    if rhythm == "burst":
        pattern = (0.018, 0.018, 0.018, 0.120)
        return pattern[(seq - 1) % len(pattern)]
    return 1.0 / max(1, profile.video_fps)


def callback_interval_seconds(
    seq: int, rhythm: str, profile: DeviceProfile, kind: str = "video"
) -> float:
    if kind == "video":
        return video_interval_seconds(seq, rhythm, profile)
    return profile.audio_block_ms / 1000.0


def checkout_with_wait(
    pool: BufferPool,
    seq: int,
    required_size: int,
    wait_s: float,
    stop_event: threading.Event,
) -> tuple["BufferSlot", int]:
    """Check out a block and return ``(slot, wait_ns)``.

    ``wait_s`` > 0 lets the producer cross into the next callback interval when
    no block is free; this is the measured head-blocking path.
    """
    started_ns = now_ns()
    if wait_s <= 0:
        slot = pool.checkout(seq, required_size)
    else:
        slot = pool.checkout_wait(seq, required_size, wait_s, stop_event)
    return slot, now_ns() - started_ns


class VirtualCaptureDevice:
    """Software device that produces real pixel/PCM payloads on callback threads."""

    def __init__(
        self,
        profile: DeviceProfile,
        rhythm: str = "steady",
        *,
        wait_timeout_s: float = 0.0,
    ) -> None:
        self.profile = profile
        self.rhythm = rhythm
        self.stop_event = threading.Event()
        self.video_thread: threading.Thread | None = None
        self.audio_thread: threading.Thread | None = None
        self.last_error: BaseException | None = None
        self.video_callbacks = 0
        self.audio_callbacks = 0
        self.runtime = DeviceRuntime(wait_timeout_s=wait_timeout_s)

    def start(
        self,
        video_pool: BufferPool,
        audio_pool: BufferPool,
        on_video: VideoCallback,
        on_audio: AudioCallback,
        on_error: DeviceErrorCallback | None = None,
    ) -> None:
        self.stop_event.clear()
        self.video_thread = threading.Thread(
            target=self._video_loop,
            args=(video_pool, on_video, on_error),
            name="vcapture-device-video",
            daemon=True,
        )
        self.audio_thread = threading.Thread(
            target=self._audio_loop,
            args=(audio_pool, on_audio, on_error),
            name="vcapture-device-audio",
            daemon=True,
        )
        self.video_thread.start()
        self.audio_thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self.stop_event.set()
        if self.video_thread is not None:
            self.video_thread.join(timeout)
        if self.audio_thread is not None:
            self.audio_thread.join(timeout)

    def threads(self) -> list[threading.Thread]:
        return [t for t in (self.video_thread, self.audio_thread) if t is not None]

    def _report_error(self, on_error: DeviceErrorCallback | None, exc: BaseException) -> None:
        self.last_error = exc
        if on_error is not None:
            on_error(exc)

    def _video_loop(
        self,
        pool: BufferPool,
        on_video: VideoCallback,
        on_error: DeviceErrorCallback | None,
    ) -> None:
        seq = 0
        while not self.stop_event.is_set():
            seq += 1
            captured_ns = now_ns()
            ref: BufferRef | None = None
            try:
                slot, wait_ns = checkout_with_wait(
                    pool, seq, self.profile.video_frame_size,
                    self.runtime.wait_timeout_s, self.stop_event,
                )
                if wait_ns > 0:
                    self.runtime.record_wait("video", wait_ns)
                frame = render_video_frame(self.profile, seq)
                slot.data[: self.profile.video_frame_size] = frame
                slot.valid_size = self.profile.video_frame_size
                ref = pool.make_ref(slot)
                callback_start_ns = now_ns()
                self.runtime.callbacks_started += 1
                on_video(ref, seq, captured_ns)
                self.video_callbacks += 1
                self.runtime.callbacks_completed += 1
                self.runtime.record(CallbackObservation(
                    stream="video", seq=seq,
                    checkout_wait_ms=wait_ns / 1_000_000.0,
                    callback_start_ns=callback_start_ns,
                    callback_end_ns=now_ns(),
                    wait_ns=wait_ns,
                ))
            except BufferExhausted as exc:
                # A block-starved producer while a stop is in progress is the
                # expected shutdown race, not an injected device failure.
                if self.stop_event.is_set():
                    self.runtime.exhausted += 1
                    return
                self._report_error(on_error, exc)
                return
            except BaseException as exc:  # Keep the device thread's failure explicit.
                self._report_error(on_error, exc)
                return
            finally:
                if ref is not None:
                    pool.finish_callback(ref)

            if self.profile.failure_after_video and seq >= self.profile.failure_after_video:
                failure = DeviceCallbackFailure(
                    f"{self.profile.device_id} injected failure after video seq={seq}"
                )
                self._report_error(on_error, failure)
                return

            interval = video_interval_seconds(seq, self.rhythm, self.profile)
            if self.stop_event.wait(interval):
                return

    def _audio_loop(
        self,
        pool: BufferPool,
        on_audio: AudioCallback,
        on_error: DeviceErrorCallback | None,
    ) -> None:
        seq = 0
        interval = self.profile.audio_block_ms / 1000.0
        while not self.stop_event.is_set():
            seq += 1
            captured_ns = now_ns()
            ref: BufferRef | None = None
            try:
                slot, wait_ns = checkout_with_wait(
                    pool, seq, self.profile.audio_block_bytes,
                    self.runtime.wait_timeout_s, self.stop_event,
                )
                if wait_ns > 0:
                    self.runtime.record_wait("audio", wait_ns)
                pcm = render_audio_block(self.profile, seq)
                slot.data[: self.profile.audio_block_bytes] = pcm
                slot.valid_size = self.profile.audio_block_bytes
                ref = pool.make_ref(slot)
                callback_start_ns = now_ns()
                self.runtime.callbacks_started += 1
                on_audio(ref, seq, captured_ns)
                self.audio_callbacks += 1
                self.runtime.callbacks_completed += 1
                self.runtime.record(CallbackObservation(
                    stream="audio", seq=seq,
                    checkout_wait_ms=wait_ns / 1_000_000.0,
                    callback_start_ns=callback_start_ns,
                    callback_end_ns=now_ns(),
                    wait_ns=wait_ns,
                ))
            except BufferExhausted as exc:
                if self.stop_event.is_set():
                    self.runtime.exhausted += 1
                    return
                self._report_error(on_error, exc)
                return
            except BaseException as exc:
                self._report_error(on_error, exc)
                return
            finally:
                if ref is not None:
                    pool.finish_callback(ref)
            if self.stop_event.wait(interval):
                return
