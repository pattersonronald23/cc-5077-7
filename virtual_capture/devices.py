from __future__ import annotations

import threading
from collections.abc import Callable

from .buffers import BufferPool, BufferRef
from .model import DeviceProfile, now_ns
from .patterns import render_audio_block, render_video_frame


class VirtualDeviceError(RuntimeError):
    pass


class DeviceCallbackFailure(VirtualDeviceError):
    pass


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


class VirtualCaptureDevice:
    """Software device that produces real pixel/PCM payloads on callback threads."""

    def __init__(self, profile: DeviceProfile, rhythm: str = "steady") -> None:
        self.profile = profile
        self.rhythm = rhythm
        self.stop_event = threading.Event()
        self.video_thread: threading.Thread | None = None
        self.audio_thread: threading.Thread | None = None
        self.last_error: BaseException | None = None
        self.video_callbacks = 0
        self.audio_callbacks = 0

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
                slot = pool.checkout(seq, self.profile.video_frame_size)
                frame = render_video_frame(self.profile, seq)
                slot.data[: self.profile.video_frame_size] = frame
                slot.valid_size = self.profile.video_frame_size
                ref = pool.make_ref(slot)
                on_video(ref, seq, captured_ns)
                self.video_callbacks += 1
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
                slot = pool.checkout(seq, self.profile.audio_block_bytes)
                pcm = render_audio_block(self.profile, seq)
                slot.data[: self.profile.audio_block_bytes] = pcm
                slot.valid_size = self.profile.audio_block_bytes
                ref = pool.make_ref(slot)
                on_audio(ref, seq, captured_ns)
                self.audio_callbacks += 1
            except BaseException as exc:
                self._report_error(on_error, exc)
                return
            finally:
                if ref is not None:
                    pool.finish_callback(ref)
            if self.stop_event.wait(interval):
                return
