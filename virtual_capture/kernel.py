from __future__ import annotations

import threading
import time
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, Optional

from .buffers import BufferPool, BufferRef
from .devices import VirtualCaptureDevice, get_device_profile
from .media import AviWriter, JsonlWriter, WavWriter
from .model import (
    CallbackRecord,
    Packet,
    RetentionDecision,
    RunConfig,
    now_ns,
)
from .patterns import analyze_audio_channels, crc32, decode_sequence_barcode
from .policy import BudgetedLeasePolicy
from .queueing import PacketWorker, StageQueue
from .sequence import SequenceGuard, WrongFrameError
from .signals import SignalBus
from .verify import verify_session


@dataclass
class PreviewSnapshot:
    seq: int
    width: int
    height: int
    captured_ns: int
    arrived_ns: int
    presentation_ns: int
    retention: str
    checksum: int
    pixels: bytes

    def metadata(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "width": self.width,
            "height": self.height,
            "captured_ns": self.captured_ns,
            "arrived_ns": self.arrived_ns,
            "presentation_ns": self.presentation_ns,
            "retention": self.retention,
            "checksum": self.checksum,
            "pixel_bytes": len(self.pixels),
        }

    def public_dict(self) -> dict[str, Any]:
        import base64

        data = self.metadata()
        data["pixels_b64"] = base64.b64encode(self.pixels).decode("ascii")
        return data


class CaptureKernel:
    """Owns devices, callback kernel, bounded queues, media writers and audit."""

    def __init__(self, config: Optional[RunConfig] = None, bus: Optional[SignalBus] = None) -> None:
        config = config or RunConfig()
        if not config.run_id:
            config = replace(config, run_id=f"session-{time.time_ns()}")
        self.config = config
        self.bus = bus or SignalBus()
        self.profile = get_device_profile(config.device_id)
        self.output_dir = Path(config.output_root) / config.run_id

        self._state_lock = threading.RLock()
        self.state = "idle"
        self.fatal_error: Optional[str] = None
        self.started_ns: Optional[int] = None
        self.stopped_ns: Optional[int] = None
        self.last_report: Optional[dict[str, Any]] = None

        self.video_pool = BufferPool(
            "video", self.profile.video_pool_slots, self.profile.video_frame_size
        )
        self.audio_pool = BufferPool(
            "audio", self.profile.audio_pool_slots, self.profile.audio_block_bytes
        )
        self.policy = BudgetedLeasePolicy(config)
        self.video_guard = SequenceGuard("video")
        self.audio_guard = SequenceGuard("audio")

        self.video_callbacks = 0
        self.audio_callbacks = 0
        self.sequence_gaps = 0
        self.sequence_errors = 0

        self._latest_lock = threading.Lock()
        self.latest_preview: Optional[PreviewSnapshot] = None

        self.callback_journal: Optional[JsonlWriter] = None
        self.timeline_journal: Optional[JsonlWriter] = None
        self.preview_journal: Optional[JsonlWriter] = None
        self.avi: Optional[AviWriter] = None
        self.wav: Optional[WavWriter] = None

        self.preview_queue: Optional[StageQueue] = None
        self.audio_preview_queue: Optional[StageQueue] = None
        self.record_queue: Optional[StageQueue] = None
        self.preview_worker: Optional[PacketWorker] = None
        self.audio_preview_worker: Optional[PacketWorker] = None
        self.record_worker: Optional[PacketWorker] = None
        self.device: Optional[VirtualCaptureDevice] = None

        self._stats_stop = threading.Event()
        self._stats_thread: Optional[threading.Thread] = None
        self._stop_started = False

    def _set_state(self, state: str, **payload: Any) -> None:
        with self._state_lock:
            self.state = state
        self.bus.publish("state", {"state": state, **payload})

    def start(self) -> dict[str, Any]:
        with self._state_lock:
            if self.state in {"starting", "running", "stopping"}:
                raise RuntimeError(f"capture kernel already {self.state}")
            self._set_state("starting")
        try:
            self.output_dir.mkdir(parents=True, exist_ok=True)
            self.callback_journal = JsonlWriter(self.output_dir / "callbacks.jsonl")
            self.timeline_journal = JsonlWriter(self.output_dir / "media-timeline.jsonl")
            self.preview_journal = JsonlWriter(self.output_dir / "preview-timeline.jsonl")

            if self.config.enable_recording:
                self.avi = AviWriter(self.output_dir / "recording.avi", self.profile)
                self.wav = WavWriter(
                    self.output_dir / "audio.wav",
                    self.profile.audio_rate,
                    self.profile.audio_channels,
                )

            self.preview_queue = StageQueue("video-preview", self.config.preview_queue_max)
            self.audio_preview_queue = StageQueue("audio-preview", 32)
            self.record_queue = StageQueue("record", self.config.record_queue_max)

            self.preview_worker = PacketWorker(
                "video-preview", self.preview_queue, self._render_video_preview,
                self._worker_error,
            )
            self.audio_preview_worker = PacketWorker(
                "audio-preview", self.audio_preview_queue, self._render_audio_preview,
                self._worker_error,
            )
            self.record_worker = PacketWorker(
                "record", self.record_queue, self._write_record_packet,
                self._worker_error,
            )
            self.preview_worker.start()
            self.audio_preview_worker.start()
            self.record_worker.start()

            self.device = VirtualCaptureDevice(self.profile, self.config.rhythm)
            self.device.start(
                self.video_pool,
                self.audio_pool,
                self._handle_video_callback,
                self._handle_audio_callback,
                self._device_error,
            )

            self.started_ns = now_ns()
            self._stats_stop.clear()
            self._stats_thread = threading.Thread(
                target=self._stats_loop, name="vcapture-stats", daemon=True
            )
            self._stats_thread.start()

            self._set_state(
                "running",
                device_id=self.profile.device_id,
                output_dir=str(self.output_dir),
            )
            self.bus.publish("started", self.snapshot())
            return self.snapshot()
        except Exception as exc:
            self.fatal_error = f"{type(exc).__name__}: {exc}"
            self._close_runtime_resources()
            self._set_state("error", error=self.fatal_error)
            raise

    def stop(self, timeout: float = 8.0) -> dict[str, Any]:
        with self._state_lock:
            if self.state in {"idle", "stopped"}:
                return self.last_report or self.snapshot()
            if self._stop_started and self.last_report is not None:
                return self.last_report
            self._stop_started = True
            self._set_state("stopping")

        try:
            if self.device is not None:
                self.device.stop(timeout=min(2.0, timeout))

            self._stats_stop.set()
            if self._stats_thread is not None:
                self._stats_thread.join(min(1.0, timeout))

            for worker in (self.preview_worker, self.audio_preview_worker, self.record_worker):
                if worker is not None:
                    worker.stop(timeout=min(5.0, timeout))

            self.video_pool.wait_until_free(timeout=min(3.0, timeout))
            self.audio_pool.wait_until_free(timeout=min(3.0, timeout))
            self._close_runtime_resources()

            audit = {
                "video": self.video_pool.audit(),
                "audio": self.audio_pool.audit(),
                "no_open_leases": self.video_pool.active_lease_count() == 0
                and self.audio_pool.active_lease_count() == 0,
                "all_slots_free": self.video_pool.audit()["all_free"]
                and self.audio_pool.audit()["all_free"],
            }
            report: dict[str, Any] = {"ok": False, "audit": audit}
            if self.config.enable_recording:
                report = verify_session(self.output_dir, audit=audit)
            self.last_report = report
            self.stopped_ns = now_ns()
            final_state = "error" if self.fatal_error else "stopped"
            self._set_state(
                final_state, report=report, audit=audit, fatal_error=self.fatal_error
            )
            return report
        except Exception as exc:
            self.fatal_error = f"{type(exc).__name__}: {exc}"
            self._set_state("error", error=self.fatal_error)
            raise

    def _close_runtime_resources(self) -> None:
        for writer in (self.avi, self.wav, self.callback_journal, self.timeline_journal, self.preview_journal):
            try:
                writer.close()
            except Exception:
                pass
        self.avi = None
        self.wav = None
        self.callback_journal = None
        self.timeline_journal = None
        self.preview_journal = None

    def _stats_loop(self) -> None:
        while not self._stats_stop.wait(0.2):
            try:
                self.bus.publish("stats", self.snapshot())
            except Exception:
                pass

    def _device_error(self, exc: BaseException) -> None:
        self.fatal_error = f"{type(exc).__name__}: {exc}"
        self.bus.publish("capture_failed", {"error": self.fatal_error})
        threading.Thread(
            target=self._stop_after_failure,
            args=(exc,),
            name="vcapture-failure-stop",
            daemon=True,
        ).start()

    def _worker_error(self, worker_name: str, exc: Exception) -> None:
        self.fatal_error = f"{worker_name}: {type(exc).__name__}: {exc}"
        self.bus.publish("worker_failed", {"worker": worker_name, "error": self.fatal_error})
        threading.Thread(
            target=self._stop_after_failure,
            args=(exc,),
            name="vcapture-worker-failure-stop",
            daemon=True,
        ).start()

    def _stop_after_failure(self, exc: BaseException) -> None:
        try:
            self.stop(timeout=5.0)
        except Exception as stop_exc:
            self.bus.publish("stop_failed", {"error": str(stop_exc), "cause": str(exc)})

    def _handle_video_callback(self, ref: BufferRef, seq: int, captured_ns: int) -> None:
        arrived_ns = now_ns()
        view = ref.view()
        checksum = crc32(view)
        try:
            embedded_seq = decode_sequence_barcode(
                view, self.profile.width, self.profile.height
            )
            check = self.video_guard.observe(seq, embedded_seq)
        except WrongFrameError as exc:
            self.sequence_errors += 1
            record = CallbackRecord(
                stream="video", seq=seq, device_id=self.profile.device_id,
                captured_ns=captured_ns, arrived_ns=arrived_ns,
                buffer_id=ref.slot.slot_id, generation=ref.generation,
                size=ref.slot.valid_size, checksum=checksum,
                rhythm=self.config.rhythm, sequence_ok=False, sequence_message=str(exc),
            )
            self._write_callback_record(record)
            self.bus.publish("sequence_error", record.to_dict())
            raise

        if check.gap:
            self.sequence_gaps += check.gap
            self.bus.publish(
                "sequence_gap", {"stream": "video", "seq": seq, "gap": check.gap}
            )

        self.video_callbacks += 1
        record = CallbackRecord(
            stream="video",
            seq=seq,
            device_id=self.profile.device_id,
            captured_ns=captured_ns,
            arrived_ns=arrived_ns,
            buffer_id=ref.slot.slot_id,
            generation=ref.generation,
            size=ref.slot.valid_size,
            checksum=checksum,
            rhythm=self.config.rhythm,
            sequence_message=check.message,
        )
        self._deliver(
            record,
            ref,
            consumer="video-preview",
            queue=self.preview_queue,
            pool=self.video_pool,
            drop_oldest=True,
            lag_ms=self.config.slow_render_ms,
        )
        self._deliver(
            record,
            ref,
            consumer="record",
            queue=self.record_queue,
            pool=self.video_pool,
            drop_oldest=False,
            lag_ms=0.0,
        )
        self._write_callback_record(record)
        self.bus.publish("callback", record.to_dict())

    def _handle_audio_callback(self, ref: BufferRef, seq: int, captured_ns: int) -> None:
        arrived_ns = now_ns()
        checksum = crc32(ref.view())
        check = self.audio_guard.observe(seq)
        if check.gap:
            self.sequence_gaps += check.gap

        self.audio_callbacks += 1
        record = CallbackRecord(
            stream="audio",
            seq=seq,
            device_id=self.profile.device_id,
            captured_ns=captured_ns,
            arrived_ns=arrived_ns,
            buffer_id=ref.slot.slot_id,
            generation=ref.generation,
            size=ref.slot.valid_size,
            checksum=checksum,
            rhythm=self.config.rhythm,
            sequence_message=check.message,
        )
        self._deliver(
            record,
            ref,
            consumer="audio-preview",
            queue=self.audio_preview_queue,
            pool=self.audio_pool,
            drop_oldest=True,
            lag_ms=0.0,
        )
        self._deliver(
            record,
            ref,
            consumer="record",
            queue=self.record_queue,
            pool=self.audio_pool,
            drop_oldest=False,
            lag_ms=0.0,
        )
        self._write_callback_record(record)
        self.bus.publish("callback", record.to_dict())

    def _deliver(
        self,
        record: CallbackRecord,
        ref: BufferRef,
        *,
        consumer: str,
        queue: Optional[StageQueue],
        pool: BufferPool,
        drop_oldest: bool,
        lag_ms: float,
    ) -> None:
        if queue is None:
            return
        depth = queue.qsize()
        active_leases = pool.active_lease_count()
        retention, reason = self.policy.choose_retention(
            consumer=consumer,
            queue_depth=depth,
            queue_max=queue.maxsize,
            active_leases=active_leases,
            consumer_lag_ms=lag_ms,
        )
        packet = self._build_packet(record, ref, consumer, retention)
        status, dropped = queue.offer(
            packet,
            drop_oldest=drop_oldest,
            budget_consumer=self.policy.budget_for(consumer),
        )
        if status == "full":
            packet.release()
            action = "rejected"
            dropped_seq = None
        elif status == "dropped_oldest":
            action = "dropped_oldest_queued"
            dropped_seq = dropped.seq if dropped is not None else None
        else:
            action = f"queued_{retention}"
            dropped_seq = None

        record.decisions.append(
            RetentionDecision(
                consumer=consumer,
                action=action,
                retention=retention,
                reason=reason,
                queue_depth=depth,
                active_leases=active_leases,
                budget_remaining=self.policy.budget_for(consumer).remaining(),
                dropped_seq=dropped_seq,
            )
        )

    def _build_packet(
        self, record: CallbackRecord, ref: BufferRef, consumer: str, retention: str
    ) -> Packet:
        is_video = record.stream == "video"
        packet = Packet(
            stream=record.stream,
            seq=record.seq,
            device_id=record.device_id,
            captured_ns=record.captured_ns,
            arrived_ns=record.arrived_ns,
            size=record.size,
            checksum=record.checksum,
            consumer=consumer,
            retention=retention,
            buffer_id=record.buffer_id,
            generation=record.generation,
            width=self.profile.width if is_video else 0,
            height=self.profile.height if is_video else 0,
            sample_rate=self.profile.audio_rate if not is_video else 0,
            channels=self.profile.audio_channels if not is_video else 0,
            samples_per_channel=self.profile.audio_samples_per_channel if not is_video else 0,
        )
        if retention == "lease":
            packet.lease = ref.lease(
                reason=f"{consumer}:{record.stream}#{record.seq}"
            )
        else:
            packet.payload = ref.copy_bytes()
        return packet

    def _write_callback_record(self, record: CallbackRecord) -> None:
        if self.callback_journal is not None:
            self.callback_journal.write(record.to_dict())

    def _render_video_preview(self, packet: Packet) -> None:
        view = packet.view()
        before = crc32(view)
        if self.config.slow_render_ms > 0:
            time.sleep(self.config.slow_render_ms / 1000.0)
            after = crc32(packet.view())
            if before != after:
                raise RuntimeError(
                    f"video buffer seq={packet.seq} changed while slow renderer read it"
                )
        presented_ns = now_ns()
        packet.presentation_ns = presented_ns
        pixels = bytes(packet.view())
        snapshot = PreviewSnapshot(
            seq=packet.seq,
            width=packet.width,
            height=packet.height,
            captured_ns=packet.captured_ns,
            arrived_ns=packet.arrived_ns,
            presentation_ns=presented_ns,
            retention=packet.retention,
            checksum=packet.checksum,
            pixels=pixels,
        )
        with self._latest_lock:
            self.latest_preview = snapshot
        if self.preview_journal is not None:
            self.preview_journal.write(
                {
                    "stage": "video-presented",
                    **packet.metadata(),
                    "render_delay_ms": self.config.slow_render_ms,
                    "pixel_crc32": crc32(pixels),
                }
            )
        self.bus.publish("preview_frame", snapshot.public_dict())

    def _render_audio_preview(self, packet: Packet) -> None:
        pcm = bytes(packet.view())
        levels = analyze_audio_channels(pcm, self.profile)
        presented_ns = now_ns()
        packet.presentation_ns = presented_ns
        if self.preview_journal is not None:
            self.preview_journal.write(
                {"stage": "audio-meter", **packet.metadata(), "analysis": levels}
            )
        self.bus.publish(
            "audio_level",
            {
                "seq": packet.seq,
                "captured_ns": packet.captured_ns,
                "arrived_ns": packet.arrived_ns,
                "presentation_ns": presented_ns,
                "retention": packet.retention,
                "checksum": packet.checksum,
                "analysis": levels,
            },
        )

    def _write_record_packet(self, packet: Packet) -> None:
        if self.avi is None or self.wav is None or self.timeline_journal is None:
            raise RuntimeError("recording writers are not open")
        view = packet.view()
        if packet.stream == "video":
            self.avi.write_video_frame(view, packet.width, packet.height)
        else:
            self.avi.write_audio_pcm(view, packet.size)
            self.wav.write_pcm(view[: packet.size])
        self.timeline_journal.write(
            {"stage": "muxed", "written_ns": now_ns(), **packet.metadata()}
        )

    def latest_preview_dict(self) -> Optional[dict[str, Any]]:
        with self._latest_lock:
            return self.latest_preview.public_dict() if self.latest_preview else None

    def wait_until(self, predicate: Any, timeout: float = 5.0, interval: float = 0.02) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def snapshot(self) -> dict[str, Any]:
        with self._state_lock:
            state = self.state
            fatal_error = self.fatal_error
        with self._latest_lock:
            latest = self.latest_preview.metadata() if self.latest_preview else None
        return {
            "state": state,
            "fatal_error": fatal_error,
            "device": asdict(self.profile),
            "config": asdict(self.config),
            "counts": {
                "video_callbacks": self.video_callbacks,
                "audio_callbacks": self.audio_callbacks,
                "sequence_gaps": self.sequence_gaps,
                "sequence_errors": self.sequence_errors,
            },
            "pools": {
                "video": self.video_pool.audit(),
                "audio": self.audio_pool.audit(),
            },
            "queues": [
                queue.stats() for queue in (
                    self.preview_queue, self.audio_preview_queue, self.record_queue
                ) if queue is not None
            ],
            "workers": {
                name: {
                    "alive": worker.thread.is_alive(),
                    "processed": worker.processed,
                    "errors": worker.errors,
                    "last_error": worker.last_error,
                }
                for name, worker in (
                    ("video-preview", self.preview_worker),
                    ("audio-preview", self.audio_preview_worker),
                    ("record", self.record_worker),
                )
                if worker is not None
            },
            "policy": {
                "copy_decisions": self.policy.copy_decisions,
                "lease_decisions": self.policy.lease_decisions,
                "preview_drop_budget": self.policy.preview_drop_budget.stats(),
                "record_drop_budget": self.policy.record_drop_budget.stats(),
            },
            "latest_preview": latest,
            "output_dir": str(self.output_dir),
            "files": sorted(p.name for p in self.output_dir.glob("*")) if self.output_dir.exists() else [],
            "last_report": self.last_report,
            "started_ns": self.started_ns,
            "stopped_ns": self.stopped_ns,
        }
