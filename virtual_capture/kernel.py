from __future__ import annotations

import threading
import time
import json
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any, Optional

from .buffers import BufferPool, BufferRef, DetachedCopyPool, LeaseExpiredError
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
    """Owns devices, callback kernel, bounded queues, media writers and audit.

    Two delivery strategies are wired behind one switch (``RunConfig.weight_mode``):

    * ``lease`` / ``auto`` — consumers borrow the device's capture blocks. A
      slow consumer keeps a block leased across the next callback, which either
      exhausts the two exposed blocks (callback head blocking) or forces the
      policy to copy/skip.
    * ``copy`` — every consumer detaches the frame into an independently
      budgeted copy pool inside the callback; the device blocks are returned
      before the callback ends, at the cost of copy memory and a callback tail.

    The kernel records the evidence for both: callback head/tail latency,
    device-block peak residency, detached-copy peak bytes, and frame-ownership
    violations (a retained block whose generation/content no longer matches the
    frame it claims to hold).
    """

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

        video_slots = config.device_slots if config.device_slots else self.profile.video_pool_slots
        audio_slots = config.device_slots if config.device_slots else self.profile.audio_pool_slots
        self.video_pool = BufferPool(
            "video", video_slots, self.profile.video_frame_size, role="device", proof=True
        )
        self.audio_pool = BufferPool(
            "audio", audio_slots, self.profile.audio_block_bytes, role="device", proof=True
        )
        # Detached copy memory used by consumers that must not pin device blocks.
        self.video_copy_pool = DetachedCopyPool(
            "video-copy",
            max(1, config.copy_pool_slots) * self.profile.video_frame_size,
            max_items=max(2, config.copy_pool_slots),
            role="consumer-copy",
        )
        self.audio_copy_pool = DetachedCopyPool(
            "audio-copy",
            max(2, config.copy_pool_slots * 4) * self.profile.audio_block_bytes,
            max_items=max(4, config.copy_pool_slots * 4),
            role="consumer-copy",
        )
        # Archiving keeps order on its own copy budget, independent of the
        # preview copy pool and of the two device blocks. Sized to absorb a
        # slow encoder without dropping frames.
        record_slots = max(16, config.record_copy_pool_slots)
        record_audio_slots = max(32, config.record_copy_pool_slots * 4)
        self.record_video_copy_pool = DetachedCopyPool(
            "record-video-copy",
            record_slots * self.profile.video_frame_size,
            max_items=record_slots,
            role="archive-copy",
        )
        self.record_audio_copy_pool = DetachedCopyPool(
            "record-audio-copy",
            record_audio_slots * self.profile.audio_block_bytes,
            max_items=record_audio_slots,
            role="archive-copy",
        )
        self.policy = BudgetedLeasePolicy(config)
        self.video_guard = SequenceGuard("video")
        self.audio_guard = SequenceGuard("audio")

        self.video_callbacks = 0
        self.audio_callbacks = 0
        self.sequence_gaps = 0
        self.sequence_errors = 0
        self.ownership_violations = 0
        self.archive_frames_dropped = 0
        self.preview_frames_skipped = 0
        self.callback_deadline_misses = 0
        self.stop_race_exceptions = 0
        self._device_block_starts: dict[str, int] = {}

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
        self._anomalies: list[dict[str, Any]] = []

    # ------------------------------------------------------------------ state

    def _set_state(self, state: str, **payload: Any) -> None:
        with self._state_lock:
            self.state = state
        self.bus.publish("state", {"state": state, **payload})

    def _anomaly(self, code: str, severity: str, message: str, **detail: Any) -> None:
        entry = {"code": code, "severity": severity, "message": message, "detail": detail}
        self._anomalies.append(entry)
        self.bus.publish("anomaly", entry)

    def anomalies(self) -> list[dict[str, Any]]:
        with self._state_lock:
            return list(self._anomalies)

    # --------------------------------------------------------------- lifecycle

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
            self.record_queue = (
                StageQueue("record", self.config.record_queue_max)
                if self.config.enable_recording else None
            )

            self.preview_worker = PacketWorker(
                "video-preview", self.preview_queue, self._render_video_preview,
                self._worker_error,
            )
            self.audio_preview_worker = PacketWorker(
                "audio-preview", self.audio_preview_queue, self._render_audio_preview,
                self._worker_error,
            )
            self.record_worker = (
                PacketWorker(
                    "record", self.record_queue, self._write_record_packet,
                    self._worker_error,
                )
                if self.record_queue is not None else None
            )
            self.preview_worker.start()
            self.audio_preview_worker.start()
            if self.record_worker is not None:
                self.record_worker.start()

            self.device = VirtualCaptureDevice(
                self.profile, self.config.rhythm,
                wait_timeout_s=self.config.capture_wait_ms / 1000.0,
            )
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
            self.schedule_midstream_stop()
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
            if self._stop_started:
                is_stop_owner = False
                existing = self.last_report
            else:
                is_stop_owner = True
                existing = None
                self._stop_started = True
                self._set_state("stopping")
        if not is_stop_owner:
            # A concurrent caller (e.g. the mid-stream stop racing the UI) waits
            # for the owner's drain instead of reporting "stopped" early.
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline and self.last_report is None:
                time.sleep(0.05)
            return self.last_report or existing or self.snapshot()

        try:
            if self.device is not None:
                # Stopping the device only signals its callback thread; a callback
                # already inside _deliver (possibly waiting on a full block/queue)
                # can still push packets into the workers. Join it before we drain
                # the queues or close the writers.
                self.device.stop(timeout=max(2.0, min(5.0, timeout)))
                for thread in self.device.threads():
                    thread.join(timeout=max(1.0, min(5.0, timeout)))

            self._stats_stop.set()
            if self._stats_thread is not None:
                self._stats_thread.join(min(1.0, timeout))

            for worker in (self.preview_worker, self.audio_preview_worker, self.record_worker):
                if worker is not None:
                    # Workers drain their queue after stop_event, so the timeout
                    # must cover the slowest handler (render/copy delay) or the
                    # writer would close while a packet is still being written.
                    worker.stop(timeout=max(5.0, min(15.0, timeout)))

            self.video_pool.wait_until_free(timeout=min(3.0, timeout))
            self.audio_pool.wait_until_free(timeout=min(3.0, timeout))
            for pool in (
                self.video_copy_pool, self.audio_copy_pool,
                self.record_video_copy_pool, self.record_audio_copy_pool,
            ):
                pool.drain()
            stuck = [
                worker.name for worker in (self.preview_worker, self.audio_preview_worker, self.record_worker)
                if worker is not None and worker.thread.is_alive()
            ]
            if stuck:
                self._anomaly(
                    "worker_drain_timeout", "warn",
                    f"workers still alive after stop timeout: {', '.join(stuck)}; writers not closed",
                    workers=stuck,
                )
            else:
                self._close_runtime_resources()

            audit = {
                "video": self.video_pool.audit(),
                "audio": self.audio_pool.audit(),
                "copy_pools": {
                    "video": self.video_copy_pool.audit(),
                    "audio": self.audio_copy_pool.audit(),
                    "record_video": self.record_video_copy_pool.audit(),
                    "record_audio": self.record_audio_copy_pool.audit(),
                },
                "no_open_leases": self.video_pool.active_lease_count() == 0
                and self.audio_pool.active_lease_count() == 0,
                "all_slots_free": self.video_pool.audit()["all_free"]
                and self.audio_pool.audit()["all_free"],
            }
            report: dict[str, Any] = {"ok": False, "audit": audit}
            if self.config.enable_recording:
                report = verify_session(self.output_dir, audit=audit)
            report["experiment"] = self.experiment_metrics()
            report["anomalies"] = self.anomalies()
            if self.anomalies():
                # The on-disk verification.json is what an operator reads after
                # the panel closes; anomalies must survive there, not only in RAM.
                try:
                    (self.output_dir / "verification.json").write_text(
                        json.dumps(report, ensure_ascii=False, indent=2, default=str),
                        encoding="utf-8",
                    )
                except OSError:
                    pass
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

    # --------------------------------------------------------------- callbacks

    def _handle_video_callback(self, ref: BufferRef, seq: int, captured_ns: int) -> None:
        arrived_ns = now_ns()
        callback_start_ns = arrived_ns
        view = ref.view()
        checksum = crc32(view)
        try:
            embedded_seq = decode_sequence_barcode(
                view, self.profile.width, self.profile.height
            )
            check = self.video_guard.observe(seq, embedded_seq)
        except WrongFrameError as exc:
            self.sequence_errors += 1
            self._anomaly("sequence_error", "error", str(exc), stream="video", seq=seq)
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

        proof = {
            "generation": ref.generation,
            "stream": "video",
            "seq": seq,
            "checksum": checksum,
            "size": ref.slot.valid_size,
        }
        self.video_pool.attach_proof(ref.slot, proof)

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
            copy_pool=self.video_copy_pool,
            drop_oldest=True,
            lag_ms=self.config.slow_render_ms,
            proof=proof,
        )
        self._deliver(
            record,
            ref,
            consumer="record",
            queue=self.record_queue,
            pool=self.video_pool,
            copy_pool=self.record_video_copy_pool,
            drop_oldest=False,
            lag_ms=0.0,
            proof=proof,
            independent_copy=True,
        )
        self._write_callback_record(record)
        self.bus.publish("callback", record.to_dict())

    def _handle_audio_callback(self, ref: BufferRef, seq: int, captured_ns: int) -> None:
        arrived_ns = now_ns()
        checksum = crc32(ref.view())
        check = self.audio_guard.observe(seq)
        if check.gap:
            self.sequence_gaps += check.gap

        proof = {
            "generation": ref.generation,
            "stream": "audio",
            "seq": seq,
            "checksum": checksum,
            "size": ref.slot.valid_size,
        }
        self.audio_pool.attach_proof(ref.slot, proof)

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
            copy_pool=self.audio_copy_pool,
            drop_oldest=True,
            lag_ms=0.0,
            proof=proof,
        )
        self._deliver(
            record,
            ref,
            consumer="record",
            queue=self.record_queue,
            pool=self.audio_pool,
            copy_pool=self.record_audio_copy_pool,
            drop_oldest=False,
            lag_ms=0.0,
            proof=proof,
            independent_copy=True,
        )
        self._write_callback_record(record)
        self.bus.publish("callback", record.to_dict())

    def _devices_slots_available(self, pool: BufferPool) -> int:
        return pool.free_slot_count()

    def _deliver(
        self,
        record: CallbackRecord,
        ref: BufferRef,
        *,
        consumer: str,
        queue: Optional[StageQueue],
        pool: BufferPool,
        copy_pool: DetachedCopyPool,
        drop_oldest: bool,
        lag_ms: float,
        proof: dict,
        independent_copy: bool = False,
    ) -> None:
        if queue is None:
            return
        depth = queue.qsize()
        active_leases = pool.active_lease_count()
        term_ns = self.policy.lease_term_ns(consumer)
        retention, reason = self.policy.choose_retention(
            consumer=consumer,
            queue_depth=depth,
            queue_max=queue.maxsize,
            active_leases=active_leases,
            consumer_lag_ms=lag_ms,
            lease_remaining_ms=term_ns / 1_000_000.0,
            device_slots_available=self._devices_slots_available(pool),
            device_slot_count=len(pool.slots),
        )

        if retention == "skip":
            if consumer in self.policy.PREVIEW_CONSUMERS:
                self.preview_frames_skipped += 1
            else:
                self.archive_frames_dropped += 1
            self._anomaly(
                "preview_frame_skipped", "warn",
                f"{consumer} skipped seq={record.seq}: {reason}",
                consumer=consumer, seq=record.seq, reason=reason,
            )
            record.decisions.append(
                RetentionDecision(
                    consumer=consumer,
                    action="skipped",
                    retention="skip",
                    reason=reason,
                    queue_depth=depth,
                    active_leases=active_leases,
                    budget_remaining=self.policy.budget_for(consumer).remaining(),
                    dropped_seq=record.seq,
                )
            )
            return

        packet = self._build_packet(
            record, ref, consumer, retention, proof, copy_pool,
            term_ns=term_ns, independent_copy=independent_copy,
        )
        if packet is None:
            self.preview_frames_skipped += 1 if consumer in self.policy.PREVIEW_CONSUMERS else 0
            self.archive_frames_dropped += 1 if consumer in self.policy.ARCHIVE_CONSUMERS else 0
            record.decisions.append(
                RetentionDecision(
                    consumer=consumer,
                    action="copy_refused",
                    retention="copy",
                    reason=reason + "+copy-pool-full",
                    queue_depth=depth,
                    active_leases=active_leases,
                    budget_remaining=self.policy.budget_for(consumer).remaining(),
                    dropped_seq=record.seq,
                )
            )
            if consumer in self.policy.ARCHIVE_CONSUMERS:
                self._anomaly(
                    "archive_frame_lost", "error",
                    f"archive copy pool refused seq={record.seq}",
                    consumer=consumer, seq=record.seq,
                )
            return

        status, dropped = queue.offer(
            packet,
            drop_oldest=drop_oldest,
            budget_consumer=self.policy.budget_for(consumer),
        )
        if consumer in self.policy.ARCHIVE_CONSUMERS:
            # The archive contract is frame order, not lowest latency. If its
            # queue is momentarily full, apply backpressure instead of dropping.
            status2, dropped2 = queue.offer_blocking(packet, timeout=1.5) \
                if status == "full" else (status, dropped)
            status, dropped = status2, dropped2
        if status == "full" or status == "full_after_timeout":
            packet.release()
            action = "rejected" if status == "full" else "rejected_after_timeout"
            dropped_seq = None
            if consumer in self.policy.ARCHIVE_CONSUMERS:
                self.archive_frames_dropped += 1
                self._anomaly(
                    "archive_frame_rejected", "error",
                    f"archive queue full, seq={record.seq} rejected ({status})",
                    consumer=consumer, seq=record.seq,
                )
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
        if consumer in self.policy.ARCHIVE_CONSUMERS and status in {"queued", "dropped_oldest"}:
            self.policy.note_archive_kept()

    def _build_packet(
        self,
        record: CallbackRecord,
        ref: BufferRef,
        consumer: str,
        retention: str,
        proof: dict,
        copy_pool: DetachedCopyPool,
        *,
        term_ns: int,
        independent_copy: bool,
    ) -> Optional[Packet]:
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
            packet.lease_term_ns = term_ns
            packet.lease = ref.lease(
                reason=f"{consumer}:{record.stream}#{record.seq}", term_ns=term_ns
            )
            return packet

        # copy: detach the frame into the consumer's independent copy memory.
        payload = ref.copy_bytes()
        held = copy_pool.offer(payload, proof)
        if held is not None:
            handle, detached, _ = held
            packet.payload = detached
            packet.copy_handle = handle
            packet.release_fn = self._make_copy_release(copy_pool, held)
            return packet

        if consumer in self.policy.ARCHIVE_CONSUMERS:
            # Archive must not skip: wait for its own copy budget to free up
            # (bounded) instead of silently dropping the frame. The device block
            # is released independently when the callback returns, so this wait
            # cannot deadlock on the two device slots.
            held = copy_pool.offer_blocking(payload, proof, timeout=2.0)
        if held is not None:
            handle, detached, _ = held
            packet.payload = detached
            packet.copy_handle = handle
            packet.release_fn = self._make_copy_release(copy_pool, held)
            return packet
        return None

    @staticmethod
    def _make_copy_release(copy_pool: DetachedCopyPool, held: tuple[int, bytes, dict]):
        def release(packet: Packet) -> None:
            copy_pool.release(held)
        return release

    def _write_callback_record(self, record: CallbackRecord) -> None:
        if self.callback_journal is not None:
            self.callback_journal.write(record.to_dict())

    # --------------------------------------------------------------- consumers

    def _consumer_delay(self, consumer: str) -> float:
        if consumer == "video-preview":
            return self.config.slow_render_ms / 1000.0
        if consumer == "audio-preview":
            return self.config.audio_release_lag_ms / 1000.0
        return self.config.consumer_release_lag_ms / 1000.0

    def _verify_packet_ownership(self, packet: Packet) -> None:
        """Read the frame back and prove it still is the frame we queued."""
        try:
            view = packet.view()
            actual = crc32(view)
            if actual != packet.checksum:
                self.ownership_violations += 1
                pool = self.video_pool if packet.stream == "video" else self.audio_pool
                pool.record_violation(
                    packet.buffer_id, "content-mutated",
                    {"seq": packet.seq, "checksum": packet.checksum},
                    {"seq": packet.seq, "checksum": actual},
                )
                self._anomaly(
                    "frame_ownership_violation", "error",
                    f"{packet.consumer} read seq={packet.seq} with changed content",
                    consumer=packet.consumer, seq=packet.seq,
                    expected_checksum=packet.checksum, actual_checksum=actual,
                )
            if packet.lease is not None and packet.lease.expired():
                # The frame is still the right frame, but the retained block is
                # being held past its allowed term: record the violation.
                self.ownership_violations += 1
                self._anomaly(
                    "lease_term_overrun", "warn",
                    f"{packet.consumer} read seq={packet.seq} past lease term",
                    consumer=packet.consumer, seq=packet.seq,
                    term_ms=packet.lease_term_ns / 1_000_000,
                )
        except Exception:
            pass

    def _render_video_preview(self, packet: Packet) -> None:
        delay = self._consumer_delay(packet.consumer)
        view = packet.view()
        before = crc32(view)
        if delay > 0:
            time.sleep(delay)
            self._verify_packet_ownership(packet)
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
                    "residency": packet.residency_kind,
                }
            )
        self.bus.publish("preview_frame", snapshot.public_dict())

    def _render_audio_preview(self, packet: Packet) -> None:
        delay = self._consumer_delay(packet.consumer)
        if delay > 0:
            self._verify_packet_ownership(packet)
            time.sleep(delay)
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
            with self._state_lock:
                shutting_down = self.state in {"stopping", "stopped", "error"}
            if shutting_down:
                return
            raise RuntimeError("recording writers are not open")
        delay = self._consumer_delay(packet.consumer)
        if delay > 0:
            self._verify_packet_ownership(packet)
            time.sleep(delay)
        view = packet.view()
        if packet.stream == "video":
            self.avi.write_video_frame(view, packet.width, packet.height)
        else:
            self.avi.write_audio_pcm(view, packet.size)
            self.wav.write_pcm(view[: packet.size])
        self.timeline_journal.write(
            {"stage": "muxed", "written_ns": now_ns(), **packet.metadata()}
        )

    # --------------------------------------------------------------- reporting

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

    def schedule_midstream_stop(self) -> None:
        """Stop capture in the middle of the stream (no graceful drain request).

        This deliberately races the producer against shutdown so the experiment
        can show callback head blocking and tail-frame completeness when the
        operator stops mid-feed instead of letting the session finish.
        """
        if self.config.stop_after_video <= 0:
            return

        def worker() -> None:
            self.wait_until(
                lambda: self.video_callbacks >= self.config.stop_after_video,
                timeout=10.0,
            )
            if self.config.stop_delay_ms > 0:
                time.sleep(self.config.stop_delay_ms / 1000.0)
            try:
                self.stop(timeout=10.0)
            except Exception as exc:
                self.stop_race_exceptions += 1
                self.bus.publish(
                    "stop_race_exception", {"error": f"{type(exc).__name__}: {exc}"}
                )

        threading.Thread(target=worker, name="vcapture-midstream-stop", daemon=True).start()

    def experiment_metrics(self) -> dict[str, Any]:
        device_runtime = self.device.runtime.summary() if self.device else {}
        copy_pools = {
            "preview_video": self.video_copy_pool.audit(),
            "preview_audio": self.audio_copy_pool.audit(),
            "record_video": self.record_video_copy_pool.audit(),
            "record_audio": self.record_audio_copy_pool.audit(),
        }
        return {
            "weight_mode": self.config.weight_mode,
            "device_slots": len(self.video_pool.slots),
            "capture_wait_ms": self.config.capture_wait_ms,
            "slow_render_ms": self.config.slow_render_ms,
            "consumer_release_lag_ms": self.config.consumer_release_lag_ms,
            "device": device_runtime,
            "device_video_pool": self.video_pool.audit(),
            "device_audio_pool": self.audio_pool.audit(),
            "copy_pools": copy_pools,
            "counts": {
                "video_callbacks": self.video_callbacks,
                "audio_callbacks": self.audio_callbacks,
                "preview_frames_skipped": self.preview_frames_skipped,
                "archive_frames_dropped": self.archive_frames_dropped,
                "ownership_violations": self.ownership_violations,
                "sequence_gaps": self.sequence_gaps,
                "sequence_errors": self.sequence_errors,
                "callback_deadline_misses": self.callback_deadline_misses,
                "stop_race_exceptions": self.stop_race_exceptions,
            },
            "policy": self.policy.stats(),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._state_lock:
            state = self.state
            fatal_error = self.fatal_error
        with self._latest_lock:
            latest = self.latest_preview.metadata() if self.latest_preview else None
        device_runtime = self.device.runtime.summary() if self.device else {}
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
                "preview_frames_skipped": self.preview_frames_skipped,
                "archive_frames_dropped": self.archive_frames_dropped,
                "ownership_violations": self.ownership_violations,
            },
            "pools": {
                "video": self.video_pool.audit(),
                "audio": self.audio_pool.audit(),
                "video_copy": self.video_copy_pool.audit(),
                "audio_copy": self.audio_copy_pool.audit(),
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
                "skip_decisions": self.policy.skip_decisions,
                "preview_skips": self.policy.preview_skips,
                "archive_skips": self.policy.archive_skips,
                "archive_order_protected": self.policy.archive_order_protected,
                "preview_drop_budget": self.policy.preview_drop_budget.stats(),
                "record_drop_budget": self.policy.record_drop_budget.stats(),
            },
            "device_runtime": device_runtime,
            "anomalies": self.anomalies(),
            "latest_preview": latest,
            "output_dir": str(self.output_dir),
            "files": sorted(p.name for p in self.output_dir.glob("*")) if self.output_dir.exists() else [],
            "last_report": self.last_report,
            "started_ns": self.started_ns,
            "stopped_ns": self.stopped_ns,
        }
