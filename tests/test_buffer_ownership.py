import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from virtual_capture.experiments import recompute_from_artifacts, run_scenario
from virtual_capture.kernel import CaptureKernel
from virtual_capture.model import RunConfig
from virtual_capture.signals import SignalBus
from virtual_capture.verify import read_jsonl


def make_kernel(**overrides):
    tmp = Path(tempfile.mkdtemp(prefix="vcapture-own-"))
    config = RunConfig(output_root=str(tmp), run_id="session", **overrides)
    bus = SignalBus()
    return CaptureKernel(config, bus=bus), tmp


class TwoSlotContractTests(unittest.TestCase):
    def test_two_slot_device_reports_exactly_two_blocks(self):
        kernel, _ = make_kernel(
            device_slots=2, enable_recording=False, slow_render_ms=0.0
        )
        try:
            kernel.start()
            self.assertTrue(kernel.wait_until(lambda: kernel.video_callbacks >= 3, 6.0))
            snapshot = kernel.snapshot()
            self.assertEqual(snapshot["pools"]["video"]["slot_count"], 2)
            self.assertEqual(snapshot["pools"]["audio"]["slot_count"], 2)
        finally:
            if kernel.state in {"running", "starting", "stopping"}:
                kernel.stop(10.0)

    def test_preview_lease_has_a_term_and_archive_never_skips(self):
        kernel, _ = make_kernel(
            device_slots=2,
            retention_mode="lease",
            slow_render_ms=140.0,
            preview_queue_max=2,
            capture_wait_ms=250.0,
            enable_recording=True,
        )
        report = None
        try:
            kernel.start()
            self.assertTrue(kernel.wait_until(lambda: kernel.video_callbacks >= 6, 8.0))
            report = kernel.stop(15.0)
        finally:
            if report is None and kernel.state in {"running", "starting", "stopping"}:
                report = kernel.stop(15.0)

        self.assertIsNotNone(report)
        rows = read_jsonl(kernel.output_dir / "callbacks.jsonl")
        video_rows = [r for r in rows if r.get("stream") == "video"]
        archive_decisions = [
            d for r in video_rows for d in r.get("decisions", [])
            if d.get("consumer") == "record"
        ]
        self.assertTrue(archive_decisions)
        self.assertTrue(all(d["retention"] != "skip" for d in archive_decisions))
        self.assertEqual(report["counts"]["video_recorded"], report["counts"]["video_callbacks"])

        # The device really did block its callback head on retained blocks.
        self.assertGreater(report["experiment"]["device"]["head_blocked_total"], 0)

    def test_copy_mode_reclaims_device_blocks_under_slow_preview(self):
        kernel, _ = make_kernel(
            device_slots=2,
            retention_mode="copy",
            slow_render_ms=140.0,
            preview_queue_max=2,
            capture_wait_ms=250.0,
            enable_recording=True,
        )
        report = None
        try:
            kernel.start()
            self.assertTrue(kernel.wait_until(lambda: kernel.video_callbacks >= 8, 8.0))
            report = kernel.stop(15.0)
        finally:
            if report is None and kernel.state in {"running", "starting", "stopping"}:
                report = kernel.stop(15.0)

        self.assertTrue(report["ok"], json.dumps(report.get("checks"), ensure_ascii=False))
        self.assertTrue(report["audit"]["no_open_leases"])
        self.assertTrue(report["audit"]["all_slots_free"])
        experiment = report["experiment"]
        self.assertEqual(experiment["counts"]["ownership_violations"], 0)
        self.assertEqual(experiment["device_video_pool"]["term_violations"], 0)
        self.assertLessEqual(experiment["device_video_pool"]["peak_resident_slots"], 2)
        self.assertGreater(experiment["copy_pools"]["preview_video"]["peak_items"], 0)
        self.assertEqual(
            report["counts"]["video_recorded"], report["counts"]["video_callbacks"]
        )

    def test_midstream_stop_keeps_tail_frame_and_does_not_report_fatal(self):
        for mode in ("lease", "copy"):
            with self.subTest(mode=mode):
                kernel, tmp = make_kernel(
                    device_slots=2,
                    retention_mode=mode,
                    slow_render_ms=140.0,
                    preview_queue_max=2,
                    capture_wait_ms=250.0,
                    stop_after_video=8,
                    stop_delay_ms=30.0,
                    enable_recording=True,
                )
                try:
                    kernel.start()
                    for _ in range(240):
                        if kernel.state in {"stopped", "error"}:
                            break
                        time.sleep(0.05)
                    time.sleep(0.2)
                finally:
                    if kernel.state in {"running", "starting", "stopping"}:
                        kernel.stop(15.0)

                self.assertEqual(kernel.state, "stopped")
                self.assertIsNone(kernel.fatal_error)
                report = kernel.last_report
                self.assertIsNotNone(report)
                self.assertTrue(report["ok"], json.dumps(report.get("checks"), ensure_ascii=False))
                # Every frame that arrived before the stop was archived, with
                # contiguous, monotonic sequence order and intact barcode.
                video_rows = [
                    r for r in read_jsonl(tmp / "session" / "callbacks.jsonl")
                    if r.get("stream") == "video"
                ]
                self.assertGreater(len(video_rows), 0)
                self.assertEqual(
                    [r["seq"] for r in video_rows],
                    list(range(1, len(video_rows) + 1)),
                )
                recomputed = recompute_from_artifacts(tmp / "session")
                self.assertTrue(recomputed["recorded_video_sequences_monotonic"])
                self.assertFalse(recomputed["frame_number_barcode_failures"])
                self.assertEqual(
                    recomputed["recorded_video_frames"], len(video_rows)
                )


class RecomputeEvidenceTests(unittest.TestCase):
    def test_recomputed_tails_match_journals_not_claims(self):
        output = Path(tempfile.mkdtemp(prefix="vcapture-exp-")) / "two-slot-lease"
        result = run_scenario(
            label="two-slot-lease", mode="lease", output_dir=output, hold_s=1.6
        )
        self.assertTrue(result["ok"])
        recomputed = result["recomputed"]
        self.assertGreater(recomputed["preview_samples"], 0)
        self.assertGreater(recomputed["archive_samples"], 0)
        self.assertTrue(recomputed["recorded_video_sequences_monotonic"])
        self.assertFalse(recomputed["frame_number_barcode_failures"])
        # The lease strategy on a two-block device must show head blocking and
        # at least one lease-term overrun; both figures come from the kernel.
        self.assertGreater(result["device_head"]["blocked"]["video"], 0)
        self.assertGreaterEqual(result["term_violations"], 1)

    def test_recompute_only_matches_previous_evidence(self):
        output = Path(tempfile.mkdtemp(prefix="vcapture-exp-")) / "two-slot-copy"
        result = run_scenario(
            label="two-slot-copy", mode="copy", output_dir=output, hold_s=1.6
        )
        self.assertTrue(result["ok"])
        recomputed = recompute_from_artifacts(output)
        self.assertEqual(recomputed["archive_samples"], result["recomputed"]["archive_samples"])
        self.assertEqual(
            recomputed["archive_tail_max_ms"],
            result["recomputed"]["archive_tail_max_ms"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
