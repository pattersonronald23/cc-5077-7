import base64
import http.client
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from virtual_capture.kernel import CaptureKernel
from virtual_capture.model import RunConfig
from virtual_capture.panel import PanelServer
from virtual_capture.patterns import decode_sequence_barcode
from virtual_capture.signals import SignalBus
from virtual_capture.verify import read_jsonl


def make_kernel(**overrides):
    tmp = Path(tempfile.mkdtemp(prefix="vcapture-test-"))
    config = RunConfig(output_root=str(tmp), run_id="session", **overrides)
    bus = SignalBus()
    kernel = CaptureKernel(config, bus=bus)
    return kernel, tmp, bus


def stop_kernel(kernel):
    if kernel.state in {"running", "starting", "stopping"}:
        return kernel.stop(timeout=15.0)
    return kernel.last_report or kernel.snapshot()


class CaptureChainTests(unittest.TestCase):
    def test_fast_steady_chain_outputs_and_all_buffers_reclaimed(self):
        kernel, tmp, _bus = make_kernel(
            device_id="label-320", rhythm="steady", slow_render_ms=0.0
        )
        report = None
        try:
            kernel.start()
            self.assertTrue(kernel.wait_until(lambda: kernel.video_callbacks >= 12, 8.0))
            self.assertTrue(kernel.wait_until(lambda: kernel.audio_callbacks >= 30, 8.0))
            time.sleep(0.25)
            report = kernel.stop(timeout=15.0)
        finally:
            if report is None:
                stop_kernel(kernel)

        self.assertIsNotNone(report)
        self.assertTrue(
            report["ok"],
            json.dumps(report.get("checks", report), ensure_ascii=False, indent=2),
        )
        self.assertEqual(report["counts"]["video_recorded"], report["counts"]["video_callbacks"])
        self.assertEqual(report["counts"]["audio_recorded"], report["counts"]["audio_callbacks"])
        self.assertGreater(report["counts"]["video_preview_presented"], 0)
        output_dir = kernel.output_dir
        self.assertTrue((output_dir / "recording.avi").stat().st_size > 10_000)
        self.assertTrue((output_dir / "audio.wav").stat().st_size > 1_000)
        self.assertTrue(report["audit"]["no_open_leases"])
        self.assertTrue(report["audit"]["all_slots_free"])

        snapshot = kernel.snapshot()
        self.assertEqual(snapshot["pools"]["video"]["active_leases"], 0)
        self.assertEqual(snapshot["pools"]["audio"]["active_leases"], 0)
        self.assertGreater(snapshot["policy"]["lease_decisions"], 0)
        self.assertEqual(snapshot["pools"]["video"]["exhausted"], 0)
        self.assertEqual(snapshot["pools"]["audio"]["exhausted"], 0)

    def test_different_callback_rhythms(self):
        scenarios = [
            ("steady", "label-320"),
            ("jitter", "rhythm-lab"),
            ("burst", "rhythm-lab"),
        ]
        for rhythm, device_id in scenarios:
            with self.subTest(rhythm=rhythm, device=device_id):
                kernel, tmp, _bus = make_kernel(
                    device_id=device_id, rhythm=rhythm, slow_render_ms=0.0
                )
                report = None
                try:
                    kernel.start()
                    self.assertTrue(
                        kernel.wait_until(lambda: kernel.video_callbacks >= 10, 10.0),
                        f"rhythm {rhythm} produced too few callbacks",
                    )
                    time.sleep(0.15)
                    report = kernel.stop(timeout=15.0)
                finally:
                    if report is None:
                        stop_kernel(kernel)

                self.assertTrue(
                    report["ok"],
                    json.dumps(report.get("checks", report), ensure_ascii=False, indent=2),
                )
                self.assertGreaterEqual(report["counts"]["video_callbacks"], 10)
                self.assertEqual(
                    report["counts"]["video_recorded"], report["counts"]["video_callbacks"]
                )
                self.assertTrue(report["audit"]["no_open_leases"])

    def test_slow_consumer_drops_oldest_but_leases_are_released(self):
        kernel, tmp, _bus = make_kernel(
            device_id="label-320",
            rhythm="jitter",
            slow_render_ms=120.0,
            preview_queue_max=2,
            drop_budget_per_second=100.0,
            drop_burst=100,
            retention_mode="lease",
            max_leases=8,
        )
        report = None
        try:
            kernel.start()
            time.sleep(1.8)
            snapshot = kernel.snapshot()
            self.assertGreater(snapshot["queues"][0]["dropped_oldest"], 0,
                               "slow preview consumer should trigger bounded drop-oldest")
            report = kernel.stop(timeout=15.0)
        finally:
            if report is None:
                stop_kernel(kernel)

        self.assertTrue(
            report["ok"],
            json.dumps(report.get("checks", report), ensure_ascii=False, indent=2),
        )
        rows = read_jsonl(kernel.output_dir / "callbacks.jsonl")
        preview_decisions = [
            decision
            for row in rows if row.get("stream") == "video"
            for decision in row.get("decisions", [])
            if decision.get("consumer") == "video-preview"
        ]
        self.assertTrue(any(d["action"] == "dropped_oldest_queued" for d in preview_decisions))
        self.assertTrue(any(d["retention"] == "lease" for d in preview_decisions))
        self.assertTrue(all(d["action"] != "rejected" for d in preview_decisions))
        self.assertTrue(report["audit"]["no_open_leases"])
        self.assertTrue(report["audit"]["all_slots_free"])
        self.assertEqual(kernel.snapshot()["pools"]["video"]["exhausted"], 0)
        self.assertEqual(report["counts"]["video_recorded"], report["counts"]["video_callbacks"])

    def test_auto_policy_copies_slow_preview_frames_and_still_reclaims(self):
        kernel, _tmp, _bus = make_kernel(
            device_id="label-320",
            rhythm="jitter",
            slow_render_ms=120.0,
            preview_queue_max=2,
            drop_budget_per_second=100.0,
            drop_burst=100,
            retention_mode="auto",
        )
        report = None
        try:
            kernel.start()
            time.sleep(1.4)
            self.assertGreater(kernel.snapshot()["queues"][0]["dropped_oldest"], 0)
            report = kernel.stop(timeout=15.0)
        finally:
            if report is None:
                stop_kernel(kernel)

        self.assertTrue(report["ok"], json.dumps(report.get("checks", report), ensure_ascii=False))
        rows = read_jsonl(kernel.output_dir / "callbacks.jsonl")
        preview_decisions = [
            decision
            for row in rows if row.get("stream") == "video"
            for decision in row.get("decisions", [])
            if decision.get("consumer") == "video-preview"
        ]
        self.assertTrue(preview_decisions)
        self.assertTrue(all(d["retention"] == "copy" for d in preview_decisions))
        self.assertTrue(any(d["action"] == "dropped_oldest_queued" for d in preview_decisions))
        self.assertTrue(report["audit"]["no_open_leases"])

    def test_injected_callback_failure_is_broadcast_and_session_reclaims(self):
        kernel, _tmp, _bus = make_kernel(device_id="fault-inject", rhythm="steady")
        report = None
        try:
            kernel.start()
            finished = kernel.wait_until(
                lambda: kernel.state in {"stopped", "error"}, timeout=10.0
            )
            self.assertTrue(finished, f"fault session did not finish: state={kernel.state}")
            if kernel.state in {"running", "starting"}:
                report = kernel.stop(timeout=15.0)
            else:
                report = kernel.last_report
        finally:
            if kernel.state in {"running", "starting", "stopping"}:
                stop_kernel(kernel)

        self.assertIsNotNone(kernel.fatal_error)
        self.assertIn("injected failure", kernel.fatal_error)
        self.assertEqual(kernel.state, "error")
        self.assertIsNotNone(report)
        self.assertTrue(report["ok"], json.dumps(report, ensure_ascii=False, indent=2))
        self.assertEqual(report["counts"]["video_callbacks"], 6)
        self.assertTrue(report["audit"]["no_open_leases"])


class PanelApiTests(unittest.TestCase):
    def test_panel_start_preview_sse_stop_and_verification(self):
        tmp = Path(tempfile.mkdtemp(prefix="vcapture-panel-test-"))
        server = PanelServer("127.0.0.1", 0)
        server.start_background()
        port = server.actual_port
        base = f"http://127.0.0.1:{port}"
        try:
            with urllib.request.urlopen(f"{base}/api/devices", timeout=5) as response:
                devices = json.loads(response.read().decode("utf-8"))
            self.assertGreaterEqual(len(devices["devices"]), 4)

            start_body = json.dumps({
                "device_id": "label-320",
                "rhythm": "steady",
                "slow_render_ms": 0.0,
                "drop_budget_per_second": 20.0,
                "output_root": str(tmp),
                "run_id": "panel-api",
            }).encode("utf-8")
            request = urllib.request.Request(
                f"{base}/api/start", data=start_body,
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(request, timeout=10) as response:
                started = json.loads(response.read().decode("utf-8"))
            self.assertTrue(started["ok"], started)

            ready = False
            for _ in range(100):
                with urllib.request.urlopen(f"{base}/api/status", timeout=5) as response:
                    status = json.loads(response.read().decode("utf-8"))
                if status["counts"]["video_callbacks"] >= 8 and status.get("latest_preview"):
                    ready = True
                    break
                time.sleep(0.1)
            self.assertTrue(ready, "panel kernel did not produce preview frames")

            with urllib.request.urlopen(f"{base}/api/preview/latest", timeout=5) as response:
                latest = json.loads(response.read().decode("utf-8"))["preview"]
            pixels = base64.b64decode(latest["pixels_b64"])
            self.assertEqual(
                decode_sequence_barcode(pixels, latest["width"], latest["height"]),
                latest["seq"],
            )

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                connection.request("GET", "/api/events")
                response = connection.getresponse()
                seen_events = set()
                deadline = time.time() + 4.0
                while time.time() < deadline and not {
                    "event: callback", "event: preview_frame"
                }.issubset(seen_events):
                    line = response.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", errors="replace").strip()
                    if text.startswith("event:"):
                        seen_events.add(text)
                self.assertIn("event: callback", seen_events)
                self.assertIn("event: preview_frame", seen_events)
            finally:
                connection.close()

            stop_request = urllib.request.Request(f"{base}/api/stop", data=b"", method="POST")
            with urllib.request.urlopen(stop_request, timeout=20) as response:
                stopped = json.loads(response.read().decode("utf-8"))
            self.assertTrue(stopped["ok"], stopped)
            self.assertTrue(stopped["report"]["ok"],
                            json.dumps(stopped["report"].get("checks"), ensure_ascii=False))
            self.assertEqual(stopped["status"]["pools"]["video"]["active_leases"], 0)
            self.assertEqual(stopped["status"]["pools"]["audio"]["active_leases"], 0)
        finally:
            server.shutdown()


class CliDemoTests(unittest.TestCase):
    def test_demo_module_writes_verified_media(self):
        output = Path(tempfile.mkdtemp(prefix="vcapture-cli-")) / "demo"
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        process = subprocess.run(
            [
                sys.executable,
                "-m", "virtual_capture.demo",
                "--seconds", "0.8",
                "--rhythm", "steady",
                "--slow-render-ms", "0",
                "--output", str(output),
            ],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=45,
        )
        self.assertEqual(process.returncode, 0, f"stdout={process.stdout}\nstderr={process.stderr}")
        report = json.loads((output / "verification.json").read_text(encoding="utf-8"))
        self.assertTrue(report["ok"], json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    unittest.main(verbosity=2)
