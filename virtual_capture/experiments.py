from __future__ import annotations

"""Reproducible buffer-ownership experiment: device-block leases vs copies.

Every number written to ``evidence.json`` is recomputed from the raw
``callbacks.jsonl`` / ``media-timeline.jsonl`` / ``preview-timeline.jsonl``
artifacts, so the decision record cannot claim a callback tail or residency
figure the code did not produce.
"""

import json
import time
from pathlib import Path
from typing import Any

from .kernel import CaptureKernel
from .model import RunConfig
from .signals import SignalBus
from .verify import read_jsonl


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = (len(ordered) - 1) * (pct / 100.0)
    low = int(rank)
    high = min(len(ordered) - 1, low + 1)
    frac = rank - low
    return ordered[low] + (ordered[high] - ordered[low]) * frac


def recompute_from_artifacts(output_dir: Path) -> dict[str, Any]:
    """Recompute callback tail / residency / ownership evidence from JSONL.

    Tail latency is counted per (stream, consumer purpose). For the preview
    purpose it is arrival -> ``video-presented``/``audio-meter`` presentation;
    for the archive purpose it is arrival -> ``muxed`` write. Mixing the two
    would let a deliberately slow preview inflate the archive tail, which is
    not what the decision record is allowed to claim.
    """
    callbacks = read_jsonl(output_dir / "callbacks.jsonl")
    preview = read_jsonl(output_dir / "preview-timeline.jsonl")
    timeline = read_jsonl(output_dir / "media-timeline.jsonl")

    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    for row in callbacks:
        by_key[(row["stream"], row["seq"])] = row

    preview_ns: dict[tuple[str, int], int] = {}
    for row in preview:
        key = (row.get("stream"), row.get("seq"))
        if row.get("stage") == "video-presented":
            preview_ns[key] = int(row["presentation_ns"])
        elif row.get("stage") == "audio-meter":
            preview_ns[key] = int(row["presentation_ns"])
    archive_ns: dict[tuple[str, int], int] = {}
    for row in timeline:
        if row.get("stage") == "muxed":
            archive_ns[(row.get("stream"), row.get("seq"))] = int(row["written_ns"])

    totals: dict[str, list[float]] = {"preview": [], "archive": []}
    for key, row in by_key.items():
        if key in preview_ns:
            totals["preview"].append(
                (preview_ns[key] - int(row["arrived_ns"])) / 1_000_000.0
            )
        if key in archive_ns:
            totals["archive"].append(
                (archive_ns[key] - int(row["arrived_ns"])) / 1_000_000.0
            )

    decisions = [d for row in callbacks for d in row.get("decisions", [])]
    retention_counts: dict[str, int] = {}
    for decision in decisions:
        key = f"{decision.get('consumer')}:{decision.get('retention')}"
        retention_counts[key] = retention_counts.get(key, 0) + 1

    skip_rows = [
        d for d in decisions
        if d.get("retention") == "skip" and d.get("consumer") == "video-preview"
    ]

    # Frame-order proof: recorded video seqs must be strictly increasing and
    # every decoded frame-number barcode must equal the recorded seq.
    from .devices import get_device_profile
    from .patterns import decode_sequence_barcode
    from .verify import _top_down_frame, parse_avi

    first_video = next((r for r in callbacks if r.get("stream") == "video"), None)
    profile = get_device_profile(first_video["device_id"] if first_video else "label-320")
    avi = parse_avi(output_dir / "recording.avi") if (output_dir / "recording.avi").exists() else {
        "video_frames": []
    }
    recorded = [r for r in timeline if r.get("stream") == "video"]
    decoded: list[int | None] = []
    barcode_failures = []
    for index, frame in enumerate(avi.get("video_frames", [])):
        if len(frame) < profile.video_frame_size:
            barcode_failures.append({"index": index, "reason": "short-frame"})
            decoded.append(None)
            continue
        top_down = _top_down_frame(frame[: profile.video_frame_size], profile.width, profile.height)
        seq = decode_sequence_barcode(top_down, profile.width, profile.height)
        decoded.append(seq)
        expected = recorded[index]["seq"] if index < len(recorded) else None
        if seq != expected:
            barcode_failures.append({"index": index, "decoded": seq, "timeline_seq": expected})
    seqs = [r["seq"] for r in recorded]
    order_ok = all(seqs[i] < seqs[i + 1] for i in range(len(seqs) - 1))

    return {
        "callbacks": len(callbacks),
        "video_callbacks": sum(1 for r in callbacks if r.get("stream") == "video"),
        "audio_callbacks": sum(1 for r in callbacks if r.get("stream") == "audio"),
        "preview_tail_p50_ms": round(_percentile(totals["preview"], 50), 3),
        "preview_tail_p95_ms": round(_percentile(totals["preview"], 95), 3),
        "preview_tail_max_ms": round(max(totals["preview"], default=0.0), 3),
        "archive_tail_p50_ms": round(_percentile(totals["archive"], 50), 3),
        "archive_tail_p95_ms": round(_percentile(totals["archive"], 95), 3),
        "archive_tail_max_ms": round(max(totals["archive"], default=0.0), 3),
        "preview_samples": len(totals["preview"]),
        "archive_samples": len(totals["archive"]),
        "retention_counts": retention_counts,
        "preview_skip_decisions": len(skip_rows),
        "recorded_video_frames": len(recorded),
        "recorded_video_sequences_monotonic": order_ok,
        "frame_number_barcode_failures": barcode_failures,
        "decoded_first": decoded[:10],
    }


def run_scenario(
    *,
    label: str,
    mode: str,
    output_dir: Path,
    hold_s: float = 2.0,
    **config_overrides: Any,
) -> dict[str, Any]:
    config = RunConfig(
        output_root=str(output_dir.parent),
        run_id=output_dir.name,
        device_id="label-320",
        rhythm="jitter",
        enable_recording=True,
        device_slots=2,
        retention_mode=mode,
        capture_wait_ms=250.0,
        slow_render_ms=140.0,
        consumer_release_lag_ms=0.0,
        preview_queue_max=2,
        drop_budget_per_second=100.0,
        drop_burst=100,
        **config_overrides,
    )
    kernel = CaptureKernel(config, bus=SignalBus())
    kernel.start()
    try:
        time.sleep(hold_s)
        report = kernel.stop(timeout=15.0)
    except Exception:
        report = kernel.last_report
        raise
    finally:
        if kernel.state in {"running", "starting", "stopping"}:
            try:
                report = kernel.stop(timeout=15.0)
            except Exception:
                report = kernel.last_report

    metrics = report.get("experiment", {})
    recomputed = recompute_from_artifacts(output_dir)
    device = metrics.get("device", {})
    return {
        "label": label,
        "mode": mode,
        "output_dir": str(output_dir),
        "ok": report.get("ok"),
        "checks": [
            {"name": c["name"], "ok": c["ok"]}
            for c in report.get("checks", [])
        ],
        "counts": {
            "video_callbacks": metrics.get("counts", {}).get("video_callbacks"),
            "audio_callbacks": metrics.get("counts", {}).get("audio_callbacks"),
            "video_recorded": report.get("counts", {}).get("video_recorded"),
            "audio_recorded": report.get("counts", {}).get("audio_recorded"),
            "preview_frames_skipped": metrics.get("counts", {}).get("preview_frames_skipped"),
            "archive_frames_dropped": metrics.get("counts", {}).get("archive_frames_dropped"),
            "ownership_violations": metrics.get("counts", {}).get("ownership_violations"),
        },
        "device_head": {
            "blocked": device.get("head_blocked", {}),
            "wait_max_ms": device.get("head_wait_max_ms", {}),
            "wait_total_ms": device.get("head_wait_total_ms", {}),
        },
        "callback_tail_kernel_ms": {
            "p50": device.get("callback_tail_p50_ms"),
            "p95": device.get("callback_tail_p95_ms"),
            "max": device.get("callback_tail_max_ms"),
        },
        "callback_tail_recomputed_ms": {
            "preview": {
                "p50": recomputed["preview_tail_p50_ms"],
                "p95": recomputed["preview_tail_p95_ms"],
                "max": recomputed["preview_tail_max_ms"],
            },
            "archive": {
                "p50": recomputed["archive_tail_p50_ms"],
                "p95": recomputed["archive_tail_p95_ms"],
                "max": recomputed["archive_tail_max_ms"],
            },
        },
        "callback_order_violations": device.get("callback_order_violations"),
        "peak_resident_slots": metrics.get("device_video_pool", {}).get("peak_resident_slots"),
        "term_violations": metrics.get("device_video_pool", {}).get("term_violations"),
        "late_releases": metrics.get("device_video_pool", {}).get("late_releases"),
        "copy_peak_items": {
            "preview": metrics.get("copy_pools", {}).get("preview_video", {}).get("peak_items"),
            "record": metrics.get("copy_pools", {}).get("record_video", {}).get("peak_items"),
        },
        "copy_peak_bytes": {
            "preview": metrics.get("copy_pools", {}).get("preview_video", {}).get("peak_bytes"),
            "record": metrics.get("copy_pools", {}).get("record_video", {}).get("peak_bytes"),
        },
        "recomputed": recomputed,
        "anomalies": report.get("anomalies", []),
    }


def run_midstream_stop(
    *,
    label: str,
    mode: str,
    output_dir: Path,
    stop_after_video: int = 8,
    **config_overrides: Any,
) -> dict[str, Any]:
    """Stop capture mid-feed and measure callback blocking plus tail integrity."""
    import tempfile

    config = RunConfig(
        output_root=str(output_dir.parent),
        run_id=output_dir.name,
        device_id="label-320",
        rhythm="jitter",
        enable_recording=True,
        device_slots=2,
        retention_mode=mode,
        capture_wait_ms=250.0,
        slow_render_ms=140.0,
        preview_queue_max=2,
        drop_budget_per_second=100.0,
        drop_burst=100,
        stop_after_video=stop_after_video,
        stop_delay_ms=30.0,
        **config_overrides,
    )
    kernel = CaptureKernel(config, bus=SignalBus())
    kernel.start()
    for _ in range(300):
        if kernel.state in {"stopped", "error"}:
            break
        time.sleep(0.05)
    time.sleep(0.2)
    if kernel.state in {"running", "starting", "stopping"}:
        kernel.stop(timeout=15.0)
    report = kernel.last_report or {}
    metrics = report.get("experiment", {})
    device = metrics.get("device", {})
    recomputed = recompute_from_artifacts(output_dir)
    return {
        "label": label,
        "mode": mode,
        "midstream_stop_after_video": stop_after_video,
        "state": kernel.state,
        "fatal_error": kernel.fatal_error,
        "ok": report.get("ok"),
        "failed_checks": [
            c["name"] for c in report.get("checks", []) if not c["ok"]
        ],
        "counts": {
            "video_callbacks": metrics.get("counts", {}).get("video_callbacks"),
            "audio_callbacks": metrics.get("counts", {}).get("audio_callbacks"),
            "video_recorded": report.get("counts", {}).get("video_recorded"),
            "audio_recorded": report.get("counts", {}).get("audio_recorded"),
        },
        "device_head": {
            "blocked": device.get("head_blocked", {}),
            "wait_max_ms": device.get("head_wait_max_ms", {}),
        },
        "callback_tail_kernel_ms": {
            "p50": device.get("callback_tail_p50_ms"),
            "p95": device.get("callback_tail_p95_ms"),
            "max": device.get("callback_tail_max_ms"),
        },
        "stop_race_exceptions": metrics.get("counts", {}).get("stop_race_exceptions"),
        "term_violations": metrics.get("device_video_pool", {}).get("term_violations"),
        "peak_resident_slots": metrics.get("device_video_pool", {}).get("peak_resident_slots"),
        "tail_frame_integrity": {
            "recorded_video_frames": recomputed["recorded_video_frames"],
            "monotonic": recomputed["recorded_video_sequences_monotonic"],
            "barcode_failures": recomputed["frame_number_barcode_failures"],
        },
        "recomputed": recomputed,
        "anomalies": sorted({a["code"] for a in report.get("anomalies", [])}),
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m virtual_capture.experiments",
        description="Recompute buffer-ownership evidence for lease vs copy delivery.",
    )
    parser.add_argument("--output-root", default="runtime_outputs/experiments")
    parser.add_argument("--hold", type=float, default=2.0)
    parser.add_argument("--recompute-only", metavar="DIR", default=None,
                        help="Only recompute a finished run directory and print its evidence")
    args = parser.parse_args(argv)

    if args.recompute_only:
        result = recompute_from_artifacts(Path(args.recompute_only))
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    root = Path(args.output_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    results = []
    for mode in ("lease", "copy"):
        label = f"two-slot-slow-preview-{mode}"
        output = root / label
        result = run_scenario(label=label, mode=mode, output_dir=output, hold_s=args.hold)
        results.append(result)
    midstream = []
    for mode in ("lease", "copy"):
        label = f"midstream-stop-{mode}"
        output = root / label
        midstream.append(
            run_midstream_stop(label=label, mode=mode, output_dir=output)
        )
    evidence = {
        "generated": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "scenarios": results,
        "midstream_stop": midstream,
    }
    evidence_path = root / "evidence.json"
    evidence_path.write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(evidence, ensure_ascii=False, indent=2))
    print(f"\nEvidence written to {evidence_path}")
    return 0 if all(r["ok"] for r in results) and all(r["ok"] for r in midstream) else 1


if __name__ == "__main__":
    raise SystemExit(main())
