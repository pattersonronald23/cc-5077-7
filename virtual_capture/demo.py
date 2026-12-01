from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from .kernel import CaptureKernel
from .model import RunConfig
from .signals import SignalBus
from .devices import VIRTUAL_DEVICES


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m virtual_capture.demo",
        description="Run the virtual capture callback -> preview -> recording media chain.",
    )
    parser.add_argument("--seconds", type=float, default=3.0, help="capture duration")
    parser.add_argument("--device", default="label-320", choices=[d.device_id for d in VIRTUAL_DEVICES])
    parser.add_argument("--rhythm", default="jitter", choices=["steady", "jitter", "burst"])
    parser.add_argument("--slow-render-ms", type=float, default=80.0, help="simulated renderer delay")
    parser.add_argument("--preview-queue", type=int, default=3)
    parser.add_argument("--drop-budget", type=float, default=20.0, help="discard tokens per second")
    parser.add_argument("--retention", default="auto", choices=["auto", "copy", "lease"])
    parser.add_argument("--output", default="runtime_outputs/demo", help="output directory")
    parser.add_argument("--quiet", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    output = Path(args.output).resolve()
    config = RunConfig(
        device_id=args.device,
        rhythm=args.rhythm,
        slow_render_ms=args.slow_render_ms,
        preview_queue_max=args.preview_queue,
        drop_budget_per_second=args.drop_budget,
        drop_burst=64,
        retention_mode=args.retention,
        output_root=str(output.parent),
        run_id=output.name,
    )
    bus = SignalBus()
    kernel = CaptureKernel(config, bus=bus)

    def show_callback(signal) -> None:
        if not args.quiet and signal.type == "callback" and signal.payload.get("stream") == "video":
            record = signal.payload
            decisions = ",".join(
                f"{d['consumer']}:{d['action']}/{d['retention']}" for d in record["decisions"]
            )
            print(
                f"[callback] video #{record['seq']:06d} "
                f"buf={record['buffer_id']} crc={record['checksum']:08x} "
                f"cap={record['captured_ns']} arr={record['arrived_ns']} "
                f"{decisions}"
            )

    unsubscribe = bus.subscribe(show_callback)
    print(f"Starting virtual capture: device={args.device} rhythm={args.rhythm}")
    print(f"Output directory: {output}")
    kernel.start()
    try:
        deadline = time.monotonic() + args.seconds
        last_report = 0.0
        while time.monotonic() < deadline:
            time.sleep(0.25)
            if not args.quiet and time.monotonic() - last_report > 0.5:
                snap = kernel.snapshot()
                print(
                    f"[status] video={snap['counts']['video_callbacks']} "
                    f"audio={snap['counts']['audio_callbacks']} "
                    f"leases={snap['pools']['video']['active_leases']}/"
                    f"{snap['pools']['audio']['active_leases']} "
                    f"preview_q={snap['queues'][0]['depth']} "
                    f"dropped={snap['queues'][0]['dropped_oldest']}"
                )
                last_report = time.monotonic()
        print("Stopping capture and draining consumers...")
        report = kernel.stop(timeout=10.0)
    finally:
        unsubscribe()

    print("\nVerification:")
    print(json.dumps({
        "ok": report.get("ok"),
        "counts": report.get("counts"),
        "audio_analysis": report.get("audio_analysis"),
        "audit": report.get("audit"),
        "verification_file": str(output / "verification.json"),
    }, ensure_ascii=False, indent=2))
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
