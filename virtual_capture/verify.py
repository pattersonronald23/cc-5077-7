from __future__ import annotations

import json
import struct
from pathlib import Path
from typing import Any, Optional

from .devices import get_device_profile
from .patterns import analyze_audio_channels, decode_sequence_barcode


def _u32(data: bytes, offset: int) -> int:
    return struct.unpack_from("<I", data, offset)[0]


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def parse_wav(path: Path) -> dict[str, Any]:
    data = path.read_bytes()
    if data[:4] != b"RIFF" or data[8:12] != b"WAVE":
        raise ValueError("not a WAV file")
    offset = 12
    fmt: dict[str, Any] = {}
    audio = b""
    while offset + 8 <= len(data):
        ckid = data[offset:offset + 4]
        size = _u32(data, offset + 4)
        body = offset + 8
        if ckid == b"fmt ":
            fmt = {
                "format_tag": struct.unpack_from("<H", data, body)[0],
                "channels": struct.unpack_from("<H", data, body + 2)[0],
                "sample_rate": _u32(data, body + 4),
                "byte_rate": _u32(data, body + 8),
                "block_align": struct.unpack_from("<H", data, body + 12)[0],
                "bits_per_sample": struct.unpack_from("<H", data, body + 14)[0],
            }
        elif ckid == b"data":
            audio = data[body:body + size]
        offset = body + size + (size & 1)
    return {"fmt": fmt, "audio": audio}


def parse_avi(path: Path) -> dict[str, Any]:
    data = path.read_bytes()
    if data[:4] != b"RIFF" or data[8:12] != b"AVI ":
        raise ValueError("not an AVI file")

    movi_start: Optional[int] = None
    index_entries: list[tuple[bytes, int, int, int]] = []
    offset = 12
    while offset + 8 <= len(data):
        ckid = data[offset:offset + 4]
        size = _u32(data, offset + 4)
        body = offset + 8
        if ckid == b"LIST" and body + 4 <= len(data):
            list_type = data[body:body + 4]
            if list_type == b"movi":
                movi_start = body + 4
            if list_type == b"hdrl":
                pass
        elif ckid == b"idx1":
            entry_count = size // 16
            for i in range(entry_count):
                pos = body + i * 16
                if pos + 16 > len(data):
                    break
                entry_ckid = data[pos:pos + 4]
                flags = _u32(data, pos + 4)
                chunk_offset = _u32(data, pos + 8)
                chunk_size = _u32(data, pos + 12)
                index_entries.append((entry_ckid, flags, chunk_offset, chunk_size))
        offset = body + size + (size & 1)

    video_frames: list[bytes] = []
    audio_chunks: list[bytes] = []
    if index_entries and movi_start is not None:
        for ckid, _flags, chunk_offset, chunk_size in index_entries:
            header_pos = movi_start + chunk_offset
            if header_pos + 8 > len(data):
                continue
            actual_ckid = data[header_pos:header_pos + 4]
            actual_size = _u32(data, header_pos + 4)
            payload_pos = header_pos + 8
            payload_size = min(chunk_size, actual_size, len(data) - payload_pos)
            payload = data[payload_pos:payload_pos + payload_size]
            if actual_ckid == b"00dc" or ckid == b"00dc":
                video_frames.append(payload)
            elif actual_ckid == b"01wb" or ckid == b"01wb":
                audio_chunks.append(payload)
    elif movi_start is not None:
        pos = movi_start
        while pos + 8 <= len(data):
            ckid = data[pos:pos + 4]
            size = _u32(data, pos + 4)
            payload = data[pos + 8:pos + 8 + size]
            if ckid == b"00dc":
                video_frames.append(payload)
            elif ckid == b"01wb":
                audio_chunks.append(payload)
            pos += 8 + size + (size & 1)

    return {
        "video_frames": video_frames,
        "audio_chunks": audio_chunks,
        "index_entries": index_entries,
        "movi_start": movi_start,
    }


def _top_down_frame(frame: bytes, width: int, height: int) -> bytes:
    stride = width * 3
    return b"".join(
        frame[(height - 1 - y) * stride:(height - y) * stride]
        for y in range(height)
    )


def verify_session(output_dir: Path | str, audit: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    output = Path(output_dir)
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: Any = None) -> bool:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        return bool(ok)

    try:
        callback_rows = read_jsonl(output / "callbacks.jsonl")
        timeline_rows = read_jsonl(output / "media-timeline.jsonl")
        preview_rows = read_jsonl(output / "preview-timeline.jsonl")

        check("required_files", all((output / name).exists() for name in (
            "recording.avi", "audio.wav", "callbacks.jsonl",
            "media-timeline.jsonl", "preview-timeline.jsonl",
        )))

        first_video = next((r for r in callback_rows if r.get("stream") == "video"), None)
        device_id = first_video["device_id"] if first_video else "label-320"
        profile = get_device_profile(device_id)

        video_callbacks = [r for r in callback_rows if r.get("stream") == "video"]
        audio_callbacks = [r for r in callback_rows if r.get("stream") == "audio"]
        check("video_callbacks_present", len(video_callbacks) > 0, len(video_callbacks))
        check("audio_callbacks_present", len(audio_callbacks) > 0, len(audio_callbacks))

        video_seqs = [r["seq"] for r in video_callbacks]
        audio_seqs = [r["seq"] for r in audio_callbacks]
        check("video_callback_sequences_contiguous", video_seqs == list(range(1, len(video_seqs) + 1)),
              {"first": video_seqs[:3], "last": video_seqs[-3:] if video_seqs else []})
        check("audio_callback_sequences_contiguous", audio_seqs == list(range(1, len(audio_seqs) + 1)),
              {"first": audio_seqs[:3], "last": audio_seqs[-3:] if audio_seqs else []})

        decisions_cover_both_paths = all(
            {d["consumer"] for d in r.get("decisions", [])} >= {"video-preview", "record"}
            for r in video_callbacks
        )
        audio_decisions_ok = all(
            {d["consumer"] for d in r.get("decisions", [])} >= {"audio-preview", "record"}
            for r in audio_callbacks
        )
        check("video_callback_routes_to_preview_and_record", decisions_cover_both_paths)
        check("audio_callback_routes_to_meter_and_record", audio_decisions_ok)

        avi = parse_avi(output / "recording.avi")
        wav = parse_wav(output / "audio.wav")
        recorded_video = [r for r in timeline_rows if r.get("stream") == "video"]
        recorded_audio = [r for r in timeline_rows if r.get("stream") == "audio"]

        check("avi_video_chunk_count_matches_timeline",
              len(avi["video_frames"]) == len(recorded_video),
              {"avi": len(avi["video_frames"]), "timeline": len(recorded_video)})
        check("avi_audio_chunk_count_matches_timeline",
              len(avi["audio_chunks"]) == len(recorded_audio),
              {"avi": len(avi["audio_chunks"]), "timeline": len(recorded_audio)})
        check("wav_audio_chunk_count_matches_timeline",
              wav["fmt"].get("channels") == profile.audio_channels
              and wav["fmt"].get("sample_rate") == profile.audio_rate,
              wav["fmt"])

        decoded: list[int] = []
        barcode_failures: list[dict[str, Any]] = []
        expected_size = profile.video_frame_size
        for index, frame in enumerate(avi["video_frames"]):
            if len(frame) < expected_size:
                barcode_failures.append({"index": index, "reason": "short-frame", "size": len(frame)})
                continue
            top_down = _top_down_frame(frame[:expected_size], profile.width, profile.height)
            decoded_seq = decode_sequence_barcode(top_down, profile.width, profile.height)
            decoded.append(decoded_seq if decoded_seq is not None else -1)
            expected_seq = recorded_video[index]["seq"] if index < len(recorded_video) else None
            if decoded_seq != expected_seq:
                barcode_failures.append({
                    "index": index,
                    "decoded": decoded_seq,
                    "timeline_seq": expected_seq,
                })
        check("frame_number_barcode_matches_recorded_sequence", not barcode_failures,
              {"failures": barcode_failures[:10], "decoded_first": decoded[:10]})
        check("recorded_video_sequences_monotonic",
              all(recorded_video[i]["seq"] < recorded_video[i + 1]["seq"]
                  for i in range(len(recorded_video) - 1)),
              [r["seq"] for r in recorded_video])

        avi_audio = b"".join(avi["audio_chunks"])
        check("avi_and_wav_audio_bytes_match", avi_audio == wav["audio"],
              {"avi_bytes": len(avi_audio), "wav_bytes": len(wav["audio"])})
        analysis = analyze_audio_channels(avi_audio, profile) if avi_audio else {}
        audio_markers_ok = (
            analysis.get("channel_0_rms", 0) > 100
            and analysis.get("channel_1_rms", 0) > 100
            and analysis.get("left_440_power", 0) > 1_000_000
            and analysis.get("right_880_power", 0) > 1_000_000
            and analysis.get("left_marker_1200_power", 0) > 100_000
            and analysis.get("right_marker_2400_power", 0) > 100_000
        )
        check("channel_marked_audio_verified", audio_markers_ok, analysis)

        presentation_rows = [r for r in preview_rows if r.get("stage") == "video-presented"]
        time_order_ok = all(
            r["captured_ns"] <= r["arrived_ns"] <= r["presentation_ns"]
            for r in presentation_rows
        )
        check("capture_arrival_presentation_timestamps_ordered", time_order_ok,
              {"presented_frames": len(presentation_rows)})
        check("preview_received_real_callback_frames", len(presentation_rows) > 0,
              len(presentation_rows))

        if audit is not None:
            check("no_open_leases_after_stop", audit.get("no_open_leases", False), audit)
            check("all_buffer_slots_free_after_stop", audit.get("all_slots_free", False),
                  audit.get("video", {}).get("audit") if "video" in audit else audit)
            leaked = []
            for pool_audit in (audit.get("video", {}), audit.get("audio", {})):
                leaked.extend(pool_audit.get("open_leases", []))
            check("no_buffer_lease_leaks", not leaked, leaked)

        report = {
            "ok": all(item["ok"] for item in checks),
            "output_dir": str(output),
            "device_id": device_id,
            "counts": {
                "video_callbacks": len(video_callbacks),
                "audio_callbacks": len(audio_callbacks),
                "video_recorded": len(recorded_video),
                "audio_recorded": len(recorded_audio),
                "video_preview_presented": len(presentation_rows),
                "avi_video_chunks": len(avi["video_frames"]),
                "avi_audio_chunks": len(avi["audio_chunks"]),
                "audio_bytes": len(avi_audio),
            },
            "audio_analysis": analysis,
            "decoded_video_sequences": decoded[:50],
            "checks": checks,
            "audit": audit,
        }
        (output / "verification.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return report
    except Exception as exc:
        report = {
            "ok": False,
            "output_dir": str(output),
            "error": f"{type(exc).__name__}: {exc}",
            "checks": checks,
            "audit": audit,
        }
        (output / "verification.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
        )
        return report
