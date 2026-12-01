from __future__ import annotations

import json
import struct
import threading
from pathlib import Path
from typing import Any, BinaryIO

from .model import DeviceProfile


class JsonlWriter:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._file = path.open("w", encoding="utf-8")
        self.count = 0

    def write(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._file.write(line + "\n")
            self._file.flush()
            self.count += 1

    def close(self) -> None:
        with self._lock:
            if not self._file.closed:
                self._file.close()


class WavWriter:
    def __init__(self, path: Path, sample_rate: int, channels: int, bits_per_sample: int = 16) -> None:
        self.path = path
        self.sample_rate = sample_rate
        self.channels = channels
        self.bits_per_sample = bits_per_sample
        self.block_align = channels * bits_per_sample // 8
        self.byte_rate = sample_rate * self.block_align
        self._file: BinaryIO = path.open("wb")
        self._data_size_pos = 0
        self.riff_size_pos = 4
        self.data_bytes = 0
        self._write_header()

    def _write_header(self) -> None:
        f = self._file
        f.write(b"RIFF")
        self.riff_size_pos = f.tell()
        f.write(struct.pack("<I", 0))
        f.write(b"WAVE")
        f.write(b"fmt ")
        f.write(struct.pack("<I", 16))
        f.write(
            struct.pack(
                "<HHIIHH",
                1,
                self.channels,
                self.sample_rate,
                self.byte_rate,
                self.block_align,
                self.bits_per_sample,
            )
        )
        f.write(b"data")
        self._data_size_pos = f.tell()
        f.write(struct.pack("<I", 0))

    def write_pcm(self, data: bytes | memoryview) -> None:
        view = memoryview(data)
        self._file.write(view)
        self.data_bytes += len(view)

    def close(self) -> None:
        if self._file.closed:
            return
        self._file.seek(self._data_size_pos)
        self._file.write(struct.pack("<I", self.data_bytes))
        self._file.seek(self.riff_size_pos)
        self._file.write(struct.pack("<I", 36 + self.data_bytes))
        self._file.close()


class AviWriter:
    """Uncompressed RGB24 + PCM stereo AVI writer with an idx1 index."""

    def __init__(self, path: Path, profile: DeviceProfile) -> None:
        self.path = path
        self.profile = profile
        self._file: BinaryIO = path.open("wb")
        self._lock = threading.Lock()
        self.index_entries: list[tuple[bytes, int, int, int]] = []
        self.video_count = 0
        self.audio_chunk_count = 0
        self.audio_bytes = 0
        self._riff_size_pos = 0
        self._hdrl_size_pos = 0
        self._avih_total_frames_pos = 0
        self._video_length_pos = 0
        self._audio_length_pos = 0
        self._movi_list_size_pos = 0
        self._movi_data_start = 0
        self._write_headers()

    def _write_u32(self, value: int) -> None:
        self._file.write(struct.pack("<I", value & 0xFFFFFFFF))

    def _patch_u32(self, position: int, value: int) -> None:
        current = self._file.tell()
        self._file.seek(position)
        self._write_u32(value)
        self._file.seek(current)

    def _write_headers(self) -> None:
        p = self.profile
        f = self._file
        frame_size = p.video_frame_size
        audio_byte_rate = p.audio_rate * p.audio_channels * 2
        microsec_per_frame = int(round(1_000_000 / p.video_fps))

        f.write(b"RIFF")
        self._riff_size_pos = f.tell()
        self._write_u32(0)
        f.write(b"AVI ")

        f.write(b"LIST")
        self._hdrl_size_pos = f.tell()
        self._write_u32(0)
        f.write(b"hdrl")

        f.write(b"avih")
        self._write_u32(56)
        avih_start = f.tell()
        f.write(
            struct.pack(
                "<14I",
                microsec_per_frame,
                frame_size * p.video_fps + audio_byte_rate,
                0,
                0x00000010,
                0,
                0,
                2,
                frame_size,
                p.width,
                p.height,
                0,
                0,
                0,
                0,
            )
        )
        self._avih_total_frames_pos = avih_start + 16

        f.write(b"LIST")
        video_list_size_pos = f.tell()
        self._write_u32(0)
        f.write(b"strl")
        f.write(b"strh")
        self._write_u32(56)
        strh_start = f.tell()
        f.write(
            struct.pack(
                "<4s4sIHHIIIIIIIIhhhh",
                b"vids",
                b"\x00\x00\x00\x00",
                0,
                0,
                0,
                0,
                1,
                p.video_fps,
                0,
                0,
                frame_size,
                0xFFFFFFFF,
                0,
                0,
                0,
                p.width,
                p.height,
            )
        )
        self._video_length_pos = strh_start + 32
        f.write(b"strf")
        self._write_u32(40)
        f.write(
            struct.pack(
                "<IiiHHIIiiII",
                40,
                p.width,
                p.height,
                1,
                24,
                0,
                frame_size,
                0,
                0,
                0,
                0,
            )
        )
        self._patch_list_size(video_list_size_pos)

        f.write(b"LIST")
        audio_list_size_pos = f.tell()
        self._write_u32(0)
        f.write(b"strl")
        block_align = p.audio_channels * 2
        f.write(b"strh")
        self._write_u32(56)
        audio_strh_start = f.tell()
        f.write(
            struct.pack(
                "<4s4sIHHIIIIIIIIhhhh",
                b"auds",
                b"\x00\x00\x00\x00",
                0,
                0,
                0,
                0,
                1,
                p.audio_rate,
                0,
                0,
                p.audio_block_bytes,
                0xFFFFFFFF,
                block_align,
                0,
                0,
                0,
                0,
            )
        )
        self._audio_length_pos = audio_strh_start + 32
        f.write(b"strf")
        self._write_u32(16)
        f.write(
            struct.pack(
                "<HHIIHH",
                1,
                p.audio_channels,
                p.audio_rate,
                p.audio_rate * block_align,
                block_align,
                16,
            )
        )
        self._patch_list_size(audio_list_size_pos)

        self._patch_list_size(self._hdrl_size_pos)

        f.write(b"LIST")
        self._movi_list_size_pos = f.tell()
        self._write_u32(0)
        f.write(b"movi")
        self._movi_data_start = f.tell()

    def _patch_list_size(self, size_pos: int) -> None:
        size = self._file.tell() - size_pos - 4
        self._patch_u32(size_pos, size)

    def write_video_frame(self, rgb: bytes | memoryview, width: int, height: int) -> None:
        if width != self.profile.width or height != self.profile.height:
            raise ValueError("video frame dimensions do not match AVI profile")
        frame_size = width * height * 3
        view = memoryview(rgb)
        if len(view) < frame_size:
            raise ValueError(f"video payload too small: {len(view)} < {frame_size}")
        with self._lock:
            chunk_pos = self._file.tell()
            offset = chunk_pos - self._movi_data_start
            self._file.write(b"00dc")
            self._write_u32(frame_size)
            stride = width * 3
            for y in range(height - 1, -1, -1):
                start = y * stride
                self._file.write(view[start:start + stride])
            if frame_size % 2:
                self._file.write(b"\x00")
            self.index_entries.append((b"00dc", 0x00000010, offset, frame_size))
            self.video_count += 1

    def write_audio_pcm(self, pcm: bytes | memoryview, size: int) -> None:
        view = memoryview(pcm)[:size]
        with self._lock:
            chunk_pos = self._file.tell()
            offset = chunk_pos - self._movi_data_start
            self._file.write(b"01wb")
            self._write_u32(size)
            self._file.write(view)
            if size % 2:
                self._file.write(b"\x00")
            self.index_entries.append((b"01wb", 0, offset, size))
            self.audio_chunk_count += 1
            self.audio_bytes += size

    def close(self) -> None:
        if self._file.closed:
            return
        with self._lock:
            self._patch_list_size(self._movi_list_size_pos)
            index_data = b"".join(
                struct.pack("<4sII I", ckid, flags, offset, size)
                for ckid, flags, offset, size in self.index_entries
            )
            self._file.write(b"idx1")
            self._write_u32(len(index_data))
            self._file.write(index_data)

            self._patch_u32(self._avih_total_frames_pos, self.video_count)
            self._patch_u32(self._video_length_pos, self.video_count)
            audio_samples_per_channel = self.audio_bytes // (self.profile.audio_channels * 2)
            self._patch_u32(self._audio_length_pos, audio_samples_per_channel)
            self._patch_u32(self._riff_size_pos, self._file.tell() - 8)
            self._file.close()
