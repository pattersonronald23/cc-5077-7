from __future__ import annotations

import array
import math
import sys
import zlib

from .model import DeviceProfile

FONT: dict[str, list[str]] = {
    "0": ["01110", "10001", "10011", "10101", "11001", "10001", "01110"],
    "1": ["00100", "01100", "00100", "00100", "00100", "00100", "01110"],
    "2": ["01110", "10001", "00001", "00010", "00100", "01000", "11111"],
    "3": ["11110", "00001", "00001", "01110", "00001", "00001", "11110"],
    "4": ["00010", "00110", "01010", "10010", "11111", "00010", "00010"],
    "5": ["11111", "10000", "10000", "11110", "00001", "00001", "11110"],
    "6": ["01110", "10000", "10000", "11110", "10001", "10001", "01110"],
    "7": ["11111", "00001", "00010", "00100", "01000", "01000", "01000"],
    "8": ["01110", "10001", "10001", "01110", "10001", "10001", "01110"],
    "9": ["01110", "10001", "10001", "01111", "00001", "00001", "01110"],
    "F": ["11111", "10000", "10000", "11110", "10000", "10000", "10000"],
    "A": ["01110", "10001", "10001", "11111", "10001", "10001", "10001"],
    "#": ["01010", "11111", "01010", "01010", "11111", "01010", "00000"],
    ":": ["00000", "01100", "01100", "00000", "01100", "01100", "00000"],
    "-": ["00000", "00000", "00000", "11111", "00000", "00000", "00000"],
    " ": ["00000", "00000", "00000", "00000", "00000", "00000", "00000"],
}

BAR_X = 12
BAR_Y_OFFSET = 20
BAR_CELL = 3
BAR_BITS = 32
BAR_MAGIC = 0b1010


def crc32(data: bytes | memoryview | bytearray) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _set_pixel(buf: bytearray, width: int, height: int, x: int, y: int, color: tuple[int, int, int]) -> None:
    if 0 <= x < width and 0 <= y < height:
        offset = (y * width + x) * 3
        buf[offset:offset + 3] = bytes(color)


def fill_rect(
    buf: bytearray,
    width: int,
    height: int,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
    color: tuple[int, int, int],
) -> None:
    x0 = max(0, x0)
    y0 = max(0, y0)
    x1 = min(width, x1)
    y1 = min(height, y1)
    if x1 <= x0 or y1 <= y0:
        return
    row = bytes(color) * (x1 - x0)
    for y in range(y0, y1):
        start = (y * width + x0) * 3
        buf[start:start + len(row)] = row


def draw_text(
    buf: bytearray,
    width: int,
    height: int,
    text: str,
    x: int,
    y: int,
    scale: int = 3,
    color: tuple[int, int, int] = (255, 255, 255),
    shadow: bool = True,
) -> int:
    cursor_x = x
    for char in text.upper():
        glyph = FONT.get(char, FONT[" "])
        if shadow:
            for row_index, row in enumerate(glyph):
                for col_index, bit in enumerate(row):
                    if bit == "1":
                        px = cursor_x + col_index * scale + scale
                        py = y + row_index * scale + scale
                        fill_rect(
                            buf, width, height, px, py, px + scale, py + scale,
                            (0, 0, 0),
                        )
        for row_index, row in enumerate(glyph):
            for col_index, bit in enumerate(row):
                if bit == "1":
                    px = cursor_x + col_index * scale
                    py = y + row_index * scale
                    fill_rect(
                        buf, width, height, px, py, px + scale, py + scale, color
                    )
        cursor_x += 6 * scale
    return cursor_x - x


def _encode_sequence_word(seq: int) -> int:
    return (BAR_MAGIC << 28) | (seq & ((1 << 28) - 1))


def draw_sequence_barcode(buf: bytearray, width: int, height: int, seq: int) -> None:
    bar_y = height - BAR_Y_OFFSET
    bar_w = BAR_BITS * BAR_CELL
    bar_h = 5 * BAR_CELL
    fill_rect(
        buf, width, height,
        BAR_X - 4, bar_y - 3, BAR_X + bar_w + 4, bar_y + bar_h + 3,
        (245, 245, 245),
    )
    word = _encode_sequence_word(seq)
    for i in range(BAR_BITS):
        bit = (word >> (BAR_BITS - 1 - i)) & 1
        x0 = BAR_X + i * BAR_CELL
        fill_rect(
            buf, width, height, x0, bar_y, x0 + BAR_CELL, bar_y + bar_h,
            (210, 210, 210),
        )
        if bit:
            fill_rect(
                buf, width, height, x0, bar_y, x0 + BAR_CELL, bar_y + bar_h,
                (10, 10, 10),
            )


def decode_sequence_barcode(rgb: bytes | bytearray | memoryview, width: int, height: int) -> int | None:
    bar_y = height - BAR_Y_OFFSET
    word = 0
    for i in range(BAR_BITS):
        x = BAR_X + i * BAR_CELL + BAR_CELL // 2
        y = bar_y + 2 * BAR_CELL
        if not (0 <= x < width and 0 <= y < height):
            return None
        offset = (y * width + x) * 3
        luminance = int(rgb[offset]) + int(rgb[offset + 1]) + int(rgb[offset + 2])
        bit = 1 if luminance < 300 else 0
        word = (word << 1) | bit
    magic = (word >> 28) & 0b1111
    if magic != BAR_MAGIC:
        return None
    return word & ((1 << 28) - 1)


def render_video_frame(profile: DeviceProfile, seq: int) -> bytearray:
    width, height = profile.width, profile.height
    buf = bytearray(profile.video_frame_size)
    phase = seq * 13
    for y in range(height):
        row_base = y * width * 3
        wave_y = int(18 * math.sin((y + phase) / 11.0))
        for x in range(width):
            offset = row_base + x * 3
            band = ((x + y + phase) // 18) % 2
            r = 24 + (seq * 5 + x // 4 + wave_y) % 72
            g = 48 + (seq * 9 + y // 3 + band * 28) % 110
            b = 96 + (seq * 11 + (x + y) // 5) % 130
            if (x + phase) % 96 < 3:
                r = min(255, r + 70)
                g = min(255, g + 70)
                b = min(255, b + 70)
            buf[offset] = r
            buf[offset + 1] = g
            buf[offset + 2] = b

    marker_x = 18 + (seq * 19) % max(1, width - 70)
    marker_y = max(52, height // 2 - 14)
    fill_rect(buf, width, height, marker_x, marker_y, marker_x + 34, marker_y + 28, (255, 210, 0))
    fill_rect(buf, width, height, marker_x + 4, marker_y + 4, marker_x + 30, marker_y + 24, (20, 20, 20))
    fill_rect(buf, width, height, marker_x + 10, marker_y + 10, marker_x + 24, marker_y + 18, (0, 220, 255))

    label = f"F{seq:06d}"
    text_width = len(label) * 6 * 4
    fill_rect(buf, width, height, 8, 8, 16 + text_width, 42, (0, 0, 0))
    draw_text(buf, width, height, label, 14, 13, scale=4, color=(255, 255, 255))
    draw_text(
        buf, width, height, profile.device_id.split("-")[0].upper()[:8],
        width - 118, 14, scale=2, color=(120, 255, 170),
    )
    draw_sequence_barcode(buf, width, height, seq)
    return buf


def _clip_i16(value: float) -> int:
    if value >= 32767:
        return 32767
    if value <= -32768:
        return -32768
    return int(value)


def render_audio_block(profile: DeviceProfile, seq: int) -> bytes:
    n = profile.audio_samples_per_channel
    sr = profile.audio_rate
    total = n * profile.audio_channels
    samples = array.array("h", [0]) * total
    marker_n = min(80, max(16, n // 4))
    global_start = max(0, seq - 1) * n
    for i in range(n):
        local_t = i / sr
        global_t = (global_start + i) / sr
        envelope = min(1.0, i / 12.0, (n - 1 - i) / 12.0)
        if i < marker_n:
            left = 9000 * math.sin(2 * math.pi * 1200 * local_t) * envelope
            right = 9000 * math.sin(2 * math.pi * 2400 * local_t) * envelope
        else:
            left = 5200 * math.sin(2 * math.pi * 440 * global_t) * envelope
            right = 5200 * math.sin(2 * math.pi * 880 * global_t) * envelope
        if profile.audio_channels == 2:
            samples[2 * i] = _clip_i16(left)
            samples[2 * i + 1] = _clip_i16(right)
        else:
            samples[i] = _clip_i16((left + right) * 0.5)
    if sys.byteorder != "little":
        samples.byteswap()
    return samples.tobytes()


def read_pcm_s16le(pcm: bytes, channels: int) -> list[array.array]:
    raw = array.array("h")
    raw.frombytes(pcm)
    if sys.byteorder != "little":
        raw.byteswap()
    per_channel = [array.array("h") for _ in range(channels)]
    for i, sample in enumerate(raw):
        per_channel[i % channels].append(sample)
    return per_channel


def goertzel_power(samples: array.array, sample_rate: int, frequency: float) -> float:
    n = len(samples)
    if n == 0:
        return 0.0
    k = round(n * frequency / sample_rate)
    omega = 2.0 * math.pi * k / n
    coeff = 2.0 * math.cos(omega)
    s_prev = 0.0
    s_prev2 = 0.0
    total = 0.0
    for sample in samples:
        s = float(sample) + coeff * s_prev - s_prev2
        s_prev2 = s_prev
        s_prev = s
        total += float(sample) * float(sample)
    power = s_prev2 * s_prev2 + s_prev * s_prev - coeff * s_prev * s_prev2
    return max(0.0, power / n)


def analyze_audio_channels(pcm: bytes, profile: DeviceProfile) -> dict:
    channels = read_pcm_s16le(pcm, profile.audio_channels)
    result: dict[str, float] = {}
    for index, channel in enumerate(channels):
        rms = math.sqrt(sum(float(s) * float(s) for s in channel) / max(1, len(channel)))
        result[f"channel_{index}_rms"] = round(rms, 2)
    if profile.audio_channels >= 2:
        left = channels[0]
        right = channels[1]
        marker_len = min(64, max(16, len(left) // 4))
        result["left_440_power"] = round(goertzel_power(left, profile.audio_rate, 440), 1)
        result["right_880_power"] = round(goertzel_power(right, profile.audio_rate, 880), 1)
        result["left_marker_1200_power"] = round(
            goertzel_power(left[:marker_len], profile.audio_rate, 1200), 1
        )
        result["right_marker_2400_power"] = round(
            goertzel_power(right[:marker_len], profile.audio_rate, 2400), 1
        )
    return result
