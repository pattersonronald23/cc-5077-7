from __future__ import annotations

from dataclasses import dataclass


class WrongFrameError(RuntimeError):
    pass


@dataclass
class SequenceCheck:
    ok: bool
    message: str
    gap: int = 0


class SequenceGuard:
    """Checks monotonic picture/block sequence and detects stale or swapped frames."""

    def __init__(self, stream: str) -> None:
        self.stream = stream
        self.expected = 1
        self.observed = 0
        self.gaps = 0
        self.duplicates = 0
        self.wrong = 0

    def observe(self, seq: int, embedded_seq: int | None = None) -> SequenceCheck:
        if embedded_seq is not None and embedded_seq != seq:
            self.wrong += 1
            raise WrongFrameError(
                f"{self.stream} sequence mismatch: header={seq}, pixels/barcode={embedded_seq}"
            )

        if seq < self.expected:
            self.duplicates += 1
            raise WrongFrameError(
                f"{self.stream} stale/out-of-order seq={seq}, expected >={self.expected}"
            )

        gap = seq - self.expected
        if gap > 0:
            self.gaps += gap
            message = f"gap before seq={seq}: missing {gap}"
        else:
            message = "ok"
        self.observed = seq
        self.expected = seq + 1
        return SequenceCheck(ok=True, message=message, gap=gap)
