from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Optional

from .model import now_ns


class CallbackExpiredError(RuntimeError):
    """Raised when a callback-only BufferRef is used after callback return."""


class BufferExhausted(RuntimeError):
    """Raised when the fixed-size pool has no free capture slot."""


@dataclass
class BufferSlot:
    slot_id: int
    kind: str
    capacity: int
    data: bytearray
    state: str = "FREE"
    valid_size: int = 0
    seq: int = -1
    generation: int = 0
    leases: int = 0
    callback_active: bool = False


class BufferLease:
    """A retained read-only claim on a capture slot.

    The pool never reuses a slot while one of its leases is open. Workers must
    release the lease in a finally block after their last read.
    """

    def __init__(self, pool: "BufferPool", slot: BufferSlot, lease_id: int, reason: str) -> None:
        self._pool = pool
        self.slot = slot
        self.lease_id = lease_id
        self.reason = reason
        self.acquired_ns = now_ns()
        self._released = False
        self._view: Optional[memoryview] = None

    def view(self) -> memoryview:
        if self._released:
            raise CallbackExpiredError(f"lease {self.lease_id} already released")
        if self.slot.state == "FREE" and self.slot.leases == 0:
            raise CallbackExpiredError(f"buffer {self.slot.slot_id} was recycled")
        return memoryview(self.slot.data)[: self.slot.valid_size]

    def read_bytes(self) -> bytes:
        return bytes(self.view())

    def release(self) -> None:
        self._pool._release_lease(self)

    def __enter__(self) -> "BufferLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

    def to_audit(self) -> dict:
        return {
            "lease_id": self.lease_id,
            "buffer_id": self.slot.slot_id,
            "kind": self.slot.kind,
            "seq": self.slot.seq,
            "reason": self.reason,
            "acquired_ns": self.acquired_ns,
            "age_ms": round((now_ns() - self.acquired_ns) / 1_000_000, 3),
        }


class BufferRef:
    """Callback-scoped reference to a device buffer.

    Valid only while the device callback is executing. Copy immediately for
    detached background use, or create a BufferLease for zero-copy retention.
    """

    def __init__(self, pool: "BufferPool", slot: BufferSlot) -> None:
        self._pool = pool
        self.slot = slot
        self.generation = slot.generation
        self._valid = True
        self.thread_id = threading.get_ident()

    @property
    def valid(self) -> bool:
        return self._valid and self.slot.generation == self.generation

    def _validate(self) -> BufferSlot:
        if not self._valid:
            raise CallbackExpiredError(
                f"buffer {self.slot.slot_id} callback reference has ended"
            )
        if self.slot.generation != self.generation:
            raise CallbackExpiredError(
                f"buffer {self.slot.slot_id} generation {self.generation} was replaced"
            )
        if self.slot.state == "FREE":
            raise CallbackExpiredError(f"buffer {self.slot.slot_id} is free")
        return self.slot

    def copy_bytes(self) -> bytes:
        slot = self._validate()
        return bytes(slot.data[: slot.valid_size])

    def view(self) -> memoryview:
        slot = self._validate()
        return memoryview(slot.data)[: slot.valid_size]

    def lease(self, reason: str) -> BufferLease:
        return self._pool._acquire_lease(self, reason)

    def invalidate(self) -> None:
        self._valid = False


class BufferPool:
    """Fixed-memory pool simulating a real capture-card buffer queue."""

    def __init__(self, kind: str, slot_count: int, slot_capacity: int) -> None:
        self.kind = kind
        self.slot_capacity = slot_capacity
        self._condition = threading.Condition(threading.RLock())
        self.slots = [
            BufferSlot(
                slot_id=i,
                kind=kind,
                capacity=slot_capacity,
                data=bytearray(slot_capacity),
            )
            for i in range(slot_count)
        ]
        self._next_lease_id = 1
        self.open_leases: dict[int, BufferLease] = {}
        self.checkouts = 0
        self.recycles = 0
        self.leases_acquired = 0
        self.leases_released = 0
        self.exhausted = 0

    @property
    def lock(self) -> threading.Condition:
        return self._condition

    def checkout(self, seq: int, required_size: int) -> BufferSlot:
        if required_size > self.slot_capacity:
            raise BufferExhausted(
                f"{self.kind} frame needs {required_size} bytes but pool capacity is "
                f"{self.slot_capacity}"
            )
        with self._condition:
            for slot in self.slots:
                if slot.state == "FREE":
                    slot.state = "CHECKED_OUT"
                    slot.callback_active = True
                    slot.leases = 0
                    slot.seq = seq
                    slot.valid_size = required_size
                    slot.generation += 1
                    self.checkouts += 1
                    return slot
            self.exhausted += 1
            raise BufferExhausted(f"{self.kind} pool exhausted at seq={seq}")

    def make_ref(self, slot: BufferSlot) -> BufferRef:
        return BufferRef(self, slot)

    def finish_callback(self, ref: BufferRef) -> None:
        with self._condition:
            ref.invalidate()
            slot = ref.slot
            slot.callback_active = False
            if slot.leases == 0:
                slot.state = "FREE"
                self.recycles += 1
            else:
                slot.state = "RETAINED"
            self._condition.notify_all()

    def _acquire_lease(self, ref: BufferRef, reason: str) -> BufferLease:
        with self._condition:
            slot = ref._validate()
            lease_id = self._next_lease_id
            self._next_lease_id += 1
            lease = BufferLease(self, slot, lease_id, reason)
            slot.leases += 1
            slot.state = "RETAINED"
            self.open_leases[lease_id] = lease
            self.leases_acquired += 1
            self._condition.notify_all()
            return lease

    def _release_lease(self, lease: BufferLease) -> None:
        with self._condition:
            if lease.lease_id not in self.open_leases:
                return
            del self.open_leases[lease.lease_id]
            lease._released = True
            slot = lease.slot
            slot.leases -= 1
            self.leases_released += 1
            if slot.leases <= 0 and not slot.callback_active:
                slot.leases = 0
                slot.state = "FREE"
                self.recycles += 1
            self._condition.notify_all()

    def active_lease_count(self) -> int:
        with self._condition:
            return len(self.open_leases)

    def free_slot_count(self) -> int:
        with self._condition:
            return sum(1 for slot in self.slots if slot.state == "FREE")

    def audit(self) -> dict:
        with self._condition:
            return {
                "kind": self.kind,
                "slot_count": len(self.slots),
                "slot_capacity_bytes": self.slot_capacity,
                "free_slots": sum(s.state == "FREE" for s in self.slots),
                "checked_out_slots": sum(s.state == "CHECKED_OUT" for s in self.slots),
                "retained_slots": sum(s.state == "RETAINED" for s in self.slots),
                "active_leases": len(self.open_leases),
                "open_leases": [lease.to_audit() for lease in self.open_leases.values()],
                "checkouts": self.checkouts,
                "recycles": self.recycles,
                "leases_acquired": self.leases_acquired,
                "leases_released": self.leases_released,
                "exhausted": self.exhausted,
                "all_free": all(s.state == "FREE" for s in self.slots)
                and not self.open_leases,
            }

    def wait_until_free(self, timeout: float = 5.0) -> bool:
        deadline = now_ns() + int(timeout * 1_000_000_000)
        with self._condition:
            while not all(s.state == "FREE" for s in self.slots) or self.open_leases:
                remaining_ns = deadline - now_ns()
                if remaining_ns <= 0:
                    return False
                self._condition.wait(remaining_ns / 1_000_000_000)
            return True
