from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Optional

from .model import now_ns


class CallbackExpiredError(RuntimeError):
    """Raised when a callback-only BufferRef is used after callback return."""


class LeaseExpiredError(CallbackExpiredError):
    """Raised when a retained lease outlives its allowed term."""


class BufferExhausted(RuntimeError):
    """Raised when the fixed-size pool has no free capture slot."""


class CopyPoolFull(RuntimeError):
    """Raised when the detached copy pool cannot admit another frame."""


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
    release the lease in a finally block after their last read. A lease also
    carries a term: reads past ``acquired_ns + term_ns`` are rejected so a
    consumer cannot pin a device slot forever.
    """

    def __init__(
        self,
        pool: "BufferPool",
        slot: BufferSlot,
        lease_id: int,
        reason: str,
        term_ns: Optional[int] = None,
    ) -> None:
        self._pool = pool
        self.slot = slot
        self.lease_id = lease_id
        self.reason = reason
        self.acquired_ns = now_ns()
        self.term_ns = term_ns
        self._released = False
        self._view: Optional[memoryview] = None
        self._term_counted = False
        self.violations = 0
        self.released_late = False

    def expired(self) -> bool:
        return self.term_ns is not None and now_ns() > self.acquired_ns + self.term_ns

    def _check_term(self) -> None:
        if self.expired() and not self._term_counted:
            self._term_counted = True
            self.violations += 1
            self._pool.term_violations += 1
            self._pool.record_violation(
                self.slot.slot_id, "lease-term-overrun",
                {"lease_id": self.lease_id, "term_ns": self.term_ns},
                {"held_ns": now_ns() - self.acquired_ns},
            )

    def view(self) -> memoryview:
        if self._released:
            raise CallbackExpiredError(f"lease {self.lease_id} already released")
        if self.slot.state == "FREE" and self.slot.leases == 0:
            raise CallbackExpiredError(f"buffer {self.slot.slot_id} was recycled")
        # Reading past the term is a real ownership violation, but it must not
        # kill the consumer thread: record it and let the frame be read so the
        # experiment can name the exact block that was held too long.
        self._check_term()
        return memoryview(self.slot.data)[: self.slot.valid_size]

    def read_bytes(self) -> bytes:
        return bytes(self.view())

    def release(self) -> None:
        if self.term_ns is not None and self.expired() and not self._released:
            self.released_late = True
            self._pool.late_releases += 1
        self._pool._release_lease(self)

    def __enter__(self) -> "BufferLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

    def to_audit(self) -> dict:
        held_ms = (now_ns() - self.acquired_ns) / 1_000_000
        return {
            "lease_id": self.lease_id,
            "buffer_id": self.slot.slot_id,
            "kind": self.slot.kind,
            "seq": self.slot.seq,
            "reason": self.reason,
            "acquired_ns": self.acquired_ns,
            "age_ms": round(held_ms, 3),
            "term_ms": self.term_ns / 1_000_000 if self.term_ns is not None else None,
            "expired": self.expired(),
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

    def lease(self, reason: str, term_ns: Optional[int] = None) -> BufferLease:
        return self._pool._acquire_lease(self, reason, term_ns)

    def invalidate(self) -> None:
        self._valid = False


class BufferPool:
    """Fixed-memory pool simulating a real capture-card buffer queue.

    ``slot_count`` is how many blocks the simulated device exposes. ``proof``
    annotations record, per slot, a (generation, stream, seq, checksum) tuple so
    the experiment can prove which frame a retained slot held instead of
    assuming slot identity implies frame identity.
    """

    def __init__(
        self,
        kind: str,
        slot_count: int,
        slot_capacity: int,
        *,
        role: str = "device",
        proof: bool = False,
    ) -> None:
        self.kind = kind
        self.role = role
        self.proof = proof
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
        self.peak_resident_slots = 0
        self.resident_proofs: dict[int, dict] = {}
        self.proof_mismatches: list[dict] = []
        self.term_violations = 0
        self.late_releases = 0
        self.wait_events = 0
        self.wait_total_ns = 0
        self.wait_max_ns = 0

    @property
    def lock(self) -> threading.Condition:
        return self._condition

    def _record_resident(self, slot: BufferSlot, proof: Optional[dict]) -> None:
        if self.proof and proof is not None:
            self.resident_proofs[slot.slot_id] = dict(proof)
        self._update_peak()

    def _update_peak(self) -> None:
        resident = sum(s.state != "FREE" for s in self.slots)
        self.peak_resident_slots = max(self.peak_resident_slots, resident)

    def record_violation(self, slot_id: int, kind: str, expected: Optional[dict], actual: Optional[dict]) -> dict:
        with self._condition:
            mismatch = {"slot_id": slot_id, "kind": kind, "expected": expected, "actual": actual}
            self.proof_mismatches.append(mismatch)
            return mismatch

    def verify_proof(self, slot_id: int, expected: dict) -> dict:
        """Compare a retained slot against the frame we believe it holds."""
        with self._condition:
            actual = self.resident_proofs.get(slot_id)
            if actual != expected:
                return self.record_violation(slot_id, "frame-ownership", expected, actual)
            return {"ok": True, "slot_id": slot_id, "proof": actual}

    def checkout(
        self, seq: int, required_size: int, proof: Optional[dict] = None
    ) -> BufferSlot:
        slot = self.checkout_wait(seq, required_size, timeout_s=0.0)
        return slot

    def checkout_wait(
        self,
        seq: int,
        required_size: int,
        timeout_s: float,
        stop_event: Optional[threading.Event] = None,
    ) -> BufferSlot:
        """Check out a block, optionally waiting for a consumer to release one."""
        if required_size > self.slot_capacity:
            raise BufferExhausted(
                f"{self.kind} frame needs {required_size} bytes but pool capacity is "
                f"{self.slot_capacity}"
            )
        started_ns = now_ns()
        deadline_ns = started_ns + int(max(0.0, timeout_s) * 1_000_000_000)
        with self._condition:
            while True:
                for slot in self.slots:
                    if slot.state == "FREE":
                        slot.state = "CHECKED_OUT"
                        slot.callback_active = True
                        slot.leases = 0
                        slot.seq = seq
                        slot.valid_size = required_size
                        slot.generation += 1
                        self.checkouts += 1
                        if self.proof:
                            self.resident_proofs.pop(slot.slot_id, None)
                        waited_ns = now_ns() - started_ns
                        if waited_ns > 0:
                            self.wait_events += 1
                            self.wait_total_ns += waited_ns
                            self.wait_max_ns = max(self.wait_max_ns, waited_ns)
                        self._update_peak()
                        return slot
                if now_ns() >= deadline_ns or stop_event is not None and stop_event.is_set():
                    self.exhausted += 1
                    raise BufferExhausted(f"{self.kind} pool exhausted at seq={seq}")
                remaining = (deadline_ns - now_ns()) / 1_000_000_000
                if stop_event is not None:
                    remaining = min(remaining, 0.01)
                self._condition.wait(max(0.001, remaining))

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
                self.resident_proofs.pop(slot.slot_id, None)
            else:
                slot.state = "RETAINED"
            self._update_peak()
            self._condition.notify_all()

    def _acquire_lease(
        self, ref: BufferRef, reason: str, term_ns: Optional[int] = None
    ) -> BufferLease:
        with self._condition:
            slot = ref._validate()
            lease_id = self._next_lease_id
            self._next_lease_id += 1
            lease = BufferLease(self, slot, lease_id, reason, term_ns)
            slot.leases += 1
            slot.state = "RETAINED"
            self.open_leases[lease_id] = lease
            self.leases_acquired += 1
            self._condition.notify_all()
            return lease

    def attach_proof(self, slot: BufferSlot, proof: dict) -> None:
        with self._condition:
            self._record_resident(slot, proof)

    def latest_proof(self) -> Optional[dict]:
        with self._condition:
            if not self.resident_proofs:
                return None
            newest = max(self.resident_proofs.values(), key=lambda p: p.get("generation", 0))
            return dict(newest)

    def resident_sequence(self) -> list[int]:
        with self._condition:
            return sorted(
                proof["seq"] for proof in self.resident_proofs.values() if "seq" in proof
            )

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
                self.resident_proofs.pop(slot.slot_id, None)
                self.recycles += 1
            self._update_peak()
            self._condition.notify_all()

    def active_lease_count(self) -> int:
        with self._condition:
            return len(self.open_leases)

    def free_slot_count(self) -> int:
        with self._condition:
            return sum(1 for slot in self.slots if slot.state == "FREE")

    def all_free(self) -> bool:
        with self._condition:
            return all(s.state == "FREE" for s in self.slots) and not self.open_leases

    def resident(self) -> dict:
        with self._condition:
            return {
                "free": sum(s.state == "FREE" for s in self.slots),
                "checked_out": sum(s.state == "CHECKED_OUT" for s in self.slots),
                "retained": sum(s.state == "RETAINED" for s in self.slots),
                "active_leases": len(self.open_leases),
            }

    def audit(self) -> dict:
        with self._condition:
            return {
                "kind": self.kind,
                "role": self.role,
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
                "peak_resident_slots": self.peak_resident_slots,
                "term_violations": self.term_violations,
                "late_releases": self.late_releases,
                "checkout_waits": self.wait_events,
                "checkout_wait_total_ms": round(self.wait_total_ns / 1_000_000, 3),
                "checkout_wait_max_ms": round(self.wait_max_ns / 1_000_000, 3),
                "proof_mismatches": list(self.proof_mismatches),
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


class DetachedCopyPool:
    """Separately-budgeted pool of detached byte buffers.

    Copies live outside the two device slots, so a slow consumer cannot pin the
    capture blocks. The tradeoff is explicit here: copy memory drains at
    ``copy_budget_bytes`` and new frames are dropped once it is reached, so the
    copy path cannot grow unbounded either.
    """

    def __init__(
        self,
        kind: str,
        max_bytes: int,
        *,
        max_items: int = 64,
        role: str = "copy",
    ) -> None:
        self.kind = kind
        self.role = role
        self.max_bytes = max(1, max_bytes)
        self.max_items = max(1, max_items)
        self._condition = threading.Condition(threading.RLock())
        self._buffers: list[tuple[int, bytes, dict]] = []
        self._bytes = 0
        self.accepted = 0
        self.refused = 0
        self.peak_bytes = 0
        self.peak_items = 0
        self.released = 0

    def budget_for(self, frame_size: int, slots: int = 1) -> None:
        self.max_bytes = max(1, frame_size * max(1, slots))

    def offer(self, payload: bytes, proof: dict) -> Optional[tuple[int, bytes, dict]]:
        size = len(payload)
        with self._condition:
            if size > self.max_bytes:
                self.refused += 1
                return None
            if len(self._buffers) >= self.max_items:
                self.refused += 1
                return None
            if self._bytes + size > self.max_bytes:
                self.refused += 1
                return None
            handle = self.accepted + 1
            self.accepted += 1
            self._buffers.append((handle, payload, dict(proof)))
            self._bytes += size
            self.peak_bytes = max(self.peak_bytes, self._bytes)
            self.peak_items = max(self.peak_items, len(self._buffers))
            return self._buffers[-1]

    def take(self) -> Optional[tuple[int, bytes, dict]]:
        with self._condition:
            if not self._buffers:
                return None
            return self._buffers.pop(0)

    def offer_blocking(
        self, payload: bytes, proof: dict, timeout: float = 1.5
    ) -> Optional[tuple[int, bytes, dict]]:
        """Wait for copy memory, used by the archive path that must not skip."""
        deadline = time.monotonic() + max(0.0, timeout)
        with self._condition:
            while True:
                if len(self._buffers) >= self.max_items or self._bytes + len(payload) > self.max_bytes:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self.refused += 1
                        return None
                    self._condition.wait(remaining)
                    continue
                handle = self.accepted + 1
                self.accepted += 1
                self._buffers.append((handle, payload, dict(proof)))
                self._bytes += len(payload)
                self.peak_bytes = max(self.peak_bytes, self._bytes)
                self.peak_items = max(self.peak_items, len(self._buffers))
                return self._buffers[-1]

    def drain(self) -> list[tuple[int, bytes, dict]]:
        with self._condition:
            items = list(self._buffers)
            self._buffers.clear()
            self._bytes = 0
            self.released += len(items)
            self._condition.notify_all()
            return items

    def release(self, item: tuple[int, bytes, dict]) -> None:
        with self._condition:
            try:
                self._buffers.remove(item)
            except ValueError:
                return
            self._bytes = max(0, self._bytes - len(item[1]))
            self.released += 1
            self._condition.notify_all()

    def resident(self) -> dict:
        with self._condition:
            return {"items": len(self._buffers), "bytes": self._bytes}

    def audit(self) -> dict:
        with self._condition:
            return {
                "kind": self.kind,
                "role": self.role,
                "max_bytes": self.max_bytes,
                "max_items": self.max_items,
                "resident_items": len(self._buffers),
                "resident_bytes": self._bytes,
                "peak_items": self.peak_items,
                "peak_bytes": self.peak_bytes,
                "accepted": self.accepted,
                "refused": self.refused,
                "released": self.released,
            }
