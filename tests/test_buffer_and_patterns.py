import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from virtual_capture.buffers import BufferExhausted, BufferPool, CallbackExpiredError
from virtual_capture.model import DeviceProfile, RunConfig
from virtual_capture.patterns import (
    analyze_audio_channels,
    decode_sequence_barcode,
    render_audio_block,
    render_video_frame,
)
from virtual_capture.policy import BudgetedLeasePolicy
from virtual_capture.sequence import SequenceGuard, WrongFrameError


class BufferOwnershipTests(unittest.TestCase):
    def test_callback_ref_expires_but_lease_keeps_slot_alive(self):
        pool = BufferPool("video", slot_count=2, slot_capacity=16)
        slot = pool.checkout(seq=7, required_size=10)
        slot.data[:10] = b"0123456789"
        ref = pool.make_ref(slot)

        self.assertEqual(ref.copy_bytes(), b"0123456789")
        lease = ref.lease("renderer")
        pool.finish_callback(ref)

        self.assertFalse(ref.valid)
        with self.assertRaises(CallbackExpiredError):
            ref.copy_bytes()
        with self.assertRaises(CallbackExpiredError):
            ref.view()

        self.assertEqual(pool.active_lease_count(), 1)
        self.assertEqual(pool.free_slot_count(), 1)
        self.assertEqual(lease.read_bytes(), b"0123456789")

        lease.release()
        self.assertTrue(pool.wait_until_free(timeout=1.0))
        self.assertEqual(pool.audit()["active_leases"], 0)

    def test_lease_release_is_idempotent_and_pool_is_fixed(self):
        pool = BufferPool("audio", slot_count=1, slot_capacity=8)
        slot = pool.checkout(1, 8)
        ref = pool.make_ref(slot)
        lease = ref.lease("worker")
        pool.finish_callback(ref)
        lease.release()
        lease.release()
        self.assertTrue(pool.wait_until_free(1.0))

        pool.checkout(2, 8)
        with self.assertRaises(BufferExhausted):
            pool.checkout(3, 8)

    def test_released_lease_view_is_rejected(self):
        pool = BufferPool("video", 1, 4)
        slot = pool.checkout(1, 4)
        slot.data[:4] = b"abcd"
        ref = pool.make_ref(slot)
        lease = ref.lease("x")
        pool.finish_callback(ref)
        lease.release()
        with self.assertRaises(CallbackExpiredError):
            lease.view()


class PatternAndSequenceTests(unittest.TestCase):
    def test_frame_number_is_embedded_in_pixels_and_decoded(self):
        profile = DeviceProfile("t", "t", 256, 144, 12, 8000, 2, 25)
        for seq in (1, 42, 123456):
            frame = render_video_frame(profile, seq)
            decoded = decode_sequence_barcode(frame, profile.width, profile.height)
            self.assertEqual(decoded, seq)

    def test_audio_has_distinct_channel_markers(self):
        profile = DeviceProfile("t", "t", 320, 180, 20, 16000, 2, 20)
        pcm = render_audio_block(profile, 9)
        analysis = analyze_audio_channels(pcm, profile)
        self.assertGreater(analysis["channel_0_rms"], 1000)
        self.assertGreater(analysis["channel_1_rms"], 1000)
        self.assertGreater(analysis["left_440_power"], 1_000_000)
        self.assertGreater(analysis["right_880_power"], 1_000_000)
        self.assertGreater(analysis["left_marker_1200_power"], 100_000)
        self.assertGreater(analysis["right_marker_2400_power"], 100_000)

    def test_sequence_guard_detects_wrong_frame(self):
        guard = SequenceGuard("video")
        self.assertTrue(guard.observe(1, 1).ok)
        self.assertTrue(guard.observe(2, 2).ok)
        with self.assertRaises(WrongFrameError):
            guard.observe(4, 3)
        with self.assertRaises(WrongFrameError):
            guard.observe(2, 2)


class RetentionPolicyTests(unittest.TestCase):
    def test_auto_policy_copies_for_slow_video_and_leases_for_fast_path(self):
        policy = BudgetedLeasePolicy(RunConfig(retention_mode="auto", max_leases=6))
        slow_retention, slow_reason = policy.choose_retention(
            consumer="video-preview", queue_depth=0, queue_max=3,
            active_leases=0, consumer_lag_ms=120.0,
        )
        self.assertEqual(slow_retention, "copy")
        self.assertIn("slow-render", slow_reason)

        fast_retention, _ = policy.choose_retention(
            consumer="video-preview", queue_depth=0, queue_max=3,
            active_leases=0, consumer_lag_ms=0.0,
        )
        self.assertEqual(fast_retention, "lease")

        pressure_retention, _ = policy.choose_retention(
            consumer="video-preview", queue_depth=5, queue_max=6,
            active_leases=0, consumer_lag_ms=0.0,
        )
        self.assertEqual(pressure_retention, "copy")

    def test_preview_consumers_share_preview_drop_budget(self):
        policy = BudgetedLeasePolicy(RunConfig(drop_budget_per_second=5, drop_burst=3))
        self.assertIs(policy.budget_for("video-preview"), policy.preview_drop_budget)
        self.assertIs(policy.budget_for("audio-preview"), policy.preview_drop_budget)
        self.assertIs(policy.budget_for("record"), policy.record_drop_budget)


if __name__ == "__main__":
    unittest.main()
