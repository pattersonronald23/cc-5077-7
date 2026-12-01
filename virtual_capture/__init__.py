"""Virtual capture card access layer with explicit buffer ownership."""

from .model import (
    DeviceProfile,
    Packet,
    RetentionDecision,
    CallbackRecord,
    RunConfig,
    now_ns,
)
from .buffers import BufferPool, BufferRef, BufferLease, CallbackExpiredError
from .kernel import CaptureKernel
from .devices import VIRTUAL_DEVICES, get_device_profile
from .policy import BudgetedLeasePolicy, DropBudget

__all__ = [
    "CaptureKernel",
    "DeviceProfile",
    "Packet",
    "RetentionDecision",
    "CallbackRecord",
    "RunConfig",
    "now_ns",
    "BufferPool",
    "BufferRef",
    "BufferLease",
    "CallbackExpiredError",
    "VIRTUAL_DEVICES",
    "get_device_profile",
    "BudgetedLeasePolicy",
    "DropBudget",
    "RetentionDecision",
]

__version__ = "1.0.0"
