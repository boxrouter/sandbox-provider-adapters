# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Facts in BoxCompute's public v2 OpenAPI document and HTTP API reference."""

from __future__ import annotations

from sandbox_provider_spec.v1 import Size, SpsError

PROVIDER_ID = "boxcompute"
PROVIDER_NAME = "BoxCompute"
API_BASE_URL = "https://api.boxcompute.ai/api/v2"
CLASS = "default"
DEFAULT_SIZE = "small"
DEFAULT_DISK_GIB = 30
MAX_FILE_WRITE_BYTES = 8 * 1024 * 1024
MAX_FILE_READ_RANGE_BYTES = 8 * 1024 * 1024
MAX_EXEC_OUTPUT_BYTES = 1024 * 1024
MAX_EXEC_TIMEOUT_SECONDS = 900
MAX_LIST_LIMIT = 1000

SIZE_PROFILES: dict[str, Size] = {
    "small": Size(cpu=0.5, memory_mib=1024),
    "large": Size(cpu=1.5, memory_mib=3072),
    "xl": Size(cpu=4, memory_mib=8192),
    # The public profile provides 8 vCPU, with 4 CPUs guaranteed.
    "xxl": Size(cpu=8, memory_mib=16384),
}


DISCOVERY_BLOCKER = (
    "BoxCompute's public API cannot currently satisfy truthful SPS 1.1 discovery: its execute "
    "output cap is 1 MiB (below the 16 MiB SPS minimum), and its settled-cost API publishes no "
    "finality deadline or immutability guarantee."
)


def build_discovery(provider_id: str, provider_name: str) -> None:
    """Refuse to publish a Discovery that would claim unsupported capabilities or guarantees."""
    del provider_id, provider_name
    raise SpsError("unsupported", DISCOVERY_BLOCKER)
