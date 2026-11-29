# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: Apache-2.0
"""What Example Cloud offers: the facts behind discovery. No Example Cloud call returns them."""

from __future__ import annotations

from decimal import Decimal

from sandbox_provider_spec.v1 import (
    Discovery,
    Image,
    Limits,
    Price,
    ProviderInfo,
    SandboxClass,
    Size,
)

META_PATH = "/etc/sps-sandbox.json"  # the create-time facts, inside the machine
CLASS = "default"
REGION = "local"
IMAGE = "base"
# A router asks for a size when a create names none; BoxRouter asks for at least 2 vCPU and 4 GiB
# and prepares its standard image at that size, so a class needs one that meets it.
SIZES = (Size(cpu=1, memory_mib=512), Size(cpu=2, memory_mib=2048), Size(cpu=2, memory_mib=4096))
DEFAULT_SIZE = SIZES[0]
ROOT_WAYS = ("by_default",)  # every machine runs commands as root
OUTBOUND = ("any_tcp", "udp")  # outbound traffic a machine can send past HTTPS
HOURS_PER_MONTH = 730  # the standard's month
MAX_LIFETIME_S = 86400
MAX_RUN_S = 3600  # Example Cloud's exec timeout ceiling
MAX_WAIT_S = 60  # its job-log long-poll ceiling
LIST_LIMIT = 1000
COST_FINAL_WITHIN_S = 60  # Example Cloud's usage record closes when the machine ends
# Tags are readable only as list filters: enough to find a replayed key or filter by label.
TAG_IDEM, TAG_BODY, TAG_LABEL = "sps.idem", "sps.body", "l."  # label "k" is tag "l.k"
TAG_LABELS = "sps.labels"  # an image's labels as JSON: image tags cannot hold every label key
# A prepared image (section 19) is an Example Cloud image built from a registry image; this tag
# tells it apart from a snapshot, which is an Example Cloud image saved from a machine.
TAG_KIND, KIND_PREPARED = "sps.kind", "prepared"
IMAGE_OPERATIONS = ("image.prepare", "image.get", "image.list", "image.delete")
# Prepared images come from a public OCI image at a digest, and a sandbox boots the result.
CUSTOM_IMAGES = {"source": "oci", "prepared": True}
SNAPSHOTS = {"keeps": "files_only", "original_after": "continues", "deletable": True}
LIMITS = Limits(
    file_bytes=5368709120,
    run_timeout_ms=MAX_RUN_S * 1000,
    output_bytes=16777216,
    wait_ms=MAX_WAIT_S * 1000,
    process_output_bytes=4194304,
    process_retention_seconds=600,
    list_limit=LIST_LIMIT,
    cost_final_within_seconds=COST_FINAL_WITHIN_S,
    # Example Cloud takes no build context (it builds no Dockerfile), but every class that
    # prepares images states the bound, at least 512 MiB.
    image_context_bytes=512 * 1024 * 1024,
)


def build_discovery(provider_id: str, provider_name: str) -> Discovery:
    klass = SandboxClass(
        id=CLASS,
        name="Linux container",
        ready=True,
        resources={
            "regions": [REGION],
            "located_in": "unknown",
            "sizes": [{"cpu": s.cpu, "memory_mib": s.memory_mib} for s in SIZES],
            "default_size": {"cpu": DEFAULT_SIZE.cpu, "memory_mib": DEFAULT_SIZE.memory_mib},
            "disk_mib": "unknown",
            "arch": "unknown",
            "max_lifetime_seconds": MAX_LIFETIME_S,
            "default_cwd": "/",
            "default_user": "root",
            "root": list(ROOT_WAYS),
            "outbound_traffic": list(OUTBOUND),
        },
        lifetime_timer={
            "enforced_by": "provider",
            "at_end": ["destroyed"],
            "counts_paused_time": False,
        },
        operations=("files.list", "files.mkdir", "files.remove", "files.exists", *IMAGE_OPERATIONS),
        images=(Image(IMAGE, True, "Debian slim with bash and python3"),),
        prices=(
            # Published list prices, as data. The adapter never multiplies them: `cost` reports
            # usage and the router prices it.
            Price("cpu", Decimal("0.000014"), "vcpu_second", "allocated"),
            Price("memory", Decimal("0.0000045"), "gib_second", "allocated"),
            Price("snapshot", Decimal("0.05"), "gib_month", "used"),
        ),
        # A snapshot is `docker commit` of the machine's container without pausing it, so the
        # machine keeps running (`continues`); Example Cloud can delete its images.
        gates={
            "snapshots": [SNAPSHOTS],
            "terminal": [{"reattach": False}],
            "custom_images": [CUSTOM_IMAGES],
        },
    )
    return Discovery(
        spec_version="1.2",
        provider=ProviderInfo(provider_id, provider_name, "https://docs.example.test"),
        limits=LIMITS,
        classes=(klass,),
    )
