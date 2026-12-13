# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from decimal import Decimal

from sandbox_provider_spec.v1 import Discovery, Image, Limits, Price, ProviderInfo, SandboxClass

SIZES = ((1, 2048, 20480), (2, 4096, 40960), (4, 8192, 40960),
         (8, 16384, 81920), (16, 32768, 163840))
LIMITS = Limits(
    file_bytes=1024**3, run_timeout_ms=600000, output_bytes=16 * 1024**2,
    wait_ms=30000, process_output_bytes=1024**2, process_retention_seconds=600,
    list_limit=100, cost_final_within_seconds=172800,
)
MAX_LIFETIME = 86400
OUTBOUND = ("http",)


def discovery():
    return Discovery(
        spec_version="1.1",
        provider=ProviderInfo("bead", "bead", "https://docs.bead.run"),
        limits=LIMITS,
        classes=(SandboxClass(
            id="default", name="Linux microVM", ready=True,
            resources={
                "sizes": [{"cpu": cpu, "memory_mib": ram, "disk_mib": disk}
                          for cpu, ram, disk in SIZES],
                "default_size": {"cpu": 2, "memory_mib": 4096, "disk_mib": 40960},
                "max_lifetime_seconds": MAX_LIFETIME,
                "arch": ["amd64"], "kernel": "dedicated",
                "default_user": "user", "default_cwd": "/home/user",
                "outbound_traffic": list(OUTBOUND),
            },
            lifetime_timer={"enforced_by": "provider", "at_end": ["destroyed"],
                            "counts_paused_time": False},
            images=(Image("base", True, "bead Linux base image"),),
            prices=(
                Price("cpu", Decimal("0.0045"), "vcpu_hour", "used"),
                Price("memory", Decimal("0.0035"), "gib_hour", "allocated"),
            ),
            operations=("run.base64",),
        ),),
    )
