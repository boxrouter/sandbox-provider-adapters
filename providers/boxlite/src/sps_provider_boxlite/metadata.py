# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import json
import re
from collections.abc import AsyncIterator, Mapping
from hashlib import sha256
from typing import Any

from sandbox_provider_spec.v1 import SpsError

from .cloud import Cloud
from .transfer import read_bytes, upload

# BoxLite's name is limited to 128 characters. Keep the ownership marker and
# the create metadata digest there, and store the caller's labels in the Box.
PATH = "/.sps-boxlite-metadata.json"
MAX_METADATA_BYTES = 64 * 1024
NAME_PREFIX = "sps-boxlite-"


def encode_metadata(
    labels: Mapping[str, str], lifetime: int | None, resources: Mapping[str, object] | None = None
) -> bytes:
    try:
        if len(labels) > 32 or any(
            not isinstance(key, str)
            or re.fullmatch(r"[A-Za-z0-9_./-]{1,63}", key) is None
            or not isinstance(value, str)
            or len(value.encode("utf-8")) > 255
            for key, value in labels.items()
        ):
            raise ValueError("invalid label map")
        metadata: dict[str, object] = {"labels": dict(labels), "lifetime": lifetime}
        # Different SPS floors can round up to the same native allocation.
        if resources:
            metadata["resources"] = dict(resources)
        return json.dumps(
            metadata,
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    except ValueError:
        raise SpsError("invalid_request", "Invalid BoxLite sandbox labels") from None


def name_for(create_key: str, metadata: bytes) -> str:
    return f"{NAME_PREFIX}{create_key.replace('-', '')}-{sha256(metadata).hexdigest()}"


def metadata_digest(document: Mapping[str, Any]) -> str | None:
    name = document.get("name")
    if not isinstance(name, str):
        return None
    match = re.fullmatch(NAME_PREFIX + r"[0-9a-f]{32}-([0-9a-f]{64})", name)
    return match[1] if match else None


async def read_labels(cloud: Cloud, path: str, digest: str) -> dict[str, str]:
    metadata = await read_bytes(cloud, path, PATH, MAX_METADATA_BYTES)
    if sha256(metadata).hexdigest() != digest:
        raise SpsError("provider_error", "BoxLite sandbox metadata does not match its name")
    try:
        labels = json.loads(metadata)["labels"]
        if isinstance(labels, dict) and all(isinstance(value, str) for value in labels.values()):
            return labels
    except (ValueError, TypeError, KeyError):
        pass
    raise SpsError("provider_error", "BoxLite sandbox metadata has invalid labels")


async def _metadata_present(cloud: Cloud, path: str, digest: str) -> bool:
    try:
        await read_labels(cloud, path, digest)
    except SpsError as error:
        if error.code == "not_found":
            return False
        raise
    return True


async def provision_metadata(cloud: Cloud, path: str, metadata: bytes) -> None:
    digest = sha256(metadata).hexdigest()
    if await _metadata_present(cloud, path, digest):
        return

    async def contents() -> AsyncIterator[bytes]:
        yield metadata

    try:
        await upload(cloud, path, PATH, contents(), len(metadata))
    except SpsError as error:
        # A lost reply to the atomic replace can leave the complete file in place.
        if error.outcome != "unknown" or not await _metadata_present(cloud, path, digest):
            raise
