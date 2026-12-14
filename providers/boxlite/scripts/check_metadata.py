# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Report metadata read errors on older running SPS Boxes using GET only."""

import argparse
import asyncio
import json
import os
from datetime import UTC, datetime, timedelta

from sandbox_provider_spec.v1 import SpsError

from sps_provider_boxlite.cloud import Cloud, timestamp
from sps_provider_boxlite.metadata import metadata_digest, read_labels


async def metadata_error(cloud: Cloud, box: dict, digest: str) -> str | None:
    path = await cloud.box(box["box_id"])
    try:
        await read_labels(cloud, path, digest)
        return None
    except SpsError as error:
        if error.code not in ("not_found", "provider_error"):
            raise
        code = error.code

    # Recheck the inventory entry in case the Box ended during the scan.
    try:
        current = await cloud.document("GET", path)
    except SpsError as error:
        if error.code == "not_found":
            return None
        raise
    if all(current[key] == box[key] for key in ("box_id", "name", "status")):
        return code
    return None


async def check_metadata(cloud: Cloud, cutoff: datetime) -> None:
    boxes = await cloud.boxes()
    params: dict[str, str | int] = {"pageSize": 100}
    seen = set()
    while True:
        page = await cloud.document("GET", boxes, params=params)
        for box in page["boxes"]:
            digest = metadata_digest(box)
            if (
                digest is None
                or box["status"] != "running"
                or timestamp(box["created_at"]) > cutoff
            ):
                continue
            code = await metadata_error(cloud, box, digest)
            if code:
                report = {"box_id": box["box_id"], "created_at": box["created_at"]}
                print(json.dumps({**report, "metadata_read_error": code}))
        cursor = page.get("next_page_token")
        if not cursor:
            return
        if cursor in seen:
            raise SpsError("provider_error", "BoxLite Cloud repeated a list cursor")
        seen.add(cursor)
        params["pageToken"] = cursor


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--min-age-minutes", type=int, default=15)
    args = parser.parse_args()
    if args.min_age_minutes < 0:
        parser.error("--min-age-minutes must be nonnegative")
    key = os.environ.get("BOXLITE_API_KEY")
    if not key:
        parser.error("Set BOXLITE_API_KEY locally to check the organization.")
    cloud = Cloud(key, transport=None)
    try:
        await check_metadata(cloud, datetime.now(UTC) - timedelta(minutes=args.min_age_minutes))
    except SpsError as error:
        parser.exit(1, f"BoxLite metadata scan failed ({error.code})\n")
    finally:
        await cloud.http.aclose()


if __name__ == "__main__":
    asyncio.run(main())
