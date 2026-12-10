"""Exercise BoxLite Cloud's identity, idempotency and per-Box metering contracts."""

import argparse
import json
import os
import sys
from datetime import datetime, timedelta
from decimal import Decimal
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import uuid4

BASE_URL = "https://api.boxlite.ai/v1"
MICROSECOND = timedelta(microseconds=1)


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Cloud:
    def __init__(self, api_key):
        self.api_key = api_key
        self.opener = build_opener(NoRedirects())

    def request(self, method, path, *, body=None, key=None, allow=()):
        headers = {"Accept": "application/json"}
        if self.api_key and path != "/config":
            headers["Authorization"] = f"Bearer {self.api_key}"
        if body is not None:
            headers["Content-Type"] = "application/json"
        if key:
            headers["Idempotency-Key"] = key
        request = Request(
            BASE_URL + path,
            data=json.dumps(body).encode() if body is not None else None,
            headers=headers,
            method=method,
        )
        try:
            with self.opener.open(request, timeout=45) as response:
                payload = response.read()
                return response.status, json.loads(
                    payload, parse_float=Decimal
                ) if payload else None
        except HTTPError as error:
            error.close()
            if error.code not in allow:
                raise
            return error.code, None


def stamp(value):
    iso_value = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(iso_value)
    if parsed.utcoffset() is None:
        raise ValueError("usage timestamp has no timezone")
    return parsed


def summarize_usage(doc):
    """Project Cloud periods into SPS quantities and report their latest end."""
    fields = {"cpu": "vcpu_second", "memory_gib": "gib_second", "disk_gib": "gib_second"}
    lines = []
    latest_closed = None
    for period in doc["periods"]:
        start, end = stamp(period["start_at"]), stamp(period["end_at"])
        if end <= start or (latest_closed is not None and start < latest_closed):
            raise ValueError("usage periods must be positive and non-overlapping")
        latest_closed = end
        seconds = Decimal((end - start) // MICROSECOND) / 1_000_000
        for field, unit in fields.items():
            quantity = Decimal(str(period[field])) * seconds
            if not quantity.is_finite() or quantity < 0:
                raise ValueError("metered allocation must be finite and nonnegative")
            if quantity:
                lines.append(
                    {
                        "item": field.removesuffix("_gib"),
                        "unit": unit,
                        "quantity": str(quantity),
                        "start": start.isoformat(),
                        "end": end.isoformat(),
                    }
                )
    return {
        "latest_period_end": latest_closed.isoformat() if latest_closed else None,
        "lines": lines,
    }


def usage_sample(cloud, box, phase):
    status, doc = cloud.request("GET", box + "/usage", allow=(404, 429))
    usage = summarize_usage(doc) if doc is not None else {}
    print(json.dumps({"phase": phase, "status": status, **usage}), flush=True)
    return usage


def exercise(cloud, boxes, *, name, duration_seconds, poll):
    create_key = str(uuid4())
    name += "-" + create_key
    body = {
        "name": name,
        "image": "docker.io/library/python:3.12-slim",
        "cpus": 2,
        "memory_mib": 4096,
        "disk_size_gb": 10,
        "auto_stop": 300,
        "auto_delete": 60,
        "auto_resume": False,
    }
    box = None
    deleted = False
    try:
        _, created = cloud.request("POST", boxes, key=create_key, body=body)
        box = boxes + "/" + quote(created["box_id"], safe="")
        _, replay = cloud.request("POST", boxes, key=create_key, body=body)
        if replay["box_id"] != created["box_id"]:
            raise RuntimeError("create replay returned a different Box ID")
        _, started = cloud.request("POST", box + "/start", key=str(uuid4()))
        if started["status"] != "running":
            raise RuntimeError("start did not return a running Box")
        finish_at = monotonic() + duration_seconds
        while (remaining := finish_at - monotonic()) > 0:
            sleep(min(15, remaining))
            if poll:
                usage_sample(cloud, box, "running")
        cloud.request("POST", box + "/stop", key=str(uuid4()))
        wait_until = monotonic() + 50
        while True:
            stopped = usage_sample(cloud, box, "stopped")
            if stopped.get("lines") or monotonic() >= wait_until:
                break
            sleep(5)
        cloud.request("DELETE", box + "?force=true", key=str(uuid4()), allow=(404,))
        deleted = True
        usage_sample(cloud, box, "deleted")
        for _ in range(12):
            sleep(5)
            usage_sample(cloud, box, "deleted")
    finally:
        if not deleted:
            # The unique name also identifies this probe's Box if create lost its reply.
            target = box or boxes + "/" + quote(name, safe="")
            cloud.request("DELETE", target + "?force=true", key=str(uuid4()), allow=(404,))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("check", "short", "long"), default="check")
    args = parser.parse_args()
    cloud = Cloud(os.environ.get("BOXLITE_API_KEY"))
    _, config = cloud.request("GET", "/config")
    caps = config["capabilities"]
    print(
        json.dumps(
            {
                "create_replay": "createBox" in caps.get("idempotency_operations", ()),
                "start_replay": "startBox" in caps.get("idempotency_operations", ()),
                "delete_replay": "removeBox" in caps.get("idempotency_operations", ()),
                "replay_lifetime": caps.get("idempotency_key_lifetime"),
                "sync_exec_enabled": caps.get("sync_exec_enabled"),
            }
        ),
        flush=True,
    )
    if not cloud.api_key:
        parser.exit(1, "Set BOXLITE_API_KEY locally to check the org or run a test Box.\n")
    _, identity = cloud.request("GET", "/me")
    prefix = identity["path_prefix"]
    print(json.dumps({"identity_authenticated": True}), flush=True)
    if args.case == "short":
        exercise(
            cloud,
            "/" + quote(prefix, safe="") + "/boxes",
            name="sps-short",
            duration_seconds=15,
            poll=False,
        )
    elif args.case == "long":
        exercise(
            cloud,
            "/" + quote(prefix, safe="") + "/boxes",
            name="sps-long",
            duration_seconds=75,
            poll=True,
        )


if __name__ == "__main__":
    try:
        main()
    except HTTPError as error:
        print(f"BoxLite Cloud returned HTTP {error.code}", file=sys.stderr)
        sys.exit(1)
