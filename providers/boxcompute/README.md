<!-- SPDX-FileCopyrightText: BoxRouter, Inc. -->
<!-- SPDX-License-Identifier: PolyForm-Shield-1.0.0 -->

# BoxCompute

This folder contains a draft SPS 1.1 adapter for BoxCompute's public v2 VM API. It was written
from BoxCompute's public OpenAPI document and HTTP API reference. It has not been run against a
BoxCompute account.

## Compatibility status

This draft is not servable yet. It refuses `discovery()` rather than state limits it does not meet.

- **Command output.** BoxCompute's execute API returns at most 1 MiB; SPS 1.1 needs at least 16 MiB. This
  draft rejects larger requests. Likely workaround, not built: send output to a file in the sandbox and
  read it back in ranges.
- **File writes.** One BoxCompute write is at most 8 MiB; SPS 1.1 needs at least 1 GiB. This draft rejects
  larger writes. Likely workaround, not built: upload parts and join them with one command in the sandbox.
- **Cost finality.** The public API reference returns settled records but states no settlement deadline and
  no promise that a settled amount never changes. SPS 1.1 discovery needs the deadline. The adapter reports
  the settled amount as `source="reported"`, never uses running estimates and never marks a cost final.
- **Other facts.** Region, image operating system, absolute prices, minimum billing, non-compute charges and
  account limits were not found in the API reference and are left unknown.

## Public API mapping

The adapter uses the fixed API base `https://api.boxcompute.ai/api/v2` and Bearer API-key
authentication. Supply both `api_key` and an explicit `workspace_id`; the adapter does not choose
a workspace on the caller's behalf. It creates only BoxCompute VM Sandboxes with the published
size profiles and a 30 GiB disk.

It maps create/get/list/delete, stop/start, synchronous execute, file reads/writes, directory
operations, and provider-reported settled cost. Files are limited to `/workspace`. It does not
claim process reattachment, custom images, snapshots, persistent create-time environment, or
selectable VM users. Requests that exceed a documented API limit return `unsupported`.

The public sources fetched for this draft did not include a BoxCompute logo or mark, so no brand
artwork is included. This statement is limited to the fetched OpenAPI document and HTTP API
reference.

## Open question in the API reference

The HTTP API index describes deleted-sandbox cost lookup by a deletion-record ID, while the OpenAPI path
parameter describes a customer-facing Sandbox ID. This adapter follows the OpenAPI shape.

## Local checks

Run the offline fake API tests with:

```console
uv run --locked pytest tests -q
```

The SPS tester has not been run against BoxCompute. It must pass on a BoxCompute account before this
provider is ready to serve.
