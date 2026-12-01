# Changelog

## 0.4.7

- Vendor the SPS 0.11.0 wheel (the newest release, replacing 0.10.17; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.4.6

- Vendor the SPS 0.10.17 wheel (the newest release, replacing 0.9.3; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.4.5

- Vendor the SPS 0.9.3 wheel (the newest release, replacing 0.7.12; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.4.4

- State SPS `1.1`: prepared images are optional again, and the template still offers them.

## 0.4.3

- Vendor the SPS 0.7.12 wheel (the newest release, replacing 0.7.6; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.4.2

- Example Cloud runs any image. Its exec helper, directory calls, terminal wrapper and machine
  process ran the image's own `python3`, `sh` and `sleep`, so a prepared Alpine image (the tester's
  default) failed `images.v1.prepare_oci` on `run`. It now copies its own tools (a Python runtime
  and `sleep`, with their C libraries) from its machine image into the Docker volume
  `example-cloud-tools-<image id>` and runs them read-only in every machine. Ported from the SPS
  template.
- Brought level with the SPS 0.7.6 template: the README's Linux-only note and
  `memory_totals_untrusted`, and `py.typed`.

## 0.4.1

- Vendor the SPS 0.7.6 wheel (the newest release, replacing 0.5.205; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.4.0

- States SPS 1.2 and offers prepared images on its Linux class: `image.prepare`, `image.get`,
  `image.list` and `image.delete` over Example Cloud's new `POST /images` (an OCI image pulled at
  the caller's digest, with the caller's environment, directory and user), `custom_images`
  `{source: oci, prepared: true}` and `limits.image_context_bytes`; a create that names
  `{"provider_artifact": "<id>"}` starts from it. Ported from the SPS template.
- A 2 vCPU / 4096 MiB size, so a create at BoxRouter's size-less default is served.

## 0.3.7

- Wording only: the README, docstrings and package description say "SPS" without a version number. No code change.

## 0.3.6

- Licence is Apache-2.0, for the whole folder (`LICENSE`; `Apache-2.0` in the wheel metadata and source headers). A copy contributed as another provider folder still carries the repository's licence (see CONTRIBUTING.md). No code change.

## 0.3.5

- Vendor the SPS 0.5.205 wheel (the newest release, replacing 0.5.195; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.3.4

- Vendor the SPS 0.5.195 wheel (the newest release, replacing 0.5.86; its SHA-256 matches the release's `SHA256SUMS`); `uv.lock` follows. Written by `scripts/refresh_example_spec.py`.

## 0.3.3

- States Provider API 1.1, which requires `cost`; the example already offers it (`usage` costs: the quantities from Example Cloud's records), so only `spec_version` changes in the manifest and static discovery.

## 0.3.2

- Vendor the SPS 0.5.86 wheel (the current release; its own tests include the Sail launch-state fix and the provider assets since 0.5.62); `uv.lock` follows. The Blaxel folder's tests run against this wheel.

## 0.3.1

- Vendor the SPS 0.5.62 wheel (the current release; adds `public_prefix` and the other optional parts since 0.5.57); `uv.lock` follows. The README now carries the template's sentence on `lifetime_enforced_by` and `ordered_sessions`. The adapter, fake backend, tests and smoke script are unchanged from the SPS template.

## 0.3.0

- Vendor the SPS 0.5.57 wheel (the current release); `uv.lock` follows. Refresh the adapter, `fake_cloud/`, tests and `scripts/smoke.py` from the SPS template: `cost` and `snapshot_cost` report usage (no prices in the adapter; discovery states the list prices as data), `cost` takes the `created_at` hint, and the READMEs name the optional additions the example does not claim (run as a user, exact output bytes, prepared images) and the class facts `lifetime_enforced_by` and `ordered_sessions`.
- The two files that stay under Apache-2.0 are unchanged from the template (see NOTICE).

## 0.2.0

- Vendor the SPS 0.5.33 wheel (the current release); `uv.lock` follows. Refresh the adapter, `fake_cloud/`, tests and `scripts/smoke.py` from the SPS template: snapshots, directory operations, a terminal, a final cost with calculated lines priced from discovery, and the `websockets` dependency. READMEs say how to run the tester (`--credential endpoint=…`, the `sps1.` token for a served adapter).
- The two files that stay under Apache-2.0 are unchanged from the template (see NOTICE).

## 0.1.3

- Licence changed from Apache-2.0 to the licence that the repository adopted then. Two files copied unchanged from the SPS template keep their template licence (see NOTICE).

## 0.1.2

- Refresh `fake_cloud/` from the SPS template: Example Cloud answers 404, not 500, for a container whose removal has begun.

## 0.1.1

- Vendor the SPS 0.3.206 wheel, which adds `sandbox-provider-spec test` for the live suite.

## 0.1.0

- First version: the template adapter over Example Cloud.
