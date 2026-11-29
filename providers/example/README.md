<!-- SPDX-FileCopyrightText: BoxRouter, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Template: an SPS provider adapter

This is the adapter a new provider starts from. `sps_provider_example` implements every
required operation, and the optional `snapshots` section, by calling Example Cloud
(`fake_cloud/`), a small fake provider API that runs each sandbox as a local Docker container. The API is deliberately not
shaped like the standard, so `src/sps_provider_example/__init__.py` shows a real
translation: a comment above each method names the Example Cloud call it maps.
It also implements two optional sections: the directory operations and a terminal
(`terminal_open`, over Example Cloud's own WebSocket), and claims both in discovery.
It also offers prepared images (`image.prepare`, `image.get`, `image.list` and `image.delete`,
from a public OCI image), which SPS requires of every Linux class: BoxRouter runs its own standard
image on every provider ([Custom Images Are Required](https://boxrouter.ai/docs/providers/standard-image)).
Its sizes include 2 vCPU and 4 GiB, the size BoxRouter asks for when a create names none. It does
not claim two additions that a provider with the means may add: running as a named user
(`user_selection`) and exact output bytes (`run.base64`); `docs/implement.md` says how.

Every class an adapter lists is a Linux sandbox (`docs/implement.md` says why): leave out
machines for other operating systems until the specification defines them.

To ship a real provider, copy this directory and rename its Python package and distribution
in `pyproject.toml`. Set the provider entry-point key there and `provider_id` in
`src/<package>/sps-provider.yaml` to the same id, and set the display name in that manifest.
Discovery reads its provider id and name from the manifest. Replace each Example Cloud call
with your own API's.

## Licence

This template is under the Apache License 2.0 ([LICENSE](LICENSE)), so you may copy it into any
project on that licence's terms. An adapter that you contribute to this repository carries the
repository's licence instead: [the first step of Add a provider](../../CONTRIBUTING.md#add-a-provider)
says what to change in your copy. A provider keeps ownership of its adapter and may use it anywhere.

## Run it

Every command below runs from this folder (`providers/example/` of a clone of
[sandbox-provider-adapters](https://github.com/boxrouter/sandbox-provider-adapters)). Example Cloud needs a local
Docker daemon:

```console
$ uv run --group tools python fake_cloud/server.py --port 18080 --state-dir /tmp/example-cloud &
```

Every request needs a non-empty `X-Api-Key`; any value works, for example `dev`.

## Smoke check

```console
$ uv run --group tools python scripts/smoke.py \
    --endpoint http://127.0.0.1:18080 --api-key dev
smoke ok
```

It creates a sandbox, runs `echo hi`, writes and reads a file, destroys the sandbox
and reads its cost.

## Snapshots

A snapshot is an Example Cloud image: `docker commit` of the sandbox's container, which the
adapter takes without pausing it, so discovery declares `original_after: continues`, with
`keeps: files_only` and `deletable: true`. A restore is a `create` that names `snapshot`; Example
Cloud starts a machine from the image's files. Each image's stored size is a usage record that the
adapter prices as the `snapshot` item in `gib_month`. After a tester run, no image is left:

```console
$ export EXAMPLE_API_KEY=dev EXAMPLE_ENDPOINT=http://127.0.0.1:18080
$ uv run --group tools sandbox-provider-spec test example \
    --credential api_key=EXAMPLE_API_KEY --credential endpoint=EXAMPLE_ENDPOINT --test snapshots.
$ docker images --filter label=example.snapshot=1 -q | wc -l
0
```

## Prepared images

A prepared image is an Example Cloud image built with `POST /images`: Example Cloud pulls the
public OCI image at the digest the caller gives and applies the environment, directory and user
that the caller resolved, never reading them from the image. Discovery claims `custom_images`
`{source: oci, prepared: true}` and states `limits.image_context_bytes`. A `create` that names
`{"provider_artifact": "<id>"}` starts a machine from the image, at any size. Example Cloud does not
charge for images, so the template lists no `image.cost`. Prepared images carry the tag
`sps.kind=prepared`, which keeps them apart from snapshots.

Example Cloud runs `exec` through a small Python helper inside the machine, so the image the tester
prepares must contain `python3`. Name one, with a word from its `/etc/os-release`:

```console
$ export EXAMPLE_API_KEY=dev EXAMPLE_ENDPOINT=http://127.0.0.1:18080
$ uv run --group tools sandbox-provider-spec test example \
    --credential api_key=EXAMPLE_API_KEY --credential endpoint=EXAMPLE_ENDPOINT \
    --fixture oci_image=docker.io/library/python@sha256:70729b46c69b4f1e97c4822c1af3df53a1476cf5ddc6c087c0c10bc3a5678c2f \
    --fixture image_marker=Debian --test images.v1. --test custom_images.
```

## Run the tester

```console
$ export EXAMPLE_API_KEY=dev EXAMPLE_ENDPOINT=http://127.0.0.1:18080
$ uv run --group tools sandbox-provider-spec test example \
    --credential api_key=EXAMPLE_API_KEY --credential endpoint=EXAMPLE_ENDPOINT
```

A full run takes a few minutes: it moves a 1 GiB file, waits for a final cost and waits for a
60-second lifetime to end. Add `--quick` to skip those while you iterate. A provider with no
timer of its own sets `lifetime_enforced_by="router"` on its class, and the tester then skips the lifetime wait. A provider whose sandboxes must not take a command and a pause, resume or stop at the same time sets `ordered_sessions=True` on its class. A provider whose sandboxes report a memory total that is not the memory they can use sets `memory_totals_untrusted=True` on its class.

Or serve the adapter over the standard HTTP API and test it as a native provider. A served adapter
with several credential fields takes one token: `sps1.` and the unpadded base64url encoding of a
JSON object that maps each field to its value.

```console
$ uv run --group tools sandbox-provider-spec serve example --port 18431 &
$ export SPS_TOKEN=$(python3 -c 'import base64, json; print("sps1." + base64.urlsafe_b64encode(json.dumps({"api_key": "dev", "endpoint": "http://127.0.0.1:18080"}).encode()).decode().rstrip("="))')
$ uv run --group tools sandbox-provider-spec test http://127.0.0.1:18431 --credential token=SPS_TOKEN
```

## Offline tests

```console
$ uv run --locked pytest tests -q
```

They replay recorded Example Cloud responses and need no Docker daemon.
