# run.cloud

An SPS Provider API 1.1 adapter for [run.cloud](https://run.cloud) sandboxes: Firecracker microVMs with a
40 GiB disk, root by default, and full outbound network. The adapter calls the run.cloud REST API
(`https://api.run.cloud/run-cloud/sandboxes` and `/run-cloud/images`, documented at
<https://docs.run.cloud/sandboxes>)
with the account's API key, and nothing else.

## How it maps

| SPS | run.cloud |
| --- | --- |
| `create` | `POST /run-cloud/sandboxes` with `Idempotency-Key`, then `GET` until `running`. The lifetime is `timeoutSeconds` with `onTimeout: "destroy"`; idle pausing is off. A digest of the request is the sandbox `name`, so a repeated key with another body is `conflict`. |
| labels, `list` | run.cloud tags, filtered server-side with `?tag=key:value`. Tags that start with `~sps.` are the adapter's own (the image's id, working directory, user and `HOME`) and are not labels. A label key cannot have a `~`, so every label is accepted, and run.cloud allows 64 tags, so the adapter's own never take one of a caller's 32. |
| `get`, `destroy` | `GET` and `DELETE /run-cloud/sandboxes/{id}` |
| `run`, `process.start`, `process.output` | `POST .../exec` of a small supervisor (see below) that starts the argv in its own session, writes its output and exit status under `/tmp/.sps/`, and returns bytes from given offsets. A long command or process therefore never holds one HTTP request open, and output need not be UTF-8. At a `run` timeout the supervisor kills the command's whole session. |
| `image.prepare` | `POST /run-cloud/images` with the public OCI image at the caller's digest. run.cloud pulls it and converts it into a microVM root filesystem, once per digest for the whole platform; the image is `preparing` until that build ends. Each prepare is a registration named from the idempotency key, and its metadata holds the labels, the caller's `env`, `workdir`, `user` and `home`, and a digest of the request, so a repeated key with another request is `conflict`. run.cloud reads none of the config from a registry. |
| `image.get`, `image.list`, `image.delete` | `GET /run-cloud/images/{id}`, `GET /run-cloud/images` (labels and pages applied in the adapter), and `DELETE /run-cloud/images/{id}`. A deleted image is `not_found`, and so is a create that names it; a sandbox started from it keeps running, and a retry of the create that made it still answers with it. Only a registration the adapter made is an image: `get` and `delete` of any other id are `not_found`. The adapter asks run.cloud (`X-Run-Cloud-Tombstone: 1`) to answer a repeated delete with 410 and what the registration held, so a repeat of the adapter's own delete succeeds. |
| `create` from `{"provider_artifact": "<id>"}` | boots the prepared image. The image's `env` (with `HOME` from `home`) is the sandbox's environment, and the caller's `env` wins. Its `workdir`, `user` and `HOME` are kept in the `~sps.workdir`, `~sps.user` and `~sps.home` tags: a command or process that names no directory runs there, and every command and process runs as that user. The supervisor gives the output files to the user, then drops to its uid, gid and supplementary groups from `/etc/group` (none when the user names a group) before it execs the argv. A uid with no `/etc/passwd` entry gets gid 0, an unknown name exits 126, and with no `HOME` named, `HOME` is the user's home from `/etc/passwd`. The entrypoint never runs, and the image binds no size. |
| `files.read`, `files.write` | `POST .../fs` in 512 KiB chunks; a write creates missing parent directories |
| `cost` | `GET .../cost`: run.cloud's billed record, the nanodollar amounts it reports to Stripe, per meter (`cpu`, `cpu_burst`, `memory`), as `reported` costs. It is `accruing` while the sandbox runs and `final` within 10 minutes of its end, and stays readable for 30 days. On a 404 from `/cost` the adapter falls back to `GET .../usage` (see Cost below). |

Prices are run.cloud's list prices: $0.00000246 per vCPU-second, charged on the larger of the
reservation and the CPU used, and $0.00000083175 per GiB-second of reserved memory. Paused time is
free.

Not claimed in this version: pause and resume, snapshots, previews (run.cloud tunnels), terminals,
secrets, a named user, stdin for processes, and prepared images from a Dockerfile or a private
registry. Each answers `unsupported`.

## Cost

`cost` reads `GET /run-cloud/sandboxes/{id}/cost`. Its amounts are the ones run.cloud invoices,
split per meter, so `source` is `reported`.

The adapter falls back to `GET .../usage` only when `/cost` answers 404, which an API host
without the route does. Its billed seconds come from the same run.cloud usage counter that the
invoice is metered from. The fallback reports `usage` quantities, not amounts:

- vCPU-seconds: the larger of the reservation times those seconds and the sandbox's CPU counter
- GiB-seconds: reserved memory times those seconds, plus any memory used above the reservation

At the list prices in discovery, these approximate the invoice. The exact amounts are the ones
`/cost` gives.

## What runs inside the sandbox

`run` and the process operations exec a supervisor with one interface (`guest.py`). The run.cloud
guest agent, which is in every sandbox, has one at `/run/runcloud/runcloud-supervise`, so any OCI
image runs, with or without a shell or `python3`. A sandbox whose guest agent predates it has no such
file (exit 127), and the adapter then execs `python3 -c SUPERVISOR`, which uses only the Python
standard library. With neither, `run` execs the argv directly in one call: the output is text, and a
`run` with a timeout over 90 seconds is refused before anything runs, because one request holds the
command. The process operations, and `run` as a non-root image user, answer `unsupported` there. The
adapter remembers which supervisor each sandbox has, for at most 10,000 sandboxes.

The supervisor writes only under `/tmp/.sps/`, reads `/proc` to find the processes of the session it
started, and signals only that session. It makes no network calls. Nothing outside the sandbox is
touched.

## Run the tester

```console
$ export RUNCLOUD_API_KEY=...            # an API key from the run.cloud dashboard
$ uv run --group tools sandbox-provider-spec test runcloud --credential api_key=RUNCLOUD_API_KEY
```

## Offline tests

```console
$ uv run --locked pytest tests -q
```

They answer the run.cloud routes from memory through `httpx.MockTransport`, and run the
supervisor script itself in a local Python process, in place of both supervisors.
