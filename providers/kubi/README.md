<!-- SPDX-FileCopyrightText: Kubi -->
<!-- SPDX-License-Identifier: PolyForm-Shield-1.0.0 -->

# Kubi: an SPS 1.1 provider adapter

[Kubi](https://trykubi.com) rents always-on Linux desktops ("screens") that AI agents use through an API. This
adapter makes a **disposable** Kubi screen an SPS sandbox: a Linux desktop (Debian 13, 4 vCPU, 8 GiB, 50 GB) in
its own VM (`kernel: dedicated`), in France (`kubi:eu-1`). It calls only Kubi's public API at `api.trykubi.com`.

## What maps to what

| SPS | Kubi |
| --- | --- |
| `create` | `POST /v1/screens` (disposable, `ends_in_s` = `lifetime_seconds`, the consumer's `Idempotency-Key`), then the create operation until it runs |
| `get`, `list`, `destroy` | `GET /v1/screens/{id}`, `GET /v1/screens?kind=disposable&label=`, `DELETE` (a refusal stays a `conflict`) |
| `run`, `process.*` | `POST /v1/screens/{id}/exec` with `argv` (no shell), long-polled; output read by byte offset |
| `files.read`, `files.write` | `GET`/`PUT /v1/screens/{id}/files`, streamed, up to 1 GiB |
| `files.list`, `mkdir`, `remove`, `exists` | exec, with links never followed |
| `pause`, `resume` (`keeps: files_only`) | `POST /v1/screens/{id}/stop`, `/start`: the disk stays, processes end |
| `lifetime.extend`, `labels.update` | `PATCH /v1/screens/{id}` with `ends_at` or `labels` |
| `account.capacity` | `GET /v1/me`: screens against the cap, whether a create would start, templates as `stored_artifacts` |
| `cost` | `GET /v1/screens/{id}/spend`, one `machine` line per UTC hour, `reported`, `final` once deleted |

- The adapter only reads, lists and deletes screens named `sps-...`, the ones it made, so a key that also holds an
  account's own screens never lets a consumer touch them.
- The screen's name carries digests of the `Idempotency-Key` and the request, so a replay with another body is `conflict`.
  A replay with the same body returns the first create's sandbox as it is now, and never deletes it.
- A create deletes its new screen only when Kubi refused it (a failed start, a refused env file), never after a
  rate limit or an unknown outcome: a resend with the same key finishes the create on the same screen.
- Create-time `env` goes into `/home/user/.config/sps/env.sh` (mode 0600), sourced before each command; the
  command's own `env` wins. The screen's name ends in `-e` when it has one, so all 32 labels are the caller's.
- States: `deleting` and `deleted` are `destroyed`, `stopping` and `stopped` are `paused`, `failed` is `stopped`,
  and every other state, `waiting` or one Kubi adds later, is `running`.
- Lifetimes run from 60 s to 30 days; Kubi deletes the screen at its end time, checked every 10 s. A create
  with no lifetime makes a screen with no end time, as Kubi's own API does.
- A paused (stopped) sandbox is deleted after 7 days stopped.
- Commands run as `user` in `/home/user`, with passwordless `sudo` (`root: sudo`).

## Limits to know

- One Kubi exec call takes 200 argv items of 4,000 characters and 50 env names of 4,000 characters. A command
  past that goes into a file in `/tmp` that a bash launcher reads, deletes and execs, so SPS's 32 KiB argument and
  64 KiB of env reach the program unchanged, at the cost of one more call.
- Kubi allows 10 calls a second per screen. The adapter reads a screen once to check it is its own, then a command
  is one exec call (two with `cwd`). A busy consumer can get `rate_limited` with `retry_after`.
- Env names are shell names; a create's or a command's env is at most 64 KiB.
- Kubi keeps the last 16 MiB of each stream of a command (1 MiB on a busy screen). A `run` whose output's start
  fell out of that is `provider_error` with outcome `unknown`: the command ran, so it is never rerun blindly.
- `run` takes its time limit in whole seconds, rounded up.

## Run the tester

The key needs `read`, `exec` and `power`. Disposable screens draw on the account's usage credit (USD 0.035 an
hour, 60 s steps).

```console
$ export KUBI_API_KEY=...
$ uv run --group tools sandbox-provider-spec test kubi --credential api_key=KUBI_API_KEY
```

## Not claimed (yet)

Kubi has these natively, outside this adapter: the desktop (screenshots, input, accessibility tree, live view),
templates and per-screen snapshots, and ports (3 per screen). They map to SPS's `desktop`, `snapshots` and
`previews` sections. `previews` needs a link that expires, which a Kubi port link does not yet do, so the adapter
has no preview operations. A request that names a `user` is `unsupported`: `user_selection` is not claimed.
