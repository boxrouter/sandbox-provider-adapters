# BoxLite Cloud adapter

This adapter connects BoxRouter to BoxLite Cloud. Discovery keeps the class unready while
settlement and router-enforced expiry are verified.

## CPU and memory

With no resource request, the adapter uses 1 vCPU and 2048 MiB. For an explicit request,
it matches `cpu_min` and `memory_min_mib` independently. An omitted dimension takes the
low end of its range, as in the SPS matcher. For example, `{"cpu_min": 4, "memory_min_mib": 8192}`
requests 4 vCPUs and 8 GiB.

The adapter offers [Cloud sizes](https://docs.boxlite.ai/cloud/box-sizes) from 0.125 to
16 vCPUs and 128 to 32768 MiB. It rounds CPU floors up in steps of 0.125 vCPU.
For example, 1.001 vCPUs becomes 1.125 vCPUs, while 1.125 stays unchanged.
Memory requests use whole MiB.

Discovery describes [plan limits](https://docs.boxlite.ai/cloud/plans) through SPS
`needs.sizes` and `unmet_limits.sizes`. The API key's identity response does not confirm
these conditions. The caller supplies the conditions it has verified for the organization.

| Confirmed conditions | Maximum vCPUs | Maximum memory (MiB) |
| --- | ---: | ---: |
| None | 1 | 2048 |
| `above_payg_size` | 2 | 4096 |
| `above_payg_size` and `above_starter_size` | 16 | 32768 |

Cloud enforces the organization's current limits at creation. A per-Box plan denial returns
`quota_exceeded`. The adapter never retries with a smaller allocation.

## Lifecycle and cost

The adapter resolves the organization from the BoxLite Cloud API key and reuses Cloud's request
replay for create and start. It marks managed Boxes by name, with a digest of the create labels,
requested lifetime and original resource floors. Two CPU floors that round to the same size
still produce different names. The complete label map is stored in the Box because its name has a
128-character limit. The adapter uses that map to return and filter SPS labels across instances.

Create and replay return success only for a running Box with initialized metadata. The adapter
checks the current Box after start, including when the response is lost. If a metadata write
has an uncertain outcome, it checks the stored digest. Retry an unknown create outcome with
the same key and request. A missing Box returns `not_found` on lookup. The adapter never
deletes a Box on initialization failure because Cloud may have replayed an earlier success.

Commands, processes, file transfers, get and destroy check the exact native ID and managed
name format. The name marker helps prevent accidental access to other Boxes in the organization.
Anyone who can choose a native Box name can reproduce the format.

After the native Box lookup returns 404, destroy checks the ID-scoped usage record. This
distinguishes an archived Box from an unknown ID without issuing a DELETE to an unresolved name.

The adapter translates archived usage periods into SPS quantities and reports the last period's
end as `as_of`. When a live Box has no archived periods, its Cloud creation time marks the empty
record.

Discovery declares a 600-second settlement window. Each cost read checks the native Box
before reading `/usage`. A running or stopped Box remains `accruing`. After a native 404,
the adapter infers `final` when at least 600 seconds have elapsed since the latest archived
`end_at`. For example, a last period ending at 10:00:05 UTC qualifies at 10:10:05 UTC.
The adapter uses the usage response's HTTP `Date`, falling back to UTC on the adapter host
when that header is absent. Only Cloud periods contribute quantities. A missing Box with an
empty archive returns `unavailable` because there is no coverage timestamp.

This inference assumes the last visible period covers the end of billing. If a Box stopped
more than ten minutes before deletion, its old compute period may qualify while the last disk
period is still awaiting archival. The class stays unready until manual deletion and router
expiry tests establish that the reported final quantities remain stable. See
[issue #87](https://github.com/boxrouter/sandbox-provider-adapters/issues/87).

## Commands and files

Commands run through Cloud's asynchronous exec API. A supervisor inside the default image
keeps stdout and stderr separate and enforces the command timeout. Background processes keep
their status and recent output in the Box, so another adapter instance can resume from a cursor.

File operations transfer a single regular file through Cloud's tar endpoint. An upload stages
its contents beside the target and replaces the destination after all bytes arrive. Large
uploads use 16 MiB parts to stay within Cloud's per-request body limit.
An upload shorter or longer than declared returns `invalid_request` with outcome `unknown`.

## Checking incomplete initialization

With `BOXLITE_API_KEY` set locally, this read-only scan lists running Boxes with managed
names whose metadata could not be read or verified. It checks Boxes at least 15 minutes
old by default. The age filter uses Box creation time. A guest may also remove its own
metadata, so confirm ownership and delivery before considering cleanup.

```console
uv run --locked --project providers/boxlite python providers/boxlite/scripts/check_metadata.py
```

## Verification

From the repository root, run the offline tests and hosting checks.

```console
uv run --locked --project providers/boxlite pytest providers/boxlite/tests -q
uv run --locked python scripts/check_code.py boxlite
```

The probe reads `BOXLITE_API_KEY` locally. The `check` case only queries production configuration
and identity. The other cases create and remove temporary 2 vCPU / 4 GiB Boxes on that account.

```console
python3 providers/boxlite/scripts/probe_cloud.py --case check
python3 providers/boxlite/scripts/probe_cloud.py --case short
python3 providers/boxlite/scripts/probe_cloud.py --case long
```

The short case first polls usage after stopping its Box. The long case polls while the Box is
running. Both sample stopped and deleted usage by the original Box ID.

`latest_period_end` is null until the probe sees an archived period.
