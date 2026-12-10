# BoxLite Cloud adapter

This adapter connects BoxRouter to BoxLite Cloud. Discovery keeps the class unready while
settlement and router-enforced expiry are verified.

The adapter resolves the organization from the BoxLite Cloud API key and reuses Cloud's request
replay for create and start. It marks managed Boxes by name, with a digest of the create labels
and requested lifetime. The complete label map is stored in the Box because its name has a
128-character limit. The adapter uses that map to return and filter SPS labels across instances.

After the native Box lookup returns 404, destroy checks the ID-scoped usage record. This
distinguishes an archived Box from an unknown ID without issuing a DELETE to an unresolved name.

The adapter translates archived usage periods into SPS quantities and reports the last period's
end as `as_of`. When a live Box has no archived periods, its Cloud creation time marks the empty
record.

Cloud `/usage` supplies usage periods. The proposed BoxRouter integration would compare the last
archived period end with the Box deletion time. For example, if both are 10:00:05 UTC, the
reported usage reaches the deletion time. Verifying that the comparison establishes archive
completeness for manual deletion and expiry remains part of integration testing.

SPS `cost` accepts the Box ID and an optional creation-time lookup hint. The adapter returns
`accruing` because the call carries no deletion time. Standard SPS cost acceptance requires a
`final` result, so discovery stays unready pending agreement with BoxRouter on settlement and
verification of router-enforced expiry.

Commands run through Cloud's asynchronous exec API. A supervisor inside the default image
keeps stdout and stderr separate and enforces the command timeout. Background processes keep
their status and recent output in the Box, so another adapter instance can resume from a cursor.

File operations transfer a single regular file through Cloud's tar endpoint. An upload stages
its contents beside the target and replaces the destination after all bytes arrive. Large
uploads use 16 MiB parts to stay within Cloud's per-request body limit.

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
