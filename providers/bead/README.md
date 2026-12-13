# bead

The bead adapter runs Linux microVMs from the bead base image and reports their
list-price charges in USD. Bring a bead organization key with `compute:read`,
`compute:write` and `billing:read`. See the [bead documentation](https://docs.bead.run).

## Run the conformance tester

Set `BEAD_API_KEY` from your local key file. From this directory, run:

```sh
uv run --group tools sandbox-provider-spec test bead --credential api_key=BEAD_API_KEY
```

The tester starts billable sandboxes. The advertised final cost window is 48 hours.

## Command deadlines

At the deadline, the adapter terminates the command's session and returns its
partial output. A descendant that starts a new session with `setsid` can
continue running until it exits or the sandbox ends.
