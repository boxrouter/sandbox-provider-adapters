# Changelog

## 0.1.2

- Vendored SPS wheel 0.5.205 -> 0.10.17: the adapter now develops and tests against the release
  Cloud serves, verified against the release's SHA256SUMS; `uv.lock` follows.

## 0.1.1

- `create` no longer reads `secrets`, the request field SPS removed when write-only secrets on create were replaced by saved secrets selected with `secret_refs`. The check could only refuse a request that a current spec package never builds, and it crashed every create against SPS 0.10.

## 0.1.0

- First version: Kubi's disposable screens as SPS 1.1 sandboxes over Kubi's public API.
- Every required operation, and `cost` (`source: reported`, from Kubi's spend record, readable after the screen
  is deleted).
- Sections `pause_resume` (stop and start, `keeps: files_only`) and `processes` (cancel and reattach, no input).
- Operations `files.list`, `files.mkdir`, `files.remove`, `files.exists`, `labels.update` and `account.capacity`
  (with the account's templates as `stored_artifacts`).
- `destroy` reports `destroyed` only when Kubi accepted the delete or the screen is already ending.
- A replayed `create` returns its sandbox and never deletes it; a rate limit during a create keeps the screen.
- Only `deleting` and `deleted` are `destroyed`; `waiting` and states Kubi adds later are live.
- `create` refuses a knob or value its claims do not have, and meets `outbound_traffic` as discovery states it.
- A request that names a `user` is `unsupported`.
- The env marker is the screen's name, not a label, so all 32 labels are the caller's.
- argv items up to SPS's 32 KiB and 64 KiB of env reach the program, through a launcher file past Kubi's exec limits.
- Output whose start Kubi no longer keeps is `provider_error`, outcome `unknown`, not `too_large`.
- No preview operations while `previews` is not claimed.
- Tested with SPS 0.5.205.
