# Changelog

## 0.2.5

- Correction to 0.2.4's stated reason: there is no ~100 s request edge cut — production has no
  CloudFront edge, ALB idle timeout is 3600 s and requests demonstrably ran 189-211 s to their
  bounds. The create's start poll now ends at 240 s on its own merits: inside the ~300 s creation
  window, so a start that will not finish fails with `timeout` and deletes the sandbox before the
  armed deadline cancels the call and leaves it unsettled. Declared `create` `max_s` 720 s in
  `wire-budget.json` (prepare read + create + poll to the bound + trailing read + cleanup).
- Each run.cloud call now has a total deadline (`asyncio.timeout`); httpx's read timeout bounds
  each socket read, so a dribbling response could stretch one exchange past every bound before
  (observed: a `files.read` exchange at 211 s).

## 0.2.4

- A sandbox start that is not running in 80 s fails the create with `timeout` and deletes the
  sandbox, instead of polling for up to 660 s past the ~100 s request edge cut, which left the
  caller's operation unresolved. Measured native start time is about 5 s.

## 0.2.3

- Vendored SPS wheel 0.7.12 -> 0.10.17: the adapter now develops and tests against the release
  Cloud serves, verified against the release's SHA256SUMS; `uv.lock` follows. The 0.7.12 wheel
  still carried the create-time `secrets` field SPS removed in the 0.10 line, which is what hid
  the stale `request.secrets` check until live runs caught it.

## 0.2.2

- `files.write` gives the written file to the user commands run as. run.cloud's file writes land root-owned, and a sandbox whose image names a non-root user could read the file but not write it.

## 0.2.1

- `create` no longer reads `secrets`, the request field SPS removed when write-only secrets on create were replaced by saved secrets selected with `secret_refs`. The check could only refuse a request that a current spec package never builds, and it crashed every create against SPS 0.10.

## 0.2.0

- Prepared images (`image.prepare`, `image.get`, `image.list`, `image.delete`) from a public OCI image at a digest, over run.cloud image registrations. The adapter still states Provider API 1.1, the newest minor of SPS 0.7.12, which it vendors. A sandbox from one runs commands with the image's environment, working directory and user (with its supplementary groups, `HOME` from `/etc/passwd` when none is named, and output pipes that the user can open again, as under a container runtime).
- `run` and the process operations use the run.cloud guest agent's supervisor, so they work on any image; a sandbox with an older guest agent uses `python3`, and with neither, `run` execs the argv directly and refuses a timeout over 90 seconds.
- A sandbox from the ready-made image gets that image's default locale, `LANG=C.UTF-8`, unless the caller sets `LANG`: run.cloud's exec does not read `/etc/default/locale`.
- The adapter's own tags start with `~sps.`, which no label can, so every label is accepted.
- `create` from a failed image is `conflict`, and a retry of a create after its image is deleted answers with the first sandbox. `image.delete` of an id the adapter did not make is `not_found`; a repeat of its own delete succeeds. An image state run.cloud adds later is `preparing`.
- `create` accepts every resource ask that discovery states: `long_running`, `outbound_traffic` within what the class offers, and `root` as a list. It also accepts `requirements.custom_images` that the class's variant meets.
- Only the states run.cloud ends a sandbox in (`destroying`, `destroyed`, `failed`, `deleted`) are `destroyed`; any other state, including `building_image`, is a sandbox that has not ended.

## 0.1.0

- First version: states Provider API 1.1, with the ten required operations and `cost` (`reported`: the billed record from `GET /run-cloud/sandboxes/{id}/cost`) over the run.cloud sandbox API.
