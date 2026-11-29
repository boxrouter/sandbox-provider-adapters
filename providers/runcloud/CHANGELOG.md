# Changelog

## 0.2.0

- States Provider API 1.2, with prepared images (`image.prepare`, `image.get`, `image.list`, `image.delete`) from a public OCI image at a digest, over run.cloud image registrations. A sandbox from one runs commands with the image's environment, working directory and user; on an image without `python3`, `run` execs the argv directly.
- `create` accepts every resource ask that discovery states: `long_running`, `outbound_traffic` within what the class offers, and `root` as a list. It also accepts `requirements.custom_images` that the class's variant meets.
- Only the states run.cloud ends a sandbox in (`destroying`, `destroyed`, `failed`, `deleted`) are `destroyed`; any other state, including `building_image`, is a sandbox that has not ended.

## 0.1.0

- First version: states Provider API 1.1, with the ten required operations and `cost` (`reported`: the billed record from `GET /run-cloud/sandboxes/{id}/cost`) over the run.cloud sandbox API.
