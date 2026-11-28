# Changelog

## 0.1.0

- First version: Kubi's disposable screens as SPS 1.1 sandboxes over Kubi's public API.
- Every required operation, and `cost` (`source: reported`, from Kubi's spend record, readable after the screen
  is deleted).
- Sections `pause_resume` (stop and start, `keeps: files_only`) and `processes` (cancel and reattach, no input).
- Operations `files.list`, `files.mkdir`, `files.remove`, `files.exists`, `labels.update` and `account.capacity`
  (with the account's templates as `stored_artifacts`).
- Tested with SPS 0.5.195.
