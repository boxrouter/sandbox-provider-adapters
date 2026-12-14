# Changelog

## 0.1.0

- Infer final usage after a native 404 and 600 seconds since the latest archived period ended.
- Require a running Box on create and replay, recover lost replies and report missing metadata.
- Check managed Box IDs before guest operations and align router lifetime and upload errors with SPS.
- Match CPU in 0.125 vCPU steps and memory in MiB, declare plan limits and preserve resource floors on retries.
- Add the BoxLite Cloud adapter package and the control-plane and usage mappings for development.
- Add command execution, cursor-based background process output and streaming file transfers.
- Use Box names for ownership, keep caller labels in the Box and look up usage for repeat destroy.
