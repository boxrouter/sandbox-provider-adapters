# Sandbox provider adapters

> [!NOTE]
> **Sandbox providers are invited to contribute.** If you run a sandbox service, apply at <https://boxrouter.ai/providers> and choose how you integrate:
>
> 1. **Host it yourself (preferred).** Serve SPS from your own server and register its URL. This is the fastest to review, because there is no adapter code to read.
> 2. **Write an adapter and we host it.** If you cannot run a server, add an adapter to this repository. After we review and merge it, BoxRouter runs it.
> 3. **Ask us, if your API is public.** We write it for you. This usually takes longer, because we fit it in around other work.
>
> BoxRouter runs its own standard image on every provider, so custom images are required ([why, and what it needs](https://boxrouter.ai/docs/providers/standard-image)).
>
> [CONTRIBUTING.md](CONTRIBUTING.md) lists the steps from application to going live.

This repository holds contributed provider integrations for the [Sandbox Provider Spec](https://github.com/boxrouter/sandbox-provider-spec) (SPS). SPS defines the standard interface (the Provider API) and capability declarations for code execution sandboxes; this repository packages the provider implementations and releases them for tools and consumers that speak SPS.

Each provider has one folder under `providers/` in one of two forms:

- **An endpoint (preferred):** an `endpoint.yaml` file that points to an SPS HTTP server that the provider runs itself.
- **An adapter:** a Python package that implements the SPS operations over the provider's own API, which BoxRouter runs.

Every merge that changes a provider folder cuts a release containing the built Python wheels, the locked dependency requirements, and a combined `declarations.json` file for all providers.

To add or update a provider, read [CONTRIBUTING.md](CONTRIBUTING.md). Maintainers review pull requests against [REVIEW.md](REVIEW.md). Report a security vulnerability as [SECURITY.md](SECURITY.md) describes. The template adapter, [providers/example/](providers/example/), is under the Apache License 2.0 ([providers/example/LICENSE](providers/example/LICENSE)). The rest of the code is source-available under the PolyForm Shield License 1.0.0 ([LICENSE](LICENSE)), which is not an OSI-approved license: you may use, modify, and share it for any purpose except building a product that competes with BoxRouter. Releases published before this license keep the license that they carry, and provider brand files are the trademarks of their respective owners ([NOTICE](NOTICE)).

## Repository layout

```text
sandbox-provider-adapters/
├── README.md
├── CONTRIBUTING.md
├── REVIEW.md
├── SECURITY.md
├── LICENSE
├── NOTICE
├── policy/
│   ├── allowed-dependencies.yaml
│   └── shared-hosting-suffixes.txt
├── scripts/
│   ├── check_provider.py
│   ├── live_proxy.py
│   ├── refresh_example_spec.py
│   └── release.py
├── providers/
│   ├── example/               # the template adapter (Apache-2.0), over a fake provider API
│   └── <provider>/
│       ├── pyproject.toml
│       ├── uv.lock
│       ├── src/sps_provider_<provider>/   # includes sps-provider.yaml
│       ├── tests/
│       ├── brand/
│       ├── OWNERS
│       └── CHANGELOG.md
│   └── <endpoint-provider>/   # a provider's own server: endpoint.yaml, OWNERS, brand/ (no package)
└── .github/
    ├── CODEOWNERS
    └── workflows/
        ├── checks.yml
        ├── dco.yml
        ├── live.yml
        └── release.yml
```

Each provider folder is its own Python project with its own lock, not a uv workspace member. An endpoint folder (`endpoint.yaml`, no package) registers a server the provider runs itself.
