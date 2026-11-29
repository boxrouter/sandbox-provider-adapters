# Contributing

## How a provider goes live

1. **Apply.** Send the form at <https://boxrouter.ai/providers>. Say which option in step 2 you want. We reply by email.
2. **Choose who hosts it.** In the first two options, you run the tester on your own account until it passes. Custom images are required: BoxRouter runs its own standard image on every provider ([Custom images are required](https://boxrouter.ai/docs/providers/standard-image)).
   - **Host it yourself (preferred).** Serve SPS from your own server and [register its URL](#add-a-native-endpoint). This is the fastest to review, because there is no adapter code to read.
   - **Write an adapter and we host it.** If you cannot run a server, [add an adapter](#add-a-provider) to this repository. After we review and merge it, BoxRouter runs it.
   - **Ask us, if your API is public.** We write it for you. This usually takes longer, because we fit it in around other work.
3. **Register.** A pull request to this repository adds `providers/<provider_id>/`: your server's base URL or the adapter, and your brand files. You open it, or we do when we wrote the adapter. BoxRouter reviews it, including any code and its safety, then merges it.
4. **We sign up, you add credits.** An automatic release carries your registration to BoxRouter's service. BoxRouter signs up for its own company account with you and stores that account's key itself, the way it holds every provider's. You add credits to that account for the tests BoxRouter runs: send credit or promo codes to <support@boxrouter.ai>, never in a pull request, an issue or a commit. No credential of yours is ever asked for.
5. **Go live.** Going live is automatic once the tests pass on BoxRouter's account. The tester runs against it every 30 minutes. When the required operations pass, local acceptance runs and BoxRouter creates a price version from the prices your discovery reports. Then it turns your provider on for customers who connect their own account with you and pay you directly.

The [implement guide](https://boxrouter.ai/docs/providers/implement) takes a provider to a passing tester run; the rest of this page is step 3 in detail.

## Custom images

BoxRouter runs its own standard image on every provider, so custom images are required: every Linux
class prepares an image that BoxRouter brings (`image.prepare`, `image.get`, `image.list` and
`image.delete`) and starts sandboxes from it. [Custom Images Are Required](https://boxrouter.ai/docs/providers/standard-image) says why, what the
image needs, and how to test it before you apply. A provider whose sandboxes run only its own images
stays off, and the tester fails a provider that states the current minor without them
(`operation images differs`).

## Add a provider

This section is for an adapter that BoxRouter hosts. If you can run your own server, which we
prefer, [add a native endpoint](#add-a-native-endpoint) instead.

An adapter implements the [Sandbox Provider Spec](https://github.com/boxrouter/sandbox-provider-spec)
(SPS) operations over the provider's own API. Its manifest states the newest Provider API minor
version as `spec_version` (`"1.2"` today), and `checks.yml` refuses any other value.

That minor version requires `cost`: what each sandbox cost, from your own records. BoxRouter bills from it, so it
is what lets BoxRouter offer your provider to customers who pay with BoxRouter credits, as well as
to those who connect their own account with you. The least it takes is the quantities each sandbox
used (`source: usage`, no prices); see [Cost](https://github.com/boxrouter/sandbox-provider-spec/blob/main/docs/implement.md#cost).
It also requires prepared images on every Linux class ([Custom images](#custom-images)).
`checks.yml` checks that a stated static discovery offers both (`scripts/check_discovery.py`).

1. Copy `providers/example/` to `providers/<provider>/`. It is the working template, with its own
   README that shows how to run it. Rename the package and the provider id in `pyproject.toml`
   and `src/<package>/sps-provider.yaml`, and replace each Example Cloud call with your API's.
   The template is Apache-2.0; a provider folder here carries the repository's licence
   ([Licence Of Your Contribution](#licence-of-your-contribution)). In your copy, set
   `license = "LicenseRef-PolyForm-Shield-1.0.0"` in `pyproject.toml`, delete `LICENSE`, change
   each `SPDX-License-Identifier` line to `PolyForm-Shield-1.0.0`, and keep the copyright lines.
2. Complete the provider project: the `sps-provider.yaml` manifest, offline tests, `OWNERS`, brand
   files and `CHANGELOG.md`.
3. Run the SPS tester from `providers/<provider>/`, naming each credential field and the environment
   variable that holds it (as the template's README shows):
   `uv run --group tools sandbox-provider-spec test <provider> --credential <field>=<ENV_VAR>`.
   Then, from the repository root, run the code checks that `checks.yml` runs on your pull request:
   `uv run --locked python scripts/check_code.py <provider>`. These checks are BoxRouter's hosting
   rules for adapters we run in our own service; they are not part of the SPS standard, so the
   tester does not run them. [REVIEW.md](REVIEW.md) says what they refuse.
4. Open a pull request. Keep the change inside that provider's folder. Leave `.github/CODEOWNERS`
   alone: it is regenerated from your `OWNERS` file after the merge, so open provider pull requests
   do not conflict with each other.

A provider's `vendor/` wheel is the SPS release its adapter was last tested with, for local tester
runs only. The release never ships it: BoxRouter runs your adapter on the SPS release it deploys.
`providers/example/` carries the newest release (`scripts/refresh_example_spec.py` moves it to each new
release, daily), so a copy starts current; replace the wheel with the newest release when you next
update your adapter.

Never put a credential, or a credit or promo code, in a pull request, commit, source file, log or review text.

## Provider ids

A folder name, `provider_id` and entry-point name match `^[a-z0-9-]{2,32}$`, the SPS rule
(`docker-engine` is valid). Where Python needs an identifier, replace `-` with `_`: the package is
`sps_provider_docker_engine`, and BoxRouter's secret for the key is `BOXROUTER_PROVIDER_DOCKER_ENGINE_INTERNAL_<FIELD>`.

## Add a native endpoint

A provider that already runs its own SPS server, with `cost` and prepared images, registers it with a folder that has no
package:

```text
providers/<provider>/
├── endpoint.yaml    # provider_id, name, spec_version: "1.2", base_url
├── OWNERS
└── brand/           # optional
```

`base_url` is the HTTPS base of the server; discovery is `<base_url>/v1/discovery`. The host must
be a public DNS name that is not on a shared-hosting suffix (`policy/shared-hosting-suffixes.txt`),
and the URL has no trailing slash, query, fragment or user info. There is no `pyproject.toml`,
wheel, requirements file or `providers.lock` line: the release lists the folder in
`declarations.json` as `endpoint: {base_url}` with one secret `api_key` field, and BoxRouter calls
that URL with each workspace's own key. Run the SPS tester against the URL
(`sandbox-provider-spec test <url> --credential token=<ENV_VAR>`) before opening the pull request.
Contact addresses never go in this repository.

## Updates by the owning provider

An owning provider's update must:

1. Change only that provider's folder, raise its `version`, and add a line to its `CHANGELOG.md`.
2. Pass `checks.yml` and the provider's offline tests.
3. Pass `live.yml` on the final pull-request head SHA. It runs on BoxRouter's account from step 4 of [How a provider goes live](#how-a-provider-goes-live), after a maintainer adds the `live-test` label. This applies to an update by a provider that is already registered. A new provider has no BoxRouter account or live role before its registration merges, so its first live run happens after the merge.
4. Complete the agent review, then receive a maintainer merge.

## Licence Of Your Contribution

You keep the copyright in your contribution, and your own use of your adapter elsewhere is not
limited by this licence. The sign-off below stays. By submitting it you confirm that you have the
right to, and you license it to BoxRouter, Inc. under a perpetual, worldwide, non-exclusive,
royalty-free, irrevocable licence to use, modify, distribute and sublicense it. You also license it
to everyone under the PolyForm Shield License 1.0.0 as part of this repository (see
[LICENSE](LICENSE)). If your employer owns the work, the employer must be the contributor.

A provider that serves SPS from its own API registers only its base URL, as
[Add a native endpoint](#add-a-native-endpoint) describes, and contributes no code.

## Developer Certificate of Origin

Every commit carries a `Signed-off-by:` line; see <https://developercertificate.org/>.
