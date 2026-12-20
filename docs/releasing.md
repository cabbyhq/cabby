# Releasing Cabby

A release is built on a Mac with `compat/scripts/release.sh` and published to two places:

- **[`cabbyhq/cabby-releases`](https://github.com/cabbyhq/cabby-releases)**, which holds only
  release artifacts including one archive per platform, two Debian packages and `SHA256SUMS`.
  The `CHANGELOG.md` section supplies the release notes. Update the install instructions in
  the repository's README by hand when they change.
- **`ghcr.io/cabbyhq/cabby`**, the multi-arch container image (`linux/amd64`, `linux/arm64`),
  tagged `<version>` and, for a final release, `latest`. The same image is also published as
  `ghcr.io/danig2k/cabby`, its earlier name, so existing deployments keep getting updates during
  0.7.x. Both names are listed in `IMAGES` in the script.

Every release builds the same artifacts:

| Artifact | Contents |
|---|---|
| `cabby-<version>-x86_64-unknown-linux-gnu.tar.gz` | Linux x86_64, glibc 2.28 or newer |
| `cabby-<version>-aarch64-unknown-linux-gnu.tar.gz` | Linux arm64, glibc 2.28 or newer |
| `cabby-<version>-aarch64-apple-darwin.tar.gz` | macOS, Apple silicon |
| `cabby-<version>-x86_64-apple-darwin.tar.gz` | macOS, Intel |
| `cabby_<version>_amd64.deb`, `cabby_<version>_arm64.deb` | Debian packages with a systemd service |
| `SHA256SUMS` | checksums for the four archives and two packages |
| `cabby.rb` | local formula for `cabbyhq/homebrew-tap`, updated separately |
| the image | `cabby` and `cabby-healthcheck` (Linux builds) on `gcr.io/distroless/cc-debian12:nonroot` |

Each archive holds exactly `cabby`, `LICENSE`, `THIRD_PARTY_LICENSES.md`, `README.md` and
`CHANGELOG.md` at its root, so `tar -xzf` leaves an executable `./cabby`. `LICENSE` is Cabby's
license followed by AnyCable's notice; `README.md` is [`dist/README.md`](../dist/README.md) with the
version filled in. Release builds use `-p cabby-server --no-default-features`, so they contain no
mruby (D-062), and no artifact contains `nats-server`.

## What you need

- An Apple silicon Mac with Xcode Command Line Tools, Ruby for the formula and Rosetta for
  running the Intel build. Install the cross targets with
  `mise exec -- rustup target add x86_64-apple-darwin x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu`.
  [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild) targets glibc 2.28 on Linux.
- [mise](https://mise.jdx.dev). The script runs its pinned tools through it and installs them on
  first use: zig 0.15.2, cargo-zigbuild 0.24.1, cargo-about 0.9.3 (with its `cli` feature) and
  cargo-deny 0.20.2. Rust and `protoc` come from `mise.toml`.
- Docker Desktop with the `desktop-linux` buildx builder and the containerd image store (for
  multi-platform images). The Debian tests install systemd from the Debian repositories.
- `CABBY_DEB_EMAIL` overrides the Debian `Maintainer` address. With `--publish`, the address
  must use the `cabbyhq.com` domain. Dry runs default to a placeholder.
- For publishing only: `gh` logged in with access to Actions runs in `cabbyhq/cabby`
  and write access to `cabbyhq/cabby-releases`, and
  `docker login ghcr.io` with a token that has `write:packages` for the `cabbyhq` organization
  and for `ghcr.io/danig2k/cabby`.

## Cutting a release

1. **Gates.** Every job in [CI](../.github/workflows/ci.yml) must pass on the pull request
   and on `main`. The Rust backend matrix runs the unit tests, conformance suite and NATS
   broker tests on native Linux amd64 (`ubuntu-latest`) and arm64 (`ubuntu-24.04-arm`).
   `--publish` requires a successful CI run for the release commit's latest push to `main`
   and checks that both Rust jobs ran and passed in that run. A skipped job blocks publication.
   Both Debian packages must also pass installation and verification in fresh containers
   on `linux/amd64` and `linux/arm64` before the script creates the draft.

   On an up-to-date `main`, run:

   ```sh
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets -- -D warnings
   cargo clippy -p cabby-server --all-targets -- -D warnings   # without mruby
   cargo test --workspace --lib --bins
   cargo test -p cabby-server --lib --bins --test cli_errors   # without mruby
   cargo test -p cabby-mruby-sys --tests
   cargo xtask check-inputs
   eval "$(compat/scripts/services.sh start)"
   cargo xtask test --backend rust
   compat/scripts/services.sh stop
   cargo build --release -p cabby-server --bin cabby
   (cd tests/e2e/graphql && npm ci --ignore-scripts && npm test)  # Node from .nvmrc
   (cd tests/e2e/pusher && npm ci --ignore-scripts && npm test)   # Node from .nvmrc
   compat/scripts/check-deps.sh
   ```

2. **Version and changelog.** Set `[workspace.package] version` in `Cargo.toml`, run
   `cargo update --workspace`, and replace the `Unreleased` heading with the version and
   date (for example, `## [0.2.0] - 2026-12-01`). The script requires a valid
   `YYYY-MM-DD` date for publication. For a final release, set `appVersion` in
   `deploy/helm/cabby/Chart.yaml` to the workspace version. A mismatch triggers a warning
   on `--dry-run` and blocks `--publish`. Pre-releases can keep the previous stable
   `appVersion`. Commit and merge.

3. **Dry run** (the default):

   ```sh
   compat/scripts/release.sh
   ```

   With no arguments or with `--dry-run`, the script warns and continues if it cannot
   verify CI, including when the commit has yet to reach `main` or GitHub is unavailable.
   It builds and checks the artifacts locally and publishes nothing. The artifacts land in
   `target/release-dist/<version>/`; look at the archives and `notes.md` (the release notes,
   which name the source commit).

4. **Publish** from `main`:

   ```sh
   compat/scripts/release.sh --publish
   ```

   Before it builds anything, it refuses to continue unless the changelog section is dated, the
   working tree is clean, `HEAD` is `origin/main` (after a `git fetch`), `gh` may push to
   `cabbyhq/cabby-releases`, and neither the release `v<version>` nor the `:<version>` image
   under either name exists yet. Then it runs the whole dry run, creates a **draft** release
   `v<version>` with the archives, Debian packages and `SHA256SUMS`, and pushes the image as `:<version>` only,
   under both names. `:latest` doesn't move yet.

5. **Review the draft** at https://github.com/cabbyhq/cabby-releases/releases (and try the
   `:<version>` image if you like), then **promote** it:

   ```sh
   compat/scripts/release.sh --promote
   ```

   It refuses unless the draft and the `:<version>` image under both names exist, points each
   name's `:latest` at its `:<version>` digest (`docker buildx imagetools create`), then
   publishes the release.

6. **Tag the source** at the commit you released:

   ```sh
   git tag -a "v$version" -m "Cabby $version" && git push origin "v$version"
   ```

7. **Update Homebrew** after promoting a final release. Use the `cabby.rb` generated by
   `--publish` for `Formula/cabby.rb` in `cabbyhq/homebrew-tap`. Check its four SHA-256 values
   against the published `SHA256SUMS` before submitting the tap update. Each run repacks the
   archives, so a dry run can have different checksums. The script leaves the tap untouched.

A pre-release (a version such as `0.2.0-rc.1`) uses the changelog section of its release, is
marked as a pre-release, and `--promote` leaves `latest` where it is. Debian uses `0.2.0~rc.1`
so the final version sorts later.

## Debian service

The package installs `cabby` and `cabby-healthcheck` under `/usr/bin`. Start the service with
`sudo systemctl enable --now cabby.service`. The loopback starter uses SQLite, HTTP broadcasts
and no RPC. Edit the root-owned conffile `/etc/cabby/cabby.toml` (0600) and restart the service
to apply changes. Systemd passes a read-only copy to the dynamic user with `LoadCredential`
and manages `/var/lib/cabby` (0700). Removal keeps the conffile, purge removes it, and both
preserve the database. See the [install steps](../dist/README.md#debian).

## Checking the formula locally

Use an isolated Homebrew prefix on Apple silicon with its own cache and `XDG_CONFIG_HOME`.
Copy the generated `cabby.rb` to `Library/Taps/cabbyhq/homebrew-tap/Formula/cabby.rb` in
that prefix. From the release output directory, with `brew` pointing at that installation,
run the following checks. Seeding the cache tests the local archive against the formula's
checksum before the release is available on GitHub.

```sh
export HOMEBREW_NO_AUTO_UPDATE=1
formula=cabbyhq/tap/cabby
brew trust --formula "$formula"
brew audit --formula --os=all --arch=all "$formula"
brew install --dry-run --formula "$formula"
archive="$(brew --cache --formula "$formula")"
mkdir -p "$(dirname "$archive")"
cp cabby-*-aarch64-apple-darwin.tar.gz "$archive"
brew install --formula "$formula"
brew test "$formula"
```

## What the script checks

- `compat/scripts/check-deps.sh`: every dependency has an allowed license, and no locked version
  has a security advisory (`deny.toml`).
- `compat/scripts/release-meta.sh`: `CHANGELOG.md` has a section for the version (and, for
  `--publish`, a dated one).
- Release builds strip symbols and remap the home directory, the Cargo registry and the
  checkout to `/builder`, `/cargo/registry/src` and `/build/cabby`. A byte scan rejects
  any `/Users/` or `/home/` path.
- `objdump -T` (in an Alpine container of the binary's platform) finds no glibc symbol newer
  than `GLIBC_2.28` in the Linux `cabby` and `cabby-healthcheck`.
- The expected output is `cabby <version> (AnyCable 1.6.23 compatible)`. The Linux binaries
  run in the image's base. `lipo` checks both Mac architectures. Dry runs warn and skip the
  Intel version check when Rosetta is unavailable; `--publish` requires Rosetta so the Intel
  binary is always executed before upload.
- Every archive lists exactly the five files, owned by `root`, with `cabby` executable (bsdtar
  with `--no-mac-metadata --no-xattrs --format ustar` and `COPYFILE_DISABLE=1`), and
  `SHA256SUMS` verifies.
- A pinned Debian 12 image builds both packages with `dpkg-deb` using the commit timestamp
  for all entries. Each architecture gets a fresh Debian 12 container for installation,
  permission and conffile checks, `systemd-analyze verify`, startup, `cabby-healthcheck`,
  `dpkg -r` and `dpkg -P`. The container runs without systemd as PID 1, so the test prepares
  the state and credential directories and runs the unit's `ExecStart` as an unprivileged UID.
- The formula generator reads the four matching archive digests from `SHA256SUMS` and
  `ruby -c` checks the result.
- The image (native platform) prints the version, runs as `nonroot`, turns `healthy` within
  30 s, and, configured as in [`docs/deploy-kamal.md`](deploy-kamal.md), answers an authorized
  `POST /_broadcast` with 201 on port 8090 and 404 on port 8080. With a new named volume at
  `/var/lib/cabby` and `--broker=sqlite --sqlite_path=/var/lib/cabby/cabby.db`, it turns healthy
  and creates the database and its lock file, and the volume is owned by `nonroot` with mode
  0700. Then both platforms are built.

## When something goes wrong

- A failed dry run publishes nothing: fix the cause and run it again.
- `--publish` creates the draft before it pushes the image. If the push fails with no
  `:<version>` under either name, delete the draft
  (`gh release delete "v$version" --repo cabbyhq/cabby-releases --yes`) and run `--publish`
  again once the cause is fixed. If it left `:<version>` under one name only, keep the draft,
  copy the image to the other name
  (`docker buildx imagetools create -t <missing>:<version> <pushed>:<version>`, which keeps the
  digests identical), then promote. If the push succeeded but something after it failed, the
  existing `:<version>` images make `--publish` refuse: promote the draft, or delete the draft
  and both image tags before trying again.
- `--promote` moves both `:latest` tags before it publishes the draft, so a run that fails
  part-way can simply be run again.
- A published release is never changed. Fix forward with a new version.
