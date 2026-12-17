# Local review quality gate

These commands are the **human quality bar** beyond GitHub Actions.
Run them before claiming a PR is ready when the change touches `src/`,
`Cargo.toml`, public APIs, or CI.

This file is the local checklist. GitHub Actions runs the stub commands on
Linux, macOS, and Windows, and the optional `corpus-ipc` job on Linux
only. See [`docs/ci.md`](docs/ci.md).

## MSRV pin rule

The manifest's `rust-version` (Rust **1.88.0**) must be at or below the
development toolchain (Rust **1.100.1**). Keep the development pin aligned
in `rust-toolchain.toml`, regular CI jobs, `Dockerfile`, `.devin/blueprint.yaml`,
and `.github/scripts/qualify-package.py`. Update the pins documented in
`README.md`, `AGENTS.md`, `docs/ci.md`, and this file alongside their
corresponding toolchain changes. Run the checklist below on the development pin.

When changing the minimum version, align the CI MSRV job and the archive
job's MSRV installation with the manifest. Verify locked checks and tests
on Linux, macOS, and Windows with default features, plus Linux with
`corpus-ipc`. The archive gate also builds the extracted package on the MSRV.

## When to run

- Before every push that changes `src/`, `Cargo.toml`, or CI
- After resolving merges with `main`
- Before requesting review or merge

## Backends

Default features are empty. That path uses the in-memory **stub** backend
and does **not** need `libzmq`.

The optional `corpus-ipc` feature (same as `--all-features` today) compiles
ZeroMQ via `zmq-sys` / `zeromq-src` (needs a C++ compiler). Install
`libzmq3-dev` on Debian/Ubuntu if you prefer a system library. The development
checks use **Rust 1.100.1**. crates.io `corpus-ipc` 0.2.1 declares Rust 1.85,
which this toolchain satisfies, so these commands do not need
`--ignore-rust-version`.

See README [Backends](README.md#backends) for the
feature → backend → config-key truth table (including env vars that are
no-ops under stub).

## Mandatory commands (stub, no ZMQ)

```bash
# Success is silent: exit 0 and no stdout means formatting is clean.
cargo fmt --check

cargo clippy --locked --all-targets -- -D warnings
cargo build --locked
cargo test --locked
```

## Optional `corpus-ipc` matrix (needs libzmq)

```bash
# Debian/Ubuntu
sudo apt-get install -y libzmq3-dev

cargo clippy --locked --all-targets --features corpus-ipc -- -D warnings
cargo test --locked --features corpus-ipc

# CI today uses --all-features (equivalent while corpus-ipc is the only feature)
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo build --locked --all-features
cargo test --locked --all-features
```

If a `--all-features` build fails because the C++ compiler cannot find a
standard-library header, set `CC=gcc CXX=g++` first (see `AGENTS.md`).

## Diff hygiene

```bash
git fetch origin main
git diff --stat origin/main...HEAD
```

Expect only intentional files. Do not commit local tooling dirs
(`.idea/`, `.kilo/`, `.mimocode/`, `.worktrees/`).

```bash
git ls-files .idea .kilo .mimocode .worktrees   # must print nothing
```

## Pass criteria

- All mandatory stub commands exit 0
- `cargo fmt --check` is silent (no output) with exit 0
- Clippy reports zero warnings under `-D warnings`
- Default (stub) tests pass without `libzmq`
- If you touched `corpus-ipc` / ZMQ code, the optional feature matrix
  also passes
- Diff contains only intentional files
