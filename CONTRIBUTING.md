# Contributing to floe

Thanks for looking. The project is pre-release, so small, focused changes go in fastest.

## Before you open a PR

Run the same commands CI runs:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --features floe/test-hooks -- -D warnings
cargo test --workspace --features floe/test-hooks
```

- Rust 1.95 (`rust-toolchain.toml`).
- New behavior comes with a test. Bug fixes come with a test that fails before the fix.
- Tests that need docker or AWS are `#[ignore]`. Say in the PR how you ran them.
- AWS tests must create only ephemeral resources and destroy them at the end, even on failure.

## Design changes

Anything that changes the table schema, the ledger, the commit path or the cost model needs a note in
`docs/design.md` in the same PR.

## Contribution terms

Contributions are accepted under the Apache-2.0 license of the project (inbound = outbound). No CLA
is required for now; this may change and would be announced before it applies.
