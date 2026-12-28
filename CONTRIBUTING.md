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

## Where things are

- `crates/floe-cloudtrail`: CloudTrail parsing (`parse.rs`), Arrow schema (`schema.rs`), error types.
- `crates/floe`: the Lambda, and `floe backfill` (same binary). `backfill.rs` (discover and send existing objects), `handler.rs` (SQS batch, per-record failures), `key.rs` (S3 key
  decoding; digests and Insights files are skipped by path segment, never by substring), `process.rs`
  (claim, read, write, commit, complete), `reconcile.rs` (daily check for objects never notified), `sink.rs` (Iceberg table load/create, duplicate check, `fast_append`),
  `ledger.rs` (DynamoDB claim/complete), `metrics.rs` (counters as JSON log lines, optionally EMF).
- `deploy/terraform`: the whole AWS stack (bucket, notification, queues, ledger, Glue database, Lambda, IAM).
- `bench/`: synthetic CloudTrail generator and the benchmark runner (see `docs/benchmark.md`).
- `examples/queries.sql`: Athena queries.
- [`examples/grafana`](examples/grafana/README.md): detection rules, alerts and a dashboard on top of the table.

Design decisions and their reasons are in `docs/design.md`; compaction, which Athena runs once a day, is in `docs/compaction.md`.

## Commands

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --features floe/test-hooks -- -D warnings
cargo test --workspace --features floe/test-hooks   # E2E tests are #[ignore]d
bench/commit_growth.sh          # requests and duration per commit as the table grows (needs docker)
scripts/e2e-local.sh            # local E2E: needs docker compose up (see crates/floe/docker-compose.yml)
```

The `test-hooks` feature enables the fault-injection points the E2E tests use (`required-features` on
those test targets). Without it they are not built, so always pass it. CI runs the commands above on
every push and pull request.
