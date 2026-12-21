# Contributing

Thanks for helping! Issues labelled **good first issue** are a good place to start.

## Workflow

1. Open an issue first for anything bigger than a small fix, so we can agree on the approach.
2. Fork, create a branch, make the change with tests.
3. Make sure these pass locally — CI runs the same:
   ```sh
   cargo fmt --all --check
   cargo clippy --workspace --all-targets -- -D warnings
   cargo test --workspace
   ```
4. Add a line to `CHANGELOG.md` under *Unreleased*.
5. Open a pull request.

## Ground rules

- No `panic!`, `unwrap()` or `expect()` in library code paths that can fail at runtime;
  return `chainlite::Error`.
- Every public item has a `///` doc comment.
- Changes to the on-disk layout bump `FORMAT_VERSION` in `crates/chainlite/src/store/mod.rs`.
- Sync/reorg changes need a test in `crates/chainlite/tests/` using `MockChain`.

## Layout

```
crates/chainlite/       the library: builder, sync/, store/, query, rpc, mock
crates/chainlite-cli/   the `chainlite` command-line tool
```
