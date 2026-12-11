# Working in this repository

Simmr is a Rust workspace. There is no PHP, web server, container or database service in this project, so tooling and instructions for those do not apply here.

## Commands

Run all three before you call a change finished:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Conventions

- Crates live in `crates/` and are named `simmr-*`. Shared dependency versions go in `[workspace.dependencies]` in the root `Cargo.toml`.
- Edition 2024. The toolchain is pinned in `rust-toolchain.toml`; do not change it as part of other work.
- Licenses: every dependency must be permissively licensed (MIT, Apache-2.0, BSD, ISC, Zlib, Unicode). No GPL, LGPL or AGPL code or dependencies. `deny.toml` enforces this in CI.
- No `unsafe` unless the change is about FFI, and then with a `// SAFETY:` comment on each block.
- Library crates return typed errors with `thiserror`. Do not `unwrap` or `expect` outside tests, except on invariants explained in a comment.
- Public items get a doc comment that says what the item is for.
- Tests sit next to the code in a `tests` module, or in `tests/` for anything that crosses crate boundaries.
- Keep a change to what was asked. Do not reformat or rename unrelated code.
- Never read, log, store or forward credentials that belong to a coding agent (Claude Code, Codex, OpenCode). Simmr starts those programs and lets them authenticate themselves.
