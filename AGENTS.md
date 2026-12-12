# Working in this repository

Simmr is a Rust workspace. It has no web server, container or database service, so tooling for those does not apply here.

## Commands

Run all three before you call a change finished:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

On Debian or Ubuntu, building the UI crates needs `pkg-config libfontconfig1-dev libxkbcommon-dev libxkbcommon-x11-dev libxcb1-dev` installed.

## Conventions

- Crates live in `crates/` and are named `simmr-*`. Shared dependency versions go in `[workspace.dependencies]` in the root `Cargo.toml`.
- Edition 2024. The toolchain is pinned in `rust-toolchain.toml`; do not change it as part of other work.
- Licenses: every dependency must be permissively licensed (MIT, Apache-2.0 including the LLVM exception, BSD, 0BSD, BSL-1.0, ISC, Zlib, Unicode). No GPL, LGPL or AGPL code or dependencies. `deny.toml` enforces this in CI. The only exceptions, each used unmodified:
  - per crate: CC0-1.0 for `notify` and `tiny-keccak`; MPL-2.0 for `option-ext`, `cbindgen` and `dwrote`;
  - OFL-1.1 for embedded font files, with their licence texts committed beside them;
  - to be added with the browser pane: the CEF runtime, loaded dynamically, downloaded on first use and shipped with its credits and an offer of source.

  A new exception needs the maintainer's approval, and the third-party notices name every exception.
- No `unsafe` unless the change is about FFI, and then with a `// SAFETY:` comment on each block.
- Library crates return typed errors with `thiserror`. Do not `unwrap` or `expect` outside tests, except on invariants explained in a comment.
- Public items get a doc comment that says what the item is for.
- Tests sit next to the code in a `tests` module, or in `tests/` for anything that crosses crate boundaries.
- Keep a change to what was asked. Do not reformat or rename unrelated code.
- Never read, log, store or forward credentials that belong to a coding agent (Claude Code, Codex, OpenCode). Simmr starts those programs and lets them authenticate themselves.
