# Simmr

Simmr is a desktop app, with a phone companion, that runs the coding agents you already have (Claude Code, Codex, OpenCode) on your computer and on your SSH hosts. It uses each agent's own sign-in and settings.

Status: early development. Nothing here is usable yet.

## Building

```sh
cargo build --workspace
cargo test --workspace
```

The Rust toolchain version is pinned in `rust-toolchain.toml`.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
