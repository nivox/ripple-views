# Documentation authority

The documents in root `docs/` are authoritative for the fresh implementation.
The previous implementation and its design are archived in `prototype/` as
reference; they do not define requirements for the rewrite unless explicitly
accepted into root `docs/`. Within the archive, `prototype/docs/` remains
authoritative over `prototype/specs/`. Consolidate accepted design decisions
into root `docs/` so the authoritative documentation stays current.

# Development environment

Use the development shell defined in `flake.nix` for commands that require
developer tools. Do not rely on globally installed Rust tools or install a
separate toolchain.

Run commands from the repository root through `nix develop --command`, for example:

```sh
nix develop --command cargo check
nix develop --command cargo test
nix develop --command cargo fmt --check
nix develop --command cargo clippy --all-targets -- -D warnings
```

For multiple commands, use `nix develop --command bash -c 'command1 && command2'`.
For interactive work, enter `nix develop` and run developer commands inside that
shell. Basic file inspection and editing do not require the development shell.

The shell provides Cargo, rustc, rustfmt, Clippy, rust-analyzer, pkg-config, a C/C++
compiler, and Rust library sources. Add any additional development dependencies
to `flake.nix` so the environment remains reproducible. Keep `flake.lock` under
version control, and update inputs only when needed for the task.
