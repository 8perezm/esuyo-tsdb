# Contributing

Thank you for helping. Contributions of every kind are welcome: bug reports,
ideas, documentation, examples and code.

## Report a problem or suggest something

Open a [GitHub issue](https://github.com/8perezm/esuyo-tsdb/issues). For a problem, include:

- what you did, as SQL or commands someone else can run
- what you expected, and what happened, with the full error message
- the version (`SELECT version();`) and your Linux distribution

Report security problems privately, as described in [SECURITY.md](SECURITY.md).

## Change the code

For a large change, open an issue first so we can agree on the approach before
you spend time on it.

The project builds on Linux. `rust-toolchain.toml` selects the Rust version.

```sh
cargo build
cargo test --all-features --no-fail-fast
cargo clippy --all-features --all-targets -- -D warnings
cargo fmt --check
```

Please add a test that fails without your change, and update the documentation
when behaviour changes.

## Change the documentation

The website is in `services/website/`.
[services/website/AUTHORING.md](services/website/AUTHORING.md) describes how
pages are written and how their examples are tested.

```sh
cd services/website
npm install
npm run dev
```

## License

By contributing, you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE).
