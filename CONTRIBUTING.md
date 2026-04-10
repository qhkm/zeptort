# Contributing to ZeptoRT

Thanks for your interest in contributing. ZeptoRT is an early-stage project maintained by a solo developer, so expectations are calibrated accordingly.

## Reporting Bugs

Open a GitHub issue with:
- What you expected to happen
- What actually happened
- Steps to reproduce (ideally a minimal test case)
- `cargo --version` and OS

## Submitting PRs

1. **Check first.** Open an issue or discussion before starting large changes. This avoids wasted effort if the change doesn't align with the project direction.
2. **Keep PRs focused.** One logical change per PR. Don't mix refactors with features.
3. **Tests required.** Every behavioral change needs a test. Run `cargo test --lib` (662+ tests) before submitting.
4. **No breaking API changes** without discussion first.

## Code Style

- Rust edition 2021, standard `rustfmt` defaults
- Modules use descriptive names, not abbreviations
- Tests colocated via `#[cfg(test)] mod tests` in each module
- Integration tests in `tests/` directory
- Prefer `?` operator over `.unwrap()` in non-test code

## Building

```bash
cargo build                    # default (no capsule, no shield)
cargo build --features capsule # with sandbox execution (requires zeptocapsule)
cargo build --features shield  # with content scanning (requires zeptoshield)
cargo test --lib               # unit tests
cargo test --tests             # integration tests
cargo test                     # everything
```

## Review Cadence

This is a solo-maintained project. PR reviews happen as time allows. If your PR sits for more than a week without feedback, a polite ping is welcome.

## License

By contributing, you agree that your contributions will be licensed under the Apache License 2.0.
