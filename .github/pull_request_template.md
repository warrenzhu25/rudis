## Summary

<!-- Briefly describe what this PR changes and why. Link any related issue (e.g. Closes #2). -->

## Verification

- [ ] `cargo fmt --check`
- [ ] `cargo clippy --all-targets -- -D warnings`
- [ ] `cargo test --lib` (and relevant integration/e2e or TCL tests)
- [ ] Any new `unsafe` block includes a `// SAFETY:` comment
- [ ] Docs updated if user-visible behavior, config, or Redis differences changed (`README.md`, `docs/differences.md`, etc.)
