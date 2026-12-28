# AGENTS.md — nodus-recommender

Recommendation engine workspace (Rust **edition 2024**). Owns pgvector migrations, calculator, feeds, cache, and sync workers. Owns no rendering logic.

## Key Rules & Invariants

- **Warnings & CI**: `warnings = { level = "deny", priority = -1 }` in `Cargo.toml` and `RUSTFLAGS: -D warnings` in `.github/workflows/docker.yml`.
- **Rust 1.101 lint hygiene**: keep `#[cfg(test)] mod tests` at the **bottom** of source files (`clippy::items_after_test_module`).
- **Version tags only**: pin GitHub Actions and Docker base images to verified latest version tags (never commit hashes or `@sha256:` digests) with `Swatinem/rust-cache`.
- **Tests**: database integration tests (`tests/maintenance.rs` and DB-backed `nodus-feeds` tests) require `DATABASE_URL`; unit tests for `nodus-cache`, `nodus-calculator`, and pure `nodus-feeds` logic run standalone.

## Local Checks

```bash
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets -- -D warnings
cargo test -p nodus-cache -p nodus-calculator
```
