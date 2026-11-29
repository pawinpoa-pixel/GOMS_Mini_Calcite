//! All integration tests of this crate, built as one test binary.
//!
//! Cargo would otherwise link every file in `tests/` into its own executable, each with a
//! full copy of Arrow and the other dependencies. That makes `target/` much larger and
//! every build link many more binaries. `autotests = false` in `Cargo.toml` turns that off,
//! so **a new test file must be added as a module below**, or it is never compiled.
//!
//! insta names snapshot files after the module path, so the snapshots of `foo.rs` are
//! `snapshots/integration__foo__*.snap`.

mod naive_plans;
mod rules;
mod tpch_optimized;
