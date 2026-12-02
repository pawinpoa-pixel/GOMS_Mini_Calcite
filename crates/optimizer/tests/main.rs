//! All integration tests of this crate, as one test binary (one link of Arrow instead of
//! one per file). `autotests = false` is set, so add every new test file as a module here.
//! Snapshots of `foo.rs` are named `snapshots/integration__foo__*.snap`.

mod rules;
mod tpch_optimized;
mod volcano;
