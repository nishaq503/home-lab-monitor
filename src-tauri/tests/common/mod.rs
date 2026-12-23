//! Shared parity harness: fixture/baseline paths, the capture runner, and
//! the diff runner. Port of the Python-era `tests/parity/` package
//! (issue #54); test-only, never shipped.

pub mod capture;
pub mod diff;

use std::path::{Path, PathBuf};

/// Recorded Basalt fixture directory — the bytes are the contract; never
/// rewritten (the stub serves them; the diff gate hashes them).
pub fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/parity/fixtures")
}

/// The committed baseline bundle — re-captured from the Rust binary at
/// #66 (engine-keyed tick contract); Python-era bytes before that.
pub fn baseline_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/parity/baseline")
}

/// Repo root: the capture runner drives the monitor with this cwd (the
/// Python era's `REPO_ROOT`).
pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}
