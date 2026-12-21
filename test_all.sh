#!/usr/bin/env bash
set -euo pipefail

echo "==> 1/8 cargo fmt --check"
cargo fmt --check

echo "==> 2/8 cargo clippy (default features = [])"
cargo clippy --all-targets -- -D warnings

echo "==> 3/8 cargo clippy (all features)"
cargo clippy --all-targets --all-features -- -D warnings

echo "==> 4/8 cargo clippy (strict library panic & print audit)"
cargo clippy --lib --all-features -- \
    -D warnings \
    -D clippy::unwrap_used \
    -D clippy::expect_used \
    -D clippy::panic \
    -D clippy::indexing_slicing \
    -D clippy::arithmetic_side_effects \
    -D clippy::print_stdout \
    -D clippy::print_stderr

echo "==> 5/8 cargo test (default features = [])"
cargo test

echo "==> 6/8 cargo test (--features postcard)"
cargo test --features postcard

echo "==> 7/8 cargo test (--features rkyv)"
cargo test --features rkyv

echo "==> 8/8 cargo test (--all-features) & cargo doc"
cargo test --all-features
cargo doc --no-deps --all-features

echo "All checks and tests passed!"
