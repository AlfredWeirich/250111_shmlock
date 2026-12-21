# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.2] - 2026-12-21

### Added
- Lock-free 64-bit `generation: AtomicU64` publication counter in `ShmHeader` (occupying the existing 8-byte tail padding, keeping `HEADER_SIZE == 48`) with `generation()`, `read_bytes_if_changed`, `with_bytes_if_changed`, `read_if_changed` (`postcard`), and `with_rkyv_if_changed` / `read_rkyv_if_changed` (`rkyv`) on both `LockedSharedMemory` and `RWLockedSharedMemory`.
- `ShmError::Timeout { timeout: Duration }` variant for bounded lock acquisition failures.
- Timeout-bounded read and write methods on both `LockedSharedMemory` and `RWLockedSharedMemory`: `write_bytes_timeout`, `read_bytes_timeout`, `with_bytes_timeout`, `write_timeout`, `read_timeout` (`postcard`), and `write_rkyv_timeout`, `with_rkyv_timeout`, `read_rkyv_timeout` (`rkyv`).
- Feature-free `examples/raw_bytes.rs` example demonstrating `write_bytes`, zero-copy `with_bytes`, `read_bytes`, `BufferTooSmall`, and `Closed` with `default = []`.
- Unit tests covering exclusive and reader-writer timeouts, concurrent readers under timeout, `reader_count` rollback on `resource` timeout, `Duration::MAX`, and lock-free `generation` / `*_if_changed` fast paths.

### Changed
- Updated all examples, doc-examples, README Quick Start snippets, and multi-process integration tests to use `std::env::temp_dir()` instead of hardcoded `/tmp` paths.

## [0.3.1] - 2026-12-21

### Changed
- Changed default Cargo features from `default = ["postcard"]` to `default = []` so both serialization backends (`postcard` and `rkyv`) are opt-in and raw-byte / `Semaphore` users get minimal dependencies (`libc`, `thiserror`) out of the box.
- Added explicit `documentation = "https://docs.rs/shmlock"` metadata in `Cargo.toml`.

## [0.3.0] - 2026-12-21

### Added
- Explicit `#[cfg(not(unix))] compile_error!(...)` guard for clear diagnostics on unsupported non-Unix targets.
- Broadened `create`, `create_or_replace`, and `open` on `LockedSharedMemory` and `RWLockedSharedMemory` to accept `impl AsRef<Path>` (allowing `Path`, `PathBuf`, `&str`, and `String`).
- Unit tests `as_ref_path_accepts_pathbuf_and_path` and `closure_panic_releases_locks_cleanly` (verifying unwind safety of `SemaphoreGuard` and `RwReadGuard`).
- Multi-process integration test `multiprocess_locked_ipc_roundtrip_and_close` for `LockedSharedMemory`.
- Unit tests verifying `ShmError::Closed` on writes and `open()` after creator drop across raw bytes, `postcard`, and `rkyv` (`write_after_creator_drop_returns_closed_and_preserves_closed_state`, `postcard_write_after_creator_drop_returns_closed`, `rkyv_write_after_creator_drop_returns_closed`, `publish_slot_and_open_reject_closed_segment`).
- Unit test verifying extreme semaphore timeouts (`Duration::MAX`, `Duration::ZERO`) do not panic (`semaphore_extreme_timeouts_do_not_panic`).
- Multi-process integration test `multiprocess_writer_and_reader_stop_on_creator_close` ensuring concurrent peer writers and readers terminate cleanly when the creator drops the segment.
- Unit tests `canonical_path_variants_share_semaphores` and `create_or_replace_assigns_fresh_sem_id_without_split_brain` verifying symlinks, hard links, redundant paths, macOS `/tmp` vs `/private/tmp`, and split-brain-free replacement.
- Crate-level lint guard `#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing, clippy::print_stdout, clippy::print_stderr))]` to keep non-test library code panic-free and free of stdout/stderr output.

### Changed
- Bumped on-disk header format to `SHM_VERSION = 2` (`HEADER_SIZE = 48` bytes, 16-byte aligned) to store a unique 64-bit `sem_id` directly in `ShmHeader`; `open()` now reads `sem_id` from the header (supporting symlinks, hard links, relative paths, and container bind-mounts without path re-hashing), and `create_or_replace()` allocates a fresh `sem_id` while best-effort unlinking the replaced segment's orphaned semaphores.
- Raised minimum supported Rust version (MSRV) to **1.88** and migrated the crate to **Rust Edition 2024** (explicit `unsafe` blocks inside `unsafe fn` and `let`-chains).
- Removed custom `rustfmt.toml` (`max_width = 70`) and formatted the codebase with standard Edition 2024 `cargo fmt`.
- Removed all `eprintln!` calls from library `Drop` implementations (`SemaphoreGuard`, `Semaphore`, `MmapRegion`, `RwReadGuard`).
- Marked `ShmError` as `#[non_exhaustive]` so new error variants can be introduced in future releases without breaking downstream `match` expressions.
- Generalized `Semaphore::get_value` and the 31-byte `PSEMNAMLEN` check from `macos`/`linux`-only to `target_vendor = "apple"` vs. non-Apple Unix (enabling BSD/Android/iOS support) and added deterministic 251-byte semaphore name validation on Linux.
- Updated `# Errors` documentation on `open`, `write_bytes`, `write`, and `write_rkyv` to document `ShmError::Closed`, and clarified mode numbers in `ShmError::LockModeMismatch`.

### Fixed
- Eliminated path-hashing mismatches between creators and readers by storing `sem_id` in `ShmHeader`, and switched `create()` existence checks to `symlink_metadata`.
- Prevented writes on a closed shared memory segment from succeeding or overwriting `STATE_CLOSED` back to `STATE_READY`; `publish_slot` now enforces `STATE_CLOSED` as strictly terminal via `compare_exchange_weak`, and `open()` rejects already-closed segments with `ShmError::Closed`.
- Prevented potential runtime panics in `Semaphore::try_wait_for` and `RWLockedSharedMemory::try_lock_write_for` on large timeouts (e.g., `Duration::MAX`) by using `Instant::checked_add`, `saturating_duration_since`, and `saturating_mul`.
- Replaced unchecked slice indexing and arithmetic in non-test library paths (`validate_sem_name`, `RkyvSlotWriter::write`, `write_payload_bytes`, `write_postcard`, `compute_layout`, `slot_offset`, `inactive_slot_mut`) with panic-free equivalents (`strip_prefix`, `get_mut`, `checked_*`, `saturating_*`).
- Fixed stale crate name reference (`shared_memory` → `shmlock`) in `ShmError::InvalidHeader` documentation.

## [0.2.1] - 2026-12-20

### Added
- Added comprehensive English `README.md` with quick-start code examples (`postcard`, `rkyv`, raw bytes, standalone `Semaphore`), architecture and memory layout overview, walkthrough of all `examples/`, error reference, and link to the accompanying Medium article.
- Enabled `readme` and `repository` metadata fields in `Cargo.toml`.

## [0.2.0] - 2026-12-20

### Added
- Initial refactored release of `shmlock` under dual `MIT OR Apache-2.0` licensing.
- `LockedSharedMemory`: double-buffered POSIX shared memory with exclusive binary semaphore synchronization across threads and processes.
- `RWLockedSharedMemory`: double-buffered POSIX shared memory with writer-fair reader-writer locking (turnstile/resource/mutex protocol) allowing multiple concurrent readers without busy-polling or writer starvation.
- `Semaphore` and RAII `SemaphoreGuard`: safe wrapper around POSIX named semaphores with `EINTR` handling, `try_wait`, and cross-platform `try_wait_for` / `try_lock_for`.
- 32-byte, 16-byte-aligned atomic `ShmHeader` with two 16-byte-aligned double-buffered payload slots preserving the previous valid payload on failed writes (`ShmError::BufferTooSmall`).
- Atomic segment publication (`hard_link` for `create`, `rename` onto a fresh inode for `create_or_replace`) and deterministic 64-bit FNV-1a semaphore naming compatible with macOS's 31-byte `PSEMNAMLEN` limit.
- Payload APIs for raw bytes (`write_bytes`, `read_bytes`, `with_bytes`), `postcard` *(default feature)* (`write`, `read`), and `rkyv` *(optional feature)* (`write_rkyv`, zero-copy `with_rkyv`, `read_rkyv`).
- Common `ShmError` error enum and `PayloadFormat` format tracking with mode and format mismatch validation.
- Runnable examples (`shm_writer`, `shm_reader`, `rwshm_writer`, `rwshm_reader`, `rkyv_zero_copy`, `tst_sem`) and multi-process IPC integration tests (`tests/multiprocess_ipc.rs`).

[Unreleased]: https://github.com/AlfredWeirich/shmlock/compare/v0.3.2...HEAD
[0.3.2]: https://github.com/AlfredWeirich/shmlock/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/AlfredWeirich/shmlock/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/AlfredWeirich/shmlock/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/AlfredWeirich/shmlock/releases/tag/v0.2.1
[0.2.0]: https://github.com/AlfredWeirich/shmlock/releases/tag/v0.2.0
