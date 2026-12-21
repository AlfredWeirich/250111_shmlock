#![warn(missing_docs)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::print_stdout,
        clippy::print_stderr
    )
)]
//! Double-buffered POSIX shared memory with inter-process synchronization.
//!
//! `shmlock` provides two synchronized shared-memory abstractions backed
//! by file-mapped `mmap` regions and POSIX named semaphores:
//!
//! - [`LockedSharedMemory`]: exclusive access (mutex-style) via a single
//!   semaphore. Best when reads and writes are roughly balanced or serialized.
//! - [`RWLockedSharedMemory`]: writer-fair reader-writer locking allowing
//!   multiple concurrent readers and exclusive writers across threads and
//!   processes without busy-polling.
//!
//! # Memory Layout
//!
//! Every backing file contains a 48-byte, 16-byte-aligned atomic header
//! followed by **two** 16-byte-aligned payload slots (double-buffering):
//!
//! ```text
//! Offset 0                       Offset 48                    Offset 48 + slot_stride
//! +------------------------------+----------------------------+----------------------------+
//! | ShmHeader (48 B, align 16)   | Payload Slot 0             | Payload Slot 1             |
//! |  - magic ("SHM1")            |  capacity bytes            |  capacity bytes            |
//! |  - version, lock_mode, state |  (padded to 16 B stride)   |  (padded to 16 B stride)   |
//! |  - active_slot, format       |                            |                            |
//! |  - reader_count              |                            |                            |
//! |  - slot_capacity, data_len   |                            |                            |
//! |  - sem_id, generation        |                            |                            |
//! +------------------------------+----------------------------+----------------------------+
//! ```
//!
//! Writers always serialize directly into the **inactive** slot and flip
//! `active_slot` only after serialization succeeds. As a result:
//! - Failed writes (such as [`ShmError::BufferTooSmall`]) leave the previously
//!   published message completely intact.
//! - Both slots are guaranteed to be 16-byte aligned, satisfying strict
//!   alignment requirements for zero-copy `rkyv` access.
//!
//! # Architecture & Safety Guarantees
//! - **Atomic Header**: Every mutable header field uses lock-free atomics
//!   (`AtomicU8`, `AtomicU32`, `AtomicU64`), avoiding Rust reference-aliasing
//!   UB across concurrent threads and processes.
//! - **Atomic Publication**: All POSIX semaphores are created *before* the
//!   fully initialized backing file is atomically linked (`hard_link`) or
//!   replaced (`rename`) at the target path, preventing startup `ENOENT` races
//!   for readers polling `open()`.
//! - **macOS & Container Compatibility**: Each segment stores a unique 64-bit
//!   `sem_id` directly in the internal `ShmHeader`, deriving short POSIX semaphore names
//!   (`/shm_<16-hex>_<suffix>`, 23 bytes) that stay safely under macOS's
//!   31-byte `PSEMNAMLEN` limit and work seamlessly across symlinks, hard links,
//!   relative paths, and container bind-mounts.
//! - **Crash Limitations**: Like all POSIX named-semaphore locks, an
//!   uncatchable `SIGKILL` delivered while a process holds a lock leaves that
//!   semaphore decremented. Creator `Drop` uses a bounded timeout before
//!   marking the segment closed so shutdown does not hang indefinitely; use
//!   [`LockedSharedMemory::create_or_replace`] or
//!   [`RWLockedSharedMemory::create_or_replace`] to recover after an abnormal
//!   termination.
//!
//! # Cargo Features
//! - **Default (`default = []`)**: raw byte access (`write_bytes`,
//!   `read_bytes`, `with_bytes`) and [`Semaphore`] with minimal dependencies
//!   (`libc`, `thiserror`).
//! - `postcard` *(optional)*: compact `serde`-based serialization directly
//!   into/from the mapped memory slice without intermediate heap allocations.
//! - `rkyv` *(optional)*: zero-copy deserialization
//!   (`LockedSharedMemory::with_rkyv`, `RWLockedSharedMemory::with_rkyv`) as
//!   well as owned read/write helpers.
//!
//! # Quick Start
//!
//! Using raw bytes (available with any feature combination):
//!
//! ```
//! use shmlock::RWLockedSharedMemory;
//!
//! let path = std::env::temp_dir().join(format!("rw_shm_doc_raw_{}", std::process::id()));
//! let writer = RWLockedSharedMemory::create_or_replace(&path, 128)?;
//! let reader = RWLockedSharedMemory::open(&path)?;
//!
//! writer.write_bytes(b"hello ipc")?;
//! assert_eq!(reader.read_bytes()?.as_deref(), Some(&b"hello ipc"[..]));
//! # Ok::<(), shmlock::ShmError>(())
//! ```
//!
//! Using `postcard` (requires the `postcard` feature):
//!
//! ```
//! # #[cfg(feature = "postcard")]
//! # fn main() -> Result<(), shmlock::ShmError> {
//! use shmlock::RWLockedSharedMemory;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize, Debug, PartialEq)]
//! struct Sample {
//!     seq: u32,
//!     label: String,
//! }
//!
//! let path = std::env::temp_dir().join(format!("rw_shm_doc_pc_{}", std::process::id()));
//! let writer = RWLockedSharedMemory::create_or_replace(&path, 256)?;
//! let reader = RWLockedSharedMemory::open(&path)?;
//!
//! let msg = Sample { seq: 1, label: "ok".into() };
//! writer.write(&msg)?;
//! assert_eq!(reader.read::<Sample>()?, Some(msg));
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "postcard"))]
//! # fn main() {}
//! ```

#[cfg(not(unix))]
compile_error!("shmlock only supports Unix/POSIX targets (e.g., Linux, macOS, BSD).");

use libc::{
    MAP_FAILED, MAP_SHARED, O_CREAT, O_EXCL, PROT_READ, PROT_WRITE, S_IRUSR, S_IWUSR, SEM_FAILED,
    c_int, c_uint, mmap, munmap, sem_close, sem_open, sem_post, sem_trywait, sem_unlink, sem_wait,
};
use std::{
    ffi::CString,
    fs::{OpenOptions, hard_link, remove_file, rename},
    io::{self, Read},
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    },
    path::{Path, PathBuf},
    ptr, slice,
    sync::atomic::{AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

#[cfg(feature = "postcard")]
use serde::{Deserialize, Serialize};

/// Magic bytes (`"SHM1"`) stored in every valid shared-memory header.
const SHM_MAGIC: u32 = 0x5348_4D31;
/// Wire-format version of [`ShmHeader`].
const SHM_VERSION: u8 = 2;

/// Lock mode tag for [`LockedSharedMemory`].
const MODE_LOCKED: u8 = 1;
/// Lock mode tag for [`RWLockedSharedMemory`].
const MODE_RW_LOCKED: u8 = 2;

/// Segment has been initialized, but no payload has been published yet.
const STATE_EMPTY: u8 = 0;
/// Segment contains a valid published payload in `active_slot`.
const STATE_READY: u8 = 1;
/// Creator has dropped and closed the segment; further reads, writes, and opens
/// return [`ShmError::Closed`].
const STATE_CLOSED: u8 = 2;

const FORMAT_NONE: u8 = 0;
const FORMAT_RAW: u8 = 1;
#[cfg(feature = "postcard")]
const FORMAT_POSTCARD: u8 = 2;
#[cfg(feature = "rkyv")]
const FORMAT_RKYV: u8 = 3;

/// Maximum time a creator waits in `Drop` for active peers to release locks
/// before unconditionally marking the segment closed.
const DROP_LOCK_TIMEOUT: Duration = Duration::from_millis(250);

/// Per-process monotonic counter used to generate collision-free temporary
/// filenames prior to atomic publication.
static TMP_NONCE: AtomicUsize = AtomicUsize::new(0);

/// Fixed-size, 16-byte-aligned atomic header stored at offset 0 of every shared
/// memory segment. Both payload slots start at 16-byte-aligned offsets to
/// guarantee alignment for `rkyv` zero-copy access.
#[repr(C, align(16))]
struct ShmHeader {
    magic: AtomicU32,
    version: AtomicU8,
    lock_mode: AtomicU8,
    state: AtomicU8,
    active_slot: AtomicU8,
    format: AtomicU8,
    _pad: [u8; 3],
    reader_count: AtomicU32,
    slot_capacity: AtomicU64,
    data_len: AtomicU64,
    sem_id: AtomicU64,
    generation: AtomicU64,
}

/// Size of the internal shared-memory header in bytes (48 bytes).
pub const HEADER_SIZE: usize = std::mem::size_of::<ShmHeader>();

const _: () = assert!(HEADER_SIZE == 48);
const _: () = assert!(std::mem::align_of::<ShmHeader>() == 16);

/// Payload serialization format recorded in the shared-memory header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadFormat {
    /// No payload written yet.
    None,
    /// Raw byte slice written via `write_bytes`.
    Raw,
    /// `postcard`-serialized payload.
    Postcard,
    /// `rkyv`-archived payload.
    Rkyv,
    /// Unrecognized format tag.
    Unknown(u8),
}

impl PayloadFormat {
    fn from_tag(tag: u8) -> Self {
        match tag {
            FORMAT_NONE => Self::None,
            FORMAT_RAW => Self::Raw,
            2 => Self::Postcard,
            3 => Self::Rkyv,
            other => Self::Unknown(other),
        }
    }
}

/// Common error type returned by all shared memory and semaphore operations
/// in `shmlock`.
///
/// Marked `#[non_exhaustive]` so additional variants may be introduced in
/// future releases without breaking downstream `match` expressions.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ShmError {
    /// An operating system or I/O error occurred.
    #[error("{context}: {source}")]
    Io {
        /// Context describing the failing operation.
        context: String,
        /// Underlying OS error.
        #[source]
        source: io::Error,
    },

    /// A semaphore name violated POSIX or platform naming rules.
    #[error("invalid semaphore name '{name}': {reason}")]
    InvalidSemaphoreName {
        /// Provided semaphore name.
        name: String,
        /// Explanation of why the name is invalid.
        reason: &'static str,
    },

    /// Requested payload capacity is zero or overflows address calculations.
    #[error("invalid shared memory capacity: {capacity} bytes")]
    InvalidCapacity {
        /// Requested payload capacity.
        capacity: usize,
    },

    /// The backing file is smaller than required by its header.
    #[error("shared memory file is too small ({actual} bytes, expected at least {required})")]
    FileTooSmall {
        /// Actual file size in bytes.
        actual: u64,
        /// Required mapping size in bytes.
        required: usize,
    },

    /// The file does not contain a valid `shmlock` header or version.
    #[error("invalid or incompatible shared memory header: {0}")]
    InvalidHeader(&'static str),

    /// Segment was created with a different synchronization primitive.
    #[error("lock mode mismatch: segment uses mode {actual}, attempted to open as mode {expected}")]
    LockModeMismatch {
        /// Lock mode requested by the caller (`1` = [`LockedSharedMemory`],
        /// `2` = [`RWLockedSharedMemory`]).
        expected: u8,
        /// Lock mode stored in the segment header (`1` = [`LockedSharedMemory`],
        /// `2` = [`RWLockedSharedMemory`]).
        actual: u8,
    },

    /// Segment contains data written with a different serialization format.
    #[error("payload format mismatch: expected {expected:?}, segment contains {actual:?}")]
    FormatMismatch {
        /// Format expected by the read call.
        expected: PayloadFormat,
        /// Format recorded by the last write call.
        actual: PayloadFormat,
    },

    /// Serialized payload exceeds the per-slot capacity of the segment.
    #[error("payload too large: needed at least {needed} bytes, capacity is {capacity} bytes")]
    BufferTooSmall {
        /// Required payload size in bytes (lower bound if serialization aborted early).
        needed: usize,
        /// Available payload capacity in bytes.
        capacity: usize,
    },

    /// Header contained an out-of-bounds payload length or slot index.
    #[error("corrupted payload metadata in header: length {length} (capacity {capacity})")]
    CorruptedLength {
        /// Length read from the header.
        length: usize,
        /// Available payload capacity in bytes.
        capacity: usize,
    },

    /// The creator has dropped and closed the shared memory segment.
    #[error("shared memory segment has been closed by its creator")]
    Closed,

    /// Timed out waiting to acquire a shared memory lock.
    #[error("timed out acquiring shared memory lock after {timeout:?}")]
    Timeout {
        /// Maximum duration waited before timing out.
        timeout: Duration,
    },

    /// Operation is not supported on the current operating system.
    #[error("unsupported on this platform: {0}")]
    UnsupportedPlatform(&'static str),

    /// Serialization or deserialization failed using `postcard`.
    #[cfg(feature = "postcard")]
    #[error("postcard error: {0}")]
    Postcard(#[from] postcard::Error),

    /// Serialization, validation, or deserialization failed using `rkyv`.
    #[cfg(feature = "rkyv")]
    #[error("rkyv error: {0}")]
    Rkyv(#[from] rkyv::rancor::Error),
}

fn last_os_err(context: impl Into<String>) -> ShmError {
    ShmError::Io {
        context: context.into(),
        source: io::Error::last_os_error(),
    }
}

/// Deterministic 64-bit FNV-1a hash used to derive short, macOS-safe POSIX
/// semaphore names (`<= 31` bytes, `PSEMNAMLEN`).
fn fnv1a_64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x00000100000001b3;
    let mut hash = OFFSET_BASIS;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

/// Resolves the canonical filesystem path for a shared-memory file that is
/// about to be created (its parent directory must already exist).
///
/// Storing the canonical path on the creator ensures `Drop` always removes the
/// exact backing file it created even if the process later changes its working
/// directory.
fn canonical_create_path(mmap_path: &Path) -> Result<PathBuf, ShmError> {
    let Some(file_name) = mmap_path.file_name() else {
        return Err(ShmError::Io {
            context: format!("invalid shared memory file path {}", mmap_path.display()),
            source: io::Error::from(io::ErrorKind::InvalidInput),
        });
    };
    let parent = match mmap_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let canonical_parent = std::fs::canonicalize(parent).map_err(|source| ShmError::Io {
        context: format!(
            "unable to canonicalize parent directory for {}",
            mmap_path.display()
        ),
        source,
    })?;
    Ok(canonical_parent.join(file_name))
}

/// Generates a unique 64-bit semaphore instance identifier by mixing the
/// canonical path, process ID, monotonic per-process nonce, and current time.
fn generate_sem_id(canonical_path: &Path) -> u64 {
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = fnv1a_64(canonical_path.as_os_str().as_bytes());
    let pid = u64::from(std::process::id());
    let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed) as u64;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);

    for word in [pid, nonce, nanos] {
        for b in word.to_le_bytes() {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(PRIME);
        }
    }
    hash
}

/// Builds a POSIX semaphore name guaranteed to be 23 bytes long (`<= 31` for macOS)
/// from a 64-bit semaphore instance ID stored in [`ShmHeader`].
fn format_sem_name(sem_id: u64, suffix: char) -> String {
    format!("/shm_{sem_id:016x}_{suffix}")
}

/// Best-effort read of `(lock_mode, sem_id)` from an existing v2 backing file
/// so `create_or_replace` can unlink orphaned semaphores left behind by a
/// crashed previous creator.
fn try_read_existing_sem_id(path: &Path) -> Option<(u8, u64)> {
    let mut file = OpenOptions::new().read(true).open(path).ok()?;
    let mut buf = [0u8; HEADER_SIZE];
    file.read_exact(&mut buf).ok()?;

    let magic = u32::from_ne_bytes(buf.get(0..4)?.try_into().ok()?);
    let version = *buf.get(4)?;
    let lock_mode = *buf.get(5)?;
    let sem_id = u64::from_ne_bytes(buf.get(32..40)?.try_into().ok()?);

    if magic == SHM_MAGIC && version == SHM_VERSION {
        Some((lock_mode, sem_id))
    } else {
        None
    }
}

/// Best-effort `sem_unlink` for orphaned semaphores of a replaced segment.
fn unlink_orphaned_semaphores(lock_mode: u8, sem_id: u64) {
    let suffixes: &[char] = match lock_mode {
        MODE_LOCKED => &['l'],
        MODE_RW_LOCKED => &['t', 'r', 'm'],
        _ => return,
    };
    for &suffix in suffixes {
        let name = format_sem_name(sem_id, suffix);
        if let Ok(cstr) = validate_sem_name(&name) {
            unsafe {
                let _ = sem_unlink(cstr.as_ptr());
            }
        }
    }
}

/// Validates POSIX named-semaphore naming constraints across Linux and macOS.
fn validate_sem_name(name: &str) -> Result<CString, ShmError> {
    let Some(rest) = name.strip_prefix('/') else {
        return Err(ShmError::InvalidSemaphoreName {
            name: name.to_string(),
            reason: "must start with '/'",
        });
    };
    if rest.is_empty() {
        return Err(ShmError::InvalidSemaphoreName {
            name: name.to_string(),
            reason: "must contain at least one character after '/'",
        });
    }
    if rest.contains('/') {
        return Err(ShmError::InvalidSemaphoreName {
            name: name.to_string(),
            reason: "must not contain additional '/' characters",
        });
    }
    #[cfg(target_vendor = "apple")]
    if name.len() > 31 {
        return Err(ShmError::InvalidSemaphoreName {
            name: name.to_string(),
            reason: "exceeds Apple 31-byte PSEMNAMLEN limit",
        });
    }
    #[cfg(target_os = "linux")]
    if name.len() > 251 {
        return Err(ShmError::InvalidSemaphoreName {
            name: name.to_string(),
            reason: "exceeds Linux 251-byte named semaphore limit",
        });
    }

    CString::new(name).map_err(|_| ShmError::InvalidSemaphoreName {
        name: name.to_string(),
        reason: "contains interior NUL byte",
    })
}

/// Computes `(slot_stride, total_file_size)` for a requested per-slot capacity.
fn compute_layout(capacity: usize) -> Result<(usize, usize), ShmError> {
    if capacity == 0 {
        return Err(ShmError::InvalidCapacity { capacity });
    }
    let rem = capacity % 16;
    let stride = if rem == 0 {
        capacity
    } else {
        capacity
            .checked_add(16usize.saturating_sub(rem))
            .ok_or(ShmError::InvalidCapacity { capacity })?
    };
    let two_slots = stride
        .checked_mul(2)
        .ok_or(ShmError::InvalidCapacity { capacity })?;
    let total = HEADER_SIZE
        .checked_add(two_slots)
        .ok_or(ShmError::InvalidCapacity { capacity })?;
    Ok((stride, total))
}

/// A named POSIX semaphore for inter-process synchronization.
///
/// Wraps `sem_open`, `sem_wait`, `sem_trywait`, `sem_post`, `sem_close`, and
/// `sem_unlink` with RAII cleanup. If created with [`Semaphore::create`] or
/// [`Semaphore::create_or_replace`], dropping the handle both closes it and
/// unlinks the kernel name. Handles opened via [`Semaphore::open`] only close
/// their descriptor on drop.
///
/// # Naming Rules
/// Names must begin with `'/'`, contain at least one character after `'/'`,
/// contain no additional `'/'` or NUL bytes, and (on macOS) be at most
/// 31 bytes long (`PSEMNAMLEN`).
pub struct Semaphore {
    id: *mut libc::sem_t,
    name: String,
    /// Cached NUL-terminated name so `Drop` never allocates or panics.
    name_cstr: CString,
    creator: bool,
}

// SAFETY: POSIX named semaphore handles (`sem_t*`) are thread-safe.
unsafe impl Send for Semaphore {}
unsafe impl Sync for Semaphore {}

/// RAII guard that releases a [`Semaphore`] via [`Semaphore::post`] on drop.
///
/// Returned by [`Semaphore::lock`] and [`Semaphore::try_lock_for`]. Ensures
/// the semaphore is always posted even when an operation returns early with
/// an error or unwinds on panic.
pub struct SemaphoreGuard<'a> {
    sem: &'a Semaphore,
}

impl Drop for SemaphoreGuard<'_> {
    fn drop(&mut self) {
        let _ = self.sem.post();
    }
}

impl Semaphore {
    /// Creates a new named semaphore exclusively (`O_CREAT | O_EXCL`).
    ///
    /// # Arguments
    /// * `name` - POSIX semaphore name (must start with `'/'`, no additional
    ///   `'/'`, and at most 31 bytes on macOS).
    /// * `initial_value` - Initial semaphore counter value.
    ///
    /// # Errors
    /// * [`ShmError::InvalidSemaphoreName`] if `name` violates POSIX/macOS rules.
    /// * [`ShmError::Io`] (typically `AlreadyExists`) if a semaphore with `name`
    ///   already exists. Use [`Semaphore::create_or_replace`] to clean up stale
    ///   semaphores after an abnormal termination.
    pub fn create(name: &str, initial_value: u32) -> Result<Self, ShmError> {
        Self::create_inner(name, initial_value, false)
    }

    /// Creates a new named semaphore, unlinking any pre-existing semaphore with
    /// the same name first.
    ///
    /// Intended for crash recovery when a previous creator terminated without
    /// running `Drop`. Do not call while another live creator owns `name`, as
    /// unlinking an active semaphore creates a split-brain between existing
    /// and newly opened peers.
    ///
    /// # Errors
    /// * [`ShmError::InvalidSemaphoreName`] if `name` violates POSIX/macOS rules.
    /// * [`ShmError::Io`] if `sem_open` fails.
    pub fn create_or_replace(name: &str, initial_value: u32) -> Result<Self, ShmError> {
        Self::create_inner(name, initial_value, true)
    }

    fn create_inner(name: &str, initial_value: u32, replace: bool) -> Result<Self, ShmError> {
        let name_cstr = validate_sem_name(name)?;

        if replace {
            unsafe {
                sem_unlink(name_cstr.as_ptr());
            }
        }

        let id = unsafe {
            sem_open(
                name_cstr.as_ptr(),
                O_CREAT | O_EXCL,
                (S_IRUSR | S_IWUSR) as c_int,
                initial_value as c_uint,
            )
        };

        if id == SEM_FAILED {
            return Err(last_os_err(format!("failed to create semaphore {name}")));
        }

        Ok(Self {
            id,
            name: name.to_string(),
            name_cstr,
            creator: true,
        })
    }

    /// Opens an existing named semaphore without creating or modifying it.
    ///
    /// # Errors
    /// * [`ShmError::InvalidSemaphoreName`] if `name` violates POSIX/macOS rules.
    /// * [`ShmError::Io`] (typically `NotFound` or `PermissionDenied`) if the
    ///   semaphore cannot be opened.
    pub fn open(name: &str) -> Result<Self, ShmError> {
        let name_cstr = validate_sem_name(name)?;
        let id = unsafe { sem_open(name_cstr.as_ptr(), 0) };

        if id == SEM_FAILED {
            return Err(last_os_err(format!("failed to open semaphore {name}")));
        }

        Ok(Self {
            id,
            name: name.to_string(),
            name_cstr,
            creator: false,
        })
    }

    /// Performs a blocking wait (decrement) operation on the semaphore,
    /// automatically retrying if interrupted by a signal (`EINTR`).
    ///
    /// # Errors
    /// * [`ShmError::Io`] if `sem_wait` fails with an OS error other than `EINTR`.
    pub fn wait(&self) -> Result<(), ShmError> {
        loop {
            if unsafe { sem_wait(self.id) } == 0 {
                return Ok(());
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            return Err(ShmError::Io {
                context: format!("failed to wait on semaphore {}", self.name),
                source: err,
            });
        }
    }

    /// Acquires the semaphore via [`Semaphore::wait`] and returns an RAII
    /// [`SemaphoreGuard`] that automatically calls [`Semaphore::post`] on drop.
    ///
    /// # Errors
    /// * [`ShmError::Io`] if waiting on the semaphore fails.
    pub fn lock(&self) -> Result<SemaphoreGuard<'_>, ShmError> {
        self.wait()?;
        Ok(SemaphoreGuard { sem: self })
    }

    /// Attempts to acquire the semaphore within `timeout`, returning an RAII
    /// [`SemaphoreGuard`] on success.
    ///
    /// Returns `Ok(Some(guard))` if acquired before `timeout` elapsed, or
    /// `Ok(None)` if the timeout expired.
    ///
    /// # Errors
    /// * [`ShmError::Io`] if the underlying non-blocking wait fails.
    pub fn try_lock_for(&self, timeout: Duration) -> Result<Option<SemaphoreGuard<'_>>, ShmError> {
        if self.try_wait_for(timeout)? {
            Ok(Some(SemaphoreGuard { sem: self }))
        } else {
            Ok(None)
        }
    }

    /// Attempts to decrement the semaphore within `timeout`.
    ///
    /// Uses exponentially backed-off [`Semaphore::try_wait`] polls (100 µs up
    /// to 2 ms) so the implementation works identically on macOS (which lacks
    /// `sem_timedwait`) and Linux.
    ///
    /// Returns `Ok(true)` if acquired or `Ok(false)` if `timeout` elapsed.
    ///
    /// # Errors
    /// * [`ShmError::Io`] if `sem_trywait` fails with an unexpected OS error.
    pub fn try_wait_for(&self, timeout: Duration) -> Result<bool, ShmError> {
        let Some(deadline) = Instant::now().checked_add(timeout) else {
            self.wait()?;
            return Ok(true);
        };
        let mut sleep_step = Duration::from_micros(100);
        loop {
            if self.try_wait()? {
                return Ok(true);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let remaining = deadline.saturating_duration_since(now);
            thread::sleep(sleep_step.min(remaining));
            sleep_step = sleep_step.saturating_mul(2).min(Duration::from_millis(2));
        }
    }

    /// Attempts a non-blocking wait (decrement) operation on the semaphore,
    /// automatically retrying on `EINTR`.
    ///
    /// Returns `Ok(true)` if acquired, `Ok(false)` if the semaphore value was zero.
    pub fn try_wait(&self) -> Result<bool, ShmError> {
        loop {
            if unsafe { sem_trywait(self.id) } == 0 {
                return Ok(true);
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EINTR) => continue,
                Some(libc::EAGAIN) => return Ok(false),
                _ => {
                    return Err(ShmError::Io {
                        context: format!("failed to try_wait on semaphore {}", self.name),
                        source: err,
                    });
                }
            }
        }
    }

    /// Performs a post (increment) operation on the semaphore.
    pub fn post(&self) -> Result<(), ShmError> {
        if unsafe { sem_post(self.id) } == -1 {
            return Err(last_os_err(format!(
                "failed to post semaphore {}",
                self.name
            )));
        }
        Ok(())
    }

    /// Retrieves the current value of the semaphore (non-Apple Unix platforms).
    ///
    /// Returns [`ShmError::UnsupportedPlatform`] on Apple platforms (macOS,
    /// iOS), where POSIX `sem_getvalue` is not implemented.
    #[cfg(all(unix, not(target_vendor = "apple")))]
    pub fn get_value(&self) -> Result<u32, ShmError> {
        let mut value: c_int = 0;
        if unsafe { libc::sem_getvalue(self.id, &mut value) } == -1 {
            return Err(last_os_err(format!(
                "failed to get value of semaphore {}",
                self.name
            )));
        }
        Ok(value.max(0) as u32)
    }

    /// Retrieves the current value of the semaphore (unsupported on Apple platforms).
    #[cfg(target_vendor = "apple")]
    pub fn get_value(&self) -> Result<u32, ShmError> {
        Err(ShmError::UnsupportedPlatform(
            "sem_getvalue is not supported on Apple platforms",
        ))
    }
}

impl Drop for Semaphore {
    fn drop(&mut self) {
        unsafe {
            let _ = sem_close(self.id);

            if self.creator {
                let _ = sem_unlink(self.name_cstr.as_ptr());
            }
        }
    }
}

/// Custom `rkyv` slice writer that serializes directly into an inactive
/// shared-memory payload slot without heap allocation.
///
/// Exposed in the public signature of [`LockedSharedMemory::write_rkyv`] and
/// [`RWLockedSharedMemory::write_rkyv`] so standard `#[derive(rkyv::Serialize)]`
/// types satisfy the trait bounds automatically while allowing exact
/// [`ShmError::BufferTooSmall`] reporting on overflow.
#[cfg(feature = "rkyv")]
#[derive(Debug)]
pub struct RkyvSlotWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
    overflow_needed: &'a std::cell::Cell<Option<usize>>,
}

#[cfg(feature = "rkyv")]
#[derive(Debug)]
struct RkyvSlotOverflow {
    needed: usize,
    capacity: usize,
}

#[cfg(feature = "rkyv")]
impl std::fmt::Display for RkyvSlotOverflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "rkyv payload needed at least {} bytes, slot capacity is {} bytes",
            self.needed, self.capacity
        )
    }
}

#[cfg(feature = "rkyv")]
impl std::error::Error for RkyvSlotOverflow {}

#[cfg(feature = "rkyv")]
impl rkyv::ser::Positional for RkyvSlotWriter<'_> {
    #[inline]
    fn pos(&self) -> usize {
        self.pos
    }
}

#[cfg(feature = "rkyv")]
impl<E: rkyv::rancor::Source> rkyv::ser::Writer<E> for RkyvSlotWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<(), E> {
        let Some(needed) = self.pos.checked_add(bytes.len()) else {
            self.overflow_needed.set(Some(usize::MAX));
            return Err(E::new(RkyvSlotOverflow {
                needed: usize::MAX,
                capacity: self.buf.len(),
            }));
        };
        let Some(dst) = self.buf.get_mut(self.pos..needed) else {
            self.overflow_needed.set(Some(needed));
            return Err(E::new(RkyvSlotOverflow {
                needed,
                capacity: self.buf.len(),
            }));
        };
        dst.copy_from_slice(bytes);
        self.pos = needed;
        Ok(())
    }
}

/// RAII wrapper around an `mmap`-backed double-buffered shared memory file.
struct MmapRegion {
    ptr: *mut u8,
    mapped_size: usize,
    slot_capacity: usize,
    slot_stride: usize,
    sem_id: u64,
    path: PathBuf,
    is_creator: bool,
}

// SAFETY: Header fields are all Atomic* types, and payload slot accesses are
// synchronized by the owning `LockedSharedMemory` or `RWLockedSharedMemory`.
unsafe impl Send for MmapRegion {}
unsafe impl Sync for MmapRegion {}

impl MmapRegion {
    /// Creates and atomically publishes a freshly initialized backing file.
    ///
    /// Expects the caller to have created the corresponding semaphores **first**
    /// so readers never observe a published file whose semaphores do not yet exist.
    fn create_published(
        canonical_path: &Path,
        capacity: usize,
        lock_mode: u8,
        sem_id: u64,
        replace: bool,
    ) -> Result<Self, ShmError> {
        let (slot_stride, total_size) = compute_layout(capacity)?;

        let pid = std::process::id();
        let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let mut tmp_os = canonical_path.as_os_str().to_os_string();
        tmp_os.push(format!(".tmp.{pid}.{nonce}"));
        let tmp_path = PathBuf::from(tmp_os);

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)
            .map_err(|source| ShmError::Io {
                context: format!(
                    "unable to create temporary shared memory file {}",
                    tmp_path.display()
                ),
                source,
            })?;

        if let Err(source) = file.set_len(total_size as u64) {
            let _ = remove_file(&tmp_path);
            return Err(ShmError::Io {
                context: format!("unable to set file size for {}", tmp_path.display()),
                source,
            });
        }

        let addr = unsafe {
            mmap(
                ptr::null_mut(),
                total_size,
                PROT_READ | PROT_WRITE,
                MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };

        if addr == MAP_FAILED {
            let err = last_os_err(format!("failed to map memory {}", tmp_path.display()));
            let _ = remove_file(&tmp_path);
            return Err(err);
        }

        // Initialize the atomic header before the file becomes visible at `mmap_path`.
        unsafe {
            ptr::write(
                addr.cast::<ShmHeader>(),
                ShmHeader {
                    magic: AtomicU32::new(SHM_MAGIC),
                    version: AtomicU8::new(SHM_VERSION),
                    lock_mode: AtomicU8::new(lock_mode),
                    state: AtomicU8::new(STATE_EMPTY),
                    active_slot: AtomicU8::new(0),
                    format: AtomicU8::new(FORMAT_NONE),
                    _pad: [0; 3],
                    reader_count: AtomicU32::new(0),
                    slot_capacity: AtomicU64::new(capacity as u64),
                    data_len: AtomicU64::new(0),
                    sem_id: AtomicU64::new(sem_id),
                    generation: AtomicU64::new(0),
                },
            );
        }

        // Atomically publish to `mmap_path`:
        // - `replace == false`: `hard_link` fails atomically with `AlreadyExists`
        //   without touching any existing file, then we unlink `tmp_path`.
        // - `replace == true`: `rename` atomically swaps in the new inode without
        //   truncating any old inode in place (preventing `SIGBUS` in old mappings).
        let publish_res = if replace {
            rename(&tmp_path, canonical_path)
        } else {
            let link_res = hard_link(&tmp_path, canonical_path);
            let _ = remove_file(&tmp_path);
            link_res
        };

        if let Err(source) = publish_res {
            unsafe {
                let _ = munmap(addr, total_size);
            }
            let _ = remove_file(&tmp_path);
            return Err(ShmError::Io {
                context: format!(
                    "unable to publish shared memory file {}",
                    canonical_path.display()
                ),
                source,
            });
        }

        Ok(Self {
            ptr: addr as *mut u8,
            mapped_size: total_size,
            slot_capacity: capacity,
            slot_stride,
            sem_id,
            path: canonical_path.to_path_buf(),
            is_creator: true,
        })
    }

    fn open(mmap_path: &Path, expected_mode: u8) -> Result<Self, ShmError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(mmap_path)
            .map_err(|source| ShmError::Io {
                context: format!("unable to open shared memory file {}", mmap_path.display()),
                source,
            })?;

        let actual_len = file
            .metadata()
            .map_err(|source| ShmError::Io {
                context: format!("unable to stat shared memory file {}", mmap_path.display()),
                source,
            })?
            .len();

        if actual_len <= HEADER_SIZE as u64 {
            return Err(ShmError::FileTooSmall {
                actual: actual_len,
                required: HEADER_SIZE.saturating_add(32),
            });
        }

        let mapped_size = usize::try_from(actual_len).map_err(|_| ShmError::InvalidCapacity {
            capacity: usize::MAX,
        })?;

        let addr = unsafe {
            mmap(
                ptr::null_mut(),
                mapped_size,
                PROT_READ | PROT_WRITE,
                MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };

        if addr == MAP_FAILED {
            return Err(last_os_err(format!(
                "failed to map memory {}",
                mmap_path.display()
            )));
        }

        // Wrap early with `is_creator: false` so `munmap` runs automatically on
        // any header validation error below.
        let mut region = Self {
            ptr: addr as *mut u8,
            mapped_size,
            slot_capacity: 0,
            slot_stride: 0,
            sem_id: 0,
            path: mmap_path.to_path_buf(),
            is_creator: false,
        };

        let hdr = region.header();
        if hdr.magic.load(Ordering::Acquire) != SHM_MAGIC {
            return Err(ShmError::InvalidHeader("magic mismatch"));
        }
        if hdr.version.load(Ordering::Acquire) != SHM_VERSION {
            return Err(ShmError::InvalidHeader("unsupported version"));
        }
        let actual_mode = hdr.lock_mode.load(Ordering::Acquire);
        if actual_mode != expected_mode {
            return Err(ShmError::LockModeMismatch {
                expected: expected_mode,
                actual: actual_mode,
            });
        }

        let cap_u64 = hdr.slot_capacity.load(Ordering::Acquire);
        let slot_capacity = usize::try_from(cap_u64)
            .map_err(|_| ShmError::InvalidHeader("slot_capacity overflows usize"))?;
        let (slot_stride, required_total) = compute_layout(slot_capacity)
            .map_err(|_| ShmError::InvalidHeader("invalid slot_capacity in header"))?;

        if mapped_size < required_total {
            return Err(ShmError::FileTooSmall {
                actual: actual_len,
                required: required_total,
            });
        }

        let sem_id = hdr.sem_id.load(Ordering::Acquire);
        region.ensure_open()?;

        region.slot_capacity = slot_capacity;
        region.slot_stride = slot_stride;
        region.sem_id = sem_id;
        Ok(region)
    }

    #[inline]
    fn capacity(&self) -> usize {
        self.slot_capacity
    }

    #[inline]
    fn sem_id(&self) -> u64 {
        self.sem_id
    }

    /// Lock-free load of the monotonically increasing publication generation.
    #[inline]
    fn generation(&self) -> u64 {
        self.header().generation.load(Ordering::Acquire)
    }

    /// Lock-free check whether the segment is still open and has a generation
    /// newer than `last_gen`.
    #[inline]
    fn has_change(&self, last_gen: u64) -> Result<bool, ShmError> {
        self.ensure_open()?;
        Ok(self.generation() != last_gen)
    }

    /// Safe shared reference to the atomic header (every mutable field is an `Atomic*`).
    #[inline]
    fn header(&self) -> &ShmHeader {
        unsafe { &*self.ptr.cast::<ShmHeader>() }
    }

    #[inline]
    fn slot_offset(&self, slot: u8) -> usize {
        HEADER_SIZE.saturating_add(usize::from(slot).saturating_mul(self.slot_stride))
    }

    /// Returns a mutable slice over the inactive slot for staging a new write.
    ///
    /// # Safety
    /// Caller must hold an exclusive write lock.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn inactive_slot_mut(&self) -> (u8, &mut [u8]) {
        let current = self.header().active_slot.load(Ordering::Acquire) & 1;
        let next = current ^ 1;
        let offset = self.slot_offset(next);
        let slice = unsafe { slice::from_raw_parts_mut(self.ptr.add(offset), self.slot_capacity) };
        (next, slice)
    }

    /// Returns `Err(ShmError::Closed)` if the segment has been closed by its creator.
    #[inline]
    fn ensure_open(&self) -> Result<(), ShmError> {
        match self.header().state.load(Ordering::Acquire) {
            STATE_EMPTY | STATE_READY => Ok(()),
            _ => Err(ShmError::Closed),
        }
    }

    /// Publishes a completed write into `slot` unless the segment has been closed.
    ///
    /// Uses a compare-exchange loop on `state` so `STATE_CLOSED` is strictly
    /// terminal and can never be overwritten back to `STATE_READY`, even if a
    /// creator timed out waiting for locks during `Drop`.
    fn publish_slot(&self, slot: u8, written: usize, format: u8) -> Result<(), ShmError> {
        let hdr = self.header();
        self.ensure_open()?;
        hdr.data_len.store(written as u64, Ordering::Release);
        hdr.format.store(format, Ordering::Release);
        hdr.active_slot.store(slot, Ordering::Release);

        let mut current = hdr.state.load(Ordering::Acquire);
        loop {
            match current {
                STATE_EMPTY | STATE_READY => {
                    match hdr.state.compare_exchange_weak(
                        current,
                        STATE_READY,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            hdr.generation.fetch_add(1, Ordering::Release);
                            return Ok(());
                        }
                        Err(actual) => current = actual,
                    }
                }
                _ => return Err(ShmError::Closed),
            }
        }
    }

    /// Returns the valid payload slice from the active slot.
    ///
    /// If `expected_format` is `Some(fmt)`, verifies that the recorded format matches.
    ///
    /// # Safety
    /// Caller must hold at least a shared read lock (or exclusive lock).
    unsafe fn read_payload_slice(
        &self,
        expected_format: Option<u8>,
    ) -> Result<Option<&[u8]>, ShmError> {
        let hdr = self.header();
        match hdr.state.load(Ordering::Acquire) {
            STATE_EMPTY => Ok(None),
            STATE_CLOSED => Err(ShmError::Closed),
            STATE_READY => {
                if let Some(exp) = expected_format {
                    let act = hdr.format.load(Ordering::Acquire);
                    if act != exp {
                        return Err(ShmError::FormatMismatch {
                            expected: PayloadFormat::from_tag(exp),
                            actual: PayloadFormat::from_tag(act),
                        });
                    }
                }

                let slot = hdr.active_slot.load(Ordering::Acquire);
                if slot > 1 {
                    return Err(ShmError::InvalidHeader("corrupted active_slot index"));
                }

                let len = usize::try_from(hdr.data_len.load(Ordering::Acquire)).map_err(|_| {
                    ShmError::CorruptedLength {
                        length: usize::MAX,
                        capacity: self.slot_capacity,
                    }
                })?;
                if len > self.slot_capacity {
                    return Err(ShmError::CorruptedLength {
                        length: len,
                        capacity: self.slot_capacity,
                    });
                }

                let offset = self.slot_offset(slot);
                Ok(Some(unsafe {
                    slice::from_raw_parts(self.ptr.add(offset), len)
                }))
            }
            _ => Err(ShmError::Closed),
        }
    }

    /// Writes raw bytes into the inactive slot and atomically flips `active_slot`.
    ///
    /// # Safety
    /// Caller must hold an exclusive write lock.
    unsafe fn write_payload_bytes(&self, bytes: &[u8]) -> Result<(), ShmError> {
        self.ensure_open()?;
        if bytes.len() > self.slot_capacity {
            return Err(ShmError::BufferTooSmall {
                needed: bytes.len(),
                capacity: self.slot_capacity,
            });
        }
        let (next_slot, payload) = unsafe { self.inactive_slot_mut() };
        let Some(dst) = payload.get_mut(..bytes.len()) else {
            return Err(ShmError::BufferTooSmall {
                needed: bytes.len(),
                capacity: self.slot_capacity,
            });
        };
        dst.copy_from_slice(bytes);
        self.publish_slot(next_slot, bytes.len(), FORMAT_RAW)
    }

    /// Serializes `data` with `postcard` into the inactive slot and flips `active_slot`
    /// only on success, preserving any previous message on failure.
    ///
    /// # Safety
    /// Caller must hold an exclusive write lock.
    #[cfg(feature = "postcard")]
    unsafe fn write_postcard<T: Serialize>(&self, data: &T) -> Result<(), ShmError> {
        self.ensure_open()?;
        let (next_slot, payload) = unsafe { self.inactive_slot_mut() };
        let written = match postcard::to_slice(data, payload) {
            Ok(slice) => slice.len(),
            Err(postcard::Error::SerializeBufferFull) => {
                return Err(ShmError::BufferTooSmall {
                    needed: self.slot_capacity.saturating_add(1),
                    capacity: self.slot_capacity,
                });
            }
            Err(e) => return Err(ShmError::Postcard(e)),
        };
        self.publish_slot(next_slot, written, FORMAT_POSTCARD)
    }

    /// Serializes `data` with `rkyv` into the inactive slot and flips `active_slot`
    /// only on success, preserving any previous message and mapping buffer overflows
    /// to [`ShmError::BufferTooSmall`].
    ///
    /// # Safety
    /// Caller must hold an exclusive write lock.
    #[cfg(feature = "rkyv")]
    unsafe fn write_rkyv_direct<T>(&self, data: &T) -> Result<(), ShmError>
    where
        T: for<'a, 'b> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    RkyvSlotWriter<'b>,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
    {
        use rkyv::ser::Positional as _;

        self.ensure_open()?;
        let (next_slot, payload) = unsafe { self.inactive_slot_mut() };
        let overflow_needed = std::cell::Cell::new(None);
        let writer = RkyvSlotWriter {
            buf: payload,
            pos: 0,
            overflow_needed: &overflow_needed,
        };

        match rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(data, writer) {
            Ok(done_writer) => {
                let written = done_writer.pos();
                self.publish_slot(next_slot, written, FORMAT_RKYV)
            }
            Err(err) => {
                if let Some(needed) = overflow_needed.get() {
                    Err(ShmError::BufferTooSmall {
                        needed,
                        capacity: self.slot_capacity,
                    })
                } else {
                    Err(ShmError::Rkyv(err))
                }
            }
        }
    }

    fn mark_closed(&self) {
        self.header().state.store(STATE_CLOSED, Ordering::Release);
    }
}

impl Drop for MmapRegion {
    fn drop(&mut self) {
        unsafe {
            let _ = munmap(self.ptr.cast(), self.mapped_size);
        }

        if self.is_creator {
            let _ = remove_file(&self.path);
        }
    }
}

/// A double-buffered shared memory segment protected by an exclusive POSIX
/// semaphore.
///
/// Every read and write acquires the same binary semaphore, providing simple
/// mutual exclusion across both threads and processes. When multiple concurrent
/// readers are expected, prefer [`RWLockedSharedMemory`].
///
/// Dropping the creator handle marks the segment as closed (causing subsequent
/// reads in other processes to return [`ShmError::Closed`]), unmaps the region,
/// removes the backing file, and unlinks the semaphore. Dropping a non-creator
/// handle only unmaps the local mapping and closes its semaphore descriptor.
pub struct LockedSharedMemory {
    region: MmapRegion,
    semaphore: Semaphore,
}

impl LockedSharedMemory {
    /// Creates a new shared memory segment with `capacity` usable payload bytes
    /// per double-buffer slot.
    ///
    /// The backing file is created with mode `0o600`, initialized before
    /// publication, and atomically linked at `mmap_path` only after its
    /// semaphore has been created.
    ///
    /// # Arguments
    /// * `mmap_path` - Filesystem path for the shared-memory backing file.
    /// * `capacity` - Maximum payload size in bytes per message (must be `> 0`).
    ///
    /// # Errors
    /// * [`ShmError::InvalidCapacity`] if `capacity == 0` or overflows layout math.
    /// * [`ShmError::Io`] (typically `AlreadyExists`) if `mmap_path` or its
    ///   semaphore already exists. Use [`LockedSharedMemory::create_or_replace`]
    ///   to recover from stale state after a crash.
    pub fn create(mmap_path: impl AsRef<Path>, capacity: usize) -> Result<Self, ShmError> {
        Self::create_inner(mmap_path.as_ref(), capacity, false)
    }

    /// Creates a new shared memory segment with `capacity` usable payload bytes,
    /// atomically replacing any stale file and unlinking any stale semaphore.
    ///
    /// Uses atomic `rename` onto a fresh inode rather than in-place truncation,
    /// avoiding `SIGBUS` in any lingering process that still maps the old file.
    ///
    /// # Errors
    /// * [`ShmError::InvalidCapacity`] if `capacity == 0` or overflows layout math.
    /// * [`ShmError::Io`] if file creation, `mmap`, or semaphore creation fails.
    pub fn create_or_replace(
        mmap_path: impl AsRef<Path>,
        capacity: usize,
    ) -> Result<Self, ShmError> {
        Self::create_inner(mmap_path.as_ref(), capacity, true)
    }

    fn create_inner(mmap_path: &Path, capacity: usize, replace: bool) -> Result<Self, ShmError> {
        // Validate capacity before touching OS resources.
        let _ = compute_layout(capacity)?;
        let canonical_path = canonical_create_path(mmap_path)?;

        if !replace && std::fs::symlink_metadata(&canonical_path).is_ok() {
            return Err(ShmError::Io {
                context: format!(
                    "shared memory file {} already exists",
                    canonical_path.display()
                ),
                source: io::Error::from(io::ErrorKind::AlreadyExists),
            });
        }

        let old_sem = if replace {
            try_read_existing_sem_id(&canonical_path)
        } else {
            None
        };

        // Create semaphore FIRST with a fresh unique `sem_id` so that as soon as
        // `mmap_path` appears on disk, `open()` reads `sem_id` from the header
        // and is guaranteed to find its semaphore without colliding with any
        // previous instance.
        let sem_id = generate_sem_id(&canonical_path);
        let sem_name = format_sem_name(sem_id, 'l');
        let semaphore = Semaphore::create_inner(&sem_name, 1, false)?;
        let region =
            MmapRegion::create_published(&canonical_path, capacity, MODE_LOCKED, sem_id, replace)?;

        if let Some((old_mode, old_id)) = old_sem
            && old_id != sem_id
        {
            unlink_orphaned_semaphores(old_mode, old_id);
        }

        Ok(Self { region, semaphore })
    }

    /// Opens an existing [`LockedSharedMemory`] segment, automatically reading
    /// its capacity from the backing file and validating its header.
    ///
    /// # Errors
    /// * [`ShmError::Io`] if the file or semaphore cannot be opened or mapped.
    /// * [`ShmError::FileTooSmall`] if the file is smaller than its header requires.
    /// * [`ShmError::InvalidHeader`] if magic bytes or protocol version do not match.
    /// * [`ShmError::LockModeMismatch`] if the file was created as
    ///   [`RWLockedSharedMemory`].
    /// * [`ShmError::Closed`] if the creator has already closed the segment.
    pub fn open(mmap_path: impl AsRef<Path>) -> Result<Self, ShmError> {
        let region = MmapRegion::open(mmap_path.as_ref(), MODE_LOCKED)?;
        let sem_name = format_sem_name(region.sem_id(), 'l');
        let semaphore = Semaphore::open(&sem_name)?;

        Ok(Self { region, semaphore })
    }

    /// Returns the maximum payload capacity in bytes per message.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.region.capacity()
    }

    fn lock_timeout(&self, timeout: Duration) -> Result<SemaphoreGuard<'_>, ShmError> {
        self.semaphore
            .try_lock_for(timeout)?
            .ok_or(ShmError::Timeout { timeout })
    }

    /// Writes raw bytes into the inactive payload slot and atomically publishes
    /// them as the active message.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if `bytes.len() > self.capacity()` (the
    ///   previously published message remains intact).
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn write_bytes(&self, bytes: &[u8]) -> Result<(), ShmError> {
        let _guard = self.semaphore.lock()?;
        unsafe { self.region.write_payload_bytes(bytes) }
    }

    /// Reads raw bytes from the active payload slot into a newly allocated
    /// `Vec<u8>`.
    ///
    /// Works regardless of which format (`raw`, `postcard`, or `rkyv`) was used
    /// to write the payload. For zero-copy inspection, prefer
    /// [`LockedSharedMemory::with_bytes`].
    ///
    /// # Returns
    /// * `Ok(Some(Vec<u8>))` with the latest published payload.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::CorruptedLength`] or [`ShmError::InvalidHeader`] if header
    ///   metadata is out of bounds.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn read_bytes(&self) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes(|bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice while
    /// holding the exclusive lock.
    ///
    /// Keep `f` short to avoid blocking other readers and writers.
    ///
    /// # Returns
    /// * `Ok(Some(R))` with the closure's return value when data is present.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> Result<Option<R>, ShmError> {
        let _guard = self.semaphore.lock()?;
        let opt = unsafe { self.region.read_payload_slice(None)? };
        Ok(opt.map(f))
    }

    /// Serializes `data` with `postcard` directly into the inactive slot
    /// without intermediate heap allocation and publishes it atomically.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the serialized payload exceeds
    ///   `self.capacity()` (the previously published message remains intact).
    /// * [`ShmError::Postcard`] for other serialization failures.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "postcard")]
    pub fn write<T: Serialize>(&self, data: &T) -> Result<(), ShmError> {
        let _guard = self.semaphore.lock()?;
        unsafe { self.region.write_postcard(data) }
    }

    /// Reads and deserializes the active payload from shared memory using
    /// `postcard`.
    ///
    /// # Returns
    /// * `Ok(Some(T))` with the deserialized value.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization into `T` fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "postcard")]
    pub fn read<T>(&self) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let value = postcard::from_bytes(slice)?;
        Ok(Some(value))
    }

    /// Serializes `data` with `rkyv` directly into the inactive 16-byte-aligned
    /// slot without intermediate heap allocation and publishes it atomically.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the archived representation exceeds
    ///   `self.capacity()` (the previously published message remains intact).
    /// * [`ShmError::Rkyv`] for other archiving errors.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn write_rkyv<T>(&self, data: &T) -> Result<(), ShmError>
    where
        T: for<'a, 'b> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    RkyvSlotWriter<'b>,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let _guard = self.semaphore.lock()?;
        unsafe { self.region.write_rkyv_direct(data) }
    }

    /// Validates and provides zero-copy access to the archived `rkyv` value
    /// directly in shared memory while holding the exclusive lock.
    ///
    /// # Returns
    /// * `Ok(Some(R))` with the closure's return value when data is present.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv<T, R>(&self, f: impl FnOnce(&T::Archived) -> R) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        Ok(Some(f(archived)))
    }

    /// Validates and deserializes an owned `T` from shared memory using `rkyv`.
    ///
    /// Use this when you need to keep `T` after releasing the lock; otherwise
    /// prefer [`LockedSharedMemory::with_rkyv`] for zero-copy access.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv<T>(&self) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        Ok(Some(value))
    }

    /// Writes raw bytes into the inactive payload slot, failing with
    /// [`ShmError::Timeout`] if the exclusive lock cannot be acquired within
    /// `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if `bytes.len() > self.capacity()` (the
    ///   previously published message remains intact).
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn write_bytes_timeout(&self, bytes: &[u8], timeout: Duration) -> Result<(), ShmError> {
        let _guard = self.lock_timeout(timeout)?;
        unsafe { self.region.write_payload_bytes(bytes) }
    }

    /// Reads raw bytes into a `Vec<u8>`, failing with [`ShmError::Timeout`] if
    /// the exclusive lock cannot be acquired within `timeout`.
    ///
    /// # Returns
    /// * `Ok(Some(Vec<u8>))` with the latest published payload.
    /// * `Ok(None)` if the lock was acquired and no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn read_bytes_timeout(&self, timeout: Duration) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes_timeout(timeout, |bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice while
    /// holding the exclusive lock, failing with [`ShmError::Timeout`] if the
    /// lock cannot be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn with_bytes_timeout<R>(
        &self,
        timeout: Duration,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, ShmError> {
        let _guard = self.lock_timeout(timeout)?;
        let opt = unsafe { self.region.read_payload_slice(None)? };
        Ok(opt.map(f))
    }

    /// Serializes `data` with `postcard` directly into the inactive slot,
    /// failing with [`ShmError::Timeout`] if the exclusive lock cannot be
    /// acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the serialized payload exceeds
    ///   `self.capacity()`.
    /// * [`ShmError::Postcard`] for other serialization failures.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "postcard")]
    pub fn write_timeout<T: Serialize>(&self, data: &T, timeout: Duration) -> Result<(), ShmError> {
        let _guard = self.lock_timeout(timeout)?;
        unsafe { self.region.write_postcard(data) }
    }

    /// Reads and deserializes the active payload using `postcard`, failing with
    /// [`ShmError::Timeout`] if the exclusive lock cannot be acquired within
    /// `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "postcard")]
    pub fn read_timeout<T>(&self, timeout: Duration) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        let _guard = self.lock_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let value = postcard::from_bytes(slice)?;
        Ok(Some(value))
    }

    /// Serializes `data` with `rkyv` directly into the inactive 16-byte-aligned
    /// slot, failing with [`ShmError::Timeout`] if the exclusive lock cannot be
    /// acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the archived payload exceeds
    ///   `self.capacity()`.
    /// * [`ShmError::Rkyv`] for other archiving errors.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn write_rkyv_timeout<T>(&self, data: &T, timeout: Duration) -> Result<(), ShmError>
    where
        T: for<'a, 'b> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    RkyvSlotWriter<'b>,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let _guard = self.lock_timeout(timeout)?;
        unsafe { self.region.write_rkyv_direct(data) }
    }

    /// Validates and provides zero-copy access to the archived `rkyv` value
    /// while holding the exclusive lock, failing with [`ShmError::Timeout`] if
    /// the lock cannot be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv_timeout<T, R>(
        &self,
        timeout: Duration,
        f: impl FnOnce(&T::Archived) -> R,
    ) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        let _guard = self.lock_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        Ok(Some(f(archived)))
    }

    /// Validates and deserializes an owned `T` using `rkyv`, failing with
    /// [`ShmError::Timeout`] if the exclusive lock cannot be acquired within
    /// `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the lock could not be acquired within `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv_timeout<T>(&self, timeout: Duration) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let _guard = self.lock_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        Ok(Some(value))
    }

    /// Returns the monotonically increasing publication generation counter
    /// without acquiring any semaphore lock.
    ///
    /// Starts at `0` when the segment is empty and increments by `1` on every
    /// successful write. Failed writes do not increment the counter.
    #[inline]
    pub fn generation(&self) -> u64 {
        self.region.generation()
    }

    /// Reads raw bytes into a `Vec<u8>` only if the segment's generation
    /// differs from `*last_gen`.
    ///
    /// Performs a lock-free check first: if no new write has occurred since
    /// `*last_gen`, returns `Ok(None)` without acquiring the semaphore. On a
    /// successful read, updates `*last_gen` to the generation of the read
    /// payload.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn read_bytes_if_changed(&self, last_gen: &mut u64) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes_if_changed(last_gen, |bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice only if
    /// the segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and skips locking when unchanged.
    /// Updates `*last_gen` only after `f` returns.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    pub fn with_bytes_if_changed<R>(
        &self,
        last_gen: &mut u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, ShmError> {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(None)? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let out = f(slice);
        *last_gen = current_gen;
        Ok(Some(out))
    }

    /// Reads and deserializes the active `postcard` payload only if the
    /// segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only if
    /// deserialization succeeds.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "postcard")]
    pub fn read_if_changed<T>(&self, last_gen: &mut u64) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let value = postcard::from_bytes(slice)?;
        *last_gen = current_gen;
        Ok(Some(value))
    }

    /// Provides validated zero-copy access to the archived `rkyv` payload only
    /// if the segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only after
    /// validation and `f` succeed.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv_if_changed<T, R>(
        &self,
        last_gen: &mut u64,
        f: impl FnOnce(&T::Archived) -> R,
    ) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        let out = f(archived);
        *last_gen = current_gen;
        Ok(Some(out))
    }

    /// Validates and deserializes an owned `T` via `rkyv` only if the segment's
    /// generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only if
    /// deserialization succeeds.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the semaphore fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv_if_changed<T>(&self, last_gen: &mut u64) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.semaphore.lock()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        *last_gen = current_gen;
        Ok(Some(value))
    }
}

impl Drop for LockedSharedMemory {
    fn drop(&mut self) {
        if self.region.is_creator {
            // Try bounded wait so active readers/writers finish cleanly,
            // without deadlocking forever if a peer died with SIGKILL.
            let _guard = self.semaphore.try_lock_for(DROP_LOCK_TIMEOUT).ok();
            self.region.mark_closed();
        }
    }
}

/// A double-buffered shared memory segment with writer-fair reader-writer
/// locking across threads and processes.
///
/// # Synchronization Protocol
/// Uses the classic no-starvation turnstile/resource/mutex protocol with three
/// POSIX semaphores and an atomic `reader_count` stored in the shared header:
/// - **Writers** acquire `turnstile` (blocking new readers from entering), then
///   acquire `resource` (waiting without busy-polling until all active readers
///   finish), write into the inactive slot, publish it, and release both locks.
/// - **Readers** pass through `turnstile` (lock + immediate unlock), acquire
///   `rc_mutex`, increment `reader_count`, and—only if they are the first active
///   reader—acquire `resource`. When the last active reader drops its guard, it
///   posts `resource`, waking any waiting writer immediately.
///
/// Because the internal RAII read/write guards always release their acquired
/// semaphores in `Drop`, panics or early errors inside closures cannot leak
/// locks.
pub struct RWLockedSharedMemory {
    region: MmapRegion,
    turnstile: Semaphore,
    resource: Semaphore,
    rc_mutex: Semaphore,
}

/// RAII guard for an exclusive writer lock on [`RWLockedSharedMemory`].
struct RwWriteGuard<'a> {
    _resource: SemaphoreGuard<'a>,
    _turnstile: SemaphoreGuard<'a>,
}

/// RAII guard for a shared reader lock on [`RWLockedSharedMemory`].
struct RwReadGuard<'a> {
    shm: &'a RWLockedSharedMemory,
}

impl Drop for RwReadGuard<'_> {
    fn drop(&mut self) {
        if let Ok(_rc_guard) = self.shm.rc_mutex.lock() {
            let hdr = self.shm.region.header();
            let prev = hdr.reader_count.fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                let _ = self.shm.resource.post();
            }
        }
    }
}

impl RWLockedSharedMemory {
    /// Creates a new reader-writer synchronized shared memory segment with
    /// `capacity` usable payload bytes per double-buffer slot.
    ///
    /// All three semaphores (`turnstile`, `resource`, `rc_mutex`) are created
    /// before the initialized backing file is atomically linked at `mmap_path`.
    ///
    /// # Arguments
    /// * `mmap_path` - Filesystem path for the shared-memory backing file.
    /// * `capacity` - Maximum payload size in bytes per message (must be `> 0`).
    ///
    /// # Errors
    /// * [`ShmError::InvalidCapacity`] if `capacity == 0` or overflows layout math.
    /// * [`ShmError::Io`] (typically `AlreadyExists`) if `mmap_path` or any of
    ///   its semaphores already exists. Use
    ///   [`RWLockedSharedMemory::create_or_replace`] for crash recovery.
    pub fn create(mmap_path: impl AsRef<Path>, capacity: usize) -> Result<Self, ShmError> {
        Self::create_inner(mmap_path.as_ref(), capacity, false)
    }

    /// Creates a new reader-writer synchronized shared memory segment with
    /// `capacity` usable payload bytes, atomically replacing any stale file and
    /// unlinking any stale semaphores.
    ///
    /// # Errors
    /// * [`ShmError::InvalidCapacity`] if `capacity == 0` or overflows layout math.
    /// * [`ShmError::Io`] if file creation, `mmap`, or semaphore creation fails.
    pub fn create_or_replace(
        mmap_path: impl AsRef<Path>,
        capacity: usize,
    ) -> Result<Self, ShmError> {
        Self::create_inner(mmap_path.as_ref(), capacity, true)
    }

    fn create_inner(mmap_path: &Path, capacity: usize, replace: bool) -> Result<Self, ShmError> {
        let _ = compute_layout(capacity)?;
        let canonical_path = canonical_create_path(mmap_path)?;

        if !replace && std::fs::symlink_metadata(&canonical_path).is_ok() {
            return Err(ShmError::Io {
                context: format!(
                    "shared memory file {} already exists",
                    canonical_path.display()
                ),
                source: io::Error::from(io::ErrorKind::AlreadyExists),
            });
        }

        let old_sem = if replace {
            try_read_existing_sem_id(&canonical_path)
        } else {
            None
        };

        // Create all semaphores BEFORE publishing `mmap_path` on disk using a
        // fresh unique `sem_id` stored in the header.
        let sem_id = generate_sem_id(&canonical_path);
        let turnstile = Semaphore::create_inner(&format_sem_name(sem_id, 't'), 1, false)?;
        let resource = Semaphore::create_inner(&format_sem_name(sem_id, 'r'), 1, false)?;
        let rc_mutex = Semaphore::create_inner(&format_sem_name(sem_id, 'm'), 1, false)?;
        let region = MmapRegion::create_published(
            &canonical_path,
            capacity,
            MODE_RW_LOCKED,
            sem_id,
            replace,
        )?;

        if let Some((old_mode, old_id)) = old_sem
            && old_id != sem_id
        {
            unlink_orphaned_semaphores(old_mode, old_id);
        }

        Ok(Self {
            region,
            turnstile,
            resource,
            rc_mutex,
        })
    }

    /// Opens an existing [`RWLockedSharedMemory`] segment, automatically
    /// reading its capacity from the backing file and validating its header.
    ///
    /// # Errors
    /// * [`ShmError::Io`] if the file or any semaphore cannot be opened or mapped.
    /// * [`ShmError::FileTooSmall`] if the file is smaller than its header requires.
    /// * [`ShmError::InvalidHeader`] if magic bytes or protocol version do not match.
    /// * [`ShmError::LockModeMismatch`] if the file was created as
    ///   [`LockedSharedMemory`].
    /// * [`ShmError::Closed`] if the creator has already closed the segment.
    pub fn open(mmap_path: impl AsRef<Path>) -> Result<Self, ShmError> {
        let region = MmapRegion::open(mmap_path.as_ref(), MODE_RW_LOCKED)?;
        let sem_id = region.sem_id();
        let turnstile = Semaphore::open(&format_sem_name(sem_id, 't'))?;
        let resource = Semaphore::open(&format_sem_name(sem_id, 'r'))?;
        let rc_mutex = Semaphore::open(&format_sem_name(sem_id, 'm'))?;

        Ok(Self {
            region,
            turnstile,
            resource,
            rc_mutex,
        })
    }

    /// Returns the maximum payload capacity in bytes per message.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.region.capacity()
    }

    /// Acquires the exclusive writer lock (`turnstile` followed by `resource`).
    ///
    /// Holding `turnstile` prevents new readers from entering while waiting for
    /// currently active readers to release `resource`.
    fn lock_write(&self) -> Result<RwWriteGuard<'_>, ShmError> {
        let turnstile_guard = self.turnstile.lock()?;
        let resource_guard = self.resource.lock()?;
        Ok(RwWriteGuard {
            _resource: resource_guard,
            _turnstile: turnstile_guard,
        })
    }

    /// Bounded variant of [`Self::lock_write`] used by creator `Drop` so
    /// shutdown cannot hang indefinitely if a peer died with `SIGKILL`.
    fn try_lock_write_for(&self, timeout: Duration) -> Result<Option<RwWriteGuard<'_>>, ShmError> {
        let deadline = Instant::now().checked_add(timeout);
        let Some(turnstile_guard) = self.turnstile.try_lock_for(timeout)? else {
            return Ok(None);
        };
        let remaining = match deadline {
            Some(d) => d.saturating_duration_since(Instant::now()),
            None => timeout,
        };
        let Some(resource_guard) = self.resource.try_lock_for(remaining)? else {
            return Ok(None);
        };
        Ok(Some(RwWriteGuard {
            _resource: resource_guard,
            _turnstile: turnstile_guard,
        }))
    }

    /// Acquires a shared reader lock.
    ///
    /// Multiple readers may hold this lock simultaneously. The first active
    /// reader acquires `resource` to exclude writers; the last reader releases
    /// `resource` in [`RwReadGuard::drop`].
    fn lock_read(&self) -> Result<RwReadGuard<'_>, ShmError> {
        // Pass through the turnstile so waiting writers cannot be starved.
        {
            let _turnstile_guard = self.turnstile.lock()?;
        }

        let _rc_guard = self.rc_mutex.lock()?;
        let hdr = self.region.header();
        let prev = hdr.reader_count.fetch_add(1, Ordering::AcqRel);

        if prev == 0
            && let Err(err) = self.resource.wait()
        {
            hdr.reader_count.fetch_sub(1, Ordering::AcqRel);
            return Err(err);
        }

        Ok(RwReadGuard { shm: self })
    }

    /// Acquires the exclusive writer lock within `timeout`, returning
    /// [`ShmError::Timeout`] if the deadline expires.
    fn lock_write_timeout(&self, timeout: Duration) -> Result<RwWriteGuard<'_>, ShmError> {
        self.try_lock_write_for(timeout)?
            .ok_or(ShmError::Timeout { timeout })
    }

    /// Acquires a shared reader lock within `timeout`, rolling back
    /// `reader_count` if waiting on `resource` times out or fails.
    fn lock_read_timeout(&self, timeout: Duration) -> Result<RwReadGuard<'_>, ShmError> {
        let deadline = Instant::now().checked_add(timeout);
        let remaining = || match deadline {
            Some(d) => d.saturating_duration_since(Instant::now()),
            None => timeout,
        };

        // Pass through the turnstile within the remaining timeout budget.
        {
            let Some(_turnstile_guard) = self.turnstile.try_lock_for(remaining())? else {
                return Err(ShmError::Timeout { timeout });
            };
        }

        let Some(_rc_guard) = self.rc_mutex.try_lock_for(remaining())? else {
            return Err(ShmError::Timeout { timeout });
        };

        let hdr = self.region.header();
        let prev = hdr.reader_count.fetch_add(1, Ordering::AcqRel);

        if prev == 0 {
            match self.resource.try_wait_for(remaining()) {
                Ok(true) => {}
                Ok(false) => {
                    hdr.reader_count.fetch_sub(1, Ordering::AcqRel);
                    return Err(ShmError::Timeout { timeout });
                }
                Err(err) => {
                    hdr.reader_count.fetch_sub(1, Ordering::AcqRel);
                    return Err(err);
                }
            }
        }

        Ok(RwReadGuard { shm: self })
    }

    /// Writes raw bytes into the inactive payload slot with exclusive writer
    /// synchronization and atomically publishes them.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if `bytes.len() > self.capacity()` (the
    ///   previously published message remains intact).
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    pub fn write_bytes(&self, bytes: &[u8]) -> Result<(), ShmError> {
        let _guard = self.lock_write()?;
        unsafe { self.region.write_payload_bytes(bytes) }
    }

    /// Reads raw bytes from the active payload slot into a newly allocated
    /// `Vec<u8>` under a shared read lock.
    ///
    /// Multiple readers can execute concurrently. For zero-copy inspection,
    /// prefer [`RWLockedSharedMemory::with_bytes`].
    ///
    /// # Returns
    /// * `Ok(Some(Vec<u8>))` with the latest published payload.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn read_bytes(&self) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes(|bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice while
    /// holding a shared read lock.
    ///
    /// Multiple readers may run `f` concurrently.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn with_bytes<R>(&self, f: impl FnOnce(&[u8]) -> R) -> Result<Option<R>, ShmError> {
        let _guard = self.lock_read()?;
        let opt = unsafe { self.region.read_payload_slice(None)? };
        Ok(opt.map(f))
    }

    /// Serializes `data` with `postcard` directly into the inactive slot under
    /// an exclusive write lock without intermediate heap allocation.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the serialized payload exceeds
    ///   `self.capacity()` (the previously published message remains intact).
    /// * [`ShmError::Postcard`] for other serialization errors.
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    #[cfg(feature = "postcard")]
    pub fn write<T: Serialize>(&self, data: &T) -> Result<(), ShmError> {
        let _guard = self.lock_write()?;
        unsafe { self.region.write_postcard(data) }
    }

    /// Reads and deserializes the active payload using `postcard` under a
    /// shared read lock (allowing concurrent readers).
    ///
    /// # Returns
    /// * `Ok(Some(T))` with the deserialized value.
    /// * `Ok(None)` if no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "postcard")]
    pub fn read<T>(&self) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let value = postcard::from_bytes(slice)?;
        Ok(Some(value))
    }

    /// Serializes `data` with `rkyv` directly into the inactive 16-byte-aligned
    /// slot under an exclusive write lock without intermediate heap allocation.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the archived payload exceeds
    ///   `self.capacity()` (the previously published message remains intact).
    /// * [`ShmError::Rkyv`] for other archiving errors.
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    #[cfg(feature = "rkyv")]
    pub fn write_rkyv<T>(&self, data: &T) -> Result<(), ShmError>
    where
        T: for<'a, 'b> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    RkyvSlotWriter<'b>,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let _guard = self.lock_write()?;
        unsafe { self.region.write_rkyv_direct(data) }
    }

    /// Validates and provides zero-copy access to the archived `rkyv` value
    /// directly in shared memory while holding a shared read lock.
    ///
    /// Multiple readers can inspect the archived view simultaneously with zero
    /// copies and zero heap allocations.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv<T, R>(&self, f: impl FnOnce(&T::Archived) -> R) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        Ok(Some(f(archived)))
    }

    /// Validates and deserializes an owned `T` from shared memory using `rkyv`
    /// under a shared read lock.
    ///
    /// Prefer [`RWLockedSharedMemory::with_rkyv`] when you do not need an owned
    /// copy outside the read lock.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv<T>(&self) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        Ok(Some(value))
    }

    /// Writes raw bytes into the inactive payload slot under an exclusive writer
    /// lock, failing with [`ShmError::Timeout`] if the lock cannot be acquired
    /// within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the writer lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if `bytes.len() > self.capacity()` (the
    ///   previously published message remains intact).
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    pub fn write_bytes_timeout(&self, bytes: &[u8], timeout: Duration) -> Result<(), ShmError> {
        let _guard = self.lock_write_timeout(timeout)?;
        unsafe { self.region.write_payload_bytes(bytes) }
    }

    /// Reads raw bytes into a `Vec<u8>` under a shared read lock, failing with
    /// [`ShmError::Timeout`] if the lock cannot be acquired within `timeout`.
    ///
    /// # Returns
    /// * `Ok(Some(Vec<u8>))` with the latest published payload.
    /// * `Ok(None)` if the lock was acquired and no message has been written yet.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the read lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn read_bytes_timeout(&self, timeout: Duration) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes_timeout(timeout, |bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice under a
    /// shared read lock, failing with [`ShmError::Timeout`] if the lock cannot
    /// be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the read lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn with_bytes_timeout<R>(
        &self,
        timeout: Duration,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, ShmError> {
        let _guard = self.lock_read_timeout(timeout)?;
        let opt = unsafe { self.region.read_payload_slice(None)? };
        Ok(opt.map(f))
    }

    /// Serializes `data` with `postcard` directly into the inactive slot under
    /// an exclusive write lock, failing with [`ShmError::Timeout`] if the lock
    /// cannot be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the writer lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the serialized payload exceeds
    ///   `self.capacity()`.
    /// * [`ShmError::Postcard`] for other serialization failures.
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    #[cfg(feature = "postcard")]
    pub fn write_timeout<T: Serialize>(&self, data: &T, timeout: Duration) -> Result<(), ShmError> {
        let _guard = self.lock_write_timeout(timeout)?;
        unsafe { self.region.write_postcard(data) }
    }

    /// Reads and deserializes the active payload using `postcard` under a shared
    /// read lock, failing with [`ShmError::Timeout`] if the lock cannot be
    /// acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the read lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "postcard")]
    pub fn read_timeout<T>(&self, timeout: Duration) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        let _guard = self.lock_read_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let value = postcard::from_bytes(slice)?;
        Ok(Some(value))
    }

    /// Serializes `data` with `rkyv` directly into the inactive 16-byte-aligned
    /// slot under an exclusive write lock, failing with [`ShmError::Timeout`] if
    /// the lock cannot be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the writer lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::BufferTooSmall`] if the archived payload exceeds
    ///   `self.capacity()`.
    /// * [`ShmError::Rkyv`] for other archiving errors.
    /// * [`ShmError::Io`] if acquiring the writer lock fails.
    #[cfg(feature = "rkyv")]
    pub fn write_rkyv_timeout<T>(&self, data: &T, timeout: Duration) -> Result<(), ShmError>
    where
        T: for<'a, 'b> rkyv::Serialize<
                rkyv::api::high::HighSerializer<
                    RkyvSlotWriter<'b>,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let _guard = self.lock_write_timeout(timeout)?;
        unsafe { self.region.write_rkyv_direct(data) }
    }

    /// Validates and provides zero-copy access to the archived `rkyv` value
    /// under a shared read lock, failing with [`ShmError::Timeout`] if the lock
    /// cannot be acquired within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the read lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv_timeout<T, R>(
        &self,
        timeout: Duration,
        f: impl FnOnce(&T::Archived) -> R,
    ) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        let _guard = self.lock_read_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        Ok(Some(f(archived)))
    }

    /// Validates and deserializes an owned `T` using `rkyv` under a shared read
    /// lock, failing with [`ShmError::Timeout`] if the lock cannot be acquired
    /// within `timeout`.
    ///
    /// # Errors
    /// * [`ShmError::Timeout`] if the read lock could not be acquired within
    ///   `timeout`.
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv_timeout<T>(&self, timeout: Duration) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        let _guard = self.lock_read_timeout(timeout)?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        Ok(Some(value))
    }

    /// Returns the monotonically increasing publication generation counter
    /// without acquiring any semaphore lock.
    ///
    /// Starts at `0` when the segment is empty and increments by `1` on every
    /// successful write. Failed writes do not increment the counter.
    #[inline]
    pub fn generation(&self) -> u64 {
        self.region.generation()
    }

    /// Reads raw bytes into a `Vec<u8>` under a shared read lock only if the
    /// segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first: if no new write has occurred since
    /// `*last_gen`, returns `Ok(None)` without acquiring any lock. On a
    /// successful read, updates `*last_gen` to the generation of the read
    /// payload.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn read_bytes_if_changed(&self, last_gen: &mut u64) -> Result<Option<Vec<u8>>, ShmError> {
        self.with_bytes_if_changed(last_gen, |bytes| bytes.to_vec())
    }

    /// Provides zero-copy read access to the raw active payload slice under a
    /// shared read lock only if the segment's generation differs from
    /// `*last_gen`.
    ///
    /// Performs a lock-free check first and skips locking when unchanged.
    /// Updates `*last_gen` only after `f` returns.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    pub fn with_bytes_if_changed<R>(
        &self,
        last_gen: &mut u64,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>, ShmError> {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(None)? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let out = f(slice);
        *last_gen = current_gen;
        Ok(Some(out))
    }

    /// Reads and deserializes the active `postcard` payload under a shared read
    /// lock only if the segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only if
    /// deserialization succeeds.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `postcard`.
    /// * [`ShmError::Postcard`] if deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "postcard")]
    pub fn read_if_changed<T>(&self, last_gen: &mut u64) -> Result<Option<T>, ShmError>
    where
        T: for<'de> Deserialize<'de>,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_POSTCARD))? })
        else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let value = postcard::from_bytes(slice)?;
        *last_gen = current_gen;
        Ok(Some(value))
    }

    /// Provides validated zero-copy access to the archived `rkyv` payload under
    /// a shared read lock only if the segment's generation differs from
    /// `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only after
    /// validation and `f` succeed.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if `bytecheck` validation fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn with_rkyv_if_changed<T, R>(
        &self,
        last_gen: &mut u64,
        f: impl FnOnce(&T::Archived) -> R,
    ) -> Result<Option<R>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            >,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let archived = rkyv::access::<T::Archived, rkyv::rancor::Error>(slice)?;
        let out = f(archived);
        *last_gen = current_gen;
        Ok(Some(out))
    }

    /// Validates and deserializes an owned `T` via `rkyv` under a shared read
    /// lock only if the segment's generation differs from `*last_gen`.
    ///
    /// Performs a lock-free check first and updates `*last_gen` only if
    /// deserialization succeeds.
    ///
    /// # Errors
    /// * [`ShmError::Closed`] if the creator has dropped the segment.
    /// * [`ShmError::FormatMismatch`] if the latest message was not written
    ///   with `rkyv`.
    /// * [`ShmError::Rkyv`] if validation or deserialization fails.
    /// * [`ShmError::Io`] if acquiring the read lock fails.
    #[cfg(feature = "rkyv")]
    pub fn read_rkyv_if_changed<T>(&self, last_gen: &mut u64) -> Result<Option<T>, ShmError>
    where
        T: rkyv::Archive,
        T::Archived: rkyv::Portable
            + for<'a> rkyv::bytecheck::CheckBytes<
                rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>,
            > + rkyv::Deserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        if !self.region.has_change(*last_gen)? {
            return Ok(None);
        }
        let _guard = self.lock_read()?;
        let Some(slice) = (unsafe { self.region.read_payload_slice(Some(FORMAT_RKYV))? }) else {
            return Ok(None);
        };
        let current_gen = self.region.generation();
        if current_gen == *last_gen {
            return Ok(None);
        }
        let value = rkyv::from_bytes::<T, rkyv::rancor::Error>(slice)?;
        *last_gen = current_gen;
        Ok(Some(value))
    }
}

impl Drop for RWLockedSharedMemory {
    fn drop(&mut self) {
        if self.region.is_creator {
            let _guard = self.try_lock_write_for(DROP_LOCK_TIMEOUT).ok();
            self.region.mark_closed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn unique_path(label: &str) -> String {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        format!("/tmp/rw_shm_ut_{pid}_{id}_{label}")
    }

    #[test]
    fn raw_bytes_lifecycle_and_reader_drop_does_not_close() {
        let path = unique_path("raw_lifecycle");
        let creator = LockedSharedMemory::create(&path, 96).unwrap();
        let reader1 = LockedSharedMemory::open(&path).unwrap();
        let reader2 = LockedSharedMemory::open(&path).unwrap();

        assert_eq!(reader1.capacity(), 96);
        assert_eq!(reader1.read_bytes().unwrap(), None);

        creator.write_bytes(b"slot-one").unwrap();
        assert_eq!(
            reader1.read_bytes().unwrap().as_deref(),
            Some(&b"slot-one"[..])
        );

        // Second write flips to the other double-buffer slot.
        creator.write_bytes(b"slot-two").unwrap();
        assert_eq!(
            reader1.read_bytes().unwrap().as_deref(),
            Some(&b"slot-two"[..])
        );

        // Dropping a reader must NOT close the shared memory for other readers.
        drop(reader1);
        assert_eq!(
            reader2.read_bytes().unwrap().as_deref(),
            Some(&b"slot-two"[..])
        );

        // Dropping the creator marks the segment as closed.
        drop(creator);
        assert!(matches!(reader2.read_bytes(), Err(ShmError::Closed)));
    }

    #[test]
    fn duplicate_create_rejected_without_corrupting_active_segment() {
        let path = unique_path("dup_create");
        let creator = LockedSharedMemory::create(&path, 64).unwrap();
        creator.write_bytes(b"intact").unwrap();

        // Accidental second `create()` fails cleanly without unlinking or truncating.
        let dup = LockedSharedMemory::create(&path, 64);
        assert!(matches!(dup, Err(ShmError::Io { .. })));

        let reader = LockedSharedMemory::open(&path).unwrap();
        assert_eq!(
            reader.read_bytes().unwrap().as_deref(),
            Some(&b"intact"[..])
        );
    }

    #[test]
    fn header_mode_and_bounds_validation() {
        let path = unique_path("bounds_mode");
        assert!(matches!(
            LockedSharedMemory::create(&path, 0),
            Err(ShmError::InvalidCapacity { capacity: 0 })
        ));

        let shm = LockedSharedMemory::create(&path, 8).unwrap();
        assert_eq!(shm.capacity(), 8);

        assert!(matches!(
            shm.write_bytes(&[1u8; 9]),
            Err(ShmError::BufferTooSmall {
                needed: 9,
                capacity: 8
            })
        ));

        // Opening a `LockedSharedMemory` as `RWLockedSharedMemory` is rejected.
        assert!(matches!(
            RWLockedSharedMemory::open(&path),
            Err(ShmError::LockModeMismatch { .. })
        ));

        // Invalid semaphore names are rejected deterministically.
        assert!(matches!(
            Semaphore::create("missing_slash", 1),
            Err(ShmError::InvalidSemaphoreName { .. })
        ));
        assert!(matches!(
            Semaphore::create("/nested/slash", 1),
            Err(ShmError::InvalidSemaphoreName { .. })
        ));
    }

    #[test]
    fn long_path_works_on_macos() {
        let path = unique_path("a_very_long_shared_memory_path_name_over_31_bytes");
        let creator = RWLockedSharedMemory::create(&path, 256).unwrap();
        let reader = RWLockedSharedMemory::open(&path).unwrap();
        creator.write_bytes(b"ok").unwrap();
        assert_eq!(reader.read_bytes().unwrap().as_deref(), Some(&b"ok"[..]));
    }

    #[cfg(feature = "postcard")]
    #[test]
    fn postcard_failed_overwrite_preserves_previous_message() {
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct Payload {
            a: u32,
            b: i64,
            text: String,
        }

        let path = unique_path("postcard_atomic_slot");
        let writer = LockedSharedMemory::create(&path, 64).unwrap();
        let reader = LockedSharedMemory::open(&path).unwrap();

        let first = Payload {
            a: 7,
            b: -42,
            text: "valid-first-msg".to_string(),
        };
        writer.write(&first).unwrap();
        assert_eq!(reader.read::<Payload>().unwrap().as_ref(), Some(&first));

        // Oversized second write starts serializing into the inactive slot,
        // hits SerializeBufferFull, and MUST leave `first` completely intact!
        let oversized = Payload {
            a: 9999,
            b: 123_456,
            text: "x".repeat(256),
        };
        assert!(matches!(
            writer.write(&oversized),
            Err(ShmError::BufferTooSmall { .. })
        ));

        let still_first: Payload = reader.read().unwrap().unwrap();
        assert_eq!(still_first, first);
    }

    #[cfg(feature = "rkyv")]
    #[test]
    fn rkyv_both_slots_aligned_and_overflow_preserves_previous() {
        #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
        struct Record {
            id: u64,
            value: f64,
            tags: Vec<String>,
        }

        // Use an odd non-16-multiple capacity (73) to verify both slots remain 16-byte aligned!
        let path = unique_path("rkyv_slots");
        let writer = RWLockedSharedMemory::create(&path, 73).unwrap();
        let reader = RWLockedSharedMemory::open(&path).unwrap();
        assert_eq!(reader.capacity(), 73);

        for seq in [1u64, 2u64, 3u64] {
            let rec = Record {
                id: seq,
                value: 42.5,
                tags: vec!["ok".into()],
            };
            writer.write_rkyv(&rec).unwrap();

            let archived_id = reader
                .with_rkyv::<Record, _>(|arch| arch.id.to_native())
                .unwrap()
                .unwrap();
            assert_eq!(archived_id, seq);

            let owned: Record = reader.read_rkyv().unwrap().unwrap();
            assert_eq!(owned, rec);
        }

        // Overflowing rkyv write returns BufferTooSmall AND preserves seq == 3!
        let huge = Record {
            id: 999,
            value: 1.0,
            tags: vec!["too-big".repeat(20)],
        };
        assert!(matches!(
            writer.write_rkyv(&huge),
            Err(ShmError::BufferTooSmall { capacity: 73, .. })
        ));

        let preserved: Record = reader.read_rkyv().unwrap().unwrap();
        assert_eq!(preserved.id, 3);
    }

    #[cfg(all(feature = "postcard", feature = "rkyv"))]
    #[test]
    fn format_mismatch_is_detected() {
        #[derive(
            Serialize,
            Deserialize,
            rkyv::Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
            Debug,
            PartialEq,
        )]
        struct Msg {
            x: u64,
        }

        let path = unique_path("fmt_mismatch");
        let writer = LockedSharedMemory::create(&path, 64).unwrap();
        let reader = LockedSharedMemory::open(&path).unwrap();

        writer.write(&Msg { x: 10 }).unwrap();
        assert!(matches!(
            reader.read_rkyv::<Msg>(),
            Err(ShmError::FormatMismatch {
                expected: PayloadFormat::Rkyv,
                actual: PayloadFormat::Postcard,
            })
        ));

        writer.write_rkyv(&Msg { x: 20 }).unwrap();
        assert!(matches!(
            reader.read::<Msg>(),
            Err(ShmError::FormatMismatch {
                expected: PayloadFormat::Postcard,
                actual: PayloadFormat::Rkyv,
            })
        ));
    }

    #[cfg(feature = "postcard")]
    #[test]
    fn rw_locked_concurrent_readers_and_writers() {
        use std::sync::Arc;

        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct Pair {
            a: u32,
            b: u32,
            msg: String,
        }

        let path = unique_path("rw_concurrent");
        let shm = Arc::new(RWLockedSharedMemory::create(&path, 256).unwrap());

        shm.write(&Pair {
            a: 0,
            b: 0,
            msg: "init".into(),
        })
        .unwrap();

        let mut handles = Vec::new();

        for w in 0..3u32 {
            let shm = Arc::clone(&shm);
            handles.push(thread::spawn(move || {
                for i in 1..=50u32 {
                    let a = w * 1000 + i;
                    let p = Pair {
                        a,
                        b: a.wrapping_mul(31),
                        msg: format!("writer-{w}-iter-{i}"),
                    };
                    shm.write(&p).unwrap();
                }
            }));
        }

        for _ in 0..4 {
            let shm = Arc::clone(&shm);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    if let Some(p) = shm.read::<Pair>().unwrap() {
                        assert_eq!(p.b, p.a.wrapping_mul(31));
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn write_after_creator_drop_returns_closed_and_preserves_closed_state() {
        // LockedSharedMemory
        {
            let path = unique_path("locked_write_after_close");
            let creator = LockedSharedMemory::create(&path, 64).unwrap();
            let peer_writer = LockedSharedMemory::open(&path).unwrap();
            let peer_reader = LockedSharedMemory::open(&path).unwrap();

            creator.write_bytes(b"alive").unwrap();
            assert_eq!(
                peer_reader.read_bytes().unwrap().as_deref(),
                Some(&b"alive"[..])
            );

            drop(creator);

            assert!(matches!(
                peer_writer.write_bytes(b"too-late"),
                Err(ShmError::Closed)
            ));
            // Oversized writes on a closed segment also report Closed rather than BufferTooSmall.
            assert!(matches!(
                peer_writer.write_bytes(&[0u8; 128]),
                Err(ShmError::Closed)
            ));
            // Closed state must remain terminal for all readers.
            assert!(matches!(peer_reader.read_bytes(), Err(ShmError::Closed)));
        }

        // RWLockedSharedMemory
        {
            let path = unique_path("rw_write_after_close");
            let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
            let peer_writer = RWLockedSharedMemory::open(&path).unwrap();
            let peer_reader = RWLockedSharedMemory::open(&path).unwrap();

            creator.write_bytes(b"alive").unwrap();
            drop(creator);

            assert!(matches!(
                peer_writer.write_bytes(b"too-late"),
                Err(ShmError::Closed)
            ));
            assert!(matches!(peer_reader.read_bytes(), Err(ShmError::Closed)));
        }
    }

    #[cfg(feature = "postcard")]
    #[test]
    fn postcard_write_after_creator_drop_returns_closed() {
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct Msg {
            v: u32,
        }

        for is_rw in [false, true] {
            let path = unique_path(if is_rw {
                "rw_postcard_write_after_close"
            } else {
                "locked_postcard_write_after_close"
            });
            if is_rw {
                let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
                let peer_writer = RWLockedSharedMemory::open(&path).unwrap();
                let peer_reader = RWLockedSharedMemory::open(&path).unwrap();
                creator.write(&Msg { v: 1 }).unwrap();
                drop(creator);
                assert!(matches!(
                    peer_writer.write(&Msg { v: 2 }),
                    Err(ShmError::Closed)
                ));
                assert!(matches!(peer_reader.read::<Msg>(), Err(ShmError::Closed)));
            } else {
                let creator = LockedSharedMemory::create(&path, 64).unwrap();
                let peer_writer = LockedSharedMemory::open(&path).unwrap();
                let peer_reader = LockedSharedMemory::open(&path).unwrap();
                creator.write(&Msg { v: 1 }).unwrap();
                drop(creator);
                assert!(matches!(
                    peer_writer.write(&Msg { v: 2 }),
                    Err(ShmError::Closed)
                ));
                assert!(matches!(peer_reader.read::<Msg>(), Err(ShmError::Closed)));
            }
        }
    }

    #[cfg(feature = "rkyv")]
    #[test]
    fn rkyv_write_after_creator_drop_returns_closed() {
        #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
        struct Msg {
            v: u64,
        }

        for is_rw in [false, true] {
            let path = unique_path(if is_rw {
                "rw_rkyv_write_after_close"
            } else {
                "locked_rkyv_write_after_close"
            });
            if is_rw {
                let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
                let peer_writer = RWLockedSharedMemory::open(&path).unwrap();
                let peer_reader = RWLockedSharedMemory::open(&path).unwrap();
                creator.write_rkyv(&Msg { v: 1 }).unwrap();
                drop(creator);
                assert!(matches!(
                    peer_writer.write_rkyv(&Msg { v: 2 }),
                    Err(ShmError::Closed)
                ));
                assert!(matches!(
                    peer_reader.read_rkyv::<Msg>(),
                    Err(ShmError::Closed)
                ));
            } else {
                let creator = LockedSharedMemory::create(&path, 64).unwrap();
                let peer_writer = LockedSharedMemory::open(&path).unwrap();
                let peer_reader = LockedSharedMemory::open(&path).unwrap();
                creator.write_rkyv(&Msg { v: 1 }).unwrap();
                drop(creator);
                assert!(matches!(
                    peer_writer.write_rkyv(&Msg { v: 2 }),
                    Err(ShmError::Closed)
                ));
                assert!(matches!(
                    peer_reader.read_rkyv::<Msg>(),
                    Err(ShmError::Closed)
                ));
            }
        }
    }

    #[test]
    fn publish_slot_and_open_reject_closed_segment() {
        // LockedSharedMemory: hard link keeps the inode reachable after creator Drop
        // so `open()` deterministically observes `STATE_CLOSED`.
        {
            let path = unique_path("open_closed_locked");
            let link_path = format!("{path}.link");
            let creator = LockedSharedMemory::create(&path, 64).unwrap();
            let peer = LockedSharedMemory::open(&path).unwrap();
            hard_link(&path, &link_path).unwrap();

            // Even if `publish_slot` is called directly after `mark_closed`,
            // it must fail with `Closed` and never overwrite `STATE_CLOSED`.
            creator.region.mark_closed();
            assert!(matches!(
                peer.region.publish_slot(1, 4, FORMAT_RAW),
                Err(ShmError::Closed)
            ));
            assert_eq!(
                peer.region.header().state.load(Ordering::Acquire),
                STATE_CLOSED
            );

            drop(creator);
            assert!(matches!(
                LockedSharedMemory::open(&link_path),
                Err(ShmError::Closed)
            ));
            let _ = remove_file(&link_path);
        }

        // RWLockedSharedMemory
        {
            let path = unique_path("open_closed_rw");
            let link_path = format!("{path}.link");
            let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
            hard_link(&path, &link_path).unwrap();

            drop(creator);
            assert!(matches!(
                RWLockedSharedMemory::open(&link_path),
                Err(ShmError::Closed)
            ));
            let _ = remove_file(&link_path);
        }
    }

    #[test]
    fn semaphore_extreme_timeouts_do_not_panic() {
        let sem_name = format!("/shmlock_ut_to_{}", std::process::id());
        let sem = Semaphore::create_or_replace(&sem_name, 1).unwrap();

        // Duration::MAX must not panic in `Instant::now() + timeout`.
        let guard = sem.try_lock_for(Duration::MAX).unwrap();
        assert!(guard.is_some());

        // Zero timeout on an already-acquired semaphore returns Ok(None) cleanly.
        assert!(sem.try_lock_for(Duration::ZERO).unwrap().is_none());
        assert!(!sem.try_wait_for(Duration::ZERO).unwrap());

        drop(guard);
        assert!(sem.try_wait_for(Duration::MAX).unwrap());
        sem.post().unwrap();
    }

    #[test]
    fn canonical_path_variants_share_semaphores() {
        let path = unique_path("canon_sem");
        let file_name = Path::new(&path).file_name().unwrap().to_str().unwrap();

        // LockedSharedMemory
        {
            let creator = LockedSharedMemory::create(&path, 64).unwrap();
            creator.write_bytes(b"via-canon").unwrap();

            // Redundant separators and `.` segments resolve to the same semaphores.
            let redundant_path = format!("/tmp//./{file_name}");
            let via_redundant = LockedSharedMemory::open(&redundant_path).unwrap();
            assert_eq!(
                via_redundant.read_bytes().unwrap().as_deref(),
                Some(&b"via-canon"[..])
            );

            // Symlink pointing to the backing file resolves to the same semaphores.
            let symlink_path = format!("{path}.symlink");
            let _ = remove_file(&symlink_path);
            std::os::unix::fs::symlink(&path, &symlink_path).unwrap();
            let via_symlink = LockedSharedMemory::open(&symlink_path).unwrap();
            assert_eq!(
                via_symlink.read_bytes().unwrap().as_deref(),
                Some(&b"via-canon"[..])
            );
            let _ = remove_file(&symlink_path);

            // Hard link pointing to the same inode reads `sem_id` directly from ShmHeader.
            let hardlink_path = format!("{path}.hardlink");
            let _ = remove_file(&hardlink_path);
            hard_link(&path, &hardlink_path).unwrap();
            let via_hardlink = LockedSharedMemory::open(&hardlink_path).unwrap();
            assert_eq!(
                via_hardlink.read_bytes().unwrap().as_deref(),
                Some(&b"via-canon"[..])
            );
            via_hardlink.write_bytes(b"from-hardlink").unwrap();
            assert_eq!(
                creator.read_bytes().unwrap().as_deref(),
                Some(&b"from-hardlink"[..])
            );
            let _ = remove_file(&hardlink_path);

            // On macOS, `/tmp` is a symlink to `/private/tmp`.
            #[cfg(target_os = "macos")]
            {
                let private_path = format!("/private/tmp/{file_name}");
                let via_private = LockedSharedMemory::open(&private_path).unwrap();
                assert_eq!(
                    via_private.read_bytes().unwrap().as_deref(),
                    Some(&b"from-hardlink"[..])
                );
            }
        }

        // RWLockedSharedMemory
        {
            let rw_path = unique_path("canon_sem_rw");
            let rw_name = Path::new(&rw_path).file_name().unwrap().to_str().unwrap();
            let creator = RWLockedSharedMemory::create(&rw_path, 64).unwrap();
            creator.write_bytes(b"rw-canon").unwrap();

            let redundant_path = format!("/tmp//./{rw_name}");
            let via_redundant = RWLockedSharedMemory::open(&redundant_path).unwrap();
            assert_eq!(
                via_redundant.read_bytes().unwrap().as_deref(),
                Some(&b"rw-canon"[..])
            );

            let hardlink_path = format!("{rw_path}.hardlink");
            let _ = remove_file(&hardlink_path);
            hard_link(&rw_path, &hardlink_path).unwrap();
            let via_hardlink = RWLockedSharedMemory::open(&hardlink_path).unwrap();
            assert_eq!(
                via_hardlink.read_bytes().unwrap().as_deref(),
                Some(&b"rw-canon"[..])
            );
            let _ = remove_file(&hardlink_path);

            #[cfg(target_os = "macos")]
            {
                let private_path = format!("/private/tmp/{rw_name}");
                let via_private = RWLockedSharedMemory::open(&private_path).unwrap();
                assert_eq!(
                    via_private.read_bytes().unwrap().as_deref(),
                    Some(&b"rw-canon"[..])
                );
                via_private.write_bytes(b"from-private").unwrap();
                assert_eq!(
                    via_redundant.read_bytes().unwrap().as_deref(),
                    Some(&b"from-private"[..])
                );
            }
        }
    }

    #[test]
    fn create_or_replace_assigns_fresh_sem_id_without_split_brain() {
        let path = unique_path("replace_fresh_sem_id");
        let old_creator = RWLockedSharedMemory::create(&path, 64).unwrap();
        let old_reader = RWLockedSharedMemory::open(&path).unwrap();
        old_creator.write_bytes(b"old-instance").unwrap();

        let new_creator = RWLockedSharedMemory::create_or_replace(&path, 64).unwrap();
        let new_reader = RWLockedSharedMemory::open(&path).unwrap();
        new_creator.write_bytes(b"new-instance").unwrap();

        assert_ne!(old_creator.region.sem_id(), new_creator.region.sem_id());
        assert_eq!(
            old_reader.read_bytes().unwrap().as_deref(),
            Some(&b"old-instance"[..])
        );
        assert_eq!(
            new_reader.read_bytes().unwrap().as_deref(),
            Some(&b"new-instance"[..])
        );

        drop(old_creator);
        assert!(matches!(old_reader.read_bytes(), Err(ShmError::Closed)));
        assert_eq!(
            new_reader.read_bytes().unwrap().as_deref(),
            Some(&b"new-instance"[..])
        );
    }

    #[test]
    fn as_ref_path_accepts_pathbuf_and_path() {
        let path_buf = PathBuf::from(unique_path("as_ref_path_locked"));
        let creator = LockedSharedMemory::create(&path_buf, 64).unwrap();
        let reader = LockedSharedMemory::open(path_buf.as_path()).unwrap();
        creator.write_bytes(b"pathbuf-ok").unwrap();
        assert_eq!(
            reader.read_bytes().unwrap().as_deref(),
            Some(&b"pathbuf-ok"[..])
        );

        let rw_path_buf = PathBuf::from(unique_path("as_ref_path_rw"));
        let rw_creator = RWLockedSharedMemory::create_or_replace(&rw_path_buf, 64).unwrap();
        let rw_reader = RWLockedSharedMemory::open(rw_path_buf.as_path()).unwrap();
        rw_creator.write_bytes(b"rw-pathbuf-ok").unwrap();
        assert_eq!(
            rw_reader.read_bytes().unwrap().as_deref(),
            Some(&b"rw-pathbuf-ok"[..])
        );
    }

    #[test]
    fn closure_panic_releases_locks_cleanly() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        // LockedSharedMemory: panic inside `with_bytes` must release the semaphore.
        {
            let path = unique_path("panic_unwind_locked");
            let shm = LockedSharedMemory::create(&path, 64).unwrap();
            shm.write_bytes(b"before-panic").unwrap();

            let res = catch_unwind(AssertUnwindSafe(|| {
                let _ = shm.with_bytes(|_| panic!("boom in locked reader"));
            }));
            assert!(res.is_err());

            // Subsequent write and read must not deadlock.
            shm.write_bytes(b"after-panic").unwrap();
            assert_eq!(
                shm.read_bytes().unwrap().as_deref(),
                Some(&b"after-panic"[..])
            );
        }

        // RWLockedSharedMemory: panic inside `with_bytes` must decrement `reader_count`
        // and release `resource` so writers are not blocked.
        {
            let path = unique_path("panic_unwind_rw");
            let shm = RWLockedSharedMemory::create(&path, 64).unwrap();
            shm.write_bytes(b"before-panic").unwrap();

            let res = catch_unwind(AssertUnwindSafe(|| {
                let _ = shm.with_bytes(|_| panic!("boom in rw reader"));
            }));
            assert!(res.is_err());

            assert_eq!(shm.region.header().reader_count.load(Ordering::Acquire), 0);
            shm.write_bytes(b"after-panic").unwrap();
            assert_eq!(
                shm.read_bytes().unwrap().as_deref(),
                Some(&b"after-panic"[..])
            );
        }
    }

    #[test]
    fn locked_timeout_returns_timeout_while_held_and_succeeds_after_release() {
        let path = unique_path("locked_timeout");
        let shm = LockedSharedMemory::create(&path, 64).unwrap();
        shm.write_bytes_timeout(b"initial", Duration::from_millis(50))
            .unwrap();
        assert_eq!(
            shm.read_bytes_timeout(Duration::from_millis(50))
                .unwrap()
                .as_deref(),
            Some(&b"initial"[..])
        );

        // Hold the exclusive semaphore directly to simulate a stalled peer.
        let held = shm.semaphore.lock().unwrap();
        let short = Duration::from_millis(15);

        assert!(matches!(
            shm.write_bytes_timeout(b"blocked", short),
            Err(ShmError::Timeout { timeout }) if timeout == short
        ));
        assert!(matches!(
            shm.read_bytes_timeout(short),
            Err(ShmError::Timeout { timeout }) if timeout == short
        ));
        assert!(matches!(
            shm.with_bytes_timeout(short, |b| b.len()),
            Err(ShmError::Timeout { timeout }) if timeout == short
        ));

        drop(held);

        // After release, both bounded and Duration::MAX calls succeed.
        shm.write_bytes_timeout(b"updated", Duration::MAX).unwrap();
        assert_eq!(
            shm.read_bytes_timeout(Duration::MAX).unwrap().as_deref(),
            Some(&b"updated"[..])
        );
    }

    #[test]
    fn rw_timeout_respects_concurrent_readers_and_rolls_back_reader_count() {
        let path = unique_path("rw_timeout");
        let shm = RWLockedSharedMemory::create(&path, 64).unwrap();
        shm.write_bytes_timeout(b"v1", Duration::from_millis(50))
            .unwrap();

        let short = Duration::from_millis(15);

        // 1. While a read lock is held: concurrent readers succeed, writers time out.
        {
            let _read_guard = shm.lock_read().unwrap();
            assert_eq!(
                shm.read_bytes_timeout(short).unwrap().as_deref(),
                Some(&b"v1"[..])
            );
            assert!(matches!(
                shm.write_bytes_timeout(b"blocked-writer", short),
                Err(ShmError::Timeout { timeout }) if timeout == short
            ));
        }
        assert_eq!(shm.region.header().reader_count.load(Ordering::Acquire), 0);

        // 2. While a write lock is held: both readers and writers time out cleanly.
        {
            let _write_guard = shm.lock_write().unwrap();
            assert!(matches!(
                shm.read_bytes_timeout(short),
                Err(ShmError::Timeout { timeout }) if timeout == short
            ));
            assert!(matches!(
                shm.write_bytes_timeout(b"blocked-writer-2", short),
                Err(ShmError::Timeout { timeout }) if timeout == short
            ));
            assert_eq!(shm.region.header().reader_count.load(Ordering::Acquire), 0);
        }

        // 3. While only `resource` is held (turnstile free): first reader times out
        //    on `resource` and MUST roll back `reader_count` to 0.
        {
            let _resource_guard = shm.resource.lock().unwrap();
            assert!(matches!(
                shm.read_bytes_timeout(short),
                Err(ShmError::Timeout { timeout }) if timeout == short
            ));
            assert_eq!(shm.region.header().reader_count.load(Ordering::Acquire), 0);
        }

        // 4. After release, normal & Duration::MAX timeout operations succeed.
        shm.write_bytes_timeout(b"v2", Duration::MAX).unwrap();
        assert_eq!(
            shm.read_bytes_timeout(Duration::MAX).unwrap().as_deref(),
            Some(&b"v2"[..])
        );
    }

    #[cfg(feature = "postcard")]
    #[test]
    fn postcard_timeout_roundtrip_and_contention() {
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct Item {
            id: u32,
        }

        let path = unique_path("postcard_timeout");
        let shm = RWLockedSharedMemory::create(&path, 64).unwrap();
        let short = Duration::from_millis(15);

        shm.write_timeout(&Item { id: 42 }, short).unwrap();
        assert_eq!(
            shm.read_timeout::<Item>(short).unwrap(),
            Some(Item { id: 42 })
        );

        let _write_guard = shm.lock_write().unwrap();
        assert!(matches!(
            shm.write_timeout(&Item { id: 43 }, short),
            Err(ShmError::Timeout { .. })
        ));
        assert!(matches!(
            shm.read_timeout::<Item>(short),
            Err(ShmError::Timeout { .. })
        ));
    }

    #[cfg(feature = "rkyv")]
    #[test]
    fn rkyv_timeout_roundtrip_and_contention() {
        #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
        struct Item {
            id: u64,
        }

        let path = unique_path("rkyv_timeout");
        let shm = RWLockedSharedMemory::create(&path, 64).unwrap();
        let short = Duration::from_millis(15);

        shm.write_rkyv_timeout(&Item { id: 99 }, short).unwrap();
        assert_eq!(
            shm.with_rkyv_timeout::<Item, _>(short, |a| a.id.to_native())
                .unwrap(),
            Some(99)
        );
        assert_eq!(
            shm.read_rkyv_timeout::<Item>(short).unwrap(),
            Some(Item { id: 99 })
        );

        let _write_guard = shm.lock_write().unwrap();
        assert!(matches!(
            shm.write_rkyv_timeout(&Item { id: 100 }, short),
            Err(ShmError::Timeout { .. })
        ));
        assert!(matches!(
            shm.with_rkyv_timeout::<Item, _>(short, |a| a.id.to_native()),
            Err(ShmError::Timeout { .. })
        ));
        assert!(matches!(
            shm.read_rkyv_timeout::<Item>(short),
            Err(ShmError::Timeout { .. })
        ));
    }

    #[test]
    fn generation_counter_and_if_changed_lock_free_fast_path() {
        // LockedSharedMemory
        {
            let path = unique_path("gen_locked");
            let creator = LockedSharedMemory::create(&path, 32).unwrap();
            let reader = LockedSharedMemory::open(&path).unwrap();

            assert_eq!(creator.generation(), 0);
            assert_eq!(reader.generation(), 0);

            let mut last_gen = 0u64;
            // Even while the semaphore is held, unchanged check returns Ok(None) lock-free!
            {
                let _held = creator.semaphore.lock().unwrap();
                assert_eq!(reader.read_bytes_if_changed(&mut last_gen).unwrap(), None);
                assert_eq!(last_gen, 0);
            }

            creator.write_bytes(b"first").unwrap();
            assert_eq!(reader.generation(), 1);
            assert_eq!(
                reader
                    .read_bytes_if_changed(&mut last_gen)
                    .unwrap()
                    .as_deref(),
                Some(&b"first"[..])
            );
            assert_eq!(last_gen, 1);

            // Second call with unchanged generation skips locking completely.
            {
                let _held = creator.semaphore.lock().unwrap();
                assert_eq!(reader.read_bytes_if_changed(&mut last_gen).unwrap(), None);
            }

            // Failed oversized write does NOT increment generation.
            assert!(matches!(
                creator.write_bytes(&[0u8; 64]),
                Err(ShmError::BufferTooSmall { .. })
            ));
            assert_eq!(reader.generation(), 1);

            creator.write_bytes(b"second").unwrap();
            assert_eq!(reader.generation(), 2);
            assert_eq!(
                reader
                    .with_bytes_if_changed(&mut last_gen, |b| b.len())
                    .unwrap(),
                Some(6)
            );
            assert_eq!(last_gen, 2);

            // Dropping creator immediately yields Closed even when generation is unchanged.
            drop(creator);
            assert!(matches!(
                reader.read_bytes_if_changed(&mut last_gen),
                Err(ShmError::Closed)
            ));
        }

        // RWLockedSharedMemory
        {
            let path = unique_path("gen_rw");
            let creator = RWLockedSharedMemory::create(&path, 32).unwrap();
            let reader = RWLockedSharedMemory::open(&path).unwrap();

            let mut last_gen = 0u64;
            creator.write_bytes(b"alpha").unwrap();
            assert_eq!(reader.generation(), 1);
            assert_eq!(
                reader
                    .read_bytes_if_changed(&mut last_gen)
                    .unwrap()
                    .as_deref(),
                Some(&b"alpha"[..])
            );
            assert_eq!(last_gen, 1);

            // Even while a writer holds the exclusive lock, unchanged check skips locking.
            {
                let _write_guard = creator.lock_write().unwrap();
                assert_eq!(reader.read_bytes_if_changed(&mut last_gen).unwrap(), None);
            }

            creator.write_bytes(b"beta").unwrap();
            assert_eq!(
                reader
                    .read_bytes_if_changed(&mut last_gen)
                    .unwrap()
                    .as_deref(),
                Some(&b"beta"[..])
            );
            assert_eq!(last_gen, 2);

            drop(creator);
            assert!(matches!(
                reader.read_bytes_if_changed(&mut last_gen),
                Err(ShmError::Closed)
            ));
        }
    }

    #[cfg(feature = "postcard")]
    #[test]
    fn postcard_read_if_changed_tracks_generation_and_preserves_on_error() {
        #[derive(Serialize, Deserialize, Debug, PartialEq)]
        struct Msg {
            n: u32,
        }

        let path = unique_path("gen_postcard");
        let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
        let reader = RWLockedSharedMemory::open(&path).unwrap();
        let mut last_gen = 0u64;

        // Writing raw bytes increments generation, but `read_if_changed` fails with
        // FormatMismatch and must NOT advance `last_gen`.
        creator.write_bytes(b"raw").unwrap();
        assert!(matches!(
            reader.read_if_changed::<Msg>(&mut last_gen),
            Err(ShmError::FormatMismatch { .. })
        ));
        assert_eq!(last_gen, 0);

        creator.write(&Msg { n: 10 }).unwrap();
        assert_eq!(
            reader.read_if_changed::<Msg>(&mut last_gen).unwrap(),
            Some(Msg { n: 10 })
        );
        assert_eq!(last_gen, 2);
        assert_eq!(reader.read_if_changed::<Msg>(&mut last_gen).unwrap(), None);
    }

    #[cfg(feature = "rkyv")]
    #[test]
    fn rkyv_if_changed_tracks_generation() {
        #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
        struct Msg {
            n: u64,
        }

        let path = unique_path("gen_rkyv");
        let creator = RWLockedSharedMemory::create(&path, 64).unwrap();
        let reader = RWLockedSharedMemory::open(&path).unwrap();
        let mut last_gen = 0u64;

        creator.write_rkyv(&Msg { n: 7 }).unwrap();
        assert_eq!(
            reader
                .with_rkyv_if_changed::<Msg, _>(&mut last_gen, |a| a.n.to_native())
                .unwrap(),
            Some(7)
        );
        assert_eq!(last_gen, 1);
        assert_eq!(
            reader.read_rkyv_if_changed::<Msg>(&mut last_gen).unwrap(),
            None
        );

        creator.write_rkyv(&Msg { n: 8 }).unwrap();
        assert_eq!(
            reader.read_rkyv_if_changed::<Msg>(&mut last_gen).unwrap(),
            Some(Msg { n: 8 })
        );
        assert_eq!(last_gen, 2);
    }
}
