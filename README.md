# shmlock

Double-buffered POSIX shared memory for Rust with inter-process synchronization via file-backed `mmap` regions and POSIX named semaphores.

`shmlock` provides two synchronized shared-memory primitives and a safe RAII semaphore wrapper for fast IPC across threads and processes on Linux and macOS:

- **`LockedSharedMemory`** — Exclusive (mutex-style) locking via a single binary POSIX semaphore. Best when reads and writes are serialized or roughly balanced.
- **`RWLockedSharedMemory`** — Writer-fair reader-writer locking that allows multiple concurrent readers and exclusive writers without busy-polling or writer starvation.
- **`Semaphore`** — Safe RAII wrapper around POSIX named semaphores (`sem_open`, `sem_wait`, `sem_trywait`, `sem_post`, `sem_close`, `sem_unlink`).

> **Background Article:** For a deeper walkthrough of the concepts behind this crate, see the accompanying Medium article: [**Shared Memory and Semaphores with Rust**](https://medium.com/@alfred.weirich/shared-memory-and-semaphores-with-rust-09435ca8c666?source=friends_link&sk=b5437b79f5fbb6d714d595203943762a) *(free friend link)*.

## Key Features

- **Double-buffered slots:** Every backing file contains a 48-byte atomic header followed by two 16-byte-aligned payload slots. Writers serialize directly into the inactive slot and flip the active slot only on success, so failed writes (such as `ShmError::BufferTooSmall`) leave the previously published message intact.
- **Zero-copy & low-overhead serialization:**
  - **Raw byte slices** *(default, `default = []`)*: `write_bytes`, `read_bytes`, and `with_bytes` with minimal dependencies (`libc`, `thiserror`).
  - **`postcard`** *(optional feature)*: compact `serde` serialization directly into and from mapped memory without intermediate heap allocations.
  - **`rkyv`** *(optional feature)*: direct-to-slot archiving into 16-byte-aligned slots with `bytecheck`-validated zero-copy reads (`with_rkyv`) and owned deserialization (`read_rkyv`).
- **Atomic publication:** Semaphores are created *before* the initialized backing file is atomically linked (`hard_link`) or replaced (`rename`) at the target path, eliminating startup `ENOENT` races and avoiding `SIGBUS` when replacing stale segments.
- **macOS, Linux & container compatible:** Each segment stores a unique 64-bit `sem_id` in its header and derives short POSIX semaphore names (`/shm_<16-hex>_<suffix>`, 23 bytes), staying well below macOS's 31-byte `PSEMNAMLEN` limit and working across symlinks, hard links, relative paths, and container bind-mounts.
- **Graceful shutdown:** Dropping the creator handle marks the segment as closed (returning `ShmError::Closed` to readers), unmaps memory, removes the backing file, and unlinks the associated semaphores.

## Installation

Minimum supported Rust version (MSRV): **1.88**  
Supported platforms: **Linux** and **macOS** (POSIX `mmap` + named semaphores).

Add `shmlock` to your `Cargo.toml`:

```toml
# Default (`default = []`): raw bytes + Semaphore only (minimal dependencies)
[dependencies]
shmlock = "0.3"
```

### Cargo Features

| Feature | Default | Description |
| --- | --- | --- |
| *(none)* | Yes | Raw byte API (`write_bytes`, `read_bytes`, `with_bytes`) and `Semaphore` with minimal dependencies (`libc`, `thiserror`). |
| `postcard` | No | Enables `write` and `read` using `postcard` + `serde`. |
| `rkyv` | No | Enables `write_rkyv`, `with_rkyv` (zero-copy), and `read_rkyv`. |

```toml
# With `postcard` (serde-based serialization)
[dependencies]
shmlock = { version = "0.3", features = ["postcard"] }
serde = { version = "1.0", features = ["derive"] }

# With `rkyv` (zero-copy deserialization)
[dependencies]
shmlock = { version = "0.3", features = ["rkyv"] }
rkyv = "0.8"
```

## Quick Start

### 1. Reader-Writer Shared Memory with `postcard` (`features = ["postcard"]`)

```rust
use serde::{Deserialize, Serialize};
use shmlock::{RWLockedSharedMemory, ShmError};

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Telemetry {
    seq: u32,
    temperature_c: f32,
    label: String,
}

fn main() -> Result<(), ShmError> {
    let path = std::env::temp_dir().join("shmlock_quickstart_postcard");

    // Creator allocates the segment (1024 bytes usable per double-buffer slot).
    let writer = RWLockedSharedMemory::create_or_replace(&path, 1024)?;

    // Another thread or process opens the existing segment; capacity is read from the header.
    let reader = RWLockedSharedMemory::open(&path)?;

    let sample = Telemetry {
        seq: 1,
        temperature_c: 22.5,
        label: "sensor-a".into(),
    };

    writer.write(&sample)?;

    match reader.read::<Telemetry>()? {
        Some(msg) => println!("Received: {msg:?}"),
        None => println!("Segment is currently empty"),
    }

    Ok(())
}
```

### 2. Zero-Copy Access with `rkyv`

Enable the `rkyv` feature to inspect archived structs directly inside mapped shared memory while holding a shared read lock—with zero copies and zero heap allocations:

```rust
use rkyv::{Archive, Deserialize, Serialize};
use shmlock::{RWLockedSharedMemory, ShmError};

#[derive(Archive, Serialize, Deserialize, Debug, PartialEq)]
struct Telemetry {
    seq: u64,
    temperature_c: f64,
    label: String,
}

fn main() -> Result<(), ShmError> {
    let path = std::env::temp_dir().join("shmlock_quickstart_rkyv");
    let writer = RWLockedSharedMemory::create_or_replace(&path, 1024)?;
    let reader = RWLockedSharedMemory::open(&path)?;

    let sample = Telemetry {
        seq: 42,
        temperature_c: 23.75,
        label: "sensor-alpha".to_string(),
    };

    writer.write_rkyv(&sample)?;

    // Zero-copy read directly from the 16-byte-aligned shared memory slot:
    if let Some(summary) = reader.with_rkyv::<Telemetry, _>(|archived| {
        format!(
            "seq={}, temp={}, label={}",
            archived.seq, archived.temperature_c, archived.label
        )
    })? {
        println!("Zero-copy view: {summary}");
    }

    // Or deserialize into an owned value if needed outside the read lock:
    let owned: Option<Telemetry> = reader.read_rkyv()?;
    assert_eq!(owned.as_ref(), Some(&sample));

    Ok(())
}
```

### 3. Raw Bytes (No Serialization Dependencies)

Works with any feature set, including `default-features = false`:

```rust
use shmlock::{LockedSharedMemory, ShmError};

fn main() -> Result<(), ShmError> {
    let path = std::env::temp_dir().join("shmlock_quickstart_raw");
    let writer = LockedSharedMemory::create_or_replace(&path, 256)?;
    let reader = LockedSharedMemory::open(&path)?;

    writer.write_bytes(b"hello ipc")?;

    // Zero-copy inspection while holding the lock:
    let len = reader.with_bytes(|bytes| bytes.len())?;
    assert_eq!(len, Some(9));

    // Owned copy as Vec<u8>:
    let copied = reader.read_bytes()?;
    assert_eq!(copied.as_deref(), Some(&b"hello ipc"[..]));

    Ok(())
}
```

### 4. Standalone POSIX Named `Semaphore`

```rust
use shmlock::{Semaphore, ShmError};
use std::time::Duration;

fn main() -> Result<(), ShmError> {
    let sem = Semaphore::create_or_replace("/my_app_lock", 1)?;

    // RAII guard automatically calls `post()` when dropped, even on panic or early return.
    {
        let _guard = sem.lock()?;
        // Critical section across processes...
    }

    // Bounded lock acquisition:
    if let Some(_guard) = sem.try_lock_for(Duration::from_millis(100))? {
        println!("Acquired semaphore within timeout");
    }

    Ok(())
}
```

## Architecture & Memory Layout

Each backing file has a 48-byte, 16-byte-aligned atomic header (`ShmHeader`) followed by two 16-byte-aligned payload slots:

```text
Offset 0                       Offset 48                    Offset 48 + slot_stride
+------------------------------+----------------------------+----------------------------+
| ShmHeader (48 B, align 16)   | Payload Slot 0             | Payload Slot 1             |
|  - magic ("SHM1")            |  capacity bytes            |  capacity bytes            |
|  - version, lock_mode, state |  (padded to 16 B stride)   |  (padded to 16 B stride)   |
|  - active_slot, format       |                            |                            |
|  - reader_count              |                            |                            |
|  - slot_capacity, data_len   |                            |                            |
|  - sem_id, generation        |                            |                            |
+------------------------------+----------------------------+----------------------------+
```

- **Writer-fair RW locking (`RWLockedSharedMemory`):** Uses a classic three-semaphore protocol (`turnstile`, `resource`, `rc_mutex`) plus an atomic `reader_count` in the header. When a writer arrives, it acquires `turnstile` to block new readers from jumping ahead, waits for active readers to drain `resource`, writes into the inactive slot, flips `active_slot`, and releases both semaphores.
- **Format & mode validation:** Opening a `LockedSharedMemory` file as `RWLockedSharedMemory` (or vice versa) returns `ShmError::LockModeMismatch`. Reading a `postcard` payload with `read_rkyv` (or vice versa) returns `ShmError::FormatMismatch`. (`read_bytes` / `with_bytes` can inspect any payload format.)
- **Crash recovery:** As with all POSIX named semaphores, an uncatchable `SIGKILL` while a process holds a lock leaves the semaphore decremented. Creator `Drop` uses a bounded 250 ms wait before marking the segment closed so shutdown never hangs indefinitely. Use `create_or_replace` (rather than `create`) on restart to atomically replace stale files and unlink stale semaphores.

## Examples

The [`examples/`](examples/) directory contains runnable programs demonstrating each synchronization mode, serialization backend, and the standalone `Semaphore` API.

### 1. Exclusive IPC: `shm_writer` & `shm_reader`

- **Files:** [`examples/shm_writer.rs`](examples/shm_writer.rs), [`examples/shm_reader.rs`](examples/shm_reader.rs)
- **Required feature:** `postcard`
- **What it demonstrates:** Inter-process communication between a single producer process and a consumer process using `LockedSharedMemory` (exclusive semaphore lock) and `postcard` serialization over `/tmp/shared_memory` (1024-byte slot capacity).
  - `shm_writer` creates (or replaces) the segment, waits 1 second for a reader to attach, and then publishes 300 `MyStruct` messages spaced 10 ms apart.
  - `shm_reader` opens `/tmp/shared_memory` and loops continuously, reading `MyStruct` values and verifying an invariant (`(a * 11) % 10 == b`) to demonstrate that readers never observe torn or partial writes. It backs off briefly on `Ok(None)` (segment empty) and exits cleanly on `Err(ShmError::Closed)` when `shm_writer` finishes and drops its handle.

Run them in two separate terminals:

```bash
# Terminal 1 (start the writer first so the segment is created)
cargo run --example shm_writer --features postcard

# Terminal 2 (start the reader within ~1s while the writer is running)
cargo run --example shm_reader --features postcard
```

### 2. Multi-Threaded Writer & Multiple Concurrent Readers: `rwshm_writer` & `rwshm_reader`

- **Files:** [`examples/rwshm_writer.rs`](examples/rwshm_writer.rs), [`examples/rwshm_reader.rs`](examples/rwshm_reader.rs)
- **Required feature:** `postcard`
- **What it demonstrates:** Concurrent multi-threaded writing and multi-process reading using `RWLockedSharedMemory`.
  - `rwshm_writer` creates `/tmp/shared_memory` (1024-byte capacity), wraps the handle in an `Arc<RWLockedSharedMemory>`, and spawns **4 writer threads**. Each thread writes 100 `MyStruct` messages with randomized delays (100–1500 ms), synchronizing safely both across threads within the writer process and against external reader processes.
  - `rwshm_reader` takes an optional CLI argument for its display name (defaulting to `Reader_default`), opens `/tmp/shared_memory`, and polls `read::<MyStruct>()` with randomized delays (300–1600 ms). Multiple `rwshm_reader` instances can run simultaneously without blocking one another, while verifying data integrity and terminating cleanly once `rwshm_writer` exits (`ShmError::Closed`).

Run the writer and one or more readers in separate terminals:

```bash
# Terminal 1
cargo run --example rwshm_writer --features postcard

# Terminal 2
cargo run --example rwshm_reader --features postcard -- 1

# Terminal 3 (optional second concurrent reader)
cargo run --example rwshm_reader --features postcard -- 2
```

### 3. Zero-Copy Deserialization: `rkyv_zero_copy`

- **File:** [`examples/rkyv_zero_copy.rs`](examples/rkyv_zero_copy.rs)
- **Required feature:** `rkyv`
- **What it demonstrates:** Self-contained single-process example using `RWLockedSharedMemory` with `rkyv`:
  1. Creates `/tmp/shared_memory_rkyv_example` (1024-byte capacity) and opens a reader handle to it.
  2. Archives a `Telemetry` struct directly into the inactive 16-byte-aligned slot using `write_rkyv`.
  3. Reads the archived struct in place via `with_rkyv` (validated by `bytecheck`, zero copies, zero heap allocations).
  4. Deserializes an owned `Telemetry` value via `read_rkyv` and asserts equality with the original value.

Run with the `rkyv` feature enabled:

```bash
cargo run --example rkyv_zero_copy --features rkyv
```

### 4. Raw Bytes Without Serialization Features: `raw_bytes`

- **File:** [`examples/raw_bytes.rs`](examples/raw_bytes.rs)
- **Required feature:** None (works with `default = []`)
- **What it demonstrates:** Self-contained example using `RWLockedSharedMemory` without `postcard` or `rkyv`:
  1. Writes raw bytes via `write_bytes` and inspects them in place with zero-copy `with_bytes`.
  2. Publishes and parses a custom 12-byte binary frame via `read_bytes`.
  3. Verifies that an oversized write fails with `ShmError::BufferTooSmall` while preserving the previous payload, and that dropping the creator yields `ShmError::Closed`.

Run with:

```bash
cargo run --example raw_bytes
```

### 5. Standalone POSIX Named Semaphore: `tst_sem`

- **File:** [`examples/tst_sem.rs`](examples/tst_sem.rs)
- **Required feature:** None (works with `default = []`)
- **What it demonstrates:** Direct usage of `shmlock::Semaphore` outside of shared memory. It creates (or replaces) a counting semaphore `/xxxxx` with an initial value of `3` and calls `try_wait()` four times: the first three calls return `Ok(true)` as the count decrements from `3` to `0`, and the fourth returns `Ok(false)` without blocking.
  - *Platform note:* After each step, the example prints `sem.get_value()`. On **Linux**, this prints `Ok(3)`, `Ok(2)`, `Ok(1)`, `Ok(0)`. On **macOS**, `sem_getvalue` is not implemented by the OS, so `get_value()` returns `Err(ShmError::UnsupportedPlatform(...))`.

Run with:

```bash
cargo run --example tst_sem
```

## Error Handling

All fallible operations return `Result<T, ShmError>`. Common variants include:

| Variant | Meaning |
| --- | --- |
| `ShmError::Closed` | The creator dropped the shared memory segment. |
| `ShmError::Timeout` | Lock could not be acquired within the requested timeout (`*_timeout` methods). |
| `ShmError::BufferTooSmall` | Payload exceeds the segment's per-slot capacity (previous payload stays intact). |
| `ShmError::FormatMismatch` | Read method format does not match the last write format (`Raw`, `Postcard`, `Rkyv`). |
| `ShmError::LockModeMismatch` | Segment was opened with the wrong type (`LockedSharedMemory` vs `RWLockedSharedMemory`). |
| `ShmError::InvalidSemaphoreName` | Semaphore name violates POSIX or macOS `PSEMNAMLEN` (31-byte) naming rules. |
| `ShmError::UnsupportedPlatform` | Operation unavailable on the current OS (e.g., `Semaphore::get_value` on macOS). |
| `ShmError::Io` | Underlying OS / filesystem / `mmap` / semaphore error. |

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
