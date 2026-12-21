use shmlock::{RWLockedSharedMemory, ShmError};

fn main() -> Result<(), ShmError> {
    let path = std::env::temp_dir().join("shared_memory_raw_bytes_example");

    // Works with `default = []` — no `postcard` or `rkyv` feature required.
    let writer = RWLockedSharedMemory::create_or_replace(&path, 64)?;
    let reader = RWLockedSharedMemory::open(&path)?;

    // 1. Write unstructured UTF-8 / binary bytes directly into the inactive slot.
    writer.write_bytes(b"hello raw shared memory")?;

    // 2. Zero-copy inspection directly in mapped memory while holding a shared read lock.
    if let Some((len, text)) = reader.with_bytes(|slice| {
        let preview = String::from_utf8_lossy(slice).into_owned();
        (slice.len(), preview)
    })? {
        println!("Zero-copy view ({len} bytes): {text}");
    }

    // 3. Write a custom binary frame (e.g., 4-byte sequence number + 8-byte f64 value).
    let seq: u32 = 7;
    let value: f64 = 42.25;
    let mut frame = [0u8; 12];
    frame[0..4].copy_from_slice(&seq.to_le_bytes());
    frame[4..12].copy_from_slice(&value.to_le_bytes());
    writer.write_bytes(&frame)?;

    // 4. Owned read into Vec<u8> if you need the bytes outside the read lock.
    if let Some(bytes) = reader.read_bytes()? {
        let parsed_seq = u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes"));
        let parsed_val = f64::from_le_bytes(bytes[4..12].try_into().expect("8 bytes"));
        println!("Owned binary frame: seq={parsed_seq}, value={parsed_val}");
    }

    // 5. Failed oversized write leaves the previously published frame intact.
    let oversized = [0u8; 128];
    match writer.write_bytes(&oversized) {
        Err(ShmError::BufferTooSmall { needed, capacity }) => {
            println!(
                "Rejected oversized write ({needed} > {capacity} bytes); previous data intact"
            );
        }
        other => println!("Unexpected result: {other:?}"),
    }

    assert_eq!(reader.read_bytes()?.as_deref(), Some(&frame[..]));

    // 6. Dropping the creator marks the segment closed for all readers.
    drop(writer);
    assert!(matches!(reader.read_bytes(), Err(ShmError::Closed)));
    println!("Segment closed cleanly.");

    Ok(())
}
