use rkyv::{Archive, Deserialize, Serialize};
use shmlock::RWLockedSharedMemory;

#[derive(Archive, Serialize, Deserialize, Debug, PartialEq)]
struct Telemetry {
    seq: u64,
    temperature_c: f64,
    label: String,
}

fn main() {
    let path = std::env::temp_dir().join("shared_memory_rkyv_example");
    let writer = RWLockedSharedMemory::create_or_replace(&path, 1024)
        .expect("failed to create shared memory");
    let reader = RWLockedSharedMemory::open(&path).expect("failed to open shared memory");

    let sample = Telemetry {
        seq: 42,
        temperature_c: 23.75,
        label: "sensor-alpha".to_string(),
    };

    writer
        .write_rkyv(&sample)
        .expect("failed to write rkyv payload");

    // Zero-copy read directly from the mapped memory while holding the read lock:
    let summary = reader
        .with_rkyv::<Telemetry, _>(|archived| {
            format!(
                "seq={}, temp={}, label={}",
                archived.seq, archived.temperature_c, archived.label
            )
        })
        .expect("failed to access rkyv payload")
        .expect("expected data");
    println!("Zero-copy archived view: {summary}");

    // Owned deserialization if you need the value outside the lock:
    let owned: Telemetry = reader
        .read_rkyv()
        .expect("failed to deserialize rkyv payload")
        .expect("expected data");
    assert_eq!(owned, sample);
    println!("Owned deserialized value: {owned:?}");
}
