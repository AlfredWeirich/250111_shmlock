use serde::{Deserialize, Serialize};
use shmlock::LockedSharedMemory;

#[derive(Serialize, Deserialize, Debug)]
struct MyStruct {
    a: u16,
    b: i32,
    c: String,
}

fn main() {
    let path = std::env::temp_dir().join("shmlock_example_locked");
    let shared_memory = match LockedSharedMemory::create_or_replace(&path, 1024) {
        Ok(sm) => sm,
        Err(e) => {
            eprintln!("Failed to create shared memory: {}", e);
            return;
        }
    };
    std::thread::sleep(std::time::Duration::from_millis(1000));
    for run_nr in 0..300 {
        let data = MyStruct {
            a: run_nr as u16,
            b: (run_nr * 11 % 10),
            c: format!("Hello, shared memory! {}", run_nr),
        };
        if let Err(e) = shared_memory.write(&data) {
            eprintln!("Failed to write to shared memory: {}", e);
            return;
        }
        println!("Program 1: Written to shared memory: {:?}", data);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}
