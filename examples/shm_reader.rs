use serde::{Deserialize, Serialize};
use shmlock::{LockedSharedMemory, ShmError};
use std::time::Duration;

#[derive(Serialize, Deserialize, Debug)]
struct MyStruct {
    a: u16,
    b: i32,
    c: String,
}

fn main() {
    let shared_memory_reader =
        match LockedSharedMemory::open("/tmp/shared_memory") {
            Ok(sm) => sm,
            Err(e) => {
                eprintln!("Failed to open shared memory: {}", e);
                return;
            }
        };

    'x: loop {
        //println!("Program 2: try to read from shared memory: ");
        match shared_memory_reader.read::<MyStruct>() {
            Ok(Some(read_data)) => {
                println!(
                    "Program 2: Read from shared memory: {:?}",
                    read_data
                );
                if (read_data.a as i32 * 11 % 10) != read_data.b {
                    eprintln!(
                        "------------> Error Program 2: Read from shared memory: {:?}",
                        read_data
                    );
                    break 'x;
                }
            }
            Ok(None) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(ShmError::Closed) => {
                println!(
                    "Program 2: Shared memory no longer available"
                );
                break;
            }
            Err(e) => {
                eprintln!("Failed to read from shared memory: {}", e);
                break;
            }
        }
    }
}
