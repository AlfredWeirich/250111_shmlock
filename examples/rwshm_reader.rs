use rand::Rng;
use serde::{Deserialize, Serialize};
use shmlock::{RWLockedSharedMemory, ShmError};
use std::env;

#[derive(Serialize, Deserialize, Debug)]
struct MyStruct {
    a: u16,
    b: i32,
    c: String,
}

fn main() {
    let name: String =
        env::args().nth(1).unwrap_or_else(|| "default".to_string());
    let name = format!("Reader_{}", name);

    let shared_memory_reader =
        match RWLockedSharedMemory::open("/tmp/shared_memory") {
        Ok(sm) => sm,
        Err(e) => {
            eprintln!("Failed to open shared memory: {}", e);
            return;
        }
    };
    let mut rng = rand::rng();

    'x: loop {
        match shared_memory_reader.read::<MyStruct>() {
            Ok(Some(read_data)) => {
                println!(
                    "{}: Read from shared memory: {:?}",
                    name, read_data
                );
                if (read_data.a as i32 * 11 % 10) != read_data.b {
                    eprintln!(
                        "------------> Error {}: Read from shared memory: {:?}",
                        name, read_data
                    );
                    break 'x;
                }
            }
            Ok(None) => {
                // No data written yet; retry after short pause.
            }
            Err(ShmError::Closed) => {
                println!(
                    "{}: Shared memory no longer available",
                    name
                );
                break;
            }
            Err(e) => {
                eprintln!("Failed to read from shared memory: {}", e);
                break;
            }
        }

        // simulate some work in the reader-process
        let sleep_duration = rng.random_range(300..=1600);
        std::thread::sleep(std::time::Duration::from_millis(
            sleep_duration,
        ));
    }
}
