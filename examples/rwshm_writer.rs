use rand::Rng;
use serde::{Deserialize, Serialize};
use shmlock::RWLockedSharedMemory;
use std::sync::Arc;
use std::thread;

#[derive(Serialize, Deserialize, Debug)]
struct MyStruct {
    a: u16,
    b: i32,
    c: String,
}

fn main() {
    let shared_memory = match RWLockedSharedMemory::create_or_replace(
        "/tmp/shared_memory",
        1024,
    ) {
        Ok(sm) => Arc::new(sm),
        Err(e) => {
            eprintln!("Failed to create shared memory: {}", e);
            return;
        }
    };

    let mut handles = vec![];

    for thread_id in 0..4 {
        // Spawn 4 threads
        let shared_memory = Arc::clone(&shared_memory);

        let handle = thread::spawn(move || {
            let mut rng = rand::rng();
            for run_nr in 0..100 {
                // Create a random number generator
                let data = MyStruct {
                    a: (run_nr + thread_id * 1000) as u16,
                    b: (run_nr * 11 % 10),
                    c: format!(
                        "Thread {} writing {}",
                        thread_id, run_nr
                    ),
                };

                if let Err(e) = shared_memory.write(&data) {
                    eprintln!(
                        "Thread {}: Failed to write to shared memory: {}",
                        thread_id, e
                    );
                    return;
                }

                println!(
                    "Thread {}: Written to shared memory: {:?}",
                    thread_id, data
                );

                // simulate some working in the thread
                let sleep_duration = rng.random_range(100..=1500);
                std::thread::sleep(std::time::Duration::from_millis(
                    sleep_duration,
                ));
            }
        });

        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap(); // Ensure all threads complete
    }

    println!("All threads finished writing to shared memory.");
}
