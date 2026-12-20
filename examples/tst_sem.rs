use shmlock::Semaphore;

fn main() {
    let sem = Semaphore::create_or_replace("/xxxxx", 3)
        .expect("Semaphore create");
    println!("Val: {:?}", sem.get_value());

    let try_val = sem.try_wait();
    println!("TRY: {:?}", try_val);
    println!("Val: {:?}", sem.get_value());

    let try_val = sem.try_wait();
    println!("TRY: {:?}", try_val);
    println!("Val: {:?}", sem.get_value());

    let try_val = sem.try_wait();
    println!("TRY: {:?}", try_val);
    println!("Val: {:?}", sem.get_value());

    let try_val = sem.try_wait();
    println!("TRY: {:?}", try_val);
    println!("Val: {:?}", sem.get_value());
}
