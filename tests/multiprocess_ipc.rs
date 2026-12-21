use shmlock::{LockedSharedMemory, RWLockedSharedMemory, ShmError};
use std::{
    env, io,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

static MP_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn unique_ipc_path(label: &str) -> String {
    let id = MP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    env::temp_dir()
        .join(format!("rw_shm_mp_{pid}_{id}_{label}"))
        .to_string_lossy()
        .into_owned()
}

fn open_when_published(path: &str, timeout: Duration) -> Result<RWLockedSharedMemory, String> {
    let deadline = Instant::now() + timeout;
    loop {
        match RWLockedSharedMemory::open(path) {
            Ok(shm) => return Ok(shm),
            Err(ShmError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                if Instant::now() >= deadline {
                    return Err(format!("timed out waiting for {path}"));
                }
                thread::sleep(Duration::from_millis(2));
            }
            // Any other error (e.g. missing semaphore after file appeared, or
            // partial header) would indicate a publication race!
            Err(other) => {
                return Err(format!(
                    "unexpected open error (publication race?): {other}"
                ));
            }
        }
    }
}

fn open_locked_when_published(path: &str, timeout: Duration) -> Result<LockedSharedMemory, String> {
    let deadline = Instant::now() + timeout;
    loop {
        match LockedSharedMemory::open(path) {
            Ok(shm) => return Ok(shm),
            Err(ShmError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                if Instant::now() >= deadline {
                    return Err(format!("timed out waiting for {path}"));
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(other) => {
                return Err(format!(
                    "unexpected locked open error (publication race?): {other}"
                ));
            }
        }
    }
}

#[test]
fn child_worker_entrypoint() {
    let Ok(role) = env::var("SHM_MP_ROLE") else {
        return;
    };
    let path = env::var("SHM_MP_PATH").expect("missing SHM_MP_PATH");

    match role.as_str() {
        "raw_reader" => {
            let shm = open_when_published(&path, Duration::from_secs(5))
                .expect("child raw_reader failed to open");
            let mut seen = 0usize;
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match shm.with_bytes(|bytes| {
                    assert_eq!(bytes.len(), 8);
                    let a = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
                    let b = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
                    assert_eq!(b, a.wrapping_mul(0x9E37_79B9));
                }) {
                    Ok(Some(())) => {
                        seen += 1;
                    }
                    Ok(None) => {}
                    Err(ShmError::Closed) => break,
                    Err(e) => panic!("unexpected read error in child: {e}"),
                }
                assert!(
                    Instant::now() < deadline,
                    "child raw_reader timed out waiting for Closed"
                );
                thread::sleep(Duration::from_micros(300));
            }
            assert!(seen > 0, "child reader observed zero messages");
        }
        "raw_writer" => {
            let shm = open_when_published(&path, Duration::from_secs(5))
                .expect("child raw_writer failed to open");
            for seq in 1..=80u32 {
                let mut frame = [0u8; 8];
                frame[0..4].copy_from_slice(&seq.to_le_bytes());
                frame[4..8].copy_from_slice(&seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
                shm.write_bytes(&frame).expect("child write_bytes failed");
                thread::sleep(Duration::from_micros(250));
            }
        }
        "raw_writer_until_closed" => {
            let shm = open_when_published(&path, Duration::from_secs(5))
                .expect("child raw_writer_until_closed failed to open");
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut seq = 1u32;
            loop {
                let mut frame = [0u8; 8];
                frame[0..4].copy_from_slice(&seq.to_le_bytes());
                frame[4..8].copy_from_slice(&seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
                match shm.write_bytes(&frame) {
                    Ok(()) => {
                        seq = seq.wrapping_add(1);
                    }
                    Err(ShmError::Closed) => break,
                    Err(e) => {
                        panic!("unexpected write error in child: {e}")
                    }
                }
                assert!(
                    Instant::now() < deadline,
                    "child raw_writer_until_closed timed out waiting for Closed"
                );
                thread::sleep(Duration::from_micros(250));
            }
        }
        #[cfg(feature = "postcard")]
        "postcard_reader" => {
            #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
            struct IpcMsg {
                seq: u32,
                check: u32,
                label: String,
            }

            let shm = open_when_published(&path, Duration::from_secs(5))
                .expect("child postcard_reader failed to open");
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(msg) = shm.read::<IpcMsg>().unwrap() {
                    assert_eq!(msg.check, msg.seq ^ 0xA5A5_5A5A);
                    assert_eq!(msg.label, format!("ipc-{}", msg.seq));
                    return;
                }
                assert!(Instant::now() < deadline, "postcard_reader timeout");
                thread::sleep(Duration::from_millis(1));
            }
        }
        #[cfg(feature = "rkyv")]
        "rkyv_reader" => {
            #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug)]
            struct ZeroCopyMsg {
                id: u64,
                metric: f64,
                name: String,
            }

            let shm = open_when_published(&path, Duration::from_secs(5))
                .expect("child rkyv_reader failed to open");
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some((id, name_ok)) = shm
                    .with_rkyv::<ZeroCopyMsg, _>(|arch| {
                        (
                            arch.id.to_native(),
                            arch.name.as_str() == "cross-process-zero-copy",
                        )
                    })
                    .unwrap()
                {
                    assert_eq!(id, 77_777);
                    assert!(name_ok);
                    return;
                }
                assert!(Instant::now() < deadline, "rkyv_reader timeout");
                thread::sleep(Duration::from_millis(1));
            }
        }
        "locked_reader" => {
            let shm = open_locked_when_published(&path, Duration::from_secs(5))
                .expect("child locked_reader failed to open");
            let mut seen = 0usize;
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match shm.with_bytes(|bytes| {
                    assert_eq!(bytes.len(), 8);
                    let a = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
                    let b = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
                    assert_eq!(b, a.wrapping_mul(0x9E37_79B9));
                }) {
                    Ok(Some(())) => {
                        seen += 1;
                    }
                    Ok(None) => {}
                    Err(ShmError::Closed) => break,
                    Err(e) => panic!("unexpected locked read error in child: {e}"),
                }
                assert!(
                    Instant::now() < deadline,
                    "child locked_reader timed out waiting for Closed"
                );
                thread::sleep(Duration::from_micros(300));
            }
            assert!(seen > 0, "child locked_reader observed zero messages");
        }
        "locked_writer" => {
            let shm = open_locked_when_published(&path, Duration::from_secs(5))
                .expect("child locked_writer failed to open");
            for seq in 1..=60u32 {
                let mut frame = [0u8; 8];
                frame[0..4].copy_from_slice(&seq.to_le_bytes());
                frame[4..8].copy_from_slice(&seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
                shm.write_bytes(&frame)
                    .expect("child locked write_bytes failed");
                thread::sleep(Duration::from_micros(250));
            }
        }
        other => panic!("unknown SHM_MP_ROLE: {other}"),
    }
}

fn spawn_worker(role: &str, path: &str) -> std::process::Child {
    let exe = env::current_exe().expect("failed to resolve test binary");
    Command::new(exe)
        .arg("--exact")
        .arg("child_worker_entrypoint")
        .arg("--nocapture")
        .env("SHM_MP_ROLE", role)
        .env("SHM_MP_PATH", path)
        .spawn()
        .expect("failed to spawn child worker process")
}

#[test]
fn multiprocess_startup_race_rw_and_clean_close() {
    let path = unique_ipc_path("raw_ipc");

    // Spawn 2 reader processes BEFORE `create` is called so they actively poll
    // `open()` while `create()` publishes the file and semaphores.
    let mut reader1 = spawn_worker("raw_reader", &path);
    let mut reader2 = spawn_worker("raw_reader", &path);

    thread::sleep(Duration::from_millis(10));
    let creator = RWLockedSharedMemory::create(&path, 128).expect("parent create failed");

    // Parent writes an initial frame so readers always have at least one frame.
    let init_seq = 10_000u32;
    let mut frame = [0u8; 8];
    frame[0..4].copy_from_slice(&init_seq.to_le_bytes());
    frame[4..8].copy_from_slice(&init_seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
    creator.write_bytes(&frame).unwrap();

    // Spawn a separate writer child process writing concurrently with parent.
    let mut writer_child = spawn_worker("raw_writer", &path);

    for seq in 20_000..20_040u32 {
        let mut f = [0u8; 8];
        f[0..4].copy_from_slice(&seq.to_le_bytes());
        f[4..8].copy_from_slice(&seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
        creator.write_bytes(&f).unwrap();
        thread::sleep(Duration::from_micros(250));
    }

    assert!(writer_child.wait().unwrap().success());

    // Give readers a brief window to read at least one message before closing.
    thread::sleep(Duration::from_millis(15));
    drop(creator);

    assert!(reader1.wait().unwrap().success());
    assert!(reader2.wait().unwrap().success());
}

#[test]
fn multiprocess_writer_and_reader_stop_on_creator_close() {
    let path = unique_ipc_path("writer_stops_on_close");
    let creator = RWLockedSharedMemory::create(&path, 128).expect("parent create failed");

    let init_seq = 1u32;
    let mut frame = [0u8; 8];
    frame[0..4].copy_from_slice(&init_seq.to_le_bytes());
    frame[4..8].copy_from_slice(&init_seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
    creator.write_bytes(&frame).unwrap();

    let mut writer_child = spawn_worker("raw_writer_until_closed", &path);
    let mut reader_child = spawn_worker("raw_reader", &path);

    // Let both child writer and child reader run concurrently for a bit.
    thread::sleep(Duration::from_millis(40));

    // Dropping creator marks the segment closed; child writer must observe
    // `Closed` instead of resurrecting `STATE_READY`, so both children exit.
    drop(creator);

    assert!(writer_child.wait().unwrap().success());
    assert!(reader_child.wait().unwrap().success());
}

#[test]
fn multiprocess_locked_ipc_roundtrip_and_close() {
    let path = unique_ipc_path("locked_ipc");

    // Spawn reader before `create()` to verify startup publication safety for LockedSharedMemory.
    let mut reader_child = spawn_worker("locked_reader", &path);
    thread::sleep(Duration::from_millis(10));

    let creator = LockedSharedMemory::create(&path, 128).expect("parent locked create failed");

    let init_seq = 500u32;
    let mut frame = [0u8; 8];
    frame[0..4].copy_from_slice(&init_seq.to_le_bytes());
    frame[4..8].copy_from_slice(&init_seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
    creator.write_bytes(&frame).unwrap();

    let mut writer_child = spawn_worker("locked_writer", &path);

    for seq in 1000..1030u32 {
        let mut f = [0u8; 8];
        f[0..4].copy_from_slice(&seq.to_le_bytes());
        f[4..8].copy_from_slice(&seq.wrapping_mul(0x9E37_79B9).to_le_bytes());
        creator.write_bytes(&f).unwrap();
        thread::sleep(Duration::from_micros(250));
    }

    assert!(writer_child.wait().unwrap().success());
    thread::sleep(Duration::from_millis(15));
    drop(creator);

    assert!(reader_child.wait().unwrap().success());
}

#[cfg(feature = "postcard")]
#[test]
fn multiprocess_postcard_roundtrip() {
    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct IpcMsg {
        seq: u32,
        check: u32,
        label: String,
    }

    let path = unique_ipc_path("postcard_ipc");
    let creator = RWLockedSharedMemory::create(&path, 256).unwrap();
    let mut child = spawn_worker("postcard_reader", &path);

    creator
        .write(&IpcMsg {
            seq: 1337,
            check: 1337 ^ 0xA5A5_5A5A,
            label: "ipc-1337".into(),
        })
        .unwrap();

    assert!(child.wait().unwrap().success());
}

#[cfg(feature = "rkyv")]
#[test]
fn multiprocess_rkyv_zero_copy() {
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug)]
    struct ZeroCopyMsg {
        id: u64,
        metric: f64,
        name: String,
    }

    let path = unique_ipc_path("rkyv_ipc");
    let creator = RWLockedSharedMemory::create(&path, 256).unwrap();
    let mut child = spawn_worker("rkyv_reader", &path);

    creator
        .write_rkyv(&ZeroCopyMsg {
            id: 77_777,
            metric: 99.5,
            name: "cross-process-zero-copy".into(),
        })
        .unwrap();

    assert!(child.wait().unwrap().success());
}
