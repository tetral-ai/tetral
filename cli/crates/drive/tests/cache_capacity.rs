mod support;
use drive::cache::{EXPIRES_UNREAD, EXPIRY_INTERVAL, KEPT_AFTER_READ, LISTING_SPACING, Limits};
use protocol::field::Sha256;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use drive::state::Write;
use support::cache::*;
use support::{Env, NO_TASK, RESULT_WAIT, Records, outcome};

const CAPACITY: u64 = 10_000;

fn limits() -> Limits {
    Limits {
        capacity: CAPACITY,
        eviction_interval: Duration::from_secs(1),
        ..Limits::default()
    }
}

struct Sequence(u64);

impl Sequence {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

fn blobs(root: &Path) -> HashMap<String, u64> {
    fs::read_dir(root.join("cache/blobs"))
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let size = entry.metadata().ok()?.len();
            Some((entry.file_name().into_string().unwrap(), size))
        })
        .collect()
}

fn read_long_ago(root: &Path, hash: &Sha256) {
    let blob = root.join("cache/blobs").join(hash.as_str());
    let before = SystemTime::now() - KEPT_AFTER_READ - Duration::from_secs(1);
    fs::File::options()
        .write(true)
        .open(blob)
        .unwrap()
        .set_modified(before)
        .unwrap();
}

async fn read_whole(cache: &drive::cache::ContentCache, hash: &Sha256, size: usize) -> Vec<u8> {
    let mut file = cache.read(needed("sess_a", hash, size)).await.unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    bytes
}

fn held_bytes(root: &Path) -> u64 {
    blobs(root).values().sum()
}

struct Watch {
    stop: Arc<AtomicBool>,
    most: Option<std::thread::JoinHandle<u64>>,
}

impl Watch {
    fn start(root: &Path) -> Watch {
        let stop = Arc::new(AtomicBool::new(false));
        let (root, stopped) = (root.to_path_buf(), stop.clone());
        let most = std::thread::spawn(move || {
            let mut most = 0;
            while !stopped.load(Ordering::Acquire) {
                most = most.max(held_bytes(&root));
            }
            most.max(held_bytes(&root))
        });
        Watch {
            stop,
            most: Some(most),
        }
    }

    fn most(mut self) -> u64 {
        self.stop.store(true, Ordering::Release);
        self.most.take().unwrap().join().unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_never_hold_more_than_the_capacity_keep_every_recent_read_held_and_leave_out_only_what_has_no_room()
 {
    let (mut held_at_once, mut left_out) = (0, 0);
    for seed in [0x5eed_0001_u64, 0x5eed_0002, 0x5eed_0003] {
        let root = tempfile::tempdir().unwrap();
        let stub = Arc::new(Stub::default());
        let clock = TestClock::default();
        let cache = cache_with_limits(root.path(), stub.clone(), &clock, plenty(), limits());
        let mut sequence = Sequence(seed);
        let contents: Vec<Vec<u8>> = (0..24)
            .map(|index| {
                let size = 400 + sequence.below(2_600) as usize;
                vec![b'a' + (index % 26) as u8; size]
                    .into_iter()
                    .chain(format!("{index}").into_bytes())
                    .collect()
            })
            .collect();
        let hashes: Vec<Sha256> = contents.iter().map(|bytes| sha256(bytes)).collect();
        for (hash, bytes) in hashes.iter().zip(&contents) {
            stub.serve(hash, bytes);
        }
        let watch = Watch::start(root.path());
        let mut protected: HashSet<String> = HashSet::new();
        for round in 0..12 {
            let picked: Vec<usize> = (0..1 + sequence.below(6))
                .map(|_| sequence.below(contents.len() as u64) as usize)
                .collect();
            let reads: Vec<_> = picked
                .iter()
                .map(|&index| {
                    let cache = cache.clone();
                    let (hash, size) = (hashes[index].clone(), contents[index].len());
                    tokio::spawn(async move { read_whole(&cache, &hash, size).await })
                })
                .collect();
            for (read, &index) in reads.into_iter().zip(&picked) {
                assert!(
                    read.await.unwrap() == contents[index],
                    "seed {seed:#x} round {round}: a read of {index} gave other bytes"
                );
            }
            let held = blobs(root.path());
            let total: u64 = held.values().sum();
            assert!(
                total <= CAPACITY,
                "seed {seed:#x} round {round}: {total} bytes held"
            );
            for name in &protected {
                assert!(
                    held.contains_key(name),
                    "seed {seed:#x} round {round}: a blob read within the protection was deleted"
                );
            }
            for &index in &picked {
                let name = hashes[index].as_str();
                if held.contains_key(name) {
                    protected.insert(name.to_owned());
                    continue;
                }
                left_out += 1;
                let size = contents[index].len() as u64;
                assert!(
                    total + size > CAPACITY,
                    "seed {seed:#x} round {round}: a read of {size} bytes was left out of {total} held bytes"
                );
            }
            held_at_once = held_at_once.max(held.len());
            let ending: Vec<String> = protected
                .iter()
                .filter(|_| sequence.below(2) == 0)
                .cloned()
                .collect();
            for name in ending {
                read_long_ago(root.path(), &Sha256::new(name.clone()).unwrap());
                protected.remove(&name);
            }
            clock.advance(LISTING_SPACING + Duration::from_secs(1));
        }
        let most = watch.most();
        assert!(
            most <= CAPACITY,
            "seed {seed:#x}: {most} bytes were held at one moment"
        );
    }
    assert!(
        held_at_once > 1 && left_out > 0,
        "the reads held {held_at_once} blobs at once and left {left_out} out; want both a full cache and reads beyond it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_within_the_protection_beyond_the_capacity_all_read_and_the_blobs_never_hold_more_than_it()
 {
    let root = tempfile::tempdir().unwrap();
    let stub = Arc::new(Stub::default());
    let clock = TestClock::default();
    let cache = cache_with_limits(root.path(), stub.clone(), &clock, plenty(), limits());
    let contents: Vec<Vec<u8>> = (0..6_u8).map(|index| vec![b'p' + index; 3_000]).collect();
    let hashes: Vec<Sha256> = contents.iter().map(|bytes| sha256(bytes)).collect();
    for (hash, bytes) in hashes.iter().zip(&contents) {
        stub.serve(hash, bytes);
    }
    let names = |held: &[usize]| -> HashSet<String> {
        held.iter()
            .map(|&index| hashes[index].as_str().to_owned())
            .collect()
    };
    let watch = Watch::start(root.path());
    for (hash, bytes) in hashes.iter().zip(&contents) {
        assert!(read_whole(&cache, hash, bytes.len()).await == *bytes);
        let held = held_bytes(root.path());
        assert!(held <= CAPACITY, "protected bytes {held} > {CAPACITY}");
    }
    let held = blobs(root.path());
    assert_eq!(
        held.keys().cloned().collect::<HashSet<_>>(),
        names(&[0, 1, 2]),
        "the blobs read first within the protection stay and the later ones find no room"
    );
    assert_eq!(held.values().sum::<u64>(), 9_000);
    for (hash, bytes) in hashes.iter().zip(&contents) {
        assert!(read_whole(&cache, hash, bytes.len()).await == *bytes);
    }
    assert_eq!(
        stub.started().len(),
        9,
        "no held blob was downloaded again and each blob left out was"
    );
    assert_eq!(
        blobs(root.path()).keys().cloned().collect::<HashSet<_>>(),
        names(&[0, 1, 2])
    );

    for (age, hash) in hashes[..2].iter().enumerate() {
        let blob = root.path().join("cache/blobs").join(hash.as_str());
        let before = SystemTime::now() - KEPT_AFTER_READ - Duration::from_secs(100 - age as u64);
        fs::File::options()
            .write(true)
            .open(blob)
            .unwrap()
            .set_modified(before)
            .unwrap();
    }
    clock.advance(LISTING_SPACING + Duration::from_secs(1));
    assert!(read_whole(&cache, &hashes[3], 3_000).await == contents[3]);
    assert_eq!(
        blobs(root.path()).keys().cloned().collect::<HashSet<_>>(),
        names(&[1, 2, 3]),
        "a read with no room deletes the blob read longest ago, past its protection, and no other"
    );
    assert!(read_whole(&cache, &hashes[4], 3_000).await == contents[4]);
    assert_eq!(
        blobs(root.path()).keys().cloned().collect::<HashSet<_>>(),
        names(&[2, 3, 4])
    );
    assert!(read_whole(&cache, &hashes[5], 3_000).await == contents[5]);
    assert_eq!(
        blobs(root.path()).keys().cloned().collect::<HashSet<_>>(),
        names(&[2, 3, 4]),
        "with every held blob within its protection a further read is left out"
    );
    assert_eq!(stub.started().len(), 12);
    let most = watch.most();
    assert!(most <= CAPACITY, "{most} bytes were held at one moment");
}

#[tokio::test]
async fn accepted_content_enters_the_blobs_only_within_the_capacity_and_reads_the_same_either_way()
{
    let records = Records::start();
    let mut env = Env::with_cache(
        plenty(),
        Limits {
            capacity: 8,
            ..Limits::default()
        },
    );
    let session = env.session("sess_a", Write::default(), true).await;
    for (path, content) in [("a", "first"), ("b", "second")] {
        env.stub.content(content);
        session.write(path, content, NO_TASK).await;
        let point = session.sync_point(None, RESULT_WAIT, None);
        env.call().await.uploaded();
        env.call().await.accepted();
        assert_eq!(outcome(point).await.committed, 1);
        assert_eq!(
            blobs(env.root.path()),
            HashMap::from([(support::sha256(b"first"), 5)]),
            "after the accepted write of {path}"
        );
    }
    assert_eq!(session.read("a").await.unwrap(), "first");
    assert_eq!(session.read("b").await.unwrap(), "second");
    assert_eq!(
        blobs(env.root.path()),
        HashMap::from([(support::sha256(b"first"), 5)])
    );
    assert!(
        records
            .lines()
            .iter()
            .all(|line| line["event"] != "drive.cache_adoption_failed")
    );
    assert_eq!(
        fs::read_dir(env.root.path().join("cache/tmp"))
            .unwrap()
            .count(),
        0
    );
    session.sync.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blob_unread_for_seven_days_expires_with_space_and_capacity_to_spare() {
    let root = tempfile::tempdir().unwrap();
    let stub = Arc::new(Stub::default());
    let clock = TestClock::default();
    let cache = cache_with_limits(
        root.path(),
        stub.clone(),
        &clock,
        plenty(),
        Limits {
            eviction_interval: Duration::from_secs(1),
            ..Limits::default()
        },
    );
    let (old, recent) = (
        b"read eight days ago".to_vec(),
        b"read six days ago".to_vec(),
    );
    let (old_hash, recent_hash) = (sha256(&old), sha256(&recent));
    stub.serve(&old_hash, &old);
    stub.serve(&recent_hash, &recent);
    read_whole(&cache, &old_hash, old.len()).await;
    read_whole(&cache, &recent_hash, recent.len()).await;
    let day = Duration::from_secs(24 * 60 * 60);
    for (hash, ago) in [(&old_hash, 8 * day), (&recent_hash, 6 * day)] {
        fs::File::options()
            .write(true)
            .open(root.path().join("cache/blobs").join(hash.as_str()))
            .unwrap()
            .set_modified(SystemTime::now() - ago)
            .unwrap();
    }
    assert!(EXPIRES_UNREAD > 6 * day && EXPIRES_UNREAD < 8 * day);
    clock.advance(EXPIRY_INTERVAL);
    within("the blob unread for eight days deleted", || {
        !blobs(root.path()).contains_key(old_hash.as_str())
    })
    .await;
    assert!(blobs(root.path()).contains_key(recent_hash.as_str()));
}

#[tokio::test]
async fn clean_deletes_every_blob_a_recent_read_included() {
    let root = tempfile::tempdir().unwrap();
    let stub = Arc::new(Stub::default());
    let clock = TestClock::default();
    let cache = cache_with_limits(root.path(), stub.clone(), &clock, plenty(), limits());
    let contents = [b"first".to_vec(), b"second".to_vec()];
    for bytes in &contents {
        stub.serve(&sha256(bytes), bytes);
        read_whole(&cache, &sha256(bytes), bytes.len()).await;
    }
    let cleaned = cache.clean().await.unwrap();
    assert_eq!((cleaned.blobs, cleaned.bytes), (2, 11));
    assert!(blobs(root.path()).is_empty());
    assert!(read_whole(&cache, &sha256(&contents[0]), 5).await == contents[0]);
    assert_eq!(stub.started().len(), 3);
}
