//! The cache's bound on its blobs' bytes, its protection of recent reads,
//! its expiry and its cleaning, through real files and the owner's clock.
mod support;
use drive::cache::{EXPIRES_UNREAD, EXPIRY_INTERVAL, KEPT_AFTER_READ, LISTING_SPACING, Limits};
use protocol::field::Sha256;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use support::cache::*;

const CAPACITY: u64 = 10_000;

fn limits() -> Limits {
    Limits {
        capacity: CAPACITY,
        eviction_interval: Duration::from_secs(1),
        ..Limits::default()
    }
}

/// A seeded generator, so that a failing sequence can be run again.
struct Sequence(u64);

impl Sequence {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

/// Each blob's name and size; a blob deleted while it is read is left out.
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

/// Sets the blob's last read time to just past the protection of a read.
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

/// Moves the owner's clock past the listing spacing and its next eviction,
/// then waits until its blobs hold at most the capacity or only blobs read
/// within the protection.
async fn evicted(root: &Path, clock: &TestClock, protected: &HashSet<String>) {
    clock.advance(LISTING_SPACING + Duration::from_secs(1));
    within("the eviction after the clock's move", || {
        let held = blobs(root);
        held.values().sum::<u64>() <= CAPACITY || held.keys().all(|name| protected.contains(name))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_keep_the_blobs_within_the_capacity_and_every_recent_read() {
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
                protected.insert(hashes[index].as_str().to_owned());
            }
            evicted(root.path(), &clock, &protected).await;
            let held = blobs(root.path());
            for name in &protected {
                assert!(
                    held.contains_key(name),
                    "seed {seed:#x} round {round}: a blob read within the protection was deleted"
                );
            }
            // Some protections end before the next round.
            let ending: Vec<String> = protected
                .iter()
                .filter(|_| sequence.below(2) == 0)
                .cloned()
                .collect();
            for name in ending {
                read_long_ago(root.path(), &Sha256::new(name.clone()).unwrap());
                protected.remove(&name);
            }
        }
        protected.clear();
        for name in blobs(root.path()).keys() {
            read_long_ago(root.path(), &Sha256::new(name.clone()).unwrap());
        }
        evicted(root.path(), &clock, &protected).await;
        let total: u64 = blobs(root.path()).values().sum();
        assert!(
            total <= CAPACITY,
            "seed {seed:#x}: {total} bytes held once no read is recent"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_within_the_protection_beyond_the_capacity_all_read_and_stay_until_it_ends() {
    let root = tempfile::tempdir().unwrap();
    let stub = Arc::new(Stub::default());
    let clock = TestClock::default();
    let cache = cache_with_limits(root.path(), stub.clone(), &clock, plenty(), limits());
    let contents: Vec<Vec<u8>> = (0..6_u8).map(|index| vec![b'p' + index; 3_000]).collect();
    let hashes: Vec<Sha256> = contents.iter().map(|bytes| sha256(bytes)).collect();
    for (hash, bytes) in hashes.iter().zip(&contents) {
        stub.serve(hash, bytes);
    }
    let mut protected = HashSet::new();
    for (hash, bytes) in hashes.iter().zip(&contents) {
        assert!(read_whole(&cache, hash, bytes.len()).await == *bytes);
        protected.insert(hash.as_str().to_owned());
    }
    // One more blob, whose protection ends at once, shows when an eviction
    // has run over the protected ones.
    let unprotected = b"read long ago".to_vec();
    let unprotected_hash = sha256(&unprotected);
    stub.serve(&unprotected_hash, &unprotected);
    read_whole(&cache, &unprotected_hash, unprotected.len()).await;
    read_long_ago(root.path(), &unprotected_hash);
    clock.advance(LISTING_SPACING + Duration::from_secs(1));
    within("the blob read long ago evicted", || {
        !blobs(root.path()).contains_key(unprotected_hash.as_str())
    })
    .await;
    let held = blobs(root.path());
    assert_eq!(
        held.keys().cloned().collect::<HashSet<_>>(),
        protected,
        "every blob read within the protection is held"
    );
    assert_eq!(held.values().sum::<u64>(), 18_000);
    for (hash, bytes) in hashes.iter().zip(&contents) {
        assert!(read_whole(&cache, hash, bytes.len()).await == *bytes);
    }
    assert_eq!(
        stub.started().len(),
        7,
        "no protected blob was downloaded again"
    );

    // The protections end oldest first: the first three reads are deleted.
    for (age, hash) in hashes.iter().enumerate() {
        let blob = root.path().join("cache/blobs").join(hash.as_str());
        let before = SystemTime::now() - KEPT_AFTER_READ - Duration::from_secs(100 - age as u64);
        fs::File::options()
            .write(true)
            .open(blob)
            .unwrap()
            .set_modified(before)
            .unwrap();
    }
    evicted(root.path(), &clock, &HashSet::new()).await;
    let mut kept: Vec<String> = blobs(root.path()).into_keys().collect();
    kept.sort();
    let mut newest: Vec<String> = hashes[3..]
        .iter()
        .map(|hash| hash.as_str().to_owned())
        .collect();
    newest.sort();
    assert_eq!(kept, newest);
    assert!(read_whole(&cache, &hashes[0], 3_000).await == contents[0]);
    assert_eq!(stub.started().len(), 8);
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
