use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

pub fn unique_number() -> u64 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}
