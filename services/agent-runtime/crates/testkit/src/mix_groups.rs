use std::collections::BTreeMap;
use std::num::NonZero;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::runtime_harness::{Recorded, recorded_telemetry};

pub struct Worker<'r> {
    pub recorded: &'r Recorded,
    pub number: usize,
}

pub struct FailedGroup {
    pub group: u64,
    pub panic: String,
    pub steps: Vec<String>,
}

pub type Steps = Arc<Mutex<Vec<String>>>;

pub fn each_group_on_a_worker<C: Send>(
    groups: u64,
    only: Option<u64>,
    empty: impl Fn() -> C + Sync,
    one: impl Fn(&Worker<'_>, u64, &mut C, &Steps) + Sync,
) -> Result<Vec<C>, FailedGroup> {
    let workers = std::thread::available_parallelism().map_or(1, NonZero::get);
    let next = AtomicU64::new(0);
    let failed = AtomicBool::new(false);
    let ends: Vec<(C, Option<FailedGroup>)> = std::thread::scope(|scope| {
        let started: Vec<_> = (0..workers)
            .map(|number| {
                let (next, failed, empty, one) = (&next, &failed, &empty, &one);
                scope.spawn(move || {
                    let recorded = recorded_telemetry();
                    let _installed = recorded.telemetry.install_scoped();
                    let worker = Worker {
                        recorded: &recorded,
                        number,
                    };
                    let mut cells = empty();
                    while !failed.load(Ordering::SeqCst) {
                        let group = next.fetch_add(1, Ordering::SeqCst);
                        if group >= groups {
                            break;
                        }
                        if only.is_some_and(|only| only != group) {
                            continue;
                        }
                        let steps: Steps = Arc::new(Mutex::new(Vec::new()));
                        let ran = catch_unwind(AssertUnwindSafe(|| {
                            one(&worker, group, &mut cells, &steps);
                        }));
                        if let Err(panic) = ran {
                            failed.store(true, Ordering::SeqCst);
                            let panic = panic
                                .downcast_ref::<String>()
                                .cloned()
                                .or_else(|| {
                                    panic.downcast_ref::<&str>().map(|text| (*text).to_owned())
                                })
                                .unwrap_or_default();
                            let steps =
                                steps.lock().unwrap_or_else(PoisonError::into_inner).clone();
                            return (
                                cells,
                                Some(FailedGroup {
                                    group,
                                    panic,
                                    steps,
                                }),
                            );
                        }
                    }
                    (cells, None)
                })
            })
            .collect();
        started
            .into_iter()
            .map(|worker| {
                worker
                    .join()
                    .expect("a worker catches the panic of each of its groups")
            })
            .collect()
    });
    let mut cells = Vec::new();
    let mut first: Option<FailedGroup> = None;
    for (of_worker, failure) in ends {
        cells.push(of_worker);
        if let Some(failure) = failure
            && first
                .as_ref()
                .is_none_or(|first| failure.group < first.group)
        {
            first = Some(failure);
        }
    }
    match first {
        Some(failure) => Err(failure),
        None => Ok(cells),
    }
}

pub fn summed(counts: impl IntoIterator<Item = BTreeMap<String, u64>>) -> BTreeMap<String, u64> {
    let mut all = BTreeMap::new();
    for of_worker in counts {
        for (cell, count) in of_worker {
            *all.entry(cell).or_default() += count;
        }
    }
    all
}
