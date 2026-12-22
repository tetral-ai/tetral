use serde_json::{Value, json};

use crate::ports::script_port::{DriveSync, DriveSyncEntry};

const MOST_ENTRIES: usize = 100;
const LARGEST_OBJECT: usize = 65_536;
const LISTS: usize = 3;
const TOTAL_NAMES: [&str; LISTS] = ["unmounted_total", "rejected_total", "not_synced_total"];

fn count(entries: usize) -> i64 {
    i64::try_from(entries).unwrap_or(i64::MAX)
}

fn total_of(stated: Option<i64>, entries: &[DriveSyncEntry]) -> i64 {
    stated.unwrap_or(count(entries.len()))
}

#[derive(Debug)]
struct Entry {
    entry: DriveSyncEntry,
    size: usize,
}

impl Entry {
    fn of(entry: DriveSyncEntry) -> Entry {
        let value: Value = serde_json::from_str(&entry.entry).unwrap_or(Value::Null);
        Entry {
            entry,
            size: value.to_string().len(),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Listed {
    entries: [usize; LISTS],
    bytes: usize,
}

impl Listed {
    fn with(mut self, list: usize, entry: &Entry) -> Listed {
        self.entries[list] += 1;
        self.bytes += entry.size;
        self
    }
}

#[derive(Debug, Default)]
pub struct DriveSyncAccumulator {
    reported: Option<Reported>,
}

#[derive(Debug, Default)]
struct Reported {
    committed: i64,
    deleted: i64,
    totals: [i64; LISTS],
    entries: [Vec<Entry>; LISTS],
    closed_by_size: [bool; LISTS],
}

impl DriveSyncAccumulator {
    pub fn add(&mut self, call: DriveSync) {
        let reported = self.reported.get_or_insert_default();
        reported.committed = reported.committed.saturating_add(call.committed);
        reported.deleted = reported.deleted.saturating_add(call.deleted);
        let totals = [
            total_of(call.unmounted_total, &call.unmounted),
            total_of(call.rejected_total, &call.rejected),
            total_of(call.not_synced_total, &call.not_synced),
        ];
        for (held, more) in reported.totals.iter_mut().zip(totals) {
            *held = held.saturating_add(more);
        }
        for (list, entries) in [call.unmounted, call.rejected, call.not_synced]
            .into_iter()
            .enumerate()
        {
            reported.extend(list, entries);
        }
    }

    pub fn take(&mut self) -> Option<DriveSync> {
        self.reported.take().map(Reported::shortened)
    }
}

impl Reported {
    fn left_out(&self, listed: &Listed) -> [Option<i64>; LISTS] {
        let mut stated = self.totals.map(Some);
        for (total, entries) in stated.iter_mut().zip(listed.entries) {
            *total = total.filter(|total| *total > count(entries));
        }
        stated
    }

    fn size_with(&self, listed: &Listed) -> usize {
        let mut object = json!({
            "committed": self.committed,
            "deleted": self.deleted,
            "unmounted": [],
            "rejected": [],
            "not_synced": [],
        });
        for (name, total) in TOTAL_NAMES.into_iter().zip(self.left_out(listed)) {
            if let (Some(total), Some(fields)) = (total, object.as_object_mut()) {
                fields.insert(name.to_owned(), json!(total));
            }
        }
        let commas: usize = listed
            .entries
            .iter()
            .map(|entries| entries.saturating_sub(1))
            .sum();
        object.to_string().len() + listed.bytes + commas
    }

    fn listed_before(&self, list: usize) -> Listed {
        self.entries[..list]
            .iter()
            .enumerate()
            .flat_map(|(held, entries)| entries.iter().map(move |entry| (held, entry)))
            .fold(Listed::default(), |listed, (held, entry)| {
                listed.with(held, entry)
            })
    }

    fn extend(&mut self, list: usize, entries: Vec<DriveSyncEntry>) {
        if self.closed_by_size[..=list].contains(&true) {
            return;
        }
        let mut listed = self.listed_before(list + 1);
        for entry in entries {
            if self.entries[list].len() >= MOST_ENTRIES {
                return;
            }
            let entry = Entry::of(entry);
            listed = listed.with(list, &entry);
            if self.size_with(&listed) > LARGEST_OBJECT {
                self.closed_by_size[list] = true;
                return;
            }
            self.entries[list].push(entry);
        }
    }

    fn kept(&self) -> Listed {
        let mut kept = Listed::default();
        for (list, entries) in self.entries.iter().enumerate() {
            for entry in entries {
                let tried = kept.with(list, entry);
                if self.size_with(&tried) > LARGEST_OBJECT {
                    return kept;
                }
                kept = tried;
            }
            if self.closed_by_size[list] {
                return kept;
            }
        }
        kept
    }

    fn shortened(self) -> DriveSync {
        let kept = self.kept();
        let [unmounted_total, rejected_total, not_synced_total] = self.left_out(&kept);
        let mut lists = self.entries.into_iter().zip(kept.entries);
        let mut next = || -> Vec<DriveSyncEntry> {
            lists
                .next()
                .map(|(entries, kept)| {
                    entries
                        .into_iter()
                        .take(kept)
                        .map(|held| held.entry)
                        .collect()
                })
                .unwrap_or_default()
        };
        DriveSync {
            committed: self.committed,
            deleted: self.deleted,
            unmounted: next(),
            rejected: next(),
            not_synced: next(),
            unmounted_total,
            rejected_total,
            not_synced_total,
        }
    }
}

pub fn merged(calls: Vec<DriveSync>) -> Option<DriveSync> {
    let mut accumulated = DriveSyncAccumulator::default();
    for call in calls {
        accumulated.add(call);
    }
    accumulated.take()
}
