use serde_json::{Value, json};

use crate::ports::script_port::{DriveSync, DriveSyncEntry};

const MOST_ENTRIES: usize = 100;
const LARGEST_OBJECT: usize = 65_536;

fn total_of(stated: Option<i64>, entries: &[DriveSyncEntry]) -> i64 {
    stated.unwrap_or(i64::try_from(entries.len()).unwrap_or(i64::MAX))
}

fn value_of(entry: &DriveSyncEntry) -> Value {
    serde_json::from_str(&entry.entry).unwrap_or(Value::Null)
}

fn size_of(sync: &DriveSync, totals: [Option<i64>; 3]) -> usize {
    let list =
        |entries: &[DriveSyncEntry]| -> Vec<Value> { entries.iter().map(value_of).collect() };
    let mut object = json!({
        "committed": sync.committed,
        "deleted": sync.deleted,
        "unmounted": list(&sync.unmounted),
        "rejected": list(&sync.rejected),
        "not_synced": list(&sync.not_synced),
    });
    for (name, total) in ["unmounted_total", "rejected_total", "not_synced_total"]
        .into_iter()
        .zip(totals)
    {
        if let (Some(total), Some(fields)) = (total, object.as_object_mut()) {
            fields.insert(name.to_owned(), json!(total));
        }
    }
    object.to_string().len()
}

pub fn merged(calls: Vec<DriveSync>) -> Option<DriveSync> {
    if calls.is_empty() {
        return None;
    }
    let mut whole = DriveSync::default();
    let mut totals = [0_i64; 3];
    for call in calls {
        whole.committed = whole.committed.saturating_add(call.committed);
        whole.deleted = whole.deleted.saturating_add(call.deleted);
        totals[0] = totals[0].saturating_add(total_of(call.unmounted_total, &call.unmounted));
        totals[1] = totals[1].saturating_add(total_of(call.rejected_total, &call.rejected));
        totals[2] = totals[2].saturating_add(total_of(call.not_synced_total, &call.not_synced));
        whole.unmounted.extend(call.unmounted);
        whole.rejected.extend(call.rejected);
        whole.not_synced.extend(call.not_synced);
    }
    whole.unmounted.truncate(MOST_ENTRIES);
    whole.rejected.truncate(MOST_ENTRIES);
    whole.not_synced.truncate(MOST_ENTRIES);
    let stated = |kept: &DriveSync| {
        let left_out = |total: i64, entries: &[DriveSyncEntry]| {
            (total > i64::try_from(entries.len()).unwrap_or(i64::MAX)).then_some(total)
        };
        [
            left_out(totals[0], &kept.unmounted),
            left_out(totals[1], &kept.rejected),
            left_out(totals[2], &kept.not_synced),
        ]
    };
    let mut kept = DriveSync {
        committed: whole.committed,
        deleted: whole.deleted,
        ..DriveSync::default()
    };
    let candidates = whole
        .unmounted
        .into_iter()
        .map(|entry| (0, entry))
        .chain(whole.rejected.into_iter().map(|entry| (1, entry)))
        .chain(whole.not_synced.into_iter().map(|entry| (2, entry)));
    for (list, entry) in candidates {
        let mut tried = kept.clone();
        match list {
            0 => tried.unmounted.push(entry),
            1 => tried.rejected.push(entry),
            _ => tried.not_synced.push(entry),
        }
        if size_of(&tried, stated(&tried)) > LARGEST_OBJECT {
            break;
        }
        kept = tried;
    }
    let [unmounted_total, rejected_total, not_synced_total] = stated(&kept);
    kept.unmounted_total = unmounted_total;
    kept.rejected_total = rejected_total;
    kept.not_synced_total = not_synced_total;
    Some(kept)
}
