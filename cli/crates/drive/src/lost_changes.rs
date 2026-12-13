use std::collections::{BTreeMap, BTreeSet};

use protocol::connection::{LOST_CHANGE_PATHS_MAX, LostChange, LostChanges};
use protocol::field::{List, PositiveInt, Unique};
use protocol::id::Id;
use protocol::path::DrivePath;

pub const BODY_MAX_BYTES: usize = protocol::connection::MESSAGE_MAX_BYTES;

pub fn entries(
    request_message_id: &Id,
    abandoned: impl IntoIterator<Item = (String, String)>,
) -> Vec<LostChange> {
    let mut drives: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (drive, path) in abandoned {
        drives.entry(drive).or_default().insert(path);
    }
    drives
        .into_iter()
        .filter_map(|(drive, paths)| {
            Some(LostChange {
                request_message_id: request_message_id.clone(),
                drive_id: Id::new(drive).ok()?,
                paths_total: PositiveInt::new(paths.len() as i64)?,
                paths: Unique(
                    paths
                        .into_iter()
                        .filter_map(|path| DrivePath::new(path).ok())
                        .take(LOST_CHANGE_PATHS_MAX)
                        .collect(),
                ),
            })
        })
        .collect()
}

pub fn fit(
    entries: &[LostChange],
    size: impl Fn(Option<&LostChanges>) -> usize,
) -> Option<LostChanges> {
    let fits = |list: &LostChanges| size(Some(list)) <= BODY_MAX_BYTES;
    let mut kept = List(Vec::new());
    for entry in entries {
        kept.0.push(LostChange {
            paths: Unique(Vec::new()),
            ..entry.clone()
        });
        if !fits(&kept) {
            kept.0.pop();
            break;
        }
    }
    'paths: for (index, entry) in entries.iter().enumerate().take(kept.0.len()) {
        for path in entry.paths.iter() {
            kept.0[index].paths.0.push(path.clone());
            if !fits(&kept) {
                kept.0[index].paths.0.pop();
                break 'paths;
            }
        }
    }
    (!kept.0.is_empty()).then_some(kept)
}
