use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::sync::Arc;

pub(crate) type Syncer = Arc<dyn Fn(&File) -> io::Result<()> + Send + Sync>;

pub(crate) fn disk() -> Syncer {
    Arc::new(File::sync_all)
}

#[derive(Default)]
pub(crate) struct ContentSyncs(HashMap<(String, i64), Generations>);

#[derive(Default, Clone, Copy)]
struct Generations {
    written: u64,
    synced: Option<u64>,
}

impl ContentSyncs {
    pub(crate) fn wrote(&mut self, drive: &str, file_id: i64) {
        self.0
            .entry((drive.to_owned(), file_id))
            .or_default()
            .written += 1;
    }

    pub(crate) fn unsynced(&self, drive: &str, file_id: i64) -> Option<u64> {
        let generations = self
            .0
            .get(&(drive.to_owned(), file_id))
            .copied()
            .unwrap_or_default();
        (generations.synced != Some(generations.written)).then_some(generations.written)
    }

    pub(crate) fn synced(&mut self, drive: &str, file_id: i64, generation: u64) {
        self.0
            .entry((drive.to_owned(), file_id))
            .or_default()
            .synced = Some(generation);
    }

    pub(crate) fn forget(&mut self, drive: &str, file_id: i64) {
        self.0.remove(&(drive.to_owned(), file_id));
    }

    pub(crate) fn forget_drive(&mut self, drive: &str) {
        self.0.retain(|(each, _), _| each != drive);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

#[cfg(test)]
mod tests {
    use super::ContentSyncs;

    #[test]
    fn a_write_during_a_sync_leaves_the_file_unsynced() {
        let mut syncs = ContentSyncs::default();
        syncs.wrote("drive_a", 1);
        let begun = syncs.unsynced("drive_a", 1).unwrap();
        syncs.wrote("drive_a", 1);
        syncs.synced("drive_a", 1, begun);
        assert!(syncs.unsynced("drive_a", 1).is_some());
    }
}
