use protocol::id::Id;

#[derive(Debug, Default)]
pub struct Heartbeats {
    latest: Option<(Id, i64)>,
    acknowledged: i64,
}

impl Heartbeats {
    pub fn admit(&mut self, message_id: &Id, seq: i64) -> bool {
        if let Some((latest, latest_seq)) = &self.latest
            && (latest == message_id || seq <= *latest_seq)
        {
            return false;
        }
        self.latest = Some((message_id.clone(), seq));
        true
    }

    pub fn is_latest(&self, seq: i64) -> bool {
        self.latest
            .as_ref()
            .is_some_and(|(_, latest_seq)| *latest_seq == seq)
    }

    pub fn acknowledge(&mut self, seq: i64) -> bool {
        if seq > self.acknowledged {
            self.acknowledged = seq;
            true
        } else {
            false
        }
    }
}
