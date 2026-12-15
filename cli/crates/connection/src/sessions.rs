use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use protocol::connection::LostChange;
use protocol::id::{Id, SafeId};
use protocol::local::SessionEntry;
use protocol::ports::{
    Close, ConnectionPort, Drives, KeptReply, Prepare, ProbeRequest, ProbeSlot, ReportSink,
    SessionFactory, SessionHandle, ToolCall,
};
use tokio::sync::mpsc;

use crate::owner::Message;
use crate::probe_slots::Requester;

pub const RECORDS_MAX: usize = 128;

#[derive(Debug)]
pub(crate) enum PortMessage {
    Slot(Requester),
    Withdraw(Requester),
    Free,
    RecordGone(SafeId),
    TasksGone(SafeId),
    TaskStaged(Duration),
    TaskUnstaged(Duration),
    TaskStarted(Option<Duration>),
    TaskEnded,
    TaskRefused,
    KeepLostChanges(Vec<LostChange>, Kept),
    OwnerIdle(SafeId, u64),
}

pub(crate) struct Kept(pub KeptReply);

impl std::fmt::Debug for Kept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("kept reply")
    }
}

pub(crate) struct Port {
    pub mailbox: mpsc::UnboundedSender<Message>,
}

impl Port {
    fn send(&self, message: PortMessage) {
        let _ = self.mailbox.send(Message::Port(message));
    }
}

impl ConnectionPort for Port {
    fn probe_slot(&self, session_id: &SafeId, request: ProbeRequest) {
        self.send(PortMessage::Slot((session_id.clone(), request)));
    }

    fn probe_slot_withdraw(&self, session_id: &SafeId, request: ProbeRequest) {
        self.send(PortMessage::Withdraw((session_id.clone(), request)));
    }

    fn probe_slot_free(&self) {
        self.send(PortMessage::Free);
    }

    fn record_gone(&self, session_id: &SafeId) {
        self.send(PortMessage::RecordGone(session_id.clone()));
    }

    fn tasks_gone(&self, session_id: &SafeId) {
        self.send(PortMessage::TasksGone(session_id.clone()));
    }

    fn task_staged(&self, staged: Duration) {
        self.send(PortMessage::TaskStaged(staged));
    }

    fn task_unstaged(&self, staged: Duration) {
        self.send(PortMessage::TaskUnstaged(staged));
    }

    fn task_started(&self, staged: Option<Duration>) {
        self.send(PortMessage::TaskStarted(staged));
    }

    fn task_ended(&self) {
        self.send(PortMessage::TaskEnded);
    }

    fn task_refused(&self) {
        self.send(PortMessage::TaskRefused);
    }

    fn keep_lost_changes(&self, entries: Vec<LostChange>, kept: KeptReply) {
        self.send(PortMessage::KeepLostChanges(entries, Kept(kept)));
    }

    fn owner_idle(&self, session_id: &SafeId, received: u64) {
        self.send(PortMessage::OwnerIdle(session_id.clone(), received));
    }
}

pub(crate) struct SessionsView {
    pub owners: Vec<Arc<dyn SessionHandle>>,
    pub staged: Vec<SessionEntry>,
}

struct Owned {
    handle: Arc<dyn SessionHandle>,
    record: bool,
    routed: u64,
}

pub(crate) struct Owners {
    factory: Arc<dyn SessionFactory>,
    port: Arc<dyn ConnectionPort>,
    reports: Arc<dyn ReportSink>,
    records_max: usize,
    owners: BTreeMap<SafeId, Owned>,
}

impl Owners {
    pub fn new(
        factory: Arc<dyn SessionFactory>,
        port: Arc<dyn ConnectionPort>,
        reports: Arc<dyn ReportSink>,
        records_max: usize,
    ) -> Owners {
        Owners {
            factory,
            port,
            reports,
            records_max,
            owners: BTreeMap::new(),
        }
    }

    pub fn full_for(&self, session_id: &SafeId) -> bool {
        let records = self.owners.values().filter(|owned| owned.record).count();
        !self
            .owners
            .get(session_id)
            .is_some_and(|owned| owned.record)
            && records >= self.records_max
    }

    pub fn prepare(&mut self, session_id: SafeId, prepare: Prepare) {
        let owned = self
            .owners
            .entry(session_id.clone())
            .or_insert_with(|| Owned {
                handle: self
                    .factory
                    .create(session_id, self.port.clone(), self.reports.clone()),
                record: false,
                routed: 0,
            });
        owned.record = true;
        owned.routed += 1;
        owned.handle.prepare(prepare);
    }

    pub fn close(&mut self, session_id: &SafeId, close: Close) {
        let owned = self
            .owners
            .entry(session_id.clone())
            .or_insert_with(|| Owned {
                handle: self.factory.create(
                    session_id.clone(),
                    self.port.clone(),
                    self.reports.clone(),
                ),
                record: false,
                routed: 0,
            });
        owned.routed += 1;
        owned.handle.close(close);
    }

    pub fn drives(&mut self, session_id: &SafeId, drives: Drives) {
        if let Some(owned) = self.owners.get_mut(session_id) {
            owned.routed += 1;
            owned.handle.drives(drives);
        }
    }

    pub fn idle(&mut self, session_id: &SafeId, received: u64) {
        let ends = self
            .owners
            .get(session_id)
            .is_some_and(|owned| !owned.record && owned.routed == received);
        if ends && let Some(owned) = self.owners.remove(session_id) {
            owned.handle.end();
        }
    }

    pub fn owns(&self, session_id: &str) -> bool {
        SafeId::new(session_id)
            .ok()
            .is_some_and(|session_id| self.owners.contains_key(&session_id))
    }

    pub fn tool(&mut self, call: ToolCall) {
        let owned = SafeId::new(call.session_id.as_str())
            .ok()
            .and_then(|session_id| self.owners.get_mut(&session_id));
        match owned {
            Some(owned) => {
                owned.routed += 1;
                owned.handle.tool(call);
            }
            None => self.factory.unbound_tool(call, self.reports.clone()),
        }
    }

    pub fn answer(&self, (session_id, request): &Requester, answer: ProbeSlot) {
        if let Some(owned) = self.owners.get(session_id) {
            owned.handle.probe_slot(*request, answer);
        }
    }

    pub fn connection_ended(&self, connection_id: &Id) {
        for owned in self.owners.values() {
            owned.handle.connection_ended(connection_id.clone());
        }
    }

    pub fn shutdown(&self) -> BTreeSet<SafeId> {
        for owned in self.owners.values() {
            owned.handle.shutdown();
        }
        self.owners.keys().cloned().collect()
    }

    pub fn record_gone(&mut self, session_id: &SafeId) {
        if let Some(owned) = self.owners.get_mut(session_id) {
            owned.record = false;
        }
    }

    pub fn handles(&self) -> Vec<Arc<dyn SessionHandle>> {
        self.owners
            .values()
            .map(|owned| owned.handle.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use protocol::ports::{EntriesReply, ReportId, Submission};

    use super::*;

    #[derive(Default)]
    struct Calls(Mutex<Vec<&'static str>>);

    struct Recording(Arc<Calls>);

    impl SessionHandle for Recording {
        fn prepare(&self, _: Prepare) {
            self.0.0.lock().unwrap().push("prepare");
        }
        fn close(&self, _: Close) {
            self.0.0.lock().unwrap().push("close");
        }
        fn drives(&self, _: Drives) {}
        fn tool(&self, _: ToolCall) {}
        fn probe_slot(&self, _: ProbeRequest, _: ProbeSlot) {}
        fn connection_ended(&self, _: Id) {}
        fn shutdown(&self) {}
        fn entries(&self, reply: EntriesReply) {
            reply(Vec::new());
        }
        fn end(&self) {
            self.0.0.lock().unwrap().push("end");
        }
    }

    struct Factory(Arc<Calls>);

    impl SessionFactory for Factory {
        fn create(
            &self,
            _: SafeId,
            _: Arc<dyn ConnectionPort>,
            _: Arc<dyn ReportSink>,
        ) -> Arc<dyn SessionHandle> {
            Arc::new(Recording(self.0.clone()))
        }
        fn unbound_tool(&self, _: ToolCall, _: Arc<dyn ReportSink>) {}
    }

    struct NoReports;

    impl ReportSink for NoReports {
        fn submit(&self, _: Submission) -> ReportId {
            ReportId(0)
        }
        fn cancel(&self, _: ReportId) {}
        fn add_final(&self, _: ReportId, _: Id) {}
    }

    fn id(value: &str) -> Id {
        Id::new(value).unwrap()
    }

    fn close() -> Close {
        Close {
            traceparent: None,
            connection_id: id("conn_1"),
            message_id: id("msg_close"),
            binding_id: id("bind_1"),
        }
    }

    #[test]
    fn an_owner_without_a_record_ends_only_once_it_has_taken_every_routed_instruction() {
        let calls = Arc::new(Calls::default());
        let (mailbox, _messages) = mpsc::unbounded_channel();
        let mut owners = Owners::new(
            Arc::new(Factory(calls.clone())),
            Arc::new(Port { mailbox }),
            Arc::new(NoReports),
            RECORDS_MAX,
        );
        let session = SafeId::new("sess_1").unwrap();
        owners.close(&session, close());
        owners.close(&session, close());
        owners.idle(&session, 1);
        assert!(owners.owns("sess_1"));
        owners.idle(&session, 2);
        assert!(!owners.owns("sess_1"));
        assert_eq!(*calls.0.lock().unwrap(), ["close", "close", "end"]);

        let other = SafeId::new("sess_2").unwrap();
        owners.close(&other, close());
        let payload = serde_json::json!({
            "session_id": "sess_2", "binding_id": "bind_1", "cwd": "/project",
            "drives": [], "drive_exclude": [],
        });
        owners.prepare(
            other.clone(),
            Prepare {
                connection_id: id("conn_1"),
                message_id: id("msg_prepare"),
                addressed_connection_id: id("conn_1"),
                payload: serde_json::from_value(payload).unwrap(),
                fingerprint: "a".repeat(64),
                traceparent: None,
            },
        );
        owners.idle(&other, 2);
        assert!(owners.owns("sess_2"));
    }
}
