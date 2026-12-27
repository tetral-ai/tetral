use std::time::Duration;

use observe::{Ms, RecordEnum};
use protocol::errors::{ErrorBody, ErrorCode};
use protocol::id::Id;

use crate::http::{Answer, Failure};
use crate::ready::Ungranted;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    LeaseExpired,
    StaleConnection,
    ConnectionConflict,
    Refused,
    Disconnect,
    Replaced,
    StagingFull,
    ReportMemory,
}

impl RecordEnum for End {
    fn record_str(&self) -> &'static str {
        match self {
            End::LeaseExpired => "lease_expired",
            End::StaleConnection => "stale_connection",
            End::ConnectionConflict => "connection_conflict",
            End::Refused => "refused",
            End::Disconnect => "disconnect",
            End::Replaced => "replaced",
            End::StagingFull => "staging_full",
            End::ReportMemory => "report_memory",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamState {
    Live,
    Waiting,
    Resuming,
}

impl RecordEnum for StreamState {
    fn record_str(&self) -> &'static str {
        match self {
            StreamState::Live => "live",
            StreamState::Waiting => "waiting",
            StreamState::Resuming => "resuming",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Acknowledged,
    Ungranted(Ungranted),
    Refused(ErrorCode),
    Failed(Failure),
}

impl Outcome {
    pub fn of(answer: &Answer, granted: Result<Duration, Ungranted>) -> Outcome {
        match (answer, granted) {
            (Answer::Success(_), Ok(_)) => Outcome::Acknowledged,
            (Answer::Success(_), Err(why)) => Outcome::Ungranted(why),
            (Answer::Refused(ErrorBody { code, .. }), _) => Outcome::Refused(*code),
            (Answer::Failed(failure), _) => Outcome::Failed(*failure),
        }
    }

    fn refusal(self) -> Option<Refusal> {
        match self {
            Outcome::Refused(code) => Some(Refusal(code)),
            _ => None,
        }
    }
}

impl RecordEnum for Outcome {
    fn record_str(&self) -> &'static str {
        match self {
            Outcome::Acknowledged => "acknowledged",
            Outcome::Ungranted(Ungranted::Expired) => "acknowledged_expired",
            Outcome::Ungranted(Ungranted::Invalid) => "invalid",
            Outcome::Refused(_) => "refused",
            Outcome::Failed(Failure::Network) => "network",
            Outcome::Failed(Failure::Timeout) => "timeout",
            Outcome::Failed(Failure::Redirect) => "redirect",
            Outcome::Failed(Failure::Server) => "server_error",
            Outcome::Failed(Failure::Unreadable | Failure::Sink(_)) => "unreadable",
        }
    }
}

struct Refusal(ErrorCode);

impl RecordEnum for Refusal {
    fn record_str(&self) -> &'static str {
        self.0.as_str()
    }
}

#[derive(Debug, Default)]
pub struct Lease {
    granted: Option<Grant>,
    challenges: u64,
    latest: Option<Challenge>,
    follows_a_loss: bool,
}

#[derive(Debug)]
pub struct Grant {
    pub seq: i64,
    pub message: Id,
    pub first_send: Duration,
    pub confirmed: Duration,
    pub deadline: Duration,
}

#[derive(Debug)]
struct Challenge {
    seq: i64,
    message: Id,
    received: Duration,
    sends: u64,
    last_send: Option<Duration>,
    answers: u64,
    last_answer: Option<Outcome>,
}

impl Lease {
    pub fn challenged(&mut self, seq: i64, message: Id, now: Duration) {
        self.challenges += 1;
        self.latest = Some(Challenge {
            seq,
            message,
            received: now,
            sends: 0,
            last_send: None,
            answers: 0,
            last_answer: None,
        });
    }

    pub fn sent(&mut self, seq: i64, now: Duration) {
        if let Some(latest) = self.latest.as_mut().filter(|latest| latest.seq == seq) {
            latest.sends += 1;
            latest.last_send = Some(now);
        }
    }

    pub fn answered(&mut self, seq: i64, outcome: Outcome) {
        if let Some(latest) = self.latest.as_mut().filter(|latest| latest.seq == seq) {
            latest.answers += 1;
            latest.last_answer = Some(outcome);
        }
    }

    pub fn granted(&mut self, connection: &Id, grant: Grant) {
        if self
            .latest
            .as_ref()
            .is_some_and(|latest| latest.seq > grant.seq)
        {
            self.challenges = 1;
        } else {
            self.challenges = 0;
            self.latest = None;
        }
        if self.follows_a_loss && grant.seq > 0 {
            self.follows_a_loss = false;
            observe::info!(
                "connection.recovery_renewed",
                connection.id = observe::Id(connection.as_str()),
                message.id = observe::Id(grant.message.as_str()),
                heartbeat.seq = grant.seq
            );
        }
        self.granted = Some(grant);
    }

    fn lost(&self, connection: &Id, end: End, stream: StreamState, now: Duration) -> bool {
        let Some(granted) = &self.granted else {
            return false;
        };
        let latest = self.latest.as_ref();
        let last_answer = latest.and_then(|latest| latest.last_answer);
        observe::warn!(
            "connection.lost",
            connection.id = observe::Id(connection.as_str()),
            message.id = observe::Id(granted.message.as_str()),
            connection.end = end,
            connection.stream = stream,
            lease.seq = granted.seq,
            lease.since_send_ms = Ms::between(granted.first_send, now),
            lease.since_confirmed_ms = Ms::between(granted.confirmed, now),
            lease.overdue_ms =
                (now >= granted.deadline).then(|| Ms::between(granted.deadline, now)),
            heartbeat.challenges = self.challenges,
            heartbeat.seq = latest.map(|latest| latest.seq),
            heartbeat.message_id = latest.map(|latest| observe::Id(latest.message.as_str())),
            heartbeat.since_received_ms = latest.map(|latest| Ms::between(latest.received, now)),
            heartbeat.sends = latest.map(|latest| latest.sends),
            heartbeat.since_send_ms = latest
                .and_then(|latest| latest.last_send)
                .map(|sent| Ms::between(sent, now)),
            heartbeat.answers = latest.map(|latest| latest.answers),
            heartbeat.last_answer = last_answer,
            heartbeat.refusal = last_answer.and_then(Outcome::refusal)
        );
        true
    }
}

#[derive(Debug, Default)]
pub struct Losses {
    lost: Option<Id>,
    outage: Option<Outage>,
}

#[derive(Debug)]
struct Outage {
    since: Duration,
    attempts: u64,
    scheduled: Option<Ms>,
    elapsed: Option<Ms>,
}

impl Losses {
    pub fn given_up(
        &mut self,
        lease: &Lease,
        connection: &Id,
        end: End,
        stream: StreamState,
        now: Duration,
    ) {
        if lease.lost(connection, end, stream, now) {
            self.lost = Some(connection.clone());
            self.outage = Some(Outage {
                since: now,
                attempts: 0,
                scheduled: None,
                elapsed: None,
            });
        }
    }

    pub fn attempt(&mut self, from: Duration, at: Duration, now: Duration) {
        let (Some(lost), Some(outage)) = (&self.lost, &mut self.outage) else {
            return;
        };
        let (scheduled, elapsed) = (Ms::between(from, at), Ms::between(from, now));
        outage.attempts += 1;
        outage.scheduled = Some(scheduled);
        outage.elapsed = Some(elapsed);
        if outage.attempts.is_power_of_two() {
            observe::info!(
                "connection.reconnect_started",
                connection.id = observe::Id(lost.as_str()),
                reconnect.attempt = outage.attempts,
                reconnect.scheduled_ms = scheduled,
                reconnect.elapsed_ms = elapsed
            );
        }
    }

    pub fn online(&mut self, lease: &mut Lease, connection: &Id, ready: &Id, now: Duration) {
        let (Some(lost), Some(outage)) = (&self.lost, self.outage.take()) else {
            return;
        };
        lease.follows_a_loss = true;
        observe::info!(
            "connection.recovered",
            connection.id = observe::Id(connection.as_str()),
            message.id = observe::Id(ready.as_str()),
            connection.lost_id = observe::Id(lost.as_str()),
            reconnect.offline_ms = Ms::between(outage.since, now),
            reconnect.attempts = outage.attempts,
            reconnect.scheduled_ms = outage.scheduled,
            reconnect.elapsed_ms = outage.elapsed
        );
    }

    pub fn late_answer(
        &self,
        connection: &Id,
        seq: i64,
        message: &Id,
        first_send: Duration,
        outcome: Outcome,
        now: Duration,
    ) {
        let nothing_heard = matches!(
            outcome,
            Outcome::Failed(Failure::Network | Failure::Timeout)
        );
        if nothing_heard || self.lost.as_ref() != Some(connection) {
            return;
        }
        observe::info!(
            "connection.late_answer",
            connection.id = observe::Id(connection.as_str()),
            message.id = observe::Id(message.as_str()),
            heartbeat.seq = seq,
            heartbeat.since_first_send_ms = Ms::between(first_send, now),
            heartbeat.last_answer = outcome,
            heartbeat.refusal = outcome.refusal()
        );
    }
}
