use observe::{Counter, Gauge, RecordEnum};
use protocol::id::Id;
use protocol::local::{ConnectionState, ErrorObject};
use protocol::time::Rfc3339Utc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionStatus {
    pub state: ConnectionState,
    pub connection_id: Option<Id>,
    pub credential_id: Id,
    pub expires_at: Rfc3339Utc,
    pub last_error: Option<ErrorObject>,
}

const STATES: [ConnectionState; 8] = [
    ConnectionState::Disconnected,
    ConnectionState::Connecting,
    ConnectionState::Registering,
    ConnectionState::Online,
    ConnectionState::Resuming,
    ConnectionState::Blocked,
    ConnectionState::Stopping,
    ConnectionState::Stopped,
];

struct StateName(ConnectionState);

impl RecordEnum for StateName {
    fn record_str(&self) -> &'static str {
        match self.0 {
            ConnectionState::Disconnected => "disconnected",
            ConnectionState::Connecting => "connecting",
            ConnectionState::Registering => "registering",
            ConnectionState::Online => "online",
            ConnectionState::Resuming => "resuming",
            ConnectionState::Blocked => "blocked",
            ConnectionState::Stopping => "stopping",
            ConnectionState::Stopped => "stopped",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reconnect {
    Resume,
    New,
}

pub struct Reported {
    state: ConnectionState,
    gauges: Vec<(ConnectionState, Gauge)>,
    resumes: Counter,
    new_connections: Counter,
}

impl Reported {
    pub fn new(state: ConnectionState) -> Reported {
        let registry = observe::registry();
        let gauges = STATES
            .iter()
            .map(|&each| {
                let name = StateName(each).record_str();
                (
                    each,
                    registry.gauge("tetral_connection_state", &[("state", name)]),
                )
            })
            .collect();
        let reported = Reported {
            state,
            gauges,
            resumes: registry.counter("tetral_reconnects_total", &[("kind", "resume")]),
            new_connections: registry.counter("tetral_reconnects_total", &[("kind", "new")]),
        };
        reported.show();
        reported
    }

    pub fn change(&mut self, state: ConnectionState) {
        if state != self.state {
            self.state = state;
            self.show();
            observe::info!(
                "connection.state_changed",
                connection.state = StateName(state)
            );
        }
    }

    pub fn reconnected(&self, kind: Reconnect) {
        match kind {
            Reconnect::Resume => self.resumes.increment(),
            Reconnect::New => self.new_connections.increment(),
        }
    }

    fn show(&self) {
        for (each, gauge) in &self.gauges {
            gauge.set(if *each == self.state { 1.0 } else { 0.0 });
        }
    }
}
