use tetral_observability::{Cause, FieldValue, write_event, write_failure};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_kernel::{Instant, now};

use crate::peer_channel::{Generation, Peer};

const COMPONENT: &str = "agent-runtime";
const CALL_FAILED: &str = "runtime_peer_call_failed";
const CALL_ABANDONED: &str = "runtime_peer_call_abandoned";
const HANDED_OFF: &str = "runtime_peer_connection_handed_off";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CallIds {
    pub workspace: String,
    pub session: String,
    pub thread: String,
    pub write: String,
    pub model_request: String,
    pub tool_use: String,
    pub input: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    NotSent,
    Unknown,
    Acknowledged,
}

impl Delivery {
    fn name(self) -> &'static str {
        match self {
            Delivery::NotSent => "not_sent",
            Delivery::Unknown => "unknown",
            Delivery::Acknowledged => "acknowledged",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Output {
    None,
    Started,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ending {
    Open,
    Recorded,
}

#[derive(Debug, thiserror::Error)]
#[error("the call to the peer ended with the gRPC status {}", .0.metric_name())]
struct CallFailed(GrpcCode);

pub(crate) struct PeerCall {
    peer: Peer,
    method: &'static str,
    ids: CallIds,
    pub(crate) deadline: Option<Instant>,
    pub(crate) generation: Generation,
    pub(crate) handoffs: i64,
    pub(crate) delivery: Delivery,
    output: Output,
    ending: Ending,
}

impl PeerCall {
    pub(crate) fn new(
        peer: Peer,
        method: &'static str,
        ids: CallIds,
        deadline: Option<Instant>,
    ) -> PeerCall {
        PeerCall {
            peer,
            method,
            ids,
            deadline,
            generation: Generation::default(),
            handoffs: 0,
            delivery: Delivery::NotSent,
            output: Output::None,
            ending: Ending::Open,
        }
    }

    pub(crate) fn hands_off(&mut self) {
        self.handoffs += 1;
        write_event(HANDED_OFF, &self.fields());
    }

    pub(crate) fn output_started(&mut self) {
        self.output = Output::Started;
    }

    pub(crate) fn completed(&mut self) {
        self.ending = Ending::Recorded;
    }

    pub(crate) fn failed(&mut self, code: GrpcCode) {
        if self.ending == Ending::Recorded {
            return;
        }
        self.ending = Ending::Recorded;
        if !leaves_the_outcome_open(code) {
            return;
        }
        let mut fields = self.fields();
        fields.extend([
            ("caller.cancelled", FieldValue::from(false)),
            (
                "rpc.grpc.status_code",
                FieldValue::from(i64::from(code.number())),
            ),
            ("rpc.grpc.status_name", FieldValue::from(code.metric_name())),
        ]);
        write_failure(
            CALL_FAILED,
            code.error_code(),
            Cause::of(&CallFailed(code)),
            &fields,
        );
    }

    fn fields(&self) -> Vec<(&'static str, FieldValue)> {
        let mut fields = vec![
            ("component", FieldValue::from(COMPONENT)),
            ("peer.service", FieldValue::from(self.peer.name())),
            ("grpc.method", FieldValue::from(self.method)),
            (
                "connection.generation",
                FieldValue::Unsigned(self.generation.0),
            ),
            ("handoff.count", FieldValue::from(self.handoffs)),
            ("delivery", FieldValue::from(self.delivery.name())),
            (
                "remote.acknowledged",
                FieldValue::from(self.delivery == Delivery::Acknowledged),
            ),
            (
                "output.started",
                FieldValue::from(self.output == Output::Started),
            ),
        ];
        let ids = [
            ("workspace.id", &self.ids.workspace),
            ("session.id", &self.ids.session),
            ("thread.id", &self.ids.thread),
            ("write.id", &self.ids.write),
            ("model_request.id", &self.ids.model_request),
            ("tool.use.event.id", &self.ids.tool_use),
            ("runtime.input.id", &self.ids.input),
        ];
        fields.extend(
            ids.into_iter()
                .filter(|(_, id)| !id.is_empty())
                .map(|(name, id)| (name, FieldValue::from(id.as_str()))),
        );
        fields
    }
}

impl Drop for PeerCall {
    fn drop(&mut self) {
        if self.ending == Ending::Recorded {
            return;
        }
        if self.deadline.is_some_and(|deadline| deadline <= now()) {
            self.failed(GrpcCode::DeadlineExceeded);
            return;
        }
        let mut fields = self.fields();
        fields.push(("caller.cancelled", FieldValue::from(true)));
        write_event(CALL_ABANDONED, &fields);
    }
}

fn leaves_the_outcome_open(code: GrpcCode) -> bool {
    matches!(
        code,
        GrpcCode::Cancelled
            | GrpcCode::Unknown
            | GrpcCode::DeadlineExceeded
            | GrpcCode::ResourceExhausted
            | GrpcCode::Aborted
            | GrpcCode::Internal
            | GrpcCode::Unavailable
            | GrpcCode::DataLoss
    )
}
