use std::path::Path;
use std::sync::Arc;

use observe::{Identity, TraceContext};
use protocol::connection::{PreparationError, PreparationErrorCode, SessionOutcome, SessionStatus};
use protocol::field::{AbsolutePath, List};
use protocol::id::Id;
use protocol::local::SessionState;
use protocol::ports::{Prepare, ProbeRequest, ProbeSlot, ReportId, ReportOutcome, Submission};

use crate::cases::{self, Case};
use crate::owner::{ReportEvents, Running, SessionMessage, SessionOwner, TaskStarter};
use crate::probe;
use crate::probe_child::{Input, Output, lexical};
use crate::record::{Binding, Record, Requester};

pub(crate) const PROBE_ENDED_WITHOUT_RESULT: &str = "the directory probe ended without a result";

impl<S: TaskStarter> SessionOwner<S> {
    pub(crate) fn prepare(&mut self, prepare: Prepare) {
        let Some(preparation) = &self.preparation else {
            return;
        };
        let trace = prepare.traceparent.as_deref().and_then(TraceContext::parse);
        let session_id = preparation.session_id.to_id();
        let _span = observe::correlation_span(
            &[
                (Identity::Session, session_id.as_str()),
                (Identity::Binding, prepare.payload.binding_id.as_str()),
                (Identity::Connection, prepare.connection_id.as_str()),
                (Identity::Message, prepare.message_id.as_str()),
            ],
            trace.as_ref(),
        )
        .entered();
        let cleanup_pending = self.cleanup_pending();
        let record = self.record.get_or_insert_with(Record::default);
        let requester = Requester {
            message_id: prepare.message_id.clone(),
            traceparent: trace.map(|trace| trace.header_value().to_owned()),
        };
        if prepare.addressed_connection_id != prepare.connection_id {
            self.report_failure(&prepare, &requester, PreparationErrorCode::StaleConnection);
            return;
        }
        if cleanup_pending {
            self.report_failure(&prepare, &requester, PreparationErrorCode::CleanupPending);
            return;
        }
        let binding_id = prepare.payload.binding_id.as_str();
        match cases::decide(record.current.as_ref(), binding_id, &prepare.fingerprint) {
            Case::Conflict => {
                self.report_failure(&prepare, &requester, PreparationErrorCode::BindingConflict);
            }
            Case::Repeat => self.repeat(&prepare, requester),
            Case::New | Case::Replace => self.start(&prepare, requester),
        }
    }

    fn repeat(&mut self, prepare: &Prepare, requester: Requester) {
        let Some(binding) = self.current_binding() else {
            return;
        };
        if binding.state == SessionState::Preparing {
            binding.waiting.push(requester);
            return;
        }
        if let Some(outcome) = saved_outcome(binding) {
            self.submit(prepare.connection_id.clone(), &requester, outcome);
        }
    }

    fn start(&mut self, prepare: &Prepare, requester: Requester) {
        self.last_operation += 1;
        let operation = self.last_operation;
        let binding = Binding {
            binding_id: prepare.payload.binding_id.clone(),
            connection_id: prepare.connection_id.clone(),
            requested_cwd: prepare.payload.cwd.clone(),
            create_cwd: prepare.payload.create_cwd == Some(true),
            validated_cwd: None,
            cwd: None,
            state: SessionState::Preparing,
            error: None,
            fingerprint: prepare.fingerprint.clone(),
            operation,
            waiting: vec![requester],
            reports: Vec::new(),
            drives: prepare.payload.drives.clone(),
            drive_exclude: prepare.payload.drive_exclude.clone(),
            drive_mount_failures: Vec::new(),
            tasks: Default::default(),
            applying: None,
        };
        let record = self.record.get_or_insert_with(Record::default);
        record.current = Some(binding);
        record.unavailable = None;
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        let cwd = Path::new(prepare.payload.cwd.as_str());
        if inside_state_root(cwd, &preparation.shared.paths.given)
            || inside_state_root(cwd, &preparation.shared.paths.canonical)
        {
            self.fail(
                operation,
                PreparationError::new(PreparationErrorCode::CwdForbidden, None),
            );
            return;
        }
        self.preparation_activity.insert(operation);
        preparation
            .shared
            .activity
            .preparation_started(state::seams::now());
        self.request_probe(operation);
    }

    pub(crate) fn request_probe(&mut self, operation: u64) {
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        self.last_request += 1;
        let request = ProbeRequest(self.last_request);
        self.requests.insert(request, operation);
        preparation
            .connection
            .probe_slot(&preparation.session_id, request);
    }

    pub(crate) fn probe_slot(&mut self, request: ProbeRequest, answer: ProbeSlot) {
        let Some(preparation) = &self.preparation else {
            return;
        };
        let operation = self
            .requests
            .remove(&request)
            .filter(|operation| self.is_preparing(*operation));
        let Some(operation) = operation else {
            if answer == ProbeSlot::Granted {
                preparation.connection.probe_slot_free();
            }
            return;
        };
        match answer {
            ProbeSlot::Granted => self.spawn_probe(operation),
            ProbeSlot::Exhausted => self.fail(
                operation,
                PreparationError::new(PreparationErrorCode::ResourceExhausted, None),
            ),
            ProbeSlot::Cancelled => {}
        }
    }

    fn spawn_probe(&mut self, operation: u64) {
        let Some(binding) = self
            .record
            .as_ref()
            .and_then(|record| record.current.as_ref())
        else {
            return;
        };
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        let final_cwd = binding.validated_cwd.is_some() || binding.drives.is_empty();
        let input = Input {
            cwd: binding.requested_cwd.as_str().into(),
            create_cwd: binding.create_cwd,
            validate_only: !final_cwd,
            state_root: preparation.shared.paths.canonical_utf8.clone(),
        };
        let mailbox = self.mailbox.clone();
        let done = move |output| {
            let _ = mailbox.send(SessionMessage::ProbeDone { operation, output });
        };
        let program = &preparation.shared.paths.probe_program;
        match probe::spawn(program, &input, probe::OUTPUT_MAX_BYTES, done) {
            Ok(probe) => {
                let deadline = state::seams::now() + preparation.shared.times.probe_limit;
                self.probes.insert(
                    operation,
                    Running {
                        probe,
                        final_cwd,
                        deadline,
                        killed: false,
                    },
                );
            }
            Err(error) => {
                preparation.connection.probe_slot_free();
                self.fail(
                    operation,
                    PreparationError::new(
                        PreparationErrorCode::ResourceExhausted,
                        Some(&error.to_string()),
                    ),
                );
            }
        }
    }

    pub(crate) fn probe_done(&mut self, operation: u64, output: Option<Output>) {
        let Some(running) = self.probes.remove(&operation) else {
            return;
        };
        if let Some(preparation) = &self.preparation {
            preparation.connection.probe_slot_free();
        }
        if running.killed || !self.is_preparing(operation) {
            return;
        }
        match output {
            Some(Output::Entered { cwd }) => match AbsolutePath::new(cwd) {
                Ok(cwd) if running.final_cwd => self.prepared(operation, cwd),
                Ok(cwd) => self.probed(operation, cwd),
                Err(error) => self.fail(
                    operation,
                    PreparationError::new(
                        PreparationErrorCode::CwdInaccessible,
                        Some(&error.to_string()),
                    ),
                ),
            },
            Some(Output::Failed { error }) => self.fail(operation, error),
            None => self.fail(
                operation,
                PreparationError {
                    code: PreparationErrorCode::CwdInaccessible,
                    message: PROBE_ENDED_WITHOUT_RESULT.to_owned(),
                },
            ),
        }
    }

    pub(crate) fn probe_timed_out(&mut self, operation: u64) {
        if self.is_preparing(operation) {
            self.fail(
                operation,
                PreparationError::new(PreparationErrorCode::CwdCheckTimeout, None),
            );
        }
    }

    fn probed(&mut self, operation: u64, cwd: AbsolutePath) {
        let Some(binding) = self.current_binding().filter(|b| b.operation == operation) else {
            return;
        };
        binding.validated_cwd = Some(cwd);
        self.mount_drives(operation);
    }

    fn prepared(&mut self, operation: u64, cwd: AbsolutePath) {
        let Some(binding) = self.current_binding().filter(|b| b.operation == operation) else {
            return;
        };
        binding.cwd = Some(cwd);
        binding.state = SessionState::PreparedPendingAck;
        let mount_failures = binding.drive_mount_failures.clone();
        self.mount_failures_reported(&mount_failures);
        self.report_waiting();
    }

    fn fail(&mut self, operation: u64, error: PreparationError) {
        let Some(binding) = self.current_binding().filter(|b| b.operation == operation) else {
            return;
        };
        binding.state = SessionState::Failed;
        binding.error = Some(error);
        self.report_waiting();
    }

    fn report_waiting(&mut self) {
        let Some(binding) = self.current_binding() else {
            return;
        };
        let waiting = std::mem::take(&mut binding.waiting);
        let Some(outcome) = saved_outcome(binding) else {
            return;
        };
        let connection = binding.connection_id.clone();
        for requester in waiting {
            self.submit(connection.clone(), &requester, outcome.clone());
        }
    }

    pub(crate) fn report_outcome(&mut self, report: ReportId, outcome: ReportOutcome) {
        let Some(binding) = self.current_binding() else {
            return;
        };
        let Some(index) = binding.reports.iter().position(|each| *each == report) else {
            return;
        };
        binding.reports.remove(index);
        if outcome == ReportOutcome::Acked && binding.state == SessionState::PreparedPendingAck {
            binding.state = SessionState::Prepared;
            self.drive_binding_current();
            self.start_staged();
        }
    }

    fn report_failure(
        &mut self,
        prepare: &Prepare,
        requester: &Requester,
        code: PreparationErrorCode,
    ) {
        let outcome = SessionOutcome::Failed {
            error: PreparationError::new(code, None),
        };
        let report = self.build(
            prepare.connection_id.clone(),
            prepare.payload.binding_id.clone(),
            requester,
            outcome,
        );
        if let Some(preparation) = &self.preparation {
            preparation.reports.submit(report);
        }
    }

    fn submit(&mut self, connection: Id, requester: &Requester, outcome: SessionOutcome) {
        let Some(binding_id) = self
            .current_binding()
            .map(|binding| binding.binding_id.clone())
        else {
            return;
        };
        let report = self.build(connection, binding_id, requester, outcome);
        let Some(preparation) = &self.preparation else {
            return;
        };
        let id = preparation.reports.submit(report);
        if let Some(binding) = self.current_binding() {
            binding.reports.push(id);
        }
    }

    fn build(
        &self,
        connection: Id,
        binding_id: Id,
        requester: &Requester,
        outcome: SessionOutcome,
    ) -> Submission {
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        let session_id = preparation.session_id.to_id();
        let request_message_id = requester.message_id.clone();
        let mut submission =
            Submission::new(connection, move |connection_id, message_id| SessionStatus {
                connection_id,
                message_id,
                request_message_id,
                session_id,
                binding_id,
                outcome,
            });
        submission.final_for = vec![requester.message_id.clone()];
        submission.traceparent = requester.traceparent.clone();
        submission.listener = Some(Arc::new(ReportEvents {
            mailbox: self.mailbox.clone(),
        }));
        submission
    }

    pub(crate) fn current_binding(&mut self) -> Option<&mut Binding> {
        self.record.as_mut()?.current.as_mut()
    }

    pub(crate) fn is_preparing(&self, operation: u64) -> bool {
        !self.shutting_down
            && self
                .record
                .as_ref()
                .and_then(|record| record.current.as_ref())
                .is_some_and(|binding| {
                    binding.operation == operation && binding.state == SessionState::Preparing
                })
    }
}

fn saved_outcome(binding: &Binding) -> Option<SessionOutcome> {
    match (binding.state, &binding.cwd, &binding.error) {
        (SessionState::PreparedPendingAck | SessionState::Prepared, Some(cwd), _) => {
            Some(SessionOutcome::Prepared {
                cwd: cwd.clone(),
                drive_mount_failures: (!binding.drive_mount_failures.is_empty()).then(|| {
                    List(crate::drives::failures(
                        binding.drive_mount_failures.clone(),
                    ))
                }),
            })
        }
        (SessionState::Failed, _, Some(error)) => Some(SessionOutcome::Failed {
            error: error.clone(),
        }),
        _ => None,
    }
}

pub fn inside_state_root(cwd: &Path, root: &Path) -> bool {
    lexical(cwd).starts_with(lexical(root))
}
