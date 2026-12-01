use std::future::Future;
use std::time::Duration;

use prost::Message;
use serde_json::json;
use tetral_observability::{Telemetry, TelemetryOptions};
use tetral_runtime_kernel::{Instant, now, within};

use super::*;
use crate::agent_controller_methods::AgentControllerMethod;

const ANSWER_WAIT: Duration = Duration::from_secs(1);
const REPLY_BOUND: usize = 1;

#[derive(Clone)]
struct CannedAgentController {
    response: agent_controller::LoadContextResponse,
}

impl AgentControllerCalls for CannedAgentController {
    fn deadline<M: AgentControllerMethod>(
        &self,
        _request: &M::Request,
        remaining: Option<Instant>,
    ) -> Option<Instant> {
        remaining
    }

    fn call<M: AgentControllerMethod>(
        &self,
        _request: M::Request,
        _remaining: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, RuntimeFailure>> + Send + 'static {
        let bytes = self.response.encode_to_vec();
        async move {
            match M::Response::decode(bytes.as_slice()) {
                Ok(response) => Ok(response),
                Err(_) => panic!("the registry's tests answer only the cold load"),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Loaded,
    Ended,
    Release,
    ConfigSettled,
    CleanupSettled,
    Drained,
}

fn kind(message: &RegistryMessage) -> Kind {
    match message {
        RegistryMessage::Loaded { .. } => Kind::Loaded,
        RegistryMessage::Ended { .. } => Kind::Ended,
        RegistryMessage::Release { .. } => Kind::Release,
        RegistryMessage::ConfigSettled { .. } => Kind::ConfigSettled,
        RegistryMessage::CleanupSettled { .. } => Kind::CleanupSettled,
        RegistryMessage::Drained { .. } => Kind::Drained,
        RegistryMessage::Ready { .. }
        | RegistryMessage::Sweep
        | RegistryMessage::Resident { .. }
        | RegistryMessage::Admit { .. }
        | RegistryMessage::CheckFence { .. }
        | RegistryMessage::Config { .. }
        | RegistryMessage::Cleanup { .. } => {
            panic!("only the registry's own tasks write to its queue in these tests")
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Readiness {
    Resident,
    Failed,
}

struct Harness {
    root: Scope,
    registry: Registry<CannedAgentController>,
    inbox: QueueReceiver<RegistryMessage>,
    held: Vec<RegistryMessage>,
    signal: StopSignal,
    _telemetry: Telemetry,
}

fn session() -> SessionKey {
    SessionKey {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId("sesn_s".to_owned()),
    }
}

fn config_text(generation: i64) -> String {
    json!({
        "generation": generation,
        "model": "anthropic/claude-opus-5-5",
        "system": "Operate.",
        "drives": [],
        "tools": [{"type": "tetral_agent_toolset"}],
        "mcpServers": [],
        "agents": [],
        "inlineAgents": false,
    })
    .to_string()
}

fn fence(binding_generation: i64) -> BindingFence {
    BindingFence {
        binding: BindingId("bind_s".to_owned()),
        generation: BindingGeneration(binding_generation),
    }
}

fn run<F: Future>(future: F) -> F::Output {
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
    {
        Ok(runtime) => runtime.block_on(future),
        Err(_) => panic!("the registry's tests build their runtime"),
    }
}

async fn received<T>(answer: &mut QueueReceiver<T>, signal: &StopSignal) -> T {
    match within(now() + ANSWER_WAIT, answer.receive(signal)).await {
        Ok(Ok(Some(value))) => value,
        _ => panic!("the registry answers every request of these tests"),
    }
}

impl Harness {
    fn new() -> Harness {
        let telemetry = match Telemetry::new(TelemetryOptions::new("agent-runtime")) {
            Ok(telemetry) => telemetry,
            Err(_) => panic!("the registry's tests build their telemetry"),
        };
        let root = Scope::root();
        let (messages, inbox) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let calls = CannedAgentController {
            response: agent_controller::LoadContextResponse {
                runtime_config_json: config_text(2),
                machine_table_json: "[]".to_owned(),
                retry_budgets: Some(agent_controller::RetryBudgets {
                    provider_reschedule: 3,
                    compaction_reschedule: 2,
                }),
                ..agent_controller::LoadContextResponse::default()
            },
        };
        let settings = RegistrySettings {
            capacity: SessionCapacity(256),
            delivery: EncodedBytes(4_194_304),
            thread_sweep_interval: Duration::from_millis(60_000),
            thread_idle: Duration::from_millis(1_800_000),
        };
        let registry = Registry::new(
            &root.spawner(),
            calls,
            &telemetry.metrics(),
            messages,
            settings,
        );
        let signal = root.signal();
        Harness {
            root,
            registry,
            inbox,
            held: Vec::new(),
            signal,
            _telemetry: telemetry,
        }
    }

    async fn hand(&mut self, message: RegistryMessage) {
        let signal = self.signal.clone();
        self.registry.handle(message, &signal).await;
    }

    async fn take(&mut self, wanted: Kind) -> RegistryMessage {
        if let Some(index) = self.held.iter().position(|held| kind(held) == wanted) {
            return self.held.remove(index);
        }
        loop {
            let message = received(&mut self.inbox, &self.signal).await;
            if kind(&message) == wanted {
                return message;
            }
            self.held.push(message);
        }
    }

    async fn settle_all(&mut self, wanted: Kind, count: usize) {
        for _ in 0..count {
            let message = self.take(wanted).await;
            self.hand(message).await;
        }
    }

    async fn ready(&mut self, binding_generation: i64) -> QueueReceiver<ReadyReply> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        let ready = RegistryMessage::Ready {
            key: session(),
            fence: fence(binding_generation),
            load: agent_controller::LoadContextRequest::default(),
            reply,
        };
        self.hand(ready).await;
        answer
    }

    async fn readiness(&mut self, answer: &mut QueueReceiver<ReadyReply>) -> Readiness {
        match received(answer, &self.signal).await {
            Ok(handle) => match handle.thread_context(&self.signal).await {
                Ok(_) => Readiness::Resident,
                Err(SessionGone) => Readiness::Failed,
            },
            Err(_) => Readiness::Failed,
        }
    }

    async fn resident(&mut self) {
        let mut answer = self.ready(1).await;
        self.settle_all(Kind::Loaded, 1).await;
        assert_eq!(self.readiness(&mut answer).await, Readiness::Resident);
    }

    async fn config(
        &mut self,
        binding_generation: i64,
        generation: i64,
    ) -> QueueReceiver<ConfigAnswer> {
        let byte = u8::try_from(generation).unwrap_or(u8::MAX);
        self.config_of_content(binding_generation, generation, byte)
            .await
    }

    async fn config_of_content(
        &mut self,
        binding_generation: i64,
        generation: i64,
        content_byte: u8,
    ) -> QueueReceiver<ConfigAnswer> {
        let request = ConfigRequest {
            key: session(),
            fence: fence(binding_generation),
            generation: ConfigGeneration(generation),
            content: config_text(generation),
            digest: ContentDigest([content_byte; 32]),
            identity: RequestIdentity([content_byte; 32]),
        };
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.hand(RegistryMessage::Config { request, reply }).await;
        answer
    }

    async fn cleanup(
        &mut self,
        binding_generation: i64,
        operation: &str,
    ) -> QueueReceiver<CleanupAnswer> {
        let request = CleanupRequest {
            key: session(),
            fence: fence(binding_generation),
            operation: CleanupOperationId(operation.to_owned()),
            reason: CleanupReason::Expired,
            identity: RequestIdentity([0; 32]),
        };
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.hand(RegistryMessage::Cleanup { request, reply }).await;
        answer
    }

    async fn check_fence(&mut self, binding_generation: i64) -> FenceCheck {
        let (reply, mut answer) = bounded_queue(REPLY_BOUND);
        let check = RegistryMessage::CheckFence {
            key: session(),
            fence: fence(binding_generation),
            reply,
        };
        self.hand(check).await;
        received(&mut answer, &self.signal).await
    }

    async fn resident_with_its_queue(
        &mut self,
    ) -> (SessionKey, Residency, QueueReceiver<SessionCommand>) {
        let ready = self.ready(1).await;
        let RegistryMessage::Loaded { key, residency, .. } = self.take(Kind::Loaded).await else {
            panic!("the harness takes a Loaded message");
        };
        let (commands, session_task) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let loaded = RegistryMessage::Loaded {
            key: key.clone(),
            residency,
            outcome: Ok(SessionHandle {
                commands,
                deleted: Mark::default(),
            }),
        };
        self.hand(loaded).await;
        drop(ready);
        (key, residency, session_task)
    }

    async fn answer<T>(&mut self, answer: &mut QueueReceiver<T>) -> T {
        loop {
            let signal = self.signal.clone();
            if let Ok(Ok(Some(value))) = within(now() + ANSWER_WAIT, answer.receive(&signal)).await
            {
                return value;
            }
            let drained = self.take(Kind::Drained).await;
            self.hand(drained).await;
        }
    }

    async fn answered_without_a_drain<T>(&self, answer: &mut QueueReceiver<T>) -> Option<T> {
        match within(now() + ANSWER_WAIT, answer.receive(&self.signal)).await {
            Ok(Ok(Some(value))) => Some(value),
            _ => None,
        }
    }

    async fn deletion(&mut self, operation: &str) -> QueueReceiver<CleanupAnswer> {
        let request = CleanupRequest {
            key: session(),
            fence: fence(1),
            operation: CleanupOperationId(operation.to_owned()),
            reason: CleanupReason::OperatorRequested,
            identity: RequestIdentity([1; 32]),
        };
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.hand(RegistryMessage::Cleanup { request, reply }).await;
        answer
    }

    fn hold_the_drain(&self) -> QueueSender<()> {
        let (finish, mut finished) = bounded_queue(1);
        let signal = self.signal.clone();
        let Some(entry) = self.registry.sessions.get(&session()) else {
            panic!("the harness holds the drain of a session in memory");
        };
        drop(entry.scope.spawn(async move {
            let _ = finished.receive(&signal).await;
        }));
        finish
    }

    async fn answer_handing_settles<T>(&mut self, answer: &mut QueueReceiver<T>) -> T {
        loop {
            let signal = self.signal.clone();
            if let Ok(Ok(Some(value))) = within(now() + ANSWER_WAIT, answer.receive(&signal)).await
            {
                return value;
            }
            self.settle_all(Kind::ConfigSettled, 1).await;
        }
    }

    async fn close(self) {
        drop(self.registry);
        self.root.close().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum LateSettle {
    WhileTheSessionIsGone,
    AfterTheSessionLoadedAgain,
}

#[test]
fn a_config_that_outlives_the_cleanup_of_its_residency_leaves_no_fence_and_no_memo() {
    for late_settle in [
        LateSettle::WhileTheSessionIsGone,
        LateSettle::AfterTheSessionLoadedAgain,
    ] {
        run(async {
            let mut h = Harness::new();
            h.resident().await;
            let mut fenced = h.config(1, 3).await;
            h.settle_all(Kind::ConfigSettled, 1).await;
            let mut update = h.config(1, 4).await;
            let late = h.take(Kind::ConfigSettled).await;
            let mut cleanup = h.cleanup(1, "cleanup_1").await;
            h.settle_all(Kind::Release, 1).await;
            h.settle_all(Kind::CleanupSettled, 1).await;
            let mut late = Some(late);
            if let LateSettle::WhileTheSessionIsGone = late_settle
                && let Some(message) = late.take()
            {
                h.hand(message).await;
            }
            let earlier = (h.answer(&mut fenced).await, h.answer(&mut cleanup).await);

            let mut gone = h.config(2, 5).await;
            let gone_for_good = (h.answer(&mut gone).await, h.check_fence(2).await);

            let mut again = h.ready(2).await;
            h.settle_all(Kind::Loaded, 1).await;
            let loaded_again = h.readiness(&mut again).await;
            if let Some(message) = late.take() {
                h.hand(message).await;
            }
            let late_answer = h.answer(&mut update).await;
            let mut next = h.config(2, 5).await;
            h.settle_all(Kind::ConfigSettled, 1).await;
            let next_binding = h.answer(&mut next).await;
            assert_eq!(
                (
                    earlier,
                    late_answer,
                    gone_for_good,
                    loaded_again,
                    next_binding
                ),
                (
                    (ConfigAnswer::Applied, CleanupAnswer::Completed),
                    ConfigAnswer::Applied,
                    (ConfigAnswer::NoResidency, FenceCheck::Holds),
                    Readiness::Resident,
                    ConfigAnswer::Applied,
                ),
                "the late settle came {late_settle:?}",
            );
            h.close().await;
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Overlap {
    DeletionBeforeTheReleaseTakesTheScope,
    DeletionWhileTheReleaseDrains,
    ReleaseDrainedFirst,
    NothingInMemory,
}

#[test]
fn no_cleanup_of_a_session_is_answered_completed_while_a_scope_of_it_drains() {
    let mut cells = Vec::new();
    for overlap in [
        Overlap::DeletionBeforeTheReleaseTakesTheScope,
        Overlap::DeletionWhileTheReleaseDrains,
        Overlap::ReleaseDrainedFirst,
        Overlap::NothingInMemory,
    ] {
        cells.push(run(async {
            let mut h = Harness::new();
            let mut held = Vec::new();
            let mut after = Vec::new();
            let mut expired = None;
            let mut deletion = None;
            let mut finish = None;
            if overlap != Overlap::NothingInMemory {
                h.resident().await;
                finish = Some(h.hold_the_drain());
                let mut first = h.cleanup(1, "expired").await;
                let mut joined = h.cleanup(1, "expired").await;
                let release = h.take(Kind::Release).await;
                if overlap == Overlap::DeletionBeforeTheReleaseTakesTheScope {
                    deletion = Some(h.deletion("delete").await);
                }
                h.hand(release).await;
                h.settle_all(Kind::CleanupSettled, 1).await;
                if overlap == Overlap::ReleaseDrainedFirst {
                    drop(finish.take());
                    let answers = (h.answer(&mut first).await, h.answer(&mut joined).await);
                    after.push(("expired", answers.0));
                    after.push(("joined", answers.1));
                } else {
                    expired = Some((first, joined));
                }
            }
            if deletion.is_none() {
                deletion = Some(h.deletion("delete").await);
            }
            if let Some((first, joined)) = expired.as_mut() {
                held.push(("expired", h.answered_without_a_drain(first).await));
                held.push(("joined", h.answered_without_a_drain(joined).await));
            }
            let Some(mut deletion) = deletion else {
                panic!("every cell sends the deletion");
            };
            let deleted_at_once = h.answered_without_a_drain(&mut deletion).await;
            held.push(("deletion", deleted_at_once));
            drop(finish);
            if let Some((mut first, mut joined)) = expired
                && held[0].1.is_none()
            {
                after.push(("expired", h.answer(&mut first).await));
                after.push(("joined", h.answer(&mut joined).await));
            }
            if deleted_at_once.is_none() {
                after.push(("deletion", h.answer(&mut deletion).await));
            }
            let left = (
                h.registry.sessions.is_empty(),
                h.registry.draining.is_empty(),
                h.registry.flights.is_empty(),
            );
            h.close().await;
            (overlap, held, after, left)
        }));
    }
    let failed = CleanupAnswer::Rejected(CleanupRejection::CleanupFailed);
    let completed = CleanupAnswer::Completed;
    let duplicate = CleanupAnswer::Duplicate;
    assert_eq!(
        cells,
        vec![
            (
                Overlap::DeletionBeforeTheReleaseTakesTheScope,
                vec![
                    ("expired", Some(failed)),
                    ("joined", Some(failed)),
                    ("deletion", None),
                ],
                vec![("deletion", completed)],
                (true, true, true),
            ),
            (
                Overlap::DeletionWhileTheReleaseDrains,
                vec![("expired", None), ("joined", None), ("deletion", None)],
                vec![
                    ("expired", completed),
                    ("joined", duplicate),
                    ("deletion", completed),
                ],
                (true, true, true),
            ),
            (
                Overlap::ReleaseDrainedFirst,
                vec![("deletion", Some(completed))],
                vec![("expired", completed), ("joined", duplicate)],
                (true, true, true),
            ),
            (
                Overlap::NothingInMemory,
                vec![("deletion", Some(completed))],
                vec![],
                (true, true, true),
            ),
        ]
    );
}

#[derive(Clone, Copy, Debug)]
enum SecondRelease {
    BeforeTheNewLoadEnds,
    AfterTheNewLoadEnds,
}

#[test]
fn a_second_release_of_an_old_residency_leaves_the_new_load_of_its_session() {
    for second in [
        SecondRelease::BeforeTheNewLoadEnds,
        SecondRelease::AfterTheNewLoadEnds,
    ] {
        run(async {
            let mut h = Harness::new();
            h.resident().await;
            let mut first = h.cleanup(1, "cleanup_1").await;
            let mut other = h.cleanup(1, "cleanup_2").await;
            let release = h.take(Kind::Release).await;
            let old_release = h.take(Kind::Release).await;
            h.hand(release).await;
            let mut again = h.ready(2).await;
            match second {
                SecondRelease::BeforeTheNewLoadEnds => {
                    h.hand(old_release).await;
                    h.settle_all(Kind::Loaded, 1).await;
                }
                SecondRelease::AfterTheNewLoadEnds => {
                    h.settle_all(Kind::Loaded, 1).await;
                    h.hand(old_release).await;
                }
            }
            let loaded_again = h.readiness(&mut again).await;
            h.settle_all(Kind::CleanupSettled, 2).await;
            let cleanups = (h.answer(&mut first).await, h.answer(&mut other).await);
            let mut resident = h.ready(2).await;
            let still_resident = h.readiness(&mut resident).await;
            let mut update = h.config(2, 3).await;
            h.settle_all(Kind::ConfigSettled, 1).await;
            let update = h.answer(&mut update).await;
            assert_eq!(
                (loaded_again, cleanups, still_resident, update),
                (
                    Readiness::Resident,
                    (CleanupAnswer::Completed, CleanupAnswer::Completed),
                    Readiness::Resident,
                    ConfigAnswer::Applied,
                ),
                "the second release came {second:?}",
            );
            h.close().await;
        });
    }
}

#[test]
fn a_panic_of_a_resident_sessions_task_ends_its_residency_and_the_session_loads_again() {
    run(async {
        let mut h = Harness::new();
        let session_scope = h.root.child();
        let spawner = session_scope.spawner();
        let (commands, _receiver) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let load = session_scope.spawn(async move {
            Ok(LoadedSession {
                handle: SessionHandle {
                    commands,
                    deleted: Mark::default(),
                },
                task: spawner.spawn(async { panic!("the test's session task panics") }),
            })
        });
        drop(h.root.spawn(watch_session(
            session(),
            Residency(1),
            load,
            h.registry.messages.clone(),
            h.signal.clone(),
        )));
        let watched = (
            kind(&h.take(Kind::Loaded).await),
            kind(&h.take(Kind::Ended).await),
        );
        drop(session_scope);

        h.resident().await;
        let mut fenced = h.config(1, 3).await;
        h.settle_all(Kind::ConfigSettled, 1).await;
        let fenced = h.answer(&mut fenced).await;
        let ended = RegistryMessage::Ended {
            key: session(),
            residency: Residency(1),
            defect: Defect { location: None },
        };
        h.hand(ended).await;
        let mut after = h.cleanup(2, "cleanup_after_the_panic").await;
        let cleanup_after = h.answer(&mut after).await;
        let mut again = h.ready(1).await;
        h.settle_all(Kind::Loaded, 1).await;
        let loaded_again = h.readiness(&mut again).await;
        assert_eq!(
            (watched, fenced, cleanup_after, loaded_again),
            (
                (Kind::Loaded, Kind::Ended),
                ConfigAnswer::Applied,
                CleanupAnswer::Completed,
                Readiness::Resident,
            ),
        );
        h.close().await;
    });
}

#[derive(Clone, Copy, Debug)]
enum SessionEnd {
    ByLeave,
    ByPanic,
}

#[test]
fn a_config_whose_ask_outlives_the_task_of_its_session_settles_as_no_residency() {
    for end in [SessionEnd::ByLeave, SessionEnd::ByPanic] {
        run(async {
            let mut h = Harness::new();
            let (key, residency, mut session_task) = h.resident_with_its_queue().await;
            let mut update = h.config(1, 3).await;
            let unanswered: SessionCommand = received(&mut session_task, &h.signal).await;
            let cleanup = match end {
                SessionEnd::ByLeave => {
                    let mut cleanup = h.cleanup(1, "cleanup_1").await;
                    let SessionCommand::Leave { reply, .. } =
                        received(&mut session_task, &h.signal).await
                    else {
                        panic!("the cleanup asks the session to leave");
                    };
                    answer(&reply, Leaving::Left, &h.signal).await;
                    drop(session_task);
                    h.settle_all(Kind::Release, 1).await;
                    h.settle_all(Kind::CleanupSettled, 1).await;
                    Some(h.answer(&mut cleanup).await)
                }
                SessionEnd::ByPanic => {
                    drop(session_task);
                    let ended = RegistryMessage::Ended {
                        key,
                        residency,
                        defect: Defect { location: None },
                    };
                    h.hand(ended).await;
                    None
                }
            };
            h.settle_all(Kind::ConfigSettled, 1).await;
            let update = h.answer(&mut update).await;
            let mut later = h.config(1, 3).await;
            let later = h.answer(&mut later).await;
            assert_eq!(
                (cleanup, update, later),
                (
                    match end {
                        SessionEnd::ByLeave => Some(CleanupAnswer::Completed),
                        SessionEnd::ByPanic => None,
                    },
                    ConfigAnswer::NoResidency,
                    ConfigAnswer::NoResidency,
                ),
                "the session's task ended {end:?}",
            );
            drop(unanswered);
            h.close().await;
        });
    }
}

#[test]
fn every_delivery_that_joined_a_config_whose_session_is_gone_is_answered_no_residency() {
    run(async {
        let mut h = Harness::new();
        let (key, residency, mut session_task) = h.resident_with_its_queue().await;
        let mut first = h.config(1, 3).await;
        let mut joined = h.config(1, 3).await;
        let unanswered: SessionCommand = received(&mut session_task, &h.signal).await;
        drop(session_task);
        let ended = RegistryMessage::Ended {
            key,
            residency,
            defect: Defect { location: None },
        };
        h.hand(ended).await;
        h.settle_all(Kind::ConfigSettled, 1).await;
        let answers = (h.answer(&mut first).await, h.answer(&mut joined).await);
        assert_eq!(
            answers,
            (ConfigAnswer::NoResidency, ConfigAnswer::NoResidency)
        );
        drop(unanswered);
        h.close().await;
    });
}

#[test]
fn a_stale_generation_answered_duplicate_is_held_in_the_memo_against_other_content() {
    run(async {
        let mut h = Harness::new();
        h.resident().await;
        let mut first = h.config_of_content(1, 1, 0xa).await;
        h.settle_all(Kind::ConfigSettled, 1).await;
        let first = h.answer(&mut first).await;
        let mut again = h.config_of_content(1, 1, 0xa).await;
        let again = h.answer(&mut again).await;
        let mut other = h.config_of_content(1, 1, 0xb).await;
        let other = h.answer(&mut other).await;
        assert_eq!(
            (first, again, other),
            (
                ConfigAnswer::Duplicate,
                ConfigAnswer::Duplicate,
                ConfigAnswer::Rejected(ConfigRejection::IdentityConflict),
            )
        );
        h.close().await;
    });
}

#[derive(Clone, Copy, Debug)]
enum SettleOrder {
    NoResidencyThenTheEarlierApplied,
    TheEarlierAppliedThenNoResidency,
    ReleaseFirst,
}

#[test]
fn a_no_residency_answer_ends_the_memo_and_the_fence_of_its_residency_before_the_release() {
    for order in [
        SettleOrder::NoResidencyThenTheEarlierApplied,
        SettleOrder::TheEarlierAppliedThenNoResidency,
        SettleOrder::ReleaseFirst,
    ] {
        run(async {
            let mut h = Harness::new();
            h.resident().await;
            let mut earlier = h.config(1, 3).await;
            let mut earlier_settled = Some(h.take(Kind::ConfigSettled).await);
            let mut cleanup = h.cleanup(1, "cleanup_1").await;
            let mut release = Some(h.take(Kind::Release).await);
            if let SettleOrder::ReleaseFirst = order
                && let Some(message) = release.take()
            {
                h.hand(message).await;
                h.settle_all(Kind::CleanupSettled, 1).await;
            }
            let mut gone = h.config(1, 4).await;
            let mut joined = h.config(1, 4).await;
            if let SettleOrder::TheEarlierAppliedThenNoResidency = order
                && let Some(message) = earlier_settled.take()
            {
                h.hand(message).await;
            }
            let gone = (
                h.answer_handing_settles(&mut gone).await,
                h.answer(&mut joined).await,
            );
            if let Some(message) = earlier_settled.take() {
                h.hand(message).await;
            }
            let earlier = h.answer(&mut earlier).await;
            let mut same_binding = h.config(1, 3).await;
            let same_binding = h.answer_handing_settles(&mut same_binding).await;
            let mut other_binding = h.config(2, 4).await;
            let other_binding = h.answer_handing_settles(&mut other_binding).await;
            if let Some(message) = release.take() {
                h.hand(message).await;
                h.settle_all(Kind::CleanupSettled, 1).await;
            }
            let cleanup = h.answer(&mut cleanup).await;
            assert_eq!(
                (earlier, gone, same_binding, other_binding, cleanup),
                (
                    ConfigAnswer::Applied,
                    (ConfigAnswer::NoResidency, ConfigAnswer::NoResidency),
                    ConfigAnswer::NoResidency,
                    ConfigAnswer::NoResidency,
                    CleanupAnswer::Completed,
                ),
                "in the order {order:?}",
            );
            h.close().await;
        });
    }
}
