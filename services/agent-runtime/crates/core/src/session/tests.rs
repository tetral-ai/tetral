use crate::ids::{HostCellId, InvocationId, ScriptExecutionId, ScriptSessionId};
use crate::ports::ScriptPort;
use crate::ports::script_port::{
    CallDeclaration, CallDeclared, CallOutcome, CallSettlement as ScriptCallSettlement, CellWait,
    Completed, Completion, ExecuteStart, Executed, HostEvent, ListFailure, ListRead, LocalReport,
    LossCause, LostScript, Observation, OwnCallResult, RemoteResult, RemoteRun, ScriptCompletion,
    ScriptResult, ServerList, SessionEnded, SessionLimits, StoredCompletion, StoredScripts, Waited,
};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
use tetral_observability::{Telemetry, TelemetryOptions};
use tetral_runtime_kernel::{Instant, now, within};

use super::*;
use crate::compaction::BackgroundSummaries;
use crate::compaction::estimate::WindowLimits;
use crate::context::ContextPart;
use crate::failures::TurnWriteError;
use crate::ids::{DriveId, HandoffId, SessionThreadId, TargetRuntimeId};
use crate::ids::{EventId, RunId};
use crate::ports::context_port::{
    DriveSettingsRead, InputCommit, InterruptCommit, InterruptIdentity, LoadCause, NoticeAppend,
    NoticeCommit, NotificationCommit, PromptStore, PromptWrite,
};
use crate::ports::machine_tool_port::{
    Admission as CallAdmission, Awaited, Cancellation, Control, Execution, Settlement,
};
use crate::ports::model_port::{ModelEvent, ModelFailure, ModelRequest, ModelStream};
use crate::ports::process_port::{
    BindingRelease, ProcessPhase, ProcessRegistration, ProcessReport,
};
use crate::ports::review_port::ReviewRecord;
use crate::ports::reviewer_port::{Recorded, ReviewInput, ReviewerPort, Staged};
use crate::ports::sub_agent_port::{
    CallSettlement, Child, ChildCommand, CommandAdmission, CommandId, Created, Creation, Mail,
    Mailed, Resumed, TargetOutcome,
};
use crate::ports::turn_port::{
    BlockWrite, BlockWritten, CompletionMail, IdleWritten, RequestEnd, RequestEnded, RequestStart,
    RequestStarted, RunStart, RunStarted, Terminated, Termination, ToolResultWrite, TurnStop,
    WriteResult,
};
use crate::ports::turn_port::{
    CompactionCommit, CompactionCommitted, SpansRecord, SpansRecorded, SummaryStore, SummaryStored,
    SummaryVoid, SummaryVoided, Tries,
};
use crate::prompt::{Announced, FrozenPrompt};
use crate::review::conversation::Conversation;
use crate::scope::{Binding, ThreadScope};
use crate::thread::inputs::AcceptedInput;
use crate::thread::snapshot::ThreadRole;
use crate::thread::snapshot::ThreadSnapshot;

const ANSWER_WAIT: Duration = Duration::from_secs(1);
const REPLY_BOUND: usize = 1;
const ONLY_THE_COLD_LOAD: &str = "the registry's tests answer only the cold load";

const THE_HELD_LOADS_END: RuntimeFailure = RuntimeFailure::AgentControllerCall(GrpcCode::NotFound);

#[derive(Clone, Default)]
struct HeldThreadLoads {
    asked: Arc<AtomicUsize>,
    released: Mark,
}

#[derive(Clone)]
enum ThreadLoads {
    Unasked,
    HeldUntilReleased(HeldThreadLoads),
}

#[derive(Clone)]
struct CannedAgentController {
    facts: SessionFacts,
    thread_loads: ThreadLoads,
}

async fn unasked<T: Send + 'static>() -> T {
    panic!("{ONLY_THE_COLD_LOAD}")
}

impl ContextPort for CannedAgentController {
    type First = ();

    fn load_session(
        &self,
        _load: ThreadLoad,
    ) -> impl Future<Output = Result<SessionLoad<()>, RuntimeFailure>> + Send + 'static {
        let facts = self.facts.clone();
        async move { Ok(SessionLoad { facts, first: () }) }
    }

    fn load_thread(
        &self,
        _load: ThreadLoad,
        _first: Option<()>,
    ) -> impl Future<Output = Result<ThreadSnapshot, RuntimeFailure>> + Send + 'static {
        let loads = self.thread_loads.clone();
        async move {
            match loads {
                ThreadLoads::Unasked => unasked().await,
                ThreadLoads::HeldUntilReleased(held) => {
                    held.asked.fetch_add(1, Ordering::Relaxed);
                    held.released.wait().await;
                    Err(THE_HELD_LOADS_END)
                }
            }
        }
    }

    async fn commit_input(
        &self,
        _signal: &StopSignal,
        _scope: &ThreadScope,
        _input: &AcceptedInput,
    ) -> Result<InputCommit, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn commit_task_notification(
        &self,
        _signal: &StopSignal,
        _scope: &ThreadScope,
        _input: &RuntimeInputId,
    ) -> Result<NotificationCommit, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn commit_interrupt(
        &self,
        _signal: &StopSignal,
        _scope: &ThreadScope,
        _interrupt: &InterruptIdentity,
    ) -> Result<InterruptCommit, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn read_developer_messages(
        &self,
        _signal: &StopSignal,
        _scope: &ThreadScope,
    ) -> Result<crate::review::messages::LoadedMessages, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn store_prompt(
        &self,
        _scope: &ThreadScope,
        _prompt: &FrozenPrompt,
        _announced: &Announced,
        _write: PromptWrite,
    ) -> Result<PromptStore, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn append_notice(
        &self,
        _signal: &StopSignal,
        _scope: &ThreadScope,
        _notice: NoticeAppend,
    ) -> Result<NoticeCommit, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn read_drive_settings(
        &self,
        _scope: &ThreadScope,
        _drives: &[DriveId],
    ) -> Result<DriveSettingsRead, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl TurnPort for CannedAgentController {
    async fn start_run(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _start: RunStart,
    ) -> WriteResult<RunStarted> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn start_request(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _start: RequestStart,
    ) -> WriteResult<RequestStarted> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn write_block(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _write: BlockWrite,
    ) -> WriteResult<BlockWritten> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn end_request(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _end: RequestEnd,
    ) -> WriteResult<RequestEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn store_summary(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _store: &SummaryStore,
        _tries: Tries,
    ) -> Result<SummaryStored, TurnWriteError> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn commit_compaction(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _commit: CompactionCommit,
    ) -> Result<CompactionCommitted, TurnWriteError> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn void_summary(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _void: &SummaryVoid,
        _tries: Tries,
    ) -> Result<SummaryVoided, TurnWriteError> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn record_spans(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _record: &SpansRecord,
        _tries: Tries,
    ) -> Result<SpansRecorded, TurnWriteError> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn finish_idle(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _run: &RunId,
        _stop: TurnStop,
        _mail: Option<CompletionMail>,
    ) -> WriteResult<IdleWritten> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn write_tool_result(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _write: ToolResultWrite,
    ) -> WriteResult<ContextPart> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn terminate(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _termination: Termination,
    ) -> WriteResult<Terminated> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl MachineToolPort for CannedAgentController {
    async fn admit(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _execution: Execution,
    ) -> Result<CallAdmission, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn admit_before<C, A>(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _execution: Execution,
        _cut: C,
        _still_admitted: A,
    ) -> Result<CallAdmission, RuntimeFailure>
    where
        C: Future<Output = ()> + Send,
        A: Fn() -> bool + Send + Sync,
    {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn control(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _control: Control,
    ) -> Result<CallAdmission, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn await_call(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<Awaited, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn settle(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<Settlement, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn cancel(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<Cancellation, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl SubAgentPort for CannedAgentController {
    async fn children(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
    ) -> Result<Vec<Child>, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn create(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _creation: Creation,
    ) -> Result<Created, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn mail(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _mail: Mail,
    ) -> Result<Mailed, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn latest_mail_of(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _child: &SessionThreadId,
    ) -> Result<Option<Arc<str>>, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn admit_command(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
        _child: &SessionThreadId,
        _command: ChildCommand,
    ) -> Result<CommandAdmission, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn await_command(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _command: &CommandId,
        _child: &SessionThreadId,
    ) -> Result<TargetOutcome, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn resume(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
        _child: &SessionThreadId,
    ) -> Result<Resumed, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn settle_sub_agent_call(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<CallSettlement, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

struct NoModelStream;

impl ModelStream for NoModelStream {
    async fn next(&mut self) -> Option<Result<ModelEvent, ModelFailure>> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl ScriptPort for CannedAgentController {
    fn fresh_token(&self) -> String {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn open(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _limits: SessionLimits,
        _events: QueueSender<HostEvent>,
    ) -> Result<ScriptSessionId, SessionEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn execute(
        &self,
        _scope: &ThreadScope,
        _start: ExecuteStart,
    ) -> Result<Executed, SessionEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn wait(&self, _scope: &ThreadScope, _wait: CellWait) -> Result<Waited, SessionEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn terminate_cell(
        &self,
        _scope: &ThreadScope,
        _session: &ScriptSessionId,
        _cell: &HostCellId,
    ) -> Result<Waited, SessionEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn yield_observation(
        &self,
        _scope: &ThreadScope,
        _session: &ScriptSessionId,
        _observation: Observation,
    ) {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn complete(
        &self,
        _scope: &ThreadScope,
        _session: &ScriptSessionId,
        _invocation: &InvocationId,
        _completion: Completion,
    ) -> Result<Completed, SessionEnded> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn close(&self, _scope: &ThreadScope, _session: &ScriptSessionId) {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn declare_call(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _declaration: CallDeclaration,
    ) -> WriteResult<CallDeclared> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn write_call_result(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
        _result: OwnCallResult,
    ) -> WriteResult<CallOutcome> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn settle_call(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<ScriptCallSettlement, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn write_script_result(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _result: ScriptResult,
    ) -> WriteResult<ContextPart> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn settle_script_completion(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _completion: ScriptCompletion,
    ) -> WriteResult<StoredCompletion> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn settle_lost_script(
        &self,
        _owner: &Spawner,
        _scope: &ThreadScope,
        _execution: &ScriptExecutionId,
        _cause: LossCause,
    ) -> Result<LostScript, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn list_remote(
        &self,
        _scope: &ThreadScope,
        _server: &str,
        _agent: Option<&str>,
        _read: ListRead,
    ) -> Result<ServerList, ListFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn list_local(
        &self,
        _: &ThreadScope,
        _: Vec<Arc<str>>,
    ) -> Result<Vec<LocalReport>, ListFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn run_remote(
        &self,
        _scope: &ThreadScope,
        _call: &EventId,
        _agent: Option<&str>,
    ) -> RemoteRun {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn read_remote_result(
        &self,
        _scope: &ThreadScope,
        _call: &EventId,
    ) -> Result<RemoteResult, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn running_scripts(&self, _scope: &ThreadScope) -> Result<StoredScripts, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl ModelPort for CannedAgentController {
    type Stream = NoModelStream;

    async fn request(&self, _request: ModelRequest<'_>) -> Result<NoModelStream, ModelFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn describe_limits(
        &self,
        _scope: &ThreadScope,
        _role: ThreadRole,
        _model: &str,
    ) -> Result<WindowLimits, ModelFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

impl ProcessPort for CannedAgentController {
    async fn register(
        &self,
        _owner: &Spawner,
        _registration: ProcessRegistration,
    ) -> Result<RegistrationReceipt, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    async fn report(
        &self,
        _owner: &Spawner,
        _report: ProcessReport,
    ) -> Result<ProcessPhase, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }

    fn check_bindings(
        &self,
        _process: &RuntimeProcessId,
        _receipt: &RegistrationReceipt,
        _bindings: Vec<BindingAddress>,
    ) -> impl Future<Output = Result<Vec<BindingPresence>, RuntimeFailure>> + Send + 'static {
        unasked()
    }

    async fn release_binding(&self, _release: BindingRelease) -> Result<HandoffId, RuntimeFailure> {
        panic!("{ONLY_THE_COLD_LOAD}")
    }
}

fn load_of(key: &SessionKey, binding_generation: i64) -> ThreadLoad {
    ThreadLoad {
        scope: ThreadScope {
            workspace: key.workspace.clone(),
            session: key.session.clone(),
            thread: SessionThreadId("sthr_main".to_owned()),
            binding: Binding {
                id: fence(binding_generation).binding,
                generation: BindingGeneration(binding_generation),
                runtime: TargetRuntimeId("runtime".to_owned()),
                process: RuntimeProcessId("process".to_owned()),
            },
        },
        cause: LoadCause::Delivery,
        acknowledged: BTreeSet::new(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Loaded,
    Ended,
    ConfigSettled,
    Drained,
}

fn kind(message: &RegistryMessage) -> Kind {
    match message {
        RegistryMessage::Loaded { .. } => Kind::Loaded,
        RegistryMessage::Ended { .. } => Kind::Ended,
        RegistryMessage::ConfigSettled { .. } => Kind::ConfigSettled,
        RegistryMessage::Drained { .. } => Kind::Drained,
        RegistryMessage::Ready { .. }
        | RegistryMessage::Sweep
        | RegistryMessage::Registered(_)
        | RegistryMessage::HandOver(_)
        | RegistryMessage::HandedOver { .. }
        | RegistryMessage::BindingsChecked { .. }
        | RegistryMessage::Resident { .. }
        | RegistryMessage::Admit { .. }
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
    BindingMismatch,
    CapacityExceeded,
    DeadlinePassed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Admitted {
    Mismatch,
    Absent,
    Resident,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct UnaskedReviewer;

impl ReviewerPort for UnaskedReviewer {
    type Held = ();

    fn review(
        &self,
        _owner: &Spawner,
        _input: ReviewInput,
        _cancel: Mark,
    ) -> impl Future<Output = (Staged, ())> + Send + 'static {
        std::future::poll_fn(|_| -> std::task::Poll<(Staged, ())> {
            panic!("no thread of these tests asks for a review")
        })
    }

    async fn record(
        &self,
        _owner: &Spawner,
        _reviewer: &ThreadScope,
        _record: ReviewRecord,
    ) -> WriteResult<EventId> {
        panic!("no thread of these tests records a review")
    }

    fn clean<W>(
        &self,
        _owner: &Spawner,
        (): (),
        _recorded: W,
    ) -> impl Future<Output = Option<Arc<Conversation>>> + Send + 'static
    where
        W: Future<Output = Recorded> + Send + 'static,
    {
        std::future::ready(None)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Held {
    sessions: usize,
    draining: usize,
}

struct Harness {
    root: Scope,
    registry: Registry<CannedAgentController, CannedAgentController, UnaskedReviewer>,
    inbox: QueueReceiver<RegistryMessage>,
    held: Vec<RegistryMessage>,
    signal: StopSignal,
    _telemetry: Telemetry,
}

fn session() -> SessionKey {
    session_named("sesn_s")
}

fn session_named(name: &str) -> SessionKey {
    SessionKey {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId(name.to_owned()),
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
        Harness::of_capacity(SessionCapacity(256))
    }

    fn of_capacity(capacity: SessionCapacity) -> Harness {
        Harness::built(capacity, ThreadLoads::Unasked)
    }

    fn holding_thread_loads() -> (Harness, HeldThreadLoads) {
        let held = HeldThreadLoads::default();
        let harness = Harness::built(
            SessionCapacity(256),
            ThreadLoads::HeldUntilReleased(held.clone()),
        );
        (harness, held)
    }

    fn built(capacity: SessionCapacity, thread_loads: ThreadLoads) -> Harness {
        let telemetry = match Telemetry::new(TelemetryOptions::new("agent-runtime")) {
            Ok(telemetry) => telemetry,
            Err(_) => panic!("the registry's tests build their telemetry"),
        };
        let root = Scope::root();
        let (messages, inbox) = bounded_queue(DEFAULT_QUEUE_BOUND);
        let calls = CannedAgentController {
            facts: SessionFacts {
                config_json: config_text(2).into(),
                machine_table_json: "[]".into(),
                provider_reschedule: RescheduleBudget(3),
                compaction_reschedule: RescheduleBudget(2),
            },
            thread_loads,
        };
        let settings = RegistrySettings {
            capacity,
            bindings_per_check: BINDINGS_PER_CHECK,
            thread_sweep_interval: Duration::from_millis(60_000),
            thread_idle: Duration::from_millis(1_800_000),
            provider_stream_limit: Duration::from_millis(1_800_000),
            developer_message_budget: crate::ids::ByteCount(80_000),
            background_summaries: BackgroundSummaries::Enabled,
            code_mode: crate::thread::scripts::CodeMode::standard(),
        };
        let registry = Registry::new(
            &root.spawner(),
            (calls.clone(), calls, UnaskedReviewer),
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
        self.ready_of(session(), binding_generation, None).await
    }

    async fn ready_of(
        &mut self,
        key: SessionKey,
        binding_generation: i64,
        deadline: Option<Instant>,
    ) -> QueueReceiver<ReadyReply> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        let ready = RegistryMessage::Ready {
            load: load_of(&key, binding_generation),
            key,
            fence: fence(binding_generation),
            deadline,
            reply,
        };
        self.hand(ready).await;
        answer
    }

    async fn readiness(&mut self, answer: &mut QueueReceiver<ReadyReply>) -> Readiness {
        match received(answer, &self.signal).await {
            Ok(handle) => self.readable(&handle).await,
            Err(ReadinessFailure::BindingMismatch) => Readiness::BindingMismatch,
            Err(ReadinessFailure::CapacityExceeded) => Readiness::CapacityExceeded,
            Err(ReadinessFailure::DeadlinePassed) => Readiness::DeadlinePassed,
            Err(ReadinessFailure::Failed(_) | ReadinessFailure::Aborted) => Readiness::Failed,
        }
    }

    async fn readable(&self, handle: &SessionHandle) -> Readiness {
        match handle.thread_context(&self.signal).await {
            Ok(_) => Readiness::Resident,
            Err(SessionGone) => Readiness::Failed,
        }
    }

    async fn admit(&mut self, binding_generation: i64) -> Admitted {
        let (reply, mut answer) = bounded_queue(REPLY_BOUND);
        let admit = RegistryMessage::Admit {
            key: session(),
            fence: fence(binding_generation),
            reply,
        };
        self.hand(admit).await;
        match received(&mut answer, &self.signal).await {
            Admission::Mismatch => Admitted::Mismatch,
            Admission::Absent => Admitted::Absent,
            Admission::Resident(_) => Admitted::Resident,
        }
    }

    fn held(&self) -> Held {
        Held {
            sessions: self.registry.sessions.len(),
            draining: self.registry.draining.len(),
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

    async fn deletion(
        &mut self,
        binding_generation: i64,
        operation: &str,
    ) -> QueueReceiver<CleanupAnswer> {
        let request = CleanupRequest {
            key: session(),
            fence: fence(binding_generation),
            operation: CleanupOperationId(operation.to_owned()),
            reason: CleanupReason::OperatorRequested,
            identity: RequestIdentity([1; 32]),
        };
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        self.hand(RegistryMessage::Cleanup { request, reply }).await;
        answer
    }

    fn checked(&self, binding_generation: i64) -> CheckedBinding {
        let Some(entry) = self.registry.sessions.get(&session()) else {
            panic!("the harness names the residency of a session in memory");
        };
        CheckedBinding {
            key: session(),
            fence: fence(binding_generation),
            residency: entry.residency,
        }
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
            let mut late = Some(late);
            if let LateSettle::WhileTheSessionIsGone = late_settle
                && let Some(message) = late.take()
            {
                h.hand(message).await;
            }
            let earlier = (h.answer(&mut fenced).await, h.answer(&mut cleanup).await);

            let mut gone = h.config(2, 5).await;
            let gone_for_good = (h.answer(&mut gone).await, h.admit(2).await);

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
                    (ConfigAnswer::NoResidency, Admitted::Absent),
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
    DeletionWhileTheExpiredCleanupDrains,
    CleanupOfAnotherBindingWhileTheScopeDrains,
    NothingInMemory,
}

#[test]
fn a_cleanup_is_answered_completed_only_after_the_scope_of_the_binding_it_names_has_drained() {
    let mut cells = Vec::new();
    for overlap in [
        Overlap::DeletionWhileTheExpiredCleanupDrains,
        Overlap::CleanupOfAnotherBindingWhileTheScopeDrains,
        Overlap::NothingInMemory,
    ] {
        cells.push(run(async {
            let mut h = Harness::new();
            let mut held = Vec::new();
            let mut after = Vec::new();
            if overlap == Overlap::NothingInMemory {
                let mut deletion = h.deletion(1, "delete").await;
                held.push(("deletion", h.answered_without_a_drain(&mut deletion).await));
            } else {
                h.resident().await;
                let finish = h.hold_the_drain();
                let mut first = h.cleanup(1, "expired").await;
                let mut joined = h.cleanup(1, "expired").await;
                let mut other = match overlap {
                    Overlap::DeletionWhileTheExpiredCleanupDrains => h.deletion(1, "delete").await,
                    _ => h.deletion(2, "delete").await,
                };
                held.push(("expired", h.answered_without_a_drain(&mut first).await));
                held.push(("joined", h.answered_without_a_drain(&mut joined).await));
                let other_at_once = h.answered_without_a_drain(&mut other).await;
                held.push(("deletion", other_at_once));
                drop(finish);
                after.push(("expired", h.answer(&mut first).await));
                after.push(("joined", h.answer(&mut joined).await));
                if other_at_once.is_none() {
                    after.push(("deletion", h.answer(&mut other).await));
                }
            }
            let left = (
                h.held(),
                h.registry.flights.is_empty(),
                h.registry.completions.is_empty(),
            );
            h.close().await;
            (overlap, held, after, left)
        }));
    }
    let completed = CleanupAnswer::Completed;
    let duplicate = CleanupAnswer::Duplicate;
    let nothing = (
        Held {
            sessions: 0,
            draining: 0,
        },
        true,
        true,
    );
    assert_eq!(
        cells,
        vec![
            (
                Overlap::DeletionWhileTheExpiredCleanupDrains,
                vec![("expired", None), ("joined", None), ("deletion", None)],
                vec![
                    ("expired", completed),
                    ("joined", duplicate),
                    ("deletion", completed),
                ],
                nothing,
            ),
            (
                Overlap::CleanupOfAnotherBindingWhileTheScopeDrains,
                vec![
                    ("expired", None),
                    ("joined", None),
                    ("deletion", Some(completed)),
                ],
                vec![("expired", completed), ("joined", duplicate)],
                nothing,
            ),
            (
                Overlap::NothingInMemory,
                vec![("deletion", Some(completed))],
                vec![],
                nothing,
            ),
        ]
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Departure {
    TakenOverByALaterGeneration,
    CleanedUp,
    AnsweredAbsent,
}

#[test]
fn only_a_later_generation_of_its_session_takes_the_place_of_a_residency_whose_scope_has_not_drained()
 {
    let mut cells = Vec::new();
    for departure in [
        Departure::TakenOverByALaterGeneration,
        Departure::CleanedUp,
        Departure::AnsweredAbsent,
    ] {
        cells.push(run(async {
            let mut h = Harness::of_capacity(SessionCapacity(1));
            h.resident().await;
            let finish = h.hold_the_drain();
            let mut while_the_old_scope_is_held = Vec::new();
            let mut cleanup = None;
            match departure {
                Departure::TakenOverByALaterGeneration => {
                    let mut later = h.ready(2).await;
                    h.settle_all(Kind::Loaded, 1).await;
                    while_the_old_scope_is_held
                        .push(("the later generation", h.readiness(&mut later).await));
                    let mut replayed = h.ready(1).await;
                    while_the_old_scope_is_held
                        .push(("the old generation", h.readiness(&mut replayed).await));
                }
                Departure::CleanedUp => {
                    let mut asked = h.cleanup(1, "cleanup_1").await;
                    let answered = h.answered_without_a_drain(&mut asked).await;
                    assert_eq!(answered, None, "the cleanup waits for its scope");
                    cleanup = Some(asked);
                    let mut bound_again = h.ready(2).await;
                    while_the_old_scope_is_held.push((
                        "the session under its next binding",
                        h.readiness(&mut bound_again).await,
                    ));
                }
                Departure::AnsweredAbsent => {
                    let absent = vec![h.checked(1)];
                    let round = CheckRound::Whole;
                    h.hand(RegistryMessage::BindingsChecked { absent, round })
                        .await;
                }
            }
            let mut other = h.ready_of(session_named("sesn_other"), 1, None).await;
            while_the_old_scope_is_held.push(("another session", h.readiness(&mut other).await));
            let held = h.held();
            drop(finish);
            h.settle_all(Kind::Drained, 1).await;
            let drained = h.held();
            let cleanup = match cleanup.as_mut() {
                Some(cleanup) => h.answered_without_a_drain(cleanup).await,
                None => None,
            };
            if departure == Departure::TakenOverByALaterGeneration {
                let mut later = h.cleanup(2, "cleanup_2").await;
                assert_eq!(h.answer(&mut later).await, CleanupAnswer::Completed);
            }
            let mut other = h.ready_of(session_named("sesn_other"), 1, None).await;
            h.settle_all(Kind::Loaded, 1).await;
            let after_the_drain = h.readiness(&mut other).await;
            let left = h.held();
            h.close().await;
            (
                departure,
                while_the_old_scope_is_held,
                (held, drained),
                cleanup,
                after_the_drain,
                left,
            )
        }));
    }
    let one = Held {
        sessions: 1,
        draining: 0,
    };
    let leaving = Held {
        sessions: 0,
        draining: 1,
    };
    let none = Held {
        sessions: 0,
        draining: 0,
    };
    assert_eq!(
        cells,
        vec![
            (
                Departure::TakenOverByALaterGeneration,
                vec![
                    ("the later generation", Readiness::Resident),
                    ("the old generation", Readiness::BindingMismatch),
                    ("another session", Readiness::CapacityExceeded),
                ],
                (
                    Held {
                        sessions: 1,
                        draining: 1,
                    },
                    one,
                ),
                None,
                Readiness::Resident,
                one,
            ),
            (
                Departure::CleanedUp,
                vec![
                    (
                        "the session under its next binding",
                        Readiness::CapacityExceeded
                    ),
                    ("another session", Readiness::CapacityExceeded),
                ],
                (leaving, none),
                Some(CleanupAnswer::Completed),
                Readiness::Resident,
                one,
            ),
            (
                Departure::AnsweredAbsent,
                vec![("another session", Readiness::CapacityExceeded)],
                (leaving, none),
                None,
                Readiness::Resident,
                one,
            ),
        ]
    );
}

#[test]
fn a_request_past_its_deadline_starts_no_load_and_moves_no_residency() {
    run(async {
        let mut h = Harness::of_capacity(SessionCapacity(1));
        let mut first = h.ready(1).await;
        h.settle_all(Kind::Loaded, 1).await;
        let Ok(handle) = received(&mut first, &h.signal).await else {
            panic!("the first generation loads");
        };
        let mut late = h.ready_of(session(), 2, Some(now())).await;
        let late = h.readiness(&mut late).await;
        let held = (h.held(), h.readable(&handle).await);
        let mut in_time = h.ready_of(session(), 2, Some(now() + ANSWER_WAIT)).await;
        h.settle_all(Kind::Loaded, 1).await;
        let in_time = h.readiness(&mut in_time).await;
        assert_eq!(
            (late, held, in_time, h.held()),
            (
                Readiness::DeadlinePassed,
                (
                    Held {
                        sessions: 1,
                        draining: 0,
                    },
                    Readiness::Resident,
                ),
                Readiness::Resident,
                Held {
                    sessions: 1,
                    draining: 1,
                },
            )
        );
        h.close().await;
    });
}

#[test]
fn a_later_generation_that_starts_no_load_is_answered_absent_and_leaves_the_held_residency() {
    run(async {
        let mut h = Harness::of_capacity(SessionCapacity(1));
        let mut first = h.ready(1).await;
        h.settle_all(Kind::Loaded, 1).await;
        let Ok(handle) = received(&mut first, &h.signal).await else {
            panic!("the first generation loads");
        };
        let admitted = (h.admit(2).await, h.admit(1).await, h.admit(0).await);
        let mut later = h.config(2, 9).await;
        let mut earlier = h.config(0, 9).await;
        let configs = (h.answer(&mut later).await, h.answer(&mut earlier).await);
        let mut other = h.ready_of(session_named("sesn_other"), 1, None).await;
        let slot = h.readiness(&mut other).await;
        assert_eq!(
            (admitted, configs, slot, h.held(), h.readable(&handle).await),
            (
                (Admitted::Absent, Admitted::Resident, Admitted::Mismatch),
                (
                    ConfigAnswer::NoResidency,
                    ConfigAnswer::Rejected(ConfigRejection::BindingMismatch),
                ),
                Readiness::CapacityExceeded,
                Held {
                    sessions: 1,
                    draining: 0,
                },
                Readiness::Resident,
            )
        );
        h.close().await;
    });
}

#[derive(Clone, Copy, Debug)]
enum LoadEnds {
    BeforeTheCleanup,
    AfterTheCleanup,
}

#[test]
fn a_cleanup_of_a_binding_that_a_later_generation_replaced_leaves_the_later_residency() {
    for load_ends in [LoadEnds::BeforeTheCleanup, LoadEnds::AfterTheCleanup] {
        run(async {
            let mut h = Harness::of_capacity(SessionCapacity(1));
            h.resident().await;
            let finish = h.hold_the_drain();
            let mut later = h.ready(2).await;
            if let LoadEnds::BeforeTheCleanup = load_ends {
                h.settle_all(Kind::Loaded, 1).await;
            }
            let mut old = h.cleanup(1, "cleanup_1").await;
            let while_held = h.answered_without_a_drain(&mut old).await;
            if let LoadEnds::AfterTheCleanup = load_ends {
                h.settle_all(Kind::Loaded, 1).await;
            }
            drop(finish);
            let old = h.answer(&mut old).await;
            let mut again = h.cleanup(1, "cleanup_again").await;
            let again = h.answered_without_a_drain(&mut again).await;
            let later = h.readiness(&mut later).await;
            let mut update = h.config(2, 3).await;
            h.settle_all(Kind::ConfigSettled, 1).await;
            let update = h.answer(&mut update).await;
            assert_eq!(
                (while_held, old, again, later, update, h.held()),
                (
                    None,
                    CleanupAnswer::Completed,
                    Some(CleanupAnswer::Completed),
                    Readiness::Resident,
                    ConfigAnswer::Applied,
                    Held {
                        sessions: 1,
                        draining: 0,
                    },
                ),
                "the later load ends {load_ends:?}",
            );
            h.close().await;
        });
    }
}

#[derive(Clone, Copy, Debug)]
enum LoadingEnd {
    CleanedUp,
    TakenOver,
}

#[test]
fn a_loading_residency_that_is_retired_fails_its_waiters_and_gives_its_slot_back_once() {
    for end in [LoadingEnd::CleanedUp, LoadingEnd::TakenOver] {
        run(async {
            let mut h = Harness::of_capacity(SessionCapacity(1));
            let mut waiter = h.ready(1).await;
            let late_load = h.take(Kind::Loaded).await;
            let mut cleanup = None;
            let mut later = None;
            match end {
                LoadingEnd::CleanedUp => cleanup = Some(h.cleanup(1, "cleanup_1").await),
                LoadingEnd::TakenOver => later = Some(h.ready(2).await),
            }
            let waiter = h.readiness(&mut waiter).await;
            h.hand(late_load).await;
            let cleanup = match cleanup.as_mut() {
                Some(cleanup) => Some(h.answer(cleanup).await),
                None => None,
            };
            let mut next = match later {
                Some(later) => later,
                None => h.ready_of(session_named("sesn_other"), 1, None).await,
            };
            h.settle_all(Kind::Loaded, 1).await;
            let next = h.readiness(&mut next).await;
            h.settle_all(Kind::Drained, usize::from(cleanup.is_none()))
                .await;
            let mut full = h.ready_of(session_named("sesn_third"), 1, None).await;
            let full = h.readiness(&mut full).await;
            assert_eq!(
                (waiter, next, cleanup, full, h.held()),
                (
                    Readiness::Failed,
                    Readiness::Resident,
                    match end {
                        LoadingEnd::CleanedUp => Some(CleanupAnswer::Completed),
                        LoadingEnd::TakenOver => None,
                    },
                    Readiness::CapacityExceeded,
                    Held {
                        sessions: 1,
                        draining: 0,
                    },
                ),
                "the loading residency was {end:?}",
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
    ByCleanup,
    ByPanic,
}

#[test]
fn a_config_whose_ask_outlives_the_task_of_its_session_settles_as_no_residency() {
    for end in [SessionEnd::ByCleanup, SessionEnd::ByPanic] {
        run(async {
            let mut h = Harness::new();
            let (key, residency, mut session_task) = h.resident_with_its_queue().await;
            let mut update = h.config(1, 3).await;
            let unanswered: SessionCommand = received(&mut session_task, &h.signal).await;
            let cleanup = match end {
                SessionEnd::ByCleanup => {
                    let mut cleanup = h.cleanup(1, "cleanup_1").await;
                    drop(session_task);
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
                        SessionEnd::ByCleanup => Some(CleanupAnswer::Completed),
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
    TheEndOfTheResidencyFirst,
}

#[test]
fn a_no_residency_answer_ends_the_memo_and_the_fence_of_its_residency_before_its_end_arrives() {
    for order in [
        SettleOrder::NoResidencyThenTheEarlierApplied,
        SettleOrder::TheEarlierAppliedThenNoResidency,
        SettleOrder::TheEndOfTheResidencyFirst,
    ] {
        run(async {
            let mut h = Harness::new();
            let (key, residency, mut session_task) = h.resident_with_its_queue().await;
            let mut earlier = h.config(1, 3).await;
            let SessionCommand::ThreadContext(reply) = received(&mut session_task, &h.signal).await
            else {
                panic!("a config first reads the installed generation");
            };
            let Ok(installed) = parse_session_config(&config_text(2)) else {
                panic!("the test's config parses");
            };
            let context = ThreadContext {
                config: Arc::new(installed),
                machine_table: Vec::new().into(),
                retry_budgets: RetryBudgets {
                    provider_reschedule: RescheduleBudget(3),
                    compaction_reschedule: RescheduleBudget(2),
                },
            };
            answer(&reply, context, &h.signal).await;
            let SessionCommand::Apply { reply, .. } = received(&mut session_task, &h.signal).await
            else {
                panic!("a later generation is applied");
            };
            answer(&reply, Installed::Replaced, &h.signal).await;
            let earlier_settled = h.take(Kind::ConfigSettled).await;
            let mut gone = h.config(1, 4).await;
            let mut joined = h.config(1, 4).await;
            drop(session_task);
            let gone_settled = h.take(Kind::ConfigSettled).await;
            let ended = RegistryMessage::Ended {
                key,
                residency,
                defect: Defect { location: None },
            };
            let mut ended = Some(ended);
            match order {
                SettleOrder::NoResidencyThenTheEarlierApplied => {
                    h.hand(gone_settled).await;
                    h.hand(earlier_settled).await;
                }
                SettleOrder::TheEarlierAppliedThenNoResidency => {
                    h.hand(earlier_settled).await;
                    h.hand(gone_settled).await;
                }
                SettleOrder::TheEndOfTheResidencyFirst => {
                    if let Some(ended) = ended.take() {
                        h.hand(ended).await;
                    }
                    h.hand(earlier_settled).await;
                    h.hand(gone_settled).await;
                }
            }
            let gone = (h.answer(&mut gone).await, h.answer(&mut joined).await);
            let earlier = h.answer(&mut earlier).await;
            let mut same_binding = h.config(1, 3).await;
            let same_binding = h.answer(&mut same_binding).await;
            let mut other_binding = h.config(2, 4).await;
            let other_binding = h.answer(&mut other_binding).await;
            if let Some(ended) = ended.take() {
                h.hand(ended).await;
            }
            let mut cleanup = h.cleanup(1, "cleanup_1").await;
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

#[test]
fn the_closed_end_of_an_earlier_life_of_a_thread_leaves_the_life_that_is_being_read() {
    run(async {
        let (mut h, loads) = Harness::holding_thread_loads();
        let mut answer = h.ready(1).await;
        h.settle_all(Kind::Loaded, 1).await;
        let Ok(handle) = received(&mut answer, &h.signal).await else {
            panic!("the session of this test loads");
        };
        let load = load_of(&session(), 1);
        let waiter = h.root.spawn({
            let (handle, load, signal) = (handle.clone(), load.clone(), h.signal.clone());
            async move { handle.thread(load, &signal).await }
        });
        let being_read = (
            h.readable(&handle).await,
            loads.asked.load(Ordering::Relaxed),
        );
        let earlier = SessionCommand::ThreadEnded {
            scope: load.scope.clone(),
            attempt: 0,
            end: Some(ThreadEnd {
                exit: ThreadExit::Closed,
                acknowledged: Vec::new(),
            }),
        };
        let sent = handle.commands.send(earlier, &h.signal, None).await.is_ok();
        let after = h.readable(&handle).await;
        loads.released.set();
        let read = match waiter.join().await {
            Ok(Ok(ThreadReadiness::Failed(failure))) => Some(failure),
            Ok(Ok(ThreadReadiness::Ready(_)) | Err(SessionGone)) | Err(_) => None,
        };
        assert_eq!(
            (
                being_read,
                sent,
                after,
                loads.asked.load(Ordering::Relaxed),
                read
            ),
            (
                (Readiness::Resident, 1),
                true,
                Readiness::Resident,
                1,
                Some(THE_HELD_LOADS_END)
            ),
        );
        h.close().await;
    });
}
