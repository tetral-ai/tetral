use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use execution::policy::{DriveMount, SessionDrives, TaskPermissions, TranslationInputs, validate};
use execution::supervisor::{
    Control, SupervisorMailbox, SupervisorMessage, TaskDrives, TaskListener,
};
use execution::{cleanup, isolation, process, store};
use protocol::connection::{Downstream, DownstreamPayload, DownstreamType};
use protocol::id::Id;
use protocol::local::SessionState;
use protocol::ports::{Drives, ReportSink, TaskOwnerReply, ToolCall};
use protocol::report::{Body, Correlation, Report, TASK_NOT_FOUND};
use protocol::tool::{
    ControlErrorCode, ExecutePayload, ExecutionTool, ProtocolError, RejectionCode,
    ToolExecutionCapability, ToolInput, VisibleLimits,
};
use serde_json::{Value, json};

use crate::owner::{SessionMailbox, SessionMessage, SessionOwner, Shared, TaskStarter};
use crate::record::{Binding, Record};

#[derive(Debug, Clone)]
pub struct ToolContext {
    pub capability: Option<ToolExecutionCapability>,
    pub socket_directory: PathBuf,
    pub tetral: PathBuf,
    pub cua_driver: tokio::sync::watch::Receiver<Option<PathBuf>>,
    pub drive_server_port: Option<u16>,
    pub tracking: process::Tracking,
}

#[derive(Debug, Clone)]
pub struct TaskStart {
    pub connection_id: Id,
    pub correlation: Correlation,
    pub tool: ToolInput,
    pub permissions: TaskPermissions,
    pub limits: Option<VisibleLimits>,
    pub cwd: PathBuf,
    pub task_directory: PathBuf,
    pub temporary_directory: PathBuf,
    pub record: PathBuf,
    pub traceparent: Option<String>,
    pub received: Duration,
    pub drive_sync: Option<Arc<dyn protocol::ports::DriveSyncPort>>,
}

type StartedTask = (Id, SupervisorMailbox, Duration, Option<Box<Translation>>);

enum Started {
    Task(StartedTask),
    Mcp(Id),
}

struct Translation {
    policy: Option<Value>,
    inputs: TranslationInputs,
}

#[derive(Debug, Default)]
pub struct Tasks {
    registry: HashMap<Id, Task>,
    staged: VecDeque<Staged>,
    mcp_used: bool,
}

#[derive(Debug)]
enum Staged {
    Task(Id, Duration),
    Drives(Box<Drives>),
}

struct Task {
    fingerprint: String,
    kind: Kind,
    supervisor: Option<SupervisorMailbox>,
    state: TaskState,
    namespace: Option<u64>,
    gone: bool,
    translation: Option<Box<Translation>>,
}

impl std::fmt::Debug for Task {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Task")
            .field("kind", &self.kind)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Execution(ExecutionTool),
    Mcp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskState {
    Staged,
    Started,
    Prevented,
}

impl Tasks {
    fn prevent_staged(&mut self) -> Vec<Duration> {
        let mut unstaged = Vec::new();
        for entry in std::mem::take(&mut self.staged) {
            let Staged::Task(task_id, staged) = entry else {
                continue;
            };
            if let Some(task) = self.registry.get_mut(&task_id) {
                task.state = TaskState::Prevented;
                if task.supervisor.is_some() {
                    unstaged.push(staged);
                }
            }
        }
        unstaged
    }

    pub fn close(&mut self) -> Vec<Duration> {
        let unstaged = self.prevent_staged();
        self.send_all(|| SupervisorMessage::Prevent);
        unstaged
    }

    pub fn connection_ended(&mut self) -> (Vec<Id>, Vec<Duration>) {
        let unstaged = self.prevent_staged();
        self.send_all(|| SupervisorMessage::ConnectionEnded);
        (self.unconfirmed().cloned().collect(), unstaged)
    }

    pub fn shutdown(&self) {
        self.send_all(|| SupervisorMessage::Shutdown);
    }

    pub fn all_gone(&self) -> bool {
        self.unconfirmed().next().is_none()
    }

    fn unconfirmed(&self) -> impl Iterator<Item = &Id> {
        self.registry
            .iter()
            .filter(|(_, task)| {
                task.kind != Kind::Mcp && task.state == TaskState::Started && !task.gone
            })
            .map(|(task_id, _)| task_id)
    }

    pub fn mcp_used(&self) -> bool {
        self.mcp_used
    }

    fn send_all(&self, message: impl Fn() -> SupervisorMessage) {
        for supervisor in self
            .registry
            .values()
            .filter_map(|task| task.supervisor.as_ref())
        {
            let _ = supervisor.send(message());
        }
    }

    fn start_staged(&mut self) -> (Vec<Started>, Option<Box<Drives>>) {
        let mut started = Vec::new();
        while let Some(entry) = self.staged.pop_front() {
            let (task_id, staged) = match entry {
                Staged::Task(task_id, staged) => (task_id, staged),
                Staged::Drives(drives) => return (started, Some(drives)),
            };
            if let Some(task) = self.registry.get_mut(&task_id) {
                task.state = TaskState::Started;
                let translation = task.translation.take();
                if task.kind == Kind::Mcp {
                    started.push(Started::Mcp(task_id));
                } else if let Some(supervisor) = task.supervisor.clone() {
                    started.push(Started::Task((task_id, supervisor, staged, translation)));
                }
            }
        }
        (started, None)
    }

    pub fn stage_drives(&mut self, drives: Drives) {
        self.staged.push_back(Staged::Drives(Box::new(drives)));
    }

    pub fn has_staged(&self) -> bool {
        !self.staged.is_empty()
    }
}

fn stand_in_policy() -> Value {
    json!({
        "schema_version": 1,
        "filesystem": {"rules": []},
        "network": {"mode": "disabled"},
    })
}

impl<S: TaskStarter> SessionOwner<S> {
    pub(crate) fn tool(&mut self, call: ToolCall) {
        let Some(preparation) = &self.preparation else {
            return;
        };
        let reports = preparation.reports.clone();
        let refusal = match call.kind {
            DownstreamType::ToolExecute => self.execute(&call).err(),
            DownstreamType::McpCall => self.mcp_call(&call).err(),
            _ => self.control(&call).err(),
        };
        if let Some(body) = refusal {
            submit(reports.as_ref(), &call, body);
        }
    }

    fn execute(&mut self, call: &ToolCall) -> Result<(), Body> {
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        let shared = &preparation.shared;
        let connection_binding = self
            .record
            .as_mut()
            .and_then(|record| record.current.as_mut())
            .filter(|binding| binding.connection_id == call.connection_id);
        if let Some(task) =
            connection_binding.and_then(|binding| binding.tasks.registry.get_mut(&call.task_id))
        {
            if task.fingerprint != call.fingerprint {
                return Err(rejected(
                    RejectionCode::TaskConflict,
                    "task_id names a task of this connection with another payload",
                ));
            }
            if let Some(supervisor) = &task.supervisor {
                let _ = supervisor.send(SupervisorMessage::Joined(call.message_id.clone()));
            }
            return Ok(());
        }
        if !call.recorded {
            preparation.connection.task_refused();
            return Err(rejected(
                RejectionCode::ResourceExhausted,
                "the connection has no room to record a new task",
            ));
        }
        let named = named_binding(self.record.as_ref(), call);
        let cwd = named
            .and_then(|binding| binding.cwd.as_ref())
            .map(|cwd| PathBuf::from(cwd.as_str()));
        let drives =
            named.and_then(|binding| session_drives(&self.drive_sync, binding, preparation));
        let task_name = store::task_name();
        let (payload, permissions, translation) = validated(
            shared,
            call,
            cwd.as_deref().unwrap_or(&shared.paths.canonical),
            &task_name,
            drives,
        )?;
        let prepared = self
            .record
            .as_mut()
            .and_then(|record| record.current.as_mut())
            .filter(|binding| {
                binding.binding_id == call.binding_id
                    && binding.connection_id == call.connection_id
                    && matches!(
                        binding.state,
                        SessionState::Prepared | SessionState::PreparedPendingAck
                    )
            });
        let Some((binding, cwd)) = prepared.zip(cwd) else {
            return Err(binding_unavailable());
        };
        let root = &shared.paths.canonical;
        let start = TaskStart {
            connection_id: call.connection_id.clone(),
            correlation: correlation(call),
            tool: payload.tool,
            permissions,
            limits: payload.limits,
            cwd,
            task_directory: store::task_directory(
                root,
                preparation.session_id.as_str(),
                &task_name,
            ),
            temporary_directory: store::task_temporary_directory(
                &store::task_parent(root),
                &task_name,
            ),
            record: cleanup::record_path(root, &task_name),
            traceparent: call.traceparent.clone(),
            received: call.received,
            drive_sync: match &self.drive_sync {
                crate::drives::DriveSyncSlot::Open(sync) => Some(Arc::new(sync.clone())),
                _ => None,
            },
        };
        let staged = binding.state == SessionState::PreparedPendingAck
            || binding.applying.is_some()
            || binding.tasks.has_staged();
        let tool = Kind::Execution(tool_of(&start.tool));
        let listener = Arc::new(Events {
            mailbox: self.mailbox.clone(),
            connection_id: call.connection_id.clone(),
            binding_id: call.binding_id.clone(),
            task_id: call.task_id.clone(),
        });
        let supervisor = self
            .starter
            .supervise(start, preparation.reports.clone(), listener);
        let now = state::seams::now();
        if let Some(supervisor) = &supervisor {
            if staged {
                preparation.connection.task_staged(now);
            } else {
                self.starter.start(supervisor);
                preparation.connection.task_started(None);
                self.running
                    .insert((call.connection_id.clone(), call.task_id.clone()));
            }
        }
        binding.tasks.registry.insert(
            call.task_id.clone(),
            Task {
                fingerprint: call.fingerprint.clone(),
                kind: tool,
                supervisor,
                state: if staged {
                    TaskState::Staged
                } else {
                    TaskState::Started
                },
                namespace: None,
                gone: false,
                translation: staged.then(|| Box::new(translation)),
            },
        );
        if staged {
            binding
                .tasks
                .staged
                .push_back(Staged::Task(call.task_id.clone(), now));
        }
        Ok(())
    }

    fn mcp_call(&mut self, call: &ToolCall) -> Result<(), Body> {
        let preparation = self.preparation.as_ref().expect("a preparing owner");
        let Some(binding) = self
            .record
            .as_mut()
            .and_then(|record| record.current.as_mut())
            .filter(|binding| {
                binding.binding_id == call.binding_id
                    && binding.connection_id == call.connection_id
                    && matches!(
                        binding.state,
                        SessionState::Prepared | SessionState::PreparedPendingAck
                    )
            })
        else {
            return Err(binding_unavailable());
        };
        if let Some(task) = binding.tasks.registry.get(&call.task_id) {
            if task.fingerprint != call.fingerprint {
                return Err(rejected(
                    RejectionCode::TaskConflict,
                    "task_id names a task of this connection with another payload",
                ));
            }
            preparation
                .shared
                .mcp
                .join(call_key(call), call.message_id.clone());
            return Ok(());
        }
        let payload = mcp::check(&call.data)
            .map_err(|message| rejected(RejectionCode::InvalidInput, &message))?;
        let Some(cwd) = binding.cwd.as_ref().map(|cwd| PathBuf::from(cwd.as_str())) else {
            return Err(binding_unavailable());
        };
        let staged = binding.state == SessionState::PreparedPendingAck
            || binding.applying.is_some()
            || binding.tasks.has_staged();
        let now = state::seams::now();
        binding.tasks.registry.insert(
            call.task_id.clone(),
            Task {
                fingerprint: call.fingerprint.clone(),
                kind: Kind::Mcp,
                supervisor: None,
                state: if staged {
                    TaskState::Staged
                } else {
                    TaskState::Started
                },
                namespace: None,
                gone: false,
                translation: None,
            },
        );
        if staged {
            binding
                .tasks
                .staged
                .push_back(Staged::Task(call.task_id.clone(), now));
        }
        binding.tasks.mcp_used = true;
        let withdrawn = Events {
            mailbox: self.mailbox.clone(),
            connection_id: call.connection_id.clone(),
            binding_id: call.binding_id.clone(),
            task_id: call.task_id.clone(),
        };
        preparation.shared.mcp.call(mcp::Call {
            connection_id: call.connection_id.clone(),
            correlation: correlation(call),
            payload,
            cwd,
            recorded: call.recorded,
            traceparent: call.traceparent.clone(),
            received: call.received,
            staged,
            reports: preparation.reports.clone(),
            withdrawn: Box::new(move || withdrawn.send(TaskEvent::Withdrawn)),
        });
        Ok(())
    }

    fn control(&mut self, call: &ToolCall) -> Result<(), Body> {
        let payload = control_checks(call)?;
        let task = self
            .record
            .as_mut()
            .and_then(|record| record.current.as_mut())
            .filter(|binding| {
                binding.binding_id == call.binding_id && binding.connection_id == call.connection_id
            })
            .and_then(|binding| {
                let tasks = &mut binding.tasks;
                tasks
                    .registry
                    .get_mut(&call.task_id)
                    .map(|task| (task, &mut tasks.staged))
            });
        let Some((task, staged)) = task else {
            return Err(task_not_found());
        };
        if task.kind == Kind::Mcp
            && let DownstreamPayload::ToolCancel(_) = payload
        {
            if task.state == TaskState::Staged {
                task.state = TaskState::Prevented;
                staged.retain(
                    |entry| !matches!(entry, Staged::Task(task_id, _) if *task_id == call.task_id),
                );
            }
            if let Some(preparation) = &self.preparation {
                preparation.shared.mcp.cancel(
                    call_key(call),
                    mcp::Cancel {
                        correlation: correlation(call),
                        traceparent: call.traceparent.clone(),
                    },
                );
            }
            return Ok(());
        }
        let message = match payload {
            DownstreamPayload::ToolStdin(stdin) => {
                if task.kind != Kind::Execution(ExecutionTool::ExecCommand) {
                    return Err(control_error(
                        ControlErrorCode::UnsupportedControl,
                        "tool.stdin works only on an exec_command task",
                    ));
                }
                SupervisorMessage::Stdin(Box::new(control(call, stdin)))
            }
            DownstreamPayload::ToolCancel(cancel) => {
                if task.state == TaskState::Staged {
                    task.state = TaskState::Prevented;
                    if let Some(position) = staged.iter().position(
                        |entry| matches!(entry, Staged::Task(task_id, _) if *task_id == call.task_id),
                    ) && let Some(Staged::Task(_, at)) = staged.remove(position)
                        && task.supervisor.is_some()
                        && let Some(preparation) = &self.preparation
                    {
                        preparation.connection.task_unstaged(at);
                    }
                }
                SupervisorMessage::Cancel(Box::new(control(call, cancel)))
            }
            _ => return Ok(()),
        };
        if let Some(supervisor) = &task.supervisor {
            let _ = supervisor.send(message);
        }
        Ok(())
    }

    pub(crate) fn start_staged(&mut self) {
        let Some(binding) = self
            .record
            .as_mut()
            .and_then(|record| record.current.as_mut())
            .filter(|binding| {
                binding.state == SessionState::Prepared && binding.applying.is_none()
            })
        else {
            return;
        };
        let connection_id = binding.connection_id.clone();
        let mounts = self
            .preparation
            .as_ref()
            .and_then(|preparation| session_drives(&self.drive_sync, binding, preparation));
        let drive_sync = match &self.drive_sync {
            crate::drives::DriveSyncSlot::Open(sync) => {
                Some(Arc::new(sync.clone()) as Arc<dyn protocol::ports::DriveSyncPort>)
            }
            _ => None,
        };
        let binding_id = binding.binding_id.clone();
        let (started, drives) = binding.tasks.start_staged();
        let mut tasks = Vec::new();
        for started in started {
            match started {
                Started::Task(task) => tasks.push(task),
                Started::Mcp(task_id) => {
                    if let Some(preparation) = &self.preparation {
                        preparation.shared.mcp.start(mcp::CallKey {
                            connection_id: connection_id.clone(),
                            binding_id: binding_id.clone(),
                            task_id,
                        });
                    }
                }
            }
        }
        for (task_id, supervisor, staged, translation) in tasks {
            if let Some(Translation { policy, mut inputs }) = translation.map(|boxed| *boxed) {
                inputs.drives = mounts.clone();
                if let Ok(permissions) = TaskPermissions::admit(policy.as_ref(), &inputs) {
                    let _ = supervisor.send(SupervisorMessage::Drives(Box::new(TaskDrives {
                        permissions,
                        drive_sync: drive_sync.clone(),
                    })));
                }
            }
            self.starter.start(&supervisor);
            if let Some(preparation) = &self.preparation {
                preparation.connection.task_started(Some(staged));
            }
            self.running.insert((connection_id.clone(), task_id));
        }
        if let Some(drives) = drives {
            self.apply_drives(*drives);
        }
    }

    pub(crate) fn task_event(&mut self, task: TaskKey, event: TaskEvent) {
        if event == TaskEvent::Gone {
            self.unconfirmed
                .remove(&(task.connection_id.clone(), task.task_id.clone()));
        }
        if matches!(event, TaskEvent::Gone | TaskEvent::Withdrawn)
            && self
                .running
                .remove(&(task.connection_id.clone(), task.task_id.clone()))
            && let Some(preparation) = &self.preparation
        {
            preparation.connection.task_ended();
        }
        let Some(record) = self.record.as_mut() else {
            return;
        };
        let Some(tasks) = [record.current.as_mut(), record.unavailable.as_mut()]
            .into_iter()
            .flatten()
            .find(|binding| {
                binding.binding_id == task.binding_id && binding.connection_id == task.connection_id
            })
            .map(|binding| &mut binding.tasks)
        else {
            return;
        };
        if event == TaskEvent::Withdrawn {
            tasks.registry.remove(&task.task_id);
            return;
        }
        let Some(entry) = tasks.registry.get_mut(&task.task_id) else {
            return;
        };
        match event {
            TaskEvent::Started(namespace) => entry.namespace = Some(namespace),
            TaskEvent::Gone => entry.gone = true,
            TaskEvent::Withdrawn => {}
        }
        if let crate::drives::DriveSyncSlot::Open(sync) = &self.drive_sync {
            match event {
                TaskEvent::Started(_)
                    if entry.kind == Kind::Execution(ExecutionTool::ExecCommand) =>
                {
                    sync.task_started(&task.task_id);
                }
                TaskEvent::Gone => sync.task_exited(&task.task_id),
                _ => {}
            }
        }
    }

    pub(crate) fn answer_shutdown(&mut self) {
        if !self.shutting_down
            || self.shutdown_answered
            || !self.unconfirmed.is_empty()
            || !self.preparation_activity.is_empty()
            || !self.probes.is_empty()
            || !self.mounting.is_empty()
            || matches!(self.drive_sync, crate::drives::DriveSyncSlot::Opening(_))
        {
            return;
        }
        let running = self.record.as_ref().is_some_and(|record| {
            [record.current.as_ref(), record.unavailable.as_ref()]
                .into_iter()
                .flatten()
                .any(|binding| !binding.tasks.all_gone())
        });
        if running {
            return;
        }
        self.shutdown_answered = true;
        if let Some(preparation) = &self.preparation {
            preparation.connection.tasks_gone(&preparation.session_id);
        }
    }

    pub(crate) fn cleanup_pending(&self) -> bool {
        !self.unconfirmed.is_empty()
            || self.preparation.as_ref().is_some_and(|preparation| {
                preparation
                    .shared
                    .leftovers
                    .pending(preparation.session_id.as_str())
            })
    }

    pub(crate) fn task_owner(&self, pid: u32, reply: TaskOwnerReply) {
        let tracking = self
            .preparation
            .as_ref()
            .map_or(process::Tracking::Sandbox, |preparation| {
                preparation.shared.tools.tracking
            });
        let owner = tracking.of(pid).and_then(|namespace| {
            let record = self.record.as_ref()?;
            [record.current.as_ref(), record.unavailable.as_ref()]
                .into_iter()
                .flatten()
                .flat_map(|binding| binding.tasks.registry.iter())
                .find(|(_, task)| !task.gone && task.namespace == Some(namespace))
                .map(|(task_id, _)| task_id.clone())
        });
        reply(owner);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskKey {
    pub connection_id: Id,
    pub binding_id: Id,
    pub task_id: Id,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskEvent {
    Started(u64),
    Gone,
    Withdrawn,
}

struct Events {
    mailbox: SessionMailbox,
    connection_id: Id,
    binding_id: Id,
    task_id: Id,
}

impl Events {
    fn send(&self, event: TaskEvent) {
        let _ = self.mailbox.send(SessionMessage::Task {
            task: TaskKey {
                connection_id: self.connection_id.clone(),
                binding_id: self.binding_id.clone(),
                task_id: self.task_id.clone(),
            },
            event,
        });
    }
}

impl TaskListener for Events {
    fn started(&self, namespace: u64) {
        self.send(TaskEvent::Started(namespace));
    }

    fn gone(&self) {
        self.send(TaskEvent::Gone);
    }

    fn withdrawn(&self) {
        self.send(TaskEvent::Withdrawn);
    }
}

pub(crate) fn unbound(shared: &Shared, call: ToolCall, reports: &dyn ReportSink) {
    let body = match call.kind {
        DownstreamType::ToolExecute if !call.recorded => rejected(
            RejectionCode::ResourceExhausted,
            "the connection has no room to record a new task",
        ),
        DownstreamType::ToolExecute => {
            match validated(
                shared,
                &call,
                &shared.paths.canonical,
                &store::task_name(),
                None,
            ) {
                Err(body) => body,
                Ok(_) => binding_unavailable(),
            }
        }
        DownstreamType::McpCall => binding_unavailable(),
        _ => control_checks(&call).err().unwrap_or_else(task_not_found),
    };
    submit(reports, &call, body);
}

fn named_binding<'a>(record: Option<&'a Record>, call: &ToolCall) -> Option<&'a Binding> {
    record
        .and_then(|record| record.current.as_ref())
        .filter(|binding| {
            binding.binding_id == call.binding_id && binding.connection_id == call.connection_id
        })
}

pub(crate) fn session_drives(
    drive_sync: &crate::drives::DriveSyncSlot,
    binding: &Binding,
    preparation: &crate::owner::Preparation,
) -> Option<SessionDrives> {
    let context = preparation.shared.drives.borrow().clone()?;
    let session = state::paths::session_directory(
        &preparation.shared.paths.canonical,
        preparation.session_id.as_str(),
    );
    let directory =
        drive::mount::drives_variable(&session, !binding.drives.is_empty(), &context.mounting)?;
    Some(SessionDrives {
        mounts: binding
            .drives
            .iter()
            .filter(|_| matches!(drive_sync, crate::drives::DriveSyncSlot::Open(_)))
            .map(|drive| DriveMount {
                path: directory.join(drive.drive_id.as_str()),
                access: drive.access,
            })
            .collect(),
        directory,
    })
}

fn validated(
    shared: &Shared,
    call: &ToolCall,
    cwd: &Path,
    task_name: &str,
    drives: Option<SessionDrives>,
) -> Result<(ExecutePayload, TaskPermissions, Translation), Body> {
    let (payload, value) = match protocol::decode_value::<Downstream>(call.data.as_bytes()) {
        Ok((
            Downstream {
                payload: DownstreamPayload::ToolExecute(payload),
                ..
            },
            value,
        )) => (payload, value),
        _ => return Err(schema_failure(shared, call)),
    };
    check_tool(shared, call, &payload.tool)?;
    let root = &shared.paths.canonical;
    let parent = store::task_parent(root);
    let inputs = TranslationInputs {
        state_root: root.clone(),
        socket_directory: shared.tools.socket_directory.clone(),
        task_temporary_directory: store::task_temporary_directory(&parent, task_name),
        task_directories: parent,
        drives,
        drive_server_port: shared.tools.drive_server_port,
        trusted_programs: isolation::trusted_programs(
            &shared.tools.tetral,
            shared.tools.cua_driver.borrow().as_deref(),
            cwd,
        ),
    };
    let policy = value["payload"].get("sandbox_policy").cloned();
    let permissions = TaskPermissions::admit(policy.as_ref(), &inputs).map_err(Body::Rejected)?;
    Ok((payload, permissions, Translation { policy, inputs }))
}

fn check_tool(shared: &Shared, call: &ToolCall, tool: &ToolInput) -> Result<(), Body> {
    let listed = shared.tools.capability.as_ref().is_some_and(|capability| {
        capability
            .tools
            .iter()
            .any(|listed| *listed == tool_of(tool))
    });
    if !listed {
        return Err(rejected(
            RejectionCode::InvalidInput,
            "tool is not one that this CLI's ready lists",
        ));
    }
    if let ToolInput::ExecCommand(input) = tool
        && input
            .task_id
            .value()
            .is_some_and(|task_id| *task_id != call.task_id)
    {
        return Err(rejected(
            RejectionCode::InvalidInput,
            "input.task_id differs from the instruction's task_id",
        ));
    }
    Ok(())
}

fn schema_failure(shared: &Shared, call: &ToolCall) -> Body {
    let invalid = || {
        rejected(
            RejectionCode::InvalidInput,
            "the instruction does not match its schema or exceeds a size budget",
        )
    };
    let mut policy = None;
    let decoded = protocol::decode_replaced::<Downstream>(call.data.as_bytes(), |value| {
        if let Some(own) = value
            .get_mut("payload")
            .and_then(|payload| payload.get_mut("sandbox_policy"))
        {
            policy = Some(std::mem::replace(own, stand_in_policy()));
        }
    });
    let (
        Ok((
            Downstream {
                payload: DownstreamPayload::ToolExecute(payload),
                ..
            },
            _,
        )),
        Some(policy),
    ) = (decoded, policy)
    else {
        return invalid();
    };
    if let Err(body) = check_tool(shared, call, &payload.tool) {
        return body;
    }
    match validate(Some(&policy)) {
        Err(rejection) => Body::Rejected(rejection),
        Ok(_) => invalid(),
    }
}

fn control_checks(call: &ToolCall) -> Result<DownstreamPayload, Body> {
    if !call.recorded {
        return Err(control_error(
            ControlErrorCode::ResourceExhausted,
            "the connection has no room to record the control",
        ));
    }
    match protocol::decode::<Downstream>(call.data.as_bytes()) {
        Ok(Downstream {
            payload: payload @ (DownstreamPayload::ToolStdin(_) | DownstreamPayload::ToolCancel(_)),
            ..
        }) => Ok(payload),
        _ => Err(control_error(
            ControlErrorCode::InvalidInput,
            "the control does not match its schema or exceeds a size budget",
        )),
    }
}

fn tool_of(input: &ToolInput) -> ExecutionTool {
    match input {
        ToolInput::ExecCommand(_) => ExecutionTool::ExecCommand,
        ToolInput::Edit(_) => ExecutionTool::Edit,
        ToolInput::ViewImage(_) => ExecutionTool::ViewImage,
    }
}

fn rejected(code: RejectionCode, message: &str) -> Body {
    Body::Rejected(ProtocolError {
        code,
        message: message.to_owned(),
    })
}

fn binding_unavailable() -> Body {
    rejected(
        RejectionCode::BindingUnavailable,
        "binding_id names no prepared binding of this Session on this connection",
    )
}

fn control_error(code: ControlErrorCode, message: &str) -> Body {
    Body::Control {
        result: None,
        error: Some(ProtocolError {
            code,
            message: message.to_owned(),
        }),
    }
}

fn task_not_found() -> Body {
    control_error(ControlErrorCode::TaskNotFound, TASK_NOT_FOUND)
}

fn control<P>(call: &ToolCall, payload: P) -> Control<P> {
    Control {
        connection_id: call.connection_id.clone(),
        correlation: correlation(call),
        traceparent: call.traceparent.clone(),
        payload,
    }
}

fn call_key(call: &ToolCall) -> mcp::CallKey {
    mcp::CallKey {
        connection_id: call.connection_id.clone(),
        binding_id: call.binding_id.clone(),
        task_id: call.task_id.clone(),
    }
}

fn correlation(call: &ToolCall) -> Correlation {
    Correlation {
        session_id: call.session_id.clone(),
        binding_id: call.binding_id.clone(),
        tool_use_event_id: call.tool_use_event_id.clone(),
        task_id: call.task_id.clone(),
        request_message_id: call.message_id.clone(),
    }
}

fn submit(reports: &dyn ReportSink, call: &ToolCall, body: Body) {
    let report = Report {
        correlation: correlation(call),
        body,
    };
    let mut submission = report.submission(call.connection_id.clone());
    submission.traceparent = call.traceparent.clone();
    reports.submit(submission);
}
