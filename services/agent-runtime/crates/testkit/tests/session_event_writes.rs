use std::sync::Arc;
use std::time::Duration;

use prost::Message;

use tetral_runtime_core::context::{ContextEntry, ContextPart, EntryKind, ToolOutput, UserSource};
use tetral_runtime_core::failures::{RuntimeFailure, TurnWriteError, WriterErrorCode};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, ContextSequence, DeliveryCallId, EventId, InputKey, InputOrder,
    Milliseconds, ModelRequestId, ModelToolCallId, RetryAttempt, RunId, RuntimeInputId,
    RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId, WorkspaceId, WriteId,
};
use tetral_runtime_core::ports::context_port::{
    ClosedCall, InputCommit, InterruptCommit, InterruptIdentity, InterruptReceipt,
    InterruptedThread,
};
use tetral_runtime_core::ports::turn_port::{
    BlockWrite, BlockWritten, CompletedBlock, ErrorType, RequestEnd, RequestEnded,
    RequestErrorKind, RequestOutcome, Termination, TerminationCause, TurnError, TurnStop, Usage,
    WriteAnswer,
};
use tetral_runtime_core::ports::{ContextPort, TurnPort};
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::thread::inputs::{AcceptedInput, InputContent};
use tetral_runtime_kernel::{Instant, Scope, now, sleep};
use tetral_runtime_ports::agent_controller_adapter::AgentControllerAdapter;
use tetral_runtime_ports::scope_wire::wire_scope;
use tetral_runtime_ports::turn_adapter::WrittenEvent;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_inputs_committed, commit_inputs_response, commit_runtime_termination_response,
    finish_idle_response, write_event_response, write_request_end_committed,
    write_request_end_duplicate, write_request_end_response,
};
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::{
    CallEnd, FakeAgentController, FakeAgentControllerCalls, HeldCall, fake_agent_controller,
    panic_site,
};
use tetral_runtime_testkit::runtime_harness::{recorded_telemetry, shaped};
use tetral_runtime_testkit::{TestClock, agent_controller_adapter, run};

const WRITE_ID: &str = "write-0001";
const EVENT_ID: &str = "evt-0001";

type Adapter = AgentControllerAdapter<FakeAgentControllerCalls>;

fn scope() -> ThreadScope {
    ThreadScope {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId("sesn_01".to_owned()),
        thread: SessionThreadId("sthr_01".to_owned()),
        binding: Binding {
            id: BindingId("bind_01".to_owned()),
            generation: BindingGeneration(7),
            runtime: TargetRuntimeId("runtime-1".to_owned()),
            process: RuntimeProcessId("process-1".to_owned()),
        },
    }
}

fn write(preallocated: Option<&str>) -> agent_controller::WriteEventRequest {
    agent_controller::WriteEventRequest {
        runtime_write_id: WRITE_ID.to_owned(),
        event_type: "agent.message".to_owned(),
        payload_json: "{}".to_owned(),
        preallocated_event_id: preallocated.map(str::to_owned),
        ..Default::default()
    }
}

fn committed(event_id: &str) -> agent_controller::WriteEventResponse {
    agent_controller::WriteEventResponse {
        outcome: Some(write_event_response::Outcome::Committed(
            agent_controller::WriteEventCommitted {
                event_id: event_id.to_owned(),
                assigned_message_sequence: None,
            },
        )),
    }
}

fn duplicate(event_id: &str) -> agent_controller::WriteEventResponse {
    agent_controller::WriteEventResponse {
        outcome: Some(write_event_response::Outcome::Duplicate(
            agent_controller::WriteEventDuplicate {
                event_id: event_id.to_owned(),
                assigned_message_sequence: None,
            },
        )),
    }
}

fn ack(event_id: &str) -> WrittenEvent {
    WrittenEvent {
        event: EventId(event_id.to_owned()),
        sequence: None,
    }
}

fn write_event_deadline_ms(request: &agent_controller::WriteEventRequest) -> u128 {
    let bytes = u128::try_from(request.encoded_len()).unwrap();
    3_000 + (2_000 * bytes).div_ceil(1024 * 1024)
}

fn adapter() -> (Adapter, FakeAgentController) {
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    (agent_controller_adapter(calls), agent_controller)
}

fn error(code: WriterErrorCode, retryable: bool) -> TurnWriteError {
    TurnWriteError { code, retryable }
}

struct Seen {
    offsets_ms: Vec<u128>,
    write_ids: Vec<String>,
}

fn seen(start: Instant, calls: &[&HeldCall]) -> Seen {
    Seen {
        offsets_ms: calls
            .iter()
            .map(|call| (call.at - start).as_millis())
            .collect(),
        write_ids: calls
            .iter()
            .map(|call| {
                call.request::<agent_controller::WriteEventRequest>()
                    .runtime_write_id
            })
            .collect(),
    }
}

#[test]
fn a_write_that_agent_controller_fails_twice_with_unavailable_lands_on_the_third_attempt_at_0_100_and_400_ms()
 {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        let first = agent_controller.next().await;
        let first_at = (
            first.at,
            first
                .request::<agent_controller::WriteEventRequest>()
                .runtime_write_id,
        );
        assert_eq!(first.fail(GrpcCode::Unavailable), CallEnd::RanToItsAnswer);
        let second = agent_controller.next().await;
        let second_at = (
            second.at,
            second
                .request::<agent_controller::WriteEventRequest>()
                .runtime_write_id,
        );
        assert_eq!(second.fail(GrpcCode::Unavailable), CallEnd::RanToItsAnswer);
        let third = agent_controller.next().await;
        let observed = seen(start, &[&third]);
        assert_eq!(third.answer(&committed(EVENT_ID)), CallEnd::RanToItsAnswer);
        assert_eq!(
            asking.join().await,
            Ok(Ok(WriteAnswer::Committed(ack(EVENT_ID))))
        );
        assert_eq!(
            (
                vec![
                    (first_at.0 - start).as_millis(),
                    (second_at.0 - start).as_millis(),
                    observed.offsets_ms[0]
                ],
                vec![first_at.1, second_at.1, observed.write_ids[0].clone()]
            ),
            (vec![0, 100, 400], vec![WRITE_ID.to_owned(); 3])
        );
        assert!(agent_controller.try_next().is_none());
        thread.close().await;
    });
}

#[test]
fn a_write_that_agent_controller_fails_with_invalid_argument_is_sent_once() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        agent_controller
            .next()
            .await
            .fail(GrpcCode::InvalidArgument);
        assert_eq!(
            asking.join().await,
            Ok(Err(error(WriterErrorCode::Unknown, false)))
        );
        sleep(Duration::from_millis(10_000)).await;
        assert!(agent_controller.try_next().is_none());
        thread.close().await;
    });
}

#[test]
fn each_answer_of_unknown_outcome_is_sent_a_second_time() {
    for code in [
        GrpcCode::DeadlineExceeded,
        GrpcCode::Internal,
        GrpcCode::Unknown,
        GrpcCode::Cancelled,
    ] {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let start = now();
            let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
            agent_controller.next().await.fail(code);
            let second = agent_controller.next().await;
            let offset = (second.at - start).as_millis();
            second.answer(&committed(EVENT_ID));
            assert_eq!(
                (offset, asking.join().await),
                (100, Ok(Ok(WriteAnswer::Committed(ack(EVENT_ID)))))
            );
            assert!(agent_controller.try_next().is_none());
            thread.close().await;
        });
    }
}

#[test]
fn a_first_attempt_that_passes_its_deadline_with_no_answer_is_sent_a_second_time() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        let mut first = agent_controller.next().await;
        first.dropped().await;
        let dropped_at = (now() - start).as_millis();
        let second = agent_controller.next().await;
        let offset = (second.at - start).as_millis();
        second.answer(&committed(EVENT_ID));
        assert_eq!(
            (dropped_at, offset, asking.join().await),
            (
                write_event_deadline_ms(&write(None)),
                write_event_deadline_ms(&write(None)) + 100,
                Ok(Ok(WriteAnswer::Committed(ack(EVENT_ID))))
            )
        );
        thread.close().await;
    });
}

#[test]
fn an_answer_under_another_event_id_ends_the_write_with_ack_mismatch_after_one_attempt() {
    for answer in [committed("evt-other"), duplicate("evt-other")] {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking = thread
                .spawn(async move { writer.write_event(&owner, write(Some(EVENT_ID))).await });
            agent_controller.next().await.answer(&answer);
            assert_eq!(
                asking.join().await,
                Ok(Err(error(WriterErrorCode::AckMismatch, false)))
            );
            sleep(Duration::from_millis(10_000)).await;
            assert!(agent_controller.try_next().is_none());
            thread.close().await;
        });
    }
}

#[test]
fn an_answer_under_the_preallocated_event_id_is_the_writes_own() {
    for (answer, expected) in [
        (committed(EVENT_ID), WriteAnswer::Committed(ack(EVENT_ID))),
        (duplicate(EVENT_ID), WriteAnswer::Duplicate(ack(EVENT_ID))),
    ] {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking = thread
                .spawn(async move { writer.write_event(&owner, write(Some(EVENT_ID))).await });
            agent_controller.next().await.answer(&answer);
            assert_eq!(asking.join().await, Ok(Ok(expected)));
            thread.close().await;
        });
    }
}

#[test]
fn a_write_whose_scope_stops_between_two_attempts_ends_with_the_first_error_and_no_second_attempt()
{
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        agent_controller.next().await.fail(GrpcCode::Unavailable);
        thread.close().await;
        assert_eq!(
            asking.join().await,
            Ok(Err(error(WriterErrorCode::Unavailable, true)))
        );
        sleep(Duration::from_millis(10_000)).await;
        assert!(agent_controller.try_next().is_none());
    });
}

#[test]
fn a_dropped_asker_does_not_drop_the_held_attempt_and_the_close_returns_only_after_its_answer() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asker = thread.child();
        let asked = asker.spawn(async move { writer.write_event(&owner, write(None)).await });
        let held = agent_controller.next().await;
        drop(asker);
        assert!(asked.join().await.is_err());
        let close = thread.close();
        tokio::pin!(close);
        let closed_early = tokio::select! {
            () = &mut close => true,
            () = sleep(Duration::from_millis(2_000)) => false,
        };
        assert!(!closed_early);
        assert_eq!(held.answer(&committed(EVENT_ID)), CallEnd::RanToItsAnswer);
        close.await;
        assert!(agent_controller.try_next().is_none());
    });
}

#[test]
fn a_close_of_a_write_held_past_its_deadline_ends_at_the_deadline_with_the_timeout_error() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        let held = agent_controller.next().await;
        thread.close().await;
        let closed_at = (now() - start).as_millis();
        assert_eq!(
            (closed_at, held.is_dropped(), asking.join().await),
            (
                write_event_deadline_ms(&write(None)),
                true,
                Ok(Err(error(WriterErrorCode::Timeout, true)))
            )
        );
        assert!(agent_controller.try_next().is_none());
    });
}

#[test]
fn a_thread_scope_dropped_without_a_close_does_not_drop_the_attempt_in_flight() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asked = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        let held = agent_controller.next().await;
        drop(thread);
        assert!(asked.join().await.is_err());
        sleep(Duration::from_millis(1_000)).await;
        assert_eq!(held.answer(&committed(EVENT_ID)), CallEnd::RanToItsAnswer);
    });
}

fn inputs_answer(
    outcome: commit_inputs_response::Outcome,
) -> agent_controller::CommitInputsResponse {
    agent_controller::CommitInputsResponse {
        outcome: Some(outcome),
    }
}

fn barrier_stale() -> agent_controller::CommitInputsResponse {
    inputs_answer(commit_inputs_response::Outcome::BarrierStale(
        agent_controller::CommitInputsBarrierStale::default(),
    ))
}

fn stale() -> agent_controller::CommitInputsResponse {
    inputs_answer(commit_inputs_response::Outcome::Stale(
        agent_controller::CommitInputsStale::default(),
    ))
}

fn inputs_committed(
    application: Option<commit_inputs_committed::Application>,
) -> agent_controller::CommitInputsResponse {
    inputs_answer(commit_inputs_response::Outcome::Committed(
        agent_controller::CommitInputsCommitted { application },
    ))
}

fn stored_entry(sequence: i64) -> agent_controller::LoadedEntry {
    agent_controller::LoadedEntry {
        sequence,
        kind: "user".to_owned(),
        source: Some("user".to_owned()),
        input_key: Some(format!("rin_01:{sequence}")),
        parts_json: vec![r#"{"type":"text","text":"hello"}"#.to_owned()],
        ..Default::default()
    }
}

fn entry(sequence: i64) -> Arc<ContextEntry> {
    Arc::new(ContextEntry {
        sequence: ContextSequence(sequence),
        kind: EntryKind::User,
        source: Some(UserSource::User),
        input: Some(InputKey(format!("rin_01:{sequence}"))),
        notice: None,
        request: None,
        parts: vec![ContextPart::Text("hello".into())],
    })
}

fn context_application_of(
    sequences: Vec<i64>,
    entries: Vec<i64>,
) -> Option<commit_inputs_committed::Application> {
    Some(commit_inputs_committed::Application::Context(
        agent_controller::CommitInputsContextApplication {
            assigned_context_sequences: sequences,
            committed_entries: entries.into_iter().map(stored_entry).collect(),
            ..Default::default()
        },
    ))
}

fn context_application(sequences: Vec<i64>) -> Option<commit_inputs_committed::Application> {
    context_application_of(sequences.clone(), sequences)
}

fn interrupt_application(
    interrupt_tool_results: Vec<agent_controller::RuntimeInterruptToolResult>,
) -> Option<commit_inputs_committed::Application> {
    Some(commit_inputs_committed::Application::Interrupt(
        agent_controller::CommitInputsInterruptApplication {
            interrupt_tool_results,
            ..Default::default()
        },
    ))
}

fn cancelled_tool(tool_use_event_id: &str) -> agent_controller::RuntimeInterruptToolResult {
    tool_with_output(
        tool_use_event_id,
        r#""Tool execution was cancelled; the call took no effect.""#,
    )
}

fn closed_tool() -> ClosedCall {
    ClosedCall {
        call: EventId("evt-tool".to_owned()),
        part: ContextPart::ToolResult {
            call: ModelToolCallId("call-1".to_owned()),
            output: ToolOutput::Text(
                "Tool execution was cancelled; the call took no effect.".into(),
            ),
            is_error: true,
        },
    }
}

fn interrupt() -> InterruptIdentity {
    InterruptIdentity {
        input: RuntimeInputId("rin_interrupt".to_owned()),
        call: DeliveryCallId("call-1".to_owned()),
    }
}

fn malformed<T>() -> Result<T, RuntimeFailure> {
    Err(RuntimeFailure::MalformedAgentControllerAnswer)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    Input,
    Interrupt,
}

#[derive(Debug, PartialEq, Eq)]
enum Committed {
    Input(InputCommit),
    Interrupt(InterruptCommit),
}

async fn commit_answered(
    commit: Commit,
    replies: Vec<Result<agent_controller::CommitInputsResponse, GrpcCode>>,
) -> (
    Result<Committed, RuntimeFailure>,
    Vec<agent_controller::CommitInputsRequest>,
) {
    let (adapter, mut agent_controller) = adapter();
    let thread = Scope::root();
    let signal = thread.signal();
    let asking = thread.spawn(async move {
        match commit {
            Commit::Input => adapter
                .commit_input(
                    &signal,
                    &scope(),
                    &AcceptedInput {
                        id: RuntimeInputId("rin_01".to_owned()),
                        order: InputOrder(1),
                        content: InputContent::Rejection,
                        run: None,
                    },
                )
                .await
                .map(Committed::Input),
            Commit::Interrupt => adapter
                .commit_interrupt(&signal, &scope(), &interrupt())
                .await
                .map(Committed::Interrupt),
        }
    });
    let mut sent = Vec::new();
    for reply in replies {
        let held = agent_controller.next().await;
        sent.push(held.request::<agent_controller::CommitInputsRequest>());
        let _ = match reply {
            Ok(response) => held.answer(&response),
            Err(code) => held.fail(code),
        };
    }
    let end = asking.join().await.expect("the asking task ends");
    sleep(Duration::from_millis(10_000)).await;
    if let Some(again) = agent_controller.try_next() {
        sent.push(again.request::<agent_controller::CommitInputsRequest>());
    }
    thread.close().await;
    (end, sent)
}

#[test]
fn a_commit_names_its_input_and_only_an_interrupt_names_its_call_and_each_answer_is_read_for_what_was_asked()
 {
    run(TestClock::Paused, async {
        let asked = |input: &str, call: Option<&str>| agent_controller::CommitInputsRequest {
            scope: Some(wire_scope(&scope())),
            runtime_input_id: input.to_owned(),
            interrupt_ref: call.map(|call| agent_controller::InterruptRef {
                call_id: call.to_owned(),
            }),
            ..Default::default()
        };
        let input = || asked("rin_01", None);
        let interrupting = || asked("rin_interrupt", Some("call-1"));
        let seen = vec![
            commit_answered(Commit::Input, vec![Ok(barrier_stale())]).await,
            commit_answered(Commit::Input, vec![Ok(stale())]).await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(context_application(vec![3, 4])))],
            )
            .await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(context_application(vec![])))],
            )
            .await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(context_application(vec![0])))],
            )
            .await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(context_application_of(
                    vec![3, 4],
                    vec![3],
                )))],
            )
            .await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(context_application_of(
                    vec![3, 4],
                    vec![4, 3],
                )))],
            )
            .await,
            commit_answered(Commit::Input, vec![Ok(inputs_committed(None))]).await,
            commit_answered(
                Commit::Input,
                vec![Ok(inputs_committed(interrupt_application(vec![])))],
            )
            .await,
            commit_answered(
                Commit::Input,
                vec![Ok(agent_controller::CommitInputsResponse::default())],
            )
            .await,
            commit_answered(Commit::Interrupt, vec![Ok(barrier_stale())]).await,
            commit_answered(Commit::Interrupt, vec![Ok(stale())]).await,
            commit_answered(
                Commit::Interrupt,
                vec![Ok(inputs_committed(interrupt_application(vec![
                    cancelled_tool("evt-tool"),
                ])))],
            )
            .await,
            commit_answered(
                Commit::Interrupt,
                vec![Ok(inputs_committed(interrupt_application(vec![
                    cancelled_tool(""),
                ])))],
            )
            .await,
            commit_answered(
                Commit::Interrupt,
                vec![Ok(inputs_committed(interrupt_application(vec![
                    cancelled_tool("evt-tool"),
                    cancelled_tool("evt-tool"),
                ])))],
            )
            .await,
            commit_answered(
                Commit::Interrupt,
                vec![Ok(inputs_committed(context_application(vec![3])))],
            )
            .await,
            commit_answered(Commit::Interrupt, vec![Ok(inputs_committed(None))]).await,
        ];
        let closing_receipt = InterruptReceipt {
            script_notices: Vec::new(),
            closed: vec![closed_tool()],
            cancelled: vec![],
            committed: vec![],
            thread: InterruptedThread::StaysOpen,
        };
        assert_eq!(
            seen,
            vec![
                (
                    Ok(Committed::Input(InputCommit::BarrierStale)),
                    vec![input()]
                ),
                (Ok(Committed::Input(InputCommit::Stale)), vec![input()]),
                (
                    Ok(Committed::Input(InputCommit::Committed(vec![
                        entry(3),
                        entry(4)
                    ]))),
                    vec![input()]
                ),
                (
                    Ok(Committed::Input(InputCommit::Committed(vec![]))),
                    vec![input()]
                ),
                (malformed(), vec![input()]),
                (malformed(), vec![input()]),
                (malformed(), vec![input()]),
                (malformed(), vec![input()]),
                (malformed(), vec![input()]),
                (malformed(), vec![input()]),
                (
                    Ok(Committed::Interrupt(InterruptCommit::BarrierStale)),
                    vec![interrupting()]
                ),
                (
                    Ok(Committed::Interrupt(InterruptCommit::Stale)),
                    vec![interrupting()]
                ),
                (
                    Ok(Committed::Interrupt(InterruptCommit::Committed(
                        closing_receipt
                    ))),
                    vec![interrupting()]
                ),
                (malformed(), vec![interrupting()]),
                (malformed(), vec![interrupting()]),
                (malformed(), vec![interrupting()]),
                (malformed(), vec![interrupting()]),
            ]
        );
    });
}

#[test]
fn a_commit_that_could_not_be_sent_is_sent_again_under_the_same_identity_and_a_refusal_is_sent_once()
 {
    run(TestClock::Paused, async {
        let seen = vec![
            commit_answered(Commit::Input, vec![Err(GrpcCode::Unavailable), Ok(stale())]).await,
            commit_answered(Commit::Input, vec![Err(GrpcCode::Cancelled), Ok(stale())]).await,
            commit_answered(Commit::Input, vec![Err(GrpcCode::InvalidArgument)]).await,
            commit_answered(Commit::Input, vec![Err(GrpcCode::AlreadyExists)]).await,
            commit_answered(
                Commit::Interrupt,
                vec![Err(GrpcCode::Unavailable), Ok(barrier_stale())],
            )
            .await,
        ];
        let ends: Vec<_> = seen
            .into_iter()
            .map(|(end, sent)| {
                let same = sent.windows(2).all(|pair| pair[0] == pair[1]);
                (end, sent.len(), same)
            })
            .collect();
        assert_eq!(
            ends,
            vec![
                (Ok(Committed::Input(InputCommit::Stale)), 2, true),
                (Ok(Committed::Input(InputCommit::Stale)), 2, true),
                (
                    Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::InvalidArgument
                    )),
                    1,
                    true
                ),
                (
                    Err(RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists)),
                    1,
                    true
                ),
                (
                    Ok(Committed::Interrupt(InterruptCommit::BarrierStale)),
                    2,
                    true
                ),
            ]
        );
    });
}

#[test]
fn a_definite_refusal_ends_the_write_after_one_attempt_with_mains_code() {
    for (code, expected) in [
        (
            GrpcCode::Aborted,
            error(WriterErrorCode::Unavailable, false),
        ),
        (
            GrpcCode::ResourceExhausted,
            error(WriterErrorCode::Unavailable, false),
        ),
        (
            GrpcCode::InvalidArgument,
            error(WriterErrorCode::Unknown, false),
        ),
        (
            GrpcCode::FailedPrecondition,
            error(WriterErrorCode::Unknown, false),
        ),
    ] {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
            agent_controller.next().await.fail(code);
            assert_eq!(asking.join().await, Ok(Err(expected)));
            sleep(Duration::from_millis(10_000)).await;
            assert!(agent_controller.try_next().is_none());
            thread.close().await;
        });
    }
}

#[test]
fn a_status_of_unknown_outcome_given_at_every_attempt_ends_the_write_after_three_as_retryable() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        for _ in 0..3 {
            agent_controller.next().await.fail(GrpcCode::Unknown);
        }
        assert_eq!(
            asking.join().await,
            Ok(Err(error(WriterErrorCode::Unknown, true)))
        );
        sleep(Duration::from_millis(10_000)).await;
        assert!(agent_controller.try_next().is_none());
        thread.close().await;
    });
}

fn task_defect(component: &str) -> serde_json::Value {
    let (file, line) = panic_site();
    serde_json::json!({
        "event": "task.defect",
        "event.kind": "task.defect",
        "operation": "task",
        "component": component,
        "error.class": "defect",
        "error.code": "panic",
        "error.message_safe": "internal defect",
        "code.file.path": file,
        "code.line.number": line,
    })
}

#[test]
fn an_attempt_that_panics_is_a_timed_out_attempt_sent_again_with_the_same_write_id_and_one_task_defect()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.write_event(&owner, write(None)).await });
        let first = agent_controller.next().await;
        let first_seen = seen(start, &[&first]);
        assert_eq!(first.panic(), CallEnd::RanToItsAnswer);
        let second = tokio::time::timeout(Duration::from_secs(5), agent_controller.next())
            .await
            .expect("the writer sends a second attempt");
        let second_seen = seen(start, &[&second]);
        second.answer(&committed(EVENT_ID));
        let answer = asking.join().await;
        thread.close().await;
        let defects: Vec<serde_json::Value> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "task.defect")
            .map(shaped)
            .collect();
        assert_eq!(
            (
                answer,
                [first_seen.offsets_ms, second_seen.offsets_ms].concat(),
                [first_seen.write_ids, second_seen.write_ids].concat(),
                defects,
            ),
            (
                Ok(Ok(WriteAnswer::Committed(ack(EVENT_ID)))),
                vec![0, 100],
                vec![WRITE_ID.to_owned(); 2],
                vec![task_defect("session-event-writer")],
            )
        );
    });
}

#[test]
fn an_attempt_that_panics_after_its_asker_was_dropped_leaves_one_task_defect_and_the_close_returns_after_it()
 {
    let recorded = recorded_telemetry();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asker = thread.child();
        let asked = asker.spawn(async move { writer.write_event(&owner, write(None)).await });
        let held = agent_controller.next().await;
        drop(asker);
        let aborted = asked.join().await.is_err();
        let close = thread.close();
        tokio::pin!(close);
        let closed_early = tokio::select! {
            () = &mut close => true,
            () = sleep(Duration::from_millis(500)) => false,
        };
        let panicked = held.panic();
        close.await;
        let defects: Vec<serde_json::Value> = recorded
            .lines
            .records()
            .into_iter()
            .filter(|record| record["msg"] == "task.defect")
            .map(shaped)
            .collect();
        assert_eq!(
            (
                aborted,
                closed_early,
                panicked,
                defects,
                agent_controller.try_next().is_none()
            ),
            (
                true,
                false,
                CallEnd::RanToItsAnswer,
                vec![task_defect("session-event-writer")],
                true,
            )
        );
    });
}

fn completed_end() -> RequestEnd {
    RequestEnd {
        write: WriteId(WRITE_ID.to_owned()),
        request: ModelRequestId("mreq_01".to_owned()),
        outcome: RequestOutcome::Completed {
            finish: "stop".into(),
            usage: Usage::default(),
            trailing: vec![],
        },
    }
}

fn retrying_end() -> RequestEnd {
    RequestEnd {
        outcome: RequestOutcome::Rescheduled {
            error: RequestErrorKind::Provider,
            attempt: RetryAttempt(1),
            backoff: Milliseconds(1_000),
        },
        ..completed_end()
    }
}

fn failed_end() -> RequestEnd {
    RequestEnd {
        outcome: RequestOutcome::Failed {
            error: RequestErrorKind::Provider,
            turn_error: TurnError {
                error_type: ErrorType::ModelRequestFailed,
                message: "the model request failed".into(),
                stop: TurnStop::RetriesExhausted,
            },
        },
        ..completed_end()
    }
}

fn interrupted_end() -> RequestEnd {
    RequestEnd {
        outcome: RequestOutcome::Interrupted {
            interrupt: interrupt(),
        },
        ..completed_end()
    }
}

fn termination() -> Termination {
    Termination {
        write: WriteId(WRITE_ID.to_owned()),
        cause: TerminationCause::InvalidSequence,
    }
}

async fn ended_after_one_answer<T: Send + 'static>(
    agent_controller: &mut FakeAgentController,
    asking: tetral_runtime_kernel::Task<Result<T, TurnWriteError>>,
    code: GrpcCode,
) -> (Option<TurnWriteError>, bool) {
    let call = agent_controller.next().await;
    let _ = call.fail(code);
    let error = asking.join().await.ok().and_then(Result::err);
    sleep(Duration::from_secs(1)).await;
    (error, agent_controller.try_next().is_none())
}

#[test]
fn a_request_end_answered_already_exists_is_superseded_and_an_idle_or_a_termination_answered_so_conflicts_with_what_is_stored()
 {
    run(TestClock::Paused, async {
        let thread = Scope::root();
        let mut ends = Vec::new();
        for code in [GrpcCode::AlreadyExists, GrpcCode::InvalidArgument] {
            let (writer, mut agent_controller) = adapter();
            let owner = thread.spawner();
            let asking = thread
                .spawn(async move { writer.end_request(&owner, &scope(), completed_end()).await });
            ends.push(ended_after_one_answer(&mut agent_controller, asking, code).await);
        }
        for code in [GrpcCode::AlreadyExists, GrpcCode::InvalidArgument] {
            let (writer, mut agent_controller) = adapter();
            let owner = thread.spawner();
            let asking = thread.spawn(async move {
                writer
                    .finish_idle(
                        &owner,
                        &scope(),
                        &RunId("evt_run".to_owned()),
                        TurnStop::EndTurn,
                        None,
                    )
                    .await
            });
            ends.push(ended_after_one_answer(&mut agent_controller, asking, code).await);
        }
        let (writer, mut agent_controller) = adapter();
        let owner = thread.spawner();
        let asking =
            thread.spawn(async move { writer.terminate(&owner, &scope(), termination()).await });
        ends.push(
            ended_after_one_answer(&mut agent_controller, asking, GrpcCode::AlreadyExists).await,
        );
        thread.close().await;
        assert_eq!(
            ends,
            vec![
                (Some(error(WriterErrorCode::Superseded, false)), true),
                (Some(error(WriterErrorCode::Unknown, false)), true),
                (
                    Some(error(WriterErrorCode::DeclarationConflict, false)),
                    true
                ),
                (Some(error(WriterErrorCode::Unknown, false)), true),
                (
                    Some(error(WriterErrorCode::DeclarationConflict, false)),
                    true
                ),
            ]
        );
    });
}

async fn answered<T, F, Fut, R>(ask: F, response: R) -> Result<WriteAnswer<T>, TurnWriteError>
where
    T: Send + 'static,
    F: FnOnce(Adapter, tetral_runtime_kernel::Spawner) -> Fut,
    Fut: std::future::Future<Output = Result<WriteAnswer<T>, TurnWriteError>> + Send + 'static,
    R: Message,
{
    let (writer, mut agent_controller) = adapter();
    let thread = Scope::root();
    let asking = thread.spawn(ask(writer, thread.spawner()));
    let _ = agent_controller.next().await.answer(&response);
    let end = asking.join().await.expect("the asking task ends");
    sleep(Duration::from_secs(1)).await;
    let again = agent_controller.try_next().map(|call| call.method);
    thread.close().await;
    assert_eq!(again, None, "a refused answer is not sent again");
    end
}

fn request_end(
    committed: bool,
    event_id: &str,
    disposition: Option<write_request_end_committed::Disposition>,
    interrupt_tool_results: Vec<agent_controller::RuntimeInterruptToolResult>,
) -> agent_controller::WriteRequestEndResponse {
    let outcome = if committed {
        write_request_end_response::Outcome::Committed(agent_controller::WriteRequestEndCommitted {
            script_notices: Vec::new(),
            request_end_event_id: event_id.to_owned(),
            disposition,
            interrupt_tool_results,
            cut_reply_entry: None,
        })
    } else {
        write_request_end_response::Outcome::Duplicate(agent_controller::WriteRequestEndDuplicate {
            script_notices: Vec::new(),
            request_end_event_id: event_id.to_owned(),
            disposition: disposition.map(|disposition| match disposition {
                write_request_end_committed::Disposition::Ordinary(ordinary) => {
                    write_request_end_duplicate::Disposition::Ordinary(ordinary)
                }
                write_request_end_committed::Disposition::Rescheduled(rescheduled) => {
                    write_request_end_duplicate::Disposition::Rescheduled(rescheduled)
                }
            }),
            interrupt_tool_results,
            cut_reply_entry: None,
        })
    };
    agent_controller::WriteRequestEndResponse {
        outcome: Some(outcome),
    }
}

fn ordinary(sealed: Option<i64>) -> Option<write_request_end_committed::Disposition> {
    Some(write_request_end_committed::Disposition::Ordinary(
        agent_controller::RequestEndOrdinary {
            sealed_message_sequence: sealed,
        },
    ))
}

fn rescheduled(deadline: &str) -> Option<write_request_end_committed::Disposition> {
    Some(write_request_end_committed::Disposition::Rescheduled(
        agent_controller::RequestEndRescheduled {
            effective_deadline: deadline.to_owned(),
        },
    ))
}

#[derive(Debug, PartialEq, Eq)]
struct Ended {
    committed: bool,
    sealed: Option<i64>,
    retries: bool,
}

async fn request_end_answer(
    request: RequestEnd,
    response: agent_controller::WriteRequestEndResponse,
) -> Result<Ended, TurnWriteError> {
    answered(
        |writer, owner| async move { writer.end_request(&owner, &scope(), request).await },
        response,
    )
    .await
    .map(|answer| match answer {
        WriteAnswer::Committed(ended) => Ended {
            committed: true,
            sealed: ended.sealed.map(|sequence| sequence.0),
            retries: ended.retry_in.is_some(),
        },
        WriteAnswer::Duplicate(ended) => Ended {
            committed: false,
            sealed: ended.sealed.map(|sequence| sequence.0),
            retries: ended.retry_in.is_some(),
        },
        WriteAnswer::BarrierStale | WriteAnswer::Stale => {
            panic!("the test answers each request end with a commit")
        }
    })
}

const PAST: &str = "2026-11-28T12:00:01Z";

#[test]
fn a_request_end_answer_without_its_event_id_or_the_disposition_its_request_admits_ends_the_write_with_schema_mismatch_and_a_retry_answered_as_an_end_is_a_retry_denied()
 {
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for committed in [true, false] {
            let answer =
                |request: RequestEnd,
                 event_id: &'static str,
                 disposition,
                 tools: Vec<agent_controller::RuntimeInterruptToolResult>| {
                    request_end_answer(
                        request,
                        request_end(committed, event_id, disposition, tools),
                    )
                };
            seen.push(vec![
                answer(completed_end(), "", ordinary(None), vec![]).await,
                answer(completed_end(), "evt-end", None, vec![]).await,
                answer(completed_end(), "evt-end", ordinary(Some(0)), vec![]).await,
                answer(completed_end(), "evt-end", rescheduled(PAST), vec![]).await,
                answer(failed_end(), "evt-end", rescheduled(PAST), vec![]).await,
                answer(interrupted_end(), "evt-end", rescheduled(PAST), vec![]).await,
                answer(retrying_end(), "evt-end", rescheduled("tomorrow"), vec![]).await,
                answer(retrying_end(), "evt-end", ordinary(None), vec![]).await,
                answer(
                    completed_end(),
                    "evt-end",
                    ordinary(None),
                    vec![cancelled_tool("")],
                )
                .await,
                answer(
                    completed_end(),
                    "evt-end",
                    ordinary(None),
                    vec![cancelled_tool("evt-tool"), cancelled_tool("evt-tool")],
                )
                .await,
                answer(
                    completed_end(),
                    "evt-end",
                    ordinary(Some(7)),
                    vec![cancelled_tool("evt-tool")],
                )
                .await,
                answer(failed_end(), "evt-end", ordinary(None), vec![]).await,
                answer(retrying_end(), "evt-end", ordinary(Some(7)), vec![]).await,
                answer(
                    retrying_end(),
                    "evt-end",
                    rescheduled("2026-11-28T12:00:01.5Z"),
                    vec![],
                )
                .await,
            ]);
        }
        let expected = |committed: bool| {
            let schema = || Err(error(WriterErrorCode::SchemaMismatch, false));
            let ended = |sealed: Option<i64>, retries: bool| {
                Ok(Ended {
                    committed,
                    sealed,
                    retries,
                })
            };
            vec![
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                ended(None, false),
                schema(),
                schema(),
                ended(Some(7), false),
                ended(None, false),
                ended(Some(7), false),
                ended(None, true),
            ]
        };
        assert_eq!(seen, vec![expected(true), expected(false)]);
    });
}

fn tool_with_output(
    tool_use_event_id: &str,
    output_json: &str,
) -> agent_controller::RuntimeInterruptToolResult {
    agent_controller::RuntimeInterruptToolResult {
        tool_use_event_id: tool_use_event_id.to_owned(),
        result: Some(agent_controller::RuntimeContextToolResult {
            model_tool_call_id: "call-1".to_owned(),
            output_json: output_json.to_owned(),
            is_error: true,
        }),
    }
}

#[test]
fn a_reschedule_deadline_is_read_as_an_rfc_3339_time_and_an_interrupt_tool_result_as_a_stored_tool_result()
 {
    run(TestClock::Paused, async {
        let mut seen = Vec::new();
        for committed in [true, false] {
            let mut answers = Vec::new();
            for deadline in [
                "2026-99-99T99:99:99+99:99",
                "2026-02-30T12:00:00Z",
                "2026-11-28T24:00:00Z",
                "2026-11-28T12:00:00+24:00",
                "2026-11-28T12:00:01Z",
                "2026-11-28T12:00:01.123456789+08:00",
                "2028-02-29T00:00:00-05:30",
            ] {
                answers.push(
                    request_end_answer(
                        retrying_end(),
                        request_end(committed, "evt-end", rescheduled(deadline), vec![]),
                    )
                    .await
                    .map(|ended| ended.committed == committed && ended.retries),
                );
            }
            for output_json in [
                "{}",
                "5",
                "[]",
                r#"[{"type":"text"}]"#,
                r#"[{"type":"text","text":"the tool failed","code":7}]"#,
                r#"[{"type":"image","attachmentRef":"att_1","mimeType":"image/png"}]"#,
                "",
                r#""the tool failed""#,
                r#""""#,
                r#"[{"type":"text","text":"seen"},{"type":"media","attachmentRef":"att_1","mimeType":"image/png"}]"#,
            ] {
                answers.push(
                    request_end_answer(
                        completed_end(),
                        request_end(
                            committed,
                            "evt-end",
                            ordinary(None),
                            vec![
                                tool_with_output("evt-tool", output_json),
                                cancelled_tool("evt-other-tool"),
                            ],
                        ),
                    )
                    .await
                    .map(|ended| ended.committed == committed && !ended.retries),
                );
            }
            seen.push(answers);
        }
        let schema = || Err(error(WriterErrorCode::SchemaMismatch, false));
        let expected = || {
            vec![
                schema(),
                schema(),
                schema(),
                schema(),
                Ok(true),
                Ok(true),
                Ok(true),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                Ok(true),
                Ok(true),
                Ok(true),
            ]
        };
        assert_eq!(seen, vec![expected(), expected()]);
    });
}

#[test]
fn a_request_end_states_its_outcome_as_the_stored_request_reads_it() {
    run(TestClock::Paused, async {
        let mut sent = Vec::new();
        let failed_for_good = RequestEnd {
            outcome: RequestOutcome::Failed {
                error: RequestErrorKind::GatewayProtocol,
                turn_error: TurnError {
                    error_type: ErrorType::Unknown,
                    message: "internal error".into(),
                    stop: TurnStop::EndTurn,
                },
            },
            ..completed_end()
        };
        for end in [
            completed_end(),
            retrying_end(),
            failed_end(),
            failed_for_good,
            interrupted_end(),
        ] {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let _asking =
                thread.spawn(async move { writer.end_request(&owner, &scope(), end).await });
            let held = agent_controller.next().await;
            let request = held.request::<agent_controller::WriteRequestEndRequest>();
            let _ = held.fail(GrpcCode::InvalidArgument);
            thread.close().await;
            sent.push((
                request.is_error,
                request.error_kind,
                request.finish_reason,
                request.usage.is_some(),
                request
                    .reschedule
                    .map(|reschedule| (reschedule.attempt, reschedule.backoff_ms)),
                request.turn_error.map(|error| {
                    (
                        error.error_type,
                        error.message,
                        error.retry_status,
                        error.stop_reason,
                    )
                }),
                request.interrupt_settlement.map(|settlement| {
                    (
                        settlement.runtime_input_id,
                        settlement.interrupt_ref.map(|interrupt| interrupt.call_id),
                    )
                }),
            ));
        }
        let text = str::to_owned;
        assert_eq!(
            sent,
            vec![
                (false, text(""), text("stop"), true, None, None, None),
                (
                    true,
                    text("provider_error"),
                    text(""),
                    false,
                    Some((1, 1_000)),
                    None,
                    None
                ),
                (
                    true,
                    text("provider_error"),
                    text(""),
                    false,
                    None,
                    Some((
                        text("model_request_failed_error"),
                        text("the model request failed"),
                        text("exhausted"),
                        text("retries_exhausted"),
                    )),
                    None
                ),
                (
                    true,
                    text("gateway_protocol_error"),
                    text(""),
                    false,
                    None,
                    Some((
                        text("unknown_error"),
                        text("internal error"),
                        text("terminal"),
                        text("end_turn"),
                    )),
                    None
                ),
                (
                    true,
                    text("runtime_interrupted"),
                    text(""),
                    false,
                    None,
                    None,
                    Some((text("rin_interrupt"), Some(text("call-1"))))
                ),
            ]
        );
    });
}

fn shaped_as<T>(committed: bool, answer: &WriteAnswer<T>) -> bool {
    matches!(answer, WriteAnswer::Committed(_)) == committed
}

fn text_block() -> BlockWrite {
    BlockWrite {
        write: WriteId(WRITE_ID.to_owned()),
        request: ModelRequestId("mreq_01".to_owned()),
        block: CompletedBlock::Text {
            event: EventId(EVENT_ID.to_owned()),
            reasoning: vec![],
            text: "hello".into(),
        },
    }
}

fn thinking_block() -> BlockWrite {
    BlockWrite {
        block: CompletedBlock::ThinkingStarted {
            event: EventId(EVENT_ID.to_owned()),
        },
        ..text_block()
    }
}

#[test]
fn an_idle_a_termination_or_a_block_answered_without_its_event_ids_or_its_place_ends_the_write_with_schema_mismatch()
 {
    run(TestClock::Paused, async {
        let idle = |committed: bool, id: &str| agent_controller::FinishIdleResponse {
            outcome: Some(if committed {
                finish_idle_response::Outcome::Committed(agent_controller::FinishIdleCommitted {
                    idle_event_id: id.to_owned(),
                })
            } else {
                finish_idle_response::Outcome::Duplicate(agent_controller::FinishIdleDuplicate {
                    idle_event_id: id.to_owned(),
                })
            }),
        };
        let terminated = |committed: bool, failure: &str, closeout: &str| {
            agent_controller::CommitRuntimeTerminationResponse {
                outcome: Some(if committed {
                    commit_runtime_termination_response::Outcome::Committed(
                        agent_controller::RuntimeTerminationCommitted {
                            failure_event_id: failure.to_owned(),
                            closeout_event_id: closeout.to_owned(),
                        },
                    )
                } else {
                    commit_runtime_termination_response::Outcome::Duplicate(
                        agent_controller::RuntimeTerminationDuplicate {
                            failure_event_id: failure.to_owned(),
                            closeout_event_id: closeout.to_owned(),
                        },
                    )
                }),
            }
        };
        let event = |committed: bool, id: &str, sequence: Option<i64>| {
            agent_controller::WriteEventResponse {
                outcome: Some(if committed {
                    write_event_response::Outcome::Committed(
                        agent_controller::WriteEventCommitted {
                            event_id: id.to_owned(),
                            assigned_message_sequence: sequence,
                        },
                    )
                } else {
                    write_event_response::Outcome::Duplicate(
                        agent_controller::WriteEventDuplicate {
                            event_id: id.to_owned(),
                            assigned_message_sequence: sequence,
                        },
                    )
                }),
            }
        };
        let mut seen = Vec::new();
        for committed in [true, false] {
            let finish = |response| {
                answered(
                    |writer, owner| async move {
                        writer
                            .finish_idle(
                                &owner,
                                &scope(),
                                &RunId("evt_run".to_owned()),
                                TurnStop::EndTurn,
                                None,
                            )
                            .await
                    },
                    response,
                )
            };
            let terminate = |response| {
                answered(
                    |writer, owner| async move {
                        writer.terminate(&owner, &scope(), termination()).await
                    },
                    response,
                )
            };
            let block = |write: BlockWrite, response| {
                answered(
                    |writer, owner| async move { writer.write_block(&owner, &scope(), write).await },
                    response,
                )
            };
            seen.push(vec![
                finish(idle(committed, ""))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(terminated(committed, "", "evt-closeout"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(terminated(committed, "evt-failure", ""))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(thinking_block(), event(committed, "", None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(thinking_block(), event(committed, EVENT_ID, Some(3)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(text_block(), event(committed, EVENT_ID, None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(text_block(), event(committed, EVENT_ID, Some(0)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                finish(idle(committed, "evt-idle"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(terminated(committed, "evt-failure", "evt-closeout"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(thinking_block(), event(committed, EVENT_ID, None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                block(text_block(), event(committed, EVENT_ID, Some(3)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
            ]);
        }
        let schema = || Err(error(WriterErrorCode::SchemaMismatch, false));
        let expected = || {
            vec![
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                schema(),
                Ok(true),
                Ok(true),
                Ok(true),
                Ok(true),
            ]
        };
        assert_eq!(seen, vec![expected(), expected()]);
    });
}

#[test]
fn a_text_block_is_written_under_its_own_event_id_with_its_reply_as_the_context_it_adds() {
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = adapter();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking =
            thread.spawn(async move { writer.write_block(&owner, &scope(), text_block()).await });
        let held = agent_controller.next().await;
        let request = held.request::<agent_controller::WriteEventRequest>();
        let _ = held.answer(&agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Committed(
                agent_controller::WriteEventCommitted {
                    event_id: EVENT_ID.to_owned(),
                    assigned_message_sequence: Some(5),
                },
            )),
        });
        let written = asking.join().await;
        thread.close().await;
        assert_eq!(
            (
                request.event_type.as_str(),
                serde_json::from_str::<serde_json::Value>(&request.payload_json).ok(),
                request.preallocated_event_id.as_deref(),
                request.model_request_id.as_str(),
                request
                    .assistant_context_delta
                    .map(|delta| delta.parts.len()),
                written,
            ),
            (
                "agent.message",
                Some(serde_json::json!({
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "hello"}],
                })),
                Some(EVENT_ID),
                "mreq_01",
                Some(1),
                Ok(Ok(WriteAnswer::Committed(BlockWritten {
                    event: EventId(EVENT_ID.to_owned()),
                    sequence: Some(ContextSequence(5)),
                }))),
            )
        );
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceiptServed {
    Whole,
    AtAnotherOffset,
    EndingAtAnotherSize,
    UnderTwoDigests,
    SplicedUnderOneDigest,
    Stale,
}

fn receipt_of(cancelled: &[&str]) -> agent_controller::CommitInputsCommitted {
    agent_controller::CommitInputsCommitted {
        application: Some(commit_inputs_committed::Application::Interrupt(
            agent_controller::CommitInputsInterruptApplication {
                script_notices: Vec::new(),
                interrupt_tool_results: vec![cancelled_tool("evt-tool")],
                cancelled_runtime_input_ids: cancelled.iter().map(|id| (*id).to_owned()).collect(),
                committed_entries: vec![agent_controller::LoadedEntry {
                    sequence: 7,
                    kind: "user".to_owned(),
                    source: Some("user".to_owned()),
                    input_key: Some("rin_taken:0".to_owned()),
                    ..Default::default()
                }],
                thread_closed: true,
            },
        )),
    }
}

fn receipt_page(
    data: &[u8],
    offset: usize,
    total: usize,
    digest: &[u8],
    continuation: &str,
) -> agent_controller::ReadInputContentResponse {
    agent_controller::ReadInputContentResponse {
        outcome: Some(
            agent_controller::read_input_content_response::Outcome::Page(
                agent_controller::InputContentPage {
                    continuation: continuation.to_owned(),
                    receipt: Some(agent_controller::ReceiptRange {
                        data: data.to_vec(),
                        offset: i64::try_from(offset).expect("the test's offset fits"),
                        total_bytes: i64::try_from(total).expect("the test's size fits"),
                        digest: digest.to_vec(),
                    }),
                    ..Default::default()
                },
            ),
        ),
    }
}

#[test]
fn an_interrupt_commit_answered_by_its_receipt_is_joined_and_applied_once_and_a_range_that_disagrees_or_a_stale_read_applies_nothing()
 {
    run(TestClock::Paused, async {
        let stored = receipt_of(&["rin_a", "rin_b"]);
        let other = receipt_of(&["rin_b", "rin_a"]);
        let (bytes, other_bytes) = (stored.encode_to_vec(), other.encode_to_vec());
        let sha = |bytes: &[u8]| {
            ring::digest::digest(&ring::digest::SHA256, bytes)
                .as_ref()
                .to_vec()
        };
        let (digest, other_digest) = (sha(&bytes), sha(&other_bytes));
        let mid = bytes
            .windows(5)
            .position(|window| window == b"rin_b")
            .expect("the receipt names rin_b")
            - 2;
        let mut spliced = bytes[..mid].to_vec();
        spliced.extend_from_slice(&other_bytes[mid..]);
        let spliced_decodes = agent_controller::CommitInputsCommitted::decode(spliced.as_slice())
            .is_ok_and(|decoded| decoded != stored);
        let mut ends = Vec::new();
        for served in [
            ReceiptServed::Whole,
            ReceiptServed::AtAnotherOffset,
            ReceiptServed::EndingAtAnotherSize,
            ReceiptServed::UnderTwoDigests,
            ReceiptServed::SplicedUnderOneDigest,
            ReceiptServed::Stale,
        ] {
            let (adapter, mut agent_controller) = adapter();
            let thread = Scope::root();
            let asking = thread.spawn({
                let signal = thread.signal();
                async move {
                    adapter
                        .commit_interrupt(&signal, &scope(), &interrupt())
                        .await
                }
            });
            let commit = agent_controller.next().await;
            let first_method = commit.method;
            let _ = commit.answer(&inputs_committed(Some(
                commit_inputs_committed::Application::ReceiptContinuation("receipt-0".to_owned()),
            )));
            let read = agent_controller.next().await;
            let mut methods = vec![first_method, read.method];
            let _ = match served {
                ReceiptServed::Stale => read.answer(&agent_controller::ReadInputContentResponse {
                    outcome: Some(
                        agent_controller::read_input_content_response::Outcome::Stale(
                            agent_controller::InputContentStale {},
                        ),
                    ),
                }),
                _ => read.answer(&receipt_page(
                    &bytes[..mid],
                    0,
                    bytes.len(),
                    &digest,
                    "receipt-1",
                )),
            };
            if served != ReceiptServed::Stale {
                let second = agent_controller.next().await;
                methods.push(second.method);
                let page = match served {
                    ReceiptServed::Whole => {
                        receipt_page(&bytes[mid..], mid, bytes.len(), &digest, "")
                    }
                    ReceiptServed::AtAnotherOffset => {
                        receipt_page(&bytes[mid..], mid + 1, bytes.len(), &digest, "")
                    }
                    ReceiptServed::EndingAtAnotherSize => {
                        receipt_page(&bytes[mid..], mid, bytes.len() + 1, &digest, "")
                    }
                    ReceiptServed::UnderTwoDigests => {
                        receipt_page(&other_bytes[mid..], mid, bytes.len(), &other_digest, "")
                    }
                    ReceiptServed::SplicedUnderOneDigest | ReceiptServed::Stale => {
                        receipt_page(&other_bytes[mid..], mid, bytes.len(), &digest, "")
                    }
                };
                let _ = second.answer(&page);
            }
            let end = asking.join().await.expect("the asking task ends");
            sleep(Duration::from_secs(10)).await;
            let again = agent_controller.try_next().map(|call| call.method);
            thread.close().await;
            ends.push((served, methods, end, again));
        }
        let read = "ReadInputContent";
        assert_eq!(
            (spliced_decodes, ends),
            (
                true,
                vec![
                    (
                        ReceiptServed::Whole,
                        vec!["CommitInputs", read, read],
                        Ok(InterruptCommit::Committed(InterruptReceipt {
                            script_notices: Vec::new(),
                            closed: vec![closed_tool()],
                            cancelled: vec![
                                RuntimeInputId("rin_a".to_owned()),
                                RuntimeInputId("rin_b".to_owned())
                            ],
                            committed: vec![Arc::new(ContextEntry {
                                sequence: ContextSequence(7),
                                kind: EntryKind::User,
                                source: Some(UserSource::User),
                                input: Some(InputKey("rin_taken:0".to_owned())),
                                notice: None,
                                request: None,
                                parts: vec![],
                            })],
                            thread: InterruptedThread::Closed,
                        })),
                        None
                    ),
                    (
                        ReceiptServed::AtAnotherOffset,
                        vec!["CommitInputs", read, read],
                        malformed(),
                        None
                    ),
                    (
                        ReceiptServed::EndingAtAnotherSize,
                        vec!["CommitInputs", read, read],
                        malformed(),
                        None
                    ),
                    (
                        ReceiptServed::UnderTwoDigests,
                        vec!["CommitInputs", read, read],
                        malformed(),
                        None
                    ),
                    (
                        ReceiptServed::SplicedUnderOneDigest,
                        vec!["CommitInputs", read, read],
                        malformed(),
                        None
                    ),
                    (
                        ReceiptServed::Stale,
                        vec!["CommitInputs", read],
                        Ok(InterruptCommit::Stale),
                        None
                    ),
                ]
            )
        );
    });
}

#[test]
fn a_write_that_the_threads_interrupt_refuses_is_answered_so_for_an_event_a_request_end_and_an_idle()
 {
    run(TestClock::Paused, async {
        let refused = agent_controller::WriteRefusedByInterrupt::default;
        let block = answered(
            |writer, owner| async move { writer.write_block(&owner, &scope(), text_block()).await },
            agent_controller::WriteEventResponse {
                outcome: Some(write_event_response::Outcome::RefusedByInterrupt(refused())),
            },
        )
        .await;
        let end =
            answered(
                |writer, owner| async move {
                    writer.end_request(&owner, &scope(), completed_end()).await
                },
                agent_controller::WriteRequestEndResponse {
                    outcome: Some(write_request_end_response::Outcome::RefusedByInterrupt(
                        refused(),
                    )),
                },
            )
            .await;
        let idle = answered(
            |writer, owner| async move {
                writer
                    .finish_idle(
                        &owner,
                        &scope(),
                        &RunId("evt-run".to_owned()),
                        TurnStop::EndTurn,
                        None,
                    )
                    .await
            },
            agent_controller::FinishIdleResponse {
                outcome: Some(finish_idle_response::Outcome::RefusedByInterrupt(refused())),
            },
        )
        .await;
        assert_eq!(
            (block, end, idle),
            (
                Ok(WriteAnswer::BarrierStale),
                Ok(WriteAnswer::BarrierStale),
                Ok(WriteAnswer::BarrierStale)
            )
        );
    });
}

async fn interrupted_end_answered(
    receipt: Result<agent_controller::CommitInputsResponse, GrpcCode>,
) -> (
    Result<WriteAnswer<RequestEnded>, TurnWriteError>,
    agent_controller::CommitInputsRequest,
) {
    let (writer, mut agent_controller) = adapter();
    let thread = Scope::root();
    let owner = thread.spawner();
    let asking = thread.spawn(async move {
        writer
            .end_request(&owner, &scope(), interrupted_end())
            .await
    });
    let cut = agent_controller::LoadedEntry {
        sequence: 8,
        kind: "runtime_notification".to_owned(),
        input_key: Some("reply_cut:mreq_01".to_owned()),
        parts_json: vec![r#"{"type":"text","text":"cut"}"#.to_owned()],
        ..Default::default()
    };
    let _ = agent_controller
        .next()
        .await
        .answer(&agent_controller::WriteRequestEndResponse {
            outcome: Some(write_request_end_response::Outcome::Committed(
                agent_controller::WriteRequestEndCommitted {
                    script_notices: Vec::new(),
                    request_end_event_id: "evt-end".to_owned(),
                    disposition: ordinary(Some(7)),
                    interrupt_tool_results: vec![],
                    cut_reply_entry: Some(cut),
                },
            )),
        });
    let held = agent_controller.next().await;
    let asked = held.request::<agent_controller::CommitInputsRequest>();
    let _ = match receipt {
        Ok(response) => held.answer(&response),
        Err(code) => held.fail(code),
    };
    let end = asking.join().await.expect("the asking task ends");
    thread.close().await;
    (end, asked)
}

#[test]
fn a_request_end_that_settles_an_interrupt_carries_the_entry_that_says_the_reply_was_cut_and_the_interrupts_receipt_read_under_its_identity()
 {
    run(TestClock::Paused, async {
        let receipt = inputs_answer(commit_inputs_response::Outcome::Committed(receipt_of(&[
            "rin_b",
        ])));
        let seen = vec![
            interrupted_end_answered(Ok(receipt)).await,
            interrupted_end_answered(Ok(stale())).await,
            interrupted_end_answered(Ok(barrier_stale())).await,
            interrupted_end_answered(Err(GrpcCode::InvalidArgument)).await,
        ];
        let asked = agent_controller::CommitInputsRequest {
            scope: Some(wire_scope(&scope())),
            runtime_input_id: "rin_interrupt".to_owned(),
            interrupt_ref: Some(agent_controller::InterruptRef {
                call_id: "call-1".to_owned(),
            }),
            ..Default::default()
        };
        let ended = RequestEnded {
            event: EventId("evt-end".to_owned()),
            sealed: Some(ContextSequence(7)),
            retry_in: None,
            cut_notice: Some(Arc::new(ContextEntry {
                sequence: ContextSequence(8),
                kind: EntryKind::Notification,
                source: None,
                input: Some(InputKey("reply_cut:mreq_01".to_owned())),
                notice: None,
                request: None,
                parts: vec![ContextPart::Text("cut".into())],
            })),
            interrupt: Some(InterruptReceipt {
                script_notices: Vec::new(),
                closed: vec![closed_tool()],
                cancelled: vec![RuntimeInputId("rin_b".to_owned())],
                committed: vec![Arc::new(ContextEntry {
                    sequence: ContextSequence(7),
                    kind: EntryKind::User,
                    source: Some(UserSource::User),
                    input: Some(InputKey("rin_taken:0".to_owned())),
                    notice: None,
                    request: None,
                    parts: vec![],
                })],
                thread: InterruptedThread::Closed,
            }),
        };
        assert_eq!(
            seen,
            vec![
                (Ok(WriteAnswer::Committed(ended)), asked.clone()),
                (Ok(WriteAnswer::Stale), asked.clone()),
                (
                    Err(error(WriterErrorCode::SchemaMismatch, false)),
                    asked.clone()
                ),
                (Err(error(WriterErrorCode::Unknown, false)), asked),
            ]
        );
    });
}

#[test]
fn a_termination_states_its_cause_in_the_form_that_agent_controller_admits() {
    run(TestClock::Paused, async {
        let mut sent = Vec::new();
        for cause in [
            TerminationCause::Provider {
                code: "provider_request_invalid".into(),
                message: "the provider refused the request".into(),
            },
            TerminationCause::InvalidSequence,
            TerminationCause::InputCommitExhausted,
        ] {
            let (writer, mut agent_controller) = adapter();
            let thread = Scope::root();
            let owner = thread.spawner();
            let termination = Termination {
                write: WriteId(WRITE_ID.to_owned()),
                cause,
            };
            let _asking =
                thread.spawn(async move { writer.terminate(&owner, &scope(), termination).await });
            let held = agent_controller.next().await;
            let request = held.request::<agent_controller::CommitRuntimeTerminationRequest>();
            let _ = held.fail(GrpcCode::InvalidArgument);
            thread.close().await;
            sent.push(request.failure.map(|failure| {
                (
                    failure.r#type,
                    failure.code,
                    failure.message,
                    failure.reason,
                )
            }));
        }
        let text = str::to_owned;
        assert_eq!(
            sent,
            vec![
                Some((
                    text("provider"),
                    text("provider_request_invalid"),
                    text("the provider refused the request"),
                    text("")
                )),
                Some((
                    text("runtime"),
                    text("runtime_invalid_sequence"),
                    text("internal error"),
                    text("runtime_contract_validation")
                )),
                Some((
                    text("runtime"),
                    text("runtime_persistence_exhausted"),
                    text("internal error"),
                    text("runtime_input_commit_exhausted")
                )),
            ]
        );
    });
}
