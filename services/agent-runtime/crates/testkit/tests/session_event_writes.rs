use std::time::Duration;

use prost::Message;

use tetral_runtime_core::answers::{
    AcceptedInputAnswer, AcceptedInputCommit, AgentMail, ControlInputAnswer, EventAck,
    TaskNotificationRejection, WriteAnswer,
};
use tetral_runtime_core::failures::{RuntimeFailure, SessionEventWriterError, WriterErrorCode};
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{ContextSequence, DeliveryId, EventId, RuntimeBindingToken};
use tetral_runtime_core::ports::{ContextLoader, SessionEventWriter};
use tetral_runtime_kernel::{Instant, Scope, now, sleep};
use tetral_runtime_ports::context_loader::AgentControllerContextLoader;
use tetral_runtime_ports::session_event_writer::AgentControllerSessionEventWriter;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    commit_inputs_committed, commit_inputs_response, commit_runtime_termination_response,
    commit_task_notification_result_response, finish_idle_response, read_agent_mail_response,
    runtime_interrupt_tool_result, write_event_response, write_request_end_committed,
    write_request_end_duplicate, write_request_end_response,
};
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::{
    CallEnd, FakeAgentController, FakeAgentControllerCalls, HeldCall, fake_agent_controller,
    panic_site,
};
use tetral_runtime_testkit::runtime_harness::{recorded_telemetry, shaped};
use tetral_runtime_testkit::{TestClock, run};

const WRITE_ID: &str = "write-0001";
const EVENT_ID: &str = "evt-0001";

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

fn ack(event_id: &str) -> EventAck {
    EventAck {
        event_id: EventId(event_id.to_owned()),
        assigned_message_sequence: None,
    }
}

fn write_event_deadline_ms(request: &agent_controller::WriteEventRequest) -> u128 {
    let bytes = u128::try_from(request.encoded_len()).unwrap();
    3_000 + (2_000 * bytes).div_ceil(1024 * 1024)
}

fn writer() -> (
    AgentControllerSessionEventWriter<FakeAgentControllerCalls>,
    FakeAgentController,
) {
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    (
        AgentControllerSessionEventWriter::new(calls),
        agent_controller,
    )
}

fn loader() -> (
    AgentControllerContextLoader<FakeAgentControllerCalls>,
    FakeAgentController,
) {
    let (calls, agent_controller) = fake_agent_controller(agent_controller_method_policies());
    (AgentControllerContextLoader::new(calls), agent_controller)
}

fn error(code: WriterErrorCode, retryable: bool) -> SessionEventWriterError {
    SessionEventWriterError { code, retryable }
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
    ] {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = writer();
            let thread = Scope::root();
            let owner = thread.spawner();
            let start = now();
            let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
            let (writer, mut agent_controller) = writer();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking =
                thread.spawn(async move { writer.append(&owner, write(Some(EVENT_ID))).await });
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
            let (writer, mut agent_controller) = writer();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking =
                thread.spawn(async move { writer.append(&owner, write(Some(EVENT_ID))).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asker = thread.child();
        let asked = asker.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asked = thread.spawn(async move { writer.append(&owner, write(None)).await });
        let held = agent_controller.next().await;
        drop(thread);
        assert!(asked.join().await.is_err());
        sleep(Duration::from_millis(1_000)).await;
        assert_eq!(held.answer(&committed(EVENT_ID)), CallEnd::RanToItsAnswer);
    });
}

fn barrier_stale_message() -> agent_controller::CommitInputsResponse {
    agent_controller::CommitInputsResponse {
        outcome: Some(commit_inputs_response::Outcome::BarrierStale(
            agent_controller::CommitInputsBarrierStale {},
        )),
    }
}

fn stale_message() -> agent_controller::CommitInputsResponse {
    agent_controller::CommitInputsResponse {
        outcome: Some(commit_inputs_response::Outcome::Stale(
            agent_controller::CommitInputsStale {},
        )),
    }
}

fn barrier_stale_notification() -> agent_controller::CommitTaskNotificationResultResponse {
    agent_controller::CommitTaskNotificationResultResponse {
        outcome: Some(
            commit_task_notification_result_response::Outcome::BarrierStale(
                agent_controller::CommitTaskNotificationResultBarrierStale {},
            ),
        ),
    }
}

fn stale_notification() -> agent_controller::CommitTaskNotificationResultResponse {
    agent_controller::CommitTaskNotificationResultResponse {
        outcome: Some(commit_task_notification_result_response::Outcome::Stale(
            agent_controller::CommitTaskNotificationResultStale {},
        )),
    }
}

enum Answer {
    Message(agent_controller::CommitInputsResponse),
    Notification(agent_controller::CommitTaskNotificationResultResponse),
}

#[test]
fn an_accepted_input_commit_answered_barrier_stale_returns_it_and_answered_stale_returns_stale() {
    let cases = [
        (
            AcceptedInputCommit::Message(agent_controller::CommitInputsRequest::default()),
            Answer::Message(barrier_stale_message()),
            AcceptedInputAnswer::BarrierStale,
        ),
        (
            AcceptedInputCommit::TaskNotification(
                agent_controller::CommitTaskNotificationResultRequest::default(),
            ),
            Answer::Notification(barrier_stale_notification()),
            AcceptedInputAnswer::BarrierStale,
        ),
        (
            AcceptedInputCommit::Message(agent_controller::CommitInputsRequest::default()),
            Answer::Message(stale_message()),
            AcceptedInputAnswer::Stale,
        ),
        (
            AcceptedInputCommit::TaskNotification(
                agent_controller::CommitTaskNotificationResultRequest::default(),
            ),
            Answer::Notification(stale_notification()),
            AcceptedInputAnswer::Stale,
        ),
    ];
    for (commit, answer, expected) in cases {
        run(TestClock::Paused, async {
            let (loader, mut agent_controller) = loader();
            let thread = Scope::root();
            let signal = thread.signal();
            let asking =
                thread.spawn(async move { loader.commit_accepted_input(&signal, commit).await });
            let held = agent_controller.next().await;
            let method = held.method;
            match answer {
                Answer::Message(response) => held.answer(&response),
                Answer::Notification(response) => held.answer(&response),
            };
            let expected_method = match expected {
                _ if matches!(method, "CommitInputs") => "CommitInputs",
                _ => "CommitTaskNotificationResult",
            };
            assert_eq!(
                (method, asking.join().await),
                (expected_method, Ok(Ok(expected)))
            );
            sleep(Duration::from_millis(10_000)).await;
            assert!(agent_controller.try_next().is_none());
            thread.close().await;
        });
    }
}

async fn commit_answered(
    commit: AcceptedInputCommit,
    replies: Vec<Result<Answer, GrpcCode>>,
) -> (
    Result<AcceptedInputAnswer, RuntimeFailure>,
    Vec<&'static str>,
) {
    let (loader, mut agent_controller) = loader();
    let thread = Scope::root();
    let signal = thread.signal();
    let asking = thread.spawn(async move { loader.commit_accepted_input(&signal, commit).await });
    let mut methods = Vec::new();
    for reply in replies {
        let held = agent_controller.next().await;
        methods.push(held.method);
        let _ = match reply {
            Ok(Answer::Message(response)) => held.answer(&response),
            Ok(Answer::Notification(response)) => held.answer(&response),
            Err(code) => held.fail(code),
        };
    }
    let end = asking.join().await.expect("the asking task ends");
    sleep(Duration::from_millis(10_000)).await;
    if let Some(again) = agent_controller.try_next() {
        methods.push(again.method);
    }
    thread.close().await;
    (end, methods)
}

fn rejected_notification(
    reason: agent_controller::TaskNotificationRejectionReason,
) -> agent_controller::CommitTaskNotificationResultResponse {
    agent_controller::CommitTaskNotificationResultResponse {
        outcome: Some(commit_task_notification_result_response::Outcome::Rejected(
            agent_controller::CommitTaskNotificationResultRejected {
                reason: reason as i32,
            },
        )),
    }
}

#[test]
fn a_task_notification_answered_already_exists_is_rejected_for_a_payload_mismatch_and_every_other_status_and_message_keep_their_mapping()
 {
    run(TestClock::Paused, async {
        let notification = || {
            AcceptedInputCommit::TaskNotification(
                agent_controller::CommitTaskNotificationResultRequest::default(),
            )
        };
        let message =
            || AcceptedInputCommit::Message(agent_controller::CommitInputsRequest::default());
        const NOTIFY: &str = "CommitTaskNotificationResult";
        let seen = vec![
            commit_answered(notification(), vec![Err(GrpcCode::AlreadyExists)]).await,
            commit_answered(
                notification(),
                vec![Ok(Answer::Notification(rejected_notification(
                    agent_controller::TaskNotificationRejectionReason::TargetInvalid,
                )))],
            )
            .await,
            commit_answered(notification(), vec![Err(GrpcCode::InvalidArgument)]).await,
            commit_answered(
                notification(),
                vec![
                    Err(GrpcCode::Unavailable),
                    Ok(Answer::Notification(stale_notification())),
                ],
            )
            .await,
            commit_answered(message(), vec![Err(GrpcCode::AlreadyExists)]).await,
        ];
        assert_eq!(
            seen,
            vec![
                (
                    Ok(AcceptedInputAnswer::TaskNotificationRejected(
                        TaskNotificationRejection::PayloadMismatch
                    )),
                    vec![NOTIFY],
                ),
                (
                    Ok(AcceptedInputAnswer::TaskNotificationRejected(
                        TaskNotificationRejection::Reason(
                            agent_controller::TaskNotificationRejectionReason::TargetInvalid
                        )
                    )),
                    vec![NOTIFY],
                ),
                (
                    Err(RuntimeFailure::AgentControllerCall(
                        GrpcCode::InvalidArgument
                    )),
                    vec![NOTIFY],
                ),
                (Ok(AcceptedInputAnswer::Stale), vec![NOTIFY, NOTIFY]),
                (
                    Err(RuntimeFailure::AgentControllerCall(GrpcCode::AlreadyExists)),
                    vec!["CommitInputs"],
                ),
            ]
        );
    });
}

async fn loader_answered<T, F, Fut, R>(ask: F, response: R) -> Result<T, RuntimeFailure>
where
    T: Send + 'static,
    F: FnOnce(
        AgentControllerContextLoader<FakeAgentControllerCalls>,
        tetral_runtime_kernel::StopSignal,
    ) -> Fut,
    Fut: std::future::Future<Output = Result<T, RuntimeFailure>> + Send + 'static,
    R: Message,
{
    let (loader, mut agent_controller) = loader();
    let thread = Scope::root();
    let asking = thread.spawn(ask(loader, thread.signal()));
    let _ = agent_controller.next().await.answer(&response);
    let end = asking.join().await.expect("the asking task ends");
    sleep(Duration::from_secs(10)).await;
    let again = agent_controller.try_next().map(|call| call.method);
    thread.close().await;
    assert_eq!(again, None, "an answer is not asked again");
    end
}

fn inputs_committed(
    application: Option<commit_inputs_committed::Application>,
) -> agent_controller::CommitInputsResponse {
    agent_controller::CommitInputsResponse {
        outcome: Some(commit_inputs_response::Outcome::Committed(
            agent_controller::CommitInputsCommitted { application },
        )),
    }
}

fn context_application() -> Option<commit_inputs_committed::Application> {
    Some(commit_inputs_committed::Application::Context(
        agent_controller::CommitInputsContextApplication {
            assigned_context_sequences: vec![3],
            ..Default::default()
        },
    ))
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

fn control_request(interrupt: bool) -> agent_controller::CommitInputsRequest {
    agent_controller::CommitInputsRequest {
        interrupt_ref: interrupt.then(|| agent_controller::InterruptRef {
            call_id: "call-1".to_owned(),
        }),
        ..Default::default()
    }
}

fn notification_committed(
    sequences: Vec<i64>,
) -> agent_controller::CommitTaskNotificationResultResponse {
    agent_controller::CommitTaskNotificationResultResponse {
        outcome: Some(
            commit_task_notification_result_response::Outcome::Committed(
                agent_controller::CommitTaskNotificationResultCommitted {
                    assigned_context_sequences: sequences,
                },
            ),
        ),
    }
}

fn mail_found(delivery_id: &str, content: &str) -> agent_controller::ReadAgentMailResponse {
    agent_controller::ReadAgentMailResponse {
        outcome: Some(read_agent_mail_response::Outcome::Found(
            agent_controller::ReadAgentMailFound {
                delivery_id: delivery_id.to_owned(),
                content: content.to_owned(),
            },
        )),
    }
}

fn malformed<T>() -> Result<T, RuntimeFailure> {
    Err(RuntimeFailure::MalformedAgentControllerAnswer)
}

#[test]
fn a_commit_or_mail_answer_that_lacks_what_its_request_needs_is_a_malformed_agent_controller_answer()
 {
    run(TestClock::Paused, async {
        let message = |application| {
            loader_answered(
                |loader, signal| async move {
                    loader
                        .commit_accepted_input(
                            &signal,
                            AcceptedInputCommit::Message(
                                agent_controller::CommitInputsRequest::default(),
                            ),
                        )
                        .await
                        .map(|answer| matches!(answer, AcceptedInputAnswer::MessageCommitted(_)))
                },
                inputs_committed(application),
            )
        };
        let messages = vec![
            message(None).await,
            message(interrupt_application(vec![])).await,
            message(context_application()).await,
        ];
        let control = |interrupt: bool, application| {
            loader_answered(
                move |loader, signal| async move {
                    loader
                        .commit_control_input(&signal, control_request(interrupt))
                        .await
                        .map(|answer| matches!(answer, ControlInputAnswer::Committed(_)))
                },
                inputs_committed(application),
            )
        };
        let controls = vec![
            control(false, None).await,
            control(true, None).await,
            control(false, interrupt_application(vec![])).await,
            control(true, context_application()).await,
            control(
                true,
                interrupt_application(vec![tool_with_error("evt-tool", true, "{}")]),
            )
            .await,
            control(
                true,
                interrupt_application(vec![cancelled_tool("evt-tool"), cancelled_tool("evt-tool")]),
            )
            .await,
            control(false, context_application()).await,
            control(
                true,
                interrupt_application(vec![
                    tool_with_error(
                        "evt-tool",
                        true,
                        r#"{"type":"tool_failed","message":"the tool failed"}"#,
                    ),
                    cancelled_tool("evt-other-tool"),
                ]),
            )
            .await,
        ];
        let notification = |sequences| {
            loader_answered(
                |loader, signal| async move {
                    loader
                        .commit_accepted_input(
                            &signal,
                            AcceptedInputCommit::TaskNotification(
                                agent_controller::CommitTaskNotificationResultRequest::default(),
                            ),
                        )
                        .await
                },
                notification_committed(sequences),
            )
        };
        let committed_at = |sequence| {
            Ok(AcceptedInputAnswer::TaskNotificationCommitted {
                assigned_context_sequences: vec![ContextSequence(sequence)],
            })
        };
        let notifications = vec![
            notification(vec![]).await,
            notification(vec![5, 6]).await,
            notification(vec![0]).await,
            notification(vec![-5]).await,
            notification(vec![9_007_199_254_740_992]).await,
            notification(vec![5]).await,
            notification(vec![9_007_199_254_740_991]).await,
        ];
        let mail = |response| {
            loader_answered(
                |loader, signal| async move {
                    loader
                        .read_agent_mail(&signal, agent_controller::ReadAgentMailRequest::default())
                        .await
                },
                response,
            )
        };
        let mails = vec![
            mail(mail_found("", "the mail")).await,
            mail(mail_found("delivery-1", "")).await,
            mail(mail_found("delivery-1", "the mail")).await,
            mail(agent_controller::ReadAgentMailResponse {
                outcome: Some(read_agent_mail_response::Outcome::Empty(
                    agent_controller::ReadAgentMailEmpty {},
                )),
            })
            .await,
        ];
        assert_eq!(
            (messages, controls, notifications, mails),
            (
                vec![malformed(), malformed(), Ok(true)],
                vec![
                    malformed(),
                    malformed(),
                    malformed(),
                    malformed(),
                    malformed(),
                    malformed(),
                    Ok(true),
                    Ok(true),
                ],
                vec![
                    malformed(),
                    malformed(),
                    malformed(),
                    malformed(),
                    malformed(),
                    committed_at(5),
                    committed_at(9_007_199_254_740_991),
                ],
                vec![
                    malformed(),
                    malformed(),
                    Ok(AgentMail::Found {
                        delivery_id: DeliveryId("delivery-1".to_owned()),
                        content: "the mail".to_owned(),
                    }),
                    Ok(AgentMail::Empty),
                ],
            )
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
            let (writer, mut agent_controller) = writer();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
            agent_controller.next().await.fail(code);
            assert_eq!(asking.join().await, Ok(Err(expected)));
            sleep(Duration::from_millis(10_000)).await;
            assert!(agent_controller.try_next().is_none());
            thread.close().await;
        });
    }
}

#[test]
fn an_unknown_status_is_unavailable_for_a_tool_settlement_and_an_approval_review_failure_and_unknown_otherwise()
 {
    let cases: [(agent_controller::WriteEventRequest, WriterErrorCode); 2] = [
        (
            agent_controller::WriteEventRequest {
                event_type: "approval_review.failure".to_owned(),
                ..write(None)
            },
            WriterErrorCode::Unavailable,
        ),
        (write(None), WriterErrorCode::Unknown),
    ];
    for (request, expected) in cases {
        run(TestClock::Paused, async {
            let (writer, mut agent_controller) = writer();
            let thread = Scope::root();
            let owner = thread.spawner();
            let asking = thread.spawn(async move { writer.append(&owner, request).await });
            for _ in 0..3 {
                agent_controller.next().await.fail(GrpcCode::Unknown);
            }
            assert_eq!(asking.join().await, Ok(Err(error(expected, true))));
            thread.close().await;
        });
    }
    run(TestClock::Paused, async {
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asking = thread.spawn(async move {
            writer
                .settle_tool_result(&owner, agent_controller::SettleToolResultRequest::default())
                .await
        });
        for _ in 0..3 {
            agent_controller.next().await.fail(GrpcCode::Unknown);
        }
        assert_eq!(
            asking.join().await,
            Ok(Err(error(WriterErrorCode::Unavailable, true)))
        );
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let start = now();
        let asking = thread.spawn(async move { writer.append(&owner, write(None)).await });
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
        let (writer, mut agent_controller) = writer();
        let thread = Scope::root();
        let owner = thread.spawner();
        let asker = thread.child();
        let asked = asker.spawn(async move { writer.append(&owner, write(None)).await });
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

async fn ended_after_one_answer<T: Send + 'static>(
    agent_controller: &mut FakeAgentController,
    asking: tetral_runtime_kernel::Task<Result<T, SessionEventWriterError>>,
    code: GrpcCode,
) -> (Option<SessionEventWriterError>, bool) {
    let call = agent_controller.next().await;
    let _ = call.fail(code);
    let error = asking.join().await.ok().and_then(Result::err);
    sleep(Duration::from_secs(1)).await;
    (error, agent_controller.try_next().is_none())
}

#[test]
fn a_request_end_answered_already_exists_is_superseded_while_its_other_statuses_and_another_methods_keep_the_general_table()
 {
    run(TestClock::Paused, async {
        let thread = Scope::root();
        let mut ends = Vec::new();
        for code in [GrpcCode::AlreadyExists, GrpcCode::InvalidArgument] {
            let (writer, mut agent_controller) = writer();
            let owner = thread.spawner();
            let asking = thread.spawn(async move {
                writer
                    .write_request_end(&owner, agent_controller::WriteRequestEndRequest::default())
                    .await
            });
            ends.push(ended_after_one_answer(&mut agent_controller, asking, code).await);
        }
        let (writer, mut agent_controller) = writer();
        let owner = thread.spawner();
        let asking = thread.spawn(async move {
            writer
                .finish_idle(&owner, agent_controller::FinishIdleRequest::default())
                .await
        });
        ends.push(
            ended_after_one_answer(&mut agent_controller, asking, GrpcCode::AlreadyExists).await,
        );
        thread.close().await;
        assert_eq!(
            ends,
            vec![
                (Some(error(WriterErrorCode::Superseded, false)), true),
                (Some(error(WriterErrorCode::Unknown, false)), true),
                (Some(error(WriterErrorCode::Unknown, false)), true),
            ]
        );
    });
}

async fn answered<T, F, Fut, R>(
    ask: F,
    response: R,
) -> Result<WriteAnswer<T>, SessionEventWriterError>
where
    T: Send + 'static,
    F: FnOnce(
        AgentControllerSessionEventWriter<FakeAgentControllerCalls>,
        tetral_runtime_kernel::Spawner,
    ) -> Fut,
    Fut: std::future::Future<Output = Result<WriteAnswer<T>, SessionEventWriterError>>
        + Send
        + 'static,
    R: Message,
{
    let (writer, mut agent_controller) = writer();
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
            request_end_event_id: event_id.to_owned(),
            disposition,
            interrupt_tool_results,
        })
    } else {
        write_request_end_response::Outcome::Duplicate(agent_controller::WriteRequestEndDuplicate {
            request_end_event_id: event_id.to_owned(),
            disposition: disposition.map(|disposition| match disposition {
                write_request_end_committed::Disposition::Ordinary(ordinary) => {
                    write_request_end_duplicate::Disposition::Ordinary(ordinary)
                }
                write_request_end_committed::Disposition::Rescheduled(rescheduled) => {
                    write_request_end_duplicate::Disposition::Rescheduled(rescheduled)
                }
                write_request_end_committed::Disposition::Compacted(compacted) => {
                    write_request_end_duplicate::Disposition::Compacted(compacted)
                }
            }),
            interrupt_tool_results,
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

fn compacted(event_id: &str, checkpoint: i64) -> Option<write_request_end_committed::Disposition> {
    Some(write_request_end_committed::Disposition::Compacted(
        agent_controller::RequestEndCompacted {
            compaction_event_id: event_id.to_owned(),
            checkpoint_message_sequence: checkpoint,
        },
    ))
}

fn cancelled_tool(tool_use_event_id: &str) -> agent_controller::RuntimeInterruptToolResult {
    agent_controller::RuntimeInterruptToolResult {
        tool_use_event_id: tool_use_event_id.to_owned(),
        outcome: Some(runtime_interrupt_tool_result::Outcome::Cancelled(
            agent_controller::RuntimeInterruptToolCancelled { error_json: None },
        )),
    }
}

fn ordinary_end() -> agent_controller::WriteRequestEndRequest {
    agent_controller::WriteRequestEndRequest::default()
}

fn rescheduled_end() -> agent_controller::WriteRequestEndRequest {
    agent_controller::WriteRequestEndRequest {
        reschedule: Some(agent_controller::RequestEndReschedule {
            attempt: 1,
            deadline: "2026-11-28T12:00:00Z".to_owned(),
            backoff_ms: 1_000,
        }),
        ..Default::default()
    }
}

fn compacting_end() -> agent_controller::WriteRequestEndRequest {
    agent_controller::WriteRequestEndRequest {
        compaction_context: Some(agent_controller::RuntimeContextDelta::default()),
        ..Default::default()
    }
}

async fn request_end_answer(
    request: agent_controller::WriteRequestEndRequest,
    response: agent_controller::WriteRequestEndResponse,
) -> Result<&'static str, SessionEventWriterError> {
    answered(
        |writer, owner| async move { writer.write_request_end(&owner, request).await },
        response,
    )
    .await
    .map(|answer| match answer {
        WriteAnswer::Committed(_) => "committed",
        WriteAnswer::Duplicate(_) => "duplicate",
        WriteAnswer::Stale => "stale",
    })
}

#[test]
fn a_request_end_answer_without_its_event_id_or_the_disposition_its_request_needs_ends_the_write_with_schema_mismatch()
 {
    run(TestClock::Paused, async {
        let schema = Err(error(WriterErrorCode::SchemaMismatch, false));
        let mut seen = Vec::new();
        for committed in [true, false] {
            seen.push(vec![
                request_end_answer(
                    ordinary_end(),
                    request_end(committed, "", ordinary(None), vec![]),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(committed, "evt-end", None, vec![]),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(committed, "evt-end", ordinary(Some(0)), vec![]),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(
                        committed,
                        "evt-end",
                        rescheduled("2026-11-28T12:00:01Z"),
                        vec![],
                    ),
                )
                .await,
                request_end_answer(
                    rescheduled_end(),
                    request_end(committed, "evt-end", rescheduled("tomorrow"), vec![]),
                )
                .await,
                request_end_answer(
                    rescheduled_end(),
                    request_end(committed, "evt-end", ordinary(None), vec![]),
                )
                .await,
                request_end_answer(
                    compacting_end(),
                    request_end(committed, "evt-end", compacted("", 4), vec![]),
                )
                .await,
                request_end_answer(
                    compacting_end(),
                    request_end(committed, "evt-end", compacted("evt-compaction", 0), vec![]),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(
                        committed,
                        "evt-end",
                        ordinary(None),
                        vec![cancelled_tool("")],
                    ),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(
                        committed,
                        "evt-end",
                        ordinary(None),
                        vec![cancelled_tool("evt-tool"), cancelled_tool("evt-tool")],
                    ),
                )
                .await,
                request_end_answer(
                    ordinary_end(),
                    request_end(
                        committed,
                        "evt-end",
                        ordinary(Some(7)),
                        vec![cancelled_tool("evt-tool")],
                    ),
                )
                .await,
                request_end_answer(
                    rescheduled_end(),
                    request_end(
                        committed,
                        "evt-end",
                        rescheduled("2026-11-28T12:00:01.5Z"),
                        vec![],
                    ),
                )
                .await,
                request_end_answer(
                    compacting_end(),
                    request_end(committed, "evt-end", compacted("evt-compaction", 4), vec![]),
                )
                .await,
            ]);
        }
        let expected = |shape: &'static str| {
            vec![
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                Ok(shape),
                Ok(shape),
                Ok(shape),
            ]
        };
        assert_eq!(seen, vec![expected("committed"), expected("duplicate")]);
    });
}

fn tool_with_error(
    tool_use_event_id: &str,
    failed: bool,
    error_json: &str,
) -> agent_controller::RuntimeInterruptToolResult {
    agent_controller::RuntimeInterruptToolResult {
        tool_use_event_id: tool_use_event_id.to_owned(),
        outcome: Some(if failed {
            runtime_interrupt_tool_result::Outcome::Error(
                agent_controller::RuntimeInterruptToolFailed {
                    error_json: error_json.to_owned(),
                },
            )
        } else {
            runtime_interrupt_tool_result::Outcome::Cancelled(
                agent_controller::RuntimeInterruptToolCancelled {
                    error_json: Some(error_json.to_owned()),
                },
            )
        }),
    }
}

#[test]
fn a_reschedule_deadline_is_read_as_an_rfc_3339_time_and_an_interrupt_tool_error_as_a_runtime_tool_error()
 {
    run(TestClock::Paused, async {
        let schema = Err(error(WriterErrorCode::SchemaMismatch, false));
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
                        rescheduled_end(),
                        request_end(committed, "evt-end", rescheduled(deadline), vec![]),
                    )
                    .await,
                );
            }
            for (failed, error_json) in [
                (true, "{}"),
                (true, r#"{"type":5,"message":null}"#),
                (true, r#"{"type":"","message":"the tool failed"}"#),
                (
                    true,
                    r#"{"type":"tool_failed","message":"the tool failed","retryable":null}"#,
                ),
                (
                    true,
                    r#"{"type":"tool_failed","message":"the tool failed","code":7}"#,
                ),
                (true, r#"{"type":"tool_failed"}"#),
                (false, "{}"),
                (
                    true,
                    r#"{"type":"tool_failed","message":"the tool failed"}"#,
                ),
                (
                    true,
                    r#"{"type":"tool_failed","message":"","retryable":true}"#,
                ),
                (
                    false,
                    r#"{"type":"cancelled","message":"stopped","retryable":false}"#,
                ),
            ] {
                answers.push(
                    request_end_answer(
                        ordinary_end(),
                        request_end(
                            committed,
                            "evt-end",
                            ordinary(None),
                            vec![
                                tool_with_error("evt-tool", failed, error_json),
                                cancelled_tool("evt-other-tool"),
                            ],
                        ),
                    )
                    .await,
                );
            }
            seen.push(answers);
        }
        let expected = |shape: &'static str| {
            vec![
                schema,
                schema,
                schema,
                schema,
                Ok(shape),
                Ok(shape),
                Ok(shape),
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                schema,
                Ok(shape),
                Ok(shape),
                Ok(shape),
            ]
        };
        assert_eq!(seen, vec![expected("committed"), expected("duplicate")]);
    });
}

fn shaped_as<T>(committed: bool, answer: &WriteAnswer<T>) -> bool {
    matches!(answer, WriteAnswer::Committed(_)) == committed
}

#[test]
fn an_idle_a_termination_or_an_event_answered_without_its_event_ids_ends_the_write_with_schema_mismatch()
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
        let termination = |committed: bool, failure: &str, closeout: &str| {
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
        let with_context = || agent_controller::WriteEventRequest {
            assistant_context_delta: Some(agent_controller::RuntimeContextDelta::default()),
            ..write(None)
        };
        let mut seen = Vec::new();
        for committed in [true, false] {
            let finish = |response| {
                answered(
                    |writer, owner| async move {
                        writer
                            .finish_idle(&owner, agent_controller::FinishIdleRequest::default())
                            .await
                    },
                    response,
                )
            };
            let terminate = |response| {
                answered(
                    |writer, owner| async move {
                        writer
                            .commit_runtime_termination(
                                &owner,
                                agent_controller::CommitRuntimeTerminationRequest::default(),
                            )
                            .await
                    },
                    response,
                )
            };
            let append = |request: agent_controller::WriteEventRequest, response| {
                answered(
                    |writer, owner| async move { writer.append(&owner, request).await },
                    response,
                )
            };
            seen.push(vec![
                finish(idle(committed, ""))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(termination(committed, "", "evt-closeout"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(termination(committed, "evt-failure", ""))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(write(None), event(committed, "", None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(write(None), event(committed, EVENT_ID, Some(3)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(with_context(), event(committed, EVENT_ID, None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(with_context(), event(committed, EVENT_ID, Some(0)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                finish(idle(committed, "evt-idle"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                terminate(termination(committed, "evt-failure", "evt-closeout"))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(write(None), event(committed, EVENT_ID, None))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
                append(with_context(), event(committed, EVENT_ID, Some(3)))
                    .await
                    .map(|answer| shaped_as(committed, &answer)),
            ]);
        }
        let schema = Err(error(WriterErrorCode::SchemaMismatch, false));
        let expected = vec![
            schema,
            schema,
            schema,
            schema,
            schema,
            schema,
            schema,
            Ok(true),
            Ok(true),
            Ok(true),
            Ok(true),
        ];
        assert_eq!(seen, vec![expected.clone(), expected]);
    });
}

#[test]
fn a_refresh_answered_failed_precondition_is_custody_lost_and_a_good_or_unavailable_one_stays_as_it_was()
 {
    run(TestClock::Paused, async {
        let mut ends = Vec::new();
        for answer in [
            None,
            Some(GrpcCode::FailedPrecondition),
            Some(GrpcCode::Unavailable),
        ] {
            let (loader, mut agent_controller) = loader();
            let thread = Scope::root();
            let signal = thread.signal();
            let asking = thread.spawn(async move {
                loader
                    .refresh_runtime_binding_token(
                        &signal,
                        agent_controller::RefreshRuntimeBindingTokenRequest::default(),
                    )
                    .await
            });
            let call = agent_controller.next().await;
            let _ = match answer {
                None => call.answer(&agent_controller::RefreshRuntimeBindingTokenResponse {
                    runtime_binding_token: "binding-token-2".to_owned(),
                }),
                Some(code) => call.fail(code),
            };
            ends.push(asking.join().await.expect("the refresh's task ends"));
            thread.close().await;
        }
        assert_eq!(
            ends,
            vec![
                Ok(RuntimeBindingToken("binding-token-2".to_owned())),
                Err(RuntimeFailure::CustodyLost),
                Err(RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable)),
            ]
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
                interrupt_tool_results: vec![cancelled_tool("evt-tool")],
                cancelled_runtime_input_ids: cancelled.iter().map(|id| (*id).to_owned()).collect(),
                committed_entries: vec![agent_controller::LoadedEntry {
                    sequence: 7,
                    kind: "user".to_owned(),
                    input_key: Some("rin_taken:0".to_owned()),
                    ..Default::default()
                }],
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
            let (loader, mut agent_controller) = loader();
            let thread = Scope::root();
            let asking = thread.spawn({
                let signal = thread.signal();
                async move {
                    loader
                        .commit_control_input(&signal, control_request(true))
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
                        Ok(ControlInputAnswer::Committed(stored)),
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
                        Ok(ControlInputAnswer::Stale),
                        None
                    ),
                ]
            )
        );
    });
}
