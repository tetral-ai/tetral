use std::future::Future;

use prost::Message;
use serde_json::{Value, json};
use tetral_runtime_core::context::{ContextEntry, ContextPart, EntryKind, ToolOutput};
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::ComputerId;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, ContextSequence, EventId, ModelRequestId, ModelToolCallId,
    ReviewId, RuntimeInputId, RuntimeProcessId, SessionId, SessionThreadId, TargetRuntimeId,
    WorkspaceId, WriteId,
};
use tetral_runtime_core::ports::machine_tool_port::Execution;
use tetral_runtime_core::ports::model_port::{
    FailureClass, Instructions, ModelLimits, ModelRequest, ReviewInstructions,
};
use tetral_runtime_core::ports::review_port::{
    ClosedOut, Ensured, Opened, ReviewAdmission, ReviewRecord, ReviewerClose, ReviewerEnd,
};
use tetral_runtime_core::ports::turn_port::{
    BackgroundAtStart, RequestEnd, RequestErrorKind, RequestKind, RequestOutcome, RequestStart,
    Unfinished, WriteAnswer,
};
use tetral_runtime_core::ports::{MachineToolPort, ModelPort, ReviewPort, TurnPort};
use tetral_runtime_core::review::answer::{
    Decision, Outcome, ReviewFailure, RiskLevel, UserAuthorization,
};
use tetral_runtime_core::review::instructions::answer_schema;
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_core::thread::snapshot::ThreadRole;
use tetral_runtime_core::tools::catalog::Toolbox;
use tetral_runtime_kernel::{Scope, Spawner};
use tetral_runtime_ports::agent_controller_adapter::AgentControllerAdapter;
use tetral_runtime_ports::model_adapter::GatewayModel;
use tetral_runtime_ports::scope_wire::wire_scope;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_approval_review_input_response, close_approval_reviewer_response,
    close_out_approval_reviewer_call_response, commit_inputs_committed, commit_inputs_response,
    ensure_approval_reviewer_sidecar_response, ensure_approval_reviewer_trunk_response,
    write_event_response, write_request_end_committed, write_request_end_response,
};
use tetral_runtime_protocol::tetral::provider_gateway::v1 as gateway;
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::{
    FakeAgentController, FakeAgentControllerCalls, HeldCall, fake_agent_controller,
};
use tetral_runtime_testkit::fake_gateway::fake_gateway;
use tetral_runtime_testkit::{TestClock, agent_controller_adapter, run};

type Adapter = AgentControllerAdapter<FakeAgentControllerCalls>;

fn scope_of(thread: &str, binding: &str, generation: i64) -> ThreadScope {
    ThreadScope {
        workspace: WorkspaceId("default".to_owned()),
        session: SessionId("sesn_01".to_owned()),
        thread: SessionThreadId(thread.to_owned()),
        binding: Binding {
            id: BindingId(binding.to_owned()),
            generation: BindingGeneration(generation),
            runtime: TargetRuntimeId("runtime-1".to_owned()),
            process: RuntimeProcessId("process-1".to_owned()),
        },
    }
}

fn reviewed() -> ThreadScope {
    scope_of("sthr_main", "bind_01", 7)
}

fn reviewer() -> ThreadScope {
    scope_of("thrd_aprv_1", "bind_01", 7)
}

struct Asked<T> {
    method: &'static str,
    held: HeldCall,
    answer: tetral_runtime_kernel::Task<T>,
    _scope: Scope,
}

async fn asked<T, F, W>(controller: &mut FakeAgentController, adapter: &Adapter, ask: F) -> Asked<T>
where
    T: Send + 'static,
    F: FnOnce(Adapter, Spawner) -> W,
    W: Future<Output = T> + Send + 'static,
{
    let scope = Scope::root();
    let answer = scope.spawn(ask(adapter.clone(), scope.spawner()));
    let held = controller.next().await;
    Asked {
        method: held.method,
        held,
        answer,
        _scope: scope,
    }
}

impl<T> Asked<T> {
    fn request<R: Message + Default>(&self) -> R {
        self.held.request()
    }

    async fn answered<R: Message>(self, response: &R) -> T {
        self.held.answer(response);
        self.answer.join().await.expect("the call ends")
    }

    async fn failed(self, code: GrpcCode) -> T {
        self.held.fail(code);
        self.answer.join().await.expect("the call ends")
    }
}

fn bench() -> (Adapter, FakeAgentController) {
    let (calls, controller) = fake_agent_controller(agent_controller_method_policies());
    (agent_controller_adapter(calls), controller)
}

#[test]
fn the_reviewer_thread_of_a_thread_is_ensured_under_a_key_of_that_thread_alone() {
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let trunk = |scope: ThreadScope| {
            move |adapter: Adapter, owner: Spawner| async move {
                adapter.ensure_trunk(&owner, &scope).await
            }
        };
        let first = asked(&mut controller, &adapter, trunk(reviewed())).await;
        let first_asked = (
            first.method,
            first.request::<agent_controller::EnsureApprovalReviewerTrunkRequest>(),
        );
        let committed = first
            .answered(&agent_controller::EnsureApprovalReviewerTrunkResponse {
                outcome: Some(ensure_approval_reviewer_trunk_response::Outcome::Committed(
                    agent_controller::EnsureApprovalReviewerTrunkCommitted {
                        reviewer_thread_id: "thrd_aprv_1".to_owned(),
                    },
                )),
            })
            .await;
        let later = scope_of("sthr_main", "bind_02", 9);
        let second = asked(&mut controller, &adapter, trunk(later.clone())).await;
        let second_asked = second.request::<agent_controller::EnsureApprovalReviewerTrunkRequest>();
        let duplicate = second
            .answered(&agent_controller::EnsureApprovalReviewerTrunkResponse {
                outcome: Some(ensure_approval_reviewer_trunk_response::Outcome::Duplicate(
                    agent_controller::EnsureApprovalReviewerTrunkDuplicate {
                        reviewer_thread_id: "thrd_aprv_1".to_owned(),
                    },
                )),
            })
            .await;
        let other = asked(
            &mut controller,
            &adapter,
            trunk(scope_of("sthr_child", "bind_01", 7)),
        )
        .await;
        let other_asked = other.request::<agent_controller::EnsureApprovalReviewerTrunkRequest>();
        let stale = other
            .answered(&agent_controller::EnsureApprovalReviewerTrunkResponse {
                outcome: Some(ensure_approval_reviewer_trunk_response::Outcome::Stale(
                    agent_controller::EnsureApprovalReviewerTrunkStale {},
                )),
            })
            .await;
        let unnamed = asked(&mut controller, &adapter, trunk(reviewed()))
            .await
            .answered(&agent_controller::EnsureApprovalReviewerTrunkResponse {
                outcome: Some(ensure_approval_reviewer_trunk_response::Outcome::Committed(
                    agent_controller::EnsureApprovalReviewerTrunkCommitted::default(),
                )),
            })
            .await;
        let empty = asked(&mut controller, &adapter, trunk(reviewed()))
            .await
            .answered(&agent_controller::EnsureApprovalReviewerTrunkResponse::default())
            .await;
        assert_eq!(
            (
                first_asked,
                committed,
                second_asked,
                duplicate,
                other_asked.ensure_operation_id,
                stale,
                unnamed,
                empty,
            ),
            (
                (
                    "EnsureApprovalReviewerTrunk",
                    agent_controller::EnsureApprovalReviewerTrunkRequest {
                        scope: Some(wire_scope(&reviewed())),
                        ensure_operation_id: "reviewer_trunk:sthr_main".to_owned(),
                    }
                ),
                Ok(Ensured::Thread(SessionThreadId("thrd_aprv_1".to_owned()))),
                agent_controller::EnsureApprovalReviewerTrunkRequest {
                    scope: Some(wire_scope(&later)),
                    ensure_operation_id: "reviewer_trunk:sthr_main".to_owned(),
                },
                Ok(Ensured::Thread(SessionThreadId("thrd_aprv_1".to_owned()))),
                "reviewer_trunk:sthr_child".to_owned(),
                Ok(Ensured::Stale),
                Err(RuntimeFailure::MalformedAgentControllerAnswer),
                Err(RuntimeFailure::MalformedAgentControllerAnswer),
            )
        );
    });
}

#[test]
fn a_review_beside_the_trunk_is_given_its_thread_its_input_and_its_opening_under_its_review() {
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let review = ReviewId("review_run_3_0_2".to_owned());
        let beside = {
            let review = review.clone();
            asked(&mut controller, &adapter, |adapter, owner| async move {
                adapter.ensure_sidecar(&owner, &reviewed(), &review).await
            })
            .await
        };
        let beside_asked = (
            beside.method,
            beside.request::<agent_controller::EnsureApprovalReviewerSidecarRequest>(),
        );
        let ensured = beside
            .answered(&agent_controller::EnsureApprovalReviewerSidecarResponse {
                outcome: Some(
                    ensure_approval_reviewer_sidecar_response::Outcome::Committed(
                        agent_controller::EnsureApprovalReviewerSidecarCommitted {
                            reviewer_thread_id: "thrd_aprv_sidecar_1".to_owned(),
                        },
                    ),
                ),
            })
            .await;
        let admitting = {
            let review = review.clone();
            asked(&mut controller, &adapter, |adapter, owner| async move {
                adapter
                    .admit_review(
                        &owner,
                        &reviewed(),
                        &SessionThreadId("thrd_aprv_1".to_owned()),
                        &review,
                    )
                    .await
            })
            .await
        };
        let admit_asked = (
            admitting.method,
            admitting.request::<agent_controller::AdmitApprovalReviewInputRequest>(),
        );
        let admitted = admitting
            .answered(&agent_controller::AdmitApprovalReviewInputResponse {
                outcome: Some(admit_approval_review_input_response::Outcome::Duplicate(
                    agent_controller::AdmitApprovalReviewInputDuplicate {
                        runtime_input_id: "rin_review".to_owned(),
                    },
                )),
            })
            .await;
        let open = |texts: Vec<&str>| {
            let texts: Vec<String> = texts.into_iter().map(str::to_owned).collect();
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .open_review(
                        &owner,
                        &reviewer(),
                        &RuntimeInputId("rin_review".to_owned()),
                        texts,
                    )
                    .await
            }
        };
        let committed = |sequences: Vec<i64>| agent_controller::CommitInputsResponse {
            outcome: Some(commit_inputs_response::Outcome::Committed(
                agent_controller::CommitInputsCommitted {
                    application: Some(commit_inputs_committed::Application::Context(
                        agent_controller::CommitInputsContextApplication {
                            assigned_context_sequences: sequences,
                            ..Default::default()
                        },
                    )),
                },
            )),
        };
        let opening = asked(
            &mut controller,
            &adapter,
            open(vec!["the transcript", "the action"]),
        )
        .await;
        let open_asked = (
            opening.method,
            opening.request::<agent_controller::CommitInputsRequest>(),
        );
        let opened = opening.answered(&committed(vec![4])).await;
        let mut refused = Vec::new();
        for sequences in [vec![], vec![4, 5], vec![0], vec![-4]] {
            refused.push(
                asked(
                    &mut controller,
                    &adapter,
                    open(vec!["the transcript", "the action"]),
                )
                .await
                .answered(&committed(sequences))
                .await,
            );
        }
        let stale = asked(&mut controller, &adapter, open(vec!["the action"]))
            .await
            .answered(&agent_controller::CommitInputsResponse {
                outcome: Some(commit_inputs_response::Outcome::Stale(
                    agent_controller::CommitInputsStale {},
                )),
            })
            .await;
        assert_eq!(
            (
                beside_asked,
                ensured,
                admit_asked,
                admitted,
                open_asked,
                opened,
                refused,
                stale,
            ),
            (
                (
                    "EnsureApprovalReviewerSidecar",
                    agent_controller::EnsureApprovalReviewerSidecarRequest {
                        scope: Some(wire_scope(&reviewed())),
                        review_id: "review_run_3_0_2".to_owned(),
                    }
                ),
                Ok(Ensured::Thread(SessionThreadId(
                    "thrd_aprv_sidecar_1".to_owned()
                ))),
                (
                    "AdmitApprovalReviewInput",
                    agent_controller::AdmitApprovalReviewInputRequest {
                        scope: Some(wire_scope(&reviewed())),
                        reviewer_thread_id: "thrd_aprv_1".to_owned(),
                        review_id: "review_run_3_0_2".to_owned(),
                    }
                ),
                Ok(ReviewAdmission::Admitted(RuntimeInputId(
                    "rin_review".to_owned()
                ))),
                (
                    "CommitInputs",
                    agent_controller::CommitInputsRequest {
                        scope: Some(wire_scope(&reviewer())),
                        runtime_input_id: "rin_review".to_owned(),
                        approval_review_text: vec![
                            "the transcript".to_owned(),
                            "the action".to_owned()
                        ],
                        interrupt_ref: None,
                    }
                ),
                Ok(Opened::At(ContextSequence(4))),
                vec![Err(RuntimeFailure::MalformedAgentControllerAnswer); 4],
                Ok(Opened::Stale),
            )
        );
    });
}

fn record(outcome: Result<Decision, ReviewFailure>) -> ReviewRecord {
    ReviewRecord {
        review: ReviewId("review_run_3_0_2".to_owned()),
        reviewed: SessionThreadId("sthr_main".to_owned()),
        request: ModelRequestId("mreq_run_3_0".to_owned()),
        call: ModelToolCallId("toolu_1".to_owned()),
        tool: "exec_command".into(),
        outcome,
    }
}

#[test]
fn the_record_of_a_review_is_written_in_the_reviewer_thread_under_the_write_of_its_review() {
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let write = |outcome| {
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .write_record(&owner, &reviewer(), record(outcome))
                    .await
            }
        };
        let event = |id: &str| agent_controller::WriteEventResponse {
            outcome: Some(write_event_response::Outcome::Committed(
                agent_controller::WriteEventCommitted {
                    event_id: id.to_owned(),
                    assigned_message_sequence: None,
                },
            )),
        };
        let shown = |request: agent_controller::WriteEventRequest| {
            let payload: Value = serde_json::from_str(&request.payload_json).expect("a payload");
            let rest = agent_controller::WriteEventRequest {
                payload_json: String::new(),
                ..request
            };
            (payload, rest)
        };
        let deciding = asked(
            &mut controller,
            &adapter,
            write(Ok(Decision {
                outcome: Outcome::Deny,
                risk_level: RiskLevel::Critical,
                user_authorization: UserAuthorization::Medium,
                rationale: "It deletes the project.".into(),
            })),
        )
        .await;
        let decision_asked = (deciding.method, shown(deciding.request()));
        let decided = deciding.answered(&event("evt_decision")).await;
        let failing = asked(
            &mut controller,
            &adapter,
            write(Err(ReviewFailure::NotJson)),
        )
        .await;
        let failure_asked = shown(failing.request());
        let failed = failing
            .answered(&agent_controller::WriteEventResponse {
                outcome: Some(write_event_response::Outcome::Stale(
                    agent_controller::WriteEventStale {},
                )),
            })
            .await;
        let target = json!({
            "review_id": "review_run_3_0_2",
            "parent_thread_id": "sthr_main",
            "target_model_request_id": "mreq_run_3_0",
            "target_model_tool_call_id": "toolu_1",
            "target_tool_name": "exec_command",
        });
        let with = |more: Value| {
            let mut whole = target.clone();
            whole
                .as_object_mut()
                .expect("an object")
                .extend(more.as_object().expect("an object").clone());
            whole
        };
        let written = |event_type: &str, suffix: &str| agent_controller::WriteEventRequest {
            scope: Some(wire_scope(&reviewer())),
            runtime_write_id: format!("rwrite_review_run_3_0_2_{suffix}"),
            event_type: event_type.to_owned(),
            ..Default::default()
        };
        assert_eq!(
            (decision_asked, decided, failure_asked, failed),
            (
                (
                    "WriteEvent",
                    (
                        with(json!({
                            "type": "approval_review.decision",
                            "outcome": "deny",
                            "risk_level": "critical",
                            "user_authorization": "medium",
                            "rationale": "It deletes the project.",
                        })),
                        written("approval_review.decision", "decision"),
                    )
                ),
                Ok(WriteAnswer::Committed(EventId("evt_decision".to_owned()))),
                (
                    with(json!({
                        "type": "approval_review.failure",
                        "failure_kind": "parse_failure",
                        "message": "approval reviewer decision is not JSON",
                    })),
                    written("approval_review.failure", "failure"),
                ),
                Ok(WriteAnswer::Stale),
            )
        );
    });
}

#[test]
fn a_reviewer_call_is_closed_out_with_its_result_and_a_reviewer_is_closed_by_how_its_review_ended()
{
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let closing_out = asked(&mut controller, &adapter, |adapter, owner| async move {
            adapter
                .close_out_call(&owner, &reviewer(), &EventId("evt_use".to_owned()))
                .await
        })
        .await;
        let close_out_asked = (
            closing_out.method,
            closing_out.request::<agent_controller::CloseOutApprovalReviewerCallRequest>(),
        );
        let closed_out = closing_out
            .answered(&agent_controller::CloseOutApprovalReviewerCallResponse {
                outcome: Some(
                    close_out_approval_reviewer_call_response::Outcome::ClosedOut(
                        agent_controller::ApprovalReviewerCallClosedOut {
                            result: Some(agent_controller::RuntimeContextToolResult {
                                model_tool_call_id: "toolu_read".to_owned(),
                                output_json: "\"not run\"".to_owned(),
                                is_error: true,
                            }),
                        },
                    ),
                ),
            })
            .await;
        let close_out = || {
            |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .close_out_call(&owner, &reviewer(), &EventId("evt_use".to_owned()))
                    .await
            }
        };
        let stale_call = asked(&mut controller, &adapter, close_out())
            .await
            .answered(&agent_controller::CloseOutApprovalReviewerCallResponse {
                outcome: Some(close_out_approval_reviewer_call_response::Outcome::Stale(
                    agent_controller::ToolCallStale {},
                )),
            })
            .await;
        let without_a_result = asked(&mut controller, &adapter, close_out())
            .await
            .answered(&agent_controller::CloseOutApprovalReviewerCallResponse {
                outcome: Some(
                    close_out_approval_reviewer_call_response::Outcome::ClosedOut(
                        agent_controller::ApprovalReviewerCallClosedOut::default(),
                    ),
                ),
            })
            .await;
        let close = |end: ReviewerEnd| {
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .close_reviewer(
                        &owner,
                        &reviewed(),
                        &SessionThreadId("thrd_aprv_sidecar_1".to_owned()),
                        &ReviewId("review_run_3_0_2".to_owned()),
                        end,
                    )
                    .await
            }
        };
        let event = || EventId("evt_end".to_owned());
        let mut kinds = Vec::new();
        let mut closes = Vec::new();
        for (end, answer) in [
            (
                ReviewerEnd::Decision(event()),
                close_approval_reviewer_response::Outcome::Committed(
                    agent_controller::CloseApprovalReviewerCommitted {},
                ),
            ),
            (
                ReviewerEnd::Failure(event()),
                close_approval_reviewer_response::Outcome::Duplicate(
                    agent_controller::CloseApprovalReviewerDuplicate {},
                ),
            ),
            (
                ReviewerEnd::InterruptedRequest(event()),
                close_approval_reviewer_response::Outcome::Stale(
                    agent_controller::CloseApprovalReviewerStale {},
                ),
            ),
        ] {
            let closing = asked(&mut controller, &adapter, close(end)).await;
            kinds.push((
                closing.method,
                closing.request::<agent_controller::CloseApprovalReviewerRequest>(),
            ));
            closes.push(
                closing
                    .answered(&agent_controller::CloseApprovalReviewerResponse {
                        outcome: Some(answer),
                    })
                    .await,
            );
        }
        let refused = asked(
            &mut controller,
            &adapter,
            close(ReviewerEnd::Decision(event())),
        )
        .await
        .failed(GrpcCode::FailedPrecondition)
        .await;
        let denied = asked(
            &mut controller,
            &adapter,
            close(ReviewerEnd::Decision(event())),
        )
        .await
        .failed(GrpcCode::PermissionDenied)
        .await;
        let close_request = |kind: agent_controller::ApprovalReviewerCloseSettlementKind| {
            (
                "CloseApprovalReviewer",
                agent_controller::CloseApprovalReviewerRequest {
                    scope: Some(wire_scope(&reviewed())),
                    reviewer_thread_id: "thrd_aprv_sidecar_1".to_owned(),
                    review_id: "review_run_3_0_2".to_owned(),
                    settlement_kind: kind.into(),
                    settlement_event_id: "evt_end".to_owned(),
                },
            )
        };
        assert_eq!(
            (
                close_out_asked,
                closed_out,
                stale_call,
                without_a_result,
                kinds,
                closes,
                refused,
                denied,
            ),
            (
                (
                    "CloseOutApprovalReviewerCall",
                    agent_controller::CloseOutApprovalReviewerCallRequest {
                        scope: Some(wire_scope(&reviewer())),
                        tool_use_event_id: "evt_use".to_owned(),
                    }
                ),
                Ok(ClosedOut::With(ContextPart::ToolResult {
                    call: ModelToolCallId("toolu_read".to_owned()),
                    output: ToolOutput::Text("not run".into()),
                    is_error: true,
                })),
                Ok(ClosedOut::Stale),
                Err(RuntimeFailure::MalformedAgentControllerAnswer),
                vec![
                    close_request(agent_controller::ApprovalReviewerCloseSettlementKind::Decision),
                    close_request(agent_controller::ApprovalReviewerCloseSettlementKind::Failure),
                    close_request(
                        agent_controller::ApprovalReviewerCloseSettlementKind::InterruptedRequest
                    ),
                ],
                vec![
                    Ok(ReviewerClose::Closed),
                    Ok(ReviewerClose::Closed),
                    Ok(ReviewerClose::Stale),
                ],
                Ok(ReviewerClose::Refused),
                Err(RuntimeFailure::AgentControllerCall(
                    GrpcCode::PermissionDenied
                )),
            )
        );
    });
}

#[test]
fn a_request_of_a_review_starts_under_its_kind_and_one_that_did_not_finish_ends_as_an_error_with_no_turn_error()
 {
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let start = |kind: RequestKind| {
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .start_request(
                        &owner,
                        &reviewer(),
                        RequestStart {
                            write: WriteId("mreq_review_1:start".to_owned()),
                            request: ModelRequestId("mreq_review_1".to_owned()),
                            kind,
                            through: ContextSequence(5),
                            counted: Vec::new(),
                            background: BackgroundAtStart::None,
                        },
                    )
                    .await
                    .map(|_| ())
            }
        };
        let mut kinds = Vec::new();
        for kind in [RequestKind::OfAReview, RequestKind::OfAnAgent] {
            let starting = asked(&mut controller, &adapter, start(kind)).await;
            let request = starting.request::<agent_controller::WriteEventRequest>();
            kinds.push((
                request.event_type,
                request.request_kind,
                request.model_request_id,
                request.context_through_message_sequence,
            ));
            starting
                .answered(&agent_controller::WriteEventResponse {
                    outcome: Some(write_event_response::Outcome::Stale(
                        agent_controller::WriteEventStale {},
                    )),
                })
                .await
                .expect("an answer");
        }
        let end = |cause: Unfinished| {
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .end_request(
                        &owner,
                        &reviewer(),
                        RequestEnd {
                            write: WriteId("mreq_review_1:end".to_owned()),
                            request: ModelRequestId("mreq_review_1".to_owned()),
                            outcome: RequestOutcome::Unfinished { cause },
                        },
                    )
                    .await
                    .map(|answer| match answer {
                        WriteAnswer::Committed(ended) => Some(ended.event),
                        _ => None,
                    })
            }
        };
        let mut ends = Vec::new();
        let mut events = Vec::new();
        for cause in [
            Unfinished::Stopped,
            Unfinished::Failed(RequestErrorKind::Provider),
            Unfinished::Failed(RequestErrorKind::GatewayStream),
            Unfinished::Failed(RequestErrorKind::GatewayProtocol),
        ] {
            let ending = asked(&mut controller, &adapter, end(cause)).await;
            ends.push((
                ending.method,
                ending.request::<agent_controller::WriteRequestEndRequest>(),
            ));
            events.push(
                ending
                    .answered(&agent_controller::WriteRequestEndResponse {
                        outcome: Some(write_request_end_response::Outcome::Committed(
                            agent_controller::WriteRequestEndCommitted {
                                request_end_event_id: "evt_end".to_owned(),
                                disposition: Some(
                                    write_request_end_committed::Disposition::Ordinary(
                                        agent_controller::RequestEndOrdinary::default(),
                                    ),
                                ),
                                ..Default::default()
                            },
                        )),
                    })
                    .await,
            );
        }
        let ended = |error_kind: &str| {
            (
                "WriteRequestEnd",
                agent_controller::WriteRequestEndRequest {
                    scope: Some(wire_scope(&reviewer())),
                    runtime_write_id: "mreq_review_1:end".to_owned(),
                    model_request_id: "mreq_review_1".to_owned(),
                    is_error: true,
                    error_kind: error_kind.to_owned(),
                    ..Default::default()
                },
            )
        };
        assert_eq!(
            (kinds, ends, events),
            (
                vec![
                    (
                        "span.model_request_start".to_owned(),
                        "approval_reviewer".to_owned(),
                        "mreq_review_1".to_owned(),
                        Some(5),
                    ),
                    (
                        "span.model_request_start".to_owned(),
                        "agent_provider_request".to_owned(),
                        "mreq_review_1".to_owned(),
                        Some(5),
                    ),
                ],
                vec![
                    ended("runtime_interrupted"),
                    ended("provider_error"),
                    ended("gateway_stream_error"),
                    ended("gateway_protocol_error"),
                ],
                vec![Ok(Some(EventId("evt_end".to_owned()))); 4],
            )
        );
    });
}

#[test]
fn a_request_of_a_review_reaches_the_gateway_as_a_review_with_its_effort_its_one_segment_its_answer_schema_and_the_read_only_command()
 {
    run(TestClock::Paused, async {
        let (calls, mut controller) = fake_agent_controller(agent_controller_method_policies());
        let (streams, mut gateway) = fake_gateway();
        let model = GatewayModel::new(calls, streams);
        let command = Toolbox::embedded().reviewer_command();
        let asked = |command: Option<tetral_runtime_core::tools::catalog::ToolSpec>| {
            let model = model.clone();
            async move {
                let history = [std::sync::Arc::new(ContextEntry {
                    sequence: ContextSequence(4),
                    kind: EntryKind::User,
                    source: Some(tetral_runtime_core::context::UserSource::ApprovalReview),
                    input: None,
                    notice: None,
                    request: None,
                    parts: vec![ContextPart::Text("[Action under review]".into())],
                })];
                model
                    .request(ModelRequest {
                        scope: &reviewer(),
                        request: &ModelRequestId("mreq_review_1".to_owned()),
                        start_event: &EventId("evt_start".to_owned()),
                        model: "openai/gpt-6-luna",
                        effort: Some("low"),
                        role: ThreadRole::Reviewer,
                        instructions: Instructions::OfAReview(ReviewInstructions {
                            text: "The policy.\n\nThe guide.",
                            answer_schema: answer_schema(),
                            command: command.as_ref(),
                        }),
                        history: &history,
                        limits: ModelLimits {
                            max_output: None,
                            timeout: None,
                        },
                    })
                    .await
                    .is_ok()
            }
        };
        let scope = Scope::root();
        let mut sent = Vec::new();
        for command in [Some(command.spec.clone()), None] {
            let asking = scope.spawn(asked(command));
            controller
                .next()
                .await
                .answer(&agent_controller::RefreshRuntimeBindingTokenResponse {
                    runtime_binding_token: "token".to_owned(),
                });
            let held = gateway.next().await;
            let request = held.request();
            let _open = held.open();
            assert_eq!(asking.join().await, Ok(true));
            sent.push(request);
        }
        let with_the_command = sent.remove(0);
        let without = sent.remove(0);
        let tools = with_the_command.tools.clone();
        let schema: Vec<Value> = tools
            .iter()
            .filter_map(|tool| tool.function.as_ref())
            .map(|function| serde_json::from_str(&function.input_schema_json).expect("a schema"))
            .collect();
        let properties: Vec<Vec<String>> = schema
            .iter()
            .map(|schema| {
                schema["properties"]
                    .as_object()
                    .expect("properties")
                    .keys()
                    .cloned()
                    .collect()
            })
            .collect();
        assert_eq!(
            (
                gateway::ProviderRequest {
                    context: Vec::new(),
                    tools: Vec::new(),
                    ..with_the_command.clone()
                },
                with_the_command.context.len(),
                tools
                    .iter()
                    .map(|tool| (tool.name.as_str(), tool.description.as_str()))
                    .collect::<Vec<_>>(),
                properties,
                schema
                    .iter()
                    .map(|schema| (
                        schema["required"].clone(),
                        schema["additionalProperties"].clone()
                    ))
                    .collect::<Vec<_>>(),
                without.tools.clone(),
                gateway::ProviderRequest {
                    tools: Vec::new(),
                    ..with_the_command.clone()
                } == without,
            ),
            (
                gateway::ProviderRequest {
                    request_id: "mreq_review_1".to_owned(),
                    model_request_id: "mreq_review_1".to_owned(),
                    request_kind: gateway::ProviderRequestKind::ApprovalReviewer.into(),
                    workspace_id: "default".to_owned(),
                    session_id: "sesn_01".to_owned(),
                    session_thread_id: "thrd_aprv_1".to_owned(),
                    binding_id: "bind_01".to_owned(),
                    binding_generation: 7,
                    runtime_binding_token: "token".to_owned(),
                    model: Some(gateway::ModelRef {
                        provider_id: "openai".to_owned(),
                        model_id: "gpt-6-luna".to_owned(),
                        variant: "low".to_owned(),
                    }),
                    system: vec![gateway::SystemSegment {
                        kind: gateway::SystemSegmentKind::ApprovalReviewerPolicy.into(),
                        text: "The policy.\n\nThe guide.".to_owned(),
                        cache_hint: gateway::SystemCacheHint::Stable.into(),
                    }],
                    context: Vec::new(),
                    tools: Vec::new(),
                    limits: Some(gateway::ProviderRequestLimits {
                        max_output_tokens: 0,
                        timeout_ms: i32::MAX,
                    }),
                    output_schema_json: Some(answer_schema().to_owned()),
                    runtime_process_id: "process-1".to_owned(),
                    output_contract_version: with_the_command.output_contract_version,
                    model_request_start_event_id: "evt_start".to_owned(),
                    thread_role: gateway::ProviderThreadRole::ApprovalReviewer.into(),
                    thread_visibility: gateway::ProviderThreadVisibility::Internal.into(),
                },
                1,
                vec![(
                    "exec_command",
                    "Runs a read-only command on the computer of the action under review."
                )],
                vec![vec![
                    "cmd".to_owned(),
                    "workdir".to_owned(),
                    "yield_time_ms".to_owned(),
                    "max_output_tokens".to_owned(),
                ]],
                vec![(json!(["cmd"]), json!(false))],
                Vec::new(),
                true,
            )
        );
    });
}

#[test]
fn an_admission_that_its_caller_no_longer_admits_when_it_is_handed_over_is_sent_to_no_one_and_one_still_admitted_is_sent()
 {
    run(TestClock::Paused, async {
        let (adapter, mut controller) = bench();
        let scope = Scope::root();
        let owner = scope.spawner();
        let look = || Execution {
            call: EventId("evt_look".to_owned()),
            computer: ComputerId("comp_laptop".to_owned()),
            tool: "exec_command".into(),
            input_json: "{}".into(),
            sandbox_policy_json: "{}".into(),
        };
        let unsent = adapter
            .admit_before(&owner, &reviewer(), look(), std::future::pending(), || {
                false
            })
            .await;
        let asked_of_no_one =
            tokio::time::timeout(std::time::Duration::from_secs(1), controller.next())
                .await
                .is_err();
        assert!(
            asked_of_no_one
                && matches!(
                    unsent,
                    Err(RuntimeFailure::AgentControllerCall(GrpcCode::Cancelled))
                ),
            "an admission its caller no longer admits at the handover is sent to no one"
        );

        let sent = asked(
            &mut controller,
            &adapter,
            move |adapter: Adapter, owner: Spawner| async move {
                adapter
                    .admit_before(&owner, &reviewer(), look(), std::future::pending(), || true)
                    .await
            },
        )
        .await;
        assert_eq!(sent.method, "AdmitToolCall");
    });
}

#[test]
fn a_binding_token_whose_read_has_no_known_outcome_is_worth_another_request_and_a_refused_one_is_not()
 {
    run(TestClock::Paused, async {
        let (calls, mut controller) = fake_agent_controller(agent_controller_method_policies());
        let model = GatewayModel::new(calls, fake_gateway().0);
        let mut classes = Vec::new();
        for code in [
            GrpcCode::Unavailable,
            GrpcCode::DeadlineExceeded,
            GrpcCode::Cancelled,
            GrpcCode::FailedPrecondition,
        ] {
            let scope = reviewer();
            let asked = model.describe_limits(&scope, ThreadRole::Reviewer, "openai/gpt-6-luna");
            let (described, _) = tokio::join!(asked, async { controller.next().await.fail(code) });
            classes.push(described.map_err(|failure| failure.class));
        }
        assert_eq!(
            classes,
            vec![
                Err(FailureClass::Retryable),
                Err(FailureClass::Retryable),
                Err(FailureClass::Retryable),
                Err(FailureClass::EndsTurn),
            ]
        );
    });
}
