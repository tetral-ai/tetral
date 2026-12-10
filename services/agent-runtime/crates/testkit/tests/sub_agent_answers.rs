use std::future::Future;
use std::time::Duration;

use prost::Message;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::{
    BindingGeneration, BindingId, EventId, RuntimeProcessId, SessionId, SessionThreadId,
    TargetRuntimeId, TaskName, WorkspaceId,
};
use tetral_runtime_core::ports::SubAgentPort;
use tetral_runtime_core::ports::script_port::{CallOutcome, Returned};
use tetral_runtime_core::ports::sub_agent_port::{
    Child, ChildAgent, ChildCommand, CommandId, Created, Creation, Mail, Mailed, NextTurn, Written,
};
use tetral_runtime_core::scope::{Binding, ThreadScope};
use tetral_runtime_kernel::{Scope, Spawner, sleep};
use tetral_runtime_ports::agent_controller_adapter::AgentControllerAdapter;
use tetral_runtime_protocol::tetral::agent_controller::v1 as agent_controller;
use tetral_runtime_protocol::tetral::agent_controller::v1::{
    admit_child_interrupt_response, await_child_interrupt_response,
    create_subagent_thread_response, deliver_inter_agent_mail_response,
    list_child_threads_response, mark_child_thread_active_response, script_call_outcome,
    settle_sub_agent_call_response,
};
use tetral_runtime_server::config::agent_controller_method_policies;
use tetral_runtime_testkit::fake_agent_controller::{
    FakeAgentControllerCalls, fake_agent_controller,
};
use tetral_runtime_testkit::{TestClock, agent_controller_adapter, run};

type Adapter = AgentControllerAdapter<FakeAgentControllerCalls>;

const CHILD: &str = "sthr_child";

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

fn call() -> EventId {
    EventId("evt-tool".to_owned())
}

fn child() -> SessionThreadId {
    SessionThreadId(CHILD.to_owned())
}

async fn answered<T, F, Fut, R>(
    ask: F,
    response: R,
) -> (Result<T, RuntimeFailure>, Option<&'static str>)
where
    T: Send + 'static,
    F: FnOnce(Adapter, Spawner) -> Fut,
    Fut: Future<Output = Result<T, RuntimeFailure>> + Send + 'static,
    R: Message,
{
    let (calls, mut agent_controller) = fake_agent_controller(agent_controller_method_policies());
    let adapter = agent_controller_adapter(calls);
    let thread = Scope::root();
    let asking = thread.spawn(ask(adapter, thread.spawner()));
    let _ = agent_controller.next().await.answer(&response);
    let end = asking.join().await.expect("the asking task ends");
    sleep(Duration::from_secs(10)).await;
    let again = agent_controller.try_next().map(|call| call.method);
    thread.close().await;
    (end, again)
}

async fn refused<T, F, Fut, R>(
    ask: F,
    response: R,
) -> (Option<RuntimeFailure>, Option<&'static str>)
where
    T: Send + 'static,
    F: FnOnce(Adapter, Spawner) -> Fut,
    Fut: Future<Output = Result<T, RuntimeFailure>> + Send + 'static,
    R: Message,
{
    let (end, again) = answered(ask, response).await;
    (end.err(), again)
}

fn listed(
    children: Vec<agent_controller::ChildThreadFact>,
) -> agent_controller::ListChildThreadsResponse {
    agent_controller::ListChildThreadsResponse {
        outcome: Some(list_child_threads_response::Outcome::Completed(
            agent_controller::ListChildThreadsCompleted { children },
        )),
    }
}

fn row(thread: &str, task_name: &str) -> agent_controller::ChildThreadFact {
    agent_controller::ChildThreadFact {
        child_thread_id: thread.to_owned(),
        parent_thread_id: "sthr_01".to_owned(),
        role: "subagent".to_owned(),
        task_name: task_name.to_owned(),
        status: "idle".to_owned(),
        agent_name: "worker".to_owned(),
        ..Default::default()
    }
}

fn awaited(
    targets: Vec<agent_controller::ChildInterruptTargetOutcome>,
) -> agent_controller::AwaitChildInterruptResponse {
    agent_controller::AwaitChildInterruptResponse {
        outcome: Some(await_child_interrupt_response::Outcome::Completed(
            agent_controller::AwaitChildInterruptCompleted { targets },
        )),
    }
}

fn target(
    thread: &str,
    outcome: agent_controller::ChildInterruptOutcome,
) -> agent_controller::ChildInterruptTargetOutcome {
    agent_controller::ChildInterruptTargetOutcome {
        child_thread_id: thread.to_owned(),
        outcome: outcome.into(),
        error_code: None,
    }
}

fn reopened(
    disposition: agent_controller::ChildLifecycleDisposition,
) -> agent_controller::MarkChildThreadActiveResponse {
    agent_controller::MarkChildThreadActiveResponse {
        outcome: Some(mark_child_thread_active_response::Outcome::Committed(
            agent_controller::MarkChildThreadActiveCommitted {
                disposition: disposition.into(),
            },
        )),
    }
}

async fn children(adapter: Adapter, owner: Spawner) -> Result<Vec<Child>, RuntimeFailure> {
    adapter.children(&owner, &scope()).await
}

async fn created(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    let creation = Creation {
        call: call(),
        task_name: TaskName("digger".to_owned()),
        prompt: "dig".into(),
        agent: ChildAgent::SelfCopy,
        parent_entries: Vec::new(),
    };
    adapter
        .create(&owner, &scope(), creation)
        .await
        .map(|created| format!("{created:?}"))
}

async fn mailed(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    let mail = Mail {
        call: call(),
        target: child(),
        content: "go on".into(),
    };
    adapter
        .mail(&owner, &scope(), mail)
        .await
        .map(|mailed| format!("{mailed:?}"))
}

async fn latest_mail(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    adapter
        .latest_mail_of(&owner, &scope(), &child())
        .await
        .map(|mail| format!("{mail:?}"))
}

async fn admitted(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    adapter
        .admit_command(&owner, &scope(), &call(), &child(), ChildCommand::Close)
        .await
        .map(|admission| format!("{admission:?}"))
}

async fn command_end(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    adapter
        .await_command(&owner, &scope(), &CommandId("cop_1".to_owned()), &child())
        .await
        .map(|outcome| format!("{outcome:?}"))
}

async fn resumed(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    adapter
        .resume(&owner, &scope(), &call(), &child())
        .await
        .map(|resumed| format!("{resumed:?}"))
}

async fn settled(adapter: Adapter, owner: Spawner) -> Result<String, RuntimeFailure> {
    adapter
        .settle_sub_agent_call(&owner, &scope(), &call())
        .await
        .map(|settlement| format!("{settlement:?}"))
}

#[test]
fn an_answer_about_a_child_that_lacks_its_outcome_or_a_part_of_it_is_malformed_and_is_not_asked_again()
 {
    run(TestClock::Paused, async {
        let whole = answered(children, listed(vec![row(CHILD, "digger")])).await;
        let refusals = vec![
            refused(
                children,
                agent_controller::ListChildThreadsResponse::default(),
            )
            .await,
            refused(children, listed(vec![row("", "digger")])).await,
            refused(children, listed(vec![row(CHILD, "")])).await,
            refused(
                created,
                agent_controller::CreateSubagentThreadResponse::default(),
            )
            .await,
            refused(
                created,
                agent_controller::CreateSubagentThreadResponse {
                    outcome: Some(create_subagent_thread_response::Outcome::Committed(
                        agent_controller::CreateSubagentThreadCommitted {
                            child_thread_id: CHILD.to_owned(),
                            result: None,
                            script_outcome: None,
                        },
                    )),
                },
            )
            .await,
            refused(
                created,
                agent_controller::CreateSubagentThreadResponse {
                    outcome: Some(create_subagent_thread_response::Outcome::LimitReached(
                        agent_controller::SubAgentLimitReached { limit: -1 },
                    )),
                },
            )
            .await,
            refused(
                mailed,
                agent_controller::DeliverInterAgentMailResponse::default(),
            )
            .await,
            refused(
                latest_mail,
                agent_controller::ReadAgentMailResponse::default(),
            )
            .await,
            refused(
                admitted,
                agent_controller::AdmitChildInterruptResponse::default(),
            )
            .await,
            refused(
                admitted,
                agent_controller::AdmitChildInterruptResponse {
                    outcome: Some(admit_child_interrupt_response::Outcome::Committed(
                        agent_controller::AdmitChildInterruptCommitted {
                            control_operation_id: String::new(),
                        },
                    )),
                },
            )
            .await,
            refused(
                command_end,
                agent_controller::AwaitChildInterruptResponse::default(),
            )
            .await,
            refused(
                command_end,
                awaited(vec![target(
                    "sthr_other",
                    agent_controller::ChildInterruptOutcome::Completed,
                )]),
            )
            .await,
            refused(
                command_end,
                awaited(vec![target(
                    CHILD,
                    agent_controller::ChildInterruptOutcome::Unspecified,
                )]),
            )
            .await,
            refused(
                resumed,
                agent_controller::MarkChildThreadActiveResponse::default(),
            )
            .await,
            refused(
                resumed,
                reopened(agent_controller::ChildLifecycleDisposition::Closed),
            )
            .await,
            refused(
                settled,
                agent_controller::SettleSubAgentCallResponse::default(),
            )
            .await,
            refused(
                settled,
                agent_controller::SettleSubAgentCallResponse {
                    outcome: Some(settle_sub_agent_call_response::Outcome::Settled(
                        agent_controller::SubAgentCallSettled {
                            result: None,
                            script_outcome: None,
                        },
                    )),
                },
            )
            .await,
        ];
        assert_eq!(
            (whole, refusals),
            (
                (
                    Ok(vec![Child {
                        thread: child(),
                        task_name: TaskName("digger".to_owned()),
                        status: "idle".into(),
                        agent: "worker".into(),
                        next_turn: NextTurn::NotOwed,
                    }]),
                    None
                ),
                vec![(Some(RuntimeFailure::MalformedAgentControllerAnswer), None); 17],
            )
        );
    });
}

fn of_a_script() -> agent_controller::ScriptCallOutcome {
    agent_controller::ScriptCallOutcome {
        outcome: Some(script_call_outcome::Outcome::DataJson(
            r#"{"status":"delivered"}"#.to_owned(),
        )),
        drive_sync: None,
        not_run: false,
    }
}

#[test]
fn an_answer_about_a_scripts_call_is_read_as_its_outcome_and_one_that_holds_a_part_beside_it_is_malformed()
 {
    run(TestClock::Paused, async {
        let made = answered(
            created,
            agent_controller::CreateSubagentThreadResponse {
                outcome: Some(create_subagent_thread_response::Outcome::Committed(
                    agent_controller::CreateSubagentThreadCommitted {
                        child_thread_id: CHILD.to_owned(),
                        result: None,
                        script_outcome: Some(of_a_script()),
                    },
                )),
            },
        )
        .await;
        let sent = answered(
            mailed,
            agent_controller::DeliverInterAgentMailResponse {
                outcome: Some(deliver_inter_agent_mail_response::Outcome::Duplicate(
                    agent_controller::DeliverInterAgentMailDuplicate {
                        result: None,
                        script_outcome: Some(of_a_script()),
                    },
                )),
            },
        )
        .await;
        let both = refused(
            mailed,
            agent_controller::DeliverInterAgentMailResponse {
                outcome: Some(deliver_inter_agent_mail_response::Outcome::Committed(
                    agent_controller::DeliverInterAgentMailCommitted {
                        result: Some(agent_controller::RuntimeContextToolResult {
                            model_tool_call_id: "toolu_send".to_owned(),
                            output_json: r#""sent""#.to_owned(),
                            is_error: false,
                        }),
                        script_outcome: Some(of_a_script()),
                    },
                )),
            },
        )
        .await;
        let outcome = Written::OfAScript(CallOutcome {
            returned: Returned::Data(r#"{"status":"delivered"}"#.into()),
            drive_sync: None,
        });
        assert_eq!(
            (made, sent, both),
            (
                (Ok(format!("{:?}", Created::Stored(outcome.clone()))), None),
                (Ok(format!("{:?}", Mailed::Stored(outcome))), None),
                (Some(RuntimeFailure::MalformedAgentControllerAnswer), None),
            )
        );
    });
}
