#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::time::{Duration, Instant};

use codex_code_mode_protocol::grpc as proto;
use codex_code_mode_protocol::grpc::RESULT_BUFFERED_FOR_NS_METADATA;
use serde_json::json;
use support::*;
use tonic::Code;

const SHORT: Duration = Duration::from_millis(1_500);
const BEAT: Duration = Duration::from_millis(250);
const SLACK: Duration = Duration::from_millis(1_000);
const DELIVERY_LIMIT: Duration = Duration::from_secs(5);
const QUICK_RUNS: usize = 100;
const CALLER_PATIENCE: Duration = Duration::from_millis(300);

fn short_ms() -> Option<u64> {
    Some(SHORT.as_millis() as u64)
}

fn assert_closed_on_time(what: &str, since: Instant) {
    let elapsed = since.elapsed();
    assert!(
        elapsed >= SHORT - Duration::from_millis(100) && elapsed <= SHORT + SLACK,
        "{what} closed after {elapsed:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_engine_session_has_its_own_process_and_reaches_only_its_own_sessions() {
    let supervisor = Supervisor::start().await;
    let first = supervisor.tenant("tenant-first").await;
    let second = supervisor.tenant("tenant-second").await;
    let mut ours = first.session().await;
    let mut theirs = second.session().await;
    assert_eq!(supervisor.children().len(), 2);

    let mut execution = ours
        .execute("text(JSON.stringify(await tools.lookup({ q: 1 })));")
        .await;
    let call = ours.next_call().await;
    assert_eq!(name_of(&call), (None, "lookup".to_owned()));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), theirs.calls.message())
            .await
            .is_err(),
        "a tool call reached another Engine Session"
    );

    let mut crossing = second.client.clone();
    let completed = crossing
        .complete_tool_call(proto::CompleteToolCallRequest {
            session_id: ours.id.clone(),
            invocation_id: call.invocation_id.clone(),
            outcome: Some(proto::complete_tool_call_request::Outcome::Succeeded(
                proto::ToolCallSucceeded {
                    output_json: br#""stolen""#.to_vec(),
                },
            )),
        })
        .await
        .expect_err("another Engine Session answers the call");
    assert_eq!(completed.code(), Code::NotFound, "{completed:?}");
    let executed = crossing
        .execute(ours.request(r#"text("intruder")"#))
        .await
        .expect_err("another Engine Session runs a script in the session");
    assert_eq!(executed.code(), Code::NotFound, "{executed:?}");
    let closed = crossing
        .close_session(proto::CloseSessionRequest {
            session_id: ours.id.clone(),
        })
        .await
        .expect_err("another Engine Session closes the session");
    assert_eq!(closed.code(), Code::NotFound, "{closed:?}");

    ours.complete(&call, &json!("answer")).await;
    assert_eq!(texts(&execution.outcome().await), [r#""answer""#]);
    assert!(!ours.has_ended());
    assert_eq!(texts(&theirs.run(r#"text("theirs")"#).await), ["theirs"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_session_closes_while_a_running_script_and_a_buffered_result_keep_theirs() {
    let supervisor = Launch {
        idle_ms: short_ms(),
        ..Launch::default()
    }
    .start()
    .await;
    let tenant = supervisor.tenant("tenant-idle").await;
    let mut busy = tenant.session().await;
    let mut buffered = tenant.session().await;
    let mut running = busy.execute("text(await tools.slow({}));").await;
    let call = busy.next_call().await;
    let mut cell = buffered.execute(r#"yield_control(); text("kept");"#).await;
    assert!(yielded(&cell.outcome().await));
    let mut idle = tenant.session().await;
    let idle_since = Instant::now();
    let credentials = supervisor.credentials(&tenant.id);
    let checks = async {
        loop {
            supervisor.check(credentials.clone()).await.unwrap();
            tokio::time::sleep(BEAT).await;
        }
    };
    tokio::pin!(checks);
    let ended = tokio::select! {
        ended = idle.ended() => ended,
        () = &mut checks => unreachable!(),
    };
    assert_eq!(ended.map(|status| status.code()), Some(Code::Aborted));
    assert_closed_on_time("the idle session", idle_since);

    tokio::select! {
        () = tokio::time::sleep(SHORT) => {}
        () = &mut checks => unreachable!(),
    }
    assert!(!busy.has_ended(), "a session with a running script closed");
    assert!(
        !buffered.has_ended(),
        "a session with a buffered result closed"
    );
    let settled = Instant::now();
    busy.complete(&call, &json!("done")).await;
    assert_eq!(texts(&running.outcome().await), [r#"done"#]);
    let response = buffered.wait(&cell.cell_id).await;
    let nanos: u64 = response
        .metadata()
        .get(RESULT_BUFFERED_FOR_NS_METADATA)
        .expect("buffered time is reported")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(nanos >= (2 * SHORT).as_nanos() as u64, "{nanos}");
    assert_eq!(texts(&live(response)), ["kept"]);

    let both = async { (busy.ended().await, buffered.ended().await) };
    let (first, second) = tokio::select! {
        ended = both => ended,
        () = &mut checks => unreachable!(),
    };
    assert_eq!(first.map(|status| status.code()), Some(Code::Aborted));
    assert_eq!(second.map(|status| status.code()), Some(Code::Aborted));
    assert_closed_on_time("the sessions whose scripts settled", settled);
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;
    assert_eq!(supervisor.metric("scripthost_cells_in_progress").await, 0.0);
    let closes = supervisor.records.events("scripthost.sessions_closed");
    assert_eq!(closes.len(), 3, "{closes:#?}");
    assert!(closes.iter().all(|record| record["reason"] == "idle"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_engine_session_closes_at_the_peer_timeout_whatever_its_neighbours_do() {
    let supervisor = Launch {
        peer_ms: short_ms(),
        ..Launch::default()
    }
    .start()
    .await;
    let frozen = supervisor.tenant("tenant-frozen").await;
    let mut frozen_session = frozen.session().await;
    let frozen_pid = supervisor.only_child();
    signal_process(frozen_pid, libc::SIGSTOP);
    let checking = supervisor.tenant("tenant-checking").await;
    let checking_session = checking.session().await;
    let calling = supervisor.tenant("tenant-calling").await;
    let calling_session = calling.session().await;
    let silent = supervisor.tenant("tenant-silent").await;
    let mut silent_session = silent.session().await;
    let mut script = silent_session.execute("await tools.forever({});").await;
    let silent_since = Instant::now();

    let credentials = supervisor.credentials(&checking.id);
    let neighbours = async {
        loop {
            supervisor.check(Credentials::default()).await.unwrap();
            supervisor.check(credentials.clone()).await.unwrap();
            let _ = calling_session
                .client
                .clone()
                .yield_observation(proto::YieldObservationRequest {
                    session_id: calling_session.id.clone(),
                    observation: Some(proto::yield_observation_request::Observation::ExecutionId(
                        "nothing".to_owned(),
                    )),
                })
                .await;
            tokio::time::sleep(BEAT).await;
        }
    };
    tokio::pin!(neighbours);
    let ended = tokio::select! {
        ended = silent_session.ended() => ended,
        () = &mut neighbours => unreachable!(),
    };
    assert_eq!(ended.map(|status| status.code()), Some(Code::Aborted));
    assert_closed_on_time("the silent Engine Session", silent_since);
    let stream_end = within("the end of the script's stream", script.stream.message())
        .await
        .expect_err("the script's stream ends with an error");
    assert_eq!(stream_end.code(), Code::Aborted);
    let frozen_end = within("the end of the frozen session", frozen_session.ended()).await;
    assert_eq!(frozen_end.map(|status| status.code()), Some(Code::Aborted));
    gone(frozen_pid).await;

    tokio::select! {
        () = tokio::time::sleep(2 * SHORT) => {}
        () = &mut neighbours => unreachable!(),
    }
    assert_eq!(
        texts(&checking_session.run(r#"text("checked")"#).await),
        ["checked"]
    );
    assert_eq!(
        texts(&calling_session.run(r#"text("called")"#).await),
        ["called"]
    );
    assert_eq!(supervisor.children().len(), 2);
    let closes = supervisor.records.events("scripthost.sessions_closed");
    let mut closed: Vec<&str> = closes
        .iter()
        .map(|record| record["session.id"].as_str().unwrap())
        .collect();
    closed.sort_unstable();
    assert_eq!(closed, ["tenant-frozen", "tenant-silent"]);
    assert!(
        closes
            .iter()
            .all(|record| record["reason"] == "peer_timeout")
    );
    assert!(
        supervisor
            .records
            .events("scripthost.host_exited")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_abnormal_exit_is_recorded_once_a_normal_close_never_and_repeats_are_counted_by_the_limiter()
 {
    let mut supervisor = Supervisor::start().await;
    let victim = supervisor.tenant("tenant-victim").await;
    let mut first = victim.session().await;
    let mut second = victim.session().await;
    let victim_pid = supervisor.only_child();
    let bystander = supervisor.tenant("tenant-bystander").await;
    let mut other = bystander.session().await;
    let _running = first.execute("await tools.wait({});").await;

    signal_process(victim_pid, libc::SIGKILL);
    assert!(first.ended().await.is_some());
    assert!(second.ended().await.is_some());
    let exits = supervisor
        .records
        .wait_for_event("scripthost.host_exited", 1)
        .await;
    assert_eq!(exits.len(), 1, "{exits:#?}");
    let exit = &exits[0];
    assert_eq!(exit["level"], "ERROR");
    assert_eq!(exit["session.id"], "tenant-victim");
    assert_eq!(exit["closed.count"], 2);
    assert_eq!(exit["error.code"], "host_exited");
    assert_eq!(exit["error.class"], "process_error");
    assert!(
        exit["status"].as_str().unwrap().contains("signal: 9"),
        "{exit}"
    );
    gone(victim_pid).await;
    assert_eq!(
        texts(&other.run(r#"text("bystander")"#).await),
        ["bystander"]
    );
    let bystander_pid = supervisor.only_child();

    let mut again = victim.session().await;
    assert_eq!(texts(&again.run(r#"text("again")"#).await), ["again"]);
    let replacement = new_child(&supervisor, &[bystander_pid]);
    assert_ne!(replacement, victim_pid);
    again.close().await;
    assert!(again.ended().await.is_none());
    gone(replacement).await;

    let mut rebuilt = victim.session().await;
    let rebuilt_pid = new_child(&supervisor, &[bystander_pid]);
    signal_process(rebuilt_pid, libc::SIGKILL);
    assert!(rebuilt.ended().await.is_some());
    gone(rebuilt_pid).await;
    signal_process(bystander_pid, libc::SIGKILL);
    assert!(other.ended().await.is_some());
    gone(bystander_pid).await;
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;

    supervisor.signal(libc::SIGTERM);
    assert!(supervisor.exit().await.success());
    assert_eq!(supervisor.records.events("scripthost.host_exited").len(), 1);
    let repeats: Vec<_> = supervisor
        .records
        .events("diagnostic.suppressed")
        .into_iter()
        .filter(|record| record["event.original"] == "scripthost.host_exited")
        .collect();
    assert_eq!(repeats.len(), 1, "{repeats:#?}");
    assert_eq!(repeats[0]["suppressed.count"], 2, "{repeats:#?}");
}

fn new_child(supervisor: &Supervisor, known: &[u32]) -> u32 {
    let fresh: Vec<u32> = supervisor
        .children()
        .into_iter()
        .filter(|pid| !known.contains(pid))
        .collect();
    assert_eq!(fresh.len(), 1, "{fresh:?}");
    fresh[0]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_whose_caller_left_ends_the_session_only_when_the_host_confirms_it() {
    let supervisor = Supervisor::start().await;
    let tenant = supervisor.narrow_tenant("tenant-left").await;
    let mut session = tenant.session().await;
    let host = supervisor.only_child();
    let _flood = session.stall_tool_calls().await;
    session.read_events(false);
    for _ in 0..QUICK_RUNS {
        assert_eq!(texts(&session.run("text(String(6 * 7))").await), ["42"]);
    }

    freeze(host).await;
    let left = session
        .close_within(CALLER_PATIENCE)
        .await
        .expect_err("the frozen host cannot answer the close");
    assert_eq!(left.code(), Code::Cancelled, "{left:?}");
    tokio::time::sleep(DELIVERY_LIMIT + SLACK).await;
    assert_eq!(process_state(host), Some('T'));
    assert_eq!(
        supervisor.metric("scripthost_sessions_in_progress").await,
        1.0,
        "a close the host has not answered ended the session"
    );

    signal_process(host, libc::SIGCONT);
    let resumed = Instant::now();
    gone(host).await;
    let held = resumed.elapsed();
    assert!(
        held >= DELIVERY_LIMIT - SLACK && held <= DELIVERY_LIMIT + SLACK,
        "the process ended {held:?} after the host could answer the close"
    );
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;
    supervisor
        .wait_metric("scripthost_cells_in_progress", 0.0)
        .await;

    session.read_events(true);
    let events_end = session
        .ended()
        .await
        .expect("the session stream ends with a status");
    assert_eq!(events_end.code(), Code::Aborted, "{events_end:?}");
    let calls_end = within("the end of the tool call stream", async {
        loop {
            match session.calls.message().await {
                Ok(Some(_)) => {}
                Ok(None) => return None,
                Err(status) => return Some(status),
            }
        }
    })
    .await
    .expect("the tool call stream ends with a status");
    assert_eq!(calls_end.code(), Code::Aborted, "{calls_end:?}");
}

async fn freeze(pid: u32) {
    signal_process(pid, libc::SIGSTOP);
    within("the host's stop", async {
        while process_state(pid) != Some('T') {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_whose_client_stopped_reading_let_their_process_go_within_the_delivery_limit_of_their_session_end()
 {
    let supervisor = Supervisor::start().await;
    let tenant = supervisor.narrow_tenant("tenant-stalled").await;
    let mut session = tenant.session().await;
    let host = supervisor.only_child();
    let _flood = session.stall_tool_calls().await;
    session.read_events(false);
    for _ in 0..QUICK_RUNS {
        assert_eq!(texts(&session.run("text(String(6 * 7))").await), ["42"]);
    }

    session.close().await;
    let closed = Instant::now();
    gone(host).await;
    let held = closed.elapsed();
    assert!(
        held >= DELIVERY_LIMIT - SLACK && held <= DELIVERY_LIMIT + SLACK,
        "the process ended {held:?} after the close"
    );
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;
    supervisor
        .wait_metric("scripthost_cells_in_progress", 0.0)
        .await;

    session.read_events(true);
    let events_end = session
        .ended()
        .await
        .expect("the session stream ends with a status");
    assert_eq!(events_end.code(), Code::Aborted, "{events_end:?}");
    let mut delivered = 1;
    let calls_end = within("the end of the tool call stream", async {
        loop {
            match session.calls.message().await {
                Ok(Some(_)) => delivered += 1,
                Ok(None) => return None,
                Err(status) => return Some(status),
            }
        }
    })
    .await
    .expect("the tool call stream ends with a status");
    assert_eq!(calls_end.code(), Code::Aborted, "{calls_end:?}");
    assert!(
        delivered < FLOOD_CALLS,
        "{delivered} calls reached the client"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_the_last_session_while_a_new_one_opens_never_loses_the_new_process() {
    let supervisor = Supervisor::start().await;
    let tenant = supervisor.tenant("tenant-overlap").await;
    for round in 0..30 {
        let old = tenant.session().await;
        let fresh = if round % 2 == 0 {
            let (_, fresh) = tokio::join!(old.close(), tenant.session());
            fresh
        } else {
            let opening = tenant.session();
            drop(old);
            opening.await
        };
        assert_eq!(
            texts(&fresh.run(&format!("text(\"round {round}\")")).await),
            [format!("round {round}")]
        );
        fresh.close().await;
    }
    within("the last process's end", async {
        while !supervisor.children().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        supervisor
            .records
            .events("scripthost.host_exited")
            .is_empty()
    );
    assert_eq!(
        supervisor.metric("scripthost_sessions_in_progress").await,
        0.0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cells_settle_to_zero_after_fast_scripts_and_executes_cancelled_before_or_after_admission()
{
    let supervisor = Launch {
        idle_ms: short_ms(),
        ..Launch::default()
    }
    .start()
    .await;
    let tenant = supervisor.tenant("tenant-cells").await;
    let mut session = tenant.session().await;
    let host = supervisor.only_child();
    for _ in 0..50 {
        assert_eq!(texts(&session.run(r#"text("quick")"#).await), ["quick"]);
    }

    freeze(host).await;
    let request = session.request("await tools.never({});");
    let mut client = session.client.clone();
    let call = tokio::spawn(async move { client.execute(request).await });
    supervisor
        .wait_metric("scripthost_cells_in_progress", 1.0)
        .await;
    assert!(!call.is_finished(), "the frozen host answered the Execute");
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    let settled = tokio::time::timeout(
        SLACK,
        supervisor.wait_metric("scripthost_cells_in_progress", 0.0),
    )
    .await;
    assert!(
        settled.is_ok(),
        "the cancelled Execute is still counted while the host has not admitted it"
    );
    assert_eq!(process_state(host), Some('T'));
    signal_process(host, libc::SIGCONT);

    for _ in 0..5 {
        drop(session.execute("await tools.never({});").await);
    }
    assert_eq!(texts(&session.run("text(String(6 * 7))").await), ["42"]);
    supervisor
        .wait_metric("scripthost_cells_in_progress", 0.0)
        .await;
    let settled = Instant::now();
    let ended = session.ended().await;
    assert_eq!(ended.map(|status| status.code()), Some(Code::Aborted));
    assert_closed_on_time("the session after its cells settled", settled);
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;
    assert_eq!(supervisor.metric("scripthost_cells_in_progress").await, 0.0);
}

async fn refused_for_the_limit(tenant: &Tenant) -> String {
    match try_open(&tenant.client, None).await {
        Ok(_) => panic!("a session beyond the limit was opened"),
        Err(status) => {
            assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            status.message().to_owned()
        }
    }
}

async fn opened_once_there_is_room(tenant: &Tenant) -> Session {
    within("room for one more session", async {
        loop {
            match try_open(&tenant.client, None).await {
                Ok(session) => return session,
                Err(status) => assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_at_its_limits_refuses_one_more_session_and_one_more_engine_session_and_takes_each_when_one_goes()
 {
    let supervisor = Launch {
        max_hosts: Some(1),
        max_host_sessions: Some(2),
        ..Launch::default()
    }
    .start()
    .await;
    let first = supervisor.tenant("tenant-first").await;
    let second = supervisor.tenant("tenant-second").await;
    let one = first.session().await;
    let two = first.session().await;
    assert_eq!(
        refused_for_the_limit(&first).await,
        "the Engine Session holds its limit of code-mode sessions"
    );
    assert_eq!(
        refused_for_the_limit(&second).await,
        "the script host holds its limit of Engine Sessions"
    );
    assert_eq!(supervisor.children().len(), 1);
    assert_eq!(
        texts(&two.run(r#"text("served at the limit")"#).await),
        ["served at the limit"]
    );

    one.close().await;
    let third = opened_once_there_is_room(&first).await;
    assert_eq!(
        refused_for_the_limit(&first).await,
        "the Engine Session holds its limit of code-mode sessions"
    );
    assert_eq!(
        texts(&third.run(r#"text("served in the freed place")"#).await),
        ["served in the freed place"]
    );

    two.close().await;
    third.close().await;
    let other = opened_once_there_is_room(&second).await;
    assert_eq!(
        texts(&other.run(r#"text("served after the first left")"#).await),
        ["served after the first left"]
    );
    assert_eq!(
        refused_for_the_limit(&first).await,
        "the script host holds its limit of Engine Sessions"
    );
}
