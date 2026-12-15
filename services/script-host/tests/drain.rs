#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::time::{Duration, Instant};

use codex_code_mode_protocol::grpc as proto;
use serde_json::json;
use support::*;
use tonic::Code;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

const DRAIN_LIMIT: Duration = Duration::from_millis(1_500);
const SHORT_DRAIN_LIMIT: Duration = Duration::from_millis(900);
const SERVER_STOP_LIMIT: Duration = Duration::from_secs(5);

async fn draining(supervisor: &Supervisor) {
    within("the supervisor's drain", async {
        while supervisor.get("/ready").await.map(|answer| answer.status) != Some(503) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sigterm_keeps_open_sessions_refuses_new_ones_and_exits_after_the_last_close() {
    let mut supervisor = Supervisor::start().await;
    let tenant = supervisor.tenant("tenant-drain").await;
    let mut busy = tenant.session().await;
    let mut idle = tenant.session().await;
    let host = supervisor.only_child();
    let mut running = busy.execute("text(await tools.finish({}));").await;

    supervisor.signal(libc::SIGTERM);
    draining(&supervisor).await;
    assert_eq!(supervisor.get("/health").await.unwrap().status, 200);
    assert_eq!(
        supervisor.check(Credentials::default()).await.unwrap(),
        ServingStatus::NotServing
    );
    for id in ["tenant-drain", "tenant-late"] {
        let mut client = supervisor.client(supervisor.credentials(id)).await;
        let refused = client
            .open_session(proto::OpenSessionRequest {
                cell_execution_limits: None,
            })
            .await
            .expect_err("a draining supervisor opens a session");
        assert_eq!(refused.code(), Code::Unavailable, "{id}: {refused:?}");
    }
    assert_eq!(supervisor.children(), [host]);

    let call = busy.next_call().await;
    busy.complete(&call, &json!("finished")).await;
    assert_eq!(texts(&running.outcome().await), ["finished"]);
    idle.close().await;
    assert!(idle.ended().await.is_none());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(supervisor.child.try_wait().unwrap().is_none());
    busy.close().await;
    assert!(busy.ended().await.is_none());

    assert!(supervisor.exit().await.success());
    assert_eq!(process_state(host), None);
    assert_eq!(
        supervisor.records.events("scripthost.drain_started").len(),
        1
    );
    assert!(
        supervisor
            .records
            .events("scripthost.host_exited")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_drain_limit_ends_a_script_that_never_ends() {
    let mut supervisor = Launch {
        drain_ms: Some(DRAIN_LIMIT.as_millis() as u64),
        ..Launch::default()
    }
    .start()
    .await;
    let tenant = supervisor.tenant("tenant-forever").await;
    let mut session = tenant.session().await;
    let host = supervisor.only_child();
    let mut script = session.execute("for (;;) {}").await;

    let since = Instant::now();
    supervisor.signal(libc::SIGTERM);
    assert!(supervisor.exit().await.success());
    let elapsed = since.elapsed();
    assert!(
        elapsed >= DRAIN_LIMIT && elapsed <= DRAIN_LIMIT + Duration::from_secs(2),
        "{elapsed:?}"
    );
    let ended = within("the end of the script's stream", script.stream.message())
        .await
        .expect_err("the script's stream ends with an error");
    assert_eq!(ended.code(), Code::Unavailable, "{ended:?}");
    let session_end = session
        .ended()
        .await
        .expect("the session ends with an error");
    assert_eq!(session_end.code(), Code::Unavailable, "{session_end:?}");
    assert_eq!(process_state(host), None);
    let closes = supervisor.records.events("scripthost.sessions_closed");
    assert_eq!(closes.len(), 1, "{closes:#?}");
    assert_eq!(closes[0]["reason"], "drain_limit");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_drain_limit_ends_streams_whose_clients_stopped_reading_also_those_of_a_process_that_died()
 {
    let mut supervisor = Launch {
        drain_ms: Some(SHORT_DRAIN_LIMIT.as_millis() as u64),
        ..Launch::default()
    }
    .start()
    .await;
    let dead = supervisor.narrow_tenant("tenant-dead").await;
    let mut lost = dead.session().await;
    let dead_host = supervisor.only_child();
    let _lost_flood = lost.stall_tool_calls().await;
    let alive = supervisor.narrow_tenant("tenant-alive").await;
    let mut open = alive.session().await;
    let _open_flood = open.stall_tool_calls().await;

    signal_process(dead_host, libc::SIGKILL);
    assert!(lost.ended().await.is_some());
    gone(dead_host).await;
    let alive_host = supervisor.only_child();
    let since = Instant::now();
    supervisor.signal(libc::SIGTERM);
    within("the end of the drain", async {
        while supervisor.get("/ready").await.is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let drained = since.elapsed();
    assert!(
        drained >= SHORT_DRAIN_LIMIT && drained <= SHORT_DRAIN_LIMIT + Duration::from_secs(1),
        "the drain ended after {drained:?}"
    );
    assert_eq!(process_state(alive_host), None);
    assert!(supervisor.exit().await.success());
    let exited = since.elapsed();
    assert!(
        exited <= drained + SERVER_STOP_LIMIT + Duration::from_secs(1),
        "the supervisor exited {exited:?} after SIGTERM, the drain ended after {drained:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_session_that_meets_sigterm_is_either_refused_or_held_until_it_closes() {
    let mut outcomes = Vec::new();
    for round in 0..6_u64 {
        let mut supervisor = Supervisor::start().await;
        // Race OpenSession, not a socket still waiting in the listener's accept queue.
        let channel = supervisor.channel().await;
        let mut health = HealthClient::new(channel.clone());
        let check = health.check(HealthCheckRequest::default());
        let ready = within("gRPC readiness", check).await.unwrap();
        assert_eq!(ready.into_inner().status(), ServingStatus::Serving);
        let mut client = client(channel, supervisor.credentials("tenant-racing"));
        let mut opener = client.clone();
        let opening = tokio::spawn(async move {
            opener
                .open_session(proto::OpenSessionRequest {
                    cell_execution_limits: None,
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(round)).await;
        supervisor.signal(libc::SIGTERM);
        match opening.await.unwrap() {
            Err(status) if status.code() == Code::Unavailable => outcomes.push("refused"),
            Err(status) => {
                assert!(never_taken(&status), "{status:?}");
                outcomes.push("never taken");
            }
            Ok(response) => {
                let mut events = response.into_inner();
                let opened = within("SessionOpened", events.message()).await.unwrap();
                let Some(proto::SessionEvent {
                    event: Some(proto::session_event::Event::Opened(opened)),
                }) = opened
                else {
                    panic!("the first session event is {opened:?}");
                };
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert!(supervisor.child.try_wait().unwrap().is_none());
                let host = supervisor.only_child();
                client
                    .close_session(proto::CloseSessionRequest {
                        session_id: opened.session_id,
                    })
                    .await
                    .unwrap();
                assert!(supervisor.exit().await.success());
                assert_eq!(process_state(host), None);
                outcomes.push("held");
                continue;
            }
        }
        assert!(supervisor.exit().await.success());
        assert!(
            supervisor
                .records
                .events("scripthost.host_started")
                .is_empty()
        );
        assert!(
            supervisor
                .records
                .events("scripthost.host_exited")
                .is_empty()
        );
    }
    eprintln!("open sessions meeting SIGTERM: {outcomes:?}");
}

fn never_taken(status: &tonic::Status) -> bool {
    let mut cause = std::error::Error::source(status);
    while let Some(error) = cause {
        if error
            .downcast_ref::<hyper::Error>()
            .is_some_and(hyper::Error::is_canceled)
        {
            return true;
        }
        if let Some(stream) = error.downcast_ref::<h2::Error>() {
            return stream.is_go_away()
                && stream.is_remote()
                && stream.reason() == Some(h2::Reason::NO_ERROR);
        }
        cause = error.source();
    }
    false
}
