#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::time::Duration;

use codex_code_mode_protocol::grpc as proto;
use support::*;
use tonic::Code;
use tonic_health::pb::health_check_response::ServingStatus;

const TENANT: &str = "tenant-auth";

fn execute_request() -> proto::ExecuteRequest {
    proto::ExecuteRequest {
        session_id: "8d4c7a50-5d0f-4d47-9a4e-3c4a8f1f2b61".to_owned(),
        execution_id: next_id("execution"),
        tool_call_id: next_id("call"),
        source: r#"text("never")"#.to_owned(),
        enabled_tools: Vec::new(),
        yield_time_ms: None,
        max_output_tokens: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_runtime_role_token_reaches_a_host_or_keeps_an_engine_session() {
    let supervisor = Launch {
        peer_ms: Some(2_000),
        ..Launch::default()
    }
    .start()
    .await;
    let other_key = Keys::new(2);
    let with_token = |token: Option<String>| Credentials {
        token,
        tenant: Some(TENANT.to_owned()),
        traceparent: None,
    };
    let refused = [
        ("no token", with_token(None), Code::Unauthenticated),
        (
            "a token of another key",
            with_token(Some(other_key.token("runtime"))),
            Code::Unauthenticated,
        ),
        (
            "a token without a signature",
            with_token(Some("tetral-role.cnVudGltZQ.AAAA".to_owned())),
            Code::Unauthenticated,
        ),
        (
            "the entry role",
            with_token(Some(supervisor.keys.token("entry"))),
            Code::PermissionDenied,
        ),
        (
            "the gateway role",
            with_token(Some(supervisor.keys.token("gateway"))),
            Code::PermissionDenied,
        ),
    ];
    for (name, credentials, code) in &refused {
        let mut client = supervisor.client(credentials.clone()).await;
        let opened = client
            .open_session(proto::OpenSessionRequest {
                cell_execution_limits: None,
            })
            .await
            .expect_err(name);
        assert_eq!(opened.code(), *code, "{name}: {opened:?}");
        let executed = client.execute(execute_request()).await.expect_err(name);
        assert_eq!(executed.code(), *code, "{name}: {executed:?}");
        let checked = supervisor.check(credentials.clone()).await.expect_err(name);
        assert_eq!(checked.code(), *code, "{name}: {checked:?}");
    }
    let mut headerless = supervisor
        .client(Credentials {
            token: Some(supervisor.keys.token("runtime")),
            tenant: None,
            traceparent: None,
        })
        .await;
    let opened = headerless
        .open_session(proto::OpenSessionRequest {
            cell_execution_limits: None,
        })
        .await
        .expect_err("a request without the header");
    assert_eq!(opened.code(), Code::InvalidArgument, "{opened:?}");
    assert!(
        supervisor.children().is_empty(),
        "{:?}",
        supervisor.children()
    );

    assert_eq!(
        supervisor.check(Credentials::default()).await.unwrap(),
        ServingStatus::Serving
    );
    assert_eq!(supervisor.get("/ready").await.unwrap().status, 200);
    assert_eq!(supervisor.get("/health").await.unwrap().status, 200);

    let tenant = supervisor.tenant(TENANT).await;
    let mut session = tenant.session().await;
    assert_eq!(
        texts(&session.run(r#"text("admitted")"#).await),
        ["admitted"]
    );
    assert_eq!(supervisor.children().len(), 1);

    let refused_requests = async {
        loop {
            for (_, credentials, _) in &refused {
                let _ = supervisor.check(credentials.clone()).await;
                let mut client = supervisor.client(credentials.clone()).await;
                let _ = client.execute(execute_request()).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let ended = tokio::select! {
        ended = session.ended() => ended,
        () = refused_requests => unreachable!(),
    };
    assert_eq!(ended.map(|status| status.code()), Some(Code::Aborted));
}
