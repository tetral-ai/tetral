#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::collections::BTreeSet;
use std::time::Duration;

use codex_code_mode_protocol::grpc as proto;
use codex_code_mode_protocol::grpc::RESULT_BUFFERED_FOR_NS_METADATA;
use serde_json::Value;
use serde_json::json;
use support::*;

const HEAP_LIMIT_TEXT: &str = "Script exceeded the heap limit of 67108864 bytes.";
const PEAK_RESIDENT_LIMIT: u64 = 512 << 20;

fn ns(namespace: &str) -> Option<String> {
    Some(namespace.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn tools_and_search_reach_the_subscription_under_their_written_names() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut session = host.session().await;
    let mut execution = session
        .execute(
            r#"
const results = [];
results.push(await tools.plain({ a: 1 }));
results.push(await tools.github.search_issues({ q: "x" }));
results.push(await tools["my-server"]["list files"]({}));
results.push(await tools.github());
results.push(await search({ query: "files" }));
results.push(await search());
text(JSON.stringify(results));
"#,
        )
        .await;
    let expected = [
        (None, "plain", Some(json!({ "a": 1 }))),
        (ns("github"), "search_issues", Some(json!({ "q": "x" }))),
        (ns("my-server"), "list files", Some(json!({}))),
        (None, "github", None),
        (ns("$engine"), "search", Some(json!({ "query": "files" }))),
        (ns("$engine"), "search", None),
    ];
    for (index, (namespace, name, input)) in expected.into_iter().enumerate() {
        let call = session.next_call().await;
        assert_eq!(name_of(&call), (namespace, name.to_string()));
        assert_eq!(input_of(&call), input);
        session.complete(&call, &json!(index)).await;
    }
    let outcome = execution.outcome().await;
    assert_eq!(completed(&outcome), None);
    assert_eq!(texts(&outcome), ["[0,1,2,3,4,5]"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn awaiting_a_tool_proxy_calls_nothing_while_a_tool_named_then_is_still_called() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut session = host.session().await;
    let mut execution = session
        .execute(
            r#"
const github = await Promise.resolve(tools.github);
const root = await tools;
text(String(github === tools.github && root === tools));
const results = [await tools.github.then({ x: 1 }), await tools.then.run({ y: 2 })];
text(JSON.stringify(results));
"#,
        )
        .await;
    let first = session.next_call().await;
    assert_eq!(name_of(&first), (ns("github"), "then".to_string()));
    assert_eq!(input_of(&first), Some(json!({ "x": 1 })));
    session.complete(&first, &json!("a")).await;
    let second = session.next_call().await;
    assert_eq!(name_of(&second), (ns("then"), "run".to_string()));
    assert_eq!(input_of(&second), Some(json!({ "y": 2 })));
    session.complete(&second, &json!("b")).await;
    let outcome = execution.outcome().await;
    assert_eq!(completed(&outcome), None);
    assert_eq!(texts(&outcome), ["true", r#"["a","b"]"#]);
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_globals_are_gone_stored_values_cross_cells_and_scripts_are_modules() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let session = host.session().await;
    let first = session
        .run(
            r#"
text([typeof notify, typeof audio, typeof generatedImage, typeof ALL_TOOLS, typeof tools, typeof search, typeof image].join(","));
store("kept", { v: 1 });
"#,
        )
        .await;
    assert_eq!(completed(&first), None);
    assert_eq!(
        texts(&first),
        ["undefined,undefined,undefined,undefined,object,function,function"]
    );
    let second = session.run(r#"text(JSON.stringify(load("kept")));"#).await;
    assert_eq!(texts(&second), [r#"{"v":1}"#]);
    let third = session.run("return 1;").await;
    let error = completed(&third).expect("a top-level return fails");
    assert!(error.contains("SyntaxError"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn image_takes_one_attachment_reference_and_refuses_everything_else_with_a_type_error() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let session = host.session().await;
    let outcome = session
        .run(
            r#"
const reads = { type: 0, attachment_ref: 0 };
const results = [];
const attempt = (...args) => {
  try {
    image(...args);
    results.push("ok");
  } catch (error) {
    results.push(error instanceof TypeError ? "TypeError" : "other");
  }
};
attempt({ type: "image", attachment_ref: "att-é😀 1", detail: "high", extra: 1 });
attempt({ type: "image", attachment_ref: "" });
attempt(Object.assign([], { type: "image", attachment_ref: "att-array" }));
attempt({ data: "x" });
attempt({ type: "image", attachment_ref: "att-2", data: "x" });
attempt({ data: "x", get type() { reads.type++; return "image"; }, get attachment_ref() { reads.attachment_ref++; return "att-3"; } });
attempt("att-4");
attempt({ type: "image" });
attempt({ type: "image", attachment_ref: 5 });
attempt({ type: "picture", attachment_ref: "att-5" });
attempt(null);
attempt();
attempt({ type: "image", attachment_ref: "att-6" }, {});
text(JSON.stringify({ results, reads }));
"#,
        )
        .await;
    assert_eq!(completed(&outcome), None);
    let images: Vec<_> = outcome
        .content_items
        .iter()
        .filter_map(|item| match &item.item {
            Some(proto::content_item::Item::Image(image)) => {
                Some((image.image_url.clone(), image.detail))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        images,
        [
            ("att-é😀 1".to_string(), None),
            (String::new(), None),
            ("att-array".to_string(), None),
        ]
    );
    let report: Value = serde_json::from_str(&texts(&outcome)[0]).unwrap();
    let mut results = vec![json!("ok"); 3];
    results.extend(vec![json!("TypeError"); 10]);
    assert_eq!(
        report,
        json!({ "results": results, "reads": { "type": 0, "attachment_ref": 0 } })
    );
}

const SEVENTY_CALLS: &str = r#"
let serialized = 0;
const calls = Array.from({ length: 70 }, (_, i) => tools.hold({ toJSON() { serialized++; return { i }; } }));
text("dispatched " + serialized);
yield_control();
const results = await Promise.all(calls);
text("done " + serialized + " " + results.length);
"#;

async fn drain_calls(session: &mut Session, count: usize) -> Vec<proto::ToolCall> {
    let mut calls = Vec::with_capacity(count);
    for _ in 0..count {
        calls.push(session.next_call().await);
    }
    calls
}

fn indexes(calls: &[proto::ToolCall]) -> BTreeSet<u64> {
    calls
        .iter()
        .map(|call| input_of(call).unwrap()["i"].as_u64().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_runs_64_tool_calls_at_once_and_serializes_the_rest_only_when_a_slot_frees() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut session = host.session().await;
    let mut execution = session.execute(SEVENTY_CALLS).await;
    let outcome = execution.outcome().await;
    assert!(yielded(&outcome));
    assert_eq!(texts(&outcome), ["dispatched 64"]);
    let first = drain_calls(&mut session, 64).await;
    assert_eq!(indexes(&first), (0..64).collect());
    for call in &first {
        session.complete(call, &json!(null)).await;
    }
    let rest = drain_calls(&mut session, 6).await;
    assert_eq!(indexes(&rest), (64..70).collect());
    for call in &rest {
        session.complete(call, &json!(null)).await;
    }
    let outcome = live(session.wait(&execution.cell_id).await);
    assert_eq!(completed(&outcome), None);
    assert_eq!(texts(&outcome), ["done 70 70"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_session_of_one_host_has_its_own_64_slots() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut first = host.session().await;
    let mut second = host.session().await;
    let mut a = first.execute(SEVENTY_CALLS).await;
    let mut b = second.execute(SEVENTY_CALLS).await;
    assert_eq!(texts(&a.outcome().await), ["dispatched 64"]);
    assert_eq!(texts(&b.outcome().await), ["dispatched 64"]);
    assert_eq!(drain_calls(&mut first, 64).await.len(), 64);
    assert_eq!(drain_calls(&mut second, 64).await.len(), 64);
    first.terminate(&a.cell_id).await;
    second.terminate(&b.cell_id).await;
}

const HOLD_64: &str = r#"
const held = Array.from({ length: 64 }, (_, i) => tools.hold({ i }));
yield_control();
await Promise.all(held);
"#;

const ONE_LATE_CALL: &str = r#"
let serialized = 0;
const late = tools.late({ toJSON() { serialized++; return { late: true }; } });
text("dispatched " + serialized);
yield_control();
text(JSON.stringify(await late));
"#;

#[tokio::test(flavor = "multi_thread")]
async fn cells_of_one_session_share_64_slots_and_a_terminated_cell_frees_them_at_once() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut session = host.session().await;
    for round in 0..10 {
        let mut holder = session.execute(HOLD_64).await;
        assert!(yielded(&holder.outcome().await));
        drain_calls(&mut session, 64).await;
        let (late, _) = if round == 0 {
            let mut late = session.execute(ONE_LATE_CALL).await;
            assert_eq!(texts(&late.outcome().await), ["dispatched 0"]);
            (late, session.terminate(&holder.cell_id).await)
        } else {
            let request = session.request(ONE_LATE_CALL);
            let mut client = session.client.clone();
            let (started, terminated) =
                tokio::join!(client.execute(request), session.terminate(&holder.cell_id));
            let mut stream = started.expect("execute").into_inner();
            let Some(proto::ExecuteEvent {
                event: Some(proto::execute_event::Event::Started(started)),
            }) = within("ExecutionStarted", stream.message()).await.unwrap()
            else {
                panic!("expected ExecutionStarted");
            };
            let mut late = Execution {
                cell_id: started.cell_id,
                stream,
            };
            assert!(yielded(&late.outcome().await));
            (late, terminated)
        };
        let call = session.next_call().await;
        assert_eq!(name_of(&call), (None, "late".to_string()), "round {round}");
        assert_eq!(input_of(&call), Some(json!({ "late": true })));
        session.complete(&call, &json!("ok")).await;
        let outcome = live(session.wait(&late.cell_id).await);
        assert_eq!(texts(&outcome), [r#""ok""#], "round {round}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_65th_call_is_serialized_only_after_a_slot_frees() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut session = host.session().await;
    let mut execution = session
        .execute(
            r#"
let serialized = 0;
const held = Array.from({ length: 64 }, (_, i) => tools.hold({ i }));
const last = tools.probe({ toJSON() { serialized++; return { probe: true }; } });
text("before " + serialized);
yield_control();
await last;
text("after " + serialized);
await Promise.all(held);
"#,
        )
        .await;
    let outcome = execution.outcome().await;
    assert_eq!(texts(&outcome), ["before 0"]);
    let held = drain_calls(&mut session, 64).await;
    session.complete(&held[0], &json!(null)).await;
    let probe = session.next_call().await;
    assert_eq!(name_of(&probe), (None, "probe".to_string()));
    assert_eq!(input_of(&probe), Some(json!({ "probe": true })));
    session.complete(&probe, &json!(null)).await;
    for call in &held[1..] {
        session.complete(call, &json!(null)).await;
    }
    let outcome = live(session.wait(&execution.cell_id).await);
    assert_eq!(completed(&outcome), None);
    assert_eq!(texts(&outcome), ["after 1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_tool_inputs_count_against_the_script_heap() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let session = host.session_with_heap_limit(HEAP_LIMIT).await;
    let outcome = session
        .run(
            r#"
const held = Array.from({ length: 64 }, (_, i) => tools.hold({ i }));
const waiting = [];
for (let i = 0; i < 200; i++) waiting.push(tools.big({ rows: new Array(1 << 17).fill(i) }));
text("waiting " + waiting.length);
"#,
        )
        .await;
    assert_eq!(completed(&outcome).as_deref(), Some(HEAP_LIMIT_TEXT));
    assert!(texts(&outcome).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn heap_limit_ends_only_the_script_on_every_allocation_path() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let neighbour = host.session().await;
    let pid = supervisor.only_child();
    let cases = [
        (
            "js heap",
            "const keep = []; for (;;) keep.push(new Array(100000).fill(Math.random()));",
        ),
        (
            "array buffers",
            "const keep = []; for (let i = 0; i < 128; i++) keep.push(new Uint8Array(new ArrayBuffer(8 << 20)).fill(1));",
        ),
        (
            "resizable array buffer",
            "const buffer = new ArrayBuffer(1 << 20, { maxByteLength: 2 ** 30 }); for (let n = 1 << 20; n <= 2 ** 30; n *= 2) { buffer.resize(n); new Uint8Array(buffer).fill(1); }",
        ),
        (
            "builtin copies",
            "const source = new Uint8Array(16 << 20).fill(1); const keep = []; for (let i = 0; i < 64; i++) keep.push(source.toReversed());",
        ),
    ];
    for (name, allocation) in cases {
        let session = host.session_with_heap_limit(HEAP_LIMIT).await;
        let outcome = session
            .run(&format!(
                "try {{ {allocation} text(\"finished\"); }} catch (error) {{ text(\"caught \" + error); }}"
            ))
            .await;
        assert_eq!(
            completed(&outcome).as_deref(),
            Some(HEAP_LIMIT_TEXT),
            "{name}"
        );
        assert!(texts(&outcome).is_empty(), "{name}: {:?}", texts(&outcome));
        let after = session.run(r#"text("same session");"#).await;
        assert_eq!(texts(&after), ["same session"], "{name}");
        let answered = neighbour.run(r#"text("neighbour");"#).await;
        assert_eq!(texts(&answered), ["neighbour"], "{name}");
        assert!(alive(pid), "{name}");
        assert_eq!(supervisor.children(), [pid], "{name}");
        let peak = peak_resident_bytes(pid);
        assert!(
            peak < PEAK_RESIDENT_LIMIT,
            "{name}: the host reached {peak} bytes"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_8_mib_tool_result_arrives_while_another_session_is_answered() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let mut large = host.session().await;
    let mut small = host.session().await;
    let mut big = large
        .execute("const r = await tools.big({}); text(String(r.payload.length));")
        .await;
    let mut quick = small
        .execute("text(JSON.stringify(await tools.small({})));")
        .await;
    let big_call = large.next_call().await;
    let small_call = small.next_call().await;
    let payload = json!({ "payload": "x".repeat(8 << 20) });
    let answer = json!("small");
    tokio::join!(
        large.complete(&big_call, &payload),
        small.complete(&small_call, &answer)
    );
    assert_eq!(texts(&quick.outcome().await), [r#""small""#]);
    assert_eq!(texts(&big.outcome().await), ["8388608"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_and_terminate_report_how_long_a_finished_result_was_buffered() {
    let supervisor = Supervisor::start().await;
    let host = supervisor.tenant(&next_id("tenant")).await;
    let session = host.session().await;
    let buffered = Duration::from_millis(200);
    for terminate in [false, true] {
        let mut execution = session.execute(r#"yield_control(); text("done");"#).await;
        assert!(yielded(&execution.outcome().await));
        tokio::time::sleep(buffered).await;
        let response = if terminate {
            session.terminate(&execution.cell_id).await
        } else {
            session.wait(&execution.cell_id).await
        };
        let nanos: u64 = response
            .metadata()
            .get(RESULT_BUFFERED_FOR_NS_METADATA)
            .expect("buffered time is reported")
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            nanos >= buffered.as_nanos() as u64,
            "terminate {terminate}: {nanos}"
        );
        let outcome = live(response);
        assert_eq!(completed(&outcome), None);
        assert_eq!(texts(&outcome), ["done"]);
    }
    let status = session
        .client
        .clone()
        .wait(proto::WaitRequest {
            session_id: "8d4c7a50-5d0f-4d47-9a4e-3c4a8f1f2b61".to_string(),
            cell_id: "1".to_string(),
            wait_id: "unknown-session".to_string(),
            yield_time_ms: 0,
        })
        .await
        .expect_err("an unknown session is refused");
    assert_eq!(status.code(), tonic::Code::NotFound);
}
