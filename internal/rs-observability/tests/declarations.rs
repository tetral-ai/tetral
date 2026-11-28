#![cfg(test)]

use tetral_observability::{DeclarationError, Declarations, ErrorDeclaration, NoCauseSource};

fn table_with_no_cause(source: &str) -> String {
    serde_json::json!({
        "service": "declaration-test",
        "events": {"work.failed": {"level": "ERROR", "log_type": "app", "audience": "operators",
            "fields": {"error.class": "string", "error.code": "string", "error.message_safe": "string"},
            "errors": {"failed": {"class": "defect", "message_safe": "the work failed", "no_cause": source}}}},
        "operations": {}, "metrics": {}, "spans": {}
    })
    .to_string()
}

#[test]
fn every_no_cause_source_parses_and_another_is_refused() {
    let sources = [
        ("command_output", NoCauseSource::CommandOutput),
        ("tool_output", NoCauseSource::ToolOutput),
        ("mcp_server_response", NoCauseSource::McpServerResponse),
        ("model_response", NoCauseSource::ModelResponse),
        ("web_backend_response", NoCauseSource::WebBackendResponse),
        ("remote_git_output", NoCauseSource::RemoteGitOutput),
        ("cli_report", NoCauseSource::CliReport),
        ("panic_message", NoCauseSource::PanicMessage),
    ];
    for (name, source) in sources {
        let table = Declarations::parse(&table_with_no_cause(name)).unwrap();
        assert_eq!(
            (
                table.events["work.failed"].errors["failed"].clone(),
                serde_json::to_value(source).unwrap()
            ),
            (
                ErrorDeclaration {
                    class: "defect".to_owned(),
                    message_safe: "the work failed".to_owned(),
                    cause: false,
                    no_cause: Some(source),
                },
                serde_json::Value::from(name)
            )
        );
    }
    let refused = Declarations::parse(&table_with_no_cause("panic")).unwrap_err();
    assert!(
        matches!(&refused, DeclarationError::Format(error) if error.to_string().starts_with("unknown variant `panic`")),
        "{refused}"
    );
}
