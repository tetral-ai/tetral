use protocol::id::Id;
use protocol::report::Report;
use protocol::tool::{ExecResult, StreamSnapshot, ToolResult, limits};

fn json_len(value: &impl serde::Serialize) -> usize {
    protocol::encode(value).len()
}

pub trait StreamOutput {
    fn snapshot(&self, visible_bytes: usize, visible_lines: usize) -> StreamSnapshot;
}

pub struct Rendering<'a> {
    pub stdout: &'a dyn StreamOutput,
    pub stderr: &'a dyn StreamOutput,
    pub visible_bytes: usize,
    pub visible_lines: usize,
}

pub fn fit(report: &mut Report, connection_id: &Id, rendering: &Rendering<'_>) {
    let mut visible_bytes = rendering.visible_bytes;
    loop {
        let report_len = report.encoded_len(connection_id);
        let Some(envelope) = report.envelope_mut() else {
            return;
        };
        if json_len(envelope) <= limits::HELPER_RESULT_JSON_BYTES
            && report_len <= limits::ORDINARY_TOOL_STATUS_JSON_BYTES
        {
            return;
        }
        let ToolResult::Exec(result) = &mut envelope.result else {
            return;
        };
        if visible_bytes == 0 {
            return;
        }
        visible_bytes /= 2;
        render(result, rendering, visible_bytes);
        envelope.truncated = true;
    }
}

fn render(result: &mut ExecResult, rendering: &Rendering<'_>, visible_bytes: usize) {
    result.stdout = rendering
        .stdout
        .snapshot(visible_bytes, rendering.visible_lines);
    result.stderr = rendering
        .stderr
        .snapshot(visible_bytes, rendering.visible_lines);
}
