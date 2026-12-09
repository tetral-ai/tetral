use std::time::Duration;

pub const START: Duration = Duration::from_secs(30);
pub const LISTING: Duration = Duration::from_secs(30);
pub const CURSOR_BYTES: usize = 65_536;
pub const PAGES: usize = 100;
pub const TOOLS: usize = protocol::connection::TOOLS_MAX;
pub const REPORT_BYTES: usize = protocol::connection::TOOL_LIST_MAX_BYTES;
pub const STOP_GRACE: Duration = Duration::from_secs(2);
pub const MESSAGE_BYTES: usize = 14_680_064;
pub const CALL: Duration = Duration::from_secs(300);
pub const MEDIA_BYTES: usize = 10_485_760;
pub const ENVELOPE_BYTES: usize = protocol::tool::limits::HELPER_RESULT_JSON_BYTES;
pub const RESULT_REPORT_BYTES: usize = protocol::tool::limits::MEDIA_TOOL_STATUS_JSON_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub start: Duration,
    pub listing: Duration,
    pub cursor_bytes: usize,
    pub pages: usize,
    pub tools: usize,
    pub report_bytes: usize,
    pub stop_grace: Duration,
    pub message_bytes: usize,
    pub call: Duration,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            start: START,
            listing: LISTING,
            cursor_bytes: CURSOR_BYTES,
            pages: PAGES,
            tools: TOOLS,
            report_bytes: REPORT_BYTES,
            stop_grace: STOP_GRACE,
            message_bytes: MESSAGE_BYTES,
            call: CALL,
        }
    }
}
