use std::time::Duration;

use protocol::ports::ReportEndpoint;

pub const REPORT_TOTAL: Duration = Duration::from_secs(10);

pub const SCALE_BYTES: usize = 65_536;

pub const STALL_LIMIT: Duration = Duration::from_secs(10);

pub fn scales(endpoint: ReportEndpoint, tool_execution: bool) -> bool {
    match endpoint {
        ReportEndpoint::ToolStatus | ReportEndpoint::DriveSync => tool_execution,
        ReportEndpoint::McpTools => true,
        ReportEndpoint::SessionStatus | ReportEndpoint::ProtocolError => false,
    }
}

pub fn total(
    unit: Duration,
    endpoint: ReportEndpoint,
    bytes: usize,
    tool_execution: bool,
) -> Duration {
    if !scales(endpoint, tool_execution) {
        return unit;
    }
    let steps = bytes.div_ceil(SCALE_BYTES).max(1);
    unit * u32::try_from(steps).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_size_scaled_report_has_ten_seconds_for_each_65_536_bytes_started_and_a_protocol_error_ten_in_all()
     {
        for (bytes, seconds) in [
            (65_536, 10),
            (65_537, 20),
            (131_072, 20),
            (14_680_064, 2_240),
        ] {
            assert_eq!(
                total(REPORT_TOTAL, ReportEndpoint::ToolStatus, bytes, true),
                Duration::from_secs(seconds),
                "{bytes} bytes"
            );
        }
        for bytes in [1, 65_537, 14_680_064] {
            assert_eq!(
                total(REPORT_TOTAL, ReportEndpoint::ProtocolError, bytes, true),
                Duration::from_secs(10),
                "a protocol error of {bytes} bytes"
            );
        }
    }
}
