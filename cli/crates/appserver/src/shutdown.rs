use std::time::Duration;

use connection::Connection;
use mcp::McpManager;

use crate::lifecycle::{Lifecycle, Listener};
use crate::startup::SocketOwnership;

pub const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(5);

pub(crate) struct Sequence {
    pub deadline: Duration,
    pub ownership: SocketOwnership,
    pub connection: Connection,
    pub mcp: McpManager,
    pub listener: Option<Listener>,
}

pub(crate) async fn run(sequence: Sequence, lifecycle: Lifecycle) {
    tokio::select! {
        _ = async { tokio::join!(sequence.connection.stop(), sequence.mcp.shutdown()) } => {}
        () = state::seams::sleep_until_counted(sequence.deadline, "shutdown.checked") => {}
    }

    if let Some(mut listener) = sequence.listener {
        let _ = listener.stop.send(());
        state::seams::count("shutdown.waiting");
        tokio::select! {
            _ = &mut listener.served => {}
            () = state::seams::sleep_until_counted(sequence.deadline, "shutdown.checked") => {
                listener.served.abort();
                let _ = listener.served.await;
            }
        }
    }
    drop(sequence.ownership);
    lifecycle.finished(sequence.deadline);
}
