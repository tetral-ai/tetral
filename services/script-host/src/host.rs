use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use codex_code_mode_protocol::grpc::code_mode_host_client::CodeModeHostClient;
use codex_code_mode_protocol::host::MAX_FRAME_BYTES;
use hyper_util::rt::TokioIo;
use tokio::process::Child;
use tonic::transport::Channel;
use tonic::transport::Endpoint;
use tower::service_fn;

pub type HostClient = CodeModeHostClient<Channel>;

pub const LISTEN_ARGS: [&str; 2] = ["--listen", "grpc+stdio://"];

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn connect(child: &mut Child) -> io::Result<HostClient> {
    Ok(client(channel(child).await?))
}

pub fn client(channel: Channel) -> HostClient {
    CodeModeHostClient::new(channel)
        .max_decoding_message_size(MAX_FRAME_BYTES)
        .max_encoding_message_size(MAX_FRAME_BYTES)
}

pub async fn channel(child: &mut Child) -> io::Result<Channel> {
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("the code-mode host was started without a stdin pipe"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("the code-mode host was started without a stdout pipe"))?;
    let pipes = Arc::new(Mutex::new(Some(tokio::io::join(stdout, stdin))));
    Endpoint::from_static("http://code-mode-host")
        .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
        .keep_alive_timeout(KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .connect_with_connector(service_fn(move |_| {
            let pipes = pipes.lock().unwrap_or_else(PoisonError::into_inner).take();
            async move {
                pipes.map(TokioIo::new).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "the code-mode host connection has ended",
                    )
                })
            }
        }))
        .await
        .map_err(io::Error::other)
}
