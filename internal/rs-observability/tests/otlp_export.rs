#![cfg(test)]

mod support;

use std::net::SocketAddr;

use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use support::{BUDGET, FAILURE_TABLE, config_from, options, recording};
use tetral_observability::{Traceparent, UndeclaredPolicy, observe, observe_continuing};
use tetral_runtime_testkit::{TestClock, run};
use tokio::sync::{mpsc, oneshot};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

struct Receiver {
    traces: mpsc::UnboundedSender<String>,
}

#[tonic::async_trait]
impl TraceService for Receiver {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        for resource in &request.get_ref().resource_spans {
            for scope in &resource.scope_spans {
                for span in &scope.spans {
                    let trace_id: String = span
                        .trace_id
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    let _ = self.traces.send(trace_id);
                }
            }
        }
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

struct RunningReceiver {
    address: SocketAddr,
    traces: mpsc::UnboundedReceiver<String>,
    stop: oneshot::Sender<()>,
}

fn start_receiver() -> RunningReceiver {
    let incoming =
        TcpIncoming::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("a loopback port binds");
    let address = incoming
        .local_addr()
        .expect("the bound port has an address");
    let (sender, traces) = mpsc::unbounded_channel();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(Server::builder().serve_with_incoming_shutdown(
        TraceServiceServer::new(Receiver { traces: sender }),
        incoming,
        async move {
            let _ = stopped.await;
        },
    ));
    RunningReceiver {
        address,
        traces,
        stop,
    }
}

async fn next_trace(receiver: &mut RunningReceiver) -> Option<String> {
    tokio::time::timeout(BUDGET, receiver.traces.recv())
        .await
        .ok()
        .flatten()
}

#[test]
fn the_endpoint_variable_exports_an_ended_span_to_the_otlp_receiver() {
    run(TestClock::Real, async {
        let mut receiver = start_receiver();
        let endpoint = format!("http://{}", receiver.address);
        let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
        options.config = config_from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
            ("TETRAL_TRACE_SAMPLE_RATIO", "1"),
        ]);
        let (telemetry, _lines) = recording(options);
        let trace_id = {
            let _installed = telemetry.install_scoped();
            let observation = observe("lease.renew", &[]);
            let trace_id = observation.traceparent().map(|parent| parent.trace_id());
            observation.end(None);
            trace_id
        };
        telemetry.shutdown(BUDGET);
        let received = next_trace(&mut receiver).await;
        let _ = receiver.stop.send(());
        assert_eq!((received.is_some(), received), (true, trace_id));
    });
}

#[test]
fn a_sample_ratio_of_zero_exports_only_the_span_with_a_sampled_parent() {
    run(TestClock::Real, async {
        let mut receiver = start_receiver();
        let endpoint = format!("http://{}", receiver.address);
        let mut options = options("failure-test", FAILURE_TABLE, UndeclaredPolicy::Panic);
        options.config = config_from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
            ("TETRAL_TRACE_SAMPLE_RATIO", "0"),
        ]);
        let (telemetry, _lines) = recording(options);
        let parent = Traceparent::parse("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        {
            let _installed = telemetry.install_scoped();
            observe("lease.renew", &[]).end(None);
            observe_continuing("lease.renew", &[], parent).end(None);
        }
        telemetry.shutdown(BUDGET);
        let first = next_trace(&mut receiver).await;
        let more = receiver.traces.try_recv().ok();
        let _ = receiver.stop.send(());
        assert_eq!(
            (first, more),
            (parent.map(|parent| parent.trace_id()), None)
        );
    });
}
