use std::net::Ipv4Addr;

use tetral_runtime_kernel::{Scope, all};
use tokio::net::{TcpListener, TcpStream};

use super::{Generation, Peer, PeerChannel, Wanted};

#[test]
fn one_dial_replaces_a_refused_connection_for_every_caller_and_a_late_refusal_keeps_the_newer_one()
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a test runtime is built from fixed settings");
    runtime.block_on(async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the test peer binds a local port");
        let address = listener
            .local_addr()
            .expect("the test peer's port is known")
            .to_string();
        let scope = Scope::root();
        let channel = PeerChannel::open(&scope.spawner(), Peer::AgentController, &address)
            .expect("the test address is a target");
        let held = async |wanted| {
            channel
                .connection(wanted)
                .await
                .expect("the test peer accepts connections")
        };
        let refused = Wanted::After(Generation(1));
        let first = held(Wanted::Any).await;
        let again = held(Wanted::Any).await;
        let replaced = all((0..3).map(|_| held(refused)).collect()).await;
        let mut late = held(refused).await;
        let mut accepted: Vec<TcpStream> = Vec::new();
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.expect("a dial arrives");
            accepted.push(stream);
        }
        drop(accepted);
        while late.sender.ready().await.is_ok() {
            tokio::task::yield_now().await;
        }
        let reconnected = held(Wanted::Any).await;
        let replaced: Vec<u64> = replaced.iter().map(|held| held.generation.0).collect();
        assert_eq!(
            (
                [first.generation.0, again.generation.0],
                replaced,
                late.generation.0,
                reconnected.generation.0,
            ),
            ([1, 1], vec![2, 2, 2], 2, 3)
        );
    });
}
