use std::pin::pin;
use std::task::{Context, Waker};

use super::*;
use crate::scope::Scope;

struct Request(QueueSender<u32>);

fn run<F: Future>(future: F) -> F::Output {
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
    {
        Ok(runtime) => runtime.block_on(future),
        Err(_) => panic!("the queue's tests build their runtime"),
    }
}

fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    let mut future = pin!(future);
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn an_ask_whose_request_is_queued_after_its_receiver_ended_ends_gone_at_its_first_look() {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, receiver) = bounded_queue::<Request>(DEFAULT_QUEUE_BOUND);
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        let Ok(permit) = sender.sender.try_reserve() else {
            panic!("an empty queue gives a free place");
        };
        drop(receiver);
        permit.send(Request(reply));
        let asked = poll_once(sender.reply(answer, &signal));
        assert_eq!(asked, Poll::Ready(Err(AskEnd::Gone)));
        scope.close().await;
    });
}

#[test]
fn a_reply_sent_after_the_ask_looked_for_it_and_before_its_receiver_ended_is_returned() {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, receiver) = bounded_queue::<Request>(DEFAULT_QUEUE_BOUND);
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        let Ok(()) = sender.sender.try_send(Request(reply)) else {
            panic!("an empty queue takes the request");
        };
        let mut receiver = Some(receiver);
        let Some(Ok(Request(reply))) = receiver.as_mut().map(|taken| taken.receiver.try_recv())
        else {
            panic!("the receiver takes the request");
        };
        let mut reply = Some(reply);
        let step = move || {
            if let Some(reply) = reply.take() {
                let Ok(()) = reply.sender.try_send(7) else {
                    panic!("the reply queue takes the reply");
                };
                drop(receiver.take());
            }
        };
        let asked = poll_once(sender.reply_with_step(answer, &signal, step));
        assert_eq!(asked, Poll::Ready(Ok(7)));
        scope.close().await;
    });
}

#[test]
fn an_ask_whose_receiver_replies_and_stays_returns_the_reply() {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue::<Request>(DEFAULT_QUEUE_BOUND);
        let responder_signal = signal.clone();
        let responder = scope.spawn(async move {
            let Ok(Some(Request(reply))) = receiver.receive(&responder_signal).await else {
                panic!("the responder takes the ask");
            };
            let sent = reply.send(7, &responder_signal, None).await;
            (sent, receiver)
        });
        let asked = sender.ask(Request, &signal).await;
        let Ok((sent, kept)) = responder.join().await else {
            panic!("the responder runs to its end");
        };
        assert_eq!((sent, asked), (Ok(()), Ok(7)));
        drop(kept);
        scope.close().await;
    });
}

#[test]
fn an_ask_before_a_deadline_is_refused_on_a_full_queue_at_the_deadline_and_ends_unanswered_when_its_receiver_ends_without_answering()
 {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue::<Request>(1);
        let (held, _held_answer) = bounded_queue(REPLY_BOUND);
        let Ok(()) = sender.sender.try_send(Request(held)) else {
            panic!("an empty queue takes the first request");
        };
        let started = crate::clock::now();
        let deadline = started + std::time::Duration::from_millis(250);
        let refused = sender.ask_before(Request, &signal, Some(deadline)).await;
        let waited = crate::clock::now().saturating_duration_since(started);
        let Ok(Some(Request(_))) = receiver.receive(&signal).await else {
            panic!("the receiver takes the queued request");
        };
        let (kept, mut kept_reply) = bounded_queue::<QueueSender<u32>>(1);
        let receiver_signal = signal.clone();
        let ending = scope.spawn(async move {
            let Ok(Some(Request(reply))) = receiver.receive(&receiver_signal).await else {
                panic!("the receiver takes the late request");
            };
            let Ok(()) = kept.sender.try_send(reply) else {
                panic!("the test keeps the unanswered reply's sender");
            };
            drop(receiver);
        });
        let unanswered = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            sender.ask_before(Request, &signal, None),
        )
        .await;
        let _ = ending.join().await;
        let still_held = kept_reply.receiver.try_recv().is_ok();
        assert_eq!(
            (refused, waited, unanswered, still_held),
            (
                Err(SendEnd::DeadlinePassed),
                std::time::Duration::from_millis(250),
                Ok(Err(SendEnd::Unanswered)),
                true
            )
        );
        scope.close().await;
    });
}

#[test]
fn an_ask_before_queued_at_a_receiver_that_departs_ends_closed_and_at_one_that_is_dropped_ends_unanswered()
 {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let mut ends = Vec::new();
        for departs in [true, false] {
            let (sender, receiver) = bounded_queue::<Request>(1);
            let asking = sender.ask_before(Request, &signal, None);
            let ending = async move {
                tokio::task::yield_now().await;
                if departs {
                    receiver.depart();
                } else {
                    drop(receiver);
                }
            };
            let (asked, ()) = tokio::join!(
                tokio::time::timeout(std::time::Duration::from_secs(1), asking),
                ending
            );
            ends.push(asked);
        }
        assert_eq!(
            ends,
            vec![Ok(Err(SendEnd::Closed)), Ok(Err(SendEnd::Unanswered))]
        );
        scope.close().await;
    });
}

#[test]
fn an_ask_before_whose_receiver_replied_and_then_ended_returns_the_reply() {
    run(async {
        let scope = Scope::root();
        let signal = scope.signal();
        let (sender, mut receiver) = bounded_queue::<Request>(1);
        let (kept, mut kept_reply) = bounded_queue::<QueueSender<u32>>(1);
        let receiver_signal = signal.clone();
        let ending = scope.spawn(async move {
            let Ok(Some(Request(reply))) = receiver.receive(&receiver_signal).await else {
                panic!("the receiver takes the request");
            };
            let Ok(()) = reply.sender.try_send(7) else {
                panic!("the reply queue takes the reply");
            };
            drop(receiver);
            let Ok(()) = kept.sender.try_send(reply) else {
                panic!("the test keeps the reply's sender");
            };
        });
        let asked = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            sender.ask_before(Request, &signal, None),
        )
        .await;
        let _ = ending.join().await;
        let still_held = kept_reply.receiver.try_recv().is_ok();
        assert_eq!((asked, still_held), (Ok(Ok(7)), true));
        scope.close().await;
    });
}
