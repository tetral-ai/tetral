use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

pub async fn all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut waits: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = waits.iter().map(|_| None).collect();
    poll_fn(|context| {
        let mut owed = false;
        for (wait, output) in waits.iter_mut().zip(outputs.iter_mut()) {
            if output.is_some() {
                continue;
            }
            match wait.as_mut().poll(context) {
                Poll::Ready(value) => *output = Some(value),
                Poll::Pending => owed = true,
            }
        }
        if owed { Poll::Pending } else { Poll::Ready(()) }
    })
    .await;
    outputs.into_iter().flatten().collect()
}
