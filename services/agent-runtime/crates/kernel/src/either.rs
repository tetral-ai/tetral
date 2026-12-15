use std::future::Future;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either<A, B> {
    First(A),
    Second(B),
}

pub async fn either<A: Future, B: Future>(first: A, second: B) -> Either<A::Output, B::Output> {
    tokio::select! {
        biased;
        output = first => Either::First(output),
        output = second => Either::Second(output),
    }
}
