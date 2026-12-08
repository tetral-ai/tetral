use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::clock::{Instant, within};
use crate::stop::{StopSignal, Stopped, race};

pub const DEFAULT_QUEUE_BOUND: usize = 64;

const REPLY_BOUND: usize = 1;

pub struct QueueSender<T> {
    sender: mpsc::Sender<T>,
    departed: CancellationToken,
}

pub struct QueueReceiver<T> {
    receiver: mpsc::Receiver<T>,
    departed: CancellationToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AskEnd {
    Gone,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendEnd {
    DeadlinePassed,
    Stopped,
    Closed,
    Unanswered,
}

#[derive(Clone)]
pub struct Slots {
    places: Arc<Semaphore>,
}

pub struct Slot {
    _place: OwnedSemaphorePermit,
}

pub fn slots(count: usize) -> Slots {
    Slots {
        places: Arc::new(Semaphore::new(count)),
    }
}

impl<T> Clone for QueueSender<T> {
    fn clone(&self) -> QueueSender<T> {
        QueueSender {
            sender: self.sender.clone(),
            departed: self.departed.clone(),
        }
    }
}

pub fn bounded_queue<T>(bound: usize) -> (QueueSender<T>, QueueReceiver<T>) {
    let (sender, receiver) = mpsc::channel(bound);
    let departed = CancellationToken::new();
    (
        QueueSender {
            sender,
            departed: departed.clone(),
        },
        QueueReceiver { receiver, departed },
    )
}

impl<T> QueueSender<T> {
    pub async fn send(
        &self,
        message: T,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<(), (SendEnd, T)> {
        let reserve = async {
            match deadline {
                Some(deadline) => within(deadline, self.sender.reserve())
                    .await
                    .map_err(|_| SendEnd::DeadlinePassed)?
                    .map_err(|_| SendEnd::Closed),
                None => self.sender.reserve().await.map_err(|_| SendEnd::Closed),
            }
        };
        match race(signal, reserve).await {
            Ok(Ok(permit)) => {
                permit.send(message);
                Ok(())
            }
            Ok(Err(end)) => Err((end, message)),
            Err(Stopped) => Err((SendEnd::Stopped, message)),
        }
    }
}

impl<T> QueueSender<T> {
    pub async fn ask<R>(
        &self,
        request: impl FnOnce(QueueSender<R>) -> T,
        signal: &StopSignal,
    ) -> Result<R, AskEnd> {
        match self.ask_before(request, signal, None).await {
            Ok(reply) => Ok(reply),
            Err(SendEnd::Stopped) => Err(AskEnd::Stopped),
            Err(SendEnd::Closed | SendEnd::DeadlinePassed | SendEnd::Unanswered) => {
                Err(AskEnd::Gone)
            }
        }
    }

    pub async fn ask_before<R>(
        &self,
        request: impl FnOnce(QueueSender<R>) -> T,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<R, SendEnd> {
        let (reply, answer) = bounded_queue(REPLY_BOUND);
        match self.send(request(reply), signal, deadline).await {
            Ok(()) => match self.reply(answer, signal).await {
                Ok(reply) => Ok(reply),
                Err(AskEnd::Gone) if self.departed.is_cancelled() => Err(SendEnd::Closed),
                Err(AskEnd::Gone) => Err(SendEnd::Unanswered),
                Err(AskEnd::Stopped) => Err(SendEnd::Stopped),
            },
            Err((end, _)) => Err(end),
        }
    }

    pub async fn ask_in_slot<R>(
        &self,
        slots: &Slots,
        request: impl FnOnce(QueueSender<R>, Slot) -> T,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<R, SendEnd> {
        let place = async {
            let acquired = Arc::clone(&slots.places).acquire_owned();
            match deadline {
                Some(deadline) => within(deadline, acquired)
                    .await
                    .map_err(|_| SendEnd::DeadlinePassed)?
                    .map_err(|_| SendEnd::Closed),
                None => acquired.await.map_err(|_| SendEnd::Closed),
            }
        };
        let slot = match race(signal, place).await {
            Ok(Ok(place)) => Slot { _place: place },
            Ok(Err(end)) => return Err(end),
            Err(Stopped) => return Err(SendEnd::Stopped),
        };
        self.ask_before(|reply| request(reply, slot), signal, deadline)
            .await
    }

    async fn reply<R>(&self, answer: QueueReceiver<R>, signal: &StopSignal) -> Result<R, AskEnd> {
        self.reply_with_step(answer, signal, || {}).await
    }

    async fn reply_with_step<R>(
        &self,
        mut answer: QueueReceiver<R>,
        signal: &StopSignal,
        mut between_the_reply_and_the_end: impl FnMut(),
    ) -> Result<R, AskEnd> {
        let wait = async {
            let mut gone = pin!(self.sender.closed());
            poll_fn(|context| {
                if let Poll::Ready(reply) = answer.receiver.poll_recv(context) {
                    return Poll::Ready(reply);
                }
                between_the_reply_and_the_end();
                match gone.as_mut().poll(context) {
                    Poll::Ready(()) => Poll::Ready(answer.receiver.try_recv().ok()),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
        };
        match race(signal, wait).await {
            Ok(Some(reply)) => Ok(reply),
            Ok(None) => Err(AskEnd::Gone),
            Err(Stopped) => Err(AskEnd::Stopped),
        }
    }
}

impl<T> QueueReceiver<T> {
    pub async fn receive(&mut self, signal: &StopSignal) -> Result<Option<T>, Stopped> {
        race(signal, self.receiver.recv()).await
    }

    pub fn try_receive(&mut self) -> Option<T> {
        self.receiver.try_recv().ok()
    }

    pub fn depart(self) {
        self.departed.cancel();
    }
}

#[cfg(test)]
mod tests;
