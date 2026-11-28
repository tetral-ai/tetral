use tokio::sync::mpsc;

use crate::clock::{Instant, now};
use crate::stop::{StopSignal, Stopped, race};

pub const DEFAULT_QUEUE_BOUND: usize = 64;

pub struct QueueSender<T> {
    sender: mpsc::Sender<T>,
}

pub struct QueueReceiver<T> {
    receiver: mpsc::Receiver<T>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendEnd {
    DeadlinePassed,
    Stopped,
    Closed,
}

impl<T> Clone for QueueSender<T> {
    fn clone(&self) -> QueueSender<T> {
        QueueSender {
            sender: self.sender.clone(),
        }
    }
}

pub fn bounded_queue<T>(bound: usize) -> (QueueSender<T>, QueueReceiver<T>) {
    let (sender, receiver) = mpsc::channel(bound);
    (QueueSender { sender }, QueueReceiver { receiver })
}

impl<T> QueueSender<T> {
    pub async fn send(
        &self,
        message: T,
        signal: &StopSignal,
        deadline: Option<Instant>,
    ) -> Result<(), (SendEnd, T)> {
        if deadline.is_some_and(|deadline| now() >= deadline) {
            return Err((SendEnd::DeadlinePassed, message));
        }
        let reserve = async {
            match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, self.sender.reserve())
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

impl<T> QueueReceiver<T> {
    pub async fn receive(&mut self, signal: &StopSignal) -> Result<Option<T>, Stopped> {
        race(signal, self.receiver.recv()).await
    }
}
