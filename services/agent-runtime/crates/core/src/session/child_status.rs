use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Mark, QueueReceiver, QueueSender, Spawner, StopSignal, Stopped,
    bounded_queue,
};

use crate::ids::ChildStatusGeneration;

#[derive(Clone, Debug)]
pub struct ChildStatusWatch {
    pub generation: ChildStatusGeneration,
    passed: Mark,
}

impl ChildStatusWatch {
    pub async fn passed(&self) {
        self.passed.wait().await;
    }
}

enum Told {
    Watched(QueueSender<ChildStatusWatch>),
    Changed,
}

#[derive(Clone)]
pub struct ChildStatuses {
    keeper: QueueSender<Told>,
}

impl ChildStatuses {
    pub fn kept_in(owner: &Spawner) -> ChildStatuses {
        let (keeper, told) = bounded_queue(DEFAULT_QUEUE_BOUND);
        drop(owner.spawn(keep(told, owner.signal())));
        ChildStatuses { keeper }
    }

    pub async fn watch(&self, signal: &StopSignal) -> Result<ChildStatusWatch, Stopped> {
        self.keeper
            .ask(Told::Watched, signal)
            .await
            .map_err(|_| Stopped)
    }

    pub async fn changed(&self, signal: &StopSignal) {
        drop(self.keeper.send(Told::Changed, signal, None).await);
    }
}

async fn keep(mut told: QueueReceiver<Told>, signal: StopSignal) {
    let mut generation = ChildStatusGeneration(0);
    let mut passed = Mark::default();
    while let Ok(Some(told)) = told.receive(&signal).await {
        match told {
            Told::Watched(reply) => {
                let watch = ChildStatusWatch {
                    generation,
                    passed: passed.clone(),
                };
                drop(reply.send(watch, &signal, None).await);
            }
            Told::Changed => {
                generation = ChildStatusGeneration(generation.0 + 1);
                std::mem::take(&mut passed).set();
            }
        }
    }
}
