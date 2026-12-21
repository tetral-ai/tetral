use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Mark, QueueReceiver, QueueSender, Spawner, StopSignal, Stopped,
    bounded_queue,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreemptionStanding {
    Allowed,
    Blocked,
}

#[derive(Clone, Debug)]
pub struct UserSteerWatch {
    arrived: Mark,
}

impl UserSteerWatch {
    pub fn is_steered(&self) -> bool {
        self.arrived.is_set()
    }

    pub async fn steered(&self) {
        self.arrived.wait().await;
    }
}

enum Told {
    Watched(QueueSender<UserSteerWatch>),
    Stands(PreemptionStanding),
}

#[derive(Clone)]
pub struct UserSteers {
    keeper: QueueSender<Told>,
}

impl UserSteers {
    pub fn kept_in(owner: &Spawner) -> UserSteers {
        let (keeper, told) = bounded_queue(DEFAULT_QUEUE_BOUND);
        drop(owner.spawn(keep(told, owner.signal())));
        UserSteers { keeper }
    }

    pub async fn watch(&self, signal: &StopSignal) -> Result<UserSteerWatch, Stopped> {
        self.keeper
            .ask(Told::Watched, signal)
            .await
            .map_err(|_| Stopped)
    }

    pub async fn stands(&self, standing: PreemptionStanding, signal: &StopSignal) {
        drop(self.keeper.send(Told::Stands(standing), signal, None).await);
    }
}

async fn keep(mut told: QueueReceiver<Told>, signal: StopSignal) {
    let mut arrived = Mark::default();
    while let Ok(Some(told)) = told.receive(&signal).await {
        match told {
            Told::Watched(reply) => {
                let watch = UserSteerWatch {
                    arrived: arrived.clone(),
                };
                drop(reply.send(watch, &signal, None).await);
            }
            Told::Stands(PreemptionStanding::Allowed) => arrived.set(),
            Told::Stands(PreemptionStanding::Blocked) => {
                if arrived.is_set() {
                    arrived = Mark::default();
                }
            }
        }
    }
}
