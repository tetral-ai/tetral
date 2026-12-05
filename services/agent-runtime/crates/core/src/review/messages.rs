use std::collections::BTreeSet;
use std::sync::Arc;

use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, QueueReceiver, QueueSender, Spawner, StopSignal, Stopped, bounded_queue,
};

use crate::ids::{ByteCount, InputKey, InputOrder, RuntimeInputId};
use crate::thread::inputs::UserMessage;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRow {
    pub input: RuntimeInputId,
    pub order: InputOrder,
    pub stored: ByteCount,
    pub items: Vec<(InputKey, UserMessage)>,
}

impl MessageRow {
    pub fn of(
        input: RuntimeInputId,
        order: InputOrder,
        stored: ByteCount,
        messages: Vec<UserMessage>,
    ) -> MessageRow {
        let items = messages
            .into_iter()
            .enumerate()
            .map(|(position, message)| (InputKey(format!("{}:{position}", input.0)), message))
            .collect();
        MessageRow {
            input,
            order,
            stored,
            items,
        }
    }
}

pub fn row_of(key: &InputKey) -> Option<RuntimeInputId> {
    let (input, position) = key.0.rsplit_once(':')?;
    let is_a_position = !position.is_empty() && position.bytes().all(|byte| byte.is_ascii_digit());
    is_a_position.then(|| RuntimeInputId(input.to_owned()))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EarlierMessages {
    #[default]
    AllListed,
    SomeNotListed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoadedMessages {
    pub rows: Vec<MessageRow>,
    pub earlier: EarlierMessages,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Withdrawal {
    Settled,
    OwesARead,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct LoadCount(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct LoadMark(pub u64);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageView {
    pub rows: Vec<MessageRow>,
    pub earlier: EarlierMessages,
    pub withdrawn: BTreeSet<RuntimeInputId>,
    pub loads: LoadCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Listed {
    row: MessageRow,
    since: LoadMark,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageList {
    listed: Vec<Listed>,
    earlier: EarlierMessages,
    withdrawn: BTreeSet<RuntimeInputId>,
    delivered: LoadMark,
    loaded_at: LoadMark,
    loads: LoadCount,
}

impl MessageList {
    pub fn view(&self) -> MessageView {
        MessageView {
            rows: self.listed.iter().map(|held| held.row.clone()).collect(),
            earlier: self.earlier,
            withdrawn: self.withdrawn.clone(),
            loads: self.loads,
        }
    }

    pub fn mark(&self) -> LoadMark {
        self.delivered
    }

    pub fn deliver(&mut self, row: MessageRow, budget: ByteCount) {
        if self.withdrawn.contains(&row.input)
            || self.listed.iter().any(|held| held.row.input == row.input)
        {
            return;
        }
        self.delivered = LoadMark(self.delivered.0 + 1);
        let place = self
            .listed
            .partition_point(|held| held.row.order <= row.order);
        let since = self.delivered;
        self.listed.insert(place, Listed { row, since });
        self.keep_within(budget);
    }

    pub fn withdraw(&mut self, cancelled: Vec<RuntimeInputId>) -> Withdrawal {
        if cancelled.is_empty() {
            return Withdrawal::Settled;
        }
        self.listed
            .retain(|held| !cancelled.contains(&held.row.input));
        self.withdrawn.extend(cancelled);
        match self.earlier {
            EarlierMessages::AllListed => Withdrawal::Settled,
            EarlierMessages::SomeNotListed => Withdrawal::OwesARead,
        }
    }

    pub fn load(&mut self, loaded: LoadedMessages, mark: LoadMark, budget: ByteCount) {
        if mark < self.loaded_at {
            return;
        }
        self.loaded_at = mark;
        self.loads = LoadCount(self.loads.0 + 1);
        let delivered_since = std::mem::take(&mut self.listed)
            .into_iter()
            .filter(|held| held.since > mark)
            .filter(|held| loaded.rows.iter().all(|row| row.input != held.row.input))
            .collect::<Vec<_>>();
        let mut listed: Vec<Listed> = loaded
            .rows
            .into_iter()
            .filter(|row| !self.withdrawn.contains(&row.input))
            .map(|row| Listed { row, since: mark })
            .chain(delivered_since)
            .collect();
        listed.sort_by_key(|held| held.row.order);
        self.listed = listed;
        self.earlier = loaded.earlier;
        self.keep_within(budget);
    }

    fn keep_within(&mut self, budget: ByteCount) {
        let mut total = 0_u64;
        let mut kept = 0_usize;
        for held in self.listed.iter().rev() {
            if kept > 0 && total.saturating_add(held.row.stored.0) > budget.0 {
                break;
            }
            total = total.saturating_add(held.row.stored.0);
            kept += 1;
        }
        let dropped = self.listed.len() - kept;
        if dropped > 0 {
            self.listed.drain(..dropped);
            self.earlier = EarlierMessages::SomeNotListed;
        }
    }
}

enum Told {
    Delivered(MessageRow),
    Withdrawn(Vec<RuntimeInputId>, QueueSender<Withdrawal>),
    Marked(QueueSender<LoadMark>),
    Loaded(LoadedMessages, LoadMark),
    Read(QueueSender<Arc<MessageView>>),
}

#[derive(Clone)]
pub struct DeveloperMessages {
    keeper: QueueSender<Told>,
}

impl DeveloperMessages {
    pub fn kept_in(owner: &Spawner, budget: ByteCount) -> DeveloperMessages {
        let (keeper, told) = bounded_queue(DEFAULT_QUEUE_BOUND);
        drop(owner.spawn(keep(told, budget, owner.signal())));
        DeveloperMessages { keeper }
    }

    pub async fn delivered(&self, row: MessageRow, signal: &StopSignal) {
        drop(self.keeper.send(Told::Delivered(row), signal, None).await);
    }

    pub async fn withdrawn(
        &self,
        cancelled: Vec<RuntimeInputId>,
        signal: &StopSignal,
    ) -> Result<Withdrawal, Stopped> {
        self.keeper
            .ask(|reply| Told::Withdrawn(cancelled, reply), signal)
            .await
            .map_err(|_| Stopped)
    }

    pub async fn mark(&self, signal: &StopSignal) -> Result<LoadMark, Stopped> {
        self.keeper
            .ask(Told::Marked, signal)
            .await
            .map_err(|_| Stopped)
    }

    pub async fn loaded(&self, loaded: LoadedMessages, mark: LoadMark, signal: &StopSignal) {
        drop(
            self.keeper
                .send(Told::Loaded(loaded, mark), signal, None)
                .await,
        );
    }

    pub async fn read(&self, signal: &StopSignal) -> Result<Arc<MessageView>, Stopped> {
        self.keeper
            .ask(Told::Read, signal)
            .await
            .map_err(|_| Stopped)
    }
}

async fn keep(mut told: QueueReceiver<Told>, budget: ByteCount, signal: StopSignal) {
    let mut list = MessageList::default();
    let mut view: Option<Arc<MessageView>> = None;
    while let Ok(Some(told)) = told.receive(&signal).await {
        match told {
            Told::Delivered(row) => {
                list.deliver(row, budget);
                view = None;
            }
            Told::Withdrawn(cancelled, reply) => {
                let withdrawal = list.withdraw(cancelled);
                view = None;
                let _ = reply.send(withdrawal, &signal, None).await;
            }
            Told::Marked(reply) => {
                let _ = reply.send(list.mark(), &signal, None).await;
            }
            Told::Loaded(loaded, mark) => {
                list.load(loaded, mark, budget);
                view = None;
            }
            Told::Read(reply) => {
                let read = view.get_or_insert_with(|| Arc::new(list.view()));
                drop(reply.send(Arc::clone(read), &signal, None).await);
            }
        }
    }
}

#[cfg(test)]
mod tests;
