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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnknownInterrupts(pub u64);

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
    pub unknown_interrupts: UnknownInterrupts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listing {
    Current(Arc<MessageView>),
    OwesARead(LoadMark),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Listed {
    row: MessageRow,
    since: LoadMark,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageList {
    listed: Vec<Listed>,
    not_listed_below: Option<InputOrder>,
    withdrawn: BTreeSet<RuntimeInputId>,
    told: LoadMark,
    loads: LoadCount,
    owes_a_read_since: Option<LoadMark>,
    unknown_interrupts: UnknownInterrupts,
}

impl Default for MessageList {
    fn default() -> MessageList {
        MessageList {
            listed: Vec::new(),
            not_listed_below: None,
            withdrawn: BTreeSet::new(),
            told: LoadMark::default(),
            loads: LoadCount::default(),
            owes_a_read_since: Some(LoadMark::default()),
            unknown_interrupts: UnknownInterrupts::default(),
        }
    }
}

impl MessageList {
    pub fn view(&self) -> MessageView {
        MessageView {
            rows: self.listed.iter().map(|held| held.row.clone()).collect(),
            earlier: match self.not_listed_below {
                Some(_) => EarlierMessages::SomeNotListed,
                None => EarlierMessages::AllListed,
            },
            withdrawn: self.withdrawn.clone(),
            loads: self.loads,
            unknown_interrupts: self.unknown_interrupts,
        }
    }

    pub fn mark(&self) -> LoadMark {
        self.told
    }

    pub fn owes_a_read(&self) -> Option<LoadMark> {
        self.owes_a_read_since.map(|_| self.told)
    }

    fn owe_a_read(&mut self) {
        self.told = LoadMark(self.told.0 + 1);
        self.owes_a_read_since = Some(self.told);
    }

    pub fn deliver(&mut self, row: MessageRow, budget: ByteCount) {
        if self.withdrawn.contains(&row.input)
            || self.listed.iter().any(|held| held.row.input == row.input)
            || self.not_listed_below.is_some_and(|cut| row.order < cut)
        {
            return;
        }
        self.told = LoadMark(self.told.0 + 1);
        let place = self
            .listed
            .partition_point(|held| held.row.order <= row.order);
        let since = self.told;
        self.listed.insert(place, Listed { row, since });
        let dropped = self.keep_within(budget);
        let owed_before_a_dropped_row = self
            .owes_a_read_since
            .is_some_and(|owed| dropped.iter().any(|since| *since > owed));
        if owed_before_a_dropped_row {
            self.owes_a_read_since = Some(self.told);
        }
    }

    pub fn withdraw(&mut self, cancelled: Vec<RuntimeInputId>) {
        if cancelled.is_empty() {
            return;
        }
        self.listed
            .retain(|held| !cancelled.contains(&held.row.input));
        self.withdrawn.extend(cancelled);
        if self.not_listed_below.is_some() || self.owes_a_read_since.is_some() {
            self.owe_a_read();
        }
    }

    pub fn interrupt_unknown(&mut self) {
        self.unknown_interrupts = UnknownInterrupts(self.unknown_interrupts.0 + 1);
        self.owe_a_read();
    }

    pub fn load(&mut self, loaded: LoadedMessages, mark: LoadMark, budget: ByteCount) {
        if self.owes_a_read_since.is_none_or(|owed| mark < owed) {
            return;
        }
        self.owes_a_read_since = None;
        self.loads = LoadCount(self.loads.0 + 1);
        let begins = loaded.rows.iter().map(|row| row.order).min();
        let mut listed: Vec<Listed> = std::mem::take(&mut self.listed)
            .into_iter()
            .filter(|held| held.since > mark)
            .filter(|held| begins.is_none_or(|begins| held.row.order > begins))
            .collect();
        let cut_with_a_withdrawn_row = loaded.earlier == EarlierMessages::SomeNotListed
            && loaded
                .rows
                .iter()
                .any(|row| self.withdrawn.contains(&row.input));
        for row in loaded.rows {
            let known = self.withdrawn.contains(&row.input)
                || listed.iter().any(|held| held.row.input == row.input);
            if !known {
                listed.push(Listed { row, since: mark });
            }
        }
        listed.sort_by_key(|held| held.row.order);
        self.listed = listed;
        self.not_listed_below = match loaded.earlier {
            EarlierMessages::AllListed => None,
            EarlierMessages::SomeNotListed => begins.or(self.not_listed_below),
        };
        self.keep_within(budget);
        if cut_with_a_withdrawn_row {
            self.owe_a_read();
        }
    }

    fn keep_within(&mut self, budget: ByteCount) -> Vec<LoadMark> {
        let mut total = 0_u64;
        let mut kept = 0_usize;
        for held in self.listed.iter().rev() {
            if kept > 0 && total.saturating_add(held.row.stored.0) > budget.0 {
                break;
            }
            total = total.saturating_add(held.row.stored.0);
            kept += 1;
        }
        let dropped: Vec<LoadMark> = self
            .listed
            .drain(..self.listed.len() - kept)
            .map(|held| held.since)
            .collect();
        if !dropped.is_empty() {
            self.not_listed_below = self.listed.first().map(|held| held.row.order);
        }
        dropped
    }
}

enum Told {
    Delivered(MessageRow),
    Withdrawn(Vec<RuntimeInputId>),
    InterruptUnknown,
    Marked(QueueSender<LoadMark>),
    Loaded(LoadedMessages, LoadMark),
    Read(QueueSender<Listing>),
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

    pub async fn withdrawn(&self, cancelled: Vec<RuntimeInputId>, signal: &StopSignal) {
        drop(
            self.keeper
                .send(Told::Withdrawn(cancelled), signal, None)
                .await,
        );
    }

    pub async fn interrupt_unknown(&self, signal: &StopSignal) {
        drop(self.keeper.send(Told::InterruptUnknown, signal, None).await);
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

    pub async fn read(&self, signal: &StopSignal) -> Result<Listing, Stopped> {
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
            Told::Withdrawn(cancelled) => {
                list.withdraw(cancelled);
                view = None;
            }
            Told::InterruptUnknown => {
                list.interrupt_unknown();
                view = None;
            }
            Told::Marked(reply) => {
                let _ = reply.send(list.mark(), &signal, None).await;
            }
            Told::Loaded(loaded, mark) => {
                list.load(loaded, mark, budget);
                view = None;
            }
            Told::Read(reply) => {
                let listing = match list.owes_a_read() {
                    Some(mark) => Listing::OwesARead(mark),
                    None => {
                        let read = view.get_or_insert_with(|| Arc::new(list.view()));
                        Listing::Current(Arc::clone(read))
                    }
                };
                drop(reply.send(listing, &signal, None).await);
            }
        }
    }
}

#[cfg(test)]
mod tests;
