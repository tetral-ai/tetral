use std::sync::Arc;

use tetral_runtime_kernel::{Mark, QueueReceiver};

use crate::compaction::estimate::EstimateBase;
use crate::context::ContextEntry;
use crate::ids::{ContextSequence, ModelRequestId, TokenCount};
use crate::ports::turn_port::Usage;
use crate::review::material::Cursors;
use crate::review::messages::{MessageView, UnknownInterrupts, row_of};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Conversation {
    pub history: Vec<Arc<ContextEntry>>,
    pub cursors: Cursors,
    pub unknown_interrupts: UnknownInterrupts,
    pub answered: Option<Answered>,
    pub rejected: Option<TokenCount>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answered {
    pub usage: Usage,
    pub request: ModelRequestId,
    pub through: ContextSequence,
}

impl Answered {
    pub fn base(&self) -> EstimateBase<'_> {
        EstimateBase {
            usage: &self.usage,
            request: &self.request,
            through: self.through,
        }
    }
}

impl Conversation {
    fn holds_only_what_is_listed_in(&self, listed: &MessageView) -> bool {
        self.unknown_interrupts == listed.unknown_interrupts
            && !self
                .cursors
                .held
                .iter()
                .filter_map(row_of)
                .any(|row| listed.withdrawn.contains(&row))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Trunk,
    Beside,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leaves {
    Nothing,
    Work,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taken {
    pub place: Place,
    pub from: Option<Arc<Conversation>>,
}

#[derive(Default)]
pub enum Seat {
    #[default]
    Absent,
    Idle(Arc<Conversation>),
    Busy {
        last: Option<Arc<Conversation>>,
        cleaned: Mark,
        handed: QueueReceiver<Arc<Conversation>>,
    },
}

impl Seat {
    pub fn take(
        &mut self,
        listed: &MessageView,
        cleaned: &Mark,
        handed: QueueReceiver<Arc<Conversation>>,
    ) -> Taken {
        let kept = |held: Option<Arc<Conversation>>| {
            held.filter(|conversation| conversation.holds_only_what_is_listed_in(listed))
        };
        let (free, last) = match std::mem::take(self) {
            Seat::Absent => (true, None),
            Seat::Idle(conversation) => (true, kept(Some(conversation))),
            Seat::Busy {
                last,
                cleaned,
                mut handed,
            } if cleaned.is_set() => (true, kept(handed.try_receive().or(last))),
            Seat::Busy {
                last,
                cleaned,
                handed,
            } => {
                let last = kept(last);
                *self = Seat::Busy {
                    last: last.clone(),
                    cleaned,
                    handed,
                };
                (false, last)
            }
        };
        if free {
            *self = Seat::Busy {
                last: last.clone(),
                cleaned: cleaned.clone(),
                handed,
            };
        }
        Taken {
            place: if free { Place::Trunk } else { Place::Beside },
            from: last,
        }
    }

    pub fn release(&mut self, completed: Option<Arc<Conversation>>, leaves: Leaves) {
        let Seat::Busy {
            last,
            cleaned,
            handed,
        } = std::mem::take(self)
        else {
            panic!("a review of the trunk ends only while its conversation is busy");
        };
        let next = completed.or(last);
        *self = match (leaves, next) {
            (Leaves::Work, last) => Seat::Busy {
                last,
                cleaned,
                handed,
            },
            (Leaves::Nothing, Some(conversation)) => Seat::Idle(conversation),
            (Leaves::Nothing, None) => Seat::Absent,
        };
    }
}

#[cfg(test)]
mod tests;
