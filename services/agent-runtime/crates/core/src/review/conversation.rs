use std::collections::BTreeSet;
use std::sync::Arc;

use tetral_runtime_kernel::Mark;

use crate::context::ContextEntry;
use crate::ids::RuntimeInputId;
use crate::review::material::Cursors;
use crate::review::messages::row_of;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Conversation {
    pub history: Vec<Arc<ContextEntry>>,
    pub cursors: Cursors,
}

impl Conversation {
    fn holds_any_of(&self, withdrawn: &BTreeSet<RuntimeInputId>) -> bool {
        self.cursors
            .held
            .iter()
            .filter_map(row_of)
            .any(|row| withdrawn.contains(&row))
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

#[derive(Clone, Debug, Default)]
pub enum Seat {
    #[default]
    Absent,
    Idle(Arc<Conversation>),
    Busy {
        last: Option<Arc<Conversation>>,
        cleaned: Mark,
    },
}

impl Seat {
    pub fn take(&mut self, withdrawn: &BTreeSet<RuntimeInputId>, cleaned: &Mark) -> Taken {
        let kept = |held: Option<Arc<Conversation>>| {
            held.filter(|conversation| !conversation.holds_any_of(withdrawn))
        };
        let (free, last) = match std::mem::take(self) {
            Seat::Absent => (true, None),
            Seat::Idle(conversation) => (true, kept(Some(conversation))),
            Seat::Busy { last, cleaned } if cleaned.is_set() => (true, kept(last)),
            Seat::Busy { last, cleaned } => {
                let last = kept(last);
                *self = Seat::Busy {
                    last: last.clone(),
                    cleaned,
                };
                (false, last)
            }
        };
        if free {
            *self = Seat::Busy {
                last: last.clone(),
                cleaned: cleaned.clone(),
            };
        }
        Taken {
            place: if free { Place::Trunk } else { Place::Beside },
            from: last,
        }
    }

    pub fn release(&mut self, completed: Option<Arc<Conversation>>, leaves: Leaves) {
        let Seat::Busy { last, cleaned } = std::mem::take(self) else {
            panic!("a review of the trunk ends only while its conversation is busy");
        };
        let next = completed.or(last);
        *self = match (leaves, next) {
            (Leaves::Work, last) => Seat::Busy { last, cleaned },
            (Leaves::Nothing, Some(conversation)) => Seat::Idle(conversation),
            (Leaves::Nothing, None) => Seat::Absent,
        };
    }
}

#[cfg(test)]
mod tests;
