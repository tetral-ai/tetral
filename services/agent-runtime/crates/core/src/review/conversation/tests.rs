use std::collections::BTreeSet;
use std::sync::Arc;

use tetral_runtime_kernel::Mark;

use super::{Conversation, Leaves, Place, Seat, Taken};
use crate::ids::{InputKey, RuntimeInputId};
use crate::review::list::ListSequence;
use crate::review::material::Cursors;

fn holding(keys: &[&str], reviewed: u64) -> Arc<Conversation> {
    Arc::new(Conversation {
        history: Vec::new(),
        cursors: Cursors {
            given: Vec::new(),
            reviewed: ListSequence(reviewed),
            held: keys.iter().map(|key| InputKey((*key).to_owned())).collect(),
        },
    })
}

fn shown(seat: &Seat) -> (&'static str, Option<Arc<Conversation>>) {
    match seat {
        Seat::Absent => ("absent", None),
        Seat::Idle(conversation) => ("idle", Some(Arc::clone(conversation))),
        Seat::Busy { last, .. } => ("busy", last.clone()),
    }
}

fn none() -> BTreeSet<RuntimeInputId> {
    BTreeSet::new()
}

#[test]
fn a_free_conversation_takes_a_review_on_the_trunk_and_a_busy_one_gives_it_a_place_beside_from_its_last_completed_review()
 {
    let first = holding(&["rin_1:0"], 1);
    let mut seat = Seat::Absent;
    let on_the_trunk = seat.take(&none(), &Mark::default());
    let while_busy = seat.take(&none(), &Mark::default());
    seat.release(Some(Arc::clone(&first)), Leaves::Nothing);
    let idle = shown(&seat);
    let again = seat.take(&none(), &Mark::default());
    let beside = seat.take(&none(), &Mark::default());
    let busy = shown(&seat);
    assert_eq!(
        (on_the_trunk, while_busy, idle, again, beside, busy),
        (
            Taken {
                place: Place::Trunk,
                from: None
            },
            Taken {
                place: Place::Beside,
                from: None
            },
            ("idle", Some(Arc::clone(&first))),
            Taken {
                place: Place::Trunk,
                from: Some(Arc::clone(&first))
            },
            Taken {
                place: Place::Beside,
                from: Some(Arc::clone(&first))
            },
            ("busy", Some(first)),
        )
    );
}

#[test]
fn a_review_that_does_not_complete_moves_nothing_and_one_that_leaves_work_keeps_the_trunk_busy_until_its_cleanup_ends()
 {
    let first = holding(&[], 1);
    let second = holding(&[], 2);
    let mut seat = Seat::Idle(Arc::clone(&first));
    seat.take(&none(), &Mark::default());
    seat.release(None, Leaves::Nothing);
    let after_a_failure = shown(&seat);
    let cleaned = Mark::default();
    seat.take(&none(), &cleaned);
    seat.release(None, Leaves::Work);
    let while_cleaning = seat.take(&none(), &Mark::default());
    cleaned.set();
    let once_cleaned = seat.take(&none(), &Mark::default());
    seat.release(Some(Arc::clone(&second)), Leaves::Nothing);
    assert_eq!(
        (after_a_failure, while_cleaning, once_cleaned, shown(&seat)),
        (
            ("idle", Some(Arc::clone(&first))),
            Taken {
                place: Place::Beside,
                from: Some(Arc::clone(&first))
            },
            Taken {
                place: Place::Trunk,
                from: Some(first)
            },
            ("idle", Some(second)),
        )
    );
}

#[test]
fn a_conversation_that_holds_a_withdrawn_message_is_gone_at_the_next_review_idle_or_busy() {
    let withdrawn: BTreeSet<RuntimeInputId> = [RuntimeInputId("rin_2".to_owned())].into();
    let holds = holding(&["rin_1:0", "rin_2:1"], 1);
    let other = holding(&["rin_1:0", "rin_20:0"], 1);
    let mut idle = Seat::Idle(Arc::clone(&holds));
    let from_idle = idle.take(&withdrawn, &Mark::default());
    let mut busy = Seat::Idle(Arc::clone(&holds));
    busy.take(&none(), &Mark::default());
    let from_busy = busy.take(&withdrawn, &Mark::default());
    let left_busy = shown(&busy);
    let mut kept = Seat::Idle(Arc::clone(&other));
    let from_kept = kept.take(&withdrawn, &Mark::default());
    assert_eq!(
        (from_idle, shown(&idle), from_busy, left_busy, from_kept),
        (
            Taken {
                place: Place::Trunk,
                from: None
            },
            ("busy", None),
            Taken {
                place: Place::Beside,
                from: None
            },
            ("busy", None),
            Taken {
                place: Place::Trunk,
                from: Some(other)
            },
        )
    );
}

#[test]
fn a_review_that_completes_after_a_message_it_carries_was_withdrawn_is_not_what_the_next_review_starts_from()
 {
    let withdrawn: BTreeSet<RuntimeInputId> = [RuntimeInputId("rin_2".to_owned())].into();
    let carried = holding(&["rin_1:0", "rin_2:0"], 1);
    let mut first = Seat::Absent;
    first.take(&none(), &Mark::default());
    first.release(Some(Arc::clone(&carried)), Leaves::Nothing);
    let kept_by_the_first = shown(&first);
    let after_the_first = first.take(&withdrawn, &Mark::default());
    let cleaned = Mark::default();
    let mut leaving_work = Seat::Absent;
    leaving_work.take(&none(), &cleaned);
    leaving_work.release(Some(Arc::clone(&carried)), Leaves::Work);
    let beside_the_cleanup = leaving_work.take(&withdrawn, &Mark::default());
    cleaned.set();
    let after_the_cleanup = leaving_work.take(&withdrawn, &Mark::default());
    assert_eq!(
        (
            kept_by_the_first,
            after_the_first,
            beside_the_cleanup,
            after_the_cleanup,
            shown(&leaving_work),
        ),
        (
            ("idle", Some(carried)),
            Taken {
                place: Place::Trunk,
                from: None
            },
            Taken {
                place: Place::Beside,
                from: None
            },
            Taken {
                place: Place::Trunk,
                from: None
            },
            ("busy", None),
        )
    );
}
