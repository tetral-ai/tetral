use std::sync::Arc;

use tetral_runtime_kernel::{Mark, QueueReceiver, bounded_queue};

use super::{Conversation, Leaves, Place, Seat, Taken};
use crate::ids::{InputKey, RuntimeInputId};
use crate::review::list::ListSequence;
use crate::review::material::Cursors;
use crate::review::messages::{MessageView, UnknownInterrupts};

fn unhanded() -> QueueReceiver<Arc<Conversation>> {
    bounded_queue(1).1
}

fn holding(keys: &[&str], reviewed: u64) -> Arc<Conversation> {
    Arc::new(Conversation {
        history: Vec::new(),
        cursors: Cursors {
            given: Vec::new(),
            reviewed: ListSequence(reviewed),
            held: keys.iter().map(|key| InputKey((*key).to_owned())).collect(),
        },
        unknown_interrupts: UnknownInterrupts(0),
        answered: None,
        rejected: None,
    })
}

fn listed_after(withdrawn: &[&str], unknown_interrupts: u64) -> MessageView {
    MessageView {
        withdrawn: withdrawn
            .iter()
            .map(|input| RuntimeInputId((*input).to_owned()))
            .collect(),
        unknown_interrupts: UnknownInterrupts(unknown_interrupts),
        ..MessageView::default()
    }
}

fn shown(seat: &Seat) -> (&'static str, Option<Arc<Conversation>>) {
    match seat {
        Seat::Absent => ("absent", None),
        Seat::Idle(conversation) => ("idle", Some(Arc::clone(conversation))),
        Seat::Busy { last, .. } => ("busy", last.clone()),
    }
}

fn none() -> MessageView {
    MessageView::default()
}

#[test]
fn a_free_conversation_takes_a_review_on_the_trunk_and_a_busy_one_gives_it_a_place_beside_from_its_last_completed_review()
 {
    let first = holding(&["rin_1:0"], 1);
    let mut seat = Seat::Absent;
    let on_the_trunk = seat.take(&none(), &Mark::default(), unhanded());
    let while_busy = seat.take(&none(), &Mark::default(), unhanded());
    seat.release(Some(Arc::clone(&first)), Leaves::Nothing);
    let idle = shown(&seat);
    let again = seat.take(&none(), &Mark::default(), unhanded());
    let beside = seat.take(&none(), &Mark::default(), unhanded());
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
    seat.take(&none(), &Mark::default(), unhanded());
    seat.release(None, Leaves::Nothing);
    let after_a_failure = shown(&seat);
    let cleaned = Mark::default();
    seat.take(&none(), &cleaned, unhanded());
    seat.release(None, Leaves::Work);
    let while_cleaning = seat.take(&none(), &Mark::default(), unhanded());
    cleaned.set();
    let once_cleaned = seat.take(&none(), &Mark::default(), unhanded());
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
    let withdrawn = listed_after(&["rin_2"], 0);
    let holds = holding(&["rin_1:0", "rin_2:1"], 1);
    let other = holding(&["rin_1:0", "rin_20:0"], 1);
    let mut idle = Seat::Idle(Arc::clone(&holds));
    let from_idle = idle.take(&withdrawn, &Mark::default(), unhanded());
    let mut busy = Seat::Idle(Arc::clone(&holds));
    busy.take(&none(), &Mark::default(), unhanded());
    let from_busy = busy.take(&withdrawn, &Mark::default(), unhanded());
    let left_busy = shown(&busy);
    let mut kept = Seat::Idle(Arc::clone(&other));
    let from_kept = kept.take(&withdrawn, &Mark::default(), unhanded());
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
    let withdrawn = listed_after(&["rin_2"], 0);
    let carried = holding(&["rin_1:0", "rin_2:0"], 1);
    let mut first = Seat::Absent;
    first.take(&none(), &Mark::default(), unhanded());
    first.release(Some(Arc::clone(&carried)), Leaves::Nothing);
    let kept_by_the_first = shown(&first);
    let after_the_first = first.take(&withdrawn, &Mark::default(), unhanded());
    let cleaned = Mark::default();
    let mut leaving_work = Seat::Absent;
    leaving_work.take(&none(), &cleaned, unhanded());
    leaving_work.release(Some(Arc::clone(&carried)), Leaves::Work);
    let beside_the_cleanup = leaving_work.take(&withdrawn, &Mark::default(), unhanded());
    cleaned.set();
    let after_the_cleanup = leaving_work.take(&withdrawn, &Mark::default(), unhanded());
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

#[test]
fn a_conversation_kept_from_before_an_interrupt_of_unknown_outcome_is_gone_at_the_next_review_whatever_it_holds()
 {
    let unsure = listed_after(&[], 1);
    let holds = holding(&["rin_1:0"], 1);
    let holds_nothing = holding(&[], 1);
    let mut idle = Seat::Idle(Arc::clone(&holds));
    let from_idle = idle.take(&unsure, &Mark::default(), unhanded());
    let mut busy = Seat::Idle(Arc::clone(&holds_nothing));
    busy.take(&none(), &Mark::default(), unhanded());
    let from_busy = busy.take(&unsure, &Mark::default(), unhanded());
    let mut in_flight = Seat::Absent;
    in_flight.take(&none(), &Mark::default(), unhanded());
    in_flight.release(Some(Arc::clone(&holds)), Leaves::Nothing);
    let completed_meanwhile = in_flight.take(&unsure, &Mark::default(), unhanded());
    let since = Arc::new(Conversation {
        unknown_interrupts: UnknownInterrupts(1),
        ..(*holds).clone()
    });
    let mut read_since = Seat::Idle(Arc::clone(&since));
    let from_a_reading_since = read_since.take(&unsure, &Mark::default(), unhanded());
    let once_more =
        Seat::Idle(Arc::clone(&since)).take(&listed_after(&[], 2), &Mark::default(), unhanded());
    assert_eq!(
        (
            from_idle,
            from_busy,
            shown(&busy),
            completed_meanwhile,
            from_a_reading_since,
            once_more,
        ),
        (
            Taken {
                place: Place::Trunk,
                from: None
            },
            Taken {
                place: Place::Beside,
                from: None
            },
            ("busy", None),
            Taken {
                place: Place::Trunk,
                from: None
            },
            Taken {
                place: Place::Trunk,
                from: Some(since)
            },
            Taken {
                place: Place::Trunk,
                from: None
            },
        )
    );
}
