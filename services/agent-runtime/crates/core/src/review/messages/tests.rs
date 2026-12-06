use std::collections::BTreeSet;

use super::{
    EarlierMessages, LoadCount, LoadMark, LoadedMessages, MessageList, MessageRow, MessageView,
    UnknownInterrupts, row_of,
};
use crate::ids::{ByteCount, InputKey, InputOrder, RuntimeInputId};
use crate::thread::inputs::{MessagePart, UserMessage};

fn text(text: &str) -> UserMessage {
    UserMessage {
        parts: vec![MessagePart::Text(text.into())],
    }
}

fn row(input: &str, order: i64, stored: u64) -> MessageRow {
    MessageRow::of(
        RuntimeInputId(input.to_owned()),
        InputOrder(order),
        ByteCount(stored),
        vec![text(input)],
    )
}

fn listed(list: &MessageList) -> (Vec<String>, EarlierMessages) {
    let view = list.view();
    (
        view.rows.into_iter().map(|row| row.input.0).collect(),
        view.earlier,
    )
}

fn delivered(rows: &[MessageRow], budget: u64) -> MessageList {
    let mut list = MessageList::default();
    for row in rows {
        list.deliver(row.clone(), ByteCount(budget));
    }
    list
}

fn ids(inputs: &[&str]) -> Vec<String> {
    inputs.iter().map(|input| (*input).to_owned()).collect()
}

#[test]
fn a_row_of_messages_names_each_message_by_the_row_and_its_place_from_zero() {
    let batch = MessageRow::of(
        RuntimeInputId("rin_a:b".to_owned()),
        InputOrder(7),
        ByteCount(90),
        vec![text("first"), text("second")],
    );
    assert_eq!(
        (
            batch,
            row_of(&InputKey("rin_a:b:0".to_owned())),
            row_of(&InputKey("rin_a:b:11".to_owned())),
            row_of(&InputKey("rin_plain".to_owned())),
            row_of(&InputKey("rin_a:".to_owned())),
            row_of(&InputKey("rin_a:1x".to_owned())),
        ),
        (
            MessageRow {
                input: RuntimeInputId("rin_a:b".to_owned()),
                order: InputOrder(7),
                stored: ByteCount(90),
                items: vec![
                    (InputKey("rin_a:b:0".to_owned()), text("first")),
                    (InputKey("rin_a:b:1".to_owned()), text("second")),
                ],
            },
            Some(RuntimeInputId("rin_a:b".to_owned())),
            Some(RuntimeInputId("rin_a:b".to_owned())),
            None,
            None,
            None,
        )
    );
}

#[test]
fn a_list_keeps_the_newest_whole_rows_whose_stored_bytes_fit_and_always_its_newest_row() {
    let three = [row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)];
    assert_eq!(
        [
            listed(&delivered(&three, 1_200)),
            listed(&delivered(&three, 1_199)),
            listed(&delivered(&three, 800)),
            listed(&delivered(&three, 799)),
            listed(&delivered(&three, 1)),
            listed(&delivered(
                &[row("a", 1, 400), row("huge", 2, 5_000)],
                1_000
            )),
            listed(&delivered(
                &[row("huge", 1, 5_000), row("b", 2, 400)],
                1_000
            )),
        ],
        [
            (ids(&["a", "b", "c"]), EarlierMessages::AllListed),
            (ids(&["b", "c"]), EarlierMessages::SomeNotListed),
            (ids(&["b", "c"]), EarlierMessages::SomeNotListed),
            (ids(&["c"]), EarlierMessages::SomeNotListed),
            (ids(&["c"]), EarlierMessages::SomeNotListed),
            (ids(&["huge"]), EarlierMessages::SomeNotListed),
            (ids(&["b"]), EarlierMessages::SomeNotListed),
        ]
    );
}

#[test]
fn a_row_is_listed_once_at_the_place_of_its_order_however_late_it_is_delivered() {
    let mut list = delivered(&[row("a", 1, 10), row("c", 3, 10)], 1_000);
    list.deliver(row("b", 2, 10), ByteCount(1_000));
    list.deliver(row("c", 3, 10), ByteCount(1_000));
    list.deliver(row("same text as c", 4, 10), ByteCount(1_000));
    let mut full = delivered(&[row("b", 2, 400), row("c", 3, 400)], 800);
    full.deliver(row("a", 1, 400), ByteCount(800));
    assert_eq!(
        (listed(&list), list.mark(), listed(&full)),
        (
            (
                ids(&["a", "b", "c", "same text as c"]),
                EarlierMessages::AllListed
            ),
            LoadMark(4),
            (ids(&["b", "c"]), EarlierMessages::SomeNotListed),
        )
    );
}

#[test]
fn a_withdrawn_row_leaves_the_list_for_good_and_owes_a_read_only_when_earlier_rows_are_not_listed()
{
    let mut whole = delivered(&[row("a", 1, 400), row("b", 2, 400)], 1_000);
    whole.withdraw(vec![RuntimeInputId("b".to_owned())]);
    let of_a_listed_row = whole.owes_a_read().is_some();
    whole.withdraw(Vec::new());
    let of_nothing = whole.owes_a_read().is_some();
    whole.deliver(row("b", 2, 400), ByteCount(1_000));
    whole.load(
        LoadedMessages {
            rows: vec![row("a", 1, 400), row("b", 2, 400)],
            earlier: EarlierMessages::AllListed,
        },
        whole.mark(),
        ByteCount(1_000),
    );
    let mut cut = delivered(
        &[row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)],
        1_000,
    );
    let mut cut_and_asked_nothing = cut.clone();
    cut_and_asked_nothing.withdraw(Vec::new());
    let none_under_a_cut_list = cut_and_asked_nothing.owes_a_read().is_some();
    cut.withdraw(vec![RuntimeInputId("not a message".to_owned())]);
    let of_an_unlisted_row = cut.owes_a_read().is_some();
    assert_eq!(
        (
            of_a_listed_row,
            of_nothing,
            whole.view(),
            of_an_unlisted_row,
            none_under_a_cut_list,
            listed(&cut),
        ),
        (
            false,
            false,
            MessageView {
                rows: vec![row("a", 1, 400)],
                earlier: EarlierMessages::AllListed,
                withdrawn: BTreeSet::from([RuntimeInputId("b".to_owned())]),
                loads: LoadCount(1),
                unknown_interrupts: UnknownInterrupts(0),
            },
            true,
            false,
            (ids(&["b", "c"]), EarlierMessages::SomeNotListed),
        )
    );
}

#[test]
fn the_read_after_a_withdrawal_gives_the_list_that_a_cold_load_gives() {
    let budget = ByteCount(1_000);
    let mut hot = delivered(
        &[row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)],
        1_000,
    );
    let before = listed(&hot);
    hot.withdraw(vec![RuntimeInputId("c".to_owned())]);
    let owed = hot.owes_a_read();
    let after_the_withdrawal = listed(&hot);
    let stored = LoadedMessages {
        rows: vec![row("a", 1, 400), row("b", 2, 400)],
        earlier: EarlierMessages::AllListed,
    };
    hot.load(stored.clone(), hot.mark(), budget);
    let mut cold = MessageList::default();
    cold.load(stored, LoadMark(0), budget);
    assert_eq!(
        (
            before,
            owed,
            hot.owes_a_read(),
            after_the_withdrawal,
            listed(&hot),
            listed(&cold)
        ),
        (
            (ids(&["b", "c"]), EarlierMessages::SomeNotListed),
            Some(hot.mark()),
            None,
            (ids(&["b"]), EarlierMessages::SomeNotListed),
            (ids(&["a", "b"]), EarlierMessages::AllListed),
            (ids(&["a", "b"]), EarlierMessages::AllListed),
        )
    );
}

#[test]
fn a_load_replaces_what_was_listed_when_it_began_and_keeps_what_was_delivered_since() {
    let budget = ByteCount(10_000);
    let mut list = delivered(&[row("a", 1, 10), row("b", 2, 10)], 10_000);
    let began = list.mark();
    list.deliver(row("d", 4, 10), budget);
    list.load(
        LoadedMessages {
            rows: vec![row("a", 1, 10), row("c", 3, 10)],
            earlier: EarlierMessages::AllListed,
        },
        began,
        budget,
    );
    let replaced = list.view();
    list.load(
        LoadedMessages {
            rows: vec![row("a", 1, 10), row("b", 2, 10)],
            earlier: EarlierMessages::SomeNotListed,
        },
        LoadMark(began.0 - 1),
        budget,
    );
    let after_an_older_load = list.view();
    list.load(
        LoadedMessages {
            rows: vec![row("d", 4, 10), row("e", 5, 6_000), row("f", 6, 6_000)],
            earlier: EarlierMessages::AllListed,
        },
        list.mark(),
        budget,
    );
    assert_eq!(
        (
            listed(&MessageList::default()),
            (ids_of(&replaced), replaced.earlier, replaced.loads),
            after_an_older_load == replaced,
            list.view().loads,
            listed(&list),
        ),
        (
            (ids(&[]), EarlierMessages::AllListed),
            (
                ids(&["a", "c", "d"]),
                EarlierMessages::AllListed,
                LoadCount(1)
            ),
            true,
            LoadCount(2),
            (ids(&["f"]), EarlierMessages::SomeNotListed),
        )
    );
}

fn ids_of(view: &MessageView) -> Vec<String> {
    view.rows.iter().map(|row| row.input.0.clone()).collect()
}

#[test]
fn a_list_that_owes_a_read_owes_it_until_a_load_that_began_after_and_keeps_what_was_delivered_meanwhile()
 {
    let budget = ByteCount(1_300);
    let stored = |rows: Vec<MessageRow>| LoadedMessages {
        rows,
        earlier: EarlierMessages::AllListed,
    };
    let mut list = delivered(
        &[
            row("a", 1, 400),
            row("b", 2, 400),
            row("c", 3, 400),
            row("d", 4, 400),
        ],
        1_300,
    );
    let began_before = list.mark();
    list.withdraw(vec![RuntimeInputId("d".to_owned())]);
    let owed = list.owes_a_read();
    list.load(
        stored(vec![row("b", 2, 400), row("c", 3, 400), row("d", 4, 400)]),
        began_before,
        budget,
    );
    let after_a_load_that_began_before = list.owes_a_read();
    let began_after = list.mark();
    list.deliver(row("e", 5, 400), budget);
    let while_a_read_is_out = list.owes_a_read();
    list.load(
        stored(vec![row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)]),
        began_after,
        budget,
    );
    assert_eq!(
        (
            owed,
            after_a_load_that_began_before,
            while_a_read_is_out,
            list.owes_a_read(),
            listed(&list),
        ),
        (
            Some(began_after),
            Some(began_after),
            Some(list.mark()),
            None,
            (ids(&["b", "c", "e"]), EarlierMessages::SomeNotListed),
        )
    );
}

#[test]
fn an_interrupt_of_unknown_outcome_is_counted_and_owes_a_read_though_every_row_is_listed_and_no_other_change_counts()
 {
    let budget = ByteCount(1_000);
    let mut list = delivered(&[row("a", 1, 400), row("b", 2, 400)], 1_000);
    list.withdraw(vec![RuntimeInputId("a".to_owned())]);
    list.deliver(row("c", 3, 400), budget);
    list.deliver(row("d", 4, 400), budget);
    let before = (list.owes_a_read(), list.view().unknown_interrupts);
    list.interrupt_unknown();
    let unsure = (list.owes_a_read(), list.view().unknown_interrupts);
    list.load(
        LoadedMessages {
            rows: vec![row("b", 2, 400), row("c", 3, 400)],
            earlier: EarlierMessages::AllListed,
        },
        list.mark(),
        budget,
    );
    assert_eq!(
        (
            before,
            unsure,
            list.owes_a_read(),
            list.view().unknown_interrupts,
            listed(&list),
        ),
        (
            (None, UnknownInterrupts(0)),
            (Some(list.mark()), UnknownInterrupts(1)),
            None,
            UnknownInterrupts(1),
            (ids(&["b", "c"]), EarlierMessages::AllListed),
        )
    );
}
