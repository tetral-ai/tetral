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

fn read_once() -> MessageList {
    let mut list = MessageList::default();
    list.load(LoadedMessages::default(), LoadMark(0), ByteCount(0));
    list
}

fn delivered(rows: &[MessageRow], budget: u64) -> MessageList {
    let mut list = read_once();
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
    let mut read_after = MessageList::default();
    read_after.withdraw(vec![RuntimeInputId("b".to_owned())]);
    read_after.load(
        LoadedMessages {
            rows: vec![row("a", 1, 400), row("b", 2, 400)],
            earlier: EarlierMessages::AllListed,
        },
        read_after.mark(),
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
            read_after.view() == whole.view(),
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
fn a_list_owes_its_first_read_and_takes_a_load_only_for_a_read_that_it_owes() {
    let budget = ByteCount(10_000);
    let stored = |rows: Vec<MessageRow>| LoadedMessages {
        rows,
        earlier: EarlierMessages::AllListed,
    };
    let mut list = MessageList::default();
    let owed_at_first = list.owes_a_read();
    list.deliver(row("d", 4, 10), budget);
    list.load(
        stored(vec![row("a", 1, 10), row("c", 3, 10)]),
        LoadMark(0),
        budget,
    );
    let first = list.view();
    let owed_after_it = list.owes_a_read();
    list.load(stored(vec![row("b", 2, 10)]), list.mark(), budget);
    assert_eq!(
        (
            owed_at_first,
            (ids_of(&first), first.earlier, first.loads),
            owed_after_it,
            list.view() == first,
        ),
        (
            Some(LoadMark(0)),
            (
                ids(&["a", "c", "d"]),
                EarlierMessages::AllListed,
                LoadCount(1)
            ),
            None,
            true,
        )
    );
}

#[derive(Clone, Copy, Debug)]
enum Answered {
    TheOlderFirst,
    TheNewerFirst,
}

#[test]
fn of_two_reads_begun_at_one_mark_the_list_takes_the_one_answered_first_and_keeps_the_row_delivered_since_in_either_order()
 {
    let budget = ByteCount(1_000);
    for answered in [Answered::TheOlderFirst, Answered::TheNewerFirst] {
        let mut list = delivered(
            &[row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)],
            1_000,
        );
        list.withdraw(vec![RuntimeInputId("c".to_owned())]);
        list.deliver(row("d", 4, 400), budget);
        let begun = list.mark();
        list.deliver(row("e", 5, 400), budget);
        let older = LoadedMessages {
            rows: vec![row("b", 2, 400), row("d", 4, 400)],
            earlier: EarlierMessages::SomeNotListed,
        };
        let newer = LoadedMessages {
            rows: vec![row("d", 4, 400), row("e", 5, 400)],
            earlier: EarlierMessages::SomeNotListed,
        };
        let (first, second) = match answered {
            Answered::TheOlderFirst => (older, newer),
            Answered::TheNewerFirst => (newer, older),
        };
        list.load(first, begun, budget);
        let after_the_first = (listed(&list), list.owes_a_read());
        list.load(second, begun, budget);
        let listed_at_the_end = (ids(&["d", "e"]), EarlierMessages::SomeNotListed);
        assert_eq!(
            (after_the_first, listed(&list), list.view().loads),
            (
                (listed_at_the_end.clone(), None),
                listed_at_the_end,
                LoadCount(2)
            ),
            "with {answered:?} answered"
        );
    }
}

#[test]
fn a_row_delivered_since_a_debt_that_the_budget_drops_renews_the_debt_and_only_a_read_begun_after_is_taken()
 {
    let budget = ByteCount(1_000);
    let stored_when_the_read_began = || LoadedMessages {
        rows: vec![row("a", 1, 400), row("b", 2, 400)],
        earlier: EarlierMessages::AllListed,
    };
    let owing_after_a_withdrawal = || {
        let mut list = delivered(
            &[row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)],
            1_000,
        );
        list.withdraw(vec![RuntimeInputId("c".to_owned())]);
        list
    };

    let mut fits = owing_after_a_withdrawal();
    let begun = fits.mark();
    fits.deliver(row("d", 4, 600), budget);
    fits.deliver(row("e", 5, 400), budget);
    let owed_while_both_fit = fits.owes_a_read().map(|_| begun);
    fits.load(stored_when_the_read_began(), begun, budget);

    let mut over = owing_after_a_withdrawal();
    let begun_before = over.mark();
    over.deliver(row("d", 4, 601), budget);
    over.deliver(row("e", 5, 400), budget);
    let withdrawn_by_the_budget = over.view().withdrawn;
    over.load(stored_when_the_read_began(), begun_before, budget);
    let after_the_read_begun_before = (listed(&over), over.owes_a_read());
    let begun_after = over.mark();
    over.load(
        LoadedMessages {
            rows: vec![row("e", 5, 400)],
            earlier: EarlierMessages::SomeNotListed,
        },
        begun_after,
        budget,
    );
    let only_the_newest = (ids(&["e"]), EarlierMessages::SomeNotListed);
    assert_eq!(
        (
            owed_while_both_fit,
            listed(&fits),
            fits.owes_a_read(),
            withdrawn_by_the_budget,
            after_the_read_begun_before,
            listed(&over),
            over.owes_a_read(),
        ),
        (
            Some(begun),
            (ids(&["d", "e"]), EarlierMessages::SomeNotListed),
            None,
            BTreeSet::from([RuntimeInputId("c".to_owned())]),
            (only_the_newest.clone(), Some(begun_after)),
            only_the_newest,
            None,
        )
    );
}

#[test]
fn a_withdrawal_while_a_read_is_owed_renews_the_debt_though_every_row_is_listed() {
    let budget = ByteCount(1_000);
    let mut list = delivered(&[row("a", 1, 400), row("b", 2, 400)], 1_000);
    list.interrupt_unknown();
    let begun_before = list.mark();
    list.withdraw(vec![RuntimeInputId("b".to_owned())]);
    list.load(
        LoadedMessages {
            rows: vec![row("a", 1, 400), row("b", 2, 400)],
            earlier: EarlierMessages::AllListed,
        },
        begun_before,
        budget,
    );
    assert_eq!(
        (
            list.owes_a_read(),
            list.mark() > begun_before,
            listed(&list)
        ),
        (
            Some(list.mark()),
            true,
            (ids(&["a"]), EarlierMessages::AllListed)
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

#[test]
fn a_read_decides_where_the_list_begins_and_keeps_every_later_row_delivered_since_it_began() {
    let budget = ByteCount(1_000);
    let owing_with_a_small_row_delivered_since = || {
        let mut list = delivered(&[row("a", 1, 400)], 1_000);
        list.interrupt_unknown();
        let begun = list.mark();
        list.deliver(row("x", 5, 100), budget);
        (list, begun)
    };
    let (mut cut, begun) = owing_with_a_small_row_delivered_since();
    cut.load(
        LoadedMessages {
            rows: vec![row("z", 7, 400)],
            earlier: EarlierMessages::SomeNotListed,
        },
        begun,
        budget,
    );
    let after_the_read = listed(&cut);
    cut.deliver(row("y", 6, 700), budget);
    cut.deliver(row("z", 7, 400), budget);
    let (mut whole, begun) = owing_with_a_small_row_delivered_since();
    whole.load(
        LoadedMessages {
            rows: vec![row("a", 1, 400)],
            earlier: EarlierMessages::AllListed,
        },
        begun,
        budget,
    );
    assert_eq!(
        (after_the_read, listed(&cut), listed(&whole)),
        (
            (ids(&["z"]), EarlierMessages::SomeNotListed),
            (ids(&["z"]), EarlierMessages::SomeNotListed),
            (ids(&["a", "x"]), EarlierMessages::AllListed),
        )
    );
}

fn owing_a_read_under_a_cut() -> (MessageList, LoadMark) {
    let mut list = delivered(
        &[row("a", 1, 400), row("b", 2, 400), row("c", 3, 400)],
        1_000,
    );
    list.withdraw(vec![RuntimeInputId("c".to_owned())]);
    let begun = list.mark();
    (list, begun)
}

#[test]
fn a_row_older_than_the_row_a_read_begins_at_is_not_listed_whether_it_is_delivered_before_or_after_that_read()
 {
    let budget = ByteCount(1_000);
    let (x, y, z) = (row("x", 4, 100), row("y", 5, 700), row("z", 6, 400));
    let cut_at_z = LoadedMessages {
        rows: vec![z.clone()],
        earlier: EarlierMessages::SomeNotListed,
    };
    let (mut before, begun) = owing_a_read_under_a_cut();
    before.deliver(x.clone(), budget);
    before.load(cut_at_z.clone(), begun, budget);
    let (mut after, begun) = owing_a_read_under_a_cut();
    after.load(cut_at_z, begun, budget);
    after.deliver(x, budget);
    let while_y_is_not_delivered = [listed(&before), listed(&after)];
    for list in [&mut before, &mut after] {
        list.deliver(y.clone(), budget);
        list.deliver(z.clone(), budget);
    }
    assert_eq!(
        (
            while_y_is_not_delivered,
            [listed(&before), listed(&after)],
            [before.owes_a_read(), after.owes_a_read()],
        ),
        (
            [
                (ids(&["z"]), EarlierMessages::SomeNotListed),
                (ids(&["z"]), EarlierMessages::SomeNotListed),
            ],
            [
                (ids(&["z"]), EarlierMessages::SomeNotListed),
                (ids(&["z"]), EarlierMessages::SomeNotListed),
            ],
            [None, None],
        )
    );
}

#[test]
fn where_a_list_begins_stands_through_a_withdrawal_until_the_next_read_says_where_it_begins() {
    let budget = ByteCount(1_000);
    let (x, y, z) = (row("x", 4, 100), row("y", 5, 700), row("z", 6, 400));
    let (mut hot, begun) = owing_a_read_under_a_cut();
    hot.load(
        LoadedMessages {
            rows: vec![z.clone()],
            earlier: EarlierMessages::SomeNotListed,
        },
        begun,
        budget,
    );
    hot.withdraw(vec![RuntimeInputId("z".to_owned())]);
    hot.deliver(x.clone(), budget);
    let owed = hot.owes_a_read();
    let while_the_read_is_owed = listed(&hot);
    let refill = LoadedMessages {
        rows: vec![x.clone(), y.clone()],
        earlier: EarlierMessages::SomeNotListed,
    };
    hot.load(refill.clone(), hot.mark(), budget);
    hot.deliver(row("b", 2, 100), budget);
    let mut cold = MessageList::default();
    cold.load(refill, LoadMark(0), budget);
    let mut whole = hot.clone();
    whole.interrupt_unknown();
    whole.load(
        LoadedMessages {
            rows: vec![y.clone()],
            earlier: EarlierMessages::AllListed,
        },
        whole.mark(),
        budget,
    );
    whole.deliver(x, budget);
    let mut emptied = hot.clone();
    emptied.interrupt_unknown();
    emptied.load(LoadedMessages::default(), emptied.mark(), budget);
    emptied.deliver(row("b", 2, 100), budget);
    assert_eq!(
        (
            owed,
            while_the_read_is_owed,
            listed(&hot),
            listed(&cold),
            listed(&whole),
            listed(&emptied),
        ),
        (
            Some(LoadMark(5)),
            (Vec::new(), EarlierMessages::SomeNotListed),
            (ids(&["x", "y"]), EarlierMessages::SomeNotListed),
            (ids(&["x", "y"]), EarlierMessages::SomeNotListed),
            (ids(&["x", "y"]), EarlierMessages::AllListed),
            (ids(&["b"]), EarlierMessages::AllListed),
        )
    );
}

#[test]
fn a_cut_read_that_names_no_row_leaves_the_list_beginning_where_it_began() {
    let budget = ByteCount(1_000);
    let (mut list, begun) = owing_a_read_under_a_cut();
    list.load(
        LoadedMessages {
            rows: vec![row("z", 6, 400)],
            earlier: EarlierMessages::SomeNotListed,
        },
        begun,
        budget,
    );
    list.interrupt_unknown();
    list.load(
        LoadedMessages {
            rows: Vec::new(),
            earlier: EarlierMessages::SomeNotListed,
        },
        list.mark(),
        budget,
    );
    list.deliver(row("x", 4, 100), budget);
    assert_eq!(listed(&list), (Vec::new(), EarlierMessages::SomeNotListed));
}

#[test]
fn a_row_older_than_the_rows_the_budget_left_out_is_not_listed_though_its_bytes_would_fit() {
    let budget = ByteCount(1_000);
    let mut cut = delivered(
        &[row("b", 2, 400), row("c", 3, 400), row("d", 4, 400)],
        1_000,
    );
    cut.deliver(row("a", 1, 100), budget);
    let mut whole = delivered(&[row("c", 3, 400), row("d", 4, 400)], 1_000);
    whole.deliver(row("a", 1, 100), budget);
    assert_eq!(
        (listed(&cut), listed(&whole)),
        (
            (ids(&["c", "d"]), EarlierMessages::SomeNotListed),
            (ids(&["a", "c", "d"]), EarlierMessages::AllListed),
        )
    );
}

#[test]
fn a_cut_read_that_lists_a_withdrawn_row_says_where_the_list_begins_and_leaves_a_read_owed() {
    let budget = ByteCount(1_000);
    let (x, z) = (row("x", 4, 100), row("z", 6, 400));
    let withdrawn_before_its_read_is_answered = |earlier: EarlierMessages| {
        let mut list = read_once();
        list.interrupt_unknown();
        list.withdraw(vec![RuntimeInputId("z".to_owned())]);
        list.load(
            LoadedMessages {
                rows: vec![z.clone()],
                earlier,
            },
            list.mark(),
            budget,
        );
        let owed = list.owes_a_read().is_some();
        list.deliver(x.clone(), budget);
        (listed(&list), owed)
    };
    assert_eq!(
        (
            withdrawn_before_its_read_is_answered(EarlierMessages::SomeNotListed),
            withdrawn_before_its_read_is_answered(EarlierMessages::AllListed),
        ),
        (
            ((Vec::new(), EarlierMessages::SomeNotListed), true),
            ((ids(&["x"]), EarlierMessages::AllListed), false),
        )
    );
}
