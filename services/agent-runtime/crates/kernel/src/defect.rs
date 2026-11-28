use std::cell::RefCell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, PanicHookInfo, catch_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};

use tetral_observability::{CodeLocation, FieldValue, NO_CAUSE, write_failure};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Defect {
    pub location: Option<CodeLocation>,
}

thread_local! {
    static PANIC_LOCATION: RefCell<Option<CodeLocation>> = const { RefCell::new(None) };
}

pub fn capture_panic_location(info: &PanicHookInfo<'_>) {
    let location = info.location().map(|location| CodeLocation {
        file: location.file().to_owned(),
        line: location.line(),
    });
    PANIC_LOCATION.with(|slot| *slot.borrow_mut() = location);
}

pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(capture_panic_location));
}

const TASK_DEFECT: &str = "task.defect";

pub fn write_task_defect(component: &'static str, defect: &Defect) {
    let mut fields = vec![
        ("event.kind", FieldValue::from(TASK_DEFECT)),
        ("component", FieldValue::from(component)),
    ];
    if let Some(location) = &defect.location {
        fields.push(("code.file.path", FieldValue::from(location.file.as_str())));
        fields.push(("code.line.number", FieldValue::from(location.line)));
    }
    write_failure(TASK_DEFECT, "panic", NO_CAUSE, &fields);
}

fn taken_defect() -> Defect {
    Defect {
        location: PANIC_LOCATION.with(|slot| slot.borrow_mut().take()),
    }
}

pub(crate) struct CatchDefect<F> {
    future: Pin<Box<F>>,
}

impl<F: Future> CatchDefect<F> {
    pub(crate) fn new(future: F) -> CatchDefect<F> {
        CatchDefect {
            future: Box::pin(future),
        }
    }
}

impl<F: Future> Future for CatchDefect<F> {
    type Output = Result<F::Output, Defect>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let future = &mut self.get_mut().future;
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => {
                drop(payload);
                Poll::Ready(Err(taken_defect()))
            }
        }
    }
}
