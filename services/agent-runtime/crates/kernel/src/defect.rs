use std::cell::RefCell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, PanicHookInfo, catch_unwind};
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceLocation {
    pub file: String,
    pub line: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Defect {
    pub location: Option<SourceLocation>,
}

thread_local! {
    static PANIC_LOCATION: RefCell<Option<SourceLocation>> = const { RefCell::new(None) };
}

pub fn capture_panic_location(info: &PanicHookInfo<'_>) {
    let location = info.location().map(|location| SourceLocation {
        file: location.file().to_owned(),
        line: location.line(),
    });
    PANIC_LOCATION.with(|slot| *slot.borrow_mut() = location);
}

pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(capture_panic_location));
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
