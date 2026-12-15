#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Receipt {
    Staged,
    Running,
    Terminating,
    Ended,
}

impl Receipt {
    pub fn cancelled(self) -> bool {
        self != Receipt::Ended
    }

    pub fn was_running(self) -> bool {
        matches!(self, Receipt::Running | Receipt::Terminating)
    }
}
