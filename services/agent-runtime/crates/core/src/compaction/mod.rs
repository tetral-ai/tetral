pub mod estimate;
pub mod prompt;
pub mod render;
pub mod shrink;
pub mod state;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackgroundSummaries {
    Enabled,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryPath {
    Background,
    Sync,
}
