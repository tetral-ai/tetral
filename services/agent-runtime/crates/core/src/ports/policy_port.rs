use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::{StopSignal, Stopped};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewPolicy {
    BuiltIn,
    OfTheOperator(Arc<str>),
    OfTheSession(Arc<str>),
}

pub trait ReviewPolicyPort: Clone + Send + Sync + 'static {
    fn read(
        &self,
        signal: &StopSignal,
    ) -> impl Future<Output = Result<ReviewPolicy, Stopped>> + Send;
}
