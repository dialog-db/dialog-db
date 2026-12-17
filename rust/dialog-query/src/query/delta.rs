//! The change to a standing query's rows.

/// The change to a standing query's result set between two of its
/// evaluations: what a subscription's poll answers.
#[derive(Clone, Debug, PartialEq)]
pub struct Delta<T> {
    /// Rows in the new result that were not in the previous one.
    pub asserted: Vec<T>,
    /// Rows of the previous result that are gone from the new one.
    pub retracted: Vec<T>,
}

impl<T> Delta<T> {
    /// Whether the result set did not change.
    pub fn is_empty(&self) -> bool {
        self.asserted.is_empty() && self.retracted.is_empty()
    }
}
