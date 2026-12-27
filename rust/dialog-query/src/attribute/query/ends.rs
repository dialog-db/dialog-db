//! The two ends of a scan's range, read beside the scan.
//!
//! A scan of one attribute over every entity reads the first block of its
//! range before it knows of the others. Where that block is not held, it
//! waits once more than a scan of a wider range that begins at one that is.
//! [`ends`] reads the last block beside the first, in the round trips the
//! first takes alone, so a range that lies in the two is whole.
//!
//! Only the ends: a join may leave the scan after a few rows, and what it
//! fetches must not grow with what the attribute holds.

use std::future::{Future, poll_fn};
use std::pin::Pin;

use dialog_capability::Provider;
use dialog_corpus::{Estimate, Holding, Lookahead};
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture as Reading;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture as Reading;

use crate::corpus::{Constrained, Selector};

/// The read of the two ends, where there is one.
pub(super) struct Ends<'a> {
    reading: Option<Reading<'a, ()>>,
    /// Whether it set out: the scan waited once.
    under_way: bool,
}

/// Sets up the read of the two ends of the range of `input`, where that is a
/// range of one attribute over every entity and a block that is not held is
/// fetched. Nothing is asked for until the scan waits ([`Ends::beside`]).
pub(super) async fn ends<'a, Env>(env: &'a Env, input: &Selector<Constrained>) -> Ends<'a>
where
    Env: crate::Scope<'a>,
{
    let mut reading: Option<Reading<'a, ()>> = None;
    if input.spans_one_attribute() {
        let outlook = Provider::<Lookahead>::execute(env, Holding::default()).await;
        if outlook.likelihood.is_some() {
            let input = input.clone();
            reading = Some(Box::pin(async move {
                // An error is met again by the scan, which reports it.
                let _ = Provider::<Estimate>::execute(env, input).await;
            }));
        }
    }
    Ends {
        reading,
        under_way: false,
    }
}

impl Ends<'_> {
    /// Drives `scan`, a step of the scan, and the read of the ends while the
    /// scan waits. A scan that finds its rows held waits for nothing, and
    /// nothing is asked for beside it.
    pub(super) fn beside<Scan>(
        &mut self,
        mut scan: Scan,
    ) -> impl Future<Output = Scan::Output> + Unpin
    where
        Scan: Future + Unpin,
    {
        poll_fn(move |context| {
            let step = Pin::new(&mut scan).poll(context);
            // Driven once more when the scan goes on, for what arrived
            // beside its own block is to be taken in as well.
            if (step.is_pending() || self.under_way)
                && let Some(reading) = &mut self.reading
            {
                self.under_way = true;
                if reading.as_mut().poll(context).is_ready() {
                    self.reading = None;
                }
            }
            step
        })
    }
}
