//! What a scan asks for ahead: its range, or the two ends of it.
//!
//! A scan of one attribute over every entity reads the first block of its
//! range before it knows of the others. Where that block is not held, it
//! waits once more than a scan of a wider range that begins at one that is.
//!
//! A scan read to its last row needs every block of the range, and all of
//! them are asked for beside the first. An input of a merge may be left after
//! a few rows, and what it fetches must not grow with what the attribute
//! holds: only the last block is read beside the first, so that a range that
//! lies in the two is whole in the round trips the first takes alone.

use std::future::{Future, poll_fn};
use std::pin::Pin;

use dialog_capability::Provider;
use dialog_corpus::{Estimate, Holding, Lookahead, Preload, PreloadRequest};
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

/// Asks ahead for the range of `input`, where that is a range of one
/// attribute over every entity and a block that is not held is fetched: for
/// all of it, or for its two ends where the scan is `partial`. The ends are
/// not asked for until the scan waits ([`Ends::beside`]).
pub(super) async fn ends<'a, Env>(
    env: &'a Env,
    input: &Selector<Constrained>,
    partial: bool,
) -> Ends<'a>
where
    Env: crate::Scope<'a>,
{
    let mut ends = Ends {
        reading: None,
        under_way: false,
    };
    if !input.spans_one_attribute() {
        return ends;
    }
    let outlook = Provider::<Lookahead>::execute(env, Holding::default()).await;
    let Some(likelihood) = outlook.likelihood else {
        return ends;
    };
    let selector = input.clone();
    if partial {
        ends.reading = Some(Box::pin(async move {
            // An error is met again by the scan, which reports it.
            let _ = Provider::<Estimate>::execute(env, selector).await;
        }));
    } else {
        let request = PreloadRequest {
            selector,
            likelihood,
        };
        Provider::<Preload>::execute(env, request).await;
    }
    ends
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
