//! What a scan asks for ahead: its range, or the two ends of it.
//!
//! A scan of one attribute over every entity reads the first block of its
//! range before it knows of the others. Where that block is not held, it
//! waits once more than a scan of a wider range that begins at one that is.
//!
//! A scan that may be read to its last row asks for the whole range, and the
//! one that answers it fetches that where a scan of the wider range would have
//! (`dialog-repository`, `fetch.rs`), so that a reader of the first rows pays
//! no more than it did.
//!
//! An input of a merge may be left after a few rows, and what it fetches must
//! not grow with what the attribute holds: only the last block is read beside
//! the first, so that a range that lies in the two is whole in the round trips
//! the first takes alone.

use std::future::{Future, poll_fn};
use std::pin::Pin;

use dialog_capability::Provider;
use dialog_corpus::{Estimate, Holding, Lookahead, Preload, PreloadRequest};
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture as Reading;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture as Reading;

use crate::corpus::{Constrained, Selector};

/// The read of the two ends, where there is one. A pointer, for every scan
/// holds it and few have one.
#[derive(Default)]
pub(super) struct Ends<'a>(Option<Box<Beside<'a>>>);

struct Beside<'a> {
    reading: Reading<'a, ()>,
    /// Whether it set out: the scan waited once.
    under_way: bool,
}

/// Asks ahead for the range of `input`, one attribute over every entity
/// ([`Selector::spans_one_attribute`]), where a block that is not held is
/// fetched: for all of it, or for its two ends where the scan is `partial`.
/// The ends are not asked for until the scan waits ([`Ends::beside`]).
///
/// Boxed, so that a scan of anything else, which never asks, holds none of
/// its state.
pub(super) fn ends<'a, Env>(
    env: &'a Env,
    input: Selector<Constrained>,
    partial: bool,
) -> Reading<'a, Ends<'a>>
where
    Env: crate::Scope<'a>,
{
    Box::pin(async move {
        if !input.spans_one_attribute() {
            return Ends::default();
        }
        let outlook = Provider::<Lookahead>::execute(env, Holding::default()).await;
        let Some(likelihood) = outlook.likelihood else {
            return Ends::default();
        };
        if partial {
            let reading = Box::pin(async move {
                // An error is met again by the scan, which reports it.
                let _ = Provider::<Estimate>::execute(env, input).await;
            });
            return Ends(Some(Box::new(Beside {
                reading,
                under_way: false,
            })));
        }
        let request = PreloadRequest {
            selector: input,
            likelihood,
        };
        Provider::<Preload>::execute(env, request).await;
        Ends::default()
    })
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
            if let Some(beside) = &mut self.0
                && (step.is_pending() || beside.under_way)
            {
                beside.under_way = true;
                if beside.reading.as_mut().poll(context).is_ready() {
                    self.0 = None;
                }
            }
            step
        })
    }
}
