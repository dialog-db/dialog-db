//! The bound on how deeply concept reads nest inside one another.
//!
//! A read of a concept some rule derives evaluates the rule's body, whose
//! premises read further concepts, each inside the one reading it: one
//! stream polling the next, stack frames each. A program on a cycle of
//! rules never nests without end, since the program analysis sends a
//! cycle to its fixpoint or sets a rule of it aside. The bound is what
//! holds if the analysis ever missed one: the read fails with
//! [`EvaluationError::NestingTooDeep`] instead of overflowing the stack
//! and aborting the process, whatever rules a peer wrote.
//!
//! The depth is the number of guarded reads being polled, one inside
//! the other, on this thread. A poll runs on one thread from its start to
//! its end, and the reads it polls are polled inside it, so the count
//! rises and falls with the polls' own nesting.

use crate::error::EvaluationError;
use crate::selection::Match;
use core::pin::Pin;
use core::task::{Context, Poll};
use futures_util::Stream;
use std::cell::Cell;

/// The deepest concept reads nest before the read fails: far beyond any
/// chain of rules a program writes, and well inside the stack a thread
/// has (the least is a test thread's, and a browser worker's).
pub const MAX_NESTING: usize = 48;

std::thread_local! {
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

pin_project_lite::pin_project! {
    /// `rows`, a read of a concept, failing where it is polled inside
    /// more than [`MAX_NESTING`] guarded reads.
    pub(crate) struct Nested<S> {
        #[pin]
        rows: S,
        failed: bool,
    }
}

impl<S> Nested<S> {
    pub(crate) fn new(rows: S) -> Self {
        Nested {
            rows,
            failed: false,
        }
    }
}

/// One level of nesting, given back when dropped, so a poll that panics
/// leaves the count as it found it.
struct Level;

impl Level {
    fn enter() -> Option<Level> {
        DEPTH.with(|depth| {
            let entered = depth.get() + 1;
            (entered <= MAX_NESTING).then(|| {
                depth.set(entered);
                Level
            })
        })
    }
}

impl Drop for Level {
    fn drop(&mut self) {
        DEPTH.with(|depth| depth.set(depth.get() - 1));
    }
}

impl<S> Stream for Nested<S>
where
    S: Stream<Item = Result<Match, EvaluationError>>,
{
    type Item = Result<Match, EvaluationError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if *this.failed {
            return Poll::Ready(None);
        }
        let Some(_level) = Level::enter() else {
            *this.failed = true;
            return Poll::Ready(Some(Err(EvaluationError::NestingTooDeep {
                depth: MAX_NESTING,
            })));
        };
        this.rows.poll_next(cx)
    }
}
