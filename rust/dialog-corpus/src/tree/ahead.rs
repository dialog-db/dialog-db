//! The second stage of a scan: rows in order, the ones whose value spilled
//! fetched ahead.
//!
//! `StreamExt::buffered` does the same, but makes a future of every row and
//! allocates a task for it, though nearly every row is finished as it is read.
//! Here a finished row waits in line as it is, and a row that has to be fetched
//! for costs an allocation.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;

use super::{DialogCorpusError, SpilledRow, Staged};

/// A row, or `None` for an entry that is filtered out.
type Row<Ready> = Result<Option<Ready>, DialogCorpusError>;

/// A row in line.
enum Slot<Ready, Fetching> {
    Done(Row<Ready>),
    Fetching(Pin<Box<Fetching>>),
}

impl<Ready, Fetching: Future<Output = Row<Ready>>> Slot<Ready, Fetching> {
    /// This row, finished if it is or if its fetch is through now.
    fn polled(self, context: &mut Context<'_>) -> Self {
        match self {
            Self::Fetching(mut fetching) => match fetching.as_mut().poll(context) {
                Poll::Ready(row) => Self::Done(row),
                Poll::Pending => Self::Fetching(fetching),
            },
            done => done,
        }
    }
}

/// The rows of `Staged`, in its order, reading up to `ahead` entries of it
/// past the row that is due. Created by [`fetched_ahead`].
pub(super) struct FetchedAhead<Entries, Ready, Fetch, Fetching> {
    staged: Pin<Box<Entries>>,
    /// Whether `staged` ended: it is not polled again.
    ended: bool,
    fetch: Fetch,
    ahead: usize,
    /// The row that is due, held apart: most reads are of one row, and
    /// allocate no line for it.
    due: Option<Slot<Ready, Fetching>>,
    /// The rows after it, none where there is no row due.
    line: VecDeque<Slot<Ready, Fetching>>,
}

/// The rows of `staged`, in its order. `fetch` finishes the ones whose value
/// spilled, and does so for all of them among the next `ahead` entries at
/// once. An entry that is filtered out is one of these too, and a `None`.
pub(super) fn fetched_ahead<Entries, Raw, Ready, Fetch, Fetching>(
    staged: Entries,
    ahead: usize,
    fetch: Fetch,
) -> FetchedAhead<Entries, Ready, Fetch, Fetching>
where
    Entries: Stream<Item = Result<Staged<Raw, Ready>, DialogCorpusError>>,
    Fetch: FnMut(SpilledRow<Raw>) -> Fetching,
    Fetching: Future<Output = Row<Ready>>,
{
    FetchedAhead {
        staged: Box::pin(staged),
        ended: false,
        fetch,
        ahead,
        due: None,
        line: VecDeque::new(),
    }
}

impl<Entries, Raw, Ready, Fetch, Fetching> Stream for FetchedAhead<Entries, Ready, Fetch, Fetching>
where
    Entries: Stream<Item = Result<Staged<Raw, Ready>, DialogCorpusError>>,
    Ready: Unpin,
    Fetch: FnMut(SpilledRow<Raw>) -> Fetching + Unpin,
    Fetching: Future<Output = Row<Ready>>,
{
    type Item = Row<Ready>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.due.is_none() {
            this.due = this.line.pop_front();
        }
        while !this.ended && (this.due.is_none() || this.line.len() + 1 < this.ahead) {
            let slot = match this.staged.as_mut().poll_next(context) {
                Poll::Ready(Some(Ok(Staged::Ready(row)))) => Slot::Done(Ok(Some(row))),
                Poll::Ready(Some(Ok(Staged::Skip))) => Slot::Done(Ok(None)),
                Poll::Ready(Some(Ok(Staged::Spilled(row)))) => {
                    Slot::Fetching(Box::pin((this.fetch)(row)))
                }
                Poll::Ready(Some(Err(error))) => Slot::Done(Err(error)),
                Poll::Ready(None) => {
                    this.ended = true;
                    break;
                }
                Poll::Pending => break,
            };
            if this.due.is_none() {
                this.due = Some(slot);
                continue;
            }
            if this.line.capacity() == 0 {
                this.line.reserve_exact(this.ahead - 1);
            }
            this.line.push_back(slot);
        }
        // The row that is due goes first. Where it is finished nothing behind it
        // is begun, so a reader that stops here has asked for nothing more.
        match this.due.take().map(|due| due.polled(context)) {
            Some(Slot::Done(row)) => return Poll::Ready(Some(row)),
            Some(waiting) => this.due = Some(waiting),
            None if this.ended => return Poll::Ready(None),
            None => return Poll::Pending,
        }
        for slot in &mut this.line {
            if let Slot::Fetching(fetching) = slot
                && let Poll::Ready(row) = fetching.as_mut().poll(context)
            {
                *slot = Slot::Done(row);
            }
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::cell::Cell;
    use std::future::poll_fn;
    use std::pin::pin;
    use std::rc::Rc;

    use anyhow::Result;
    use futures_util::future::ready;
    use futures_util::{StreamExt as _, stream};

    use super::*;
    use crate::SelectorMatch;
    use crate::key::varkey::parse_key_layout;
    use crate::{EntityKey, Fact, Value};
    use dialog_search_tree::Manifest;

    /// An entry of a scan: finished, filtered out, or fetched for once it was
    /// polled so many times.
    #[derive(Debug, Clone, Copy)]
    enum Entry {
        Done(usize),
        Skipped,
        Spilled(usize, usize),
        Broken,
    }

    fn staged(entry: Entry) -> Result<Staged<(usize, usize), usize>, DialogCorpusError> {
        Ok(match entry {
            Entry::Done(at) => Staged::Ready(at),
            Entry::Skipped => Staged::Skip,
            Entry::Broken => return Err(DialogCorpusError::Storage("broken".into())),
            Entry::Spilled(at, polls) => {
                let fact = Fact {
                    the: "a/b".parse().expect("an attribute"),
                    of: "a:b".parse().expect("an entity"),
                    is: Value::Boolean(true),
                };
                let key = EntityKey::from_fact(&fact, &Manifest::default()).into_key();
                Staged::Spilled(SpilledRow {
                    raw: (at, polls),
                    layout: parse_key_layout(key.as_ref()).expect("a key"),
                    verdict: SelectorMatch::NeedsValue,
                    hash: Vec::new(),
                })
            }
        })
    }

    /// Answers `at` at the poll after `polls` that did not, and counts itself
    /// among the `begun` at the first.
    fn fetch(
        (at, polls): (usize, usize),
        begun: Rc<Cell<usize>>,
    ) -> impl Future<Output = Row<usize>> {
        let mut polled = 0;
        poll_fn(move |context| {
            if polled == 0 {
                begun.set(begun.get() + 1);
            }
            if polled == polls {
                return Poll::Ready(Ok(Some(at)));
            }
            polled += 1;
            context.waker().wake_by_ref();
            Poll::Pending
        })
    }

    /// What `rows` answers, each with how many entries had been read and how
    /// many fetches begun by then: what a reader that stops there asked for.
    async fn answers(
        rows: impl Stream<Item = Row<usize>>,
        read: &Cell<usize>,
        begun: &Cell<usize>,
    ) -> Vec<(Result<Option<usize>, String>, usize, usize)> {
        let mut rows = pin!(rows);
        let mut answers = Vec::new();
        while let Some(row) = rows.next().await {
            answers.push((
                row.map_err(|error| error.to_string()),
                read.get(),
                begun.get(),
            ));
        }
        answers
    }

    /// Reads the entries, begins the fetches and answers the rows as `buffered`
    /// does, for a reader that stops at any row too.
    #[dialog_common::test]
    async fn it_answers_as_buffered_does() -> Result<()> {
        let entries: Vec<Entry> = (0..200)
            .map(|at| match at % 11 {
                3 => Entry::Skipped,
                1 | 5 | 6 => Entry::Spilled(at, at * 7 % 5),
                9 if at > 150 => Entry::Broken,
                _ => Entry::Done(at),
            })
            .collect();
        for length in [0, 1, 15, 16, 17, 200] {
            for ahead in [1, 2, 16] {
                let entries = &entries[..length];
                let read = Rc::new(Cell::new(0));
                let begun = Rc::new(Cell::new(0));
                let source = |read: &Rc<Cell<usize>>| {
                    let read = Rc::clone(read);
                    stream::iter(entries.to_vec()).map(move |entry| {
                        read.set(read.get() + 1);
                        staged(entry)
                    })
                };
                let ours = fetched_ahead(source(&read), ahead, |row| {
                    fetch(row.raw, Rc::clone(&begun))
                });
                let ours = answers(ours, &read, &begun).await;
                read.set(0);
                begun.set(0);
                let theirs = source(&read)
                    .map(|entry| {
                        let begun = Rc::clone(&begun);
                        async move {
                            match entry? {
                                Staged::Ready(row) => ready(Ok(Some(row))).await,
                                Staged::Skip => Ok(None),
                                Staged::Spilled(row) => fetch(row.raw, begun).await,
                            }
                        }
                    })
                    .buffered(ahead);
                let theirs = answers(theirs, &read, &begun).await;
                assert_eq!(ours, theirs, "{length}, {ahead}");
                assert_eq!(ours.len(), length);
            }
        }
        Ok(())
    }
}
