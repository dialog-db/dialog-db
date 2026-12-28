//! The second stage of a scan: rows in order, the ones whose value spilled
//! fetched ahead.
//!
//! `StreamExt::buffered` does the same, but makes a future of every row and
//! allocates a task for it. Nearly every row is finished as it is read, and a
//! scan of such rows spent about a third of its instructions on that. Here a
//! finished row waits in line as it is, and a row that has to be fetched for
//! costs an allocation.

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

/// The rows of `Staged`, in its order, reading up to `ahead` entries of it
/// past the row that is due. Created by [`fetched_ahead`].
pub(super) struct FetchedAhead<Entries, Ready, Fetch, Fetching> {
    staged: Pin<Box<Entries>>,
    /// Whether `staged` ended: it is not polled again.
    ended: bool,
    fetch: Fetch,
    ahead: usize,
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
        line: VecDeque::with_capacity(ahead),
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
        while !this.ended && this.line.len() < this.ahead {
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
            this.line.push_back(slot);
        }
        for slot in &mut this.line {
            if let Slot::Fetching(fetching) = slot
                && let Poll::Ready(row) = fetching.as_mut().poll(context)
            {
                *slot = Slot::Done(row);
            }
        }
        match this.line.pop_front() {
            Some(Slot::Done(row)) => Poll::Ready(Some(row)),
            Some(waiting) => {
                this.line.push_front(waiting);
                Poll::Pending
            }
            None if this.ended => Poll::Ready(None),
            None => Poll::Pending,
        }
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

    /// Answers `at` at the poll after `polls` that did not.
    fn fetch((at, polls): (usize, usize)) -> impl Future<Output = Row<usize>> {
        let mut left = polls;
        poll_fn(move |context| {
            if left == 0 {
                return Poll::Ready(Ok(Some(at)));
            }
            left -= 1;
            context.waker().wake_by_ref();
            Poll::Pending
        })
    }

    /// What `rows` answers, each with how many entries had been read by then.
    async fn answers(
        rows: impl Stream<Item = Row<usize>>,
        read: &Cell<usize>,
    ) -> Vec<(Result<Option<usize>, String>, usize)> {
        let mut rows = pin!(rows);
        let mut answers = Vec::new();
        while let Some(row) = rows.next().await {
            answers.push((row.map_err(|error| error.to_string()), read.get()));
        }
        answers
    }

    /// Reads the entries, answers the rows and goes ahead as `buffered` does.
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
                let source = |read: &Rc<Cell<usize>>| {
                    let read = Rc::clone(read);
                    stream::iter(entries.to_vec()).map(move |entry| {
                        read.set(read.get() + 1);
                        staged(entry)
                    })
                };
                let ours = fetched_ahead(source(&read), ahead, |row| fetch(row.raw));
                let ours = answers(ours, &read).await;
                read.set(0);
                let theirs = source(&read)
                    .map(|entry| async move {
                        match entry? {
                            Staged::Ready(row) => ready(Ok(Some(row))).await,
                            Staged::Skip => Ok(None),
                            Staged::Spilled(row) => fetch(row.raw).await,
                        }
                    })
                    .buffered(ahead);
                assert_eq!(ours, answers(theirs, &read).await, "{length}, {ahead}");
                assert_eq!(ours.len(), length);
            }
        }
        Ok(())
    }
}
