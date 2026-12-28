//! What a query left out, as it runs, and what a commit could not check.
//!
//! A rule a branch holds that did not compile here works as if it were
//! not there: a query whose derivation reaches it answers without it.
//! The query's [`Report`] says so. It is filled as the query runs and
//! can be read at any point: a rule is left out when the rules of a
//! concept are assembled, before the first row that concept gives, so a
//! report read when a row arrives already lists the rules left out of
//! what produced it. Nothing has to be drained to read it, and what was
//! reported stays reported when the query's stream is dropped early.
//!
//! [`Report::entries`] is what was reported so far;
//! [`Report::stream`] delivers each entry as it is reported, from the
//! first, and ends when the query's stream ends or is dropped. The
//! query's own stream is unchanged: it yields its rows, and the report
//! rides beside it on the [`Answered`] that wraps it.
//!
//! Only rules a query's derivation reaches are reported: a rule a
//! branch holds that no concept of the query reads is not.
//!
//! A commit reports into a [`Report`] its author hands it
//! ([`Transaction::reporting`](crate::Transaction::reporting)), and
//! nothing is kept for one that was handed none.

use std::mem::take;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use dialog_corpus::Entity;
use dialog_query::EvaluationError;
use dialog_query::unmade::{LeftOut, ValueLimit};

use crate::repository::branch::missing::Missing;
use futures_util::{Stream, TryStreamExt as _};
use pin_project_lite::pin_project;

use crate::RuleError;
use crate::rules::RuleRead;

/// One thing a query left out, or a commit could not check.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry {
    /// A rule the query's derivation reaches that did not compile here,
    /// left out of the query.
    RuleSkipped {
        /// The rule's entity.
        rule: Entity,
        /// The relation it would have concluded, as the `on:` entity the
        /// rule is indexed under.
        concludes: Entity,
        /// Why it did not compile. A variable it names is said as the
        /// rule's author wrote it where a source map says how, and
        /// otherwise as stored.
        reason: RuleError,
    },
    /// The names the author of a rule left out wrote could not be read,
    /// so the [`RuleSkipped`](Self::RuleSkipped) reported just before
    /// names its variable as stored. The query's rows are what they would
    /// have been; a later query reads the names again.
    NamesUnread {
        /// The rule's entity.
        rule: Entity,
        /// Why the read failed.
        error: String,
    },
    /// A layer that does not read here, left out of a report on the rules
    /// every layer holds (`dialog.rule/error` and those beside it): its rows
    /// say nothing of the rules of this one. A read that takes the layer
    /// fails instead.
    LayerUnread {
        /// The layer.
        layer: Entity,
        /// The tree it stands at.
        tree: String,
        /// Why that does not read.
        reason: String,
    },
    /// Rows were left out because a value each would hold is past a limit
    /// one value is held to: rows every other premise of the rule or the
    /// query takes. What else the same rule or query gives is in the answer.
    /// Said once for each rule and limit, whatever the number of rows, once
    /// the query has given its last row, and it names neither the value nor
    /// what it was made of.
    ///
    /// Nothing is fetched to find it out: a row that another premise may
    /// leave out as well, where that is not to be told from what this replica
    /// holds, is not reported. A subscription finds it of what a poll derives
    /// again (see [`Subscription::report`](crate::Subscription::report)).
    RowsLeftOut {
        /// The rule that would have made the value, as the store holds it;
        /// `None` where the query itself would have.
        rule: Option<Entity>,
        /// The limit it met.
        limit: ValueLimit,
    },
    /// A stored definition that a search of the definitions passed over: the
    /// others are answered without it.
    PassedOver {
        /// The definition's entity.
        of: Entity,
        /// Why it is not among the answers.
        why: String,
    },
    /// The commit landed without the whole check on whether its rules put
    /// a relation on a cycle typing it twice
    /// ([`RuleError::TypedRecursion`]): a rule they may recur through is
    /// not held here and could not be fetched, as when the replica is
    /// offline. If they do, the reads set a rule of the cycle aside and
    /// report it once the rules are held.
    RecursionUnchecked {
        /// The rules the commit wrote, sorted by identity.
        rules: Vec<Entity>,
    },
    /// The commit landed without what this rule derived in it, as it still
    /// derived in the last of the rounds a commit runs: it feeds itself, or
    /// only reads what a rule that does writes, or ends a chain longer than
    /// the rounds. Why is said of the rule in `session:`, under
    /// `dialog.rule/set-aside`.
    Unsettled {
        /// The rule's entity.
        rule: Entity,
    },
}

/// What a query left out, so far: shared by the query and every reader,
/// readable at any point while the query runs and after.
#[derive(Clone, Debug, Default)]
pub struct Report {
    shared: Arc<Shared>,
}

/// What a report's handles share. The query's end is a flag, and the
/// lock is taken at the end only when a reader is waiting, so a query
/// whose report nobody streams pays for neither.
///
/// The query's environment keeps its rule-discovery reads here too: it
/// needs one shared cell of its own per query, and holding the report
/// in that cell is what lets a query report at no allocation of its
/// own.
#[derive(Debug, Default)]
struct Shared {
    inner: Mutex<Inner>,
    finished: AtomicBool,
    waited: AtomicBool,
    reads: Mutex<Vec<RuleRead>>,
    /// The rows left out for a value past a limit that no one looked at yet
    /// ([`Report::leave_out`]).
    unmade: Mutex<Vec<Alike>>,
    /// The epoch the environment's run began at, plus one, or zero while
    /// no run noted one: see [`Report::run`].
    run: AtomicU64,
}

#[derive(Debug, Default)]
struct Inner {
    entries: Vec<Entry>,
    waiting: Vec<Waker>,
}

/// Rows a query left out alike ([`LeftOut::alike`]), of which one question
/// says which are missing.
#[derive(Debug)]
pub(crate) struct Alike {
    /// The rows, one at least.
    pub(crate) rows: Vec<LeftOut>,
    /// Whether there were more than are held.
    pub(crate) more: bool,
}

impl Alike {
    /// How many are held, so that what is said of missing rows costs a query
    /// no more however many it leaves out.
    const HELD: usize = 1024;
}

impl Report {
    /// The rule-discovery reads of the query's environment, in order:
    /// see [`QueryEnv`](crate::repository::branch::session::QueryEnv).
    pub(crate) fn reads(&self) -> MutexGuard<'_, Vec<RuleRead>> {
        self.shared
            .reads
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The epoch of the rules set aside over missed cycles that the
    /// run of the query's environment began at, if a run noted one: the
    /// environment assembles every rule set of the run without the rules
    /// set aside by then, whatever another reader sets aside while it
    /// runs. Kept here as the environment's rule-discovery reads are, so
    /// its clones share it.
    pub(crate) fn run(&self) -> Option<u64> {
        self.shared.run.load(Ordering::Acquire).checked_sub(1)
    }

    /// Note the epoch a run of the query's environment begins at, or
    /// that none runs, and answer what was noted before.
    pub(crate) fn begin(&self, run: Option<u64>) -> Option<u64> {
        let noted = run.map_or(0, |epoch| epoch + 1);
        self.shared.run.swap(noted, Ordering::AcqRel).checked_sub(1)
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Every entry reported so far, in the order reported.
    pub fn entries(&self) -> Vec<Entry> {
        self.inner().entries.clone()
    }

    /// Whether nothing was reported so far.
    pub fn is_empty(&self) -> bool {
        self.inner().entries.is_empty()
    }

    /// Each entry as it is reported: every entry reported so far, then
    /// each one reported after, ending once the query's stream ends or
    /// is dropped.
    pub fn stream(&self) -> ReportStream {
        ReportStream {
            report: self.clone(),
            next: 0,
        }
    }

    /// Report `entry`, unless it was reported already: a rule a query
    /// reaches by several of its concepts is reported once.
    pub(crate) fn record(&self, entry: Entry) {
        let waiting = {
            let mut inner = self.inner();
            if inner.entries.contains(&entry) {
                return;
            }
            inner.entries.push(entry);
            take(&mut inner.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// Hold `row`, left out for a value past a limit, until whoever runs the
    /// query asks whether it is a missing one
    /// ([`QueryEnv::settle_left_out`](crate::repository::branch::session::QueryEnv::settle_left_out)).
    pub(crate) fn leave_out(&self, row: LeftOut) {
        let mut unmade = self.unmade();
        match unmade.iter_mut().find(|kind| kind.rows[0].alike(&row)) {
            Some(kind) if kind.rows.len() < Alike::HELD => kind.rows.push(row),
            Some(kind) => kind.more = true,
            None => unmade.push(Alike {
                rows: vec![row],
                more: false,
            }),
        }
    }

    /// The rows held by [`leave_out`](Self::leave_out).
    pub(crate) fn unmade(&self) -> MutexGuard<'_, Vec<Alike>> {
        self.shared
            .unmade
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Report that the rows `missing` are.
    pub(crate) fn miss(&self, missing: &Missing) {
        missing.entries().for_each(|entry| self.record(entry));
    }

    /// This report as it says that the rows `missing` are, and no others: a
    /// report of its own where it said something else.
    pub(crate) fn missing(self, missing: &Missing) -> Self {
        let (said, mut kept): (Vec<_>, Vec<_>) = self
            .entries()
            .into_iter()
            .partition(|entry| matches!(entry, Entry::RowsLeftOut { .. }));
        let now: Vec<_> = missing.entries().collect();
        if said.len() == now.len() && now.iter().all(|entry| said.contains(entry)) {
            return self;
        }
        kept.extend(now);
        let report = Self::default();
        report.inner().entries = kept;
        report
    }

    /// Mark the query done: a report stream ends after the entries
    /// reported so far.
    fn finish(&self) {
        self.shared.finished.store(true, Ordering::Release);
        if !self.shared.waited.load(Ordering::Acquire) {
            return;
        }
        let waiting = take(&mut self.inner().waiting);
        waiting.into_iter().for_each(Waker::wake);
    }
}

/// A [`Report`]'s entries as they are reported. See [`Report::stream`].
#[derive(Debug)]
pub struct ReportStream {
    report: Report,
    next: usize,
}

impl Stream for ReportStream {
    type Item = Entry;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Entry>> {
        let next = self.next;
        let mut inner = self.report.inner();
        if let Some(entry) = inner.entries.get(next).cloned() {
            drop(inner);
            self.next += 1;
            return Poll::Ready(Some(entry));
        }
        if self.report.shared.finished.load(Ordering::Acquire) {
            return Poll::Ready(None);
        }
        self.report.shared.waited.store(true, Ordering::Release);
        // A reader polled again before anything is reported waits once:
        // the list holds a waker per reader task, not one per poll.
        let waker = context.waker();
        if !inner.waiting.iter().any(|known| known.will_wake(waker)) {
            inner.waiting.push(waker.clone());
        }
        drop(inner);
        // The query may have ended between the check and the wait, after
        // reporting an entry: poll again, and read what is there.
        if self.report.shared.finished.load(Ordering::Acquire) {
            context.waker().wake_by_ref();
        }
        Poll::Pending
    }
}

/// Marks a report done when the query it rides with ends or is dropped.
/// The query's own stream holds one ([`Report::finishing`]), dropped as
/// its body ends, so the rows' stream is read through with nothing
/// checked per row; [`Answered`] holds another for a query dropped
/// before it is first polled.
#[derive(Debug)]
pub(crate) struct Finish(Report);

impl Report {
    /// A guard that marks this report done when it is dropped: held by a
    /// query's stream for as long as its body runs.
    pub(crate) fn finishing(&self) -> Finish {
        Finish(self.clone())
    }
}

impl Drop for Finish {
    fn drop(&mut self) {
        self.0.finish();
    }
}

pin_project! {
    /// A query's rows, with the [`Report`] of what it left out. A stream
    /// of the rows as the query's own was, so every caller that reads
    /// rows reads them as before.
    pub struct Answered<S> {
        #[pin]
        rows: S,
        finish: Finish,
    }
}

impl<S> Answered<S> {
    /// `rows`, reporting into `report`. Inlined, so the rows are built
    /// in place: a query's stream is large, and a copy of it per query
    /// shows in a point read.
    #[inline(always)]
    pub(crate) fn new(rows: S, report: Report) -> Self {
        Self {
            rows,
            finish: Finish(report),
        }
    }

    /// What the query left out, so far: readable at any point, before
    /// the first row, between rows, and after the last.
    ///
    /// The query runs as its rows are polled, so a report read before
    /// the rows are first polled is empty: nothing has been looked at
    /// yet. Read it once a row arrives, once the rows end, or through
    /// [`Report::stream`], which waits for what is reported.
    pub fn report(&self) -> Report {
        self.finish.0.clone()
    }
}

impl<S, T> Answered<S>
where
    S: Stream<Item = Result<T, EvaluationError>>,
{
    /// Every row, and the report: a convenience that drains the rows.
    /// The report is readable without it, at any point.
    pub async fn try_report(self) -> Result<(Vec<T>, Report), EvaluationError> {
        let report = self.report();
        let rows = self.try_collect().await?;
        Ok((rows, report))
    }
}

impl<S: Stream> Stream for Answered<S> {
    type Item = S::Item;

    /// The rows' own poll: the query's stream marks the report done as
    /// its body ends ([`Report::finishing`]).
    #[inline(always)]
    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<S::Item>> {
        self.project().rows.poll_next(context)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::pin::Pin;
    use std::task::Context;

    use futures_util::Stream as _;
    use futures_util::task::noop_waker;

    use super::Report;

    /// A reader polled over and over while nothing is reported keeps one
    /// waker, so its wait does not grow with the number of polls.
    #[dialog_common::test]
    fn it_keeps_one_waker_per_reader_however_often_it_polls() {
        let report = Report::default();
        let mut stream = report.stream();
        let waker = noop_waker();
        let mut context = Context::from_waker(&waker);
        for _ in 0..100 {
            assert!(Pin::new(&mut stream).poll_next(&mut context).is_pending());
        }
        assert_eq!(report.inner().waiting.len(), 1);
    }
}
