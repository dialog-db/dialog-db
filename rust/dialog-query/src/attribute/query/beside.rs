//! A read that waits for an answer reads on while it waits.
//!
//! A read of a relation asks first whether a rule derives it. Over a tree
//! this replica holds in part, the answer may be a round trip away, and the
//! stored facts are read whichever it is. [`beside`] sets out on them while
//! the answer is on its way, and gives back the rows it took if the answer
//! asks for another read. That one asks for the rules, which may be a round
//! trip away too, and its input goes on meanwhile ([`Ahead`]).

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};

use dialog_common::ConditionalSend;
use futures_util::future::{Either, MaybeDone, maybe_done, select};
use futures_util::stream::Fuse;
use futures_util::{Stream, StreamExt as _, stream};

use crate::EvaluationError;
use crate::selection::{Match, Selection};

type Row = Result<Match, EvaluationError>;
pub(crate) type Rows<'a> = Pin<Box<dyn Selection + 'a>>;

/// How a read goes on once its question is answered.
pub(super) enum Answered<'a, M> {
    /// The question was answered at once, so, and nothing has been read.
    Known(bool, M),
    /// With the read that set out: every row of it, from the first.
    Read(Rows<'a>),
    /// With another read, of the rows the first would have read by, from the
    /// first, and with the read that set out where it still waits for its
    /// first row: what it asked for is read by the other one too, so it is to
    /// be driven on beside that one ([`Beside`]).
    Another(Rows<'a>, Option<Rows<'a>>),
}

/// The rows of one read, and beside them another that set out before, driven
/// until it gives its first row. That row is dropped, and the read with it.
///
/// Dropped at once, the read would let go of the block it waits for, and the
/// one that takes its place would ask for that block again, a round trip
/// later.
pub(crate) struct Beside<'a, R = Rows<'a>> {
    rows: R,
    under_way: Option<Rows<'a>>,
    /// Whether the rows wait for the read that set out.
    after: bool,
}

impl<'a, R> Beside<'a, R> {
    pub(crate) fn new(rows: R, under_way: Option<Rows<'a>>) -> Self {
        Self {
            rows,
            under_way,
            after: false,
        }
    }

    /// The rows of a read that is the same as the one under way: that one is
    /// driven to its first row, and then these are read, of blocks that are
    /// held. Driven side by side, the two would ask for each block once each.
    pub(crate) fn after(rows: R, under_way: Option<Rows<'a>>) -> Self {
        Self {
            rows,
            under_way,
            after: true,
        }
    }
}

impl<R> Stream for Beside<'_, R>
where
    R: Stream<Item = Row> + Unpin,
{
    type Item = Row;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Row>> {
        if self.after
            && let Some(read) = &mut self.under_way
        {
            ready!(read.as_mut().poll_next(context));
            self.under_way = None;
        }
        let next = self.rows.poll_next_unpin(context);
        if next.is_pending()
            && let Some(read) = &mut self.under_way
            && read.as_mut().poll_next(context).is_ready()
        {
            self.under_way = None;
        }
        next
    }
}

/// A selection that goes on while its reader waits for something else.
pub(super) struct Ahead<'a> {
    /// The row taken meanwhile, or the end where there was none.
    first: Option<Option<Row>>,
    rows: Fuse<Rows<'a>>,
}

impl<'a> Ahead<'a> {
    pub(super) fn new(rows: Rows<'a>) -> Self {
        Self {
            first: None,
            rows: rows.fuse(),
        }
    }

    /// Wait for `work`, and while it is pending take the first row, to give
    /// it later: the selection asks for what it would ask for first, and no
    /// more. Where `work` is done at once, as it is from memory, nothing is
    /// taken.
    pub(super) async fn while_waiting<W>(&mut self, work: W) -> W::Output
    where
        W: Future + ConditionalSend,
    {
        let mut work = pin!(work);
        poll_fn(|context| {
            let done = work.as_mut().poll(context);
            if done.is_pending()
                && self.first.is_none()
                && let Poll::Ready(row) = self.rows.poll_next_unpin(context)
            {
                self.first = Some(row);
            }
            done
        })
        .await
    }
}

impl Stream for Ahead<'_> {
    type Item = Row;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Row>> {
        match self.first.take() {
            Some(row) => Poll::Ready(row),
            None => self.rows.poll_next_unpin(context),
        }
    }
}

/// What `next` gives, and the work of `ask`, begun where that has to be waited
/// for: what is asked needs nothing of it, and over a tree this replica holds
/// in part each may be a round trip. Where `next` is there at once, as it is
/// from memory, nothing is asked.
pub(crate) async fn asking<N, W>(
    next: N,
    ask: impl FnOnce() -> W,
) -> (N::Output, Option<Pin<Box<MaybeDone<W>>>>)
where
    N: Future + ConditionalSend,
    W: Future + ConditionalSend,
{
    let mut next = pin!(next);
    if let Poll::Ready(done) = poll_fn(|context| Poll::Ready(next.as_mut().poll(context))).await {
        return (done, None);
    }
    let mut asked = Box::pin(maybe_done(ask()));
    let given = poll_fn(|context| {
        let _ = asked.as_mut().poll(context);
        next.as_mut().poll(context)
    });
    (given.await, Some(asked))
}

/// What `work` answers, and the read that set out meanwhile where it still
/// waits for its first row, to be driven on beside the one that goes by the
/// answer ([`Beside`]).
///
/// `read` makes a read of what that one reads too, whatever the answer. Where
/// `work` is done at once, as it is from memory, none is made. Of a read no
/// more than the first row is taken, and it is dropped.
pub(crate) async fn setting_out<'a, W>(
    work: W,
    read: impl FnOnce() -> Option<Rows<'a>>,
) -> (W::Output, Option<Rows<'a>>)
where
    W: Future + ConditionalSend,
{
    let mut work = pin!(work);
    if let Poll::Ready(done) = poll_fn(|context| Poll::Ready(work.as_mut().poll(context))).await {
        return (done, None);
    }
    let Some(mut rows) = read() else {
        return (work.await, None);
    };
    match select(work, rows.next()).await {
        Either::Left((done, _)) => (done, Some(rows)),
        Either::Right((_, work)) => (work.await, None),
    }
}

/// Whether `selection` has ended, as far as can be told without waiting, and
/// the row taken to find out, which is to be read before the rest.
pub(crate) async fn at_end<M>(selection: &mut Fuse<M>) -> (bool, Option<Row>)
where
    M: Selection + Unpin,
{
    let next = poll_fn(|context| Poll::Ready(selection.poll_next_unpin(context))).await;
    match next {
        Poll::Ready(None) => (true, None),
        Poll::Ready(row) => (false, row),
        Poll::Pending => (false, None),
    }
}

/// Answer `question`, and while it is pending read the first row of `read`,
/// a read by `selection` that stands where the answer is `false`.
///
/// Where the question is answered at once, as it is from memory, nothing is
/// read beside it. Of `read` no more than the first row is taken before the
/// answer: it asks for what it would ask for first, and no more.
pub(super) async fn beside<'a, M, Q, R>(
    question: Q,
    selection: M,
    read: R,
) -> Result<Answered<'a, M>, EvaluationError>
where
    M: Selection + 'a,
    Q: Future<Output = Result<bool, EvaluationError>> + ConditionalSend,
    R: FnOnce(Rows<'a>) -> Rows<'a> + ConditionalSend,
{
    let mut question = pin!(question);
    let known = poll_fn(|context| Poll::Ready(question.as_mut().poll(context))).await;
    if let Poll::Ready(derived) = known {
        return Ok(Answered::Known(derived?, selection));
    }

    let taken = Arc::new(Mutex::new(Taken {
        rest: Box::pin(selection.fuse()),
        rows: Some(Vec::new()),
        replaced: false,
    }));
    let mut rows = read(Box::pin(Taking {
        taken: taken.clone(),
        set_out: true,
    }));
    let (derived, first) = match select(question, rows.next()).await {
        Either::Left((derived, _)) => (derived?, None),
        Either::Right((first, question)) => (question.await?, Some(first)),
    };
    let mut held = taken.lock().unwrap_or_else(PoisonError::into_inner);
    let given = held.rows.take().unwrap_or_default();
    held.replaced = derived;
    if !derived {
        drop(held);
        return Ok(Answered::Read(match first {
            None => rows,
            // The read has ended, and is not asked again.
            Some(None) => Box::pin(stream::empty()),
            Some(Some(row)) => Box::pin(stream::iter([row]).chain(rows)),
        }));
    }
    drop(held);
    // What the read took is given again, and then the rest.
    let rest = Taking {
        taken,
        set_out: false,
    };
    Ok(Answered::Another(
        Box::pin(stream::iter(given).chain(rest)),
        first.is_none().then_some(rows),
    ))
}

/// A selection a read takes rows of while its question is pending.
struct Taken<'a> {
    /// Fused: where its end was among what was taken, the read that takes
    /// the first one's place asks it again.
    rest: Rows<'a>,
    /// The rows taken, until the question is answered.
    rows: Option<Vec<Row>>,
    /// Whether another read has taken the first one's place.
    replaced: bool,
}

/// The rows of a [`Taken`] selection, as the read that set out takes them or
/// as the one in its place does. Once there is one in its place, the first
/// takes no more.
struct Taking<'a> {
    taken: Arc<Mutex<Taken<'a>>>,
    set_out: bool,
}

impl Stream for Taking<'_> {
    type Item = Row;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Row>> {
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        if self.set_out && taken.replaced {
            return Poll::Ready(None);
        }
        let next = taken.rest.as_mut().poll_next(context);
        if let (Poll::Ready(Some(row)), Some(rows)) = (&next, &mut taken.rows) {
            rows.push(row.clone());
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use futures_util::TryStreamExt as _;
    use futures_util::future::join;
    use std::future::Ready;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;
    use tokio::task::yield_now;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A selection of `count` rows, which counts those taken in `taken`.
    fn rows(count: usize, taken: &Arc<AtomicUsize>) -> impl Selection + 'static {
        let taken = taken.clone();
        stream::iter(0..count).map(move |_| {
            taken.fetch_add(1, Ordering::SeqCst);
            Ok(Match::new())
        })
    }

    async fn length(rows: Rows<'_>) -> Result<usize> {
        Ok(rows.try_collect::<Vec<_>>().await?.len())
    }

    /// A question answered from memory is waited for alone: no read is built
    /// beside it, and its selection comes back as it was.
    #[dialog_common::test]
    async fn it_reads_nothing_beside_a_question_answered_at_once() -> Result<()> {
        for derived in [true, false] {
            let taken = Arc::new(AtomicUsize::new(0));
            let answered = beside(async { Ok(derived) }, rows(3, &taken), |_| {
                panic!("no read sets out beside an answer")
            })
            .await?;
            assert_eq!(taken.load(Ordering::SeqCst), 0);
            let Answered::Known(known, rows) = answered else {
                panic!("the question was answered at once");
            };
            assert_eq!(known, derived);
            assert_eq!(length(Box::pin(rows)).await?, 3);
        }
        Ok(())
    }

    /// While the question is pending the read goes as far as its first row.
    /// Then it goes on where the answer lets it stand, and otherwise another
    /// read gets every row, those already taken among them. None is lost and
    /// none given twice, however many a row of the read takes.
    #[dialog_common::test]
    async fn it_takes_one_row_while_the_question_is_pending_and_loses_none() -> Result<()> {
        for derived in [true, false] {
            for count in [0, 1, 5] {
                let taken = Arc::new(AtomicUsize::new(0));
                let (answer, question) = oneshot::channel();
                let question = async { Ok(question.await.expect("an answer")) };
                let (answered, ()) =
                    join(beside(question, rows(count, &taken), |rows| rows), async {
                        yield_now().await;
                        assert_eq!(taken.load(Ordering::SeqCst), count.min(1));
                        answer.send(derived).expect("the question is waited for");
                    })
                    .await;
                match (derived, answered?) {
                    (true, Answered::Another(rows, _)) | (false, Answered::Read(rows)) => {
                        assert_eq!(length(rows).await?, count)
                    }
                    _ => panic!("the answer decides the read"),
                }
                assert_eq!(taken.load(Ordering::SeqCst), count);
            }
        }
        Ok(())
    }

    /// No work is begun beside a row that is there at once, and no read beside
    /// work that is done at once.
    #[dialog_common::test]
    async fn it_begins_nothing_beside_what_is_there_at_once() {
        let ask = || -> Ready<()> { panic!("nothing is asked") };
        let (given, asked) = asking(async { 1 }, ask).await;
        assert_eq!(given, 1);
        assert!(asked.is_none());

        let read = || -> Option<Rows<'static>> { panic!("no read sets out") };
        let (done, under_way) = setting_out(async { 2 }, read).await;
        assert_eq!(done, 2);
        assert!(under_way.is_none());
    }

    /// What is asked while a row is waited for is under way before the row is
    /// there, and is waited for by whoever wants it.
    #[dialog_common::test]
    async fn it_asks_while_it_waits_for_the_next_row() {
        let begun = AtomicUsize::new(0);
        let (give, row) = oneshot::channel();
        let ask = || async {
            begun.fetch_add(1, Ordering::SeqCst);
            yield_now().await;
            "rules"
        };
        let ((row, asked), ()) = join(asking(row, ask), async {
            yield_now().await;
            assert_eq!(begun.load(Ordering::SeqCst), 1);
            give.send(3).expect("the row is waited for");
        })
        .await;
        assert_eq!(row, Ok(3));
        let mut asked = asked.expect("the row was waited for");
        asked.as_mut().await;
        assert_eq!(asked.as_mut().take_output(), Some("rules"));
        assert_eq!(begun.load(Ordering::SeqCst), 1);
    }

    /// A read that sets out beside pending work takes its first row and no
    /// more, and is handed on where it still waits for that one.
    #[dialog_common::test]
    async fn it_reads_the_first_row_while_the_work_is_pending() {
        for waiting in [false, true] {
            let taken = Arc::new(AtomicUsize::new(0));
            let (finish, work) = oneshot::channel();
            let read = || -> Option<Rows<'_>> {
                match waiting {
                    true => Some(Box::pin(stream::pending())),
                    false => Some(Box::pin(rows(5, &taken))),
                }
            };
            let ((done, under_way), ()) = join(setting_out(work, read), async {
                yield_now().await;
                finish.send(()).expect("the work is waited for");
            })
            .await;
            assert_eq!(done, Ok(()));
            assert_eq!(under_way.is_some(), waiting);
            assert_eq!(taken.load(Ordering::SeqCst), usize::from(!waiting));
        }
    }

    /// A selection has ended where it says so at once. A row it gives instead
    /// is handed back, and one that has to be waited for is left to it.
    #[dialog_common::test]
    async fn it_tells_the_end_of_a_selection_and_loses_no_row() {
        for count in [0, 1, 3] {
            let mut selection = rows(count, &Arc::default()).fuse();
            let (ended, row) = at_end(&mut selection).await;
            assert_eq!(ended, count == 0);
            assert_eq!(usize::from(row.is_some()) + selection.count().await, count);
        }
        let (arrive, waited) = oneshot::channel::<()>();
        let waiting = Box::pin(stream::once(async move {
            let _ = waited.await;
            Ok(Match::new())
        }));
        let mut selection = waiting.fuse();
        assert!(matches!(at_end(&mut selection).await, (false, None)));
        let _ = arrive.send(());
        assert_eq!(selection.count().await, 1);
    }

    /// The rows of the same read wait for the one under way, and those of
    /// another do not.
    #[dialog_common::test]
    async fn it_reads_after_the_same_read_that_is_under_way() {
        for after in [false, true] {
            let taken = Arc::new(AtomicUsize::new(0));
            let (arrive, block) = oneshot::channel::<()>();
            let under_way: Rows<'_> = Box::pin(stream::once(async move {
                let _ = block.await;
                Ok(Match::new())
            }));
            let rows: Rows<'_> = Box::pin(rows(2, &taken));
            let mut read = match after {
                true => Beside::after(rows, Some(under_way)),
                false => Beside::new(rows, Some(under_way)),
            };
            let first = poll_fn(|context| Poll::Ready(read.poll_next_unpin(context))).await;
            assert_eq!(first.is_pending(), after);
            assert_eq!(taken.load(Ordering::SeqCst), usize::from(!after));
            let _ = arrive.send(());
            assert_eq!(read.count().await, 1 + usize::from(after));
        }
    }

    /// `answer`, once a read beside it has been polled: the question is polled
    /// twice before the read is.
    async fn pending(answer: Result<bool, EvaluationError>) -> Result<bool, EvaluationError> {
        yield_now().await;
        yield_now().await;
        answer
    }

    /// An error the read met by its selection is met again by the read that
    /// takes its place, and an error of the question is the answer.
    #[dialog_common::test]
    async fn it_gives_an_error_of_the_selection_again() -> Result<()> {
        let failed = || EvaluationError::Store("the selection failed".into());
        let met = Arc::new(AtomicUsize::new(0));
        let counted = met.clone();
        let selection = stream::iter([Err(failed())]).inspect(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        let Answered::Another(mut rows, _) =
            beside(pending(Ok(true)), selection, |rows| rows).await?
        else {
            panic!("a derived relation is read another way");
        };
        assert_eq!(met.load(Ordering::SeqCst), 1, "met beside the question");
        assert_eq!(rows.next().await, Some(Err(failed())));
        let refused = beside(pending(Err(failed())), rows_of_none(), |rows| rows).await;
        assert!(matches!(refused, Err(EvaluationError::Store(_))));
        Ok(())
    }

    /// A selection whose end the read met is not asked again by the read that
    /// takes its place, which one that is not fused would panic at.
    #[dialog_common::test]
    async fn it_asks_no_selection_again_that_has_ended() -> Result<()> {
        let ended = Arc::new(AtomicUsize::new(0));
        let counted = ended.clone();
        let selection = stream::unfold((), move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            async { None::<(Row, ())> }
        });
        let Answered::Another(rows, _) = beside(pending(Ok(true)), selection, |rows| rows).await?
        else {
            panic!("a derived relation is read another way");
        };
        assert_eq!(ended.load(Ordering::SeqCst), 1, "met beside the question");
        assert_eq!(length(rows).await?, 0);
        Ok(())
    }

    /// A read whose place another takes is driven on until its first row, or
    /// its end, and takes no row of the selection meanwhile: what it waited
    /// for is not let go of.
    #[dialog_common::test]
    async fn it_drives_the_read_on_that_another_takes_the_place_of() -> Result<()> {
        let taken = Arc::new(AtomicUsize::new(0));
        let (arrive, block) = oneshot::channel::<()>();
        let arrived = Arc::new(AtomicUsize::new(0));
        let counted = arrived.clone();
        let answered = beside(pending(Ok(true)), rows(3, &taken), |mut rows| {
            Box::pin(stream::once(async move {
                rows.next().await;
                block.await.expect("the block arrives");
                counted.fetch_add(1, Ordering::SeqCst);
                assert!(rows.next().await.is_none(), "the other read has the rest");
                Ok(Match::new())
            }))
        })
        .await?;
        let Answered::Another(rows, Some(under_way)) = answered else {
            panic!("a derived relation is read another way, beside the first");
        };
        assert_eq!(taken.load(Ordering::SeqCst), 1);
        let waiting = rows.then(|row| async {
            yield_now().await;
            row
        });
        let read = Beside::new(Box::pin(waiting), Some(under_way));
        arrive.send(()).expect("the first read still waits for it");
        assert_eq!(length(Box::pin(read)).await?, 3);
        assert_eq!(arrived.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// While its reader waits, a selection goes as far as its first row, which
    /// is given with the others after. What is done at once has nothing taken
    /// beside it, and one that has ended is not asked again.
    #[dialog_common::test]
    async fn it_takes_one_row_ahead_and_loses_none() -> Result<()> {
        for count in [0, 1, 5] {
            let taken = Arc::new(AtomicUsize::new(0));
            let mut ahead = Ahead::new(Box::pin(rows(count, &taken)));
            assert_eq!(ahead.while_waiting(async { 7 }).await, 7);
            assert_eq!(taken.load(Ordering::SeqCst), 0, "of {count}");
            for _ in 0..2 {
                ahead.while_waiting(pending(Ok(true))).await?;
                assert_eq!(taken.load(Ordering::SeqCst), count.min(1), "of {count}");
            }
            assert_eq!(length(Box::pin(ahead)).await?, count);
        }
        let ended = Arc::new(AtomicUsize::new(0));
        let counted = ended.clone();
        let mut ahead = Ahead::new(Box::pin(stream::unfold((), move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            async { None::<(Row, ())> }
        })));
        ahead.while_waiting(pending(Ok(true))).await?;
        assert_eq!(length(Box::pin(ahead)).await?, 0);
        assert_eq!(
            ended.load(Ordering::SeqCst),
            1,
            "met beside what it waits for"
        );
        Ok(())
    }

    fn rows_of_none() -> impl Selection + 'static {
        stream::empty()
    }
}
