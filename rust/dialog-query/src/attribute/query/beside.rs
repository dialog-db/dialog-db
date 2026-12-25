//! A read that waits for an answer reads on while it waits.
//!
//! A read of a relation asks first whether a rule derives it. Over a tree
//! this replica holds in part, the answer may be a round trip away, and the
//! stored facts are read whichever it is. [`beside`] sets out on them while
//! the answer is on its way, and gives back the rows it took if the answer
//! asks for another read.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use dialog_common::ConditionalSend;
use futures_util::future::{Either, select};
use futures_util::{Stream, StreamExt as _, stream};

use crate::EvaluationError;
use crate::selection::{Match, Selection};

type Row = Result<Match, EvaluationError>;
type Rows<'a> = Pin<Box<dyn Selection + 'a>>;

/// How a read goes on once its question is answered.
pub(super) enum Answered<'a, M> {
    /// The question was answered at once, so, and nothing has been read.
    Known(bool, M),
    /// With the read that set out: every row of it, from the first.
    Read(Rows<'a>),
    /// With another read, of the rows the first would have read by, from the
    /// first.
    Another(Rows<'a>),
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
    }));
    let mut rows = read(Box::pin(Taking(taken.clone())));
    let (derived, first) = match select(question, rows.next()).await {
        Either::Left((derived, _)) => (derived?, None),
        Either::Right((first, question)) => (question.await?, Some(first)),
    };
    let mut held = taken.lock().unwrap_or_else(PoisonError::into_inner);
    let given = held.rows.take().unwrap_or_default();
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
    drop(rows);
    Ok(Answered::Another(Box::pin(
        stream::iter(given).chain(Taking(taken)),
    )))
}

/// A selection a read takes rows of while its question is pending.
struct Taken<'a> {
    /// Fused: where its end was among what was taken, the read that takes
    /// the first one's place asks it again.
    rest: Rows<'a>,
    /// The rows taken, until the question is answered.
    rows: Option<Vec<Row>>,
}

/// The rows of a [`Taken`] selection.
struct Taking<'a>(Arc<Mutex<Taken<'a>>>);

impl Stream for Taking<'_> {
    type Item = Row;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Row>> {
        let mut taken = self.0.lock().unwrap_or_else(PoisonError::into_inner);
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
                    (true, Answered::Another(rows)) | (false, Answered::Read(rows)) => {
                        assert_eq!(length(rows).await?, count)
                    }
                    _ => panic!("the answer decides the read"),
                }
                assert_eq!(taken.load(Ordering::SeqCst), count);
            }
        }
        Ok(())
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
        let Answered::Another(mut rows) = beside(pending(Ok(true)), selection, |rows| rows).await?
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
        let Answered::Another(rows) = beside(pending(Ok(true)), selection, |rows| rows).await?
        else {
            panic!("a derived relation is read another way");
        };
        assert_eq!(ended.load(Ordering::SeqCst), 1, "met beside the question");
        assert_eq!(length(rows).await?, 0);
        Ok(())
    }

    fn rows_of_none() -> impl Selection + 'static {
        stream::empty()
    }
}
