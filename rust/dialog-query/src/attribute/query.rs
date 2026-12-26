/// Base EAV scan query (Cardinality::Many).
pub mod all;
/// Reading on while a question about the read is on its way.
mod beside;
/// Type-erased attribute query dispatching between cardinality variants.
pub mod dynamic;
/// Winner-selecting attribute query (Cardinality::One).
pub mod only;
/// Typed attribute query wrapping a single `Attribute` type.
pub mod typed;

pub use dynamic::DynamicAttributeQuery;
pub use dynamic::DynamicAttributeQuery as AttributeQuery;
pub use typed::StaticAttributeQuery;

use std::collections::VecDeque;
use std::future::poll_fn;
use std::task::Poll;

use async_stream::try_stream;
use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Holding, Likelihood, Lookahead, Outlook, Preload, PreloadRequest, Selector};
use futures_util::{FutureExt as _, StreamExt as _};

use crate::error::EvaluationError;
use crate::selection::{Match, Selection};

/// How many upstream rows a premise buffers ahead of the one it is
/// probing, so the probes those rows will issue can replicate while the
/// current probe is awaited.
pub(crate) const PROBE_LOOKAHEAD: usize = 256;

/// How many rows a premise holds ahead of the one being probed where nothing
/// is fetched on a guess, once its reader has taken `taken` before it and the
/// evaluation's other premises hold `others`, which they may have taken from
/// this one to look ahead. A reader that stops early never says so, so what
/// it has taken is all there is to go by. A few rows are held from the first
/// on, which costs a reader of one row a few blocks at most and saves every
/// longer read a round trip, and `far` of them once it took a row that no other
/// premise holds.
fn held_ahead(taken: usize, others: usize, far: usize) -> usize {
    const FIRST: usize = 16;
    match taken <= others {
        true => FIRST,
        false => far.max(FIRST),
    }
}

/// How many rows a premise told `env` it holds ahead ([`Lookahead`]).
///
/// They are taken back when this is dropped, by a read that ended or one its
/// reader let go of: rows nobody holds would count against how far the
/// evaluation's other premises look ahead.
struct Held<'a, Env: Provider<Lookahead>> {
    env: &'a Env,
    rows: usize,
}

impl<Env: Provider<Lookahead>> Held<'_, Env> {
    /// Say that `rows` are held from now on.
    async fn hold(&mut self, rows: usize) {
        if rows != self.rows {
            let holds = Holding {
                before: self.rows,
                now: rows,
            };
            self.rows = rows;
            Provider::<Lookahead>::execute(self.env, holds).await;
        }
    }

    /// What the env makes of looking ahead with the rows held now.
    async fn outlook(&self) -> Outlook {
        let holding = Holding {
            before: self.rows,
            now: self.rows,
        };
        Provider::<Lookahead>::execute(self.env, holding).await
    }
}

impl<Env: Provider<Lookahead>> Drop for Held<'_, Env> {
    fn drop(&mut self) {
        if self.rows > 0 {
            let ends = Holding {
                before: self.rows,
                now: 0,
            };
            // An env counts rows without waiting for anything.
            let _ = Provider::<Lookahead>::execute(self.env, ends).now_or_never();
        }
    }
}

/// Wrap a premise's upstream selection with probe pipelining: rows are
/// buffered ahead of the one being probed, and each newly buffered row's
/// would-be probe (as `probe` describes it) is offered to the env as a
/// [`Preload`] hint, so on a cold replica the blocks the rows after a row
/// will demand replicate while its own probe is awaited.
///
/// The env is asked with a row in hand what it takes a probe as
/// ([`Lookahead`]), until it says. Where ranges are fetched on a guess, up to
/// [`PROBE_LOOKAHEAD`] rows are held. Where nothing is, the probes are
/// [`Likelihood::Needed`], taken once anything the evaluation read had to be
/// fetched: each is made once the reader asks for its row, so they need not
/// wait for one another, and fewer rows are held ([`held_ahead`]). Until the
/// env takes them, and where it refuses one, the rows are passed on one by
/// one and nothing is composed.
///
/// The rows themselves flow through unchanged and in order, and an error
/// upstream comes after the rows before it. A `probe` of `None` (a row this
/// premise filters, or a shape not worth preloading) buffers without
/// hinting. The row to be probed next is never hinted: its hint could
/// overlap with nothing and would only duplicate the demand read (a
/// single-row upstream, a query's seed, hints nothing at all).
pub(crate) fn pipelined<'a, Env, M, P>(selection: M, env: &'a Env, probe: P) -> impl Selection + 'a
where
    M: Selection + 'a,
    Env: Provider<Preload> + Provider<Lookahead> + ConditionalSync,
    P: Fn(&Match) -> Option<Selector<Constrained>> + ConditionalSend + 'a,
{
    pipelined_over(selection, env, None, probe)
}

/// [`pipelined`], over a selection known to hold `rows` rows, where that is
/// given. Their probes are [`Likelihood::Needed`] from the first, as whoever
/// counted them fetched something to do it, and all of them are held once the
/// reader has taken a row (see [`held_ahead`]).
pub(crate) fn pipelined_over<'a, Env, M, P>(
    selection: M,
    env: &'a Env,
    rows: Option<usize>,
    probe: P,
) -> impl Selection + 'a
where
    M: Selection + 'a,
    Env: Provider<Preload> + Provider<Lookahead> + ConditionalSync,
    P: Fn(&Match) -> Option<Selector<Constrained>> + ConditionalSend + 'a,
{
    try_stream! {
        let mut selection = Box::pin(selection);
        let mut window: VecDeque<Match> = VecDeque::new();
        // What the env takes probes as, once it takes them, and whether it
        // has refused one since.
        let mut offered = rows.map(|_| Likelihood::Needed);
        let mut refused = false;
        let mut guesses = false;
        let mut taken: usize = 0;
        let mut held = Held { env, rows: 0 };
        // Why the upstream ended, once it has.
        let mut ended: Option<Result<(), EvaluationError>> = None;
        loop {
            let base = match (window.pop_front(), &ended) {
                (Some(base), _) => base,
                (None, Some(_)) => break,
                (None, None) => match selection.next().await {
                    Some(candidate) => candidate?,
                    None => break,
                },
            };
            if (offered.is_none() || rows.is_some() && taken == 0) && !refused {
                let outlook = held.outlook().await.likelihood;
                guesses = outlook == Some(Likelihood::Likely);
                // Counted rows are looked up whatever the env makes of them,
                // and more than it takes on a guess are not guessed at.
                if rows.is_none_or(|rows| guesses && rows <= PROBE_LOOKAHEAD) {
                    offered = outlook;
                }
            }
            let hold = match offered {
                None => 0,
                // What the reader took to look ahead itself says nothing of
                // how far it will read: the rows the other premises hold are
                // left out of what is counted as taken.
                Some(Likelihood::Needed) => {
                    let others = held.outlook().await.held.saturating_sub(held.rows);
                    // Where ranges are fetched on a guess, so are these from
                    // the first.
                    let (taken, others) = match guesses {
                        true => (1, 0),
                        false => (taken, others),
                    };
                    let hold = held_ahead(taken, others, rows.unwrap_or(PROBE_LOOKAHEAD));
                    held.hold(hold).await;
                    hold
                }
                Some(_) => PROBE_LOOKAHEAD - 1,
            };
            // Top the window up without waiting: parking here on a stalled
            // upstream would starve the row in hand, and the hints of those
            // already buffered, behind an await they do not need.
            while let Some(likelihood) = offered
                && ended.is_none()
                && window.len() < hold
            {
                let candidate = match poll_now(&mut selection).await {
                    None => break,
                    Some(Some(Ok(candidate))) => candidate,
                    Some(Some(Err(error))) => {
                        ended = Some(Err(error));
                        break;
                    }
                    Some(None) => {
                        ended = Some(Ok(()));
                        break;
                    }
                };
                if let Some(selector) = probe(&candidate) {
                    let request = PreloadRequest { selector, likelihood };
                    if !Provider::<Preload>::execute(env, request).await {
                        offered = None;
                        refused = true;
                    }
                }
                if window.is_empty() {
                    window.reserve(hold);
                }
                window.push_back(candidate);
            }
            yield base;
            taken += 1;
        }
        drop(held);
        if let Some(ended) = ended {
            ended?;
        }
    }
}

/// A read that is certain once its reader goes on, asked for ahead when the
/// reader has taken a row, and not before: one that stops at its first rows
/// never says so (see [`held_ahead`]).
struct Rest<'a, Env: Provider<Lookahead>> {
    held: Held<'a, Env>,
    selector: Option<Box<Selector<Constrained>>>,
    taken: usize,
}

impl<'a, Env: Provider<Lookahead> + Provider<Preload>> Rest<'a, Env> {
    fn new(env: &'a Env, selector: Option<Box<Selector<Constrained>>>) -> Self {
        Self {
            held: Held { env, rows: 0 },
            selector,
            taken: 0,
        }
    }

    /// Asks at once where ranges are fetched on a guess, as the rest of this
    /// one is the best of them.
    async fn guessed(&mut self) {
        if self.selector.is_some()
            && self.held.outlook().await.likelihood == Some(Likelihood::Likely)
        {
            self.ask().await;
        }
    }

    /// The reader has taken a row and asks for the next. The rows other
    /// premises hold say nothing of how far it will read.
    async fn taken(&mut self) {
        if self.selector.is_none() {
            return;
        }
        self.taken += 1;
        if self.taken > self.held.outlook().await.held {
            self.ask().await;
        }
    }

    async fn ask(&mut self) {
        if let Some(selector) = self.selector.take() {
            let request = PreloadRequest {
                selector: *selector,
                likelihood: Likelihood::Needed,
            };
            Provider::<Preload>::execute(self.held.env, request).await;
        }
    }
}

/// `selection`, up to [`held_ahead`] rows of it held as they come while its
/// reader has the one before. For a stage within a premise that asks for more
/// as each row passes it: it is not counted with what the premises hold
/// ([`Lookahead`]), as the premise's own [`pipelined`] is.
pub(crate) fn holding<'a>(selection: impl Selection + 'a) -> impl Selection + 'a {
    try_stream! {
        let mut selection = Box::pin(selection);
        let mut window = VecDeque::new();
        let (mut taken, mut ended) = (0, false);
        loop {
            let base = match window.pop_front() {
                Some(base) => base,
                None if ended => break,
                None => match selection.next().await {
                    Some(base) => base,
                    None => break,
                },
            };
            let hold = held_ahead(taken, 0, PROBE_LOOKAHEAD);
            while !ended && window.len() < hold {
                match poll_now(&mut selection).await {
                    None => break,
                    Some(None) => ended = true,
                    Some(Some(base)) => {
                        // Nothing is read past an error.
                        ended = base.is_err();
                        window.push_back(base);
                    }
                }
            }
            yield base?;
            taken += 1;
        }
    }
}

/// One non-blocking pull: `Some(item)` when the stream is ready right
/// now, `None` when it is not (its waker stays registered, so progress
/// resumes on a later poll).
async fn poll_now<S>(stream: &mut S) -> Option<Option<S::Item>>
where
    S: futures_util::Stream + Unpin,
{
    poll_fn(|context| match stream.poll_next_unpin(context) {
        Poll::Ready(item) => Poll::Ready(Some(item)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// An env that takes probes as it is told to, and keeps count of them.
    struct Listening {
        takes: Option<Likelihood>,
        /// How many times it answers `None` before it takes a lookup of a
        /// held row, where it is to.
        after: usize,
        asked: AtomicUsize,
        held: Mutex<usize>,
        hinted: Mutex<Vec<Likelihood>>,
    }

    impl Listening {
        fn to(takes: Option<Likelihood>) -> Self {
            Listening {
                takes,
                after: usize::MAX,
                asked: AtomicUsize::new(0),
                held: Mutex::default(),
                hinted: Mutex::default(),
            }
        }
    }

    #[dialog_capability::provider]
    impl Provider<Preload> for Listening {
        async fn execute(&self, request: PreloadRequest) -> bool {
            self.hinted
                .lock()
                .expect("no panic")
                .push(request.likelihood);
            true
        }
    }

    #[dialog_capability::provider]
    impl Provider<Lookahead> for Listening {
        async fn execute(&self, holding: Holding) -> Outlook {
            let asked = self.asked.fetch_add(1, Ordering::Relaxed);
            let later = (asked >= self.after).then_some(Likelihood::Needed);
            let mut held = self.held.lock().expect("no panic");
            *held = *held + holding.now - holding.before;
            Outlook {
                likelihood: self.takes.or(later),
                held: *held,
            }
        }
    }

    fn rows(count: usize) -> impl Selection {
        stream::iter((0..count).map(|_| Ok(Match::new())))
    }

    fn probe(_: &Match) -> Option<Selector<Constrained>> {
        Some(Selector::new().the("a/b".parse().expect("a relation")))
    }

    /// Where only lookups of rows in hand are made, what is held grows with
    /// what the reader has taken.
    #[dialog_common::test]
    async fn it_holds_more_rows_as_the_reader_takes_them() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        let mut held = Vec::new();
        for _ in 1..=3 {
            read.next().await.expect("a row")?;
            held.push(env.hinted.lock().expect("no panic").len());
        }
        assert_eq!(
            held,
            [16, 257, 258],
            "16 past the first row, then 256 past each"
        );
        assert!(
            env.hinted
                .lock()
                .expect("no panic")
                .iter()
                .all(|it| *it == Likelihood::Needed)
        );
        Ok(())
    }

    /// The rows a later premise only holds are no sign that the reader reads
    /// on: they are left out of what it has taken.
    #[dialog_common::test]
    async fn it_leaves_out_the_rows_another_premise_holds() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        let holds = Holding { before: 0, now: 16 };
        Provider::<Lookahead>::execute(&env, holds).await;
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        let mut hinted = Vec::new();
        for taken in 1..=18 {
            read.next().await.expect("a row")?;
            if matches!(taken, 16..=18) {
                hinted.push(env.hinted.lock().expect("no panic").len());
            }
        }
        assert_eq!(
            hinted,
            [31, 32, 273],
            "16 ahead until it took one past those"
        );
        while read.next().await.transpose()?.is_some() {}
        assert_eq!(*env.held.lock().expect("no panic"), 16, "it holds none now");
        Ok(())
    }

    /// A read its reader lets go of gives up the rows it held, however far it
    /// got: they would keep another premise from looking ahead.
    #[dialog_common::test]
    async fn it_holds_no_rows_once_it_is_let_go_of() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        for taken in 1..=3 {
            let mut read = Box::pin(pipelined(rows(1000), &env, probe));
            for _ in 0..taken {
                read.next().await.expect("a row")?;
            }
            assert!(*env.held.lock().expect("no panic") >= 16, "it looks ahead");
            drop(read);
            assert_eq!(*env.held.lock().expect("no panic"), 0, "{taken} taken");
        }
        Ok(())
    }

    /// Where ranges are fetched on a guess the rows are held at once, and
    /// where hints are refused none is composed.
    #[dialog_common::test]
    async fn it_holds_what_the_env_takes() -> anyhow::Result<()> {
        for (takes, hinted) in [(Some(Likelihood::Likely), PROBE_LOOKAHEAD - 1), (None, 0)] {
            let env = Listening::to(takes);
            let mut read = Box::pin(pipelined(rows(1000), &env, probe));
            read.next().await.expect("a row")?;
            assert_eq!(env.hinted.lock().expect("no panic").len(), hinted);
        }
        Ok(())
    }

    /// An env may take no probe at first and take them later: the premise
    /// asks again with each row, and holds what its reader's rows allow.
    #[dialog_common::test]
    async fn it_starts_to_look_ahead_when_the_env_does() -> anyhow::Result<()> {
        let mut env = Listening::to(None);
        env.after = 20;
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        for _ in 0..20 {
            read.next().await.expect("a row")?;
        }
        assert_eq!(env.hinted.lock().expect("no panic").len(), 0);
        read.next().await.expect("a row")?;
        assert_eq!(env.hinted.lock().expect("no panic").len(), PROBE_LOOKAHEAD);
        Ok(())
    }

    /// An error found by looking ahead comes after the rows before it, which
    /// a reader that stops there never sees.
    #[dialog_common::test]
    async fn it_answers_the_rows_before_an_error_found_ahead() {
        for takes in [Some(Likelihood::Likely), Some(Likelihood::Needed), None] {
            let env = Listening::to(takes);
            let failing = rows(3).chain(stream::iter([Err(EvaluationError::Store(
                "gone".to_string(),
            ))]));
            let read: Vec<_> = pipelined(failing, &env, probe).collect().await;
            assert_eq!(read.len(), 4);
            assert!(read[..3].iter().all(Result::is_ok));
            assert!(matches!(&read[3], Err(EvaluationError::Store(_))));
        }
    }
}
