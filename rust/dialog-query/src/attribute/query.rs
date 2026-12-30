/// Base EAV scan query (Cardinality::Many).
pub mod all;
/// Reading on while a question about the read is on its way.
mod beside;
/// Type-erased attribute query dispatching between cardinality variants.
pub mod dynamic;
/// What a scan asks for ahead: its range, or the ends of it.
mod ends;
/// Winner-selecting attribute query (Cardinality::One).
pub mod only;
/// Typed attribute query wrapping a single `Attribute` type.
pub mod typed;

pub use dynamic::DynamicAttributeQuery;
pub use dynamic::DynamicAttributeQuery as AttributeQuery;
pub use typed::StaticAttributeQuery;

use std::collections::VecDeque;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Holding, Likelihood, Lookahead, Outlook, Preload, PreloadRequest, Selector};
use futures_util::{FutureExt as _, StreamExt as _};

use crate::error::EvaluationError;
use crate::selection::{Match, Selection};
use crate::try_stream;

/// How many upstream rows a premise buffers ahead of the one it is
/// probing, so the probes those rows will issue can replicate while the
/// current probe is awaited.
pub(crate) const PROBE_LOOKAHEAD: usize = 256;

/// How many rows a premise holds ahead before it knows that its reader reads on.
const FIRST: usize = 16;

/// How many where they were counted. Their probes are the cells of one
/// relation, which lie side by side ([`Selector::by_attribute`]): these are in
/// a few leaves, where the reader of a screen of them would else wait for the
/// next one by itself.
const FIRST_COUNTED: usize = 32;

/// All of them are held from the first on where there are no more than this:
/// the last few would else be a round trip of their own.
const ALL_COUNTED: usize = 64;

/// How many rows a premise holds ahead of the one being probed where nothing
/// is fetched on a guess, once its reader has taken `taken` before it and the
/// premises that read what it gives hold `others`, which they may have taken
/// from this one to look ahead. A reader that stops early never says so, so
/// what it has taken is all there is to go by. A few rows are held from the
/// first on, which costs a reader of one row a few blocks at most and saves
/// every longer read a round trip, and `far` of them once it took a row that no
/// later premise holds. Where the rows were `counted`, `far` is all of them.
///
/// Two things are no reason to wait. What a premise before this one holds was
/// never taken from it. And a premise after it that holds [`PROBE_LOOKAHEAD`]
/// does so because its own reader reads on, which its rows are then for.
fn held_ahead(taken: usize, others: usize, counted: Option<usize>) -> usize {
    let first = match counted {
        Some(rows) if rows <= ALL_COUNTED => rows.max(FIRST_COUNTED),
        Some(_) => FIRST_COUNTED,
        None => FIRST,
    };
    match taken <= others {
        true => first,
        false => counted.unwrap_or(PROBE_LOOKAHEAD).max(first),
    }
}

/// How many rows a premise told `env` it holds ahead for a reader that may
/// stop ([`Lookahead`]).
///
/// They are taken back when this is dropped, by a read that ended or one its
/// reader let go of: rows nobody holds would count against how far the
/// evaluation's other premises look ahead.
struct Held<'a, Env: Provider<Lookahead>> {
    env: &'a Env,
    rows: usize,
    /// Its place among the evaluation's premises, once the env told it.
    place: Option<usize>,
}

impl<Env: Provider<Lookahead>> Held<'_, Env> {
    /// Say that `rows` are held from now on.
    async fn hold(&mut self, rows: usize) {
        if rows != self.rows {
            let holds = Holding {
                before: self.rows,
                now: rows,
                place: self.place,
            };
            self.rows = rows;
            let outlook = Provider::<Lookahead>::execute(self.env, holds).await;
            self.place = Some(outlook.place);
        }
    }

    /// What the env makes of looking ahead with the rows held now.
    async fn outlook(&mut self) -> Outlook {
        let holding = Holding {
            before: self.rows,
            now: self.rows,
            place: self.place,
        };
        let outlook = Provider::<Lookahead>::execute(self.env, holding).await;
        self.place = Some(outlook.place);
        outlook
    }
}

impl<Env: Provider<Lookahead>> Drop for Held<'_, Env> {
    fn drop(&mut self) {
        if self.rows > 0 {
            let ends = Holding {
                before: self.rows,
                now: 0,
                place: self.place,
            };
            // An env counts rows without waiting for anything.
            let _ = Provider::<Lookahead>::execute(self.env, ends).now_or_never();
        }
    }
}

/// A premise's upstream selection with probe pipelining: rows are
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
/// The rows at hand are buffered when a row is taken ([`next`](Self::next)),
/// and those that arrive later while its probe is awaited
/// ([`during`](Self::during)): a row that waits for the local store, or for
/// an answer that came after another, then costs no round trip of its own.
///
/// The rows themselves flow through unchanged and in order, and an error
/// upstream comes after the rows before it. A `probe` of `None` (a row this
/// premise filters, or a shape not worth preloading) buffers without
/// hinting. The row to be probed next is never hinted: its hint could
/// overlap with nothing and would only duplicate the demand read (a
/// single-row upstream, a query's seed, hints nothing at all).
///
/// Where the rows were counted ([`over`](Self::over)), their probes are
/// [`Likelihood::Needed`] from the first, as whoever counted them fetched
/// something to do it, and all of them are held once the reader has taken a
/// row. An env that fetches ranges on a guess takes as many as it always does
/// as it always does, and more of them as this query's own.
pub(crate) struct Pipelined<'a, Env: Provider<Lookahead>, P> {
    selection: Pin<Box<dyn Selection + 'a>>,
    env: &'a Env,
    probe: P,
    window: VecDeque<Match>,
    /// What the env takes probes as, once it takes them.
    offered: Option<Likelihood>,
    /// Whether the env has refused a probe since.
    refused: bool,
    taken: usize,
    /// How many rows are to be buffered.
    hold: usize,
    /// How many rows there are, where they were counted.
    rows: Option<usize>,
    /// Whether the env fetches ranges on a guess.
    guesses: bool,
    /// Whether the rows held count with those the evaluation's other premises
    /// hold ([`Lookahead`]).
    counted: bool,
    /// What the env was last told of `hold`.
    held: Held<'a, Env>,
    /// Why the upstream ended, once it has.
    ended: Option<Result<(), EvaluationError>>,
}

impl<'a, Env, P> Pipelined<'a, Env, P>
where
    Env: Provider<Preload> + Provider<Lookahead> + ConditionalSync,
    P: Fn(&Match) -> Option<Selector<Constrained>> + ConditionalSend + 'a,
{
    pub(crate) fn new(selection: Pin<Box<dyn Selection + 'a>>, env: &'a Env, probe: P) -> Self {
        Self {
            selection,
            env,
            probe,
            window: VecDeque::new(),
            offered: None,
            refused: false,
            taken: 0,
            hold: 0,
            rows: None,
            guesses: false,
            counted: true,
            held: Held {
                env,
                rows: 0,
                place: None,
            },
            ended: None,
        }
    }

    /// [`new`](Self::new), over a selection of `rows` rows, where they were
    /// counted.
    pub(crate) fn over(
        selection: Pin<Box<dyn Selection + 'a>>,
        env: &'a Env,
        rows: Option<usize>,
        probe: P,
    ) -> Self {
        Self {
            rows,
            offered: rows.map(|_| Likelihood::Needed),
            ..Self::new(selection, env, probe)
        }
    }

    /// [`new`](Self::new), for a second stage within a premise: the rows it
    /// holds were counted by the first.
    pub(crate) fn within(selection: Pin<Box<dyn Selection + 'a>>, env: &'a Env, probe: P) -> Self {
        Self {
            counted: false,
            ..Self::new(selection, env, probe)
        }
    }

    /// The rows as they are taken.
    pub(crate) fn rows(mut self) -> impl Selection + 'a
    where
        Env: 'a,
    {
        try_stream! {
            while let Some(row) = self.next().await? {
                yield row;
            }
        }
    }

    /// Whether the row taken last is known to be the last one, without
    /// waiting to know it.
    pub(crate) async fn is_last(&mut self) -> bool {
        if self.window.is_empty() && self.ended.is_none() {
            let next = poll_fn(|context| Poll::Ready(self.selection.poll_next_unpin(context)));
            match next.await {
                Poll::Pending => return false,
                Poll::Ready(Some(Ok(row))) => self.window.push_back(row),
                Poll::Ready(Some(Err(error))) => self.ended = Some(Err(error)),
                Poll::Ready(None) => self.ended = Some(Ok(())),
            }
        }
        self.window.is_empty() && matches!(self.ended, Some(Ok(())))
    }

    /// The next row, with the rows at hand after it buffered.
    pub(crate) async fn next(&mut self) -> Result<Option<Match>, EvaluationError> {
        let base = match (self.window.pop_front(), &self.ended) {
            (Some(base), _) => Some(base),
            (None, Some(_)) => None,
            (None, None) => self.selection.next().await.transpose()?,
        };
        let Some(base) = base else {
            return self.end().await;
        };
        let first = self.rows.is_some() && self.taken == 0;
        if (self.offered.is_none() || first) && !self.refused {
            let outlook = self.held.outlook().await.likelihood;
            self.guesses = outlook == Some(Likelihood::Likely);
            let few = |rows| self.guesses && rows <= PROBE_LOOKAHEAD;
            if self.rows.is_none_or(few) {
                self.offered = outlook;
            }
        }
        self.hold = match self.offered {
            None => 0,
            // What the reader took to look ahead itself says nothing of
            // how far it will read: the rows the other premises hold are
            // left out of what is counted as taken.
            Some(Likelihood::Needed) => {
                let others = match self.counted {
                    true => self.held.outlook().await.held,
                    false => 0,
                };
                self.hold = match self.guesses {
                    true => self.rows.unwrap_or(PROBE_LOOKAHEAD),
                    false => held_ahead(self.taken, others, self.rows),
                };
                self.says(self.window.len()).await;
                self.hold
            }
            Some(_) => PROBE_LOOKAHEAD - 1,
        };
        // Top the window up without waiting: parking here on a stalled
        // upstream would starve the row in hand, and the hints of those
        // already buffered, behind an await they do not need.
        if self.looks_ahead() {
            poll_fn(|context| {
                self.fill_now(context);
                Poll::Ready(())
            })
            .await;
        }
        self.taken += 1;
        Ok(Some(base))
    }

    /// `probing`, a wait of the row in hand, while rows that arrive in the
    /// meantime are buffered. It holds nothing but `probing`, so a wait that
    /// is over at once, as each is where the facts are at hand, costs no more.
    pub(crate) fn during<F: Future + Unpin>(
        &mut self,
        mut probing: F,
    ) -> impl Future<Output = F::Output> {
        poll_fn(move |context| {
            let probed = probing.poll_unpin(context);
            if probed.is_pending() && self.looks_ahead() {
                self.fill_now(context);
            }
            probed
        })
    }

    /// Say that `rows` are held, where those of this premise count. Counted
    /// ones ([`over`](Self::over)) do not: they come from the premise's own
    /// scan, so none was taken from a premise before it, and a thousand of them
    /// would keep the premises after it from looking ahead for as many rows.
    async fn says(&mut self, rows: usize) {
        if self.counted && self.rows.is_none() {
            // The rows it holds once its reader reads on are no guess.
            let guessed = if self.hold < PROBE_LOOKAHEAD { rows } else { 0 };
            if guessed != self.held.rows {
                self.held.hold(guessed).await;
            }
        }
    }

    /// Whether another row is to be buffered.
    fn looks_ahead(&self) -> bool {
        self.offered.is_some() && self.ended.is_none() && self.window.len() < self.hold
    }

    /// Buffer the rows at hand. The [`fill`](Self::fill) it polls is made for
    /// the one poll, so that no join keeps room for it: what it waits for
    /// wakes `context`, and the next call goes on from the rows held.
    #[inline(never)]
    fn fill_now(&mut self, context: &mut Context<'_>) {
        let _ = pin!(self.fill()).poll(context);
    }

    /// Buffer rows, each with its probe offered, until enough are held.
    /// Dropped where it waits, it has lost no row.
    async fn fill(&mut self) {
        while let Some(likelihood) = self.offered
            && self.looks_ahead()
        {
            // Said before the row is taken, since the premise it is taken from
            // goes by it, and no sooner: one that says it holds rows it has
            // not found keeps the others from looking further ahead.
            if likelihood == Likelihood::Needed {
                self.says(self.window.len() + 1).await;
            }
            let candidate = match self.selection.next().await {
                Some(Ok(candidate)) => candidate,
                ended => {
                    self.ended = Some(ended.map_or(Ok(()), |row| row.map(|_| ())));
                    if likelihood == Likelihood::Needed {
                        self.says(self.window.len()).await;
                    }
                    return;
                }
            };
            let selector = (self.probe)(&candidate);
            if self.window.is_empty() {
                self.window.reserve(self.hold);
            }
            self.window.push_back(candidate);
            if let Some(selector) = selector {
                let request = PreloadRequest {
                    selector,
                    likelihood,
                };
                if !Provider::<Preload>::execute(self.env, request).await {
                    self.offered = None;
                    self.refused = true;
                }
            }
        }
    }

    /// The end of the rows, or the error that ended them.
    async fn end(&mut self) -> Result<Option<Match>, EvaluationError> {
        if self.held.rows > 0 {
            self.held.hold(0).await;
        }
        self.ended.replace(Ok(())).unwrap_or(Ok(())).map(|()| None)
    }
}

/// A read that is certain once its reader goes on, asked for ahead when the
/// reader has taken a row, and not before: one that stops at its first rows
/// never says so (see [`held_ahead`]). Most reads have none, and keep room for
/// a pointer.
struct Rest(Option<Box<Remaining>>);

/// What a [`Rest`] is yet to ask for.
struct Remaining {
    selector: Selector<Constrained>,
    taken: usize,
}

impl Rest {
    /// The rest of `selector`, if any.
    fn new(selector: Option<Box<Selector<Constrained>>>) -> Self {
        Self(selector.map(|selector| {
            Box::new(Remaining {
                selector: *selector,
                taken: 0,
            })
        }))
    }

    /// The reader has taken a row of the scan by `selection`, and asks for the
    /// next. What waits is boxed, and only where there is something to ask for.
    async fn taken<'a, Env, P>(&mut self, selection: &mut Pipelined<'a, Env, P>)
    where
        Env: Provider<Preload> + Provider<Lookahead> + ConditionalSync,
        P: Fn(&Match) -> Option<Selector<Constrained>> + ConditionalSend + 'a,
    {
        if self.0.is_some() {
            Box::pin(self.go_on(selection)).await;
        }
    }

    /// The rows that premises after the scan hold say nothing of how far it
    /// will read.
    async fn go_on<'a, Env, P>(&mut self, selection: &mut Pipelined<'a, Env, P>)
    where
        Env: Provider<Preload> + Provider<Lookahead> + ConditionalSync,
        P: Fn(&Match) -> Option<Selector<Constrained>> + ConditionalSend + 'a,
    {
        let Some(remaining) = &mut self.0 else {
            return;
        };
        remaining.taken += 1;
        if remaining.taken > selection.held.outlook().await.held
            && let Some(remaining) = self.0.take()
        {
            let request = PreloadRequest {
                selector: remaining.selector,
                likelihood: Likelihood::Needed,
            };
            Provider::<Preload>::execute(selection.env, request).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::{mpsc, oneshot};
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
        /// What each premise says it holds, by its place.
        held: Mutex<Vec<usize>>,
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
            let place = holding.place.unwrap_or(held.len());
            if place == held.len() {
                held.push(0);
            }
            assert_eq!(held[place], holding.before, "what it said last");
            held[place] = holding.now;
            Outlook {
                likelihood: self.takes.or(later),
                place,
                held: held[place + 1..].iter().sum(),
            }
        }
    }

    impl Listening {
        /// Another premise says for the first time what it holds.
        async fn another_holds(&self, rows: usize) {
            let holds = Holding {
                now: rows,
                ..Holding::default()
            };
            Provider::<Lookahead>::execute(self, holds).await;
        }

        fn hints(&self) -> usize {
            self.hinted.lock().expect("no panic").len()
        }

        fn held(&self) -> Vec<usize> {
            self.held.lock().expect("no panic").clone()
        }
    }

    /// The rows of a [`Pipelined`] whose reader waits for nothing.
    fn pipelined<'a, M: Selection + 'a>(
        selection: M,
        env: &'a Listening,
        probe: fn(&Match) -> Option<Selector<Constrained>>,
    ) -> impl Selection + 'a {
        try_stream! {
            let mut rows = Pipelined::new(Box::pin(selection), env, probe);
            while let Some(row) = rows.next().await? {
                yield row;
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
    async fn it_leaves_out_the_rows_a_later_premise_holds() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        let mut hinted = Vec::new();
        for taken in 1..=18 {
            read.next().await.expect("a row")?;
            if taken == 1 {
                env.another_holds(16).await;
            }
            if matches!(taken, 16..=18) {
                hinted.push(env.hints());
            }
        }
        assert_eq!(
            hinted,
            [31, 32, 273],
            "16 ahead until it took one past those"
        );
        while read.next().await.transpose()?.is_some() {}
        assert_eq!(env.held(), [0, 16], "it holds none now");
        Ok(())
    }

    /// What an earlier premise holds was not taken from this one, so it says
    /// nothing of how far this one's reader reads: counted, it kept every
    /// premise of a join at a few rows for as long as another was.
    #[dialog_common::test]
    async fn it_looks_ahead_whatever_an_earlier_premise_holds() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        env.another_holds(16).await;
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        let mut hinted = Vec::new();
        for _ in 1..=2 {
            read.next().await.expect("a row")?;
            hinted.push(env.hints());
        }
        assert_eq!(hinted, [16, 257], "as where no other holds any");
        Ok(())
    }

    /// A premise whose reader reads on says that it holds none, so that it
    /// keeps none before it from looking ahead: it took their rows to read
    /// them.
    #[dialog_common::test]
    async fn it_keeps_no_other_waiting_once_its_reader_reads_on() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        let mut read = Box::pin(pipelined(rows(1000), &env, probe));
        read.next().await.expect("a row")?;
        assert_eq!(env.held(), [16], "its reader may stop here");
        read.next().await.expect("a row")?;
        assert_eq!(env.hints(), 257);
        assert_eq!(env.held(), [0], "it holds 256, for a reader that goes on");
        Ok(())
    }

    /// The cells of counted rows lie side by side, so more of them are held
    /// from the first row on than of rows nobody counted, and all of them once
    /// the reader went on.
    #[dialog_common::test]
    async fn it_holds_a_screen_of_counted_rows_from_the_first() -> anyhow::Result<()> {
        for (counted, first, then) in [
            (None, FIRST, PROBE_LOOKAHEAD),
            (Some(20), FIRST_COUNTED, FIRST_COUNTED),
            (Some(40), 40, 40),
            (Some(1000), FIRST_COUNTED, 1000),
        ] {
            let env = Listening::to(Some(Likelihood::Needed));
            let mut read = Pipelined::over(Box::pin(rows(1000)), &env, counted, probe);
            read.next().await?.expect("a row");
            assert_eq!(read.hold, first, "{counted:?}");
            read.next().await?.expect("a row");
            assert_eq!(read.hold, then, "{counted:?}");
        }
        Ok(())
    }

    /// A premise that is to hold many rows and finds few at hand says how many
    /// it holds, not how many it would: the premise it reads from goes by it.
    #[dialog_common::test]
    async fn it_says_how_many_rows_it_holds() -> anyhow::Result<()> {
        let env = Listening::to(Some(Likelihood::Needed));
        let (sender, arriving) = mpsc::unbounded();
        let send = |count| {
            for _ in 0..count {
                sender.unbounded_send(Ok(Match::new())).expect("is read");
            }
        };
        let mut read = Pipelined::new(Box::pin(arriving), &env, probe);
        send(5);
        read.next().await?.expect("a row");
        assert_eq!(read.hold, FIRST, "its reader may stop here");
        assert_eq!(env.held(), [5], "4 are left, and the next");
        send(100);
        for _ in 0..5 {
            read.next().await?.expect("a row");
        }
        assert_eq!(read.hold, PROBE_LOOKAHEAD, "its reader reads on");
        assert_eq!(env.held(), [0], "none is a guess");
        Ok(())
    }

    /// A read its reader lets go of gives up the rows it held, however far it
    /// got: they would keep another premise from looking ahead.
    #[dialog_common::test]
    async fn it_holds_no_rows_once_it_is_let_go_of() -> anyhow::Result<()> {
        for taken in 1..=3 {
            let env = Listening::to(Some(Likelihood::Needed));
            let mut read = Box::pin(pipelined(rows(1000), &env, probe));
            for _ in 0..taken {
                read.next().await.expect("a row")?;
            }
            if taken == 1 {
                assert_eq!(env.held(), [16], "it looks ahead");
            }
            drop(read);
            assert_eq!(env.held(), [0], "{taken} taken");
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

    /// Rows that arrive while the probe of the one in hand is awaited are
    /// offered then, and not once it is answered. No more are held than
    /// where all were at hand.
    #[dialog_common::test]
    async fn it_offers_the_rows_that_arrive_while_a_probe_is_awaited() -> anyhow::Result<()> {
        let held = [
            (Likelihood::Likely, PROBE_LOOKAHEAD - 1),
            (Likelihood::Needed, 16),
        ];
        for (takes, most) in held {
            let env = Listening::to(Some(takes));
            let hinted = || env.hinted.lock().expect("no panic").len();
            let (sender, arriving) = mpsc::unbounded();
            let send = |count| {
                for _ in 0..count {
                    sender.unbounded_send(Ok(Match::new())).expect("is read");
                }
            };
            send(1);
            let mut read = Pipelined::new(Box::pin(arriving), &env, probe);
            read.next().await?.expect("a row");
            assert_eq!(hinted(), 0, "no other row is at hand");

            let (answer, answered) = oneshot::channel::<()>();
            let mut probing = Box::pin(read.during(answered));
            let mut sent = 0;
            for arrived in [3, 7, 1000] {
                assert!((&mut probing).now_or_never().is_none());
                send(arrived - sent);
                sent = arrived;
                assert!((&mut probing).now_or_never().is_none());
                assert_eq!(hinted(), arrived.min(most), "while the probe is awaited");
            }
            answer.send(()).expect("is awaited");
            probing.await?;

            drop(sender);
            for _ in 0..sent {
                read.next().await?.expect("no row is lost");
            }
            assert!(read.next().await?.is_none());
        }
        Ok(())
    }
}
