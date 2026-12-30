//! Replicating a branch, or a stack on one: pulling from its upstreams as
//! they move, and pushing to them as it does.

use async_stream::stream;
use dialog_capability::{Fork, Provider};
use dialog_common::ConditionalSend;
use dialog_common::time::{self, Duration, Instant};
use dialog_effects::Rejection;
use dialog_effects::archive::{Get, Put};
use dialog_effects::blob::{Import as BlobImport, Read as BlobRead};
use dialog_effects::memory::{self, MemoryError, Publish};
use futures_util::future::{Either, select};
#[cfg(not(target_arch = "wasm32"))]
use futures_util::stream::BoxStream;
#[cfg(target_arch = "wasm32")]
use futures_util::stream::LocalBoxStream;
use futures_util::stream::{self, Pending, SelectAll};
use futures_util::{Stream, StreamExt as _};
use std::collections::VecDeque;
use std::mem::replace;

use super::resolve::resolve;
use crate::stack::sync::{LayersMerged, Pass, push, record};
use crate::{
    Branch, ConnectedBranch, Download, Observation, PullError, RemoteSite, ReplicateError,
    ResolveEnv, Revision, Stack, SyncEnv, SyncError, Target, Upstream, WatchRemoteBranchError,
};

/// What replicating a branch or a stack did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replicated {
    /// The branch took what its upstreams brought, and is now at this
    /// head: for a stack, its primary, with every durable layer two replicas
    /// wrote merged.
    Pulled(Revision),
    /// The branch's head reached its upstreams.
    Pushed(Revision),
    /// The watch of this upstream ended (its connection dropped, say). It
    /// is begun again after a wait that grows each time in a row the watch
    /// ends or cannot be begun, and meanwhile the upstream is pulled from
    /// on the host's ticks, if any.
    Unwatched(Target),
}

/// Command that keeps a branch, or a stack and the durable layers its
/// primary points at, in step with its upstreams for as long as its stream
/// is read. Built by [`Branch::replicate`] and [`Stack::replicate`].
///
/// An upstream that can be watched is followed as it moves: each head it
/// delivers is recorded (see [`ConnectedBranch::watch`]) and pulled, with
/// no round trip of its own. A watch that ends, or cannot be begun, is
/// begun again after a wait, which doubles each time in a row up to a
/// minute and starts over once a watch delivers; the first state of the
/// new watch is where the upstream stands, so what it took meanwhile is
/// pulled then. One that cannot be watched at all, a local one, and one
/// waiting to be watched again are pulled from on the host's
/// [`every`](Self::every) ticks. Each tick also pushes the branch's own
/// commits.
///
/// A pull that fails is tried again on its own, whether or not the host
/// ticks: after a wait which doubles each time in a row up to a minute,
/// and starts over once a pull ends well. So a head that was delivered
/// while this branch committed is pulled though the watch does not deliver
/// it twice. Each upstream has a wait of its own, so one that cannot be
/// pulled from holds up no other. A try pulls from the upstream it is for,
/// and pushes only where it took something. Each one that fails is answered
/// as an error.
///
/// A branch that has yet to be migrated from an earlier release is pulled into
/// and not pushed: the stream says so once,
/// [`PushError::NeedsMigration`](crate::PushError::NeedsMigration), and pushes
/// at the first tick or pull after the migration. So does the stream of a stack
/// over it, or [`CommitError::NeedsMigration`](crate::CommitError::NeedsMigration)
/// where it has a layer to merge or to record.
///
/// The stream does the work only while it is read, and holds nothing of
/// the environment but the borrow: a host that stops reading it pauses
/// replication, and the next head it reads is the newest. Nothing it
/// answers ends it but the ticks ending with nothing left to watch, and
/// then a pull that failed is not tried again.
pub struct Replicate<'a, Ticks = Pending<()>, Of = Branch> {
    of: &'a Of,
    pull: bool,
    push: bool,
    download: Download,
    ticks: Ticks,
}

impl Branch {
    /// Keep this branch in step with its upstreams: pull from them as they
    /// move and push to them as this one does. Every pull it makes brings
    /// local what `download` names of the head it would adopt, before the
    /// head moves there, as [`Branch::pull`] does.
    ///
    /// Chain [`Replicate::pull`] or [`Replicate::push`] to do only one;
    /// a bare replicate does both.
    ///
    /// Without [`Replicate::every`], upstreams that can be watched are
    /// still followed, a watch that ends being begun again on its own, but
    /// an upstream that cannot be watched at all (or a local one) is pulled
    /// from only as the replication begins. The stream answers
    /// [`Replicated::Unwatched`] when a watch ends, so a host can tell.
    ///
    /// A branch knows nothing of the durable layers a stack on it holds:
    /// one that two replicas wrote is read on its newer side alone after a
    /// pull, until something merges it. A host that holds a stack replicates
    /// that ([`Stack::replicate`]).
    pub fn replicate(&self, download: Download) -> Replicate<'_> {
        Replicate::of(self, download)
    }
}

impl Stack {
    /// Keep this stack in step with the upstreams of its primary: what
    /// [`Branch::replicate`] does for a branch, with the durable layers
    /// carried along as [`Stack::sync`] carries them. Every pull brings the
    /// trees the primary points them at, every layer the pull left with two
    /// sides is merged right after it, and every push uploads their trees.
    ///
    /// The merge is a commit of the primary, so its rows are read, and its
    /// effects fire, without anything more being called. It can wait for
    /// what the pull did not bring of the two sides. One that fails is
    /// answered as [`ReplicateError::Commit`], and tried again on what comes
    /// next, a tick with nothing to pull included, or after a wait where
    /// nothing comes: a second, doubling each time in a row up to a minute.
    ///
    /// Chaining [`Replicate::push`] alone merges nothing.
    pub fn replicate(&self, download: Download) -> Replicate<'_, Pending<()>, Stack> {
        Replicate::of(self, download)
    }
}

impl<'a, Of> Replicate<'a, Pending<()>, Of> {
    fn of(of: &'a Of, download: Download) -> Self {
        Replicate {
            of,
            pull: false,
            push: false,
            download,
            ticks: stream::pending(),
        }
    }
}

impl<'a, Ticks, Of> Replicate<'a, Ticks, Of> {
    /// Pull from the upstreams as they move.
    pub fn pull(mut self) -> Self {
        self.pull = true;
        self
    }

    /// Push to the upstreams as this branch moves.
    pub fn push(mut self) -> Self {
        self.push = true;
        self
    }

    /// Check on each of `ticks` what is not watched: pull from upstreams
    /// that cannot be watched or whose watch ended, begin those watches
    /// again, and push what was committed since.
    ///
    /// How often is the host's to decide, from what it knows that this
    /// does not: whether anyone is looking, what else is waiting.
    pub fn every<Next>(self, ticks: Next) -> Replicate<'a, Next, Of>
    where
        Next: Stream<Item = ()>,
    {
        Replicate {
            of: self.of,
            pull: self.pull,
            push: self.push,
            download: self.download,
            ticks,
        }
    }
}

/// `delay` moved to somewhere in its second half, by `seed`.
fn spread(delay: Duration, seed: u32) -> Duration {
    let half = delay / 2;
    let span = u32::try_from(half.as_millis()).unwrap_or(u32::MAX).max(1);
    half + Duration::from_millis(u64::from(seed % span))
}

/// The nanoseconds of the clock's current second: enough to tell one
/// replica's moment from another's.
pub(super) fn nanoseconds() -> u32 {
    time::now()
        .duration_since(time::UNIX_EPOCH)
        .map(|since| since.subsec_nanos())
        .unwrap_or_default()
}

/// What the replication reacts to.
enum Event {
    /// A watched upstream delivered a head, or failed to.
    Observed(Target, Result<Observation, WatchRemoteBranchError>),
    /// A watch ended.
    Ended(Target),
    /// The time to begin again a watch that ended or could not be begun
    /// came.
    Rewatch,
    /// The time to try again a pull that failed came.
    Retry,
    /// The time to try again a merge that failed came.
    Merge,
    /// The host's tick.
    Tick,
}

impl From<SyncError> for ReplicateError {
    fn from(error: SyncError) -> Self {
        match error {
            SyncError::Upstreams(error) => Self::Pull(error.into()),
            SyncError::Pull(error) => Self::Pull(error),
            SyncError::Commit(error) => Self::Commit(error),
            SyncError::Push(error) => Self::Push(error),
        }
    }
}

/// How long to wait before beginning again the first watch of an upstream
/// that ended or could not be begun, or trying again a merge that failed.
const FIRST_REWATCH: Duration = Duration::from_secs(1);

/// The longest wait before beginning a watch again, however many times in
/// a row it ended or could not be begun, or trying a merge again.
const LAST_REWATCH: Duration = Duration::from_secs(60);

/// When the watch of each upstream that is not watched may be begun again:
/// after a wait that doubles each time in a row it ends or cannot be
/// begun, up to [`LAST_REWATCH`], and starts over once a watch delivers.
#[derive(Default)]
struct Rewatch {
    /// The next wait for each upstream.
    delays: Vec<(Target, Duration)>,
    /// When each upstream that is waiting may be watched again.
    until: Vec<(Target, Instant)>,
}

impl Rewatch {
    /// Wait before watching `target` again: answers the event that says
    /// the wait is over.
    fn schedule<'a>(&mut self, target: Target) -> Source<'a> {
        let delay = match self.delays.iter_mut().find(|(known, _)| known == &target) {
            Some((_, delay)) => {
                let now = *delay;
                *delay = (*delay * 2).min(LAST_REWATCH);
                now
            }
            None => {
                self.delays
                    .push((target.clone(), (FIRST_REWATCH * 2).min(LAST_REWATCH)));
                FIRST_REWATCH
            }
        };
        // Spread over the second half of the wait, so the watches a
        // deploy ended everywhere at once are not all begun again at once.
        let delay = spread(delay, nanoseconds());
        self.until.retain(|(known, _)| known != &target);
        self.until.push((target.clone(), Instant::now() + delay));
        source(stream::once(async move {
            time::sleep(delay).await;
            Event::Rewatch
        }))
    }

    /// A watch of `target` delivered: the next time it ends, wait the
    /// shortest time again.
    fn delivered(&mut self, target: &Target) {
        self.delays.retain(|(known, _)| known != target);
    }

    /// Whether `target` is waiting to be watched again.
    fn waiting(&self, target: &Target) -> bool {
        self.until
            .iter()
            .any(|(known, until)| known == target && Instant::now() < *until)
    }
}

/// How long to wait before trying again the first pull that failed. One that
/// lost to a commit of this branch has its blocks already, so it is short.
const FIRST_RETRY: Duration = Duration::from_millis(100);

/// The longest wait before trying a pull again, however many times in a row
/// it failed.
const LAST_RETRY: Duration = Duration::from_secs(60);

/// The upstreams whose last pull failed. A watch delivers each head once, so
/// that a pull from an upstream is still to be made is remembered here until
/// one ends well.
#[derive(Default)]
struct Owed(Vec<Debt>);

/// A pull from one upstream that failed and is to be tried again.
struct Debt {
    target: Target,
    /// Whether the upstream is to be asked where it stands.
    confirm: bool,
    /// The wait after the next failure.
    wait: Duration,
    /// When it is tried again.
    at: Instant,
}

impl Owed {
    /// Take note, `now`, of how a pull from `target` ended that asked it
    /// where it stands (`confirm`), or did not.
    fn note(&mut self, target: &Target, ended_well: bool, confirm: bool, now: Instant) {
        let known = self.0.iter().position(|debt| &debt.target == target);
        match (known, ended_well) {
            // Merging what is recorded does not answer where it stands.
            (Some(at), true) if confirm || !self.0[at].confirm => {
                self.0.remove(at);
            }
            (_, true) => {}
            (Some(at), false) => {
                let debt = &mut self.0[at];
                debt.confirm |= confirm;
                // A pull made for another reason, while the next try is
                // waited for, does not put that off.
                if debt.at <= now {
                    debt.at = now + spread(debt.wait, nanoseconds());
                    debt.wait = (debt.wait * 2).min(LAST_RETRY);
                }
            }
            (None, false) => self.0.push(Debt {
                target: target.clone(),
                confirm,
                wait: FIRST_RETRY * 2,
                at: now + spread(FIRST_RETRY, nanoseconds()),
            }),
        }
    }

    /// Take note, `now`, of how the pull of a step from each of `targets`
    /// ended: one that ended well asked it where it stands where `confirm`,
    /// and the next try of one that failed asks where `unsure`.
    fn settle(
        &mut self,
        targets: &[Target],
        done: &[Result<Replicated, ReplicateError>],
        confirm: bool,
        unsure: bool,
        now: Instant,
    ) {
        for target in targets {
            let well = !failed(target, done);
            self.note(target, well, if well { confirm } else { unsure }, now);
        }
    }

    /// When the next try is due, where one is owed.
    fn next(&self) -> Option<Instant> {
        self.0.iter().map(|debt| debt.at).min()
    }

    /// The upstream to try again `now`, and whether to ask it where it
    /// stands.
    fn due(&self, now: Instant) -> Option<(Target, bool)> {
        let due = self.0.iter().filter(|debt| debt.at <= now);
        due.min_by_key(|debt| debt.at)
            .map(|debt| (debt.target.clone(), debt.confirm))
    }

    /// The watch of `target` delivered where it stands, so it needs not be
    /// asked.
    fn told(&mut self, target: &Target) {
        for debt in self.0.iter_mut().filter(|debt| &debt.target == target) {
            debt.confirm = false;
        }
    }

    /// `target` is no upstream any more.
    fn forget(&mut self, target: &Target) {
        self.0.retain(|debt| &debt.target != target);
    }
}

/// Whether the pull from `target` failed, in a step that answered `done`.
fn failed(target: &Target, done: &[Result<Replicated, ReplicateError>]) -> bool {
    done.iter().any(|item| match item {
        Err(ReplicateError::Pull(PullError::Partial { unreached, .. })) => {
            unreached.iter().any(|(unreached, _)| unreached == target)
        }
        // A pull that landed nothing answers with one of its failures.
        Err(ReplicateError::Pull(_)) => true,
        _ => false,
    })
}

/// The upstreams `branch` pulls from.
fn pulled(branch: &Branch) -> Vec<Target> {
    branch.pulls().iter().map(Upstream::target).collect()
}

#[cfg(not(target_arch = "wasm32"))]
type Source<'a> = BoxStream<'a, Event>;
#[cfg(target_arch = "wasm32")]
type Source<'a> = LocalBoxStream<'a, Event>;

fn source<'a>(events: impl Stream<Item = Event> + ConditionalSend + 'a) -> Source<'a> {
    #[cfg(not(target_arch = "wasm32"))]
    return events.boxed();
    #[cfg(target_arch = "wasm32")]
    return events.boxed_local();
}

/// What a replication is to do next.
enum Next {
    /// Tell the host.
    Tell(Result<Replicated, ReplicateError>),
    /// Take a step.
    Step(Step),
}

/// One step of a replication: pull, then push what the branch has that its
/// upstreams do not.
#[derive(Debug, Clone)]
struct Step {
    pull: Take,
    push: bool,
    /// Ask a remote upstream where it stands. Otherwise the head last
    /// recorded for it, which a watch keeps current, is merged and pushed
    /// onto.
    confirm: bool,
    /// Where the pull fails, ask the upstream where it stands as it is tried
    /// again.
    unsure: bool,
    /// This makes again what failed, so it pushes only where that took
    /// something: the branch's own commits were pushed, or refused, beside it.
    again: bool,
}

/// What a step pulls from.
#[derive(Debug, Clone)]
enum Take {
    Nothing,
    Upstreams,
    /// The one whose last pull failed.
    Upstream(Upstream),
}

impl<Ticks, Of> Replicate<'_, Ticks, Of> {
    /// Whether to pull and whether to push: both where neither was chosen.
    fn ways(&self) -> (bool, bool) {
        match (self.pull, self.push) {
            (false, false) => (true, true),
            chosen => chosen,
        }
    }
}

impl<'a, Ticks> Replicate<'a, Ticks>
where
    Ticks: Stream<Item = ()> + ConditionalSend + 'a,
{
    /// Replicate, answering what each step did, and what went wrong, for
    /// as long as the stream is read.
    pub fn perform<Env>(
        self,
        env: &'a Env,
    ) -> impl Stream<Item = Result<Replicated, ReplicateError>> + 'a
    where
        Env: ResolveEnv
            + Provider<BlobRead>
            + Provider<Fork<RemoteSite, Get>>
            + Provider<Fork<RemoteSite, Put>>
            + Provider<Fork<RemoteSite, Publish>>
            + Provider<Fork<RemoteSite, BlobImport>>
            + Provider<Fork<RemoteSite, BlobRead>>
            + Provider<Fork<RemoteSite, memory::Watch>>,
    {
        let ways = self.ways();
        let (branch, download) = (self.of, self.download);
        let mut follow = Follow::new(branch, ways, self.ticks, env);
        stream! {
            while let Some(next) = follow.next(None).await {
                match next {
                    Next::Tell(told) => yield told,
                    Next::Step(step) => {
                        let mut done = sync(branch, env, &step, &download).await;
                        follow.taken(&step, &done);
                        follow.news(&mut done);
                        for item in done {
                            yield item;
                        }
                    }
                }
            }
        }
    }
}

impl<'a, Ticks> Replicate<'a, Ticks, Stack>
where
    Ticks: Stream<Item = ()> + ConditionalSend + 'a,
{
    /// Replicate, answering what each step did, and what went wrong, for
    /// as long as the stream is read.
    pub fn perform<Env>(
        self,
        env: &'a Env,
    ) -> impl Stream<Item = Result<Replicated, ReplicateError>> + 'a
    where
        Env: SyncEnv + Provider<Fork<RemoteSite, memory::Watch>>,
    {
        let ways = self.ways();
        let (stack, download) = (self.of, self.download);
        let mut follow = Follow::new(stack.primary(), ways, self.ticks, env);
        stream! {
            let mut merged = Merged::default();
            while let Some(next) = follow.next(merged.again()).await {
                match next {
                    Next::Tell(told) => yield told,
                    Next::Step(step) => {
                        // A tick of a replication that pulls has nothing to
                        // pull where every upstream is watched. A layer an
                        // earlier step failed to merge still waits.
                        let merges = match step.pull {
                            Take::Nothing => ways.0 && merged.waits(stack),
                            _ => true,
                        };
                        let mut done = pass(stack, env, &step, merges, &mut merged, &download).await;
                        match merged.unbegun {
                            true => follow.unmade(&step),
                            false => follow.taken(&step, &done),
                        }
                        follow.news(&mut done);
                        for item in done {
                            yield item;
                        }
                    }
                }
            }
        }
    }
}

/// The steps a replication of `branch` takes, and what it tells between
/// them, as its upstreams move and its ticks come. Each step is taken, and
/// how it ended is [told](Self::taken), before the next is asked for.
struct Follow<'a, Env> {
    branch: &'a Branch,
    env: &'a Env,
    pull: bool,
    push: bool,
    sources: SelectAll<Source<'a>>,
    /// Upstreams to watch, by target, and those a watch of is not running:
    /// never begun, refused, or ended.
    unwatched: Vec<Target>,
    unsupported: Vec<Target>,
    rewatch: Rewatch,
    owed: Owed,
    /// Whether an upstream is a local branch, which no watch follows.
    local: bool,
    /// Whether it was told that the branch waits to be migrated.
    waits: bool,
    begun: bool,
    /// What is to be done before the next event is waited for.
    ready: VecDeque<Next>,
}

impl<'a, Env> Follow<'a, Env>
where
    Env: ResolveEnv + Provider<Fork<RemoteSite, memory::Watch>>,
{
    fn new(
        branch: &'a Branch,
        (pull, push): (bool, bool),
        ticks: impl Stream<Item = ()> + ConditionalSend + 'a,
        env: &'a Env,
    ) -> Self {
        let mut sources: SelectAll<Source<'a>> = SelectAll::new();
        sources.push(source(ticks.map(|()| Event::Tick)));
        Self {
            branch,
            env,
            pull,
            push,
            sources,
            unwatched: Vec::new(),
            unsupported: Vec::new(),
            rewatch: Rewatch::default(),
            owed: Owed::default(),
            local: false,
            waits: false,
            begun: false,
            ready: VecDeque::new(),
        }
    }

    /// What to do next, `None` once nothing is left to follow. A merge that
    /// failed is to be tried again at `merge`, where nothing comes before.
    async fn next(&mut self, merge: Option<Instant>) -> Option<Next> {
        loop {
            if let Some(next) = self.ready.pop_front() {
                return Some(next);
            }
            if !self.begun {
                self.begun = true;
                self.begin().await;
                continue;
            }
            // A try that is owed does not keep the replication going: it ends
            // with its sources.
            let event = match self.owed.next().into_iter().chain(merge).min() {
                None => self.sources.next().await?,
                Some(at) => {
                    let wait = at.saturating_duration_since(Instant::now());
                    match select(self.sources.next(), Box::pin(time::sleep(wait))).await {
                        Either::Left((next, _)) => next?,
                        Either::Right(_) if self.owed.next() == Some(at) => Event::Retry,
                        Either::Right(_) => Event::Merge,
                    }
                }
            };
            self.react(event).await;
        }
    }

    /// Resolve the upstreams, watch them, and catch up once.
    async fn begin(&mut self) {
        if self.pull {
            if let Err(error) = resolve(self.branch, self.env).await {
                self.tell(Err(PullError::from(error).into()));
            }
            for upstream in self.branch.pulls().iter() {
                match upstream {
                    Upstream::Remote { .. } => self.unwatched.push(upstream.target()),
                    _ => self.local = true,
                }
            }
            self.watch().await;
        }
        // Where an upstream stands is asked again by its watch, or by the
        // host's ticks, so a try after this one does not ask.
        self.step(true, false);
    }

    /// Get ready what `event` asks for.
    async fn react(&mut self, event: Event) {
        match event {
            // A stale head is one already recorded, not one this branch
            // already took: another handle of the upstream (another branch's
            // push or pull, say) may have recorded it. Merging the recorded
            // head asks nothing of the remote, and takes nothing when the
            // branch has it.
            Event::Observed(target, Ok(Observation::Advanced(_) | Observation::Stale)) => {
                self.rewatch.delivered(&target);
                self.owed.told(&target);
                self.step(false, false);
            }
            Event::Observed(target, Ok(Observation::Diverged)) => {
                self.rewatch.delivered(&target);
                self.step(true, true);
            }
            // A head that could not be recorded may still be the remote's
            // newest, and the upstream counts as watched, so no tick asks
            // where it stands: ask now.
            Event::Observed(_, Err(error)) => {
                self.tell(Err(error.into()));
                self.step(true, true);
            }
            // The watch is begun again after a while, whether or not the host
            // ticks: a socket that dropped is not the end of following the
            // upstream. Its first state is where the upstream stands, so what
            // it took meanwhile is pulled then.
            Event::Ended(target) => {
                if !self.unwatched.contains(&target) {
                    self.unwatched.push(target.clone());
                }
                self.sources.push(self.rewatch.schedule(target.clone()));
                self.tell(Ok(Replicated::Unwatched(target)));
            }
            Event::Rewatch => self.watch().await,
            // The head a failed pull was for may never be delivered again,
            // and a tick asks nothing of an upstream that is watched.
            Event::Retry => {
                let Some((target, confirm)) = self.owed.due(Instant::now()) else {
                    return;
                };
                let pulls = self.branch.pulls();
                match pulls.iter().find(|upstream| upstream.target() == target) {
                    Some(upstream) => self.ready.push_back(Next::Step(Step {
                        pull: Take::Upstream(upstream.clone()),
                        push: self.push,
                        confirm,
                        unsure: confirm,
                        again: true,
                    })),
                    None => self.owed.forget(&target),
                }
            }
            Event::Merge => self.ready.push_back(Next::Step(Step {
                pull: Take::Nothing,
                push: self.push,
                confirm: false,
                unsure: false,
                again: true,
            })),
            Event::Tick => {
                if self.pull {
                    self.watch().await;
                }
                // The next tick asks again, as often as the host says: a try
                // before it only merges what this one learned.
                let asks = self.pull && (self.local || !self.unwatched.is_empty());
                self.ready.push_back(Next::Step(Step {
                    pull: if asks { Take::Upstreams } else { Take::Nothing },
                    push: self.push,
                    confirm: asks,
                    unsure: false,
                    again: false,
                }));
            }
        }
    }

    fn tell(&mut self, told: Result<Replicated, ReplicateError>) {
        self.ready.push_back(Next::Tell(told));
    }

    /// Pull from every upstream, where this replication pulls, and push.
    fn step(&mut self, confirm: bool, unsure: bool) {
        let pull = if self.pull {
            Take::Upstreams
        } else {
            Take::Nothing
        };
        self.ready.push_back(Next::Step(Step {
            pull,
            push: self.push,
            confirm,
            unsure,
            again: false,
        }));
    }

    /// Take note that `step` answered `done`: a pull that failed is to be
    /// tried again.
    fn taken(&mut self, step: &Step, done: &[Result<Replicated, ReplicateError>]) {
        let targets = self.targets(step);
        self.owed
            .settle(&targets, done, step.confirm, step.unsure, Instant::now());
    }

    /// Leaves out of `done` that the branch waits to be migrated where that
    /// was told: a push and a commit fail so, asking no upstream, until the
    /// application migrates the branch.
    fn news(&mut self, done: &mut Vec<Result<Replicated, ReplicateError>>) {
        let moved = |item: &_| match item {
            Ok(Replicated::Pushed(_)) => true,
            Err(error @ ReplicateError::Push(_)) => !error.awaits_migration(),
            _ => false,
        };
        self.waits &= !done.iter().any(moved);
        done.retain(|item| {
            let awaits = matches!(item, Err(error) if error.awaits_migration());
            !(awaits && replace(&mut self.waits, true))
        });
    }

    /// Take note that `step` failed before its pull: each upstream it was to
    /// pull from is still to be pulled from, and asked where it stands if the
    /// step was to ask it.
    fn unmade(&mut self, step: &Step) {
        for target in self.targets(step) {
            let confirm = step.confirm || step.unsure;
            self.owed.note(&target, false, confirm, Instant::now());
        }
    }

    /// The upstreams `step` pulls from.
    fn targets(&self, step: &Step) -> Vec<Target> {
        match &step.pull {
            Take::Nothing => Vec::new(),
            Take::Upstreams => pulled(self.branch),
            Take::Upstream(upstream) => vec![upstream.target()],
        }
    }

    /// Watch the upstreams that no watch follows.
    async fn watch(&mut self) {
        let failures = begin(
            self.branch,
            self.env,
            &mut self.unwatched,
            &mut self.unsupported,
            &mut self.rewatch,
            &mut self.sources,
        )
        .await;
        failures.into_iter().for_each(|failure| self.tell(failure));
    }
}

/// Begin a watch of each remote upstream that has none running, except
/// those whose remote cannot follow a cell and those waiting to be watched
/// again. One that cannot be begun waits, longer each time in a row.
async fn begin<'a, Env>(
    branch: &'a Branch,
    env: &'a Env,
    unwatched: &mut Vec<Target>,
    unsupported: &mut Vec<Target>,
    rewatch: &mut Rewatch,
    sources: &mut SelectAll<Source<'a>>,
) -> Vec<Result<Replicated, ReplicateError>>
where
    Env: ResolveEnv + Provider<Fork<RemoteSite, memory::Watch>>,
{
    let mut failures = Vec::new();
    for upstream in branch.pulls().iter() {
        let Upstream::Remote {
            remote,
            branch: name,
            ..
        } = upstream
        else {
            continue;
        };
        let target = upstream.target();
        if !unwatched.contains(&target) || unsupported.contains(&target) || rewatch.waiting(&target)
        {
            continue;
        }
        let watched = match remote.branch(name.clone()).open().perform(env).await {
            Ok(watched) => watched,
            Err(error) => {
                sources.push(rewatch.schedule(target));
                failures.push(Err(error.into()));
                continue;
            }
        };
        match watch(watched, env, target.clone()).await {
            Ok(events) => {
                unwatched.retain(|unwatched| unwatched != &target);
                sources.push(events);
            }
            Err(WatchRemoteBranchError::Watch(MemoryError::Rejected(Rejection::Unsupported {
                ..
            }))) => {
                unsupported.push(target);
            }
            Err(error) => {
                sources.push(rewatch.schedule(target));
                failures.push(Err(error.into()));
            }
        }
    }
    failures
}

/// The events of a watch of `branch`, ending with its end.
async fn watch<'a, Env>(
    branch: ConnectedBranch,
    env: &'a Env,
    target: Target,
) -> Result<Source<'a>, WatchRemoteBranchError>
where
    Env: ResolveEnv + Provider<Fork<RemoteSite, memory::Watch>>,
{
    let observations = branch.watch().perform(env).await?;
    let observed = target.clone();
    Ok(source(
        observations
            .map(move |observation| Event::Observed(observed.clone(), observation))
            .chain(stream::once(async move { Event::Ended(target) })),
    ))
}

/// Take `step` for a branch.
async fn sync<Env>(
    branch: &Branch,
    env: &Env,
    step: &Step,
    download: &Download,
) -> Vec<Result<Replicated, ReplicateError>>
where
    Env: ResolveEnv
        + Provider<BlobRead>
        + Provider<Fork<RemoteSite, Get>>
        + Provider<Fork<RemoteSite, Put>>
        + Provider<Fork<RemoteSite, Publish>>
        + Provider<Fork<RemoteSite, BlobImport>>
        + Provider<Fork<RemoteSite, BlobRead>>,
{
    let mut done = Vec::new();
    let mut took = false;
    let pull = match &step.pull {
        Take::Nothing => None,
        Take::Upstreams => Some(branch.pull(download.clone())),
        Take::Upstream(upstream) => {
            Some(branch.pull(download.clone()).taking_from(upstream.clone()))
        }
    };
    let pulls = pull.is_some();
    if let Some(mut pull) = pull {
        if !step.confirm {
            pull = pull.assuming_upstream();
        }
        match pull.perform(env).await {
            Ok(Some(revision)) => {
                took = true;
                done.push(Ok(Replicated::Pulled(revision)));
            }
            Ok(None) => {}
            Err(error) => done.push(Err(error.into())),
        }
    }
    if step.push && (took || !step.again) && ahead(branch) {
        // A pull just now, or a watch, knows where the upstreams stand.
        let mut push = branch.push();
        if pulls {
            push = push.assuming_upstream();
        }
        match push.perform(env).await {
            Ok(Some(revision)) => done.push(Ok(Replicated::Pushed(revision))),
            Ok(None) => {}
            Err(error) => done.push(Err(error.into())),
        }
    }
    done
}

/// The head at which a replication last merged the layers of its stack, or
/// found nothing to merge.
#[derive(Default)]
struct Merged {
    head: Option<Revision>,
    /// How long the last wait to try again was, and when it ends, where the
    /// last merge failed.
    failed: Option<(Duration, Instant)>,
    /// Whether the last step failed before its pull, as it could not read
    /// where the layers stand.
    unbegun: bool,
}

impl Merged {
    /// The merge failed: it is tried again after a wait, longer each time in a
    /// row. One made for another reason, while that is waited for, does not
    /// put it off.
    fn fail(&mut self) {
        let now = Instant::now();
        let delay = match self.failed {
            Some((_, until)) if until > now => return,
            Some((delay, _)) => (delay * 2).min(LAST_REWATCH),
            None => FIRST_REWATCH,
        };
        self.failed = Some((delay, now + spread(delay, nanoseconds())));
    }

    /// When a merge that failed is to be tried again.
    fn again(&self) -> Option<Instant> {
        self.failed.map(|(_, until)| until)
    }

    /// Whether a layer may wait to be merged at a head no merge went through
    /// at. One that a merge left with two sides, as it could not read one of
    /// them, is not asked for again until the head moves or a pull is made.
    fn waits(&self, stack: &Stack) -> bool {
        let head = stack.primary().revision();
        let durables = stack.durables();
        head != self.head
            && (durables.stale(head.as_ref()) || !durables.pinned().waiting.is_empty())
    }
}

/// Take `step` for a stack, merging the layers its primary points at two
/// revisions of when it `merges`.
///
/// A part that fails does not keep the next from being tried: a layer waits
/// for its merge whether or not there was something to pull, and what this
/// replica wrote is pushed also where nothing could be pulled.
async fn pass<Env: SyncEnv>(
    stack: &Stack,
    env: &Env,
    step: &Step,
    merges: bool,
    merged: &mut Merged,
    download: &Download,
) -> Vec<Result<Replicated, ReplicateError>> {
    let mut done = Vec::new();
    let pulls = !matches!(step.pull, Take::Nothing);
    merged.unbegun = false;
    let begun = match merges {
        true => match Pass::begin(stack, env).await {
            Ok(begun) => Some(begun),
            Err(error) => {
                merged.fail();
                merged.unbegun = true;
                done.push(Err(error.into()));
                None
            }
        },
        false => {
            // Merged since, or not to be: nothing waits to be tried again.
            merged.failed = None;
            None
        }
    };
    let served = match begun {
        Some(mut pass) => {
            let mut left = None;
            let from = match &step.pull {
                Take::Upstream(upstream) => Some(upstream.clone()),
                Take::Nothing | Take::Upstreams => None,
            };
            if pulls {
                match pass.pull(download.clone(), from, step.confirm, env).await {
                    Ok(pulled) => left = pulled,
                    Err(error) => done.push(Err(error.into())),
                }
            }
            let outcome = pass.merge(env).await;
            match outcome {
                Ok(LayersMerged { head, pointed }) => {
                    if pointed {
                        left = head.clone();
                    }
                    merged.head = head;
                    merged.failed = None;
                    done.extend(left.map(|head| Ok(Replicated::Pulled(head))));
                }
                Err(error) => {
                    merged.fail();
                    done.extend(left.map(|head| Ok(Replicated::Pulled(head))));
                    done.push(Err(error.into()));
                }
            }
            pass.served()
        }
        None => None,
    };
    let took = done.iter().any(Result::is_ok);
    if step.push && (took || !step.again) && ahead(stack.primary()) {
        // A pull just now, or a watch, knows where the upstreams stand.
        match push(stack, served.as_ref(), !pulls, env).await {
            Ok(Some(revision)) => done.push(Ok(Replicated::Pushed(revision))),
            Ok(None) => {}
            Err(error) => done.push(Err(error.into())),
        }
    }
    if let Err(error) = record(stack, env).await {
        done.push(Err(error.into()));
    }
    done
}

/// Whether the branch holds a head some upstream it pushes to was not last
/// in sync at.
fn ahead(branch: &Branch) -> bool {
    let Some(head) = branch.revision() else {
        return false;
    };
    branch
        .pushes()
        .iter()
        .any(|upstream| upstream.tree() != Some(&head.tree))
}

#[cfg(test)]
mod stack_tests;

#[cfg(test)]
mod spread_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Duration, FIRST_RETRY, Instant, LAST_RETRY, Owed, spread};
    use crate::{PullError, ReplicateError, Target};

    /// A wait is moved to somewhere in its second half, never past it, so
    /// watches ended together are begun again apart.
    #[dialog_common::test]
    fn it_spreads_a_wait_over_its_second_half() {
        let wait = Duration::from_secs(8);
        for seed in [0, 1, 1_999, 4_000, 3_999, u32::MAX] {
            let spread = spread(wait, seed);
            assert!(spread >= wait / 2 && spread <= wait, "{seed}: {spread:?}");
        }
        assert_ne!(spread(wait, 1), spread(wait, 2_001));
    }

    fn upstream(name: &str) -> Target {
        Target::Local(name.into())
    }

    /// How long after `now` the next try is, which is a spread wait.
    fn wait(owed: &Owed, now: Instant) -> Option<Duration> {
        owed.next().map(|at| at.saturating_duration_since(now))
    }

    fn assert_waits(owed: &Owed, now: Instant, whole: Duration) {
        let waits = wait(owed, now).expect("a try is owed");
        assert!(
            waits >= whole / 2 && waits <= whole,
            "{waits:?} of {whole:?}"
        );
    }

    /// A pull that goes on failing is tried again after a wait that doubles
    /// up to the longest. A pull made meanwhile for another reason does not
    /// put the try off, and a branch whose pulls end well waits for nothing.
    #[dialog_common::test]
    fn it_waits_longer_each_time_a_pull_fails_again() {
        let main = upstream("main");
        let mut now = Instant::now();
        let mut owed = Owed::default();
        owed.note(&main, true, false, now);
        assert_eq!(owed.next(), None, "nothing is owed");

        let mut whole = FIRST_RETRY;
        for _ in 0..40 {
            owed.note(&main, false, false, now);
            assert_waits(&owed, now, whole);
            let at = owed.next();
            assert_eq!(owed.due(now), None, "not yet");
            owed.note(&main, false, false, now);
            assert_eq!(owed.next(), at, "one wait at a time");
            now = at.expect("a try is owed");
            assert_eq!(owed.due(now), Some((main.clone(), false)));
            whole = (whole * 2).min(LAST_RETRY);
        }
        assert_eq!(whole, LAST_RETRY);
        owed.note(&main, true, false, now);
        assert_eq!(owed.next(), None);
    }

    /// An upstream cannot be read for 47 to 60 seconds, then a pull made for
    /// another reason, before the next try, ends well, and then one fails
    /// again: that is one failure, and it is tried again after the shortest
    /// wait.
    #[dialog_common::test]
    fn it_starts_over_once_a_pull_ends_well_while_a_try_is_waited_for() {
        let main = upstream("main");
        for seconds in [30, 47, 52, 60] {
            let begun = Instant::now();
            let readable = begun + Duration::from_secs(seconds);
            let mut now = begun;
            let mut owed = Owed::default();
            owed.note(&main, false, false, now);
            while let Some(at) = owed.next().filter(|at| *at < readable) {
                now = at;
                owed.note(&main, false, false, now);
            }
            now = readable;
            assert!(wait(&owed, now).is_some(), "the next try is waited for");

            owed.note(&main, true, false, now);
            assert_eq!(owed.next(), None, "{seconds}: nothing is owed");
            owed.note(&main, false, false, now);
            assert_waits(&owed, now, FIRST_RETRY);
        }
    }

    /// One of three upstreams can never be pulled from. A pull from a healthy
    /// one that fails once is tried again after the shortest wait, however
    /// long the broken one has been failing, and its waits go on as they
    /// were.
    #[dialog_common::test]
    fn it_holds_up_no_upstream_for_another() {
        let targets = ["broken", "main", "other"].map(upstream);
        let [broken, main, _] = &targets;
        let refused = |unreached: &[&Target]| {
            let unreached = unreached.iter().map(|target| {
                let branch = "broken".to_string();
                ((*target).clone(), PullError::BranchHasNoUpstream { branch })
            });
            let partial = PullError::Partial {
                landed: None,
                unreached: unreached.collect(),
            };
            [Err(ReplicateError::Pull(partial))]
        };
        for seconds in [40, 70] {
            let begun = Instant::now();
            let mut now = begun;
            let mut owed = Owed::default();
            owed.settle(&targets, &refused(&[broken]), false, false, now);
            while now < begun + Duration::from_secs(seconds) {
                now = owed.next().expect("the broken one is owed");
                assert_eq!(owed.due(now), Some((broken.clone(), false)));
                owed.note(broken, false, false, now);
            }
            let next = owed.next().expect("the broken one is owed");
            assert!(next > now + FIRST_RETRY * 2, "it waits long by now");

            owed.settle(&targets, &refused(&[broken, main]), false, false, now);
            assert_waits(&owed, now, FIRST_RETRY);
            now = owed.next().expect("the healthy one is owed");
            assert_eq!(owed.due(now), Some((main.clone(), false)));
            owed.note(main, true, false, now);
            assert_eq!(owed.next(), Some(next), "the broken one waits as before");
        }

        // Where nothing landed, the pull answers with one of its failures.
        let mut owed = Owed::default();
        let now = Instant::now();
        let branch = "main".to_string();
        let done = [Err(PullError::BranchHasNoUpstream { branch }.into())];
        owed.settle(&targets, &done, false, false, now);
        assert_eq!(owed.0.len(), 3);
        owed.settle(&targets, &[], false, false, now);
        assert_eq!(owed.next(), None);
    }

    /// Where an upstream was to be asked where it stands, a pull that did not
    /// ask leaves that owed, unless its watch said it meanwhile.
    #[dialog_common::test]
    fn it_owes_the_question_until_it_is_answered() {
        let main = upstream("main");
        let now = Instant::now();
        let mut owed = Owed::default();
        owed.note(&main, false, true, now);
        owed.note(&main, true, false, now);
        let at = owed.next().expect("the question is owed");
        assert_eq!(owed.due(at), Some((main.clone(), true)));
        owed.note(&main, true, true, at);
        assert_eq!(owed.next(), None);

        owed.note(&main, false, true, now);
        owed.told(&upstream("other"));
        owed.note(&main, true, false, now);
        assert!(owed.next().is_some(), "that was another one's head");
        owed.told(&main);
        owed.note(&main, true, false, now);
        assert_eq!(owed.next(), None);
    }
}

#[cfg(all(
    test,
    any(feature = "integration-tests", feature = "web-integration-tests")
))]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Replicated;
    use crate::helpers::{Failing, connect};
    use crate::stack::sync_race_tests::{all as notes_said, held, note, notes};
    use crate::{
        Branch, LayerDeclaration, LayerType, PublishError, PullError, ReplicateError,
        RepositoryExt as _, ResolveEnv, Revision, SiteAddress,
    };
    use anyhow::{Result, bail};
    use dialog_common::Blake3Hash;
    use dialog_common::time::{self, Duration};
    use dialog_corpus::{Fact, Instruction, Value};
    use dialog_effects::authority::Attest;
    use dialog_peer::helpers::{test_session_with_peer, unique_name};
    use dialog_remote_ucan::UcanAddress;
    use dialog_remote_ucan::helpers::UcanServiceAddress;
    // Only what a test's attribute names, which provisions the service
    // natively: the browser half of a test never sees it.
    #[cfg(not(target_arch = "wasm32"))]
    use dialog_remote_ucan::helpers::Fault;
    use futures_util::future::{Either, join, select};
    use futures_util::{Stream, StreamExt as _, pin_mut, stream};
    use std::future::poll_fn;
    use std::pin::Pin;
    use std::task::Poll;
    use tokio::sync::mpsc::unbounded_channel;

    async fn commit<Env: ResolveEnv>(branch: &Branch, name: &str, env: &Env) -> Result<Revision> {
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "user/name".parse()?,
                    of: format!("user:{name}").parse()?,
                    is: Value::String(name.into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(env)
            .await?;
        Ok(branch.revision().expect("a commit leaves a head"))
    }

    /// What `future` answers where it is ready, polled once.
    async fn poll_once<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
        poll_fn(|context| {
            Poll::Ready(match Pin::new(&mut *future).poll(context) {
                Poll::Ready(answer) => Some(answer),
                Poll::Pending => None,
            })
        })
        .await
    }

    /// The next thing replication did, which must have gone right.
    async fn next(
        events: &mut (impl Stream<Item = Result<Replicated, ReplicateError>> + Unpin),
    ) -> Result<Replicated> {
        match events.next().await {
            Some(Ok(done)) => Ok(done),
            Some(Err(error)) => bail!("replication failed: {error}"),
            None => bail!("replication ended"),
        }
    }

    /// Two branches of one repository tracking one branch at the service:
    /// a writer that pushes to it, and a mirror that replicates from it.
    macro_rules! rig {
        ($operator:ident, $profile:ident, $site:expr, $writer:ident, $mirror:ident) => {
            let ($operator, $profile) = test_session_with_peer().await;
            let repo = $profile
                .space(unique_name("replicate"))
                .create()
                .perform(&$operator)
                .await?;
            let chain = repo
                .access()
                .claim(&repo)
                .delegate($profile.did())
                .perform(&$operator)
                .await?;
            $profile.access().save(chain).perform(&$operator).await?;
            let origin = connect("origin", $site, repo.did(), &$operator).await?;
            let remote = origin.branch("main").open().perform(&$operator).await?;
            let $writer = repo.branch("main").open().perform(&$operator).await?;
            $writer
                .set_upstream(remote.clone())
                .perform(&$operator)
                .await?;
            let $mirror = repo.branch("mirror").open().perform(&$operator).await?;
            $mirror.set_upstream(remote).perform(&$operator).await?;
        };
    }

    /// Where the service has a socket, a branch replicating from it is
    /// told of each head its upstream takes: with no ticks at all, a push
    /// after replication began still reaches it.
    #[dialog_common::test]
    async fn it_replicates_what_a_watched_upstream_delivers(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);

        let first = commit(&writer, "first", &operator).await?;
        writer.push().perform(&operator).await?;

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .pull()
            .perform(&operator);
        pin_mut!(events);
        let Replicated::Pulled(caught_up) = next(&mut events).await? else {
            bail!("expected the mirror to catch up first");
        };
        assert_eq!(caught_up.tree, first.tree, "it catches up as it begins");

        let second = commit(&writer, "second", &operator).await?;
        writer.push().perform(&operator).await?;
        let Replicated::Pulled(delivered) = next(&mut events).await? else {
            bail!("expected the delivered head pulled");
        };
        assert_eq!(delivered.tree, second.tree, "the watch delivers the push");
        assert_eq!(mirror.revision().map(|head| head.tree), Some(second.tree));
        Ok(())
    }

    /// A commit that lands while a delivered head is being pulled refuses
    /// that pull. The head is pulled again and the commit pushed, though no
    /// other replica publishes, so the watch delivers nothing more, and the
    /// host does not tick.
    #[dialog_common::test]
    async fn it_pulls_a_delivered_head_again_after_a_commit_got_in_the_way(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);
        commit(&writer, "base", &operator).await?;
        writer.push().perform(&operator).await?;

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .perform(&operator);
        pin_mut!(events);
        next(&mut events).await?;

        // Where the upstream stood as the watch began is read here: it would
        // be pulled after the refused head otherwise, and hide that nothing
        // else pulls it.
        for _ in 0..50 {
            assert!(poll_once(&mut events.next()).await.is_none(), "it rests");
            time::sleep(Duration::from_millis(10)).await;
        }

        // The pull waits for the lock behind the commit, which so lands
        // between the pull's reading of the head and its moving it. A pull
        // that had not read it yet lands, and the race is set up again.
        let mut mine = Vec::new();
        for round in 0..20 {
            let delivered = commit(&writer, &format!("theirs{round}"), &operator).await?;
            let writing = mirror.writer();
            let held = writing.lock().await;
            let name = format!("mine{round}");
            let mut committing = Box::pin(commit(&mirror, &name, &operator));
            assert!(poll_once(&mut committing).await.is_none(), "it waits");
            writer.push().perform(&operator).await?;
            for _ in 0..50 {
                assert!(poll_once(&mut events.next()).await.is_none(), "it waits");
                time::sleep(Duration::from_millis(10)).await;
            }
            drop(held);
            let (committed, first) = join(committing, events.next()).await;
            mine.push((committed?, delivered));
            if matches!(
                &first,
                Some(Err(ReplicateError::Pull(PullError::Publish(
                    PublishError::VersionMismatch { .. }
                ))))
            ) {
                break;
            }
            assert!(matches!(first, Some(Ok(_))), "{first:?}");
        }
        assert!(mine.len() < 20, "no commit got in the way of a pull");

        // What the refused pull was for is taken, and the commit sent.
        let settled = Box::pin(async {
            loop {
                match events.next().await {
                    Some(Ok(Replicated::Pushed(head))) => break Some(head),
                    Some(_) => {}
                    None => break None,
                }
            }
        });
        let pushed = match select(settled, Box::pin(time::sleep(Duration::from_secs(20)))).await {
            Either::Left((Some(pushed), _)) => pushed,
            _ => bail!("the branch neither pulled nor pushed again"),
        };
        assert_eq!(mirror.revision(), Some(pushed.clone()));
        writer
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(
            writer.revision().map(|head| head.tree),
            Some(pushed.tree),
            "the writer had nothing the mirror did not take"
        );
        Ok(())
    }

    /// A head cannot be read for some seconds, so the wait for the next try
    /// has grown to seconds. The next head is pulled as it is delivered. The
    /// one after it fails once: it is taken after the shortest wait, and not
    /// after what was left of the long one.
    #[dialog_common::test]
    async fn it_takes_a_head_soon_that_failed_once_after_a_long_failure(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);
        commit(&writer, "base", &operator).await?;
        writer.push().perform(&operator).await?;
        mirror
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        // With a commit of its own every pull merges, and so reads the tree.
        commit(&mirror, "mine", &operator).await?;

        let env = Failing::new(operator.clone());
        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .pull()
            .perform(&env);
        pin_mut!(events);

        let first = commit(&writer, "first", &operator).await?;
        env.fail(Blake3Hash::from(*first.tree.hash()));
        writer.push().perform(&operator).await?;
        // The waits between these add up to some three seconds at the least,
        // and the next is as long again.
        let mut failures = 0;
        while failures < 7 {
            match events.next().await {
                Some(Err(ReplicateError::Pull(_))) => failures += 1,
                Some(Ok(_)) => {}
                other => bail!("the head cannot be read: {other:?}"),
            }
        }

        commit(&writer, "second", &operator).await?;
        writer.push().perform(&operator).await?;
        let Replicated::Pulled(_) = next(&mut events).await? else {
            bail!("expected the next head to be pulled");
        };

        let third = commit(&writer, "third", &operator).await?;
        env.fail(Blake3Hash::from(*third.tree.hash()));
        writer.push().perform(&operator).await?;
        let Some(Err(ReplicateError::Pull(_))) = events.next().await else {
            bail!("expected the head to fail once");
        };
        env.heal();
        let soon = Box::pin(time::sleep(Duration::from_millis(1_500)));
        match select(events.next(), soon).await {
            Either::Left((Some(Ok(Replicated::Pulled(_))), _)) => Ok(()),
            Either::Left((other, _)) => bail!("expected the head to be pulled: {other:?}"),
            Either::Right(_) => bail!("the head is waited for as long as the one before"),
        }
    }

    /// Everything replication answers until it ends, which it does soon.
    async fn all(
        events: impl Stream<Item = Result<Replicated, ReplicateError>>,
    ) -> Result<Vec<Result<Replicated, ReplicateError>>> {
        let wait = Box::pin(time::sleep(Duration::from_secs(20)));
        match select(Box::pin(events.collect::<Vec<_>>()), wait).await {
            Either::Left((done, _)) => Ok(done),
            Either::Right(_) => bail!("replication goes on though its ticks ended"),
        }
    }

    /// `count` ticks, `apart` from each other, and then no more.
    fn ticks(count: usize, apart: Duration) -> impl Stream<Item = ()> {
        stream::iter(0..count).then(move |_| time::sleep(apart))
    }

    /// While the endpoint is away, a tick sends the branch's own commit once:
    /// a pull that failed is tried again, and that sends nothing.
    #[dialog_common::test]
    async fn it_pushes_once_a_tick_while_pulls_fail() -> Result<()> {
        let away = SiteAddress::Ucan(UcanAddress::new("http://127.0.0.1:9"));
        rig!(operator, profile, away, _writer, mirror);
        commit(&mirror, "mine", &operator).await?;
        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .every(ticks(4, Duration::from_millis(400)))
            .perform(&operator);
        let done = all(events).await?;
        let pushes = done
            .iter()
            .filter(|item| matches!(item, Err(ReplicateError::Push(_))));
        assert_eq!(pushes.count(), 5, "as it began, and each tick: {done:?}");
        let pulls = done
            .iter()
            .filter(|item| matches!(item, Err(ReplicateError::Pull(_))));
        assert_eq!(pulls.count(), 5, "{done:?}");
        Ok(())
    }

    /// Once the ticks have ended and nothing is watched, replication ends,
    /// though a pull failed and would be tried again.
    #[dialog_common::test]
    async fn it_ends_with_its_ticks_while_a_pull_fails(service: UcanServiceAddress) -> Result<()> {
        let site = SiteAddress::Ucan(UcanAddress::new(&service.endpoint));
        rig!(operator, profile, site.clone(), writer, mirror);
        let base = commit(&writer, "base", &operator).await?;
        writer.push().perform(&operator).await?;
        commit(&mirror, "mine", &operator).await?;

        // A head whose tree is held nowhere.
        let mut head = base;
        head.tree = crate::TreeReference::from([7u8; 32]);
        head.signature = Attest::new(head.payload()).perform(&operator).await?;
        let did = writer.subject().did().clone();
        let origin = connect("origin", site, did, &operator).await?;
        let remote = origin.branch("main").open().perform(&operator).await?;
        remote.fetch().perform(&operator).await?;
        remote.publish(head).perform(&operator).await?;

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .pull()
            .every(ticks(2, Duration::from_millis(1)))
            .perform(&operator);
        let done = all(events).await?;
        assert!(
            done.iter()
                .any(|item| matches!(item, Err(ReplicateError::Pull(_)))),
            "the head cannot be read: {done:?}"
        );
        Ok(())
    }

    /// A push refused because the upstream moved on is made again once the
    /// head it moved to is delivered.
    #[dialog_common::test]
    async fn it_pushes_again_after_the_upstream_moved_on(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);
        commit(&writer, "base", &operator).await?;
        writer.push().perform(&operator).await?;

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .every(stream::iter([(), ()]).chain(stream::pending()))
            .perform(&operator);
        pin_mut!(events);
        next(&mut events).await?;

        // Nothing is read of the watch until the ticks have pushed.
        commit(&mirror, "mine", &operator).await?;
        commit(&writer, "theirs", &operator).await?;
        writer.push().perform(&operator).await?;
        let pushed = loop {
            match events.next().await {
                Some(Ok(Replicated::Pushed(head))) => break head,
                Some(_) => {}
                None => bail!("replication ended"),
            }
        };
        writer
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(writer.revision().map(|head| head.tree), Some(pushed.tree));
        Ok(())
    }

    /// Where the service has no socket, the upstream cannot be watched, and
    /// a branch replicating from it pulls on the host's ticks instead; on
    /// a tick it also pushes what it committed.
    #[dialog_common::test]
    async fn it_replicates_on_ticks_where_the_upstream_cannot_be_watched(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site = SiteAddress::Ucan(UcanAddress::new(&service.endpoint));
        rig!(operator, profile, site, writer, mirror);

        let (tick, ticks) = unbounded_channel::<()>();
        let ticks = stream::unfold(ticks, |mut ticks| async move {
            ticks.recv().await.map(|tick| (tick, ticks))
        });
        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .every(ticks)
            .perform(&operator);
        pin_mut!(events);

        let pushed = commit(&writer, "elsewhere", &operator).await?;
        writer.push().perform(&operator).await?;
        tick.send(())?;
        let Replicated::Pulled(pulled) = next(&mut events).await? else {
            bail!("expected the tick to pull");
        };
        assert_eq!(pulled.tree, pushed.tree);

        let mine = commit(&mirror, "here", &operator).await?;
        tick.send(())?;
        let Replicated::Pushed(reached) = next(&mut events).await? else {
            bail!("expected the tick to push");
        };
        assert_eq!(reached.tree, mine.tree);
        Ok(())
    }

    /// A branch replicating from a watched upstream follows it again after
    /// the connection carrying the watch is cut, with no ticks at all: the
    /// watch is begun again on its own, and a head pushed while it was
    /// down is pulled.
    #[dialog_common::test(
        fault = Fault::Cut {
            after: Duration::from_millis(300),
            times: 1,
        }
    )]
    async fn it_follows_an_upstream_again_after_its_connection_is_cut(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);

        let first = commit(&writer, "first", &operator).await?;
        writer.push().perform(&operator).await?;

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .pull()
            .perform(&operator);
        pin_mut!(events);
        let Replicated::Pulled(caught_up) = next(&mut events).await? else {
            bail!("expected the mirror to catch up first");
        };
        assert_eq!(caught_up.tree, first.tree);

        // The connection carrying the watch is cut.
        loop {
            if let Replicated::Unwatched(_) = next(&mut events).await? {
                break;
            }
        }

        let second = commit(&writer, "second", &operator).await?;
        writer.push().perform(&operator).await?;
        loop {
            match next(&mut events).await? {
                Replicated::Pulled(head) if head.tree == second.tree => break,
                _ => {}
            }
        }
        assert_eq!(mirror.revision().map(|head| head.tree), Some(second.tree));
        Ok(())
    }

    /// A push whose publish landed at the remote but whose answer was lost
    /// with its connection is found to have landed by the next push, which
    /// then has nothing to send, and a branch pulling from the upstream
    /// takes the head.
    #[dialog_common::test(fault = Fault::LosePublish { times: 1 })]
    async fn it_heals_a_push_whose_answer_was_lost(service: UcanServiceAddress) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);

        let head = commit(&writer, "lost", &operator).await?;
        let lost = writer.push().perform(&operator).await;
        assert!(lost.is_err(), "the push's answer was lost: {lost:?}");

        let pushed = writer.push().perform(&operator).await?;
        assert_eq!(pushed.map(|pushed| pushed.tree), Some(head.tree.clone()));
        mirror
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(mirror.revision().map(|pulled| pulled.tree), Some(head.tree));
        Ok(())
    }

    /// A service whose clock reads ten minutes behind this one refuses
    /// the first invocation it is sent as issued too far ahead. The refusal
    /// says what its clock read, and the branch's push and the mirror's
    /// pull go through, stamped by the service's clock.
    #[dialog_common::test(clock_offset = -600i64)]
    async fn it_pushes_and_pulls_through_a_service_whose_clock_differs(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);

        let head = commit(&writer, "skewed", &operator).await?;
        writer.push().perform(&operator).await?;
        mirror
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        assert_eq!(mirror.revision().map(|pulled| pulled.tree), Some(head.tree));
        Ok(())
    }

    /// A watch over the socket of a service whose clock reads ten minutes
    /// ahead is begun, the refusal of its first invocation having said
    /// what the clock read, and delivers what is pushed after.
    #[dialog_common::test(clock_offset = 600i64)]
    async fn it_watches_an_upstream_whose_service_clock_differs(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);

        let events = mirror
            .replicate(crate::Download::MinimalRanges)
            .pull()
            .perform(&operator);
        pin_mut!(events);
        let pushed = commit(&writer, "ahead", &operator).await?;
        writer.push().perform(&operator).await?;
        loop {
            match next(&mut events).await? {
                Replicated::Pulled(head) if head.tree == pushed.tree => break,
                _ => {}
            }
        }
        Ok(())
    }

    /// A push onto a remote that moved since this replica last read it,
    /// made without asking the remote first, is refused as not a
    /// fast-forward that names the head the remote holds, as the remote's
    /// conflict said. That head is recorded, verified, so the pull that
    /// rebases onto it asks the remote for nothing, and the push after it
    /// lands.
    #[dialog_common::test]
    async fn it_learns_where_the_remote_is_from_a_conflicting_push(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site = SiteAddress::Ucan(UcanAddress::new(&service.endpoint));
        rig!(operator, profile, site.clone(), writer, _mirror);
        commit(&writer, "base", &operator).await?;
        writer.push().perform(&operator).await?;

        // Another replica of the space, which last read the remote here.
        let replica = profile
            .space(unique_name("conflicting"))
            .open()
            .perform(&operator)
            .await?;
        let origin = connect("origin", site, writer.subject().did().clone(), &operator).await?;
        let theirs = replica.branch("main").open().perform(&operator).await?;
        theirs
            .set_upstream(origin.branch("main").open().perform(&operator).await?)
            .perform(&operator)
            .await?;
        theirs
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;

        let ahead = commit(&writer, "ahead", &operator).await?;
        writer.push().perform(&operator).await?;

        commit(&theirs, "theirs", &operator).await?;
        let refused = theirs.push().assuming_upstream().perform(&operator).await;
        assert!(
            matches!(
                &refused,
                Err(crate::PushError::NonFastForward { actual: Some(tree), .. })
                    if *tree == ahead.tree
            ),
            "the refusal names the remote's head: {refused:?}"
        );

        theirs
            .pull(crate::Download::MinimalRanges)
            .assuming_upstream()
            .perform(&operator)
            .await?;
        theirs.push().perform(&operator).await?;
        Ok(())
    }

    /// A stack replicating from a watched upstream merges a durable layer
    /// that it and a peer both wrote, as it begins and at each head the watch
    /// delivers, with no ticks at all.
    #[dialog_common::test]
    async fn it_merges_a_layer_a_watched_upstream_delivers(
        service: UcanServiceAddress,
    ) -> Result<()> {
        let site =
            SiteAddress::Ucan(UcanAddress::new(&service.endpoint).with_socket(&service.socket));
        rig!(operator, profile, site, writer, mirror);
        writer
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        writer.push().perform(&operator).await?;
        let download = || crate::Download::MinimalRanges;
        mirror.pull(download()).perform(&operator).await?;
        let theirs = writer.stack().perform(&operator).await?;
        let ours = mirror.stack().perform(&operator).await?;
        theirs.assert(note("theirs")).perform(&operator).await?;
        theirs.sync(download()).perform(&operator).await?;
        ours.assert(note("ours")).perform(&operator).await?;

        let events = ours.replicate(download()).pull().perform(&operator);
        pin_mut!(events);
        let Replicated::Pulled(_) = next(&mut events).await? else {
            bail!("expected the stack to catch up first");
        };
        assert_eq!(
            held(&ours, &operator).await?,
            [notes_said()[1], notes_said()[2]]
        );

        theirs.assert(note("between")).perform(&operator).await?;
        theirs.sync(download()).perform(&operator).await?;
        let Replicated::Pulled(head) = next(&mut events).await? else {
            bail!("expected the delivered head pulled");
        };
        assert_eq!(held(&ours, &operator).await?, notes_said());
        assert_eq!(ours.primary().revision(), Some(head));
        Ok(())
    }
}
