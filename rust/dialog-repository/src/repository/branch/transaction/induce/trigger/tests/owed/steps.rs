//! What a save writes, one step at a time: how often it waits for the store,
//! and what a process that ends between any two of its writes leaves behind
//! (#2305).

use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::Poll;

use dialog_common::time::{Duration, sleep};

use super::once::{effected, minted_as};
use super::*;
use crate::CHANNEL;

/// How long a save is left to run between two looks at whether it goes on,
/// and how many looks in a row must find that it does not.
const LOOK: Duration = Duration::from_millis(1);
const STILL: usize = 10;

/// An env that holds each write, and each read of a cell, until the save can
/// go no further without one. What it holds then is one step.
#[derive(Clone)]
struct Steps<P> {
    inner: P,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    /// Whether anything is held at all.
    on: bool,
    /// Moves with every effect begun or ended.
    moves: u64,
    /// How many effects run, those held left out.
    running: usize,
    held: Vec<(String, oneshot::Sender<()>)>,
}

/// An effect that runs, until it is answered or dropped.
struct Running(Arc<Mutex<State>>);

impl Running {
    fn begin(state: &Arc<Mutex<State>>) -> Self {
        let mut now = state.lock();
        now.moves += 1;
        now.running += 1;
        Self(Arc::clone(state))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut now = self.0.lock();
        now.moves += 1;
        now.running -= 1;
    }
}

impl<P> Steps<P> {
    fn new(inner: P) -> Self {
        Self {
            inner,
            state: Arc::default(),
        }
    }

    /// Run `save` until it is done, or waits for what is held alone.
    async fn settle<W: Future + Unpin>(&self, save: &mut W) -> Option<W::Output> {
        let mut still = 0;
        let mut last = self.state.lock().moves;
        while still < STILL {
            let polled = poll_fn(|cx| Poll::Ready(Pin::new(&mut *save).poll(cx))).await;
            if let Poll::Ready(done) = polled {
                return Some(done);
            }
            sleep(LOOK).await;
            let state = self.state.lock();
            let waits = state.running == 0 && state.moves == last && !state.held.is_empty();
            still = if waits { still + 1 } else { 0 };
            last = state.moves;
        }
        None
    }

    /// What is held, by name.
    fn held(&self) -> Vec<String> {
        let state = self.state.lock();
        let mut held: Vec<_> = state.held.iter().map(|(name, _)| name.clone()).collect();
        held.sort();
        held
    }

    /// Let through what is held and has a name `through` takes.
    fn let_through(&self, through: impl Fn(&str) -> bool) {
        let mut state = self.state.lock();
        state.moves += 1;
        for (name, make) in take(&mut state.held) {
            if through(&name) {
                let _ = make.send(());
            } else {
                state.held.push((name, make));
            }
        }
    }

    /// Run `save` to its end and say each step it waited for.
    async fn steps<T>(&self, save: impl Future<Output = Result<T>>) -> Result<Vec<Vec<String>>> {
        let mut save = pin!(save);
        self.state.lock().on = true;
        let mut steps = Vec::new();
        let done = loop {
            if let Some(done) = self.settle(&mut save).await {
                break done;
            }
            steps.push(self.held());
            self.let_through(|_| true);
        };
        self.state.lock().on = false;
        done?;
        Ok(steps)
    }

    /// End `save` in its step `at` (counted from 0), once what `through`
    /// takes of that step was made.
    async fn end<T>(
        &self,
        save: impl Future<Output = Result<T>>,
        at: usize,
        through: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let mut save = pin!(save);
        self.state.lock().on = true;
        for _ in 0..at {
            let done = self.settle(&mut save).await;
            anyhow::ensure!(done.is_none(), "the save ended before its step {at}");
            self.let_through(|_| true);
        }
        let done = self.settle(&mut save).await;
        anyhow::ensure!(done.is_none(), "the save ended before its step {at}");
        let left = self.held().iter().any(|name| !through(name));
        self.let_through(through);
        if left {
            let done = self.settle(&mut save).await;
            anyhow::ensure!(done.is_none(), "the save ended with a write not made");
        }
        Ok(())
    }
}

impl<P: Holds> Holds for Steps<P> {
    fn held(&self, key: &str) -> Option<Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Steps<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let of = &input as &dyn Any;
        let name = if of.is::<nodes::Write<CorpusNode>>() {
            Some("write nodes".to_string())
        } else if let Some(read) = of.downcast_ref::<Capability<Resolve>>() {
            Some(format!("read {}", CellScope::of(read).cell))
        } else {
            let write = of.downcast_ref::<Capability<Publish>>();
            write.map(|write| format!("write {}", CellScope::of(write).cell))
        };
        let made = name.and_then(|name| {
            let mut state = self.state.lock();
            state.on.then(|| {
                let (make, made) = oneshot::channel();
                state.moves += 1;
                state.held.push((name, make));
                made
            })
        });
        let Some(made) = made else {
            return match self.inner.execute(input).into_now() {
                Ok(answer) => Resume::now(answer),
                Err(later) => {
                    let running = Running::begin(&self.state);
                    Resume::later(async move {
                        let _running = running;
                        later.await
                    })
                }
            };
        };
        Resume::later(async move {
            let _ = made.await;
            let _running = Running::begin(&self.state);
            self.inner.execute(input).await
        })
    }
}

/// By what a save is made.
#[derive(Clone, Copy, Debug, PartialEq)]
enum By {
    /// A transaction of the branch, which reads no layer.
    Branch,
    /// A transaction of a stack.
    Transaction,
    /// `Stack::assert`, as a click in a page is.
    Assert,
}

const BY: [By; 3] = [By::Branch, By::Transaction, By::Assert];

/// Save `changes`, stored in the layers they name, on `branch`, and in the
/// loopback `commands`.
async fn save<S: PeerSpace>(
    branch: &Branch,
    stack: &Stack,
    env: &Steps<Peer<S, Session>>,
    by: By,
    changes: Changes,
    commands: Option<Changes>,
) -> Result<()> {
    match (by, commands) {
        (By::Branch, _) => {
            let commit = branch.transaction().assert(changes).commit();
            commit.publish().perform(env).await?;
        }
        (By::Transaction, None) => {
            let commit = stack.transaction().assert(changes).commit();
            commit.publish().perform(env).await?;
        }
        (By::Transaction, Some(commands)) => {
            let transaction = stack.transaction().assert(changes).dispatch(commands);
            transaction.commit().publish().perform(env).await?;
        }
        (By::Assert, None) => {
            stack.assert(changes).perform(env).await?;
        }
        (By::Assert, Some(commands)) => {
            stack.invoke(commands).perform(env).await?;
        }
    }
    Ok(())
}

/// The branch `name` with an effect stored in the primary that reads
/// `cmd/done` in `layer`, and titles for three documents.
async fn reading<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    layer: &str,
) -> Result<Branch> {
    if layer == PRIMARY {
        return effected(repo, operator, name, None).await;
    }
    listening(repo, operator, name, &["doc:1", "doc:2", "doc:3"]).await
}

/// What woke a rule is written beside the blocks, so a save that wakes one
/// waits for the store as often as one that wakes none: for the watermark,
/// the blocks, the head and the watermark. One into a durable layer waits
/// once more, for the blocks of that layer.
async fn waits<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let steps = |layer: &str, woken: bool| {
        let mut steps = vec![vec!["read induction"]];
        if layer == NOTES {
            steps.push(vec!["write nodes"]);
        }
        steps.push(match woken {
            true => vec!["write nodes", "write owed"],
            false => vec!["write nodes"],
        });
        steps.extend([vec!["write revision"], vec!["write induction"]]);
        steps
    };
    for by in BY {
        for layer in [PRIMARY, NOTES, CHANNEL] {
            if by == By::Branch && layer != PRIMARY {
                continue;
            }
            let name = format!("{by:?}-{}", layer.replace(':', "-"));
            let place = if layer == CHANNEL { PRIMARY } else { layer };
            reading(&repo, &operator, &name, place).await?;
            let env = Steps::new(operator.clone());
            let branch = repo.branch(&name).open().perform(&env).await?;
            if layer == CHANNEL {
                let var = |name: &str| json!({ "?": { "name": name } });
                let told: InductiveRule = serde_json::from_value(json!({
                    "assert!": { "with": { "told": text("log/told", None) } },
                    "when": [{
                        "assert": { "with": { "tell": text("cmd/tell", Some(CHANNEL)) } },
                        "where": { "this": var("this"), "tell": var("told") }
                    }]
                }))?;
                stacked!(branch, &env, told);
            }
            let stack = branch.stack().perform(&env).await?;
            for at in 0..4 {
                for woken in [true, false] {
                    let case = format!("{name} {at} {woken}");
                    let of = format!("doc:{}", at + 1);
                    let (mut changes, mut commands) = (Changes::new(), None);
                    match (layer, woken) {
                        (CHANNEL, true) => {
                            let mut tell = Changes::new();
                            let is = Value::String(format!("a{at}"));
                            let one = Cardinality::One;
                            tell.associate("cmd/tell".parse()?, of.parse()?, is, one);
                            commands = Some(tell);
                        }
                        (_, true) => changes = write(place, "cmd/done", &of, "a")?,
                        (_, false) => changes = write(place, "doc/body", &of, "b")?,
                    }
                    let saving = save(&branch, &stack, &env, by, changes, commands);
                    let took = env.steps(saving).await?;
                    // The first saves of a handle read the store.
                    if at > 0 {
                        assert_eq!(took, steps(place, woken), "{case}");
                    }
                }
            }
        }
    }
    Ok(())
}

/// A process that ends between any two of the writes of a save, in whichever
/// order the store makes the two that go together. The save is there exactly
/// where the head moved, and each effect fires once: for what the save wrote,
/// once it is made again where it was not there, and for what a peer had
/// written into the layer before and the branch still owed.
async fn anywhere<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    minted_as(&repo, &operator, "peer").await?;
    let minted = minted(&repo, &operator, done(&["doc:1"])?).await?;
    // What is made of the two writes that go together: neither, or one.
    type Through = (&'static str, fn(&str) -> bool);
    let none: Through = ("nothing", |_| false);
    let blocks: Through = ("the blocks alone", |name| name == "write nodes");
    let owed: Through = ("what is owed alone", |name| name == "write owed");
    for by in BY {
        for layer in [PRIMARY, NOTES] {
            // The watermark is read, a durable layer's blocks are written, then
            // the blocks and what is owed, the head and the watermark.
            let later = usize::from(layer == NOTES && by != By::Branch);
            let together = later + 1;
            let mut stops: Vec<_> = (0..together + 3).map(|at| (at, none)).collect();
            stops.extend([(together, blocks), (together, owed)]);
            for (at, (made, through)) in stops {
                let case = format!("{by:?} {layer} {at}, {made}");
                let name = format!("{by:?}-{}-{at}-{}", layer.replace(':', "-"), made.len());
                let branch = reading(&repo, &operator, &name, layer).await?;
                let mut fires = Vec::new();
                if layer == NOTES {
                    point(&branch, &operator, &minted).await?;
                    fires.push(row("doc:1", "a"));
                }
                // The branch reads no layer, so a save by it wakes nothing there.
                let changes = match (by, layer) {
                    (By::Branch, NOTES) => note("doc:7")?,
                    _ => {
                        fires.push(row("doc:2", "a"));
                        write(layer, "cmd/done", "doc:2", "a")?
                    }
                };
                branch.refresh(&operator).await?;
                let stood = branch.revision();

                let env = Steps::new(operator.clone());
                let stopping = repo.branch(&name).open().perform(&env).await?;
                let stack = stopping.stack().perform(&env).await?;
                let saving = save(&stopping, &stack, &env, by, changes.clone(), None);
                let ended = env.end(saving, at, through).await;
                ended.with_context(|| case.clone())?;

                HeldCaches::of(&operator).clear();
                let branch = repo.branch(&name).open().perform(&operator).await?;
                let landed = branch.revision() != stood;
                assert_eq!(landed, at > together + 1, "{case}: whether it landed");
                match landed {
                    true => stacked!(branch, &operator, note("doc:9")?),
                    false => stacked!(branch, &operator, changes),
                }
                let mut fired_since = Vec::new();
                for _ in 0..3 {
                    fired_since.extend(fired(&branch, &operator).await?);
                }
                fired_since.sort();
                assert_eq!(fired_since, fires, "{case}: each once");
            }
        }
    }
    Ok(())
}

on_both_providers! {
    waits:
        it_waits_no_more_where_a_rule_woke_on_a_volatile_replica,
        it_waits_no_more_where_a_rule_woke_on_a_filesystem_replica;
    anywhere:
        it_fires_once_wherever_a_save_ended_on_a_volatile_replica,
        it_fires_once_wherever_a_save_ended_on_a_filesystem_replica;
}
