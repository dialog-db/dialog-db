//! What a save writes, one step at a time: how often it waits for the store,
//! and what a process that ends between any two of its writes leaves behind
//! (#2305).

use std::future::poll_fn;
use std::iter::once;
use std::pin::{Pin, pin};
use std::task::Poll;

use dialog_common::time::{Duration, sleep};

use futures_util::future::join_all;

use super::once::{effected, minted_as};
use super::*;
use crate::CHANNEL;

/// How long a save is left to run between two looks at whether it goes on,
/// and how many looks in a row must find that it does not.
const LOOK: Duration = Duration::from_millis(1);
const STILL: usize = 10;

/// Holds each write, and each read of a cell, until the save can go no further
/// without one. What it holds then is one step.
///
/// A part of [`Cells`], and no env of its own: each env the tests have is one
/// more that the whole engine is compiled for.
#[derive(Clone, Default)]
pub(super) struct Steps {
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

impl Steps {
    /// Whether anything is held at all.
    pub(super) fn on(&self) -> bool {
        self.state.lock().on
    }

    /// Answer `input` from `inner`, once it is made where it is held.
    pub(super) fn through<'a, C, P>(
        &'a self,
        inner: &'a P,
        input: C::Input,
    ) -> Resume<'a, C::Output>
    where
        C: Command + 'static,
        C::Input: ConditionalSend + 'static,
        C::Output: ConditionalSend + 'static,
        P: Provider<C> + ConditionalSync,
    {
        let of = &input as &dyn Any;
        let name = if of.is::<nodes::Write<CorpusNode>>() {
            Some("write nodes".to_string())
        } else if let Some(read) = of.downcast_ref::<Capability<Resolve>>() {
            Some(format!("read {}", CellScope::of(read).cell))
        } else {
            let write = of.downcast_ref::<Capability<Publish>>();
            write.map(|write| format!("write {}", CellScope::of(write).cell))
        };
        let made = name.map(|name| {
            let mut state = self.state.lock();
            let (make, made) = oneshot::channel();
            state.moves += 1;
            state.held.push((name, make));
            made
        });
        let Some(made) = made else {
            return match inner.execute(input).into_now() {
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
            inner.execute(input).await
        })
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

    /// Make what is held: all of it, or the `only` one.
    fn make(&self, only: Option<usize>) -> Vec<String> {
        let mut state = self.state.lock();
        state.moves += 1;
        let held = take(&mut state.held);
        let mut made = Vec::new();
        for (at, (name, make)) in held.into_iter().enumerate() {
            if only.is_none_or(|only| only == at) {
                let _ = make.send(());
                made.push(name);
            } else {
                state.held.push((name, make));
            }
        }
        made
    }

    /// Run `save` to its end and say each step it waited for.
    async fn run<T>(&self, save: impl Future<Output = Result<T>>) -> Result<Vec<Vec<String>>> {
        let mut save = pin!(save);
        self.state.lock().on = true;
        let mut steps = Vec::new();
        let done = loop {
            if let Some(done) = self.settle(&mut save).await {
                break done;
            }
            steps.push(self.held());
            self.make(None);
        };
        self.state.lock().on = false;
        done?;
        Ok(steps)
    }

    /// End `save` before its step `at` (counted from 0), or once the `only`
    /// write of that step was made. None where the save has no such step.
    async fn end(
        &self,
        save: impl Future<Output = ()>,
        at: usize,
        only: Option<usize>,
    ) -> Option<Ended> {
        let mut save = pin!(save);
        self.state.lock().on = true;
        let mut made = Vec::new();
        for _ in 0..at {
            if self.settle(&mut save).await.is_some() {
                return None;
            }
            made.extend(self.make(None));
        }
        if self.settle(&mut save).await.is_some() {
            return None;
        }
        let held = self.held();
        if only.is_some() {
            made.extend(self.make(only));
            // The other is not made, so this ends once the one is.
            self.settle(&mut save).await;
        }
        Some(Ended { made, held })
    }
}

/// Where a save ended.
struct Ended {
    /// The writes and reads made until then.
    made: Vec<String>,
    /// What its last step waited for.
    held: Vec<String>,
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
    env: &Cells<Peer<S, Session>>,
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
            let env = Cells::new(operator.clone());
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
                    let took = env.steps.run(saving).await?;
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

/// The documents with `the` in `layer`, in order.
async fn stored<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    layer: &str,
    the: &str,
) -> Result<Vec<String>> {
    let layer = Some(layer).filter(|layer| *layer != PRIMARY);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let query = ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "is": text(the, layer) } }))?,
        terms,
    };
    let stack = branch.stack().perform(operator).await?;
    let rows: Vec<ConceptConclusion> = stack
        .query()
        .select(query)
        .perform(operator)
        .try_vec()
        .await?;
    let mut stored: Vec<_> = rows.iter().map(|row| row.entity().to_string()).collect();
    stored.sort();
    Ok(stored)
}

/// What ends together: a save, and behind it the other where there is one.
struct Case<'a> {
    by: By,
    layer: &'a str,
    /// The documents saved, one by each save, and the relation.
    saved: &'a [&'a str],
    the: &'a str,
    /// What had a peer written into the layer.
    owed: &'a Revision,
}

/// End the saves of `case` before their step `at`, or once the `only` write of
/// it was made, open the branch again and hold what it finds. None where they
/// have no such step.
async fn end_at<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    case: &Case<'_>,
    at: usize,
    only: Option<usize>,
) -> Result<Option<Ended>> {
    let Case { by, layer, .. } = *case;
    let many = case.saved.len();
    let name = format!(
        "{by:?}-{}-{many}-{at}-{}",
        layer.replace(':', "-"),
        only.unwrap_or(9)
    );
    let branch = reading(repo, operator, &name, layer).await?;
    let mut fires = Vec::new();
    if layer == NOTES {
        point(&branch, operator, case.owed).await?;
        fires.push(row("doc:1", "a"));
    }
    branch.refresh(operator).await?;
    let before = branch.revision();
    // A branch reads no layer, and is given what is stored in the primary.
    let place = if by == By::Branch { PRIMARY } else { layer };
    let changes = |of: &str| write(place, case.the, of, "a");
    if case.the == "cmd/done" {
        fires.extend(case.saved.iter().map(|of| row(of, "a")));
    }

    // As a page that loads, which knows nothing of the branch.
    HeldCaches::of(operator).clear();
    let env = Cells::new(operator.clone());
    let stopping = repo.branch(&name).open().perform(&env).await?;
    let stack = stopping.stack().perform(&env).await?;
    let said: Mutex<Vec<String>> = Mutex::default();
    let saves = case.saved.iter().map(|of| {
        let (stopping, stack, env, said) = (&stopping, &stack, &env, &said);
        async move {
            let changes = changes(of).expect("what is saved");
            let saved = save(stopping, stack, env, by, changes, None).await;
            if saved.is_ok() {
                said.lock().push(of.to_string());
            }
        }
    });
    let saves = async {
        join_all(saves).await;
    };
    let Some(ended) = env.steps.end(saves, at, only).await else {
        return Ok(None);
    };

    // Another process opens the branch.
    HeldCaches::of(operator).clear();
    let branch = repo.branch(&name).open().perform(operator).await?;
    let there = stored(&branch, operator, place, case.the).await?;
    let moved = ended.made.iter().any(|made| made == "write revision");
    assert_eq!(branch.revision() != before, moved, "{name}: the head");
    if many == 1 {
        let saved = there.contains(&case.saved[0].to_string());
        assert_eq!(saved, moved, "{name}: there with the head");
    }
    for of in said.lock().iter() {
        assert!(there.contains(of), "{name}: {of} was said to be saved");
    }
    for of in case.saved {
        if !there.contains(&of.to_string()) {
            stacked!(branch, operator, changes(of)?);
        }
    }
    stacked!(branch, operator, note("doc:9")?);
    let mut fired_since = Vec::new();
    for _ in 0..3 {
        fired_since.extend(fired(&branch, operator).await?);
    }
    fired_since.sort();
    assert_eq!(
        fired_since, fires,
        "{name}: each once, after {:?}",
        ended.made
    );
    Ok(Some(ended))
}

/// A process that ends between any two of the writes of a save, in whichever
/// order the store makes the two that go together, also while another save
/// waits behind it. A branch opened afterwards holds the save exactly where the
/// head moved, and so each save that was said to be made. Each effect fires
/// once: for what the save wrote, made again where it was not there, and for
/// what a peer had written into the layer before and the branch still owed.
async fn anywhere<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    minted_as(&repo, &operator, "peer").await?;
    let owed = minted(&repo, &operator, done(&["doc:1"])?).await?;
    for by in BY {
        for layer in [PRIMARY, NOTES] {
            // By a branch, what waits in the layer is owed and nothing wakes.
            let the = match (by, layer) {
                (By::Branch, NOTES) => "doc/plain",
                _ => "cmd/done",
            };
            for saved in [&["doc:2"][..], &["doc:2", "doc:3"]] {
                if saved.len() > 1 && by == By::Transaction {
                    continue;
                }
                let case = Case {
                    by,
                    layer,
                    saved,
                    the,
                    owed: &owed,
                };
                let mut together = false;
                let mut at = 0;
                while let Some(ended) = end_at(&repo, &operator, &case, at, None).await? {
                    let pair = ["write nodes", "write owed"];
                    together |= pair
                        .iter()
                        .all(|name| ended.held.iter().any(|held| held == name));
                    if ended.held.len() > 1 {
                        for only in 0..ended.held.len() {
                            end_at(&repo, &operator, &case, at, Some(only)).await?;
                        }
                    }
                    at += 1;
                }
                // A save that wakes nothing writes what is owed after its blocks.
                let wakes = the == "cmd/done";
                assert_eq!(together, wakes, "{by:?} {layer}: the two go together");
                assert!(at > 3, "{by:?} {layer}: {at} steps");
            }
        }
    }
    Ok(())
}

/// The first save of a branch waits for the blocks, the head and the watermark,
/// and for no read. One that ends anywhere keeps nobody from saving.
async fn first<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for by in BY {
        let env = Cells::new(operator.clone());
        let branch = repo.branch(format!("{by:?}")).open().perform(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        let saving = save(&branch, &stack, &env, by, note("doc:1")?, None);
        let took = env.steps.run(saving).await?;
        let steps = [["write nodes"], ["write revision"], ["write induction"]];
        assert_eq!(took, steps, "{by:?}");

        for at in 0..steps.len() {
            let name = format!("{by:?}-{at}");
            let env = Cells::new(operator.clone());
            let branch = repo.branch(&name).open().perform(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            let saving = async {
                let saved = save(&branch, &stack, &env, by, note("doc:1").unwrap(), None);
                saved.await.expect("nothing refuses it");
            };
            let ended = env
                .steps
                .end(saving, at, None)
                .await
                .context(name.clone())?;
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            stacked!(branch, &operator, note("doc:2")?);
            let mut there = vec!["doc:2"];
            if ended.made.iter().any(|made| made == "write revision") {
                there.insert(0, "doc:1");
            }
            let stored = stored(&branch, &operator, PRIMARY, "doc/body").await?;
            assert_eq!(stored, there, "{name}");
        }
    }
    Ok(())
}

/// A first save that brings an effect and what wakes it writes what it woke
/// beside its blocks, and unread, as no rule has run before. One that ends
/// anywhere leaves the effect to fire once, where the save was made or is made
/// again: that one finds what the other wrote in the cell, refused and read.
async fn first_waking<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let changes = || -> Result<Changes> {
        let mut changes = write(PRIMARY, "cmd/done", "doc:1", "a")?;
        changes.merge(write(PRIMARY, "doc/title", "doc:1", "a")?);
        effect(None, None)?.assert(&mut changes);
        Ok(changes)
    };
    for by in BY {
        let env = Cells::new(operator.clone());
        let branch = repo.branch(format!("{by:?}")).open().perform(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        let saving = save(&branch, &stack, &env, by, changes()?, None);
        let took = env.steps.run(saving).await?;
        // It installs a rule, which a commit on the branch alone also notes for
        // a stack that is opened later.
        let wrote = match by {
            By::Branch => &["write alone", "write nodes", "write owed"][..],
            By::Transaction | By::Assert => &["write nodes", "write owed"],
        };
        let steps = [
            &["read alone"][..],
            wrote,
            &["write revision"],
            &["write induction"],
        ];
        assert_eq!(took, steps, "{by:?}");

        let ends = steps.iter().enumerate().flat_map(|(at, step)| {
            let many = if step.len() > 1 { step.len() } else { 0 };
            once(None)
                .chain((0..many).map(Some))
                .map(move |only| (at, only))
        });
        for (at, only) in ends {
            let name = format!("{by:?}-{at}-{}", only.unwrap_or(9));
            let env = Cells::new(operator.clone());
            let branch = repo.branch(&name).open().perform(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            let saving = async {
                let saved = save(&branch, &stack, &env, by, changes().unwrap(), None);
                saved.await.expect("nothing refuses it");
            };
            let ended = env.steps.end(saving, at, only).await;
            let ended = ended.context(name.clone())?;
            HeldCaches::of(&operator).clear();
            let branch = repo.branch(&name).open().perform(&operator).await?;
            let moved = ended.made.iter().any(|made| made == "write revision");
            assert_eq!(branch.revision().is_some(), moved, "{name}: the head");
            if !moved {
                stacked!(branch, &operator, changes()?);
            }
            stacked!(branch, &operator, note("doc:9")?);
            let mut fires = Vec::new();
            for _ in 0..3 {
                fires.extend(fired(&branch, &operator).await?);
            }
            assert_eq!(fires, [row("doc:1", "a")], "{name}: after {:?}", ended.made);
        }
    }
    Ok(())
}

on_both_providers! {
    first_waking:
        it_fires_once_wherever_a_first_save_ended_on_a_volatile_replica,
        it_fires_once_wherever_a_first_save_ended_on_a_filesystem_replica;
    first:
        it_waits_for_no_read_at_a_first_save_on_a_volatile_replica,
        it_waits_for_no_read_at_a_first_save_on_a_filesystem_replica;
    waits:
        it_waits_no_more_where_a_rule_woke_on_a_volatile_replica,
        it_waits_no_more_where_a_rule_woke_on_a_filesystem_replica;
    anywhere:
        it_fires_once_wherever_a_save_ended_on_a_volatile_replica,
        it_fires_once_wherever_a_save_ended_on_a_filesystem_replica;
}
