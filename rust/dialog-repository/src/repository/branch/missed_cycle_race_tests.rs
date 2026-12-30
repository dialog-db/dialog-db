//! Readers and commits that meet a cycle the program analysis missed at
//! the same time end where one alone does.
//!
//! The first read of a missed cycle sets a rule of it aside and runs
//! again (see the tests beside these, whose rules and cycle these share).
//! Here several do so at once on one branch: reads on threads of their
//! own, a commit beside a read on each path a commit evaluates rules by,
//! and, on one thread, a read or a commit held at each point it waits on
//! storage while another runs to its end. Whatever the interleaving,
//! every read answers what a lone read answers, none fails because
//! another got to the cycle first, and the branch ends with exactly the
//! rule a lone reader sets aside.
//!
//! What "a lone reader" answers is measured, not assumed: each case runs
//! the same rules on a branch of its own with nothing beside it, and
//! compares the raced branch with that.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_capability::{Command, Provider, Resume};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_credentials::Credential;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::error::EvaluationError;
use dialog_query::{ConceptQuery, DeductiveRule, InductiveRule};
use serde_json::json;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use super::missed_cycle_tests::{
    base, closing, document, link, negating, read_of, seeing, set_aside_all, unseen,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{hide_from_analysis, test_repo};
use crate::rules::Transient;
use crate::{Branch, HeldCaches, Repository};

/// An operator whose every effect waits one poll before it runs, while
/// switched on: a read or a commit through it stops at each point it
/// reaches storage, where a test holds it and runs another to its end.
/// Switched off, every effect passes straight through.
#[derive(Clone)]
struct Yielding<Env> {
    inner: Env,
    on: Arc<AtomicBool>,
}

impl<Env> Yielding<Env> {
    fn new(inner: Env) -> Self {
        Yielding {
            inner,
            on: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether every effect waits a poll from here on.
    fn yielding(&self, on: bool) {
        self.on.store(on, Ordering::SeqCst);
    }
}

/// Pending once, its task woken at once.
struct Once(bool);

impl Future for Once {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<C, Env> Provider<C> for Yielding<Env>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    Env: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        if !self.on.load(Ordering::SeqCst) {
            return self.inner.execute(input);
        }
        Resume::later(async move {
            Once(false).await;
            self.inner.execute(input).await
        })
    }
}

impl<Env: Holds> Holds for Yielding<Env> {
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

/// The operator the cases read and commit through.
type Env<S> = Yielding<Peer<S, Session>>;

/// What a read answered: the entities it is of, sorted, and the rules its
/// report names set aside for going round a cycle, sorted, each once.
type Answer = (Vec<Entity>, Vec<Entity>);

/// What `query` answers on `branch`.
async fn read<S: PeerSpace>(
    branch: &Branch,
    env: &Env<S>,
    query: ConceptQuery,
) -> Result<Answer, EvaluationError> {
    let (rows, report) = branch
        .query()
        .select(query)
        .perform(env)
        .try_report()
        .await?;
    let mut entities: Vec<Entity> = rows
        .iter()
        .map(|row| row.get::<Entity>("this").expect("a row is of an entity"))
        .collect();
    entities.sort();
    let mut aside: Vec<Entity> = set_aside_all(&report.entries())
        .into_iter()
        .map(|(rule, _, _)| rule)
        .collect();
    aside.sort();
    aside.dedup();
    Ok((entities, aside))
}

/// What a read of `unseen/p` answers on `branch`.
async fn read_p<S: PeerSpace>(branch: &Branch, env: &Env<S>) -> Result<Answer, EvaluationError> {
    read(branch, env, unseen("p").expect("a query")).await
}

/// The rules `dialog.rule/quarantined` names on `branch`, sorted.
async fn quarantined<S: PeerSpace>(branch: &Branch, env: &Env<S>) -> Result<Vec<Entity>> {
    let query = read_of("dialog.rule/quarantined", "value", "entity:")?;
    Ok(read(branch, env, query).await?.0)
}

/// Commit `rules` and `changes` on `branch`.
async fn commit<S: PeerSpace>(
    branch: &Branch,
    env: &Env<S>,
    rules: Vec<DeductiveRule>,
    changes: Changes,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(())
}

/// `the(doc:1) = value`, under cardinality one.
fn fact(the: &str, value: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        the.parse()?,
        document(),
        Value::Boolean(value),
        Cardinality::One,
    );
    Ok(changes)
}

/// A fresh branch of `repo` whose analysis is shown no rule of
/// `unseen/q`, so it misses every cycle through it.
async fn blind<S: PeerSpace>(repo: &Repository<Credential>, env: &Env<S>) -> Result<Branch> {
    let branch = repo.branch(unique_name("race")).open().perform(env).await?;
    hide_from_analysis(&branch, "unseen/q");
    Ok(branch)
}

/// A fresh branch holding a cycle its analysis misses, the rule closing
/// it installed last, and that rule: `unseen/p` negating `unseen/q`, and
/// `unseen/q` reading `unseen/p`, directly where `links` is zero (two
/// concepts round) and through a chain of `links` relations otherwise
/// (`links + 2` concepts round).
async fn cyclic<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    links: usize,
) -> Result<(Branch, Entity)> {
    let branch = blind(repo, env).await?;
    commit(&branch, env, vec![negating()?], base()?).await?;
    let closing = match links {
        0 => closing()?,
        links => {
            let mut chain = vec![link("d0", "p")?];
            for at in 1..links {
                chain.push(link(&format!("d{at}"), &format!("d{}", at - 1))?);
            }
            commit(&branch, env, chain, Changes::new()).await?;
            link("q", &format!("d{}", links - 1))?
        }
    };
    commit(&branch, env, vec![closing.clone()], Changes::new()).await?;
    Ok((branch, closing.this()))
}

/// What a lone first read of `unseen/p` answers over the cycle of
/// [`cyclic`], and the rules `dialog.rule/quarantined` names after it:
/// `doc:1`, with the closing rule, the newest of the cycle, set aside.
#[cfg(not(target_arch = "wasm32"))]
async fn lone_read<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    links: usize,
) -> Result<(Answer, Vec<Entity>)> {
    let (branch, closing) = cyclic(repo, env, links).await?;
    let answer = read_p(&branch, env).await?;
    let quarantined = quarantined(&branch, env).await?;
    assert_eq!(
        answer,
        (vec![document()], vec![closing.clone()]),
        "a lone read answers `doc:1` and reports the closing rule"
    );
    assert_eq!(quarantined, vec![closing], "and it alone is set aside");
    Ok((answer, quarantined))
}

/// The way a commit evaluates rules that goes round the cycle.
#[derive(Clone, Copy, Debug)]
enum Path {
    /// An inductive rule's body evaluated in full (`fire`), as the commit
    /// installing the rule does.
    Fire,
    /// An inductive rule whose body reads a command asked first whether
    /// the command has a row (`without_command`), as the commit
    /// installing the closing rule does.
    WithoutCommand,
    /// An inductive rule's body seeded by a row the commit writes
    /// (`evaluate_seed`).
    Seed,
    /// A write under cardinality one of the value a relation some rule
    /// derives stores already, which reads what the rules derive of it to
    /// tell whether the write is a change (`derived_candidates`).
    Succession,
}

const PATHS: [Path; 4] = [
    Path::Fire,
    Path::WithoutCommand,
    Path::Seed,
    Path::Succession,
];

/// An inductive rule that reads the command `unseen/p` and nothing beside it:
/// what a rule reads of one entity it reads together, so one that reads a fact
/// nobody stored as well would not come to read the cycle.
fn watching() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "unseen/seen", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
        }]
    }))?)
}

/// A fresh branch as it stands before the commit of `path` that goes
/// round the cycle.
async fn prepared<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    path: Path,
) -> Result<Branch> {
    let branch = blind(repo, env).await?;
    commit(&branch, env, vec![negating()?], base()?).await?;
    match path {
        Path::Fire => {
            commit(&branch, env, vec![closing()?], fact("unseen/poke", true)?).await?;
        }
        Path::WithoutCommand => {
            branch
                .transaction()
                .assert(watching()?)
                .assert(Transient(
                    read_of("unseen/p", "p", "boolean:")?.predicate.this(),
                ))
                .commit()
                .publish()
                .perform(env)
                .await?;
        }
        Path::Seed => {
            branch
                .transaction()
                .assert(seeing()?)
                .commit()
                .publish()
                .perform(env)
                .await?;
            commit(&branch, env, vec![closing()?], Changes::new()).await?;
        }
        Path::Succession => {
            commit(&branch, env, vec![closing()?], fact("unseen/p", false)?).await?;
        }
    }
    Ok(branch)
}

/// The commit of `path` that goes round the cycle.
async fn act<S: PeerSpace>(branch: &Branch, env: &Env<S>, path: Path) -> Result<()> {
    match path {
        Path::Fire => {
            branch
                .transaction()
                .assert(seeing()?)
                .commit()
                .publish()
                .perform(env)
                .await?;
            Ok(())
        }
        Path::WithoutCommand => commit(branch, env, vec![closing()?], Changes::new()).await,
        Path::Seed => commit(branch, env, Vec::new(), fact("unseen/poke", true)?).await,
        Path::Succession => commit(branch, env, Vec::new(), fact("unseen/p", false)?).await,
    }
}

/// What a branch answers once the commit of a path and a read of
/// `unseen/p` are both done: `unseen/p`, `unseen/seen` (what the
/// inductive rule derived) and the rules `dialog.rule/quarantined` names.
type Ending = (Answer, Vec<Entity>, Vec<Entity>);

/// What `branch` answers once its commit and its read are done.
async fn ending<S: PeerSpace>(branch: &Branch, env: &Env<S>) -> Result<Ending> {
    let p = read_p(branch, env).await?;
    let seen = read(branch, env, unseen("seen")?).await?.0;
    Ok((p, seen, quarantined(branch, env).await?))
}

/// What a lone commit and a lone read answer over `path`: a read of
/// `unseen/p` before the commit, on a branch of its own, and how a branch
/// ends where the commit ran first and a read after it.
struct Alone {
    before: Answer,
    after: Ending,
}

async fn alone<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    path: Path,
) -> Result<Alone> {
    let branch = prepared(repo, env, path).await?;
    let before = read_p(&branch, env).await?;
    let branch = prepared(repo, env, path).await?;
    let began = branch.rule_cache().learned_epoch();
    act(&branch, env, path).await?;
    // The commit itself met the cycle and set a rule aside: the path is
    // one that goes round it, not one a later read does the work of.
    assert_ne!(
        branch.rule_cache().learned_epoch(),
        began,
        "{path:?}: the commit sets a rule aside"
    );
    // What the commit set aside is told by `dialog.rule/quarantined`
    // once it lands, before any read: the commit's own result names no
    // rule. A commit that installs a rule changes the rule facts the
    // rule was set aside under, so there the next read that meets the
    // cycle sets it aside again and tells of it.
    let told = quarantined(&branch, env).await?;
    let expected = match path {
        Path::Seed | Path::Succession => vec![closing()?.this()],
        Path::Fire | Path::WithoutCommand => Vec::new(),
    };
    assert_eq!(
        told, expected,
        "{path:?}: what `dialog.rule/quarantined` tells right after the commit"
    );
    let after = ending(&branch, env).await?;
    assert_eq!(
        after.2,
        vec![closing()?.this()],
        "{path:?}: alone, the closing rule is set aside"
    );
    Ok(Alone { before, after })
}

/// Why a round did not end as a lone reader's, if it did not.
fn differs<T: PartialEq + Debug>(what: &str, found: &T, alone: &[&T]) -> Option<String> {
    (!alone.contains(&found)).then(|| format!("{what}: {found:?}, alone {alone:?}"))
}

/// Why the commit of a path raced with a read did not end as they do
/// alone: the commit lands, the read answers as a lone read does before
/// the commit or after it, and the branch ends as it does alone.
fn judge(
    alone: &Alone,
    committed: &Result<()>,
    answered: &Result<Answer, EvaluationError>,
    ended: &Ending,
) -> Vec<String> {
    let mut why = Vec::new();
    if let Err(error) = committed {
        why.push(format!("the commit failed: {error:#}"));
    }
    match answered {
        Ok(answer) => why.extend(differs(
            "the read",
            answer,
            &[&alone.before, &alone.after.0],
        )),
        Err(error) => why.push(format!("the read failed: {error:?}")),
    }
    why.extend(differs("the branch ends", ended, &[&alone.after]));
    why
}

/// Poll `future` up to `remaining` times, returning `Poll::Pending` to the
/// executor between polls so real asynchronous effects (such as WebCrypto
/// promises on wasm32) can settle and wake the task rather than spinning.
struct Step<'a, F> {
    future: Pin<&'a mut F>,
    remaining: usize,
    polled: usize,
}

impl<F: Future> Future for Step<'_, F> {
    type Output = Option<(F::Output, usize)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if this.remaining == 0 {
            return Poll::Ready(None);
        }
        this.remaining -= 1;
        this.polled += 1;
        match this.future.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some((output, this.polled))),
            Poll::Pending if this.remaining == 0 => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// `first` polled `polls` times, then `second` run to its end while
/// `first` waits where it stopped, then `first` to its end: what each
/// answered, and how many polls `first` took where it ended inside them.
async fn held<A: Future, B: Future>(
    first: A,
    second: B,
    polls: usize,
) -> (A::Output, B::Output, Option<usize>) {
    let mut first = Box::pin(first);
    let ended = Step {
        future: first.as_mut(),
        remaining: polls,
        polled: 0,
    }
    .await;
    let second = second.await;
    match ended {
        Some((first, polls)) => (first, second, Some(polls)),
        None => (first.await, second, None),
    }
}

/// The points to hold a run of `polls` polls at: each one where there are
/// at most `most`, and `most` spread evenly over them otherwise.
fn points(polls: usize, most: usize) -> impl Iterator<Item = usize> {
    (0..polls).step_by(polls.div_ceil(most).max(1))
}

/// A fresh cold handle to the branch named `name`, with every cache
/// cleared and `unseen/q` hidden from the program analysis, so the next
/// read pays the full cold first-read path without rebuilding the branch.
async fn reopen_blind<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    name: &str,
) -> Result<Branch> {
    HeldCaches::of(env).clear();
    let branch = repo.branch(name).open().perform(env).await?;
    hide_from_analysis(&branch, "unseen/q");
    Ok(branch)
}

/// A first read of `unseen/p` held at each point it waits on storage
/// (every point of a short read, [`MOST`] spread over a long one) while
/// another first read runs to its end, on one thread: both answer what a
/// lone read does, and the branch ends with what a lone read sets aside.
async fn a_read_held_while_another_ends<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    links: usize,
) -> Result<()> {
    let (template, closing) = cyclic(repo, env, links).await?;
    let name = template.name().to_string();
    drop(template);
    // What a lone first read answers over this committed branch.
    let branch = reopen_blind(repo, env, &name).await?;
    let answer = read_p(&branch, env).await?;
    let aside = quarantined(&branch, env).await?;
    assert_eq!(
        answer,
        (vec![document()], vec![closing.clone()]),
        "a lone read answers `doc:1` and reports the closing rule"
    );
    assert_eq!(aside, vec![closing], "and it alone is set aside");
    // How many polls a first read takes where every effect waits one.
    let branch = reopen_blind(repo, env, &name).await?;
    env.yielding(true);
    let (_, _, polls) = held(read_p(&branch, env), async {}, usize::MAX).await;
    env.yielding(false);
    let polls = polls.expect("the read ends");
    assert!(
        polls > 8,
        "a first read waits on storage often enough to be held: {polls} polls"
    );
    let most = if links == 0 { MOST } else { DEEP_MOST };
    let mut why = Vec::new();
    for at in points(polls, most) {
        let branch = reopen_blind(repo, env, &name).await?;
        env.yielding(true);
        let (first, second, _) = held(read_p(&branch, env), read_p(&branch, env), at).await;
        env.yielding(false);
        for (name, read) in [("held", first), ("other", second)] {
            match read {
                Ok(found) => why.extend(differs(
                    &format!("held at {at}, the {name} read"),
                    &found,
                    &[&answer],
                )),
                Err(error) => why.push(format!("held at {at}, the {name} read failed: {error:?}")),
            }
        }
        let after = (
            read_p(&branch, env).await?,
            quarantined(&branch, env).await?,
        );
        why.extend(differs(
            &format!("held at {at}, the branch ends"),
            &after,
            &[&(answer.clone(), aside.clone())],
        ));
    }
    assert!(
        why.is_empty(),
        "{links} links, {} of {polls} points held: {why:#?}",
        points(polls, most).count()
    );
    Ok(())
}

/// The most points a case holds a short run at.
const MOST: usize = 48;

/// The most points a deep-chain (`links > 0`) read is held at, spread
/// evenly over the full poll range from rule discovery through handover
/// and set-aside: as many as a short run natively.
#[cfg(not(target_arch = "wasm32"))]
const DEEP_MOST: usize = MOST;

/// In a browser, a quarter of the native points, which keeps the 60-link
/// case well inside the browser test timeout: the same read is held at
/// [`MOST`] points spread over the same range by the native run of
/// `it_holds_a_first_read_while_another_ends`, on each provider.
#[cfg(target_arch = "wasm32")]
const DEEP_MOST: usize = MOST / 4;

/// The commit of each path held at points it waits on storage while a
/// read of `unseen/p` runs to its end, and the read held while the commit
/// runs to its end, on one thread: the commit lands, the read answers as
/// a lone read does before the commit or after it, and the branch ends as
/// it does where the commit ran alone.
async fn a_commit_and_a_read_held_in_turn<S: PeerSpace>(
    repo: &Repository<Credential>,
    env: &Env<S>,
    path: Path,
) -> Result<()> {
    let alone = alone(repo, env, path).await?;
    let mut why = Vec::new();
    for commit_first in [true, false] {
        let branch = prepared(repo, env, path).await?;
        env.yielding(true);
        let polls = match commit_first {
            true => held(act(&branch, env, path), async {}, usize::MAX).await.2,
            false => held(read_p(&branch, env), async {}, usize::MAX).await.2,
        };
        env.yielding(false);
        let polls = polls.expect("it ends");
        for at in points(polls, MOST / 2) {
            let branch = prepared(repo, env, path).await?;
            env.yielding(true);
            let (committed, answered) = match commit_first {
                true => {
                    let (committed, answered, _) =
                        held(act(&branch, env, path), read_p(&branch, env), at).await;
                    (committed, answered)
                }
                false => {
                    let (answered, committed, _) =
                        held(read_p(&branch, env), act(&branch, env, path), at).await;
                    (committed, answered)
                }
            };
            env.yielding(false);
            let ended = ending(&branch, env).await?;
            let held = if commit_first { "commit" } else { "read" };
            why.extend(
                judge(&alone, &committed, &answered, &ended)
                    .into_iter()
                    .map(|why| format!("{path:?}, the {held} held at {at} of {polls}: {why}")),
            );
        }
    }
    assert!(why.is_empty(), "{why:#?}");
    Ok(())
}

/// Reads and commits on threads of their own. Native only: a browser
/// runs a branch's readers on one thread, where they interleave only at
/// the points they wait, which `it_holds_a_first_read_while_another_ends`
/// and `it_holds_a_commit_and_a_read_in_turn` hold them at one by one.
#[cfg(not(target_arch = "wasm32"))]
mod threaded {
    use super::*;
    use std::env;
    use std::sync::Barrier;
    use std::thread;
    use tokio::runtime::{Builder, Runtime};

    /// A runtime driving one thread's reads.
    pub(super) fn runtime() -> Runtime {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    }

    /// How many rounds a case races: `DIALOG_RACE_ROUNDS`, or `default`.
    fn rounds(default: usize) -> usize {
        env::var("DIALOG_RACE_ROUNDS")
            .ok()
            .and_then(|rounds| rounds.parse().ok())
            .unwrap_or(default)
    }

    /// Four threads each make the first read of `unseen/p` on one branch
    /// at once, round after round on a fresh branch: every read answers
    /// what a lone read does, and the branch ends with exactly what a
    /// lone read sets aside.
    pub(super) fn first_reads<S: PeerSpace>(
        main: &Runtime,
        repo: &Repository<Credential>,
        env: &Env<S>,
        links: usize,
        default_rounds: usize,
    ) -> Result<()> {
        const READERS: usize = 4;
        let (answer, aside) = main.block_on(lone_read(repo, env, links))?;
        let rounds = rounds(default_rounds);
        let mut failed = Vec::new();
        for round in 0..rounds {
            let (branch, _) = main.block_on(cyclic(repo, env, links))?;
            let barrier = Barrier::new(READERS);
            let reads: Vec<Result<Answer, EvaluationError>> = thread::scope(|scope| {
                let readers: Vec<_> = (0..READERS)
                    .map(|_| {
                        scope.spawn(|| {
                            let local = runtime();
                            barrier.wait();
                            local.block_on(read_p(&branch, env))
                        })
                    })
                    .collect();
                readers
                    .into_iter()
                    .map(|reader| reader.join().expect("a reader does not panic"))
                    .collect()
            });
            let mut why = Vec::new();
            for read in reads {
                match read {
                    Ok(found) => why.extend(differs("a read", &found, &[&answer])),
                    Err(error) => {
                        assert!(
                            matches!(error, EvaluationError::ReadsItself { .. }),
                            "a read fails only by the cycle: {error:?}"
                        );
                        why.push(format!("a read failed: {error:?}"));
                    }
                }
            }
            let after = main.block_on(async {
                anyhow::Ok((
                    read_p(&branch, env).await?,
                    quarantined(&branch, env).await?,
                ))
            })?;
            why.extend(differs(
                "the branch ends",
                &after,
                &[&(answer.clone(), aside.clone())],
            ));
            if !why.is_empty() {
                failed.push((round, why));
            }
        }
        assert!(
            failed.is_empty(),
            "{links} links: {} of {rounds} rounds did not end as a lone reader's: {:#?}",
            failed.len(),
            failed.iter().take(3).collect::<Vec<_>>()
        );
        Ok(())
    }

    /// The commit of `path` and a read of `unseen/p` on a thread each, at
    /// once, round after round on a fresh branch: the commit lands, the
    /// read answers as a lone read does before the commit or after it,
    /// and the branch ends as it does where the commit ran alone.
    pub(super) fn a_commit_beside_a_read<S: PeerSpace>(
        main: &Runtime,
        repo: &Repository<Credential>,
        env: &Env<S>,
        path: Path,
        default_rounds: usize,
    ) -> Result<()> {
        let alone = main.block_on(alone(repo, env, path))?;
        let rounds = rounds(default_rounds);
        let mut failed = Vec::new();
        for round in 0..rounds {
            let branch = main.block_on(prepared(repo, env, path))?;
            let barrier = Barrier::new(2);
            let (committed, answered) = thread::scope(|scope| {
                let committer = scope.spawn(|| {
                    let local = runtime();
                    barrier.wait();
                    local.block_on(act(&branch, env, path))
                });
                let reader = scope.spawn(|| {
                    let local = runtime();
                    barrier.wait();
                    local.block_on(read_p(&branch, env))
                });
                (
                    committer.join().expect("the commit does not panic"),
                    reader.join().expect("the read does not panic"),
                )
            });
            let ended = main.block_on(ending(&branch, env))?;
            let why = judge(&alone, &committed, &answered, &ended);
            if !why.is_empty() {
                failed.push((round, why));
            }
        }
        assert!(
            failed.is_empty(),
            "{path:?}: {} of {rounds} rounds did not end as alone: {:#?}",
            failed.len(),
            failed.iter().take(3).collect::<Vec<_>>()
        );
        Ok(())
    }
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_holds_a_first_read_while_another_ends() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                let env = Yielding::new(session);
                let repo = test_repo(&env.inner, &peer).await;
                a_read_held_while_another_ends(&repo, &env, 0).await?;
                a_read_held_while_another_ends(&repo, &env, 60).await
            }

            #[dialog_common::test]
            async fn it_holds_a_commit_and_a_read_in_turn() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                let env = Yielding::new(session);
                let repo = test_repo(&env.inner, &peer).await;
                for path in PATHS {
                    a_commit_and_a_read_held_in_turn(&repo, &env, path).await?;
                }
                Ok(())
            }

            /// Native only (see [`threaded`]).
            #[cfg(not(target_arch = "wasm32"))]
            #[test]
            fn it_answers_threaded_first_reads_of_a_short_cycle_as_a_lone_read() -> Result<()> {
                let main = threaded::runtime();
                let $root = $make;
                let (session, peer) = main.block_on(async { anyhow::Ok($session) })?;
                let env = Yielding::new(session);
                let repo = main.block_on(test_repo(&env.inner, &peer));
                threaded::first_reads(&main, &repo, &env, 0, 24)
            }

            /// Native only (see [`threaded`]).
            #[cfg(not(target_arch = "wasm32"))]
            #[test]
            fn it_answers_threaded_first_reads_of_a_deep_cycle_as_a_lone_read() -> Result<()> {
                let main = threaded::runtime();
                let $root = $make;
                let (session, peer) = main.block_on(async { anyhow::Ok($session) })?;
                let env = Yielding::new(session);
                let repo = main.block_on(test_repo(&env.inner, &peer));
                threaded::first_reads(&main, &repo, &env, 60, 12)
            }

            /// Native only (see [`threaded`]).
            #[cfg(not(target_arch = "wasm32"))]
            #[test]
            fn it_lands_a_commit_beside_a_threaded_read_on_every_path() -> Result<()> {
                let main = threaded::runtime();
                let $root = $make;
                let (session, peer) = main.block_on(async { anyhow::Ok($session) })?;
                let env = Yielding::new(session);
                let repo = main.block_on(test_repo(&env.inner, &peer));
                for path in PATHS {
                    threaded::a_commit_beside_a_read(&main, &repo, &env, path, 12)?;
                }
                Ok(())
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
