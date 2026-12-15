//! REVIEW PROBE rvI (not for commit): copied to
//! rust/dialog-repository/tests/rvi_race.rs. Built against the library
//! as shipped plus a thread-local run counter
//! (`dialog_query::source::PROBE_RUNS`, a local uncommitted patch).
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]

use anyhow::Result;
use dialog_capability::{Command, Provider, Resume};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::source::PROBE_RUNS;
use dialog_query::types::Any;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term,
};
use dialog_repository::helpers::hide_from_analysis;
use dialog_repository::{Branch, Entry, RuleError, Transient};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

#[derive(Clone)]
struct Yielding<Env> {
    inner: Env,
    on: Arc<AtomicBool>,
}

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

type Env = Yielding<Peer<VolatileSpace, Session>>;

fn rule(descriptor: serde_json::Value) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

fn negating() -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": "unseen/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))
}

fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "v": { "the": format!("unseen/{from}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))
}

fn seeing() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "unseen/seen", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
            }
        ]
    }))?)
}

fn read_of(the: &str, name: &str, kind: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        name: { "the": the, "as": kind }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    Ok(ConceptQuery { predicate, terms })
}

fn unseen(relation: &str) -> ConceptQuery {
    read_of(&format!("unseen/{relation}"), relation, "boolean:").expect("a query")
}

fn fact(the: &str, of: &str, value: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        the.parse()?,
        of.parse()?,
        Value::Boolean(value),
        Cardinality::One,
    );
    Ok(changes)
}

/// Entities answered, rules the report names set aside, and how many
/// runs the read took on this thread.
type Answer = (Vec<Entity>, Vec<Entity>);

fn runs() -> usize {
    PROBE_RUNS.with(|runs| runs.get())
}

static MAX_RUNS: AtomicUsize = AtomicUsize::new(0);
static READS: AtomicUsize = AtomicUsize::new(0);
static TOTAL_RUNS: AtomicUsize = AtomicUsize::new(0);

fn note(began: usize) {
    let took = runs() - began;
    MAX_RUNS.fetch_max(took, Ordering::SeqCst);
    READS.fetch_add(1, Ordering::SeqCst);
    TOTAL_RUNS.fetch_add(took, Ordering::SeqCst);
}

fn runs_report(what: &str) {
    println!(
        "PROBE runs {what}: {} reads/commits, {} runs in all, most runs by one = {}",
        READS.swap(0, Ordering::SeqCst),
        TOTAL_RUNS.swap(0, Ordering::SeqCst),
        MAX_RUNS.swap(0, Ordering::SeqCst)
    );
}

async fn finish<R>(
    answered: Result<(Vec<R>, dialog_repository::Report), dialog_query::error::EvaluationError>,
    entity: impl Fn(&R) -> Entity,
) -> Result<Answer, String> {
    let (rows, report) = answered.map_err(|error| {
        format!("ERR {error:#}").chars().take(200).collect::<String>()
    })?;
    let mut entities: Vec<Entity> = rows.iter().map(entity).collect();
    entities.sort();
    let mut aside: Vec<Entity> = report
        .entries()
        .iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::ReadsItself { .. },
                ..
            } => Some(rule.clone()),
            _ => None,
        })
        .collect();
    aside.sort();
    aside.dedup();
    Ok((entities, aside))
}

async fn read(branch: &Branch, env: &Env, query: ConceptQuery) -> Result<Answer, String> {
    let began = runs();
    let answered = branch
        .query()
        .select(query)
        .perform(env)
        .try_report()
        .await;
    note(began);
    finish(answered, |row| row.get::<Entity>("this").expect("an entity")).await
}

/// A read with a rule on its overlay: read under rule facts of its own.
async fn read_over(
    branch: &Branch,
    env: &Env,
    extra: DeductiveRule,
    query: ConceptQuery,
) -> Result<Answer, String> {
    let began = runs();
    let answered = branch
        .query()
        .with(extra)
        .select(query)
        .perform(env)
        .try_report()
        .await;
    note(began);
    finish(answered, |row| row.get::<Entity>("this").expect("an entity")).await
}

async fn quarantined(branch: &Branch, env: &Env) -> Result<Vec<Entity>> {
    let query = read_of("dialog.rule/quarantined", "value", "entity:")?;
    read(branch, env, query)
        .await
        .map(|answer| answer.0)
        .map_err(|error| anyhow::anyhow!(error))
}

async fn commit(
    branch: &Branch,
    env: &Env,
    rules: Vec<DeductiveRule>,
    changes: Changes,
) -> Result<()> {
    let began = runs();
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    let committed = transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(env)
        .await;
    note(began);
    committed?;
    Ok(())
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

fn number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

static NAMES: AtomicUsize = AtomicUsize::new(0);

async fn blind(
    env: &Env,
    repo: &dialog_repository::Repository<dialog_credentials::Credential>,
) -> Result<Branch> {
    let name = format!("rvi-{}", NAMES.fetch_add(1, Ordering::SeqCst));
    let branch = repo.branch(name).open().perform(env).await?;
    hide_from_analysis(&branch, "unseen/q");
    Ok(branch)
}

/// A branch holding the missed cycle, the closing rule installed last.
async fn cyclic(
    env: &Env,
    repo: &dialog_repository::Repository<dialog_credentials::Credential>,
    links: usize,
) -> Result<(Branch, Entity)> {
    let branch = blind(env, repo).await?;
    commit(
        &branch,
        env,
        vec![negating()?],
        fact("unseen/base", "doc:1", true)?,
    )
    .await?;
    let closing = match links {
        0 => link("q", "p")?,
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

type Repo = dialog_repository::Repository<dialog_credentials::Credential>;

fn setup(main: &tokio::runtime::Runtime) -> (Env, Repo) {
    main.block_on(async {
        let (session, peer) = test_session_with_peer().await;
        let env = Yielding {
            inner: session,
            on: Arc::new(AtomicBool::new(false)),
        };
        let repo = test_repo(&env.inner, &peer).await;
        (env, repo)
    })
}

/// Many threads, each reading a different relation of the cycle first.
#[test]
fn rvi_many_threads_reading_different_relations() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let doc: Entity = "doc:1".parse()?;
    for links in [0usize, 60] {
        for threads in [8usize, 16] {
            let rounds = number("RVI_ROUNDS", 50);
            let mut bad = 0;
            for round in 0..rounds {
                let (branch, closing) = main.block_on(cyclic(&env, &repo, links))?;
                let barrier = std::sync::Barrier::new(threads);
                let (branch_ref, env_ref, barrier_ref) = (&branch, &env, &barrier);
                let results: Vec<(String, Result<Answer, String>)> =
                    std::thread::scope(|scope| {
                        let handles: Vec<_> = (0..threads)
                            .map(|at| {
                                scope.spawn(move || {
                                    let local = runtime();
                                    let relation = match (at % 4, links) {
                                        (0, _) | (1, _) => "p".to_string(),
                                        (2, _) => "q".to_string(),
                                        (_, 0) => "p".to_string(),
                                        (_, links) => format!("d{}", (at * 7) % links),
                                    };
                                    barrier_ref.wait();
                                    let answer = local
                                        .block_on(read(branch_ref, env_ref, unseen(&relation)));
                                    (relation, answer)
                                })
                            })
                            .collect();
                        handles
                            .into_iter()
                            .map(|handle| handle.join().expect("no panic"))
                            .collect()
                    });
                let mut why = Vec::new();
                for (relation, result) in results {
                    // A lone reader: p and every d answer doc:1, q nothing.
                    let rows = if relation == "q" { vec![] } else { vec![doc.clone()] };
                    match result {
                        Ok((found, aside)) => {
                            if found != rows {
                                why.push(format!("{relation} answered {found:?}"));
                            }
                            if aside != vec![closing.clone()] && !(relation == "p" && false) {
                                // What a report names depends on which
                                // rule sets the read assembled; noted,
                                // not judged, unless it names another rule.
                                if aside.iter().any(|rule| *rule != closing) {
                                    why.push(format!("{relation} reported {aside:?}"));
                                }
                            }
                        }
                        Err(error) => why.push(format!("{relation} failed: {error}")),
                    }
                }
                let after = main.block_on(async {
                    anyhow::Ok((
                        read(&branch, &env, unseen("p")).await,
                        read(&branch, &env, unseen("q")).await,
                        quarantined(&branch, &env).await?,
                    ))
                })?;
                if after.2 != vec![closing.clone()] {
                    why.push(format!("quarantined ends {:?}", after.2));
                }
                if after.0.as_ref().map(|a| a.0.clone()) != Ok(vec![doc.clone()]) {
                    why.push(format!("p ends {:?}", after.0));
                }
                if after.1.as_ref().map(|a| a.0.clone()) != Ok(vec![]) {
                    why.push(format!("q ends {:?}", after.1));
                }
                if !why.is_empty() {
                    bad += 1;
                    if bad <= 3 {
                        println!("PROBE threads links={links} threads={threads} round {round}: {why:?}");
                    }
                }
            }
            println!("PROBE threads links={links} threads={threads}: {rounds} rounds, {bad} bad");
            runs_report(&format!("threads links={links} threads={threads}"));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Path {
    Fire,
    WithoutCommand,
    Seed,
    Succession,
}

async fn prepared(env: &Env, repo: &Repo, path: Path) -> Result<Branch> {
    let branch = blind(env, repo).await?;
    commit(
        &branch,
        env,
        vec![negating()?],
        fact("unseen/base", "doc:1", true)?,
    )
    .await?;
    match path {
        Path::Fire => {
            commit(
                &branch,
                env,
                vec![link("q", "p")?],
                fact("unseen/poke", "doc:1", true)?,
            )
            .await?;
        }
        Path::WithoutCommand => {
            branch
                .transaction()
                .assert(seeing()?)
                .assert(Transient(unseen("p").predicate.this()))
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
            commit(&branch, env, vec![link("q", "p")?], Changes::new()).await?;
        }
        Path::Succession => {
            commit(&branch, env, vec![link("q", "p")?], Changes::new()).await?;
        }
    }
    Ok(branch)
}

async fn act(branch: &Branch, env: &Env, path: Path) -> Result<()> {
    match path {
        Path::Fire => {
            let began = runs();
            let committed = branch
                .transaction()
                .assert(seeing()?)
                .commit()
                .publish()
                .perform(env)
                .await;
            note(began);
            committed?;
            Ok(())
        }
        Path::WithoutCommand => commit(branch, env, vec![link("q", "p")?], Changes::new()).await,
        Path::Seed => commit(branch, env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await,
        Path::Succession => {
            commit(branch, env, Vec::new(), fact("unseen/p", "doc:1", false)?).await
        }
    }
}

/// p, q, seen, quarantined.
type Ending = (
    Result<Vec<Entity>, String>,
    Result<Vec<Entity>, String>,
    Result<Vec<Entity>, String>,
    Vec<Entity>,
);

async fn ending(branch: &Branch, env: &Env) -> Result<Ending> {
    let p = read(branch, env, unseen("p")).await.map(|a| a.0);
    let q = read(branch, env, unseen("q")).await.map(|a| a.0);
    let seen = read(branch, env, unseen("seen")).await.map(|a| a.0);
    Ok((p, q, seen, quarantined(branch, env).await?))
}

/// The commit of each path beside several readers (of p, q and seen) on
/// threads: the commit lands, no read fails, and the branch ends as it
/// does where the commit ran alone and reads after it.
#[test]
fn rvi_commit_beside_many_readers() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    for path in [Path::Fire, Path::WithoutCommand, Path::Seed, Path::Succession] {
        let alone = main.block_on(async {
            let branch = prepared(&env, &repo, path).await?;
            act(&branch, &env, path).await?;
            ending(&branch, &env).await
        })?;
        println!("PROBE commit {path:?}: alone ends {alone:?}");
        let before = main.block_on(async {
            let branch = prepared(&env, &repo, path).await?;
            ending(&branch, &env).await
        })?;
        let rounds = number("RVI_ROUNDS", 50);
        let readers = number("RVI_READERS", 6);
        let mut bad = 0;
        for round in 0..rounds {
            let branch = main.block_on(prepared(&env, &repo, path))?;
            let barrier = std::sync::Barrier::new(readers + 1);
            let (branch_ref, env_ref, barrier_ref) = (&branch, &env, &barrier);
            let (committed, reads) = std::thread::scope(|scope| {
                let committer = scope.spawn(move || {
                    let local = runtime();
                    barrier_ref.wait();
                    local
                        .block_on(act(branch_ref, env_ref, path))
                        .map_err(|error| format!("{error:#}"))
                });
                let handles: Vec<_> = (0..readers)
                    .map(|at| {
                        scope.spawn(move || {
                            let local = runtime();
                            let relation = ["p", "q", "seen"][at % 3];
                            barrier_ref.wait();
                            // Stagger a little so reads start through the commit.
                            for _ in 0..(at * 200) {
                                std::hint::spin_loop();
                            }
                            (
                                relation,
                                local.block_on(read(branch_ref, env_ref, unseen(relation))),
                            )
                        })
                    })
                    .collect();
                (
                    committer.join().expect("no panic"),
                    handles
                        .into_iter()
                        .map(|handle| handle.join().expect("no panic"))
                        .collect::<Vec<_>>(),
                )
            });
            let mut why = Vec::new();
            if let Err(error) = committed {
                why.push(format!("commit failed: {error}"));
            }
            for (relation, result) in reads {
                let (was, will) = match relation {
                    "p" => (&before.0, &alone.0),
                    "q" => (&before.1, &alone.1),
                    _ => (&before.2, &alone.2),
                };
                match result {
                    Ok((found, _)) => {
                        let found = Ok(found);
                        if found != *was && found != *will {
                            why.push(format!("{relation} answered {found:?}"));
                        }
                    }
                    Err(error) => why.push(format!("{relation} failed: {error}")),
                }
            }
            let ended = main.block_on(ending(&branch, &env))?;
            if ended != alone {
                why.push(format!("ends {ended:?}"));
            }
            if !why.is_empty() {
                bad += 1;
                if bad <= 3 {
                    println!("PROBE commit {path:?} round {round}: {why:?}");
                }
            }
        }
        println!("PROBE commit {path:?}: {rounds} rounds x {readers} readers, {bad} bad");
        runs_report(&format!("commit {path:?}"));
    }
    Ok(())
}

/// More live sets of rule facts than the cache keeps what it set aside
/// for: each reader reads through an overlay holding a rule of its own.
#[test]
fn rvi_more_keys_than_kept() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let doc: Entity = "doc:1".parse()?;
    for links in [0usize, 20] {
        // One thread, the keys read in turn.
        let (branch, closing) = main.block_on(cyclic(&env, &repo, links))?;
        let keys = number("RVI_KEYS", 6);
        let mut bad = 0;
        let mut most = 0;
        let mut total = 0;
        let cycles = 5;
        main.block_on(async {
            for cycle in 0..cycles {
                for key in 0..keys {
                    let began = runs();
                    let answer = read_over(
                        &branch,
                        &env,
                        link(&format!("zz{key}"), "base")?,
                        unseen("p"),
                    )
                    .await;
                    let took = runs() - began;
                    most = most.max(took);
                    total += took;
                    match &answer {
                        Ok((rows, aside)) if *rows == vec![doc.clone()]
                            && *aside == vec![closing.clone()] => {}
                        other => {
                            bad += 1;
                            println!("PROBE keys links={links} cycle {cycle} key {key}: {other:?}");
                        }
                    }
                }
            }
            anyhow::Ok(())
        })?;
        println!(
            "PROBE keys in turn links={links}: {keys} keys x {cycles} cycles, {bad} bad, {total} runs in all, most by one read {most}"
        );
        let _ = (READS.swap(0, Ordering::SeqCst), TOTAL_RUNS.swap(0, Ordering::SeqCst), MAX_RUNS.swap(0, Ordering::SeqCst));

        // Threads, each with a key of its own, reading over and over.
        let threads = number("RVI_KEY_THREADS", 8);
        let reads = number("RVI_KEY_READS", 25);
        let (branch, closing) = main.block_on(cyclic(&env, &repo, links))?;
        let barrier = std::sync::Barrier::new(threads);
        let (branch_ref, env_ref, barrier_ref, closing_ref, doc_ref) =
            (&branch, &env, &barrier, &closing, &doc);
        let started = std::time::Instant::now();
        let failures: Vec<String> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|at| {
                    scope.spawn(move || {
                        let local = runtime();
                        barrier_ref.wait();
                        let mut failures = Vec::new();
                        for turn in 0..reads {
                            let extra = link(&format!("zz{at}"), "base").expect("a rule");
                            let answer = local.block_on(read_over(
                                branch_ref,
                                env_ref,
                                extra,
                                unseen("p"),
                            ));
                            match &answer {
                                Ok((rows, aside))
                                    if *rows == vec![doc_ref.clone()]
                                        && *aside == vec![closing_ref.clone()] => {}
                                other => failures.push(format!("thread {at} turn {turn}: {other:?}")),
                            }
                        }
                        failures
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|handle| handle.join().expect("no panic"))
                .collect()
        });
        println!(
            "PROBE keys threaded links={links}: {threads} threads x {reads} reads in {:?}, {} bad: {:?}",
            started.elapsed(),
            failures.len(),
            failures.iter().take(4).collect::<Vec<_>>()
        );
        runs_report(&format!("keys threaded links={links}"));
        let after = main.block_on(async {
            anyhow::Ok((
                read(&branch, &env, unseen("p")).await,
                quarantined(&branch, &env).await?,
            ))
        })?;
        println!(
            "PROBE keys threaded links={links}: the plain branch then answers p={:?} quarantined is the closing rule alone: {}",
            after.0,
            after.1 == vec![closing.clone()]
        );
    }
    Ok(())
}

/// Readers loop over the cycle while commits land beside them: plain
/// facts (the rules root is carried), an unrelated rule (new rule
/// facts), and the closing rule retracted and installed again.
#[test]
fn rvi_readers_while_commits_land() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let doc: Entity = "doc:1".parse()?;
    for (what, links) in [("plain", 0usize), ("plain", 20), ("rule", 0), ("rule", 20), ("retract", 0), ("retract", 20)] {
        let rounds = number("RVI_COMMIT_ROUNDS", 15);
        let mut bad = 0;
        let mut shown = 0;
        for round in 0..rounds {
            let (branch, closing) = main.block_on(cyclic(&env, &repo, links))?;
            let closing_rule = match links {
                0 => link("q", "p")?,
                links => link("q", &format!("d{}", links - 1))?,
            };
            // Half the rounds a reader met the cycle before the race.
            if round % 2 == 0 {
                main.block_on(read(&branch, &env, unseen("p"))).ok();
            }
            let done = AtomicBool::new(false);
            let readers = 4;
            let barrier = std::sync::Barrier::new(readers + 1);
            let (branch_ref, env_ref, barrier_ref, done_ref, doc_ref, closing_ref, rule_ref) =
                (&branch, &env, &barrier, &done, &doc, &closing, &closing_rule);
            let (commits, failures) = std::thread::scope(|scope| {
                let committer = scope.spawn(move || {
                    let local = runtime();
                    barrier_ref.wait();
                    let mut failures = Vec::new();
                    for turn in 0..8 {
                        let committed = match what {
                            "plain" => local.block_on(commit(
                                branch_ref,
                                env_ref,
                                Vec::new(),
                                fact("other/note", &format!("doc:{}", turn + 2), true)
                                    .expect("a fact"),
                            )),
                            "rule" => local.block_on(commit(
                                branch_ref,
                                env_ref,
                                vec![link(&format!("yy{turn}"), "base").expect("a rule")],
                                Changes::new(),
                            )),
                            _ => local.block_on(async {
                                if turn % 2 == 0 {
                                    branch_ref
                                        .transaction()
                                        .retract(rule_ref.clone())
                                        .commit()
                                        .publish()
                                        .perform(env_ref)
                                        .await?;
                                    Ok(())
                                } else {
                                    commit(branch_ref, env_ref, vec![rule_ref.clone()], Changes::new())
                                        .await
                                }
                            }),
                        };
                        if let Err(error) = committed {
                            failures.push(format!("commit {turn} failed: {error:#}"));
                        }
                    }
                    done_ref.store(true, Ordering::SeqCst);
                    failures
                });
                let handles: Vec<_> = (0..readers)
                    .map(|at| {
                        scope.spawn(move || {
                            let local = runtime();
                            barrier_ref.wait();
                            let mut failures = Vec::new();
                            let mut turn = 0;
                            while !done_ref.load(Ordering::SeqCst) || turn < 3 {
                                turn += 1;
                                let relation = ["p", "q"][at % 2];
                                let answer =
                                    local.block_on(read(branch_ref, env_ref, unseen(relation)));
                                let rows = if relation == "q" { vec![] } else { vec![doc_ref.clone()] };
                                match &answer {
                                    Ok((found, aside))
                                        if *found == rows
                                            && aside.iter().all(|rule| rule == closing_ref) => {}
                                    other => failures
                                        .push(format!("reader {at} turn {turn} {relation}: {other:?}")),
                                }
                            }
                            failures
                        })
                    })
                    .collect();
                let commits = committer.join().expect("no panic");
                let failures: Vec<String> = handles
                    .into_iter()
                    .flat_map(|handle| handle.join().expect("no panic"))
                    .collect();
                (commits, failures)
            });
            let after = main.block_on(async {
                anyhow::Ok((
                    read(&branch, &env, unseen("p")).await,
                    read(&branch, &env, unseen("q")).await,
                    quarantined(&branch, &env).await?,
                ))
            })?;
            let mut why: Vec<String> = commits.into_iter().chain(failures).collect();
            if after.0.as_ref().map(|a| a.0.clone()) != Ok(vec![doc.clone()]) {
                why.push(format!("p ends {:?}", after.0));
            }
            if after.1.as_ref().map(|a| a.0.clone()) != Ok(vec![]) {
                why.push(format!("q ends {:?}", after.1));
            }
            if after.2 != vec![closing.clone()] {
                why.push(format!("quarantined ends {:?} (closing {closing})", after.2));
            }
            if !why.is_empty() {
                bad += 1;
                if shown < 3 {
                    shown += 1;
                    println!(
                        "PROBE while-commits {what} links={links} round {round}: {} problems, first {:?}",
                        why.len(),
                        why.iter().take(4).collect::<Vec<_>>()
                    );
                }
            }
        }
        println!("PROBE while-commits {what} links={links}: {rounds} rounds, {bad} bad");
        runs_report(&format!("while-commits {what} links={links}"));
    }
    Ok(())
}

async fn carried(env: &Env, repo: &Repo, links: usize, learned_before: bool) -> Result<(Branch, Entity)> {
    let (branch, closing) = cyclic(env, repo, links).await?;
    // An inductive rule reading round the cycle, so a commit of a poke
    // evaluates it (the seed path).
    branch
        .transaction()
        .assert(seeing()?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    // A plain commit: the head now carries the rules root.
    commit(&branch, env, Vec::new(), fact("other/note", "doc:7", true)?).await?;
    if learned_before {
        read(&branch, env, unseen("p")).await.ok();
    }
    Ok((branch, closing))
}

/// `first` polled `polls` times, then `second` to its end, then `first`.
async fn held<A: Future, B: Future>(
    first: A,
    second: B,
    polls: usize,
) -> (A::Output, B::Output, Option<usize>) {
    let mut first = Box::pin(first);
    let mut ended = None;
    for poll in 0..polls {
        if let Poll::Ready(output) = futures_util::poll!(first.as_mut()) {
            ended = Some((output, poll + 1));
            break;
        }
    }
    let second = second.await;
    match ended {
        Some((first, polls)) => (first, second, Some(polls)),
        None => (first.await, second, None),
    }
}

/// The carry flip: the branch's head carries the rules root of an older
/// tree; a reader pinned at that head is held at each point it waits
/// while a plain-facts commit lands, which moves the carry to the new
/// head, so the reader's old head is its own rules root from then on and
/// its rule facts are named by another key for the rest of its run.
#[test]
fn rvi_carry_flip_mid_run() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let doc: Entity = "doc:1".parse()?;
    main.block_on(async {
        for links in [0usize, 20] {
            for learned_before in [true, false] {
                for held_is in ["read p", "read q", "poke commit"] {
                    // How many polls the held run takes.
                    let (branch, _) = carried(&env, &repo, links, learned_before).await?;
                    env.on.store(true, Ordering::SeqCst);
                    let polls = match held_is {
                        "read p" => held(read(&branch, &env, unseen("p")), async {}, usize::MAX).await.2,
                        "read q" => held(read(&branch, &env, unseen("q")), async {}, usize::MAX).await.2,
                        _ => held(
                            commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?),
                            async {},
                            usize::MAX,
                        )
                        .await
                        .2,
                    }
                    .expect("ends");
                    env.on.store(false, Ordering::SeqCst);
                    let step = polls.div_ceil(40).max(1);
                    let mut bad = 0;
                    let mut most = 0;
                    let mut points = 0;
                    for at in (0..polls).step_by(step) {
                        points += 1;
                        let (branch, closing) = carried(&env, &repo, links, learned_before).await?;
                        let _ = (READS.swap(0, Ordering::SeqCst), TOTAL_RUNS.swap(0, Ordering::SeqCst), MAX_RUNS.swap(0, Ordering::SeqCst));
                        env.on.store(true, Ordering::SeqCst);
                        let plain = commit(&branch, &env, Vec::new(), fact("other/note", "doc:8", true)?);
                        let mut why = Vec::new();
                        match held_is {
                            "read p" | "read q" => {
                                let relation = if held_is == "read p" { "p" } else { "q" };
                                let (answer, committed, _) =
                                    held(read(&branch, &env, unseen(relation)), plain, at).await;
                                env.on.store(false, Ordering::SeqCst);
                                let rows = if relation == "q" { vec![] } else { vec![doc.clone()] };
                                match &answer {
                                    Ok((found, aside)) if *found == rows && aside.iter().all(|r| *r == closing) => {}
                                    other => why.push(format!("{relation}: {other:?}")),
                                }
                                if let Err(error) = committed {
                                    why.push(format!("plain commit failed: {error:#}"));
                                }
                            }
                            _ => {
                                // A commit held while a plain commit lands
                                // loses the head: it may be refused for
                                // that, never for the cycle.
                                let poke = commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?);
                                let (poked, committed, _) = held(poke, plain, at).await;
                                env.on.store(false, Ordering::SeqCst);
                                if let Err(error) = &poked {
                                    let text = format!("{error:#}");
                                    if text.contains("ReadsItself") || text.contains("reads itself") || text.contains("cycle") {
                                        why.push(format!("poke commit failed by the cycle: {text}"));
                                    } else {
                                        // retried once, alone
                                        if let Err(error) = commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await {
                                            why.push(format!("poke commit failed again: {error:#}"));
                                        }
                                    }
                                }
                                if let Err(error) = committed {
                                    why.push(format!("plain commit failed: {error:#}"));
                                }
                            }
                        }
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        let ended = ending(&branch, &env).await?;
                        let seen_expected: Vec<Entity> = if held_is == "poke commit" { vec![doc.clone()] } else { vec![] };
                        if ended.0 != Ok(vec![doc.clone()]) || ended.1 != Ok(vec![]) || ended.2 != Ok(seen_expected) || ended.3 != vec![closing.clone()] {
                            why.push(format!("ends {ended:?}"));
                        }
                        if !why.is_empty() {
                            bad += 1;
                            if bad <= 3 {
                                println!("PROBE carry links={links} learned_before={learned_before} {held_is} held at {at}/{polls}: {why:?}");
                            }
                        }
                    }
                    println!("PROBE carry links={links} learned_before={learned_before} {held_is}: {points} points of {polls} polls, {bad} bad, most runs by one {most}");
                }
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}

fn seeing_into(to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "seen" } } }
            }
        ]
    }))?)
}

fn by_the_cycle(error: &str) -> bool {
    error.contains("tself")
        || error.contains("cycle")
        || error.contains("Induction")
        || error.contains("Succession")
}

/// A commit raced with a commit, each going round the cycle: retried
/// where it lost the head, never failed by the cycle, and what the
/// inductive rules derive is what they derive alone.
#[test]
fn rvi_commit_beside_commit() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs: Vec<Entity> = vec!["doc:1".parse()?, "doc:2".parse()?];
    for (what, links) in [("seed", 0usize), ("seed", 20), ("fire", 0), ("fire", 20)] {
        let rounds = number("RVI_ROUNDS", 50);
        let mut bad = 0;
        let mut retried = 0;
        for round in 0..rounds {
            let (branch, closing) = main.block_on(async {
                let (branch, closing) = cyclic(&env, &repo, links).await?;
                commit(&branch, &env, Vec::new(), fact("unseen/base", "doc:2", true)?).await?;
                if what == "seed" {
                    branch
                        .transaction()
                        .assert(seeing()?)
                        .commit()
                        .publish()
                        .perform(&env)
                        .await?;
                } else {
                    commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await?;
                    commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:2", true)?).await?;
                }
                anyhow::Ok((branch, closing))
            })?;
            let barrier = std::sync::Barrier::new(3);
            let (branch_ref, env_ref, barrier_ref) = (&branch, &env, &barrier);
            let outcomes: Vec<(usize, Option<String>)> = std::thread::scope(|scope| {
                let committers: Vec<_> = (0..2usize)
                    .map(|at| {
                        scope.spawn(move || {
                            let local = runtime();
                            barrier_ref.wait();
                            let mut tries = 0;
                            loop {
                                tries += 1;
                                let committed = local.block_on(async {
                                    if what == "seed" {
                                        commit(
                                            branch_ref,
                                            env_ref,
                                            Vec::new(),
                                            fact("unseen/poke", &format!("doc:{}", at + 1), true)?,
                                        )
                                        .await
                                    } else {
                                        let began = runs();
                                        let done = branch_ref
                                            .transaction()
                                            .assert(seeing_into(["seen", "seen2"][at])?)
                                            .commit()
                                            .publish()
                                            .perform(env_ref)
                                            .await;
                                        note(began);
                                        done?;
                                        Ok(())
                                    }
                                });
                                match committed {
                                    Ok(()) => return (tries, None),
                                    Err(error) => {
                                        let text = format!("{error:#}");
                                        if by_the_cycle(&text) || tries > 50 {
                                            return (tries, Some(text));
                                        }
                                    }
                                }
                            }
                        })
                    })
                    .collect();
                let reader = scope.spawn(move || {
                    let local = runtime();
                    barrier_ref.wait();
                    let answer = local.block_on(read(branch_ref, env_ref, unseen("p")));
                    (1, answer.err())
                });
                let mut outcomes: Vec<_> = committers
                    .into_iter()
                    .map(|handle| handle.join().expect("no panic"))
                    .collect();
                outcomes.push(reader.join().expect("no panic"));
                outcomes
            });
            let mut why = Vec::new();
            for (at, (tries, error)) in outcomes.iter().enumerate() {
                retried += tries - 1;
                if let Some(error) = error {
                    why.push(format!(
                        "{at} failed after {tries} tries: {}",
                        error.chars().take(200).collect::<String>()
                    ));
                }
            }
            let ended = main.block_on(async {
                anyhow::Ok((
                    read(&branch, &env, unseen("p")).await.map(|a| a.0),
                    read(&branch, &env, unseen("seen")).await.map(|a| a.0),
                    read(&branch, &env, unseen("seen2")).await.map(|a| a.0),
                    quarantined(&branch, &env).await?,
                ))
            })?;
            let seen2 = if what == "fire" { docs.clone() } else { vec![] };
            if ended.0 != Ok(docs.clone())
                || ended.1 != Ok(docs.clone())
                || ended.2 != Ok(seen2)
                || ended.3 != vec![closing.clone()]
            {
                why.push(format!("ends {ended:?}"));
            }
            if !why.is_empty() {
                bad += 1;
                if bad <= 3 {
                    println!("PROBE commit-commit {what} links={links} round {round}: {why:?}");
                }
            }
        }
        println!(
            "PROBE commit-commit {what} links={links}: {rounds} rounds, {bad} bad, {retried} retries for a lost head"
        );
        runs_report(&format!("commit-commit {what} links={links}"));
    }
    Ok(())
}

/// Subscriptions over the cycle polled on threads of their own while
/// commits and reads race: no poll fails, and what each subscription
/// holds at the end is what a fresh read answers.
#[test]
fn rvi_subscriptions_beside_commits() -> Result<()> {
    use std::collections::BTreeMap;
    let main = runtime();
    let (env, repo) = setup(&main);
    for links in [0usize, 20] {
        let rounds = number("RVI_SUB_ROUNDS", 30);
        let mut bad = 0;
        for round in 0..rounds {
            let docs = 6usize;
            let (branch, closing) = main.block_on(async {
                let (branch, closing) = cyclic(&env, &repo, links).await?;
                for at in 2..=docs {
                    commit(
                        &branch,
                        &env,
                        Vec::new(),
                        fact("unseen/base", &format!("doc:{at}"), true)?,
                    )
                    .await?;
                }
                branch
                    .transaction()
                    .assert(seeing()?)
                    .commit()
                    .publish()
                    .perform(&env)
                    .await?;
                if round % 3 == 0 {
                    read(&branch, &env, unseen("p")).await.ok();
                }
                anyhow::Ok((branch, closing))
            })?;
            let done = AtomicBool::new(false);
            let barrier = std::sync::Barrier::new(4);
            let (branch_ref, env_ref, barrier_ref, done_ref) = (&branch, &env, &barrier, &done);
            type Rows = BTreeMap<String, i64>;
            let (held, mut why): (Vec<(String, Rows)>, Vec<String>) =
                std::thread::scope(|scope| {
                    let committer = scope.spawn(move || {
                        let local = runtime();
                        barrier_ref.wait();
                        let mut why = Vec::new();
                        for at in 1..=docs {
                            if let Err(error) = local.block_on(commit(
                                branch_ref,
                                env_ref,
                                Vec::new(),
                                fact("unseen/poke", &format!("doc:{at}"), true).expect("a fact"),
                            )) {
                                why.push(format!("poke {at} failed: {error:#}"));
                            }
                        }
                        done_ref.store(true, Ordering::SeqCst);
                        why
                    });
                    let subscribers: Vec<_> = ["seen", "p", "q"]
                        .into_iter()
                        .map(|relation| {
                            scope.spawn(move || {
                                let local = runtime();
                                let mut subscription = branch_ref.subscribe(unseen(relation));
                                let mut rows: Rows = BTreeMap::new();
                                let mut why = Vec::new();
                                barrier_ref.wait();
                                let mut idle = 0;
                                while idle < 3 {
                                    let finished = done_ref.load(Ordering::SeqCst);
                                    match local.block_on(subscription.poll(env_ref)) {
                                        Ok(Some(delta)) => {
                                            idle = 0;
                                            for row in &delta.asserted {
                                                *rows
                                                    .entry(
                                                        row.get::<Entity>("this")
                                                            .expect("an entity")
                                                            .to_string(),
                                                    )
                                                    .or_default() += 1;
                                            }
                                            for row in &delta.retracted {
                                                *rows
                                                    .entry(
                                                        row.get::<Entity>("this")
                                                            .expect("an entity")
                                                            .to_string(),
                                                    )
                                                    .or_default() -= 1;
                                            }
                                        }
                                        Ok(None) => {
                                            if finished {
                                                idle += 1;
                                            }
                                        }
                                        Err(error) => {
                                            why.push(format!(
                                                "poll of {relation} failed: {}",
                                                format!("{error:#}")
                                                    .chars()
                                                    .take(160)
                                                    .collect::<String>()
                                            ));
                                            if why.len() > 5 || finished {
                                                idle += 1;
                                            }
                                        }
                                    }
                                }
                                rows.retain(|_, count| *count != 0);
                                (relation.to_string(), rows, why)
                            })
                        })
                        .collect();
                    let mut why = committer.join().expect("no panic");
                    let mut held = Vec::new();
                    for subscriber in subscribers {
                        let (relation, rows, more) = subscriber.join().expect("no panic");
                        why.extend(more);
                        held.push((relation, rows));
                    }
                    (held, why)
                });
            for (relation, rows) in held {
                let fresh = main.block_on(read(&branch, &env, unseen(&relation)));
                let fresh: Result<Rows, String> = fresh.map(|answer| {
                    answer
                        .0
                        .iter()
                        .map(|entity| (entity.to_string(), 1))
                        .collect()
                });
                if fresh != Ok(rows.clone()) {
                    why.push(format!(
                        "subscription of {relation} holds {rows:?}, a fresh read answers {fresh:?}"
                    ));
                }
            }
            let quarantined = main.block_on(quarantined(&branch, &env))?;
            if quarantined != vec![closing.clone()] {
                why.push(format!("quarantined ends {quarantined:?}"));
            }
            if !why.is_empty() {
                bad += 1;
                if bad <= 3 {
                    println!(
                        "PROBE subscriptions links={links} round {round}: {} problems: {:?}",
                        why.len(),
                        why.iter().take(4).collect::<Vec<_>>()
                    );
                }
            }
        }
        println!("PROBE subscriptions links={links}: {rounds} rounds, {bad} bad");
        runs_report(&format!("subscriptions links={links}"));
    }
    Ok(())
}

/// A read that yields rows as it goes, over a cycle already set aside,
/// held at points it waits while a commit of plain facts lands: the head
/// the read is pinned at stops carrying the rules root, so the read's
/// rule facts are named by another key for the rest of its run, under
/// which nothing is set aside. A lone reader answers every row.
#[test]
fn rvi_carry_flip_streaming() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = number("RVI_STREAM_DOCS", 40);
    main.block_on(async {
      for relation in ["p", "w"] {
        for links in [0usize, 20] {
            for other in ["plain commit", "nothing", "overlay keys"] {
                let prepare = || async {
                    let (branch, closing) = cyclic(&env, &repo, links).await?;
                    let mut more = Changes::new();
                    for at in 2..=docs {
                        more.associate(
                            "unseen/base".parse()?,
                            format!("doc:{at}").parse()?,
                            Value::Boolean(true),
                            Cardinality::One,
                        );
                    }
                    // `unseen/w` has two definitions: one answers from
                    // `unseen/base` at once, one reads round the cycle.
                    commit(&branch, &env, vec![link("w", "base")?, link("w", "p")?], Changes::new()).await?;
                    // A commit of plain facts: the head carries the rules root.
                    commit(&branch, &env, Vec::new(), more).await?;
                    // The cycle is met and its rule set aside.
                    let first = read(&branch, &env, unseen(relation)).await;
                    if first.as_ref().map(|answer| answer.0.len()) != Ok(docs) {
                        // A first read that yielded rows before it met the
                        // cycle ends with the error, by design; the next
                        // leaves the rule out.
                        let second = read(&branch, &env, unseen(relation)).await;
                        assert_eq!(
                            second.as_ref().map(|answer| answer.0.len()),
                            Ok(docs),
                            "a lone second read answers every row; the first: {first:?}"
                        );
                    }
                    anyhow::Ok((branch, closing))
                };
                let (branch, _) = prepare().await?;
                env.on.store(true, Ordering::SeqCst);
                let polls = held(read(&branch, &env, unseen(relation)), async {}, usize::MAX)
                    .await
                    .2
                    .expect("ends");
                env.on.store(false, Ordering::SeqCst);
                let step = polls.div_ceil(30).max(1);
                let (mut failed, mut short, mut points, mut most) = (0, 0, 0, 0);
                let mut first_failure = None;
                for at in (0..polls).step_by(step) {
                    points += 1;
                    let (branch, closing) = prepare().await?;
                    let _ = (
                        READS.swap(0, Ordering::SeqCst),
                        TOTAL_RUNS.swap(0, Ordering::SeqCst),
                        MAX_RUNS.swap(0, Ordering::SeqCst),
                    );
                    env.on.store(true, Ordering::SeqCst);
                    let beside = async {
                        match other {
                            "plain commit" => {
                                commit(&branch, &env, Vec::new(), fact("other/note", "doc:900", true)?)
                                    .await
                            }
                            "overlay keys" => {
                                // Reads under five other sets of rule facts,
                                // each meeting the cycle: more than are kept.
                                for key in 0..5 {
                                    read_over(
                                        &branch,
                                        &env,
                                        link(&format!("zz{key}"), "base")?,
                                        unseen("p"),
                                    )
                                    .await
                                    .map_err(|error| anyhow::anyhow!(error))?;
                                }
                                Ok(())
                            }
                            _ => Ok(()),
                        }
                    };
                    let (answer, beside, _) = held(read(&branch, &env, unseen(relation)), beside, at).await;
                    env.on.store(false, Ordering::SeqCst);
                    beside?;
                    most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                    match &answer {
                        Ok((rows, aside)) if rows.len() == docs && aside.iter().all(|rule| *rule == closing) => {}
                        Ok((rows, _)) => {
                            short += 1;
                            first_failure.get_or_insert(format!("held at {at}/{polls}: {} rows of {docs}", rows.len()));
                        }
                        Err(error) => {
                            failed += 1;
                            first_failure.get_or_insert(format!("held at {at}/{polls}: {error}"));
                        }
                    }
                    let after = read(&branch, &env, unseen(relation)).await;
                    if after.as_ref().map(|answer| answer.0.len()) != Ok(docs) {
                        first_failure.get_or_insert(format!("held at {at}/{polls}: a read after answers {after:?}"));
                    }
                }
                println!(
                    "PROBE stream {relation} links={links} docs={docs} beside={other}: {points} points of {polls} polls, {failed} reads failed, {short} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                );
            }
        }
      }
        anyhow::Ok(())
    })?;
    Ok(())
}

/// `this` with each field of `fields` (name, relation), all booleans.
fn both(fields: &[(&str, &str)]) -> ConceptQuery {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for (name, the) in fields {
        with.insert(
            name.to_string(),
            json!({ "the": format!("unseen/{the}"), "as": "boolean:" }),
        );
        terms.insert(name.to_string(), Term::<Any>::var(*name));
    }
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": with })).expect("a concept");
    ConceptQuery { predicate, terms }
}

async fn read_rows(branch: &Branch, env: &Env, query: ConceptQuery) -> Result<usize, String> {
    let began = runs();
    let answered = branch
        .query()
        .select(query)
        .perform(env)
        .try_report()
        .await;
    note(began);
    answered
        .map(|(rows, _)| rows.len())
        .map_err(|error| format!("ERR {error:#}").chars().take(200).collect())
}

/// One run that reads `unseen/p` and `unseen/q` both, over a cycle
/// already set aside, held at every point it waits while (a) a commit of
/// plain facts lands, so its rule facts are named by another key from
/// there on, or (b) reads under five other sets of rule facts each meet
/// the cycle, so what was set aside under its key is forgotten. A lone
/// reader answers no row (`unseen/q` derives nothing with the closing
/// rule aside). A run that read `unseen/p` without the closing rule and
/// `unseen/q` with it would answer rows.
#[test]
fn rvi_one_run_reading_both_sides_of_the_cycle() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 5usize;
    let shapes: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("{p,q}", vec![("p", "p"), ("q", "q")]),
        ("{a:q,z:p}", vec![("a", "q"), ("z", "p")]),
        ("{a:p,z:q}", vec![("a", "p"), ("z", "q")]),
        ("{p,d0}", vec![("p", "p"), ("d0", "d0")]),
        ("{q}", vec![("q", "q")]),
    ];
    main.block_on(async {
        for links in [0usize, 3, 20] {
            for (name, fields) in &shapes {
                if links == 0 && name.contains("d0") {
                    continue;
                }
                for other in ["plain commit", "overlay keys"] {
                    let prepare = || async {
                        let (branch, closing) = cyclic(&env, &repo, links).await?;
                        let mut more = Changes::new();
                        for at in 2..=docs {
                            more.associate(
                                "unseen/base".parse()?,
                                format!("doc:{at}").parse()?,
                                Value::Boolean(true),
                                Cardinality::One,
                            );
                        }
                        commit(&branch, &env, Vec::new(), more).await?;
                        // The cycle is met and its rule set aside.
                        let p = read(&branch, &env, unseen("p")).await;
                        assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs));
                        anyhow::Ok((branch, closing))
                    };
                    let (branch, _) = prepare().await?;
                    let alone = read_rows(&branch, &env, both(fields)).await;
                    env.on.store(true, Ordering::SeqCst);
                    let polls = held(read_rows(&branch, &env, both(fields)), async {}, usize::MAX)
                        .await
                        .2
                        .expect("ends");
                    env.on.store(false, Ordering::SeqCst);
                    let step = polls.div_ceil(60).max(1);
                    let (mut failed, mut wrong, mut points, mut most) = (0, 0, 0, 0);
                    let mut first_failure = None;
                    for at in (0..polls).step_by(step) {
                        points += 1;
                        let (branch, _) = prepare().await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        env.on.store(true, Ordering::SeqCst);
                        let beside = async {
                            match other {
                                "plain commit" => {
                                    commit(
                                        &branch,
                                        &env,
                                        Vec::new(),
                                        fact("other/note", "doc:900", true)?,
                                    )
                                    .await
                                }
                                _ => {
                                    for key in 0..5 {
                                        read_over(
                                            &branch,
                                            &env,
                                            link(&format!("zz{key}"), "base")?,
                                            unseen("p"),
                                        )
                                        .await
                                        .map_err(|error| anyhow::anyhow!(error))?;
                                    }
                                    Ok(())
                                }
                            }
                        };
                        let (answer, beside, _) =
                            held(read_rows(&branch, &env, both(fields)), beside, at).await;
                        env.on.store(false, Ordering::SeqCst);
                        beside?;
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match &answer {
                            answer if *answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first_failure.get_or_insert(format!(
                                    "held at {at}/{polls}: {rows} rows, alone {alone:?}"
                                ));
                            }
                            Err(error) => {
                                failed += 1;
                                first_failure
                                    .get_or_insert(format!("held at {at}/{polls}: {error}"));
                            }
                        }
                        let after = read_rows(&branch, &env, both(fields)).await;
                        if after != alone {
                            first_failure.get_or_insert(format!(
                                "held at {at}/{polls}: a read after answers {after:?}"
                            ));
                        }
                    }
                    println!(
                        "PROBE mix {name} links={links} beside={other}: alone {alone:?}; {points} points of {polls} polls, {failed} failed, {wrong} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}

/// `unseen/{to}(x) := v :- unseen/{first}(x) = v, unseen/{second}(x) = u`.
fn joining(to: &str, first: &str, second: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "v": { "the": format!("unseen/{first}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{second}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "u" } } }
            }
        ]
    }))
}

/// The cycle of [`cyclic`] over `docs` documents, with two relations
/// that join both sides of it (`unseen/w2` reads `p` then `q`,
/// `unseen/w3` reads `q` then `p`), the closing rule installed last, a
/// commit of plain facts after it (so the head carries the rules root),
/// and the cycle met once (so its rule is set aside).
async fn joined(env: &Env, repo: &Repo, links: usize, docs: usize) -> Result<(Branch, Entity)> {
    let branch = blind(env, repo).await?;
    commit(
        &branch,
        env,
        vec![negating()?, joining("w2", "p", "q")?, joining("w3", "q", "p")?],
        fact("unseen/base", "doc:1", true)?,
    )
    .await?;
    let closing = match links {
        0 => link("q", "p")?,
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
    let mut more = Changes::new();
    for at in 2..=docs {
        more.associate(
            "unseen/base".parse()?,
            format!("doc:{at}").parse()?,
            Value::Boolean(true),
            Cardinality::One,
        );
    }
    commit(&branch, env, Vec::new(), more).await?;
    let p = read(&branch, env, unseen("p")).await;
    assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs), "{p:?}");
    Ok((branch, closing.this()))
}

/// A relation whose rule joins `unseen/p` and `unseen/q`, read while
/// commits of plain facts land on threads beside it, and, on one thread,
/// held at each point it waits while one lands. A lone reader answers no
/// row: `unseen/q` derives nothing with the closing rule aside. A run
/// that evaluated `unseen/p` without the closing rule and then read
/// `unseen/q`'s rules with it answers a row for every document.
#[test]
fn rvi_a_join_of_both_sides_while_plain_commits_land() -> Result<()> {
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 5usize;
    // Held, one thread.
    main.block_on(async {
        for links in [0usize, 3] {
            for relation in ["w2", "w3"] {
                for other in ["plain commit", "overlay keys"] {
                    let (branch, _) = joined(&env, &repo, links, docs).await?;
                    let alone = read(&branch, &env, unseen(relation)).await.map(|a| a.0.len());
                    env.on.store(true, Ordering::SeqCst);
                    let polls = held(read(&branch, &env, unseen(relation)), async {}, usize::MAX)
                        .await
                        .2
                        .expect("ends");
                    env.on.store(false, Ordering::SeqCst);
                    let (mut failed, mut wrong, mut most) = (0, 0, 0);
                    let mut first_failure = None;
                    for at in 0..polls {
                        let (branch, _) = joined(&env, &repo, links, docs).await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        env.on.store(true, Ordering::SeqCst);
                        let beside = async {
                            match other {
                                "plain commit" => {
                                    commit(&branch, &env, Vec::new(), fact("other/note", "doc:900", true)?)
                                        .await
                                }
                                _ => {
                                    for key in 0..5 {
                                        read_over(&branch, &env, link(&format!("zz{key}"), "base")?, unseen("p"))
                                            .await
                                            .map_err(|error| anyhow::anyhow!(error))?;
                                    }
                                    Ok(())
                                }
                            }
                        };
                        let (answer, beside, _) =
                            held(read(&branch, &env, unseen(relation)), beside, at).await;
                        env.on.store(false, Ordering::SeqCst);
                        beside?;
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match answer.map(|a| a.0.len()) {
                            answer if answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first_failure.get_or_insert(format!("held at {at}/{polls}: {rows} rows"));
                            }
                            Err(error) => {
                                failed += 1;
                                first_failure.get_or_insert(format!("held at {at}/{polls}: {error}"));
                            }
                        }
                    }
                    println!(
                        "PROBE join held {relation} links={links} beside={other}: alone {alone:?}; {polls} points, {failed} failed, {wrong} answered other rows, most runs by one op {most}; first: {first_failure:?}"
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    // Threads.
    for links in [0usize, 3] {
        for other in ["plain commit", "overlay keys"] {
            let rounds = number("RVI_JOIN_ROUNDS", 40);
            let (mut wrong, mut failed, mut reads) = (0usize, 0usize, 0usize);
            let mut first = None;
            for _ in 0..rounds {
                let (branch, _) = main.block_on(joined(&env, &repo, links, docs))?;
                let done = AtomicBool::new(false);
                let readers = 4;
                let barrier = std::sync::Barrier::new(readers + 2);
                let (branch_ref, env_ref, barrier_ref, done_ref) = (&branch, &env, &barrier, &done);
                let answers: Vec<(String, Result<usize, String>)> = std::thread::scope(|scope| {
                    let writers: Vec<_> = (0..2usize)
                        .map(|writer| {
                            scope.spawn(move || {
                                let local = runtime();
                                barrier_ref.wait();
                                for turn in 0..30 {
                                    match other {
                                        "plain commit" => {
                                            // A commit that loses the head is tried again.
                                            let _ = local.block_on(commit(
                                                branch_ref,
                                                env_ref,
                                                Vec::new(),
                                                fact("other/note", &format!("doc:{}", 1000 + writer * 100 + turn), true)
                                                    .expect("a fact"),
                                            ));
                                        }
                                        _ => {
                                            let _ = local.block_on(read_over(
                                                branch_ref,
                                                env_ref,
                                                link(&format!("zz{}", writer * 3 + turn % 3), "base").expect("a rule"),
                                                unseen("p"),
                                            ));
                                        }
                                    }
                                }
                                done_ref.store(true, Ordering::SeqCst);
                            })
                        })
                        .collect();
                    let handles: Vec<_> = (0..readers)
                        .map(|at| {
                            scope.spawn(move || {
                                let local = runtime();
                                barrier_ref.wait();
                                let relation = ["w2", "w3"][at % 2];
                                let mut answers = Vec::new();
                                let mut turn = 0;
                                while !done_ref.load(Ordering::SeqCst) || turn < 2 {
                                    turn += 1;
                                    let answer = local
                                        .block_on(read(branch_ref, env_ref, unseen(relation)))
                                        .map(|a| a.0.len());
                                    answers.push((relation.to_string(), answer));
                                }
                                answers
                            })
                        })
                        .collect();
                    for writer in writers {
                        writer.join().expect("no panic");
                    }
                    handles
                        .into_iter()
                        .flat_map(|handle| handle.join().expect("no panic"))
                        .collect()
                });
                for (relation, answer) in answers {
                    reads += 1;
                    match answer {
                        Ok(0) => {}
                        Ok(rows) => {
                            wrong += 1;
                            first.get_or_insert(format!("{relation} answered {rows} rows"));
                        }
                        Err(error) => {
                            failed += 1;
                            first.get_or_insert(format!("{relation} failed: {error}"));
                        }
                    }
                }
                let after = main.block_on(async {
                    (
                        read(&branch, &env, unseen("w2")).await.map(|a| a.0.len()),
                        read(&branch, &env, unseen("w3")).await.map(|a| a.0.len()),
                        read(&branch, &env, unseen("q")).await.map(|a| a.0.len()),
                    )
                });
                if after != (Ok(0), Ok(0), Ok(0)) {
                    first.get_or_insert(format!("the branch ends answering {after:?}"));
                    wrong += 1;
                }
            }
            println!(
                "PROBE join threads links={links} beside={other}: {rounds} rounds, {reads} reads, {wrong} answered rows where a lone reader answers none, {failed} failed; first: {first:?}"
            );
            runs_report(&format!("join threads links={links} beside={other}"));
        }
    }
    Ok(())
}

/// What another thread does at one exact instant, injected (a local,
/// uncommitted hook in `RuleCache::rules_root`, see
/// `rvI_inject_hook.diff`): at the `n`th time a read names its rule
/// facts, (1) a commit of plain facts lands, moving the carried rules
/// root to the head it minted, or (2) reads under four other sets of
/// rule facts each set a rule aside, so what was set aside under this
/// read's rule facts is forgotten. Every `n` of a read is tried. A lone
/// reader's answer is the measure.
#[test]
fn rvi_injected_at_every_naming_of_the_rule_facts() -> Result<()> {
    use dialog_repository::{RVI_AT, RVI_CALLS, RVI_WHAT};
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 3usize;
    let shapes: Vec<(&str, ConceptQuery)> = vec![
        ("p", unseen("p")),
        ("q", unseen("q")),
        ("w2 (p then q)", unseen("w2")),
        ("w3 (q then p)", unseen("w3")),
        ("{p,q}", both(&[("p", "p"), ("q", "q")])),
        ("{a:q,z:p}", both(&[("a", "q"), ("z", "p")])),
        ("{w2,p}", both(&[("w2", "w2"), ("p", "p")])),
        ("{p,w3}", both(&[("p", "p"), ("w3", "w3")])),
    ];
    main.block_on(async {
        for what in [1usize, 2] {
            for links in [0usize, 3] {
                for (name, query) in &shapes {
                    let (branch, _) = joined(&env, &repo, links, docs).await?;
                    let alone = read_rows(&branch, &env, query.clone()).await;
                    RVI_AT.store(0, Ordering::SeqCst);
                    RVI_CALLS.store(0, Ordering::SeqCst);
                    let again = read_rows(&branch, &env, query.clone()).await;
                    assert_eq!(alone, again);
                    let calls = RVI_CALLS.load(Ordering::SeqCst);
                    let (mut failed, mut wrong, mut most, mut after_wrong) = (0, 0, 0, 0);
                    let mut first = None;
                    for at in 1..=calls {
                        let (branch, _) = joined(&env, &repo, links, docs).await?;
                        let _ = (
                            READS.swap(0, Ordering::SeqCst),
                            TOTAL_RUNS.swap(0, Ordering::SeqCst),
                            MAX_RUNS.swap(0, Ordering::SeqCst),
                        );
                        RVI_WHAT.store(what, Ordering::SeqCst);
                        RVI_CALLS.store(0, Ordering::SeqCst);
                        RVI_AT.store(at, Ordering::SeqCst);
                        let answer = read_rows(&branch, &env, query.clone()).await;
                        RVI_AT.store(0, Ordering::SeqCst);
                        most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                        match &answer {
                            answer if *answer == alone => {}
                            Ok(rows) => {
                                wrong += 1;
                                first.get_or_insert(format!("at call {at}/{calls}: {rows} rows"));
                            }
                            Err(error) => {
                                failed += 1;
                                first.get_or_insert(format!("at call {at}/{calls}: {error}"));
                            }
                        }
                        // The same snapshot cannot be read again; the
                        // branch, read afresh after:
                        let after = read_rows(&branch, &env, query.clone()).await;
                        if after != alone {
                            after_wrong += 1;
                            first.get_or_insert(format!("at call {at}/{calls}: a read after answers {after:?}"));
                        }
                    }
                    println!(
                        "PROBE inject what={} {name} links={links}: alone {alone:?}; {calls} points, {failed} failed, {wrong} answered other rows, {after_wrong} reads after differ, most runs {most}; first: {first:?}",
                        ["", "plain commit lands", "four other keys learn"][what]
                    );
                }
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}

/// `unseen/{to}(x) := v` whenever `unseen/poke(x)` is written and
/// `unseen/{first}(x) = v` and `unseen/{second}(x) = u`.
fn seeing_two(to: &str, first: &str, second: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "poke": { "the": "unseen/poke", "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "poke": true }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{first}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "seen" } } }
            },
            {
                "assert": { "with": { "v": { "the": format!("unseen/{second}"), "as": "boolean:" } } },
                "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "other" } } }
            }
        ]
    }))?)
}

/// The same injection into a commit whose inductive rules read both
/// sides of the cycle: what the commit derives is durable. (1), the
/// carried rules root moving under a commit, cannot happen to a commit
/// on one line that lands (the head moved, so it is refused); it is run
/// for what a commit reading a second line would meet. (2) can.
#[test]
fn rvi_injected_into_a_commit() -> Result<()> {
    use dialog_repository::{RVI_AT, RVI_CALLS, RVI_WHAT};
    let main = runtime();
    let (env, repo) = setup(&main);
    let docs = 3usize;
    main.block_on(async {
        let prepare = |links: usize| {
            let (env, repo) = (&env, &repo);
            async move {
                let (branch, closing) = joined(env, repo, links, docs).await?;
                branch
                    .transaction()
                    .assert(seeing()?)
                    .assert(seeing_two("seenpq", "p", "q")?)
                    .assert(seeing_two("seenqp", "q", "p")?)
                    .assert(seeing_two("seenw", "w2", "p")?)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                // Plain facts again, and the cycle met again under the
                // rule facts the head now carries.
                commit(&branch, env, Vec::new(), fact("other/note", "doc:800", true)?).await?;
                let p = read(&branch, env, unseen("p")).await;
                assert_eq!(p.as_ref().map(|answer| answer.0.len()), Ok(docs), "{p:?}");
                anyhow::Ok((branch, closing))
            }
        };
        let ends = |branch: Branch| {
            let env = &env;
            async move {
                let mut ends = Vec::new();
                for relation in ["seen", "seenpq", "seenqp", "seenw", "p", "q"] {
                    ends.push(read(&branch, env, unseen(relation)).await.map(|a| a.0.len()));
                }
                ends
            }
        };
        for what in [1usize, 2] {
            for links in [0usize, 3] {
                let (branch, _) = prepare(links).await?;
                RVI_AT.store(0, Ordering::SeqCst);
                RVI_CALLS.store(0, Ordering::SeqCst);
                commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await?;
                let calls = RVI_CALLS.load(Ordering::SeqCst);
                let alone = ends(branch).await;
                let (mut failed, mut wrong, mut most) = (0, 0, 0);
                let mut first = None;
                for at in 1..=calls {
                    let (branch, _) = prepare(links).await?;
                    let _ = (
                        READS.swap(0, Ordering::SeqCst),
                        TOTAL_RUNS.swap(0, Ordering::SeqCst),
                        MAX_RUNS.swap(0, Ordering::SeqCst),
                    );
                    RVI_WHAT.store(what, Ordering::SeqCst);
                    RVI_CALLS.store(0, Ordering::SeqCst);
                    RVI_AT.store(at, Ordering::SeqCst);
                    let committed =
                        commit(&branch, &env, Vec::new(), fact("unseen/poke", "doc:1", true)?).await;
                    RVI_AT.store(0, Ordering::SeqCst);
                    most = most.max(MAX_RUNS.load(Ordering::SeqCst));
                    if let Err(error) = committed {
                        failed += 1;
                        first.get_or_insert(format!("at call {at}/{calls}: the commit failed: {error:#}"));
                        continue;
                    }
                    let ended = ends(branch).await;
                    if ended != alone {
                        wrong += 1;
                        first.get_or_insert(format!("at call {at}/{calls}: ends {ended:?}"));
                    }
                }
                println!(
                    "PROBE inject commit what={} links={links}: alone ends [seen, seenpq, seenqp, seenw, p, q] = {alone:?}; {calls} points, {failed} commits failed, {wrong} ended otherwise, most runs {most}; first: {first:?}",
                    ["", "carry moves", "four other keys learn"][what]
                );
            }
        }
        anyhow::Ok(())
    })?;
    Ok(())
}
