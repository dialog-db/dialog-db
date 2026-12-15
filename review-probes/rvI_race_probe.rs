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
