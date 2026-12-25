#![allow(deprecated)]
use std::any::Any;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::time::Instant;

use anyhow::{Result, bail, ensure};
use dialog_capability::{Command, Provider, Resume, Subject};
use dialog_common::helpers::entropy;
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, open_peer_as, test_owned};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::{
    Branch, CommitError, Layer, LayerDeclaration, LayerType, Repository, RepositoryExt as _, Stack,
};
use dialog_search_tree::{DialogSearchTreeError, nodes};
use dialog_storage::DialogStorageError;
use dialog_storage::provider::storage::{NativeSpace, Storage};

/// Fails the `at`-th write of nodes, and yields a different number of
/// times before each effect, so that what runs together ends in any order.
struct Rough<P> {
    inner: P,
    at: u64,
    writes: Arc<AtomicU64>,
    asked: Arc<AtomicU64>,
    shuffle: u64,
    millis: bool,
    /// Nodes no store holds, and the nodes asked for.
    lost: Arc<std::sync::Mutex<std::collections::HashSet<dialog_common::Blake3Hash>>>,
    read: Arc<std::sync::Mutex<std::collections::HashSet<dialog_common::Blake3Hash>>>,
}
impl<P: Holds> Holds for Rough<P> {
    fn held(&self, key: &str) -> Option<Held> { self.inner.held(key) }
    fn hold(&self, key: String, handle: Held) { self.inner.hold(key, handle) }
    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held { self.inner.held_or(key, make) }
}
impl<C, P> Provider<C> for Rough<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        if (&input as &dyn Any).is::<nodes::Write<CorpusNode>>() {
            let n = self.writes.fetch_add(1, SeqCst) + 1;
            if self.at != 0 && n >= self.at {
                let answer: Result<(), DialogSearchTreeError> =
                    Err(DialogSearchTreeError::Storage(DialogStorageError::Storage("the disk failed".into())));
                let answer: Box<dyn Any> = Box::new(answer);
                if let Ok(out) = answer.downcast::<C::Output>() {
                    return Resume::now(*out);
                }
            }
        }
        if let Some(read) = (&input as &dyn Any).downcast_ref::<nodes::Read<CorpusNode>>() {
            self.read.lock().unwrap().insert(read.name.clone());
            if self.lost.lock().unwrap().contains(&read.name) {
                let answer: Result<Option<CorpusNode>, DialogSearchTreeError> = Ok(None);
                let answer: Box<dyn Any> = Box::new(answer);
                if let Ok(out) = answer.downcast::<C::Output>() { return Resume::now(*out); }
            }
        }
        let k = self.asked.fetch_add(1, SeqCst);
        let turns = (k.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ self.shuffle).wrapping_mul(0xBF58_476D_1CE4_E5B9) >> 61;
        if self.shuffle == 0 { return self.inner.execute(input); }
        let millis = self.millis;
        Resume::later(async move {
            for _ in 0..turns { tokio::task::yield_now().await; }
            if millis { tokio::time::sleep(std::time::Duration::from_millis(turns)).await; }
            self.inner.execute(input).await
        })
    }
}
fn rough<P: Clone>(inner: &P, at: u64, shuffle: u64) -> Rough<P> {
    Rough { inner: inner.clone(), at, writes: Default::default(), asked: Default::default(), shuffle, millis: false, lost: Default::default(), read: Default::default() }
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn name(layer: usize) -> String { format!("memory:layer-{layer}") }
fn put(c: &mut Changes, layer: usize, the: &str, of: &str, is: &str, many: bool) -> Result<()> {
    c.associate_in(name(layer).parse()?, the.parse()?, of.parse()?, Value::String(is.into()),
        if many { Cardinality::Many } else { Cardinality::One });
    Ok(())
}
async fn native(seed: &Seed, root: &std::path::Path) -> Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)> {
    let profile = open_peer_as(
        test_owned(Storage::<NativeSpace>::default()).await,
        Location::new(Directory::At(root.to_string_lossy().into_owned()), seed.name("profile")),
        seed.credential("profile").await?,
    ).await?;
    let operator = profile.session(b"test").space(profile.state()).allow(Subject::any()).await?;
    Ok((operator, profile))
}
async fn declared<S: PeerSpace>(seed: &Seed, op: &Peer<S, Session>, profile: &Peer<S>, layers: usize) -> Result<Repository> {
    let called = seed.name("space");
    profile.space(called.clone()).create().with_credential(seed.signer("space").await?).perform(op).await?;
    let repo = profile.space(called).open().perform(op).await?;
    let branch = repo.branch("main").open().perform(op).await?;
    let mut t = branch.transaction();
    for layer in 0..layers { t = t.assert(LayerDeclaration::new(name(layer).parse()?, LayerType::Branch)); }
    t.commit().publish().perform(op).await?;
    Ok(repo)
}
async fn open<S: PeerSpace>(repo: &Repository, op: &Peer<S, Session>) -> Result<(Branch, Stack)> {
    let branch = repo.branch("main").open().perform(op).await?;
    let stack = branch.stack().perform(op).await?;
    Ok((branch, stack))
}
fn stands(stack: &Stack, layers: usize) -> Result<Vec<String>> {
    let mut at = vec![format!("{:?}", stack.primary().revision())];
    for layer in 0..layers {
        at.push(match stack.layer(&name(layer).parse()?) {
            Some(Layer::Durable(d)) => format!("{:?}", d.revision()),
            other => bail!("{layer} is {}", other.is_some()),
        });
    }
    Ok(at)
}
fn short(all: &[String]) -> String {
    use std::hash::{DefaultHasher, Hash, Hasher};
    all.iter().map(|s| { let mut h = DefaultHasher::new(); s.hash(&mut h); format!("{:08x}", h.finish() as u32) }).collect::<Vec<_>>().join(" ")
}

const LAYERS: usize = 20;

/// Random commits over twenty layers; where each stands after each.
async fn same<S: PeerSpace>(value: u64, op: Peer<S, Session>, profile: Peer<S>, seed: &Seed, shuffle: u64) -> Result<()> {
    let repo = declared(seed, &op, &profile, LAYERS).await?;
    let (branch, _) = open(&repo, &op).await?;
    let mut analyzer = dialog_notation::Analyzer::new()?;
    for text in ["(claim (:c/go* text) :app.c/go)\n(claim (:o/v* text) :app.o/v)",
        "(effect (?t :c/go* ?n :in _) :name :c/fan (assert (?t :o/v* ?n :in memory:layer-3)) (assert (?t :o/v* ?n :in memory:layer-1)) (assert (?t :o/v* ?n :in memory:layer-17)))"] {
        let checked = dialog_notation::check(&analyzer, text);
        if let Some(r) = checked.refusals().next() { bail!("{}", r.message) }
        dialog_notation::apply(&mut analyzer, &branch, &checked, &op).await.map_err(|e| anyhow::anyhow!("{e:?}"))?;
    }
    let env = rough(&op, 0, shuffle);
    let mut rng = Rng(value);
    let (_, mut stack) = open(&repo, &op).await?;
    for round in 0..25 {
        let mut changes = |rng: &mut Rng| -> Result<Changes> {
            let mut c = Changes::new();
            for _ in 0..1 + rng.below(if round % 5 == 0 { 300 } else { 12 }) {
                let of = format!("doc:{}", rng.below(40));
                let layer = rng.below(LAYERS as u64) as usize;
                match rng.below(6) {
                    0 => for l in 0..LAYERS { put(&mut c, l, "d/same", &of, &format!("s{}", rng.below(3)), false)? },
                    1 => put(&mut c, layer, "d/many", &of, &format!("m{}", rng.below(4)), true)?,
                    2 => c.dissociate_in(name(layer).parse()?, "d/many".parse()?, of.parse()?, Value::String(format!("m{}", rng.below(4)))),
                    3 => put(&mut c, layer, "app.c/go", &of, &format!("g{}", rng.below(4)), true)?,
                    4 => put(&mut c, layer, "d/big", &of, &"x".repeat(9000 + rng.below(9) as usize), false)?,
                    _ => put(&mut c, layer, "d/one", &of, &format!("o{}", rng.below(9)), false)?,
                }
            }
            Ok(c)
        };
        let first = changes(&mut rng)?;
        let done = if rng.below(3) == 0 {
            let second = changes(&mut rng)?;
            let batch = stack.transaction().assert(first).commit().perform(&env).await?;
            batch.transaction().assert(second).commit().publish().perform(&env).await.map(|_| ())
        } else {
            stack.transaction().assert(first).commit().publish().perform(&env).await.map(|_| ())
        };
        if round % 7 == 3 { stack = open(&repo, &op).await?.1; }
        if std::env::var("RAW").is_ok() { println!("{:#?}", stands(&stack, LAYERS)?); }
        println!("{value} {round} {:?} {}", done.map_err(|e| e.to_string()), short(&stands(&stack, LAYERS)?));
    }
    Ok(())
}

/// A commit into ten layers whose n-th write of nodes fails, for every n.
async fn fails<S: PeerSpace>(op: Peer<S, Session>, profile: Peer<S>, seed: &Seed, label: &str) -> Result<()> {
    let repo = declared(seed, &op, &profile, 10).await?;
    let (_, stack) = open(&repo, &op).await?;
    let all = |tag: &str| -> Result<Changes> {
        let mut c = Changes::new();
        for l in 0..10 { for d in 0..30 { put(&mut c, l, "d/one", &format!("doc:{d}"), &format!("{tag} {}", "y".repeat(300)), false)?; } }
        Ok(c)
    };
    stack.transaction().assert(all("zero")?).commit().publish().perform(&op).await?;
    let (mut refused, mut n) = (0, 1);
    loop {
        for shuffle in [0, 7 + n] {
            let (_, stack) = open(&repo, &op).await?;
            let before = stands(&stack, 10)?;
            let env = rough(&op, n, shuffle);
            let done = stack.transaction().assert(all(&format!("n{n}s{shuffle}"))?).commit().publish().perform(&env).await;
            let written = env.writes.load(SeqCst);
            match done {
                Err(error) => {
                    ensure!(written >= n, "refused with no failure: {error}");
                    ensure!(stands(&stack, 10)? == before, "{label} n={n}: the open stack moved: {error}");
                    let (_, again) = open(&repo, &op).await?;
                    ensure!(stands(&again, 10)? == before, "{label} n={n}: moved after a restart: {error}");
                    ensure!(again.set_aside().is_empty(), "{label} n={n}: set aside");
                    if refused < 3 { println!("{label} n={n}: {error}"); }
                    refused += 1;
                    // The same handle writes again.
                    stack.transaction().assert(all(&format!("healed{n}s{shuffle}"))?).commit().publish().perform(&op).await?;
                    let (_, again) = open(&repo, &op).await?;
                    let now = stands(&again, 10)?;
                    ensure!(now.iter().zip(&before).all(|(a, b)| a != b), "{label} n={n}: the write after it did not move every layer");
                }
                Ok(_) => {
                    ensure!(written < n, "{label} n={n}: a failed write was swallowed");
                    println!("{label}: {refused} refusals, a commit makes {written} writes");
                    return Ok(());
                }
            }
        }
        n += 1;
    }
}

/// Two of ten layers miss blocks, found only as a commit reads them.
async fn lost<S: PeerSpace>(op: Peer<S, Session>, profile: Peer<S>, seed: &Seed, label: &str) -> Result<()> {
    let repo = declared(seed, &op, &profile, 10).await?;
    let (_, stack) = open(&repo, &op).await?;
    let all = |layers: &[usize], tag: &str| -> Result<Changes> {
        let mut c = Changes::new();
        for l in layers { for d in 0..200 { put(&mut c, *l, "d/one", &format!("doc:{d}"), &format!("{tag} {}", "y".repeat(300)), false)?; } }
        Ok(c)
    };
    let every: Vec<usize> = (0..10).collect();
    stack.transaction().assert(all(&every, "zero")?).commit().publish().perform(&op).await?;
    let reads = async |layer: usize| -> Result<std::collections::HashSet<_>> {
        let (_, stack) = open(&repo, &op).await?;
        let env = rough(&op, 0, 0);
        stack.transaction().assert(all(&[layer], "probe")?).commit().perform(&env).await?;
        Ok(env.read.lock().unwrap().clone())
    };
    let common = reads(0).await?;
    let mut gone = std::collections::HashSet::new();
    for l in [2, 6] { let own: Vec<_> = reads(l).await?.difference(&common).cloned().collect(); ensure!(!own.is_empty()); gone.extend(own); }
    for shuffle in [0, 3, 4, 5] {
        let (_, stack) = open(&repo, &op).await?;
        let before = stands(&stack, 10)?;
        let env = rough(&op, 0, shuffle);
        *env.lost.lock().unwrap() = gone.clone();
        let say = |r: Result<dialog_repository::InvocationReport, CommitError>| r.map(|_| "lands").map_err(|e| e.to_string().chars().take(150).collect::<String>());
        println!("{label} {shuffle} into all: {:?}", say(stack.transaction().assert(all(&every, "one")?).commit().publish().perform(&env).await));
        let differ = |now: Vec<String>| now.iter().zip(&before).enumerate().filter(|(_, (a, b))| a != b).map(|(at, (a, _))| format!("{}={}", at as i32 - 1, &a[..a.len().min(30)])).collect::<Vec<_>>();
        println!("  differ on this stack {:?}", differ(stands(&stack, 10)?));
        let (_, again) = open(&repo, &op).await?;
        println!("  differ opened again {:?}", differ(stands(&again, 10)?));
        println!("  set aside: {:?}", stack.set_aside().iter().map(|a| a.layer.to_string()).collect::<Vec<_>>());
        println!("  the other eight, still lost: {:?}", stack.transaction().assert(all(&[0,1,3,4,5,7,8,9], "one")?).commit().perform(&env).await.map(|_| ()).map_err(|e| e.to_string()));
        env.lost.lock().unwrap().clear();
        for l in [6, 2, 7] {
            use dialog_query::query::Output as _;
            use dialog_query::attribute::Relation as QR;
            use dialog_query::{AttributeQuery, Claim, Entity, Term};
            let q = AttributeQuery::from(Term::<QR>::from(QR::from("d/one".parse::<dialog_query::Relation>()?))
                .of(Term::<Entity>::var("e")).is(Term::<String>::var("v")))
                .with_layer(Term::Constant(Value::Entity(name(l).parse()?)));
            let found: Result<Vec<Claim>, _> = stack.query().select(q).perform(&env).try_vec().await;
            println!("  read of {l}, found again: {:?}", found.map(|f| f.len()).map_err(|e| e.to_string().chars().take(120).collect::<String>()));
        }
        println!("  into 6, found again: {:?}", stack.transaction().assert(all(&[6], "one")?).commit().perform(&env).await.map(|_| ()).map_err(|e| e.to_string()));
        println!("  into 2, found again: {:?}", stack.transaction().assert(all(&[2], "one")?).commit().perform(&env).await.map(|_| ()).map_err(|e| e.to_string()));
    }
    Ok(())
}

/// Two writers over the same ten layers, named in opposite orders, and a
/// reader that sees all of a commit or none.
async fn race<S: PeerSpace>(op: Peer<S, Session>, profile: Peer<S>, seed: &Seed, label: &'static str) -> Result<()> where Peer<S, Session>: 'static {
    let repo = declared(seed, &op, &profile, 10).await?;
    let repo = Arc::new(repo);
    let started = Instant::now();
    let mut tasks = Vec::new();
    for who in 0..3u64 {
        let repo = repo.clone(); let op = op.clone();
        tasks.push(tokio::spawn(async move {
            let mut lost = 0u32;
            for round in 0..25 {
                loop {
                    let (_, stack) = open(&repo, &op).await?;
                    let mut c = Changes::new();
                    let mut order: Vec<usize> = (0..10).collect();
                    if who == 1 { order.reverse(); }
                    for l in order { for d in 0..5 { put(&mut c, l, "d/one", &format!("doc:{d}"), &format!("{who}-{round}"), false)?; } put(&mut c, l, "d/log", "doc:log", &format!("{who}-{round}"), true)?; }
                    let env = rough(&op, 0, 11 + who * 1000 + round);
                    match stack.transaction().assert(c).commit().publish().perform(&env).await {
                        Ok(_) => break,
                        Err(CommitError::Publish(_)) => lost += 1,
                        Err(error) => bail!("{who} {round}: {error:?}"),
                    }
                    ensure!(lost < 2000, "never lands");
                }
            }
            Ok::<_, anyhow::Error>(lost)
        }));
    }
    let reads = { let repo = repo.clone(); let op = op.clone(); tokio::spawn(async move {
        let mut reads = 0;
        for _ in 0..150 {
            let (_, stack) = open(&repo, &op).await?;
            let logs = logs(&stack, &op).await?;
            ensure!(logs.iter().all(|l| *l == logs[0]), "{label}: a read saw part of a commit: {:?}", logs.iter().map(BTreeSet::len).collect::<Vec<_>>());
            reads += 1;
        }
        Ok::<_, anyhow::Error>(reads)
    }) };
    let mut lost = Vec::new();
    for task in tasks { lost.push(task.await??); }
    let reads = reads.await??;
    let (_, stack) = open(&repo, &op).await?;
    let logs = logs(&stack, &op).await?;
    ensure!(logs.iter().all(|l| l.len() == 75), "{label}: {:?}", logs.iter().map(BTreeSet::len).collect::<Vec<_>>());
    println!("{label}: 75 commits, races lost {lost:?}, {reads} reads whole, {:?}", started.elapsed());
    Ok(())
}
async fn logs<S: PeerSpace>(stack: &Stack, op: &Peer<S, Session>) -> Result<Vec<BTreeSet<String>>> {
    use dialog_query::query::Output as _;
    use dialog_query::attribute::Relation as QR;
    use dialog_query::{AttributeQuery, Claim, Entity, Term};
    let mut all = Vec::new();
    for l in 0..10 {
        let q = AttributeQuery::from(Term::<QR>::from(QR::from("d/log".parse::<dialog_query::Relation>()?))
            .of(Term::<Entity>::var("e")).is(Term::<String>::var("v")))
            .with_layer(Term::Constant(Value::Entity(name(l).parse()?)));
        let found: Vec<Claim> = stack.query().select(q).perform(op).try_vec().await?;
        all.push(found.into_iter().map(|c| format!("{:?}", c.is)).collect());
    }
    Ok(all)
}

/// The most memory a commit of many facts in each of ten layers takes.
async fn memory(facts: usize) -> Result<()> {
    let seed = Seed::new(5); let _e = seed.entropy();
    let root = tempfile::tempdir()?;
    let (op, profile) = native(&seed, root.path()).await?;
    let repo = declared(&seed, &op, &profile, 16).await?;
    let (_, stack) = open(&repo, &op).await?;
    for tag in ["a", "b"] {
        let mut c = Changes::new();
        for l in 0..16 { for d in 0..facts { put(&mut c, l, "d/one", &format!("doc:{d}"), &format!("{tag}{}", "z".repeat(400)), false)?; } }
        let at = Instant::now();
        stack.transaction().assert(c).commit().publish().perform(&op).await?;
        let peak = std::fs::read_to_string("/proc/self/status")?.lines().find(|l| l.starts_with("VmHWM")).unwrap_or("").to_string();
        println!("{facts} facts in each of 16 layers, {tag}: {:?}, {peak}", at.elapsed());
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let run = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(32 << 20).build()?;
    let local = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    match args[1].as_str() {
        "same" => local.block_on(async {
            let shuffle = args[3].parse::<u64>()?;
            for value in 1..=args[2].parse::<u64>()? {
                let seed = Seed::new(value);
                let _e: entropy::Seeded = seed.entropy();
                if value % 4 == 0 {
                    let root = tempfile::tempdir()?;
                    let (op, p) = native(&seed, root.path()).await?;
                    same(value, op, p, &seed, shuffle).await?;
                } else {
                    let (op, p) = seed.session_with_peer().await;
                    same(value, op, p, &seed, shuffle).await?;
                }
            }
            Ok(())
        }),
        "fails" => local.block_on(async {
            let seed = Seed::new(77); let _e = seed.entropy();
            let (op, p) = seed.session_with_peer().await;
            fails(op, p, &seed, "volatile").await?;
            let root = tempfile::tempdir()?;
            let (op, p) = native(&seed, root.path()).await?;
            fails(op, p, &seed, "filesystem").await
        }),
        "lost" => local.block_on(async {
            let seed = Seed::new(79); let _e = seed.entropy();
            let (op, p) = seed.session_with_peer().await;
            lost(op, p, &seed, "volatile").await?;
            let root = tempfile::tempdir()?;
            let (op, p) = native(&seed, root.path()).await?;
            lost(op, p, &seed, "filesystem").await
        }),
        "race" => run.block_on(async {
            let seed = Seed::new(78);
            let (op, p) = seed.session_with_peer().await;
            race(op, p, &seed, "volatile").await?;
            let root = tempfile::tempdir()?;
            let (op, p) = native(&seed, root.path()).await?;
            race(op, p, &seed, "filesystem").await
        }),
        "memory" => local.block_on(memory(args[2].parse()?)),
        other => bail!("{other}?"),
    }
}
