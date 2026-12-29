//! Programs that look for a note lost by a sync. A tool, not to be merged.
//!
//! Every one prints and never fails on a loss: read its `ZSUM` line (`wrong`
//! counts runs that lost a note, brought back a retracted one, or left the
//! replicas apart) and the `ZW` lines. Run with
//! `RUST_MIN_STACK=67108864 cargo test -p dialog-repository --lib <name> -- --nocapture`:
//!
//! - `zz_any_order`: replicas over a real remote on the filesystem, in random
//!   orders. `ZF` first seed, `ZN` how many, `ZO` the operations drawn from
//!   ("write retract title pull push sync stop stopwrite overtaken twice
//!   cancel cancelpull cancelpush cancelwrite"), `ZL` facts in the layer.
//! - `zz_every_effect`: one sync stopped before and after each of its
//!   effects, the folder opened again. `ZF` first effect, `ZS` step.
//! - `zz_power_cut`: the folder as a power cut may leave it. Reads `ZP`.
//! - `zz_folder_put_back`: a folder put back as it was before a sync (`ZR`).
//! - in `dialog-storage`, `zz_dropped_publish`: a cell write dropped in
//!   flight, then another. `ZR=3 ZD=1000` slows every third rename by 1 ms.
//!
//! `ZZM` takes one guard out, to see which test notices: `write`, `cas`,
//! `first`, `ours`, `aside`, `order` (head published before its blocks) or
//! `tree` (the cure of #2328).
use super::super::merge_history_tests::{noted, notes, seeded_on_the_filesystem, titled, titles};
use super::*;
use dialog_capability::Command;
use dialog_capability::Resume;
use dialog_common::{ConditionalSend, ConditionalSync};
use futures_util::future::{BoxFuture, Either, select};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::Notify;

type Act<P> = Box<dyn for<'a> FnOnce(&'a P) -> BoxFuture<'a, ()> + Send>;

/// Counts every effect, and acts before or after the `at`-th.
struct Halt<P> {
    inner: P,
    count: Arc<AtomicU64>,
    armed: Arc<Mutex<Option<(u64, bool, Act<P>)>>>,
    what: Arc<Mutex<String>>,
}
impl<P: Clone> Clone for Halt<P> {
    fn clone(&self) -> Self {
        Halt {
            inner: self.inner.clone(),
            count: self.count.clone(),
            armed: self.armed.clone(),
            what: self.what.clone(),
        }
    }
}
impl<P> Halt<P> {
    fn new(inner: P, at: u64, after: bool, act: Act<P>) -> Self {
        Halt {
            inner,
            count: Default::default(),
            armed: Arc::new(Mutex::new(Some((at, after, act)))),
            what: Default::default(),
        }
    }
}
impl<P: dialog_common::Holds> dialog_common::Holds for Halt<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.inner.held(key)
    }
    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.inner.hold(key, handle)
    }
    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.inner.held_or(key, make)
    }
}
impl<C, P> Provider<C> for Halt<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let count = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        let act = {
            let mut armed = self.armed.lock();
            match armed.as_ref() {
                Some((at, _, _)) if *at == count => armed.take(),
                _ => None,
            }
        };
        let Some((_, after, act)) = act else {
            return self.inner.execute(input);
        };
        *self.what.lock() = std::any::type_name::<C>()
            .replace("dialog_", "")
            .chars()
            .take(150)
            .collect();
        Resume::later(async move {
            if after {
                let answer = self.inner.execute(input).await;
                act(&self.inner).await;
                return answer;
            }
            act(&self.inner).await;
            self.inner.execute(input).await
        })
    }
}

type Env = Peer<NativeSpace, Session>;
struct One {
    it: Apart<NativeSpace>,
    seed: Seed,
    home: std::path::PathBuf,
    space: String,
}

impl One {
    /// Everything opened again from the folder, sharing nothing in memory.
    async fn fresh(&self) -> Result<One> {
        let (operator, profile) =
            seeded_on_the_filesystem(&Seed::new(self.seed.value()), &self.home).await?;
        let repository = profile
            .space(self.space.clone())
            .open()
            .perform(&operator)
            .await?;
        let branch = repository.branch("main").open().perform(&operator).await?;
        let stack = branch
            .stack()
            .perform(&operator)
            .await
            .map_err(|e| anyhow!("{} opens: {e}", self.it.name))?;
        Ok(One {
            it: Apart {
                name: self.it.name.clone(),
                operator,
                profile: profile.did(),
                repository,
                origin: self.it.origin.clone(),
                stack,
            },
            seed: Seed::new(self.seed.value()),
            home: self.home.clone(),
            space: self.space.clone(),
        })
    }
    /// A sync dropped at its `at`-th effect; answers what it stopped at.
    async fn stopped(&self, at: u64, after: bool) -> Result<(Option<String>, u64)> {
        let reached = Arc::new(Notify::new());
        let stop = reached.clone();
        let env = Halt::new(
            self.it.operator.clone(),
            at,
            after,
            Box::new(move |_: &Env| {
                Box::pin(async move {
                    stop.notify_one();
                    std::future::pending::<()>().await
                })
            }),
        );
        let syncing = Box::pin(self.it.stack.sync(Download::MinimalRanges).perform(&env));
        let done = match select(syncing, Box::pin(reached.notified())).await {
            Either::Left((synced, _)) => {
                synced.map_err(|e| anyhow!("sync: {e}"))?;
                None
            }
            Either::Right(_) => Some(env.what.lock().clone()),
        };
        Ok((done, env.count.load(Ordering::SeqCst)))
    }
}

async fn replicas(seed: u64, count: usize, root: &Path) -> Result<Vec<One>> {
    let seed = Seed::new(seed);
    let peers = filesystem_peers(&seed, count, root).await?;
    let all = apart(&seed, peers).await?;
    let large = var("ZL", 0);
    if large > 0 {
        let mut fill = Changes::new();
        for at in 0..large {
            let statement = AttributeStatement {
                the: QueryRelation::from("doc/fill".parse::<Relation>()?),
                of: format!("doc:n{at}f").parse()?,
                is: Value::String("held".repeat(30)),
                cardinality: Some(Cardinality::Many),
            }
            .at(notes());
            statement.assert(&mut fill);
        }
        all[0].commit(fill).await?;
        for _ in 0..2 {
            for one in &all {
                one.sync(Download::MinimalRanges).await?;
            }
        }
    }
    Ok(all
        .into_iter()
        .enumerate()
        .map(|(index, it)| One {
            it,
            seed: Seed::new(seed.value().wrapping_mul(64).wrapping_add(index as u64 + 1)),
            home: root.join(format!("replica-{index}")),
            space: format!("apart-replica-{:016x}-{}", seed.value(), 2 + index),
        })
        .collect())
}

/// Sync all until nothing moves, then what each reads that is not `want`.
async fn settle(all: &[One], want: &[String], maybe: &[String]) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    for _ in 0..4 {
        for one in all {
            one.it.sync(Download::MinimalRanges).await?;
        }
    }
    let mut first: Option<(Vec<String>, Vec<String>)> = None;
    for one in all {
        for fresh in [false, true] {
            let anew;
            let it = if fresh {
                anew = one.fresh().await?;
                &anew.it
            } else {
                &one.it
            };
            let holds = it.read().await?;
            let title = titles(&it.stack, &it.operator).await?;
            let bare: Vec<String> = holds
                .iter()
                .filter(|id| !maybe.contains(id))
                .cloned()
                .collect();
            if bare != want {
                let lost: Vec<_> = want.iter().filter(|id| !bare.contains(id)).collect();
                let back: Vec<_> = bare.iter().filter(|id| !want.contains(id)).collect();
                wrong.push(format!(
                    "{} fresh {fresh}: lost {lost:?} back {back:?}",
                    it.name
                ));
            }
            match &first {
                None => first = Some((holds, title)),
                Some(first) => {
                    if first != &(holds.clone(), title.clone()) {
                        wrong.push(format!(
                            "{} differs: {holds:?} {title:?} from {first:?}",
                            it.name
                        ));
                    }
                }
            }
        }
    }
    Ok(wrong)
}

/// Whether the state of `one` knows the remote: by its name, by its address, and where the state stands.
async fn known(one: &One) -> Result<(usize, String, String)> {
    use dialog_effects::MethodExt as _;
    use dialog_effects::peer::prelude::*;
    let home = Subject::from(one.it.operator.home().clone());
    let named = home
        .clone()
        .reader()
        .peers()
        .find("origin")
        .perform(&one.it.operator)
        .await?;
    let reached = home
        .reader()
        .peers()
        .connect(one.it.origin.peer().clone())
        .perform(&one.it.operator)
        .await;
    Ok((
        named.len(),
        match reached {
            Ok(it) => format!("{} addresses", it.addresses().len()),
            Err(e) => format!("{e}").chars().take(30).collect(),
        },
        format!(
            "{:?}",
            one.it
                .operator
                .state()
                .revision()
                .map(|r| (r.version(), r.tree))
        ),
    ))
}

/// A folder opened again and again, with nothing written into it or a note each time.
#[tokio::test]
async fn zz_open_again() -> Result<()> {
    for writes in [false, true] {
        let root = tempfile::tempdir()?;
        let all = replicas(77, 2, root.path()).await?;
        println!("ZO writes {writes} first {:?}", known(&all[0]).await?);
        for at in 0..14 {
            let one = all[0].fresh().await?;
            if writes {
                one.it.write(&format!("n{at}")).await?;
            }
            println!(
                "ZO writes {writes} opened {at} {:?} sync {:?}",
                known(&one).await?,
                one.it.sync(Download::MinimalRanges).await.err().map(|e| e
                    .to_string()
                    .chars()
                    .take(90)
                    .collect::<String>())
            );
        }
    }
    Ok(())
}

fn var(name: &str, or: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|it| it.parse().ok())
        .unwrap_or(or)
}

/// Every effect of one sync over a real remote, stopped before and after.
#[tokio::test]
async fn zz_every_effect() -> Result<()> {
    let (from, step) = (var("ZF", 1), var("ZS", 7));
    let mut tally = BTreeMap::<String, (usize, usize)>::new();
    let mut hides = 0;
    for after in [false, true] {
        for then in ["both", "theirs", "none", "again"] {
            let mut at = from;
            loop {
                let root = tempfile::tempdir()?;
                let mut all = replicas(at * 8 + 3, 2, root.path()).await?;
                all[0].it.write("first").await?;
                all[0].it.write("gone").await?;
                all[0].it.commit(titled("one")).await?;
                all[0].it.sync(Download::MinimalRanges).await?;
                all[1].it.sync(Download::MinimalRanges).await?;
                all[0].it.write("second").await?;
                all[0].it.retract("gone").await?;
                all[0].it.commit(titled("a")).await?;
                all[1].it.write("theirs").await?;
                all[1].it.commit(titled("b")).await?;
                for more in 0..var("ZB", 0) {
                    all[1].it.write(&format!("more{more}")).await?;
                }
                all[1].it.sync(Download::MinimalRanges).await?;
                let (what, _) = all[0].stopped(at, after).await?;
                let Some(mut what) = what else { break };
                all[0] = all[0].fresh().await?;
                let now = all[0].it.read().await?;
                if !now.contains(&"second".to_string()) {
                    hides += 1;
                    if all[0].it.reports().is_empty() {
                        println!("ZW hidden and not told at {at} {after} {what}: {now:?}");
                    }
                }
                let mut want = vec!["first", "second", "theirs"];
                let extra: Vec<String> = (0..var("ZB", 0)).map(|n| format!("more{n}")).collect();
                want.extend(extra.iter().map(String::as_str));
                if then == "again" {
                    let next = all[0].stopped(at / 2 + 1, after).await?;
                    what = format!("{what} + {:?}", next.0.is_some());
                    all[0] = all[0].fresh().await?;
                }
                if then != "none" {
                    all[1].it.write("theirs-after").await?;
                    want.push("theirs-after");
                }
                if then == "both" || then == "again" {
                    all[0].it.write("ours-after").await?;
                    want.push("ours-after");
                }
                let wrong = settle(&all, &ids(&want), &[]).await?;
                let entry = tally
                    .entry(format!("{then} after={after} {what}"))
                    .or_default();
                entry.0 += 1;
                if !wrong.is_empty() {
                    entry.1 += 1;
                    println!("ZW {then} after={after} at {at} {what}: {wrong:?}");
                }
                at += step;
            }
            println!("ZE {then} after={after} ended at {at}");
        }
    }
    let (runs, bad) = tally.values().fold((0, 0), |(a, b), (c, d)| (a + c, b + d));
    for (what, (runs, bad)) in &tally {
        println!("ZT {runs} {bad} {what}");
    }
    println!("ZSUM runs {runs} wrong {bad} hidden after the stop {hides}");
    Ok(())
}

struct Rng(u64);
impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

/// Three replicas over a real remote, each step one of the ways to use it.
#[tokio::test]
async fn zz_any_order() -> Result<()> {
    let (from, many) = (var("ZF", 1), var("ZN", 50));
    let ops = std::env::var("ZO")
        .unwrap_or("write retract title pull push sync stop stopwrite overtaken twice".into());
    let ops: Vec<&str> = ops.split(' ').collect();
    let (mut bad, mut failed) = (0, 0);
    let mut done = BTreeMap::<String, usize>::new();
    for run in from..from + many {
        let mut rng = Rng(run.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x51ED);
        for _ in 0..4 {
            rng.next(2);
        }
        let root = tempfile::tempdir()?;
        let mut all = replicas(run, 3, root.path()).await?;
        let (mut want, mut maybe, mut steps) = (
            Vec::<String>::new(),
            Vec::<String>::new(),
            Vec::<String>::new(),
        );
        for at in 0..14 {
            let who = rng.next(3) as usize;
            let op = if rng.next(3) == 0 {
                "write"
            } else {
                ops[rng.next(ops.len() as u64) as usize]
            };
            let id = format!("n{at}");
            let mut said = String::new();
            match op {
                // A write refused, as one is whose head moved since its stack was read, is tried once more on a fresh read.
                "write" => {
                    if let Err(error) = all[who].it.write(&id).await {
                        *done.entry("refused, then written".into()).or_default() += 1;
                        said = format!("refused {error}");
                        all[who].it.stack.refresh(&all[who].it.operator).await?;
                        all[who].it.write(&id).await?;
                    }
                    want.push(id);
                }
                "title" => {
                    if all[who].it.commit(titled(&id)).await.is_err() {
                        all[who].it.stack.refresh(&all[who].it.operator).await?;
                        all[who].it.commit(titled(&id)).await?;
                    }
                }
                "retract" => {
                    let seen = all[who].it.read().await?;
                    if !seen.is_empty() {
                        let gone = seen[rng.next(seen.len() as u64) as usize].clone();
                        if all[who].it.retract(&gone).await.is_err() {
                            all[who].it.stack.refresh(&all[who].it.operator).await?;
                            all[who].it.retract(&gone).await?;
                        }
                        want.retain(|id| id != &gone);
                        maybe.retain(|id| id != &gone);
                        said = gone;
                    }
                }
                "pull" => {
                    let _ = all[who]
                        .it
                        .stack
                        .primary()
                        .pull(Download::MinimalRanges)
                        .perform(&all[who].it.operator)
                        .await;
                    all[who].it.stack.refresh(&all[who].it.operator).await?;
                }
                "push" => {
                    all[who].it.push_unless_behind(false).await?;
                }
                "sync" => {
                    if let Err(e) = all[who].it.sync(Download::MinimalRanges).await {
                        said = format!("{e}");
                    }
                }
                "stop" => {
                    let k = 1 + rng.next(900);
                    let (what, _) = all[who].stopped(k, rng.next(2) == 0).await?;
                    said = format!("{k} {what:?}");
                    all[who] = all[who].fresh().await?;
                }
                // Dropped as a timeout drops it, and the same handles go on.
                "cancel" => {
                    let k = 1 + rng.next(900);
                    let (what, _) = all[who].stopped(k, rng.next(2) == 0).await?;
                    said = format!("{k} {what:?}");
                    if rng.next(2) == 0 {
                        all[who].it.stack.refresh(&all[who].it.operator).await?;
                    }
                }
                "cancelpull" | "cancelpush" => {
                    let reached = Arc::new(Notify::new());
                    let stop = reached.clone();
                    let k = 1 + rng.next(400);
                    let env = Halt::new(
                        all[who].it.operator.clone(),
                        k,
                        rng.next(2) == 0,
                        Box::new(move |_: &Env| {
                            Box::pin(async move {
                                stop.notify_one();
                                std::future::pending::<()>().await
                            })
                        }),
                    );
                    let stack = &all[who].it.stack;
                    let moving: BoxFuture<'_, bool> = if op == "cancelpull" {
                        Box::pin(async {
                            stack
                                .primary()
                                .pull(Download::MinimalRanges)
                                .perform(&env)
                                .await
                                .is_ok()
                        })
                    } else {
                        Box::pin(async { stack.primary().push().perform(&env).await.is_ok() })
                    };
                    said = match select(moving, Box::pin(reached.notified())).await {
                        Either::Left((ok, _)) => format!("{k} ended {ok}"),
                        Either::Right(_) => format!("{k} stopped"),
                    };
                    if rng.next(2) == 0 {
                        all[who] = all[who].fresh().await?;
                    } else {
                        all[who].it.stack.refresh(&all[who].it.operator).await?;
                    }
                }
                "stopwrite" | "cancelwrite" => {
                    let reached = Arc::new(Notify::new());
                    let stop = reached.clone();
                    let k = 1 + rng.next(120);
                    let env = Halt::new(
                        all[who].it.operator.clone(),
                        k,
                        rng.next(2) == 0,
                        Box::new(move |_: &Env| {
                            Box::pin(async move {
                                stop.notify_one();
                                std::future::pending::<()>().await
                            })
                        }),
                    );
                    let writing = Box::pin(
                        all[who]
                            .it
                            .stack
                            .transaction()
                            .assert(noted(&id, true))
                            .commit()
                            .publish()
                            .perform(&env),
                    );
                    let landed = match select(writing, Box::pin(reached.notified())).await {
                        Either::Left((r, _)) => {
                            r?;
                            true
                        }
                        Either::Right(_) => false,
                    };
                    said = format!("{k} landed {landed}");
                    if landed {
                        want.push(id)
                    } else {
                        maybe.push(id)
                    }
                    if op == "stopwrite" {
                        all[who] = all[who].fresh().await?;
                    } else {
                        all[who].it.stack.refresh(&all[who].it.operator).await?;
                    }
                }
                "overtaken" => {
                    let other = all[who].fresh().await?;
                    let k = 1 + rng.next(500);
                    let landed = Arc::new(Mutex::new(false));
                    let (told, text) = (landed.clone(), id.clone());
                    let env = Halt::new(
                        all[who].it.operator.clone(),
                        k,
                        false,
                        Box::new(move |_: &Env| {
                            Box::pin(async move {
                                if other.it.write(&text).await.is_ok() {
                                    *told.lock() = true;
                                }
                            })
                        }),
                    );
                    let synced = all[who]
                        .it
                        .stack
                        .sync(Download::MinimalRanges)
                        .perform(&env)
                        .await;
                    said = format!(
                        "{k} {:?}",
                        synced
                            .err()
                            .map(|e| e.to_string().chars().take(60).collect::<String>())
                    );
                    if *landed.lock() {
                        want.push(id)
                    } else {
                        maybe.push(id)
                    }
                    all[who].it.stack.refresh(&all[who].it.operator).await?;
                }
                "twice" => {
                    let other = all[who].fresh().await?;
                    let (a, b) = futures_util::join!(
                        async {
                            all[who].it.write(&id).await?;
                            all[who].it.sync(Download::MinimalRanges).await
                        },
                        async {
                            other.it.write(&format!("{id}x")).await?;
                            other.it.sync(Download::MinimalRanges).await
                        }
                    );
                    said = format!(
                        "{:?} {:?}",
                        a.err().map(|e| e.to_string()),
                        b.err().map(|e| e.to_string())
                    );
                    maybe.push(id.clone());
                    maybe.push(format!("{id}x"));
                    all[who].it.stack.refresh(&all[who].it.operator).await?;
                    // What it reads now is written, whichever answered.
                    let now = all[who].it.read().await?;
                    for text in [id.clone(), format!("{id}x")] {
                        if now.contains(&text) {
                            maybe.retain(|m| m != &text);
                            want.push(text);
                        }
                    }
                }
                _ => unreachable!(),
            }
            *done.entry(op.into()).or_default() += 1;
            steps.push(format!("{} {op} {said}", all[who].it.name));
            if var("ZK", 0) == 1 {
                let (live, anew) = (
                    known(&all[who]).await?,
                    known(&all[who].fresh().await?).await?,
                );
                if live.0 == 0 || anew.0 == 0 || !anew.1.contains("addresses") || live.2 != anew.2 {
                    println!(
                        "ZK run {run} step {at} {op}: live {live:?} anew {anew:?}\n   after {}",
                        steps.join("; ")
                    );
                    if anew.0 == 0 || !anew.1.contains("addresses") {
                        break;
                    }
                }
            }
        }
        want.sort();
        match settle(&all, &want, &maybe).await {
            Ok(wrong) if wrong.is_empty() => {}
            Ok(wrong) => {
                bad += 1;
                println!("ZW run {run}: {wrong:?}\n   after {}", steps.join("; "));
            }
            Err(error) => {
                failed += 1;
                println!(
                    "ZW run {run} FAILS {error:#}\n   after {}",
                    steps.join("; ")
                );
            }
        }
    }
    println!("ZSUM any order {many} from {from}: wrong {bad} failed {failed} {done:?}");
    Ok(())
}

fn copy(from: &Path, to: &Path) -> Result<()> {
    create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

/// A folder put back as it was before notes that were synced since.
#[tokio::test]
async fn zz_folder_put_back() -> Result<()> {
    for (back, forward) in [(1usize, 1usize), (1, 2), (2, 1), (2, 2), (3, 1)] {
        for sync_first in [false, true] {
            for layer in [true, false] {
                let root = tempfile::tempdir()?;
                let mut all = replicas((back * 10 + forward) as u64, 2, root.path()).await?;
                all[0].it.write("first").await?;
                all[0].it.sync(Download::MinimalRanges).await?;
                all[1].it.sync(Download::MinimalRanges).await?;
                let kept = root.path().join("kept");
                copy(&all[0].home, &kept)?;
                let mut want = vec!["first".to_string()];
                let mut tags = Vec::new();
                for n in 0..back {
                    if layer {
                        all[0].it.write(&format!("before{n}")).await?;
                        want.push(format!("before{n}"));
                    } else {
                        all[0].it.commit(tagged(&format!("before{n}"))).await?;
                        tags.push(format!("before{n}"));
                    }
                }
                all[0].it.sync(Download::MinimalRanges).await?;
                all[1].it.sync(Download::MinimalRanges).await?;
                fs::remove_dir_all(&all[0].home)?;
                copy(&kept, &all[0].home)?;
                all[0] = all[0].fresh().await?;
                if sync_first {
                    all[0].it.sync(Download::MinimalRanges).await?;
                }
                for n in 0..forward {
                    if layer {
                        all[0].it.write(&format!("since{n}")).await?;
                        want.push(format!("since{n}"));
                    } else {
                        all[0].it.commit(tagged(&format!("since{n}"))).await?;
                        tags.push(format!("since{n}"));
                    }
                }
                want.sort();
                tags.sort();
                let wrong = settle(&all, &want, &[]).await;
                let mut told = Vec::new();
                for one in &all {
                    let holds = one.it.tags().await?;
                    if holds != tags {
                        told.push(format!("{} tags {holds:?} of {tags:?}", one.it.name));
                    }
                }
                println!(
                    "ZR layer {layer} back {back} forward {forward} sync first {sync_first}: {wrong:?} {told:?}"
                );
            }
        }
    }
    Ok(())
}

/// Every file below `at`, with its length.
fn files(at: &Path, into: &mut BTreeMap<std::path::PathBuf, u64>) -> Result<()> {
    for entry in fs::read_dir(at)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            files(&entry.path(), into)?;
        } else {
            into.insert(entry.path(), entry.metadata()?.len());
        }
    }
    Ok(())
}

/// The folder as a power cut may leave it where nothing was synced to the disk: the files made since `cut`
/// under a new name stand there empty (or not at all), those written over stand at their new content.
#[tokio::test]
async fn zz_power_cut() -> Result<()> {
    for cut in ["write", "sync"] {
        for how in ["empty", "absent", "one empty"] {
            let root = tempfile::tempdir()?;
            let mut all = replicas(
                500 + how.len() as u64 + cut.len() as u64 * 10,
                2,
                root.path(),
            )
            .await?;
            all[0].it.write("first").await?;
            for _ in 0..2 {
                for one in &all {
                    one.it.sync(Download::MinimalRanges).await?;
                }
            }
            all[0].it.write("unsynced").await?;
            let mut before = BTreeMap::new();
            files(&all[0].home, &mut before)?;
            all[1].it.write("theirs").await?;
            all[1].it.sync(Download::MinimalRanges).await?;
            if cut == "write" {
                all[0].it.write("last").await?;
            } else {
                all[0].it.sync(Download::MinimalRanges).await?;
            }
            let mut after = BTreeMap::new();
            files(&all[0].home, &mut after)?;
            let made: Vec<_> = after
                .keys()
                .filter(|path| {
                    !before.contains_key(*path)
                        && path.components().any(|part| part.as_os_str() == "archive")
                })
                .cloned()
                .collect();
            for (at, path) in made.iter().enumerate() {
                match how {
                    "absent" => fs::remove_file(path)?,
                    "empty" => fs::write(path, b"")?,
                    _ if at == 0 => fs::write(path, b"")?,
                    _ => {}
                }
            }
            let short = |it: String| it.chars().take(260).collect::<String>();
            println!("ZP cut after {cut}, {} new blocks {how}", made.len());
            for round in 0..3 {
                match all[0].fresh().await {
                    Err(error) => println!(
                        "ZP   {round} does not open: {}",
                        short(format!("{error:#}"))
                    ),
                    Ok(one) => {
                        println!(
                            "ZP   {round} opens, reads {}",
                            short(format!("{:?}", one.it.read().await))
                        );
                        println!(
                            "ZP   {round} syncs {}",
                            short(format!(
                                "{:?}",
                                one.it.sync(Download::MinimalRanges).await.map(|_| ())
                            ))
                        );
                        println!(
                            "ZP   {round} writes {}",
                            short(format!(
                                "{:?}",
                                one.it.write(&format!("later{round}")).await
                            ))
                        );
                        println!(
                            "ZP   {round} reads {} told {}",
                            short(format!("{:?}", one.it.read().await)),
                            one.it.reports().len()
                        );
                        all[0] = one;
                    }
                }
            }
            println!(
                "ZP   the other syncs {} reads {:?}",
                short(format!(
                    "{:?}",
                    all[1].it.sync(Download::MinimalRanges).await.map(|_| ())
                )),
                all[1].it.read().await.map_err(|e| e.to_string())
            );
            let mut now = BTreeMap::new();
            files(&all[0].home, &mut now)?;
            println!(
                "ZP   blocks still empty {} of {}",
                made.iter()
                    .filter(|path| now.get(*path) == Some(&0))
                    .count(),
                made.len()
            );
        }
    }
    Ok(())
}
