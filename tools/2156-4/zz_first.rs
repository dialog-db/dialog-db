//! The programs of the first review of #2156 (`wip/tools-migrate-once`, of
//! e5e66c1eb), as they were, on the head reviewed now. They print and assert
//! little. How to run them is in `zz_second.rs`.
#![allow(clippy::all, clippy::pedantic, dead_code)]

use super::*;
use crate::SiteAddress;
use crate::helpers::{Counting, Order, connect};
use anyhow::Context as _;
use dialog_corpus::Statement as _;
use dialog_credentials::SignerCredential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::PeerSpace;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;

impl Store {
    /// Another process over the same directory.
    async fn again(self) -> Result<Self> {
        let Store {
            repo,
            session,
            _replica,
        } = self;
        drop((repo, session));
        let replica = _replica.again().await?;
        let session = replica.session.clone();
        let repo = replica.peer.space(SPACE).open().perform(&session).await?;
        Ok(Self {
            repo,
            session,
            _replica: replica,
        })
    }

    /// Deletes every file that holds `part`.
    fn lose(&self, part: &[u8]) -> usize {
        fn walk(at: &std::path::Path, part: &[u8], gone: &mut usize) {
            for entry in std::fs::read_dir(at).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, part, gone);
                    continue;
                }
                let held = std::fs::read(&path).unwrap();
                if held.len() >= part.len() && held.windows(part.len()).any(|w| w == part) {
                    std::fs::remove_file(&path).unwrap();
                    *gone += 1;
                }
            }
        }
        let mut gone = 0;
        walk(self._replica._root.path(), part, &mut gone);
        gone
    }
}

/// Z1: a person's edit on another device, of a cell a migration rewrites.
#[dialog_common::test]
async fn zz_edit_beside_carry() -> Result<()> {
    for (edits, moves_edit_first) in [(1, false), (3, false), (1, true), (3, true)] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let other = store.branch("other").await?;
        store.pull(&other, &main).await?;
        store.pull(&main, &other).await?;
        for at in 0..edits {
            store
                .land(
                    &other,
                    &[(
                        "view/over",
                        "id:view",
                        entity(&format!("mine:{at}")),
                        Cardinality::One,
                    )],
                )
                .await?;
        }
        println!(
            "Z1 other before: {:?}",
            store.values(&other, "view/over", "id:view").await?
        );
        let order = if moves_edit_first {
            [&other, &main]
        } else {
            [&main, &other]
        };
        for branch in order {
            store.migrate(branch).await?;
        }
        store.pull(&main, &other).await?;
        store.pull(&other, &main).await?;
        println!(
            "Z1 edits {edits} edit first {moves_edit_first}: main {:?} other {:?} trees equal {}",
            store.values(&main, "view/over", "id:view").await?,
            store.values(&other, "view/over", "id:view").await?,
            main.revision().unwrap().tree == other.revision().unwrap().tree
        );
        println!(
            "Z1 read as one: main {:?} other {:?}",
            store.picks(&main, "view/over", "id:view").await?,
            store.picks(&other, "view/over", "id:view").await?
        );
        println!(
            "Z1 main {:?} other {:?}",
            main.revision().unwrap().edition,
            other.revision().unwrap().edition
        );
    }
    Ok(())
}

/// Z2: a stored body held nowhere.
#[dialog_common::test]
async fn zz_body_gone() -> Result<()> {
    for (what, migrated_first) in [
        ("body", false),
        ("name", false),
        ("text", false),
        ("body", true),
        ("none", false),
    ] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        if migrated_first {
            store.migrate(&main).await?;
        }
        let part = b"held-nowhere-".repeat(1000);
        let gone = String::from_utf8(part.clone())?;
        let source = source_attr().to_string();
        let one: (&str, &str, Value, Cardinality) = match what {
            "body" => (
                &source,
                "rule:gone",
                Value::Bytes(part.clone().into()),
                Cardinality::Many,
            ),
            "name" => (
                "dialog.rule/name",
                "rule:gone",
                Value::String(gone.into()),
                Cardinality::Many,
            ),
            "text" => (
                "plain/note",
                "id:gone",
                Value::String(gone.into()),
                Cardinality::One,
            ),
            _ => ("plain/note", "id:gone", text("small"), Cardinality::One),
        };
        let mut facts = vec![one];
        if what == "name" {
            facts.push((
                &source,
                "rule:gone",
                Value::Bytes(b"no rule".to_vec().into()),
                Cardinality::Many,
            ));
        }
        store.land(&main, &facts).await?;
        drop(main);
        let lost = if what == "none" {
            0
        } else {
            store.lose(&part[..200])
        };
        let store = store.again().await?;
        let main = store.branch("main").await?;
        println!(
            "Z2 {what} migrated first {migrated_first}: files lost {lost} needs {:?}",
            main.needs_migration(&store.session).await
        );
        let moved = store.migrate(&main).await;
        println!(
            "Z2 {what} migrate: {:?}",
            moved.map(|m| (m.rules.reinstalled.len(), m.rules.undecodable))
        );
        let wrote = store
            .writes(&main, "app.user/name", "user:cat", "Cat")
            .await;
        println!(
            "Z2 {what} commit: {wrote:?}; label {:?}",
            store.values(&main, "app.out/label", "user:cat").await
        );
        println!("Z2 {what} alias rows: {:?}", store.aliases(&main).await);
    }
    Ok(())
}

/// Z3: a cell of many values, one met and one new, that the migration writes.
#[dialog_common::test]
async fn zz_old_value_beside_new() -> Result<()> {
    for renames in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let was = store.values(&main, "view/over", "id:view").await?;
        store
            .land(
                &main,
                &[(
                    "view/over",
                    "id:view",
                    entity("late:one"),
                    Cardinality::Many,
                )],
            )
            .await?;
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "out": { "the": "app.saw/over", "as": "entity:", "cardinality": "many" } } },
            "when": [{ "assert": { "the": { "symbol:": "view/over" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("out") } }]
        }))?;
        let rule = rule.labeled(Label {
            trigger: Some("view/over".into()),
        })?;
        let begun = main.migration().perform(&store.session).await?.unwrap();
        let mut batch = begun.batch;
        if !renames {
            // Withdrawn, so that no concept is carried.
            let mut transaction = batch.transaction();
            for rule in begun.rules {
                transaction = transaction.retract(rule);
            }
            batch = transaction.commit().perform(&store.session).await?;
        }
        let batch = batch
            .transaction()
            .assert(rule)
            .commit()
            .perform(&store.session)
            .await?;
        batch.migrate().perform(&store.session).await?;
        main.refresh(&store.session).await?;
        println!(
            "Z3 carried {renames}: was {was:?} now {:?}; the rule wrote {:?}",
            store.values(&main, "view/over", "id:view").await?,
            store.values(&main, "app.saw/over", "id:view").await?
        );
    }
    Ok(())
}

/// Z4: the process ends at any poll.
#[dialog_common::test]
async fn zz_ends_at_any_poll() -> Result<()> {
    use std::future::Future as _;
    use std::task::Poll;
    let step: usize = std::env::var("ZSTEP")
        .ok()
        .map_or(7, |s| s.parse().unwrap());
    for late in [false, true] {
        for replaces in [false, true] {
            let (mut at, mut ends, mut ran) = (0usize, false, 0);
            let mut seen = std::collections::BTreeMap::<String, usize>::new();
            while !ends {
                let store = Store::open(DEVICES).await?;
                let main = store.branch("main").await?;
                if late {
                    if replaces {
                        store.replace(&main, library()?).await?;
                    } else {
                        store.migrate(&main).await?;
                    }
                    store
                        .writes(&main, "app.out/label", "user:bob", "Bob2")
                        .await?;
                    store.pull(&main, &store.branch("late").await?).await?;
                }
                {
                    let mut run = Box::pin(async {
                        if replaces {
                            store.replace(&main, library()?).await
                        } else {
                            store.migrate(&main).await
                        }
                    });
                    let mut polls = 0;
                    ends = futures_util::future::poll_fn(|cx| match run.as_mut().poll(cx) {
                        Poll::Ready(done) => {
                            done.unwrap();
                            Poll::Ready(true)
                        }
                        Poll::Pending => {
                            polls += 1;
                            if polls > at {
                                Poll::Ready(false)
                            } else {
                                Poll::Pending
                            }
                        }
                    })
                    .await;
                }
                drop(main);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let store = store.again().await?;
                let main = store.branch("main").await?;
                let needs = main.needs_migration(&store.session).await?;
                if !needs {
                    store
                        .writes(&main, "app.out/label", "user:bob", "Later")
                        .await?;
                }
                if replaces {
                    store.replace(&main, library()?).await?;
                } else {
                    store.migrate(&main).await?;
                }
                store
                    .writes(&main, "app.user/name", "user:cat", "Cat")
                    .await?;
                let mut said = vec![
                    format!("needs {needs}"),
                    format!("rules {}", store.stored(&main).await?.len()),
                ];
                for (the, of) in [
                    ("app.out/label", "user:ann"),
                    ("app.out/later", "user:ann"),
                    ("app.out/label", "user:bob"),
                    ("app.out/later", "user:bob"),
                    ("app.out/label", "user:eve"),
                    ("app.out/label", "user:cat"),
                ] {
                    said.push(format!("{of} {:?}", store.values(&main, the, of).await?));
                }
                *seen.entry(said.join(", ")).or_default() += 1;
                at += step;
                ran += 1;
            }
            println!("Z4 late {late} replaces {replaces}: {ran} ends, up to poll {at}");
            for (said, times) in seen {
                println!("Z4   {times} x {said}");
            }
        }
    }
    Ok(())
}

/// Z5: a replica that never ran rules, whose head 0.5.0 wrote, merges a migrated head.
#[dialog_common::test]
async fn zz_never_ran() -> Result<()> {
    for migrates_late in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let late = store.branch("late").await?;
        let new = store.branch("new").await?;
        new.reset(late.revision().unwrap())
            .perform(&store.session)
            .await?;
        new.refresh(&store.session).await?;
        println!(
            "Z5 needs before: {}",
            new.needs_migration(&store.session).await?
        );
        store.migrate(&main).await?;
        store.writes(&main, "plain/note", "id:six", "after").await?;
        store.pull(&new, &main).await?;
        println!(
            "Z5 needs after pulling a migrated head: {}; missed {:?}",
            new.needs_migration(&store.session).await?,
            store.missed(&new, seen("one")?).await?
        );
        if migrates_late {
            store.migrate(&new).await?;
        }
        let wrote = store.writes(&new, "app.user/name", "user:cat", "Cat").await;
        println!(
            "Z5 called {migrates_late}: commit {wrote:?} noted {:?} label {:?} push-refused {:?}",
            store.values(&new, "app.out/noted", "user:cat").await?,
            store.values(&new, "app.out/label", "user:cat").await?,
            new.rules_await_migration(&new.revision().unwrap(), &store.session)
                .await?
        );
    }
    Ok(())
}

/// Z6: a page's parameter that names a concept.
#[dialog_common::test]
async fn zz_page_parameter() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let was = store.values(&main, "view/over", "id:view").await?;
    store
        .land(
            &main,
            &[(
                "dialog.site.param/over",
                "id:view",
                was[0].clone(),
                Cardinality::One,
            )],
        )
        .await?;
    store.migrate(&main).await?;
    println!(
        "Z6 view {:?} parameter {:?}",
        store.values(&main, "view/over", "id:view").await?,
        store
            .values(&main, "dialog.site.param/over", "id:view")
            .await?
    );
    Ok(())
}

impl Store {
    /// The one value a read of a single value gives.
    async fn picks(&self, branch: &Branch, the: &str, of: &str) -> Result<Vec<Entity>> {
        let predicate: ConceptDescriptor = serde_json::from_value(
            json!({ "with": { "out": { "the": the, "as": "entity:", "cardinality": "one" } } }),
        )?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Any>::constant(of.parse::<Entity>()?));
        terms.insert("out".into(), Term::var("out"));
        let rows = branch
            .select(ConceptQuery { predicate, terms })
            .perform(&self.session)
            .try_vec()
            .await?;
        rows.iter()
            .map(|row| Ok(row.get::<Entity>("out")?))
            .collect()
    }
}

/// Z7: a body held nowhere, met before the mark, on a branch that is migrated again.
#[dialog_common::test]
async fn zz_body_gone_before() -> Result<()> {
    for pulls in [false, true] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        store.migrate(&main).await?;
        let part = b"held-nowhere-".repeat(1000);
        let source = source_attr().to_string();
        store
            .land(
                &main,
                &[(
                    &source,
                    "rule:gone",
                    Value::Bytes(part.clone().into()),
                    Cardinality::Many,
                )],
            )
            .await?;
        store.writes(&main, "plain/note", "id:one", "after").await?;
        drop(main);
        let lost = store.lose(&part[..200]);
        let store = store.again().await?;
        let main = store.branch("main").await?;
        if pulls {
            store.pull(&main, &store.branch("late").await?).await?;
        }
        println!(
            "\nZ7 pulls {pulls} lost {lost} needs {:?} migrate {:?}",
            main.needs_migration(&store.session).await,
            store.migrate(&main).await.map(|m| m.rules.undecodable)
        );
        println!(
            "Z7 commit {:?}",
            store
                .writes(&main, "app.user/name", "user:cat", "Cat")
                .await
        );
    }
    Ok(())
}

struct Served<S: PeerSpace> {
    operator: Peer<S, Session>,
    repository: Repository<SignerCredential>,
    address: SiteAddress,
    upstream: Branch,
}

impl<S: PeerSpace> Served<S> {
    async fn new((operator, profile): (Peer<S, Session>, Peer<S>)) -> Result<Self> {
        let repository = profile
            .space(unique_name("zz-migrate"))
            .create()
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("zz-migrate"));
        let site = FileSystem::open(&location).await?;
        repository
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        Ok(Self {
            operator,
            repository,
            address,
            upstream,
        })
    }

    /// A replica of `peer`'s that adopted the head and holds nothing of it.
    async fn replica(&self, session: &Peer<S, Session>, peer: &Peer<S>) -> Result<Branch> {
        let access = self
            .repository
            .access()
            .claim(&self.repository)
            .delegate(peer.did())
            .perform(&self.operator)
            .await?;
        peer.access().save(access).perform(session).await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(session)
            .await?;
        let of = self.repository.did();
        let origin = connect("origin", self.address.clone(), of, session).await?;
        let branch = replica.branch("main").open().perform(session).await?;
        let tracked = origin.branch("main").open().perform(session).await?;
        branch.set_upstream(tracked).perform(session).await?;
        let pull = branch.pull(Download::MinimalRanges).perform(session);
        pull.await?.context("the replica adopts the head")?;
        Ok(branch)
    }
}

/// Z8: the trips of a migration on a replica that holds a part.
#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    let most: usize = std::env::var("ZRULES")
        .ok()
        .map_or(100, |v| v.parse().unwrap());
    for rules in [5usize, 20, 100, 300, 1000] {
        if rules > most {
            break;
        }
        let served = Served::new(test_session_with_peer().await).await?;
        let (upstream, operator) = (&served.upstream, &served.operator);
        for from in (0..rules).step_by(100) {
            let mut changes = Changes::new();
            for at in from..rules.min(from + 100) {
                let rule: InductiveRule = serde_json::from_value(json!({
                    "assert!": { "with": { "out": { "the": format!("app.out/x{at}"), "as": "text:" } } },
                    "when": [{ "assert": { "the": { "symbol:": format!("app.in/y{at}") }, "cardinality": "one" }, "where": { "of": var("this"), "is": var("out") } }]
                }))?;
                let mut written = Changes::new();
                rule.assert(&mut written);
                let of: Entity = Entity::from_blob(
                    dialog_common::Blake3Hash::hash(format!("old rule {at}").as_bytes()).as_bytes(),
                )?;
                for one in written.into_instructions() {
                    let fact = one.fact().clone();
                    changes.associate(fact.the, of.clone(), fact.is, Cardinality::Many);
                }
            }
            arrive(upstream, operator, changes).await?;
            upstream.refresh(operator).await?;
        }
        for batch in 0..4 {
            let mut changes = Changes::new();
            for at in 0..1000 {
                changes.associate(
                    "plain/note".parse()?,
                    format!("id:n{batch}x{at}").parse()?,
                    text(&format!("note {at}")),
                    Cardinality::One,
                );
            }
            arrive(upstream, operator, changes).await?;
            upstream.refresh(operator).await?;
        }
        upstream.push().perform(operator).await?.context("push")?;
        for what in ["read", "ask, then read", "migrate"] {
            let (session, peer) = test_session_with_peer().await;
            let branch = served.replica(&session, &peer).await?;
            let env = Counting::new(session);
            let read = async |env: &_| -> Result<usize> {
                let facts: Vec<Fact> = branch
                    .claims()
                    .select(
                        Selector::new()
                            .of("id:n1x7".parse()?)
                            .the("plain/note".parse()?),
                    )
                    .to_owned()
                    .perform(env)
                    .await?
                    .try_collect()
                    .await?;
                Ok(facts.len())
            };
            let ((said, moved), rounds) = env
                .rounds(Order::Together, async {
                    Ok::<_, anyhow::Error>(match what {
                        "read" => (read(&env).await?, 0),
                        "ask, then read" => {
                            let needs = branch.needs_migration(&env).await?;
                            assert!(!needs);
                            (read(&env).await?, 0)
                        }
                        _ => {
                            let moved = branch.migrate().perform(&env).await?;
                            (0, moved.rules.reinstalled.len())
                        }
                    })
                })
                .await
                .pipe_ok()?;
            println!(
                "\nZ8 {rules} rules, {what}: {} trips, {} blocks, most at once {}, found {said}, moved {moved}",
                rounds.len(),
                rounds.iter().sum::<usize>(),
                rounds.iter().max().unwrap_or(&0)
            );
        }
    }
    Ok(())
}

trait PipeOk<T, R> {
    fn pipe_ok(self) -> Result<(T, R)>;
}
impl<T, R> PipeOk<T, R> for (Result<T>, R) {
    fn pipe_ok(self) -> Result<(T, R)> {
        Ok((self.0?, self.1))
    }
}

/// Z9: random devices.
#[dialog_common::test]
async fn zz_devices() -> Result<()> {
    let runs: u64 = std::env::var("RUNS")
        .ok()
        .map_or(40, |v| v.parse().unwrap());
    let first: u64 = std::env::var("FIRST")
        .ok()
        .map_or(0, |v| v.parse().unwrap());
    let old = std::env::var("CONTROL").is_err();
    let (mut lost, mut apart, mut unfired) = (0, 0, 0);
    for seed in first..first + runs {
        let mut state = seed.wrapping_mul(0x9E3779B97F4A7C15) ^ 0xD1B54A32D192ED03;
        let mut roll = |n: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) % n
        };
        let store = Store::open(DEVICES).await?;
        let names = ["main", "other", "late"];
        let mut devices = Vec::new();
        for name in names {
            devices.push(store.branch(name).await?);
        }
        let replaces = roll(2) == 0;
        let mut log = vec![format!("seed {seed} replaces {replaces}")];
        let (mut moved, mut landed) = ([false; 3], [false; 3]);
        // Who may edit a label: the device that named them.
        let mut owned: Vec<(usize, String, String)> = vec![(0, "user:ann".into(), "Edited".into())];
        let mut waiting: Vec<String> = Vec::new();
        // Which devices hold a name and ran their rules since.
        let mut ran: std::collections::BTreeMap<String, [bool; 3]> = Default::default();
        ran.insert("user:ann".into(), [true; 3]);
        let count = if replaces { 3 } else { 2u64 };
        if !old {
            for at in 0..3 {
                if replaces {
                    store.replace(&devices[at], library()?).await?;
                } else {
                    store.migrate(&devices[at]).await?;
                }
                moved[at] = true;
            }
        }
        let steps = 10 + roll(30);
        for step in 0..steps {
            let at = roll(count) as usize;
            let branch = &devices[at];
            match roll(8) {
                0 if old || moved[at] => {
                    if replaces {
                        store.replace(branch, library()?).await?;
                    } else {
                        store.migrate(branch).await?;
                    }
                    moved[at] = true;
                    log.push(format!("{step} {} migrates", names[at]));
                }
                1 | 2 => {
                    let from = (at + 1 + roll(count - 1) as usize) % count as usize;
                    if landed[from] && branch_needs(&store, &devices[from]).await? {
                        continue;
                    }
                    store.pull(branch, &devices[from]).await?;
                    log.push(format!("{step} {} pulls {}", names[at], names[from]));
                }
                3 => {
                    let who = format!("user:n{step}");
                    if branch.needs_migration(&store.session).await? {
                        store
                            .land(
                                branch,
                                &[("app.user/name", &who, text("Named"), Cardinality::One)],
                            )
                            .await?;
                        landed[at] = true;
                        waiting.push(who.clone());
                        log.push(format!("{step} {} lands {who}", names[at]));
                    } else {
                        store.writes(branch, "app.user/name", &who, "Named").await?;
                        owned.push((at, who.clone(), "Named".into()));
                        log.push(format!("{step} {} names {who}", names[at]));
                    }
                }
                4 => {
                    if branch.needs_migration(&store.session).await? {
                        continue;
                    }
                    store
                        .writes(branch, "plain/note", &format!("id:s{step}"), "x")
                        .await?;
                    log.push(format!("{step} {} notes", names[at]));
                }
                _ => {
                    let mine: Vec<usize> = (0..owned.len())
                        .filter(|i| {
                            owned[*i].0 == at
                                && ran
                                    .get(&owned[*i].1)
                                    .is_some_and(|ran| ran[..count as usize].iter().all(|ran| *ran))
                        })
                        .collect();
                    if mine.is_empty() {
                        continue;
                    }
                    let one = mine[roll(mine.len() as u64) as usize];
                    let who = owned[one].1.clone();
                    let is = format!("edit {step}");
                    if branch.needs_migration(&store.session).await? {
                        store
                            .land(
                                branch,
                                &[("app.out/label", &who, text(&is), Cardinality::One)],
                            )
                            .await?;
                        landed[at] = true;
                    } else {
                        store.writes(branch, "app.out/label", &who, &is).await?;
                    }
                    log.push(format!("{step} {} edits {who}: {is}", names[at]));
                    owned[one].2 = is;
                }
            }
            if !branch.needs_migration(&store.session).await?
                && log
                    .last()
                    .is_some_and(|l| l.starts_with(&format!("{step} ")) && !l.contains("pulls"))
            {
                for (_, who, _) in &owned {
                    if !store.values(branch, "app.user/name", who).await?.is_empty() {
                        ran.entry(who.clone()).or_default()[at] = true;
                    }
                }
            }
        }
        for at in 0..3 {
            if old {
                if replaces {
                    store.replace(&devices[at], library()?).await?;
                } else {
                    store.migrate(&devices[at]).await?;
                }
            }
        }
        for _ in 0..3 {
            for at in 0..count as usize {
                for from in 0..count as usize {
                    if at != from {
                        store.pull(&devices[at], &devices[from]).await?;
                        if devices[at].needs_migration(&store.session).await? {
                            log.push(format!("end: {} needs again", names[at]));
                            if replaces {
                                store.replace(&devices[at], library()?).await?;
                            } else {
                                store.migrate(&devices[at]).await?;
                            }
                        }
                    }
                }
            }
        }
        for at in 0..3 {
            store
                .writes(&devices[at], "plain/note", &format!("id:end{at}"), "end")
                .await?;
        }
        for _ in 0..3 {
            for at in 0..count as usize {
                for from in 0..count as usize {
                    if at != from {
                        store.pull(&devices[at], &devices[from]).await?;
                    }
                }
            }
        }
        let trees: Vec<_> = devices.iter().map(|b| b.revision().unwrap().tree).collect();
        let mut wrong = Vec::new();
        if trees[0] != trees[1] || (count == 3 && trees[1] != trees[2]) {
            apart += 1;
            wrong.push("trees differ".to_string());
        }
        for at in 0..count as usize {
            for (_, who, is) in &owned {
                let held = store.values(&devices[at], "app.out/label", who).await?;
                if held != [text(is)] {
                    wrong.push(format!("{}: {who} {held:?}, not {is}", names[at]));
                }
            }
            for who in waiting
                .iter()
                .map(String::as_str)
                .chain(["user:bob"])
                .chain(if count == 3 {
                    vec!["user:eve", "user:dan"]
                } else {
                    vec![]
                })
            {
                if store
                    .values(&devices[at], "app.out/label", who)
                    .await?
                    .is_empty()
                {
                    unfired += 1;
                    wrong.push(format!("{}: {who} no label", names[at]));
                }
            }
        }
        if wrong.iter().any(|w| w.contains("not ")) {
            lost += 1;
        }
        if !wrong.is_empty() {
            println!("\nZ9 {}\nZ9   -> {}", log.join("; "), wrong.join("; "));
        }
    }
    println!("\nZ9 old {old}: {runs} runs, {lost} lost an edit, {apart} apart, {unfired} unfired");
    Ok(())
}

async fn branch_needs(store: &Store, branch: &Branch) -> Result<bool> {
    Ok(branch.needs_migration(&store.session).await?)
}

/// Z10: a rule withdrawn on one device, converted on another.
#[dialog_common::test]
async fn zz_withdrawn_rule() -> Result<()> {
    for (order, pulls_first) in [
        ("main first", false),
        ("late first", false),
        ("main first", true),
    ] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let late = store.branch("late").await?;
        println!("\nZ10 {order}, late pulls before it migrates: {pulls_first}");
        println!(
            "Z10 on late before: rules {} label ann {:?}",
            store.stored(&late).await?.len(),
            store.values(&late, "app.out/label", "user:ann").await?
        );
        let first = if order == "main first" {
            [&main, &late]
        } else {
            [&late, &main]
        };
        for (at, branch) in first.into_iter().enumerate() {
            if at == 1 && pulls_first {
                store.pull(branch, first[0]).await?;
            }
            let moved = store.migrate(branch).await?;
            println!(
                "Z10 migrated: {} rules, now {:?}",
                moved.rules.reinstalled.len(),
                store.stored(branch).await?.len()
            );
        }
        store.pull(&late, &main).await?;
        println!(
            "Z10 late pulled: needs {} rules {} ann {:?}",
            late.needs_migration(&store.session).await?,
            store.stored(&late).await?.len(),
            store.values(&late, "app.out/label", "user:ann").await?
        );
        store.writes(&late, "plain/note", "id:q", "q").await?;
        println!(
            "Z10 late after an unrelated commit: ann label {:?} later {:?}",
            store.values(&late, "app.out/label", "user:ann").await?,
            store.values(&late, "app.out/later", "user:ann").await?
        );
        store
            .writes(&late, "app.user/name", "user:cat", "Cat")
            .await?;
        println!(
            "Z10 late: cat label {:?}",
            store.values(&late, "app.out/label", "user:cat").await?
        );
        store.pull(&main, &late).await?;
        println!(
            "Z10 main: ann label {:?}",
            store.values(&main, "app.out/label", "user:ann").await?
        );
    }
    Ok(())
}

/// Z11: an edit after one device migrated; the other migrates later, having written more.
#[dialog_common::test]
async fn zz_edit_after_move() -> Result<()> {
    for more in [0, 4] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        let other = store.branch("other").await?;
        for at in 0..more {
            store
                .land(
                    &other,
                    &[(
                        "plain/note",
                        &format!("id:m{at}"),
                        text("m"),
                        Cardinality::One,
                    )],
                )
                .await?;
        }
        store.migrate(&main).await?;
        let mut changes = Changes::new();
        changes.associate(
            "view/over".parse()?,
            "id:view".parse()?,
            entity("mine:after"),
            Cardinality::One,
        );
        main.transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&store.session)
            .await?;
        main.refresh(&store.session).await?;
        println!(
            "\nZ11 {more}: main {:?} {:?}",
            main.revision().unwrap().edition,
            store.picks(&main, "view/over", "id:view").await?
        );
        store.migrate(&other).await?;
        store.pull(&other, &main).await?;
        store.pull(&main, &other).await?;
        println!(
            "Z11 {more}: other's writes {more}: main {:?} other {:?} held {:?}",
            store.picks(&main, "view/over", "id:view").await?,
            store.picks(&other, "view/over", "id:view").await?,
            store.values(&main, "view/over", "id:view").await?
        );
    }
    Ok(())
}
