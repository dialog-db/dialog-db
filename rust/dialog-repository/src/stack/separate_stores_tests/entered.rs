//! What a pull brought by reference does not keep a commit from landing, and
//! wakes each effect it concerns once, when it is held here (#2315).

use super::*;
use crate::HeldCaches;
use crate::helpers::{Counting, Order};
use dialog_query::rule::canonical::Label;

const DONE: &str = "cmd/done";
const SEEN: &str = "log/seen";

/// `the` of `of`, a text many hold.
fn text(the: &str, of: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let is = Value::String(is.into());
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    Ok(changes)
}

/// On `cmd/done` of a document with a title, writes `log/seen` where it is not
/// written. It reads a relation beside its trigger, so taking back what it
/// wrote does not wake it, and one that fires again shows.
fn effect() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } });
    let read = |the: &str| serde_json::json!({ "assert": concept(the), "where": { "this": var("this"), "v": var("v") } });
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "v": { "the": SEEN, "as": "text:" } } },
        "when": [read(DONE), {
            "assert": concept("doc/title"),
            "where": { "this": var("this"), "v": var("title") }
        }],
        "unless": [read(SEEN)]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(DONE.into()),
    })?)
}

/// Relations whose entities lie on both sides of those `b` writes on.
const AROUND: [&str; 4] = ["aa/filler", "cmd/filler", "log/filler", "zz/filler"];

/// Those of them that lie apart from what `b` writes: a write looks up what it
/// replaces, which is not what these tests are of.
const APART: [&str; 2] = ["aa/filler", "zz/filler"];

/// Facts enough that a tree has many blocks under its root.
fn filler(from: usize, relations: &[&str]) -> Result<Changes> {
    let mut changes = Changes::new();
    for id in from..from + 400 {
        for the in relations {
            let is = Value::String(format!("{id} {}", "x".repeat(200)));
            let of = format!("{}:{id}", &the[..2]);
            changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
        }
    }
    Ok(changes)
}

impl<S: PeerSpace> Apart<S> {
    /// What the effect wrote, sorted, read with the line there.
    async fn acted(&self) -> Result<Vec<String>> {
        let branch = self.repository.branch("main").open();
        let branch = branch.perform(&self.operator).await?;
        branch.refresh(&self.operator).await?;
        let selector = Selector::new().the(SEEN.parse()?);
        let rows = branch.claims().select(selector).perform(&self.operator);
        let mut acted = Vec::new();
        for row in rows.await?.collect::<Vec<_>>().await {
            acted.push(row?.to_owned()?.of.to_string());
        }
        acted.sort();
        Ok(acted)
    }

    /// Commit `changes` through the stack, or on the branch alone.
    async fn save(&self, stacked: bool, changes: Changes) -> Result<(), CommitError> {
        if stacked {
            return self.attempt(changes).await;
        }
        let branch = self.stack.primary();
        let transaction = branch.transaction().assert(changes);
        let commit = transaction.commit().publish();
        commit.perform(&self.operator).await.map(|_| ())
    }
}

/// `a` and `b`, which hold the same, `b` having run its rules over it.
async fn level<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    effects: bool,
) -> Result<(Apart<S>, Apart<S>)> {
    let (a, b) = pair(replicas);
    if effects {
        let mut changes = Changes::new();
        effect()?.assert(&mut changes);
        a.commit(changes).await?;
    }
    a.commit(filler(0, &AROUND)?).await?;
    for of in ["zz:1", "zz:2", "doc:own", "doc:sent"] {
        a.commit(text("doc/title", of, "t")?).await?;
    }
    a.sync(Download::MinimalRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(text("doc/note", "doc:b", "here")?).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::MinimalRanges).await?;
    Ok((a, b))
}

/// Saves land with the line gone after pulls that brought nothing, and what
/// was pulled wakes the effect once when a sync has brought it: also what `b`
/// saved itself fires once, at once.
async fn saves<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    stacked: bool,
    download: Download,
) -> Result<()> {
    let (a, mut b) = level(replicas, true).await?;
    for (of, at) in [("zz:1", 1000), ("zz:2", 2000)] {
        a.commit(text(DONE, of, "a")?).await?;
        a.commit(filler(at, &APART)?).await?;
        a.sync(Download::MinimalRanges).await?;
        b.sync(download.clone()).await?;
        HeldCaches::of(&b.operator).clear();
        b.offline().await?;
        for id in ["doc:x", "doc:y"] {
            let note = text("doc/note", &format!("{id}{at}"), "offline")?;
            let saved = b.save(stacked, note).await;
            assert!(saved.is_ok(), "{of} {id}: {saved:?}");
        }
        b.reopen().await?;
        b.sync(Download::MinimalRanges).await?;
        a.sync(Download::MinimalRanges).await?;
    }
    for at in 0..4 {
        b.sync(Download::MinimalRanges).await?;
        b.save(stacked, text("doc/note", &format!("doc:z{at}"), "back")?)
            .await?;
    }
    assert_eq!(b.acted().await?, ["zz:1", "zz:2"], "each fired");
    for of in ["zz:1", "zz:2"] {
        let mut taken = Changes::new();
        let is = Value::String("a".into());
        taken.dissociate(SEEN.parse()?, of.parse()?, is);
        b.save(stacked, taken).await?;
    }
    b.save(stacked, text("doc/note", "doc:last", "done")?)
        .await?;
    assert_eq!(b.acted().await?, Vec::<String>::new(), "and once alone");
    Ok(())
}

/// The first save after a pull waits for no remote on account of what the pull
/// brought, whichever pull it was, and after one that brings what the replica
/// uses the effect fires at that save.
async fn waits_for_none<S: PeerSpace>(replicas: Vec<Apart<S>>, download: Download) -> Result<()> {
    let (a, b) = level(replicas, true).await?;
    a.commit(text(DONE, "zz:1", "a")?).await?;
    a.commit(filler(1000, &APART)?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.sync(download.clone()).await?;
    HeldCaches::of(&b.operator).clear();
    let env = Counting::new(b.operator.clone());
    let save = b
        .stack
        .transaction()
        .assert(text("doc/note", "doc:b", "next")?);
    let save = save.commit().publish().perform(&env);
    let (saved, rounds) = env.rounds(Order::Together, save).await;
    saved?;
    assert_eq!(rounds, Vec::<usize>::new(), "{download:?}: round trips");
    if download == Download::QueriedRanges {
        assert_eq!(b.acted().await?, ["zz:1"], "it fired at the first save");
    }
    Ok(())
}

/// Which rules there are may not be held either, where a peer saved one. A save
/// lands all the same, and what it wrote wakes its effects once they are known.
/// What no later commit finds is refused, and nothing is written.
async fn knows_no_rule<S: PeerSpace>(replicas: Vec<Apart<S>>, stacked: bool) -> Result<()> {
    let (a, mut b) = level(replicas, true).await?;
    // As many as give the rules' index blocks of its own, apart from the rest
    // of what a commit reads.
    let mut changes = Changes::new();
    for at in 0..150 {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let one = |the: String| {
            serde_json::json!({
                "assert": { "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } },
                "where": { "this": var("this"), "v": var("v") }
            })
        };
        let other: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "v": { "the": format!("log/other{at}"), "as": "text:" } } },
            "when": [one(format!("cmd/other{at}"))],
            "unless": [one(format!("log/other{at}"))]
        }))?;
        other.assert(&mut changes);
    }
    a.commit(changes).await?;
    a.commit(text(DONE, "zz:1", "a")?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.sync(Download::MinimalRanges).await?;
    HeldCaches::of(&b.operator).clear();
    b.offline().await?;

    let saved = b.save(stacked, text(DONE, "doc:own", "a")?).await;
    assert!(saved.is_ok(), "{saved:?}");
    let head = b.stack.primary().revision();
    let command = text(DONE, "doc:sent", "a")?.into_layer("channel:".parse()?);
    let refused = b.attempt(command).await;
    let unread = matches!(refused, Err(CommitError::RulesUnread { .. }));
    assert!(unread, "a command: {refused:?}");
    let mut install = Changes::new();
    effect()?.assert(&mut install);
    let refused = b.save(stacked, install).await;
    let unread = matches!(refused, Err(CommitError::RulesUnread { .. }));
    assert!(unread, "an install: {refused:?}");
    assert_eq!(b.stack.primary().revision(), head, "nothing was written");

    b.reopen().await?;
    for at in 0..3 {
        b.sync(Download::MinimalRanges).await?;
        b.save(stacked, text("doc/note", &format!("doc:z{at}"), "back")?)
            .await?;
    }
    assert_eq!(b.acted().await?, ["doc:own", "zz:1"], "each fired");
    Ok(())
}

macro_rules! on_both {
    ($($scenario:ident($($with:expr),*) => $volatile:ident, $filesystem:ident;)+) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let seed = Seed::new(2_315_001);
            let _entropy = seed.entropy();
            $scenario(apart(&seed, volatile_peers(&seed, 2).await).await? $(, $with)*).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let seed = Seed::new(2_315_002);
            let _entropy = seed.entropy();
            let home = tempfile::tempdir()?;
            let peers = filesystem_peers(&seed, 2, home.path()).await?;
            $scenario(apart(&seed, peers).await? $(, $with)*).await
        }
    )+};
}

on_both! {
    knows_no_rule(true) =>
        it_saves_where_the_rules_are_away_on_a_volatile_replica,
        it_saves_where_the_rules_are_away_on_a_filesystem_replica;
    knows_no_rule(false) =>
        it_saves_alone_where_the_rules_are_away_on_a_volatile_replica,
        it_saves_alone_where_the_rules_are_away_on_a_filesystem_replica;
    saves(true, Download::QueriedRanges) =>
        it_saves_where_an_effect_writes_what_it_does_not_hold_on_a_volatile_replica,
        it_saves_where_an_effect_writes_what_it_does_not_hold_on_a_filesystem_replica;
    saves(true, Download::MinimalRanges) =>
        it_saves_after_a_pull_it_does_not_hold_on_a_volatile_replica,
        it_saves_after_a_pull_it_does_not_hold_on_a_filesystem_replica;
    saves(false, Download::MinimalRanges) =>
        it_saves_on_the_branch_alone_after_a_pull_on_a_volatile_replica,
        it_saves_on_the_branch_alone_after_a_pull_on_a_filesystem_replica;
    waits_for_none(Download::QueriedRanges) =>
        it_fires_at_the_first_save_after_a_pull_on_a_volatile_replica,
        it_fires_at_the_first_save_after_a_pull_on_a_filesystem_replica;
    waits_for_none(Download::MinimalRanges) =>
        it_waits_for_no_pulled_fact_on_a_volatile_replica,
        it_waits_for_no_pulled_fact_on_a_filesystem_replica;
}
