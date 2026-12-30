//! What a pull brought by reference does not keep a commit from landing, and
//! wakes each effect it concerns once, when it is held here (#2315).

use super::*;
use crate::HeldCaches;
use crate::helpers::{Counting, Failing, Order, Refusal};
use dialog_query::rule::canonical::Label;
use std::collections::BTreeMap;
use std::env;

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
    effect_on(DONE, SEEN)
}

/// [`effect`], on `the` and writing `seen`.
fn effect_on(the: &str, seen: &str) -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } });
    let read = |the: &str| serde_json::json!({ "assert": concept(the), "where": { "this": var("this"), "v": var("v") } });
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "v": { "the": seen, "as": "text:" } } },
        "when": [read(the), {
            "assert": concept("doc/title"),
            "where": { "this": var("this"), "v": var("title") }
        }],
        "unless": [read(seen)]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(the.into()),
    })?)
}

/// `effect_on(DONE, "log/two")` in another form, which also reads a relation.
fn replacing() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let read = |the: &str, v: &str| {
        serde_json::json!({
            "assert": { "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } },
            "where": { "this": var("this"), "v": var(v) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "v": { "the": "log/two", "as": "text:" } } },
        "when": [read(DONE, "v"), read("doc/title", "title"), read("doc/title", "again")],
        "unless": [read("log/two", "v")]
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
        self.wrote(SEEN).await
    }

    /// The documents `the` is written of.
    async fn wrote(&self, the: &str) -> Result<Vec<String>> {
        let branch = self.repository.branch("main").open();
        let branch = branch.perform(&self.operator).await?;
        branch.refresh(&self.operator).await?;
        let selector = Selector::new().the(the.parse()?);
        let rows = branch.claims().select(selector).perform(&self.operator);
        let mut acted = Vec::new();
        for row in rows.await?.collect::<Vec<_>>().await {
            acted.push(row?.to_owned()?.of.to_string());
        }
        acted.sort();
        Ok(acted)
    }

    /// Pull the primary alone, which runs no rule: a stack's sync runs them over
    /// what it brings.
    async fn brings(&self, download: Download) -> Result<()> {
        let pull = self.stack.primary().pull(download);
        pull.perform(&self.operator).await?;
        self.stack.repoint(&self.operator).await?;
        Ok(())
    }

    /// Commit `changes` on the primary, running no rule: what the effect wrote
    /// after that, another replica's rules wrote.
    async fn raw(&self, changes: Changes) -> Result<()> {
        let branch = self.stack.primary();
        let commit = branch.commit(stream::iter(changes.into_instructions()));
        commit.perform(&self.operator).await?;
        // A root that is full folds what it buffers into the blocks under it
        // at the next commit, whoever makes it, and that one reads them.
        while self.root_bytes().await? > 50 * 1024 {
            let mut more = Changes::new();
            for id in 0..20 {
                let is = Value::String(format!("{id} {}", "x".repeat(200)));
                let of = format!(
                    "aa:{}",
                    self.stack
                        .primary()
                        .revision()
                        .map_or(0, |at| at.tree.hash()[0])
                );
                more.associate("aa/room".parse()?, of.parse()?, is, Cardinality::Many);
            }
            let commit = branch.commit(stream::iter(more.into_instructions()));
            commit.perform(&self.operator).await?;
        }
        Ok(())
    }

    /// How large the root of the primary is.
    async fn root_bytes(&self) -> Result<usize> {
        let branch = self.stack.primary();
        let head = branch.revision().ok_or_else(|| anyhow!("no head"))?;
        let root = Blake3Hash::from(*head.tree.hash());
        let read = nodes::Read::new(branch.subject(), root);
        let node = Provider::<nodes::Read<CorpusNode>>::execute(&self.operator, read).await?;
        let node = node.ok_or_else(|| anyhow!("the root is not held"))?;
        Ok(node.buffer()?.as_ref().len())
    }

    /// Pull and push the primary, running no rule either: a stack's sync that
    /// repoints a layer commits, and its rules run.
    async fn pass(&self) -> Result<()> {
        let branch = self.stack.primary();
        branch
            .pull(Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        self.push().await
    }

    /// What the effect wrote, taken away, so that what fires again shows.
    async fn taken(&self) -> Result<Vec<String>> {
        self.taken_of(SEEN).await
    }

    /// [`taken`](Self::taken), of what an effect that writes `the` did.
    async fn taken_of(&self, the: &str) -> Result<Vec<String>> {
        let acted = self.wrote(the).await?;
        let mut taken = Changes::new();
        for of in &acted {
            let is = Value::String("a".into());
            taken.dissociate(the.parse()?, of.parse()?, is);
        }
        if !acted.is_empty() {
            self.stack.primary().refresh(&self.operator).await?;
            self.commit(taken).await?;
        }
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
        a.raw(text(DONE, of, "a")?).await?;
        a.raw(filler(at, &APART)?).await?;
        a.sync(Download::MinimalRanges).await?;
        b.brings(download.clone()).await?;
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
/// brought, whichever pull it was. After one that brings what the replica uses,
/// an effect it concerns fires at the first save. After one that does not, such
/// an effect may read what is not here, for one round trip.
async fn waits_for_none<S: PeerSpace>(replicas: Vec<Apart<S>>, download: Download) -> Result<()> {
    let (a, b) = level(replicas, true).await?;
    a.raw(filler(1000, &APART)?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.brings(download.clone()).await?;
    HeldCaches::of(&b.operator).clear();
    let env = Counting::new(b.operator.clone());
    let note = text("doc/note", "doc:b", "next")?;
    let save = b.stack.transaction().assert(note).commit().publish();
    let (saved, rounds) = env.rounds(Order::Together, save.perform(&env)).await;
    saved?;
    assert_eq!(rounds, Vec::<usize>::new(), "{download:?}: round trips");

    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(2000, &APART)?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.brings(download.clone()).await?;
    HeldCaches::of(&b.operator).clear();
    let note = text("doc/note", "doc:b", "last")?;
    let save = b.stack.transaction().assert(note).commit().publish();
    let (saved, rounds) = env.rounds(Order::Together, save.perform(&env)).await;
    saved?;
    assert!(rounds.len() < 2, "{download:?}: {rounds:?}");
    if download == Download::QueriedRanges {
        assert_eq!(rounds, Vec::<usize>::new(), "to fire");
        assert_eq!(b.acted().await?, ["zz:1"], "it fired at the first save");
    }
    Ok(())
}

/// Many facts a pull brought wake an effect at the first save, which looks each
/// one up by its entity. Those places lie all over the tree, and the save waits
/// for them together, not once for each block.
async fn looks_up_together<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = pair(replicas);
    let mut changes = Changes::new();
    effect()?.assert(&mut changes);
    a.commit(changes).await?;
    for at in 0..5 {
        a.commit(filler(at * 1000, &AROUND)?).await?;
    }
    a.sync(Download::MinimalRanges).await?;
    // It holds little: no rule ran here over what there is.
    b.brings(Download::MinimalRanges).await?;
    b.save(false, text("doc/note", "doc:b", "here")?).await?;
    b.save(false, text("doc/note", "doc:b", "there")?).await?;
    let mut done = Changes::new();
    for id in 5000..5400 {
        let of = format!("{}:{id}", ["aa", "cm", "lo", "zz"][id % 4]);
        let is = Value::String("a".into());
        done.associate(DONE.parse()?, of.parse()?, is, Cardinality::Many);
    }
    a.raw(done).await?;
    a.raw(text("doc/title", "zz:5003", "t")?).await?;
    a.raw(filler(5000, &AROUND)?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.brings(Download::QueriedRanges).await?;
    HeldCaches::of(&b.operator).clear();
    let env = Counting::new(b.operator.clone());
    let note = text("doc/note", "doc:b", "next")?;
    let primary = b.stack.primary();
    let save = primary.transaction().assert(note).commit().publish();
    let (saved, rounds) = env.rounds(Order::Together, save.perform(&env)).await;
    saved?;
    // A block above them may come first, where the tree is a level deeper.
    let blocks: usize = rounds.iter().sum();
    assert!(rounds.len() < 3 && blocks > 6, "{rounds:?}");
    assert_eq!(b.acted().await?, ["zz:5003"], "the one with a title");
    Ok(())
}

/// An effect that writes `log/other` on every `zz/filler`, so that what a pull
/// brought of that is owed, and stays so where a rule comes in that does not
/// read it.
fn other() -> Result<Changes> {
    let reads = |the: &str| {
        serde_json::json!({
            "assert": { "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "v": { "?": { "name": "v" } }
            }
        })
    };
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "v": { "the": "log/other", "as": "text:" } } },
        "when": [reads("zz/filler")],
        "unless": [reads("log/other")]
    }))?;
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    Ok(changes)
}

/// The rule that comes in while something is owed: the effect, or, where it is
/// there already and reads what is `deduced`, the rule that deduces that.
fn comes_in(deduced: bool) -> Result<(Changes, Changes)> {
    let (mut before, mut then) = (other()?, Changes::new());
    if !deduced {
        effect()?.assert(&mut then);
        return Ok((before, then));
    }
    effect_on("cmd/due", SEEN)?.assert(&mut before);
    let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "text:", "in": "memory:" } } });
    let rule: dialog_query::DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": concept("cmd/due"),
        "when": [{
            "assert": concept(DONE),
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))?;
    rule.assert(&mut then);
    Ok((before, then))
}

/// A rule that comes in while what a pull brought is owed runs over what is
/// stored once, that included, and not again when it is held: whether `b`
/// installs it or a peer did, an effect or, `deduced`, what one reads.
async fn installed_meanwhile<S: PeerSpace>(
    mut replicas: Vec<Apart<S>>,
    own: bool,
    deduced: bool,
) -> Result<()> {
    let c = replicas.pop().context("a third replica")?;
    let (a, b) = level(replicas, false).await?;
    let (before, then) = comes_in(deduced)?;
    a.commit(before).await?;
    a.sync(Download::MinimalRanges).await?;
    if !own {
        // It holds none of what the rule runs over at `b`.
        c.sync(Download::Everything).await?;
        c.commit(then.clone()).await?;
    }
    b.sync(Download::QueriedRanges).await?;
    b.commit(text("doc/note", "doc:b", "level")?).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &APART)?).await?;
    a.pass().await?;
    b.brings(Download::MinimalRanges).await?;
    HeldCaches::of(&b.operator).clear();
    b.commit(text("doc/note", "doc:b", "between")?).await?;
    let owed = !b.wrote("log/other").await?.contains(&"zz:1000".into());
    assert!(owed, "what the pull brought is held already");
    if own {
        b.commit(then).await?;
    } else {
        // With nothing of its own to merge, the pull reads none of it.
        b.push().await?;
        c.pass().await?;
        b.brings(Download::MinimalRanges).await?;
    }
    let mut fired = b.taken().await?;
    b.commit(text(DONE, "zz:2", "a")?).await?;
    fired.extend(b.taken().await?);
    for at in 0..3 {
        b.sync(Download::MinimalRanges).await?;
        b.commit(text("doc/note", "doc:b", &format!("{at}"))?)
            .await?;
        fired.extend(b.taken().await?);
    }
    fired.sort();
    assert_eq!(fired, ["zz:1", "zz:2"]);
    Ok(())
}

/// With the line gone, a rule is not installed while what a pull brought is
/// owed, and nothing is written: a save of facts lands. Once the line is back it
/// is installed, and runs once over what came.
async fn installs_with_the_line_gone<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, mut b) = level(replicas, false).await?;
    let (before, then) = comes_in(false)?;
    a.commit(before.clone()).await?;
    a.sync(Download::MinimalRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.commit(text("doc/note", "doc:b", "level")?).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &APART)?).await?;
    a.pass().await?;
    b.brings(Download::MinimalRanges).await?;
    HeldCaches::of(&b.operator).clear();
    b.offline().await?;
    b.save(true, text("doc/note", "doc:b", "offline")?).await?;
    let stood = b.stack.primary().revision();
    let refused = b.save(true, then.clone()).await;
    assert!(
        matches!(refused, Err(CommitError::RulesUnread { .. })),
        "{refused:?}"
    );
    assert_eq!(b.stack.primary().revision(), stood, "nothing is written");
    b.save(true, text("doc/note", "doc:b", "after")?).await?;

    b.reopen().await?;
    b.sync(Download::MinimalRanges).await?;
    b.commit(then).await?;
    let mut fired = b.taken().await?;
    for at in 0..3 {
        b.sync(Download::MinimalRanges).await?;
        b.commit(text("doc/note", "doc:b", &format!("{at}"))?)
            .await?;
        fired.extend(b.taken().await?);
    }
    assert_eq!(fired, ["zz:1"]);
    Ok(())
}

/// A save that ends at any of the cells it writes, beside what a pull did not
/// bring, loses no firing and doubles none.
async fn stopped<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = level(replicas, true).await?;
    let mut refused = 0;
    for at in 1..=5 {
        let of = format!("zz:t{at}");
        a.raw(text("doc/title", &of, "t")?).await?;
        a.raw(text(DONE, &of, "a")?).await?;
        a.raw(filler(1000 * at as usize, &APART)?).await?;
        a.pass().await?;
        b.brings(Download::MinimalRanges).await?;
        HeldCaches::of(&b.operator).clear();
        for refusal in [Refusal::Cell, Refusal::CellTaken] {
            let env = Failing::new(b.operator.clone());
            let branch = b.repository.branch("main").open().perform(&env).await?;
            let stack = branch.stack().perform(&env).await?;
            env.refuse(refusal, at);
            let note = text("doc/note", "doc:b", &format!("{refusal:?} {at}"))?;
            let saved = stack.assert(note).perform(&env).await;
            refused += usize::from(saved.is_err());
        }
        b.stack.primary().refresh(&b.operator).await?;
        let mut fired = Vec::new();
        for go_on in 0..4 {
            b.commit(text("doc/note", "doc:b", &format!("{at} {go_on}"))?)
                .await?;
            fired.extend(b.taken().await?);
            a.pass().await?;
            b.sync(Download::MinimalRanges).await?;
        }
        assert_eq!(fired, [of], "stopped at {at}");
    }
    assert!(refused > 1, "{refused} saves ended");
    Ok(())
}

/// A replica that has only joined, and synced once since, holds little of the
/// tree its rules ran over and little of the one it stands at. Neither keeps a
/// save from landing with the line gone: only the cell it writes may, which is
/// not held either (#2322). The stack opens again, and once the line is back
/// what came fires once.
async fn joined<S: PeerSpace>(replicas: Vec<Apart<S>>, download: Download) -> Result<()> {
    let (a, mut b) = pair(replicas);
    let mut changes = Changes::new();
    effect()?.assert(&mut changes);
    a.commit(changes).await?;
    a.commit(filler(0, &AROUND)?).await?;
    a.commit(text("doc/title", "zz:1", "t")?).await?;
    a.commit(text("doc/note", "doc:b", "theirs")?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.sync(Download::MinimalRanges).await?;

    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &AROUND)?).await?;
    a.pass().await?;
    b.sync(download.clone()).await?;
    HeldCaches::of(&b.operator).clear();
    b.offline().await?;
    let note = text("doc/note", "doc:b", "offline")?;
    let saved = b.save(true, note.clone()).await;
    if let Err(error) = &saved {
        let raw = b.raw(note).await;
        assert!(raw.is_err(), "{download:?}: {error:?}");
    }
    b.offline().await?;
    b.stack.waiting().perform(&b.operator).await?;

    b.reopen().await?;
    let mut fired = Vec::new();
    for at in 0..4 {
        b.sync(Download::MinimalRanges).await?;
        b.commit(text("doc/note", "doc:b", &format!("{at}"))?)
            .await?;
        fired.extend(b.taken().await?);
        a.pass().await?;
    }
    assert_eq!(fired, ["zz:1"], "{download:?}");
    Ok(())
}

/// A sync that brings nothing else of what it adopts still runs the rules over
/// it, as nobody's write waits for that, and the save after it waits for none.
async fn runs_in_a_sync<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = level(replicas, true).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &AROUND)?).await?;
    a.pass().await?;
    b.sync(Download::MinimalRanges).await?;
    assert_eq!(b.acted().await?, ["zz:1"], "it fired in the sync");
    HeldCaches::of(&b.operator).clear();
    let env = Counting::new(b.operator.clone());
    let note = text("doc/note", "doc:b", "next")?;
    let save = b.stack.transaction().assert(note).commit().publish();
    let (saved, rounds) = env.rounds(Order::Together, save.perform(&env)).await;
    saved?;
    assert_eq!(rounds, Vec::<usize>::new());
    Ok(())
}

/// What a save between a pull and a sync did not find fires in one of the next
/// syncs, though they pull nothing new: who then only reads sees what the effect
/// wrote. None of them waits for more than what it asks for beside its question
/// where the upstream stands.
async fn fires_in_the_next_sync<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = level(replicas, true).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &APART)?).await?;
    a.pass().await?;
    b.brings(Download::MinimalRanges).await?;
    HeldCaches::of(&b.operator).clear();
    b.commit(text("doc/note", "doc:b", "between")?).await?;
    assert_eq!(b.acted().await?, Vec::<String>::new(), "it is owed");
    let mut syncs = 0;
    while b.acted().await?.is_empty() && syncs < 4 {
        HeldCaches::of(&b.operator).clear();
        let env = Counting::new(b.operator.clone());
        let sync = b.stack.sync(Download::MinimalRanges).perform(&env);
        let (synced, rounds) = env.rounds(Order::Together, sync).await;
        synced?;
        assert!(rounds.len() <= 1, "beside its question alone: {rounds:?}");
        syncs += 1;
    }
    assert_eq!(b.acted().await?, ["zz:1"]);
    assert!(syncs < 4, "in one of the next");
    b.taken().await?;
    b.sync(Download::MinimalRanges).await?;
    b.commit(text("doc/note", "doc:b", "after")?).await?;
    assert_eq!(b.acted().await?, Vec::<String>::new(), "it fires once");
    Ok(())
}

/// With the line gone, a save lands where an effect it wakes would write into
/// what is not held here. The effect waits, and fires once when it is.
async fn waits_to_write<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, mut b) = level(replicas, true).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    // Beside what the effect writes in the index by relation, and apart from
    // all that it reads.
    let mut beside = Changes::new();
    for id in 0..400 {
        for the in ["log/a", "log/seem", "log/seen-by", "log/z"] {
            let is = Value::String(format!("{id} {}", "y".repeat(200)));
            beside.associate(
                the.parse()?,
                format!("aa:{id}").parse()?,
                is,
                Cardinality::Many,
            );
        }
    }
    a.raw(beside).await?;
    a.sync(Download::MinimalRanges).await?;
    b.brings(Download::QueriedRanges).await?;
    HeldCaches::of(&b.operator).clear();
    b.offline().await?;
    for at in 0..2 {
        let note = text("doc/note", "doc:b", &format!("offline {at}"))?;
        let saved = b.save(true, note).await;
        assert!(saved.is_ok(), "{at}: {saved:?}");
    }
    b.reopen().await?;
    for at in 0..3 {
        b.sync(Download::MinimalRanges).await?;
        b.commit(text("doc/note", "doc:b", &format!("{at}"))?)
            .await?;
        a.sync(Download::MinimalRanges).await?;
    }
    assert_eq!(b.taken().await?, ["zz:1"]);
    b.commit(text("doc/note", "doc:b", "last")?).await?;
    assert_eq!(b.acted().await?, Vec::<String>::new(), "it fires once");
    Ok(())
}

/// What both effects of a random program did, taken away.
async fn taken<S: PeerSpace>(b: &Apart<S>) -> Result<Vec<String>> {
    let two = b.taken_of("log/two").await?.into_iter();
    let mut rows: Vec<_> = two.map(|of| format!("two {of}")).collect();
    rows.extend(b.taken().await?);
    Ok(rows)
}

/// What a random program does to `b`, whose pulls bring nothing, or bring all
/// of it at once.
///
/// Answers how often the effect fired for each document, those a trigger of
/// which was taken back, and how often each was written. What was taken back
/// before it could be read fires nothing, and where all of it is held it had
/// fired by then. What was written twice fires once for each that is read
/// apart (#1439).
async fn order<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    seed: u64,
    whole: bool,
) -> Result<(
    BTreeMap<String, usize>,
    (BTreeSet<String>, BTreeMap<String, usize>),
    String,
)> {
    let (a, mut b) = level(replicas, true).await?;
    for at in 0..5 {
        a.raw(text("doc/title", &format!("zz:t{at}"), "t")?).await?;
    }
    let pulls = |minimal: bool| match (whole, minimal) {
        (true, _) => Download::Everything,
        (_, true) => Download::MinimalRanges,
        _ => Download::QueriedRanges,
    };
    let mut choices = Choices(seed);
    let (mut fired, mut back, mut writes) = (BTreeMap::new(), BTreeSet::new(), BTreeMap::new());
    let mut count = |rows: Vec<String>| {
        for row in rows {
            *fired.entry(row).or_insert(0) += 1;
        }
    };
    let (mut steps, mut away) = (String::new(), false);
    let mut installed: Option<usize> = None;
    for at in 0..14 {
        let of = format!("zz:t{}", choices.below(5));
        let step = choices.below(11);
        steps.push_str(&format!(" {step}/{of}"));
        let takes = |of: &str| -> Result<Changes> {
            let mut taken = Changes::new();
            taken.dissociate(DONE.parse()?, of.parse()?, Value::String("a".into()));
            Ok(taken)
        };
        match step {
            0 | 1 => {
                a.raw(text(DONE, &of, "a")?).await?;
                *writes.entry(of).or_insert(0) += 1;
            }
            2 => {
                a.raw(takes(&of)?).await?;
                back.insert(of);
            }
            3 => a.raw(filler(1000 + 400 * at, &APART)?).await?,
            4 | 5 if !away => {
                a.pass().await?;
                b.brings(pulls(step == 4)).await?;
                HeldCaches::of(&b.operator).clear();
            }
            6 => {
                // The one kept whole is told that the line is back by the
                // same sync, and none is lost for it.
                away = !away;
                if away {
                    b.offline().await?;
                } else {
                    b.reopen().await?;
                    a.pass().await?;
                    b.sync(pulls(true)).await?;
                }
            }
            7 if !away => count(taken(&b).await?),
            // Another effect on the same comes in or goes, or is replaced by
            // one that reads more, some of the time through another handle.
            9 | 10 if !away => {
                let mut rule = Changes::new();
                let forms = [effect_on(DONE, "log/two")?, replacing()?];
                match (installed, choices.below(3)) {
                    (None, form) => {
                        forms[form % 2].clone().assert(&mut rule);
                        installed = Some(form % 2);
                    }
                    (Some(form), 0) => {
                        forms[form].clone().retract(&mut rule);
                        installed = None;
                    }
                    (Some(form), _) => {
                        forms[form].clone().retract(&mut rule);
                        forms[1 - form].clone().assert(&mut rule);
                        installed = Some(1 - form);
                    }
                }
                if step == 9 {
                    b.commit(rule).await?;
                } else {
                    let held = b.repository.branch("main").open();
                    let held = held.perform(&b.operator).await?;
                    let other = held.stack().perform(&b.operator).await?;
                    other.assert(rule).perform(&b.operator).await?;
                    b.stack.primary().refresh(&b.operator).await?;
                }
            }
            // Through another stack over the same store.
            8 => {
                let held = b
                    .repository
                    .branch("main")
                    .open()
                    .perform(&b.operator)
                    .await?;
                let other = held.stack().perform(&b.operator).await?;
                let note = text("doc/note", "doc:b", &format!("other {at}"))?;
                let saved = other.assert(note.clone()).perform(&b.operator).await;
                b.stack.primary().refresh(&b.operator).await?;
                // Where what the write replaces is not held, no commit lands.
                if let Err(error) = saved {
                    let raw = b.raw(note).await;
                    assert!(raw.is_err(), "{seed}, {whole}, {steps}: {error:?}");
                    steps.push('!');
                }
            }
            _ => {
                let note = text("doc/note", "doc:b", &format!("{at}"))?;
                // Where what the write replaces is not held, no commit lands.
                if let Err(error) = b.save(true, note.clone()).await {
                    let raw = b.raw(note).await;
                    assert!(raw.is_err(), "{seed}, {whole}, {steps}: {error:?}");
                    steps.push('!');
                }
            }
        }
    }
    if away {
        b.reopen().await?;
    }
    for at in 0..5 {
        a.pass().await?;
        b.sync(pulls(at > 0)).await?;
        b.commit(text("doc/note", "doc:b", &format!("end {at}"))?)
            .await?;
        count(taken(&b).await?);
    }
    Ok((fired, (back, writes), steps))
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
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.sync(Download::MinimalRanges).await?;
    b.brings(Download::MinimalRanges).await?;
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

/// Whatever the order in which a replica pulls, saves, loses the line and has it
/// back, an effect fires as often for a document as where every pull brings all
/// there is and the next save runs over it.
#[dialog_common::test]
async fn it_fires_as_where_every_pull_brings_all() -> Result<()> {
    let mut wrong = Vec::new();
    // As many more as a run by hand asks for.
    let seeds = env::var("DIALOG_ENTERED_SEEDS").ok();
    let seeds = seeds.and_then(|seeds| seeds.parse().ok()).unwrap_or(12);
    for at in 0..seeds {
        let mut told = Vec::new();
        for whole in [true, false] {
            let seed = Seed::new(2_315_100 + at * 2 + u64::from(whole));
            let _entropy = seed.entropy();
            let replicas = apart(&seed, volatile_peers(&seed, 2).await).await?;
            told.push(Box::pin(order(replicas, at, whole)).await?);
        }
        let ((least, _, _), (all, (back, writes), steps)) =
            (told.pop().unwrap(), told.pop().unwrap());
        let documents: BTreeSet<_> = all.keys().chain(least.keys()).collect();
        for told in documents {
            let of = told.trim_start_matches("two ");
            let count = |it: &BTreeMap<String, usize>| it.get(told).copied().unwrap_or(0);
            let (all, least) = (count(&all), count(&least));
            let writes = writes.get(of).copied().unwrap_or(0);
            let fits = match (back.contains(of), writes > 1) {
                (true, true) => least <= writes,
                (false, true) => least <= writes && (least > 0) == (all > 0),
                (true, false) => least <= all,
                (false, false) => least == all,
            };
            if !fits {
                wrong.push(format!("{at}: {told} fired {least}, not {all}:{steps}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

macro_rules! on_both {
    ($($scenario:ident($($with:expr),*) => $volatile:ident, $filesystem:ident;)+) => {$(
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let seed = Seed::new(2_315_001);
            let _entropy = seed.entropy();
            $scenario(apart(&seed, volatile_peers(&seed, 3).await).await? $(, $with)*).await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let seed = Seed::new(2_315_002);
            let _entropy = seed.entropy();
            let home = tempfile::tempdir()?;
            let peers = filesystem_peers(&seed, 3, home.path()).await?;
            $scenario(apart(&seed, peers).await? $(, $with)*).await
        }
    )+};
}

on_both! {
    installed_meanwhile(true, false) =>
        it_runs_an_effect_it_installs_once_over_what_is_owed_on_a_volatile_replica,
        it_runs_an_effect_it_installs_once_over_what_is_owed_on_a_filesystem_replica;
    installed_meanwhile(false, false) =>
        it_runs_an_effect_a_peer_installs_once_over_what_is_owed_on_a_volatile_replica,
        it_runs_an_effect_a_peer_installs_once_over_what_is_owed_on_a_filesystem_replica;
    installed_meanwhile(true, true) =>
        it_fires_once_on_what_a_rule_it_installs_deduces_of_what_is_owed_on_a_volatile_replica,
        it_fires_once_on_what_a_rule_it_installs_deduces_of_what_is_owed_on_a_filesystem_replica;
    installed_meanwhile(false, true) =>
        it_fires_once_on_what_a_rule_of_a_peer_deduces_of_what_is_owed_on_a_volatile_replica,
        it_fires_once_on_what_a_rule_of_a_peer_deduces_of_what_is_owed_on_a_filesystem_replica;
    fires_in_the_next_sync() =>
        it_fires_in_a_sync_that_finds_nothing_new_on_a_volatile_replica,
        it_fires_in_a_sync_that_finds_nothing_new_on_a_filesystem_replica;
    waits_to_write() =>
        it_saves_where_a_woken_effect_cannot_write_on_a_volatile_replica,
        it_saves_where_a_woken_effect_cannot_write_on_a_filesystem_replica;
    installs_with_the_line_gone() =>
        it_installs_no_rule_beside_what_is_owed_with_the_line_gone_on_a_volatile_replica,
        it_installs_no_rule_beside_what_is_owed_with_the_line_gone_on_a_filesystem_replica;
    joined(Download::MinimalRanges) =>
        it_saves_having_only_joined_on_a_volatile_replica,
        it_saves_having_only_joined_on_a_filesystem_replica;
    joined(Download::QueriedRanges) =>
        it_saves_having_only_joined_and_brought_what_it_uses_on_a_volatile_replica,
        it_saves_having_only_joined_and_brought_what_it_uses_on_a_filesystem_replica;
    runs_in_a_sync() =>
        it_fires_in_a_sync_that_brings_little_on_a_volatile_replica,
        it_fires_in_a_sync_that_brings_little_on_a_filesystem_replica;
    stopped() =>
        it_fires_once_beside_a_save_that_ended_on_a_volatile_replica,
        it_fires_once_beside_a_save_that_ended_on_a_filesystem_replica;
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
    looks_up_together() =>
        it_looks_up_what_a_pull_brought_together_on_a_volatile_replica,
        it_looks_up_what_a_pull_brought_together_on_a_filesystem_replica;
    waits_for_none(Download::MinimalRanges) =>
        it_waits_for_no_pulled_fact_on_a_volatile_replica,
        it_waits_for_no_pulled_fact_on_a_filesystem_replica;
}
