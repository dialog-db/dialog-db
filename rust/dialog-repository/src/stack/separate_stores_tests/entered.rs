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
        Ok(())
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
        let acted = self.acted().await?;
        let mut taken = Changes::new();
        for of in &acted {
            let is = Value::String("a".into());
            taken.dissociate(SEEN.parse()?, of.parse()?, is);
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

/// An effect installed while what a pull brought is not held yet runs over it
/// too once it comes: for this replica those facts arrive after the effect.
async fn installed_meanwhile<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = level(replicas, false).await?;
    a.raw(text(DONE, "zz:1", "a")?).await?;
    a.raw(filler(1000, &APART)?).await?;
    a.pass().await?;
    b.brings(Download::MinimalRanges).await?;
    HeldCaches::of(&b.operator).clear();
    // What is owed is what some rule reads, so another effect reads it first.
    let mut other = Changes::new();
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
        "when": [reads(DONE)],
        "unless": [reads("log/other")]
    }))?;
    rule.assert(&mut other);
    b.commit(other).await?;
    b.commit(text("doc/note", "doc:b", "between")?).await?;
    let mut changes = Changes::new();
    effect()?.assert(&mut changes);
    b.commit(changes).await?;
    let mut fired = Vec::new();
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
    for at in 0..14 {
        let of = format!("zz:t{}", choices.below(5));
        let step = choices.below(9);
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
            7 if !away => count(b.taken().await?),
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
        count(b.taken().await?);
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
        for of in documents {
            let count = |it: &BTreeMap<String, usize>| it.get(of).copied().unwrap_or(0);
            let (all, least) = (count(&all), count(&least));
            let writes = writes.get(of).copied().unwrap_or(0);
            let fits = match (back.contains(of), writes > 1) {
                (true, true) => least <= writes,
                (false, true) => least <= writes && (least > 0) == (all > 0),
                (true, false) => least <= all,
                (false, false) => least == all,
            };
            if !fits {
                wrong.push(format!("{at}: {of} fired {least}, not {all}:{steps}"));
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
    installed_meanwhile() =>
        it_runs_an_effect_installed_before_what_came_was_held_on_a_volatile_replica,
        it_runs_an_effect_installed_before_what_came_was_held_on_a_filesystem_replica;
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
