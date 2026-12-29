//! A subscription follows the rules of every durable layer of its stack,
//! also of one it reads no fact in: a rule derives what it concludes from
//! whichever layer holds it. Polled as a rule arrives in another layer and
//! leaves it, it holds what a fresh read answers then (#1636). A write of
//! facts into that layer evaluates nothing again. Run on the volatile and
//! the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::pin::pin;

use anyhow::Result;
use dialog_common::time::{Duration, sleep};
use dialog_corpus::{
    Cardinality, Change, Changes, Composite, Entity, MAX_DEPTH, Relation, Statement as _,
    Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::unmade::ValueLimit;
use dialog_query::{AttributeQuery, DeductiveRule, Premise, Proposition, Term};
use futures_util::future::{Either, select};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, arrive, test_repo};
use crate::placement::{
    branch_revision_attr, branch_rules_attr, branch_tree_attr, revision_entity, tree_value,
};
use crate::repository::caches::HeldCaches;
use crate::{Entry, LayerDeclaration, LayerType, Revision, TreeReference};

type Site<S> = (Peer<S, Session>, Peer<S>);

/// `doc/r` read in `layer`, or in every layer.
fn derived(layer: Option<&Entity>) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from("doc/r".parse::<Relation>()?)),
        Term::<Entity>::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::One),
    );
    let query = match layer {
        Some(layer) => query.with_layer(Term::Constant(Value::Entity(layer.clone()))),
        None => query,
    };
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["of", "is"],
    )?)
}

/// `doc/r` of `memory:notes` deduced from `doc/base` there. Which layer a rule
/// concludes in is what its head says, wherever the rule is stored, and its
/// premise names the layer too: one that named none would read the facts of
/// every layer, and so of the one the rule arrives in.
fn rule() -> Result<DeductiveRule> {
    rule_over("doc/base")
}

/// That rule, deducing from `base`.
fn rule_over(base: &str) -> Result<DeductiveRule> {
    let concept = |the: &str| {
        let field = json!({ "the": the, "as": "boolean:", "in": "memory:notes" });
        json!({ "with": { "v": field } })
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": concept("doc/r"),
        "when": [{
            "assert": concept(base),
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn fact(the: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        the.parse()?,
        "doc:1".parse()?,
        Value::Boolean(true),
        Cardinality::One,
    );
    Ok(changes)
}

/// The retraction of everything `changes` asserts.
fn withdrawn(changes: &Changes) -> Changes {
    let mut withdrawn = Changes::new();
    for (of, the, change) in changes.iter() {
        if let Change::Assert(is, _) = change {
            withdrawn.dissociate(the.clone(), of.clone(), is.clone());
        }
    }
    withdrawn
}

/// `layer`'s pointer moved from one revision to another, as a peer moves it.
fn moved(layer: &Entity, from: Option<&Revision>, to: &Revision) -> Changes {
    let mut pointer = Changes::new();
    if let Some(from) = from {
        pointer.dissociate(branch_revision_attr(), layer.clone(), revision_entity(from));
        pointer.dissociate(branch_tree_attr(), layer.clone(), tree_value(&from.tree));
    }
    for (the, is) in [
        (branch_revision_attr(), revision_entity(to)),
        (branch_tree_attr(), tree_value(&to.tree)),
    ] {
        pointer.associate(the, layer.clone(), is, Cardinality::One);
    }
    pointer
}

/// `pointer` with the note that `revision` changed a rule of `layer`, in
/// place of `before`.
fn with_note(
    mut pointer: Changes,
    layer: &Entity,
    before: Option<&Revision>,
    revision: &Revision,
) -> Changes {
    if let Some(before) = before {
        let is = revision_entity(before);
        pointer.dissociate(branch_rules_attr(), layer.clone(), is);
    }
    let is = revision_entity(revision);
    pointer.associate(branch_rules_attr(), layer.clone(), is, Cardinality::One);
    pointer
}

/// When the layer the rule arrives in is declared.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Declared {
    /// Before the subscription is polled first.
    Before,
    /// After, and polled while it stands empty.
    Polled,
    /// After, and polled once it holds the rule.
    Late,
}

async fn follows<S: PeerSpace>(
    (env, peer): &Site<S>,
    declared: Declared,
    named: bool,
) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    let mut trees = Vec::new();
    for changes in [
        fact("doc/base")?,
        rules.clone(),
        fact("doc/other")?,
        withdrawn(&rules),
        fact("doc/more")?,
    ] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }

    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    let declare = async |layer: &Entity| -> Result<()> {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        branch
            .transaction()
            .assert(declaration)
            .commit()
            .publish()
            .perform(env)
            .await?;
        Ok(())
    };
    declare(&notes).await?;
    if declared == Declared::Before {
        declare(&other).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let query = || derived(named.then_some(&notes));
    let mut subscription = stack.subscription(query()?);
    subscription.poll(env).await?;
    assert!(subscription.results().is_empty());
    if declared != Declared::Before {
        declare(&other).await?;
    }
    if declared == Declared::Polled {
        subscription.poll(env).await?;
    }

    let (mut from, mut note) = (None, None);
    for (to, rows, evaluated, when) in [
        (&trees[1], 1, true, "the rule arrived"),
        (&trees[2], 1, false, "a fact arrived beside it"),
        (&trees[3], 0, true, "the rule left"),
        (&trees[4], 0, false, "a fact arrived after it"),
    ] {
        let at = format!("{declared:?}, named {named}, {when}");
        let mut pointer = moved(&other, from, to);
        // As the replica that writes the rule, or takes it back, notes it.
        if evaluated {
            pointer = with_note(pointer, &other, note, to);
            note = Some(to);
        }
        arrive(&branch, env, pointer).await?;
        branch.refresh(env).await?;
        let before = subscription.recomputes();
        subscription.poll(env).await?;
        let read: Vec<PremiseRow> = stack
            .query()
            .select(query()?)
            .perform(env)
            .try_vec()
            .await?;
        assert_eq!(read.len(), rows, "{at}: read");
        assert_eq!(subscription.results().len(), rows, "{at}: held");
        // A read naming no layer reads the facts of this one too.
        if named {
            assert_eq!(subscription.recomputes() > before, evaluated, "{at}");
        }
        from = Some(to);
    }
    Ok(())
}

async fn every<S: PeerSpace>(site: &Site<S>) -> Result<()> {
    for declared in [Declared::Before, Declared::Polled, Declared::Late] {
        for named in [true, false] {
            follows(site, declared, named).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_the_rules_of_a_layer_it_reads_no_fact_in() -> Result<()> {
    every(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_the_rules_of_a_layer_it_reads_no_fact_in_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    every(&filesystem_session_with_peer(root.path()).await?).await
}

/// A rule that leaves a row out, for a value past a limit, is reported while
/// its layer holds it: where it arrives in a layer the query reads no fact
/// in, where a fact arrives beside it, where it leaves, and where it comes
/// back, a poll and a fresh read answer the same rows and say the same.
#[dialog_common::test]
async fn it_says_what_a_rule_of_another_layer_leaves_out_while_it_is_there() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let repo = test_repo(env, peer).await;
    let concept = |the: &str| json!({ "with": { "v": { "the": the, "in": "memory:notes" } } });
    let var = |name: &str| json!({ "?": { "name": name } });
    let lists: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": concept("doc/r"),
        "when": [
            {
                "assert": concept("doc/base"),
                "where": { "this": var("this"), "v": var("n") }
            },
            {
                "assert": "==",
                "where": { "this": var("v"), "is": { "match": { "list": [var("n")] } } }
            }
        ]
    }))?;
    let lists = lists.compile()?;
    let left = Entry::RowsLeftOut {
        rule: Some(lists.this()),
        limit: ValueLimit::Depth,
    };
    let mut rules = Changes::new();
    lists.assert(&mut rules);
    let mut deep = Value::String("core".into());
    for _ in 0..MAX_DEPTH {
        deep = Value::Composite(Composite::list([deep])?);
    }
    let mut base = fact("doc/base")?;
    base.associate(
        "doc/base".parse()?,
        "doc:2".parse()?,
        deep,
        Cardinality::One,
    );

    let donor = repo.branch("donor").open().perform(env).await?;
    let mut trees = Vec::new();
    for changes in [
        base,
        rules.clone(),
        fact("doc/other")?,
        withdrawn(&rules),
        fact("doc/more")?,
        rules,
    ] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut subscription = stack.subscription(derived(Some(&notes))?);
    subscription.poll(env).await?;
    assert_eq!(subscription.report().entries(), []);

    let (mut from, mut note) = (None, None);
    for (to, held, changed, when) in [
        (&trees[1], true, true, "the rule arrived"),
        (&trees[2], true, false, "a fact arrived beside it"),
        (&trees[3], false, true, "the rule left"),
        (&trees[4], false, false, "a fact arrived after it"),
        (&trees[5], true, true, "the rule came back"),
    ] {
        let mut pointer = moved(&other, from, to);
        if changed {
            pointer = with_note(pointer, &other, note, to);
            note = Some(to);
        }
        arrive(&branch, env, pointer).await?;
        branch.refresh(env).await?;
        let mut fresh = stack.subscription(derived(Some(&notes))?);
        fresh.poll(env).await?;
        let said: Vec<Entry> = held.then(|| left.clone()).into_iter().collect();
        assert_eq!(fresh.report().entries(), said, "{when}: afresh");
        assert_eq!(fresh.results().len(), usize::from(held), "{when}: afresh");
        for poll in ["first", "second"] {
            subscription.poll(env).await?;
            assert_eq!(subscription.report().entries(), said, "{when}, {poll}");
            assert_eq!(subscription.results(), fresh.results(), "{when}, {poll}");
        }
        from = Some(to);
    }
    Ok(())
}

/// Whichever block of the layer's trees does not read as the rule arrives,
/// the poll fails or answers what a clean one does, and one that failed
/// answers so once the store reads again: it does not take the rule for
/// one it has seen.
#[dialog_common::test]
async fn it_meets_the_rule_again_after_a_poll_that_failed() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut trees = Vec::new();
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    // Enough that the rules and what they read lie in blocks of their own.
    let mut base = fact("doc/base")?;
    for index in 0..600 {
        base.associate(
            "doc/filler".parse()?,
            format!("doc:{index}").parse()?,
            Value::String(format!("{index} {}", "x".repeat(300))),
            Cardinality::One,
        );
    }
    for changes in [base, rules] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    arrive(&branch, env, moved(&other, None, &trees[0])).await?;
    branch.refresh(env).await?;

    // Each has a stack of its own, so none reads what another has.
    let mut subscriptions = Vec::new();
    for _ in 0..40 {
        let stack = branch.stack().perform(env).await?;
        let mut subscription = stack.subscription(derived(Some(&notes))?);
        subscription.poll(env).await?;
        subscriptions.push(subscription);
    }
    let pointer = moved(&other, Some(&trees[0]), &trees[1]);
    arrive(&branch, env, with_note(pointer, &other, None, &trees[1])).await?;
    branch.refresh(env).await?;

    let cold = || HeldCaches::of(env).release(branch.of());
    cold();
    let recording = Failing::new(env.clone());
    let mut clean = subscriptions.pop().expect("one subscription");
    clean.poll(&recording).await?;
    assert_eq!(clean.results().len(), 1);
    let nodes = recording.asked();
    assert!(!nodes.is_empty() && nodes.len() <= subscriptions.len());
    let mut evaluating = 0;
    for (node, mut subscription) in nodes.into_iter().zip(subscriptions) {
        cold();
        let failing = Failing::new(env.clone());
        failing.fail(node);
        if let Err(error) = subscription.poll(&failing).await {
            // One of the evaluation itself, after the rules were compared.
            let reading = ["layer resolution", "layer pointer", "subscription diff"];
            let error = error.to_string();
            evaluating += usize::from(!reading.iter().any(|read| error.contains(read)));
            failing.heal();
            subscription.poll(&failing).await?;
        }
        assert_eq!(subscription.results(), clean.results());
    }
    assert!(evaluating > 0, "some block fails the evaluation alone");
    Ok(())
}

/// What a peer's commit that moved a layer to a rule, or away from one, says
/// of the layer's rules beside the pointer.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Note {
    /// Nothing, as if no rule had changed.
    Absent,
    /// What it said before the rule changed.
    Unmoved,
    /// Another revision than the one that changed the rule.
    Other,
    /// Something that is no revision.
    Unreadable,
}

/// A peer moves a layer to a tree that holds a rule, and then to one that
/// does not, with `note` beside it. The poll after says at most what was so
/// before, and once the subscription looked into what it believed it holds
/// what a fresh read answers.
async fn misled<S: PeerSpace>((env, peer): &Site<S>, note: Note) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    let mut trees = Vec::new();
    for changes in [fact("doc/base")?, rules.clone(), withdrawn(&rules)] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    let mut pointer = moved(&other, None, &trees[0]);
    if note == Note::Unmoved {
        pointer = with_note(pointer, &other, None, &trees[0]);
    }
    arrive(&branch, env, pointer).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut subscription = stack.subscription(derived(Some(&notes))?);
    subscription.poll(env).await?;
    assert!(subscription.results().is_empty());

    for (from, to, rows) in [(0, 1, 1), (1, 2, 0)] {
        let at = format!("{note:?}, {rows} rows");
        let mut pointer = moved(&other, Some(&trees[from]), &trees[to]);
        match note {
            Note::Absent | Note::Unmoved => {}
            // Each time another, and never the one that changed the rule.
            Note::Other => pointer = with_note(pointer, &other, None, &trees[from]),
            Note::Unreadable => {
                let is = Value::String("no revision".into());
                pointer.associate(branch_rules_attr(), other.clone(), is, Cardinality::One);
            }
        }
        arrive(&branch, env, pointer).await?;
        branch.refresh(env).await?;
        let held = subscription.results().len();
        subscription.poll(env).await?;
        let believed = matches!(note, Note::Absent | Note::Unmoved);
        assert_eq!(
            subscription.results().len(),
            if believed { held } else { rows },
            "{at}: polled"
        );
        assert_eq!(subscription.check(env).await?, believed, "{at}: checked");
        subscription.poll(env).await?;
        assert_eq!(subscription.results().len(), rows, "{at}: polled again");
        assert!(!subscription.check(env).await?, "{at}: checked again");
        let asked = stack.query();
        let read = asked.select(derived(Some(&notes))?).perform(env);
        let read: Vec<PremiseRow> = read.try_vec().await?;
        assert_eq!(read, subscription.results(), "{at}: read afresh");
    }
    Ok(())
}

async fn every_note<S: PeerSpace>(site: &Site<S>) -> Result<()> {
    for note in [Note::Absent, Note::Unmoved, Note::Other, Note::Unreadable] {
        misled(site, note).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_finds_the_rule_a_wrong_note_hides() -> Result<()> {
    every_note(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_the_rule_a_wrong_note_hides_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    every_note(&filesystem_session_with_peer(root.path()).await?).await
}

/// A stack that settles looks into what its polls believed by itself. A
/// writer that writes no notes moves a layer to a fact, and then to a rule:
/// where the layer has no note (or, `noted`, the older one, of a revision the
/// pointer has moved past) the poll cannot tell, and the look schedules one
/// that delivers the rule's rows. It does too where the rule arrives while
/// the look into the fact may still be under way (not `paused`).
async fn settles<S: PeerSpace>((env, peer): &Site<S>, noted: bool, paused: bool) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    let mut trees = Vec::new();
    for changes in [fact("doc/base")?, fact("doc/other")?, rules] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    let mut pointer = moved(&other, None, &trees[0]);
    if noted {
        pointer = with_note(pointer, &other, None, &trees[0]);
    }
    arrive(&branch, env, pointer).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut live = stack.subscribe(derived(Some(&notes))?);
    stack.settle(env).await?;
    live.poll();

    // As a host that sleeps until a poll is due.
    let looked = async || -> bool {
        let due = pin!(stack.poll_due());
        let late = pin!(sleep(Duration::from_secs(1)));
        matches!(select(due, late).await, Either::Left(_))
    };
    arrive(&branch, env, moved(&other, Some(&trees[0]), &trees[1])).await?;
    branch.refresh(env).await?;
    stack.schedule_poll();
    assert_eq!(stack.settle(env).await?, 0, "a fact it does not read");
    if paused {
        assert!(!looked().await, "there was nothing to find");
    }

    arrive(&branch, env, moved(&other, Some(&trees[1]), &trees[2])).await?;
    branch.refresh(env).await?;
    stack.schedule_poll();
    assert_eq!(stack.settle(env).await?, 0, "no note speaks of the rule");
    assert!(looked().await, "the look found it");
    assert_eq!(stack.settle(env).await?, 1);
    let rows: usize = live.poll().iter().map(|delta| delta.asserted.len()).sum();
    assert_eq!(rows, 1);
    Ok(())
}

async fn every_settle<S: PeerSpace>(site: &Site<S>) -> Result<()> {
    for noted in [false, true] {
        for paused in [true, false] {
            settles(site, noted, paused).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_settles_a_rule_a_writer_without_notes_left() -> Result<()> {
    every_settle(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_settles_a_rule_a_writer_without_notes_left_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    every_settle(&filesystem_session_with_peer(root.path()).await?).await
}

/// A peer points a layer the query reads no fact in at a tree nobody holds,
/// with a note beside it (`noted`) or without. The rows stand, and further
/// commits evaluate nothing for that layer while it stays so. A rule that
/// arrives in it with a tree that reads is followed.
async fn unread<S: PeerSpace>((env, peer): &Site<S>, noted: bool) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let mut trees = Vec::new();
    let mut held = fact("doc/base")?;
    rule()?.assert(&mut held);
    held.associate(
        "doc/second".parse()?,
        "doc:2".parse()?,
        Value::Boolean(true),
        Cardinality::One,
    );
    let mut second = Changes::new();
    rule_over("doc/second")?.assert(&mut second);
    for (name, changes) in [
        ("first", held),
        ("facts", fact("doc/other")?),
        ("second", second),
    ] {
        let donor = repo.branch(name).open().perform(env).await?;
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    arrive(&branch, env, moved(&other, None, &trees[1])).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut subscription = stack.subscription(derived(Some(&notes))?);
    subscription.poll(env).await?;
    assert_eq!(subscription.results().len(), 1);

    let mut nowhere = trees[1].clone();
    nowhere.tree = TreeReference::from([7u8; 32]);
    let mut pointer = moved(&other, Some(&trees[1]), &nowhere);
    if noted {
        pointer = with_note(pointer, &other, None, &trees[0]);
    }
    arrive(&branch, env, pointer).await?;
    branch.refresh(env).await?;
    let before = subscription.recomputes();
    subscription.poll(env).await?;
    assert_eq!(subscription.results().len(), 1, "noted {noted}: it stands");
    assert!(!subscription.check(env).await?, "noted {noted}: no rule");
    let once = subscription.recomputes();
    assert!(once <= before + 1, "noted {noted}: evaluated once at most");
    for the in ["zz/one", "zz/two"] {
        arrive(&branch, env, fact(the)?).await?;
        branch.refresh(env).await?;
        subscription.poll(env).await?;
        assert!(!subscription.check(env).await?, "noted {noted}, {the}");
        assert_eq!(subscription.results().len(), 1, "noted {noted}, {the}");
        assert_eq!(subscription.recomputes(), once, "noted {noted}, {the}");
    }

    let mut pointer = moved(&other, Some(&nowhere), &trees[2]);
    if noted {
        pointer = with_note(pointer, &other, Some(&trees[0]), &trees[2]);
    }
    arrive(&branch, env, pointer).await?;
    branch.refresh(env).await?;
    subscription.poll(env).await?;
    if !noted {
        subscription.check(env).await?;
        subscription.poll(env).await?;
    }
    let asked = stack.query();
    let read = asked.select(derived(Some(&notes))?).perform(env);
    let read: Vec<PremiseRow> = read.try_vec().await?;
    assert_eq!(read.len(), 2, "noted {noted}: read afresh");
    assert_eq!(subscription.results().len(), 2, "noted {noted}: followed");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_its_rows_while_a_layer_does_not_read() -> Result<()> {
    let site = test_session_with_peer().await;
    for noted in [true, false] {
        unread(&site, noted).await?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_its_rows_while_a_layer_does_not_read_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let site = filesystem_session_with_peer(root.path()).await?;
    for noted in [true, false] {
        unread(&site, noted).await?;
    }
    Ok(())
}

/// A peer moves a layer to a tree that holds a rule, and then to one that does
/// not, and names the revision the layer stood at each time, so nothing beside
/// the pointer says that anything moved. A poll holds what it held, the look
/// finds it, and the poll after holds what a fresh read answers.
async fn one_name<S: PeerSpace>((env, peer): &Site<S>) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    let mut trees = Vec::new();
    for changes in [fact("doc/base")?, rules.clone(), withdrawn(&rules)] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let name = trees[0].clone();
    let named = |tree: &Revision| Revision {
        tree: tree.tree.clone(),
        ..name.clone()
    };
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let branch = repo.branch("main").open().perform(env).await?;
    for layer in [&notes, &other] {
        let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let declared = branch.transaction().assert(declaration);
        declared.commit().publish().perform(env).await?;
    }
    arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
    arrive(&branch, env, moved(&other, None, &trees[0])).await?;
    branch.refresh(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut subscription = stack.subscription(derived(Some(&notes))?);
    subscription.poll(env).await?;
    assert!(subscription.results().is_empty());

    for (from, to, rows) in [(0, 1, 1), (1, 2, 0)] {
        let at = format!("{rows} rows");
        let pointer = moved(&other, Some(&named(&trees[from])), &named(&trees[to]));
        arrive(&branch, env, pointer).await?;
        branch.refresh(env).await?;
        let held = subscription.results().len();
        subscription.poll(env).await?;
        assert_eq!(subscription.results().len(), held, "{at}: polled");
        assert!(subscription.check(env).await?, "{at}: found");
        subscription.poll(env).await?;
        assert_eq!(subscription.results().len(), rows, "{at}: polled again");
        assert!(!subscription.check(env).await?, "{at}: looked again");
        let asked = stack.query();
        let read = asked.select(derived(Some(&notes))?).perform(env);
        let read: Vec<PremiseRow> = read.try_vec().await?;
        assert_eq!(read, subscription.results(), "{at}: read afresh");

        // A fact of the primary alone: the look finds all where it was.
        let evaluated = subscription.recomputes();
        arrive(&branch, env, fact(&format!("doc/beside{to}"))?).await?;
        branch.refresh(env).await?;
        subscription.poll(env).await?;
        assert!(!subscription.check(env).await?, "{at}: a fact beside it");
        subscription.poll(env).await?;
        assert_eq!(subscription.recomputes(), evaluated, "{at}: a fact");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_finds_the_rule_of_a_layer_moved_under_one_name() -> Result<()> {
    one_name(&test_session_with_peer().await).await
}

/// [`it_finds_the_rule_of_a_layer_moved_under_one_name`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; in the
/// browser the volatile run pins the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_the_rule_of_a_layer_moved_under_one_name_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    one_name(&filesystem_session_with_peer(root.path()).await?).await
}

/// What a peer writes into a layer's pointer so that the layer stands at
/// another tree while the name of its revision stays, but for putting that
/// tree in place of the first ([`one_name`]).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Renamed {
    /// Another tree beside it, by a later commit that says the revision
    /// again. Which of the two the layer then stands at says the order of
    /// their names, so of two trees put beside each other in turn at least
    /// one moves the layer.
    Beside,
    /// No tree: the layer then stands nowhere, and holds no rule.
    Dropped,
}

/// A peer points a layer the query reads no fact in at another tree, or at
/// none, under the revision it named before, and says nothing of its rules.
/// The poll after says what was so before, and once the subscription looked
/// it holds what a fresh read answers.
async fn renamed<S: PeerSpace>((env, peer): &Site<S>, how: Renamed) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let donor = repo.branch("donor").open().perform(env).await?;
    let mut rules = Changes::new();
    rule()?.assert(&mut rules);
    let mut trees = Vec::new();
    for changes in [fact("doc/base")?, rules] {
        arrive(&donor, env, changes).await?;
        donor.refresh(env).await?;
        trees.push(donor.revision().expect("a revision"));
    }
    let notes: Entity = "memory:notes".parse()?;
    let other: Entity = "memory:other".parse()?;
    let mut found = 0;
    // The layer holds the rule before, and then it does not; and the other way
    // around.
    for held in [true, false] {
        if how == Renamed::Dropped && !held {
            continue;
        }
        let label = format!("{how:?}, the rule held {held}");
        let branch = repo.branch(format!("main-{held}"));
        let branch = branch.open().perform(env).await?;
        for layer in [&notes, &other] {
            let declaration = LayerDeclaration::new(layer.clone(), LayerType::Branch);
            let declared = branch.transaction().assert(declaration);
            declared.commit().publish().perform(env).await?;
        }
        arrive(&branch, env, moved(&notes, None, &trees[0])).await?;
        let (first, second) = (&trees[usize::from(held)], &trees[usize::from(!held)]);
        let before = usize::from(held);
        arrive(&branch, env, moved(&other, None, first)).await?;
        branch.refresh(env).await?;
        let stack = branch.stack().perform(env).await?;
        let mut subscription = stack.subscription(derived(Some(&notes))?);
        subscription.poll(env).await?;
        assert_eq!(subscription.results().len(), before, "{label}: first");

        let mut same = first.clone();
        same.tree = second.tree.clone();
        let mut pointer = Changes::new();
        match how {
            Renamed::Beside => pointer = moved(&other, None, &same),
            Renamed::Dropped => {
                let tree = tree_value(&first.tree);
                pointer.dissociate(branch_tree_attr(), other.clone(), tree);
            }
        }
        arrive(&branch, env, pointer).await?;
        branch.refresh(env).await?;
        subscription.poll(env).await?;
        assert_eq!(subscription.results().len(), before, "{label}: polled");
        let asked = stack.query();
        let read = asked.select(derived(Some(&notes))?).perform(env);
        let read: Vec<PremiseRow> = read.try_vec().await?;
        let moved = read.len() != before;
        assert_eq!(subscription.check(env).await?, moved, "{label}: checked");
        found += usize::from(moved);
        subscription.poll(env).await?;
        assert_eq!(read, subscription.results(), "{label}: read afresh");

        // Nothing more is found where nothing more moved, and a write elsewhere
        // evaluates nothing.
        let evaluated = subscription.recomputes();
        arrive(&branch, env, fact("zz/one")?).await?;
        branch.refresh(env).await?;
        subscription.poll(env).await?;
        assert!(!subscription.check(env).await?, "{label}: checked again");
        assert_eq!(subscription.recomputes(), evaluated, "{label}: stands");
    }
    assert!(found > 0, "{how:?}: it moved the layer");
    Ok(())
}

async fn every_renamed<S: PeerSpace>(site: &Site<S>) -> Result<()> {
    for how in [Renamed::Beside, Renamed::Dropped] {
        renamed(site, how).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_finds_a_layer_whose_tree_moved_beside_its_revision() -> Result<()> {
    every_renamed(&test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_a_layer_whose_tree_moved_beside_its_revision_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    every_renamed(&filesystem_session_with_peer(root.path()).await?).await
}
