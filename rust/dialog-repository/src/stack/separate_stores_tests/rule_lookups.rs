//! What a commit does with a durable layer whose tree does not read where
//! the commit looks rules up: a tree a peer wrote and this replica took.
//! The commit is one into the primary, which the layer must not hold up:
//! it lands without the layer, and the layer is reported. Only a failure of
//! this replica's own storage fails it.
//!
//! A commit looks up the relations it touches and no other, a round of its
//! induction at a time, so the block that does not read is met at the
//! commit's own writes, in a round after them, or not at all.

use dialog_corpus::{Fact, Instruction, Selector};
use dialog_query::rule::statement::on_entity;
use futures_util::TryStreamExt as _;

use super::*;
use crate::Select;
use crate::rules::{on_attr, reads_attr};

/// Look the rules watching or reading `relation` up in `layer` of `stack`
/// through `env`, as the dispatch of a commit touching it does.
async fn look_rules_up<S: PeerSpace>(
    stack: &Stack,
    layer: &Entity,
    relation: &str,
    env: &Failing<Peer<S, Session>>,
) -> Result<()> {
    let key = on_entity(&relation.parse()?).context("a relation has a key")?;
    let durables = stack.durables();
    let lines = durables.lines(&durables.pinned());
    let line = lines
        .iter()
        .find(|line| line.layer == *layer)
        .context("a layer of the stack")?;
    for index in [on_attr(), reads_attr()] {
        let filed = Selector::new().the(index).is(Value::Entity(key.clone()));
        Select::from_view(line.view_at(line.revision.as_ref()), filed)
            .perform(env)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    }
    Ok(())
}

/// A second durable layer, beside [`notes`].
fn more() -> Entity {
    "memory:more".parse().unwrap()
}

/// How many rules a layer holds here: enough that the relations below are
/// looked up in blocks apart from each other.
const HELD: usize = 1200;

/// [`HELD`] deductive rules in `layer`, each reading a relation of its own.
fn held_rules(layer: &Entity) -> Result<Changes> {
    let mut changes = Changes::new();
    for index in 0..HELD {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "label": {
                "the": format!("held/label{index}"), "as": "text:"
            } } },
            "when": [{
                "assert": { "with": { "title": {
                    "the": format!("held/title{index}"), "as": "text:"
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "label" } }
                }
            }]
        }))?;
        descriptor.compile()?.at(layer.clone()).assert(&mut changes);
    }
    Ok(changes)
}

/// The session layer the rules here write into.
const TAB: &str = "session:tab";

/// The relation the command that starts a cascade writes, into the primary.
const PING: &str = "cmd.ping/target";

/// The relation [`tagged`] writes, into the primary, which no rule reads.
const OTHER: &str = "doc/tag";

/// `to` of an entity, in the layer `into`, is what `from` of it is. `from`
/// is read where it was written and nowhere else: a rule that reads a layer
/// that does not read is refused, wherever its triggers are.
fn step(from: &str, to: &str, into: &str) -> Result<InductiveRule> {
    let it = serde_json::json!({ "?": { "name": "it" } });
    let written_in = if from == PING { "memory:" } else { TAB };
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "it": {
            "the": to, "as": "Entity", "cardinality": "many", "in": into
        } } },
        "when": [{
            "assert": { "with": { "it": { "the": from, "as": "Entity", "in": written_in } } },
            "where": { "this": { "?": { "name": "this" } }, "it": it }
        }]
    }))?)
}

/// The blocks under the root of the tree `layer` stands at that looking
/// `relation` up in it reads.
async fn looked_up_in<S: PeerSpace>(
    replica: &Apart<S>,
    layer: &Entity,
    relation: &str,
) -> Result<BTreeSet<Blake3Hash>> {
    let env = Failing::new(replica.operator.clone());
    let tree = replica.stack.pointed(layer).context("a tree")?.tree;
    let root = Blake3Hash::from(*tree.hash());
    let of_layer = reachable_blocks(
        &replica.operator,
        replica.stack.primary().of(),
        once(root.clone()),
    )
    .await?;
    look_rules_up(&replica.stack, layer, relation, &env).await?;
    Ok(env
        .asked()
        .into_iter()
        .filter(|block| *block != root && of_layer.contains(block))
        .collect())
}

/// The blocks under the root of the tree `layer` stands at that reading its
/// whole trigger index reads, as a sync does.
async fn read_whole_in<S: PeerSpace>(
    replica: &Apart<S>,
    layer: &Entity,
) -> Result<BTreeSet<Blake3Hash>> {
    let env = Failing::new(replica.operator.clone());
    let revision = replica.stack.pointed(layer).context("a tree")?;
    let root = Blake3Hash::from(*revision.tree.hash());
    let durables = replica.stack.durables();
    let lines = durables.lines(&durables.pinned());
    let line = lines
        .iter()
        .find(|line| line.layer == *layer)
        .context("a layer of the stack")?;
    for index in [on_attr(), reads_attr()] {
        Select::from_view(line.view_at(Some(&revision)), Selector::new().the(index))
            .perform(&env)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    }
    let mut read = BTreeSet::from_iter(env.asked());
    read.remove(&root);
    Ok(read)
}

/// Two replicas, `a` with the rules of `b`'s layers: `a` writes a note,
/// and `b` writes a note and [`HELD`] rules into each of `layers`, which
/// `a` takes whole.
async fn holding<S: PeerSpace>(replicas: Vec<Apart<S>>, layers: &[Entity]) -> Result<Apart<S>> {
    Ok(both_holding(replicas, layers).await?.0)
}

/// [`holding`], with `b` beside `a`.
async fn both_holding<S: PeerSpace>(
    replicas: Vec<Apart<S>>,
    layers: &[Entity],
) -> Result<(Apart<S>, Apart<S>)> {
    let (mut a, mut b) = pair(replicas);
    a.write("a1").await?;
    let mut declared = Changes::new();
    for layer in layers.iter().filter(|layer| **layer != notes()) {
        LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut declared);
    }
    a.commit(declared).await?;
    a.sync(Download::QueriedRanges).await?;
    b.sync(Download::QueriedRanges).await?;
    b.reopen().await?;
    for layer in layers {
        b.commit(held_rules(layer)?).await?;
    }
    b.write("b1").await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::Everything).await?;
    a.reopen().await?;
    assert_eq!(a.read().await?, ids(&["a1", "b1"]));
    Ok((a, b))
}

/// The relations a cascade steps through, from the ping that starts it,
/// each looked up (as [`OTHER`] is not) in blocks of `layers` none before it is looked up in,
/// and with each the block to fault of the layer it is paired with.
async fn cascade<S: PeerSpace>(
    a: &Apart<S>,
    layers: &[Entity],
) -> Result<Vec<(String, Blake3Hash)>> {
    let mut seen: BTreeSet<Blake3Hash> = BTreeSet::new();
    for layer in layers {
        for relation in [PING, OTHER] {
            seen.extend(looked_up_in(a, layer, relation).await?);
        }
    }
    let mut steps = Vec::new();
    'steps: for (at, layer) in layers.iter().enumerate() {
        for index in (0..HELD).step_by(7) {
            // Filed among the relations the held rules read.
            let relation = format!("held/title{index}-{at}");
            let blocks = looked_up_in(a, layer, &relation).await?;
            if let Some(block) = blocks.difference(&seen).next().cloned() {
                for layer in layers {
                    seen.extend(looked_up_in(a, layer, &relation).await?);
                }
                steps.push((relation, block));
                continue 'steps;
            }
        }
        return Err(anyhow!("no relation is looked up apart in {layer}"));
    }
    Ok(steps)
}

/// How many claims of `relation` lie in `layer` of `stack`.
async fn claimed<S: PeerSpace>(
    a: &Apart<S>,
    stack: &Stack,
    relation: &str,
    layer: &str,
) -> Result<usize> {
    let found: Vec<dialog_query::Claim> = stack
        .query()
        .select(
            AttributeQuery::from(
                Term::<QueryRelation>::from(QueryRelation::from(relation.parse::<Relation>()?))
                    .of(Term::<Entity>::var("e"))
                    .is(Term::<Entity>::var("v")),
            )
            .with_layer(Term::Constant(Value::Entity(layer.parse()?))),
        )
        .perform(&a.operator)
        .try_vec()
        .await?;
    Ok(found.len())
}

/// The reasons `layer` is reported with.
fn reasons(stack: &Stack, layer: &Entity) -> Vec<String> {
    stack
        .set_aside()
        .into_iter()
        .filter(|aside| aside.layer == *layer)
        .map(|aside| aside.reason)
        .collect()
}

/// Where the block that does not read is met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Met {
    /// Where the commit's own write is looked up, known before it starts.
    AtTheStart,
    /// Where what the first round derived is looked up.
    LaterRound,
    /// Where nothing the commit writes or derives is looked up.
    Never,
}

/// Whether `error` says that this replica's own storage did not answer, or
/// answered with bytes that are not the block, as `fault` says.
fn storage_failed(error: &CommitError, fault: Fault) -> bool {
    let CommitError::Fact(error) = error else {
        return false;
    };
    match fault {
        Fault::Fails => {
            matches!(error, DialogCorpusError::Storage(why) if why.contains("the disk failed"))
        }
        _ => {
            matches!(error, DialogCorpusError::Tree(why) if why.contains("did not match the provided hash"))
        }
    }
}

/// `a` holds a tree `b` wrote in which one block does not read, as `fault`
/// says. A commit of `a`'s into the primary lands whatever block it is,
/// once, as one commit, with what its rules derive, unless it is `a`'s own
/// storage that fails where the commit reads: that fails the commit, which
/// writes nothing and lands when it is made again. The layer is reported
/// if the commit looked up a rule there and not if it did not, with a
/// reason that says what is wrong with the block. It is read again by the
/// next sync once the block reads.
async fn lands<S: PeerSpace>(replicas: Vec<Apart<S>>, met: Met, fault: Fault) -> Result<()> {
    let a = holding(replicas, &[notes()]).await?;
    let [(relation, later)] = cascade(&a, &[notes()]).await?.try_into().unwrap();
    let mut rules = Changes::new();
    step(PING, &relation, TAB)?.assert(&mut rules);
    a.commit(rules).await?;
    a.sync(Download::Everything).await?;

    let theirs = a.stack.pointed(&notes()).context("a tree")?.tree;
    let block = match met {
        Met::LaterRound => later.clone(),
        Met::AtTheStart => looked_up_in(&a, &notes(), PING)
            .await?
            .into_iter()
            .next()
            .context("the ping is looked up under the root")?,
        Met::Never => {
            let known = looked_up_in(&a, &notes(), PING).await?;
            let derived = looked_up_in(&a, &notes(), &relation).await?;
            let mut apart = None;
            for index in 0..HELD {
                let title = format!("held/title{index}");
                let blocks = looked_up_in(&a, &notes(), &title).await?;
                apart = blocks
                    .into_iter()
                    .find(|block| !known.contains(block) && !derived.contains(block));
                if apart.is_some() {
                    break;
                }
            }
            apart.context("a rule is filed apart from both")?
        }
    };

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    failing.fault(block.clone(), fault);
    let before = branch.revision().context("a head")?;
    // This replica's own storage: the commit fails and nothing is written,
    // and the same commit lands once the storage answers.
    if met != Met::Never && matches!(fault, Fault::Fails | Fault::Corrupt) {
        let refused = stack
            .transaction()
            .assert(ping("one"))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .unwrap_err();
        assert!(failing.failed() > 0, "the commit asked for the block");
        assert!(
            storage_failed(&refused, fault),
            "{met:?}, {fault:?}: {refused:?}"
        );
        branch.refresh(&failing).await?;
        assert_eq!(branch.revision().as_ref(), Some(&before), "no commit");
        assert_eq!(claimed(&a, &stack, PING, "memory:").await?, 0);
        assert_eq!(claimed(&a, &stack, &relation, TAB).await?, 0);
        assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());
        failing.heal();
    }
    stack
        .transaction()
        .assert(ping("one"))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map_err(|error| anyhow!("{met:?}, {fault:?}: {error}"))?;
    branch.refresh(&failing).await?;
    let after = branch.revision().context("a head")?;
    assert_eq!(
        after.edition,
        before.edition.successor(),
        "{met:?}, {fault:?}: one commit landed"
    );
    assert_eq!(claimed(&a, &stack, PING, "memory:").await?, 1);
    assert_eq!(
        claimed(&a, &stack, &relation, TAB).await?,
        1,
        "{met:?}, {fault:?}: the rule fired once"
    );

    let reported = reasons(&stack, &notes());
    if met == Met::Never || matches!(fault, Fault::Fails | Fault::Corrupt) {
        if met == Met::Never {
            assert_eq!(failing.failed(), 0, "the commit never asked for the block");
        }
        assert_eq!(reported, Vec::<String>::new());
        assert_eq!(read(&stack, &a.operator).await?, ids(&["a1", "b1"]));
        return Ok(());
    }
    assert!(failing.failed() > 0, "the commit asked for the block");
    assert!(stands_unread(&reported, &theirs), "{reported:?}");
    // What a person does about it differs, so the reason says which.
    let says = match fault {
        Fault::Fails | Fault::Corrupt => unreachable!("the commit fails"),
        Fault::Unheld => unreachable!("no fault to a read that may fetch"),
        Fault::Tampered => "did not match the provided hash",
        Fault::Absent => "not found",
        Fault::Away => "the remote did not answer",
    };
    assert!(reported[0].contains(says), "{fault:?}: {reported:?}");
    let refused = read(&stack, &a.operator).await;
    assert!(
        matches!(
            refused.as_ref().unwrap_err().downcast_ref(),
            Some(dialog_query::EvaluationError::UnreadLayer { layer, .. }) if *layer == notes()
        ),
        "{refused:?}"
    );

    failing.heal();
    stack
        .sync(Download::QueriedRanges)
        .perform(&failing)
        .await?;
    assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());
    assert_eq!(read(&stack, &a.operator).await?, ids(&["a1", "b1"]));
    Ok(())
}

/// Two layers of one commit do not read, each where another round looks
/// rules up: the first is left out in the second round, the commit starts
/// over, and the second is left out in the third. The commit lands once,
/// and both layers are reported.
async fn two_in_two_rounds<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let layers = [notes(), more()];
    let a = holding(replicas, &layers).await?;
    let steps = cascade(&a, &layers).await?;
    let mut rules = Changes::new();
    let mut from = PING.to_string();
    for (relation, _) in &steps {
        step(&from, relation, TAB)?.assert(&mut rules);
        from = relation.clone();
    }
    a.commit(rules).await?;
    a.sync(Download::Everything).await?;

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    for (_, block) in &steps {
        failing.fault(block.clone(), Fault::Absent);
    }
    let before = branch.revision().context("a head")?;
    stack
        .transaction()
        .assert(ping("one"))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    branch.refresh(&failing).await?;
    assert_eq!(
        branch.revision().context("a head")?.edition,
        before.edition.successor(),
        "one commit landed"
    );
    for (relation, _) in &steps {
        assert_eq!(
            claimed(&a, &stack, relation, TAB).await?,
            1,
            "{relation} is derived"
        );
    }
    for layer in &layers {
        let tree = a.stack.pointed(layer).context("a tree")?.tree;
        let reported = reasons(&stack, layer);
        assert!(stands_unread(&reported, &tree), "{layer}: {reported:?}");
    }
    Ok(())
}

/// A rule that writes into the primary what it derives asks every layer
/// whether it is there already, so beside a layer that does not read the
/// commit it fires in is refused, as it was before rules were looked up by
/// key: `UnreadLayer`, naming the layer and the tree, whichever round the
/// block was met in, and nothing is written. The commit lands once the
/// block reads.
async fn refuses_a_derived_fact<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let a = holding(replicas, &[notes()]).await?;
    let [(relation, block)] = cascade(&a, &[notes()]).await?.try_into().unwrap();
    let mut rules = Changes::new();
    step(PING, &relation, "memory:")?.assert(&mut rules);
    a.commit(rules).await?;
    a.sync(Download::Everything).await?;
    let theirs = a.stack.pointed(&notes()).context("a tree")?.tree;

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    failing.fault(block, Fault::Absent);
    let head = branch.revision();
    let commit = async || {
        stack
            .transaction()
            .assert(ping("one"))
            .commit()
            .publish()
            .perform(&failing)
            .await
            .map(|_| ())
    };
    let refused = commit().await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::Fact(DialogCorpusError::UnreadLayer { layer, tree, .. }))
                if *layer == notes() && *tree == theirs.to_string()
        ),
        "{refused:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "nothing was written");
    assert!(stands_unread(&reasons(&stack, &notes()), &theirs));

    failing.heal();
    stack
        .sync(Download::QueriedRanges)
        .perform(&failing)
        .await?;
    commit().await?;
    assert_eq!(claimed(&a, &stack, &relation, "memory:").await?, 1);
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_derived_fact_beside_a_layer_that_does_not_read() -> Result<()> {
    let seed = Seed::new(13_092);
    let _entropy = seed.entropy();
    refuses_a_derived_fact(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_refuses_a_derived_fact_beside_a_layer_that_does_not_read_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(13_093);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    refuses_a_derived_fact(apart(&seed, peers).await?).await
}

/// The first link of a batch looks up nothing in the block that does not
/// read, and the second does: the layer is left out from the second link
/// on, and the batch lands with both, once. The rule the layer holds that
/// watches what the second link wrote fires on it once the layer reads.
async fn later_link<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (mut a, b) = both_holding(replicas, &[notes()]).await?;
    let owed = "held/owed";
    let mut rules = Changes::new();
    step(PING, owed, TAB)?.at(notes()).assert(&mut rules);
    b.commit(rules).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::Everything).await?;
    a.reopen().await?;
    let [(relation, block)] = cascade(&a, &[notes()]).await?.try_into().unwrap();
    let mut rules = Changes::new();
    step(PING, &relation, TAB)?.assert(&mut rules);
    a.commit(rules).await?;
    a.sync(Download::Everything).await?;
    let theirs = a.stack.pointed(&notes()).context("a tree")?.tree;

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    failing.fault(block, Fault::Absent);
    let first = stack
        .transaction()
        .assert(tagged("first"))
        .commit()
        .perform(&failing)
        .await?;
    assert_eq!(failing.failed(), 0, "the first link asks for other blocks");
    let second = first.assert(ping("one")).commit().perform(&failing).await?;
    assert!(failing.failed() > 0, "the second link asks for the block");
    second.publish().perform(&failing).await?;

    assert_eq!(claimed(&a, &stack, OTHER, "memory:").await?, 1);
    assert_eq!(claimed(&a, &stack, PING, "memory:").await?, 1);
    assert_eq!(claimed(&a, &stack, &relation, TAB).await?, 1);
    let reported = reasons(&stack, &notes());
    assert!(stands_unread(&reported, &theirs), "{reported:?}");
    assert_eq!(claimed(&a, &stack, owed, TAB).await?, 0, "it does not read");

    failing.heal();
    stack
        .sync(Download::QueriedRanges)
        .perform(&failing)
        .await?;
    assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());
    stack
        .transaction()
        .assert(tagged("third"))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    assert_eq!(
        claimed(&a, &stack, owed, TAB).await?,
        1,
        "and then it fires"
    );
    assert_eq!(claimed(&a, &stack, &relation, TAB).await?, 1);
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_a_layer_out_in_a_later_link_of_a_batch() -> Result<()> {
    let seed = Seed::new(13_094);
    let _entropy = seed.entropy();
    later_link(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_leaves_a_layer_out_in_a_later_link_of_a_batch_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(13_095);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    later_link(apart(&seed, peers).await?).await
}

/// The block under the root of the tree `layer` stands at that holds what is
/// stored of `rule` in it, or would, where a commit that saves `rule` into
/// another layer looks rules up in no block but others.
async fn held_apart<S: PeerSpace>(
    replica: &Apart<S>,
    layer: &Entity,
    rule: &InductiveRule,
    relations: &[&str],
) -> Result<Option<Blake3Hash>> {
    let env = Failing::new(replica.operator.clone());
    let revision = replica.stack.pointed(layer).context("a tree")?;
    let durables = replica.stack.durables();
    let lines = durables.lines(&durables.pinned());
    let line = lines
        .iter()
        .find(|line| line.layer == *layer)
        .context("a layer of the stack")?;
    let own = Selector::new().the(on_attr()).of(rule.this());
    let found: Vec<_> = Select::from_view(line.view_at(Some(&revision)), own)
        .perform(&env)
        .await?
        .try_collect()
        .await?;
    assert!(found.is_empty(), "the layer holds no such rule");
    let mut read = BTreeSet::from_iter(env.asked());
    for relation in relations {
        let others = looked_up_in(replica, layer, relation).await?;
        read.retain(|block| !others.contains(block));
    }
    let root = Blake3Hash::from(*revision.tree.hash());
    Ok(read.into_iter().find(|block| *block != root))
}

/// An effect is saved into the primary beside a layer that does not hold it,
/// whose tree does not read where it would. The layer has no say in it: the
/// commit lands, the effect runs from then on, and the layer is not left out.
async fn saved_beside<S: PeerSpace>(replicas: Vec<Apart<S>>, fault: Fault) -> Result<()> {
    let a = holding(replicas, &[notes()]).await?;
    let mut apart = None;
    for index in (0..HELD).step_by(7) {
        let relation = format!("held/title{index}-0");
        let rule = step(PING, &relation, TAB)?;
        let looked_up = [
            PING,
            &relation,
            "dialog.rule/on",
            "dialog.rule/source",
            "dialog.rule/induces",
        ];
        if let Some(block) = held_apart(&a, &notes(), &rule, &looked_up).await? {
            apart = Some((relation, rule, block));
            break;
        }
    }
    let (relation, rule, block) = apart.context("a rule is stored apart")?;

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    failing.fault(block, fault);
    stack
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map_err(|error| anyhow!("{fault:?}: {error}"))?;
    assert!(failing.failed() > 0, "the commit asked for the block");
    stack
        .transaction()
        .assert(ping("one"))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    assert_eq!(claimed(&a, &stack, &relation, TAB).await?, 1, "{fault:?}");
    assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());
    Ok(())
}

/// The faults of a block a commit saving an effect beside it meets.
const BESIDE: [Fault; 4] = [Fault::Absent, Fault::Away, Fault::Tampered, Fault::Fails];

#[dialog_common::test]
async fn it_saves_an_effect_beside_a_layer_that_does_not_read_where_it_would_hold_it() -> Result<()>
{
    for (at, fault) in BESIDE.into_iter().enumerate() {
        let seed = Seed::new(13_110 + at as u64);
        let _entropy = seed.entropy();
        saved_beside(apart(&seed, volatile_peers(&seed, 2).await).await?, fault).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_saves_an_effect_beside_a_layer_that_does_not_read_where_it_would_hold_it_on_the_filesystem()
-> Result<()> {
    for (at, fault) in BESIDE.into_iter().enumerate() {
        let seed = Seed::new(13_120 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        saved_beside(apart(&seed, peers).await?, fault).await?;
    }
    Ok(())
}

/// Every fault met at a write's own relation and in a later round, and one
/// met nowhere.
const CASES: [(Met, Fault); 11] = [
    (Met::AtTheStart, Fault::Absent),
    (Met::AtTheStart, Fault::Away),
    (Met::AtTheStart, Fault::Tampered),
    (Met::AtTheStart, Fault::Corrupt),
    (Met::AtTheStart, Fault::Fails),
    (Met::LaterRound, Fault::Absent),
    (Met::LaterRound, Fault::Away),
    (Met::LaterRound, Fault::Tampered),
    (Met::LaterRound, Fault::Corrupt),
    (Met::LaterRound, Fault::Fails),
    (Met::Never, Fault::Fails),
];

#[dialog_common::test]
async fn it_commits_past_a_layer_that_does_not_read_where_rules_are_looked_up() -> Result<()> {
    for (at, (met, fault)) in CASES.into_iter().enumerate() {
        let seed = Seed::new(13_050 + at as u64);
        let _entropy = seed.entropy();
        lands(
            apart(&seed, volatile_peers(&seed, 2).await).await?,
            met,
            fault,
        )
        .await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_past_a_layer_that_does_not_read_where_rules_are_looked_up_on_the_filesystem()
-> Result<()> {
    for (at, (met, fault)) in CASES.into_iter().enumerate() {
        let seed = Seed::new(13_070 + at as u64);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, 2, root.path()).await?;
        lands(apart(&seed, peers).await?, met, fault).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_past_two_layers_that_do_not_read_in_two_rounds() -> Result<()> {
    let seed = Seed::new(13_090);
    let _entropy = seed.entropy();
    two_in_two_rounds(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_commits_past_two_layers_that_do_not_read_in_two_rounds_on_the_filesystem() -> Result<()>
{
    let seed = Seed::new(13_091);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    two_in_two_rounds(apart(&seed, peers).await?).await
}

/// `a` holds a layer `b` wrote whose tree has a block of rule triggers that
/// is on no store, with nothing reported of it yet. What a sync does with it
/// goes by whether the sync moves the layer:
///
/// - `b` writes into the primary alone. The sync brings that and asks for no
///   block of the layer's triggers, so it reports nothing.
/// - A commit into the primary that looks a rule up there lands, and reports
///   the layer. A write into the layer is then refused with `LayerUnread`,
///   and writes nothing.
/// - `b` writes into the layer. The sync that brings that looks at the
///   layer, and reports it.
async fn looked_at_when_moved<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let (a, b) = both_holding(replicas, &[notes()]).await?;
    // Apart from what a sync looks up for the record it writes itself.
    let [(relation, block)] = cascade(&a, &[notes()]).await?.try_into().unwrap();
    let theirs = a.stack.pointed(&notes()).context("a tree")?.tree;
    b.stack
        .transaction()
        .assert(tagged("plain"))
        .commit()
        .publish()
        .perform(&b.operator)
        .await?;
    b.sync(Download::QueriedRanges).await?;

    let failing = Failing::new(a.operator.clone());
    let branch = a.repository.branch("main").open().perform(&failing).await?;
    let stack = branch.stack().perform(&failing).await?;
    failing.fault(block.clone(), Fault::Absent);
    let head = branch.revision();
    stack
        .sync(Download::MinimalRanges)
        .perform(&failing)
        .await?;
    branch.refresh(&failing).await?;
    assert_ne!(branch.revision(), head, "the sync brought b's commit");
    assert_eq!(branch.revision(), b.stack.primary().revision());
    assert_eq!(failing.failed(), 0, "the sync asked for no trigger");
    assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());

    let concerned = Instruction::Assert(
        Fact {
            the: relation.parse()?,
            of: "doc:one".parse()?,
            is: Value::Entity("doc:two".parse()?),
        },
        Cardinality::One,
    );
    stack
        .transaction()
        .integrate(Changes::from_iter([concerned]))
        .commit()
        .publish()
        .perform(&failing)
        .await?;
    assert!(failing.failed() > 0, "the commit asked for the block");
    assert_eq!(claimed(&a, &stack, &relation, "memory:").await?, 1);
    let reported = reasons(&stack, &notes());
    assert!(stands_unread(&reported, &theirs), "{reported:?}");
    branch.refresh(&failing).await?;
    let head = branch.revision();
    let written = stack
        .transaction()
        .assert(noted("a2", true))
        .commit()
        .publish()
        .perform(&failing)
        .await
        .map(|_| ());
    assert!(
        unwritable_layer_at(&written, &theirs, block.as_bytes()),
        "{written:?}"
    );
    branch.refresh(&failing).await?;
    assert_eq!(branch.revision(), head, "the refused write wrote nothing");

    // The block is served again for a sync, and lost again before `b`
    // moves the layer.
    failing.heal();
    stack
        .sync(Download::MinimalRanges)
        .perform(&failing)
        .await?;
    assert_eq!(reasons(&stack, &notes()), Vec::<String>::new());
    b.sync(Download::QueriedRanges).await?;
    b.write("b2").await?;
    b.sync(Download::QueriedRanges).await?;
    let moved = b.stack.pointed(&notes()).context("a tree")?.tree;
    assert_ne!(moved, theirs);
    // A sync reads the triggers whole, by another index than a commit does.
    let whole = read_whole_in(&b, &notes()).await?;
    assert!(!whole.is_empty(), "the triggers are in blocks of their own");
    for block in whole {
        failing.fault(block, Fault::Absent);
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&failing)
        .await?;
    let reported = reasons(&stack, &notes());
    assert!(stands_unread(&reported, &moved), "{reported:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_looks_at_the_rules_of_a_layer_a_sync_moves_and_of_no_other() -> Result<()> {
    let seed = Seed::new(3171);
    let _entropy = seed.entropy();
    looked_at_when_moved(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_looks_at_the_rules_of_a_layer_a_sync_moves_and_of_no_other_on_the_filesystem()
-> Result<()> {
    let seed = Seed::new(3172);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    looked_at_when_moved(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}
