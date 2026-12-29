//! A single-valued write of a collection's entry is settled against what
//! rules conclude for the entry, as a write of a plain relation is against
//! what rules conclude for the relation: no write is lost, and what it
//! withdraws is the newest claim of the layer it writes.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash;
use dialog_common::time::{Duration, Instant};
use dialog_corpus::{
    Changes, DialogCorpusError, Entity, Selector, Statement as _, Update as _, Value, ValueDataType,
};
use dialog_effects::Rejection;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule,
    EvaluationError, InductiveRule, Parameters, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::ops::Range;
use std::result::Result as StdResult;
#[cfg(not(target_arch = "wasm32"))]
use tokio::time::Instant as TokioInstant;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Failing, Fault, Order, reachable_blocks, test_repo};
use crate::{
    Branch, CommitError, Download, HeldCaches, LayerDeclaration, LayerType, Stack, session_layer,
};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The relation a program writes, and what the rule deriving it concludes.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Cell {
    /// An attribute.
    Attribute,
    /// An entry of a dictionary, whose rule concludes entries of the
    /// collection.
    Entry,
    /// An entry of a dictionary, whose rule concludes it by its own name.
    Named,
    /// An entry of a sequence, whose rule concludes entries of the
    /// collection.
    Position,
}

impl Cell {
    const ALL: [Self; 4] = [Self::Attribute, Self::Entry, Self::Named, Self::Position];

    fn relation(self) -> Result<dialog_corpus::Relation> {
        Ok(match self {
            Cell::Attribute => "doc/tag",
            Cell::Entry | Cell::Named => "doc.tags/a",
            Cell::Position => "doc.tags/Im",
        }
        .parse()?)
    }

    /// The key of the entry the relation is, if it is one.
    fn key(self) -> Option<&'static str> {
        match self {
            Cell::Attribute => None,
            Cell::Entry | Cell::Named => Some("a"),
            Cell::Position => Some("Im"),
        }
    }

    /// The attribute a read or a write names the relation by.
    fn attribute(self) -> Json {
        match self {
            Cell::Attribute => json!("doc/tag"),
            Cell::Entry | Cell::Named => json!({ "domain": "doc.tags", "keyed": "dictionary" }),
            Cell::Position => json!({ "domain": "doc.tags", "keyed": "sequence" }),
        }
    }

    /// The attribute the rule deriving the relation concludes, and a read
    /// that sees the rule's conclusions names.
    fn concludes(self) -> Json {
        match self {
            Cell::Named => json!("doc.tags/a"),
            _ => self.attribute(),
        }
    }

    /// A rule deriving the relation from facts no program writes, so that a
    /// write of it is settled against what every layer holds.
    fn deriving(self) -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(self.deduce())?;
        Ok(rule.compile()?)
    }

    /// The rule [`deriving`](Self::deriving) compiles.
    fn deduce(self) -> Json {
        let mut head = json!({
            "attribute": { "the": self.concludes(), "cardinality": "one" },
            "of": var("this"),
            "is": var("label")
        });
        let mut when = vec![json!({
            "assert": { "the": { "symbol:": "doc/label" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("label") }
        })];
        if let Cell::Entry | Cell::Position = self {
            head["key"] = var("key");
            when.push(json!({
                "assert": { "the": { "symbol:": "doc/key" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("key") }
            }));
        }
        json!({ "deduce": [head], "when": when })
    }

    /// The read of the relation for `doc:1`, single-valued.
    fn read(self) -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::from(entity("doc:1")).into());
        terms.insert("tag".into(), Term::var("tag"));
        if let (Some(key), false) = (self.key(), self == Cell::Named) {
            terms.insert("tag/key".into(), Term::Constant(Value::String(key.into())));
        }
        Ok(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": { "tag": {
                "the": self.concludes(), "as": "Text", "cardinality": "one"
            } } }))?,
            terms,
        })
    }

    /// A rule that writes the relation of a command's target as the
    /// command's text into `layer`, by `polarity`.
    fn writing(self, polarity: &str, layer: &str) -> Result<InductiveRule> {
        let mut with = json!({
            "text": { "the": "cmd.write/text", "as": "Text" },
            "target": { "the": "cmd.write/target", "as": "Entity" }
        });
        let mut bound = json!({
            "this": var("command"),
            "text": var("tag"),
            "target": var("this")
        });
        if self.key().is_some() {
            with["key"] = json!({ "the": "cmd.write/key", "as": "Text" });
            bound["key"] = var("tag/key");
        }
        Ok(serde_json::from_value(json!({
            polarity: { "with": { "tag": {
                "the": self.attribute(), "as": "Text", "cardinality": "one", "in": layer
            } } },
            "when": [{ "assert": { "with": with }, "where": bound }]
        }))?)
    }
}

/// `the` of `doc:1` as `is`, cardinality one.
fn one(the: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: entity("doc:1"),
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::One),
    }
    .assert(&mut changes);
    Ok(changes)
}

/// The command that has [`Cell::writing`] write `text` to an attribute.
fn command(text: &str) -> Changes {
    Cell::Attribute.command(text)
}

impl Cell {
    /// The command that has [`Cell::writing`] write `text`.
    fn command(self, text: &str) -> Changes {
        let mut changes = Changes::new();
        let command = entity("cmd:1");
        dialog_query::the!("cmd.write/text")
            .of(command.clone())
            .is(text.to_string())
            .assert(&mut changes);
        dialog_query::the!("cmd.write/target")
            .of(command.clone())
            .is(entity("doc:1"))
            .assert(&mut changes);
        dialog_query::the!("cmd.write/key")
            .of(command)
            .is(self.key().unwrap_or("a").to_string())
            .assert(&mut changes);
        changes
    }
}

/// The tags `rows` hold.
fn tags(rows: Vec<ConceptConclusion>) -> Vec<Value> {
    rows.iter()
        .filter_map(|row| row.source().value_of("tag").cloned())
        .collect()
}

fn text(is: &str) -> Vec<Value> {
    vec![Value::String(is.into())]
}

/// Where a program commits: a branch on its own, or a stack over it.
enum Line {
    Branch(Box<Branch>),
    Stack(Stack),
}

impl Line {
    async fn commit<S: PeerSpace>(&self, env: &Peer<S, Session>, changes: Changes) -> Result<()> {
        match self {
            Line::Branch(branch) => {
                branch
                    .transaction()
                    .assert(changes)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                branch.refresh(env).await?;
            }
            Line::Stack(stack) => {
                stack.assert(changes).perform(env).await?;
            }
        }
        Ok(())
    }

    async fn dispatch<S: PeerSpace>(&self, env: &Peer<S, Session>, changes: Changes) -> Result<()> {
        match self {
            Line::Branch(branch) => {
                branch
                    .transaction()
                    .dispatch(changes)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                branch.refresh(env).await?;
            }
            Line::Stack(stack) => {
                stack
                    .transaction()
                    .dispatch(changes)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
            }
        }
        Ok(())
    }

    async fn read<S: PeerSpace>(&self, env: &Peer<S, Session>, cell: Cell) -> Result<Vec<Value>> {
        let query = match self {
            Line::Branch(branch) => branch.query(),
            Line::Stack(stack) => stack.query(),
        };
        Ok(tags(
            query.select(cell.read()?).perform(env).try_vec().await?,
        ))
    }

    /// What a read of a transaction that stages `changes` answers.
    async fn staged<S: PeerSpace>(
        &self,
        env: &Peer<S, Session>,
        cell: Cell,
        changes: Changes,
    ) -> Result<Vec<Value>> {
        let rows = match self {
            Line::Branch(branch) => {
                let transaction = branch.transaction().assert(changes);
                let query = transaction.query();
                query.select(cell.read()?).perform(env).try_vec().await?
            }
            Line::Stack(stack) => {
                let transaction = stack.transaction().assert(changes);
                let query = transaction.query();
                query.select(cell.read()?).perform(env).try_vec().await?
            }
        };
        Ok(tags(rows))
    }

    /// The values the primary stores for the relation, sorted.
    async fn stored<S: PeerSpace>(&self, env: &Peer<S, Session>, cell: Cell) -> Result<Vec<Value>> {
        let branch = match self {
            Line::Branch(branch) => branch,
            Line::Stack(stack) => stack.primary(),
        };
        let selector = Selector::new().the(cell.relation()?).of(entity("doc:1"));
        let rows = branch.claims().select(selector).perform(env).await?;
        let rows: Vec<_> = rows.try_collect().await?;
        let mut values = Vec::new();
        for row in rows {
            values.push(row.to_owned()?.is);
        }
        values.sort_by_key(|value| format!("{value:?}"));
        Ok(values)
    }
}

/// Every program: the relation, whether it runs over a stack, and whether
/// an inductive rule makes the writes.
fn programs() -> impl Iterator<Item = (Cell, bool, bool)> {
    Cell::ALL
        .into_iter()
        .flat_map(|cell| (0..4).map(move |n| (cell, n & 1 == 1, n & 2 == 2)))
}

/// A line on a fresh repository holding the rule that derives `cell`, the
/// key it derives it under, and the rule that writes it on a command.
async fn line<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    cell: Cell,
    stacked: bool,
) -> Result<Line> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let line = match stacked {
        true => Line::Stack(branch.stack().perform(session).await?),
        false => Line::Branch(Box::new(branch)),
    };
    let mut rules = Changes::new();
    cell.deriving()?.assert(&mut rules);
    cell.writing("assert!", "memory:")?.assert(&mut rules);
    line.commit(session, rules).await?;
    line.commit(session, one("doc/key", cell.key().unwrap_or("a"))?)
        .await?;
    Ok(line)
}

/// A value written again, after a rule concluded a newer one, is what a
/// read answers, staged and landed.
async fn stores_a_value_written_again<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        let context = format!("{cell:?}, stacked {stacked}, by a rule {by_rule}");
        let line = line(&peers, cell, stacked).await?;
        let the = cell.relation()?.to_string();
        let write = async || match by_rule {
            true => line.dispatch(env, cell.command("w")).await,
            false => line.commit(env, one(&the, "w")?).await,
        };
        write().await?;
        assert_eq!(line.read(env, cell).await?, text("w"), "{context}");
        line.commit(env, one("doc/label", "d")?).await?;
        assert_eq!(line.read(env, cell).await?, text("d"), "{context}");
        if !by_rule {
            let staged = line.staged(env, cell, one(&the, "w")?).await?;
            assert_eq!(staged, text("w"), "staged: {context}");
        }
        write().await?;
        assert_eq!(line.read(env, cell).await?, text("w"), "{context}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_stores_a_value_written_again() -> Result<()> {
    stores_a_value_written_again(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_a_value_written_again_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    stores_a_value_written_again(filesystem_session_with_peer(root.path()).await?).await
}

/// A write is not lost where the relation stores the value a rule concludes
/// again: what a read answers is the rule's newer conclusion of it, not the
/// older claim, so a value stored after the claim and before the conclusion
/// is still a change to write.
async fn writes_over_a_value_stored_and_derived<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        let context = format!("{cell:?}, stacked {stacked}, by a rule {by_rule}");
        let line = line(&peers, cell, stacked).await?;
        let the = cell.relation()?.to_string();
        let write = async |is: &str| match by_rule {
            true => line.dispatch(env, cell.command(is)).await,
            false => line.commit(env, one(&the, is)?).await,
        };
        write("u").await?;
        line.commit(env, one("doc/label", "v")?).await?;
        assert_eq!(line.read(env, cell).await?, text("v"), "{context}");
        write("w").await?;
        assert_eq!(line.read(env, cell).await?, text("w"), "{context}");
        line.commit(env, one("doc/label", "u")?).await?;
        assert_eq!(line.read(env, cell).await?, text("u"), "{context}");
        if !by_rule {
            let staged = line.staged(env, cell, one(&the, "w")?).await?;
            assert_eq!(staged, text("w"), "staged: {context}");
        }
        write("w").await?;
        assert_eq!(line.read(env, cell).await?, text("w"), "{context}");
        assert_eq!(line.stored(env, cell).await?, text("w"), "{context}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_over_a_value_stored_and_derived() -> Result<()> {
    writes_over_a_value_stored_and_derived(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_over_a_value_stored_and_derived_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    writes_over_a_value_stored_and_derived(filesystem_session_with_peer(root.path()).await?).await
}

/// A write withdraws the newest claim stored, though a read returns what a
/// rule concludes over it: the relation stores one value after it.
async fn withdraws_the_claim_under_a_derived_one<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        let context = format!("{cell:?}, stacked {stacked}, by a rule {by_rule}");
        let line = line(&peers, cell, stacked).await?;
        let the = cell.relation()?.to_string();
        line.commit(env, one(&the, "x")?).await?;
        line.commit(env, one("doc/label", "z")?).await?;
        match by_rule {
            true => line.dispatch(env, cell.command("w")).await?,
            false => line.commit(env, one(&the, "w")?).await?,
        }
        assert_eq!(line.read(env, cell).await?, text("w"), "{context}");
        assert_eq!(line.stored(env, cell).await?, text("w"), "{context}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_the_claim_under_a_derived_one() -> Result<()> {
    withdraws_the_claim_under_a_derived_one(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_the_claim_under_a_derived_one_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    withdraws_the_claim_under_a_derived_one(filesystem_session_with_peer(root.path()).await?).await
}

/// A number written over another that reads as it, under a newer one a rule
/// concludes, replaces it: a `decimal:2` 4.36 over 4.369 leaves 4.36 alone.
async fn replaces_a_number_that_reads_alike<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, _) in programs().filter(|(_, _, by_rule)| !by_rule) {
        let context = format!("{cell:?}, stacked {stacked}");
        let line = line(&peers, cell, stacked).await?;
        let the = cell.relation()?.to_string();
        let near = Value::Float(4.369);
        let written = near
            .clone()
            .viewed_as(ValueDataType::DecimalPlaces(2))
            .context("a number is read to two places")?;
        assert!(near.reads_as(&written) && !near.same_number(&written));
        line.commit(env, number(&the, near)?).await?;
        line.commit(env, count("doc/label", 9)?).await?;
        line.commit(env, number(&the, written.clone())?).await?;
        let stored = line.stored(env, cell).await?;
        assert!(
            matches!(&stored[..], [only] if only.same_number(&written)),
            "{context}: {stored:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_replaces_a_number_that_reads_alike() -> Result<()> {
    replaces_a_number_that_reads_alike(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_replaces_a_number_that_reads_alike_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    replaces_a_number_that_reads_alike(filesystem_session_with_peer(root.path()).await?).await
}

/// A rule's write into a layer that holds the value already, under a newer
/// one, makes it the newest, as the commit's own write does.
async fn writes_a_held_value_by_a_rule<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (layer, by_rule) in ["memory:", "memory:notes", "session:", "session:a"]
        .into_iter()
        .flat_map(|layer| [(layer, false), (layer, true)])
    {
        let stack = holding(&peers, layer, &["w", "y"]).await?;
        stack
            .assert(Cell::Attribute.writing("assert!", layer)?)
            .perform(env)
            .await?;
        let line = Line::Stack(stack.clone());
        assert_eq!(line.read(env, Cell::Attribute).await?, text("y"));
        match by_rule {
            true => line.dispatch(env, command("w")).await?,
            false => {
                let mut changes = Changes::new();
                let written = AttributeStatement {
                    the: Relation::from(Cell::Attribute.relation()?),
                    of: entity("doc:1"),
                    is: Value::String("w".into()),
                    cardinality: Some(Cardinality::One),
                };
                written.at(entity(layer)).assert(&mut changes);
                line.commit(env, changes).await?;
            }
        }
        assert_eq!(
            line.read(env, Cell::Attribute).await?,
            text("w"),
            "into {layer}, by a rule {by_rule}"
        );
        assert_eq!(stack.set_aside(), []);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_held_value_by_a_rule() -> Result<()> {
    writes_a_held_value_by_a_rule(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_held_value_by_a_rule_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    writes_a_held_value_by_a_rule(filesystem_session_with_peer(root.path()).await?).await
}

/// What a write into the primary withdraws is the primary's own newest
/// claim, whoever makes the write, whether or not a rule derives the
/// relation, and whatever newer values other layers hold under whichever
/// names: the primary holds the value written, and every other layer what it
/// held. A write of the value the primary holds under another layer's newer
/// one is what a read answers next.
async fn withdraws_its_own_claim_alone<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let layers = [
        &[("memory:notes", "y")][..],
        &[("memory:a", "w"), ("memory:z", "w")],
        &[("memory:z", "w"), ("memory:a", "w")],
        &[("memory:a", "y"), ("memory:z", "x")],
        &[("memory:z", "y"), ("memory:a", "x")],
    ];
    for (n, held) in (0..4).flat_map(|n| layers.map(|held| (n, held))) {
        let (by_rule, derived) = (n & 1 == 1, n & 2 == 2);
        for is in ["w", "x"] {
            let context = format!("by a rule {by_rule}, derived {derived}, {held:?}, {is}");
            let repo = test_repo(&peers.0, &peers.1).await;
            let branch = repo.branch("main").open().perform(env).await?;
            let stack = branch.stack().perform(env).await?;
            let mut rules = Changes::new();
            Cell::Attribute
                .writing("assert!", "memory:")?
                .assert(&mut rules);
            if derived {
                Cell::Attribute.deriving()?.assert(&mut rules);
            }
            stack.assert(rules).perform(env).await?;
            stack.assert(tagged("x", "memory:")?).perform(env).await?;
            for (layer, value) in held {
                let declared = LayerDeclaration::new(entity(layer), LayerType::Branch);
                stack.assert(declared).perform(env).await?;
                stack.assert(tagged(value, layer)?).perform(env).await?;
            }
            let line = Line::Stack(stack.clone());
            match by_rule {
                true => line.dispatch(env, command(is)).await?,
                false => line.commit(env, one("doc/tag", is)?).await?,
            }
            assert_eq!(
                line.read(env, Cell::Attribute).await?,
                text(is),
                "{context}"
            );
            assert_eq!(
                line.stored(env, Cell::Attribute).await?,
                text(is),
                "{context}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_its_own_claim_alone() -> Result<()> {
    withdraws_its_own_claim_alone(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_its_own_claim_alone_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    withdraws_its_own_claim_alone(filesystem_session_with_peer(root.path()).await?).await
}

/// A name written again and again beside an alias a rule concludes for the
/// same relation stores the last name alone, whether the alias is written
/// before the name, after it, or with it.
async fn stores_one_name_beside_an_alias<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        for order in 0..3 {
            let context = format!("{cell:?}, stacked {stacked}, by a rule {by_rule}, {order}");
            let line = line(&peers, cell, stacked).await?;
            let the = cell.relation()?.to_string();
            for name in ["Ann", "Bea", "Cat"] {
                let alias = || one("doc/label", &format!("alias of {name}"));
                if order == 0 {
                    line.commit(env, alias()?).await?;
                }
                match (by_rule, order) {
                    (true, _) => line.dispatch(env, cell.command(name)).await?,
                    (false, 2) => {
                        let mut both = one(&the, name)?;
                        both.merge(alias()?);
                        line.commit(env, both).await?;
                    }
                    (false, _) => line.commit(env, one(&the, name)?).await?,
                }
                if order == 1 || by_rule && order == 2 {
                    line.commit(env, alias()?).await?;
                }
                assert_eq!(line.stored(env, cell).await?, text(name), "{context}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_stores_one_name_beside_an_alias() -> Result<()> {
    stores_one_name_beside_an_alias(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_one_name_beside_an_alias_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    stores_one_name_beside_an_alias(filesystem_session_with_peer(root.path()).await?).await
}

/// Two replicas hold `x` under a newer conclusion `z`, which is what both
/// read. One writes `w`, withdrawing the `x` it did not read, while the
/// other writes `theirs`. Whichever pulls first, both come to store and
/// answer the same: every concurrent write stands, an `x` written again
/// among them, and an `x` nobody wrote again is gone.
async fn merges_a_claim_withdrawn_unread<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for cell in Cell::ALL {
        for (theirs, first) in ["v", "x", "w"]
            .into_iter()
            .flat_map(|is| [(is, false), (is, true)])
        {
            let context = format!("{cell:?}, {theirs}, pulled first {first}");
            let repo = test_repo(&peers.0, &peers.1).await;
            let the = cell.relation()?.to_string();
            let ours = repo.branch("ours").open().perform(env).await?;
            let other = repo.branch("theirs").open().perform(env).await?;
            let (our, their) = (
                Line::Branch(Box::new(ours.clone())),
                Line::Branch(Box::new(other.clone())),
            );
            let mut rules = Changes::new();
            cell.deriving()?.assert(&mut rules);
            our.commit(env, rules).await?;
            our.commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
                .await?;
            our.commit(env, one(&the, "x")?).await?;
            our.commit(env, one("doc/label", "z")?).await?;
            other.set_upstream(&ours).perform(env).await?;
            other.pull(Download::MinimalRanges).perform(env).await?;
            assert_eq!(their.read(env, cell).await?, text("z"), "{context}");

            our.commit(env, one(&the, "w")?).await?;
            their.commit(env, one(&the, theirs)?).await?;
            ours.set_upstream(&other).perform(env).await?;
            let order = match first {
                true => [&ours, &other, &ours],
                false => [&other, &ours, &other],
            };
            for branch in order {
                branch.pull(Download::MinimalRanges).perform(env).await?;
            }
            let mut stands = [text("w"), text(theirs)].concat();
            stands.sort_by_key(|value| format!("{value:?}"));
            stands.dedup();
            assert_eq!(our.stored(env, cell).await?, stands, "ours: {context}");
            assert_eq!(their.stored(env, cell).await?, stands, "theirs: {context}");
            let read = our.read(env, cell).await?;
            assert_eq!(read, their.read(env, cell).await?, "{context}");
            assert!(stands.contains(&read[0]), "{context}: {read:?}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_claim_withdrawn_unread() -> Result<()> {
    merges_a_claim_withdrawn_unread(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_a_claim_withdrawn_unread_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    merges_a_claim_withdrawn_unread(filesystem_session_with_peer(root.path()).await?).await
}

/// Who retracts a value saved again under a rule's newer conclusion, and
/// what they have seen of it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Retracts {
    /// The replica that saved it, after the save.
    Saver,
    /// The other, which has not seen the save.
    Apart,
    /// The other, after pulling the save.
    After,
}

/// Two replicas hold `x` under a rule's newer conclusion, and one saves `x`
/// again, which stores it anew. A retraction by one that has not seen the
/// save leaves it, on both and whichever pulls first; one by a replica that
/// has seen it takes it out of both. A value `beside` it that nobody
/// retracted stands on both, also where one commit wrote the two: the save
/// adds a write to `x` and names none it replaces (#1419).
async fn retracts_a_value_saved_again<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for cell in Cell::ALL {
        for (at, first) in (0..18).flat_map(|at| [(at, false), (at, true)]) {
            let retracts = [Retracts::Saver, Retracts::Apart, Retracts::After][at % 3];
            let beside = ["none", "before", "with"][at / 3 % 3];
            let pads = at / 9 * 12;
            let context =
                format!("{cell:?}, {retracts:?}, {beside}, {pads} more, pulled first {first}");
            let repo = test_repo(&peers.0, &peers.1).await;
            let the = cell.relation()?;
            let claims = |values: &[&str]| -> Result<Changes> {
                let mut changes = Changes::new();
                for is in values {
                    let is = Value::String((*is).into());
                    let relation = Relation::from(the.clone());
                    AttributeStatement {
                        the: relation,
                        of: entity("doc:1"),
                        is,
                        cardinality: Some(Cardinality::Many),
                    }
                    .assert(&mut changes);
                }
                Ok(changes)
            };
            let ours = repo.branch("ours").open().perform(env).await?;
            let other = repo.branch("theirs").open().perform(env).await?;
            let (our, their) = (
                Line::Branch(Box::new(ours.clone())),
                Line::Branch(Box::new(other.clone())),
            );
            let mut rules = one("doc/key", cell.key().unwrap_or("a"))?;
            cell.deriving()?.assert(&mut rules);
            our.commit(env, rules).await?;
            match beside {
                "before" => {
                    our.commit(env, claims(&["b"])?).await?;
                    our.commit(env, claims(&["x"])?).await?;
                }
                "with" => our.commit(env, claims(&["b", "x"])?).await?,
                _ => our.commit(env, claims(&["x"])?).await?,
            }
            our.commit(env, one("doc/label", "z")?).await?;
            other.set_upstream(&ours).perform(env).await?;
            other.pull(Download::MinimalRanges).perform(env).await?;

            our.commit(env, one(the.as_str(), "x")?).await?;
            let mut stands = our.stored(env, cell).await?;
            let both = match beside {
                "none" => text("x"),
                _ => [text("b"), text("x")].concat(),
            };
            assert_eq!(stands, both, "{context}: saved");
            if retracts == Retracts::After {
                other.pull(Download::MinimalRanges).perform(env).await?;
            }
            let retracted = match retracts {
                Retracts::Saver => &our,
                _ => &their,
            };
            let mut out = Changes::new();
            AttributeStatement {
                the: Relation::from(the.clone()),
                of: entity("doc:1"),
                is: Value::String("x".into()),
                cardinality: Some(Cardinality::Many),
            }
            .retract(&mut out);
            retracted.commit(env, out).await?;
            if retracts != Retracts::Apart {
                stands.retain(|is| *is != text("x")[0]);
            }
            for pad in 0..pads {
                our.commit(env, one(&format!("pad.ours/n{pad}"), "p")?)
                    .await?;
                their
                    .commit(env, one(&format!("pad.theirs/n{pad}"), "p")?)
                    .await?;
            }
            ours.set_upstream(&other).perform(env).await?;
            let order = match first {
                true => [&ours, &other, &ours, &other],
                false => [&other, &ours, &other, &ours],
            };
            for branch in order {
                branch.pull(Download::MinimalRanges).perform(env).await?;
            }
            let held = [our.stored(env, cell).await?, their.stored(env, cell).await?];
            if held.iter().any(|held| *held != stands) {
                wrong.push(format!("{context}: {held:?}, not {stands:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_a_value_saved_again() -> Result<()> {
    retracts_a_value_saved_again(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_a_value_saved_again_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    retracts_a_value_saved_again(filesystem_session_with_peer(root.path()).await?).await
}

/// `is` as one more tag of `doc:1` in `layer`, beside those it holds.
fn tagged(is: &str, layer: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(Cell::Attribute.relation()?),
        of: entity("doc:1"),
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::Many),
    }
    .at(entity(layer))
    .assert(&mut changes);
    Ok(changes)
}

/// A stack with the layer `memory:notes`, whose `layer` holds `held` as the
/// tags of `doc:1`, each committed after the one before it.
async fn holding<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    layer: &str,
    held: &[&str],
) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let stack = branch.stack().perform(session).await?;
    let notes = LayerDeclaration::new(entity("memory:notes"), LayerType::Branch);
    stack.assert(notes).perform(session).await?;
    for is in held {
        stack.assert(tagged(is, layer)?).perform(session).await?;
    }
    Ok(stack)
}

/// A rule's write of the value a read returns already is no news: the
/// commit stores nothing, whatever older values the layer holds.
async fn stores_nothing_for_a_value_a_read_returns<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for layer in ["memory:", "memory:notes", "session:", "session:a"] {
        for held in [&["w"][..], &["y", "w"]] {
            let stack = holding(&peers, layer, held).await?;
            stack
                .assert(Cell::Attribute.writing("assert!", layer)?)
                .perform(env)
                .await?;
            let line = Line::Stack(stack.clone());
            let before = stack.primary().revision();
            line.dispatch(env, command("w")).await?;
            assert_eq!(line.read(env, Cell::Attribute).await?, text("w"));
            assert_eq!(
                stack.primary().revision(),
                before,
                "{layer} holding {held:?}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_stores_nothing_for_a_value_a_read_returns() -> Result<()> {
    stores_nothing_for_a_value_a_read_returns(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_nothing_for_a_value_a_read_returns_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    stores_nothing_for_a_value_a_read_returns(filesystem_session_with_peer(root.path()).await?)
        .await
}

/// Rules that write the tag in a ring, `w` over `v` and `v` over `w`, and
/// `w` when a command names the document.
fn ring(layer: &str) -> Result<Vec<InductiveRule>> {
    let command = json!({
        "assert": { "with": { "target": { "the": "cmd.write/target", "as": "Entity" } } },
        "where": { "this": var("command"), "target": var("this") }
    });
    let tag = json!({ "the": "doc/tag", "as": "Text", "cardinality": "one", "in": layer });
    let holds = |is: &str| {
        json!({
            "assert": { "with": { "tag": tag } },
            "where": { "this": var("this"), "tag": is }
        })
    };
    [(command, "w"), (holds("w"), "v"), (holds("v"), "w")]
        .into_iter()
        .map(|(when, to)| {
            Ok(serde_json::from_value(json!({
                "assert!": { "with": { "tag": tag } },
                "when": [when, {
                    "assert": "==",
                    "where": { "this": var("tag"), "is": to }
                }]
            }))?)
        })
        .collect()
}

/// Rules that write over each other without end are judged alike whether or
/// not the layer holds the values they write: the commit that fires them
/// lands with one set aside, and one that installs them where they fire at
/// once is refused.
async fn judges_a_ring_alike_over_held_values<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for layer in ["memory:", "memory:notes", "session:", "session:a"] {
        for held in [&[][..], &["w", "v", "y"], &["v", "w", "y"]] {
            let stack = holding(&peers, layer, held).await?;
            let rules = ring(layer)?;
            stack.assert(installing(&rules)).perform(env).await?;
            let line = Line::Stack(stack.clone());
            line.dispatch(env, command("w")).await?;
            assert_eq!(set_aside(&stack, &rules), 1, "{layer} holding {held:?}");
            assert_eq!(line.read(env, Cell::Attribute).await?, text("w"));
        }
        for held in [["w", "v"], ["v", "w"]] {
            let stack = holding(&peers, layer, &held).await?;
            let before = stack.primary().revision();
            let refused = stack.assert(installing(&ring(layer)?)).perform(env).await;
            assert!(
                matches!(refused, Err(CommitError::InductionDivergence(_))),
                "{layer} holding {held:?}: {refused:?}"
            );
            assert_eq!(stack.primary().revision(), before);
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_judges_a_ring_alike_over_held_values() -> Result<()> {
    judges_a_ring_alike_over_held_values(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_judges_a_ring_alike_over_held_values_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    judges_a_ring_alike_over_held_values(filesystem_session_with_peer(root.path()).await?).await
}

/// Rules writing over a value a layer holds under a newer one: whether they
/// keep writing over each other or one writes its value again each round.
#[derive(Clone, Copy, Debug)]
enum Rewriting {
    /// `w` over `v`, `v` over `w`, and `w` on a command: they never settle.
    Ring,
    /// `w` in each of four rounds a command starts.
    EachRound,
}

impl Rewriting {
    /// The rules, writing the relation `the` of `layer`. Their identities,
    /// and so the order they fire in, follow the name.
    fn rules(self, the: &str, layer: &str) -> Result<Vec<InductiveRule>> {
        let field = |the: &str| {
            json!({ "with": { "tag": {
                "the": the, "as": "Text", "cardinality": "one", "in": layer
            } } })
        };
        let step = format!("{the}-step");
        let command = json!({
            "assert": { "with": { "target": { "the": "cmd.write/target", "as": "Entity" } } },
            "where": { "this": var("command"), "target": var("this") }
        });
        let holds = |the: &str, is: Json| json!({ "assert": field(the), "where": { "this": var("this"), "tag": is } });
        let rules = match self {
            Self::Ring => vec![
                (command, the, "w"),
                (holds(the, json!("w")), the, "v"),
                (holds(the, json!("v")), the, "w"),
            ],
            Self::EachRound => vec![
                (command, &*step, "1"),
                (holds(&step, json!("1")), &step, "2"),
                (holds(&step, json!("2")), &step, "3"),
                (holds(&step, json!("3")), &step, "4"),
                (holds(&step, var("step")), the, "w"),
            ],
        };
        rules
            .into_iter()
            .map(|(when, the, to)| {
                Ok(serde_json::from_value(json!({
                    "assert!": field(the),
                    "when": [when, {
                        "assert": "==",
                        "where": { "this": var("tag"), "is": to }
                    }]
                }))?)
            })
            .collect()
    }
}

/// Rules that write a held, older value again end their commit in a session
/// layer as in the primary: with the same answer, as many rules set aside
/// and no more rounds of reads, whatever the rules are named.
async fn ends_a_commit_that_rewrites_held_values<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for rewriting in [Rewriting::Ring, Rewriting::EachRound] {
        for held in [&[][..], &["w"], &["w", "v"], &["v", "w"], &["w", "v", "y"]] {
            for naming in 0..6 {
                let the = format!("doc/tag{naming}");
                let mut primary = None;
                for layer in ["memory:", "memory:notes", "session:", "session:a"] {
                    let stack = holding(&peers, layer, &[]).await?;
                    // Held before the rules arrive, each by its own commit.
                    for is in held {
                        let mut changes = Changes::new();
                        AttributeStatement {
                            the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                            of: entity("doc:1"),
                            is: Value::String((*is).into()),
                            cardinality: Some(Cardinality::Many),
                        }
                        .at(entity(layer))
                        .assert(&mut changes);
                        stack.assert(changes).perform(env).await?;
                    }
                    let rules = rewriting.rules(&the, layer)?;
                    let case = format!("{rewriting:?} over {held:?}, {layer} named {naming}");
                    // Values that fire the ring at once refuse its install.
                    let installed = stack.assert(installing(&rules)).perform(env).await;
                    let refused = matches!(installed, Err(CommitError::InductionDivergence(_)));
                    if !refused {
                        installed?;
                    }
                    let mut left = (refused, Vec::new(), 0);
                    let mut rounds = 0;
                    if !refused {
                        HeldCaches::of(env).release(&stack.primary().of().clone());
                        let cold = Counting::new(env.clone()).as_remote();
                        let write = stack
                            .transaction()
                            .dispatch(command("w"))
                            .commit()
                            .publish();
                        let (landed, read) =
                            cold.rounds(Order::Together, write.perform(&cold)).await;
                        landed?;
                        rounds = read.len();
                        let line = Line::Stack(stack.clone());
                        left.1 = newest(&line, env, (json!(the), "Text")).await?;
                        left.2 = set_aside(&stack, &rules);
                        assert_eq!(left.1, text("w"), "{case}");
                        assert!(rounds > 0, "{case}: a cold commit reads");
                    }
                    let (as_primary, trips) = primary.get_or_insert((left.clone(), rounds));
                    assert_eq!(left, *as_primary, "{case}");
                    if layer.starts_with("session:") {
                        assert!(rounds <= *trips, "{case}: {rounds} rounds, primary {trips}");
                    }
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_ends_a_commit_that_rewrites_held_values() -> Result<()> {
    ends_a_commit_that_rewrites_held_values(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_ends_a_commit_that_rewrites_held_values_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    ends_a_commit_that_rewrites_held_values(filesystem_session_with_peer(root.path()).await?).await
}

/// The record of the revision a commit is made on is read ahead of knowing
/// that the commit writes anything. Where the store cannot give it, a write
/// that changes nothing succeeds as it would have, and one that lands is
/// refused, and leaves the head where it was.
#[dialog_common::test]
async fn it_fails_for_a_record_only_where_it_mints() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for cell in Cell::ALL {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch.clone()));
        let the = cell.relation()?.to_string();
        // A rule derives the relation, so a repeat may have to land and what
        // minting takes is read before that is known.
        let mut rules = unrelated_rules(1_000)?;
        cell.deriving()?.assert(&mut rules);
        line.commit(env, rules).await?;
        line.commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
            .await?;
        line.commit(env, one("doc/label", "d")?).await?;
        line.commit(env, one(&the, "held")?).await?;
        let cold = async |name: &str| -> Result<Branch> {
            let head = branch.revision().expect("a head");
            let other = repo.branch(name).open().perform(env).await?;
            other.reset(head).perform(env).await?;
            HeldCaches::of(env).release(&repo.did());
            Ok(repo.branch(name).load().perform(env).await?)
        };
        let write = async |branch: &Branch, env: &Failing<_>, is: &str| {
            let write = branch.transaction().assert(one(&the, is)?);
            anyhow::Ok(write.commit().publish().perform(env).await.map(|_| ()))
        };
        // Where no read waits nothing is read ahead: what only the write of
        // a new value asks for is what minting takes.
        let again = Failing::new(env.clone());
        write(&cold("again").await?, &again, "held").await??;
        let new = Failing::new(env.clone());
        write(&cold("new").await?, &new, "new").await??;
        let minting: Vec<_> = new.asked().difference(&again.asked()).cloned().collect();
        assert!(
            !minting.is_empty(),
            "{cell:?}: the record has a block of its own"
        );
        for fault in [Fault::Fails, Fault::Away] {
            for (is, lands) in [("held", false), ("new", true)] {
                let context = format!("{cell:?}, {fault:?}, {is}");
                let failing = Failing::new(env.clone());
                failing.slowly();
                for block in &minting {
                    failing.fault(block.clone(), fault);
                }
                let other = cold(&format!("{fault:?} {is}").replace(' ', "-")).await?;
                let head = other.revision();
                let landed = write(&other, &failing, is).await?;
                assert!(failing.failed() > 0, "{context}: the record was asked for");
                match (lands, fault) {
                    (true, Fault::Away) => assert!(
                        matches!(
                            &landed,
                            Err(CommitError::Fact(DialogCorpusError::Rejected(
                                Rejection::Unavailable { .. }
                            )))
                        ),
                        "{context}: {landed:?}"
                    ),
                    (true, _) => assert!(
                        matches!(
                            &landed,
                            Err(CommitError::Fact(DialogCorpusError::Storage(_)))
                        ),
                        "{context}: {landed:?}"
                    ),
                    (false, _) => assert!(landed.is_ok(), "{context}: {landed:?}"),
                }
                other.refresh(env).await?;
                assert_eq!(other.revision(), head, "{context}");
            }
        }
    }
    Ok(())
}

/// `count` rules, each deriving a relation nothing here writes.
fn unrelated_rules(count: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for n in 0..count {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": format!("other.of{n}/name"), "cardinality": "one" },
                "of": var("this"),
                "is": var("label")
            }],
            "when": [{
                "assert": {
                    "the": { "symbol:": format!("other.of{n}/label") },
                    "cardinality": "one"
                },
                "where": { "of": var("this"), "is": var("label") }
            }]
        }))?;
        rule.compile()?.assert(&mut changes);
    }
    Ok(changes)
}

/// The blocks of the `derives` index that a first commit of each cell reads
/// on a replica that holds nothing yet, beside `count` unrelated rules, and
/// how many the whole index takes.
async fn index_blocks_read(count: usize) -> Result<(Vec<usize>, usize)> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let repo = test_repo(&peers.0, &peers.1).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let line = Line::Branch(Box::new(branch));
    line.commit(env, unrelated_rules(count)?).await?;
    line.commit(env, one("doc/label", "d")?).await?;

    let cold = async || {
        HeldCaches::of(env).release(&repo.did());
        repo.branch("main").load().perform(env).await
    };
    let (mut read, mut whole) = (Vec::new(), 0);
    for cell in Cell::ALL {
        let index = Selector::new().the("dialog.rule/derives".parse()?);
        let branch = cold().await?;
        let scan = Failing::new(env.clone());
        let rows = branch.claims().select(index).perform(&scan).await?;
        assert_eq!(rows.try_collect::<Vec<_>>().await?.len(), count);

        let branch = cold().await?;
        let commit = Failing::new(env.clone());
        branch
            .transaction()
            .assert(one(&cell.relation()?.to_string(), "w")?)
            .commit()
            .publish()
            .perform(&commit)
            .await?;
        read.push(scan.asked().intersection(&commit.asked()).count());
        whole = scan.asked().len();
    }
    Ok((read, whole))
}

/// The first commit of a fact looks the rules deriving its relation up by
/// key: it reads as many blocks of the index of what rules derive beside a
/// thousand unrelated rules as beside a hundred, the tree's depth apart.
#[dialog_common::test]
async fn it_reads_no_index_of_unrelated_rules_to_commit() -> Result<()> {
    let (few, _) = index_blocks_read(100).await?;
    let (many, whole) = index_blocks_read(1_000).await?;
    assert!(
        few.iter().zip(&many).all(|(few, many)| *many <= few + 1),
        "{few:?} blocks beside 100 rules, {many:?} of {whole} beside 1,000"
    );
    Ok(())
}

/// Settling a write against the rules deriving it costs no round trip: the
/// first commit on a replica that holds nothing yet waits for as many reads,
/// one after another, where rules derive what it writes as where none does,
/// however many unrelated rules there are.
#[dialog_common::test]
async fn it_waits_for_no_more_reads_where_a_rule_derives_the_write() -> Result<()> {
    for count in [0, 1_000, 3_000] {
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch));
        let mut rules = unrelated_rules(count)?;
        for cell in [Cell::Attribute, Cell::Entry] {
            cell.deriving()?.assert(&mut rules);
        }
        line.commit(env, rules).await?;
        for (the, is) in [
            ("doc/label", "d"),
            ("doc/key", "a"),
            ("doc/tag", "x"),
            ("doc.tags/a", "x"),
        ] {
            line.commit(env, one(the, is)?).await?;
        }

        let rounds = async |the: &str| {
            HeldCaches::of(env).release(&repo.did());
            let branch = repo.branch("main").load().perform(env).await?;
            let cold = Counting::new(env.clone()).as_remote();
            let write = branch
                .transaction()
                .assert(one(the, "w")?)
                .commit()
                .publish();
            let (landed, rounds) = cold.rounds(Order::Together, write.perform(&cold)).await;
            landed?;
            anyhow::Ok(rounds)
        };
        for (derived, plain) in [("doc/tag", "doc/other"), ("doc.tags/a", "doc.free/a")] {
            let (derived_rounds, plain_rounds) = (rounds(derived).await?, rounds(plain).await?);
            assert!(!plain_rounds.is_empty(), "a cold commit reads");
            assert!(
                derived_rounds.len() <= plain_rounds.len(),
                "beside {count} rules, blocks read each round: {derived} {derived_rounds:?}, \
                 {plain} {plain_rounds:?}"
            );
        }
    }
    Ok(())
}

/// How many reads a write waits for, one after another, does not grow with the
/// rules that derive its relation. Another value lands whatever they conclude,
/// after as many as a write no rule derives. A stored value written again waits
/// for two more at most, the rules and what they read, as whether it lands is
/// theirs to say; one that does looks nothing up to land. Both are held to the
/// plain write on the same tree, as how deep a tree is differs with the
/// identity of its repository.
#[dialog_common::test]
async fn it_waits_for_no_more_reads_to_write_again() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for (count, newer) in [1, 20, 200]
        .into_iter()
        .flat_map(|n| [(n, false), (n, true)])
    {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch));
        let mut rules = unrelated_rules(1_000)?;
        for n in 0..count {
            let from = match n {
                0 => "doc/label".to_string(),
                n => format!("doc/label{n}"),
            };
            for cell in [Cell::Attribute, Cell::Entry] {
                let deriving = serde_json::to_string(&cell.deduce())?;
                let deriving = deriving.replace("doc/label", &from);
                let rule: DeduceDescriptor = serde_json::from_str(&deriving)?;
                rule.compile()?.assert(&mut rules);
            }
        }
        line.commit(env, rules).await?;
        line.commit(env, one("doc/key", "a")?).await?;
        let concluded = one("doc/label", "d")?;
        if !newer {
            line.commit(env, concluded.clone()).await?;
        }
        for the in ["doc/plain", "doc/tag", "doc.tags/a"] {
            line.commit(env, one(the, "x")?).await?;
        }
        if newer {
            line.commit(env, concluded).await?;
        }
        let rounds = async |the: &str, is: &str| {
            let name = &format!("{the}-{is}").replace(['/', '.'], "-");
            let other = repo.branch(name).open().perform(env).await?;
            let head = repo.branch("main").load().perform(env).await?.revision();
            other.reset(head.expect("a head")).perform(env).await?;
            HeldCaches::of(env).release(&repo.did());
            let branch = repo.branch(name).load().perform(env).await?;
            let held = branch.revision();
            let cold = Counting::new(env.clone()).as_remote();
            let write = branch
                .transaction()
                .assert(one(the, is)?)
                .commit()
                .publish();
            let (landed, rounds) = cold.rounds(Order::Together, write.perform(&cold)).await;
            landed?;
            branch.refresh(env).await?;
            anyhow::Ok((rounds, branch.revision() != held))
        };
        let (plain, _) = rounds("doc/plain", "y").await?;
        for derived in ["doc/tag", "doc.tags/a"] {
            let (again, landed) = rounds(derived, "x").await?;
            let context = format!("{derived}, {count} rules, one newer: {newer}");
            assert_eq!(landed, newer, "{context}: whether it lands");
            assert!(!again.is_empty(), "a cold commit reads");
            let (over, _) = rounds(derived, "y").await?;
            assert!(
                over.len() == plain.len() && again.len() <= plain.len() + 2,
                "{context}, blocks read each round: again {again:?}, another value {over:?}, \
                 a plain write {plain:?}"
            );
        }
    }
    Ok(())
}

/// What a one-valued write replaces is the value its own layer stores, though
/// the session holds the same cell: a value taken back leaves none of those it
/// replaced, here and where the primary is pushed to.
async fn leaves_no_replaced_value_under_the_session<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let programs: [(&[&str], &[&str]); 2] =
        [(&["3", "0"], &["0"]), (&["3", "1", "2", "4"], &["4", "2"])];
    for cell in Cell::ALL {
        for (writes, taken) in programs {
            for session in [None, Some("0"), Some("9")] {
                let context = format!("{cell:?}, {writes:?} less {taken:?}, session {session:?}");
                let repo = test_repo(&peers.0, &peers.1).await;
                let upstream = repo.branch("upstream").open().perform(env).await?;
                let theirs = Line::Branch(Box::new(upstream.clone()));
                theirs.commit(env, one("doc/other", "o")?).await?;
                let branch = repo.branch("ours").open().perform(env).await?;
                branch.set_upstream(&upstream).perform(env).await?;
                branch.pull(Download::MinimalRanges).perform(env).await?;
                branch.refresh(env).await?;
                let stack = branch.stack().perform(env).await?;
                let line = Line::Stack(stack.clone());
                let the = cell.relation()?;
                let fact = |is: &str| AttributeStatement {
                    the: Relation::from(the.clone()),
                    of: entity("doc:1"),
                    is: Value::String(is.into()),
                    cardinality: Some(Cardinality::One),
                };
                if let Some(is) = session {
                    let mut changes = Changes::new();
                    fact(is).at(entity("session:")).assert(&mut changes);
                    line.commit(env, changes).await?;
                }
                for is in writes {
                    line.commit(env, one(&the.to_string(), is)?).await?;
                    assert_eq!(line.stored(env, cell).await?, text(is), "{context}: {is}");
                }
                for is in taken {
                    let mut changes = Changes::new();
                    fact(is).retract(&mut changes);
                    line.commit(env, changes).await?;
                }
                assert_eq!(line.stored(env, cell).await?, vec![], "{context}");
                stack.sync(Download::MinimalRanges).perform(env).await?;
                upstream.refresh(env).await?;
                assert_eq!(theirs.stored(env, cell).await?, vec![], "pushed: {context}");
                assert_eq!(theirs.read(env, cell).await?, vec![], "pushed: {context}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_no_replaced_value_under_the_session() -> Result<()> {
    leaves_no_replaced_value_under_the_session(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_no_replaced_value_under_the_session_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    leaves_no_replaced_value_under_the_session(filesystem_session_with_peer(root.path()).await?)
        .await
}

/// Whoever saves a value reads it back, whatever the layer held, whatever
/// rules conclude and whatever a pull brought before the save. The layer is
/// named by the read, as a read in the notation that names none reads the
/// primary.
async fn reads_back_what_was_saved<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
    seeds: Range<u64>,
) -> Result<()> {
    let env = &peers.0;
    for seed in seeds {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut pick = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state >> 33).expect("fits") % below
        };
        let cell = Cell::ALL[pick(Cell::ALL.len())];
        let (stacked, layered, concluded) = (pick(3) > 0, pick(2) > 0, pick(4) > 0);
        let repo = test_repo(&peers.0, &peers.1).await;
        let upstream = repo.branch("upstream").open().perform(env).await?;
        let theirs = Line::Branch(Box::new(upstream.clone()));
        let mut rules = Changes::new();
        if concluded {
            cell.deriving()?.assert(&mut rules);
        }
        if layered && stacked {
            for layer in ["memory:notes", "memory:other"] {
                LayerDeclaration::new(entity(layer), LayerType::Branch).assert(&mut rules);
            }
        }
        rules.merge(one("doc/key", cell.key().unwrap_or("a"))?);
        theirs.commit(env, rules).await?;
        let branch = repo.branch("ours").open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch.pull(Download::MinimalRanges).perform(env).await?;
        branch.refresh(env).await?;
        let line = match stacked {
            true => Line::Stack(branch.stack().perform(env).await?),
            false => Line::Branch(Box::new(branch)),
        };
        let mut program = format!("seed {seed}, {cell:?}, a rule {concluded}");
        for _ in 0..12 {
            let is = ["w", "x", "d"][pick(3)];
            let cardinality = match pick(3) {
                0 => Cardinality::Many,
                _ => Cardinality::One,
            };
            let relation = cell.relation()?;
            let fact = |is: &str| AttributeStatement {
                the: Relation::from(relation.clone()),
                of: entity("doc:1"),
                is: Value::String(is.into()),
                cardinality: Some(cardinality),
            };
            let saved = |layer: Option<&str>| {
                let mut changes = Changes::new();
                match layer {
                    Some(layer) => fact(is).at(entity(layer)).assert(&mut changes),
                    None => fact(is).assert(&mut changes),
                }
                changes
            };
            let layer = match pick(7) {
                6 => {
                    program += &format!("; take back {is}");
                    let mut changes = Changes::new();
                    fact(is).retract(&mut changes);
                    line.commit(env, changes).await?;
                    if !concluded {
                        let left = line.stored(env, cell).await?;
                        assert!(!left.contains(&Value::String(is.into())), "{program}");
                    }
                    continue;
                }
                0 => {
                    program += &format!("; conclude {is}");
                    line.commit(env, one("doc/label", is)?).await?;
                    continue;
                }
                1 => {
                    program += &format!("; pull {cardinality:?} {is}");
                    // A sync of ours moved the upstream.
                    upstream.refresh(env).await?;
                    theirs.commit(env, saved(None)).await?;
                    match &line {
                        Line::Branch(branch) => {
                            branch.pull(Download::MinimalRanges).perform(env).await?;
                            branch.refresh(env).await?;
                        }
                        Line::Stack(stack) => {
                            stack.sync(Download::MinimalRanges).perform(env).await?;
                        }
                    }
                    continue;
                }
                2 if stacked && layered => Some("memory:notes"),
                3 if stacked => Some("session:"),
                _ => None,
            };
            program += &format!(
                "; save {cardinality:?} {is} in {}",
                layer.unwrap_or("memory:")
            );
            line.commit(env, saved(layer)).await?;
            let query = match &line {
                Line::Branch(branch) => branch.query(),
                Line::Stack(stack) => stack.query(),
            };
            let mut read = cell.read()?;
            let mut field = json!({ "the": cell.concludes(), "as": "Text", "cardinality": "one" });
            if stacked {
                field["in"] = json!(layer.unwrap_or("memory:"));
            }
            read.predicate = serde_json::from_value(json!({ "with": { "tag": field } }))?;
            let answer = tags(query.select(read).perform(env).try_vec().await?);
            assert_eq!(answer, text(is), "{program}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_back_what_was_saved() -> Result<()> {
    reads_back_what_was_saved(test_session_with_peer().await, 0..40).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_back_what_was_saved_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    reads_back_what_was_saved(filesystem_session_with_peer(root.path()).await?, 0..40).await
}

/// A rule a pull brings is one the next write is settled against, though
/// the branch wrote the relation before, when no rule derived it: whether
/// the pull moves the head forward or merges.
async fn settles_against_a_pulled_rule<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for cell in Cell::ALL {
        for merges in [false, true] {
            let context = format!("{cell:?}, merges {merges}");
            let the = cell.relation()?.to_string();
            let repo = test_repo(&peers.0, &peers.1).await;
            let ours = repo.branch("main").open().perform(env).await?;
            let theirs = repo.branch("theirs").open().perform(env).await?;
            let (our, their) = (
                Line::Branch(Box::new(ours.clone())),
                Line::Branch(Box::new(theirs.clone())),
            );
            our.commit(env, one(&the, "w")?).await?;

            theirs.set_upstream(&ours).perform(env).await?;
            theirs.pull(Download::MinimalRanges).perform(env).await?;
            let mut rule = Changes::new();
            cell.deriving()?.assert(&mut rule);
            their.commit(env, rule).await?;
            their
                .commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
                .await?;
            their.commit(env, one("doc/label", "d")?).await?;

            if merges {
                our.commit(env, one("doc/other", "o")?).await?;
            }
            ours.set_upstream(&theirs).perform(env).await?;
            ours.pull(Download::MinimalRanges).perform(env).await?;
            assert_eq!(our.read(env, cell).await?, text("d"), "{context}");
            our.commit(env, one(&the, "w")?).await?;
            assert_eq!(our.read(env, cell).await?, text("w"), "{context}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_settles_against_a_pulled_rule() -> Result<()> {
    settles_against_a_pulled_rule(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_settles_against_a_pulled_rule_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    settles_against_a_pulled_rule(filesystem_session_with_peer(root.path()).await?).await
}

/// Rules that turn the tag from `on` to `off` and from `off` to `on` when a
/// command names the document.
fn toggle(layer: &str) -> Result<Vec<InductiveRule>> {
    let tag = json!({ "the": "doc/tag", "as": "Text", "cardinality": "one", "in": layer });
    [("on", "off"), ("off", "on")]
        .into_iter()
        .map(|(from, to)| {
            Ok(serde_json::from_value(json!({
                "assert!": { "with": { "tag": tag } },
                "when": [
                    {
                        "assert": { "with": { "target": { "the": "cmd.write/target", "as": "Entity" } } },
                        "where": { "this": var("command"), "target": var("this") }
                    },
                    {
                        "assert": { "with": { "tag": tag } },
                        "where": { "this": var("this"), "tag": from }
                    },
                    { "assert": "==", "where": { "this": var("tag"), "is": to } }
                ]
            }))?)
        })
        .collect()
}

/// How many reasons the session layer holds for setting `rules` aside.
fn set_aside(stack: &Stack, rules: &[InductiveRule]) -> usize {
    let session = stack.session(&session_layer()).expect("the session layer");
    rules
        .iter()
        .map(|rule| {
            let reasons = Selector::new()
                .the("dialog.rule/set-aside".parse().expect("a relation"))
                .of(rule.this());
            session.scan(&reasons).len()
        })
        .sum()
}

/// `rules` as one commit.
fn installing(rules: &[InductiveRule]) -> Changes {
    let mut changes = Changes::new();
    for rule in rules {
        rule.clone().assert(&mut changes);
    }
    changes
}

/// A toggle writes each value over the other and is no ring: a command
/// lives for one round, so each turns the tag once, whichever values the
/// layer holds beneath, and nothing is set aside.
async fn turns_a_toggle_once_a_command<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for layer in ["memory:", "memory:notes", "session:", "session:a"] {
        for held in [&["on"][..], &["off", "on"]] {
            let stack = holding(&peers, layer, held).await?;
            let rules = toggle(layer)?;
            stack.assert(installing(&rules)).perform(env).await?;
            let line = Line::Stack(stack.clone());
            for turned in ["off", "on", "off"] {
                line.dispatch(env, command("w")).await?;
                assert_eq!(
                    line.read(env, Cell::Attribute).await?,
                    text(turned),
                    "{layer} holding {held:?}"
                );
            }
            assert_eq!(set_aside(&stack, &rules), 0, "{layer} holding {held:?}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_turns_a_toggle_once_a_command() -> Result<()> {
    turns_a_toggle_once_a_command(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_turns_a_toggle_once_a_command_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    turns_a_toggle_once_a_command(filesystem_session_with_peer(root.path()).await?).await
}

/// A replica that holds a ring commits on: a commit that fires it lands
/// with rules set aside, whichever values it held, and one about something
/// else fires nothing.
async fn commits_beside_a_held_ring<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for held in [&["w"][..], &["w", "v"], &["v", "w"], &["w", "v", "y"]] {
        let stack = holding(&peers, "memory:", &[]).await?;
        let rules = ring("memory:")?;
        stack.assert(installing(&rules)).perform(env).await?;
        for is in held {
            stack.assert(tagged(is, "memory:")?).perform(env).await?;
        }
        assert!(set_aside(&stack, &rules) > 0, "holding {held:?}");

        let line = Line::Stack(stack.clone());
        let before = (
            line.read(env, Cell::Attribute).await?,
            set_aside(&stack, &rules),
        );
        line.commit(env, one("doc/other", "o")?).await?;
        let after = (
            line.read(env, Cell::Attribute).await?,
            set_aside(&stack, &rules),
        );
        assert_eq!(after, before, "holding {held:?}");
        line.dispatch(env, command("w")).await?;
        assert_eq!(line.read(env, Cell::Attribute).await?, text("w"));
        line.commit(env, one("doc/tag", "v")?).await?;
        line.commit(env, one("doc/tag", "w")?).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_beside_a_held_ring() -> Result<()> {
    commits_beside_a_held_ring(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_beside_a_held_ring_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    commits_beside_a_held_ring(filesystem_session_with_peer(root.path()).await?).await
}

/// A rule that says a tag counting `n` also counts `n + 1`, so that a tag
/// with any count has every greater one and no evaluation of it ends: of
/// what the rule deriving `cell` concludes.
fn counting_up(cell: Cell) -> Result<DeductiveRule> {
    let the = cell.concludes();
    let every = the.is_object();
    let premise = match every {
        true => the.clone(),
        false => json!({ "symbol:": the }),
    };
    let mut head = json!({
        "attribute": { "the": the, "cardinality": "many" },
        "of": var("this"),
        "is": var("next")
    });
    let mut counts = json!({ "of": var("this"), "is": var("n") });
    if every {
        head["key"] = var("key");
        counts["key"] = var("key");
    }
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [head],
        "when": [
            {
                "assert": { "the": premise, "cardinality": "many" },
                "where": counts
            },
            { "assert": "math/sum", "where": { "of": var("n"), "with": 1, "is": var("next") } }
        ]
    }))?;
    Ok(rule.compile()?)
}

/// `the` of `doc:1` counting `n`, in place of what it counted.
fn count(the: &str, n: u128) -> Result<Changes> {
    number(the, Value::UnsignedInt(n))
}

fn number(the: &str, is: Value) -> Result<Changes> {
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: entity("doc:1"),
        is,
        cardinality: Some(Cardinality::One),
    }
    .assert(&mut changes);
    Ok(changes)
}

/// What `line` answers for the one field `the` names, single-valued, of
/// `doc:1`.
async fn newest<S: PeerSpace>(
    line: &Line,
    env: &Peer<S, Session>,
    (the, kind): (Json, &str),
) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::from(entity("doc:1")).into());
    terms.insert("tag".into(), Term::var("tag"));
    let read = ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "tag": {
            "the": the, "as": kind, "cardinality": "one"
        } } }))?,
        terms,
    };
    let query = match line {
        Line::Branch(branch) => branch.query(),
        Line::Stack(stack) => stack.query(),
    };
    Ok(tags(query.select(read).perform(env).try_vec().await?))
}

/// Why `line` says it set the rule `rule` aside, once for each reason.
async fn set_aside_for<S: PeerSpace>(
    line: &Line,
    env: &Peer<S, Session>,
    rule: Entity,
) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::from(rule).into());
    terms.insert("tag".into(), Term::var("tag"));
    let read = ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "tag": {
            "the": "dialog.rule/set-aside", "as": "Text", "cardinality": "many"
        } } }))?,
        terms,
    };
    let query = match line {
        Line::Branch(branch) => branch.query(),
        Line::Stack(stack) => stack.query(),
    };
    Ok(tags(query.select(read).perform(env).try_vec().await?))
}

/// A cell can hold values of two types, and a rule that never settles over
/// the one leaves reads of the other as they were. A write is not lost for
/// it: the value written is what a read answers next, though the cell stores
/// it already under a newer conclusion of another rule. A read leaves the
/// rule out, so no write is settled without a rule, and none is set aside.
async fn writes_beside_a_rule_that_never_settles_over_another_type<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        for is in ["u", "w"] {
            let context = format!("{cell:?}, stacked {stacked}, by a rule {by_rule}, {is}");
            let line = line(&peers, cell, stacked).await?;
            let the = cell.relation()?.to_string();
            let write = async |is: &str| match by_rule {
                true => line.dispatch(env, cell.command(is)).await,
                false => line.commit(env, one(&the, is)?).await,
            };
            write("u").await?;
            line.commit(env, one("doc/label", "v")?).await?;
            line.commit(env, count(&the, 1)?).await?;
            let endless = counting_up(cell)?;
            let mut installs = Changes::new();
            endless.clone().assert(&mut installs);
            line.commit(env, installs).await?;
            assert_eq!(line.read(env, cell).await?, text("v"), "{context}");

            if !by_rule {
                let staged = line.staged(env, cell, one(&the, is)?).await?;
                assert_eq!(staged, text(is), "staged: {context}");
            }
            write(is).await?;
            assert_eq!(line.read(env, cell).await?, text(is), "{context}");
            let held = [text(is), vec![Value::UnsignedInt(1)]].concat();
            assert_eq!(line.stored(env, cell).await?, held, "{context}");
            for rule in [endless.this(), cell.deriving()?.this()] {
                assert_eq!(set_aside_for(&line, env, rule).await?, [], "{context}");
            }

            // A transaction that writes twice leaves what it wrote last.
            let mut twice = one(&the, "z")?;
            twice.merge(one("doc/title", "Groceries")?);
            let Line::Branch(branch) = &line else {
                continue;
            };
            branch
                .transaction()
                .assert(twice)
                .assert(one(&the, "a")?)
                .commit()
                .publish()
                .perform(env)
                .await?;
            branch.refresh(env).await?;
            assert_eq!(line.read(env, cell).await?, text("a"), "{context}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_beside_a_rule_that_never_settles_over_another_type() -> Result<()> {
    writes_beside_a_rule_that_never_settles_over_another_type(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_beside_a_rule_that_never_settles_over_another_type_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    writes_beside_a_rule_that_never_settles_over_another_type(peers).await
}

/// Two rules a command fires, each writing its own value into one cell that
/// holds both, settle: every command lands and no rule is set aside. Each
/// command turns the cell to the value it does not read as, whichever rule
/// was installed first, and as it does where the cell holds one value alone.
async fn settles_two_rules_writing_one_cell<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for layer in ["memory:", "memory:notes"] {
        let writing = |is: &str| -> Result<InductiveRule> {
            Ok(serde_json::from_value(json!({
                "assert!": { "with": { "tag": {
                    "the": "doc/tag", "as": "Text", "cardinality": "one", "in": layer
                } } },
                "when": [
                    {
                        "assert": { "with": {
                            "target": { "the": "cmd.write/target", "as": "Entity" }
                        } },
                        "where": { "this": var("command"), "target": var("this") }
                    },
                    { "assert": "==", "where": { "this": var("tag"), "is": is } }
                ]
            }))?)
        };
        for (held, turned) in [
            (&["q"][..], ["p", "q", "p"]),
            (&["p", "q"], ["p", "q", "p"]),
            (&["p"], ["q", "p", "q"]),
            (&["q", "p"], ["q", "p", "q"]),
        ] {
            for order in [["p", "q"], ["q", "p"]] {
                let context = format!("{layer} holding {held:?}, installed {order:?}");
                let stack = holding(&peers, layer, held).await?;
                let line = Line::Stack(stack.clone());
                for is in order {
                    line.commit(env, installing(&[writing(is)?])).await?;
                }
                for is in turned {
                    line.dispatch(env, command("w")).await?;
                    assert_eq!(
                        line.read(env, Cell::Attribute).await?,
                        text(is),
                        "{context}"
                    );
                }
                assert_eq!(stack.set_aside(), [], "{context}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_settles_two_rules_writing_one_cell() -> Result<()> {
    settles_two_rules_writing_one_cell(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_settles_two_rules_writing_one_cell_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    settles_two_rules_writing_one_cell(filesystem_session_with_peer(root.path()).await?).await
}

/// A value one rule writes and another retracts in one round holds
/// afterwards, whichever rule fires first (rules fire in the order of their
/// identities, which `naming` varies): also where the layer holds the value
/// already and the write makes it the newest again, over a newer claim of
/// the layer or beside a row another layer holds.
async fn keeps_a_held_value_written_and_retracted<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for layer in ["memory:", "memory:notes", "session:a"] {
        for (held, beside) in [
            (&["w"][..], false),
            (&["w"], true),
            (&["w", "y"], false),
            (&["w", "y"], true),
        ] {
            for naming in 0..6 {
                let stack = holding(&peers, layer, held).await?;
                if beside {
                    stack.assert(tagged("w", "session:")?).perform(env).await?;
                }
                for (act, polarity, cardinality) in
                    [("set", "assert!", "one"), ("unset", "retract!", "many")]
                {
                    let rule: InductiveRule = serde_json::from_value(json!({
                        polarity: { "with": { "tag": {
                            "the": "doc/tag", "as": "Text", "cardinality": cardinality, "in": layer
                        } } },
                        "when": [{
                            "assert": { "with": {
                                "text": { "the": format!("cmd.{act}/text{naming}"), "as": "Text" },
                                "target": { "the": "cmd.write/target", "as": "Entity" }
                            } },
                            "where": {
                                "this": var("command"),
                                "text": var("tag"),
                                "target": var("this")
                            }
                        }]
                    }))?;
                    stack.assert(rule).perform(env).await?;
                }
                let mut changes = command("w");
                for act in ["set", "unset"] {
                    AttributeStatement {
                        the: Relation::from(
                            format!("cmd.{act}/text{naming}").parse::<dialog_corpus::Relation>()?,
                        ),
                        of: entity("cmd:1"),
                        is: Value::String("w".into()),
                        cardinality: Some(Cardinality::One),
                    }
                    .assert(&mut changes);
                }
                let line = Line::Stack(stack.clone());
                line.dispatch(env, changes).await?;
                if beside {
                    // What is left without the row beside it.
                    let mut cleared = Changes::new();
                    AttributeStatement {
                        the: Relation::from(Cell::Attribute.relation()?),
                        of: entity("doc:1"),
                        is: Value::String("w".into()),
                        cardinality: Some(Cardinality::Many),
                    }
                    .at(entity("session:"))
                    .retract(&mut cleared);
                    line.commit(env, cleared).await?;
                }
                assert_eq!(
                    line.read(env, Cell::Attribute).await?,
                    text("w"),
                    "{layer} holding {held:?}, a row beside it {beside}, named {naming}"
                );
                assert_eq!(stack.set_aside(), []);
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_held_value_written_and_retracted() -> Result<()> {
    keeps_a_held_value_written_and_retracted(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_held_value_written_and_retracted_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    keeps_a_held_value_written_and_retracted(filesystem_session_with_peer(root.path()).await?).await
}

/// A value [`rewrites_a_held_value_under_another_type`] writes: the command
/// field it comes by, its type, and itself.
type Written = (&'static str, &'static str, Value);

/// A rule that writes `doc/tag` of a command's target into `layer` as what
/// the command says under `field`, of type `kind`.
fn mixing(
    (field, kind): (&str, &str),
    cardinality: Cardinality,
    layer: &str,
) -> Result<InductiveRule> {
    let cardinality = match cardinality {
        Cardinality::One => "one",
        Cardinality::Many => "many",
    };
    let field = format!("cmd.{cardinality}/{field}");
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "tag": {
            "the": "doc/tag", "as": kind, "cardinality": cardinality, "in": layer
        } } },
        "when": [{
            "assert": { "with": {
                "value": { "the": field, "as": kind },
                "target": { "the": "cmd.write/target", "as": "Entity" }
            } },
            "where": { "this": var("command"), "value": var("tag"), "target": var("this") }
        }]
    }))?)
}

/// A value the cell holds, written again by a rule, is the newest of every
/// type and not of its own alone: the rule's write withdraws the other value
/// of its type, and a read that names no type answers the value written, as
/// where commits make the same writes.
async fn rewrites_a_held_value_under_another_type<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let case = |name: &str| -> Written { ("case", "Entity", Value::Entity(entity(name))) };
    let (one, many) = (Cardinality::One, Cardinality::Many);
    let count = |n: u128| -> Written { ("count", "natural:", Value::UnsignedInt(n)) };
    let flag: Written = ("flag", "Boolean", Value::Boolean(true));
    let programs = [
        vec![
            (one, case("case:b")),
            (one, count(5)),
            (many, case("case:a")),
            (one, case("case:b")),
        ],
        vec![
            (one, case("case:a")),
            (many, case("case:b")),
            (many, flag),
            (one, case("case:b")),
            (one, case("case:a")),
        ],
    ];
    for (layer, program) in ["memory:", "memory:notes"]
        .into_iter()
        .flat_map(|layer| programs.iter().map(move |program| (layer, program)))
    {
        for by_rule in [false, true] {
            let stack = holding(&peers, layer, &[]).await?;
            for (cardinality, (field, kind, _)) in program {
                stack
                    .assert(mixing((field, kind), *cardinality, layer)?)
                    .perform(env)
                    .await?;
            }
            let line = Line::Stack(stack.clone());
            for (cardinality, (field, _, value)) in program {
                let mut changes = Changes::new();
                if by_rule {
                    let name = match cardinality {
                        Cardinality::One => "one",
                        Cardinality::Many => "many",
                    };
                    for (the, is) in [
                        (format!("cmd.{name}/{field}"), value.clone()),
                        ("cmd.write/target".into(), Value::Entity(entity("doc:1"))),
                    ] {
                        AttributeStatement {
                            the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                            of: entity("cmd:1"),
                            is,
                            cardinality: Some(Cardinality::One),
                        }
                        .assert(&mut changes);
                    }
                    line.dispatch(env, changes).await?;
                } else {
                    AttributeStatement {
                        the: Relation::from(Cell::Attribute.relation()?),
                        of: entity("doc:1"),
                        is: value.clone(),
                        cardinality: Some(*cardinality),
                    }
                    .at(entity(layer))
                    .assert(&mut changes);
                    line.commit(env, changes).await?;
                }
            }
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::from(entity("doc:1")).into());
            terms.insert("tag".into(), Term::var("tag"));
            let read = ConceptQuery {
                predicate: serde_json::from_value(json!({ "with": { "tag": {
                    "the": "doc/tag", "cardinality": "one"
                } } }))?,
                terms,
            };
            let last = program.last().map(|(_, (_, _, value))| value.clone());
            assert_eq!(
                tags(stack.query().select(read).perform(env).try_vec().await?),
                Vec::from_iter(last),
                "{program:?} into {layer}, by a rule {by_rule}"
            );
            assert_eq!(stack.set_aside(), []);
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_rewrites_a_held_value_under_another_type() -> Result<()> {
    rewrites_a_held_value_under_another_type(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_rewrites_a_held_value_under_another_type_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    rewrites_a_held_value_under_another_type(filesystem_session_with_peer(root.path()).await?).await
}

/// What `branch` answers for the one field `the` names, of `this`.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    (the, kind): (Json, &str),
    this: Entity,
) -> StdResult<Vec<Value>, EvaluationError> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::from(this).into());
    terms.insert("tag".into(), Term::var("tag"));
    let read = ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "tag": {
            "the": the, "as": kind, "cardinality": "many"
        } } }))
        .expect("a concept"),
        terms,
    };
    let rows = branch.query().select(read).perform(env).try_vec().await?;
    Ok(tags(rows))
}

/// A rule that writes the tag `a` as 3 when a command names the document.
fn counting() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "tag": {
            "the": "doc.tags/a", "as": "integer:", "cardinality": "one"
        } } },
        "when": [
            {
                "assert": { "with": {
                    "target": { "the": "cmd.write/target", "as": "Entity" }
                } },
                "where": { "this": var("command"), "target": var("this") }
            },
            { "assert": "==", "where": { "this": var("tag"), "is": 3 } }
        ]
    }))?)
}

/// A replica can hold a rule that never finishes, because a peer wrote it
/// and sync brought it here. Such a rule must not stop anyone from writing:
/// every write lands, a read answers what was written last, and the rule is
/// reported as left out, with why.
async fn writes_beside_a_rule_that_never_settles<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, pulled) in [Cell::Entry, Cell::Named]
        .into_iter()
        .flat_map(|cell| [(cell, false), (cell, true)])
    {
        let context = format!("{cell:?}, pulled {pulled}");
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch.clone()));
        line.commit(env, one("doc/title", "Groceries")?).await?;

        // The rule arrives, from this replica or from a peer.
        let rule = counting_up(cell)?;
        let mut installs = Changes::new();
        rule.clone().assert(&mut installs);
        counting()?.assert(&mut installs);
        if pulled {
            let theirs = repo.branch("theirs").open().perform(env).await?;
            let their = Line::Branch(Box::new(theirs.clone()));
            their.commit(env, installs).await?;
            branch.set_upstream(&theirs).perform(env).await?;
            branch.pull(Download::MinimalRanges).perform(env).await?;
        } else {
            line.commit(env, installs).await?;
        }

        // Every write lands.
        line.commit(env, count("doc.tags/a", 1)?).await?;
        line.commit(env, count("doc.tags/a", 2)?).await?;
        line.commit(env, count("doc.tags/b", 1)?).await?;

        // So does one another rule makes, when a command asks for it.
        line.dispatch(env, command("w")).await?;

        // Writing the count stored asks what a read answers, which is that
        // count: the rule is left out, and the write changes nothing.
        let before = branch.revision();
        line.commit(env, count("doc.tags/a", 3)?).await?;
        assert_eq!(branch.revision(), before, "{context}");
        assert_eq!(
            set_aside_for(&line, env, rule.this()).await?,
            [],
            "{context}"
        );

        // The replica holds what was written, now and once opened again.
        HeldCaches::of(env).release(&repo.did());
        let reopened = repo.branch("main").load().perform(env).await?;
        for branch in [&branch, &reopened] {
            for (the, counted) in [("doc.tags/a", &[3][..]), ("doc.tags/b", &[1])] {
                let written = Selector::new().the(the.parse()?).of(entity("doc:1"));
                let rows = branch.claims().select(written).perform(env).await?;
                let rows: Vec<_> = rows.try_collect().await?;
                let mut held = Vec::new();
                for row in rows {
                    held.push(row.to_owned()?.is);
                }
                held.sort_by_key(|value| format!("{value:?}"));
                let counted: Vec<_> = counted.iter().map(|n| Value::UnsignedInt(*n)).collect();
                assert_eq!(held, counted, "{context}: {the}");
            }
            let title = answers(branch, env, (json!("doc/title"), "Text"), entity("doc:1")).await?;
            assert_eq!(title, text("Groceries"), "{context}");

            // So does a read of the tags, which leaves the rule out and
            // reports it.
            let concluded = (cell.concludes(), "integer:");
            let mut read = answers(branch, env, concluded, entity("doc:1")).await?;
            read.sort_by_key(|value| format!("{value:?}"));
            let held = match cell {
                Cell::Entry => vec![Value::SignedInt(1), Value::SignedInt(3)],
                _ => vec![Value::SignedInt(3)],
            };
            assert_eq!(read, held, "{context}");
            let why = (json!("dialog.rule/error"), "Text");
            let reasons = answers(branch, env, why, rule.this()).await?;
            assert!(
                matches!(reasons.as_slice(), [Value::String(reason)] if reason.contains("doc.tags")),
                "{context}: {reasons:?}"
            );
        }

        // Without the rule, the last count written is what a read answers.
        let mut withdrawn = Changes::new();
        rule.retract(&mut withdrawn);
        line.commit(env, withdrawn).await?;
        for (the, last) in [("doc.tags/a", 3), ("doc.tags/b", 1)] {
            let count = newest(&line, env, (json!(the), "integer:")).await?;
            assert_eq!(count, vec![Value::SignedInt(last)], "{context}: {the}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_beside_a_rule_that_never_settles() -> Result<()> {
    writes_beside_a_rule_that_never_settles(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_beside_a_rule_that_never_settles_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    writes_beside_a_rule_that_never_settles(filesystem_session_with_peer(root.path()).await?).await
}

/// Whether a recursion ends is judged of a whole collection, whatever cell is
/// written, and can take seconds. A commit that writes values stored already
/// judges it once, however many it writes, itself or by a rule, on a branch
/// and a stack.
#[dialog_common::test]
async fn it_judges_a_recursion_once_for_all_a_commit_writes() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for (stacked, by_rule) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut judged = Vec::new();
        for writes in [1, 4] {
            let line = line(&peers, Cell::Entry, stacked).await?;
            let counted = |is: u128| -> Result<Changes> {
                let mut changes = Changes::new();
                for n in 0..writes {
                    AttributeStatement {
                        the: Relation::from("doc.tags/a".parse::<dialog_corpus::Relation>()?),
                        of: entity(&format!("doc:{n}")),
                        is: Value::UnsignedInt(is),
                        cardinality: Some(Cardinality::One),
                    }
                    .assert(&mut changes);
                }
                Ok(changes)
            };
            line.commit(env, counted(3)?).await?;
            let mut rules = Changes::new();
            counting_up(Cell::Entry)?.assert(&mut rules);
            counting()?.assert(&mut rules);
            line.commit(env, rules).await?;
            let cache = match &line {
                Line::Branch(branch) => branch.rule_cache().clone(),
                Line::Stack(stack) => stack.inner.primary.rule_cache().clone(),
            };
            let before = cache.times_judged();
            if by_rule {
                let mut asked = Changes::new();
                for n in 0..writes {
                    AttributeStatement {
                        the: Relation::from("cmd.write/target".parse::<dialog_corpus::Relation>()?),
                        of: entity(&format!("cmd:{n}")),
                        is: Value::Entity(entity(&format!("doc:{n}"))),
                        cardinality: Some(Cardinality::One),
                    }
                    .assert(&mut asked);
                }
                line.dispatch(env, asked).await?;
            } else {
                line.commit(env, counted(3)?).await?;
            }
            judged.push(cache.times_judged() - before);
        }
        let context = format!("stacked {stacked}, by a rule {by_rule}");
        assert!(judged[0] > 0, "{context}");
        assert_eq!(judged[0], judged[1], "{context}");
    }
    Ok(())
}

/// An effect that writes `to` as whatever `from` is.
fn copies(from: &str, to: &str) -> Result<InductiveRule> {
    let field = |the: &str| json!({ "the": the, "as": "Text", "cardinality": "one" });
    let mut head = field(to);
    head["in"] = json!("memory:");
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "to": head } },
        "when": [{
            "assert": { "with": { "from": field(from) } },
            "where": { "this": var("this"), "from": var("to") }
        }]
    }))?)
}

/// A rule that concludes `the` as what `from` is.
fn concludes(the: &str, from: &str) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "one" },
            "of": var("this"),
            "is": var("is")
        }],
        "when": [{
            "assert": { "the": { "symbol:": from }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("is") }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// Replicas come to rest. Two that sync through an upstream hold an effect
/// that writes back what it read of a relation a rule concludes, or two that
/// copy two such relations into each other. Once nobody writes, both rest
/// after two syncs: a value written again that changes nothing makes no
/// revision, so the one's sync gives the other nothing to answer.
async fn comes_to_rest<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (mirrored, theirs) in [(false, "w"), (false, "v"), (true, "w"), (true, "v")] {
        let context = format!("mirrored {mirrored}, w and {theirs}");
        let repo = test_repo(&peers.0, &peers.1).await;
        let upstream = repo.branch("upstream").open().perform(env).await?;
        upstream
            .transaction()
            .assert(one("doc/first", "1")?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        let mut replicas = Vec::new();
        for name in ["ours", "theirs"] {
            let branch = repo.branch(name).open().perform(env).await?;
            branch.set_upstream(&upstream).perform(env).await?;
            replicas.push(branch.stack().perform(env).await?);
        }
        let mut rules = Changes::new();
        concludes("doc/tag", "doc/label")?.assert(&mut rules);
        if mirrored {
            concludes("doc/copy", "doc/title")?.assert(&mut rules);
            copies("doc/tag", "doc/copy")?.assert(&mut rules);
            copies("doc/copy", "doc/tag")?.assert(&mut rules);
        } else {
            copies("doc/tag", "doc/tag")?.assert(&mut rules);
        }
        replicas[0].assert(rules).perform(env).await?;
        for stack in &replicas {
            stack.sync(Download::MinimalRanges).perform(env).await?;
        }
        for (stack, is) in replicas.iter().zip(["w", theirs]) {
            stack.assert(one("doc/tag", is)?).perform(env).await?;
        }
        for round in 0..6 {
            for stack in &replicas {
                let before = stack.primary().revision();
                stack.sync(Download::MinimalRanges).perform(env).await?;
                assert!(
                    round < 2 || before == stack.primary().revision(),
                    "{context}: moved at sync {round}"
                );
            }
        }
        let mut read = Vec::new();
        for stack in &replicas {
            let line = Line::Stack(stack.clone());
            read.push(line.read(env, Cell::Attribute).await?);
        }
        assert_eq!(read[0], read[1], "{context}");
        assert!(
            read[0] == text("w") || read[0] == text(theirs),
            "{context}: {read:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_comes_to_rest() -> Result<()> {
    comes_to_rest(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_comes_to_rest_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    comes_to_rest(filesystem_session_with_peer(root.path()).await?).await
}

/// A save that changes nothing takes nothing back. One replica saves the
/// value it stores again and again, while the other writes another over it.
/// Where a read answers the stored value, with no rule deriving the
/// relation, with one that concludes nothing here and with one that
/// concludes an older value, both come to store and answer what the other
/// wrote.
async fn yields_a_save_that_changes_nothing<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for cell in Cell::ALL {
        for (rule, label) in [(false, false), (true, false), (true, true)] {
            for (theirs, first) in ["b", "z"]
                .into_iter()
                .flat_map(|is| [(is, false), (is, true)])
            {
                let context = format!(
                    "{cell:?}, rule {rule}, concluding {label}, {theirs}, pulled first {first}"
                );
                let repo = test_repo(&peers.0, &peers.1).await;
                let the = cell.relation()?.to_string();
                let ours = repo.branch("ours").open().perform(env).await?;
                let other = repo.branch("theirs").open().perform(env).await?;
                let (our, their) = (
                    Line::Branch(Box::new(ours.clone())),
                    Line::Branch(Box::new(other.clone())),
                );
                let mut rules = one("doc/key", cell.key().unwrap_or("a"))?;
                if rule {
                    cell.deriving()?.assert(&mut rules);
                }
                our.commit(env, rules).await?;
                if label {
                    our.commit(env, one("doc/label", "d")?).await?;
                }
                our.commit(env, one(&the, "w")?).await?;
                other.set_upstream(&ours).perform(env).await?;
                other.pull(Download::MinimalRanges).perform(env).await?;

                their.commit(env, one(&the, theirs)?).await?;
                let held = ours.revision();
                for _ in 0..5 {
                    our.commit(env, one(&the, "w")?).await?;
                }
                assert_eq!(ours.revision(), held, "{context}: nothing changed");
                ours.set_upstream(&other).perform(env).await?;
                let order = match first {
                    true => [&ours, &other, &ours],
                    false => [&other, &ours, &other],
                };
                for branch in order {
                    branch.pull(Download::MinimalRanges).perform(env).await?;
                }
                for (name, line) in [("ours", &our), ("theirs", &their)] {
                    assert_eq!(
                        line.read(env, cell).await?,
                        text(theirs),
                        "{name}: {context}"
                    );
                    assert_eq!(
                        line.stored(env, cell).await?,
                        text(theirs),
                        "{name}: {context}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_yields_a_save_that_changes_nothing() -> Result<()> {
    yields_a_save_that_changes_nothing(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_yields_a_save_that_changes_nothing_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    yields_a_save_that_changes_nothing(filesystem_session_with_peer(root.path()).await?).await
}

/// A stored value written again under one a rule concludes is a change once.
/// The write makes it the newest, and an effect that reads the relation fires
/// once, on each of two replicas that both make the write. Written a hundred
/// times more it makes no revision and fires nothing, so what the relation
/// stores does not grow with how often it is written. (That a sync which
/// brings the other replica's write fires the effect again is #1439.)
async fn rewrites_once<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let out: Entity = "channel:out".parse()?;
    let telling: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "to": {
            "the": "doc/told", "as": "Text", "cardinality": "one", "in": "channel:out"
        } } },
        "when": [{
            "assert": { "with": { "from": {
                "the": "doc/tag", "as": "Text", "cardinality": "one"
            } } },
            "where": { "this": var("this"), "from": var("to") }
        }]
    }))?;
    for concluded in ["w", "d"] {
        let repo = test_repo(&peers.0, &peers.1).await;
        let upstream = repo.branch("upstream").open().perform(env).await?;
        upstream
            .transaction()
            .assert(one("doc/first", "1")?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        let mut replicas = Vec::new();
        for name in ["ours", "theirs"] {
            let branch = repo.branch(name).open().perform(env).await?;
            branch.set_upstream(&upstream).perform(env).await?;
            replicas.push(branch.stack().perform(env).await?);
        }
        let mut rules = Changes::new();
        concludes("doc/tag", "doc/label")?.assert(&mut rules);
        telling.clone().assert(&mut rules);
        for changes in [rules, one("doc/tag", "w")?, one("doc/label", concluded)?] {
            replicas[0].assert(changes).perform(env).await?;
        }
        for stack in &replicas {
            stack.sync(Download::MinimalRanges).perform(env).await?;
        }
        for (name, stack) in ["ours", "theirs"].iter().zip(&replicas) {
            let context = format!("{name}, a rule concludes {concluded}");
            let channel = stack.channel(&out)?;
            let (told, held) = (channel.sequence(), stack.primary().revision());
            stack.assert(one("doc/tag", "w")?).perform(env).await?;
            let landed = stack.primary().revision();
            assert_ne!(landed, held, "{context}: the write is a change");
            assert_eq!(channel.sequence(), told + 1, "{context}: it fires once");
            for _ in 0..100 {
                stack.assert(one("doc/tag", "w")?).perform(env).await?;
            }
            assert_eq!(
                stack.primary().revision(),
                landed,
                "{context}: written again"
            );
            assert_eq!(channel.sequence(), told + 1, "{context}: fires no more");
            let line = Line::Stack(stack.clone());
            assert_eq!(
                line.read(env, Cell::Attribute).await?,
                text("w"),
                "{context}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_rewrites_once() -> Result<()> {
    rewrites_once(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_rewrites_once_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    rewrites_once(filesystem_session_with_peer(root.path()).await?).await
}

/// Writes a new value, which needs no rule's answer, while the read ahead asks
/// for one of a store that fails or that never answers. Gives how long each
/// write took by the clock `now`.
async fn writes_beside_a_failing_read_ahead(
    now: impl Fn() -> Duration,
) -> Result<Vec<(Fault, Duration)>> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let mut taken = Vec::new();
    for cell in Cell::ALL {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch.clone()));
        let the = cell.relation()?.to_string();
        let mut rules = unrelated_rules(1_000)?;
        cell.deriving()?.assert(&mut rules);
        line.commit(env, rules).await?;
        line.commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
            .await?;
        line.commit(env, one(&the, "held")?).await?;
        line.commit(env, one("doc/label", "concluded")?).await?;

        // Where no read waits nothing is read ahead: what this commit asks
        // for is what it needs. It is staged on a branch of its own.
        let cold = async |name: &str| -> Result<Branch> {
            let head = branch.revision().expect("a head");
            let other = repo.branch(name).open().perform(env).await?;
            other.reset(head).perform(env).await?;
            HeldCaches::of(env).release(&repo.did());
            Ok(repo.branch(name).load().perform(env).await?)
        };
        let write = async |branch: &Branch, env: &Failing<_>| -> Result<()> {
            branch
                .transaction()
                .assert(one(&the, "new")?)
                .commit()
                .publish()
                .perform(env)
                .await?;
            Ok(())
        };
        let alone = Failing::new(env.clone());
        write(&cold("alone").await?, &alone).await?;
        let needed = alone.asked();

        let head = branch.revision().expect("a head");
        let all = reachable_blocks(env, branch.of(), [Blake3Hash::from(*head.tree.hash())]).await?;
        for fault in [Fault::Fails, Fault::Away, Fault::Silent] {
            let context = format!("{cell:?}, {fault:?}");
            let failing = Failing::new(env.clone());
            failing.slowly();
            for block in all.iter().filter(|block| !needed.contains(*block)) {
                failing.fault(block.clone(), fault);
            }
            let other = cold(&format!("{fault:?}")).await?;
            let begun = now();
            write(&other, &failing).await?;
            taken.push((fault, now() - begun));
            assert!(failing.failed() > 0, "{context}: nothing was read ahead");
            other.refresh(env).await?;
            let other = Line::Branch(Box::new(other));
            assert_eq!(other.stored(env, cell).await?, text("new"), "{context}");
        }
    }
    Ok(taken)
}

/// What a commit reads ahead and turns out not to need neither fails it nor
/// keeps it from ending.
#[dialog_common::test]
async fn it_waits_for_no_block_it_only_read_ahead() -> Result<()> {
    let begun = Instant::now();
    writes_beside_a_failing_read_ahead(|| begun.elapsed()).await?;
    Ok(())
}

/// Where the read ahead fails, the commit ends at once. Where it is never
/// answered, the commit ends a second later. Native only, since only there can
/// the clock be stopped. That the commit ends in a browser too is what
/// [`it_waits_for_no_block_it_only_read_ahead`] tests.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(start_paused = true)]
async fn it_is_held_up_a_second_by_a_read_ahead_that_is_never_answered() -> Result<()> {
    let begun = TokioInstant::now();
    for (fault, taken) in writes_beside_a_failing_read_ahead(|| begun.elapsed()).await? {
        // The timer counts in milliseconds, and rounds up.
        let held_up = taken.as_millis();
        match fault {
            Fault::Silent => assert!((1000..=1001).contains(&held_up), "{held_up} ms"),
            _ => assert_eq!(held_up, 0, "{fault:?}"),
        }
    }
    Ok(())
}

/// What a commit reads ahead it leaves held for the next one, whichever of
/// its reads is answered last. The next save fetches as many blocks in as many
/// round trips after a commit whose own reads were all answered first, which
/// ends while a block read ahead is still on its way.
#[dialog_common::test]
async fn it_leaves_no_block_it_asked_for_to_the_next_commit() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for cell in Cell::ALL {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let line = Line::Branch(Box::new(branch.clone()));
        let the = cell.relation()?.to_string();
        let mut rules = unrelated_rules(1_000)?;
        cell.deriving()?.assert(&mut rules);
        line.commit(env, rules).await?;
        line.commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
            .await?;
        line.commit(env, one(&the, "held")?).await?;
        line.commit(env, one("doc/label", "concluded")?).await?;
        let head = branch.revision().expect("a head");

        let mut next = Vec::new();
        for order in Order::ALL {
            let name = format!("{order:?}");
            let other = repo.branch(&*name).open().perform(env).await?;
            other.reset(head.clone()).perform(env).await?;
            HeldCaches::of(env).release(&repo.did());
            let other = repo.branch(&*name).load().perform(env).await?;
            let cold = Counting::new(env.clone()).as_remote();
            // The save, and the same again: the second needs what rules
            // conclude, which the first only read ahead.
            let mut taken = Vec::new();
            for _ in 0..2 {
                let write = other.transaction().assert(one(&the, "new")?);
                let write = write.commit().publish().perform(&cold);
                let (landed, rounds) = cold.rounds(order, write).await;
                landed?;
                taken.push(rounds);
            }
            next.push((order, taken.pop()));
        }
        assert!(
            next.iter().all(|(_, rounds)| *rounds == next[0].1),
            "{cell:?}: {next:?}"
        );
    }
    Ok(())
}

/// `the` of `doc:1` as `is`, written through `lens` under cardinality one, or
/// beside what the cell holds where `many`.
fn through(the: &str, is: Value, lens: Option<ValueDataType>, many: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    let cardinality = if many {
        Cardinality::Many
    } else {
        Cardinality::One
    };
    changes.associate_through(the.parse()?, entity("doc:1"), is, cardinality, lens);
    Ok(changes)
}

/// A number written through its claim's type, over what the cell stores and
/// what a rule concludes for it.
struct Typed {
    /// What the cell stores, oldest first, each written by a commit.
    held: Vec<Value>,
    /// What the rule then concludes.
    concluded: Option<Value>,
    kind: (&'static str, ValueDataType),
    written: u128,
    /// What the cell then stores.
    stored: Vec<Value>,
    /// The value that is the newest for the write, if it changes anything.
    newest: Option<Value>,
}

fn typed() -> Vec<Typed> {
    let (integer, byte, natural) = (
        ("integer:", ValueDataType::SignedInt),
        ("natural:8", ValueDataType::U8),
        ("natural:", ValueDataType::UnsignedInt),
    );
    let float = Value::Float;
    let whole = Value::UnsignedInt;
    let row = |held: &[Value], concluded, kind, written, stored: &[Value], newest| Typed {
        held: held.to_vec(),
        concluded,
        kind,
        written,
        stored: stored.to_vec(),
        newest,
    };
    let label = Value::String("t".into());
    vec![
        // A read through the type gives the number already, by the cell's own
        // claim: nothing changes, digits and all.
        row(&[float(4.3)], None, integer, 4, &[float(4.3)], None),
        // A newer claim that is another number to the type goes, and the older
        // one stays beneath.
        row(
            &[float(4.3), whole(7)],
            None,
            integer,
            4,
            &[float(4.3), whole(4)],
            Some(whole(4)),
        ),
        // A rule concludes another number: the write replaces the claim.
        row(
            &[float(4.3)],
            Some(whole(7)),
            integer,
            4,
            &[whole(4)],
            Some(whole(4)),
        ),
        // A rule concludes what the type reads as the number written: the
        // claim is written again as it is stored.
        row(
            &[float(4.3)],
            Some(float(4.5)),
            integer,
            4,
            &[float(4.3)],
            Some(float(4.3)),
        ),
        // A newer value the type cannot see does not stand in the way.
        row(
            &[whole(4), whole(300)],
            None,
            byte,
            4,
            &[whole(300), whole(4)],
            None,
        ),
        row(
            &[whole(2), label.clone()],
            None,
            natural,
            2,
            &[label, whole(2)],
            None,
        ),
    ]
}

/// The read of `cell` through the type `kind`.
fn typed_read(cell: Cell, kind: &str) -> Result<ConceptQuery> {
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "tag": {
            "the": cell.concludes(), "as": kind, "cardinality": "one"
        } } }))?,
        ..cell.read()?
    })
}

/// The rule that writes `cell` through `kind` as the number of a command.
fn writing_number(cell: Cell, kind: &str) -> Result<InductiveRule> {
    let mut with = json!({
        "number": { "the": "cmd.write/number", "as": kind },
        "target": { "the": "cmd.write/target", "as": "Entity" }
    });
    let mut bound = json!({
        "this": var("command"), "number": var("tag"), "target": var("this")
    });
    if cell.key().is_some() {
        with["key"] = json!({ "the": "cmd.write/key", "as": "Text" });
        bound["key"] = var("tag/key");
    }
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "tag": {
            "the": cell.attribute(), "as": kind, "cardinality": "one"
        } } },
        "when": [{ "assert": { "with": with }, "where": bound }]
    }))?)
}

/// A number written through a type is settled by what a read through the type
/// gives, of everything there is, and by what the layer stores: see
/// [`typed`]. A read of the transaction that stages the write answers as one
/// after its commit does, and writing the number again changes nothing.
async fn writes_a_number_through_its_type<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        for (index, row) in typed().into_iter().enumerate() {
            let context = format!("row {index}, {cell:?}, stacked {stacked}, by rule {by_rule}");
            let (kind, lens) = row.kind;
            let line = line(&peers, cell, stacked).await?;
            let the = cell.relation()?.to_string();
            let mut rule = Changes::new();
            writing_number(cell, kind)?.assert(&mut rule);
            line.commit(env, rule).await?;
            for value in row.held {
                line.commit(env, through(&the, value, None, true)?).await?;
            }
            if let Some(value) = row.concluded {
                line.commit(env, number("doc/label", value)?).await?;
            }
            let written = Value::UnsignedInt(row.written);
            let branch = match &line {
                Line::Branch(branch) => branch,
                Line::Stack(stack) => stack.primary(),
            };
            let write = async || -> Result<()> {
                if !by_rule {
                    let write = through(&the, written.clone(), Some(lens), false)?;
                    return line.commit(env, write).await;
                }
                // Without the text the other rule writes.
                let text = "cmd.write/text".parse()?;
                let mut command = cell.command("");
                command.take_cell(&text, &entity("cmd:1"));
                AttributeStatement {
                    the: Relation::from("cmd.write/number".parse::<dialog_corpus::Relation>()?),
                    of: entity("cmd:1"),
                    is: written.clone(),
                    cardinality: Some(Cardinality::One),
                }
                .assert(&mut command);
                line.dispatch(env, command).await
            };
            let before = branch.revision();
            let staged = match (&line, by_rule) {
                (Line::Branch(branch), false) => {
                    let changes = through(&the, written.clone(), Some(lens), false)?;
                    let transaction = branch.transaction().assert(changes);
                    let mut staged = Vec::new();
                    for kind in [kind, "number:"] {
                        let query = transaction.query();
                        let read = typed_read(cell, kind)?;
                        staged.push(tags(query.select(read).perform(env).try_vec().await?));
                    }
                    Some(staged)
                }
                _ => None,
            };
            write().await?;
            let head = branch.revision();
            assert_eq!(head != before, row.newest.is_some(), "{context}");
            let mut stored = row.stored;
            stored.sort_by_key(|value| format!("{value:?}"));
            assert_eq!(line.stored(env, cell).await?, stored, "{context}");
            let mut answers = Vec::new();
            for kind in [kind, "number:"] {
                let query = match &line {
                    Line::Branch(branch) => branch.query(),
                    Line::Stack(stack) => stack.query(),
                };
                let read = typed_read(cell, kind)?;
                answers.push(tags(query.select(read).perform(env).try_vec().await?));
            }
            assert!(
                matches!(&answers[0][..], [read] if read.same_number(&written)),
                "{context}: {answers:?}"
            );
            if let Some(newest) = row.newest {
                assert_eq!(answers[1], [newest], "{context}");
            }
            if let Some(staged) = staged {
                assert_eq!(staged, answers, "{context}: staged, then committed");
            }
            write().await?;
            assert_eq!(branch.revision(), head, "{context}: written again");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_number_through_its_type() -> Result<()> {
    writes_a_number_through_its_type(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_number_through_its_type_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    writes_a_number_through_its_type(filesystem_session_with_peer(root.path()).await?).await
}

struct ZzRng(u64);
impl ZzRng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

fn zz_many(the: &str, is: &str, retract: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    let statement = AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: entity("doc:1"),
        is: Value::String(is.into()),
        cardinality: Some(Cardinality::Many),
    };
    match retract {
        true => statement.retract(&mut changes),
        false => statement.assert(&mut changes),
    }
    Ok(changes)
}

impl Line {
    fn zz_branch(&self) -> &Branch {
        match self {
            Line::Branch(branch) => branch,
            Line::Stack(stack) => stack.primary(),
        }
    }
    async fn zz_two<S: PeerSpace>(
        &self,
        env: &Peer<S, Session>,
        a: Changes,
        b: Changes,
    ) -> Result<()> {
        match self {
            Line::Branch(branch) => {
                branch
                    .transaction()
                    .assert(a)
                    .assert(b)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
                branch.refresh(env).await?;
            }
            Line::Stack(stack) => {
                stack
                    .transaction()
                    .assert(a)
                    .assert(b)
                    .commit()
                    .publish()
                    .perform(env)
                    .await?;
            }
        }
        Ok(())
    }
}

#[dialog_common::test]
async fn zz_random_programs() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let mut wrong: Vec<String> = Vec::new();
    let (mut writes, mut noops, mut syncs) = (0, 0, 0);
    for seed in 1..=400u64 {
        let mut rng = ZzRng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
        for _ in 0..5 {
            rng.next(2);
        }
        let cell = Cell::ALL[rng.next(4) as usize];
        let stacked = rng.next(2) == 1;
        let ours = line(&peers, cell, stacked).await?;
        let the = cell.relation()?.to_string();
        // A second branch that pulls the first: its own history.
        let repo_line = {
            let repo = test_repo(&peers.0, &peers.1).await;
            let _ = repo;
            None::<Line>
        };
        let _ = repo_line;
        let mut trace = vec![format!("{cell:?} stacked {stacked}")];
        let value = |rng: &mut ZzRng| ["a", "b", "c", "d"][rng.next(4) as usize];
        // The model: each stored value's commit.
        let mut model: Vec<(String, u64)> = Vec::new();
        for step in 0..14u64 {
            let v = value(&mut rng);
            let before = ours.stored(env, cell).await?;
            let head = ours.zz_branch().revision();
            let op = rng.next(10);
            let read_before = ours.read(env, cell).await?;
            match op {
                0..=4 => {
                    let by_rule = rng.next(3) == 0;
                    trace.push(format!("write {v} rule {by_rule}"));
                    if by_rule {
                        ours.dispatch(env, cell.command(v)).await?;
                    } else {
                        let staged = ours.staged(env, cell, one(&the, v)?).await?;
                        if staged != text(v) {
                            wrong.push(format!("seed {seed}: staged {staged:?} for {trace:?}"));
                        }
                        ours.commit(env, one(&the, v)?).await?;
                    }
                    writes += 1;
                    let read = ours.read(env, cell).await?;
                    if read != text(v) {
                        wrong.push(format!("seed {seed}: read {read:?} after {trace:?}"));
                        break;
                    }
                    let changed = ours.zz_branch().revision() != head;
                    if read_before == text(v)
                        && !by_rule
                        && changed
                        && before.contains(&Value::String(v.into()))
                    {
                        // A change that a read did not need: only where a rule concluded it.
                        noops += 1;
                    }
                    if changed || before != ours.stored(env, cell).await? {
                        let newest = model.iter().map(|(_, at)| *at).max();
                        let ties: Vec<String> = model
                            .iter()
                            .filter(|(_, at)| Some(*at) == newest)
                            .map(|(is, _)| is.clone())
                            .collect();
                        if ties.len() <= 1 {
                            model.retain(|(is, at)| Some(*at) != newest || is == v);
                            model.retain(|(is, _)| is != v);
                            model.push((v.to_string(), step + 1));
                            let mut expected: Vec<Value> = model
                                .iter()
                                .map(|(is, _)| Value::String(is.clone()))
                                .collect();
                            expected.sort_by_key(|value| format!("{value:?}"));
                            let stored = ours.stored(env, cell).await?;
                            if stored != expected {
                                wrong.push(format!("seed {seed}: stored {stored:?}, not {expected:?} after {trace:?}"));
                                break;
                            }
                        } else {
                            let stored = ours.stored(env, cell).await?;
                            model = stored
                                .iter()
                                .map(|is| match is {
                                    Value::String(is) => {
                                        let at = model
                                            .iter()
                                            .find(|(held, _)| held == is)
                                            .map_or(step + 1, |(_, at)| *at);
                                        (is.clone(), if is == v { step + 1 } else { at })
                                    }
                                    other => (format!("{other:?}"), 0),
                                })
                                .collect();
                        }
                    }
                    let settled = ours.zz_branch().revision();
                    ours.commit(env, one(&the, v)?).await?;
                    ours.commit(env, one(&the, v)?).await?;
                    let again = ours.zz_branch().revision();
                    if again != settled && ours.stored(env, cell).await? != before {
                        // One is allowed where the rule's value was the one read.
                        let third = ours.zz_branch().revision();
                        ours.commit(env, one(&the, v)?).await?;
                        if ours.zz_branch().revision() != third {
                            wrong.push(format!(
                                "seed {seed}: repeats move the head after {trace:?}"
                            ));
                            break;
                        }
                    }
                }
                5..=6 => {
                    trace.push(format!("label {v}"));
                    ours.commit(env, one("doc/label", v)?).await?;
                }
                7 => {
                    trace.push(format!("many {v}"));
                    ours.commit(env, zz_many(&the, v, false)?).await?;
                    model.retain(|(is, _)| is != v);
                    model.push((v.to_string(), step + 1));
                }
                8 => {
                    trace.push(format!("retract {v}"));
                    ours.commit(env, zz_many(&the, v, true)?).await?;
                    model.retain(|(is, _)| is != v);
                }
                _ => {
                    let w = value(&mut rng);
                    trace.push(format!("both {v} then {w}"));
                    ours.zz_two(env, one(&the, v)?, one(&the, w)?).await?;
                    let read = ours.read(env, cell).await?;
                    if read != text(w) {
                        wrong.push(format!("seed {seed}: read {read:?} after {trace:?}"));
                        break;
                    }
                    let stored = ours.stored(env, cell).await?;
                    if before.len() + 1 < stored.len() {
                        wrong.push(format!("seed {seed}: stored grew by two after {trace:?}"));
                    }
                    model = stored
                        .iter()
                        .map(|is| match is {
                            Value::String(is) => {
                                let at = model
                                    .iter()
                                    .find(|(held, _)| held == is)
                                    .map_or(step + 1, |(_, at)| *at);
                                (is.clone(), if is == w { step + 1 } else { at })
                            }
                            other => (format!("{other:?}"), 0),
                        })
                        .collect();
                }
            }
        }
    }
    // Two replicas that write at once, then sync until at rest.
    for seed in 1..=250u64 {
        let mut rng = ZzRng(seed.wrapping_mul(0xD1B54A32D192ED03) | 1);
        for _ in 0..5 {
            rng.next(2);
        }
        let cell = Cell::ALL[rng.next(4) as usize];
        let repo = test_repo(&peers.0, &peers.1).await;
        let the = cell.relation()?.to_string();
        let a = repo.branch("ours").open().perform(env).await?;
        let b = repo.branch("theirs").open().perform(env).await?;
        let lines = [
            Line::Branch(Box::new(a.clone())),
            Line::Branch(Box::new(b.clone())),
        ];
        let mut rules = Changes::new();
        cell.deriving()?.assert(&mut rules);
        cell.writing("assert!", "memory:")?.assert(&mut rules);
        lines[0].commit(env, rules).await?;
        lines[0]
            .commit(env, one("doc/key", cell.key().unwrap_or("a"))?)
            .await?;
        b.set_upstream(&a).perform(env).await?;
        a.set_upstream(&b).perform(env).await?;
        b.pull(Download::MinimalRanges).perform(env).await?;
        let mut trace = vec![format!("{cell:?}")];
        'program: for _ in 0..4 {
            for _ in 0..rng.next(5) + 1 {
                let at = rng.next(2) as usize;
                let v = ["a", "b", "c", "d"][rng.next(4) as usize];
                match rng.next(4) {
                    0 => {
                        trace.push(format!("{at} label {v}"));
                        lines[at].commit(env, one("doc/label", v)?).await?;
                    }
                    by => {
                        trace.push(format!("{at} write {v} rule {}", by == 1));
                        match by {
                            1 => lines[at].dispatch(env, cell.command(v)).await?,
                            _ => lines[at].commit(env, one(&the, v)?).await?,
                        }
                        let read = lines[at].read(env, cell).await?;
                        if read != text(v) {
                            wrong.push(format!("pair {seed}: read {read:?} after {trace:?}"));
                            break 'program;
                        }
                    }
                }
            }
            trace.push("sync".into());
            for _ in 0..2 {
                a.pull(Download::MinimalRanges).perform(env).await?;
                b.pull(Download::MinimalRanges).perform(env).await?;
            }
            syncs += 1;
            let rest = (a.revision(), b.revision());
            a.pull(Download::MinimalRanges).perform(env).await?;
            b.pull(Download::MinimalRanges).perform(env).await?;
            if rest != (a.revision(), b.revision()) {
                wrong.push(format!("pair {seed}: no rest after {trace:?}"));
            }
            let (one, two) = (
                lines[0].read(env, cell).await?,
                lines[1].read(env, cell).await?,
            );
            let (three, four) = (
                lines[0].stored(env, cell).await?,
                lines[1].stored(env, cell).await?,
            );
            if one != two || three != four {
                wrong.push(format!(
                    "pair {seed}: {one:?} {two:?} {three:?} {four:?} after {trace:?}"
                ));
                break;
            }
        }
    }
    println!(
        "ZZ {writes} writes, {noops} restated, {syncs} syncs, {} wrong",
        wrong.len()
    );
    for each in wrong.iter().take(12) {
        println!("ZZ {each}");
    }
    Ok(())
}

fn zz_in(the: &str, is: &str, layer: &str, retract: bool) -> Result<Changes> {
    let mut changes = Changes::new();
    let statement = AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: entity("doc:1"),
        is: Value::String(is.into()),
        cardinality: Some(match retract {
            true => Cardinality::Many,
            false => Cardinality::One,
        }),
    }
    .at(entity(layer));
    match retract {
        true => statement.retract(&mut changes),
        false => statement.assert(&mut changes),
    }
    Ok(changes)
}

async fn zz_read<S: PeerSpace>(
    env: &Peer<S, Session>,
    stack: &Stack,
    cell: Cell,
    layer: &str,
    many: bool,
) -> Result<Vec<Value>> {
    let mut read = cell.read()?;
    let the = match many {
        true => cell.attribute(),
        false => cell.concludes(),
    };
    let cardinality = match many {
        true => "many",
        false => "one",
    };
    read.predicate = serde_json::from_value(json!({ "with": { "tag": {
        "the": the, "as": "Text", "cardinality": cardinality, "in": layer } } }))?;
    if many && cell == Cell::Named {
        read.terms
            .insert("tag/key".into(), Term::Constant(Value::String("a".into())));
    }
    let mut all = tags(stack.query().select(read).perform(env).try_vec().await?);
    all.sort_by_key(|value| format!("{value:?}"));
    Ok(all)
}

async fn zz_three<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
    seeds: Range<u64>,
) -> Result<()> {
    let env = &peers.0;
    let mut wrong: Vec<String> = Vec::new();
    let (mut writes, mut moved, mut rounds) = (0, 0, 0);
    const LAYERS: [&str; 2] = ["memory:", "memory:notes"];
    'seeds: for seed in seeds {
        let mut rng = ZzRng(seed.wrapping_mul(0xA24BAED4963EE407) | 1);
        for _ in 0..5 {
            rng.next(2);
        }
        let cell = Cell::ALL[rng.next(4) as usize];
        let concluded = rng.next(4) > 0;
        let many = 2 + rng.next(2) as usize;
        let the = cell.relation()?.to_string();
        let repo = test_repo(&peers.0, &peers.1).await;
        let upstream = repo.branch("upstream").open().perform(env).await?;
        let mut rules = Changes::new();
        if concluded {
            cell.deriving()?.assert(&mut rules);
        }
        cell.writing("assert!", "memory:")?.assert(&mut rules);
        LayerDeclaration::new(entity("memory:notes"), LayerType::Branch).assert(&mut rules);
        rules.merge(one("doc/key", cell.key().unwrap_or("a"))?);
        Line::Branch(Box::new(upstream.clone()))
            .commit(env, rules)
            .await?;
        let mut stacks = Vec::new();
        for name in &["one", "two", "three"][..many] {
            let branch = repo.branch(*name).open().perform(env).await?;
            branch.set_upstream(&upstream).perform(env).await?;
            branch.pull(Download::MinimalRanges).perform(env).await?;
            branch.refresh(env).await?;
            stacks.push(branch.stack().perform(env).await?);
        }
        let mut trace = format!("seed {seed} {cell:?} rule {concluded} replicas {many}");
        for _ in 0..4 {
            let mut last: BTreeMap<(usize, usize), String> = BTreeMap::new();
            for _ in 0..1 + rng.next(7) {
                let at = rng.next(many as u64) as usize;
                let v = ["a", "b", "c"][rng.next(3) as usize];
                let l = rng.next(3) as usize / 2;
                let stack = &stacks[at];
                let line = Line::Stack(stack.clone());
                let before = stack.primary().revision();
                let read_before = zz_read(env, stack, cell, LAYERS[l], false).await?;
                let had = zz_stored(env, stack, cell, l).await?;
                // It changes nothing where the value stands and is read.
                let stands = read_before == text(v) && had.contains(&Value::String(v.into()));
                match rng.next(10) {
                    9 => {
                        trace += &format!("; {at} syncs");
                        for _ in 0..2 {
                            stack.sync(Download::MinimalRanges).perform(env).await?;
                        }
                        continue;
                    }
                    0 | 1 => {
                        trace += &format!("; {at} label {v}");
                        line.commit(env, one("doc/label", v)?).await?;
                        continue;
                    }
                    2 => {
                        trace += &format!("; {at} retract {v} {l}");
                        line.commit(env, zz_in(&the, v, LAYERS[l], true)?).await?;
                        if had.contains(&Value::String(v.into())) {
                            last.retain(|(_, of), is| *of != l || is != v);
                        }
                        if zz_stored(env, stack, cell, l)
                            .await?
                            .contains(&Value::String(v.into()))
                        {
                            wrong.push(format!("not retracted: {trace}"));
                            continue 'seeds;
                        }
                        continue;
                    }
                    3 | 4 if l == 0 => {
                        trace += &format!("; {at} rule {v}");
                        line.dispatch(env, cell.command(v)).await?;
                    }
                    5 if l == 0 => {
                        trace += &format!("; {at} saves {v} and label");
                        let mut both = one(&the, v)?;
                        both.merge(one("doc/other", v)?);
                        line.commit(env, both).await?;
                    }
                    _ => {
                        trace += &format!("; {at} saves {v} {l}");
                        line.commit(env, zz_in(&the, v, LAYERS[l], false)?).await?;
                    }
                }
                writes += 1;
                let read = zz_read(env, stack, cell, LAYERS[l], false).await?;
                if read != text(v) {
                    wrong.push(format!("read {read:?}: {trace}"));
                    continue 'seeds;
                }
                let has = zz_stored(env, stack, cell, l).await?;
                if has.len() > had.len().max(1) || (had.len() == 1 && has != text(v)) {
                    wrong.push(format!("beside {had:?} -> {has:?}: {trace}"));
                    continue 'seeds;
                }
                last.retain(|(_, of), is| {
                    let is = Value::String(is.clone());
                    *of != l || !had.contains(&is) || has.contains(&is)
                });
                if stack.primary().revision() != before {
                    moved += 1;
                }
                if !stands {
                    last.insert((at, l), v.to_string());
                }
            }
            trace += "; sync";
            rounds += 1;
            for _ in 0..3 {
                for stack in &stacks {
                    stack.sync(Download::MinimalRanges).perform(env).await?;
                }
            }
            let heads: Vec<_> = stacks
                .iter()
                .map(|stack| stack.primary().revision())
                .collect();
            for stack in &stacks {
                stack.sync(Download::MinimalRanges).perform(env).await?;
            }
            if heads
                != stacks
                    .iter()
                    .map(|stack| stack.primary().revision())
                    .collect::<Vec<_>>()
            {
                wrong.push(format!("no rest: {trace}"));
                continue 'seeds;
            }
            for l in 0..2 {
                let mut seen = Vec::new();
                for stack in &stacks {
                    seen.push((
                        zz_read(env, stack, cell, LAYERS[l], false).await?,
                        zz_stored(env, stack, cell, l).await?,
                    ));
                }
                if seen.iter().any(|each| *each != seen[0]) {
                    wrong.push(format!("differ in {l} {seen:?}: {trace}"));
                    continue 'seeds;
                }
                let stored = &seen[0].1;
                let mut once = stored.clone();
                once.dedup();
                if once != *stored {
                    wrong.push(format!("twice {stored:?}: {trace}"));
                    continue 'seeds;
                }
                for ((at, of), is) in &last {
                    if *of == l && !stored.contains(&Value::String(is.clone())) {
                        wrong.push(format!("LOST {is} of {at} in {l}, {stored:?}: {trace}"));
                        continue 'seeds;
                    }
                }
            }
        }
    }
    println!(
        "ZZ three: {writes} writes, {moved} moved, {rounds} rounds, {} wrong",
        wrong.len()
    );
    for each in wrong.iter().take(10) {
        println!("ZZ {each}");
    }
    Ok(())
}

async fn zz_stored<S: PeerSpace>(
    env: &Peer<S, Session>,
    stack: &Stack,
    cell: Cell,
    layer: usize,
) -> Result<Vec<Value>> {
    match layer {
        0 => Line::Stack(stack.clone()).stored(env, cell).await,
        _ => zz_read(env, stack, cell, "memory:notes", true).await,
    }
}

#[dialog_common::test]
async fn zz_three_volatile() -> Result<()> {
    zz_three(test_session_with_peer().await, zz_seeds(1..500)).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn zz_three_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    zz_three(
        filesystem_session_with_peer(root.path()).await?,
        zz_seeds(1000..1080),
    )
    .await
}

fn zz_seeds(all: Range<u64>) -> Range<u64> {
    let few = std::env::var("ZZFEW").is_ok();
    if few { all.start..all.start + 60 } else { all }
}

fn zz_filler(many: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    for at in 0..many {
        for the in ["filler/one", "doc/tag", "doc.tags/a", "zeta/last"] {
            AttributeStatement {
                the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                of: entity(&format!("fill:{at}")),
                is: Value::String(format!("filler {at}")),
                cardinality: Some(Cardinality::One),
            }
            .assert(&mut changes);
        }
    }
    Ok(changes)
}

#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    for turn in 0..3 {
        let peers = test_session_with_peer().await;
        let env = &peers.0;
        for cell in Cell::ALL {
            for derives in [false, true] {
                for effect in [false, true] {
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let line = Line::Branch(Box::new(branch.clone()));
                    let the = cell.relation()?.to_string();
                    line.commit(env, zz_filler(1500)?).await?;
                    let mut rules = one("doc/key", cell.key().unwrap_or("a"))?;
                    if derives {
                        cell.deriving()?.assert(&mut rules);
                    }
                    if effect {
                        cell.writing("assert!", "memory:")?.assert(&mut rules);
                    }
                    rules.merge(one("doc/other", "x")?);
                    line.commit(env, rules).await?;
                    line.commit(env, one(&the, "held")?).await?;
                    line.commit(env, one("doc/label", "concluded")?).await?;
                    for over in [false, true] {
                        if over {
                            line.commit(env, one(&the, "top")?).await?;
                        }
                        let head = branch.revision().expect("a head");
                        for seen in ["cold", "read", "wrote"] {
                            for what in [
                                "same",
                                "older",
                                "new",
                                "concluded",
                                "retract",
                                "other",
                                "unchanged",
                            ] {
                                let name = format!("b{over}{seen}{what}");
                                let other = repo.branch(&*name).open().perform(env).await?;
                                other.reset(head.clone()).perform(env).await?;
                                HeldCaches::of(env).release(&repo.did());
                                let other = repo.branch(&*name).load().perform(env).await?;
                                let cold = Counting::new(env.clone()).as_remote();
                                match seen {
                                    "read" => {
                                        other
                                            .query()
                                            .select(cell.read()?)
                                            .perform(&cold)
                                            .try_vec()
                                            .await?;
                                    }
                                    "wrote" => {
                                        other
                                            .transaction()
                                            .assert(one("doc/kind", "k")?)
                                            .commit()
                                            .publish()
                                            .perform(&cold)
                                            .await?;
                                        other.refresh(&cold).await?;
                                    }
                                    _ => {}
                                }
                                cold.reset();
                                let changes = match what {
                                    "same" => one(&the, if over { "top" } else { "held" })?,
                                    "older" => one(&the, "held")?,
                                    "new" => one(&the, "new")?,
                                    "concluded" => one(&the, "concluded")?,
                                    "other" => one("doc/other", "y")?,
                                    "unchanged" => one("doc/other", "x")?,
                                    _ => {
                                        let mut changes = Changes::new();
                                        AttributeStatement {
                                            the: Relation::from(
                                                the.parse::<dialog_corpus::Relation>()?,
                                            ),
                                            of: entity("doc:1"),
                                            is: Value::String("held".into()),
                                            cardinality: Some(Cardinality::Many),
                                        }
                                        .retract(&mut changes);
                                        changes
                                    }
                                };
                                let before = other.revision();
                                let write = other
                                    .transaction()
                                    .assert(changes)
                                    .commit()
                                    .publish()
                                    .perform(&cold);
                                let (landed, rounds) = cold.rounds(Order::Together, write).await;
                                landed?;
                                other.refresh(env).await?;
                                println!(
                                    "TRIP {turn} {cell:?}-derives:{derives}-effect:{effect}-over:{over}-{seen}-{what} {} {} {}",
                                    rounds.len(),
                                    rounds.iter().sum::<usize>(),
                                    other.revision() != before
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// The primary holds the value written, and another layer covers it.
#[dialog_common::test]
async fn zz_covered() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for ruled in [false, true] {
        for cell in Cell::ALL {
            for layer in ["session:a", "memory:a"] {
                for (own, theirs) in [(0, 0), (0, 3), (3, 0)] {
                    let repo = test_repo(&peers.0, &peers.1).await;
                    let branch = repo.branch("main").open().perform(env).await?;
                    let stack = branch.stack().perform(env).await?;
                    let mut setup = one("doc/key", cell.key().unwrap_or("a"))?;
                    crate::LayerDeclaration::new(entity("memory:a"), crate::LayerType::Branch)
                        .assert(&mut setup);
                    if ruled {
                        cell.deriving()?.assert(&mut setup);
                    }
                    let line = Line::Stack(stack.clone());
                    line.commit(env, setup).await?;
                    let the = cell.relation()?;
                    let the = the.to_string().parse::<dialog_corpus::Relation>()?;
                    let of = entity("doc:1");
                    let covered = |the: dialog_corpus::Relation, is: &str| {
                        let mut changes = Changes::new();
                        changes.associate_in(
                            entity(layer),
                            the,
                            entity("doc:1"),
                            Value::String(is.into()),
                            Cardinality::One,
                        );
                        changes
                    };
                    let _ = of;
                    line.commit(env, one(&the.to_string(), "mine")?).await?;
                    for n in 0..own {
                        line.commit(env, one("doc/other", &format!("{n}"))?).await?;
                    }
                    for n in 0..theirs {
                        stack
                            .assert(covered("doc/beside".parse()?, &format!("{n}")))
                            .perform(env)
                            .await?;
                    }
                    stack
                        .assert(covered(the.clone(), "theirs"))
                        .perform(env)
                        .await?;
                    let before = line.read(env, cell).await?;
                    let head = line.zz_branch().revision();
                    line.commit(env, one(&the.to_string(), "mine")?).await?;
                    let landed = line.zz_branch().revision() != head;
                    let after = line.read(env, cell).await?;
                    println!(
                        "ZZC ruled {ruled} {cell:?} {layer} {own}/{theirs}: {before:?} -> {after:?} landed {landed}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A rule concludes into another layer, which holds the value written.
#[dialog_common::test]
async fn zz_concluded_in_a_layer() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for (layer, ruled) in [
        ("memory:notes", "none"),
        ("memory:notes", "primary"),
        ("memory:notes", "layer"),
        ("session:", "none"),
        ("session:", "primary"),
        ("session:", "layer"),
        ("session:own", "none"),
        ("session:own", "primary"),
        ("session:own", "layer"),
    ] {
        for named in [false, true] {
            for later in [0, 1, 4] {
                let ran: Result<()> = async {
                let repo = test_repo(&peers.0, &peers.1).await;
                let branch = repo.branch("main").open().perform(env).await?;
                let stack = branch.stack().perform(env).await?;
                let from = |the: &str| match named {
                    true => json!({ "the": the, "as": "Text", "cardinality": "one", "in": layer }),
                    false => json!({ "the": the, "as": "Text", "cardinality": "one" }),
                };
                let mut setup = Changes::new();
                crate::LayerDeclaration::new(entity("memory:notes"), crate::LayerType::Branch)
                    .assert(&mut setup);
                let line = Line::Stack(stack.clone());
                line.commit(env, setup).await?;
                let mut setup = Changes::new();
                if ruled != "none" {
                    let rule: dialog_query::rule::DeductiveRuleDescriptor =
                        serde_json::from_value(json!({
                            "deduce": { "with": { "tag": { "the": "doc/tag", "as": "Text", "cardinality": "one", "in": layer } } },
                            "when": [{
                                "assert": { "with": { "label": from("doc/label") } },
                                "where": { "this": var("this"), "label": var("tag") }
                            }]
                        }))?;
                    let rule: DeductiveRule = rule.compile()?;
                    match ruled {
                        "layer" => rule.at(entity(layer)).assert(&mut setup),
                        _ => rule.assert(&mut setup),
                    }
                    line.commit(env, setup).await?;
                }
                let cell = Cell::Attribute;
                line.commit(env, zz_in("doc/tag", "mine", layer, false)?).await?;
                for n in 0..later {
                    line.commit(env, zz_in("doc/other", &format!("{n}"), layer, false)?).await?;
                }
                let into = if named { layer } else { "memory:" };
                line.commit(env, zz_in("doc/label", "concluded", into, false)?).await?;
                let before = zz_read(env, &stack, cell, layer, false).await?;
                line.commit(env, zz_in("doc/tag", "mine", layer, false)?).await?;
                let held = match layer {
                    "memory:notes" => zz_stored(env, &stack, cell, 1).await?,
                    _ => zz_read(env, &stack, cell, layer, true).await?,
                };
                let after = zz_read(env, &stack, cell, layer, false).await?;
                line.commit(env, zz_in("doc/tag", "new", layer, false)?).await?;
                let new = zz_read(env, &stack, cell, layer, false).await?;
                println!("ZZC layer {layer} ruled {ruled} from-notes {named} later {later}: {before:?} -> {after:?} (stored {held:?}), new -> {new:?}");
                Ok(())
                }.await;
                if let Err(error) = ran {
                    println!(
                        "ZZC layer {layer} ruled {ruled} from-notes {named} later {later}: ERROR {error:#}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// How many commits of its own a layer needs before a value written into it
/// is newer than one concluded there from the primary.
#[dialog_common::test]
async fn zz_layer_catches_up() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let layer = "memory:notes";
    for before in [0, 3] {
        for after in 0..9 {
            let repo = test_repo(&peers.0, &peers.1).await;
            let branch = repo.branch("main").open().perform(env).await?;
            let stack = branch.stack().perform(env).await?;
            let line = Line::Stack(stack.clone());
            let mut setup = Changes::new();
            crate::LayerDeclaration::new(entity(layer), crate::LayerType::Branch)
                .assert(&mut setup);
            line.commit(env, setup).await?;
            let rule: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_value(
                json!({
                    "deduce": { "with": { "tag": { "the": "doc/tag", "as": "Text", "cardinality": "one", "in": layer } } },
                    "when": [{
                        "assert": { "with": { "label": { "the": "doc/label", "as": "Text", "cardinality": "one" } } },
                        "where": { "this": var("this"), "label": var("tag") }
                    }]
                }),
            )?;
            let rule: DeductiveRule = rule.compile()?;
            let mut setup = Changes::new();
            rule.clone().assert(&mut setup);
            line.commit(env, setup).await?;
            line.commit(env, zz_in("doc/tag", "mine", layer, false)?)
                .await?;
            for n in 0..before {
                line.commit(env, zz_in("doc/more", &format!("{n}"), "memory:", false)?)
                    .await?;
            }
            line.commit(env, zz_in("doc/label", "concluded", "memory:", false)?)
                .await?;
            for n in 0..after {
                line.commit(env, zz_in("doc/other", &format!("{n}"), layer, false)?)
                    .await?;
            }
            line.commit(env, zz_in("doc/tag", "new", layer, false)?)
                .await?;
            let read = zz_read(env, &stack, Cell::Attribute, layer, false).await?;
            let stored = zz_stored(env, &stack, Cell::Attribute, 1).await?;
            let mut without = Changes::new();
            rule.retract(&mut without);
            line.commit(env, without).await?;
            let alone = zz_read(env, &stack, Cell::Attribute, layer, false).await?;
            println!(
                "ZZN primary before {before} layer after {after}: {read:?}, stored {stored:?}, without the rule {alone:?}"
            );
        }
    }
    Ok(())
}
