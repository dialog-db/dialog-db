//! A single-valued write of a collection's entry is settled against what
//! rules conclude for the entry, as a write of a plain relation is against
//! what rules conclude for the relation: no write is lost, and what it
//! withdraws is the claim a read of the entry returns.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Selector, Statement as _, Value};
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
use std::result::Result as StdResult;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Failing, test_repo};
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
        let rule: DeduceDescriptor =
            serde_json::from_value(json!({ "deduce": [head], "when": when }))?;
        Ok(rule.compile()?)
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
        assert_eq!(
            line.stored(env, cell).await?,
            [text("u"), text("w")].concat(),
            "{context}"
        );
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

/// A write that succeeds a value a rule concludes withdraws no stored
/// claim.
async fn withdraws_no_claim_for_a_derived_one<S: PeerSpace>(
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
        assert_eq!(
            line.stored(env, cell).await?,
            [text("w"), text("x")].concat(),
            "{context}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_no_claim_for_a_derived_one() -> Result<()> {
    withdraws_no_claim_for_a_derived_one(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_no_claim_for_a_derived_one_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    withdraws_no_claim_for_a_derived_one(filesystem_session_with_peer(root.path()).await?).await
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
                        let cold = Counting::new(env.clone());
                        let write = stack
                            .transaction()
                            .dispatch(command("w"))
                            .commit()
                            .publish();
                        let (landed, read) = cold.in_rounds(write.perform(&cold)).await;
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
            let cold = Counting::new(env.clone());
            let write = branch
                .transaction()
                .assert(one(the, "w")?)
                .commit()
                .publish();
            let (landed, rounds) = cold.in_rounds(write.perform(&cold)).await;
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
    let mut changes = Changes::new();
    AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: entity("doc:1"),
        is: Value::UnsignedInt(n),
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
/// it already under a newer conclusion of another rule, and no stored claim
/// is withdrawn. The rule that raised is the one reported, not the rule
/// beside it.
async fn writes_beside_a_rule_that_raises_over_another_type<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for (cell, stacked, by_rule) in programs() {
        for (is, left) in [("u", &["u"][..]), ("w", &["u", "w"])] {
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
            let raising = counting_up(cell)?;
            let mut installs = Changes::new();
            raising.clone().assert(&mut installs);
            line.commit(env, installs).await?;
            assert_eq!(line.read(env, cell).await?, text("v"), "{context}");

            if !by_rule {
                let staged = line.staged(env, cell, one(&the, is)?).await?;
                assert_eq!(staged, text(is), "staged: {context}");
            }
            write(is).await?;
            assert_eq!(line.read(env, cell).await?, text(is), "{context}");
            let mut held: Vec<_> = left.iter().flat_map(|is| text(is)).collect();
            held.push(Value::UnsignedInt(1));
            assert_eq!(line.stored(env, cell).await?, held, "{context}");
            assert_eq!(set_aside_for(&line, env, raising.this()).await?.len(), 1);
            let beside = cell.deriving()?.this();
            assert_eq!(set_aside_for(&line, env, beside).await?, [], "{context}");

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
async fn it_writes_beside_a_rule_that_raises_over_another_type() -> Result<()> {
    writes_beside_a_rule_that_raises_over_another_type(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_beside_a_rule_that_raises_over_another_type_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    writes_beside_a_rule_that_raises_over_another_type(peers).await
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
/// every write lands, as a claim beside those the replica stores, and the
/// replica says which rule it wrote without, and why. Once the rule is
/// withdrawn, a read answers what was written last.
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

        // The replica says which rule it wrote without, and why.
        let reasons = answers(
            &branch,
            env,
            (json!("dialog.rule/set-aside"), "Text"),
            rule.this(),
        )
        .await?;
        assert!(
            matches!(
                reasons.as_slice(),
                [Value::String(reason)] if reason.contains("did not converge")
                    && reason.contains("doc.tags")
            ),
            "{context}: {reasons:?}"
        );

        // The replica holds what was written, now and once opened again.
        HeldCaches::of(env).release(&repo.did());
        let reopened = repo.branch("main").load().perform(env).await?;
        for branch in [&branch, &reopened] {
            for (the, counted) in [("doc.tags/a", &[1, 2, 3][..]), ("doc.tags/b", &[1])] {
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

            // A read of the tags still fails: it asks for what the rule
            // concludes, which has no end.
            let tags = (cell.concludes(), "integer:");
            let read = answers(branch, env, tags, entity("doc:1")).await;
            assert!(
                matches!(read, Err(EvaluationError::FixpointDivergence { .. })),
                "{context}: {read:?}"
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

/// Whether a rule settles is asked of a whole collection, whatever cell is
/// written, and takes every round the engine allows. A commit asks it once
/// for a rule, and once more where another rule derives the collection too,
/// to tell which of them it is: however many entries it writes, itself or
/// by a rule, over however many the collection holds.
#[dialog_common::test]
async fn it_asks_once_a_commit_whether_a_rule_settles() -> Result<()> {
    use crate::repository::branch::transaction::RAISED;

    let peers = test_session_with_peer().await;
    let env = &peers.0;
    for (by_rule, beside) in [(false, false), (false, true), (true, false), (true, true)] {
        for writes in [1, 6] {
            let context = format!("by a rule {by_rule}, beside {beside}, {writes} writes");
            let repo = test_repo(&peers.0, &peers.1).await;
            let branch = repo.branch("main").open().perform(env).await?;
            let line = Line::Branch(Box::new(branch.clone()));
            let mut rules = Changes::new();
            let raising = counting_up(Cell::Entry)?;
            raising.clone().assert(&mut rules);
            counting()?.assert(&mut rules);
            if beside {
                Cell::Entry.deriving()?.assert(&mut rules);
            }
            line.commit(env, count("doc.tags/a", 1)?).await?;
            line.commit(env, rules).await?;

            let mut written = Changes::new();
            for n in 0..writes {
                let (the, of, is) = match by_rule {
                    true => (
                        "cmd.write/target",
                        format!("cmd:{n}"),
                        Value::Entity(entity(&format!("doc:{n}"))),
                    ),
                    false => ("doc.tags/a", format!("doc:{n}"), Value::UnsignedInt(3)),
                };
                AttributeStatement {
                    the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                    of: entity(&of),
                    is,
                    cardinality: Some(Cardinality::One),
                }
                .assert(&mut written);
            }
            let before = RAISED.with(|raised| raised.get());
            match by_rule {
                true => line.dispatch(env, written).await?,
                false => line.commit(env, written).await?,
            }
            let asked = RAISED.with(|raised| raised.get()) - before;
            assert_eq!(asked, 1 + usize::from(beside), "{context}");

            for n in 0..writes {
                let selector = Selector::new()
                    .the("doc.tags/a".parse()?)
                    .of(entity(&format!("doc:{n}")));
                let rows = branch.claims().select(selector).perform(env).await?;
                let rows: Vec<_> = rows.try_collect().await?;
                let mut held = Vec::new();
                for row in rows {
                    held.push(row.to_owned()?.is);
                }
                assert!(held.contains(&Value::UnsignedInt(3)), "{context}: {held:?}");
            }
            assert_eq!(
                set_aside_for(&line, env, raising.this()).await?.len(),
                1,
                "{context}"
            );
        }
    }
    Ok(())
}
