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
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, LayerDeclaration, LayerType, Stack};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The relation a program writes: an attribute, or an entry of a keyed
/// collection.
#[derive(Debug, Clone, Copy)]
enum Cell {
    Attribute,
    Entry,
}

impl Cell {
    fn relation(self) -> Result<dialog_corpus::Relation> {
        Ok(match self {
            Cell::Attribute => "doc/tag",
            Cell::Entry => "doc.tags/a",
        }
        .parse()?)
    }

    /// The attribute a rule names the relation by.
    fn attribute(self) -> Json {
        match self {
            Cell::Attribute => json!("doc/tag"),
            Cell::Entry => json!({ "domain": "doc.tags", "keyed": "dictionary" }),
        }
    }

    /// A rule deriving the relation from facts no program writes, so that a
    /// write of it is settled against what every layer holds.
    fn deriving(self) -> Result<DeductiveRule> {
        let mut head = json!({
            "attribute": { "the": self.attribute(), "cardinality": "one" },
            "of": var("this"),
            "is": var("label")
        });
        let mut when = vec![json!({
            "assert": { "the": { "symbol:": "doc/label" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("label") }
        })];
        if let Cell::Entry = self {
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
        if let Cell::Entry = self {
            terms.insert("tag/key".into(), Term::Constant(Value::String("a".into())));
        }
        Ok(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": { "tag": {
                "the": self.attribute(), "as": "Text", "cardinality": "one"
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
        if let Cell::Entry = self {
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

/// The command that has [`Cell::writing`] write `text`.
fn command(text: &str) -> Changes {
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
        .is("a".to_string())
        .assert(&mut changes);
    changes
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
    Branch(Branch),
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
    [Cell::Attribute, Cell::Entry]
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
        false => Line::Branch(branch),
    };
    let mut rules = Changes::new();
    cell.deriving()?.assert(&mut rules);
    cell.writing("assert!", "memory:")?.assert(&mut rules);
    line.commit(session, rules).await?;
    line.commit(session, one("doc/key", "a")?).await?;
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
            true => line.dispatch(env, command("w")).await,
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
            true => line.dispatch(env, command("w")).await?,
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
    for (layer, by_rule) in ["memory:", "memory:notes"]
        .into_iter()
        .flat_map(|layer| [(layer, false), (layer, true)])
    {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let stack = branch.stack().perform(env).await?;
        let notes = LayerDeclaration::new(entity("memory:notes"), LayerType::Branch);
        stack.assert(notes).perform(env).await?;
        stack
            .assert(Cell::Attribute.writing("assert!", layer)?)
            .perform(env)
            .await?;
        let write = |is: &str, cardinality| -> Result<Changes> {
            let mut changes = Changes::new();
            AttributeStatement {
                the: Relation::from(Cell::Attribute.relation()?),
                of: entity("doc:1"),
                is: Value::String(is.into()),
                cardinality: Some(cardinality),
            }
            .at(entity(layer))
            .assert(&mut changes);
            Ok(changes)
        };
        for held in ["w", "y"] {
            let held = write(held, Cardinality::Many)?;
            stack.assert(held).perform(env).await?;
        }
        let line = Line::Stack(stack.clone());
        assert_eq!(line.read(env, Cell::Attribute).await?, text("y"));
        match by_rule {
            true => line.dispatch(env, command("w")).await?,
            false => line.commit(env, write("w", Cardinality::One)?).await?,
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
