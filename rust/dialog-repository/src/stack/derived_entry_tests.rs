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
use crate::helpers::{Failing, test_repo};
use crate::{
    Branch, CommitError, Download, HeldCaches, LayerDeclaration, LayerType, Stack, session_layer,
};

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
        false => Line::Branch(Box::new(branch)),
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
    for layer in ["memory:", "memory:notes"] {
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
    for layer in ["memory:", "memory:notes"] {
        for held in [&[][..], &["w", "v", "y"], &["v", "w", "y"]] {
            let stack = holding(&peers, layer, held).await?;
            let rules = ring(layer)?;
            let mut changes = Changes::new();
            for rule in rules.clone() {
                rule.assert(&mut changes);
            }
            stack.assert(changes).perform(env).await?;
            let line = Line::Stack(stack.clone());
            line.dispatch(env, command("w")).await?;
            let session = stack.session(&session_layer()).expect("the session layer");
            let aside: usize = rules
                .iter()
                .map(|rule| {
                    let reasons = Selector::new()
                        .the("dialog.rule/set-aside".parse().expect("a relation"))
                        .of(rule.this());
                    session.scan(&reasons).len()
                })
                .sum();
            assert_eq!(aside, 1, "{layer} holding {held:?}");
            assert_eq!(line.read(env, Cell::Attribute).await?, text("w"));
        }
        for held in [["w", "v"], ["v", "w"]] {
            let stack = holding(&peers, layer, &held).await?;
            let before = stack.primary().revision();
            let mut changes = Changes::new();
            for rule in ring(layer)? {
                rule.assert(&mut changes);
            }
            let refused = stack.assert(changes).perform(env).await;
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
    for cell in [Cell::Attribute, Cell::Entry] {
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

/// A rule a pull brings is one the next write is settled against, though
/// the branch wrote the relation before, when no rule derived it: whether
/// the pull moves the head forward or merges.
async fn settles_against_a_pulled_rule<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    for cell in [Cell::Attribute, Cell::Entry] {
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
            their.commit(env, one("doc/key", "a")?).await?;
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
