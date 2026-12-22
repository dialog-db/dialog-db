//! A read whose `in` is a variable nothing binds answers for each layer
//! what the read naming that layer answers: a many-valued one a row a
//! claim and layer, a single-valued one a row a layer. Which layer was
//! written first, and which claims another layer holds, changes none of
//! it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::history::HistorySelector;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Premise,
    Proposition, Term,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{LayerDeclaration, LayerType, Stack, memory_layer};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

/// The layers the tests write into, the primary first.
fn layers() -> Vec<Entity> {
    vec![
        memory_layer(),
        entity("memory:notes"),
        entity("session:a"),
        entity("session:b"),
    ]
}

/// `doc/tag` of `doc:1`, with the value and the layer variables, read as
/// `cardinality`, in `layer`: a constant or a blank one binds no variable to
/// select.
fn tags(cardinality: Cardinality, layer: Term<Entity>) -> Result<PremiseQuery> {
    let read = AttributeQuery::new(
        Term::<Relation>::from(Relation::from(
            "doc/tag".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(entity("doc:1")),
        Term::<Any>::from(&Term::<String>::var("tag")),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(layer.clone());
    let selected: &[&str] = match layer {
        Term::Variable { name: Some(_), .. } => &["tag", "layer"],
        _ => &["tag"],
    };
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::from(read))],
        selected.iter().copied(),
    )?)
}

/// `rows`, each as `tag/layer`, sorted. A row of a read naming its layer
/// binds no variable for it, and is given `layer`.
fn spelled(rows: &[PremiseRow], layer: Option<&Entity>) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            let tag = match row.get("tag") {
                Some(Value::String(tag)) => tag.clone(),
                other => format!("{other:?}"),
            };
            let layer = match (layer, row.get("layer")) {
                (Some(layer), _) => layer.to_string(),
                (None, Some(Value::Entity(layer))) => layer.to_string(),
                (None, other) => format!("{other:?}"),
            };
            format!("{tag}/{layer}")
        })
        .collect();
    rows.sort();
    rows
}

/// What the read binding each row's layer answers.
async fn free<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    cardinality: Cardinality,
) -> Result<Vec<String>> {
    let query = tags(cardinality, Term::var("layer"))?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(spelled(&rows, None))
}

/// What a read naming each layer in turn answers, together.
async fn named<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    cardinality: Cardinality,
) -> Result<Vec<String>> {
    let mut answers = Vec::new();
    for layer in layers() {
        let query = tags(cardinality, Term::Constant(Value::Entity(layer.clone())))?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        answers.extend(spelled(&rows, Some(&layer)));
    }
    answers.sort();
    Ok(answers)
}

/// `doc/tag` of `doc:1` as `tag`, asserted into `layer` or retracted from
/// it.
fn tagged(tag: &str, layer: &str, asserted: bool) -> Changes {
    let mut changes = Changes::new();
    let row = dialog_query::the!("doc/tag")
        .of(entity("doc:1"))
        .is(tag.to_string())
        .at(entity(layer));
    if asserted {
        row.assert(&mut changes);
    } else {
        row.retract(&mut changes);
    }
    changes
}

/// A stack on a fresh repository whose primary declares `memory:notes`.
async fn stack<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>)) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:notes"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(branch.stack().perform(session).await?)
}

/// A claim held by several layers is a row of each, whichever layer was
/// written first, and a subscription is told of each row as it comes and
/// goes: taken out of one layer, the row of the other stands.
async fn a_row_a_claim_and_layer<S: PeerSpace>(
    peers: [(Peer<S, Session>, Peer<S>); 2],
) -> Result<()> {
    let writes = [
        ("w", "memory:"),
        ("x", "session:a"),
        ("y", "session:a"),
        ("y", "session:b"),
        ("z", "session:b"),
        ("y", "memory:notes"),
        ("w", "memory:notes"),
    ];
    let mut expected: Vec<String> = writes
        .iter()
        .map(|(tag, layer)| format!("{tag}/{layer}"))
        .collect();
    expected.sort();
    for (turn, peers) in peers.iter().enumerate() {
        let env = &peers.0;
        let stack = stack(peers).await?;
        let mut order = writes.to_vec();
        if turn == 1 {
            order.reverse();
        }
        for (tag, layer) in order {
            stack.assert(tagged(tag, layer, true)).perform(env).await?;
        }
        assert_eq!(free(&stack, env, Cardinality::Many).await?, expected);
        assert_eq!(named(&stack, env, Cardinality::Many).await?, expected);

        let mut reader = stack.subscribe(tags(Cardinality::Many, Term::var("layer"))?);
        stack.settle(env).await?;
        let first = reader.poll();
        assert_eq!(first.len(), 1);
        assert_eq!(spelled(&first[0].asserted, None), expected);
        for asserted in [false, true] {
            for layer in ["session:a", "memory:notes", "session:b"] {
                stack
                    .assert(tagged("y", layer, asserted))
                    .perform(env)
                    .await?;
                stack.settle(env).await?;
                let deltas = reader.poll();
                assert_eq!(deltas.len(), 1, "{asserted} {layer}");
                let row = vec![format!("y/{layer}")];
                let (came, went) = match asserted {
                    true => (row, Vec::new()),
                    false => (Vec::new(), row),
                };
                assert_eq!(spelled(&deltas[0].asserted, None), came, "{layer}");
                assert_eq!(spelled(&deltas[0].retracted, None), went, "{layer}");
            }
        }
        assert_eq!(free(&stack, env, Cardinality::Many).await?, expected);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_claim_in_every_layer_holding_it() -> Result<()> {
    a_row_a_claim_and_layer([
        test_session_with_peer().await,
        test_session_with_peer().await,
    ])
    .await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_claim_in_every_layer_holding_it_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    a_row_a_claim_and_layer([
        filesystem_session_with_peer(&root.path().join("one")).await?,
        filesystem_session_with_peer(&root.path().join("two")).await?,
    ])
    .await
}

/// A single-valued read elects one claim in each layer. The primary holds
/// two claims of the cell, as a pull of a peer's concurrent write leaves
/// it, and another layer a value between them: the primary answers its
/// newest alone, and a value two layers hold is a row of each.
async fn a_row_a_layer<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let stack = stack(&peers).await?;
    for tag in ["c", "a"] {
        let mut arriving = Changes::new();
        arriving.associate(
            "doc/tag".parse()?,
            entity("doc:1"),
            Value::String(tag.into()),
            dialog_corpus::Cardinality::Many,
        );
        arrive(stack.primary(), env, arriving).await?;
    }
    for (tag, layer) in [("b", "session:a"), ("b", "session:b")] {
        stack.assert(tagged(tag, layer, true)).perform(env).await?;
    }
    let expected = vec!["a/memory:", "b/session:a", "b/session:b"];
    assert_eq!(named(&stack, env, Cardinality::One).await?, expected);
    assert_eq!(free(&stack, env, Cardinality::One).await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_elects_one_claim_in_each_layer() -> Result<()> {
    a_row_a_layer(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_one_claim_in_each_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    a_row_a_layer(filesystem_session_with_peer(root.path()).await?).await
}

/// One claim stands in two durable layers at different versions, and a read
/// across the layers elects over it at the newer one: whichever layer holds
/// which copy, whatever order the layers were declared in, live, told to a
/// subscription and on a stack opened again.
async fn elects_at_the_newest_copy<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let (a, z) = ("memory:a", "memory:z");
    for (declared, [old, new]) in [
        ([a, z], [a, z]),
        ([a, z], [z, a]),
        ([z, a], [a, z]),
        ([z, a], [z, a]),
    ] {
        let repo = test_repo(&peers.0, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let live = branch.stack().perform(env).await?;
        for layer in declared {
            live.assert(LayerDeclaration::new(entity(layer), LayerType::Branch))
                .perform(env)
                .await?;
        }
        let across = || tags(Cardinality::One, Term::blank());
        let mut reader = live.subscribe(across()?);
        // `y` is newer than the first `x`, and older than the second.
        let pad = dialog_query::the!("doc/pad")
            .of(entity("doc:1"))
            .is("1".to_string())
            .at(entity(new));
        live.assert(tagged("x", old, true)).perform(env).await?;
        live.assert(pad).perform(env).await?;
        live.assert(tagged("y", new, true)).perform(env).await?;
        live.assert(tagged("x", new, true)).perform(env).await?;
        live.settle(env).await?;

        let values = |rows: &[PremiseRow]| -> Vec<Option<Value>> {
            rows.iter().map(|row| row.get("tag").cloned()).collect()
        };
        let mut told = Vec::new();
        for delta in reader.poll() {
            let gone = values(&delta.retracted);
            told.retain(|value| !gone.contains(value));
            told.extend(values(&delta.asserted));
        }
        let rows: Vec<PremiseRow> = live
            .query()
            .select(across()?)
            .perform(env)
            .try_vec()
            .await?;
        let branch = repo.branch("main").open().perform(env).await?;
        let again = branch.stack().perform(env).await?;
        let after: Vec<PremiseRow> = again
            .query()
            .select(across()?)
            .perform(env)
            .try_vec()
            .await?;
        let newest = vec![Some(Value::String("x".into()))];
        assert_eq!(
            [values(&rows), told, values(&after)],
            [newest.clone(), newest.clone(), newest],
            "declared {declared:?}, the older copy in {old}: live, told and opened again"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_elects_at_the_newest_copy_of_a_claim() -> Result<()> {
    elects_at_the_newest_copy(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_at_the_newest_copy_of_a_claim_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    elects_at_the_newest_copy(filesystem_session_with_peer(root.path()).await?).await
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

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// How a program writes: by the commit itself, or by a rule a command
/// fires.
#[derive(Debug, Clone, Copy)]
enum Writer {
    Commit,
    Rule,
}

/// `the` of `doc:1` as `tag`, written into `layer`.
fn written(
    the: &dialog_corpus::Relation,
    tag: &str,
    layer: &str,
    cardinality: Cardinality,
    asserted: bool,
) -> Changes {
    let row = AttributeStatement {
        the: Relation::from(the.clone()),
        of: entity("doc:1"),
        is: Value::String(tag.into()),
        cardinality: Some(cardinality),
    }
    .at(entity(layer));
    let mut changes = Changes::new();
    if asserted {
        row.assert(&mut changes);
    } else {
        row.retract(&mut changes);
    }
    changes
}

/// The tags `layer` holds, sorted.
async fn held<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    the: &dialog_corpus::Relation,
    layer: &str,
) -> Result<Vec<String>> {
    let read = AttributeQuery::new(
        Term::<Relation>::from(Relation::from(the.clone())),
        Term::from(entity("doc:1")),
        Term::<Any>::from(&Term::<String>::var("tag")),
        Term::blank(),
        Some(Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(entity(layer))));
    let query = PremiseQuery::new(vec![Premise::Assert(Proposition::from(read))], ["tag"])?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(spelled(&rows, None)
        .into_iter()
        .map(|row| row.split('/').next().unwrap_or_default().to_string())
        .collect())
}

/// A write into one layer acts on that layer's copy of a claim, when
/// another layer holds a newer copy of it: a single-valued write withdraws
/// it and a retraction takes it out, and the other layer keeps its own. By
/// the commit or by a rule, on an attribute or an entry of a collection,
/// with and without a rule deriving the relation.
async fn acts_on_its_own_copy<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for cell in [Cell::Attribute, Cell::Entry] {
        let the = cell.relation()?;
        for (target, other) in [("memory:", "memory:notes"), ("memory:notes", "memory:")] {
            for (writer, asserting, deriving, between) in [Writer::Commit, Writer::Rule]
                .into_iter()
                .flat_map(|writer| {
                    (0..8).map(move |n| (writer, n & 1 == 0, n & 2 == 0, n & 4 == 0))
                })
            {
                let stack = stack(&peers).await?;
                if deriving {
                    stack.assert(cell.deriving()?).perform(env).await?;
                }
                if let Writer::Rule = writer {
                    let polarity = if asserting { "assert!" } else { "retract!" };
                    stack
                        .assert(cell.writing(polarity, target)?)
                        .perform(env)
                        .await?;
                }
                let many = |tag, layer| written(&the, tag, layer, Cardinality::Many, true);
                stack.assert(many("x", target)).perform(env).await?;
                // Past every edition of the layer written into.
                for pad in 0..8 {
                    let pad = dialog_query::the!("doc/pad")
                        .of(entity("doc:1"))
                        .is(pad.to_string())
                        .at(entity(other));
                    stack.assert(pad).perform(env).await?;
                }
                if between {
                    stack.assert(many("y", other)).perform(env).await?;
                }
                stack.assert(many("x", other)).perform(env).await?;

                let tag = if asserting { "w" } else { "x" };
                match writer {
                    Writer::Commit => {
                        let changes = written(&the, tag, target, Cardinality::One, asserting);
                        stack.assert(changes).perform(env).await?;
                    }
                    Writer::Rule => {
                        let command = entity("cmd:1");
                        stack
                            .transaction()
                            .dispatch(
                                dialog_query::the!("cmd.write/text")
                                    .of(command.clone())
                                    .is(tag.to_string()),
                            )
                            .dispatch(
                                dialog_query::the!("cmd.write/target")
                                    .of(command.clone())
                                    .is(entity("doc:1")),
                            )
                            .dispatch(
                                dialog_query::the!("cmd.write/key")
                                    .of(command)
                                    .is("a".to_string()),
                            )
                            .commit()
                            .publish()
                            .perform(env)
                            .await?;
                    }
                }

                let got = (
                    held(&stack, env, &the, target).await?,
                    held(&stack, env, &the, other).await?,
                );
                let want: (Vec<&str>, Vec<&str>) = (
                    if asserting { vec!["w"] } else { vec![] },
                    if between { vec!["x", "y"] } else { vec!["x"] },
                );
                if got.0 != want.0 || got.1 != want.1 {
                    wrong.push(format!(
                        "{cell:?} {writer:?} into {target} asserting {asserting} deriving \
                         {deriving} between {between}: {got:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_writes_over_a_layers_own_copy_of_a_claim() -> Result<()> {
    acts_on_its_own_copy(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_over_a_layers_own_copy_of_a_claim_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    acts_on_its_own_copy(filesystem_session_with_peer(root.path()).await?).await
}

/// Two joined branches elect a claim both hold at its newest version,
/// whichever is joined to which.
async fn elects_over_joined_branches<S: PeerSpace>(
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let repo = test_repo(&session, &peer).await;
    let one = repo.branch("one").open().perform(&session).await?;
    let two = repo.branch("two").open().perform(&session).await?;
    let claims = [
        (&one, "doc/tag", "x"),
        (&two, "doc/pad", "1"),
        (&two, "doc/tag", "y"),
        (&two, "doc/tag", "x"),
    ];
    for (branch, the, is) in claims {
        branch
            .transaction()
            .assert(AttributeStatement {
                the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                of: entity("doc:1"),
                is: Value::String(is.into()),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(&session)
            .await?;
        branch.refresh(&session).await?;
    }
    for (first, second) in [(&one, &two), (&two, &one)] {
        let rows: Vec<PremiseRow> = first
            .query()
            .join(second)
            .select(tags(Cardinality::One, Term::blank())?)
            .perform(&session)
            .try_vec()
            .await?;
        let tags: Vec<_> = rows.iter().map(|row| row.get("tag").cloned()).collect();
        assert_eq!(tags, [Some(Value::String("x".into()))]);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_elects_the_newest_copy_over_joined_branches() -> Result<()> {
    elects_over_joined_branches(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_the_newest_copy_over_joined_branches_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    elects_over_joined_branches(filesystem_session_with_peer(root.path()).await?).await
}

/// The primary's history cites the primary's own copy of a claim: a write
/// over `x` names the version the primary wrote `x` at as what it
/// supersedes, not the newer one a layer holds.
async fn cites_its_own_copy<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for deriving in [false, true] {
        let stack = stack(&peers).await?;
        if deriving {
            stack
                .assert(Cell::Attribute.deriving()?)
                .perform(env)
                .await?;
        }
        let the = Cell::Attribute.relation()?;
        let many = |layer| written(&the, "x", layer, Cardinality::Many, true);
        stack.assert(many("memory:")).perform(env).await?;
        let own = stack.primary().revision().expect("a revision").version();
        for _ in 0..4 {
            stack.assert(many("memory:notes")).perform(env).await?;
            stack
                .assert(written(&the, "x", "memory:notes", Cardinality::Many, false))
                .perform(env)
                .await?;
        }
        stack.assert(many("memory:notes")).perform(env).await?;
        stack
            .assert(written(&the, "w", "memory:", Cardinality::One, true))
            .perform(env)
            .await?;
        let records = stack
            .primary()
            .history(env)
            .select(HistorySelector::All)
            .try_collect::<Vec<_>>()
            .await?;
        let cited: Vec<_> = records
            .iter()
            .filter(|(_, record)| record.claim().the == the)
            .flat_map(|(_, record)| record.claim().cause.versions().to_vec())
            .collect();
        assert_eq!(cited, [own], "deriving {deriving}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_cites_the_primarys_own_copy_in_history() -> Result<()> {
    cites_its_own_copy(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_cites_the_primarys_own_copy_in_history_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    cites_its_own_copy(filesystem_session_with_peer(root.path()).await?).await
}
