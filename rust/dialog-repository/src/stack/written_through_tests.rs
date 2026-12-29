//! A number written through a claim's type is compared with its cell through
//! that type: an integer 4 over a stored 4.3 changes nothing, since that is
//! what an integer reads there already, and a 5 replaces it (#1510). In
//! every layer, whether a commit writes, a concept does, or a rule a command
//! fires. And a number retracted through the type takes out the claim a read
//! through it returns as that number: an integer 4 takes the 4.3.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::{ConceptDescriptor, ConceptStatement};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::types::Any;
use dialog_query::{InductiveRule, Parameters, Premise, Proposition, Term, Type};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Retractions, Stack};
use std::slice::from_ref;

const LAYERS: [&str; 4] = ["memory:", "memory:notes", "session:", "session:state"];

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn float(number: f64) -> Value {
    Value::Float(number)
}

fn natural(number: u64) -> Value {
    Value::UnsignedInt(number.into())
}

fn integer(number: i64) -> Value {
    Value::SignedInt(number.into())
}

/// How a write is made: by the commit's own changes, by a concept whose
/// field declares the type, or by a rule a command fires whose head does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Writer {
    Changes,
    Concept,
    Command,
}

const WRITERS: [Writer; 3] = [Writer::Changes, Writer::Concept, Writer::Command];

/// The type a claim declares, as a descriptor spells it. `None` is a claim
/// of any value.
fn kind(lens: Option<&str>) -> Option<Type> {
    lens.map(|lens| serde_json::from_value(json!(lens)).expect("a type"))
}

/// The cell's concept, its value declared of `lens`, in `layer`.
fn cell(lens: Option<&str>, layer: &str) -> Result<ConceptDescriptor> {
    let mut value = json!({ "the": "p/x", "in": layer });
    if let Some(lens) = lens {
        value["as"] = json!(lens);
    }
    Ok(serde_json::from_value(
        json!({ "with": { "value": value } }),
    )?)
}

/// The rule that makes `act`, an `assert!` or a `retract!`, of a command's
/// value in the cell through `lens`.
fn rule(act: &str, lens: Option<&str>, layer: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut read = json!({ "the": "cmd.put/value" });
    let mut write = json!({ "the": "p/x", "cardinality": "one", "in": layer });
    if let Some(lens) = lens {
        read["as"] = json!(lens);
        write["as"] = json!(lens);
    }
    Ok(serde_json::from_value(json!({
        act: { "with": { "value": write } },
        "when": [{
            "assert": { "with": {
                "value": read,
                "target": { "the": "cmd.put/target", "as": "Entity" }
            } },
            "where": {
                "this": var("command"),
                "value": var("value"),
                "target": var("this")
            }
        }]
    }))?)
}

/// A stack on a fresh repository whose primary declares `memory:notes`, the
/// cell of `t:0` in `layer` holding `held`.
async fn holding<S: PeerSpace>(
    (env, peer): &(Peer<S, Session>, Peer<S>),
    held: &[Value],
    layer: &str,
) -> Result<Stack> {
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:notes"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(env)
        .await?;
    let stack = branch.stack().perform(env).await?;
    for value in held {
        let mut changes = Changes::new();
        changes.associate_in(
            entity(layer),
            "p/x".parse()?,
            entity("t:0"),
            value.clone(),
            Cardinality::Many,
        );
        stack.assert(changes).perform(env).await?;
        stack.settle(env).await?;
    }
    Ok(stack)
}

/// The cell's concept of `t:0` with `value`.
fn statement(lens: Option<&str>, value: &Value, layer: &str) -> Result<ConceptStatement> {
    let concept = cell(lens, layer)?;
    let mut statement = match value.clone() {
        Value::UnsignedInt(number) => concept.create().with("value", number),
        Value::SignedInt(number) => concept.create().with("value", number),
        Value::Float(number) => concept.create().with("value", number),
        other => panic!("{other:?} is no number"),
    }
    .build()?;
    statement.this = entity("t:0");
    Ok(statement)
}

/// Writes `value` through `lens` into the cell of `t:0` in `layer`.
async fn write<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    writer: Writer,
    lens: Option<&str>,
    value: &Value,
    layer: &str,
) -> Result<()> {
    let mut changes = Changes::new();
    match writer {
        Writer::Changes => changes.associate_through_in(
            entity(layer),
            "p/x".parse()?,
            entity("t:0"),
            value.clone(),
            Cardinality::One,
            kind(lens),
        ),
        Writer::Concept => {
            statement(lens, value, layer)?.assert(&mut changes);
        }
        Writer::Command => {
            command(
                stack,
                env,
                rule("assert!", lens, layer)?,
                value,
                &mut changes,
            )
            .await?;
        }
    }
    stack.assert(changes).perform(env).await?;
    stack.settle(env).await?;
    Ok(())
}

/// Installs `rule`, and puts the command it answers with `value` in
/// `changes`.
async fn command<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    rule: InductiveRule,
    value: &Value,
    changes: &mut Changes,
) -> Result<()> {
    stack
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(env)
        .await?;
    for (the, is) in [
        ("cmd.put/value", value.clone()),
        ("cmd.put/target", Value::Entity(entity("t:0"))),
    ] {
        changes.associate_in(
            entity("channel:"),
            the.parse()?,
            entity("put:1"),
            is,
            Cardinality::Many,
        );
    }
    Ok(())
}

/// Retracts `value` through `lens` from the cell of `t:0` in `layer`.
async fn retract<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    writer: Writer,
    lens: Option<&str>,
    value: &Value,
    layer: &str,
) -> Result<()> {
    let mut changes = Changes::new();
    match writer {
        Writer::Changes => retraction(&mut changes, lens, value, layer)?,
        Writer::Concept => statement(lens, value, layer)?.retract(&mut changes),
        Writer::Command => {
            command(
                stack,
                env,
                rule("retract!", lens, layer)?,
                value,
                &mut changes,
            )
            .await?;
        }
    }
    stack.assert(changes).perform(env).await?;
    stack.settle(env).await?;
    Ok(())
}

/// Puts the retraction of `value` through `lens` from the cell of `t:0` in
/// `layer` in `changes`.
fn retraction(changes: &mut Changes, lens: Option<&str>, value: &Value, layer: &str) -> Result<()> {
    changes.dissociate_through_in(
        entity(layer),
        "p/x".parse()?,
        entity("t:0"),
        value.clone(),
        Cardinality::One,
        kind(lens),
    );
    Ok(())
}

/// The query of what `t:0` holds of the attribute `value` describes.
fn reading(value: serde_json::Value) -> Result<PremiseQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::Constant(Value::Entity(entity("t:0"))));
    terms.insert("value".into(), Term::<Any>::var("value"));
    let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "value": value } }))?,
        terms,
    }));
    Ok(PremiseQuery::new(vec![premise], ["value"])?)
}

/// Every value the cell of `t:0` holds in `layer`, as it is stored.
async fn held<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    layer: &str,
) -> Result<Vec<Value>> {
    let query = reading(json!({ "the": "p/x", "cardinality": "many", "in": layer }))?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    let mut values: Vec<Value> = rows
        .iter()
        .filter_map(|row| row.get("value").cloned())
        .collect();
    values.sort_by_key(|value| format!("{value:?}"));
    Ok(values)
}

/// Whether `found` are the numbers `expected`, however each is spelled: a
/// session layer keeps a 5 as the type that wrote it.
fn alike(found: &[Value], expected: &[Value]) -> bool {
    found.len() == expected.len()
        && found
            .iter()
            .zip(expected)
            .all(|(found, expected)| found.reads_as(expected))
}

/// What a cell holds, the type written through, the number written, and
/// what the cell then holds.
type Case = (Vec<Value>, Option<&'static str>, Value, Vec<Value>);

fn cases() -> Vec<Case> {
    vec![
        // An integer reads 4.3 as 4 and -4.3 as -5: writing that changes
        // nothing, and writing any other number replaces it.
        (
            vec![float(4.3)],
            Some("integer:"),
            integer(4),
            vec![float(4.3)],
        ),
        (
            vec![float(4.3)],
            Some("natural:"),
            natural(4),
            vec![float(4.3)],
        ),
        (
            vec![float(-4.3)],
            Some("integer:"),
            integer(-5),
            vec![float(-4.3)],
        ),
        (
            vec![float(4.3)],
            Some("integer:"),
            integer(5),
            vec![natural(5)],
        ),
        (
            vec![float(-4.3)],
            Some("integer:"),
            integer(-4),
            vec![integer(-4)],
        ),
        // A float reads the number itself, and so does a claim of any
        // value: a 4 is another.
        (
            vec![float(4.3)],
            Some("float:"),
            float(4.0),
            vec![natural(4)],
        ),
        (vec![float(4.3)], None, natural(4), vec![natural(4)]),
        // -4.3 is not there for a natural, so a 4 has nothing to leave.
        (
            vec![float(4.3), float(-4.3)],
            Some("natural:"),
            natural(4),
            vec![float(-4.3), float(4.3)],
        ),
    ]
}

/// Every case in every layer by every writer.
async fn compares_through_the_type<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for (before, lens, value, after) in cases() {
        for layer in LAYERS {
            for writer in WRITERS {
                let stack = holding(peers, &before, layer).await?;
                write(&stack, env, writer, lens, &value, layer).await?;
                let found = held(&stack, env, layer).await?;
                if !alike(&found, &after) {
                    wrong.push(format!(
                        "{value:?} through {lens:?} over {before:?} in {layer} by {writer:?}: \
                         {found:?}, not {after:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// #1510: a write through a claim's type changes a cell only where the type
/// reads another number there.
#[dialog_common::test]
async fn it_compares_a_written_number_with_its_cell_through_the_type() -> Result<()> {
    compares_through_the_type(&test_session_with_peer().await).await
}

/// The same on the filesystem provider, which the web has none of; there
/// [`it_compares_a_written_number_with_its_cell_through_the_type`] covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_compares_a_written_number_through_the_type_on_disk() -> Result<()> {
    let root = tempfile::tempdir()?;
    compares_through_the_type(&filesystem_session_with_peer(root.path()).await?).await
}

/// A write that changes nothing records nothing: the primary's revision
/// stays where it was.
#[dialog_common::test]
async fn it_records_nothing_for_a_number_its_type_reads_already() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let repo = test_repo(env, &peers.1).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let assert = async |lens: Option<&str>, value: Value| -> Result<()> {
        let mut changes = Changes::new();
        changes.associate_through(
            "p/x".parse()?,
            entity("t:0"),
            value,
            Cardinality::One,
            kind(lens),
        );
        branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(env)
            .await?;
        branch.refresh(env).await?;
        Ok(())
    };
    assert(None, float(4.3)).await?;
    let before = branch.revision();
    assert(Some("integer:"), integer(4)).await?;
    assert_eq!(branch.revision(), before, "nothing was written");
    assert(Some("integer:"), integer(5)).await?;
    assert_ne!(branch.revision(), before, "5 is another number");
    Ok(())
}

/// Two numbers one commit writes into a cell come out as they would in a
/// commit each, the first compared with what the cell held and the second
/// with what the first left, in a cell that held nothing too.
#[dialog_common::test]
async fn it_compares_each_of_two_numbers_one_commit_writes() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let four_three = || vec![float(4.3)];
    let int = |number| (integer(number), "integer:");
    for (held_before, writes, after) in [
        // 4 leaves the 4.3, and 5 replaces it.
        (four_three(), [int(4), int(5)], natural(5)),
        // 5 replaces the 4.3, and 4 the 5.
        (four_three(), [int(5), int(4)], natural(4)),
        (four_three(), [int(4), int(4)], float(4.3)),
        // The 4.3 the commit itself writes is what the 4 is compared with.
        (vec![], [(float(4.3), "float:"), int(4)], float(4.3)),
        (vec![], [(float(4.3), "float:"), int(5)], natural(5)),
        (vec![], [int(4), (float(4.3), "float:")], float(4.3)),
    ] {
        for layer in LAYERS {
            let stack = holding(&peers, &held_before, layer).await?;
            let mut changes = Changes::new();
            for (value, lens) in &writes {
                changes.associate_through_in(
                    entity(layer),
                    "p/x".parse()?,
                    entity("t:0"),
                    value.clone(),
                    Cardinality::One,
                    kind(Some(lens)),
                );
            }
            stack.assert(changes).perform(env).await?;
            stack.settle(env).await?;
            let found = held(&stack, env, layer).await?;
            assert!(
                alike(&found, from_ref(&after)),
                "{writes:?} over {held_before:?} in {layer}: {found:?}, not {after:?}"
            );
        }
    }
    Ok(())
}

/// A backup carries the rows a session layer holds, each already compared
/// through its type, and no write still to be compared. So the restored
/// layer holds the 4.3 a 4 left, and a 4 written there leaves it again.
#[dialog_common::test]
async fn it_restores_the_number_a_typed_write_left() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let lens = Some("integer:");
    for layer in ["session:", "session:state"] {
        for (written, after) in [(integer(4), float(4.3)), (integer(5), natural(5))] {
            let stack = holding(&peers, &[float(4.3)], layer).await?;
            write(&stack, env, Writer::Changes, lens, &written, layer).await?;
            stack.settle(env).await?;
            let bytes = serde_json::to_vec(&stack.backup())?;
            let restored = stack
                .primary()
                .stack()
                .restore(serde_json::from_slice(&bytes)?)
                .perform(env)
                .await?;
            for again in [false, true] {
                if again {
                    write(&restored, env, Writer::Changes, lens, &written, layer).await?;
                    restored.settle(env).await?;
                }
                let found = held(&restored, env, layer).await?;
                assert!(
                    alike(&found, from_ref(&after)),
                    "{written:?} in {layer}, again {again}: {found:?}, not {after:?}"
                );
            }
        }
    }
    Ok(())
}

/// What a cell holds, the type retracted through, the number retracted, and
/// what the cell then holds.
fn retracted() -> Vec<Case> {
    vec![
        // An integer reads 4.3 as 4 and -4.3 as -5, so those go.
        (vec![float(4.3)], Some("integer:"), integer(4), vec![]),
        (vec![float(4.3)], Some("natural:"), natural(4), vec![]),
        (vec![float(-4.3)], Some("integer:"), integer(-5), vec![]),
        // It reads no 5 there, and no -4.
        (
            vec![float(4.3)],
            Some("integer:"),
            integer(5),
            vec![float(4.3)],
        ),
        (
            vec![float(-4.3)],
            Some("integer:"),
            integer(-4),
            vec![float(-4.3)],
        ),
        // A float and a claim of any value take the number itself only.
        (
            vec![float(4.3)],
            Some("float:"),
            float(4.0),
            vec![float(4.3)],
        ),
        (vec![float(4.3)], None, natural(4), vec![float(4.3)]),
        (vec![float(4.3)], Some("float:"), float(4.3), vec![]),
        // Of two an integer reads as 4, the newest goes, which a read
        // returns, and the other is read next.
        (
            vec![float(4.3), float(4.7)],
            Some("integer:"),
            integer(4),
            vec![float(4.3)],
        ),
        (
            vec![float(4.7), float(4.3)],
            Some("integer:"),
            integer(4),
            vec![float(4.7)],
        ),
        // The integer reads the newer 5.1 as 5 here, so no 4 was read.
        (
            vec![float(4.3), float(5.1)],
            Some("integer:"),
            integer(4),
            vec![float(4.3), float(5.1)],
        ),
        // A natural does not see the newer -4.3, and reads the 4.3.
        (
            vec![float(4.3), float(-4.3)],
            Some("natural:"),
            natural(4),
            vec![float(-4.3)],
        ),
    ]
}

/// Every retraction in every layer by every writer.
async fn retracts_through_the_type<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    for (before, lens, value, after) in retracted() {
        for layer in LAYERS {
            for writer in WRITERS {
                let stack = holding(peers, &before, layer).await?;
                retract(&stack, env, writer, lens, &value, layer).await?;
                let found = held(&stack, env, layer).await?;
                if !alike(&found, &after) {
                    wrong.push(format!(
                        "{value:?} through {lens:?} from {before:?} in {layer} by {writer:?}: \
                         {found:?}, not {after:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// #1510: a number retracted through a claim's type takes out the claim the
/// type reads as that number, and nothing else.
#[dialog_common::test]
async fn it_retracts_what_the_type_reads_as_the_number() -> Result<()> {
    retracts_through_the_type(&test_session_with_peer().await).await
}

/// The same on the filesystem provider, which the web has none of; there
/// [`it_retracts_what_the_type_reads_as_the_number`] covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_what_the_type_reads_as_the_number_on_disk() -> Result<()> {
    let root = tempfile::tempdir()?;
    retracts_through_the_type(&filesystem_session_with_peer(root.path()).await?).await
}

/// A retraction and a write of one cell in one commit come out in order: the
/// integer 4 written after the 4.3 went is a 4, which is how one who reads
/// integers writes a 4 there. A transaction reads the same before it is
/// committed, and its caller is told that the retraction took a fact.
#[dialog_common::test]
async fn it_writes_the_number_a_retraction_before_it_made_room_for() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let lens = Some("integer:");
    for (number, then, after) in [
        (4, Some(4), vec![natural(4)]),
        (4, None, vec![]),
        // No 5 is there, and the 4 then leaves the 4.3.
        (5, Some(4), vec![float(4.3)]),
    ] {
        for layer in LAYERS {
            let at = format!("{number} then {then:?} in {layer}");
            let stack = holding(&peers, &[float(4.3)], layer).await?;
            let mut changes = Changes::new();
            retraction(&mut changes, lens, &integer(number), layer)?;
            if let Some(then) = then {
                statement(lens, &integer(then), layer)?.assert(&mut changes);
            }
            let retractions = Retractions::new();
            let transaction = stack.transaction().integrate(changes).tell(&retractions);

            let query = reading(json!({ "the": "p/x", "cardinality": "many", "in": layer }))?;
            let rows: Vec<PremiseRow> = transaction
                .query()
                .select(query)
                .perform(env)
                .try_vec()
                .await?;
            let read: Vec<Value> = rows
                .iter()
                .filter_map(|row| row.get("value").cloned())
                .collect();
            assert!(alike(&read, &after), "{at}, read: {read:?}, not {after:?}");

            transaction.commit().publish().perform(env).await?;
            stack.settle(env).await?;
            let found = held(&stack, env, layer).await?;
            assert!(alike(&found, &after), "{at}: {found:?}, not {after:?}");
            let told = retractions.take();
            let told: Vec<_> = told
                .iter()
                .map(|told| (told.fact.is.reads_as(&integer(number)), told.held))
                .collect();
            assert_eq!(told, [(true, number == 4)], "{at}");
        }
    }
    Ok(())
}

/// A retraction through the type in a session layer that holds no number of
/// the cell hides the 4.3 the primary holds beneath it, which stays stored.
#[dialog_common::test]
async fn it_hides_the_number_beneath_a_session_layer() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let stack = holding(&peers, &[float(4.3)], "memory:").await?;
    let lens = Some("integer:");
    retract(&stack, env, Writer::Changes, lens, &integer(4), "session:").await?;
    let query = reading(json!({ "the": "p/x", "as": "float:" }))?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    assert!(rows.is_empty(), "hidden: {rows:?}");
    let beneath = stack.primary().stack().perform(env).await?;
    assert_eq!(held(&beneath, env, "memory:").await?, [float(4.3)]);
    Ok(())
}
