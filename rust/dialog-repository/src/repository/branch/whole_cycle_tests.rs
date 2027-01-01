//! A concept of several fields that a rule concludes whole from itself, kept
//! on a branch (#1292): each field of one value answers the value its
//! relation answers, asked anew, standing, and once pulled from a peer.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::types::Any;
use dialog_query::{
    Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Premise, Proposition,
    Term, the,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, Download, RuleError};

const FIELDS: [&str; 3] = ["mark", "value", "side"];

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn number(value: u128) -> Value {
    Value::UnsignedInt(value)
}

fn field(the: &str, cardinality: &str) -> Json {
    json!({ "the": the, "cardinality": cardinality })
}

fn concept(fields: Json) -> ConceptDescriptor {
    serde_json::from_value(json!({ "with": fields })).expect("a concept is well formed")
}

/// A mark of many, a value of one and a side of one.
fn whole() -> ConceptDescriptor {
    concept(json!({
        "mark": field("mark/value", "many"),
        "value": field("cell/value", "one"),
        "side": field("side/value", "one"),
    }))
}

/// `predicate` read with each operand bound to the variable `terms` names.
fn read(predicate: ConceptDescriptor, terms: &[(&str, &str)]) -> Premise {
    let mut parameters = Parameters::new();
    for (operand, variable) in terms {
        parameters.insert(operand.to_string(), Term::<Any>::var(*variable));
    }
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms: parameters,
    }))
}

/// `to(this) = v :- from(this) = v`, one value.
fn copying(from: &str, to: &str) -> Result<DeductiveRule> {
    Ok(DeductiveRule::new(
        concept(json!({ "value": field(to, "one") })),
        vec![read(
            concept(json!({ "value": field(from, "many") })),
            &[("this", "this"), ("value", "value")],
        )],
    )?)
}

/// The rules: a value and a side derived beside the written ones, and the
/// concept concluded whole of an entity from the one it is next to.
fn rules() -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        copying("copied/value", "cell/value")?,
        copying("aside/value", "side/value")?,
        following(None)?,
    ])
}

/// The concept concluded whole of an entity from the one it is next to,
/// `beside` holding.
fn following(beside: Option<Premise>) -> Result<DeductiveRule> {
    let next = json!({ "value": { "the": "next/value", "as": "entity:", "cardinality": "many" } });
    let mut premises = vec![
        read(concept(next), &[("this", "this"), ("value", "next")]),
        read(
            whole(),
            &[
                ("this", "next"),
                ("mark", "mark"),
                ("value", "value"),
                ("side", "side"),
            ],
        ),
    ];
    premises.extend(beside);
    Ok(DeductiveRule::new(whole(), premises)?)
}

/// The rows of the concept.
fn asked() -> Result<PremiseQuery> {
    Ok(PremiseQuery::new(
        vec![read(
            whole(),
            &[
                ("this", "this"),
                ("mark", "mark"),
                ("value", "value"),
                ("side", "side"),
            ],
        )],
        ["this", "mark", "value", "side"],
    )?)
}

/// The rows the relations of the concept's fields join to.
fn joined() -> Result<PremiseQuery> {
    let fields = whole();
    let premises = fields
        .with()
        .iter()
        .map(|(name, field)| {
            let descriptor = ConceptDescriptor::of_attribute(field);
            read(descriptor, &[("this", "this"), ("is", name)])
        })
        .collect();
    Ok(PremiseQuery::new(
        premises,
        ["this", "mark", "value", "side"],
    )?)
}

fn said(row: &PremiseRow) -> String {
    let fields = FIELDS.map(|field| row.get(field).cloned());
    format!("{:?} {fields:?}", row.get("this"))
}

async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: PremiseQuery,
) -> Result<Vec<String>> {
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows.iter().map(said).collect();
    rows.sort();
    Ok(rows)
}

/// The rows of `of`, one for each of `marks`, with one value and one side.
fn rows_of(of: &str, marks: &[&str], value: &Value, side: u128) -> Vec<String> {
    let this = Some(Value::Entity(entity(of)));
    let mut rows: Vec<String> = marks
        .iter()
        .map(|mark| {
            let fields = [text(mark), value.clone(), number(side)].map(Some);
            format!("{this:?} {fields:?}")
        })
        .collect();
    rows.sort();
    rows
}

enum Write {
    Assert(Relation, &'static str, Value),
    Retract(Relation, &'static str, Value),
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    writes: Vec<Write>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for write in writes {
        let (Write::Assert(the, of, is) | Write::Retract(the, of, is)) = &write;
        // The relations a concept holds one value of are written so.
        let one = [the!("cell/value"), the!("side/value")].contains(the);
        let claim = AttributeStatement {
            the: the.clone(),
            of: entity(of),
            is: is.clone(),
            cardinality: Some(match one {
                true => Cardinality::One,
                false => Cardinality::Many,
            }),
        };
        transaction = match write {
            Write::Assert(..) => transaction.assert(claim),
            Write::Retract(..) => transaction.retract(claim),
        };
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn install<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    for rule in rules()? {
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    Ok(())
}

/// Three entities, each next to the one after it: a value stored, derived,
/// stored again and taken back, on the entity asked and on one it follows,
/// beside marks that are newer. What a rule derives is as new as the newest
/// fact that contributed to it, so the side `a:2` derives beside a newer value
/// overrules the older one it holds, and `a:1` follows. After each write
/// `a:1` has the rows said, a read has the rows its fields' relations join
/// to, and so does a subscription held throughout.
async fn standing_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Write::{Assert, Retract};
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    install(&branch, session).await?;
    let mut live = branch.subscribe(asked()?);
    let mut kept: Vec<String> = Vec::new();
    let next = |of: &'static str, is: &str| (the!("next/value"), of, Value::Entity(entity(is)));
    let cell = || the!("cell/value");
    let copied = || the!("copied/value");
    let mark = || the!("mark/value");
    let (one, two) = (next("a:1", "a:2"), next("a:2", "a:3"));
    let skips = next("a:1", "a:3");
    let steps: Vec<(Vec<Write>, Vec<String>)> = vec![
        (
            vec![
                Assert(one.0.clone(), one.1, one.2.clone()),
                Assert(two.0, two.1, two.2),
            ],
            vec![],
        ),
        (
            vec![
                Assert(cell(), "a:3", number(5)),
                Assert(the!("side/value"), "a:3", number(9)),
                Assert(mark(), "a:3", text("old")),
            ],
            rows_of("a:1", &["old"], &number(5), 9),
        ),
        (
            vec![Assert(copied(), "a:3", number(3))],
            rows_of("a:1", &["old"], &number(3), 9),
        ),
        (
            vec![Assert(mark(), "a:3", text("new"))],
            rows_of("a:1", &["old", "new"], &number(3), 9),
        ),
        (
            vec![Assert(the!("aside/value"), "a:3", number(2))],
            rows_of("a:1", &["old", "new"], &number(3), 2),
        ),
        (
            vec![Assert(cell(), "a:3", text("text"))],
            rows_of("a:1", &["old", "new"], &text("text"), 2),
        ),
        (
            vec![
                Assert(cell(), "a:2", number(7)),
                Assert(the!("side/value"), "a:2", number(1)),
            ],
            rows_of("a:1", &["old", "new"], &number(7), 1),
        ),
        (
            vec![Assert(copied(), "a:3", number(4))],
            rows_of("a:1", &["old", "new"], &number(4), 2),
        ),
        (
            vec![Assert(copied(), "a:1", text("b"))],
            rows_of("a:1", &["old", "new"], &text("b"), 2),
        ),
        (
            vec![Retract(copied(), "a:1", text("b"))],
            rows_of("a:1", &["old", "new"], &number(4), 2),
        ),
        (
            vec![Retract(copied(), "a:3", number(4))],
            rows_of("a:1", &["old", "new"], &number(7), 1),
        ),
        (
            vec![Retract(mark(), "a:3", text("old"))],
            rows_of("a:1", &["new"], &number(7), 1),
        ),
        (vec![Retract(one.0, one.1, one.2)], vec![]),
        (
            vec![Assert(skips.0, skips.1, skips.2)],
            rows_of("a:1", &["new"], &text("text"), 2),
        ),
    ];
    for (at, (writes, first)) in steps.into_iter().enumerate() {
        commit(&branch, session, writes).await?;
        let rows = answers(&branch, session, asked()?).await?;
        assert_eq!(
            rows,
            answers(&branch, session, joined()?).await?,
            "the relations of its fields, after write {at}"
        );
        let of_first = format!("{:?} ", Some(Value::Entity(entity("a:1"))));
        let held: Vec<String> = rows
            .iter()
            .filter(|row| row.starts_with(&of_first))
            .cloned()
            .collect();
        assert_eq!(held, first, "the rows of a:1, after write {at}");
        if let Some(delta) = live.poll(session).await? {
            for row in delta.retracted.iter().map(said) {
                let gone = kept.iter().position(|held| *held == row);
                kept.remove(gone.expect("a retracted row was asserted"));
            }
            kept.extend(delta.asserted.iter().map(said));
            kept.sort();
        }
        assert_eq!(kept, rows, "standing, after write {at}");
    }
    Ok(())
}

/// An `unless` on the ring, in the rule that concludes the concept from
/// itself, and one that asks, from beside it, for a value the ring passes on.
/// A sealed entity takes no row from the next and passes none on, and the
/// value a rule finds missing is one the relation does not answer: the one
/// elected is held, and the one it overrules is not. The rows are the same
/// asked anew, joined from the fields' relations, and standing.
async fn negated_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Write::{Assert, Retract};
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    let only = |the: &str| concept(json!({ "value": field(the, "many") }));
    let unsealed = !read(only("sealed/value"), &[("this", "this")]);
    let missing = DeductiveRule::new(
        only("missing/value"),
        vec![
            read(only("asked/value"), &[("this", "this"), ("value", "value")]),
            !read(
                concept(json!({ "value": field("cell/value", "one") })),
                &[("this", "this"), ("value", "value")],
            ),
        ],
    )?;
    for rule in [
        copying("copied/value", "cell/value")?,
        following(Some(unsealed))?,
        missing,
    ] {
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    let unanswered = || {
        PremiseQuery::new(
            vec![read(
                only("missing/value"),
                &[("this", "this"), ("value", "value")],
            )],
            ["this", "value"],
        )
    };
    let missed = |values: &[u128]| -> Vec<String> {
        let this = Some(Value::Entity(entity("a:1")));
        let row = |value: &u128| format!("{this:?} {:?}", [None, Some(number(*value)), None]);
        values.iter().map(row).collect()
    };
    let mut live = branch.subscribe(asked()?);
    let mut live_missing = branch.subscribe(unanswered()?);
    let (mut kept, mut kept_missing) = (Vec::new(), Vec::new());
    let sealed = |of| (the!("sealed/value"), of, Value::Boolean(true));
    let (first, second) = (sealed("a:1"), sealed("a:2"));
    let steps = vec![
        (
            vec![
                Assert(the!("next/value"), "a:1", Value::Entity(entity("a:2"))),
                Assert(the!("next/value"), "a:2", Value::Entity(entity("a:3"))),
                Assert(the!("next/value"), "a:3", Value::Entity(entity("a:1"))),
                Assert(the!("mark/value"), "a:3", text("m")),
                Assert(the!("cell/value"), "a:3", number(5)),
                Assert(the!("side/value"), "a:3", number(9)),
                Assert(the!("asked/value"), "a:1", number(3)),
                Assert(the!("asked/value"), "a:1", number(5)),
            ],
            rows_of("a:1", &["m"], &number(5), 9),
            missed(&[3]),
        ),
        (
            vec![Assert(the!("copied/value"), "a:3", number(3))],
            rows_of("a:1", &["m"], &number(3), 9),
            missed(&[5]),
        ),
        (
            vec![Assert(second.0.clone(), second.1, second.2.clone())],
            vec![],
            missed(&[3, 5]),
        ),
        (
            vec![Retract(second.0, second.1, second.2)],
            rows_of("a:1", &["m"], &number(3), 9),
            missed(&[5]),
        ),
        (
            vec![Assert(first.0, first.1, first.2)],
            vec![],
            missed(&[3, 5]),
        ),
    ];
    let of_first = format!("{:?} ", Some(Value::Entity(entity("a:1"))));
    for (at, (writes, held, missing)) in steps.into_iter().enumerate() {
        commit(&branch, session, writes).await?;
        let rows = answers(&branch, session, asked()?).await?;
        assert_eq!(
            rows,
            answers(&branch, session, joined()?).await?,
            "the relations of its fields, after write {at}"
        );
        let of_a1: Vec<_> = rows
            .iter()
            .filter(|row| row.starts_with(&of_first))
            .collect();
        assert_eq!(of_a1, held.iter().collect::<Vec<_>>(), "after write {at}");
        let found = answers(&branch, session, unanswered()?).await?;
        assert_eq!(found, missing, "the values missing, after write {at}");
        for (live, kept, rows) in [
            (&mut live, &mut kept, rows),
            (&mut live_missing, &mut kept_missing, found),
        ] {
            if let Some(delta) = live.poll(session).await? {
                for row in delta.retracted.iter().map(said) {
                    let gone = kept.iter().position(|held| *held == row);
                    kept.remove(gone.expect("a retracted row was asserted"));
                }
                kept.extend(delta.asserted.iter().map(said));
                kept.sort();
            }
            assert_eq!(*kept, rows, "standing, after write {at}");
        }
    }
    Ok(())
}

/// The rules and a value a peer committed, pulled over a value written
/// here: one row for each entity, the same on both replicas.
async fn pull_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Write::Assert;
    let repository = test_repo(session, peer).await;
    let here = repository.branch("here").open().perform(session).await?;
    let there = repository.branch("there").open().perform(session).await?;
    let next = Value::Entity(entity("a:2"));
    let writes = vec![
        Assert(the!("next/value"), "a:1", next),
        Assert(the!("cell/value"), "a:2", number(5)),
        Assert(the!("side/value"), "a:2", number(1)),
    ];
    commit(&here, session, writes).await?;
    install(&there, session).await?;
    let writes = vec![
        Assert(the!("cell/value"), "a:2", number(8)),
        Assert(the!("copied/value"), "a:2", number(7)),
        Assert(the!("mark/value"), "a:2", text("there")),
    ];
    commit(&there, session, writes).await?;
    for (one, other) in [(&here, &there), (&there, &here)] {
        one.set_upstream(other).perform(session).await?;
        one.pull(Download::MinimalRanges).perform(session).await?;
    }
    let rows = answers(&here, session, asked()?).await?;
    assert_eq!(rows.len(), 2, "one row for each entity: {rows:?}");
    assert_eq!(rows, answers(&here, session, joined()?).await?);
    assert_eq!(rows, answers(&there, session, asked()?).await?);
    Ok(())
}

/// A field that picks folds its relation, which a cycle through that
/// relation cannot. A commit that closes the cycle is refused. From a peer,
/// the rule that concludes the concept from itself is set
/// aside and reported, and the concept answers one row, the claim picked of
/// those stored and derived, as it does with no such rule.
async fn pick_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    use Write::Assert;
    for (pick, picked) in [("max", 9), ("min", 3)] {
        let value = json!({ "the": "cell/value", "cardinality": "many", "pick": pick });
        let pair = concept(json!({ "mark": field("mark/value", "many"), "value": value }));
        let next = json!({ "the": "next/value", "as": "entity:", "cardinality": "many" });
        let rule = DeductiveRule::new(
            pair.clone(),
            vec![
                read(
                    concept(json!({ "value": next })),
                    &[("this", "this"), ("value", "next")],
                ),
                read(
                    pair.clone(),
                    &[("this", "next"), ("mark", "mark"), ("value", "value")],
                ),
            ],
        )?;
        let repository = test_repo(session, peer).await;
        let branch = repository.branch("main").open().perform(session).await?;
        let copying = copying("copied/value", "cell/value")?;
        let install = async |rule: &DeductiveRule| {
            let transaction = branch.transaction().assert(rule);
            transaction.commit().publish().perform(session).await
        };
        install(&copying).await?;
        let before = branch.revision();
        let committed = install(&rule).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule { rule: named, reason: RuleError::Unkept { .. } })
                    if *named == rule.this()
            ),
            "{pick}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{pick}: nothing is written");
        let mut arriving = Changes::new();
        (&rule).assert(&mut arriving);
        arrive(&branch, session, arriving).await?;
        branch.refresh(session).await?;
        let next = Value::Entity(entity("a:1"));
        let writes = vec![
            Assert(the!("mark/value"), "a:1", text("mark")),
            Assert(the!("cell/value"), "a:1", number(3)),
            Assert(the!("copied/value"), "a:1", number(9)),
            Assert(the!("next/value"), "a:2", next),
        ];
        commit(&branch, session, writes).await?;
        let query = PremiseQuery::new(
            vec![read(
                pair,
                &[("this", "this"), ("mark", "mark"), ("value", "value")],
            )],
            ["this", "mark", "value"],
        )?;
        let fields = [Some(text("mark")), Some(number(picked)), None];
        assert_eq!(
            answers(&branch, session, query).await?,
            [format!(
                "{:?} {fields:?}",
                Some(Value::Entity(entity("a:1")))
            )],
            "{pick}"
        );
        let aside =
            json!({ "the": "dialog.rule/quarantined", "as": "entity:", "cardinality": "many" });
        let query = PremiseQuery::new(
            vec![read(
                concept(json!({ "value": aside })),
                &[("this", "this"), ("value", "value")],
            )],
            ["this", "value"],
        )?;
        let reported = answers(&branch, session, query).await?;
        assert!(
            reported.iter().any(|row| row.contains("on:cell/value")),
            "{pick}: {reported:?}"
        );
    }
    Ok(())
}

/// Two rules conclude a concept from itself, one reading it in the primary
/// and one in the session, and both call its fields otherwise than the read
/// asked does. Each finds the facts of its own layer; what a rule concludes
/// is in the primary, so the rule reading the primary passes it on and the one
/// reading the session does not. The rows are the same standing.
async fn layered_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let branch = test_repo(session, peer).await.branch("main");
    let branch = branch.open().perform(session).await?;
    let within = |the: &str, layer: &str| json!({ "the": the, "cardinality": "many", "in": layer });
    let concluded = concept(json!({
        "left": field("right/value", "many"),
        "right": field("left/value", "many"),
    }));
    for (link, layer) in [("next/value", "memory:"), ("near/value", "session:")] {
        let link = json!({ "value": { "the": link, "as": "entity:", "cardinality": "many" } });
        let whole = concept(json!({
            "left": within("right/value", layer),
            "right": within("left/value", layer),
        }));
        let rule = DeductiveRule::new(
            concluded.clone(),
            vec![
                read(concept(link), &[("this", "this"), ("value", "next")]),
                read(
                    whole,
                    &[("this", "next"), ("left", "left"), ("right", "right")],
                ),
            ],
        )?;
        let written = branch.transaction().assert(&rule).commit().publish();
        written.perform(session).await?;
    }
    let asked = |fields: ConceptDescriptor| {
        PremiseQuery::new(
            vec![read(
                fields,
                &[("this", "this"), ("left", "left"), ("right", "right")],
            )],
            ["this", "left", "right"],
        )
    };
    let named = concept(json!({
        "left": field("left/value", "many"),
        "right": field("right/value", "many"),
    }));
    let link = |the, of, to| (None, the, of, Value::Entity(entity(to)));
    let (primary, beside) = (None, Some(entity("session:")));
    let steps = [
        vec![
            link("next/value", "a:1", "a:2"),
            link("next/value", "a:0", "a:1"),
            link("next/value", "b:1", "s:2"),
            link("near/value", "c:1", "s:2"),
            link("near/value", "d:1", "a:2"),
            link("next/value", "e:1", "c:1"),
            link("near/value", "f:1", "c:1"),
        ],
        vec![
            (primary.clone(), "left/value", "a:2", number(1)),
            (primary, "right/value", "a:2", number(2)),
        ],
        vec![
            (beside.clone(), "left/value", "s:2", number(3)),
            (beside, "right/value", "s:2", number(4)),
        ],
    ];
    let passed: [&[(&str, u128, u128)]; 3] = [
        &[],
        &[("a:0", 1, 2), ("a:1", 1, 2), ("a:2", 1, 2)],
        &[
            ("a:0", 1, 2),
            ("a:1", 1, 2),
            ("a:2", 1, 2),
            ("c:1", 3, 4),
            ("e:1", 3, 4),
            ("s:2", 3, 4),
        ],
    ];
    let pair = |row: &PremiseRow| {
        let values = ["left", "right"].map(|field| row.get(field).cloned());
        format!("{:?} {values:?}", row.get("this"))
    };
    let mut live = branch.subscribe(asked(named.clone())?);
    let mut kept: Vec<String> = Vec::new();
    for (writes, passed) in steps.into_iter().zip(passed) {
        let mut changes = Changes::new();
        for (layer, the, of, is) in writes {
            let (the, of) = (the.parse()?, entity(of));
            match layer {
                Some(layer) => changes.associate_in(layer, the, of, is, Cardinality::Many),
                None => changes.associate(the, of, is, Cardinality::Many),
            }
        }
        let written = branch.transaction().assert(changes).commit().publish();
        written.perform(session).await?;
        // Under the names the rules conclude, each value under the other's.
        for (fields, swapped) in [(named.clone(), false), (concluded.clone(), true)] {
            let mut expected: Vec<String> = (passed.iter())
                .map(|(of, left, right)| {
                    let (left, right) = match swapped {
                        true => (right, left),
                        false => (left, right),
                    };
                    let values = [Some(number(*left)), Some(number(*right))];
                    let this = Some(Value::Entity(entity(of)));
                    format!("{this:?} {values:?}")
                })
                .collect();
            expected.sort();
            let rows: Vec<PremiseRow> = branch
                .query()
                .select(asked(fields)?)
                .perform(session)
                .try_vec()
                .await?;
            let mut rows: Vec<String> = rows.iter().map(pair).collect();
            rows.sort();
            assert_eq!(rows, expected, "swapped: {swapped}");
            if !swapped {
                if let Some(delta) = live.poll(session).await? {
                    for row in delta.retracted.iter().map(pair) {
                        let gone = kept.iter().position(|held| *held == row);
                        kept.remove(gone.expect("a retracted row was asserted"));
                    }
                    kept.extend(delta.asserted.iter().map(pair));
                    kept.sort();
                }
                assert_eq!(kept, expected, "standing");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_the_value_each_field_does_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    standing_scenario(&session, &peer).await?;
    negated_scenario(&session, &peer).await?;
    pull_scenario(&session, &peer).await?;
    pick_scenario(&session, &peer).await?;
    layered_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// branch is kept in IndexedDB, and the web run of
/// `it_answers_the_value_each_field_does_on_a_volatile_branch` pins the
/// scenarios there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_the_value_each_field_does_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    standing_scenario(&session, &peer).await?;
    negated_scenario(&session, &peer).await?;
    pull_scenario(&session, &peer).await?;
    pick_scenario(&session, &peer).await?;
    layered_scenario(&session, &peer).await
}
