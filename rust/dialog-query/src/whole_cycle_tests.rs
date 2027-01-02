//! A concept of several fields that a rule concludes whole from itself
//! (#1292).
//!
//! Such a rule puts each field of the concept on the cycle, and a cycle
//! holds every candidate of a field until it is derived in full. A field of
//! one value is answered with the one its relation elects, as it is where
//! the concept is on no cycle.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};

use crate::attribute::{AttributeStatement, Relation};
use crate::query::{Application as _, Output as _};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Match, Parameters, Premise,
    Proposition, Term, Value, the,
};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn concept(fields: Json) -> ConceptDescriptor {
    serde_json::from_value(json!({ "with": fields })).expect("a concept is well formed")
}

fn one(the: &str) -> Json {
    json!({ "the": the, "cardinality": "one" })
}

fn many(the: &str) -> Json {
    json!({ "the": the, "cardinality": "many" })
}

fn link(the: &str) -> Json {
    json!({ "the": the, "as": "entity:", "cardinality": "many" })
}

/// `{mark, value}`, a mark of many and a value of one.
fn pair() -> ConceptDescriptor {
    concept(json!({ "mark": many("mark/value"), "value": one("cell/value") }))
}

/// `predicate` read with each operand bound to the variable `terms` names.
fn read(predicate: ConceptDescriptor, terms: &[(&str, &str)]) -> ConceptQuery {
    let mut parameters = Parameters::new();
    for (operand, variable) in terms {
        parameters.insert(operand.to_string(), Term::<Any>::var(*variable));
    }
    ConceptQuery {
        predicate,
        terms: parameters,
    }
}

fn rule(head: ConceptDescriptor, body: Vec<ConceptQuery>) -> Result<DeductiveRule> {
    let premises = body
        .into_iter()
        .map(|query| Premise::Assert(Proposition::Concept(query)))
        .collect();
    Ok(DeductiveRule::new(head, premises)?)
}

/// `to(this) = v :- from(this) = v`, one value.
fn copying(from: &str, to: &str) -> Result<DeductiveRule> {
    rule(
        concept(json!({ "value": one(to) })),
        vec![read(
            concept(json!({ "value": many(from) })),
            &[("this", "this"), ("value", "value")],
        )],
    )
}

/// `whole(this) = {..} :- next/value(this) = next, whole(next) = {..}`: the
/// concept, concluded whole from itself.
fn following(whole: &ConceptDescriptor) -> Result<DeductiveRule> {
    let names: Vec<String> = whole
        .with()
        .iter()
        .map(|(name, _)| name.to_string())
        .collect();
    let mut terms = vec![("this", "next")];
    terms.extend(names.iter().map(|name| (name.as_str(), name.as_str())));
    rule(
        whole.clone(),
        vec![
            read(
                concept(json!({ "value": link("next/value") })),
                &[("this", "this"), ("value", "next")],
            ),
            read(whole.clone(), &terms),
        ],
    )
}

/// What a read of `whole` answers beside `rules`, over `commits`, one after
/// another: each row its entity and its fields in the order named.
async fn answered(
    commits: &[Vec<(Relation, &str, Value)>],
    rules: Vec<DeductiveRule>,
    whole: &ConceptDescriptor,
    fields: &[&str],
) -> Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    for commit in commits {
        let mut transaction = branch.transaction();
        for (the, of, is) in commit {
            transaction = transaction.assert(AttributeStatement {
                the: the.clone(),
                of: entity(of),
                is: is.clone(),
                cardinality: None,
            });
        }
        transaction.commit().publish().perform(&operator).await?;
    }
    let mut registry = RuleRegistry::new();
    for rule in rules {
        registry.register(rule)?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = vec![("this", "this")];
    terms.extend(fields.iter().map(|field| (*field, *field)));
    let rows = read(whole.clone(), &terms)
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            let this = Entity::try_from(row.lookup(&Term::var("this"))?.content()?)?;
            let values: Vec<_> = fields.iter().map(|field| row.value_of(field)).collect();
            Ok(format!("{this} {values:?}"))
        })
        .collect::<Result<_>>()?;
    rows.sort();
    Ok(rows)
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn row(of: &str, values: &[&Value]) -> String {
    let values: Vec<_> = values.iter().map(|value| Some(*value)).collect();
    format!("{of} {values:?}")
}

/// One value is stored and a second derived, equally new.
#[dialog_common::test]
async fn it_answers_one_value_where_a_rule_concludes_the_whole_concept() -> Result<()> {
    for (stored, derived) in [
        (Value::UnsignedInt(0), Value::UnsignedInt(1)),
        (Value::UnsignedInt(1), Value::UnsignedInt(0)),
        (text("a"), text("b")),
        (text("b"), text("a")),
    ] {
        let commits = [vec![
            (the!("mark/value"), "a:1", Value::Boolean(true)),
            (the!("cell/value"), "a:1", stored),
            (the!("copied/value"), "a:1", derived),
        ]];
        let fields = ["mark", "value"];
        let copied = copying("copied/value", "cell/value")?;
        let off = answered(&commits, vec![copied.clone()], &pair(), &fields).await?;
        assert_eq!(off.len(), 1, "off a cycle: {off:?}");
        let rules = vec![copied, following(&pair())?];
        assert_eq!(answered(&commits, rules, &pair(), &fields).await?, off);
    }
    Ok(())
}

/// The value an entity passes on is the one a reader of it is answered,
/// however new the mark beside it is.
#[dialog_common::test]
async fn it_passes_on_the_newest_value_beside_a_newer_mark() -> Result<()> {
    let mark = Value::Boolean(true);
    for (older, newer) in [(5, 3), (3, 5)] {
        let (older, newer) = (Value::UnsignedInt(older), Value::UnsignedInt(newer));
        let commits = [
            vec![
                (the!("next/value"), "a:1", Value::Entity(entity("a:2"))),
                (the!("next/value"), "a:2", Value::Entity(entity("a:3"))),
                (the!("cell/value"), "a:3", older),
            ],
            vec![(the!("copied/value"), "a:3", newer.clone())],
            vec![(the!("mark/value"), "a:3", mark.clone())],
        ];
        let rules = vec![copying("copied/value", "cell/value")?, following(&pair())?];
        let expected: Vec<String> = ["a:1", "a:2", "a:3"]
            .map(|of| row(of, &[&mark, &newer]))
            .into();
        assert_eq!(
            answered(&commits, rules, &pair(), &["mark", "value"]).await?,
            expected
        );
    }
    Ok(())
}

/// Each of two fields of one value is elected by its own claims.
#[dialog_common::test]
async fn it_elects_each_field_by_its_own_claims() -> Result<()> {
    let whole = concept(json!({ "left": one("left/value"), "right": one("right/value") }));
    let number = Value::UnsignedInt;
    let commits = [
        vec![
            (the!("next/value"), "a:1", Value::Entity(entity("a:2"))),
            (the!("left/value"), "a:2", number(9)),
            (the!("right/copied"), "a:2", number(1)),
        ],
        vec![
            (the!("left/copied"), "a:2", number(2)),
            (the!("right/value"), "a:2", number(8)),
        ],
    ];
    let rules = vec![
        copying("left/copied", "left/value")?,
        copying("right/copied", "right/value")?,
        following(&whole)?,
    ];
    let expected: Vec<String> = ["a:1", "a:2"]
        .map(|of| row(of, &[&number(2), &number(8)]))
        .into();
    assert_eq!(
        answered(&commits, rules, &whole, &["left", "right"]).await?,
        expected
    );
    Ok(())
}

/// What a rule derives is as new as the newest fact that contributed to it: the
/// side `a:2` derives of `a:3` comes with a value newer than the side `a:2`
/// holds, and so is the one `a:2` answers. `a:1` follows `a:2` and answers the
/// same, not the side `a:2` holds and does not answer.
#[dialog_common::test]
async fn it_follows_the_field_the_next_one_answers() -> Result<()> {
    let whole = concept(json!({
        "mark": many("mark/value"),
        "value": one("cell/value"),
        "side": one("side/value"),
    }));
    let number = Value::UnsignedInt;
    let next = |from, to| (the!("next/value"), from, Value::Entity(entity(to)));
    let commits = [
        vec![next("a:1", "a:2"), next("a:2", "a:3")],
        vec![
            (the!("side/value"), "a:3", number(9)),
            (the!("mark/value"), "a:3", text("m")),
        ],
        vec![(the!("cell/copied"), "a:3", number(3))],
        vec![(the!("side/copied"), "a:3", number(2))],
        vec![(the!("cell/value"), "a:3", text("text"))],
        vec![
            (the!("cell/value"), "a:2", number(7)),
            (the!("side/value"), "a:2", number(1)),
        ],
        vec![(the!("cell/copied"), "a:3", number(4))],
    ];
    let expected: Vec<String> = ["a:1", "a:2", "a:3"]
        .map(|of| row(of, &[&text("m"), &number(4), &number(2)]))
        .into();
    let rules = vec![
        copying("cell/copied", "cell/value")?,
        copying("side/copied", "side/value")?,
        following(&whole)?,
    ];
    assert_eq!(
        answered(&commits, rules, &whole, &["mark", "value", "side"]).await?,
        expected
    );
    Ok(())
}

/// A row met again later is newer in one field though older as a whole: the
/// value it brings is still passed on as the newer.
///
/// `a:1` gets `m, 1` of `a:2` first, whose mark is the newest fact of all and
/// whose value is old, and a round later of `a:4` through `a:3`, whose value
/// is newer than the `2` of `a:5`. `a:0` has all it knows of `a:1`.
#[dialog_common::test]
async fn it_passes_on_a_newer_field_of_a_row_that_is_older_as_a_whole() -> Result<()> {
    let next = |from, to| (the!("next/value"), from, Value::Entity(entity(to)));
    let (one, two) = (Value::UnsignedInt(1), Value::UnsignedInt(2));
    let commits = [
        vec![
            next("a:0", "a:1"),
            next("a:1", "a:2"),
            next("a:1", "a:3"),
            next("a:1", "a:5"),
            next("a:3", "a:4"),
            (the!("mark/value"), "a:5", text("m")),
        ],
        vec![(the!("mark/value"), "a:4", text("m"))],
        vec![(the!("cell/value"), "a:2", one.clone())],
        vec![(the!("cell/value"), "a:5", two.clone())],
        vec![(the!("cell/value"), "a:4", one.clone())],
        vec![(the!("mark/value"), "a:2", text("m"))],
    ];
    let expected: Vec<String> = [
        ("a:0", &one),
        ("a:1", &one),
        ("a:2", &one),
        ("a:3", &one),
        ("a:4", &one),
        ("a:5", &two),
    ]
    .map(|(of, value)| row(of, &[&text("m"), value]))
    .into();
    let rules = vec![following(&pair())?];
    assert_eq!(
        answered(&commits, rules, &pair(), &["mark", "value"]).await?,
        expected
    );
    Ok(())
}

/// A concept is the same whatever its fields are called, and a stored rule
/// keeps no name its author gave: what a rule concludes is answered under
/// the names asked, here each the other's in the rule.
#[dialog_common::test]
async fn it_answers_under_the_names_asked_what_a_rule_concludes_under_others() -> Result<()> {
    let asked = concept(json!({ "left": one("left/value"), "right": one("right/value") }));
    let ruled = concept(json!({ "left": one("right/value"), "right": one("left/value") }));
    let number = Value::UnsignedInt;
    let commits = [vec![
        (the!("next/value"), "a:1", Value::Entity(entity("a:2"))),
        (the!("left/value"), "a:2", number(9)),
        (the!("right/value"), "a:2", number(1)),
    ]];
    let expected: Vec<String> = ["a:1", "a:2"]
        .map(|of| row(of, &[&number(9), &number(1)]))
        .into();
    for ruled in [&asked, &ruled] {
        let rules = vec![following(ruled)?];
        assert_eq!(
            answered(&commits, rules, &asked, &["left", "right"]).await?,
            expected
        );
    }
    Ok(())
}

/// A rule reads the concept under other field names and in a layer of its
/// own: it is the same concept, read in the layer the rule names and not in
/// the one asked.
#[dialog_common::test]
async fn it_reads_in_its_own_layer_a_concept_a_rule_calls_otherwise() -> Result<()> {
    let within = |the: &str, layer: &str| json!({ "the": the, "cardinality": "one", "in": layer });
    let asked = concept(json!({ "left": one("left/value"), "right": one("right/value") }));
    let number = Value::UnsignedInt;
    let commits = [vec![
        (the!("next/value"), "a:1", Value::Entity(entity("a:2"))),
        (the!("left/value"), "a:2", number(9)),
        (the!("right/value"), "a:2", number(1)),
    ]];
    // The facts are in the primary, so a read in the session finds none.
    for (layer, found) in [("memory:", &["a:1", "a:2"][..]), ("session:", &["a:2"])] {
        let read_there = concept(json!({
            "left": within("right/value", layer),
            "right": within("left/value", layer),
        }));
        let concluded = concept(json!({ "left": one("right/value"), "right": one("left/value") }));
        let whole = rule(
            concluded,
            vec![
                read(
                    concept(json!({ "value": link("next/value") })),
                    &[("this", "this"), ("value", "next")],
                ),
                read(
                    read_there,
                    &[("this", "next"), ("left", "left"), ("right", "right")],
                ),
            ],
        )?;
        let expected: Vec<String> = (found.iter())
            .map(|of| row(of, &[&number(9), &number(1)]))
            .collect();
        assert_eq!(
            answered(&commits, vec![whole], &asked, &["left", "right"]).await?,
            expected,
            "read in {layer}"
        );
    }
    Ok(())
}
