//! Rules on a cycle whose premises share no variable, so that each row they
//! read leads to every pair of the rest: thousands of ways to derive a few
//! rows (#1812). They answer as the relation is defined, asked anew and by a
//! subscription after each commit, while facts come and go.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;

/// The marks of the one thing, the tags it has, and the things that share
/// them: a rule yields 6,000 rows from each row it reads.
const MARKS: usize = 20;
const TAGS: usize = 20;
const THINGS: usize = 15;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `of` holds `is`, one of many.
fn many(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

/// `the` of `?x` is `?z`, `when`.
fn rule(the: &str, when: &[Json]) -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("x"),
            "is": var("z")
        }],
        "when": when
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse::<Entity>()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

fn marked(mark: usize) -> Result<AttributeStatement> {
    fact("x/mark", "x:0", Value::UnsignedInt(mark as u128))
}

fn tagged(of: &str, tag: usize) -> Result<AttributeStatement> {
    fact("x/tag", of, Value::String(format!("q{tag}")))
}

fn named(value: Option<&Value>) -> String {
    match value {
        Some(Value::Entity(entity)) => entity.to_string(),
        value => format!("{value:?}"),
    }
}

/// `x/link` holds what `x/from` does, and of a thing that is linked and
/// marked, each thing that shares a tag with it. The second rule reads its own
/// head, so each row it derives is one more to start from.
#[dialog_common::test]
async fn it_derives_each_row_however_many_ways_lead_to_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let rules = [
        rule("x/link", &[many("x/from", "x", var("z"))])?,
        rule(
            "x/link",
            &[
                many("x/link", "x", var("y")),
                many("x/mark", "x", var("m")),
                many("x/tag", "x", var("q")),
                many("x/tag", "z", var("q")),
            ],
        )?,
    ];
    let mut transaction = branch.transaction();
    for rule in &rules {
        transaction = transaction.assert(rule);
    }
    for mark in 0..MARKS {
        transaction = transaction.assert(marked(mark)?);
    }
    for tag in 0..TAGS {
        transaction = transaction.assert(tagged("x:0", tag)?);
        for thing in 1..THINGS {
            transaction = transaction.assert(tagged(&format!("x:{thing}"), tag)?);
        }
    }
    let commit = transaction.commit().publish();
    commit.perform(&session).await?;

    let read: Proposition = serde_json::from_value(many("x/link", "x", var("z")))?;
    let query = PremiseQuery::new(vec![Premise::Assert(read)], ["x", "z"])?;
    let mut live = branch.subscribe(query.clone());
    let mut held = BTreeSet::new();
    let spelled = |rows: &[PremiseRow]| -> BTreeSet<String> {
        let row = |row: &PremiseRow| format!("{} {}", named(row.get("x")), named(row.get("z")));
        rows.iter().map(row).collect()
    };

    let from = |to: &str| fact("x/from", "x:0", Value::Entity(to.parse()?));
    let shared: Vec<String> = (0..THINGS).map(|thing| format!("x:0 x:{thing}")).collect();
    let and = |more: &[&str]| -> BTreeSet<String> {
        let more = more.iter().map(ToString::to_string);
        shared.iter().cloned().chain(more).collect()
    };
    let marks = || (0..MARKS).map(marked).collect::<Result<Vec<_>>>();
    // What is asserted, what is retracted, and the links there are then.
    let steps = [
        (vec![], vec![], BTreeSet::new()),
        (vec![from("y:0")?], vec![], and(&["x:0 y:0"])),
        (
            vec![tagged("x:new", 3)?],
            vec![],
            and(&["x:0 x:new", "x:0 y:0"]),
        ),
        (vec![], vec![tagged("x:new", 3)?], and(&["x:0 y:0"])),
        (vec![], marks()?, BTreeSet::from(["x:0 y:0".to_string()])),
        (marks()?, vec![], and(&["x:0 y:0"])),
        (vec![], vec![from("y:0")?], BTreeSet::new()),
    ];
    for (at, (asserted, retracted, expected)) in steps.into_iter().enumerate() {
        let mut transaction = branch.transaction();
        for fact in asserted {
            transaction = transaction.assert(fact);
        }
        for fact in retracted {
            transaction = transaction.retract(fact);
        }
        transaction.commit().publish().perform(&session).await?;
        let asked = branch.query();
        let asked = asked.select(query.clone()).perform(&session);
        assert_eq!(spelled(&asked.try_vec().await?), expected, "anew at {at}");
        if let Some(change) = live.poll(&session).await? {
            for gone in spelled(&change.retracted) {
                held.remove(&gone);
            }
            held.extend(spelled(&change.asserted));
        }
        assert_eq!(held, expected, "live at {at}");
    }
    Ok(())
}
