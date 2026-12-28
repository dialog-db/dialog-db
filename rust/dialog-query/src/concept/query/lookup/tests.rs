//! Lookups by value of a relation rules give: each finds what a read of the
//! whole relation holds under its value, and all of them together cost one
//! such read and what they find.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::tally;
use crate::query::{Application as _, Output as _};
use crate::recall::BodyMemo as _;
use crate::rule::DeduceDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Binding, ConceptQuery, Match, Parameters, Term, Type, Value};
use dialog_corpus::{Cardinality, Changes, Update as _};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::helpers::arrive;
use futures_util::stream;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn attribute(the: &str, kind: Option<&str>, cardinality: &str) -> Json {
    let mut attribute = json!({ "the": the, "cardinality": cardinality });
    if let Some(kind) = kind {
        attribute["as"] = kind.into();
    }
    attribute
}

fn read(the: &str, kind: Option<&str>, cardinality: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "v": attribute(the, kind, cardinality) } },
        "where": { "this": var(of), "v": var(is) }
    })
}

/// `v/big` of `?a`, concluded as `?z` from `when`.
fn big(kind: Option<&str>, cardinality: &str, when: Vec<Json>) -> Json {
    json!({
        "deduce": [{
            "attribute": attribute("v/big", kind, cardinality),
            "of": var("a"),
            "is": var("z")
        }],
        "when": when
    })
}

/// Each way rules give `v/big`, by name: one rule, which answers alone where
/// nothing is stored, two rules, and a rule that follows itself.
fn given(kind: Option<&str>, cardinality: &str) -> [(&'static str, Vec<Json>); 3] {
    let copy = |the: &str| big(kind, cardinality, vec![read(the, kind, "many", "a", "z")]);
    let step = big(
        kind,
        cardinality,
        vec![
            read("v/step", Some("entity:"), "many", "a", "b"),
            read("v/big", kind, cardinality, "b", "z"),
        ],
    );
    [
        ("one rule", vec![copy("v/raw")]),
        ("two rules", vec![copy("v/raw"), copy("v/other")]),
        ("a recursion", vec![copy("v/raw"), step]),
    ]
}

/// A read of `v/big`, its value the variable `v` of type `of`.
fn asking(kind: Option<&str>, cardinality: &str, of: Option<Type>) -> anyhow::Result<ConceptQuery> {
    let predicate = serde_json::from_value(json!({
        "with": { "v": attribute("v/big", kind, cardinality) }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    let value = match of {
        Some(of) => Term::typed_var("v", of.into()),
        None => Term::var("v"),
    };
    terms.insert("v".into(), value);
    Ok(ConceptQuery { predicate, terms })
}

fn thing(at: usize) -> Value {
    Value::Entity(format!("v:{at}").parse().expect("an entity"))
}

/// Each of `facts`, a relation, what it is about and what it holds, in a
/// change of its own per list.
type Facts = Vec<Vec<(&'static str, usize, Value)>>;

/// What `query` answers each of `callers`, all in one read, with how many
/// rows were joined with them and how many facts it read, and the same of a
/// read by no value.
struct Answered {
    found: Vec<String>,
    met: usize,
    streamed: usize,
    whole: Vec<Match>,
    whole_streamed: usize,
}

async fn answer(
    rules: &[Json],
    facts: Facts,
    query: &ConceptQuery,
    callers: &[Value],
) -> anyhow::Result<Answered> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    for list in facts {
        let mut changes = Changes::new();
        for (the, of, is) in list {
            let Value::Entity(of) = thing(of) else {
                unreachable!("a thing is an entity")
            };
            changes.associate(the.parse()?, of, is, Cardinality::Many);
        }
        arrive(&branch, &operator, changes).await?;
    }
    let mut registry = RuleRegistry::new();
    for rule in rules {
        let rule = serde_json::from_value::<DeduceDescriptor>(rule.clone())?;
        registry.register(rule.compile()?)?;
    }
    let source = TestEnv::new(&branch, &operator, registry.clone());
    let whole = query.clone().evaluate(Match::new().seed(), &source);
    let whole = whole.try_vec().await?;
    let whole_streamed = source.streamed();

    let source = TestEnv::new(&branch, &operator, registry);
    let mut rows = Vec::new();
    for (at, value) in callers.iter().enumerate() {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("asker"), thing(at))?;
        row.bind(&Term::<Any>::var("v"), value.clone())?;
        rows.push(Ok(row));
    }
    tally::take();
    let found = query.clone().evaluate(stream::iter(rows), &source);
    let found = found.try_vec().await?;
    Ok(Answered {
        met: tally::take(),
        streamed: source.streamed(),
        found: said(&found)?,
        whole,
        whole_streamed,
    })
}

/// Who asked, what was found and the value it was found by, in order.
fn said(rows: &[Match]) -> anyhow::Result<Vec<String>> {
    let mut said = Vec::new();
    for row in rows {
        let held = ["asker", "this", "v"].map(|name| match row.get(name) {
            Some(Binding::Present(value)) => format!("{value:?}"),
            other => format!("{other:?}"),
        });
        said.push(held.join(" "));
    }
    said.sort();
    Ok(said)
}

/// What each of `callers` meets of `whole`, joined with every row of it.
fn joined(whole: &[Match], query: &ConceptQuery, callers: &[Value]) -> anyhow::Result<Vec<String>> {
    let value = query.terms.get("v").expect("a term for the value");
    let mut rows = Vec::new();
    for (at, asked) in callers.iter().enumerate() {
        for row in whole {
            let mut caller = Match::new();
            caller.bind(&Term::<Any>::var("asker"), thing(at))?;
            caller.bind(&Term::<Any>::var("v"), asked.clone())?;
            let held = |name: &str| row.value_of(name).expect("a value").clone();
            if caller.bind(value, held("v")).is_ok() {
                caller.bind(&Term::<Any>::var("this"), held("this"))?;
                rows.push(caller);
            }
        }
    }
    said(&rows)
}

/// Many lookups cost one read of the relation and what they find, however the
/// rules give it, also where some of it is stored beside.
#[dialog_common::test]
async fn it_joins_each_lookup_with_the_rows_of_its_value() -> anyhow::Result<()> {
    const THINGS: usize = 60;
    let callers: Vec<Value> = (0..THINGS).map(|at| thing(1000 + at)).collect();
    for cardinality in ["many", "one"] {
        for stored in [false, true] {
            for (name, rules) in given(Some("entity:"), cardinality) {
                let mut facts = Vec::new();
                for at in 0..THINGS {
                    facts.push(("v/raw", at, thing(1000 + at)));
                    facts.push(("v/other", at, thing(2000 + at)));
                    if stored {
                        facts.push(("v/big", THINGS + at, thing(1000 + at)));
                    }
                }
                let query = asking(Some("entity:"), cardinality, None)?;
                let place = format!("{name}, {cardinality}, stored {stored}");
                let answered = answer(&rules, vec![facts], &query, &callers).await?;
                let expected = joined(&answered.whole, &query, &callers)?;
                assert!(!expected.is_empty(), "{place}");
                assert_eq!(answered.found, expected, "{place}");
                assert_eq!(answered.met, expected.len(), "{place}");
                assert_eq!(answered.streamed, answered.whole_streamed, "{place}");
            }
        }
    }
    Ok(())
}

/// Under one value a thing, a value another displaced is no answer to who
/// asks by it: the newest stands, and of two as new the greater.
#[dialog_common::test]
async fn it_never_finds_a_value_that_lost_its_cell() -> anyhow::Result<()> {
    let text = |is: &str| Value::String(is.into());
    let facts = vec![
        vec![("v/raw", 1, text("old")), ("v/raw", 2, text("old"))],
        vec![
            ("v/raw", 1, text("new")),
            ("v/raw", 3, text("less")),
            ("v/raw", 3, text("more")),
        ],
    ];
    let callers = ["old", "new", "less", "more"].map(text);
    for (name, rules) in given(Some("text:"), "one") {
        let query = asking(Some("text:"), "one", None)?;
        let answered = answer(&rules, facts.clone(), &query, &callers).await?;
        let row = |asker: usize, of: usize| {
            let value = &callers[asker];
            format!("{:?} {:?} {value:?}", thing(asker), thing(of))
        };
        let expected = vec![row(0, 2), row(1, 1), row(3, 3)];
        assert_eq!(answered.found, expected, "{name}");
    }
    Ok(())
}

/// A lookup finds the numbers its variable reads as the one it asks with,
/// whatever type holds them, and no other: the same rows a join with every
/// row of the relation leaves. A fraction is not asked of a whole variable:
/// the plan of a rule says whether that meets the number below it.
#[dialog_common::test]
async fn it_finds_a_number_as_the_variable_reads_it() -> anyhow::Result<()> {
    let numbers = [
        Value::UnsignedInt(1),
        Value::SignedInt(1),
        Value::Float(1.0),
        Value::Float(1.5),
        Value::Float(-0.0),
        Value::UnsignedInt(0),
        Value::SignedInt(-1),
        Value::Float(f64::NAN),
        Value::String("1".into()),
    ];
    let facts = |whole: bool| {
        let mut facts = Vec::new();
        for (at, number) in numbers.iter().enumerate() {
            if whole && *number == Value::Float(1.5) {
                continue;
            }
            facts.push(("v/raw", at, number.clone()));
            facts.push(("v/raw", 20, number.clone()));
            facts.push(("v/other", 30 + at, number.clone()));
        }
        vec![facts]
    };
    let types = [None, Some(Type::UnsignedInt), Some(Type::Float)];
    for kind in [None, Some("float:"), Some("natural:"), Some("decimal:1")] {
        for cardinality in ["many", "one"] {
            for (name, rules) in given(kind, cardinality) {
                for of in types {
                    let query = asking(kind, cardinality, of)?;
                    let answered = answer(
                        &rules,
                        facts(of == Some(Type::UnsignedInt)),
                        &query,
                        &numbers,
                    )
                    .await?;
                    assert_eq!(
                        answered.found,
                        joined(&answered.whole, &query, &numbers)?,
                        "{name}, {kind:?}, {cardinality}, asked as {of:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Reads of one query by variables of several types share the rows that left a
/// recursion, and each finds them as its own type reads them, whichever asks
/// first: a whole variable reads 1.5 as 1, and one of any type does not.
#[dialog_common::test]
async fn it_finds_rows_kept_for_a_query_as_each_of_its_variables_reads_them() -> anyhow::Result<()>
{
    let numbers = [
        Value::UnsignedInt(1),
        Value::Float(1.0),
        Value::Float(1.5),
        Value::SignedInt(-1),
        Value::String("1".into()),
    ];
    let types = [None, Some(Type::UnsignedInt), Some(Type::Float)];
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut changes = Changes::new();
    for (at, number) in numbers.iter().enumerate() {
        let Value::Entity(of) = thing(at) else {
            unreachable!("a thing is an entity")
        };
        changes.associate("v/raw".parse()?, of, number.clone(), Cardinality::Many);
    }
    arrive(&branch, &operator, changes).await?;
    let mut registry = RuleRegistry::new();
    let [_, _, (_, recursion)] = given(None, "many");
    for rule in recursion {
        let rule = serde_json::from_value::<DeduceDescriptor>(rule)?;
        registry.register(rule.compile()?)?;
    }
    for first in 0..types.len() {
        let source = TestEnv::new(&branch, &operator, registry.clone());
        for at in 0..types.len() {
            let of = types[(first + at) % types.len()];
            let query = asking(None, "many", of)?;
            let whole = query.clone().evaluate(Match::new().seed(), &source);
            let whole = whole.try_vec().await?;
            let callers = &numbers[..2];
            let mut rows = Vec::new();
            for (at, value) in callers.iter().enumerate() {
                let mut row = Match::new();
                row.bind(&Term::<Any>::var("asker"), thing(at))?;
                row.bind(&Term::<Any>::var("v"), value.clone())?;
                rows.push(Ok(row));
            }
            let found = query.clone().evaluate(stream::iter(rows), &source);
            let found = said(&found.try_vec().await?)?;
            assert_eq!(found, joined(&whole, &query, callers)?, "{first}, {of:?}");
        }
        let memo = source.memo().expect("a memo");
        assert_eq!(memo.exits(), [numbers.len()], "one list for them all");
    }
    Ok(())
}
