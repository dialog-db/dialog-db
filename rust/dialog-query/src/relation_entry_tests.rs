//! The in-memory [`RuleRegistry`] resolves a relation `l/title` and the
//! entry `title` of the collection `l` alike (#1082): a concept over
//! either name reads what the rules under both derive, as it reads the
//! same facts stored. The reads of a branch, over every kind of read, are
//! `relation_entry_tests` of `dialog-repository`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Value;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};

use crate::query::{Application as _, Output as _, PremiseQuery};
use crate::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn title(the: &str) -> Json {
    json!({ "the": the, "as": "text:", "cardinality": "many" })
}

fn entries(domain: &str) -> Json {
    json!({
        "the": { "domain": domain, "keyed": "dictionary" }, "as": "text:", "cardinality": "many"
    })
}

/// `l {*} <- s {*}`, or `l/title <- x/e`.
fn rule(collection: bool) -> Result<DeductiveRule> {
    let (head, body, terms) = match collection {
        true => (
            json!({ "v": entries("l") }),
            json!({ "s": entries("s") }),
            json!({ "this": variable("this"), "s": variable("v"), "s/key": variable("v/key") }),
        ),
        false => (
            json!({ "v": title("l/title") }),
            json!({ "s": title("x/e") }),
            json!({ "this": variable("this"), "s": variable("v") }),
        ),
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": head },
        "when": [{ "assert": { "with": body }, "where": terms }]
    }))?;
    Ok(descriptor.compile()?)
}

#[dialog_common::test]
async fn it_resolves_a_relation_and_its_entry_alike() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let mut wrong = Vec::new();
    for (named, collection, relation) in [
        ("a rule of the collection", true, false),
        ("a rule of the relation", false, true),
        ("a rule of each", true, true),
    ] {
        let repo = test_repo(&operator, &profile).await;
        let derived = repo.branch("derived").open().perform(&operator).await?;
        let stored = repo.branch("stored").open().perform(&operator).await?;
        let mut registry = RuleRegistry::new();
        let mut writes = Vec::new();
        if collection {
            registry.register(rule(true)?)?;
            writes.extend([("s/title", "l/title", "one"), ("s/note", "l/note", "two")]);
        }
        if relation {
            registry.register(rule(false)?)?;
            writes.push(("x/e", "l/title", "three"));
        }
        for (source, the, is) in writes {
            for (branch, the) in [(&derived, source), (&stored, the)] {
                branch
                    .transaction()
                    .assert(AttributeStatement {
                        the: the.parse::<Relation>()?,
                        of: "id:a".parse()?,
                        is: Value::String(is.into()),
                        cardinality: Some(Cardinality::Many),
                    })
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
            }
        }
        let derived = TestEnv::new(&derived, &operator, registry);
        let stored = TestEnv::new(&stored, &operator, RuleRegistry::new());
        for (fields, terms, names) in [
            (
                json!({ "a": title("l/title") }),
                json!({ "this": variable("this"), "a": variable("a") }),
                vec!["a"],
            ),
            (
                json!({ "l": entries("l") }),
                json!({ "this": variable("this"), "l": variable("l"), "l/key": variable("k") }),
                vec!["k", "l"],
            ),
            (
                json!({ "a": title("l/title"), "l": entries("l") }),
                json!({
                    "this": variable("this"), "a": variable("a"),
                    "l": variable("l"), "l/key": variable("k")
                }),
                vec!["a", "k", "l"],
            ),
        ] {
            let read: Proposition =
                serde_json::from_value(json!({ "assert": { "with": fields }, "where": terms }))?;
            let query = PremiseQuery::new(vec![Premise::Assert(read)], names.clone())?;
            let mut answers = Vec::new();
            for source in [&derived, &stored] {
                let mut rows: Vec<Vec<Option<Value>>> = query
                    .clone()
                    .perform(source)
                    .try_vec()
                    .await?
                    .iter()
                    .map(|row| names.iter().map(|name| row.get(name).cloned()).collect())
                    .collect();
                rows.sort_by_key(|row| format!("{row:?}"));
                answers.push(rows);
            }
            assert!(!answers[1].is_empty(), "{named}: {fields}");
            if answers[0] != answers[1] {
                wrong.push(format!(
                    "{named}: {fields}: {:?}, stored {:?}",
                    answers[0], answers[1]
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An entry on a cycle of its own, beside a rule deriving it from a stored
/// fact: from outside the collection, or another entry of it, read by
/// either name. Both names of the entry read what is derived, in whatever
/// order the rules come.
#[dialog_common::test]
async fn it_reads_an_entry_that_recurs_beside_what_it_is_derived_from() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let at = |key: &str| {
        json!({
            "assert": { "with": { "a": entries("l") } },
            "where": { "this": variable("this"), "a": variable("v"), "a/key": { "text:": key } }
        })
    };
    let attribute = |the: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": variable("this"), "is": variable("v") }
        })
    };
    let concept = |the: &str| {
        json!({
            "assert": { "with": { "a": title(the) } },
            "where": { "this": variable("this"), "a": variable("v") }
        })
    };
    let compile = |entry: bool, when: Json| -> Result<DeductiveRule> {
        let head = match entry {
            true => json!({
                "attribute": entries("l"), "of": variable("this"),
                "key": { "text:": "title" }, "is": variable("v")
            }),
            false => json!({
                "attribute": title("l/title"), "of": variable("this"), "is": variable("v")
            }),
        };
        let descriptor: DeduceDescriptor =
            serde_json::from_value(json!({ "deduce": [head], "when": [when] }))?;
        Ok(descriptor.compile()?)
    };
    let mut wrong = Vec::new();
    for (stored, from, when) in [
        ("x/e", "outside, an attribute", attribute("x/e")),
        ("l/note", "the relation, an attribute", attribute("l/note")),
        ("l/note", "the relation, a concept", concept("l/note")),
        ("l/note", "the entry, a concept", at("note")),
    ] {
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(AttributeStatement {
                the: stored.parse::<Relation>()?,
                of: "id:a".parse()?,
                is: Value::String("three".into()),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        for (entry, reversed) in [(true, false), (true, true), (false, false), (false, true)] {
            let mut rules = vec![compile(true, at("title"))?, compile(entry, when.clone())?];
            if reversed {
                rules.reverse();
            }
            let mut registry = RuleRegistry::new();
            for rule in rules {
                registry.register(rule)?;
            }
            let source = TestEnv::new(&branch, &operator, registry);
            for (name, premise) in [("relation", concept("l/title")), ("entry", at("title"))] {
                let read: Proposition = serde_json::from_value(premise)?;
                let query = PremiseQuery::new(vec![Premise::Assert(read)], ["v"])?;
                let rows = query.perform(&source).try_vec().await?;
                let rows: Vec<_> = rows.iter().map(|row| row.get("v").cloned()).collect();
                if rows != [Some(Value::String("three".into()))] {
                    wrong.push(format!(
                        "from {from}, headed by the entry {entry}, reversed {reversed}, \
                         the {name}: {rows:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
