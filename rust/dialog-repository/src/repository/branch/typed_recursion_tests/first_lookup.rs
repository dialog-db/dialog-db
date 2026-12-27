//! Which of the lookups a step of a recursion could make it makes first.
//!
//! A recursion that makes values looks up what is stored of each thing it
//! holds, one lookup after the other, and makes none once no row is left. So
//! the first of them says how long a replica that holds nothing waits, and how
//! many rows the rest is joined to. It is chosen by what the lookups do and
//! never by what their relations are called.

use super::*;
use anyhow::Context as _;
use dialog_corpus::Cardinality;
use serde_json::{Value as Json, json};

pub(super) fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

pub(super) fn read(the: &str, of: &str, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

/// A rule writing `n/count` of `?a` as `?n` where `when` holds.
fn counts(when: Vec<Json>) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/count", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// One more than each count of `?a` under `most`, where `beside` holds.
pub(super) fn counting(most: u128, beside: Vec<Json>) -> Result<DeductiveRule> {
    let mut when = vec![
        read("n/count", "a", var("m")),
        json!({ "assert": "<", "where": { "of": var("m"), "with": { "natural:": most } } }),
        json!({
            "assert": "math/sum",
            "where": { "of": var("m"), "with": { "natural:": 1 }, "is": var("n") }
        }),
    ];
    when.extend(beside);
    counts(when)
}

/// The rule, what it starts from, and the counts it starts at.
pub(super) fn installed(rule: DeductiveRule) -> Result<Changes> {
    let mut changes = Changes::new();
    counts(vec![read("n/start", "a", var("n"))])?.assert(&mut changes);
    rule.assert(&mut changes);
    changes.associate(
        "n/start".parse()?,
        "t:1".parse()?,
        Value::UnsignedInt(0),
        Cardinality::Many,
    );
    Ok(changes)
}

pub(super) fn names(changes: &mut Changes, the: &str, of: String, is: String) -> Result<()> {
    let is = Value::Entity(is.parse()?);
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
    Ok(())
}

/// How many rows a poll of every count reads, and how many counts there are,
/// where `rule` counts beside `facts`. A lookup that is not made reads none,
/// and a replica that holds nothing does not wait for it.
async fn polled(rule: DeductiveRule, facts: &[(&str, String, String)]) -> Result<(usize, usize)> {
    let (session, peer) = test_session_with_peer().await;
    let mut changes = installed(rule)?;
    for (the, of, is) in facts {
        names(&mut changes, the, of.clone(), is.clone())?;
    }
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    arrive(&main, &session, changes).await?;
    main.refresh(&session).await?;
    let mut reading = main.subscribe(query("n/count", None, None)?).counting();
    reading.poll(&session).await?;
    let read = reading.rows_read().context("the rows are counted")?;
    Ok((read, reading.results().len()))
}

/// A read of a thing written in the rule: that `of` names it by `the`.
pub(super) fn written(the: &str, of: &str) -> Json {
    read(the, of, json!({ "entity:": "e:1" }))
}

/// Ten things that name `t:1` by `the`.
fn naming(the: &'static str) -> Vec<(&'static str, String, String)> {
    (0..10)
        .map(|at| (the, format!("p:{at}"), "t:1".to_string()))
        .collect()
}

/// Every way four relations can be called by four names.
fn namings() -> Vec<[&'static str; 4]> {
    let names = ["s/a", "s/b", "s/y", "s/z"];
    let mut every = Vec::new();
    for at in 0..names.len().pow(4) {
        let called = [64, 16, 4, 1].map(|place| names[at / place % names.len()]);
        if called.iter().collect::<BTreeSet<_>>().len() == called.len() {
            every.push(called);
        }
    }
    every
}

/// A lookup that binds nothing more, here of a thing written in the rule, only
/// leaves rows out. It is made before one that may give several rows, so where
/// it leaves none the other is never made.
#[dialog_common::test]
async fn it_looks_up_first_what_only_leaves_rows_out() -> Result<()> {
    for called in namings() {
        let [leaves_out, gives, after, _] = called;
        let mut facts = naming(gives);
        facts.push((leaves_out, "t:1".into(), "e:2".into()));
        let alone = counting(1, vec![written(leaves_out, "a")])?;
        let both = counting(
            1,
            vec![
                read(gives, "p", var("a")),
                written(after, "p"),
                written(leaves_out, "a"),
            ],
        )?;
        let read = polled(both, &facts).await?;
        assert_eq!(read, polled(alone, &facts).await?, "{called:?}");
        assert_eq!(read.1, 1, "the count it starts at");
    }
    Ok(())
}

/// What is stored of a thing lies beside what the recursion read of it
/// already, and what names it lies elsewhere. So of two lookups the one of the
/// thing goes first, and where it finds nothing the other is never made.
#[dialog_common::test]
async fn it_looks_up_what_is_stored_of_a_thing_before_what_names_it() -> Result<()> {
    for called in namings() {
        let [of_it, naming_it, after_one, after_other] = called;
        let facts = naming(naming_it);
        let alone = vec![read(of_it, "a", var("q")), written(after_one, "q")];
        let mut both = alone.clone();
        both.extend([read(naming_it, "p", var("a")), written(after_other, "p")]);
        let read = polled(counting(1, both)?, &facts).await?;
        let alone = polled(counting(1, alone)?, &facts).await?;
        assert_eq!(read, alone, "{called:?}");
        assert_eq!(read.1, 1, "the count it starts at");
    }
    Ok(())
}

/// Lookups that differ in nothing but where they stand in the rule are told
/// apart by that, so the rule reads as many rows whatever its relations are
/// called, where they hold the same.
#[dialog_common::test]
async fn it_reads_as_many_rows_whatever_two_relations_are_called() -> Result<()> {
    const THINGS: usize = 20;
    let mut found = BTreeSet::new();
    for [one, other, ..] in namings() {
        let rule = counting(
            3,
            vec![
                read(one, "a", var("p")),
                read(other, "a", var("q")),
                read(one, "c", var("a")),
                read(other, "d", var("q")),
            ],
        )?;
        let mut facts = Vec::new();
        for the in [one, other] {
            for (at, step) in (0..THINGS).flat_map(|at| [3, 8, 13].map(|step| (at, step))) {
                let is = (at * 7 + step) % THINGS;
                facts.push((the, format!("t:{at}"), format!("t:{is}")));
            }
        }
        found.insert(polled(rule, &facts).await?);
    }
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found.iter().all(|(_, counts)| *counts == 4), "{found:?}");
    Ok(())
}
