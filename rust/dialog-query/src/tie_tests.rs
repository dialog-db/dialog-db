//! Candidates of one cell that stand equal: where they come from decides
//! before the hash of their values does. What is stored stands over what a
//! rule concludes, and of two rules' the one in force since later. A newer
//! fact wins over an older one all the same, whichever way each came about.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::query::{Application as _, Output as _};
use crate::rule::DeduceDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{ConceptQuery, Match, Parameters, Term, Value};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::helpers::arrive;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `cell/value` of a thing, concluded as what it holds of `the`.
fn copy(the: &str) -> Json {
    json!({
        "deduce": [{
            "attribute": { "the": "cell/value", "cardinality": "one" },
            "of": var("a"),
            "is": var("z")
        }],
        "when": [{
            "assert": { "with": { "v": { "the": the, "cardinality": "many" } } },
            "where": { "this": var("a"), "v": var("z") }
        }]
    })
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

/// What a read of `cell/value` answers of the one thing, where each of
/// `commits` wrote its facts in a change of its own and `rules` were taken in
/// that order.
async fn elected(rules: &[&str], commits: &[&[(&str, &str)]]) -> anyhow::Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let of: Entity = "cell:1".parse()?;
    for commit in commits {
        let mut changes = Changes::new();
        for (the, is) in *commit {
            let cardinality = match *the {
                "cell/value" => Cardinality::One,
                _ => Cardinality::Many,
            };
            changes.associate(the.parse()?, of.clone(), text(is), cardinality);
        }
        arrive(&branch, &operator, changes).await?;
    }
    let mut registry = RuleRegistry::new();
    for the in rules {
        let rule = serde_json::from_value::<DeduceDescriptor>(copy(the))?;
        registry.register(rule.compile()?)?;
    }
    let predicate = serde_json::from_value(json!({
        "with": { "v": { "the": "cell/value", "cardinality": "one" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    let query = ConceptQuery { predicate, terms };
    let source = TestEnv::new(&branch, &operator, registry);
    let rows = query
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.value_of("v").cloned())
        .collect())
}

/// Pairs of values, each both ways round, so that no outcome is the hash's.
const PAIRS: [(&str, &str); 6] = [
    ("a", "b"),
    ("b", "a"),
    ("left", "right"),
    ("right", "left"),
    ("0", "1"),
    ("1", "0"),
];

/// Two rules conclude the cell from two facts of one commit: the rule taken
/// later gives its value, whichever value that is.
#[dialog_common::test]
async fn the_later_of_two_rules_wins_a_tie() -> anyhow::Result<()> {
    for (one, other) in PAIRS {
        let facts: &[(&str, &str)] = &[("from/one", one), ("from/other", other)];
        let later = elected(&["from/one", "from/other"], &[facts]).await?;
        assert_eq!(later, [text(other)], "{one} then {other}");
        let later = elected(&["from/other", "from/one"], &[facts]).await?;
        assert_eq!(later, [text(one)], "{other} then {one}");
    }
    Ok(())
}

/// A value stored in the commit a rule concludes another from stands: what is
/// stated outright is over what is concluded beside it.
#[dialog_common::test]
async fn what_is_stored_wins_a_tie_with_what_a_rule_concludes() -> anyhow::Result<()> {
    for (stored, concluded) in PAIRS {
        let facts: &[(&str, &str)] = &[("cell/value", stored), ("from/one", concluded)];
        let read = elected(&["from/one"], &[facts]).await?;
        assert_eq!(
            read,
            [text(stored)],
            "{stored} stored, {concluded} concluded"
        );
    }
    Ok(())
}

/// Where one stands newer there is no tie, and the newer fact gives the
/// value whichever way each came about: an earlier rule's over a later
/// rule's, and a rule's over what was stored before.
#[dialog_common::test]
async fn a_newer_fact_wins_whatever_it_comes_from() -> anyhow::Result<()> {
    for (older, newer) in PAIRS {
        // The rule taken first reads the newer fact.
        let commits: &[&[(&str, &str)]] = &[&[("from/other", older)], &[("from/one", newer)]];
        let read = elected(&["from/one", "from/other"], commits).await?;
        assert_eq!(read, [text(newer)], "an earlier rule's newer {newer}");
        // A rule concludes from a fact newer than the one stored.
        let commits: &[&[(&str, &str)]] = &[&[("cell/value", older)], &[("from/one", newer)]];
        let read = elected(&["from/one"], commits).await?;
        assert_eq!(read, [text(newer)], "a rule's newer {newer}");
        // And what is stored later is over what a rule concluded before.
        let commits: &[&[(&str, &str)]] = &[&[("from/one", older)], &[("cell/value", newer)]];
        let read = elected(&["from/one"], commits).await?;
        assert_eq!(read, [text(newer)], "a stored newer {newer}");
    }
    Ok(())
}
