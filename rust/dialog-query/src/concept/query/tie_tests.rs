//! Candidates of one cell that stand equal: where they come from decides
//! before the hash of their values does. What is stored stands over what a
//! rule concludes, and of two rules' the one in force since later. A newer
//! fact wins over an older one all the same, whichever way each came about.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::rules::{Installed, Ranks, RuleSource};
use super::{Election, Entry};
use crate::query::{Application as _, Output as _};
use crate::rule::DeduceDescriptor;
use crate::selection::Standing;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{ConceptQuery, Match, Parameters, Term, Value};
use dialog_corpus::history::Edition;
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

/// Three rules conclude the cell from three facts of one commit, and the
/// first and the last give one value: the last rule's value is read, though
/// the first gives it too and the one between gives another.
#[dialog_common::test]
async fn the_latest_rule_wins_where_an_earlier_one_gives_its_value_too() -> anyhow::Result<()> {
    for (one, other) in PAIRS {
        let facts: &[(&str, &str)] = &[
            ("from/one", one),
            ("from/other", other),
            ("from/third", one),
        ];
        for (rules, expected) in [
            (["from/one", "from/other", "from/third"], one),
            (["from/one", "from/third", "from/other"], other),
            (["from/other", "from/one", "from/third"], one),
            (["from/third", "from/other", "from/one"], one),
        ] {
            let read = elected(&rules, &[facts]).await?;
            assert_eq!(read, [text(expected)], "{rules:?} of {one} and {other}");
        }
    }
    Ok(())
}

/// A value stored before, which an earlier rule concludes again from a newer
/// fact, counts as that rule's at the newer fact: a later rule's value of
/// the same commit wins over it, as it would were nothing stored.
#[dialog_common::test]
async fn a_value_stored_before_does_not_decide_a_newer_tie() -> anyhow::Result<()> {
    for (one, other) in PAIRS {
        let commits: &[&[(&str, &str)]] = &[
            &[("cell/value", one)],
            &[("from/one", one), ("from/other", other)],
        ];
        let read = elected(&["from/one", "from/other"], commits).await?;
        assert_eq!(read, [text(other)], "{one} stored before, {other} later");
    }
    Ok(())
}

/// Every order of `entries`.
fn orders<T: Clone>(entries: &[T]) -> Vec<Vec<T>> {
    if entries.len() < 2 {
        return vec![entries.to_vec()];
    }
    let mut found = Vec::new();
    for at in 0..entries.len() {
        let mut rest = entries.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            found.push(order);
        }
    }
    found
}

/// The election keeps the same candidate in whatever order it meets them:
/// the newest, of those that stand equal the one whose source ranks first,
/// also where another source gives its value too.
#[dialog_common::test]
fn it_elects_alike_in_every_order() -> anyhow::Result<()> {
    let at = |edition: u64| Some(Standing::new(Some((Edition::new(edition), [0; 32]))));
    let rule = |nth: u64| -> anyhow::Result<_> {
        let entity = format!("rule:{nth}").parse()?;
        Ok(Some(RuleSource::new(Installed::Registered(nth), entity)))
    };
    // What each candidate says, the edition it stands at and its source,
    // then the value and the source the election keeps.
    type Case = (
        Vec<(&'static str, u64, Option<RuleSource>)>,
        &'static str,
        Option<RuleSource>,
    );
    let cases: Vec<Case> = vec![
        (
            vec![("a", 1, rule(1)?), ("b", 1, rule(2)?), ("a", 1, rule(3)?)],
            "a",
            rule(3)?,
        ),
        (
            vec![("s", 1, None), ("a", 1, rule(1)?), ("b", 1, rule(2)?)],
            "s",
            None,
        ),
        (
            vec![("a", 0, None), ("a", 1, rule(1)?), ("b", 1, rule(2)?)],
            "b",
            rule(2)?,
        ),
        (
            vec![("x", 2, rule(1)?), ("a", 1, rule(3)?), ("s", 1, None)],
            "x",
            rule(1)?,
        ),
        (
            vec![("a", 1, rule(1)?), ("a", 1, None), ("b", 1, rule(2)?)],
            "a",
            None,
        ),
    ];
    for (candidates, value, source) in cases {
        let sources = candidates
            .iter()
            .filter_map(|(_, _, source)| source.clone());
        let ranks = Ranks::of(sources);
        for order in orders(&candidates) {
            let entries = order.iter().map(|(value, edition, source)| Entry {
                standing: at(*edition),
                installed: ranks.rank(source.as_ref()),
                joined: false,
                value: text(value),
                identity: Vec::new(),
                carrier: (),
            });
            let kept = Election::plain(Cardinality::One).resolve(entries.collect())?;
            let [kept] = kept.as_slice() else {
                anyhow::bail!("one is kept of {order:?}");
            };
            assert_eq!(kept.value, text(value), "{order:?}");
            assert_eq!(kept.installed, ranks.rank(source.as_ref()), "{order:?}");
        }
    }
    Ok(())
}

/// One value three rules give, from facts of three ages, and another a
/// fourth rule gives: the three are joined before the election, in whatever
/// order they are met, into one that stands as they do together and counts
/// as from the newest of them, so the same candidate is kept every time.
#[dialog_common::test]
fn it_joins_and_elects_alike_in_every_order() -> anyhow::Result<()> {
    let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
    let rule = |nth: u64| -> anyhow::Result<_> {
        let entity = format!("rule:{nth}").parse()?;
        Ok(Some(RuleSource::new(Installed::Registered(nth), entity)))
    };
    // "x" drawn from the third commit and as new as the fifth by the last
    // rule, of the fourth, and drawn from the fourth and as new as the fifth
    // by the first rule, which is the newest of the three. "y" stands as
    // that one does, by a rule between the first and the last.
    let newest = at(4).beside(&at(5));
    let candidates = [
        ("x", at(3).beside(&at(5)), rule(4)?),
        ("x", at(4), rule(3)?),
        ("x", newest.clone(), rule(1)?),
        ("y", newest, rule(2)?),
    ];
    let sources = candidates
        .iter()
        .filter_map(|(_, _, source)| source.clone());
    let ranks = Ranks::of(sources);
    for order in orders(&candidates) {
        let entries = order.iter().map(|(value, standing, source)| Entry {
            standing: Some(standing.clone()),
            installed: ranks.rank(source.as_ref()),
            joined: false,
            value: text(value),
            identity: Vec::new(),
            carrier: (),
        });
        let kept = Election::plain(Cardinality::One).resolve(entries.collect())?;
        let [kept] = kept.as_slice() else {
            anyhow::bail!("one is kept");
        };
        let met: Vec<_> = order
            .iter()
            .map(|(value, _, source)| (value, source))
            .collect();
        assert_eq!(kept.value, text("y"), "{met:?}");
        assert_eq!(kept.installed, ranks.rank(rule(2)?.as_ref()), "{met:?}");
    }
    Ok(())
}
