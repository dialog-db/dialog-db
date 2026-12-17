//! What a rule concludes from a premise that binds one of its concept's
//! optional fields, as compiled and as read back from its stored body.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::corpus::Composite;
use crate::error::TypeError;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::rule::deductive::DeductiveRule;
use crate::rule::inductive::InductiveRule;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::Any;
use crate::{ConceptDescriptor, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

/// A rule concluding `probe.view/name` from a premise that binds the
/// concept's optional `retired-at` to `?retired`; `reads` says whether
/// another premise reads `?retired` again.
fn rule(reads: bool) -> DeductiveRule {
    let mut when = vec![json!({
        "assert": { "with": {
            "name": { "the": "probe/name", "as": "text:" },
            "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } },
            "retired-at": { "?": { "name": "retired" } }
        }
    })];
    if reads {
        when.push(json!({
            "assert": { "with": {
                "name": { "the": "probe/name", "as": "text:" },
                "noted-at": { "the": "probe/noted-at", "as": "text:", "optional": true }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "noted-at": { "?": { "name": "retired" } }
            }
        }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
        "when": when
    }))
    .expect("a rule descriptor");
    descriptor.compile().expect("the rule compiles")
}

/// The names `rule` concludes `probe.view/name` for, over a branch where
/// alice has a `retired-at` and bob has none.
async fn concluded(rule: DeductiveRule) -> anyhow::Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = Entity::new()?;
    let bob = Entity::new()?;
    branch
        .transaction()
        .assert(the!("probe/name").of(alice.clone()).is("alice".to_string()))
        .assert(the!("probe/retired-at").of(alice).is("2026".to_string()))
        .assert(the!("probe/name").of(bob).is("bob".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let head: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "name": { "the": "probe.view/name", "as": "text:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows = ConceptQuery {
        terms,
        predicate: head,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut names = Vec::new();
    for row in rows {
        let Value::String(name) = row.lookup(&Term::<Any>::var("name"))?.content()? else {
            anyhow::bail!("a name is text");
        };
        names.push(name);
    }
    names.sort();
    Ok(names)
}

/// Binding an optional field to a variable reads the field set-widened:
/// an entity without it is concluded for, its variable `Absent`. So the
/// rule concludes for alice and bob, as 0.5.0 did. Read back from its
/// body, a rule concludes what it did as compiled, whether or not
/// anything reads the variable again.
///
/// This is the language's meaning, decided by the maintainer on
/// 2026-12-01: binding an optional field to a variable means present or
/// absent. A rule says presence explicitly, with a required field or an
/// attribute premise.
#[dialog_common::test]
async fn a_premise_binding_an_optional_field_concludes_with_or_without_it() -> anyhow::Result<()> {
    for reads in [false, true] {
        let compiled = rule(reads);
        let decoded = DeductiveRule::decode(&compiled.encode()).map_err(anyhow::Error::msg)?;
        let as_compiled = concluded(compiled).await?;
        let as_read_back = concluded(decoded).await?;
        if !reads {
            assert_eq!(as_compiled, vec!["alice", "bob"], "as compiled");
        }
        assert_eq!(
            as_read_back, as_compiled,
            "reads again: {reads}; as read back"
        );
    }
    Ok(())
}

/// A head reading `probe.view/title` from `?x`, or the variable `head`.
fn title_head(head: &str) -> ConceptDescriptor {
    serde_json::from_value(json!({
        "with": { head: { "the": "probe.view/title", "as": "text:" } }
    }))
    .expect("a head")
}

/// A premise over a concept with the field `title`, binding the
/// misspelled `titel` to `?x`, and `title` to `?t` when `title` is set.
fn misspelled(title: bool) -> serde_json::Value {
    let mut bound = json!({
        "this": { "?": { "name": "this" } },
        "titel": { "?": { "name": "x" } }
    });
    if title {
        bound["title"] = json!({ "?": { "name": "t" } });
    }
    json!({
        "assert": { "with": { "title": { "the": "probe/title", "as": "text:" } } },
        "where": bound
    })
}

/// Every way an author compiles a rule: a descriptor read from JSON, and
/// a premise built and handed to `DeductiveRule::new` and
/// `InductiveRule::new`.
fn authored(head: &str, premise: serde_json::Value) -> Vec<(&'static str, Result<(), TypeError>)> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { head: { "the": "probe.view/title", "as": "text:" } } },
        "when": [premise]
    }))
    .expect("a descriptor parses");
    let built = || -> Vec<Premise> {
        let proposition: Proposition =
            serde_json::from_value(premise.clone()).expect("a premise parses");
        vec![Premise::Assert(proposition)]
    };
    vec![
        ("json", descriptor.compile().map(|_| ())),
        (
            "new",
            DeductiveRule::new(title_head(head), built()).map(|_| ()),
        ),
        (
            "inductive",
            InductiveRule::new(title_head(head), built()).map(|_| ()),
        ),
    ]
}

/// An author's premise that binds a field its concept does not have (a
/// misspelling) is refused, by every way a rule is compiled. Where the
/// misspelled variable is the one the head reads, the head's variable is
/// unbound, refused as it was before the check. Where nothing else reads
/// it, it is refused as a field the concept does not have: no binding is
/// dropped from what an author wrote.
#[dialog_common::test]
fn a_premise_binding_a_field_its_concept_lacks_is_refused() {
    for (entry, result) in authored("x", misspelled(false)) {
        assert!(
            matches!(&result, Err(TypeError::UnboundVariable { .. })),
            "{entry}, the head reads the misspelled variable: {result:?}"
        );
    }
    for (entry, result) in authored("t", misspelled(true)) {
        assert!(
            matches!(&result, Err(TypeError::UnknownField { field }) if field == "titel"),
            "{entry}, nothing else reads the misspelled variable: {result:?}"
        );
    }
}

/// The names `rule` concludes `probe.view/name` for, over a branch where
/// alice is flagged and retired, bob is flagged and not retired, and
/// carol is retired and not flagged.
async fn concluded_unless(rule: DeductiveRule) -> anyhow::Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = Entity::new()?;
    let bob = Entity::new()?;
    let carol = Entity::new()?;
    branch
        .transaction()
        .assert(the!("probe/name").of(alice.clone()).is("alice".to_string()))
        .assert(
            the!("probe/flagged")
                .of(alice.clone())
                .is("yes".to_string()),
        )
        .assert(the!("probe/retired-at").of(alice).is("2026".to_string()))
        .assert(the!("probe/name").of(bob.clone()).is("bob".to_string()))
        .assert(the!("probe/flagged").of(bob).is("yes".to_string()))
        .assert(the!("probe/name").of(carol.clone()).is("carol".to_string()))
        .assert(the!("probe/retired-at").of(carol).is("2026".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let head: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "name": { "the": "probe.view/name", "as": "text:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows = ConceptQuery {
        terms,
        predicate: head,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut names = Vec::new();
    for row in rows {
        let Value::String(name) = row.lookup(&Term::<Any>::var("name"))?.content()? else {
            anyhow::bail!("a name is text");
        };
        names.push(name);
    }
    names.sort();
    Ok(names)
}

/// Under `unless`, a premise binding an optional field to a variable
/// nothing else reads tests what the concept without that field tests:
/// the entity's required part, here `flagged`. Whether the entity has
/// the optional field decides nothing, as a blank there decides nothing
/// and as leaving the field out decides nothing. So the rule excludes
/// alice and bob, both flagged, whichever has `retired-at`, and
/// concludes for carol alone.
#[dialog_common::test]
async fn under_unless_an_optional_field_bound_once_tests_the_concept_without_it()
-> anyhow::Result<()> {
    let rule = |retired: Option<serde_json::Value>| -> DeductiveRule {
        let mut bound = json!({ "this": { "?": { "name": "this" } } });
        if let Some(term) = retired {
            bound["retired-at"] = term;
        }
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "name": { "the": "probe/name", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "name": { "?": { "name": "name" } } }
            }],
            "unless": [{
                "assert": { "with": {
                    "flagged": { "the": "probe/flagged", "as": "text:" },
                    "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
                } },
                "where": bound
            }]
        }))
        .expect("a descriptor");
        descriptor.compile().expect("the rule compiles")
    };
    for (how, retired) in [
        ("bound once", Some(json!({ "?": { "name": "retired" } }))),
        ("left blank", Some(json!({ "?": {} }))),
        ("left out", None),
    ] {
        assert_eq!(
            concluded_unless(rule(retired)).await?,
            vec!["carol"],
            "{how}: unless tests the flag alone"
        );
    }
    Ok(())
}

/// A rule concluding `probe.view/card`, a record of a person's name and
/// their optional `retired-at`, built in its body:
/// `card == {name: ?name, retired: ?retired}`.
fn card_rule() -> DeductiveRule {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "card": { "the": "probe.view/card", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": {
                    "name": { "the": "probe/name", "as": "text:" },
                    "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } },
                    "retired-at": { "?": { "name": "retired" } }
                }
            },
            {
                "assert": "==",
                "where": {
                    "this": { "match": { "map": [
                        [{ "text:": "name" }, { "?": { "name": "name" } }],
                        [{ "text:": "retired" }, { "?": { "name": "retired" } }]
                    ] } },
                    "is": { "?": { "name": "card" } }
                }
            }
        ]
    }))
    .expect("a rule descriptor");
    descriptor.compile().expect("the rule compiles")
}

/// The cards `rule` concludes, over a branch where alice retired in 2026
/// and bob has not, and carol has two names, one of which retired.
async fn cards(rule: DeductiveRule) -> anyhow::Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = Entity::new()?;
    let bob = Entity::new()?;
    branch
        .transaction()
        .assert(the!("probe/name").of(alice.clone()).is("alice".to_string()))
        .assert(the!("probe/retired-at").of(alice).is("2026".to_string()))
        .assert(the!("probe/name").of(bob).is("bob".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let head: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "card": { "the": "probe.view/card", "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("card".into(), Term::var("card"));
    let rows = ConceptQuery {
        terms,
        predicate: head,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut cards = Vec::new();
    for row in rows {
        cards.push(row.lookup(&Term::<Any>::var("card"))?.content()?);
    }
    cards.sort_by_key(|card| format!("{card:?}"));
    Ok(cards)
}

fn card(entries: &[(&str, &str)]) -> Value {
    Composite::map(
        entries
            .iter()
            .map(|(key, value)| (Value::String((*key).into()), Value::String((*value).into()))),
    )
    .expect("a map")
    .into()
}

/// A rule builds a record of an optional field: an entity without the
/// field concludes a record that does not hold it, as tonk omits a
/// missing optional field, and one with it a record that does. The two
/// are two values, neither superseding the other. Read back from its
/// stored body, the rule concludes the same.
#[dialog_common::test]
async fn a_rule_builds_a_record_without_an_absent_optional_field() -> anyhow::Result<()> {
    let compiled = card_rule();
    let decoded = DeductiveRule::decode(&compiled.encode()).map_err(anyhow::Error::msg)?;
    let mut expected = vec![
        card(&[("name", "alice"), ("retired", "2026")]),
        card(&[("name", "bob")]),
    ];
    expected.sort_by_key(|card| format!("{card:?}"));
    assert_eq!(cards(compiled).await?, expected, "as compiled");
    assert_eq!(cards(decoded).await?, expected, "as read back");
    Ok(())
}
