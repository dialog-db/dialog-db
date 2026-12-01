//! Invariants the canonical rule identity claims, pinned as tests. A
//! failing test here is a place where a rule's identity, or what is
//! keyed by it, is not what the design says.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Environment;
use crate::attribute::query::AttributeQuery;
use crate::attribute::{AttributeDescriptor, Cardinality, Type};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::PlanCache;
use crate::concept::query::adornment::Adornment;
use crate::error::TypeError;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::attribute::tests::every_read;
use crate::rule::body::{TERMS_FORMAT, format_of};
use crate::rule::deductive::DeductiveRule;
use crate::rule::deductive::descriptor::DeductiveRuleDescriptor;
use crate::rule::inductive::InductiveRule;
use crate::term::Term;
use crate::{Entity, the};
use serde_json::{Value, json};

fn compile(json: Value) -> DeductiveRule {
    let descriptor: DeductiveRuleDescriptor =
        serde_json::from_value(json).expect("descriptor parses");
    descriptor.compile().expect("rule compiles")
}

/// A premise over `social/knows`, its field called `field`.
fn knows_as(field: &str, of: &str, is: &str) -> Value {
    json!({
        "assert": { "with": { field: { "the": "social/knows", "as": "entity:" } } },
        "where": {
            "this": { "?": { "name": of } },
            field: { "?": { "name": is } }
        }
    })
}

fn friend_rule(when: Vec<Value>) -> DeductiveRule {
    compile(json!({
        "deduce": { "with": { "friend": { "the": "social/friend", "as": "entity:" } } },
        "when": when,
    }))
}

/// A rule the previous release stored sits under the hash of its bytes,
/// not under its identity. It is not live there: no permanent
/// compatibility path reads it, and `Branch::upgrade_rules` re-installs
/// it under its identity. The bytes spell every field as the previous
/// release did, with its `cardinality` and an empty `description`; the
/// repository's migration tests replay bytes captured from `main`.
#[dialog_common::test]
fn a_rule_the_previous_release_stored_is_inert_under_its_byte_hash() {
    let legacy = json!({
        "deduce": {
            "with": {
                "friend": {
                    "description": "",
                    "the": "social/friend",
                    "cardinality": "one",
                    "as": "entity:"
                }
            }
        },
        "when": [{
            "assert": { "with": {
                "knows": {
                    "description": "",
                    "the": "social/knows",
                    "cardinality": "one",
                    "as": "entity:"
                }
            }},
            "where": {
                "this": { "?": { "name": "this" } },
                "knows": { "?": { "name": "friend" } }
            }
        }]
    });
    let bytes = serde_ipld_dagcbor::to_vec(&legacy).expect("the legacy form encodes");
    let hash = blake3::hash(&bytes);
    let stored_under: crate::Entity = format!(
        "rule:{}",
        base58::ToBase58::to_base58(hash.as_bytes().as_ref())
    )
    .parse()
    .expect("an entity");
    let rule = DeductiveRule::decode(&bytes).expect("a legacy rule decodes");
    assert!(
        !rule.stored_as(&stored_under),
        "the rule is not live under the hash of the bytes it was stored as"
    );
    assert!(
        rule.stored_as(&rule.this()),
        "it is live under its identity"
    );
}

/// "Two authors writing one rule under different names, for the head
/// and the body alike, ... install one rule." A premise's field name
/// only ties a body variable to the attribute, so calling the field
/// `knows` or `acquaintance` is one rule.
#[dialog_common::test]
fn a_premise_field_name_does_not_distinguish_a_rule() {
    let knows = friend_rule(vec![
        knows_as("knows", "this", "x"),
        knows_as("knows", "x", "friend"),
    ]);
    let acquaintance = friend_rule(vec![
        knows_as("acquaintance", "this", "x"),
        knows_as("acquaintance", "x", "friend"),
    ]);
    assert_eq!(knows.this(), acquaintance.this());
}

/// A rule's plan is keyed by its identity and the spelling of its head.
/// Two rules of one identity whose heads spell the same operand names
/// but pair them with the other attribute are two working spellings:
/// `H{a: attr1, b: attr2} :- P{p: ?a}, Q{q: ?b}` and `H{b: attr1, a:
/// attr2} :- P{p: ?b}, Q{q: ?a}`. Their plans bind `a` from different
/// premises, so the cache must plan each; it hands the second the
/// first's plan.
#[dialog_common::test]
fn a_plan_is_cached_by_the_working_spelling_it_was_planned_for() {
    let head = |a: &str, b: &str| {
        json!({ "with": {
            a: { "the": "x/attr1", "as": "entity:" },
            b: { "the": "x/attr2", "as": "entity:" }
        }})
    };
    let premise = |the: &str, field: &str, var: &str| {
        json!({
            "assert": { "with": { field: { "the": the, "as": "entity:" } } },
            "where": { "this": { "?": { "name": "this" } }, field: { "?": { "name": var } } }
        })
    };
    let one = compile(json!({
        "deduce": head("a", "b"),
        "when": [premise("x/p", "p", "a"), premise("x/q", "q", "b")],
    }));
    let other = compile(json!({
        "deduce": head("b", "a"),
        "when": [premise("x/p", "p", "b"), premise("x/q", "q", "a")],
    }));
    assert_eq!(one.this(), other.this(), "one rule, two spellings");
    let scope = Environment::new();
    let adornment = Adornment::binding(&one.conclusion().sorted_operands(), &scope);
    let cache = PlanCache::default();
    let planned_one = cache.get_or_plan(&one, adornment, || one.plan(&scope));
    assert_eq!(planned_one, one.plan(&scope));
    let planned_other = cache.get_or_plan(&other, adornment, || other.plan(&scope));
    assert_eq!(
        planned_other,
        other.plan(&scope),
        "the other spelling gets its own plan, not the first's"
    );
}

/// Each rule is stored: `this()` names it, `encode()` spells it, and
/// what decodes from the spelling is the rule stored under that name.
fn assert_stored_deductive(name: &str, rule: &DeductiveRule) {
    let identity = rule.this();
    let decoded = DeductiveRule::decode(&rule.encode())
        .unwrap_or_else(|error| panic!("{name}: the body decodes: {error}"));
    assert!(
        decoded.stored_as(&identity),
        "{name}: the body decodes to the rule stored under its identity"
    );
}

fn assert_stored_inductive(name: &str, rule: &InductiveRule) {
    let identity = rule.this();
    let decoded = InductiveRule::decode(&rule.encode())
        .unwrap_or_else(|error| panic!("{name}: the body decodes: {error}"));
    assert!(
        decoded.stored_as(&identity),
        "{name}: the body decodes to the rule stored under its identity"
    );
}

/// A concept of one field, `out`, the head every grid rule concludes.
fn probe() -> ConceptDescriptor {
    ConceptDescriptor::try_from(vec![(
        "out",
        AttributeDescriptor::new(the!("probe/out"), "", Cardinality::Many, None),
    )])
    .expect("the probe concept")
}

/// A grid rule's body: `out` and the relation `the` bound from source
/// attributes of `this`, beside the read under test. An optional read
/// of a relation nothing binds does not compile, so the body binds it;
/// where the read names its relation, `the` is used once and blank.
fn grid_body(read: Proposition) -> Vec<Premise> {
    vec![
        AttributeQuery::new(
            Term::from(the!("probe.source/relation")),
            Term::<Entity>::var("this"),
            Term::var("the"),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .into(),
        AttributeQuery::new(
            Term::from(the!("probe.source/out")),
            Term::<Entity>::var("this"),
            Term::var("out"),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .into(),
        Premise::Assert(read),
    ]
}

/// Every rule reading an attribute directly, in every position and kind
/// the grid of attribute reads covers, is stored: as a deductive rule,
/// and as an inductive rule asserting and retracting its head.
#[dialog_common::test]
fn every_rule_reading_an_attribute_is_stored_under_its_identity() {
    for (name, read) in every_read() {
        let deductive = DeductiveRule::new(probe(), grid_body(read.clone()))
            .unwrap_or_else(|error| panic!("{name}: compiles as a deductive rule: {error}"));
        assert_stored_deductive(&format!("deduce {name}"), &deductive);
        assert_eq!(
            format_of(&deductive.encode()),
            Some(TERMS_FORMAT),
            "{name}: a rule reading an attribute is written in the format of terms"
        );
        let asserting = InductiveRule::new(probe(), grid_body(read.clone()))
            .unwrap_or_else(|error| panic!("{name}: compiles as an inductive rule: {error}"));
        assert_stored_inductive(&format!("assert! {name}"), &asserting);
        let retracting = InductiveRule::retracting(probe(), grid_body(read))
            .unwrap_or_else(|error| panic!("{name}: compiles as a retracting rule: {error}"));
        assert_stored_inductive(&format!("retract! {name}"), &retracting);
    }
}

/// Every concept's own rule, and every rule by which it selects its
/// rows, is stored too, though nothing stores one: a field of either
/// cardinality, typed or not, alone or beside another field, read from
/// stored facts or through a rule that derives it.
#[dialog_common::test]
fn every_rule_a_concept_writes_for_itself_is_stored_under_its_identity() {
    let cardinalities = [("one", Cardinality::One), ("many", Cardinality::Many)];
    let types = [
        ("text", Some(Type::String)),
        ("entity", Some(Type::Entity)),
        ("any", None),
    ];
    let mut concepts = Vec::new();
    for (cardinality_name, cardinality) in cardinalities {
        for (type_name, content) in types {
            let name = AttributeDescriptor::new(the!("probe/name"), "", cardinality, content);
            let tag = AttributeDescriptor::new(the!("probe/tag"), "", Cardinality::Many, None);
            concepts.push((
                format!("name {cardinality_name} {type_name}"),
                ConceptDescriptor::try_from(vec![("name", name.clone())]).expect("a concept"),
            ));
            concepts.push((
                format!("name {cardinality_name} {type_name}, tag"),
                ConceptDescriptor::try_from(vec![("name", name), ("tag", tag)]).expect("a concept"),
            ));
        }
    }
    for (name, concept) in concepts {
        assert_stored_deductive(&format!("own rule of {name}"), &concept.implicit_rule());
        for (through, derived) in [("stored", false), ("derived", true)] {
            let selecting =
                DeductiveRule::selecting(&concept, &|_: &ConceptFieldDescriptor| derived)
                    .unwrap_or_else(|error| panic!("{name}: selects {through}: {error}"));
            assert_stored_deductive(&format!("selecting rule of {name}, {through}"), &selecting);
        }
    }
}

/// A concept's field named `this` would be the entity, so no rule may
/// conclude one. A concept's own rule and its selecting rules take their
/// spelling only when asked, and are refused for it as they compile,
/// before any spelling, as every other rule is.
#[dialog_common::test]
fn a_rule_a_concept_writes_for_itself_is_refused_a_field_named_this() {
    let concept = ConceptDescriptor::try_from(vec![(
        "this",
        AttributeDescriptor::new(the!("probe/this"), "", Cardinality::One, None),
    )])
    .expect("a concept may name a field `this`; its rules may not");
    for (through, derived) in [("stored", false), ("derived", true)] {
        let refused = DeductiveRule::selecting(&concept, &|_: &ConceptFieldDescriptor| derived);
        assert!(
            matches!(&refused, Err(TypeError::ReservedField { field }) if field == "this"),
            "selecting {through}: refused for the field: {refused:?}"
        );
    }
}
