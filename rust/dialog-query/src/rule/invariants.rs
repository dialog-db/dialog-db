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
use crate::corpus::Value as Stored;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::attribute::tests::every_read;
use crate::rule::analyzer::AnalyzedRule;
use crate::rule::body::{WRITES_FORMAT, format_of};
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
/// compatibility path reads it, and `Branch::migrate` re-installs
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
    let read = match rule.stored() {
        // Of a rule that no definition says, laid over a query alone.
        Stored::Bytes(body) => DeductiveRule::read_unstored(&body),
        stored => DeductiveRule::restore(&stored).ok(),
    };
    assert!(
        read.unwrap_or_else(|| panic!("{name}: it reads back"))
            .stored_as(&rule.this()),
        "{name}: it reads back as the rule stored under its identity"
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

/// Where a definition says `rule`, what a branch stores of it reads back as the
/// rule, under its name. Whether one does.
fn assert_restored(name: &str, rule: &DeductiveRule) -> bool {
    let named = match rule.clone().defined() {
        Err(TypeError::NoDefinition { .. }) => return false,
        named => named.unwrap_or_else(|error| panic!("{name}: is named: {error}")),
    };
    let restored = DeductiveRule::restore(&named.stored())
        .unwrap_or_else(|error| panic!("{name}: is restored: {error}"));
    assert_eq!(restored.this(), named.this(), "{name}: one name");
    assert_eq!(restored.stored(), named.stored(), "{name}: one value");
    assert!(restored.plan_key().is_some(), "{name}: its plans are kept");
    let heads = (restored.heads()).unwrap_or_else(|error| panic!("{name}: has heads: {error}"));
    let mut keys = vec![restored.plan_key()];
    for head in &heads {
        let key = head.rule.plan_key();
        assert!(key.is_some(), "{name}: the plans of a head are kept");
        assert!(!keys.contains(&key), "{name}: apart from those of others");
        keys.push(key);
        assert_spelled_late(name, head.rule.analysis());
    }
    assert_spelled_late(name, restored.analysis());
    let compiled = (restored.descriptor().compile())
        .unwrap_or_else(|error| panic!("{name}: compiles as restored: {error}"));
    assert!(
        restored.earlier_identity() == compiled.earlier_identity()
            && restored.encode() == compiled.encode(),
        "{name}: spelled late as it is where it compiles"
    );
    true
}

/// A rule read from its definition runs by the names that gives it, so nothing
/// that reading or running it asks takes the spelling the release before this
/// one named it by.
fn assert_spelled_late(name: &str, analysis: &AnalyzedRule) {
    let spelled = (analysis.canonical.as_ref()).unwrap_or_else(|| panic!("{name}: is spelled"));
    assert!(!spelled.is_taken(), "{name}: spelled before it is asked");
}

/// [`assert_restored`], of a rule that writes.
fn assert_restored_effect(name: &str, rule: &InductiveRule) {
    let restored = InductiveRule::restore(&rule.stored())
        .unwrap_or_else(|error| panic!("{name}: is restored: {error}"));
    assert_eq!(restored.this(), rule.this(), "{name}: one name");
    assert_eq!(restored.label(), rule.label(), "{name}: one trigger");
    assert_spelled_late(name, restored.analysis());
    let compiled = (restored.descriptor().compile())
        .unwrap_or_else(|error| panic!("{name}: compiles as restored: {error}"));
    assert!(
        restored.earlier_identity() == compiled.earlier_identity()
            && restored.encode() == compiled.encode(),
        "{name}: spelled late as it is where it compiles"
    );
}

/// The rule `compiled` is; `None` where no definition says it, so that no
/// effect is it.
fn effect(name: &str, compiled: Result<InductiveRule, TypeError>) -> Option<InductiveRule> {
    match compiled {
        Err(TypeError::NoDefinition { .. }) => None,
        compiled => {
            let rule = compiled.unwrap_or_else(|error| panic!("{name}: compiles: {error}"));
            assert_restored_effect(name, &rule);
            Some(rule)
        }
    }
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
/// and as an inductive rule asserting and retracting its head. An
/// inductive rule reading a relation that is a variable is refused as it
/// compiles: no write could wake it by what that read reads.
#[dialog_common::test]
fn every_rule_reading_an_attribute_is_stored_under_its_identity() {
    let mut said = [0, 0];
    for (name, read) in every_read() {
        let deductive = DeductiveRule::unstored(probe(), grid_body(read.clone()))
            .unwrap_or_else(|error| panic!("{name}: compiles as a deductive rule: {error}"));
        assert_stored_deductive(&format!("deduce {name}"), &deductive);
        said[usize::from(assert_restored(&name, &deductive))] += 1;
        assert_eq!(
            format_of(&deductive.encode()),
            Some(WRITES_FORMAT),
            "{name}: a rule reading an attribute is written as a set of writes"
        );
        if name.starts_with("the=var") {
            for refused in [
                InductiveRule::new(probe(), grid_body(read.clone())),
                InductiveRule::retracting(probe(), grid_body(read)),
            ] {
                assert!(
                    matches!(refused, Err(TypeError::UnnamedRelation { .. })),
                    "{name}: an inductive rule reading a variable relation is refused"
                );
            }
            continue;
        }
        for (kind, rule) in [
            (
                "assert!",
                InductiveRule::new(probe(), grid_body(read.clone())),
            ),
            (
                "retract!",
                InductiveRule::retracting(probe(), grid_body(read.clone())),
            ),
        ] {
            let name = format!("{kind} {name}");
            if let Some(rule) = effect(&name, rule) {
                assert_stored_inductive(&name, &rule);
            }
        }
    }
    assert!(
        said[0] > 0 && said[1] > 0,
        "{said:?}: with none and with one"
    );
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
                DeductiveRule::selecting(&concept, &|field: &ConceptFieldDescriptor| {
                    derived.then(|| field.the().clone())
                })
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
        let refused = DeductiveRule::selecting(&concept, &|field: &ConceptFieldDescriptor| {
            derived.then(|| field.the().clone())
        });
        assert!(
            matches!(&refused, Err(TypeError::ReservedField { field }) if field == "this"),
            "selecting {through}: refused for the field: {refused:?}"
        );
    }
}

/// A rule is stored as the rule it is: its body decodes to the rule
/// stored under its identity, and spells again to the bytes it was
/// stored as.
fn assert_round_trips(name: &str, this: Entity, stored: &[u8], decoded: (Entity, Vec<u8>)) {
    assert_eq!(
        decoded.0, this,
        "{name}: the body decodes to the rule stored under its identity"
    );
    assert_eq!(
        decoded.1, stored,
        "{name}: and spells again to the bytes it was stored as"
    );
    let body: Value = serde_ipld_dagcbor::from_slice(stored).expect("a body");
    let mut strays = Vec::new();
    stray_bindings(&body, &mut strays);
    assert!(
        strays.is_empty(),
        "{name}: a premise binds only its concept's entity, fields and layers, not {strays:?}"
    );
}

/// The rule `rule` runs, the premises its analysis evaluates, compiled
/// as a rule of its own.
fn running(name: &str, rule: &DeductiveRule) -> DeductiveRule {
    DeductiveRule::unstored(
        rule.conclusion().clone(),
        rule.analysis().premises().cloned().collect(),
    )
    .unwrap_or_else(|error| panic!("{name}: the premises it runs compile: {error}"))
}

/// A rule runs the rule it is stored as: the premises it evaluates are
/// the rule under its identity, and are what the rule read back from
/// its body evaluates.
fn assert_runs_as_stored(name: &str, rule: &DeductiveRule) {
    let rule = &rule.clone().laid();
    let decoded =
        DeductiveRule::read_unstored(&rule.encode()).unwrap_or_else(|| panic!("{name}: decodes"));
    let runs = running(name, rule);
    assert_eq!(
        runs.this(),
        rule.this(),
        "{name}: the premises it runs are the rule it is identified as"
    );
    assert_eq!(
        runs.encode(),
        running(name, &decoded).encode(),
        "{name}: it runs what the rule read back from its body runs"
    );
}

/// The names each concept application in `node`, at any depth, binds
/// beside its entity, its concept's fields and the variable layers those
/// fields read.
fn stray_bindings(node: &Value, strays: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let (Some(Value::Object(with)), Some(Value::Object(bound))) = (
                map.get("assert").and_then(|assert| assert.get("with")),
                map.get("where"),
            ) {
                let layer = |field: &Value| field["in"]["?"]["name"].as_str().map(String::from);
                let known: Vec<String> = with
                    .keys()
                    .cloned()
                    .chain(with.values().filter_map(layer))
                    .chain(["this".to_string()])
                    .collect();
                strays.extend(bound.keys().filter(|key| !known.contains(key)).cloned());
            }
            map.values().for_each(|value| stray_bindings(value, strays));
        }
        Value::Array(list) => list.iter().for_each(|value| stray_bindings(value, strays)),
        _ => {}
    }
}

/// An optional field a premise binds to a blank is read by no one, and
/// is not part of the rule: two rules that differ only in what they name
/// that field are one rule, and a body binds no field its concept lacks.
#[dialog_common::test]
fn a_premise_field_left_blank_does_not_distinguish_a_rule() {
    let named = |field: &str| {
        compile(json!({
            "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
            "when": [{
                "assert": { "with": {
                    "name": { "the": "probe/name", "as": "text:" },
                    field: { "the": "probe/retired-at", "as": "text:", "optional": true }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } },
                    field: { "?": {} }
                }
            }]
        }))
    };
    let (retired, gone) = (named("retired-at"), named("gone"));
    assert_eq!(
        retired.this(),
        gone.this(),
        "the field's name is not the rule's"
    );
    let decoded = DeductiveRule::decode(&retired.encode()).expect("the body decodes");
    assert_round_trips(
        "optional left blank",
        retired.this(),
        &retired.encode(),
        (decoded.this(), decoded.encode()),
    );
}

/// A premise binding an optional field to a variable nothing else reads,
/// to a blank, or not at all reads the same rows: binding an optional
/// field means present or absent (decided 2026-12-01). So the three are
/// one rule, under one identity, the rule that does not read the field.
#[dialog_common::test]
fn an_optional_field_bound_once_left_blank_or_left_out_is_one_rule() {
    let spelled = |term: Option<Value>| {
        let mut bound = json!({
            "this": { "?": { "name": "this" } },
            "name": { "?": { "name": "name" } }
        });
        if let Some(term) = term {
            bound["retired-at"] = term;
        }
        compile(json!({
            "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
            "when": [{
                "assert": { "with": {
                    "name": { "the": "probe/name", "as": "text:" },
                    "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
                } },
                "where": bound
            }]
        }))
    };
    let out = spelled(None);
    let without = compile(json!({
        "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "probe/name", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "name": { "?": { "name": "name" } } }
        }]
    }));
    assert_eq!(
        out.this(),
        without.this(),
        "left out, the rule does not read the field"
    );
    for (how, term) in [
        ("bound once", json!({ "?": { "name": "retired" } })),
        ("left blank", json!({ "?": {} })),
    ] {
        let rule = spelled(Some(term));
        assert_eq!(
            rule.this(),
            out.this(),
            "{how}: one rule with the field left out"
        );
        assert_eq!(rule.encode(), out.encode(), "{how}: one body");
    }
}

/// A premise that binds one of its concept's optional fields to a
/// variable nothing else reads is stored as the rule it is. The identity
/// spells a variable used once as a blank, and a premise drops an
/// optional field it binds to a blank, so a body that blanked it would
/// decode to the rule without the field, under another identity.
#[dialog_common::test]
fn a_premise_binding_an_optional_field_once_is_stored_as_the_rule_it_is() {
    let rule = compile(json!({
        "deduce": { "with": { "name": { "the": "probe.view/name", "as": "text:" } } },
        "when": [{
            "assert": { "with": {
                "name": { "the": "probe/name", "as": "text:" },
                "retired-at": { "the": "probe/retired-at", "as": "text:", "optional": true }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "retired-at": { "?": { "name": "retired" } }
            }
        }]
    }));
    let stored = rule.encode();
    let decoded = DeductiveRule::decode(&stored).expect("the body decodes");
    assert_eq!(
        decoded.canonical_descriptor(),
        rule.canonical_descriptor(),
        "the body decodes to the premises it was spelled with"
    );
    assert_round_trips(
        "optional bound once",
        rule.this(),
        &stored,
        (decoded.this(), decoded.encode()),
    );
}

/// How a grid premise binds one of its concept's fields.
#[derive(Clone, Copy, Debug)]
enum Binding {
    /// To a variable nothing else reads.
    Once,
    /// To a variable another premise binds too.
    Again,
    /// To a blank.
    Blank,
    /// Not at all.
    Out,
}

/// A grid rule's premises: `out` from `probe.source/out` of `this`, the
/// variable each field bound `Again` reads from `probe.source/<field>`,
/// and the application under test, asserted or under `unless`, of a
/// concept of the fields `a` and `b`, each required or optional.
fn concept_body(fields: [(&str, bool, Binding); 2], unless: bool) -> Vec<Premise> {
    let read = |the: &str, variable: &str| -> Premise {
        let proposition: Proposition = serde_json::from_value(json!({
            "assert": { "with": { "v": { "the": the, "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": variable } } }
        }))
        .expect("a read");
        Premise::Assert(proposition)
    };
    let mut premises = vec![read("probe.source/out", "out")];
    let mut with = serde_json::Map::new();
    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), json!({ "?": { "name": "this" } }));
    for (field, optional, binding) in fields {
        let mut descriptor = json!({ "the": format!("probe/{field}"), "as": "text:" });
        if optional {
            descriptor["optional"] = json!(true);
        }
        with.insert(field.into(), descriptor);
        let term = match binding {
            Binding::Once => json!({ "?": { "name": format!("{field}-once") } }),
            Binding::Again => {
                let variable = format!("{field}-again");
                premises.push(read(&format!("probe.source/{field}"), &variable));
                json!({ "?": { "name": variable } })
            }
            Binding::Blank => json!({ "?": {} }),
            Binding::Out => continue,
        };
        bound.insert(field.into(), term);
    }
    let application: Proposition =
        serde_json::from_value(json!({ "assert": { "with": with }, "where": bound }))
            .expect("an application");
    premises.push(if unless {
        Premise::Unless(Negation(application))
    } else {
        Premise::Assert(application)
    });
    premises
}

/// Every rule applying a concept of a required and an optional field, or
/// of two required ones, in any order, each field bound once, again, to
/// a blank or not at all, asserted or under `unless`, is stored as the
/// rule it is: as a deductive rule, and as an inductive rule asserting
/// and retracting its head. Under `unless` a variable nothing else binds
/// is refused on a required field, as every rule kind refuses it; on an
/// optional field it is the field left out, as a blank there is. A
/// concept of two optional fields is no concept, so no rule applies one.
#[dialog_common::test]
fn every_rule_applying_a_concept_of_optional_fields_is_stored_as_the_rule_it_is() {
    let optional = |descriptor| {
        ConceptFieldDescriptor::optional(AttributeDescriptor::new(
            descriptor,
            "",
            Cardinality::One,
            Some(Type::String),
        ))
    };
    let only_optional = ConceptDescriptor::try_from(vec![
        ("a".to_string(), optional(the!("probe/a"))),
        ("b".to_string(), optional(the!("probe/b"))),
    ]);
    assert!(
        matches!(only_optional, Err(TypeError::EmptyConcept)),
        "a concept of optional fields alone is refused: {only_optional:?}"
    );
    let bindings = [Binding::Once, Binding::Again, Binding::Blank, Binding::Out];
    for (a, b) in [(false, false), (false, true), (true, false)] {
        for first in bindings {
            for second in bindings {
                for unless in [false, true] {
                    let fields = [("a", a, first), ("b", b, second)];
                    let name = format!(
                        "a {} {first:?}, b {} {second:?}{}",
                        if a { "optional" } else { "required" },
                        if b { "optional" } else { "required" },
                        if unless { ", under unless" } else { "" }
                    );
                    let body = || concept_body(fields, unless);
                    let once = (!a && matches!(first, Binding::Once))
                        || (!b && matches!(second, Binding::Once));
                    if unless && once {
                        let refused = [
                            ("deduce", DeductiveRule::new(probe(), body()).err()),
                            ("assert!", InductiveRule::new(probe(), body()).err()),
                            ("retract!", InductiveRule::retracting(probe(), body()).err()),
                        ];
                        for (kind, error) in refused {
                            assert!(
                                matches!(error, Some(TypeError::RequiredBindings { .. })),
                                "{kind} {name}: refused, a variable under unless bound nowhere else: {error:?}"
                            );
                        }
                        continue;
                    }
                    let deductive = DeductiveRule::unstored(probe(), body())
                        .unwrap_or_else(|error| panic!("deduce {name}: compiles: {error}"));
                    let stored = deductive.encode();
                    let decoded = DeductiveRule::read_unstored(&stored)
                        .unwrap_or_else(|| panic!("deduce {name}: decodes"));
                    assert_restored(&name, &deductive);
                    assert_round_trips(
                        &format!("deduce {name}"),
                        deductive.this(),
                        &stored,
                        (decoded.this(), decoded.encode()),
                    );
                    assert_runs_as_stored(&format!("deduce {name}"), &deductive);
                    let inductive = [
                        ("assert!", InductiveRule::new(probe(), body())),
                        ("retract!", InductiveRule::retracting(probe(), body())),
                    ];
                    for (kind, rule) in inductive {
                        let Some(rule) = effect(&format!("{kind} {name}"), rule) else {
                            continue;
                        };
                        let stored = rule.encode();
                        let decoded = InductiveRule::decode(&stored)
                            .unwrap_or_else(|error| panic!("{kind} {name}: decodes: {error}"));
                        assert_round_trips(
                            &format!("{kind} {name}"),
                            rule.this(),
                            &stored,
                            (decoded.this(), decoded.encode()),
                        );
                    }
                }
            }
        }
    }
}

/// How a grid premise binds one of its layer slots.
#[derive(Clone, Copy, Debug)]
enum Slot {
    /// Not at all: the field reads in any layer.
    Unbound,
    /// To a blank.
    Blank,
    /// To `?layer`, which nothing else reads, so two slots binding it read
    /// in one layer whichever it is.
    Shared,
    /// To a variable of its own nothing else reads.
    Own,
    /// To `?again`, which another premise reads.
    Again,
}

/// A grid rule reading `ping` in the slot `slots[0]` and `pong` in
/// `slots[1]`, each slot bound as `bindings` says (a slot both name is
/// bound as the first says), with a premise reading `?again` when a slot
/// binds it.
fn layered_rule(slots: [&str; 2], bindings: [Slot; 2]) -> Result<DeductiveRule, TypeError> {
    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), json!({ "?": { "name": "this" } }));
    bound.insert("ping".into(), json!({ "?": { "name": "seen" } }));
    bound.insert("pong".into(), json!({ "?": { "name": "heard" } }));
    let mut again = false;
    for (slot, binding) in slots.iter().zip(bindings) {
        if bound.contains_key(*slot) {
            continue;
        }
        let term = match binding {
            Slot::Unbound => continue,
            Slot::Blank => json!({ "?": {} }),
            Slot::Shared => json!({ "?": { "name": "layer" } }),
            Slot::Own => json!({ "?": { "name": format!("{slot}-own") } }),
            Slot::Again => {
                again = true;
                json!({ "?": { "name": "again" } })
            }
        };
        bound.insert((*slot).into(), term);
    }
    let mut when = vec![json!({
        "assert": { "with": {
            "ping": { "the": "cmd/ping", "as": "entity:", "in": { "?": { "name": slots[0] } } },
            "pong": { "the": "cmd/pong", "as": "entity:", "in": { "?": { "name": slots[1] } } }
        } },
        "where": bound
    })];
    if again {
        when.push(json!({
            "assert": { "with": { "v": { "the": "probe.source/layer", "as": "entity:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "again" } } }
        }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "seen": { "the": "log/seen", "as": "entity:" },
            "heard": { "the": "log/heard", "as": "entity:" }
        } },
        "when": when
    }))
    .expect("a descriptor");
    descriptor.compile_unstored()
}

/// Every rule reading two fields of one premise in layer slots, the slots
/// apart, shared, or one named like the other field, and each unbound,
/// blank, or bound to a variable shared, of its own, or read elsewhere,
/// runs the rule it is stored as.
#[dialog_common::test]
fn every_rule_reading_fields_in_layer_slots_runs_the_rule_it_is_stored_as() {
    let bindings = [
        Slot::Unbound,
        Slot::Blank,
        Slot::Shared,
        Slot::Own,
        Slot::Again,
    ];
    for slots in [["a", "b"], ["a", "a"], ["pong", "b"]] {
        for first in bindings {
            for second in bindings {
                let name = format!("{slots:?} {first:?} {second:?}");
                let rule = layered_rule(slots, [first, second])
                    .unwrap_or_else(|error| panic!("{name}: compiles: {error}"));
                let stored = rule.encode();
                let decoded = DeductiveRule::read_unstored(&stored)
                    .unwrap_or_else(|| panic!("{name}: decodes"));
                assert_restored(&name, &rule);
                assert_round_trips(
                    &name,
                    rule.this(),
                    &stored,
                    (decoded.this(), decoded.encode()),
                );
                assert_runs_as_stored(&name, &rule);
            }
        }
    }
}

/// How a grid premise binds its field `pong`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Pong {
    /// To `?seen`, which the premise beside it binds.
    Bound,
    /// To a blank.
    Blank,
    /// Not at all.
    Absent,
}

/// A grid rule concluding what `this` pings from a premise beside one
/// reading `ping` (bound to a blank) in the slot `slots[0]` and `pong`,
/// bound as `pong` says and optional when `optional`, in `slots[1]`,
/// under `unless` when `negated`. A slot named like neither field is
/// bound as `layer` says. A slot named like a field is one the premise
/// leaves unbound, whatever it binds the field to.
fn negatable_rule(
    slots: [&str; 2],
    layer: Slot,
    pong: Pong,
    optional: bool,
    negated: bool,
) -> Result<DeductiveRule, TypeError> {
    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), json!({ "?": { "name": "this" } }));
    bound.insert("ping".into(), json!({ "?": {} }));
    match pong {
        Pong::Bound => {
            bound.insert("pong".into(), json!({ "?": { "name": "seen" } }));
        }
        Pong::Blank => {
            bound.insert("pong".into(), json!({ "?": {} }));
        }
        Pong::Absent => {}
    }
    let mut again = false;
    for slot in slots {
        if slot == "ping" || slot == "pong" || bound.contains_key(slot) {
            continue;
        }
        let term = match layer {
            Slot::Unbound => continue,
            Slot::Blank => json!({ "?": {} }),
            Slot::Shared => json!({ "?": { "name": "layer" } }),
            Slot::Own => json!({ "?": { "name": format!("{slot}-own") } }),
            Slot::Again => {
                again = true;
                json!({ "?": { "name": "again" } })
            }
        };
        bound.insert(slot.into(), term);
    }
    let mut pong_field =
        json!({ "the": "cmd/halt", "as": "entity:", "in": { "?": { "name": slots[1] } } });
    if optional {
        pong_field["optional"] = json!(true);
    }
    let layered = json!({
        "assert": { "with": {
            "ping": { "the": "cmd/stop", "as": "entity:", "in": { "?": { "name": slots[0] } } },
            "pong": pong_field
        } },
        "where": bound
    });
    let mut when = vec![json!({
        "assert": { "with": { "ping": { "the": "cmd/ping", "as": "entity:" } } },
        "where": { "this": { "?": { "name": "this" } }, "ping": { "?": { "name": "seen" } } }
    })];
    if again {
        when.push(json!({
            "assert": { "with": { "v": { "the": "probe.source/layer", "as": "entity:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "again" } } }
        }));
    }
    let mut unless = Vec::new();
    if negated {
        unless.push(layered);
    } else {
        when.push(layered);
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "seen": { "the": "log/seen", "as": "entity:" } } },
        "when": when,
        "unless": unless
    }))
    .expect("a descriptor");
    descriptor.compile_unstored()
}

/// Every rule reading two fields of one premise in layer slots, the slots
/// apart, shared, or named like a field (its own or the other's), the
/// field a slot names bound, left blank or left out, required or
/// optional, the premise asserted or under `unless`, that compiles has a
/// body that decodes to the rule of its identity and its body, and runs
/// the rule it is stored as. A field read in the slot named like it under
/// `unless`, its value left blank or left out, compiles; so does a
/// premise whose optional field, dropped as it reads nothing, shares its
/// slot's variable with another.
#[dialog_common::test]
fn every_rule_reading_a_field_in_a_layer_slot_under_unless_or_optional_is_stored_as_it_is() {
    let layers = [
        Slot::Unbound,
        Slot::Blank,
        Slot::Shared,
        Slot::Own,
        Slot::Again,
    ];
    let mut compiled = 0;
    for slots in [
        ["a", "b"],
        ["a", "a"],
        ["pong", "b"],
        ["pong", "pong"],
        ["ping", "pong"],
    ] {
        for layer in layers {
            for pong in [Pong::Bound, Pong::Blank, Pong::Absent] {
                for optional in [false, true] {
                    for negated in [false, true] {
                        let name = format!(
                            "{slots:?} {layer:?} {pong:?} optional {optional} unless {negated}"
                        );
                        let Ok(rule) = negatable_rule(slots, layer, pong, optional, negated) else {
                            continue;
                        };
                        compiled += 1;
                        let stored = rule.encode();
                        let decoded = DeductiveRule::read_unstored(&stored)
                            .unwrap_or_else(|| panic!("{name}: decodes"));
                        assert_restored(&name, &rule);
                        assert_round_trips(
                            &name,
                            rule.this(),
                            &stored,
                            (decoded.this(), decoded.encode()),
                        );
                        assert_runs_as_stored(&name, &rule);
                    }
                }
            }
        }
    }
    assert!(compiled > 100, "{compiled} grid rules compiled");
    for (slots, layer, pong, optional, negated) in [
        (["pong", "pong"], Slot::Unbound, Pong::Blank, false, true),
        (["pong", "b"], Slot::Unbound, Pong::Absent, false, true),
        (["a", "b"], Slot::Shared, Pong::Absent, true, false),
        (["a", "b"], Slot::Shared, Pong::Blank, true, false),
    ] {
        let rule = negatable_rule(slots, layer, pong, optional, negated);
        assert!(
            rule.is_ok(),
            "{slots:?} {layer:?} {pong:?} optional {optional} unless {negated}: {rule:?}"
        );
    }
}
