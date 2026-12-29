//! A stored rule names its types.
//!
//! A typed variable and the `type` constraint wrote their type through
//! the derived serde of the query's type lattice, `{"primitive":
//! {"bits": 2}}`, so a stored body, and the identity hashed from it, held
//! a bit mask that changes meaning if the lattice's bits are reordered or
//! extended. A type is now written by the names of its members (see
//! [`wire`](crate::type_system::wire)). These pin that a body holds no
//! bits, that a rule's identity is computed from the names, that every
//! refinement survives a body's round trip, and that the bodies the
//! release before stored still read as the rules they were, under the
//! identity this release gives them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use serde_json::error::Category;
use serde_json::{Value as Json, json};
use std::iter::once;

use crate::error::TypeError;
use crate::rule::body::BodyError;
use crate::rule::{DeductiveRule, DeductiveRuleDescriptor, InductiveRule, InductiveRuleDescriptor};
use crate::type_system::wire::{WireError, encode, legacy, read as read_type};
use crate::type_system::{ConceptRef, NameShape, Primitive, Type as Kind};
use crate::{Entity, Type, Value};

/// The toggle reading its command in `control:`, as the dialog-repository
/// layer tests write it: its `boolean/not` premise types both of its
/// variables boolean.
fn toggle() -> InductiveRule {
    let rule: InductiveRuleDescriptor = serde_json::from_value(json!({
        "assert!": { "with": { "flipped": { "the": "demo.grocery/done", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "with": { "item": {
                    "the": "demo.grocery.toggle/item", "as": "entity:", "in": "control:"
                } } },
                "where": { "this": { "?": {} }, "item": { "?": { "name": "this" } } }
            },
            {
                "assert": { "with": { "done": { "the": "demo.grocery/done", "as": "boolean:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "done": { "?": { "name": "done" } }
                }
            },
            {
                "assert": "boolean/not",
                "where": {
                    "value": { "?": { "name": "done" } },
                    "is": { "?": { "name": "flipped" } }
                }
            }
        ]
    }))
    .expect("a toggle descriptor");
    rule.compile().expect("the toggle compiles")
}

/// A rule whose `type` constraint demands text of the name it derives,
/// with the constraint's type spelled `is`.
fn typed(is: Json) -> DeductiveRule {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "label": { "the": "demo.t/label", "as": "text:" } } },
        "when": [
            {
                "assert": { "with": {
                    "size": { "the": "demo.t/size", "as": "natural:8" },
                    "name": { "the": "demo.t/name" }
                } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "size": { "?": { "name": "size" } },
                    "name": { "?": { "name": "label" } }
                }
            },
            { "assert": "type", "where": { "of": { "?": { "name": "label" } }, "is": is } }
        ]
    }))
    .expect("a typed descriptor");
    rule.compile().expect("the typed rule compiles")
}

/// A rule reading any value of `demo.t/value` and demanding it be of
/// `kind`.
fn demanding(kind: &Kind) -> DeductiveRule {
    demanding_spelled(encode(kind))
}

/// [`demanding`], the type spelled `is`.
fn demanding_spelled(is: Json) -> DeductiveRule {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
        ]
    }))
    .expect("a demanding descriptor");
    rule.compile_unstored()
        .expect("the demanding rule compiles")
}

/// The toggle's body as the release before this one stored it, format 4,
/// measured on that release: both variables of its `boolean/not`
/// premise typed `{"primitive": {"bits": 2}}`.
const TOGGLE_BEFORE: &str = "a26472756c65a2647768656e83a2657768657265a2622330a1613fa1646e616d65627e316474686973a1613fa1646e616d65647468697366617373657274a16477697468a1622330a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e65a2657768657265a2622330a1613fa1646e616d6564746869736474686973a1613fa066617373657274a16477697468a1622330a362617367656e746974793a62696ea167656e746974793a68636f6e74726f6c3a63746865781864656d6f2e67726f636572792e746f67676c652f6974656da2657768657265a2626973a1613fa2646e616d65627e306474797065a1697072696d6974697665a16462697473026576616c7565a1613fa2646e616d65627e316474797065a1697072696d6974697665a1646269747302666173736572746b626f6f6c65616e2f6e6f746761737365727421a16477697468a1627e30a262617368626f6f6c65616e3a637468657164656d6f2e67726f636572792f646f6e6566666f726d617404";

/// The entity the release before this one stored the toggle under.
const TOGGLE_ENTITY_BEFORE: &str = "rule:2JEV1wr6DALNGbSk7pgbTUAcPQhQgZf3ZrmTSn5m9sFL";

/// The typed rule's body as the release before this one stored it, its
/// `type` constraint `{"primitive": {"bits": 1}}`.
const TYPED_BEFORE: &str = "a26472756c65a2647768656e82a2657768657265a2626973a1697072696d6974697665a1646269747301626f66a1613fa1646e616d65627e30666173736572746474797065a2657768657265a3622330a1613fa1646e616d65627e30622331a1613fa06474686973a1613fa1646e616d65647468697366617373657274a16477697468a2622330a1637468656b64656d6f2e742f6e616d65622331a2626173696e61747572616c3a38637468656b64656d6f2e742f73697a6566646564756365a16477697468a1627e30a262617365746578743a637468656c64656d6f2e742f6c6162656c66666f726d617404";

/// The entity the release before this one stored the typed rule under.
const TYPED_ENTITY_BEFORE: &str = "rule:GmJgCSzC72NTQXsaVPbWT8TdbMCSRAry9gRaKyHRrag4";

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
        .collect()
}

/// A stored body as JSON.
fn body_json(bytes: &[u8]) -> Json {
    serde_ipld_dagcbor::from_slice(bytes).expect("a body is dag-cbor")
}

/// Every key anywhere in `json`.
fn keys(json: &Json) -> Vec<String> {
    match json {
        Json::Array(items) => items.iter().flat_map(keys).collect(),
        Json::Object(entries) => entries
            .iter()
            .flat_map(|(key, value)| once(key.clone()).chain(keys(value)))
            .collect(),
        _ => Vec::new(),
    }
}

/// No key of the lattice's derived spelling anywhere in `bytes`.
fn assert_named(bytes: &[u8]) {
    let json = body_json(bytes);
    for key in keys(&json) {
        assert!(
            !["bits", "primitive", "refined"].contains(&key.as_str()),
            "`{key}` in {json}"
        );
    }
}

/// The measured shape: a stored toggle typed its variables by the bit
/// mask. It is now written by the names, and holds no bits anywhere.
#[dialog_common::test]
fn it_stores_a_toggle_by_the_names_of_its_types() {
    let before = body_json(&unhex(TOGGLE_BEFORE));
    let typed_before = &before["rule"]["when"][2]["where"]["is"]["?"]["type"];
    assert_eq!(typed_before, &json!({"primitive": {"bits": 2}}));

    let bytes = toggle().encode();
    assert_named(&bytes);
    let now = body_json(&bytes);
    let premise = now["rule"]["when"]
        .as_array()
        .expect("premises")
        .iter()
        .find(|premise| premise["assert"] == json!("boolean/not"))
        .expect("the boolean/not premise");
    for slot in ["is", "value"] {
        assert_eq!(
            premise["where"][slot]["?"]["type"],
            json!({"type": {"boolean": {}}}),
            "{slot}"
        );
    }
}

/// The toggle the release before stored reads as the same rule: it
/// decodes, is identified by the names of its types (not the entity it
/// was stored under), and writes the body this release writes for it.
#[dialog_common::test]
fn it_reads_a_toggle_a_release_before_names_stored() {
    let stored = InductiveRule::decode(&unhex(TOGGLE_BEFORE)).expect("the earlier body decodes");
    let fresh = toggle();
    assert_eq!(stored.this(), fresh.this(), "one rule");
    assert_eq!(stored.encode(), fresh.encode(), "one body");
    let before: Entity = TOGGLE_ENTITY_BEFORE.parse().expect("an entity");
    assert_ne!(
        stored.this(),
        before,
        "its identity is computed from the names, so it moved"
    );
}

/// The same for a rule holding a `type` constraint: it reads, demands
/// text as it did, and its body now names the type.
#[dialog_common::test]
fn it_reads_a_type_constraint_a_release_before_stored() {
    let stored = DeductiveRule::decode(&unhex(TYPED_BEFORE)).expect("the earlier body decodes");
    let fresh = typed(json!({"type": {"text": {}}}));
    assert_eq!(stored.this(), fresh.this(), "one rule");
    assert_eq!(stored.encode(), fresh.encode(), "one body");
    let before: Entity = TYPED_ENTITY_BEFORE.parse().expect("an entity");
    assert_ne!(stored.this(), before);

    let bytes = stored.encode();
    assert_named(&bytes);
    let json = body_json(&bytes);
    let constraint = json["rule"]["when"]
        .as_array()
        .expect("premises")
        .iter()
        .find(|premise| premise["assert"] == json!("type"))
        .expect("the type constraint");
    assert_eq!(constraint["where"]["is"], json!({"type": {"text": {}}}));
}

/// A rule spelled with the legacy type and the same rule spelled with
/// the named one are one rule: one identity and one body. The identity
/// is a function of the names, however the type was given.
#[dialog_common::test]
fn it_identifies_a_rule_by_its_type_names_however_spelled() {
    let named = typed(json!({"type": {"text": {}}}));
    let derived = typed(legacy(&Kind::from(Type::String)));
    assert_eq!(derived.this(), named.this());
    assert_eq!(derived.encode(), named.encode());

    // `number:` is every number, decimals among them (#1050).
    let numeric = demanding(&Kind::from(Primitive::NUMBERS));
    let by_number = demanding(&Kind::from(Type::Number));
    assert_eq!(numeric.this(), by_number.this(), "one set, one identity");
    let text = demanding(&Kind::from(Type::String));
    assert_ne!(numeric.this(), text.this(), "two sets, two identities");
}

/// Every refinement a `type` constraint can carry survives its body's
/// round trip: the body decodes to a rule with the same identity, which
/// writes the same bytes, and none of it is bits.
#[dialog_common::test]
fn it_keeps_a_refined_type_through_its_body() {
    let symbol = Value::Symbol("todo.list/name".parse().expect("a relation"));
    let kinds = [
        Kind::from(Type::Symbol)
            .with_prefix("todo.list/")
            .and_then(|kind| kind.with_name_shape(NameShape::Position))
            .expect("a keyed collection"),
        Kind::from(Type::String)
            .with_prefix("ali")
            .expect("textual"),
        Kind::from(Type::U8),
        Kind::from(Type::Entity)
            .with_conformance(ConceptRef("concept:abc".into()))
            .expect("an entity conforms"),
        Kind::from(Type::Symbol)
            .with_interval(&symbol, true, true)
            .expect("comparable"),
        Kind::from(Primitive::NUMERIC)
            .with_interval(&Value::SignedInt(3), false, false)
            .expect("comparable"),
    ];
    for kind in kinds {
        let rule = demanding(&kind);
        let bytes = rule.encode();
        assert_named(&bytes);
        let read = DeductiveRule::read_unstored(&bytes).expect("the body decodes");
        assert_eq!(read.this(), rule.this(), "{kind}: one identity");
        assert_eq!(read.encode(), bytes, "{kind}: the same bytes");
    }
}

/// A body in a format this release writes is read strictly: a slot of
/// a named type this release does not know refuses it, by name, as a
/// key anywhere else in it does. So does a key the legacy spelling does
/// not know.
#[dialog_common::test]
fn it_refuses_a_type_slot_it_does_not_know() {
    let bytes = typed(json!({"type": {"text": {}}})).encode();
    let mut json = body_json(&bytes);
    let constraint = json["rule"]["when"]
        .as_array_mut()
        .expect("premises")
        .iter_mut()
        .find(|premise| premise["assert"] == json!("type"))
        .expect("the type constraint");
    constraint["where"]["is"]["colour"] = json!("red");
    let bytes = serde_ipld_dagcbor::to_vec(&json).expect("encodes");
    let error = DeductiveRule::read(&bytes).map(|rule| rule.this());
    assert!(
        matches!(&error, Err(BodyError::Undecodable(reason)) if reason.contains("colour")),
        "an unknown slot is refused as undecodable: {error:?}"
    );

    let mut json = body_json(&unhex(TYPED_BEFORE));
    json["rule"]["when"][0]["where"]["is"]["primitive"]["shade"] = json!(1);
    let bytes = serde_ipld_dagcbor::to_vec(&json).expect("encodes");
    let error = DeductiveRule::read(&bytes).map(|rule| rule.this());
    assert!(
        matches!(&error, Err(BodyError::Undecodable(reason)) if reason.contains("shade")),
        "an unknown legacy key is refused as undecodable: {error:?}"
    );
}

/// The type of the `type` constraint a stored body holds, read back.
fn constraint_type(bytes: &[u8]) -> Kind {
    let json = body_json(bytes);
    let constraint = json["rule"]["when"]
        .as_array()
        .expect("premises")
        .iter()
        .find(|premise| premise["assert"] == json!("type"))
        .expect("the type constraint")
        .clone();
    read_type(&constraint["where"]["is"]).expect("the type reads")
}

/// A bound past 64 bits, which no bare number in a body can hold, is
/// kept: a rule demanding a natural of at least 2^70, or an integer of
/// at most -2^70, is not the rule demanding any natural, and its body
/// reads back with the bound, whether the rule was spelled with the
/// named type or with the legacy one a release before stored.
#[dialog_common::test]
fn it_keeps_a_bound_past_64_bits_through_its_body() {
    let bounds = [
        (Type::UnsignedInt, Value::UnsignedInt(1u128 << 70), true),
        (Type::SignedInt, Value::SignedInt(-(1i128 << 70)), false),
    ];
    for (value_type, bound, lower) in bounds {
        let unbounded = demanding(&Kind::from(value_type));
        let bounded = Kind::from(value_type)
            .with_interval(&bound, true, lower)
            .expect("comparable");
        for (spelling, rule) in [
            ("named", demanding(&bounded)),
            ("legacy", demanding_spelled(legacy(&bounded))),
        ] {
            assert_ne!(
                rule.this(),
                unbounded.this(),
                "{spelling} {bound:?}: the bound is part of the rule"
            );
            let bytes = rule.encode();
            assert_named(&bytes);
            assert_eq!(
                constraint_type(&bytes),
                bounded,
                "{spelling} {bound:?}: the body holds the bound"
            );
            let read = DeductiveRule::read_unstored(&bytes).expect("the body decodes");
            assert_eq!(
                read.this(),
                rule.this(),
                "{spelling} {bound:?}: one identity"
            );
            assert_eq!(read.encode(), bytes, "{spelling} {bound:?}: the same bytes");
        }
    }
    let wide = encode(
        &Kind::from(Type::UnsignedInt)
            .with_interval(&Value::UnsignedInt(1u128 << 70), true, true)
            .expect("comparable"),
    );
    assert_eq!(wide[">="], json!({ "natural:": "1180591620717411303424" }));
    // A narrow integer has one spelling, the number: its digits as text
    // are refused.
    for digits in ["5", "01180591620717411303424", "+1180591620717411303424"] {
        let spelled = json!({ "type": { "uint": {} }, ">=": { "natural:": digits } });
        assert!(
            matches!(read_type(&spelled), Err(WireError::Bound { .. })),
            "{digits}: refused"
        );
    }
}

/// A rule reading any value of `demo.t/value` and demanding it be of
/// `kind`, built through the API rather than read from a spelling, so a
/// type no spelling carries reaches the compiler.
fn demanding_kind(kind: Kind) -> Result<DeductiveRule, TypeError> {
    use crate::attribute::query::AttributeQuery;
    use crate::constraint::type_of::TypeOf;
    use crate::{Cardinality, ConceptDescriptor, Constraint, Premise, Proposition, Term, the};
    let head: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": "demo.t/kept" } }
    }))
    .expect("a concept");
    let read = AttributeQuery::new(
        Term::from(the!("demo.t/value")),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::One),
    );
    let demand = Premise::Assert(Proposition::Constraint(Constraint::TypeOf(TypeOf::new(
        Term::var("value"),
        kind,
    ))));
    DeductiveRule::unstored(head, vec![read.into(), demand])
}

/// What a type bounded by an infinity compiles to.
#[derive(Debug, Clone, Copy)]
enum Infinite {
    /// The rule the type without that bound is: one identity, one body.
    Unbounded,
    /// Refused with `TypeError::EmptyInterval`: no value of the type lies
    /// within the bound.
    Empty,
    /// Refused with `TypeError::UnencodableConstant`: the type admits
    /// a value (the infinity itself, or absence), but no body spells the
    /// bound.
    Unspelled,
}

/// An infinity bounds a type by which end of which side it is at.
///
/// - At the end of its side (`<= inf`, `< inf`, `>= -inf`, `> -inf`) it
///   bounds nothing: every number lies on that side of it, and an
///   interval is advisory, so the type is the type without it, one rule
///   with one body and one identity, whatever its members. The strict
///   bound on a float type (`< inf`) is no exception: it would hold back
///   only `inf` itself, and an interval holds back no row.
/// - At the far end (`> inf`, `>= inf`, `< -inf`, `<= -inf`), it leaves
///   no number past it, and only a float equal to it, since infinities are
///   values. A type whose every member is a number, admitting no absence,
///   is empty, and refused as other empty bounds are, when the bound is
///   strict or no member is a float. A float type bounded `>= inf` admits
///   `inf` alone: it is not empty, and is not widened to every float
///   either; it has no spelling, and is refused as before. So is any type
///   admitting absence, which a bound never empties.
/// - NaN is no bound, and is refused as before.
#[dialog_common::test]
fn it_reads_an_infinite_bound_by_the_end_of_its_side() {
    use Infinite::{Empty, Unbounded, Unspelled};
    let union = |types: &[Type]| {
        Kind::from(types.iter().fold(Primitive::EMPTY, |set, member| {
            set.union(Primitive::from(*member))
        }))
    };
    let int = union(&[Type::SignedInt]);
    let uint = union(&[Type::UnsignedInt]);
    let integers = union(&[Type::SignedInt, Type::UnsignedInt]);
    let float = union(&[Type::Float]);
    let numbers = union(&[Type::SignedInt, Type::Float]);
    let optional = union(&[Type::SignedInt]).optional();
    let optional_float = union(&[Type::Float]).optional();
    let (inf, nan) = (f64::INFINITY, f64::NAN);
    // (bound, inclusive, lower) and what each type comes to under it, in
    // the order int, uint, int|uint, float, int|float, int?, float?.
    let cases = [
        ((inf, true, false), [Unbounded; 7]),
        ((inf, false, false), [Unbounded; 7]),
        ((-inf, true, true), [Unbounded; 7]),
        ((-inf, false, true), [Unbounded; 7]),
        (
            (inf, false, true),
            [Empty, Empty, Empty, Empty, Empty, Unspelled, Unspelled],
        ),
        (
            (-inf, false, false),
            [Empty, Empty, Empty, Empty, Empty, Unspelled, Unspelled],
        ),
        (
            (inf, true, true),
            [
                Empty, Empty, Empty, Unspelled, Unspelled, Unspelled, Unspelled,
            ],
        ),
        (
            (-inf, true, false),
            [
                Empty, Empty, Empty, Unspelled, Unspelled, Unspelled, Unspelled,
            ],
        ),
        ((nan, true, false), [Unspelled; 7]),
        ((nan, false, true), [Unspelled; 7]),
    ];
    let kinds = [
        int,
        uint,
        integers,
        float,
        numbers,
        optional,
        optional_float,
    ];
    for ((bound, inclusive, lower), expected) in cases {
        for (kind, expected) in kinds.iter().zip(expected) {
            let label = format!(
                "{kind} {}{} {bound}",
                if lower { ">" } else { "<" },
                if inclusive { "=" } else { "" }
            );
            let bounded = kind
                .clone()
                .with_interval(&Value::Float(bound), inclusive, lower)
                .expect("a numeric bound on a numeric type");
            let compiled = demanding_kind(bounded);
            match expected {
                Unbounded => {
                    let rule = compiled.unwrap_or_else(|error| panic!("{label}: {error:?}"));
                    let plain = demanding_kind(kind.clone())
                        .unwrap_or_else(|error| panic!("{kind}: {error:?}"));
                    assert_eq!(rule.this(), plain.this(), "{label}: the identity of {kind}");
                    assert_eq!(rule.encode(), plain.encode(), "{label}: the body of {kind}");
                }
                Empty => assert!(
                    matches!(compiled, Err(TypeError::EmptyInterval { .. })),
                    "{label}: {compiled:?}"
                ),
                Unspelled => assert!(
                    matches!(compiled, Err(TypeError::UnencodableConstant { .. })),
                    "{label}: {compiled:?}"
                ),
            }
        }
    }
}

/// Every type but one is a type of its own, a tuple's and a list's as any
/// other, and is stored and read back as written.
#[dialog_common::test]
fn it_reads_back_every_type_but_one() {
    let mut seen = vec![
        demanding_kind(Kind::from(Primitive::ALL))
            .expect("compiles")
            .this(),
    ];
    for without in Primitive::ALL.iter() {
        let mut kept = Primitive::EMPTY;
        for kind in Primitive::ALL.iter().filter(|kind| *kind != without) {
            kept = kept.union(Primitive::from(kind));
        }
        let rule = demanding_kind(Kind::from(kept)).expect("compiles");
        let read = DeductiveRule::read_unstored(&rule.encode()).expect("reads back");
        assert_eq!(read.this(), rule.this(), "every type but {without:?}");
        assert!(!seen.contains(&rule.this()), "every type but {without:?}");
        seen.push(rule.this());
    }
}

/// An infinity at the end of its side beside a finite bound leaves the
/// finite one: `{int} >= 5 <= inf` is `{int} >= 5`.
#[dialog_common::test]
fn it_keeps_a_finite_bound_beside_an_infinity_that_bounds_nothing() {
    let int = Kind::from(Type::SignedInt);
    let at_least = int
        .clone()
        .with_interval(&Value::UnsignedInt(5), true, true)
        .expect("a bound");
    let both = at_least
        .clone()
        .with_interval(&Value::Float(f64::INFINITY), true, false)
        .expect("a bound");
    assert_eq!(both, at_least);
    assert_eq!(demanding(&both).this(), demanding(&at_least).this());
    let both = at_least
        .with_interval(&Value::Float(f64::NEG_INFINITY), false, true)
        .expect("a bound");
    assert_eq!(
        demanding(&both).encode(),
        demanding_spelled(json!({ "type": { "int": {} }, ">=": 5 })).encode()
    );
}

/// A body the release before this one stored with a type bounded by the
/// infinity at the end of its side (it wrote `int <= inf` as the derived
/// bits and an encoded bound) reads as the type without the bound: the
/// rule `{int}` is, with its identity and body.
#[dialog_common::test]
fn it_reads_an_infinity_a_release_before_stored_as_no_bound() {
    use crate::corpus::encode_value_owned;
    use crate::type_system::{Interval, IntervalBound, Refinement};
    let bound = |value: f64, inclusive: bool| IntervalBound {
        value_type: Type::Float,
        encoded: encode_value_owned(&Value::Float(value)),
        inclusive,
    };
    let stored = |lower: Option<IntervalBound>, upper: Option<IntervalBound>| {
        legacy(&Kind::Refined(
            Primitive::from(Type::SignedInt),
            Refinement {
                interval: Some(Box::new(Interval { lower, upper })),
                ..Refinement::default()
            },
        ))
    };
    let plain = demanding_spelled(json!({ "type": { "int": {} } }));
    for spelled in [
        stored(None, Some(bound(f64::INFINITY, true))),
        stored(None, Some(bound(f64::INFINITY, false))),
        stored(Some(bound(f64::NEG_INFINITY, true)), None),
        stored(
            Some(bound(f64::NEG_INFINITY, false)),
            Some(bound(f64::INFINITY, false)),
        ),
    ] {
        let rule =
            demanding_or_why(spelled.clone()).unwrap_or_else(|error| panic!("{spelled}: {error}"));
        assert_eq!(rule.this(), plain.this(), "{spelled}: the identity of int");
        assert_eq!(rule.encode(), plain.encode(), "{spelled}: the body of int");
    }
    let far = stored(Some(bound(f64::INFINITY, true)), None);
    let compiled = demanding_descriptor(far.clone()).compile_unstored();
    assert!(
        matches!(
            &compiled,
            Err(TypeError::EmptyInterval { bounds }) if bounds.contains("no integer is infinite")
        ),
        "{far}: int >= inf is empty: {compiled:?}"
    );
}

/// The rule [`demanding_or_why`] compiles, as its descriptor reads.
fn demanding_descriptor(is: Json) -> DeductiveRuleDescriptor {
    serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
        ]
    }))
    .expect("the descriptor reads")
}

/// A bound is one bound whichever integer type tags it: `>=: 5` and
/// `>=: {"integer:": 5}` are one rule, and so are the digits of a bound
/// past 64 bits tagged `natural:` and tagged `integer:`. Each pair is one
/// identity and one stored body.
#[dialog_common::test]
fn it_identifies_a_bound_however_its_integer_is_tagged() {
    let bounded = |bound: Json| demanding_spelled(json!({ "type": { "int": {} }, ">=": bound }));
    for (first, second) in [
        (json!(5), json!({ "integer:": 5 })),
        (
            json!({ "natural:": "18446744073709551616" }),
            json!({ "integer:": "18446744073709551616" }),
        ),
    ] {
        let (one, other) = (bounded(first.clone()), bounded(second.clone()));
        assert_eq!(
            one.this(),
            other.this(),
            "{first} and {second}: one identity"
        );
        assert_eq!(
            one.encode(),
            other.encode(),
            "{first} and {second}: one body"
        );
    }
}

/// A bound that does not read says it is the bound that does not, and
/// why, rather than what else the premise might have been.
#[dialog_common::test]
fn it_names_a_bound_that_does_not_read() {
    for (bound, why) in [
        (json!({ "natural:": "eighteen" }), "digits"),
        (json!({ "natural:": -5 }), "natural"),
        (json!([5]), "bound"),
    ] {
        let parsed = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": [
                {
                    "assert": { "with": { "value": { "the": "demo.t/value" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "value": { "?": { "name": "value" } }
                    }
                },
                {
                    "assert": "type",
                    "where": {
                        "of": { "?": { "name": "value" } },
                        "is": { "type": { "uint": {} }, ">=": bound }
                    }
                }
            ]
        }));
        let error = parsed.expect_err("a malformed bound is refused");
        assert!(
            matches!(error.classify(), Category::Data),
            "{bound}: a malformed bound is a data error: {error}"
        );
        let error = error.to_string();
        assert!(
            error.contains(">=") && error.contains(why) && !error.contains("unknown variant"),
            "{bound}: {error}"
        );

        let mut json = body_json(
            &demanding_or_why(json!({ "type": { "uint": {} }, ">=": 5 }))
                .expect("a natural of at least 5 compiles")
                .encode(),
        );
        let premise = json["rule"]["when"]
            .as_array()
            .expect("premises")
            .iter()
            .position(|premise| premise["assert"] == json!("type"))
            .expect("the type constraint");
        let is = &mut json["rule"]["when"][premise]["where"]["is"];
        assert!(is.get(">=").is_some(), "the body holds the bound: {is}");
        is[">="] = bound.clone();
        let bytes = serde_ipld_dagcbor::to_vec(&json).expect("encodes");
        let read = DeductiveRule::read(&bytes).map(|rule| rule.this());
        assert!(
            matches!(&read, Err(BodyError::Undecodable(reason)) if reason.contains(">=") && reason.contains(why)),
            "{bound}: a stored body with the bound is undecodable: {read:?}"
        );
    }
}

/// A rule demanding `value` be of the type `is`, parsed and compiled,
/// or why it was not.
fn demanding_or_why(is: Json) -> Result<DeductiveRule, String> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
        ]
    }))
    .map_err(|error| error.to_string())?;
    rule.compile_unstored().map_err(|error| error.to_string())
}

/// Bounds no value of the type lies between are refused when the rule
/// compiles, saying so, rather than read as a type that admits every
/// value of it: no natural is at most -1, and no number is at least 5
/// and at most 3.
#[dialog_common::test]
fn it_refuses_bounds_no_value_of_the_type_lies_between() {
    for is in [
        json!({ "type": { "uint": {} }, "<=": -1 }),
        json!({ "type": { "uint": {} }, "<": 0 }),
        json!({ "type": { "uint": {} }, ">=": -5, "<=": -1 }),
        json!({ "type": { "int": {} }, ">=": 5, "<=": 3 }),
        json!({ "type": { "int": {} }, ">": 3, "<": 3 }),
        // A whole float bound is written as an integer, so it is read as
        // one here too.
        json!({ "type": { "uint": {} }, "<": 0.0 }),
        json!({ "type": { "uint": {} }, "<=": -1.0 }),
        json!({ "type": { "int": {} }, ">=": 5.0, "<=": 3.0 }),
        json!({ "type": { "uint": {} }, "<": { "integer:": 0 } }),
        // Integer bounds out of order on floats are refused as written,
        // though the body would write them as floats.
        json!({ "type": { "float": {} }, ">=": 5, "<=": 3 }),
        json!({ "type": { "float": {} }, ">": 5, "<": 5 }),
    ] {
        let error = demanding_or_why(is.clone()).expect_err("an empty interval is refused");
        assert!(error.contains("no value"), "{is}: {error}");
        let parsed: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": [
                {
                    "assert": { "with": { "value": { "the": "demo.t/value" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "value": { "?": { "name": "value" } }
                    }
                },
                { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
            ]
        }))
        .expect("the bounds read as written");
        assert!(
            matches!(parsed.compile(), Err(TypeError::EmptyInterval { .. })),
            "{is}"
        );
    }
    for is in [
        json!({ "type": { "uint": {} }, "<=": 0 }),
        json!({ "type": { "int": {} }, "<=": -1 }),
        json!({ "type": { "uint": {}, "int": {} }, "<=": -1 }),
        json!({ "type": { "int": {} }, ">=": 3, "<=": 3 }),
    ] {
        demanding_or_why(is.clone()).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}

/// Bounds no number of the type lies between leave a type that has
/// members other than numbers inhabited: an interval holds back no text,
/// so a type of naturals and text bounded below zero, or of integers and
/// text bounded from 5 to 3, still has every text, and the rule compiles.
#[dialog_common::test]
fn it_keeps_a_type_whose_other_members_lie_outside_its_bounds() {
    for is in [
        json!({ "type": { "uint": {}, "text": {} }, "<=": -1 }),
        json!({ "type": { "uint": {}, "text": {} }, "<": 0 }),
        json!({ "type": { "int": {}, "text": {} }, ">=": 5, "<=": 3 }),
        json!({ "type": { "uint": {}, "boolean": {} }, "<=": -1 }),
    ] {
        demanding_or_why(is.clone()).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}

/// Bounds that cannot be one interval say what is wrong with them: a
/// float beside an integer, or integers that no one integer type holds.
#[dialog_common::test]
fn it_says_why_bounds_are_not_one_interval() {
    for (is, why) in [
        (
            json!({ "type": { "int": {} }, ">=": 1.5, "<=": 5 }),
            "a float and an integer",
        ),
        (
            json!({
                "type": { "int": {} },
                ">=": -3,
                "<=": { "natural:": "340282366920938463463374607431768211455" }
            }),
            "no one integer type",
        ),
    ] {
        let error = demanding_or_why(is.clone()).expect_err("the bounds are refused");
        assert!(
            error.contains(why) && !error.contains("two types"),
            "{is}: {error}"
        );
    }
}

/// A numeric bound written as a whole number and as its float is one
/// bound: the identity already reads it as one number, and the body
/// writes it in the one kind of number the type reads it as, an integer
/// where the type has an integer member and a float where its only
/// number is the float. Bounds that are not whole keep their spelling.
#[dialog_common::test]
fn it_writes_a_bound_written_whole_or_as_a_float_in_one_spelling() {
    for (member, written) in [("int", json!(5)), ("uint", json!(5)), ("float", json!(5.0))] {
        let one = demanding_or_why(json!({ "type": { member: {} }, ">=": 5 }))
            .unwrap_or_else(|error| panic!("{member}: {error}"));
        let other = demanding_or_why(json!({ "type": { member: {} }, ">=": 5.0 }))
            .unwrap_or_else(|error| panic!("{member}: {error}"));
        assert_eq!(one.this(), other.this(), "{member}: one identity");
        assert_eq!(one.encode(), other.encode(), "{member}: one body");
        assert_eq!(
            encode(&constraint_type(&one.encode()))[">="],
            written,
            "{member}: written so"
        );
        let read = DeductiveRule::read_unstored(&one.encode()).expect("the body reads back");
        assert_eq!(read.this(), one.this(), "{member}: read back as the rule");
        assert_eq!(
            read.encode(),
            one.encode(),
            "{member}: the same bytes again"
        );
    }
    let fractional = demanding_or_why(json!({ "type": { "int": {} }, ">=": 5.5 }))
        .expect("a fractional bound on integers compiles");
    assert_eq!(
        encode(&constraint_type(&fractional.encode()))[">="],
        json!(5.5),
        "a bound that is not whole keeps its spelling"
    );
}

/// Bounds the `EmptyInterval` check does not read leave the rule as it
/// was: the check refuses integer bounds out of order and naturals bounded
/// below zero, nothing else, and these still compile, their `type`
/// constraint admitting every value of its members as any bounded one
/// does.
#[dialog_common::test]
fn it_accepts_bounds_the_empty_interval_check_does_not_read() {
    for is in [
        json!({ "type": { "uint": {} }, ">": 5, "<": 6 }),
        json!({ "type": { "float": {} }, ">=": 5.0, "<=": 3.0 }),
        json!({ "type": { "uint": {} }, "<": -0.5 }),
        json!({ "type": { "uint": {} }, ">": { "natural:": u128::MAX.to_string() } }),
        json!({ "type": { "text": {} }, ">=": "b", "<=": "a" }),
    ] {
        demanding_or_why(is.clone()).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}

/// Every rule that compiles stores a body that reads back as itself, and
/// every rule whose body would not read back is refused when it compiles,
/// with a typed error, never once its body is stored. Run over a grid of
/// member sets, bound literals and slots: each type alone, with one bound
/// and with a lower and an upper bound. A body writes bounds in one kind
/// of number ([`encode`]), so the check that refuses bounds no value lies
/// within reads them so too: `{uint} < 0.0` is refused as `{uint} < 0` is.
#[dialog_common::test]
fn it_compiles_a_type_exactly_when_its_body_reads_back() {
    let members = [
        json!({ "uint": {} }),
        json!({ "int": {} }),
        json!({ "float": {} }),
        json!({ "uint": {}, "int": {} }),
        json!({ "int": {}, "float": {} }),
        json!({ "uint": {}, "float": {} }),
        json!({ "uint": {}, "option": {} }),
        json!({ "uint": {}, "text": {} }),
        json!({ "text": {} }),
    ];
    let bounds = [
        json!(0),
        json!(3),
        json!(5),
        json!(-1),
        json!(-5),
        json!(0.0),
        json!(3.0),
        json!(5.0),
        json!(-1.0),
        json!(1.5),
        json!(-0.5),
        json!({ "integer:": 0 }),
        json!({ "integer:": 5 }),
        json!({ "natural:": "1180591620717411303424" }),
        json!("a"),
        json!("b"),
    ];
    let mut types = Vec::new();
    for member in &members {
        types.push(json!({ "type": member }));
        for bound in &bounds {
            for slot in [">=", ">", "<=", "<"] {
                types.push(json!({ "type": member, slot: bound }));
            }
            for upper in &bounds {
                for (low, high) in [(">=", "<="), (">=", "<"), (">", "<="), (">", "<")] {
                    types.push(json!({ "type": member, low: bound, high: upper }));
                }
            }
        }
    }
    let (mut compiled, mut refused) = (0, 0);
    for is in types {
        let Ok(rule) = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
            "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
            "when": [
                {
                    "assert": { "with": { "value": { "the": "demo.t/value" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "value": { "?": { "name": "value" } }
                    }
                },
                { "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } }
            ]
        })) else {
            // A type that does not read is refused before anything compiles.
            continue;
        };
        match rule.compile_unstored() {
            Ok(rule) => {
                compiled += 1;
                let read = DeductiveRule::read_unstored(&rule.encode())
                    .unwrap_or_else(|| panic!("{is}: compiles, but its body does not read back"));
                assert_eq!(read.this(), rule.this(), "{is}: read back as itself");
                assert_eq!(read.encode(), rule.encode(), "{is}: the same bytes again");
            }
            Err(error) => {
                refused += 1;
                assert!(
                    matches!(
                        error,
                        TypeError::EmptyInterval { .. } | TypeError::UnencodableConstant { .. }
                    ),
                    "{is}: refused with {error:?}"
                );
            }
        }
    }
    assert!(
        compiled > 0 && refused > 0,
        "{compiled} compiled, {refused} refused"
    );
}

/// A type that admits absence is never emptied by its bounds: it still
/// admits a missing value, so bounds no number lies within leave the
/// rule compiling.
#[dialog_common::test]
fn it_keeps_a_type_that_admits_absence_whatever_its_bounds() {
    for is in [
        json!({ "type": { "uint": {}, "option": {} }, "<=": -1 }),
        json!({ "type": { "int": {}, "option": {} }, ">=": 5, "<=": 3 }),
    ] {
        demanding_or_why(is.clone()).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}

/// A rule reading `demo.t/value` of something whose `demo.t/other` is the
/// constant `other`.
fn reading_constant(other: Json) -> DeductiveRule {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            {
                "assert": { "with": { "other": { "the": "demo.t/other" } } },
                "where": { "this": { "?": { "name": "this" } }, "other": other }
            }
        ]
    }))
    .expect("the rule reads");
    rule.compile_unstored().expect("the rule compiles")
}

/// A constant written as a whole number and as its float has one
/// identity, since a rule's identity reads a number by its value, and so
/// must have one body.
///
/// It does not hold yet: the body writes a constant as the `Value` it was
/// given, `natural:` 5 or `float:` 5.0, while the identity reads both as
/// the number 5. On a branch, asserting both rules stores two bodies
/// under the one entity and the rule still derives; retracting either
/// leaves the other body with no indexes, and the rule derives nothing.
/// `Branch::upgrade_rules` never cleans that up. A comparison against a
/// constant has the same gap: a `>=` premise `with` 5 and `with` 5.0
/// share an identity but not a body (a type's bound no longer does, see
/// `it_writes_a_bound_written_whole_or_as_a_float_in_one_spelling`). Writing one
/// spelling is a change to how a term's constant is encoded, outside the
/// type's wire form, so it is pinned here until that change lands
/// (dialog-db/dialog-db#1006).
#[dialog_common::test]
#[ignore = "a constant 5 and 5.0 share an identity but not a body; the term encoding writes the Value as given"]
fn it_identifies_a_constant_written_whole_or_as_a_float_by_one_body() {
    let whole = reading_constant(json!(5));
    let float = reading_constant(json!(5.0));
    assert_eq!(whole.this(), float.this(), "one identity");
    assert_eq!(whole.encode(), float.encode(), "one body");
}

/// A type built in code may be bounded by a whole number and a fraction. A
/// body holds two bounds of one type, so it writes both as floats and reads
/// back as the rule. Where no float is the whole number, no body holds the
/// two, and the rule is refused when it compiles.
#[dialog_common::test]
fn it_writes_a_whole_bound_beside_a_fraction_as_a_float() {
    let bounded = |low: u128| {
        Kind::from(Primitive::NUMBERS)
            .with_interval(&Value::UnsignedInt(low), true, true)
            .and_then(|kind| kind.with_interval(&Value::Float(9.5), true, false))
            .expect("numbers are bounded by numbers")
    };
    let rule = demanding_kind(bounded(5)).expect("the rule compiles");
    let written = encode(&constraint_type(&rule.encode()));
    assert_eq!(
        (&written[">="], &written["<="]),
        (&json!(5.0), &json!(9.5)),
        "{written}"
    );
    let read = DeductiveRule::read_unstored(&rule.encode()).expect("the body reads back");
    assert_eq!(read.this(), rule.this());
    assert_eq!(read.encode(), rule.encode());

    let refused = demanding_kind(bounded((1 << 60) + 1));
    assert!(
        matches!(&refused, Err(TypeError::UnencodableConstant { .. })),
        "{:?}",
        refused.map(|rule| rule.this())
    );
}
