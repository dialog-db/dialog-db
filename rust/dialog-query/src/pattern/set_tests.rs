//! Set patterns, pinned as tests: which of two patterns is the more
//! specific, which patterns are refused, that a pattern is the same in
//! whatever order its parts are given, what it takes of a set and what
//! it builds, how it is written, and a rule that holds one read through
//! a branch.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::tests::{Operator, entity, optional, read, store, text, unify, var};
use super::*;
use crate::corpus::{Composite, Entity};
use crate::query::Application as _;
use crate::rule::reference;
use crate::rule::write::Write;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::{AttributeDescriptor, ConceptDescriptor, DeductiveRule, Parameters};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use std::iter::once;
use std::slice::from_ref;

fn list(items: &[Value]) -> Value {
    Composite::tuple(items.iter().cloned())
        .expect("a list")
        .into()
}

fn set(members: &[Value]) -> Value {
    Composite::set(members.iter().cloned())
        .expect("a set")
        .into()
}

fn constant(value: impl Into<Value>) -> Pattern {
    Pattern::Term(Term::Constant(value.into()))
}

fn blank() -> Pattern {
    Pattern::Term(Term::blank())
}

/// `[kind, ..parts]`: a list whose first item is the text `kind`.
fn tagged(kind: &str, parts: &[Pattern]) -> Pattern {
    Pattern::tuple(
        once(constant(text(kind)))
            .chain(parts.iter().cloned())
            .collect::<Vec<_>>(),
    )
}

/// The value `[kind, ..parts]`.
fn effect(kind: &str, parts: &[Value]) -> Value {
    list(
        &once(text(kind))
            .chain(parts.iter().cloned())
            .collect::<Vec<_>>(),
    )
}

fn open_map(entries: &[(&str, Pattern)]) -> Pattern {
    Pattern::Map(
        MapPattern::new(
            entries
                .iter()
                .map(|(key, pattern)| (text(key), pattern.clone())),
        )
        .expect("a pattern")
        .with_rest(Term::blank()),
    )
}

fn closed_map(entries: &[(&str, Pattern)]) -> Pattern {
    Pattern::map(
        entries
            .iter()
            .map(|(key, pattern)| (text(key), pattern.clone())),
    )
    .expect("a pattern")
}

/// Every order of `items`.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut others = items.to_vec();
        let first = others.remove(at);
        for mut order in orders(&others) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

/// The members of the set `value` that `keep` holds, in the order the
/// set keeps them.
fn kept(value: &Value, keep: impl Fn(&Value) -> bool) -> Vec<Value> {
    let Value::Composite(composite) = value else {
        panic!("{value:?} is no set");
    };
    composite.items().filter(|member| keep(member)).collect()
}

/// The item at `at` of the list `value`.
fn item(value: &Value, at: usize) -> Value {
    let Value::Composite(composite) = value else {
        panic!("{value:?} is no list");
    };
    composite.items().nth(at).expect("an item")
}

/// Which of two patterns is the more specific is decided from the
/// left, and said the other way round of the other.
#[dialog_common::test]
fn it_tells_the_more_specific_of_two_patterns_from_the_left() {
    use Specificity::{Apart, Crossed, Less, Level, More, Unknown};
    let x = || constant(text("x"));
    let y = || constant(text("y"));
    let cases: Vec<(Pattern, Pattern, Specificity)> = vec![
        // Leaves.
        (var("a"), var("b"), Level),
        (var("a"), blank(), Level),
        (x(), var("a"), More),
        (x(), x(), Level),
        (x(), y(), Apart),
        (constant(1u64), constant(1i64), Level),
        // A part written out is more specific than a variable.
        (tagged("assert", &[var("a")]), var("m"), More),
        (tagged("assert", &[var("a")]), x(), Apart),
        // His example: `(assert ?a)` beside `(?op :b)`.
        (
            tagged("assert", &[var("a")]),
            Pattern::tuple([var("op"), y()]),
            More,
        ),
        // The left decides, whatever stands after it.
        (
            Pattern::tuple([x(), var("a"), var("b")]),
            Pattern::tuple([var("c"), y(), y()]),
            More,
        ),
        (
            Pattern::tuple([var("a"), x()]),
            Pattern::tuple([var("b"), var("c")]),
            More,
        ),
        // Two patterns no value fits both of.
        (
            tagged("assert", &[var("a")]),
            tagged("retract", &[var("a")]),
            Apart,
        ),
        (
            tagged("assert", &[var("a")]),
            tagged("assert", &[var("a"), var("b")]),
            Apart,
        ),
        (
            tagged("assert", &[var("a")]),
            tagged("assert", &[var("b")]),
            Level,
        ),
        // A variable written twice says more than one written once.
        (
            Pattern::tuple([var("a"), var("a")]),
            Pattern::tuple([var("a"), var("b")]),
            More,
        ),
        (
            Pattern::tuple([var("a"), var("a")]),
            Pattern::tuple([var("b"), var("b")]),
            Level,
        ),
        // A list of exactly its items says more than one that takes any
        // number after them.
        (
            Pattern::tuple([var("a")]),
            Pattern::List(ListPattern::tuple([var("a")]).with_run(Term::var("rest"))),
            More,
        ),
        (
            Pattern::tuple([var("a")]),
            Pattern::List(ListPattern::tuple([var("a"), var("b")]).with_run(Term::var("rest"))),
            Apart,
        ),
        (
            Pattern::List(ListPattern::tuple([x()]).with_run(Term::var("rest"))),
            Pattern::List(ListPattern::tuple([var("a")]).with_run(Term::var("rest"))),
            More,
        ),
        // A last item that may be absent says less than one that is there, and
        // than a list that ends before it.
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::tuple([x(), var("b")]),
            Less,
        ),
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::tuple([x(), optional("b")]),
            Level,
        ),
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::tuple([x()]),
            Less,
        ),
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::tuple([y(), var("b")]),
            Apart,
        ),
        (
            Pattern::tuple([var("a"), optional("b")]),
            Pattern::tuple([var("a"), var("b"), var("c")]),
            Apart,
        ),
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::List(ListPattern::tuple([var("a"), var("b")]).with_run(Term::var("rest"))),
            Unknown,
        ),
        (
            Pattern::tuple([x(), optional("a")]),
            Pattern::List(ListPattern::tuple([y()]).with_run(Term::var("rest"))),
            Apart,
        ),
        (
            constant(list(&[text("x")])),
            Pattern::tuple([x(), optional("a")]),
            More,
        ),
        // A constant list is the list of its items.
        (
            constant(effect("assert", &[text("b")])),
            tagged("assert", &[var("a")]),
            More,
        ),
        (
            constant(effect("assert", &[text("b")])),
            tagged("retract", &[var("a")]),
            Apart,
        ),
        // A map has no left: under every key at least as much, and
        // under one more.
        (open_map(&[("a", x())]), open_map(&[("a", var("a"))]), More),
        (
            open_map(&[("a", var("a")), ("b", var("b"))]),
            open_map(&[("a", var("a"))]),
            More,
        ),
        (
            closed_map(&[("a", var("a"))]),
            open_map(&[("a", var("a"))]),
            More,
        ),
        (
            open_map(&[("a", var("a"))]),
            open_map(&[("b", var("b"))]),
            Crossed,
        ),
        (
            open_map(&[("a", x()), ("b", var("b"))]),
            open_map(&[("a", var("a")), ("b", y())]),
            Crossed,
        ),
        // Two that share an entry are crossed by the others.
        (
            open_map(&[("k", x()), ("a", var("a"))]),
            open_map(&[("k", x()), ("b", var("b"))]),
            Crossed,
        ),
        // A variable under two keys says that they hold one value, which
        // the other says by a variable, by constants, or not at all,
        // whichever key either is written under first.
        (
            open_map(&[("from", var("x")), ("to", var("x"))]),
            open_map(&[("by", var("y")), ("from", constant(1u64)), ("to", var("y"))]),
            Crossed,
        ),
        (
            open_map(&[("a", var("x")), ("c", var("x"))]),
            open_map(&[("a", var("y")), ("b", x()), ("c", x())]),
            Crossed,
        ),
        (
            open_map(&[("a", var("x")), ("c", var("x"))]),
            open_map(&[("a", x()), ("c", x())]),
            Less,
        ),
        (
            open_map(&[("a", var("x")), ("c", var("x"))]),
            open_map(&[("a", var("y")), ("c", var("y"))]),
            Level,
        ),
        (
            open_map(&[("a", var("x")), ("c", tagged("t", &[var("x")]))]),
            open_map(&[("a", x()), ("c", constant(effect("t", &[text("x")])))]),
            Less,
        ),
        // Inside a map and inside a list, where a later item may still
        // decide.
        (
            open_map(&[("in", open_map(&[("a", var("a"))]))]),
            open_map(&[("in", open_map(&[("b", var("b"))]))]),
            Crossed,
        ),
        (
            tagged("m", &[open_map(&[("a", var("a"))]), var("c")]),
            tagged("m", &[open_map(&[("b", var("b"))]), var("d")]),
            Crossed,
        ),
        (
            tagged("m", &[open_map(&[("a", var("a"))]), x()]),
            tagged("m", &[open_map(&[("b", var("b"))]), var("d")]),
            More,
        ),
        // The key one may lack is no more than the other says.
        (
            open_map(&[("a", var("a"))]),
            open_map(&[("a", var("a")), ("b", optional("b"))]),
            Level,
        ),
        (
            closed_map(&[("a", var("a"))]),
            closed_map(&[("b", var("b"))]),
            Apart,
        ),
        (open_map(&[("a", x())]), open_map(&[("a", y())]), Apart),
        // A member that may be absent says less than one that is
        // there, and nothing where the other takes the key in its
        // rest. Two maps that may each lack their one key both hold
        // the map without either.
        (
            open_map(&[("a", optional("a"))]),
            open_map(&[("a", var("a"))]),
            Less,
        ),
        (
            open_map(&[("a", optional("a"))]),
            open_map(&[("b", optional("b"))]),
            Level,
        ),
        (
            closed_map(&[("a", optional("a"))]),
            closed_map(&[("b", optional("b"))]),
            Crossed,
        ),
        (closed_map(&[("a", optional("a"))]), closed_map(&[]), Less),
        (
            closed_map(&[("a", optional("a"))]),
            closed_map(&[("b", var("b"))]),
            Apart,
        ),
        // Of another kind.
        (
            open_map(&[("a", var("a"))]),
            tagged("a", &[var("a")]),
            Apart,
        ),
        // Two sets of patterns are not told.
        (
            Pattern::set([SetPart::run(tagged("item", &[var("a")]))]).expect("a pattern"),
            Pattern::set([SetPart::run(var("b"))]).expect("a pattern"),
            Unknown,
        ),
    ];
    for (this, other, expected) in cases {
        assert_eq!(this.specificity(&other), expected, "{this} beside {other}");
        let turned = match expected {
            More => Less,
            Less => More,
            same => same,
        };
        assert_eq!(other.specificity(&this), turned, "{other} beside {this}");
    }
}

/// One map pattern is more specific than another where it matches fewer maps
/// and no other, and the two are crossed where each matches a map the other
/// does not: of every two patterns of three keys, each left out, a constant
/// or one of two variables, beside every map of those keys.
#[dialog_common::test]
fn it_tells_two_maps_apart_by_the_maps_each_matches() {
    const KEYS: [&str; 3] = ["a", "b", "c"];
    let places = |ways: usize| {
        (0..ways * ways * ways).map(move |at| [at % ways, at / ways % ways, at / ways / ways])
    };
    let maps: Vec<Value> = places(5)
        .map(|held| {
            let entries = KEYS.iter().zip(held).filter(|(_, held)| *held > 0);
            Composite::map(entries.map(|(key, held)| (text(key), Value::from(held as u64))))
                .expect("a map")
                .into()
        })
        .collect();
    let patterns: Vec<(Pattern, Vec<bool>)> = places(5)
        .map(|asked| {
            let entries: Vec<(&str, Pattern)> = KEYS
                .iter()
                .zip(asked)
                .filter_map(|(key, asked)| match asked {
                    0 => None,
                    1 | 2 => Some((*key, constant(asked as u64))),
                    3 => Some((*key, var("x"))),
                    _ => Some((*key, var("y"))),
                })
                .collect();
            let pattern = open_map(&entries);
            let takes = |map| pattern.take_apart(map, &mut Match::new()).expect("a match");
            let taken = maps.iter().map(takes).collect();
            (pattern, taken)
        })
        .collect();
    for (this, takes) in &patterns {
        for (other, other_takes) in &patterns {
            let some = |kept: fn(bool, bool) -> bool| {
                let mut each = takes.iter().zip(other_takes);
                each.any(|(this, other)| kept(*this, *other))
            };
            // Nothing depends on the order of two that no map fits.
            if !some(|this, other| this && other) {
                continue;
            }
            let (own, others) = (
                some(|this, other| this && !other),
                some(|this, other| !this && other),
            );
            let expected = match (own, others) {
                (true, true) => Specificity::Crossed,
                (true, false) => Specificity::Less,
                (false, true) => Specificity::More,
                (false, false) => Specificity::Level,
            };
            assert_eq!(this.specificity(other), expected, "{this} beside {other}");
        }
    }
}

/// Two parts that hold the same members, and two that how they are
/// written does not tell apart, are refused where the pattern is made,
/// each for what it is, and in whichever order the two are given. Parts
/// no member fits both of are accepted.
#[dialog_common::test]
fn it_refuses_two_parts_that_can_hold_one_member_with_neither_more_specific() {
    let made = |parts: &[SetPart]| -> Vec<Result<SetPattern, SetPatternError>> {
        orders(parts).into_iter().map(SetPattern::new).collect()
    };
    // `#{?first ... ?rest}`: a part written without `...` is a member
    // written out, and holds no variable and no blank.
    for refused in made(&[SetPart::one(var("first")), SetPart::run(var("rest"))]) {
        let error = refused.expect_err("refused");
        assert!(
            matches!(&error, SetPatternError::VariablePart { part } if &**part == "?first"),
            "{error:?}"
        );
        // The message says what to write instead.
        let said = error.to_string();
        assert!(said.contains("`... ?first`"), "{said}");
        assert!(said.contains("collection-member"), "{said}");
    }
    // A name that holds the `?` an author writes is not shown with two.
    let named = closed_map(&[("a", var("?x"))]);
    for refused in made(&[
        SetPart::one(named),
        SetPart::one(constant(Value::UnsignedInt(9))),
    ]) {
        assert!(
            matches!(&refused, Err(SetPatternError::VariablePart { part }) if &**part == "{:a ?x}"),
            "{refused:?}"
        );
    }
    for open in [
        vec![SetPart::one(var("m"))],
        vec![SetPart::one(blank())],
        vec![
            SetPart::one(tagged("item", &[var("a")])),
            SetPart::run(blank()),
        ],
        vec![
            SetPart::one(tagged("item", &[var("a")])),
            SetPart::run(tagged("item", &[var("b")])),
        ],
        vec![SetPart::one(var("a")), SetPart::one(var("b"))],
        vec![
            SetPart::one(tagged("assert", &[var("a")])),
            SetPart::one(tagged("retract", &[var("a")])),
        ],
    ] {
        for refused in made(&open) {
            assert!(
                matches!(refused, Err(SetPatternError::VariablePart { .. })),
                "{open:?}"
            );
        }
    }
    // A member written out beside a run of the same.
    for refused in made(&[
        SetPart::one(constant(text("pinned"))),
        SetPart::run(constant(text("pinned"))),
    ]) {
        assert!(matches!(refused, Err(SetPatternError::PartAndRun { .. })));
    }
    // Two runs alike.
    for refused in made(&[SetPart::run(var("a")), SetPart::run(blank())]) {
        assert!(matches!(
            refused,
            Err(SetPatternError::EqualSpecificity { .. })
        ));
    }
    // Two maps that hold the same members: a key that may be absent
    // says nothing where the other takes any other key.
    for refused in made(&[
        SetPart::run(open_map(&[("a", var("a"))])),
        SetPart::run(open_map(&[("a", var("x")), ("b", optional("b"))])),
    ]) {
        assert!(matches!(
            refused,
            Err(SetPatternError::EqualSpecificity { .. })
        ));
    }
    // Two sets of patterns: how they are written does not tell.
    let inner = |part: SetPart| Pattern::set([part]).expect("a pattern");
    for refused in made(&[
        SetPart::run(inner(SetPart::run(tagged("item", &[var("a")])))),
        SetPart::run(inner(SetPart::run(var("b")))),
    ]) {
        assert!(matches!(refused, Err(SetPatternError::CannotTell { .. })));
    }
    // One refused pair among parts that are otherwise told.
    for refused in made(&[
        SetPart::run(tagged("assert", &[var("a")])),
        SetPart::run(var("others")),
        SetPart::one(constant(text("pinned"))),
        SetPart::run(blank()),
    ]) {
        assert!(matches!(
            refused,
            Err(SetPatternError::EqualSpecificity { .. })
        ));
    }

    // No member fits both: accepted.
    for accepted in made(&[
        SetPart::run(tagged("assert", &[var("a")])),
        SetPart::run(tagged("retract", &[var("b")])),
    ]) {
        accepted.expect("accepted");
    }
    // The overlap of two maps written as a part of its own takes the
    // members that fit both, so the two are told apart.
    for accepted in made(&[
        SetPart::run(open_map(&[("a", var("a"))])),
        SetPart::run(open_map(&[("b", var("b"))])),
        SetPart::run(open_map(&[("a", var("x")), ("b", var("y"))])),
    ]) {
        let pattern = Pattern::Set(accepted.expect("accepted"));
        let entry = |key: &str, value: &str| {
            Value::from(Composite::map([(text(key), text(value))]).expect("a map"))
        };
        let both: Value = Composite::map([(text("a"), text("3")), (text("b"), text("4"))])
            .expect("a map")
            .into();
        let row =
            unify(&pattern, &set(&[entry("a", "1"), both, entry("b", "2")])).expect("matches");
        assert_eq!(row.value_of("a"), Some(&list(&[text("1")])));
        assert_eq!(row.value_of("b"), Some(&list(&[text("2")])));
        assert_eq!(row.value_of("x"), Some(&list(&[text("3")])));
        assert_eq!(row.value_of("y"), Some(&list(&[text("4")])));
    }
    // One more specific than the other: accepted.
    for accepted in made(&[
        SetPart::run(tagged("item", &[var("a")])),
        SetPart::run(var("others")),
    ]) {
        accepted.expect("accepted");
    }
    for accepted in made(&[
        SetPart::run(var("other")),
        SetPart::one(tagged("item", &[])),
    ]) {
        accepted.expect("accepted");
    }
}

/// Two maps that take other entries and say the same key hold the same
/// members: the map of the entries of both is what each of them is, and
/// tells nothing apart. Found by the review of the set pattern, where
/// the pair was accepted and the run written first took every member.
#[test]
fn it_refuses_two_open_maps_written_alike() {
    let alike = [
        SetPart::run(open_map(&[("a", var("x"))])),
        SetPart::run(open_map(&[("a", var("y"))])),
    ];
    for parts in orders(&alike) {
        let error = SetPattern::new(parts).expect_err("refused");
        assert!(
            matches!(
                &error,
                SetPatternError::EqualSpecificity { maps: false, .. }
            ),
            "{error:?}"
        );
        // Nothing is recommended that would not tell them apart.
        assert!(!error.to_string().contains("entries of both"), "{error}");
    }
    // A third written like the two is no part that tells them apart.
    let thrice = [
        SetPart::run(open_map(&[("a", var("x"))])),
        SetPart::run(open_map(&[("a", var("y"))])),
        SetPart::run(open_map(&[("a", var("z"))])),
    ];
    for parts in orders(&thrice) {
        assert!(matches!(
            SetPattern::new(parts),
            Err(SetPatternError::EqualSpecificity { .. })
        ));
    }
}

/// The set of the maps `members`, each by its entries.
fn maps_of(members: &[&[(&str, u64)]]) -> Value {
    let members: Vec<Value> = members
        .iter()
        .map(|entries| {
            Composite::map(
                entries
                    .iter()
                    .map(|(key, value)| (text(key), Value::from(*value))),
            )
            .expect("a map")
            .into()
        })
        .collect();
    set(&members)
}

/// What the variable `name` took of each member, sorted.
fn took(row: &Match, name: &str) -> Vec<u64> {
    let Some(Value::Composite(took)) = row.value_of(name) else {
        panic!("?{name} took {:?}", row.value_of(name));
    };
    let mut took: Vec<u64> = took
        .items()
        .map(|value| match value {
            Value::UnsignedInt(value) => u64::try_from(value).expect("small"),
            other => panic!("{other:?} is no number"),
        })
        .collect();
    took.sort_unstable();
    took
}

/// Of two maps that each say a key the other does not, a member with
/// both keys is in both, and is held twice, in whatever order the parts
/// are given. A member with neither fits none, and the set does not
/// match, unless a run of anything takes it, which never holds a member
/// another part does.
#[dialog_common::test]
fn it_puts_a_member_in_both_of_two_maps_that_each_say_a_key() {
    let two = [
        SetPart::run(open_map(&[("a", var("a"))])),
        SetPart::run(open_map(&[("b", var("b"))])),
    ];
    let members = maps_of(&[&[("a", 1)], &[("b", 2)], &[("a", 3), ("b", 4)]]);
    let stray = maps_of(&[&[("a", 1)], &[("c", 5)]]);
    let kept = SetPattern::new(two.clone()).expect("accepted");
    for parts in orders(&two) {
        let pattern = SetPattern::new(parts).expect("accepted");
        assert_eq!(pattern, kept);
        let pattern = Pattern::Set(pattern);
        let row = unify(&pattern, &members).expect("matches");
        assert_eq!(took(&row, "a"), [1, 3]);
        assert_eq!(took(&row, "b"), [2, 4]);
        assert!(unify(&pattern, &stray).is_none());
    }
    let with_rest = [two[0].clone(), two[1].clone(), SetPart::run(var("rest"))];
    for parts in orders(&with_rest) {
        let pattern = Pattern::Set(SetPattern::new(parts).expect("accepted"));
        let row = unify(&pattern, &stray).expect("matches");
        assert_eq!(took(&row, "a"), [1]);
        assert_eq!(took(&row, "b"), [0; 0]);
        assert_eq!(row.value_of("rest"), Some(&maps_of(&[&[("c", 5)]])));
        let row = unify(&pattern, &members).expect("matches");
        assert_eq!(took(&row, "b"), [2, 4]);
        assert_eq!(row.value_of("rest"), Some(&set(&[])));
    }
}

/// A more specific part takes a member from every part it is above and
/// from no other: of `a`, `b`, `c` and the map of `a` and `b`, a member
/// with the three keys is in the map of both and in `c`. A map of both
/// whose two values are one takes only the members that fit it, and one
/// that does not is still in each of the two.
#[dialog_common::test]
fn it_takes_a_member_from_the_parts_a_more_specific_one_is_above() {
    let parts = [
        SetPart::run(open_map(&[("a", var("a"))])),
        SetPart::run(open_map(&[("b", var("b"))])),
        SetPart::run(open_map(&[("c", var("c"))])),
        SetPart::run(open_map(&[("a", var("x")), ("b", var("y"))])),
    ];
    let members = maps_of(&[
        &[("a", 1), ("b", 2), ("c", 3)],
        &[("a", 4), ("c", 5)],
        &[("b", 6)],
    ]);
    for parts in orders(&parts) {
        let pattern = Pattern::Set(SetPattern::new(parts).expect("accepted"));
        let row = unify(&pattern, &members).expect("matches");
        assert_eq!(took(&row, "a"), [4]);
        assert_eq!(took(&row, "b"), [6]);
        assert_eq!(took(&row, "c"), [3, 5]);
        assert_eq!(took(&row, "x"), [1]);
        assert_eq!(took(&row, "y"), [2]);
    }
    let alike = [
        parts[0].clone(),
        parts[1].clone(),
        SetPart::run(open_map(&[("a", var("x")), ("b", var("x"))])),
    ];
    let members = maps_of(&[&[("a", 1), ("b", 1)], &[("a", 2), ("b", 3)]]);
    for parts in orders(&alike) {
        let pattern = Pattern::Set(SetPattern::new(parts).expect("accepted"));
        let row = unify(&pattern, &members).expect("matches");
        assert_eq!(took(&row, "x"), [1]);
        assert_eq!(took(&row, "a"), [2]);
        assert_eq!(took(&row, "b"), [3]);
    }
}

/// A set pattern whose every variable has a value builds the set it
/// takes apart, a member two parts hold written once.
#[dialog_common::test]
fn it_builds_a_set_with_a_member_in_two_parts() {
    let with_rest = |key: &str, taken: &str, rest: &str| {
        SetPart::run(Pattern::Map(
            MapPattern::new([(text(key), var(taken))])
                .expect("a pattern")
                .with_rest(Term::var(rest)),
        ))
    };
    let pattern = Pattern::set([with_rest("a", "a", "with_a"), with_rest("b", "b", "with_b")])
        .expect("accepted");
    let members = maps_of(&[&[("a", 1)], &[("b", 2)], &[("a", 3), ("b", 4)]]);
    let row = unify(&pattern, &members).expect("matches");
    assert_eq!(pattern.build(&row), Some(members));
}

/// [`SetPattern::order`] puts a member in one part, so it refuses two
/// maps that each say a key the other does not, and says what to write;
/// a part for only some of the members that fit both tells nothing.
#[dialog_common::test]
fn it_has_no_order_for_two_parts_that_share_a_member() {
    let two = [
        SetPart::run(open_map(&[("a", var("x"))])),
        SetPart::run(open_map(&[("b", var("y"))])),
    ];
    let some = SetPart::run(open_map(&[("a", var("z")), ("b", var("z"))]));
    for parts in orders(&two)
        .into_iter()
        .chain(orders(&[two[0].clone(), two[1].clone(), some]))
    {
        let unordered = SetPattern::order(&parts).expect_err("refused");
        assert_eq!(unordered.why, Why::EqualSpecificity { maps: true });
        let error = unordered.said_of("one".into(), "other".into());
        assert!(error.to_string().contains("entries of both"), "{error}");
    }
}

/// The way out holds where the two maps stand inside lists otherwise
/// written alike, which is how the notation writes a part of a set
/// pattern over forms for the engine.
#[test]
fn it_takes_the_map_of_both_inside_lists_written_alike() {
    let wrapped = |map: Pattern| tagged("part", &[tagged("{", &[map])]);
    let two = [
        SetPart::run(wrapped(open_map(&[("a", constant(text("1")))]))),
        SetPart::run(wrapped(open_map(&[("b", constant(text("2")))]))),
    ];
    for parts in orders(&two) {
        assert!(matches!(
            SetPattern::order(&parts),
            Err(Unordered {
                why: Why::EqualSpecificity { maps: true },
                ..
            })
        ));
    }
    let three = [
        two[0].clone(),
        two[1].clone(),
        SetPart::run(wrapped(open_map(&[
            ("a", constant(text("1"))),
            ("b", constant(text("2"))),
        ]))),
    ];
    for parts in orders(&three) {
        SetPattern::order(&parts).expect("ordered");
    }
}

/// A tuple and a list of one pattern hold no value in common. The way out of
/// two maps in a tuple is the tuple of the map of both, and never the list.
#[test]
fn it_tells_a_tuple_from_a_list() {
    let items = || [constant(text("part")), var("x")];
    let (tuple, list) = (Pattern::tuple(items()), Pattern::list(items()));
    assert_eq!(tuple.specificity(&list), Specificity::Apart);
    for parts in orders(&[SetPart::run(tuple.clone()), SetPart::run(list.clone())]) {
        let first = SetPattern::new(parts).expect("accepted");
        let again = [SetPart::run(list.clone()), SetPart::run(tuple.clone())];
        assert_eq!(first, SetPattern::new(again).expect("accepted"));
    }

    let (a, b) = (("a", constant(text("1"))), ("b", constant(text("2"))));
    let maps = [
        open_map(from_ref(&a)),
        open_map(from_ref(&b)),
        open_map(&[a, b]),
    ];
    let within = |both: fn(Vec<Pattern>) -> Pattern| {
        let [one, two, map] = maps.clone();
        [
            SetPart::run(Pattern::tuple([one])),
            SetPart::run(Pattern::tuple([two])),
            SetPart::run(both(vec![map])),
        ]
    };
    for parts in orders(&within(Pattern::tuple)) {
        SetPattern::order(&parts).expect("ordered");
    }
    for parts in orders(&within(Pattern::list)) {
        assert!(matches!(
            SetPattern::order(&parts),
            Err(Unordered {
                why: Why::EqualSpecificity { maps: true },
                ..
            })
        ));
    }
}

/// A part written without `...` holds no variable, so none is shared
/// by such a part and a run: the part is refused for the variable it
/// holds before the two are compared.
#[test]
fn it_refuses_a_variable_in_a_part_written_alone_before_one_shared_with_a_run() {
    let shared = [
        SetPart::one(tagged("assert", &[var("a")])),
        SetPart::run(tagged("retract", &[var("a")])),
    ];
    for parts in orders(&shared) {
        let error = SetPattern::new(parts).expect_err("refused");
        assert!(
            matches!(&error, SetPatternError::VariablePart { part } if part.contains("assert")),
            "{error:?}"
        );
    }
}

/// The order of parts that have no order between them is by bytes that
/// are part of the format, pinned here: a rule's reference is made of
/// that order, so a change to these bytes gives one rule two entities.
#[test]
fn it_orders_its_parts_by_bytes_that_are_pinned() {
    use super::set::{Names, key};
    assert_eq!(key(&blank(), Names::Unnamed), [2]);
    assert_eq!(key(&var("anything"), Names::Unnamed), [3, 0, 0, 0, 0]);
    assert_eq!(key(&var("ab"), Names::Named), [3, 0, 0, 0, 2, b'a', b'b']);
    assert_eq!(key(&optional("maybe"), Names::Unnamed), [4, 0, 0, 0, 0]);
    // A list: its items, no run, no last items. A variable is called by
    // the place it is first written at.
    assert_eq!(
        key(
            &Pattern::tuple([var("x"), blank(), var("y"), var("x")]),
            Names::Unnamed
        ),
        [
            6, 0, 0, 0, 4, 3, 0, 0, 0, 0, 2, 3, 0, 0, 0, 1, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0
        ]
    );
    // A constant is its reference, which is its identity wherever it is
    // stored, and not how it prints.
    let constant_key = key(&constant(text("assert")), Names::Unnamed);
    assert_eq!(constant_key[0], 1);
    assert_eq!(constant_key[1..], *text("assert").reference().as_bytes());
    assert_eq!(hex(&constant_key[1..]), ASSERT_REFERENCE);
    // An open map of one entry.
    let map = key(&open_map(&[("a", blank())]), Names::Unnamed);
    assert_eq!(map[..5], [5, 0, 0, 0, 1]);
    assert_eq!(map[5..37], *text("a").reference().as_bytes());
    assert_eq!(map[37..], [2, 1, 2]);
    // A set: each part with whether it is a run.
    assert_eq!(
        key(
            &Pattern::set([SetPart::run(var("m"))]).expect("a pattern"),
            Names::Unnamed
        ),
        [7, 0, 0, 0, 1, 1, 3, 0, 0, 0, 0]
    );
    assert_eq!(
        key(&Pattern::set_of([SetPart::one(var("m"))]), Names::Unnamed),
        [8, 0, 0, 0, 1, 0, 3, 0, 0, 0, 0]
    );

    // And the order they give five parts no member fits two of.
    let parts = [
        SetPart::run(tagged("assert", &[var("a")])),
        SetPart::run(tagged("retract", &[var("r")])),
        SetPart::run(tagged("derive", &[var("d")])),
        SetPart::one(constant(text("pinned"))),
        SetPart::one(constant(Value::UnsignedInt(1))),
    ];
    for given in orders(&parts) {
        let pattern = SetPattern::new(given).expect("a pattern");
        // `1`, `"pinned"`, then the runs of `retract`, `assert` and
        // `derive`: the order of the references of what tells them
        // apart, and no order of how they print.
        let pinned = [4, 3, 1, 0, 2].map(|at| parts[at].clone());
        assert_eq!(pattern.parts(), pinned);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The reference of the text `assert`, as hexadecimal.
const ASSERT_REFERENCE: &str = "83143ca5d3061608ec7da996083c95855836e9a803bc82f659f6f964f406b336";

/// In what a rule concludes `#{…}` is the set of what its members are:
/// nothing is parted, so no part is checked against another and two
/// members that are one value are one member.
#[test]
fn it_builds_the_set_of_what_its_members_are() {
    let bound = |pairs: &[(&str, Value)]| {
        let mut row = Match::new();
        for (name, value) in pairs {
            row.bind(&Term::var(name.to_string()), value.clone())
                .expect("binds");
        }
        row
    };
    // `#{"pinned", ?t}` with `?t` the text `pinned` is `#{"pinned"}`.
    let tags = [
        SetPart::one(constant(text("pinned"))),
        SetPart::one(var("t")),
    ];
    for parts in orders(&tags) {
        let pattern = Pattern::set_of(parts);
        assert_eq!(
            pattern.build(&bound(&[("t", text("pinned"))])),
            Some(set(&[text("pinned")]))
        );
        assert_eq!(
            pattern.build(&bound(&[("t", text("other"))])),
            Some(set(&[text("other"), text("pinned")]))
        );
        // No value while a variable has none.
        assert_eq!(pattern.build(&Match::new()), None);
    }
    // `#{?a, ?b}` is no pattern that parts a set, and is the set of the
    // two.
    assert!(matches!(
        Pattern::set([SetPart::one(var("a")), SetPart::one(var("b"))]),
        Err(SetPatternError::VariablePart { .. })
    ));
    let pair = Pattern::set_of([SetPart::one(var("a")), SetPart::one(var("b"))]);
    assert_eq!(
        pair,
        Pattern::set_of([SetPart::one(var("b")), SetPart::one(var("a"))])
    );
    let row = bound(&[("a", text("x")), ("b", text("y"))]);
    assert_eq!(pair.build(&row), Some(set(&[text("x"), text("y")])));
    // A run holds the members of a set, and the items of a list, which
    // is what a run of a pattern binds.
    let with_run = Pattern::set_of([SetPart::one(var("a")), SetPart::run(var("more"))]);
    for more in [
        set(&[text("y"), text("z")]),
        list(&[text("z"), text("y"), text("y")]),
    ] {
        assert_eq!(
            with_run.build(&bound(&[("a", text("x")), ("more", more)])),
            Some(set(&[text("x"), text("y"), text("z")]))
        );
    }

    // Matched against a value it is the value it builds, and binds
    // nothing: which member a variable would be is nothing a set says.
    assert!(pair.builds_only());
    let mut row = bound(&[("a", text("x")), ("b", text("y"))]);
    assert!(
        pair.unify(&set(&[text("y"), text("x")]), &mut row)
            .expect("matches or not")
    );
    assert!(
        !pair
            .unify(&set(&[text("x"), text("z")]), &mut row.clone())
            .expect("matches or not")
    );
    assert!(unify(&pair, &set(&[text("x"), text("y")])).is_none());

    // It is written under `members`, and read back as what it is.
    let mut terms = Parameters::new();
    terms.set("tags".into(), Pattern::set_of(tags.clone()));
    let written = serde_json::to_value(&terms).expect("written");
    assert_eq!(
        written,
        serde_json::json!({
            "tags": { "match": {
                "members": [{ "text:": "pinned" }, { "?": { "name": "t" } }],
            } },
        })
    );
    let read: Parameters = serde_json::from_value(written).expect("reads back");
    assert_eq!(read, terms);
    let bytes = serde_ipld_dagcbor::to_vec(&terms).expect("as dag-cbor too");
    let read: Parameters = serde_ipld_dagcbor::from_slice(&bytes).expect("and read back");
    assert_eq!(read, terms);
    // It is another thing than the pattern of the same parts.
    let parting = Pattern::set([
        SetPart::one(constant(text("pinned"))),
        SetPart::run(var("t")),
    ])
    .expect("a pattern");
    assert_ne!(
        Pattern::set_of(effects()),
        Pattern::set(effects()).expect("a pattern")
    );
    assert_ne!(
        reference::pattern(&parting),
        reference::pattern(&Pattern::set_of([
            SetPart::one(constant(text("pinned"))),
            SetPart::run(var("t")),
        ]))
    );
}

/// The parts of the pattern the tests below take sets apart by:
/// `#{"pinned", ...["assert", ?asserted], ...[?op, ?x], ...?others}`.
fn effects() -> Vec<SetPart> {
    vec![
        SetPart::run(tagged("assert", &[var("asserted")])),
        SetPart::run(Pattern::tuple([var("op"), var("x")])),
        SetPart::one(constant(text("pinned"))),
        SetPart::run(var("others")),
    ]
}

/// A pattern is the same pattern in whatever order its parts are
/// given, and whatever its variables are called its parts stand in one
/// order: it is written one way, matches the same, and reads back.
#[dialog_common::test]
fn it_is_one_pattern_in_every_order_of_its_parts() {
    let first = Pattern::set(effects()).expect("a pattern");
    let written = serde_json::to_value(&first).expect("written");
    let source = set(&[
        text("pinned"),
        effect("assert", &[text("a")]),
        effect("retract", &[text("b")]),
        effect("assert", &[text("c")]),
        text("loose"),
    ]);
    let taken = unify(&first, &source).expect("matches");
    for order in orders(&effects()) {
        let pattern = Pattern::set(order).expect("a pattern");
        assert_eq!(pattern, first);
        assert_eq!(pattern.to_string(), first.to_string());
        assert_eq!(serde_json::to_value(&pattern).expect("written"), written);
        assert_eq!(unify(&pattern, &source), Some(taken.clone()));
    }
    assert_eq!(
        first.to_string(),
        "#{String(\"pinned\"), ...[String(\"assert\"), ?asserted], ...[?op, ?x], ...?others}"
    );
    // Called otherwise, the parts stand where they stood.
    let renamed = |names: [&str; 4]| {
        vec![
            SetPart::run(var(names[3])),
            SetPart::run(Pattern::tuple([var(names[1]), var(names[2])])),
            SetPart::run(tagged("assert", &[var(names[0])])),
            SetPart::one(constant(text("pinned"))),
        ]
    };
    for names in [
        ["z", "y", "x", "w"],
        ["a", "b", "c", "d"],
        ["m", "a", "z", "b"],
    ] {
        let Pattern::Set(pattern) = Pattern::set(renamed(names)).expect("a pattern") else {
            panic!("a set pattern");
        };
        let order: Vec<Vec<&str>> = pattern
            .parts()
            .iter()
            .map(|part| part.pattern().variables())
            .collect();
        assert_eq!(
            order,
            vec![
                vec![],
                vec![names[0]],
                vec![names[1], names[2]],
                vec![names[3]]
            ]
        );
    }
}

/// A member is in one part only, the most specific it fits: the run
/// `[?op, ?x]` holds every pair but the asserts, which `["assert", ?a]`
/// took. A run of a pattern binds each variable to the list of what it
/// took of each member, in the order the set keeps them; a run of a
/// variable, the set of its members.
#[dialog_common::test]
fn it_puts_each_member_in_the_most_specific_part_it_fits() {
    let pattern = Pattern::set(effects()).expect("a pattern");
    let source = set(&[
        effect("retract", &[text("b")]),
        text("loose"),
        effect("assert", &[text("a")]),
        text("pinned"),
        effect("derive", &[text("d")]),
        effect("assert", &[text("c")]),
        Value::UnsignedInt(7),
    ]);
    let row = unify(&pattern, &source).expect("matches");

    let is_assert =
        |member: &Value| matches!(member, Value::Composite(_)) && item(member, 0) == text("assert");
    let asserts = kept(&source, is_assert);
    assert_eq!(asserts.len(), 2);
    assert_eq!(
        row.value_of("asserted"),
        Some(&list(
            &asserts
                .iter()
                .map(|member| item(member, 1))
                .collect::<Vec<_>>()
        ))
    );
    // Every other pair, and no assert among them.
    let pairs = kept(&source, |member| {
        matches!(member, Value::Composite(_)) && !is_assert(member)
    });
    assert_eq!(pairs.len(), 2);
    assert_eq!(
        row.value_of("op"),
        Some(&list(
            &pairs
                .iter()
                .map(|member| item(member, 0))
                .collect::<Vec<_>>()
        ))
    );
    assert_eq!(
        row.value_of("x"),
        Some(&list(
            &pairs
                .iter()
                .map(|member| item(member, 1))
                .collect::<Vec<_>>()
        ))
    );
    // What no other part took, as a set.
    assert_eq!(
        row.value_of("others"),
        Some(&set(&[text("loose"), Value::UnsignedInt(7)]))
    );

    // A run that holds nothing holds the empty list, or the empty set.
    let row = unify(&pattern, &set(&[text("pinned")])).expect("matches");
    assert_eq!(row.value_of("asserted"), Some(&list(&[])));
    assert_eq!(row.value_of("op"), Some(&list(&[])));
    assert_eq!(row.value_of("others"), Some(&set(&[])));
    // The part written alone holds exactly one member.
    assert!(unify(&pattern, &set(&[text("loose")])).is_none());
    // A list is no set.
    assert!(unify(&pattern, &list(&[text("pinned")])).is_none());
}

/// A set pattern is the set of what its parts hold: a member that fits
/// no part means no match, a part written without `...` is one member
/// written out, and `#{}` is the empty set alone. It gives one row.
#[dialog_common::test]
fn it_stays_closed_and_holds_the_members_written_out() {
    let a = effect("item", &[text("a")]);
    let b = effect("item", &[text("b")]);
    let other = effect("other", &[text("o")]);
    let pinned = text("pinned");

    let empty = Pattern::set([]).expect("a pattern");
    assert!(unify(&empty, &set(&[])).is_some());
    assert!(unify(&empty, &set(from_ref(&a))).is_none());

    // `#{"pinned" ...["item" ?a]}`: the member written out has to be
    // there, and every other member is an item.
    for parts in orders(&[
        SetPart::one(constant(pinned.clone())),
        SetPart::run(tagged("item", &[var("a")])),
    ]) {
        let both = Pattern::set(parts).expect("a pattern");
        let row = unify(&both, &set(&[b.clone(), pinned.clone(), a.clone()])).expect("matches");
        assert_eq!(row.value_of("a"), Some(&list(&[text("a"), text("b")])));
        assert_eq!(
            unify(&both, &set(from_ref(&pinned)))
                .expect("matches")
                .value_of("a"),
            Some(&list(&[]))
        );
        assert!(unify(&both, &set(&[a.clone(), b.clone()])).is_none());
        assert!(unify(&both, &set(&[pinned.clone(), other.clone()])).is_none());
    }

    // Open with a run of a blank, or of a variable: the others are let
    // through.
    for run in [blank(), var("others")] {
        let open = Pattern::set([SetPart::run(tagged("item", &[var("a")])), SetPart::run(run)])
            .expect("a pattern");
        assert!(unify(&open, &set(&[a.clone(), other.clone(), text("more")])).is_some());
        assert!(unify(&open, &set(from_ref(&other))).is_some());
        assert!(unify(&open, &set(&[])).is_some());
    }

    // A run alone takes every set whose members all fit it.
    let all = Pattern::set([SetPart::run(tagged("item", &[var("a")]))]).expect("a pattern");
    assert_eq!(
        unify(&all, &set(&[])).expect("matches").value_of("a"),
        Some(&list(&[]))
    );
    assert!(unify(&all, &set(&[a.clone(), b.clone()])).is_some());
    assert!(unify(&all, &set(&[a, b, other])).is_none());
}

/// What the rest of a rule binds a variable to is compared after the
/// set is parted. It never moves a member to another part: a set whose
/// parts hold other values than the row does is not matched.
#[dialog_common::test]
fn it_parts_a_set_the_same_whatever_a_row_binds() {
    let pattern = Pattern::set([
        SetPart::run(tagged("item", &[var("a")])),
        SetPart::run(var("others")),
    ])
    .expect("a pattern");
    let source = set(&[effect("item", &[text("a")]), text("loose")]);
    let bound = |name: &str, value: Value| {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var(name), value).expect("binds");
        row
    };
    let mut same = bound("a", list(&[text("a")]));
    assert!(pattern.unify(&source, &mut same).expect("matches or not"));
    let mut other = bound("a", list(&[text("b")]));
    assert!(!pattern.unify(&source, &mut other).expect("matches or not"));
    let mut others = bound("others", set(&[text("loose")]));
    assert!(pattern.unify(&source, &mut others).expect("matches or not"));
    let mut fewer = bound("others", set(&[]));
    assert!(!pattern.unify(&source, &mut fewer).expect("matches or not"));
}

/// Built, a set pattern is the set of what its parts are under a row,
/// and what it took apart it builds back. A set its parts would not
/// take apart that way is no value of it: a run cannot be given a
/// member that is another part's.
#[dialog_common::test]
fn it_builds_the_set_it_takes_apart() {
    let pattern = Pattern::set(effects()).expect("a pattern");
    let source = set(&[
        effect("retract", &[text("b")]),
        text("loose"),
        effect("assert", &[text("a")]),
        text("pinned"),
        effect("assert", &[text("c")]),
    ]);
    let row = unify(&pattern, &source).expect("matches");
    assert_eq!(pattern.build(&row), Some(source));

    // The empty set, of no row.
    assert_eq!(
        Pattern::set([]).expect("a pattern").build(&Match::new()),
        Some(set(&[]))
    );

    let bound = |entries: &[(&str, Value)]| {
        let mut row = Match::new();
        for (name, value) in entries {
            row.bind(&Term::<Any>::var(*name), value.clone())
                .expect("binds");
        }
        row
    };
    let item = Pattern::set([
        SetPart::run(tagged("item", &[var("a")])),
        SetPart::run(var("others")),
    ])
    .expect("a pattern");
    let one = list(&[text("a")]);
    assert_eq!(
        item.build(&bound(&[("a", one.clone()), ("others", set(&[text("x")]))])),
        Some(set(&[effect("item", &[text("a")]), text("x")]))
    );
    // The others hold a second item: taken apart, the run of items
    // would hold two.
    assert_eq!(
        item.build(&bound(&[
            ("a", one.clone()),
            ("others", set(&[effect("item", &[text("b")])]))
        ])),
        None
    );
    // A run of a variable holds a set, and no list.
    assert_eq!(
        item.build(&bound(&[
            ("a", one.clone()),
            ("others", list(&[text("x")]))
        ])),
        None
    );
    // A variable with no value.
    assert_eq!(item.build(&bound(&[("a", one)])), None);
    // A run that names no variable is no number of members.
    let unsized_run = Pattern::set([SetPart::run(blank())]).expect("a pattern");
    assert_eq!(unsized_run.build(&Match::new()), None);
}

/// A set pattern is written under `match` as its parts: the members
/// written out under `set`, the runs under `runs`, both in the
/// pattern's own order. It reads back as it was written, and what no
/// set pattern can be made of is refused where it is read.
#[dialog_common::test]
fn it_writes_its_parts_under_set_and_runs() {
    let pattern = Pattern::set(effects()).expect("a pattern");
    let mut terms = Parameters::new();
    terms.set("effects".into(), pattern.clone());
    let written = serde_json::to_value(&terms).expect("written");
    assert_eq!(
        written,
        serde_json::json!({
            "effects": { "match": {
                "set": [{ "text:": "pinned" }],
                "runs": [
                    { "tuple": [{ "text:": "assert" }, { "?": { "name": "asserted" } }] },
                    { "tuple": [{ "?": { "name": "op" } }, { "?": { "name": "x" } }] },
                    { "?": { "name": "others" } },
                ],
            } },
        })
    );
    let read: Parameters = serde_json::from_value(written).expect("reads back");
    assert_eq!(read, terms);
    let bytes = serde_ipld_dagcbor::to_vec(&terms).expect("as dag-cbor too");
    let read: Parameters = serde_ipld_dagcbor::from_slice(&bytes).expect("and read back");
    assert_eq!(read, terms);

    // Parts written in another order read as the one pattern.
    let reordered = serde_json::json!({
        "effects": { "match": {
            "set": [{ "text:": "pinned" }],
            "runs": [
                { "?": { "name": "others" } },
                { "tuple": [{ "?": { "name": "op" } }, { "?": { "name": "x" } }] },
                { "tuple": [{ "text:": "assert" }, { "?": { "name": "asserted" } }] },
            ],
        } },
    });
    let read: Parameters = serde_json::from_value(reordered).expect("reads");
    assert_eq!(read, terms);

    // A peer can write what no author could: refused where it is read,
    // for what it is.
    let refused = |shape: serde_json::Value| {
        serde_json::from_value::<Parameters>(serde_json::json!({ "effects": { "match": shape } }))
            .expect_err("refused")
            .to_string()
    };
    let first_and_rest = refused(serde_json::json!({
        "set": [{ "?": { "name": "first" } }],
        "runs": [{ "?": { "name": "rest" } }],
    }));
    assert!(first_and_rest.contains("without `...`"), "{first_and_rest}");
    let level = refused(serde_json::json!({
        "set": [{ "?": { "name": "a" } }, { "?": { "name": "b" } }],
    }));
    assert!(level.contains("without `...`"), "{level}");
    let alike = refused(serde_json::json!({
        "set": [],
        "runs": [{ "?": { "name": "a" } }, { "?": { "name": "b" } }],
    }));
    assert!(alike.contains("neither is the more specific"), "{alike}");
    let no_runs = refused(serde_json::json!({ "set": [], "runs": [] }));
    assert!(no_runs.contains("at least one pattern"), "{no_runs}");
    let beside = refused(serde_json::json!({ "set": [], "tuple": [] }));
    assert!(beside.contains("stands beside `set`"), "{beside}");
    let no_list = refused(serde_json::json!({ "set": 1 }));
    assert!(no_list.contains("under `set` stands a list"), "{no_list}");
}

/// A concept of what a change does, read out of the set of its
/// effects: the facts it asserts and the kinds of its other effects.
fn summary() -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": {
            "asserted": { "the": "change/asserted", "cardinality": "many" },
            "kinds": { "the": "change/kinds", "cardinality": "many" },
        }
    }))
    .expect("a concept")
}

/// `summary(this, #{...asserted}, #{...kinds}) :- effects(this,
/// #{...["assert", asserted], ...[kinds, _x], ...others})`, the parts of
/// its pattern in `order`.
fn summary_rule(order: &[usize]) -> DeductiveRule {
    let parts = [
        SetPart::run(tagged("assert", &[var("asserted")])),
        SetPart::run(Pattern::tuple([var("kinds"), var("x")])),
        SetPart::run(var("others")),
    ];
    let effects = Pattern::set(order.iter().map(|at| parts[*at].clone())).expect("a pattern");
    let concluding = |field: &str| {
        let attribute: AttributeDescriptor = serde_json::from_value(serde_json::json!({
            "the": format!("change/{field}"), "cardinality": "many"
        }))
        .expect("an attribute");
        Write::new(
            attribute,
            Term::<Any>::var("this"),
            Pattern::set_of([SetPart::run(var(field))]),
        )
    };
    DeductiveRule::deduce(
        vec![concluding("asserted"), concluding("kinds")],
        vec![read("change/effects", super::tests::ANY, effects)],
    )
    .expect("compiles")
}

async fn summaries(source: &TestEnv<'_>) -> anyhow::Result<Vec<(Entity, Value, Value)>> {
    let mut terms = Parameters::new();
    for name in ["this", "asserted", "kinds"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = ConceptQuery {
        predicate: summary(),
        terms,
    }
    .evaluate(Match::new().seed(), source)
    .try_vec()
    .await?;
    let mut found: Vec<(Entity, Value, Value)> = rows
        .iter()
        .map(|row| {
            let value = |name: &str| row.value_of(name).expect("bound").clone();
            (
                Entity::try_from(value("this")).expect("an entity"),
                value("asserted"),
                value("kinds"),
            )
        })
        .collect();
    found.sort_by_key(|row| row.0.to_string());
    Ok(found)
}

async fn changes(branch: &Branch, operator: &Operator) -> anyhow::Result<()> {
    store(
        branch,
        operator,
        &[
            (
                the!("change/effects"),
                &entity("id:both"),
                set(&[
                    effect("assert", &[text("a")]),
                    effect("retract", &[text("b")]),
                    effect("assert", &[text("c")]),
                    text("note"),
                ]),
            ),
            (the!("change/effects"), &entity("id:none"), set(&[])),
            (
                the!("change/effects"),
                &entity("id:listed"),
                list(&[effect("assert", &[text("a")])]),
            ),
            (the!("change/effects"), &entity("id:text"), text("assert")),
        ],
    )
    .await
}

/// An ordinary rule holds a set pattern: it reads the stored sets, and
/// passes over what is no set. Written with its parts in any order it
/// is one rule, of one body under one name, and derives the same.
#[dialog_common::test]
async fn it_reads_stored_sets_by_a_rule_that_is_one_rule_in_every_order() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    changes(&branch, &operator).await?;

    let first = summary_rule(&[0, 1, 2]);
    let (named, stored) = (first.this(), first.encode());
    let decoded = DeductiveRule::decode(&stored).expect("the body reads back");
    let restored = DeductiveRule::restore(&first.stored()).expect("it is restored");
    assert_eq!(restored.this(), named.clone());
    assert_eq!(decoded.encode(), stored);

    let stored_set = set(&[
        effect("assert", &[text("a")]),
        effect("retract", &[text("b")]),
        effect("assert", &[text("c")]),
        text("note"),
    ]);
    let asserted: Vec<Value> = kept(&stored_set, |member| {
        matches!(member, Value::Composite(_)) && item(member, 0) == text("assert")
    })
    .iter()
    .map(|member| item(member, 1))
    .collect();
    let expected = vec![
        (entity("id:both"), set(&asserted), set(&[text("retract")])),
        (entity("id:none"), set(&[]), set(&[])),
    ];

    for order in orders(&[0, 1, 2]) {
        let rule = summary_rule(&order);
        assert_eq!(rule.this(), named.clone(), "{order:?}");
        assert_eq!(rule.encode(), stored, "{order:?}");
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        assert_eq!(summaries(&source).await?, expected, "{order:?}");
    }
    Ok(())
}

/// A rule that builds a set of its variables is one rule whatever they
/// are called, and its stored body reads back as the rule it is stored
/// under: the names give the set's parts an order, and the identity does
/// not see it.
#[dialog_common::test]
fn it_gives_a_rule_that_builds_a_set_one_identity_under_every_naming() {
    let one = |name: &str| SetPart::one(var(name));
    let run = |name: &str| SetPart::run(var(name));
    let built = |parts: Vec<SetPart>| Pattern::set_of(parts);
    type Head<'a> = &'a dyn Fn(&str, &str) -> Pattern;
    let heads: [Head<'_>; 9] = [
        &|x, y| built(vec![one(x), one(y)]),
        &|x, y| built(vec![run(x), run(y)]),
        &|x, y| built(vec![run(x), one(y)]),
        &|x, y| {
            built(vec![
                SetPart::one(Pattern::tuple([var(x)])),
                SetPart::one(Pattern::tuple([var(y)])),
            ])
        },
        &|x, y| Pattern::tuple([built(vec![run(x), run(y)]), var(x)]),
        &|x, y| {
            built(vec![
                SetPart::one(Pattern::tuple([var(x), built(vec![one(x), one(y)])])),
                SetPart::one(Pattern::tuple([var(y), var(y)])),
            ])
        },
        &|x, y| {
            built(vec![
                SetPart::one(Pattern::tuple([var(x), var(y)])),
                SetPart::one(Pattern::tuple([var(y), var(y)])),
                one(x),
            ])
        },
        &|x, y| {
            built(vec![
                SetPart::one(Pattern::tuple([var(x), var(y)])),
                SetPart::one(Pattern::tuple([var(y), var(x)])),
            ])
        },
        &|x, y| built(vec![SetPart::one(built(vec![one(x), one(y)])), one(y)]),
    ];
    // `?x` and `?y` read alike, so that only the head tells them apart,
    // and read apart.
    for relations in [
        ["order/first", "order/second"],
        ["order/first", "order/first"],
    ] {
        for (at, head) in heads.iter().enumerate() {
            let rules: Vec<DeductiveRule> = [("a", "b"), ("b", "a"), ("p", "zz"), ("zz", "p")]
                .into_iter()
                .map(|(x, y)| {
                    let attribute: AttributeDescriptor = serde_json::from_value(
                        serde_json::json!({ "the": "order/both", "cardinality": "many" }),
                    )
                    .expect("an attribute");
                    DeductiveRule::deduce(
                        vec![Write::new(attribute, Term::<Any>::var("this"), head(x, y))],
                        vec![
                            read(relations[0], super::tests::ANY, var(x)),
                            read(relations[1], super::tests::ANY, var(y)),
                        ],
                    )
                    .expect("compiles")
                })
                .collect();
            for rule in &rules {
                assert_eq!(rule.this(), rules[0].this(), "head {at} of {relations:?}");
                assert_eq!(rule.encode(), rules[0].encode(), "head {at}");
            }
            let stored = DeductiveRule::decode(&rules[0].encode()).expect("reads back");
            assert_eq!(stored.this(), rules[0].this(), "head {at} read back");
        }
    }
}
