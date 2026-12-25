//! What a rule may do with what a set's part collected, pinned through
//! the compile every rule passes: each use refused by its own reason,
//! of a deduction and of an induction, and each use let be.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::CollectedError;
use crate::concept::query::ConceptQuery;
use crate::corpus::Value;
use crate::error::TypeError;
use crate::rule::write::{Write, Writes};
use crate::types::Any;
use crate::{
    AttributeDescriptor, ConceptDescriptor, DeductiveRule, InductiveRule, ListPattern, Parameters,
    Pattern, Premise, Proposition, SetPart, Term,
};

fn var(name: &str) -> Pattern {
    Pattern::Term(Term::var(name))
}

fn text(text: &str) -> Pattern {
    Pattern::Term(Term::Constant(Value::String(text.into())))
}

/// `["assert" ?name]`.
fn asserted(name: &str) -> Pattern {
    Pattern::list([text("assert"), var(name)])
}

/// `#{... each}`, as a rule concludes it.
fn spread(each: Pattern) -> Pattern {
    Pattern::set_of([SetPart::run(each)])
}

/// `[... each]`.
fn listed(each: Pattern) -> Pattern {
    Pattern::List(ListPattern::new([]).with_each(each))
}

/// `the(?this, is)`.
fn reads(the: &str, is: Pattern) -> Proposition {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "is": { "the": the, "cardinality": "many" } }
    }))
    .expect("a concept");
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set("is".into(), is);
    Proposition::Concept(ConceptQuery { predicate, terms })
}

/// The premise that parts `order/effects` of `?this`.
fn effects(runs: impl IntoIterator<Item = Pattern>) -> Premise {
    let pattern = Pattern::set(runs.into_iter().map(SetPart::run)).expect("a set pattern");
    Premise::Assert(reads("order/effects", pattern))
}

/// The write of `order/noted` of `?this`.
fn noted(is: Pattern) -> Write {
    let attribute: AttributeDescriptor = serde_json::from_value(serde_json::json!({
        "the": "order/noted", "cardinality": "many"
    }))
    .expect("an attribute");
    Write::new(attribute, Term::<Any>::var("this"), is)
}

/// What a deduction and an induction that conclude `is` where
/// `premises` hold come to: the same of both.
fn compiled(is: Pattern, premises: Vec<Premise>) -> Result<(), TypeError> {
    let deduced = DeductiveRule::deduce(vec![noted(is.clone())], premises.clone()).map(|_| ());
    let induced =
        InductiveRule::induce(Writes::asserting([noted(is.clone())]), premises).map(|_| ());
    assert_eq!(
        deduced.as_ref().map_err(ToString::to_string),
        induced.as_ref().map_err(ToString::to_string),
        "{is}"
    );
    deduced
}

/// Why it is refused.
fn refused(is: Pattern, premises: Vec<Premise>) -> CollectedError {
    match compiled(is, premises) {
        Err(TypeError::Collected(why)) => why,
        other => panic!("not refused for what was collected: {other:?}"),
    }
}

/// A premise that names the variable beside the part that takes it: a
/// read of another relation, a part of another set, and one under
/// `unless`.
#[dialog_common::test]
fn it_refuses_a_premise_that_reads_what_a_part_collected() {
    let beside = reads("order/title", var("a"));
    for premise in [
        Premise::Assert(beside.clone()),
        Premise::Assert(reads(
            "order/others",
            Pattern::set([SetPart::run(asserted("a"))]).expect("a pattern"),
        )),
        beside.not(),
    ] {
        let why = refused(
            spread(var("a")),
            vec![effects([asserted("a")]), premise.clone()],
        );
        assert!(
            matches!(&why, CollectedError::Premise { name, .. } if &**name == "a"),
            "{premise}: {why:?}"
        );
    }
}

/// The variable concluded as it is, alone, as an item of a list, and as
/// the member of a set written out.
#[dialog_common::test]
fn it_refuses_what_a_part_collected_concluded_outside_a_run() {
    for is in [
        var("a"),
        Pattern::list([var("a")]),
        Pattern::set_of([SetPart::one(var("a"))]),
    ] {
        let why = refused(is.clone(), vec![effects([asserted("a")])]);
        assert!(
            matches!(
                &why,
                CollectedError::Bare { name, relation }
                    if &**name == "a" && &**relation == "order/noted"
            ),
            "{is}: {why:?}"
        );
    }
}

/// A set gives a list no order: what its part collected is not written
/// under a run of a list, alone or in a pattern.
#[dialog_common::test]
fn it_refuses_what_a_part_collected_under_a_run_of_a_list() {
    for is in [listed(var("a")), listed(asserted("a"))] {
        let why = refused(is.clone(), vec![effects([asserted("a")])]);
        assert!(
            matches!(&why, CollectedError::Ordered { name, .. } if &**name == "a"),
            "{is}: {why:?}"
        );
    }
    // Nor is the set of what the parts left, which is one value.
    let why = refused(
        listed(var("rest")),
        vec![effects([asserted("a"), var("rest")])],
    );
    assert!(
        matches!(&why, CollectedError::Ordered { name, .. } if &**name == "rest"),
        "{why:?}"
    );
}

/// Two parts take of different members, so what they took is not
/// written under one run.
#[dialog_common::test]
fn it_refuses_what_two_parts_collected_under_one_run() {
    let retracted = Pattern::list([text("retract"), var("r")]);
    let why = refused(
        spread(Pattern::list([var("a"), var("r")])),
        vec![effects([asserted("a"), retracted])],
    );
    assert!(
        matches!(
            &why,
            CollectedError::TwoParts { name, other, .. } if &**name == "a" && &**other == "r"
        ),
        "{why:?}"
    );
}

/// The set of what the parts left is one value, which a pattern under a
/// run, built once for each item of a list, does not hold.
#[dialog_common::test]
fn it_refuses_the_rest_of_a_set_inside_a_pattern_under_a_run() {
    let why = refused(
        spread(Pattern::list([text("other"), var("rest")])),
        vec![effects([asserted("a"), var("rest")])],
    );
    assert!(
        matches!(&why, CollectedError::Whole { name, .. } if &**name == "rest"),
        "{why:?}"
    );
}

/// What a rule may do: write what a part collected under a run of a
/// set, the variables of one part together, and use the set of what the
/// parts left as any value.
#[dialog_common::test]
fn it_accepts_what_a_part_collected_under_a_run_of_a_set() {
    let pair = |first: &str, second: &str| Pattern::list([var(first), var(second)]);
    for (is, premises) in [
        (spread(var("a")), vec![effects([asserted("a")])]),
        (
            spread(pair("x", "op")),
            vec![effects([asserted("a"), pair("op", "x")])],
        ),
        (
            Pattern::list([spread(var("a")), var("rest")]),
            vec![effects([asserted("a"), var("rest")])],
        ),
        (
            spread(var("rest")),
            vec![
                effects([asserted("a"), var("rest")]),
                Premise::Assert(reads("order/left", var("rest"))),
            ],
        ),
    ] {
        compiled(is.clone(), premises).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}

/// What a list's part collected is in the list's own order, the same on
/// every replica, and is let be.
#[dialog_common::test]
fn it_accepts_what_a_part_of_a_list_collected_anywhere() {
    let premises = || {
        vec![Premise::Assert(reads(
            "order/effects",
            listed(asserted("a")),
        ))]
    };
    for is in [var("a"), listed(var("a")), spread(var("a"))] {
        compiled(is.clone(), premises()).unwrap_or_else(|error| panic!("{is}: {error}"));
    }
}
