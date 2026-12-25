//! What a definition is lowered to beside what the notation compiles the same
//! rule to (#1663).

use dialog_corpus::Relation;
use dialog_notation::{Analyzer, Step, check};
use dialog_query::definition::{
    Deduce, Definition, Fact, Kind, Layer, Lowered, Member, Pick, Premise, Shape, Term, The,
    TypeWord, Write, Written,
};
use dialog_query::{DeductiveRule, Type, Value};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The rule the notation makes of a read of a member that may be missing, of
/// the type `word`.
fn compiled(word: &str) -> DeductiveRule {
    let text = format!(
        "(claim (:c/w any) :xyz.c/w) (claim (:c/out any) :xyz.c/out)
         (claim (:c/r {{:k (option {word})}}) :xyz.c/r)
         (deduce (?p :c/out ?w) (?p :c/w ?w) (?p :c/r {{:k (option ({word} ?v))}}))"
    );
    let analyzer = Analyzer::new().expect("an analyzer");
    let checked = check(&analyzer, &text);
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.as_ref().clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{text}: {:?}", checked.diagnostics()))
}

/// The rule the same definition is lowered to.
fn lowered(kind: Type) -> DeductiveRule {
    let term = |name: &str, kind| Term::Variable {
        name: name.into(),
        kind,
    };
    let the = |name: &str| The::Relation(name.parse::<Relation>().expect("a relation"));
    let read = |name: &str, is| {
        Member::Holds(Premise::Fact(Fact {
            layer: Layer::Unsaid,
            pick: Pick::One,
            the: the(name),
            of: term("p", None),
            is,
            deduced: None,
        }))
    };
    let kind = Kind::Type(TypeWord::new(kind).expect("a word"));
    let member = Shape::Optional(Box::new(Shape::Term(term("v", Some(kind)))));
    let definition = Definition::Deduce(Deduce {
        when: vec![
            read("xyz.c/w", Shape::Term(term("w", None))),
            read(
                "xyz.c/r",
                Shape::Record {
                    entries: vec![(Value::String("k".into()), member)],
                    rest: None,
                },
            ),
        ],
        assert: vec![Write {
            layer: Layer::Unsaid,
            pick: Pick::One,
            the: the("xyz.c/out"),
            of: term("p", None),
            is: Written::Each(Shape::Term(term("w", None))),
        }],
    });
    match definition.lower() {
        Ok(Lowered::Deduce(rule)) => *rule,
        other => panic!("{other:?}"),
    }
}

/// The one cause by which the two differ over the rules this suite compiles:
/// the notation reads a sized member that may be missing without its size
/// (#1689), and a definition with it. When that is cured the second half
/// fails, and the sized types belong in the first.
#[dialog_common::test]
fn it_lowers_a_member_that_may_be_missing_with_its_size() {
    for (word, kind) in [
        ("text", Type::String),
        ("natural", Type::UnsignedInt),
        ("integer", Type::SignedInt),
        ("float", Type::Float),
    ] {
        assert_eq!(compiled(word).this(), lowered(kind).this(), "{word}");
    }
    for (word, kind) in [
        ("natural8", Type::U8),
        ("natural64", Type::U64),
        ("integer16", Type::I16),
        ("integer128", Type::I128),
    ] {
        assert_ne!(compiled(word).this(), lowered(kind).this(), "{word}");
    }
}
