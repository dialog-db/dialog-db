//! What a definition is lowered to beside what the notation compiles the same
//! rule to (#1663).

use dialog_corpus::Relation;
use dialog_notation::{Analyzer, Step, compiler::check};
use dialog_query::definition::{
    Deduce, Definition, Fact, Kind, Layer, Lowered, Member, Names, Pick, Premise, Shape, Term, The,
    TypeWord, Write, Written,
};
use dialog_query::{DeductiveRule, Type, Value};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The rule the notation makes of a read of a member that may be missing, of
/// the type `word`.
fn compiled(word: &str) -> DeductiveRule {
    let text = format!(
        "(concept :c/w :the xyz.c/w :as any) (concept :c/out :the xyz.c/out :as any)
         (concept :c/r :the xyz.c/r :as {{:k (option {word})}})
         (rule (deduce (?p :c/out ?w)) (?p :c/w ?w) (?p :c/r {{:k (option ({word} ?v))}}))"
    );
    let analyzer = Analyzer::new().expect("an analyzer");
    let checked = check(&analyzer, &text);
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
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
            layer: Layer::Named("memory:".parse().expect("a layer")),
            pick: Pick::One,
            the: the(name),
            of: term("p", None),
            is,
            deduced: None,
            among: Vec::new(),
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
                    each: None,
                    rest: Some(Box::new(Shape::Term(Term::Blank { kind: None }))),
                },
            ),
        ],
        assert: vec![Write {
            layer: Layer::Unsaid,
            pick: Pick::One,
            the: the("xyz.c/out"),
            of: term("p", None),
            is: Written::Each(Shape::Term(term("w", None))),
            among: Vec::new(),
        }],
        names: Names::new(),
    });
    match definition.lower() {
        Ok(Lowered::Deduce(rule)) => *rule,
        other => panic!("{other:?}"),
    }
}

/// A member that may be missing is the notation's rule, of each type, a
/// sized number's among them.
#[dialog_common::test]
fn it_lowers_a_member_that_may_be_missing_as_the_notation_does() {
    for (word, kind) in [
        ("text", Type::String),
        ("natural", Type::UnsignedInt),
        ("integer", Type::SignedInt),
        ("float", Type::Float),
        ("natural8", Type::U8),
        ("natural64", Type::U64),
        ("integer16", Type::I16),
    ] {
        assert_eq!(compiled(word).this(), lowered(kind).this(), "{word}");
    }
}

/// A variable that is read at two types and written at one of them has one
/// definition, whichever read is written first.
#[dialog_common::test]
fn it_says_the_type_of_a_write_whichever_read_is_first() {
    let claims =
        "(concept :c/n8 :the xyz.c/n8 :as natural8) (concept :c/i8 :the xyz.c/i8 :as integer8)";
    let canonical = |body: &str| {
        let analyzer = Analyzer::new().expect("an analyzer");
        let checked = check(&analyzer, &format!("{claims} {body}"));
        let rule = checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        });
        let rule = rule.unwrap_or_else(|| panic!("{body}: {:?}", checked.diagnostics()));
        let definition = Definition::try_from(&rule).expect("a definition");
        definition.canonical().expect("a value")
    };
    for write in ["n8", "i8"] {
        assert_eq!(
            canonical(&format!(
                "(rule (deduce (?p :c/{write} ?n)) (?p :c/n8 ?n) (?p :c/i8 ?n))"
            )),
            canonical(&format!(
                "(rule (deduce (?p :c/{write} ?n)) (?p :c/i8 ?n) (?p :c/n8 ?n))"
            )),
            "{write}"
        );
    }
}

/// A number tied to a variable stands in the variable's place in the canonical
/// value, so the rule lowered from it is another to the engine. Its definition
/// is the same one: a number is said to be of a type only where the variable
/// was, in a read and in a write. A number that lowering ties to a variable is
/// in its place again too.
#[dialog_common::test]
fn it_keeps_the_definition_of_a_rule_that_ties_a_number() {
    let claims = "(concept :c/any :the xyz.c/any :as any) (concept :c/i :the xyz.c/i :as integer)
         (concept :c/f :the xyz.c/f :as float) (concept :c/out :the xyz.c/out :as any)
         (concept :c/outi :the xyz.c/outi :as integer)";
    for (head, body) in [
        ("(?p :c/out ?n)", "(?p :c/any ?n) (?n = 1.5)"),
        ("(?p :c/out ?n)", "(?p :c/any ?n) (?n = 1)"),
        ("(?p :c/out ?n)", "(?p :c/any ?n) (?n = -1)"),
        ("(?p :c/out ?n)", "(?p :c/i ?n) (?n = 1)"),
        ("(?p :c/out ?n)", "(?p :c/f ?n) (?n = 1)"),
        ("(?p :c/outi ?n)", "(?p :c/i ?n) (?n = 1)"),
        ("(?p :c/out ?n)", "(?p :c/any ?m) (?n = ?m) (?m = 1)"),
        (
            "(?p :c/out ?n)",
            "(?p :c/any ?n) (unless (?p :c/i ?n)) (?n = 1)",
        ),
        // Two floats to its author, a natural and a float in its definition.
        (
            "(?p :c/out ?n)",
            "(?p :c/f ?n) ({:source ?n :fallback 1.5} coalesce 4.0)",
        ),
        (
            "(?p :c/out ?n)",
            "(?p :c/f ?n) ({:source ?n :fallback 4.0} coalesce 1.0e30)",
        ),
    ] {
        let analyzer = Analyzer::new().expect("an analyzer");
        let checked = check(
            &analyzer,
            &format!("{claims} (deduce {{:when #{{{body}}} :assert #{{{head}}}}})"),
        );
        let rule = checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        });
        let rule = rule.unwrap_or_else(|| panic!("{body}: {:?}", checked.diagnostics()));
        let value = |rule: &DeductiveRule| {
            let written = Definition::try_from(rule).expect("a definition");
            written.canonical().expect("a value")
        };
        let first = value(&rule);
        let canonical = Definition::read(&first).expect("a definition");
        let Ok(Lowered::Deduce(lowered)) = canonical.lower() else {
            panic!("{body}: {canonical:?}");
        };
        assert_eq!(value(&lowered), first, "{body}");
    }
}

/// The rule the notation compiles, taken as its definition and lowered, is
/// that rule, so what a rule is stored as and lowered to does not grow each
/// time it is read back.
#[dialog_common::test]
fn it_lowers_the_definition_of_a_rule_to_the_rule() {
    let claims = "(concept :c/t :the xyz.c/t :as text) (concept :c/n :the xyz.c/n :as natural)
         (concept :c/e :the xyz.c/e :as entity) (concept :c/many :the xyz.c/many :as natural)
         (concept :c/r :the xyz.c/r :as {:k natural :m (option text)}) (concept :c/out :the xyz.c/out :as any)
         (concept :c/outs :the xyz.c/outs :as any)
         (concept :c/case :the xyz.c/case :as #[:low :mid]) (concept :c/outr :the xyz.c/outr :as {:k natural :m text})
         (concept :c/n8 :the xyz.c/n8 :as natural8) (concept :c/i8 :the xyz.c/i8 :as integer8)
         (concept :c/out8 :the xyz.c/out8 :as integer8) (concept :c/outn :the xyz.c/outn :as natural)";
    let mut moved = Vec::new();
    for body in [
        "(rule (deduce (?p :c/r {:k ?n :m (option ?t)})) (?p :c/n ?n) (?p :c/t (option ?t)))",
        "(rule (deduce (?p :c/out ?n)) (?p :c/n ?n))",
        "(rule (deduce (?p :c/out ?n :in :session)) (?p :c/n ?n))",
        "(rule (deduce (?p :c/out ?n :in ?l)) (?p :c/n ?n :in ?l))",
        "(rule (deduce (?p :c/outn (max ?n) :in :session)) (?p :c/n* ?n))",
        "(rule (deduce (?p :c/outn (count ?n) :in ?l)) (?p :c/n _ :in ?l) (?p :c/n* ?n :in ?l))",
        "(rule (deduce (?p :c/out ?t)) (?p :c/n 3) (?p :c/t ?t))",
        "(rule (deduce (?p :c/out 1)) (?p :c/t _))",
        "(rule (deduce (?p :c/out -4)) (?p :c/t _))",
        "(rule (deduce (?p :c/outs* 1.5)) (?p :c/out _))",
        "(rule (deduce (?p :c/out {:n ?n :t (option ?t)})) (?p :c/n ?n) (?p :c/t (option ?t)))",
        "(rule (deduce (?p :c/out {:n ?n :in {:t (option ?t)}})) (?p :c/n ?n) (?p :c/t (option ?t)))",
        "(rule (deduce (?p :c/out ?n)) (?p :c/n ?n) (unless (?p :c/t _)))",
        "(rule (deduce (?p :c/out ?n)) (?p :c/n ?n) (unless (?p :c/t \"a\")))",
        "(rule (deduce (?p :c/out ?k)) (?p :c/r {:k ?k}))",
        "(rule (deduce (?p :c/out ?k)) (?p :c/r {:k ?k :m (option ?m)}))",
        "(rule (deduce (?p :c/out ?n)) (?p :c/n ?n) (?n > 2) (unless (?n = 5)))",
        "(rule (deduce (?p :c/out ?s)) (?p :c/n ?n) ({:of ?n :with 1} math-sum ?s))",
        "(rule (deduce (?p :c/out ?l)) (?p :c/t ?t) (?t text-length ?l))",
        "(rule (deduce (?q :c/outs* ?n)) (?p :c/n ?n) (?p :c/e ?q))",
        "(rule (deduce (?p :c/out ?s)) (?p :c/n ?n) ({:of ?n :with 1} math-sum ?m) ({:of ?m :times 2} math-product ?s))",
        "(rule (deduce (?p :c/out ?s)) (?p :c/n ?s) ({:of 1 :with 2} math-sum ?s))",
        "(rule (deduce (?p :c/outs* ?n)) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/out8 ?n)) (?p :c/n8 ?n) (?p :c/i8 ?n))",
        "(rule (deduce (?p :c/out8 ?n)) (?p :c/i8 ?n) (?p :c/n8 ?n))",
        "(rule (deduce (?p :c/out (count ?n))) (?p :c/many* _) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/out (max ?n))) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/out (min ?n))) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/out (max ?t :by ?n))) (?p :c/many* ?n) (?p :c/t* ?t))",
        "(rule (deduce (?p :c/out8 (max ?n))) (?p :c/i8* ?n))",
        "(rule (deduce (?p :c/outn (max ?n))) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/case (max ?t :by ?n))) (?p :c/many* ?n) (?p :c/out* ?t))",
        "(rule (deduce (?p :c/outr (max ?r))) (?p :c/outs* ?r))",
        "(rule (deduce (?p :c/outn (count ?n))) (?p :c/many* _) (?p :c/many* ?n))",
        "(rule (deduce (?p :c/out [?n ?t])) (?p :c/n ?n) (?p :c/t ?t))",
        "(rule (deduce (?p :c/out ?s)) (?p :c/n ?n) ({:of ?n :by 2} math-quotient ?s))",
    ] {
        let analyzer = Analyzer::new().expect("an analyzer");
        let checked = check(&analyzer, &format!("{claims} {body}"));
        let Some(rule) = checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        }) else {
            moved.push(format!("{body}\n  {:?}", checked.diagnostics()));
            continue;
        };
        // One that gathers is what it is stored as: the engine runs it in steps.
        let defined = |rule: &DeductiveRule| match rule.steps() {
            [] => Definition::try_from(rule).expect("a definition"),
            _ => {
                let named = rule.named_definition().expect("a definition");
                named.definition().clone()
            }
        };
        let value = defined(&rule).canonical().expect("a value");
        let canonical = Definition::read(&value).expect("a definition");
        match canonical.lower() {
            Ok(Lowered::Deduce(lowered)) => {
                let again = defined(&lowered);
                let same = again.canonical().expect("a value") == value;
                if lowered.this() != rule.this() || !same {
                    moved.push(format!("{body}\n  {canonical:?}"));
                }
            }
            other => moved.push(format!("{body}\n  {other:?}")),
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}
