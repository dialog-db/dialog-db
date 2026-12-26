//! A name with no slash is short for the same name under `dialog/` (#1871):
//! an author writes `math-sum` or `dialog/math-sum`, a stored definition
//! holds `dialog/math-sum`, and `math/sum` is no name of Dialog's.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_notation::{Analyzer, Checked, Error, Step, check};
use dialog_query::definition::{BuildError, Definition, Member, Premise, Unsayable};

/// Every formula an author can write a rule with: its name, as it was written
/// before, its input, the type of what is read and of what it gives.
const FORMULAS: [(&str, &str, &str, &str, &str); 23] = [
    (
        "math-sum",
        "math/sum",
        "{:of ?a :with ?b}",
        "integer",
        "integer",
    ),
    (
        "math-difference",
        "math/difference",
        "{:of ?a :subtract ?b}",
        "float",
        "float",
    ),
    (
        "math-product",
        "math/product",
        "{:of ?a :times ?b}",
        "integer",
        "integer",
    ),
    (
        "math-quotient",
        "math/quotient",
        "{:of ?a :by ?b}",
        "float",
        "float",
    ),
    (
        "math-modulo",
        "math/modulo",
        "{:of ?a :by ?b}",
        "integer",
        "integer",
    ),
    ("math-floor", "math/floor", "?a", "float", "integer"),
    ("math-round", "math/round", "?a", "float", "integer"),
    ("math-truncate", "math/truncate", "?a", "float", "integer"),
    (
        "text-concatenate",
        "text/concatenate",
        "{:first ?a :second ?b}",
        "text",
        "text",
    ),
    ("text-length", "text/length", "?a", "text", "natural"),
    ("text-upper-case", "text/upper-case", "?a", "text", "text"),
    ("text-lower-case", "text/lower-case", "?a", "text", "text"),
    (
        "text-like",
        "text/like",
        "{:text ?a :pattern ?b}",
        "text",
        "text",
    ),
    ("text-from", "text/from", "?a", "integer", "text"),
    (
        "boolean-and",
        "boolean/and",
        "{:left ?a :right ?b}",
        "boolean",
        "boolean",
    ),
    (
        "boolean-or",
        "boolean/or",
        "{:left ?a :right ?b}",
        "boolean",
        "boolean",
    ),
    ("boolean-not", "boolean/not", "?a", "boolean", "boolean"),
    ("float-parse", "float/parse", "?a", "text", "float"),
    ("layer-memory", "layer/memory", "?a", "text", "entity"),
    (
        "entity-from",
        "entity/from",
        "{:one ?a :other ?b}",
        "text",
        "entity",
    ),
    (
        "position",
        "dialog/positions",
        "{:member ?x :after ?a :before ?b}",
        "text",
        "text",
    ),
    (
        "coalesce",
        "coalesce/coalesce",
        "{:source ?a :fallback ?b}",
        "text",
        "text",
    ),
    ("starts-with", "starts/with", "?a", "text", "text"),
];

fn checked(input: &str, name: &str, read: &str, gives: &str) -> Checked {
    let output = match name.ends_with("starts-with") {
        true => "?b",
        false => "?c",
    };
    let written = match output {
        "?b" => "?b",
        _ => "?c",
    };
    let analyzer = Analyzer::new().expect("an analyzer");
    check(
        &analyzer,
        &format!(
            "(claim (:t/a {read}) :xyz.t/a)
             (claim (:t/b {read}) :xyz.t/b)
             (claim (:t/c {gives}) :xyz.t/c)
             (deduce {{:when   #{{(?x :t/a ?a) (?x :t/b ?b) ({input} {name} {output})}}
                       :assert #{{(?x :t/c {written})}}}})"
        ),
    )
}

fn rule(checked: &Checked) -> Definition {
    built(checked).expect("a definition")
}

fn built(checked: &Checked) -> Result<Definition, BuildError> {
    let said: Vec<_> = checked.diagnostics().iter().map(|it| &it.message).collect();
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule),
        _ => None,
    });
    let Some(rule) = rule else {
        panic!("a rule: {said:?}");
    };
    Definition::try_from(&**rule)
}

fn refused(checked: &Checked) -> Error {
    checked
        .diagnostics()
        .iter()
        .find_map(|said| said.refusal.clone())
        .expect("a refusal")
}

/// Each formula written short and in full is one rule, whose definition has
/// the full name and reads back.
#[dialog_common::test]
fn it_stores_each_formula_by_its_full_name() {
    for (name, _, input, read, gives) in FORMULAS {
        if name == "math-difference" {
            // The engine types what it gives as any number, and a definition
            // has no word for that type yet, whatever the formula is called.
            let refused = built(&checked(input, name, read, gives));
            let is_type = matches!(
                &refused,
                Err(BuildError::Premise {
                    why: Unsayable::Type(_),
                    ..
                })
            );
            assert!(is_type, "{refused:?}");
            continue;
        }
        let short = rule(&checked(input, name, read, gives));
        let full = format!("dialog/{name}");
        let named = rule(&checked(input, &full, read, gives));
        let value = short.canonical().expect("a canonical value");
        assert_eq!(
            value,
            named.canonical().expect("a canonical value"),
            "{name}"
        );
        let back = Definition::read(&value).expect("a definition");
        let Definition::Deduce(back) = back else {
            panic!("{name}: a deduce");
        };
        let is_stored = back.when.iter().any(|member| match member {
            Member::Holds(Premise::Formula(formula)) => formula.name == full,
            Member::Holds(Premise::Constraint(_)) => name == "starts-with",
            _ => false,
        });
        assert!(is_stored, "{name}: {back:?}");
    }
}

/// The spelling of a release before this one is a name of the author's own,
/// so it is no formula, and the refusal says what to write.
#[dialog_common::test]
fn it_refuses_the_spelling_of_before_and_says_the_new_one() {
    for (name, before, input, read, gives) in FORMULAS {
        let error = refused(&checked(input, before, read, gives));
        let Error::UnknownFormula(_, named, instead) = &error else {
            panic!("{before}: {error:?}");
        };
        assert_eq!(named, before.trim_start_matches("dialog/"));
        // The last three were never written another way.
        if !matches!(name, "position" | "coalesce" | "starts-with") {
            assert!(instead.contains(&format!("`{name}`, short for")), "{error}");
        }
    }
}

#[dialog_common::test]
fn it_refuses_a_formula_there_is_none_of() {
    for name in ["math-add", "dialog/math-add", "app/slug"] {
        let error = refused(&checked("?a", name, "integer", "integer"));
        let short = name.trim_start_matches("dialog/");
        assert!(
            matches!(&error, Error::UnknownFormula(_, named, instead)
                if named == short && instead.contains("`math-sum`")),
            "{name}: {error:?}"
        );
    }
}

/// A pick is named the same way, in the primitive form of a rule.
#[dialog_common::test]
fn it_names_a_pick_as_a_formula() {
    let analyzer = Analyzer::new().expect("an analyzer");
    let picked = |pick: &str, is: &str| {
        check(
            &analyzer,
            &format!(
                "(deduce {{:when   #{{(_ {pick} {{:the :xyz.t/a :of ?x :is ?a}}) (?a {is} 1)}}
                           :assert #{{(_ {pick} {{:the :xyz.t/c :of ?x :is ?a}})}}}})"
            ),
        )
    };
    for pick in ["claim-one", "claim-many"] {
        let short = rule(&picked(pick, "=")).canonical().expect("a value");
        let full = rule(&picked(&format!("dialog/{pick}"), "dialog/="));
        assert_eq!(short, full.canonical().expect("a value"), "{pick}");
    }
    let error = refused(&picked("claim/one", "="));
    assert!(
        matches!(&error, Error::UnknownFormula(_, named, instead)
            if named == "claim/one" && instead.contains("`claim-one`")),
        "{error:?}"
    );
}
