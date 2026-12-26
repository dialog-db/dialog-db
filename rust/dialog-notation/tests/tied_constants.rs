//! A constant tied to a variable by `=` says what the variable's reads
//! elect among: the values of its type, and for a number the numbers of
//! any type (#1308, #1436). So a rule, a concept, a select, an effect and
//! an `induce` with one body hold of the same values, and hold where the
//! constant is written into the read.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:c/go any) :xyz.c/go)
    (claim (:c/v any) :xyz.c/v)
    (claim (:c/w any) :xyz.c/w)
    (claim (:c/r* {:m any}) :xyz.c/r)
    (claim (:out/rule* any) :xyz.out/rule)
    (claim (:out/effect* any) :xyz.out/effect)
    (claim (:out/head* any) :xyz.out/head)
    (claim (:out/induce* any) :xyz.out/induce)";

/// A value, and the kind its type is elected in.
const VALUES: [(&str, &str); 8] = [
    (":a", "entity"),
    (":b", "entity"),
    ("\"a\"", "text"),
    ("true", "boolean"),
    ("1", "number"),
    ("2", "number"),
    ("3.5", "number"),
    ("-1", "number"),
];

/// Whether anything is answered to `text`.
async fn holds(notebook: &mut Notebook, text: &str) -> Result<bool> {
    Ok(!notebook.submit(text).await?.0.is_empty())
}

/// Of a field of one value written twice, a tie to the first value holds
/// where the second is of another kind, and a tie to the second always,
/// in every form and spelling.
#[dialog_common::test]
async fn it_elects_among_the_values_of_the_constants_kind_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in VALUES {
        for (second, other) in VALUES {
            if first == second {
                continue;
            }
            for (constant, expected) in [(first, one != other), (second, true)] {
                for tie in [
                    format!("(?v = {constant})"),
                    format!("({constant} = ?v)"),
                    format!("(?v = ?w) (?w = {constant})"),
                ] {
                    let mut notebook = Notebook::open().await?;
                    notebook.submit(CLAIMS).await?;
                    notebook
                        .submit(&format!("(assert (t:1 :c/v {first}))"))
                        .await?;
                    notebook
                        .submit(&format!("(assert (t:1 :c/v {second}))"))
                        .await?;
                    for line in [
                        format!("(deduce (?t :out/rule* ?v) (?t :c/v ?v) {tie})"),
                        format!("(concept (?t :k/v {{:v ?v}}) (?t :c/v ?v) {tie})"),
                        format!(
                            "(effect (?t :c/go ?g) @name :app/e (?t :c/v ?v) {tie}
                               (assert (?t :out/effect* ?v)))"
                        ),
                        format!(
                            "(induce {{:when #{{(?t :c/go ?g) (?t :c/v ?v) {tie}}}
                                       :assert #{{(?t :out/induce* ?v)}}}})"
                        ),
                        "(assert (t:1 :c/go 1))".to_string(),
                    ] {
                        notebook.submit(&line).await?;
                    }
                    for (form, select) in [
                        ("rule", "(select (?t :out/rule* ?v))".to_string()),
                        ("concept", "(select (?t :k/v {:v ?v}))".to_string()),
                        ("select", format!("(select (?t :c/v ?v) {tie})")),
                        ("effect", "(select (?t :out/effect* ?v))".to_string()),
                        ("induce", "(select (?t :out/induce* ?v))".to_string()),
                    ] {
                        if holds(&mut notebook, &select).await? != expected {
                            wrong.push(format!("{form}: {first} then {second}, {tie}"));
                        }
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// An effect whose head is the read tied to a constant fires where the
/// constant is the value its kind elects, whatever else stands beside it,
/// as the effect with the constant written into its head does.
#[dialog_common::test]
async fn it_fires_an_effect_on_the_value_its_kind_elects() -> Result<()> {
    let mut wrong = Vec::new();
    for (beside, _) in VALUES {
        for (constant, _) in VALUES {
            if beside == constant {
                continue;
            }
            let mut fired = Vec::new();
            for (head, tie) in [
                ("(?t :c/v ?v)".to_string(), format!("(?v = {constant})")),
                (format!("(?t :c/v {constant})"), String::new()),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                for line in [
                    format!("(effect {head} @name :app/e {tie} (assert (?t :out/head* true)))"),
                    format!("(assert (t:1 :c/v {constant})) (assert (t:1 :c/v {beside}))"),
                ] {
                    notebook.submit(&line).await?;
                }
                fired.push(holds(&mut notebook, "(select (?t :out/head* ?v))").await?);
            }
            if fired[0] != fired[1] {
                wrong.push(format!("{constant} beside {beside}: {fired:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A rule, a concept, an effect and an `induce` of `body`, each of the
/// entities `:c/go` names.
fn rules(body: &str) -> [String; 4] {
    [
        format!("(deduce (?t :out/rule* true) (?t :c/go ?g) {body})"),
        format!("(concept (?t :k/v {{:g ?g}}) (?t :c/go ?g) {body})"),
        format!("(effect (?t :c/go ?g) @name :app/e {body} (assert (?t :out/effect* true)))"),
        format!("(induce {{:when #{{(?t :c/go ?g) {body}}} :assert #{{(?t :out/induce* true)}}}})"),
    ]
}

/// What asks where `body` holds as a rule, a concept, a select, an effect and
/// an `induce` say, in that order.
fn selects(body: &str) -> [String; 5] {
    [
        "(select (?t :out/rule* ?v))".to_string(),
        "(select (?t :k/v {:g ?g}))".to_string(),
        format!("(select (?t :c/go ?g) {body})"),
        "(select (?t :out/effect* ?v))".to_string(),
        "(select (?t :out/induce* ?v))".to_string(),
    ]
}

/// Whether a body holds of `t:1` in each form [`selects`] asks. `facts` are
/// submitted one by one.
async fn forms(facts: &[String], body: &str) -> Result<[bool; 5]> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for line in rules(body) {
        notebook.submit(&line).await?;
    }
    for fact in facts {
        notebook.submit(fact).await?;
    }
    notebook.submit("(assert (t:1 :c/go 1))").await?;
    let mut held = [false; 5];
    for (form, select) in held.iter_mut().zip(selects(body)) {
        *form = holds(&mut notebook, &select).await?;
    }
    Ok(held)
}

/// A constant tied to a variable is its value within `unless` too, whatever
/// type is written outside: `(?t :c/w ?v) (?v = :a) (unless (?t :c/v ?v))`
/// holds in every form where the body with `:a` written in both reads does.
#[dialog_common::test]
async fn it_reads_a_tied_constant_within_unless_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (constant, kind) in [
        (":a", "entity"),
        ("\"a\"", "text"),
        ("true", "boolean"),
        ("1", "number"),
    ] {
        for (second, other) in [(":b", "entity"), ("\"x\"", "text"), ("2", "number")] {
            let facts = [
                format!("(assert (t:1 :c/w {constant}))"),
                format!("(assert (t:1 :c/v {constant}))"),
                format!("(assert (t:1 :c/v {second}))"),
            ];
            // Another value of the constant's kind is elected over it.
            let expected = kind == other;
            let mut bodies = vec![
                format!("(?t :c/w {constant}) (unless (?t :c/v {constant}))"),
                format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/v ?v))"),
                format!("(unless (?t :c/v ?v)) ({constant} = ?v) (?t :c/w ?v)"),
                format!("(?t :c/w ?v) (?v = ?u) (?u = {constant}) (unless (?t :c/v ?u))"),
            ];
            if kind != "number" {
                bodies.push(format!(
                    "(?t :c/w ({kind} ?v)) (?v = {constant}) (unless (?t :c/v ?v))"
                ));
            }
            for body in bodies {
                let held = forms(&facts, &body).await?;
                if held != [expected; 5] {
                    wrong.push(format!("{body}, then {second}: {held:?}"));
                }
                // With the other value stored after it in both relations,
                // either both reads find the constant or neither does.
                let mut both = facts.to_vec();
                both.push(format!("(assert (t:1 :c/w {second}))"));
                let held = forms(&both, &body).await?;
                if held != [false; 5] {
                    wrong.push(format!("{body}, then {second} in both: {held:?}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Enough rows that a negation reads its relation once and joins them, where
/// it looks a few up one by one.
const MANY: usize = 20;

/// The answer does not turn on how many rows ask: each of many entities is
/// left out as one alone is, in every form and spelling.
#[dialog_common::test]
async fn it_reads_a_tied_constant_within_unless_of_many_rows() -> Result<()> {
    let mut wrong = Vec::new();
    for (constant, kind, second) in [
        (":a", "entity", "\"x\""),
        ("\"a\"", "text", ":b"),
        ("true", "boolean", "2"),
        ("1", "number", "\"x\""),
    ] {
        let mut bodies = vec![
            format!("(?t :c/w {constant}) (unless (?t :c/v {constant}))"),
            format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/v ?v))"),
        ];
        if kind != "number" {
            bodies.push(format!(
                "(?t :c/w ({kind} ?v)) (?v = {constant}) (unless (?t :c/v ?v))"
            ));
        }
        for body in bodies {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            for line in rules(&body) {
                notebook.submit(&line).await?;
            }
            // The first half holds the constant under `unless` too.
            for (relation, value, held) in [
                (":c/w", constant, MANY * 2),
                (":c/v", constant, MANY),
                (":c/v", second, MANY),
                (":c/go", "1", MANY * 2),
            ] {
                let facts: Vec<String> = (0..held)
                    .map(|at| format!("(assert (t:{at} {relation} {value}))"))
                    .collect();
                notebook.submit(&facts.join(" ")).await?;
            }
            let mut held = Vec::new();
            for select in selects(&body) {
                held.push(notebook.submit(&select).await?.0.len());
            }
            if held != [MANY; 5] {
                wrong.push(format!("{body}, then {second}: {held:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// With nothing stored after it, a tied value the read under `unless` finds
/// leaves the row out: a fact and its opposite never hold together.
#[dialog_common::test]
async fn it_never_holds_with_its_opposite() -> Result<()> {
    for constant in [":a", "\"a\"", "true", "1", "3.5"] {
        for second in [":b", "\"x\"", "2"] {
            let facts = [
                format!("(assert (t:1 :c/v {constant}))"),
                format!("(assert (t:1 :c/v {second}))"),
            ];
            let body = format!("(?t :c/v ?v) (?v = {constant}) (unless (?t :c/v ?v))");
            assert_eq!(forms(&facts, &body).await?, [false; 5], "{body}, {second}");
        }
    }
    Ok(())
}

/// A read of the session's layer, and of every layer, elects by the tied
/// constant's kind in every form that may ask them.
#[dialog_common::test]
async fn it_elects_by_a_tied_constant_in_a_layer() -> Result<()> {
    for layer in [":session", "_"] {
        for (constant, second) in [(":a", "\"x\""), ("\"a\"", ":b"), ("1", "\"x\"")] {
            let facts = [
                format!("(assert (t:1 :c/v {constant} :in :session))"),
                format!("(assert (t:1 :c/v {second} :in :session))"),
            ];
            let written = forms(&facts, &format!("(?t :c/v {constant} :in {layer})")).await?;
            let tied = forms(
                &facts,
                &format!("(?t :c/v ?v :in {layer}) (?v = {constant})"),
            )
            .await?;
            assert_eq!(written, [true; 5], "{constant} in {layer}");
            assert_eq!(tied, written, "{constant} then {second} in {layer}");
        }
    }
    Ok(())
}

/// A number tied beside a read of another number type is compared by its
/// value within `unless`, and through no type's lens. `1.5` is no integer, so
/// a read of an integer under `unless` never matches it, and is refused.
#[dialog_common::test]
async fn it_reads_a_tied_number_through_no_lens_within_unless() -> Result<()> {
    for (stored, constant, expected) in [("1", "1", false), ("1", "2", true), ("2", "1", true)] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit("(claim (:c/i integer) :xyz.c/i)").await?;
        notebook
            .submit(&format!(
                "(assert (t:1 :c/i {stored})) (assert (t:1 :c/w {constant}))"
            ))
            .await?;
        let body = format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/i ?v))");
        notebook
            .submit(&format!("(deduce (?t :out/rule* true) {body})"))
            .await?;
        for text in [
            "(select (?t :out/rule* ?v))".to_string(),
            format!("(select {body})"),
        ] {
            assert_eq!(
                holds(&mut notebook, &text).await?,
                expected,
                "{text}, {stored}"
            );
        }
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(claim (:c/i integer) :xyz.c/i) (assert (t:1 :c/i 1)) (assert (t:1 :c/w 1.5))")
        .await?;
    let body = "(?t :c/w ?v) (?v = 1.5) (unless (?t :c/i ?v))";
    let refused = notebook.submit(&format!("(select {body})")).await;
    assert!(
        matches!(
            refused.as_ref().map_err(|error| error.downcast_ref()),
            Err(Some(dialog_notation::Error::Refused(why)))
                if why.contains("`1.5` is no integer")
        ),
        "{refused:?}"
    );
    Ok(())
}
