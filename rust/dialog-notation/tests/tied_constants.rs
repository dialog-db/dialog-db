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
                            "(effect (?t :c/go ?g) :name :app/e (?t :c/v ?v) {tie}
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
                    format!("(effect {head} :name :app/e {tie} (assert (?t :out/head* true)))"),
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
