//! A constant written into a read says what the read elects among: the
//! values of its type, and for a number the numbers of any type. So a
//! select, a rule, a concept, an effect and an `induce` that hold one read
//! hold of the same values (#1308).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:c/go any) :xyz.c/go)
    (claim (:c/v any) :xyz.c/v)
    (claim (:out/rule* any) :xyz.out/rule)
    (claim (:out/effect* any) :xyz.out/effect)
    (claim (:out/head* any) :xyz.out/head)
    (claim (:out/induce* any) :xyz.out/induce)";

/// A value, and the kind its type is elected in.
const VALUES: [(&str, &str); 10] = [
    (":a", "entity"),
    (":b", "entity"),
    ("\"a\"", "text"),
    ("\"x\"", "text"),
    ("true", "boolean"),
    ("1", "number"),
    ("1.0", "number"),
    ("2", "number"),
    ("1.5", "number"),
    ("-1", "number"),
];

/// Whether two values are one: a number is, however it is spelled.
fn same(one: &str, other: &str) -> bool {
    one.trim_end_matches(".0") == other.trim_end_matches(".0")
}

/// Of a field of one value written twice, a read of the first value holds
/// where the second is of another kind, and a read of the second always, in
/// every form.
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_written_constants_kind_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in VALUES {
        for (second, other) in VALUES {
            if first == second {
                continue;
            }
            for (constant, kind) in VALUES {
                let expected = same(constant, second)
                    || (same(constant, first) && kind == one && one != other);
                let read = format!("(?t :c/v {constant})");
                let mut notebook = Notebook::open().await?;
                for line in [
                    CLAIMS.to_string(),
                    format!("(assert (t:1 :c/v {first}))"),
                    format!("(assert (t:1 :c/v {second}))"),
                    format!("(deduce (?t :out/rule* true) {read})"),
                    format!("(concept (?t :k/v {{:g ?g}}) (?t :c/go ?g) {read})"),
                    format!("(effect {read} :name :app/h (assert (?t :out/head* true)))"),
                    format!(
                        "(effect (?t :c/go ?g) :name :app/e {read} (assert (?t :out/effect* true)))"
                    ),
                    format!(
                        "(induce {{:when #{{(?t :c/go ?g) {read}}} :assert #{{(?t :out/induce* true)}}}})"
                    ),
                    "(assert (t:1 :c/go 1))".to_string(),
                ] {
                    notebook.submit(&line).await?;
                }
                for (form, select) in [
                    ("select", format!("(select {read})")),
                    ("rule", "(select (?t :out/rule* ?v))".to_string()),
                    ("concept", "(select (?t :k/v {:g ?g}))".to_string()),
                    ("effect", "(select (?t :out/effect* ?v))".to_string()),
                    ("head", "(select (?t :out/head* ?v))".to_string()),
                    ("induce", "(select (?t :out/induce* ?v))".to_string()),
                ] {
                    let holds = !notebook.submit(&select).await?.0.is_empty();
                    if holds != expected {
                        wrong.push(format!("{form}: {first} then {second}, {read}: {holds}"));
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

/// The same of a field that two rules conclude a value of each: a read of
/// either holds in every form where they are of two kinds.
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_written_constants_kind_a_rule_concludes() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in VALUES {
        for (second, other) in VALUES {
            if one == other {
                continue;
            }
            let read = format!("(?t :d/v {first})");
            let mut notebook = Notebook::open().await?;
            for line in [
                CLAIMS.to_string(),
                "(claim (:one/v any) :xyz.one/v) (claim (:two/v any) :xyz.two/v)
                 (claim (:d/v any) :xyz.d/v)"
                    .to_string(),
                "(deduce (?t :d/v ?v) (?t :one/v ?v))".to_string(),
                "(deduce (?t :d/v ?v) (?t :two/v ?v))".to_string(),
                format!("(assert (t:1 :one/v {first}))"),
                format!("(assert (t:1 :two/v {second}))"),
                format!("(deduce (?t :out/rule* true) {read})"),
                format!("(concept (?t :k/v {{:g ?g}}) (?t :c/go ?g) {read})"),
                format!(
                    "(effect (?t :c/go ?g) :name :app/e {read} (assert (?t :out/effect* true)))"
                ),
                format!(
                    "(induce {{:when #{{(?t :c/go ?g) {read}}} :assert #{{(?t :out/induce* true)}}}})"
                ),
                "(assert (t:1 :c/go 1))".to_string(),
            ] {
                notebook.submit(&line).await?;
            }
            for (form, select) in [
                ("select", format!("(select {read})")),
                ("rule", "(select (?t :out/rule* ?v))".to_string()),
                ("concept", "(select (?t :k/v {:g ?g}))".to_string()),
                ("effect", "(select (?t :out/effect* ?v))".to_string()),
                ("induce", "(select (?t :out/induce* ?v))".to_string()),
            ] {
                if notebook.submit(&select).await?.0.is_empty() {
                    wrong.push(format!("{form}: {first} and {second}, {read}: false"));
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
