//! A constant written into a read says what the read elects among: the
//! values of its type, and for a number the numbers of any type. So a
//! select, a rule, a concept, an effect and an `induce` that hold one read
//! hold of the same values (#1308).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::{Live, Standing};
use dialog_repository::Download;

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
                    format!(
                        "(claim (:k/v {{:g any}}) :xyz.k/v)
                             (concept (?t :k/v {{:g ?g}}) (?t :c/go ?g) {read})"
                    ),
                    format!("(effect {read} @name :app/h (assert (?t :out/head* true)))"),
                    format!(
                        "(effect (?t :c/go ?g) @name :app/e {read} (assert (?t :out/effect* true)))"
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

/// A value of each kind, and the variable that reads that kind alone.
const KINDS: [(&str, &str); 4] = [
    (":a", "(entity ?v)"),
    ("\"x\"", "(text ?v)"),
    ("true", "(boolean ?v)"),
    ("1", "(integer ?v)"),
];

/// Each select of `kept` and what it last answered, against the same select
/// asked anew. Every one that is empty or differs, said with `when`.
async fn missed(
    notebook: &mut Notebook,
    kept: &mut [(String, Standing, usize)],
    found: bool,
    when: &str,
    wrong: &mut Vec<String>,
) -> Result<()> {
    for (select, standing, rows) in kept {
        if let Some(answers) = standing.poll(&notebook.operator).await? {
            *rows = answers.len();
        }
        let anew = notebook.submit(select).await?.0.len();
        if *rows != anew || (found && anew != 1) {
            wrong.push(format!("{when}: {select} anew {anew}, live {rows}"));
        }
    }
    Ok(())
}

/// Two values of two kinds in a field of one value that rules conclude into,
/// one at least of them concluded and each the newest once: a read of either,
/// by a constant or by its type, holds in every form, and the same live and
/// after a pull. Two that are both stored beside such a rule are #1530.
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_kind_where_a_rule_concludes() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in KINDS {
        for (second, other) in KINDS {
            if first == second {
                continue;
            }
            for (from, to) in [("k/e", "k/x"), ("k/x", "k/e"), ("k/x", "k/y")] {
                let mut text = String::from(
                    "(claim (:c/go any) :xyz.c/go) (claim (:out/v* any) :xyz.out/v)
                     (claim (:k/e any) :xyz.k/e) (claim (:k/x any) :xyz.k/x)
                     (claim (:k/y any) :xyz.k/y)
                     (deduce (?x :k/e ?v) (?x :k/x ?v))
                     (deduce (?x :k/e ?v) (?x :k/y ?v))",
                );
                let mut selects = Vec::new();
                for (at, term) in [first, second, one, other].into_iter().enumerate() {
                    let read = format!("(?t :k/e {term})");
                    for form in ["rule", "effect", "induce"] {
                        text += &format!("(claim (:out/{form}{at}* any) :xyz.out/{form}{at})");
                        selects.push(format!("(select (?t :out/{form}{at}* ?v))"));
                    }
                    text += &format!(
                        "(deduce (?t :out/rule{at}* true) {read})
                         (claim (:k/v{at} {{:t entity}}) :xyz.k/v{at})
                         (concept (?t :k/v{at} {{:t ?t}}) {read})
                         (effect (?t :c/go ?g) @name :app/e{at} {read}
                           (assert (?t :out/effect{at}* true)))
                         (induce {{:when #{{(?t :c/go ?g) {read}}}
                                   :assert #{{(?t :out/induce{at}* true)}}}})"
                    );
                    selects.push(format!("(select {read})"));
                    selects.push(format!("(select (?t :k/v{at} {{:t ?u}}))"));
                }
                let (mut here, mut there) = Notebook::open_two().await?;
                here.submit(&text).await?;
                there
                    .branch
                    .pull(Download::MinimalRanges)
                    .from(&here.branch)
                    .perform(&there.operator)
                    .await?;
                there.submit(&text).await?;
                let mut kept = [Vec::new(), Vec::new()];
                for (notebook, kept) in [&mut here, &mut there].into_iter().zip(&mut kept) {
                    for select in &selects {
                        let query = notebook.select(select)?;
                        let standing = Live::new(notebook.branch.clone()).standing(&query)?;
                        kept.push((select.clone(), standing, 0));
                    }
                }
                let writes = [
                    format!("(assert (t:1 :{from} {first}))"),
                    format!("(assert (t:1 :{to} {second}))"),
                    "(assert (t:1 :c/go 1))".to_string(),
                ];
                for (at, write) in writes.iter().enumerate() {
                    here.submit(write).await?;
                    there
                        .branch
                        .pull(Download::MinimalRanges)
                        .from(&here.branch)
                        .perform(&there.operator)
                        .await?;
                    there.branch.refresh(&there.operator).await?;
                    let when = format!("{first} in {from}, {second} in {to}, write {at}");
                    let found = at == 2;
                    missed(&mut here, &mut kept[0], found, &when, &mut wrong).await?;
                    let when = format!("{when}, pulled");
                    missed(&mut there, &mut kept[1], found, &when, &mut wrong).await?;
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
