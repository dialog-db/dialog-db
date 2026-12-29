//! A constant written into a read says what the read elects among: the
//! values of its type, and for a number the numbers of any type. So a
//! select, a rule, a concept, an effect and an `induce` that hold one read
//! hold of the same values (#1308).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::{Live, Standing};
use dialog_repository::Download;
use std::iter;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/go :the xyz.c/go :as any)
    (concept :c/v :the xyz.c/v :as any)
    (concept :out/rule :the xyz.out/rule :as any)
    (concept :out/effect :the xyz.out/effect :as any)
    (concept :out/head :the xyz.out/head :as any)
    (concept :out/induce :the xyz.out/induce :as any)";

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
                    format!("(rule (deduce (?t :out/rule* true)) {read})"),
                    format!(
                        "(concept :k/v :the xyz.k/v :as {{:g any}})
                             (rule (deduce (?t :k/v {{:g ?g}})) (?t :c/go ?g) {read})"
                    ),
                    format!(
                        "(rule {read} @name :app/h (unless (?t :out/head* true)) (assert (?t :out/head* true)))"
                    ),
                    format!(
                        "(rule (?t :c/go! ?g) @name :app/e {read} (assert (?t :out/effect* true)))"
                    ),
                    format!(
                        "(induce {{:when #{{(?t :c/go ?g) {read} (unless (?t :out/induce* true))}} :assert #{{(?t :out/induce* true)}}}})"
                    ),
                    "(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))".to_string(),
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
/// after a pull. So it is where both are stored beside such a rule (#1530).
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_kind_where_a_rule_concludes() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in KINDS {
        for (second, other) in KINDS {
            if first == second {
                continue;
            }
            for (from, to) in [
                ("k/e", "k/x"),
                ("k/x", "k/e"),
                ("k/x", "k/y"),
                ("k/e", "k/e"),
            ] {
                let mut text = String::from(
                    "(concept :c/go :the xyz.c/go :as any) (concept :out/v :the xyz.out/v :as any)
                     (concept :k/e :the xyz.k/e :as any) (concept :k/x :the xyz.k/x :as any)
                     (concept :k/y :the xyz.k/y :as any)
                     (rule (deduce (?x :k/e ?v)) (?x :k/x ?v))
                     (rule (deduce (?x :k/e ?v)) (?x :k/y ?v))",
                );
                let mut selects = Vec::new();
                for (at, term) in [first, second, one, other].into_iter().enumerate() {
                    let read = format!("(?t :k/e {term})");
                    for form in ["rule", "effect", "induce"] {
                        text +=
                            &format!("(concept :out/{form}{at} :the xyz.out/{form}{at} :as any)");
                        selects.push(format!("(select (?t :out/{form}{at}* ?v))"));
                    }
                    text += &format!(
                        "(rule (deduce (?t :out/rule{at}* true)) {read})
                         (concept :k/v{at} :the xyz.k/v{at} :as {{:t entity}})
                         (rule (deduce (?t :k/v{at} {{:t ?t}})) {read})
                         (rule (?t :c/go! ?g) @name :app/e{at} {read}
                           (assert (?t :out/effect{at}* true)))
                         (induce {{:when #{{(?t :c/go ?g) {read}
                                            (unless (?t :out/induce{at}* true))}}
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
                    "(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))".to_string(),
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

/// Each premise that asks a field of any type for a value or a type.
const READS: [&str; 20] = [
    "(?t :k/e 1)",
    "(?t :k/e -2)",
    "(?t :k/e 1.5)",
    "(?t :k/e \"x\")",
    "(?t :k/e :a)",
    "(?t :k/e (natural _))",
    "(?t :k/e (integer _))",
    "(?t :k/e (float _))",
    "(?t :k/e (text _))",
    "(?t :k/e (entity _))",
    "(?t :k/e ?v) (?v = 1)",
    "(?t :k/e ?v) (?v = \"x\")",
    "(?t :k/e ?v) (?v < 1)",
    "(?t :k/e ?v) (?u :k/w ?v)",
    "(?t :k/e _)",
    "(?t :k/e :none)",
    "(?t :k/e (natural ?v))",
    "(?t :k/e (text ?v))",
    "(?t :k/e ?v) (?v < 5)",
    "(?t :k/e ?v) (?u :k/s ?v)",
];

/// Rules that conclude into the field, on no cycle, and on one through another
/// relation and through the field itself.
const RULES: [&str; 3] = [
    "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v))",
    "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v)) (rule (deduce (?x :k/x ?v)) (?x :k/e ?v))",
    "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v))
     (rule (deduce (?x :k/e ?v)) (?x :k/up ?y) (?y :k/e ?v))",
];

/// A rule that concludes a field of another entity changes no answer about
/// an entity whose values are all stored: each read asked in each form where
/// the rule is, and where it is not (#1530). So it is of rules on a cycle.
#[dialog_common::test]
async fn it_answers_for_stored_values_as_it_does_where_no_rule_concludes() -> Result<()> {
    let values = ["1", "-2", "1.5", "\"x\"", ":a"];
    let mut wrong = Vec::new();
    let mut held = 0;
    for first in values {
        for second in values {
            if first == second {
                continue;
            }
            let mut answers = Vec::new();
            for rule in iter::once("").chain(RULES) {
                let mut text = format!(
                    "(concept :c/go :the xyz.c/go :as any) (concept :k/e :the xyz.k/e :as any)
                     (concept :k/x :the xyz.k/x :as any) (concept :k/w :the xyz.k/w :as any)
                     (concept :k/s :the xyz.k/s :as text) (concept :k/up :the xyz.k/up :as entity) {rule}"
                );
                let mut selects = Vec::new();
                for (at, read) in READS.iter().enumerate() {
                    for form in ["rule", "unless", "effect"] {
                        text +=
                            &format!("(concept :out/{form}{at} :the xyz.out/{form}{at} :as any)");
                        selects.push(format!("(select (?t :out/{form}{at}* ?v))"));
                    }
                    text += &format!(
                        "(rule (deduce (?t :out/rule{at}* true)) {read})
                         (concept :k/v{at} :the xyz.k/v{at} :as {{:t entity}})
                         (rule (deduce (?t :k/v{at} {{:t ?t}})) {read})
                         (rule (?t :c/go! ?g) @name :app/e{at} {read}
                           (assert (?t :out/effect{at}* true)))"
                    );
                    if !read.contains("?v") {
                        text += &format!(
                            "(rule (deduce (?t :out/unless{at}* true)) (?t :c/go ?g) (unless {read}))"
                        );
                    }
                    selects.push(format!("(select {read})"));
                    selects.push(format!("(select (?t :k/v{at} {{:t ?u}}))"));
                }
                let mut notebook = Notebook::open().await?;
                for line in [
                    text.as_str(),
                    "(assert (t:2 :k/x true)) (assert (t:3 :k/w 1)) (assert (t:3 :k/s \"x\"))",
                    &format!("(assert (t:1 :k/e {first}))"),
                    &format!("(assert (t:1 :k/e {second}))"),
                    "(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))",
                ] {
                    notebook.submit(line).await?;
                }
                let mut found = Vec::new();
                for select in &selects {
                    let rows = notebook.submit(select).await?.0;
                    let mut rows: Vec<String> = rows
                        .iter()
                        .map(|row| format!("{row:?}"))
                        .filter(|row| !row.contains("t:2"))
                        .collect();
                    rows.sort();
                    found.push((select.clone(), rows));
                }
                answers.push(found);
            }
            for (rule, beside) in RULES.iter().zip(&answers[1..]) {
                for ((select, without), (_, with)) in answers[0].iter().zip(beside) {
                    held += without.len();
                    if without != with {
                        wrong.push(format!(
                            "{first} then {second}, {select}: {without:?}, beside {rule} {with:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(held > 200, "the reads hold {held} times");
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A read of a type on a cycle gives the value of that type, though the
/// cycle's own rules conclude from the newest value of any: `:k/x` is
/// concluded from the `"x"`, and never holds the `1`.
#[dialog_common::test]
async fn it_reads_a_value_of_a_type_the_cycle_did_not_conclude_from() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for line in [
        "(concept :k/e :the xyz.k/e :as any) (concept :k/x :the xyz.k/x :as any)
         (rule (deduce (?x :k/e ?v)) (?x :k/x ?v)) (rule (deduce (?x :k/x ?v)) (?x :k/e ?v))",
        "(assert (t:1 :k/e 1))",
        "(assert (t:1 :k/e \"x\"))",
    ] {
        notebook.submit(line).await?;
    }
    for (read, holds) in [
        ("(?t :k/e 1)", true),
        ("(?t :k/e \"x\")", true),
        ("(?t :k/x 1)", false),
        ("(?t :k/x \"x\")", true),
    ] {
        let rows = notebook.submit(&format!("(select {read})")).await?.0;
        assert_eq!(!rows.is_empty(), holds, "{read}: {rows:?}");
    }
    Ok(())
}

/// Reads of two types of one relation on a cycle each elect their own, live
/// and anew, beside each other in one session and in one query. What one of
/// them reads out of the cycle is kept for the query, and never answers the
/// other. Where a stored value changes that a type alone elects, and the rows
/// of the cycle do not, the read of that type follows it.
#[dialog_common::test]
async fn it_keeps_reads_of_two_types_of_a_cycle_apart() -> Result<()> {
    const NATURAL: &str = "(?t :k/e (natural ?n))";
    const TEXT: &str = "(?t :k/e (text ?s))";
    let mut notebook = Notebook::open().await?;
    for line in [
        "(concept :k/e :the xyz.k/e :as any) (concept :k/x :the xyz.k/x :as any)
         (concept :k/o :the xyz.k/o :as any)
         (rule (deduce (?x :k/e ?v)) (?x :k/x ?v)) (rule (deduce (?x :k/x ?v)) (?x :k/e ?v))",
        // The body of a rule reads both, for each entity it is asked about.
        "(concept :k/both :the xyz.k/both :as text)
         (rule (deduce (?t :k/both* ?s)) (?t :k/e (natural ?n)) (?t :k/e (text ?s)))",
        "(assert (t:0 :k/e 7)) (assert (t:9 :k/e \"z\"))",
    ] {
        notebook.submit(line).await?;
    }
    // Each read, and whether it holds of `t:1` where a natural stands, and
    // where a text does.
    let both = |one: bool, other: bool| one && other;
    let first = |one: bool, _: bool| one;
    let second = |_: bool, other: bool| other;
    type Holds = fn(bool, bool) -> bool;
    let reads: [(String, Holds); 9] = [
        ("(t:1 :k/e 1)".into(), first),
        ("(t:1 :k/e \"x\")".into(), second),
        ("(t:1 :k/e (natural ?n))".into(), first),
        ("(t:1 :k/e (text ?s))".into(), second),
        ("(?t :k/e 1)".into(), first),
        ("(?t :k/e \"x\")".into(), second),
        (format!("{NATURAL} {TEXT}"), both),
        (format!("{TEXT} {NATURAL}"), both),
        ("(?t :k/both* ?s)".into(), both),
    ];
    let mut kept = Vec::new();
    for (read, holds) in &reads {
        let select = format!("(select {read})");
        let query = notebook.select(&select)?;
        let standing = Live::new(notebook.branch.clone()).standing(&query)?;
        kept.push((select, standing, *holds, Vec::new()));
    }
    let mut wrong = Vec::new();
    for (write, natural, text) in [
        ("(assert (t:2 :k/o 1))", false, false),
        ("(assert (t:1 :k/e 1))", true, false),
        ("(assert (t:1 :k/e \"x\"))", true, true),
        // The text is the newest, so the cycle holds it before and after.
        ("(retract (t:1 :k/e 1))", false, true),
        ("(assert (t:1 :k/e 1))", true, true),
        // And here the natural.
        ("(retract (t:1 :k/e \"x\"))", true, false),
        ("(assert (t:1 :k/e \"x\"))", true, true),
        ("(retract (t:1 :k/e \"x\"))", true, false),
        ("(retract (t:1 :k/e 1))", false, false),
    ] {
        notebook.submit(write).await?;
        for (select, standing, holds, rows) in &mut kept {
            if let Some(answers) = standing.poll(&notebook.operator).await? {
                *rows = answers.iter().map(ToString::to_string).collect();
                rows.sort();
            }
            let anew = notebook.submit(select).await?.0;
            let mut anew: Vec<String> = anew.iter().map(ToString::to_string).collect();
            anew.sort();
            if *rows != anew || !anew.is_empty() != holds(natural, text) {
                wrong.push(format!("{write}: {select} anew {anew:?}, live {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
