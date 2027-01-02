//! Review probes for port A, fix round 4 (`wip/m1-port-a-cloud`,
//! 2b7be96fe..e45766ef1).
//!
//! - F1's class: a blank or a pattern at depth three and deeper, in an
//!   entry inside a record inside an entry, in a list of records, on an
//!   optional member, beside a rest variable and in a starred relation,
//!   each among several relations, answers the whole value it matched;
//!   and each printed answer, asserted into a fresh notebook, reads back
//!   as the same rows.
//! - F2's harm through a fact: a peer's fact under a select's report
//!   relation, `dialog.n.report.q<site>/c…`, arriving past the commit's
//!   check, does not change what the select answers.

use anyhow::Result;
use dialog_corpus::Statement as _;
use dialog_notation::Step;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :t/num :the xyz.t/num :as integer)
    (concept :t/deep :the xyz.t/deep :as any)
    (concept :t/erm :the xyz.t.erm :as {text any})
    (concept :t/lr :the xyz.t/lr :as any)
    (concept :t/rec :the xyz.t/rec :as {:name text :a integer :c (option text)})
    (concept :t/recs :the xyz.t/recs :as {:n text :v integer})
    (concept :t/tag :the xyz.t/tag :as text)"#;

const HELD: &[&str] = &[
    r#"(assert (x:1 :t/name "A"))"#,
    r#"(assert (x:2 :t/name "C"))"#,
    r#"(assert (x:1 :t/num 7))"#,
    r#"(assert (x:2 :t/num 8))"#,
    r#"(assert (x:1 :t/deep {:a {:b {:c {:d "D" :e 5}} :f 1}}))"#,
    r#"(assert (x:1 :t/erm* {"k" {:m {:p 1 :q 2} :n "N"}}))"#,
    r#"(assert (x:1 :t/lr [{:n "a" :v 1} {:n "b" :v 2}]))"#,
    r#"(assert (x:1 :t/rec {:name "R" :a 1}))"#,
    r#"(assert (x:2 :t/rec {:name "S" :a 2 :c "cc"}))"#,
    r#"(assert (x:1 :t/recs* {:n "r1" :v 1}))"#,
    r#"(assert (x:1 :t/recs* {:n "r2" :v 2}))"#,
    r#"(assert (x:1 :t/tag* "p"))"#,
];

async fn holding(writes: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for write in writes {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

const DEEP: &str = r#"(x:1 :t/name "A" :t/deep {:a {:b {:c {:d "D" :e 5}} :f 1}})"#;

/// Each select of several relations, a blank or a pattern deep in one,
/// and the rows it answers: of each value a relation matched, the members
/// the pattern names.
fn deep_selects() -> Vec<(&'static str, Vec<&'static str>)> {
    vec![
        // Depth three and four in an open map.
        (
            r#"(?x :t/name ?a :t/deep {:a {:b {:c _}}})"#,
            vec![r#"(x:1 :t/name "A" :t/deep {:a {:b {:c {:d "D" :e 5}}}})"#],
        ),
        (
            r#"(?x :t/name ?a :t/deep {:a {:b {:c {:d _}}}})"#,
            vec![r#"(x:1 :t/name "A" :t/deep {:a {:b {:c {:d "D"}}}})"#],
        ),
        (
            r#"(?x :t/name ?a :t/deep {:a {:b {:c {:e 5 ... ?more}}}})"#,
            vec![r#"(x:1 :t/name "A" :t/deep {:a {:b {:c {:d "D" :e 5}}}})"#],
        ),
        (
            r#"(?x :t/name ?a :t/deep {:a {:b _ ... ?rest}})"#,
            vec![DEEP],
        ),
        // An entry inside a record inside an entry: a map's keys are
        // said as keywords, as any answer says them (`answer_shapes.rs`).
        (
            r#"(?x :t/name ?a :t/erm* {"k" {:m {"p" _}}})"#,
            vec![r#"(x:1 :t/name "A" :t/erm* {"k" {:m {:p 1}}})"#],
        ),
        (
            r#"(?x :t/name ?a :t/erm* {_ {:m {"q" ?q}}})"#,
            vec![r#"(x:1 :t/name "A" :t/erm* {"k" {:m {:q 2}}})"#],
        ),
        (
            r#"(?x :t/name ?a :t/erm* {"k" {:n _}})"#,
            vec![r#"(x:1 :t/name "A" :t/erm* {"k" {:n "N"}})"#],
        ),
        // A list of records.
        (
            r#"(?x :t/name ?a :t/lr [{:n _} ...])"#,
            vec![r#"(x:1 :t/name "A" :t/lr [{:n "a"} {:n "b" :v 2}])"#],
        ),
        (
            r#"(?x :t/name ?a :t/lr [_ {:v 2}])"#,
            vec![r#"(x:1 :t/name "A" :t/lr [{:n "a" :v 1} {:v 2}])"#],
        ),
        // An optional member: `_` matches it where it is held.
        (
            r#"(?x :t/name ?a :t/rec {:c _})"#,
            vec![r#"(x:2 :t/name "C" :t/rec {:c "cc"})"#],
        ),
        // A rest variable beside a blank.
        (
            r#"(?x :t/num ?n :t/rec {:name _ ... ?r})"#,
            vec![
                r#"(x:1 :t/num 7 :t/rec {:a 1 :name "R"})"#,
                r#"(x:2 :t/num 8 :t/rec {:a 2 :c "cc" :name "S"})"#,
            ],
        ),
        // A starred relation of records, and a starred blank.
        (
            r#"(?x :t/name ?a :t/recs* {:n _})"#,
            vec![
                r#"(x:1 :t/name "A" :t/recs* {:n "r1"})"#,
                r#"(x:1 :t/name "A" :t/recs* {:n "r2"})"#,
            ],
        ),
        (
            r#"(?x :t/name ?a :t/recs* {:v 2 ... _})"#,
            vec![r#"(x:1 :t/name "A" :t/recs* {:v 2})"#],
        ),
        (
            r#"(?x :t/name ?a :t/tag* _)"#,
            vec![r#"(x:1 :t/name "A" :t/tag* "p")"#],
        ),
        // Three relations, each with a deep blank.
        (
            r#"(?x :t/name _ :t/deep {:a {:b {:c {:d _}}}} :t/erm* {"k" {:m {"p" _}}})"#,
            vec![r#"(x:1 :t/name "A" :t/deep {:a {:b {:c {:d "D"}}}} :t/erm* {"k" {:m {:p 1}}})"#],
        ),
    ]
}

/// Every select above is accepted, answers without error, and answers
/// exactly what it asks of the value each relation matched.
#[dialog_common::test]
async fn a_blank_or_a_pattern_at_any_depth_among_several_relations_answers_what_it_matched()
-> Result<()> {
    let mut notebook = holding(HELD).await?;
    let mut failures = Vec::new();
    for (select, expected) in deep_selects() {
        match notebook.submit(select).await {
            Ok((rows, _)) if rows == expected => {}
            Ok((rows, _)) => failures.push(format!("{select}\n  answered {rows:?}")),
            Err(error) => failures.push(format!("{select}\n  failed {error:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Each row a select answers, asserted as written into a fresh notebook
/// holding nothing else, reads back through the same select as the same
/// rows: what the select says is a fact the store can hold, where it asks for
/// every member a concept requires.
#[dialog_common::test]
async fn each_printed_answer_reads_back_as_the_same_rows() -> Result<()> {
    let mut notebook = holding(HELD).await?;
    let mut failures = Vec::new();
    for (select, _) in deep_selects() {
        let select = select
            .replace("{:c _}", "{:c _ ... ?w}")
            .replace("{:n _}", "{:n _ ... ?w}")
            .replace("{:v 2 ... _}", "{:v 2 ... ?w}");
        let select = select.as_str();
        let Ok((rows, _)) = notebook.submit(select).await else {
            failures.push(format!("{select}: does not answer"));
            continue;
        };
        let writes: Vec<String> = rows.iter().map(|row| format!("(assert {row})")).collect();
        let writes: Vec<&str> = writes.iter().map(String::as_str).collect();
        let mut fresh = match holding(&writes).await {
            Ok(fresh) => fresh,
            Err(error) => {
                failures.push(format!("{select}: {rows:?} does not read back: {error:?}"));
                continue;
            }
        };
        match fresh.submit(select).await {
            Ok((again, _)) if again == rows => {}
            Ok((again, _)) => failures.push(format!("{select}: {rows:?} reads back as {again:?}")),
            Err(error) => failures.push(format!("{select}: {rows:?} then {error:?}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A peer's facts under a select's report relation, one for each field
/// the report concludes, arriving past the commit's check: the select
/// answers what the store holds, not the forged row. Fails at e45766ef1
/// and at 2b7be96fe: the select answers `(x:9 :t/name "Z" :t/num 9)`,
/// which no fact of `:t/name` or `:t/num` says. The round reserves the
/// report from stored rules; a stored fact under it is read as one.
#[dialog_common::test]
async fn a_peers_fact_under_a_selects_report_does_not_change_its_answer() -> Result<()> {
    let mut notebook = holding(HELD).await?;
    let select = "(?x :t/name ?a :t/num ?n)";
    let expected = vec![
        r#"(x:1 :t/name "A" :t/num 7)"#,
        r#"(x:2 :t/name "C" :t/num 8)"#,
    ];
    let (rows, _) = notebook.submit(select).await?;
    assert_eq!(rows, expected, "before");
    let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::compiler::check(&analyzer, &format!("{CLAIMS} {select}"));
    let rule = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => query.rule.clone(),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("the select derives its report"))?;
    let forged: dialog_corpus::Entity = "x:9".parse()?;
    let mut changes = dialog_corpus::Changes::new();
    let mut fields = Vec::new();
    for (name, field) in rule.conclusion().with().iter() {
        let the = field.the().to_string();
        let is = match &*name.to_string() {
            name if name.ends_with('0') => dialog_corpus::Value::String("Z".into()),
            _ => dialog_corpus::Value::SignedInt(9),
        };
        fields.push(format!("{name} {the}"));
        dialog_query::AttributeStatement {
            the: the.parse::<dialog_query::Relation>()?,
            of: forged.clone(),
            is,
            cardinality: Some(dialog_query::Cardinality::One),
        }
        .assert(&mut changes);
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let (rows, _) = notebook.submit(select).await?;
    assert_eq!(rows, expected, "after a peer's facts under {fields:?}");
    Ok(())
}
