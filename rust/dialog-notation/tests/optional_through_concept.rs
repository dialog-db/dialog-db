//! A concept that reads another concept's optional field into a field of
//! its own keeps the rows where it is absent, as a concept reading the
//! relations directly does (#1262): the field is optional in the new
//! concept as well, whether its head says `(option ?y)` or `?y`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Step, compiler};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Claims of a title and a flag, and a concept in which the flag may be
/// missing.
const DEFINED: &str = "
    (claim :todo/title :the app.todo/title :as text)
    (claim :todo/flag :the app.todo/flag :as text)
    (assert (?t :concept.c/opt {:x ?x :y (option ?y)})
      (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

/// A todo with a flag, and one without.
const TODOS: &str = r#"
    (assert (t:1 :todo/title "with")) (assert (t:1 :todo/flag "f"))
    (assert (t:2 :todo/title "without"))"#;

/// The selects each concept is read by: a field it always has, the whole
/// record, its optional field as one that may be missing, and as one that
/// may not.
const SELECTS: [&str; 4] = [
    "(select (?t :concept.c/read {:x ?x}))",
    "(select (?t :concept.c/read ?v))",
    "(select (?t :concept.c/read {:x ?x :y (option ?y)}))",
    "(select (?t :concept.c/read {:y ?y}))",
];

/// What each of [`SELECTS`] answers where `concepts` define `:concept.c/read`,
/// over [`TODOS`].
async fn answers(concepts: &str) -> Result<Vec<Vec<String>>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook.submit(concepts).await?;
    let mut answers = Vec::new();
    for select in SELECTS {
        let mut rows = notebook.submit(select).await?.0;
        rows.sort();
        answers.push(rows);
    }
    Ok(answers)
}

/// What a concept that reads the relations themselves answers.
const DIRECT: &str = "(assert (?t :concept.c/read {:x ?x :y ?y})
    (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

const WITH: &str = r#"(t:1 :concept.c/read {:x "with" :y "f"})"#;
const WITHOUT: &str = r#"(t:2 :concept.c/read {:x "without"})"#;

/// Every spelling of the read answers what the direct one does: the head
/// saying the field optional or not, the variables named otherwise, the
/// members and the premises in another order, and through a chain.
#[dialog_common::test]
async fn it_keeps_a_row_missing_the_field_another_concept_may_miss() -> Result<()> {
    let direct = answers(DIRECT).await?;
    assert_eq!(
        direct,
        vec![
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![WITH],
        ]
    );
    for through in [
        "(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/opt {:x ?x :y (option ?y)}))",
        "(assert (?t :concept.c/read {:x ?x :y (option ?y)}) (?t :concept.c/opt {:x ?x :y (option ?y)}))",
        "(assert (?a :concept.c/read {:y ?b :x ?z}) (?a :concept.c/opt {:y (option ?b) :x ?z}))",
        "(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :todo/title ?x) (?t :concept.c/opt {:y (option ?y)}))",
        "(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/opt {:y (option ?y)}) (?t :todo/title ?x))",
        "(assert (?t :concept.c/mid {:x ?x :y ?y}) (?t :concept.c/opt {:x ?x :y (option ?y)}))
         (assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/mid {:x ?x :y (option ?y)}))",
    ] {
        assert_eq!(answers(through).await?, direct, "{through}");
    }
    Ok(())
}

/// A read that requires the field, or a second one of the same variable
/// that does, still leaves out the row without it.
#[dialog_common::test]
async fn it_leaves_out_a_row_missing_a_field_the_body_requires() -> Result<()> {
    for requires in [
        "(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/opt {:x ?x :y ?y}))",
        "(assert (?t :concept.c/read {:x ?x :y ?y})
           (?t :concept.c/opt {:x ?x :y (option ?y)}) (?t :todo/flag ?y))",
        "(assert (?t :concept.c/read {:x ?x :y ?y})
           (?t :todo/flag ?y) (?t :concept.c/opt {:x ?x :y (option ?y)}))",
    ] {
        assert_eq!(answers(requires).await?, vec![vec![WITH]; 4], "{requires}");
    }
    Ok(())
}

/// A head that leaves the field out keeps the row where it is missing, as
/// the direct read does: the read of the field is there, and requires
/// nothing. `_` in its place requires it.
#[dialog_common::test]
async fn it_keeps_a_row_missing_a_field_the_head_leaves_out() -> Result<()> {
    let all = [
        r#"(t:1 :concept.c/read {:x "with"})"#,
        r#"(t:2 :concept.c/read {:x "without"})"#,
    ];
    for (concept, expected) in [
        (
            "(assert (?t :concept.c/read {:x ?x}) (?t :todo/title ?x) (?t :todo/flag (option ?y)))",
            &all[..],
        ),
        (
            "(assert (?t :concept.c/read {:x ?x}) (?t :concept.c/opt {:x ?x :y (option ?y)}))",
            &all,
        ),
        (
            "(assert (?t :concept.c/read {:x ?x}) (?t :concept.c/opt {:y (option ?y)}) (?t :todo/title ?x))",
            &all,
        ),
        (
            "(assert (?t :concept.c/mid {:x ?x}) (?t :concept.c/opt {:x ?x :y (option ?y)}))
             (assert (?t :concept.c/read {:x ?x}) (?t :concept.c/mid {:x ?x}))",
            &all,
        ),
        (
            "(assert (?t :concept.c/read {:x ?x}) (?t :concept.c/opt {:x ?x :y _}))",
            &all[..1],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        notebook.submit(TODOS).await?;
        notebook.submit(concept).await?;
        let mut rows = notebook.submit("(select (?t :concept.c/read ?v))").await?.0;
        rows.sort();
        assert_eq!(rows, expected, "{concept}");
    }
    Ok(())
}

/// The same of a relation a rule derives, of a record an `any` relation
/// holds, and of what an effect writes.
#[dialog_common::test]
async fn it_keeps_a_row_missing_a_field_a_rule_leaves_out() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit(
            r#"(claim :todo/raw :the app.todo/raw :as any)
             (claim :todo/up :the app.todo/up :as text)
             (claim :todo/plain :the app.todo/plain :as text)
             (claim :todo/seen :the app.todo/seen :as text)
             (assert (t:1 :todo/raw {:x "with" :y "f"}))
             (assert (t:2 :todo/raw {:x "without"}))
             (assert (?t :todo/up ?x) (?t :concept.c/opt {:x ?x :y (option ?y)}))
             (assert (?t :todo/plain (text ?x)) (?t :todo/raw {:x ?x :y (option (text ?y))}))
             (effect (?t :todo/title ?x)
               (?t :concept.c/opt {:x ?x :y (option ?y)})
               (assert (?t :todo/seen ?x)))"#,
        )
        .await?;
    for relation in [":todo/up", ":todo/plain", ":todo/seen"] {
        let mut rows = notebook
            .submit(&format!("(select (?t {relation} ?v))"))
            .await?
            .0;
        rows.sort();
        assert_eq!(
            rows,
            [
                format!(r#"(t:1 {relation} "with")"#),
                format!(r#"(t:2 {relation} "without")"#)
            ]
        );
    }
    Ok(())
}

/// A second premise that reads the variable out of a record requires it,
/// whichever of the two stands first, as beside a direct read.
#[dialog_common::test]
async fn it_leaves_out_a_row_missing_a_member_another_premise_reads() -> Result<()> {
    let raw = "(?t :todo/raw {:y ?y})";
    for optional in [
        "(?t :todo/title ?x) (?t :todo/flag (option ?y))",
        "(?t :concept.c/opt {:x ?x :y (option ?y)})",
    ] {
        for body in [format!("{optional} {raw}"), format!("{raw} {optional}")] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(DEFINED).await?;
            notebook.submit(TODOS).await?;
            notebook
                .submit(&format!(
                    r#"(claim :todo/raw :the app.todo/raw :as any)
                       (assert (t:1 :todo/raw {{:x "a" :y "f"}}))
                       (assert (t:2 :todo/raw {{:x "b"}}))
                       (assert (?t :concept.c/read {{:x ?x :y ?y}}) {body})"#
                ))
                .await?;
            let rows = notebook.submit("(select (?t :concept.c/read ?v))").await?.0;
            assert_eq!(rows, [WITH], "{body}");
        }
    }
    Ok(())
}

/// The field may be missing inside a record of the record as well.
#[dialog_common::test]
async fn it_keeps_a_row_missing_a_member_of_a_nested_record() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit("(assert (?t :concept.c/nested {:in {:x ?x :y ?y}}) (?t :concept.c/opt {:x ?x :y (option ?y)}))")
        .await?;
    let mut rows = notebook
        .submit("(select (?t :concept.c/nested ?v))")
        .await?
        .0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :concept.c/nested {:in {:x "with" :y "f"}})"#,
            r#"(t:2 :concept.c/nested {:in {:x "without"}})"#,
        ]
    );
    Ok(())
}

/// A rule that concludes the variable itself requires it, whatever record
/// it holds it in too: such a rule was taken before the field was kept in
/// the record, so one may be stored, and it answers as it did.
#[dialog_common::test]
async fn it_requires_a_field_the_head_concludes_by_itself() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit(
            "(claim :todo/pair :the app.todo/pair :as any)
             (claim :todo/copy :the app.todo/copy :as text)
             (assert (?t :concept.c/greatest {:x ?x :top (max ?y)}) (?t :concept.c/opt {:x ?x :y (option ?y)}))
             (assert (?t :todo/copy ?y)
               (?t :concept.c/opt {:x ?x :y (option ?y)}) (?r = {:x ?x :y ?y}) (?t :todo/pair ?r))",
        )
        .await?;
    notebook
        .submit(r#"(assert (t:1 :todo/pair {:x "with" :y "f"}))"#)
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?t :concept.c/greatest ?v))")
            .await?
            .0,
        vec![r#"(t:1 :concept.c/greatest {:top "f" :x "with"})"#]
    );
    assert_eq!(
        notebook.submit("(select (?t :todo/copy ?v))").await?.0,
        vec![r#"(t:1 :todo/copy "f")"#]
    );
    Ok(())
}

/// The row follows the field as it is retracted and asserted.
#[dialog_common::test]
async fn it_follows_the_field_as_it_goes_and_comes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit("(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/opt {:x ?x :y (option ?y)}))")
        .await?;
    notebook
        .submit(r#"(retract (t:1 :todo/flag "f")) (assert (t:2 :todo/flag "g"))"#)
        .await?;
    let mut rows = notebook.submit("(select (?t :concept.c/read ?v))").await?.0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :concept.c/read {:x "with"})"#,
            r#"(t:2 :concept.c/read {:x "without" :y "g"})"#,
        ]
    );
    Ok(())
}

/// The rules of these concepts are the ones stored without this change:
/// only what they answer changed. A premise that names no layer is stored
/// with `:memory`, and one `:in _` with no layer, so each has an identity.
#[dialog_common::test]
fn it_keeps_the_identity_of_the_rules() -> Result<()> {
    for (concept, in_memory, in_every_layer) in [
        (
            "(assert (?t :concept.c/read {:x ?x :y ?y}) (?t :concept.c/opt {:x ?x :y (option ?y)}@))",
            "rule:FTZBfeF1tSNPqsncbZ9LrRnvzsx5wNwWCYREwrpcphfe",
            "rule:9UPxrrUdCo4PdgNeKFvREauFJwsr12kHo1sn81CYFeVj",
        ),
        (
            "(assert (?t :concept.c/read {:x ?x :y (option ?y)}) (?t :concept.c/opt {:x ?x :y (option ?y)}@))",
            "rule:GVxawXtc5gGU7keRFpBVGZoGb4UU6cfz8nTERt1Z2ZNC",
            "rule:GkPrWurFb4ZXrQ8vu82Wp5f6Cc7H5Z3ns8ADSuGveqQq",
        ),
        (
            "(assert (?t :concept.c/read {:x ?x :y ?y})
                (?t :todo/title ?x@) (?t :todo/flag (option ?y)@))",
            "rule:EsqjkTq4uq6XicN3RiyMLBnwrNiNPwzDhLe7axcEEZCG",
            "rule:CAdM4TJFrNz9LhqiRYaB6v7NbJrP9oB1fUSWxNRmhKYK",
        ),
    ] {
        for (layer, recorded) in [("", in_memory), (" :in _", in_every_layer)] {
            let concept = concept.replace('@', layer);
            let analyzer = Analyzer::new()?;
            let checked = compiler::check(&analyzer, &format!("{DEFINED}\n{concept}"));
            let last = checked
                .steps()
                .iter()
                .filter_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this().to_string()),
                    _ => None,
                })
                .next_back();
            assert_eq!(last.as_deref(), Some(recorded), "{concept}");
        }
    }
    Ok(())
}

/// An effect installed over facts writes for each of them, a row whose
/// field is missing among them. Woken later by a title, one stored with the
/// title as its trigger writes for that title, and for none that was there.
/// An `effect` that reads the title and the concept fires on both (#2132):
/// the concept is derived, and the rows of it that were there write again.
#[dialog_common::test]
async fn it_writes_for_a_row_missing_the_field_an_effect_reads() -> Result<()> {
    const FIRST: &str = r#"(t:1 :todo/seen {:x "with" :y "f"})"#;
    const SECOND: &str = r#"(t:2 :todo/seen {:x "without"})"#;
    const THIRD: &str = r#"(t:3 :todo/seen {:x "new"})"#;
    let claims = "(claim :todo/seen :the app.todo/seen :as any)
        (claim :todo/other :the app.todo/other :as text)";
    let on_title = r#"(induce {:on :todo/title
          :when #{(?t :todo/title ?x) (?t :concept.c/opt {:x ?x :y (option ?y)})}
          :assert #{(?t :todo/seen {:x ?x :y ?y})}})"#;
    let effect = r#"(effect (?t :todo/title ?x)
          (?t :concept.c/opt {:x ?x :y (option ?y)})
          (assert (?t :todo/seen {:x ?x :y ?y})))"#;
    for (rule, last) in [
        (on_title, &[FIRST, THIRD][..]),
        (effect, &[FIRST, SECOND, THIRD]),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        notebook.submit(TODOS).await?;
        let installed = format!("{claims}\n{rule}");
        for (submitted, expected) in [
            (installed.as_str(), &[FIRST, SECOND][..]),
            (r#"(retract (t:2 :todo/seen {:x "without"}))"#, &[FIRST]),
            (r#"(assert (t:3 :todo/other "x"))"#, &[FIRST]),
            (r#"(assert (t:3 :todo/title "new"))"#, last),
        ] {
            notebook.submit(submitted).await?;
            let mut rows = notebook.submit("(select (?t :todo/seen ?v))").await?.0;
            rows.sort();
            assert_eq!(rows, expected, "{rule}: {submitted}");
        }
    }
    Ok(())
}

/// Who does not want an effect to write where the field is missing retracts
/// it, or installs in its place one whose body requires the field.
#[dialog_common::test]
async fn it_writes_only_where_the_field_is_once_the_effect_requires_it() -> Result<()> {
    const FIRST: &str = r#"(t:1 :todo/seen {:x "with" :y "f"})"#;
    let effect = |field: &str| {
        format!(
            "(effect (?t :todo/title ?x) @name :app/seen
               (?t :concept.c/opt {{:x ?x :y {field}}})
               (assert (?t :todo/seen {{:x ?x :y ?y}})))"
        )
    };
    let retracted = "(retract (effect :todo/title @name :app/seen))";
    let wakes = r#"(assert (t:3 :todo/title "new"))"#;
    for replacement in [None, Some(effect("?y"))] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        notebook
            .submit("(claim :todo/seen :the app.todo/seen :as any)")
            .await?;
        notebook.submit(&effect("(option ?y)")).await?;
        notebook.submit(retracted).await?;
        if let Some(replacement) = &replacement {
            notebook.submit(replacement).await?;
        }
        notebook.submit(TODOS).await?;
        notebook.submit(wakes).await?;
        let rows = notebook.submit("(select (?t :todo/seen ?v))").await?.0;
        let expected: &[&str] = if replacement.is_some() { &[FIRST] } else { &[] };
        assert_eq!(rows, expected, "{replacement:?}");
    }
    Ok(())
}
