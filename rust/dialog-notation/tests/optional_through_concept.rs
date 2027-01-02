//! A concept that reads another concept's optional field into a field of
//! its own keeps the rows where it is absent, as a concept reading the
//! relations directly does (#1262): the field is optional in the new
//! concept as well, whether its head says `(option ?y)` or `?y`.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, compiler};
use dialog_query::Proposition;
use dialog_query::error::TypeError;

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Claims of a title and a flag, and a concept in which the flag may be
/// missing.
const DEFINED: &str = "
    (concept :todo/title :the app.todo/title :as text)
    (concept :todo/flag :the app.todo/flag :as text)
    (concept :c/opt :the concept.c/opt :as {:x any :y (option text)})
    (rule (deduce (?t :c/opt {:x ?x :y (option ?y)}))
      (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

/// A todo with a flag, and one without.
const TODOS: &str = r#"
    (assert (t:1 :todo/title "with")) (assert (t:1 :todo/flag "f"))
    (assert (t:2 :todo/title "without"))"#;

/// The selects each concept is read by: a field it always has, the whole
/// record, its optional field as one that may be missing, and as one that
/// may not.
const SELECTS: [&str; 4] = [
    "(select (?t :c/read {:x ?x}))",
    "(select (?t :c/read ?v))",
    "(select (?t :c/read {:x ?x :y (option ?y)}))",
    "(select {:t ?t :y ?y} (?t :c/read {:y (option ?y)}) (text ?y))",
];

/// What each of [`SELECTS`] answers where `concepts` define `:c/read`,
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
const DIRECT: &str = "(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)}))
    (?t :todo/title ?x) (?t :todo/flag (option ?y)))";

const WITH: &str = r#"(t:1 :c/read {:x "with" :y "f"})"#;
/// The row of the todo with a flag, as the last of [`SELECTS`] says it.
const FLAGGED: &str = r#"{:t t:1 :y "f"}"#;
const WITHOUT: &str = r#"(t:2 :c/read {:x "without"})"#;

/// Every spelling of the read answers what the direct one does: the variables
/// named otherwise, the members and the premises in another order, and through
/// a chain.
#[dialog_common::test]
async fn it_keeps_a_row_missing_the_field_another_concept_may_miss() -> Result<()> {
    let direct = answers(DIRECT).await?;
    assert_eq!(
        direct,
        vec![
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![WITH, WITHOUT],
            vec![FLAGGED],
        ]
    );
    for through in [
        "(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :c/opt {:x ?x :y (option ?y)}))",
        "(concept :c/read :the concept.c/read :as {:y (option text) :x any}) (rule (deduce (?a :c/read {:y (option ?b) :x ?z})) (?a :c/opt {:y (option ?b) :x ?z}))",
        "(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :todo/title ?x) (?t :c/opt {:y (option ?y)}))",
        "(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :c/opt {:y (option ?y)}) (?t :todo/title ?x))",
        "(concept :c/mid :the concept.c/mid :as {:x any :y (option text)}) (rule (deduce (?t :c/mid {:x ?x :y (option ?y)})) (?t :c/opt {:x ?x :y (option ?y)}))
         (concept :c/read :the concept.c/read :as {:x any :y (option text)})
         (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :c/mid {:x ?x :y (option ?y)}))",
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
        "(concept :c/read :the concept.c/read :as {:x any :y any}) (rule (deduce (?t :c/read {:x ?x :y ?y})) (?t :c/opt {:x ?x :y (option ?y)}) (text ?y))",
        "(concept :c/read :the concept.c/read :as {:x any :y any}) (rule (deduce (?t :c/read {:x ?x :y ?y}))
           (?t :c/opt {:x ?x :y (option ?y)}) (?t :todo/flag ?y))",
        "(concept :c/read :the concept.c/read :as {:x any :y any}) (rule (deduce (?t :c/read {:x ?x :y ?y}))
           (?t :todo/flag ?y) (?t :c/opt {:x ?x :y (option ?y)}))",
    ] {
        assert_eq!(
            answers(requires).await?,
            [[WITH], [WITH], [WITH], [FLAGGED]],
            "{requires}"
        );
    }
    Ok(())
}

/// A head that leaves the field out keeps the row where it is missing, as
/// the direct read does: the read of the field is there, and requires
/// nothing. `_` in its place requires it.
#[dialog_common::test]
async fn it_keeps_a_row_missing_a_field_the_head_leaves_out() -> Result<()> {
    let all = [
        r#"(t:1 :c/read {:x "with"})"#,
        r#"(t:2 :c/read {:x "without"})"#,
    ];
    for (concept, expected) in [
        (
            "(concept :c/read :the concept.c/read :as {:x any}) (rule (deduce (?t :c/read {:x ?x})) (?t :todo/title ?x) (?t :todo/flag (option ?y)))",
            &all[..],
        ),
        (
            "(concept :c/read :the concept.c/read :as {:x any}) (rule (deduce (?t :c/read {:x ?x})) (?t :c/opt {:x ?x :y (option ?y)}))",
            &all,
        ),
        (
            "(concept :c/read :the concept.c/read :as {:x any}) (rule (deduce (?t :c/read {:x ?x})) (?t :c/opt {:y (option ?y)}) (?t :todo/title ?x))",
            &all,
        ),
        (
            "(concept :c/mid :the concept.c/mid :as {:x any}) (rule (deduce (?t :c/mid {:x ?x})) (?t :c/opt {:x ?x :y (option ?y)}))
             (concept :c/read :the concept.c/read :as {:x any})
             (rule (deduce (?t :c/read {:x ?x})) (?t :c/mid {:x ?x}))",
            &all,
        ),
        (
            "(concept :c/read :the concept.c/read :as {:x any}) (rule (deduce (?t :c/read {:x ?x})) (?t :c/opt {:x ?x :y _}))",
            &all[..1],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        notebook.submit(TODOS).await?;
        notebook.submit(concept).await?;
        let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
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
            r#"(concept :todo/raw :the app.todo/raw :as any)
             (concept :todo/up :the app.todo/up :as text)
             (concept :todo/plain :the app.todo/plain :as text)
             (concept :todo/seen :the app.todo/seen :as text)
             (assert (t:1 :todo/raw {:x "with" :y "f"}))
             (assert (t:2 :todo/raw {:x "without"}))
             (rule (deduce (?t :todo/up ?x)) (?t :c/opt {:x ?x :y (option ?y)}))
             (rule (deduce (?t :todo/plain (text ?x))) (?t :todo/raw {:x ?x :y (option (text ?y))}))
             (induce {:on :todo/title :when #{(?t :todo/title ?x) (?t :c/opt {:x ?x :y (option ?y)})
                      (unless (?t :todo/seen _))}
               :assert #{(?t :todo/seen ?x)}})"#,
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
        "(?t :c/opt {:x ?x :y (option ?y)})",
    ] {
        for body in [format!("{optional} {raw}"), format!("{raw} {optional}")] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(DEFINED).await?;
            notebook.submit(TODOS).await?;
            notebook
                .submit(&format!(
                    r#"(concept :todo/raw :the app.todo/raw :as any)
                       (assert (t:1 :todo/raw {{:x "a" :y "f"}}))
                       (assert (t:2 :todo/raw {{:x "b"}}))
                       (concept :c/read :the concept.c/read :as {{:x any :y any}})
                       (rule (deduce (?t :c/read {{:x ?x :y ?y}})) {body})"#
                ))
                .await?;
            let rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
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
        .submit("(concept :c/nested :the concept.c/nested :as {:in any}) (rule (deduce (?t :c/nested {:in {:x ?x :y (option ?y)}})) (?t :c/opt {:x ?x :y (option ?y)}))")
        .await?;
    let mut rows = notebook.submit("(select (?t :c/nested ?v))").await?.0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :c/nested {:in {:x "with" :y "f"}})"#,
            r#"(t:2 :c/nested {:in {:x "without"}})"#,
        ]
    );
    Ok(())
}

/// Reads of a field that may be missing: the relation itself, another
/// concept's optional field, an optional member of a record, and each of the
/// first two beside a record built of it.
const OPTIONAL: [&str; 5] = [
    "(?t :todo/title ?x) (?t :todo/flag (option ?y))",
    "(?t :c/opt {:x ?x :y (option ?y)})",
    "(?t :todo/title ?x) (?t :todo/raw {:y (option (text ?y))})",
    "(?t :todo/title ?x) (?t :todo/flag (option ?y)) (?r = {:x ?x :y (option ?y)})",
    "(?t :c/opt {:x ?x :y (option ?y)}) (?r = {:x ?x :y (option ?y)})",
];

/// Rules whose head says `?y` itself, `BODY` standing for their premises,
/// and what each concludes.
const CONCLUDING: [(&str, &str); 5] = [
    (
        "(concept :c/read :the concept.c/read :as {:x any :top any}) (rule (deduce (?t :c/read {:x ?x :top (max ?y)})) BODY)",
        ":c/read",
    ),
    (
        "(concept :c/read :the concept.c/read :as any) (rule (deduce (?t :c/read ?y)) BODY)",
        ":c/read",
    ),
    ("(rule (deduce (?t :todo/copy ?y)) BODY)", ":todo/copy"),
    (
        "(rule (deduce (?t :todo/copy (max ?y))) BODY)",
        ":todo/copy",
    ),
    (
        "(rule (?t :todo/go! _) BODY (assert (?t :todo/copy ?y)))",
        ":todo/copy",
    ),
];

/// `rule` of `body`. One that picks reads every value it picks from.
fn with_body(rule: &str, body: &str) -> String {
    let picks = rule.contains("(max ?y)");
    let names = [":c/opt ", ":todo/flag ", ":todo/raw "];
    let names = names.iter().filter(|_| picks);
    let body = names.fold(body.to_string(), |body, name| {
        body.replace(name, &format!("{}* ", name.trim_end()))
    });
    rule.replace("BODY", &body)
}

/// The claims of the rules above, over [`DEFINED`] and [`TODOS`].
const CONCLUDED: &str = r#"
    (concept :todo/raw :the app.todo/raw :as any)
    (concept :todo/copy :the app.todo/copy :as text)
    (concept :todo/go :the app.todo/go :as text)
    (assert (t:1 :todo/raw {:y "f"})) (assert (t:2 :todo/raw {:x "without"}))"#;

/// A rule whose head says a variable itself concludes nothing where the
/// variable is missing, so it is refused where only a read that may miss it
/// binds it, with one refusal, whichever read that is (#1358). Nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_head_that_says_a_field_that_may_be_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for document in [DEFINED, TODOS, CONCLUDED] {
        notebook.submit(document).await?;
    }
    let before = notebook.branch.revision();
    for (rule, _) in CONCLUDING {
        for body in OPTIONAL {
            let rule = with_body(rule, body);
            let checked = notebook.check(&rule);
            let refusals: Vec<_> = checked
                .refusals()
                .map(|refused| refused.refusal.clone())
                .collect();
            let said = match &refusals[..] {
                [Some(refused @ Error::WritesUnmarked(_))] => refused.to_string(),
                [Some(refused @ Error::Refused(_))] if rule.contains("(max ?y)") => {
                    refused.to_string()
                }
                _ => anyhow::bail!("{rule}: {refusals:?}"),
            };
            assert!(
                said.contains("?y always had a value")
                    || said.contains("?y may have none")
                    || said.contains("the rule's head says ?y, which only an optional premise"),
                "{rule}: {said}"
            );
            assert!(notebook.submit(&rule).await.is_err(), "{rule}");
        }
    }
    assert_eq!(notebook.branch.revision(), before);
    Ok(())
}

/// A member that may be missing is left out of the record a rule picks, and
/// the row is picked from all the same.
#[dialog_common::test]
async fn it_picks_a_record_that_misses_a_field() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit(
            "(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x (max ?x) :y (option ?y)}))
               (?t :todo/title* ?x) (?t :todo/flag (option ?y)))",
        )
        .await?;
    let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
    rows.sort();
    assert_eq!(rows, [WITH, WITHOUT]);
    Ok(())
}

/// What that refusal says to write, the premise `(text ?y)`, is taken for every one of the rules it refuses.
#[dialog_common::test]
async fn it_takes_what_the_refusal_of_a_missing_field_says_to_write() -> Result<()> {
    for (rule, _) in CONCLUDING {
        for body in OPTIONAL {
            let mut notebook = Notebook::open().await?;
            for document in [DEFINED, TODOS, CONCLUDED] {
                notebook.submit(document).await?;
            }
            let advised = with_body(rule, &format!("{body} (text ?y)"));
            notebook.submit(&advised).await?;
        }
    }
    Ok(())
}

/// The same rules are taken where another premise holds the variable: a read
/// of the relation, a comparison, or a record that is read and names it.
#[dialog_common::test]
async fn it_takes_a_head_that_says_a_field_another_premise_holds() -> Result<()> {
    for (rule, name) in CONCLUDING {
        for body in OPTIONAL {
            for held in [
                "(?t :todo/flag ?y)",
                r#"(?y > "a")"#,
                "(?t :todo/raw {:y ?y})",
            ] {
                let mut notebook = Notebook::open().await?;
                for document in [DEFINED, TODOS, CONCLUDED] {
                    notebook.submit(document).await?;
                }
                let rule = with_body(rule, &format!("{body} {held}"));
                notebook.submit(&rule).await?;
                notebook
                    .submit(r#"(assert (t:1 :todo/go! "x")) (assert (t:2 :todo/go! "x"))"#)
                    .await?;
                let rows = notebook
                    .submit(&format!("(select (?t {name} ?v))"))
                    .await?
                    .0;
                assert_eq!(rows.len(), 1, "{rule}: {rows:?}");
                assert!(rows[0].starts_with("(t:1 "), "{rule}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// A rule of the refused form that a peer stored is not set aside: it
/// answers the rows that hold the field, beside every other rule.
#[dialog_common::test]
async fn it_reads_a_stored_rule_whose_head_says_a_field_that_may_be_missing() -> Result<()> {
    for (rule, name) in [CONCLUDING[0], CONCLUDING[2]] {
        let (mut main, other) = Notebook::open_two().await?;
        for document in [DEFINED, TODOS, CONCLUDED] {
            main.submit(document).await?;
        }
        // The peer's rule is one the check takes, less the premise it takes
        // it for: what a release before this check stored.
        let body = "(?t :c/opt {:x ?x :y (option ?y)}) (?r = {:x ?x :y ?y})
                    (?t :todo/flag ?y)";
        let taken = with_body(rule, body);
        let checked = main.check(&taken);
        let mut stored = other.branch.transaction();
        let mut stripped = 0;
        for step in checked.steps() {
            let Step::Deduce(rule) = step else {
                panic!("a rule that derives alone: {step:?}");
            };
            let mut descriptor = rule.canonical_descriptor().expect("a head of writes");
            let when = &mut descriptor.deduce.when;
            let before = when.len();
            when.retain(|premise| {
                !(matches!(premise, Proposition::Attribute(_))
                    && format!("{premise:?}").contains("app.todo/flag"))
            });
            stripped += before - when.len();
            let rule = descriptor.compile()?;
            assert!(matches!(
                rule.clone().strict(),
                Err(TypeError::RequiredHeadFromOptional { .. })
            ));
            stored = stored.assert(rule);
        }
        assert_eq!(stripped, 1, "{taken}");
        stored.commit().publish().perform(&other.operator).await?;
        main.branch
            .set_upstream(&other.branch)
            .perform(&main.operator)
            .await?;
        main.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&main.operator)
            .await?;
        let (rows, diagnostics) = main.submit(&format!("(select (?t {name} ?v))")).await?;
        assert!(diagnostics.is_empty(), "none set aside: {diagnostics:?}");
        assert_eq!(rows.len(), 1, "{name}: {rows:?}");
        assert!(rows[0].starts_with("(t:1 "), "{name}: {rows:?}");
        let unrelated = main.submit("(select (?t :c/opt {:x ?x}))").await?.0;
        assert_eq!(unrelated.len(), 2, "{unrelated:?}");
    }
    Ok(())
}

/// The row follows the field as it is retracted and asserted.
#[dialog_common::test]
async fn it_follows_the_field_as_it_goes_and_comes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit("(concept :c/read :the concept.c/read :as {:x any :y (option text)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :c/opt {:x ?x :y (option ?y)}))")
        .await?;
    notebook
        .submit(r#"(retract (t:1 :todo/flag "f")) (assert (t:2 :todo/flag "g"))"#)
        .await?;
    let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
    rows.sort();
    assert_eq!(
        rows,
        vec![
            r#"(t:1 :c/read {:x "with"})"#,
            r#"(t:2 :c/read {:x "without" :y "g"})"#,
        ]
    );
    Ok(())
}

/// The rules of these concepts are the ones stored without this change:
/// only what they answer changed. A premise that names no layer is stored
/// with `:memory`, and one that elects across every layer with none, so each has
/// an identity.
#[dialog_common::test]
fn it_keeps_the_identity_of_the_rules() -> Result<()> {
    let mut moved = Vec::new();
    for (concept, in_memory, in_every_layer) in [
        (
            "(concept :c/read :the concept.c/read :as {:x any :y (option any)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)})) (?t :c/opt {:x ?x :y (option ?y)}@))",
            "deduce:1:HPXv7dktmWipXbXKxiQr1sce5VeHFs37o4KDL7eE8ium",
            "deduce:1:6kESvHeovUdzyLPfqGy55HbmHLW8HGMqvuc3PGnAKr3F",
        ),
        (
            "(concept :c/read :the concept.c/read :as {:x any :y (option any)}) (rule (deduce (?t :c/read {:x ?x :y (option ?y)}))
                (?t :todo/title ?x@) (?t :todo/flag (option ?y)@))",
            "deduce:1:Avb6rHB3eEsDmncnf125cd1RxjBUeX7VVvmswZk1S5VV",
            "deduce:1:AYCGDNinbMQkPKq2UFxmKPxL4XUHvHRNKYhGwsU6ZSa3",
        ),
    ] {
        for (layer, recorded) in [("", in_memory), (" :in _", in_every_layer)] {
            let defined = DEFINED.replace("(option text)", "(option any)");
            let concept = elects(&defined, &concept.replace('@', layer));
            let analyzer = Analyzer::new()?;
            let checked = compiler::check(
                &analyzer,
                &format!("{defined}\n{concept}"),
            );
            let last = checked
                .steps()
                .iter()
                .filter_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this().to_string()),
                    _ => None,
                })
                .next_back();
            if last.as_deref() != Some(recorded) {
                moved.push(format!("{concept}: {recorded} is {last:?}"));
            }
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
    Ok(())
}

/// An effect installed over facts writes for each of them, a row whose
/// field is missing among them. Woken later it writes for the fact that
/// woke it, and for none that was there.
#[dialog_common::test]
async fn it_writes_for_a_row_missing_the_field_an_effect_reads() -> Result<()> {
    const FIRST: &str = r#"(t:1 :todo/seen {:x "with" :y "f"})"#;
    const SECOND: &str = r#"(t:2 :todo/seen {:x "without"})"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(TODOS).await?;
    let installed = r#"
        (concept :todo/seen :the app.todo/seen :as any)
        (concept :todo/other :the app.todo/other :as text)
        (induce {:on :todo/title :when #{(?t :todo/title ?x) (?t :c/opt {:x ?x :y (option ?y)})
                      (unless (?t :todo/seen _))}
               :assert #{(?t :todo/seen {:x ?x :y (option ?y)})}})"#;
    let third = r#"(t:3 :todo/seen {:x "new"})"#;
    for (submitted, expected) in [
        (installed, &[FIRST, SECOND][..]),
        (r#"(retract (t:2 :todo/seen {:x "without"}))"#, &[FIRST]),
        (r#"(assert (t:3 :todo/other "x"))"#, &[FIRST]),
        (r#"(assert (t:3 :todo/title "new"))"#, &[FIRST, third]),
    ] {
        notebook.submit(submitted).await?;
        let mut rows = notebook.submit("(select (?t :todo/seen ?v))").await?.0;
        rows.sort();
        assert_eq!(rows, expected, "{submitted}");
    }
    Ok(())
}

/// Who does not want an effect to write where the field is missing uninstalls
/// it, or installs in its place one whose body requires the field.
#[dialog_common::test]
async fn it_writes_only_where_the_field_is_once_the_effect_requires_it() -> Result<()> {
    const FIRST: &str = r#"(t:1 :todo/seen {:x "with" :y "f"})"#;
    let effect = |requires: &str| {
        format!(
            "(induce {{:on :todo/title :when #{{(?t :todo/title ?x) (?t :c/opt {{:x ?x :y (option ?y)}}) {requires}
                      (unless (?t :todo/seen _))}}
               :assert #{{(?t :todo/seen {{:x ?x :y (option ?y)}})}}}} @name :app/seen)"
        )
    };
    let wakes = r#"(assert (t:3 :todo/title "new"))"#;
    for replacement in [None, Some(effect("(text ?y)"))] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(DEFINED).await?;
        notebook
            .submit("(concept :todo/seen :the app.todo/seen :as any)")
            .await?;
        let optional = effect("");
        notebook.submit(&optional).await?;
        let told = format!("{DEFINED} (concept :todo/seen :the app.todo/seen :as any) {optional}");
        let checked = compiler::check(&Analyzer::new()?, &told);
        let stored = checked.steps().iter().find_map(|step| match step {
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        });
        let stored = stored.expect("the effect is a rule");
        notebook.submit(&format!("(uninstall {stored})")).await?;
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

/// A rule that names a member that may be missing and concludes without it
/// keeps the record that lacks it, as a select of the same read does, whether
/// it reads the last value or every one. A member of another type is no such
/// record to either.
#[dialog_common::test]
async fn it_concludes_of_a_record_without_a_member_it_does_not_say() -> Result<()> {
    for relation in [":c/a", ":c/a*"] {
        for members in [
            "{:n ?v :m (option (text ?w))}",
            "{:n ?v :m (option ?w)}",
            "{:n (integer ?v) :m (option (text ?w))}",
        ] {
            let mut notebook = Notebook::open().await?;
            let read = format!("(?x {relation} {members})");
            notebook
                .submit(&format!(
                    "(concept :c/a :the xyz.c/a :as any)
                     (concept :o/v :the xyz.o/v :as any)
                     (assert (c:1 {relation} {{:n 2}}))
                     (assert (c:2 {relation} {{:n 3 :m \"t\"}}))
                     (assert (c:3 {relation} {{:n 4 :m :k}}))
                     (rule (deduce (?x :o/v* ?v)) {read})"
                ))
                .await?;
            let another = members.contains("(option ?w)");
            let mut expected = vec!["(c:1 :o/v* 2)", "(c:2 :o/v* 3)"];
            expected.extend(another.then_some("(c:3 :o/v* 4)"));
            let mut rows = notebook.submit("(select (?x :o/v* ?v))").await?.0;
            rows.sort();
            assert_eq!(rows, expected, "{read}");
            let selected = notebook.submit(&asking(&read)).await?.0;
            assert_eq!(selected.len(), expected.len(), "{read}: {selected:?}");
        }
    }
    Ok(())
}
