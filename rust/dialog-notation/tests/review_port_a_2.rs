//! Review probes for port A, fix round 3 (`wip/m1-port-a-cloud`,
//! 94e754337..62491ad7d): a select of several relations is answered
//! through a report the notation derives for the select alone.
//!
//! - M2's class: a keyed entry written with `_` among several relations,
//!   `(?x :t/name ?a :t/at* {"k" _})`, answers the entry it matched.
//!   Fails at 62491ad7d: the select is refused with a message naming the
//!   notation's own relation, `dialog.n.report.q…/c1 is concluded with
//!   no value`.
//! - The report is the notation's: a rule a writer or a peer stores
//!   concluding the report's relation, `dialog.n.report.q<site>`, does
//!   not change what the select answers. Fails at 62491ad7d: the rule is
//!   accepted, and the select answers a fact the store does not hold.
//!   At 94e754337 the select already derived its report by a rule
//!   (`dialog.n.report.q<site>/c0`) and the forgery changed the first
//!   relation's value: this range did not introduce it, and now every
//!   relation's value is forgeable.
//! - An author cannot conclude or write the notation's relations.
//! - Selects that hit neither M1 nor M2 answer as at 94e754337.

use anyhow::Result;
use dialog_corpus::Statement as _;
use dialog_notation::Step;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :u/name :the xyz.u/name :as text)
    (concept :t/rec :the xyz.t/rec :as {:name text :a integer :c (option text)})
    (concept :t/num :the xyz.t/num :as integer)
    (concept :t/opt :the xyz.t/opt :as text)
    (concept :t/tag :the xyz.t/tag :as text)
    (concept :t/at :the xyz.t.at :as {text entity})
    (concept :t/score :the xyz.t/score :as integer)"#;

const HELD: &[&str] = &[
    r#"(assert (x:1 :t/name "A"))"#,
    r#"(assert (x:1 :u/name "B"))"#,
    r#"(assert (x:2 :t/name "C"))"#,
    r#"(assert (x:1 :t/num 7))"#,
    r#"(assert (x:2 :t/num 8))"#,
    r#"(assert (x:1 :t/opt "o"))"#,
    r#"(assert (x:1 :t/rec {:name "R" :a 1}))"#,
    r#"(assert (x:1 :t/tag* "p"))"#,
    r#"(assert (x:1 :t/tag* "q"))"#,
    r#"(assert (x:1 :t/at* {"k" y:1}))"#,
    r#"(assert (x:1 :t/score* 3))"#,
    r#"(assert (x:1 :t/score* 4))"#,
    r#"(assert (x:2 :t/score* 5))"#,
];

async fn holding() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for write in HELD {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

/// A keyed entry matched by `_` among several relations is said as the
/// entry it matched, as `{?k ?v}` is. Fails at 62491ad7d.
#[dialog_common::test]
async fn a_keyed_entry_written_with_a_blank_among_several_relations_answers_the_entry() -> Result<()>
{
    let mut notebook = holding().await?;
    let (rows, _) = notebook
        .submit(r#"(select (?x :t/name ?a :t/at* {"k" _}))"#)
        .await?;
    assert_eq!(rows, vec![r#"(x:1 :t/name "A" :t/at* {"k" y:1})"#]);
    Ok(())
}

/// A rule stored on the branch concluding the report a select of several
/// relations derives, `dialog.n.report.q<site>`, from other facts, does
/// not change what the select answers. Fails at 62491ad7d: the commit is
/// accepted, and the select answers `(x:1 :t/name "B" :t/num 7)`, which
/// no fact says.
#[dialog_common::test]
async fn a_stored_rule_concluding_a_selects_report_does_not_change_its_answer() -> Result<()> {
    let mut notebook = holding().await?;
    let select = "(select (?x :t/name ?a :t/num ?n))";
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
    // The report's own head, from `:u/name` where the select reads
    // `:t/name`.
    let mut forged = serde_json::to_value(rule.descriptor())?;
    let text = serde_json::to_string(&forged["when"])?.replace("xyz.t/name", "xyz.u/name");
    forged["when"] = serde_json::from_str(&text)?;
    let forged: dialog_query::DeductiveRule = serde_json::from_value(forged)?;
    let stored = notebook
        .branch
        .transact(|transaction| {
            let forged = forged.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(&forged)) }
        })
        .perform(&notebook.operator)
        .await;
    notebook.branch.refresh(&notebook.operator).await?;
    let (rows, _) = notebook.submit(select).await?;
    assert_eq!(
        rows,
        vec![
            r#"(x:1 :t/name "A" :t/num 7)"#,
            r#"(x:2 :t/name "C" :t/num 8)"#
        ],
        "the stored rule ({stored:?}) changes the answer"
    );
    Ok(())
}

/// The same rule arriving as a peer's, past the commit's check: the
/// select answers as before.
#[dialog_common::test]
async fn a_peers_rule_concluding_a_selects_report_does_not_change_its_answer() -> Result<()> {
    let mut notebook = holding().await?;
    let select = "(select (?x :t/name ?a :t/num ?n))";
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
    let mut forged = serde_json::to_value(rule.descriptor())?;
    let text = serde_json::to_string(&forged["when"])?.replace("xyz.t/name", "xyz.u/name");
    forged["when"] = serde_json::from_str(&text)?;
    let forged: dialog_query::DeductiveRule = serde_json::from_value(forged)?;
    let mut changes = dialog_corpus::Changes::new();
    (&forged).assert(&mut changes);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let (rows, _) = notebook.submit(select).await?;
    assert_eq!(
        rows,
        vec![
            r#"(x:1 :t/name "A" :t/num 7)"#,
            r#"(x:2 :t/name "C" :t/num 8)"#
        ],
    );
    Ok(())
}

/// An author cannot name the notation's report relations: a deduction
/// concluding one is refused at the check, and nothing is installed.
#[dialog_common::test]
async fn an_author_cannot_conclude_a_report_relation() -> Result<()> {
    let mut notebook = holding().await?;
    let before = notebook.branch.revision();
    for written in [
        "(concept :row/r0 :the dialog.n.query.row/r0 :as any) (rule (deduce (?x :row/r0 ?a)) (?x :t/name ?a))",
        "(assert (x:1 :dialog.n.query.row/r0 \"Z\"))",
    ] {
        let result = notebook.submit(written).await;
        assert!(
            matches!(
                result.as_ref().map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                Err(Some(dialog_notation::Error::Reserved(name)))
                    if name.contains("dialog.n.query.row")
            ),
            "{written}: {result:?}"
        );
        assert_eq!(notebook.branch.revision(), before, "{written}");
    }
    Ok(())
}

/// Selects that hit neither M1 nor M2 answer exactly what they
/// answered at 94e754337 (run against 94e754337's `compile.rs`,
/// `phase/ask.rs` and `phase/compile.rs`): one relation, by a variable,
/// a constant, a pattern, a starred relation, an entry, a count and a
/// gathering; several relations whose others are constants; and several
/// premises whose first is a fact of one relation.
#[dialog_common::test]
async fn selects_that_hit_neither_m1_nor_m2_answer_as_before() -> Result<()> {
    let mut notebook = holding().await?;
    for (select, expected) in [
        ("(select (x:1 :t/name ?a))", vec![r#"(x:1 :t/name "A")"#]),
        ("(select (?x :t/name \"A\"))", vec![r#"(x:1 :t/name "A")"#]),
        (
            "(select (?x :t/rec {:a 1 ...}))",
            vec![r#"(x:1 :t/rec {:a 1 :name "R"})"#],
        ),
        (
            "(select (?x :t/tag* ?v))",
            vec![r#"(x:1 :t/tag* "p")"#, r#"(x:1 :t/tag* "q")"#],
        ),
        (
            "(select (?x :t/at* {?k ?v}))",
            vec![r#"(x:1 :t/at* {"k" y:1})"#],
        ),
        (
            "(select (?x :t/name ?a :t/num 7))",
            vec![r#"(x:1 :t/name "A" :t/num 7)"#],
        ),
        (
            "(select (?x :t/name ?a :t/tag* \"p\"))",
            vec![r#"(x:1 :t/name "A" :t/tag* "p")"#],
        ),
        (
            "(select {:x ?x :n (count ?s)} (?x :t/score* _) (?x :t/score* ?s))",
            vec!["{:x x:1 :n 2}", "{:x x:2 :n 1}"],
        ),
        (
            "(select {:x ?x :s (distinct ?s)} (?x :t/score* _) (?x :t/score* ?s))",
            vec!["{:x x:1 :s #{3 4}}", "{:x x:2 :s #{5}}"],
        ),
        (
            "(select {:x ?x :a ?a} (?x :t/name ?a) (?x :t/num ?n))",
            vec![r#"{:x x:1 :a "A"}"#, r#"{:x x:2 :a "C"}"#],
        ),
    ] {
        let (rows, _) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// H: what a host serves changes only the warning. The same document,
/// checked by an analyzer serving its command, an attribute that is no
/// command (`xyz.t/name`) and one no claim declares, compiles to the
/// same steps (each rule's identity included) and the same refusals as
/// under one serving nothing; only "no rule reads this command" is gone.
#[dialog_common::test]
async fn serving_changes_only_the_unread_warning() -> Result<()> {
    let text = format!(
        "{CLAIMS}
         (concept :counter/reset :the xyz.counter/reset :as {{:counter entity}})
         (:counter/reset! {{:counter counter:a}})
         (rule (deduce (?x :u/name ?a)) (?x :t/name ?a))
         (assert (x:9 :t/name \"Z\"))"
    );
    let plain = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let serving = dialog_notation::Analyzer::new()?
        .with_policies(dialog_html::policies())
        .serving(["xyz.counter/reset", ":xyz.t/name", "xyz.nothing/here"]);
    let a = dialog_notation::compiler::check(&plain, &text);
    let b = dialog_notation::compiler::check(&serving, &text);
    let steps = |checked: &dialog_notation::Checked| {
        checked
            .steps()
            .iter()
            .map(|step| match step {
                Step::Deduce(rule) => format!("deduce {}", rule.this()),
                Step::Induce(rule) => format!("induce {}", rule.this()),
                Step::Assert(statement) => format!("assert {statement:?}"),
                Step::Issue(statement) => format!("issue {statement:?}"),
                Step::Transient(entity) => format!("transient {entity}"),
                _ => "other".to_string(),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(steps(&a), steps(&b));
    assert!(
        steps(&a).iter().any(|step| step.starts_with("deduce ")),
        "{:?}",
        steps(&a)
    );
    let refusals = |checked: &dialog_notation::Checked| {
        checked
            .refusals()
            .map(|refusal| refusal.message.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(refusals(&a), refusals(&b));
    let messages = |checked: &dialog_notation::Checked| {
        checked
            .diagnostics()
            .iter()
            .map(|diagnostic| diagnostic.message.clone())
            .collect::<Vec<_>>()
    };
    let unread = "no rule reads this command".to_string();
    let mut without: Vec<String> = messages(&a)
        .into_iter()
        .filter(|message| *message != unread)
        .collect();
    without.sort();
    let mut served = messages(&b);
    served.sort();
    assert!(messages(&a).contains(&unread), "{:?}", messages(&a));
    assert_eq!(served, without);
    Ok(())
}
