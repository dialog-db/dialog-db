//! A document applied by the crate's driver, [`apply`]: one transaction,
//! its forms a sequence for what they read as for what they write.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Applied, ApplyError, Did, apply, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims and a command whose rule raises a level.
const CLAIMS: &str = r#"
    (concept :k/lvl :the xyz.k/lvl :as text)
    (concept :n/v :the xyz.n/v :as integer)
    (concept :m/tag :the xyz.m/tag :as text)
    (concept :k/bump :the xyz.k/bump :as {:subject entity})
    (induce {:when   #{(_ :k/bump! {:subject ?t})}
             :assert #{(?t :k/lvl "high")}})"#;

/// A branch, the analyzer that read what was applied to it, and who
/// applies.
struct Document {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    analyzer: Analyzer,
}

impl Document {
    async fn open() -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut document = Document {
            operator,
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
        };
        document.apply(CLAIMS).await?;
        Ok(document)
    }

    async fn apply(&mut self, text: &str) -> Result<Applied, ApplyError> {
        let checked = check(&self.analyzer, text);
        let applied = apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await?;
        Ok(applied)
    }

    /// What `select` answers, each as text, sorted.
    async fn answers(&mut self, select: &str) -> Result<Vec<String>> {
        let mut answers = rows(self.apply(select).await?)?;
        answers.sort();
        Ok(answers)
    }
}

/// Every row the forms of `applied` that ask answer, as text, in the
/// order asked, refused where a form was not answered.
fn rows(applied: Applied) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for form in applied.answers.forms {
        let rows = form.answered?;
        all.extend(rows.iter().map(ToString::to_string));
    }
    Ok(all)
}

/// A command a document issues lands at commit, firing the rule that
/// reads it so the rule's write is there after commit.
#[dialog_common::test]
async fn it_lands_what_a_command_makes_at_commit() -> Result<()> {
    let mut document = Document::open().await?;
    document.apply(r#"(assert (x:1 :k/lvl "low"))"#).await?;
    document.apply("(:k/bump! {:subject x:1})").await?;
    assert_eq!(
        document.answers("(select (?t :k/lvl ?l))").await?,
        vec![r#"(x:1 :k/lvl "high")"#]
    );
    Ok(())
}

/// A select is answered after the commit, from what the whole document
/// left, wherever it stands in it.
#[dialog_common::test]
async fn it_answers_a_select_from_what_the_whole_document_left() -> Result<()> {
    let mut document = Document::open().await?;
    let applied = document
        .apply(
            r#"(assert (x:1 :k/lvl "a"))
               (select (?t :k/lvl ?l))
               (assert (x:2 :k/lvl "b"))"#,
        )
        .await?;
    let mut answers = rows(applied)?;
    answers.sort();
    assert_eq!(answers, vec![r#"(x:1 :k/lvl "a")"#, r#"(x:2 :k/lvl "b")"#]);
    Ok(())
}

/// A document refused is applied not at all, and says its first
/// refusal.
#[dialog_common::test]
async fn it_applies_nothing_of_a_refused_document() -> Result<()> {
    let mut document = Document::open().await?;
    let before = document.branch.revision();
    let refused = document
        .apply(r#"(assert (x:1 :k/lvl "a")) (assert (x:2 :k/nope "b"))"#)
        .await;
    assert!(
        matches!(&refused, Err(ApplyError::Refused(diagnostic)) if diagnostic.refusal.is_some()),
        "{refused:?}"
    );
    assert_eq!(document.branch.revision(), before);
    assert_eq!(
        document.answers("(select (?t :k/lvl ?l))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// A rule written twice is installed once, as installing it again would
/// change nothing.
#[dialog_common::test]
async fn it_installs_a_rule_written_twice_once() -> Result<()> {
    let document = Document::open().await?;
    let rule = r#"(induce {:when   #{(?t :n/v 3)}
                           :assert #{(?t :m/tag* "seen")}})"#;
    let checked = check(&document.analyzer, &format!("{rule} {rule}"));
    assert_eq!(checked.steps().len(), 1, "{:?}", checked.steps());
    Ok(())
}

/// A write written again in a document is a write again: each runs in
/// its place in the sequence. An assert, a retract and the same assert
/// leave the claim, a retract and an assert leave it, an assert and a
/// retract leave nothing, and so do an assert, a retract, the assert
/// and the retract again; written across documents they run the same.
/// An `induce` with premises is a rule: written twice, it is installed
/// once, as installing it again would change nothing.
#[dialog_common::test]
async fn it_runs_a_write_written_again_in_its_place() -> Result<()> {
    let mut document = Document::open().await?;
    let assert = "(assert (x:1 :n/v 1))";
    let retract = "(retract (x:1 :n/v 1))";
    let select = "(select (x:1 :n/v ?v))";
    let held = vec!["(x:1 :n/v 1)".to_string()];
    let none = Vec::<String>::new();

    let checked = check(&document.analyzer, &format!("{assert} {retract} {assert}"));
    assert_eq!(checked.steps().len(), 3, "{:?}", checked.steps());
    document
        .apply(&format!("{assert} {retract} {assert}"))
        .await?;
    assert_eq!(document.answers(select).await?, held);

    document.apply(&format!("{retract} {assert}")).await?;
    assert_eq!(document.answers(select).await?, held);

    document.apply(&format!("{assert} {retract}")).await?;
    assert_eq!(document.answers(select).await?, none);

    document
        .apply(&format!("{assert} {retract} {assert} {retract}"))
        .await?;
    assert_eq!(document.answers(select).await?, none);

    for (writes, after) in [
        ([assert, retract, assert], &held),
        ([retract, assert, retract], &none),
    ] {
        for write in writes {
            document.apply(write).await?;
        }
        assert_eq!(&document.answers(select).await?, after, "{writes:?}");
    }

    let rule = r#"(induce {:when   #{(?t :n/v 1)}
                           :assert #{(?t :m/tag* "seen")}})"#;
    let checked = check(&document.analyzer, &format!("{rule} {rule}"));
    assert_eq!(checked.steps().len(), 1, "{:?}", checked.steps());
    Ok(())
}

/// A select written again repeats the first one written alike, not
/// another that comes to the same rule and names another claim of the
/// attribute.
#[dialog_common::test]
async fn it_reports_the_select_a_select_repeats() -> Result<()> {
    let folded = [
        "(select (?t :o/m (max ?v)) (?t :q/v* ?v))",
        "(select (?t :o/again (max ?v)) (?t :q/v* ?v))",
    ];
    let plain = ["(select (?t :o/m ?v))", "(select (?t :o/again ?v))"];
    for [m, again] in [folded, plain] {
        for (forms, expected) in [
            (vec![m, again, again], vec![(2, 1)]),
            (vec![again, m, again, m], vec![(2, 0), (3, 1)]),
        ] {
            let mut document = Document::open().await?;
            let claims = check_forms(
                &document.analyzer,
                "(concept :q/v :the xyz.q/v :as integer)
                 (concept :o/m :the xyz.o/m :as integer)
                 (concept :o/again :the xyz.o/m :as integer)",
            );
            document.analyzer.applied(&claims);
            let checked = check_forms(&document.analyzer, &forms.join(" "));
            let transaction = document.branch.transaction();
            let (_, report) = stage(
                transaction,
                &document.analyzer,
                &checked,
                &document.operator,
            )
            .await?;
            let repeats: Vec<(usize, usize)> = report
                .forms
                .iter()
                .flat_map(|form| {
                    form.did.iter().filter_map(|did| match did {
                        Did::Repeats(earlier) => Some((form.form, *earlier)),
                        _ => None,
                    })
                })
                .collect();
            assert_eq!(repeats, expected, "{forms:?}");
        }
    }
    Ok(())
}

/// What each form staged, as `stage` reports it, the forms in order: a
/// declaration stages nothing; an assert is `Asserted`; a select is
/// `Asked`; a rule is `Installed` under its entity; and a rule written
/// again `Repeats` the form it repeats, installed once.
#[dialog_common::test]
async fn it_reports_what_each_form_staged() -> Result<()> {
    let document = Document::open().await?;
    let checked = check_forms(
        &document.analyzer,
        r#"(concept :q/v :the xyz.q/v :as integer)
           (assert (x:1 :n/v 1))
           (select (?t :m/tag* ?g))
           (induce {:when   #{(?t :n/v 2)}
                    :assert #{(?t :m/tag* "ruled")}})
           (induce {:when   #{(?t :n/v 2)}
                    :assert #{(?t :m/tag* "ruled")}})"#,
    );
    let transaction = document.branch.transaction();
    let (transaction, report) = stage(
        transaction,
        &document.analyzer,
        &checked,
        &document.operator,
    )
    .await?;
    let did: Vec<String> = report
        .forms
        .iter()
        .map(|form| {
            let did: Vec<String> = form
                .did
                .iter()
                .map(|did| match did {
                    Did::Asserted(statement) => format!("asserted {:?}", statement.this),
                    Did::Claimed(claim) => format!("claimed {}", claim.name),
                    Did::Related(meta) => format!("said {} of {}", meta.the, meta.of),
                    Did::Retracted(statement) => format!("retracted {:?}", statement.this),
                    Did::NotStored(statement) => format!("not stored {:?}", statement.this),
                    Did::NotLast(statement) => format!("not last {:?}", statement.this),
                    Did::Issued(_) => "issued".into(),
                    Did::Installed(kind, entity) => {
                        format!("installed {kind:?} {}", entity.is_some())
                    }
                    Did::Read => "read".into(),
                    Did::LeftOut(left_out) => format!("left out {}", left_out.len()),
                    Did::Asked => "asked".into(),
                    Did::Repeats(earlier) => format!("same as {earlier}"),
                    Did::Uninstalled(rule) => format!("uninstalled {rule}"),
                    Did::NoRule(rule) => format!("no rule {rule}"),
                    Did::Shaped => "shaped".into(),
                    Did::Strayed(rule, stray) => format!("strayed {rule} {stray:?}"),
                    Did::Revoked { rules, .. } => format!("revoked {}", rules.len()),
                })
                .collect();
            format!(
                "{} {}: {}",
                form.form,
                form.refused.is_some(),
                did.join(", ")
            )
        })
        .collect();
    assert_eq!(
        did,
        vec![
            "0 false: claimed q/v",
            "1 false: asserted x:1",
            "2 false: asked",
            "3 false: installed Induction true",
            "4 false: same as 3",
        ],
    );
    let _ = transaction;
    Ok(())
}

/// `stage` never commits, and a document checked whole and refused
/// stages nothing: every form is reported refused, and the transaction,
/// committed, leaves the branch at its revision. A document checked
/// form by form stages the forms that were not refused.
#[dialog_common::test]
async fn it_stages_nothing_of_a_refused_document_and_what_check_forms_kept() -> Result<()> {
    let mut document = Document::open().await?;
    let before = document.branch.revision();
    let text = r#"(assert (x:1 :k/lvl "a")) (assert (x:2 :k/nope "b"))"#;
    let checked = check(&document.analyzer, text);
    document.analyzer.applied(&checked);
    let (transaction, report) = stage(
        document.branch.transaction(),
        &document.analyzer,
        &checked,
        &document.operator,
    )
    .await?;
    assert!(
        report
            .forms
            .iter()
            .all(|form| form.refused.is_some() && form.did.is_empty()),
        "{report:?}"
    );
    transaction
        .commit()
        .publish()
        .perform(&document.operator)
        .await?;
    document.branch.refresh(&document.operator).await?;
    assert_eq!(document.branch.revision(), before);

    let checked = check_forms(&document.analyzer, text);
    let (transaction, report) = stage(
        document.branch.transaction(),
        &document.analyzer,
        &checked,
        &document.operator,
    )
    .await?;
    assert!(report.forms[0].refused.is_none() && report.forms[1].refused.is_some());
    transaction
        .commit()
        .publish()
        .perform(&document.operator)
        .await?;
    document.branch.refresh(&document.operator).await?;
    assert_eq!(
        document.answers("(select (?t :k/lvl ?l))").await?,
        vec![r#"(x:1 :k/lvl "a")"#]
    );
    Ok(())
}

/// A document staged into a stack's transaction lands at the stack's
/// commit and fires rules installed alongside its writes.
#[dialog_common::test]
async fn it_stages_a_document_into_a_stacks_transaction() -> Result<()> {
    let mut document = Document::open().await?;
    let stack = document.branch.stack().perform(&document.operator).await?;
    let checked = check(
        &document.analyzer,
        r#"(assert (x:7 :n/v 1))
           (induce {:when   #{(?t :n/v 1)}
                    :assert #{(?t :m/tag* "stacked")}})"#,
    );
    let (transaction, report) = stage(
        stack.transaction(),
        &document.analyzer,
        &checked,
        &document.operator,
    )
    .await?;
    assert!(
        matches!(report.forms[0].did.as_slice(), [Did::Asserted(_)]),
        "{report:?}"
    );
    assert!(
        matches!(report.forms[1].did.as_slice(), [Did::Installed(_, _)]),
        "{report:?}"
    );
    transaction
        .commit()
        .publish()
        .perform(&document.operator)
        .await?;
    document.branch.refresh(&document.operator).await?;
    assert_eq!(
        document.answers("(select (?t :m/tag* ?g))").await?,
        vec![r#"(x:7 :m/tag* "stacked")"#]
    );
    Ok(())
}

/// Each form that asks has an answer of its own: a select that fails as
/// it is evaluated says so in its entry, and the select after it is
/// answered still, each entry naming its form as the report does. No
/// document makes a select fail at evaluation today (see `told` in
/// `src/live.rs`), so the first select's query is given no terms here,
/// which Dialog-DB refuses as it evaluates.
#[dialog_common::test]
async fn it_answers_each_form_apart_so_one_failing_hides_no_other() -> Result<()> {
    let mut document = Document::open().await?;
    let mut checked = check(
        &document.analyzer,
        r#"(assert (x:1 :k/lvl "a"))
           (select (?t :k/lvl ?l))
           (select (x:1 :k/lvl ?l))"#,
    );
    let Some(dialog_notation::Step::Query(query)) = checked
        .steps_mut()
        .iter_mut()
        .find(|step| matches!(step, dialog_notation::Step::Query(_)))
    else {
        panic!("no query: {:?}", checked.step_forms());
    };
    query.select.terms = dialog_query::Parameters::new();
    let applied = apply(
        &mut document.analyzer,
        &document.branch,
        &checked,
        &document.operator,
    )
    .await?;
    let forms: Vec<usize> = applied.answers.forms.iter().map(|form| form.form).collect();
    assert_eq!(forms, vec![1, 2]);
    assert!(
        matches!(
            &applied.answers.forms[0].answered,
            Err(dialog_notation::live::LiveError::Evaluation(_))
        ),
        "{:?}",
        applied.answers.forms[0].answered
    );
    let Ok(rows) = &applied.answers.forms[1].answered else {
        panic!("{:?}", applied.answers.forms[1].answered);
    };
    assert_eq!(
        rows.iter().map(ToString::to_string).collect::<Vec<_>>(),
        vec![r#"(x:1 :k/lvl "a")"#]
    );
    Ok(())
}

/// Selects are read side by side, more of them here than are read at once,
/// plain ones and views whose fold is laid while they are read, and the
/// answers are each form's own, in the order written, with the failure of
/// the one that fails.
#[dialog_common::test]
async fn it_answers_many_forms_each_its_own_in_the_order_written() -> Result<()> {
    const ASKED: usize = 150;
    const FAILING: usize = 40;
    let mut document = Document::open().await?;
    let mut text = String::from(
        "(concept :x/line :the xyz.x/line :as {:html any})
         (view/html (?t :x/line ?line) (?t :m/tag* _) (?t :m/tag* (count ?n)) (?line = [:li ?n]))",
    );
    for at in 0..ASKED {
        text.push_str(&format!(r#" (assert (x:{at} :m/tag* "t{at}"))"#));
    }
    for at in 0..ASKED {
        text.push_str(&match at % 3 {
            0 => format!(" (select (x:{at} :x/line {{:html ?line}}))"),
            _ => format!(" (select (x:{at} :m/tag* ?tag))"),
        });
    }
    let mut checked = check(&document.analyzer, &text);
    assert_eq!(checked.refusals().next(), None);
    let failing = checked
        .steps_mut()
        .iter_mut()
        .filter_map(|step| match step {
            dialog_notation::Step::Query(query) => Some(query),
            _ => None,
        })
        .nth(FAILING);
    let Some(query) = failing else {
        panic!("fewer queries than {FAILING}");
    };
    query.select.terms = dialog_query::Parameters::new();
    let applied = apply(
        &mut document.analyzer,
        &document.branch,
        &checked,
        &document.operator,
    )
    .await?;
    let forms: Vec<usize> = applied.answers.forms.iter().map(|form| form.form).collect();
    assert_eq!(forms, Vec::from_iter(ASKED + 2..2 * ASKED + 2));
    // Two of every three selects are plain, the second of each three first.
    let failed = FAILING / 2 * 3 + 1 + FAILING % 2;
    for (at, form) in applied.answers.forms.iter().enumerate() {
        if at == failed {
            assert!(
                matches!(
                    &form.answered,
                    Err(dialog_notation::live::LiveError::Evaluation(_))
                ),
                "{at}: {:?}",
                form.answered
            );
            continue;
        }
        let Ok(rows) = &form.answered else {
            panic!("{at}: {:?}", form.answered);
        };
        let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
        let expected = match at % 3 {
            0 => format!("(x:{at} :x/line {{:html [:li 1]}})"),
            _ => format!(r#"(x:{at} :m/tag* "t{at}")"#),
        };
        assert_eq!(rows, vec![expected]);
    }
    Ok(())
}
