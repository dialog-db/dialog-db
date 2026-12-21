//! A document applied by the crate's driver, [`apply`]: one transaction,
//! its forms a sequence for what they read as for what they write.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{
    Analyzer, Applied, ApplyError, Did, Error, Segment, apply, check, check_forms, stage,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims and a command whose rule raises a level.
const CLAIMS: &str = r#"
    (claim (:k/lvl text) :xyz.k/lvl)
    (claim (:n/v integer) :xyz.n/v)
    (claim (:m/tag* text) {:the :xyz.m/tag :cardinality :many})
    (claim (:k/bump {:subject entity}) :xyz.k/bump)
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
        let checked = check(&mut self.analyzer, text);
        apply(&self.branch, &checked, &self.operator).await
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
    let mut document = Document::open().await?;
    let rule = r#"(induce {:when   #{(?t :n/v 3)}
                           :assert #{(?t :m/tag* "seen")}})"#;
    let checked = check(&mut document.analyzer, &format!("{rule} {rule}"));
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

    let checked = check(
        &mut document.analyzer,
        &format!("{assert} {retract} {assert}"),
    );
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
    let checked = check(&mut document.analyzer, &format!("{rule} {rule}"));
    assert_eq!(checked.steps().len(), 1, "{:?}", checked.steps());
    Ok(())
}

/// What each form staged, as `stage` reports it, the forms in order: a
/// declaration stages nothing; an assert is `Asserted`; a select is
/// `Asked`; a rule is `Installed` under its entity; and a rule written
/// again `Repeats` the form it repeats, installed once.
#[dialog_common::test]
async fn it_reports_what_each_form_staged() -> Result<()> {
    let mut document = Document::open().await?;
    let checked = check_forms(
        &mut document.analyzer,
        r#"(claim (:q/v* integer) :xyz.q/v)
           (assert (x:1 :n/v 1))
           (select (?t :m/tag* ?g))
           (induce {:when   #{(?t :n/v 2)}
                    :assert #{(?t :m/tag* "ruled")}})
           (induce {:when   #{(?t :n/v 2)}
                    :assert #{(?t :m/tag* "ruled")}})"#,
    );
    let transaction = document.branch.transaction();
    let (transaction, report) = stage(transaction, &checked, &document.operator).await?;
    let did: Vec<String> = report
        .forms
        .iter()
        .map(|form| {
            let did: Vec<String> = form
                .did
                .iter()
                .map(|did| match did {
                    Did::Asserted(statement) => format!("asserted {:?}", statement.this),
                    Did::Retracted(statement) => format!("retracted {:?}", statement.this),
                    Did::Issued(_) => "issued".into(),
                    Did::Installed(kind, entity) => {
                        format!("installed {kind:?} {}", entity.is_some())
                    }
                    Did::Read => "read".into(),
                    Did::LeftOut(left_out) => format!("left out {}", left_out.len()),
                    Did::Asked => "asked".into(),
                    Did::Repeats(earlier) => format!("same as {earlier}"),
                    Did::Uninstalled(rule) => format!("uninstalled {rule}"),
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
            "0 false: ",
            "1 false: asserted x:1",
            "2 false: asked",
            "3 false: installed Induction true",
            "4 false: same as 3",
        ],
    );
    let _ = transaction;
    Ok(())
}

/// A rule written again in another order is the rule it repeats, as
/// one written again alike is: its premises, its clauses and the fields
/// of its head are a set, and what a rule is does not hang on the order
/// they are written in (#1192). The concept is written again with its
/// premises and its head's fields the other way round, and the rule
/// with its premises and its writes the other way round; each `Repeats`
/// the first, installed once.
#[dialog_common::test]
async fn it_reports_a_rule_written_again_in_another_order_as_a_repeat() -> Result<()> {
    let mut document = Document::open().await?;
    let checked = check_forms(
        &mut document.analyzer,
        r#"(claim (:q/a integer) :xyz.q/a)
           (claim (:q/b integer) :xyz.q/b)
           (concept (?x :q/both {:a ?a :b ?b})
             (?x :q/a ?a) (?x :q/b ?b))
           (concept (?x :q/both {:b ?b :a ?a})
             (?x :q/b ?b) (?x :q/a ?a))
           (induce {:when   #{(?t :q/a 2) (?t :q/b 3)}
                    :assert #{(?t :q/a 4) (?t :q/b 5)}})
           (induce {:when   #{(?t :q/b 3) (?t :q/a 2)}
                    :assert #{(?t :q/b 5) (?t :q/a 4)}})"#,
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let transaction = document.branch.transaction();
    let (transaction, report) = stage(transaction, &checked, &document.operator).await?;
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
    assert_eq!(repeats, vec![(3, 2), (5, 4)]);
    let installed = |at: usize| {
        report.forms[at]
            .did
            .iter()
            .filter(|did| matches!(did, Did::Installed(..)))
            .count()
    };
    assert_eq!((installed(3), installed(5)), (0, 0));
    assert!(installed(2) > 0 && installed(4) > 0);
    let _ = transaction;
    Ok(())
}

/// The rule two copies of one rule are staged as, by `check_forms`
/// then `stage`, the first copy described `first` and the second
/// `second`: what each form did, and the description the rule is given.
async fn copies(first: &str, second: &str) -> Result<(Vec<Vec<Did>>, Vec<String>)> {
    let rule = "(induce {:when #{(?t :q/a 2)} :assert #{(?t :q/a 4)}})";
    let mut document = Document::open().await?;
    let checked = check_forms(
        &mut document.analyzer,
        &format!("(claim (:q/a integer) :xyz.q/a)\n{first}{rule}\n{second}{rule}"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let transaction = document.branch.transaction();
    let (_, report) = stage(transaction, &checked, &document.operator).await?;
    let described = report
        .forms
        .iter()
        .flat_map(|form| form.did.iter())
        .filter_map(|did| match did {
            Did::Asserted(statement) => Some(format!("{:?}", statement.with)),
            _ => None,
        })
        .collect();
    Ok((
        report.forms.into_iter().map(|form| form.did).collect(),
        described,
    ))
}

/// A rule written twice, one copy described by the comment above it
/// and one not, is described, whichever copy comes first: an absent
/// description gives way to one said (#1196). The second copy repeats
/// the first, and the rule is installed once and described once.
#[dialog_common::test]
async fn it_keeps_the_description_of_either_copy_of_a_rule() -> Result<()> {
    for (first, second) in [("", "; Says why.\n"), ("; Says why.\n", "")] {
        let (did, described) = copies(first, second).await?;
        assert!(
            matches!(did[2].as_slice(), [Did::Repeats(1)]),
            "{first:?} then {second:?}: {did:?}"
        );
        assert_eq!(
            described.len(),
            1,
            "{first:?} then {second:?}: {described:?}"
        );
        assert!(
            described[0].contains("Says why."),
            "{first:?} then {second:?}: {described:?}"
        );
    }
    Ok(())
}

/// Two copies of a rule that say one description are a plain repeat.
#[dialog_common::test]
async fn it_repeats_a_rule_written_again_with_its_description() -> Result<()> {
    let (did, described) = copies("; Says why.\n", "; Says why.\n").await?;
    assert!(matches!(did[2].as_slice(), [Did::Repeats(1)]), "{did:?}");
    assert_eq!(described.len(), 1, "{described:?}");
    Ok(())
}

/// Two copies of a rule that say two descriptions are refused at the
/// check, `Error::Redescribed`, alike in either order: a rule has one
/// description, and which copy comes first does not choose it (#1196).
/// Nothing of the refused copy is staged.
#[dialog_common::test]
async fn it_refuses_a_rule_written_again_with_another_description_alike_in_either_order()
-> Result<()> {
    let rule = "(induce {:when #{(?t :q/a 2)} :assert #{(?t :q/a 4)}})";
    let mut said = Vec::new();
    for (first, second) in [("; One.\n", "; Two.\n"), ("; Two.\n", "; One.\n")] {
        let mut document = Document::open().await?;
        let checked = check_forms(
            &mut document.analyzer,
            &format!("(claim (:q/a integer) :xyz.q/a)\n{first}{rule}\n{second}{rule}"),
        );
        let refusals: Vec<_> = checked.refusals().collect();
        let [refusal] = refusals.as_slice() else {
            panic!("{first:?} then {second:?}: {refusals:?}");
        };
        assert!(
            matches!(&refusal.refusal, Some(Error::Redescribed(..))),
            "{first:?} then {second:?}: {refusal:?}"
        );
        assert!(
            matches!(refusal.path.first(), Some(Segment::Item(2))),
            "{refusal:?}"
        );
        let transaction = document.branch.transaction();
        let (_, report) = stage(transaction, &checked, &document.operator).await?;
        assert!(report.forms[2].did.is_empty(), "{:?}", report.forms[2]);
        said.push(refusal.message.clone());
    }
    assert_eq!(said[0], said[1]);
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
    let checked = check(&mut document.analyzer, text);
    let (transaction, report) =
        stage(document.branch.transaction(), &checked, &document.operator).await?;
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

    let checked = check_forms(&mut document.analyzer, text);
    let (transaction, report) =
        stage(document.branch.transaction(), &checked, &document.operator).await?;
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
        &mut document.analyzer,
        r#"(assert (x:7 :n/v 1))
           (induce {:when   #{(?t :n/v 1)}
                    :assert #{(?t :m/tag* "stacked")}})"#,
    );
    let (transaction, report) = stage(stack.transaction(), &checked, &document.operator).await?;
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
        &mut document.analyzer,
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
    let applied = apply(&document.branch, &checked, &document.operator).await?;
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
