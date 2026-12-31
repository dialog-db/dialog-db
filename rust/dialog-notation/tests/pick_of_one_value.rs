//! A premise that elects, `(max ?v)` or `(min ?v)`, of a relation whose
//! name has no star is refused where it is written: a subject holds one
//! value of it, so there is nothing to elect among, and the election
//! counted a value that a concurrent write lost (#1511).

// One writer commits at a time here, so no commit loses its branch's race.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::DeductiveRule;
use dialog_repository::Download;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;

use session::Notebook;

const CLAIMS: &str = "(concept :k/r :the mx.k/r :as integer)
    (concept :k/s :the mx.k/s :as integer)
    (concept :o/m :the mx.o/m :as integer)
    (concept :o/page :the mx.o/page :as {:html any})
    (concept :k/one :the mx.k/one :as {:v integer})
    (rule (deduce (?x :k/one {:v ?v})) (?x :k/s* (max ?v)))";

/// Every form that holds a premise, with `premise` in it, which binds
/// `?v` of `?x`.
fn forms(premise: &str) -> Vec<String> {
    vec![
        asking(&premise),
        format!("(rule (deduce (?x :o/m* ?v)) {premise})"),
        format!(
            "(concept :o/held :the mx.o/held :as {{:v integer}})
                 (rule (deduce (?x :o/held {{:v ?v}})) {premise})"
        ),
        format!(
            "(concept :o/held :the mx.o/held :as {{:v any}})
                 (rule (deduce (?x :o/held {{:v (max ?v)}})) {premise})"
        ),
        format!("(rule (?x :k/s* _) @name :app.k/pick {premise} (assert (?x :o/m* ?v)))"),
        format!("(view/html (?x :o/page [:p ?v]) {premise})"),
        format!("(rule (deduce (?x :o/m* ?v)) (?x :k/s* ?v) (unless {premise}))"),
        format!("(select [?x ?v] (?x :k/s* ?v) (unless {premise}))"),
    ]
}

/// What the check of `document` after [`CLAIMS`] refuses, and whether it
/// keeps a step of it.
fn checked(document: &str) -> Result<(Vec<Error>, bool)> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    assert!(
        claims.diagnostics().is_empty(),
        "{:?}",
        claims.diagnostics()
    );
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    Ok((
        checked
            .diagnostics()
            .iter()
            .filter_map(|diagnostic| diagnostic.refusal.clone())
            .collect(),
        !checked.steps().is_empty(),
    ))
}

#[dialog_common::test]
fn it_refuses_a_pick_of_a_relation_of_one_value_in_every_form() -> Result<()> {
    for word in ["max", "min"] {
        for layer in ["", " :in ?layer", " :in :session", " :in _"] {
            for document in forms(&format!("(?x :k/r ({word} ?v){layer})")) {
                let (errors, kept) = checked(&document)?;
                assert!(
                    matches!(
                        errors.as_slice(),
                        [Error::ElectsOne(_, relation, by)] if relation == ":k/r" && by == word
                    ),
                    "{document}: {errors:?}"
                );
                assert!(!kept, "{document}");
            }
        }
    }
    Ok(())
}

/// A starred relation has every value of a subject to elect among, in a
/// layer or across them.
#[dialog_common::test]
fn it_takes_a_pick_that_has_several_values_in_every_form() -> Result<()> {
    for word in ["max", "min"] {
        for premise in [
            format!("(?x :k/s* ({word} ?v))"),
            format!("(?x :k/s* ({word} ?v) :in _)"),
        ] {
            for document in forms(&premise) {
                let (errors, kept) = checked(&document)?;
                assert!(errors.is_empty(), "{document}: {errors:?}");
                assert!(kept, "{document}");
            }
        }
    }
    Ok(())
}

/// The two branches of one repository, `ours` holding what `theirs`
/// committed.
async fn pulled(ours: &mut Notebook, theirs: &Notebook) -> Result<()> {
    ours.branch
        .set_upstream(&theirs.branch)
        .perform(&ours.operator)
        .await?;
    ours.branch
        .pull(Download::MinimalRanges)
        .perform(&ours.operator)
        .await?;
    ours.branch.refresh(&ours.operator).await?;
    Ok(())
}

/// The rule the refused premise compiled to, which is the rule the same
/// premise over a starred relation compiles to: a release before this one
/// stored it, and so may a peer.
fn stored_before() -> Result<DeductiveRule> {
    let checked = check(
        &Analyzer::new()?,
        "(concept :k/r :the mx.k/r :as integer)
         (concept :o/m :the mx.o/m :as integer)
         (rule (deduce (?x :o/m* ?v)) (?x :k/r* (max ?v)))",
    );
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no rule: {:?}", checked.diagnostics()))
}

#[dialog_common::test]
async fn it_runs_a_peers_rule_that_picks_of_a_relation_of_one_value() -> Result<()> {
    let (mut ours, mut theirs) = Notebook::open_two().await?;
    for notebook in [&mut ours, &mut theirs] {
        notebook.submit(CLAIMS).await?;
    }
    let rule = stored_before()?;
    theirs
        .branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(&theirs.operator)
        .await?;
    ours.submit("(assert (p:1 :k/r 5))").await?;
    pulled(&mut ours, &theirs).await?;
    let (rows, _) = ours.submit("(select (?x :o/m* ?v))").await?;
    assert_eq!(rows, ["(p:1 :o/m* 5)"]);
    let (rows, _) = ours.submit("(select (?x :k/r ?v))").await?;
    assert_eq!(rows, ["(p:1 :k/r 5)"]);
    Ok(())
}

/// What the refusal says to write for the greatest value over several
/// layers answers it, and counts no value a concurrent write lost.
#[dialog_common::test]
async fn it_elects_over_layers_in_a_head() -> Result<()> {
    let (mut ours, mut theirs) = Notebook::open_two().await?;
    for notebook in [&mut ours, &mut theirs] {
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(
                "(concept :k/top :the mx.k/top :as {:v any})
                     (rule (deduce (?x :k/top {:v (max ?v)})) (?x :k/r ?v :in ?layer))",
            )
            .await?;
    }
    ours.submit("(assert (p:1 :k/r 5))").await?;
    theirs.submit("(assert (p:1 :k/r 3))").await?;
    pulled(&mut ours, &theirs).await?;
    for (written, top) in [
        ("(assert (p:1 :k/r 4))", 4),
        ("(assert (p:1 :k/r 1 :in :session))", 4),
        ("(assert (p:1 :k/r 8 :in :session))", 8),
    ] {
        ours.submit(written).await?;
        let (rows, _) = ours.submit("(select (?x :k/top {:v ?v}))").await?;
        assert_eq!(rows, [format!("(p:1 :k/top {{:v {top}}})")], "{written}");
    }
    Ok(())
}

/// Taking the election away and keeping the rest, as the refusal says,
/// reads the layer the pick named.
#[dialog_common::test]
async fn it_reads_the_layer_a_pick_named_once_the_pick_is_taken_away() -> Result<()> {
    let mut ours = Notebook::open().await?;
    ours.submit(CLAIMS).await?;
    ours.submit("(assert (p:1 :k/r 9))").await?;
    ours.submit("(assert (p:1 :k/r 2 :in :session))").await?;
    let (rows, _) = ours.submit("(select (?x :k/r ?v :in :session))").await?;
    assert_eq!(rows, ["(p:1 :k/r 2)"]);
    Ok(())
}

/// The `unless` of a rule takes no concept's record apart: the record is named
/// first, or a `deduce` of the concept stands between the two.
#[dialog_common::test]
fn it_reads_a_pick_over_layers_under_a_rules_unless_through_a_deduce() -> Result<()> {
    let pick = "(concept :k/top :the mx.k/top :as {:v any})
                (rule (deduce (?x :k/top {:v (max ?v)})) (?x :k/r ?v :in ?layer))";
    let (errors, _) = checked(&format!(
        "{pick} (rule (deduce (?x :o/m* ?v)) (?x :k/s* ?v) (unless (?x :k/top {{:v ?v}})))"
    ))?;
    assert!(
        matches!(errors.as_slice(), [Error::NegatedPattern(..)]),
        "{errors:?}"
    );
    let (errors, kept) = checked(&format!(
        "{pick} (rule (deduce (?x :o/m* ?v)) (?x :k/s* ?v)
           (?top = {{:v ?v}}) (unless (?x :k/top ?top)))"
    ))?;
    assert!(errors.is_empty() && kept, "{errors:?}");
    let (errors, kept) = checked(&format!(
        "{pick} (concept :k/most :the mx.k/most :as integer)
         (rule (deduce (?x :k/most* ?v)) (?x :k/top {{:v ?v}}))
         (rule (deduce (?x :o/m* ?v)) (?x :k/s* ?v) (unless (?x :k/most* ?v)))"
    ))?;
    assert!(errors.is_empty() && kept, "{errors:?}");
    Ok(())
}

/// A pick read in the channel is told a name that can be claimed: the `!`
/// is written where a relation is read and never where it is claimed.
#[dialog_common::test]
fn it_names_a_claim_that_can_be_written_for_a_pick_in_the_channel() -> Result<()> {
    let (errors, _) = checked("(select (?x :k/r! (max ?v)))")?;
    let [error @ Error::ElectsOne(..)] = errors.as_slice() else {
        panic!("{errors:?}");
    };
    let said = error.to_string();
    assert!(said.contains("read every value, `:k/r*`"), "{said}");
    assert!(!said.contains("!*"), "{said}");
    let (errors, kept) = checked("(select (?x :k/s*! (max ?v)))")?;
    assert!(errors.is_empty() && kept, "{errors:?}");
    Ok(())
}
