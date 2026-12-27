//! What a check keeps of a document for the documents after it: the
//! shapes it kept and the rules it kept on a branch. A refused document
//! leaves nothing behind, a retracted rule stops counting, and what the
//! check does not know (a rule another analyzer installed, or one that
//! arrived by sync) breaks neither side.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::phase::{Macro, Refusal};
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Checked, Error, Step, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Boards and the claims a rule reading their view needs.
const CLAIMS: &str = r#"
(claim :board/name :the app.board/name :as text)
(claim :list/board :the app.list/board :as entity)
(claim :list/name :the app.list/name :as text)
(claim :board/view :the app.board/view :as any)
(claim :board/busy :the app.board/busy :as boolean)"#;

/// The board's view, kept as a shape.
const VIEW: &str = r#"
(deduce (?b :board/view {:name ?bn :lists [... #{{:name ?ln}}]})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln))"#;

/// A rule reading the board's view as stored.
const BUSY: &str = "(deduce (?b :board/busy true) (?b :board/view ?v))";

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

/// The first refusal of `checked`.
fn refusal(checked: &Checked) -> Option<Error> {
    checked
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone())
}

/// A relation a kept rule reads as stored is refused as a shape
/// (`ShapeError::Stored`), and the refusal says to retract that rule
/// first: once it is retracted, the same document is kept as a shape.
#[dialog_common::test]
fn it_keeps_a_shape_once_the_rule_reading_it_as_stored_is_retracted() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let busy = checked(&mut analyzer, &format!("{CLAIMS}\n{BUSY}"))?;
    let rule = busy
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        })
        .context("the rule reading the view")?;
    let refused = check(&analyzer, VIEW);
    analyzer.applied(&refused);
    assert!(
        matches!(
            &refusal(&refused),
            Some(Error::Shape(ShapeError::Stored { .. }))
        ),
        "{:?}",
        refusal(&refused)
    );
    assert!(refused.steps().is_empty(), "nothing is installed");
    checked(&mut analyzer, &format!("(retract {rule})"))?;
    let kept = checked(&mut analyzer, VIEW)?;
    assert!(
        kept.steps()
            .iter()
            .any(|step| matches!(step, Step::Shaped(_))),
        "kept as a shape once the rule is retracted"
    );
    Ok(())
}

/// A form checked form by form that the check foresaw as a shape, and
/// then refused, leaves no shape behind: a later select of its relation
/// is no subscription of it. The list view reads the card's view to
/// filter by, which is refused (`ShapeError::Filtered`) once the card's
/// view, written after it, is known as a shape.
#[dialog_common::test]
fn it_keeps_no_shape_of_a_form_refused_after_it_was_foreseen() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let document = r#"
(claim :card/name :the app.card/name :as text)
(claim :card/view :the app.card/view :as {:html any})
(claim :list/name :the app.list/name :as text)
(claim :list/item* :the app.list/item :as entity)
(claim :card/title :the app.card/title :as text)
(claim :list/view :the app.list/view :as any)
(deduce (?l :list/view {:items [... #{{:title ?t}}]})
  (?l :list/name _)
  (?l :list/item* ?i)
  (?i :card/view {:html ?h})
  (?i :card/title ?t))
(view/html (?s :card/view ?h) (?s :card/name ?n) (?h = [:p ?n]))"#;
    let checked = check_forms(&analyzer, document);
    analyzer.applied(&checked);
    let refusals: Vec<Option<Error>> = checked
        .refusals()
        .map(|diagnostic| diagnostic.refusal.clone())
        .collect();
    assert!(
        matches!(
            refusals.as_slice(),
            [Some(Error::Shape(ShapeError::Filtered { relation, .. }))] if relation == "app.card/view"
        ),
        "{refusals:?}"
    );
    let select = check(&analyzer, "(select (l:1 :list/view ?v))");
    assert!(
        !select
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Subscribed(_))),
        "no shape of the refused rule is kept: {:?}",
        select.steps()
    );
    Ok(())
}

/// A rule another analyzer installed on the branch, as one that arrived
/// by sync is, reads the board's view as stored; a document checked by
/// an analyzer that does not know of it keeps the view as a shape.
/// Neither breaks: the view answers its value, and the rule reads
/// nothing stored of the view, so it answers nothing, without an error.
#[dialog_common::test]
async fn it_breaks_neither_a_shape_nor_a_rule_it_did_not_know_reads_it() -> Result<()> {
    let mut opened = Notebook::open_branches(&["main", "main"])
        .await?
        .into_iter();
    let (Some(mut theirs), Some(mut ours)) = (opened.next(), opened.next()) else {
        bail!("two notebooks");
    };
    theirs.submit(&format!("{CLAIMS}\n{BUSY}")).await?;
    ours.submit(&format!("{CLAIMS}\n{VIEW}")).await?;
    ours.submit(
        r#"(assert (b:1 :board/name "Home"))
           (assert (l:1 :list/board b:1 :list/name "To do"))"#,
    )
    .await?;
    theirs.branch.refresh(&theirs.operator).await?;
    let (view, diagnostics) = ours.submit("(select (b:1 :board/view ?v))").await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        view,
        [r#"(b:1 :board/view {:name "Home" :lists [{:name "To do"}]})"#]
    );
    let (busy, diagnostics) = theirs.submit("(select (?b :board/busy ?x))").await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert!(busy.is_empty(), "the rule reads nothing stored: {busy:?}");
    Ok(())
}

/// The board's view, and a rule reading it as stored, checked by the same
/// definitions, are each accepted. Once one has landed the other is out of
/// date, whichever it is, and checked again it is refused: it would leave a
/// rule on the branch that answers nothing.
#[dialog_common::test]
fn it_tells_a_check_from_before_another_document_landed() -> Result<()> {
    let reads_a_shape: fn(&Error) -> bool =
        |error| matches!(error, Error::Unsupported(said) if said.contains("app.board/view"));
    let shapes_what_is_read: fn(&Error) -> bool =
        |error| matches!(error, Error::Shape(ShapeError::Stored { .. }));
    for (first, second, clash) in [
        (VIEW, BUSY, reads_a_shape),
        (BUSY, VIEW, shapes_what_is_read),
    ] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, CLAIMS)?;
        let landing = check(&analyzer, first);
        let waiting = check(&analyzer, second);
        assert!(landing.refusals().next().is_none(), "{first}");
        assert!(waiting.refusals().next().is_none(), "{second}");
        assert!(analyzer.is_current(&landing), "{first}");
        assert!(analyzer.is_current(&waiting), "a check changes nothing");

        analyzer.applied(&landing);
        assert!(!analyzer.is_current(&waiting), "{second}");
        let again = check(&analyzer, second);
        assert!(analyzer.is_current(&again), "{second}");
        assert!(
            refusal(&again).as_ref().is_some_and(clash),
            "{second}: {:?}",
            refusal(&again)
        );
        assert!(again.steps().is_empty(), "nothing is installed");
    }
    Ok(())
}

/// A document of facts and selects defines nothing, so landing it puts no
/// other check out of date. A definition does, and so does its retraction.
#[dialog_common::test]
fn it_keeps_a_check_current_while_only_facts_land() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, CLAIMS)?;
    checked(
        &mut analyzer,
        "(claim :board/tag* :the app.board/tag :as text)",
    )?;
    let waiting = check(&analyzer, VIEW);
    for facts in [
        r#"(assert (b:1 :board/name "Home"))"#,
        r#"(retract (b:1 :board/name "Home"))"#,
        "(select (?b :board/name ?n))",
        "(select (?b :board/tag* (count ?t)))",
        "(select (?b :board/name _) (?b :board/tag* (count ?t)))",
    ] {
        checked(&mut analyzer, facts)?;
        assert!(analyzer.is_current(&waiting), "{facts}");
    }
    let busy = checked(&mut analyzer, BUSY)?;
    assert!(!analyzer.is_current(&waiting), "a rule landed");
    let rule = busy
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        })
        .context("the rule reading the view")?;
    let waiting = check(&analyzer, CLAIMS);
    checked(&mut analyzer, &format!("(retract {rule})"))?;
    assert!(!analyzer.is_current(&waiting), "a rule was retracted");
    Ok(())
}

/// Two copies of one analyzer, each told of another document, are not taken
/// for each other: what one checked is out of date by the other.
#[dialog_common::test]
fn it_tells_the_copies_of_an_analyzer_apart() -> Result<()> {
    let mut one = Analyzer::new()?;
    checked(&mut one, CLAIMS)?;
    let mut other = one.clone();
    let shared = check(&one, "(select (?b :board/name ?n))");
    assert!(other.is_current(&shared), "a copy holds the same");
    checked(&mut one, VIEW)?;
    checked(&mut other, BUSY)?;
    let by_one = check(&one, "(select (?b :board/name ?n))");
    assert!(one.is_current(&by_one));
    assert!(!other.is_current(&by_one));
    Ok(())
}

/// A rule that folds what a select folded before is checked before or after
/// that select landed, and answers alike: what the select asked with is not
/// on the branch, and the rule brings its own.
#[dialog_common::test]
async fn it_answers_a_rule_folding_what_a_select_folded() -> Result<()> {
    let claims = r#"(claim :board/tag* :the app.board/tag :as text)
        (claim :board/tags :the app.board/tags :as {:n any})
        (assert (b:1 :board/tag* "a"))
        (assert (b:1 :board/tag* "b"))"#;
    let select = "(select (?b :board/tag* (count ?n)))";
    let rule = "(concept (?b :board/tags {:n ?n}) (?b :board/tag* (count ?n)))";
    let mut answered = Vec::new();
    for first in ["", select] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(claims).await?;
        if !first.is_empty() {
            notebook.submit(first).await?;
        }
        notebook.submit(rule).await?;
        answered.push(notebook.submit("(select (?b :board/tags ?v))").await?.0);
    }
    assert_eq!(answered[0], ["(b:1 :board/tags {:n 2})"]);
    assert_eq!(answered[1], answered[0]);
    Ok(())
}

/// A macro that writes its form as it is.
#[derive(Debug)]
struct Same;

impl Macro for Same {
    fn word(&self) -> &str {
        "view/same"
    }

    fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal> {
        Ok(form.clone())
    }
}

/// What a host gives an analyzer beside documents, a macro, the policies it
/// reads views under or the commands it serves, puts what was checked
/// without it out of date.
#[dialog_common::test]
fn it_puts_a_check_out_of_date_by_what_a_host_gives() -> Result<()> {
    let analyzer = Analyzer::new()?;
    let waiting = check(&analyzer, "(select (?b :board/name ?n))");
    assert!(analyzer.is_current(&waiting));
    assert!(!analyzer.clone().with_macro(Same)?.is_current(&waiting));
    assert!(
        !analyzer
            .clone()
            .with_policies(dialog_html::policies())
            .is_current(&waiting)
    );
    assert!(
        !analyzer
            .clone()
            .serving(["app.board/reset"])
            .is_current(&waiting)
    );
    Ok(())
}
