//! No older spelling is accepted (milestone 1.2, criterion 4b): each row,
//! L1 to L19, of the inventory of older spellings
//! (`design/notation-handoff/track-legacy-spellings.md`) is refused at the
//! check, as an unknown form or by the ordinary rule it breaks, never by a
//! refusal written for it.
//!
//! This is the one file written in the older spellings: each case feeds
//! one in. Where the refusal is not `Unknown`, the case shows the ordinary
//! rule by refusing a form no notation ever had, `frob`, in the same place
//! with the same variant. A refused document applies nothing: each case
//! is submitted beside a write, and neither is on the branch afterwards.

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What every case is written against, in the agreed spelling.
const CLAIMS: &str = r#"
(concept :todo/title :the xyz.todo/title :as text)
(concept :todo/list :the xyz.todo/list :as entity)
(concept :todo/count :the xyz.todo/count :as natural)
(concept :todo/at :the xyz.todo/at :as text)
(concept :todo/rows :the xyz.todo/rows :as {:html any})
(concept :todo/add :the xyz.todo/add :as {:title text})
(concept :todo/item :the xyz.todo/item :as {:title text})
(rule (deduce (?t :todo/item {:title ?x})) (?t :todo/title ?x))
"#;

/// A write in the agreed spelling, submitted with each case: a refused
/// document writes it no more than the case.
const BESIDE: &str = r#"(assert (todo:9 :todo/title "beside"))"#;

/// Whether `refusal` says that `form`, as it stands or as a premise, is nothing
/// the notation has.
fn is_none(refusal: &Error, form: &str) -> bool {
    match refusal {
        Error::Unknown(said) => said == form,
        Error::Refused(why) => why.starts_with(&format!("{form} is no fact, formula")),
        _ => false,
    }
}

/// The first refusal of `case`, checked after `CLAIMS`, and submitted to
/// a branch holding `CLAIMS` beside `BESIDE`; `written`, a select of
/// what the case would write were it accepted, answers nothing after,
/// and neither does a select of what `BESIDE` writes.
async fn refused(case: &str, written: &str) -> Result<Error> {
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{case}"));
    let refusal = checked
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone())
        .ok_or_else(|| anyhow!("{case} is accepted at the check"))?;
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let submitted = notebook.submit(&format!("{BESIDE}\n{case}")).await;
    let error = submitted
        .err()
        .ok_or_else(|| anyhow!("{case} is applied"))?;
    anyhow::ensure!(
        error.downcast_ref::<Error>() == Some(&refusal),
        "{case}: applied refused as {error:#}, checked as {refusal:?}"
    );
    for select in ["(todo:9 :todo/title ?x)", written] {
        let (rows, _) = notebook.submit(select).await?;
        anyhow::ensure!(rows.is_empty(), "{case} wrote {rows:?}");
    }
    Ok(refusal)
}

/// A select of the to-do titles, for a case that writes no title.
const TITLES: &str = "(?t :todo/title ?x)";

/// L1: the older concept head, a read of its fields, a read of a concept as a
/// record call, and a write through an older concept.
#[dialog_common::test]
async fn it_refuses_the_older_concept_head_and_its_reads_and_writes() -> Result<()> {
    for (case, unknown) in [
        (
            "(rule (deduce (todo {:of ?t :title ?x})) (?t :todo/title ?x))",
            "(rule (deduce (todo {:of ?t :title ?x})) (?t :todo/title ?x))",
        ),
        (
            "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (todo {:of ?t :title ?x}))",
            "(todo {:of ?t :title ?x})",
        ),
        ("(todo {:of ?t :title ?x})", "(todo {:of ?t :title ?x})"),
        (
            r#"(assert (todo {:of todo:1 :title "x"}))"#,
            r#"(assert (todo {:of todo:1 :title "x"}))"#,
        ),
    ] {
        let refusal = refused(case, TITLES).await?;
        assert!(
            is_none(&refusal, unknown),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L2: a command declared as an older concept whose lines are in the
/// channel.
#[dialog_common::test]
async fn it_refuses_the_older_command_concept() -> Result<()> {
    let case =
        "(rule (deduce (todo/add {:title ?t})) (xyz.todo.add/title {:of _ :is ?t :in :channel}))";
    let refusal = refused(case, TITLES).await?;
    assert!(
        matches!(&refusal, Error::Unknown(form)
            if form == "(rule (deduce (todo/add {:title ?t})) (xyz.todo.add/title {:of _ :in :channel :is ?t}))"),
        "{refusal:?}"
    );
    Ok(())
}

/// L3: the older send, a command applied to a struct of its fields.
#[dialog_common::test]
async fn it_refuses_the_older_send() -> Result<()> {
    let refusal = refused(
        r#"(todo/add {:title "Buy milk"})"#,
        "(?c :todo/add! {:title ?x})",
    )
    .await?;
    assert!(
        matches!(&refusal, Error::Unknown(form) if form == r#"(todo/add {:title "Buy milk"})"#),
        "{refusal:?}"
    );
    Ok(())
}

/// L4: an attribute line with labels, read and written.
#[dialog_common::test]
async fn it_refuses_the_labelled_attribute_line() -> Result<()> {
    for (case, unknown) in [
        (
            "(xyz.todo/title {:of ?t :is ?x :as :text :cardinality :one})",
            "(xyz.todo/title {:of ?t :as :text :cardinality :one :is ?x})",
        ),
        (
            r#"(assert (xyz.todo/title {:of todo:1 :is "x" :as :text :cardinality :one}))"#,
            r#"(assert (xyz.todo/title {:of todo:1 :as :text :cardinality :one :is "x"}))"#,
        ),
    ] {
        let refusal = refused(case, TITLES).await?;
        assert!(
            is_none(&refusal, unknown),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L5: a read of a domain by labels.
#[dialog_common::test]
async fn it_refuses_the_domain_read() -> Result<()> {
    let refusal = refused("(xyz.todo {:of ?t :title ?x})", TITLES).await?;
    assert!(
        matches!(&refusal, Error::Unknown(form) if form == "(xyz.todo {:of ?t :title ?x})"),
        "{refusal:?}"
    );
    Ok(())
}

/// L6: a select of a concept by a struct of its fields.
#[dialog_common::test]
async fn it_refuses_the_positional_select() -> Result<()> {
    let refusal = refused("(todo/item {:of ?t :title ?x})", TITLES).await?;
    assert!(
        matches!(&refusal, Error::Unknown(form) if form == "(todo/item {:of ?t :title ?x})"),
        "{refusal:?}"
    );
    Ok(())
}

/// L7: the older rule about syntax.
#[dialog_common::test]
async fn it_refuses_the_older_rule_about_syntax() -> Result<()> {
    let case = "(rule (?form :syntax-expansion* `(assert ?f)) (?form :syntax-form `(put ?f)))";
    let refusal = refused(case, TITLES).await?;
    assert!(
        matches!(&refusal, Error::Refused(why) if why.contains("concludes nothing")),
        "{refusal:?}"
    );
    Ok(())
}

/// L8: `rule` with a name or a wrapper as its head.
#[dialog_common::test]
async fn it_refuses_the_older_rule() -> Result<()> {
    for (case, why) in [
        (
            "(rule (todo/count-open ?l (count ?t)) (?t :todo/list ?l))",
            "concludes nothing",
        ),
        (
            r#"(rule (assert (todo:1 :todo/title "x")))"#,
            "reads no command and no fact",
        ),
        (
            r#"(rule (retract (todo:9 :todo/title "beside")))"#,
            "reads no command and no fact",
        ),
        (
            "(rule (report (?t :todo/title ?x)) (?t :todo/title ?x))",
            "concludes nothing",
        ),
    ] {
        let refusal = refused(case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Refused(said) if said.contains(why)),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L9: `rule` with a fact as its head, which says neither that it concludes
/// the fact nor that it writes it.
#[dialog_common::test]
async fn it_refuses_rule_with_a_fact_head() -> Result<()> {
    let case = "(rule (?t :todo/count 1) (?t :todo/title ?x))";
    let refusal = refused(case, "(?t :todo/count ?n)").await?;
    assert!(
        matches!(&refusal, Error::Refused(why) if why.contains("concludes nothing")),
        "{refusal:?}"
    );
    Ok(())
}

/// L10: the claim head `(entity :name type)`, refused as any claim that
/// doesn't name its parts.
#[dialog_common::test]
async fn it_refuses_the_entity_claim_head() -> Result<()> {
    for word in ["entity", "frob"] {
        let case = format!("(concept ({word} :grocery/done boolean) :the xyz.grocery/done)");
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Refused(why)
                if why.starts_with(&format!("{case} is no concept"))),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L11: prefix formulas and comparisons, bare and over a struct, an operator nested
/// as a term, and `!=`.
#[dialog_common::test]
async fn it_refuses_prefix_formulas_and_unequal() -> Result<()> {
    for formula in [
        "(== {:of ?n :is 1})",
        "(= ?n 1)",
        "(< ?n 3)",
        "(+ {:of ?n :is ?m :with 1})",
        "(+ ?n 1)",
        r#"(text-concatenate ?x "!" {:is ?y})"#,
    ] {
        let case = format!(
            "(query (deduce (my:row :my/row* [?t ?n])) (?t :todo/count ?n) (?t :todo/title ?x) {formula})"
        );
        let refusal = refused(&case, TITLES).await?;
        assert!(
            is_none(&refusal, formula),
            "{case}: {refusal:?}"
        );
    }
    // An operator where a term stands is no formula, as any call is not.
    for (operator, call) in [("+", "(+ ?n 1)"), ("frob", "(frob ?n)")] {
        let case =
            format!("(query (deduce (my:row :my/row* [?t ?n])) (?t :todo/count ?n) (?m = {call}))");
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Refused(why)
                if why.starts_with(&format!("{call} is not a term: it applies no formula"))
                    && why.contains("`[1 2 3]`") && why.contains("backtick")),
            "{operator}: {refusal:?}"
        );
    }
    // `!=` is a formula the notation does not have, as `frob` is not.
    for operator in ["!=", "frob"] {
        let case = format!(
            "(query (deduce (my:row :my/row* [?t ?n])) (?t :todo/count ?n) (?n {operator} 1))"
        );
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::UnknownFormula(form, name, instead)
                if form == &format!("(?n {operator} 1)") && name == operator
                    && instead.starts_with("the formulas are")),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L12: the labelled `position`.
#[dialog_common::test]
async fn it_refuses_the_labelled_position() -> Result<()> {
    let formula = r#"(position {:of ?b :after "a" :before "b" :is ?at})"#;
    let refusal = refused(
        &format!("(query (deduce (my:row :my/row* [?t ?b])) (?t :todo/at ?b) {formula})"),
        TITLES,
    )
    .await?;
    assert!(
        is_none(&refusal, formula),
        "{refusal:?}"
    );
    Ok(())
}

/// L13: `id`, the older derivation of an entity.
#[dialog_common::test]
async fn it_refuses_id() -> Result<()> {
    let formula = "(id {:of ?t :list ?l :text ?x})";
    let refusal = refused(
        &format!("(query (deduce (my:row :my/row* [?t ?x])) (?t :todo/title ?x) {formula})"),
        TITLES,
    )
    .await?;
    assert!(
        is_none(&refusal, formula),
        "{refusal:?}"
    );
    Ok(())
}

/// L14: a write with premises that runs once. `{:once true}` beside what a
/// `rule` writes is a premise, which it is not, as the `{:foo 2}` of a
/// `deduce` is not.
#[dialog_common::test]
async fn it_refuses_a_write_that_runs_once() -> Result<()> {
    let case = r#"(rule (assert (todo:1 :todo/title "x")) (?l :todo/list _) {:once true})"#;
    let refusal = refused(case, TITLES).await?;
    assert!(
        matches!(&refusal, Error::Refused(why) if why.contains("{:once true} is no fact")),
        "{refusal:?}"
    );
    // A struct after the fact is a part as any other, and here a premise.
    for case in [
        r#"(rule (deduce (?t :todo/title "x")) {:once true} (?t :todo/list _))"#,
        r#"(rule (deduce (todo:1 :todo/title "x")) {:once true})"#,
        "(rule (deduce (?t :todo/count 1)) {:foo 2} (?t :todo/list _))",
    ] {
        let refusal = refused(case, TITLES).await?;
        assert!(matches!(&refusal, Error::Refused(_)), "{case}: {refusal:?}");
    }
    Ok(())
}

/// L15: `(uninstall deduce:1:…)` is the one row kept: the inventory keeps it
/// until the maintainer agrees a spelling for retracting a stored rule
/// (`tests/retract_rule.rs`). It passes the check; applying it to an
/// entity no rule is stored under is refused there.
#[dialog_common::test]
async fn it_keeps_retracting_a_rule_by_its_entity_until_a_spelling_is_agreed() -> Result<()> {
    let checked = check(
        &Analyzer::new()?,
        &format!("{CLAIMS}\n(uninstall rule:abc)"),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// L16: a supplied formula with labels; its infix spelling is accepted.
#[dialog_common::test]
async fn it_refuses_a_labelled_supplied_formula() -> Result<()> {
    let refusal = refused(
        "(query (deduce (my:row :my/row* {:t ?t :s ?s})) (?t :todo/title ?s) (syntax-read {:text ?s :at 0 :tree ?f}))",
        TITLES,
    )
    .await?;
    assert!(
        is_none(&refusal, "(syntax-read {:at 0 :text ?s :tree ?f})"),
        "{refusal:?}"
    );
    let checked = check(
        &Analyzer::new()?,
        &format!(
            "{CLAIMS}\n(query (deduce (my:row :my/row* [?t ?s])) (?t :todo/title ?s) ({{:text ?s}} syntax-read {{:at 0 :tree ?f}}))"
        ),
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// L17: the older words, `report`, a derived attribute's name, and an
/// attribute with no dotted domain, each refused by the rule any name of
/// its kind breaks.
#[dialog_common::test]
async fn it_refuses_the_older_words_and_names() -> Result<()> {
    let case = "(report (?t :todo/title ?x))";
    let refusal = refused(case, TITLES).await?;
    assert!(
        matches!(&refusal, Error::Unknown(form) if form == case),
        "{refusal:?}"
    );
    // A derived attribute's name is no relation: one `/`, as any other.
    let refusal = refused("(?l :dialog.n.c/list/label ?x)", TITLES).await?;
    assert!(
        matches!(&refusal, Error::InvalidRelation(why) if why.contains("must contain exactly one '/'")),
        "{refusal:?}"
    );
    // An attribute is a dotted domain and a name, whatever it is named.
    for attribute in ["todo", "todox"] {
        let case = format!("(concept :todo/x :the {attribute} :as text)");
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Refused(why)
                if why.ends_with("`:the` is an attribute, a dotted domain and a name, `:demo.grocery/done`")),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// L18: forms removed earlier, which had refusals written for them, fail
/// as any unknown form or part does.
#[dialog_common::test]
async fn it_refuses_the_removed_forms_as_unknown() -> Result<()> {
    for case in [
        "(view ?x template)",
        r#"(assert! (todo:1 :todo/title "x"))"#,
        r#"(retract! (todo:9 :todo/title "beside"))"#,
        r#"(when (?t :todo/title ?x) (assert (?t :todo/count 1)))"#,
    ] {
        let refusal = refused(case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Unknown(form) if form == case),
            "{case}: {refusal:?}"
        );
    }
    // `top` in a head is a call where a value stands, as `frob` is.
    for word in ["top", "frob"] {
        let case = format!(
            "(concept :todo/top :the xyz.todo/top :as {{:x any}})
                            (rule (deduce (?t :todo/top {{:x ({word} ?x)}})) (?t :todo/title ?x))"
        );
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Refused(why)
                if why.starts_with(&format!("({word} ?x) where a value stands"))),
            "{case}: {refusal:?}"
        );
    }
    // A repeat written as a call, `(... ROW)`, is refused by the rule a
    // head breaks that takes several values of a subject where one
    // stands, as the same head with no repeat at all is.
    for markup in ["[:ul (... [:li ?x])]", "[:ul [:li ?x]]"] {
        let case = format!(
            "(rule (deduce (?l :todo/rows {{:html {markup}}})) (?t :todo/list ?l) (?t :todo/title ?x))"
        );
        let refusal = refused(&case, "(?l :todo/rows ?h)").await?;
        assert!(
            matches!(&refusal, Error::Shape(ShapeError::Undetermined(hole)) if hole == "x"),
            "{case}: {refusal:?}"
        );
    }
    // `collect` is no fold, as `sum` is not.
    for word in ["collect", "sum"] {
        let case = format!(
            "(concept :todo/c :the xyz.todo/c :as {{:x any}})
                            (rule (deduce (?t :todo/c {{:x ({word} ?x)}})) (?t :todo/title ?x))"
        );
        let refusal = refused(&case, TITLES).await?;
        assert!(
            matches!(&refusal, Error::Unfolded(fold) if fold == &format!("({word} ?x)")),
            "{case}: {refusal:?}"
        );
    }
    Ok(())
}

/// A fact at the top level asks, and stores nothing: an assert is written
/// `(assert FACT)`.
#[dialog_common::test]
async fn it_asks_by_a_fact_at_the_top_level() -> Result<()> {
    // One that names no entity is refused.
    let refusal = refused(r#"(:todo/title "milk")"#, TITLES).await?;
    assert!(
        matches!(&refusal, Error::PlaceUnsaid(_, relation) if relation == ":todo/title"),
        "{refusal:?}"
    );
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let asked = r#"(todo:1 :todo/title "milk")"#;
    assert!(notebook.submit(asked).await?.0.is_empty());
    assert!(notebook.submit("(?t :todo/title _)").await?.0.is_empty());
    notebook.submit(&format!("(assert {asked})")).await?;
    assert_eq!(notebook.submit(asked).await?.0, [asked]);
    Ok(())
}
