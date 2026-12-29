//! A rule about syntax written as relations of a form. Specification 001,
//! "Rules about syntax" (`design/specification/001-rules-about-syntax.md`),
//! sections "Patterns and expansions", "Premises beside the pattern" and
//! "Variables an expansion introduces".
//!
//! A rule about syntax is a `deduce` that reads a form by `:syntax-form`
//! and concludes what it expands to by `:syntax-expansion*`. A backtick
//! holds the syntax of the pattern and of the expansion. A test is a
//! premise. A variable that only the expansion names is new at each use,
//! and one it names once refuses the rule.
//!
//! Variables new at each use, and a form in a backtick, are in
//! `syntax_rules_engine.rs`.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/driven.rs"]
mod driven;
use driven::{core, refused, shown};

/// `(app/overdue ?t)` stands for a fact, the rule written with its head
/// first.
const OVERDUE: &str = "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) \
     (?f :syntax-form `(app/overdue ?t)))";

/// The premises of a rule that has `written` as its one premise, once the
/// rules `rules` have expanded it.
async fn premise(rules: &[&str], written: &str) -> Result<Vec<String>> {
    let form = format!("(rule (deduce (?t :app/x true)) {written})");
    Ok(shown(&core(rules, &form).await?.when))
}

/// A rule about syntax is a `deduce` with its head first, and the same
/// rule as the core form it is short for.
#[dialog_common::test]
async fn a_rule_about_syntax_is_a_deduce_of_an_expansion() -> Result<()> {
    let long = "(deduce {:when #{(?f :syntax-form `(app/overdue ?t))} \
         :assert #{(?f :syntax-expansion* `(?t :todo/overdue true))}})";
    for rule in [OVERDUE, long] {
        assert_eq!(
            premise(&[rule], "(app/overdue ?t)").await?,
            ["(?t :todo/overdue true)"]
        );
    }
    Ok(())
}

/// A rule as it was written before, `(expand pattern)` and `(syntax
/// template)`, is no rule about syntax.
#[dialog_common::test]
fn the_spelling_before_is_no_rule_about_syntax() {
    let why = refused(
        "(deduce {:when #{(expand (app/overdue ?t))} \
         :assert #{(syntax (?t :todo/overdue true))}})",
    );
    assert!(
        why.contains("a conclusion that is no fact of a form"),
        "{why}"
    );
}

/// A test is a premise beside the pattern: what a part is, and under
/// `unless` what it is not. A form whose part fails a test is not the
/// rule's, and is left as written.
#[dialog_common::test]
async fn a_test_is_a_premise_beside_the_pattern() -> Result<()> {
    let rules = [
        "(rule (deduce (?f :syntax-expansion* `(?s ?r ?v))) \
           (?f :syntax-form `(app/holds ?s ?r ?v)) (keyword ?r) (unless (text ?v)))",
        "(rule (deduce (?f :syntax-expansion* `(?s :app/said ?v))) \
           (?f :syntax-form `(app/said ?s ?v)) (text ?v))",
        "(rule (deduce (?f :syntax-expansion* `(?s :app/bound ?v))) \
           (?f :syntax-form `(app/bound ?s ?v)) (variable ?v))",
    ];
    for (written, made) in [
        ("(app/holds ?t :todo/done true)", "(?t :todo/done true)"),
        (
            r#"(app/holds ?t :todo/title "milk")"#,
            r#"(app/holds ?t :todo/title "milk")"#,
        ),
        (r#"(app/said ?t "milk")"#, r#"(?t :app/said "milk")"#),
        ("(app/said ?t 7)", "(app/said ?t 7)"),
        ("(app/bound ?t ?u)", "(?t :app/bound ?u)"),
        ("(app/bound ?t 7)", "(app/bound ?t 7)"),
    ] {
        assert_eq!(premise(&rules, written).await?, [made], "{written}");
    }
    Ok(())
}

/// "A variable the expansion names once refuses the rule": a variable of
/// the pattern misspelt is refused where the rule is read, whichever way
/// the rule is spelled. Where any value will do, `_` says so.
#[dialog_common::test]
async fn a_variable_the_expansion_names_once_refuses_the_rule() -> Result<()> {
    for rule in [
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/title ?titel))) \
           (?f :syntax-form `(app/titled ?t ?title)))",
        "(deduce {:when #{(?f :syntax-form `(app/titled ?t ?title))} \
                  :assert #{(?f :syntax-expansion* `(?t :todo/title ?titel))}})",
    ] {
        let why = refused(rule);
        assert!(why.contains("?titel"), "{why}");
        assert!(why.contains("once"), "{why}");
    }
    let due = "(rule (deduce (?f :syntax-expansion* `(?t :todo/due _))) \
           (?f :syntax-form `(app/has-due ?t)))";
    assert_eq!(
        premise(&[due], "(app/has-due ?t)").await?,
        ["(?t :todo/due _)"]
    );
    Ok(())
}

/// A pattern and an expansion are syntax, each written after a backtick,
/// and so is the shape a form does not have. A backtick inside a
/// backtick is refused.
#[dialog_common::test]
fn a_pattern_and_an_expansion_are_written_after_a_backtick() {
    for rule in [
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) \
           (?f :syntax-form (app/overdue ?t)))",
        "(rule (deduce (?f :syntax-expansion* (?t :todo/overdue true))) \
           (?f :syntax-form `(app/overdue ?t)))",
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/tag ?k))) \
           (?f :syntax-form `(app/tagged ?t ?k)) \
           (unless (?f :syntax-form (app/tagged ?any :urgent))))",
        "(rule (deduce (?f :syntax-expansion* \
                          `(rule (deduce (?g :syntax-expansion* `?output)) (?g :syntax-form `?pattern)))) \
           (?f :syntax-form `(app/define ?output (source ?pattern))))",
    ] {
        let why = refused(rule);
        assert!(why.contains("backtick"), "{rule}: {why}");
    }
}

/// "A rule says a shape its form does not have": with ``(unless (?f
/// :syntax-form `pattern))`` a rule leaves a form of that shape to the
/// rule that is for it. A variable of that pattern binds nothing.
#[dialog_common::test]
async fn a_rule_leaves_a_form_of_another_shape_to_the_rule_for_it() -> Result<()> {
    for rule in [
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/tag ?k))) \
           (?f :syntax-form `(app/tagged ?t ?k)) \
           (unless (?f :syntax-form `(app/tagged ?any :urgent))))",
        "(deduce {:when #{(?f :syntax-form `(app/tagged ?t ?k)) \
                          (unless (?f :syntax-form `(app/tagged ?any :urgent)))} \
                  :assert #{(?f :syntax-expansion* `(?t :todo/tag ?k))}})",
    ] {
        assert_eq!(
            premise(&[rule], "(app/tagged ?a :later)").await?,
            ["(?a :todo/tag :later)"]
        );
        assert_eq!(
            premise(&[rule], "(app/tagged ?a :urgent)").await?,
            ["(app/tagged ?a :urgent)"]
        );
    }
    Ok(())
}
