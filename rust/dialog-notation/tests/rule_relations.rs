//! A rule about syntax written as relations of a form. Specification 001,
//! "Rules about syntax" (`design/specification/001-rules-about-syntax.md`),
//! sections "Patterns and expansions", "Premises beside the pattern" and
//! "Variables an expansion introduces".
//!
//! A rule about syntax is a `deduce` that reads a form by `:syntax/form`
//! and concludes what it expands to by `:syntax/expansion*`. A backtick
//! holds the syntax of the pattern and of the expansion. A test is a
//! premise, and a variable the expansion introduces is bound by
//! `syntax/fresh`.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Core};
use dialog_notation::{Error, Segment, Syntax};

/// `text` read as one form.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// The prelude's rules and each of `written`, a rule about syntax.
fn rules(written: &[&str]) -> Result<phase::Rules> {
    let mut rules = phase::Rules::prelude();
    for rule in written {
        rules.define(&one(rule)).map_err(|(_, error)| error)?;
    }
    Ok(rules)
}

/// Where `rule` is refused, and why.
fn refused(rule: &str) -> (Vec<Segment>, String) {
    match phase::Rules::prelude().define(&one(rule)) {
        Err((at, Error::Refused(why))) => (at, why),
        other => panic!("{rule} is not refused: {other:?}"),
    }
}

/// The rule that applied at each step `form` takes.
fn taken(rules: &phase::Rules, form: &str) -> Result<Vec<String>> {
    Ok(rules
        .steps(&one(form))
        .map_err(|(_, error)| error)?
        .iter()
        .map(|step| step.rule.clone())
        .collect())
}

/// The one core form `form` expands to.
fn core(rules: &phase::Rules, form: &str) -> Result<Core> {
    rules
        .expand(&one(form))
        .map_err(|(_, error)| error)?
        .ok_or_else(|| anyhow::anyhow!("{form} is no form of the agreed spelling"))
}

/// The members of a core form's set, as written.
fn shown(members: &[phase::Member]) -> Vec<String> {
    members
        .iter()
        .map(|member| member.form.to_string())
        .collect()
}

/// `(app/overdue ?t)` stands for a fact, the rule written with its head
/// first.
const OVERDUE: &str = "(deduce (?f :syntax/expansion* `(?t :todo/overdue true)) \
     (?f :syntax/form `(app/overdue ?t)))";

/// A rule about syntax is a `deduce` with its head first, and the same
/// rule as the core form it is short for.
#[dialog_common::test]
fn a_rule_about_syntax_is_a_deduce_of_an_expansion() -> Result<()> {
    assert!(phase::Rule::is(&one(OVERDUE)));
    let short = rules(&[OVERDUE])?;
    let long = rules(&["(deduce {:when #{(?f :syntax/form `(app/overdue ?t))} \
         :assert #{(?f :syntax/expansion* `(?t :todo/overdue true))}})"])?;
    let form = "(deduce (?t :app/late true) (app/overdue ?t))";
    for rules in [&short, &long] {
        assert_eq!(taken(rules, form)?, ["deduce", "app/overdue"]);
        assert_eq!(shown(&core(rules, form)?.when), ["(?t :todo/overdue true)"]);
    }
    Ok(())
}

/// A rule as it was written before, `(expand pattern)` and `(syntax
/// template)`, is no rule about syntax.
#[dialog_common::test]
fn the_spelling_before_is_no_rule_about_syntax() {
    let before = "(deduce {:when #{(expand (app/overdue ?t))} \
         :assert #{(syntax (?t :todo/overdue true))} :name :app/overdue})";
    assert!(!phase::Rule::is(&one(before)));
    assert!(phase::Rules::prelude().define(&one(before)).is_err());
}

/// A test is a premise beside the pattern: what a part is, and under
/// `unless` what it is not. A form whose part fails a test is not the
/// rule's, and is left as written.
#[dialog_common::test]
fn a_test_is_a_premise_beside_the_pattern() -> Result<()> {
    let rules = rules(&[
        "(deduce (?f :syntax/expansion* `(?s ?r ?v)) \
           (?f :syntax/form `(app/holds ?s ?r ?v)) (keyword ?r) (unless (text ?v)))",
        "(deduce (?f :syntax/expansion* `(?s :app/said ?v)) \
           (?f :syntax/form `(app/said ?s ?v)) (text ?v))",
        "(deduce (?f :syntax/expansion* `(?s :app/first ?v)) \
           (?f :syntax/form `(app/first ?s ?v)) (list ?v))",
        "(deduce (?f :syntax/expansion* `(?s :app/bound ?v)) \
           (?f :syntax/form `(app/bound ?s ?v)) (variable ?v))",
    ])?;
    let premise = |written: &str| -> Result<Vec<String>> {
        Ok(shown(
            &core(&rules, &format!("(deduce (?t :app/x true) {written})"))?.when,
        ))
    };
    assert_eq!(
        premise("(app/holds ?t :todo/done true)")?,
        ["(?t :todo/done true)"]
    );
    assert_eq!(
        premise(r#"(app/holds ?t :todo/title "milk")"#)?,
        [r#"(app/holds ?t :todo/title "milk")"#]
    );
    assert_eq!(
        premise(r#"(app/said ?t "milk")"#)?,
        [r#"(?t :app/said "milk")"#]
    );
    assert_eq!(premise("(app/said ?t 7)")?, ["(app/said ?t 7)"]);
    assert_eq!(premise("(app/first ?t [1 2])")?, ["(?t :app/first [1 2])"]);
    assert_eq!(premise("(app/first ?t ?u)")?, ["(app/first ?t ?u)"]);
    assert_eq!(premise("(app/bound ?t ?u)")?, ["(?t :app/bound ?u)"]);
    assert_eq!(premise("(app/bound ?t 7)")?, ["(app/bound ?t 7)"]);
    Ok(())
}

/// "A variable no premise binds refuses the rule": the rule is refused
/// when it is defined, with an error at that variable.
#[dialog_common::test]
fn a_variable_no_premise_binds_refuses_the_rule() {
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/due ?due)) (?f :syntax/form `(app/has-due ?t)))",
    );
    assert!(why.contains("?due, which no premise binds"), "{why}");
    assert!(why.contains("(:hint syntax/fresh ?due)"), "{why}");
    // The head, its value, what the backtick holds, and the fact's value.
    assert_eq!(
        at,
        [
            Segment::Item(0),
            Segment::Item(1),
            Segment::Item(0),
            Segment::Item(1)
        ]
    );
    // Written as a core form, the same variable of the same expansion.
    let (at, _) = refused(
        "(deduce {:when #{(?f :syntax/form `(app/has-due ?t))} \
                  :assert #{(?f :syntax/expansion* `(?t :todo/due ?due))}})",
    );
    assert_eq!(at.last(), Some(&Segment::Item(1)));
    assert!(at.len() > 3, "{at:?}");
}

/// A variable the expansion introduces is bound by `syntax/fresh`, and is
/// its own at each use of the rule: two uses share none, one of them
/// under `unless` included.
#[dialog_common::test]
fn two_uses_of_a_rule_never_share_a_variable_the_expansion_introduces() -> Result<()> {
    let rules = rules(&["(deduce (?f :syntax/expansion* `(?t :todo/due ?due)) \
           (?f :syntax/form `(app/has-due ?t)) (:due syntax/fresh ?due))"])?;
    let core = core(
        &rules,
        "(deduce (?a :app/both ?b) (app/has-due ?a) (app/has-due ?b) (unless (app/has-due ?a)))",
    )?;
    let mut premises = shown(&core.when);
    premises.extend(shown(&core.unless));
    assert_eq!(premises.len(), 3);
    let own: std::collections::BTreeSet<&str> = premises
        .iter()
        .filter_map(|premise| premise.rsplit_once(' ').map(|(_, variable)| variable))
        .collect();
    assert_eq!(own.len(), 3, "{premises:?}");
    assert!(own.iter().all(|variable| variable.starts_with("?due[")));
    Ok(())
}

/// The variable is named by its hint: two premises with one hint give one
/// variable, and two hints give two.
#[dialog_common::test]
fn a_variable_an_expansion_introduces_is_named_by_its_hint() -> Result<()> {
    let rules = rules(&[
        "(deduce (?f :syntax/expansion* `(?t :app/pair [?a ?b ?c])) \
           (?f :syntax/form `(app/pair ?t)) \
           (:left syntax/fresh ?a) (:left syntax/fresh ?b) (:right syntax/fresh ?c))",
    ])?;
    let when = shown(&core(&rules, "(deduce (?t :app/x true) (app/pair ?t))")?.when);
    let [premise] = when.as_slice() else {
        panic!("{when:?}");
    };
    let names: Vec<&str> = premise
        .split(['[', ']', ' ', ')'])
        .filter(|part| part.starts_with('?') && *part != "?t")
        .collect();
    assert_eq!(names, ["?left", "?left", "?right"], "{premise}");
    Ok(())
}

/// What `syntax/fresh` binds is a variable the pattern does not, by a
/// keyword it is named by.
#[dialog_common::test]
fn a_fresh_variable_is_one_the_pattern_does_not_bind() {
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/due ?t)) \
           (?f :syntax/form `(app/has-due ?t)) (:due syntax/fresh ?t))",
    );
    assert!(why.contains("introduces ?t, which the pattern"), "{why}");
    assert_eq!(at, [Segment::Item(2)]);
    let (_, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/due ?due)) \
           (?f :syntax/form `(app/has-due ?t)) (?t syntax/fresh ?due))",
    );
    assert!(
        why.contains("(:invocation syntax/fresh ?invocation)"),
        "{why}"
    );
}

/// A pattern and an expansion are syntax, each written after a backtick.
#[dialog_common::test]
fn a_pattern_and_an_expansion_are_written_after_a_backtick() {
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/overdue true)) (?f :syntax/form (app/overdue ?t)))",
    );
    assert!(
        why.contains("a pattern is syntax, written after a backtick"),
        "{why}"
    );
    assert_eq!(at, [Segment::Item(1)]);
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* (?t :todo/overdue true)) (?f :syntax/form `(app/overdue ?t)))",
    );
    assert!(
        why.contains("an expansion is syntax, written after a backtick"),
        "{why}"
    );
    assert_eq!(at, [Segment::Item(0)]);
}

/// A rule about syntax is about one form: its pattern and each of its
/// conclusions name it by one variable, which is no part of the pattern.
#[dialog_common::test]
fn a_rule_about_syntax_is_about_one_form() {
    let (_, why) = refused(
        "(deduce (?g :syntax/expansion* `(?t :todo/overdue true)) (?f :syntax/form `(app/overdue ?t)))",
    );
    assert!(
        why.contains("a rule about syntax is about one form"),
        "{why}"
    );
    let (_, why) = refused(
        "(deduce (?t :syntax/expansion* `(?t :todo/overdue true)) (?t :syntax/form `(app/overdue ?t)))",
    );
    assert!(why.contains("names the form the rule is about"), "{why}");
}

/// A form a backtick holds is not expanded where it stands, in a rule
/// about syntax or anywhere else.
#[dialog_common::test]
fn a_form_after_a_backtick_is_not_expanded() -> Result<()> {
    const LATE: &str = "(deduce (?f :syntax/expansion* `(deduce (?t :app/late true) (app/overdue ?t))) \
         (?f :syntax/form `(app/late (app/overdue ?t))))";
    let rules = rules(&[OVERDUE, LATE])?;
    // The rule itself is the core form it is short for, and no more.
    assert_eq!(taken(&rules, LATE)?, ["deduce"]);
    assert_eq!(
        taken(&rules, "(app/late (app/overdue todo:1))")?,
        ["app/late", "deduce", "app/overdue"]
    );
    Ok(())
}

/// "A backtick inside a backtick is refused in a library's rule": a rule
/// whose expansion holds a rule about syntax, with its own backticks, is
/// refused at the inner backtick.
#[dialog_common::test]
fn a_backtick_inside_a_backtick_is_refused_in_a_documents_rule() {
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* \
                    `(deduce (?g :syntax/expansion* `?output) (?g :syntax/form `?pattern))) \
           (?f :syntax/form `(app/define ?output (source ?pattern))) \
           (:g syntax/fresh ?g))",
    );
    assert!(why.contains("a backtick inside a backtick"), "{why}");
    // The head, its value, what the outer backtick holds, the head of the
    // rule it holds, and that head's value: the inner backtick.
    assert_eq!(
        at,
        [
            Segment::Item(0),
            Segment::Item(1),
            Segment::Item(0),
            Segment::Item(0),
            Segment::Item(1)
        ]
    );
}
