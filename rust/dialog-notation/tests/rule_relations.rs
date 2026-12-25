//! A rule about syntax written as relations of a form. Specification 001,
//! "Rules about syntax" (`design/specification/001-rules-about-syntax.md`),
//! sections "Patterns and expansions", "Premises beside the pattern" and
//! "Variables an expansion introduces".
//!
//! A rule about syntax is a `deduce` that reads a form by `:syntax/form`
//! and concludes what it expands to by `:syntax/expansion*`. A backtick
//! holds the syntax of the pattern and of the expansion. A test is a
//! premise. A variable that only the expansion names is new at each use,
//! and one it names once refuses the rule.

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

/// "A fresh variable is new in each use": a variable that only the
/// expansion names is the expansion's own. Two uses of the rule share
/// none, one of them under `unless` included, and the forms one use
/// gives share theirs.
#[dialog_common::test]
fn a_variable_only_the_expansion_names_is_new_at_each_use() -> Result<()> {
    let rules = rules(&["(deduce {:when #{(?f :syntax/form `(app/due-soon ?t))} \
                  :assert #{(?f :syntax/expansion* `(?t :todo/due ?due)) \
                            (?f :syntax/expansion* `(?due :due/soon true))}})"])?;
    let core = core(
        &rules,
        "(deduce (?a :app/both ?b) (app/due-soon ?a) (app/due-soon ?b) (unless (app/due-soon ?a)))",
    )?;
    let mut premises = shown(&core.when);
    premises.extend(shown(&core.unless));
    let text = premises.join(" ");
    let named: Vec<&str> = text
        .split(['(', ')', ' '])
        .filter(|part| part.starts_with("?due["))
        .collect();
    let own: std::collections::BTreeSet<&str> = named.iter().copied().collect();
    assert_eq!(own.len(), 3, "{premises:?}");
    // Each use names its variable twice, once in each form it gives.
    assert_eq!(named.len(), 6, "{premises:?}");
    Ok(())
}

/// "A variable the expansion names once refuses the rule": a variable of
/// the pattern misspelt is refused when the rule is defined, with an
/// error at that variable.
#[dialog_common::test]
fn a_variable_the_expansion_names_once_refuses_the_rule() -> Result<()> {
    let (at, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/title ?titel)) \
           (?f :syntax/form `(app/titled ?t ?title)))",
    );
    assert!(why.contains("names ?titel once"), "{why}");
    assert!(why.contains("misspelt"), "{why}");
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
        "(deduce {:when #{(?f :syntax/form `(app/titled ?t ?title))} \
                  :assert #{(?f :syntax/expansion* `(?t :todo/title ?titel))}})",
    );
    assert_eq!(at.last(), Some(&Segment::Item(1)));
    assert!(at.len() > 3, "{at:?}");
    // Where any value will do, `_` says so.
    let rules = rules(&["(deduce (?f :syntax/expansion* `(?t :todo/due _)) \
           (?f :syntax/form `(app/has-due ?t)))"])?;
    assert_eq!(
        shown(&core(&rules, "(deduce (?t :app/x true) (app/has-due ?t))")?.when),
        ["(?t :todo/due _)"]
    );
    Ok(())
}

/// A refusal says a part of the form: a variable of one is the pattern's.
#[dialog_common::test]
fn a_refusal_names_a_part_of_the_pattern() {
    let (_, why) = refused(
        "(deduce {:when #{(?f :syntax/form `(app/titled ?t ?title))} \
                  :assert #{(refusal ?titel \"has no title\")}})",
    );
    assert!(
        why.contains("refuses ?titel, which is no part of its pattern"),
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
           (?f :syntax/form `(app/define ?output (source ?pattern))))",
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

/// "A rule says a shape its form does not have": with ``(unless (?f
/// :syntax/form `pattern))`` a rule leaves a form of that shape to the
/// rule that is for it. A variable of that pattern binds nothing.
#[dialog_common::test]
fn a_rule_leaves_a_form_of_another_shape_to_the_rule_for_it() -> Result<()> {
    let rules = rules(&[
        // The general rule, apart from the special one.
        "(deduce (?f :syntax/expansion* `(?t :todo/tag ?k)) \
           (?f :syntax/form `(app/tagged ?t ?k)) \
           (unless (?f :syntax/form `(app/tagged ?any :urgent))))",
    ])?;
    assert_eq!(
        shown(&core(&rules, "(deduce (?a :app/x true) (app/tagged ?a :later))")?.when),
        ["(?a :todo/tag :later)"]
    );
    // The form of the shape it does not have is left as written.
    assert_eq!(
        shown(&core(&rules, "(deduce (?a :app/x true) (app/tagged ?a :urgent))")?.when),
        ["(app/tagged ?a :urgent)"]
    );
    // Written as a core form, the same rule.
    let core_rules = self::rules(&["(deduce {:when #{(?f :syntax/form `(app/tagged ?t ?k)) \
                          (unless (?f :syntax/form `(app/tagged ?any :urgent)))} \
                  :assert #{(?f :syntax/expansion* `(?t :todo/tag ?k))}})"])?;
    assert_eq!(
        shown(
            &core(
                &core_rules,
                "(deduce (?a :app/x true) (app/tagged ?a :urgent))"
            )?
            .when
        ),
        ["(app/tagged ?a :urgent)"]
    );
    Ok(())
}

/// The shape a form does not have is syntax after a backtick, said of
/// the rule's own form.
#[dialog_common::test]
fn a_shape_a_form_does_not_have_is_a_pattern_of_the_rules_form() {
    let (_, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/tag ?k)) \
           (?f :syntax/form `(app/tagged ?t ?k)) \
           (unless (?f :syntax/form (app/tagged ?any :urgent))))",
    );
    assert!(why.contains("written after a backtick"), "{why}");
    let (_, why) = refused(
        "(deduce (?f :syntax/expansion* `(?t :todo/tag ?k)) \
           (?f :syntax/form `(app/tagged ?t ?k)) \
           (unless (?g :syntax/form `(app/tagged ?any :urgent))))",
    );
    assert!(why.contains("is about one form"), "{why}");
}

/// Dialog's own rules of one word take forms apart from one another: a
/// form compiles alike, or is refused alike, in whichever order they are
/// asked.
#[dialog_common::test]
fn dialogs_own_rules_give_the_same_in_the_opposite_order() {
    let written = phase::Rules::prelude();
    let opposite = written.reversed();
    for form in [
        // A concept of a short name, and of a relation written in full.
        "(concept (?t :todo/card {:title ?x}) (?t :todo/title ?x))",
        "(concept (?t :demo.todo/card {:title ?x}) (?t :todo/title ?x))",
        // A head field bound to a list among the premises.
        "(concept (?p :app/page {:html ?h}) (?p :app/title ?t) (?h = [:h1 ?t]))",
        // A field that elects the greatest, and the least.
        "(concept (?p :app/latest {:at (max ?at) :title ?x}) (?p :app/at ?at) (?p :app/title ?x))",
        "(concept (?p :app/first {:at (min ?at) :title ?x}) (?p :app/at ?at) (?p :app/title ?x))",
        // A head that is no relation of one subject.
        "(concept (?t ?r {:title ?x}) (?t :todo/title ?x))",
        // An effect, and each way one is refused.
        "(effect (?t :todo/toggle! {}) :name :app.todo/flip (assert (?t :todo/done true)))",
        "(effect (?t :todo/toggle! {}) :name :app.todo/flip)",
        "(effect (?t :todo/toggle! {}) :name \"flip\" (assert (?t :todo/done true)))",
        "(effect (?t :todo/toggle! {}) (assert (?t :todo/done true)))",
        "(effect :todo/toggle! :name :app.todo/flip)",
        "(effect)",
        // The short forms of `deduce`.
        "(deduce (?t :todo/late true) (?t :todo/due ?d))",
        "(deduce* [(?t :todo/late true) (?t :todo/soon false)] (?t :todo/due ?d))",
        "(deduce* (?t :todo/late true) (?t :todo/due ?d))",
    ] {
        let shown = |rules: &phase::Rules| match rules.steps(&one(form)) {
            Ok(steps) => steps
                .iter()
                .map(|step| step.form.to_string())
                .collect::<Vec<_>>(),
            Err((at, error)) => vec![format!("refused at {at:?}: {error}")],
        };
        assert_eq!(shown(&written), shown(&opposite), "{form}");
    }
}
