//! A form inside a form: a premise of a rule, a premise under `unless`,
//! a part of markup. Specification 001, "Rules about syntax"
//! (`design/specification/001-rules-about-syntax.md`), sections
//! "Operators and who may define them" and "Forms inside a form", and
//! the cases of its section "Conformance" that the titles below name.
//!
//! A form is expanded before the forms inside it. A rule reads the parts
//! of its form as they were written, and a form around a form inside is
//! not tried again once that form is expanded.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Core};
use dialog_notation::{Error, Segment, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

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

/// The rule that applied at each step `form` takes, and whether it
/// applied inside the form.
fn taken(rules: &phase::Rules, form: &str) -> Result<Vec<(String, bool)>> {
    Ok(rules
        .steps(&one(form))
        .map_err(|(_, error)| error)?
        .iter()
        .map(|step| (step.rule.clone(), !step.path.is_empty()))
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

/// `(app/overdue ?t)` stands for a fact.
const OVERDUE: &str = "(deduce {:when #{(?f :syntax/form `(app/overdue ?t))} \
     :assert #{(?f :syntax/expansion* `(?t :todo/overdue true))} :name :app/overdue})";

/// "A rule for a premise leaves the form around it alone": the compiled
/// rule has the fact in place of the premise, and its head and other
/// premises are as written.
#[dialog_common::test]
fn a_rule_for_a_premise_leaves_the_form_around_it_alone() -> Result<()> {
    let rules = rules(&[OVERDUE])?;
    let form = "(deduce (?t :app/late true) (?t :todo/title ?x) (app/overdue ?t))";
    assert_eq!(
        taken(&rules, form)?,
        [
            ("deduce".to_string(), false),
            ("app/overdue".to_string(), true)
        ]
    );
    let core = core(&rules, form)?;
    assert_eq!(shown(&core.assert), ["(?t :app/late true)"]);
    assert_eq!(
        shown(&core.when),
        ["(?t :todo/title ?x)", "(?t :todo/overdue true)"]
    );
    assert!(core.unless.is_empty());
    Ok(())
}

/// A fact that a rule for a premise made is said where the premise was
/// written: a refusal of it in a later phase points at the form the
/// author wrote.
#[dialog_common::test]
fn a_fact_made_of_a_premise_is_said_where_the_premise_was_written() -> Result<()> {
    let rules = rules(&[OVERDUE])?;
    let core = core(
        &rules,
        "(deduce (?t :app/late true) (?t :todo/title ?x) (app/overdue ?t))",
    )?;
    let made = &core.when[1];
    assert_eq!(made.form.to_string(), "(?t :todo/overdue true)");
    assert!(made.made);
    assert_eq!(made.at, vec![Segment::Item(2)]);
    let written = &core.when[0];
    assert!(!written.made);
    assert_eq!(written.at, vec![Segment::Item(1)]);
    Ok(())
}

/// "A form inside is expanded at any depth": under `unless`, the
/// compiled rule holds the fact as a premise that must not hold.
#[dialog_common::test]
fn a_form_inside_is_expanded_at_any_depth() -> Result<()> {
    let rules = rules(&[OVERDUE])?;
    let core = core(
        &rules,
        "(deduce (?t :app/on-time true) (?t :todo/title ?x) (unless (app/overdue ?t)))",
    )?;
    assert_eq!(shown(&core.when), ["(?t :todo/title ?x)"]);
    assert_eq!(shown(&core.unless), ["(?t :todo/overdue true)"]);
    assert_eq!(core.unless[0].at, vec![Segment::Item(2), Segment::Item(0)]);
    Ok(())
}

/// A form inside markup is expanded where it stands, in a head as in a
/// premise.
#[dialog_common::test]
fn a_form_inside_markup_is_expanded_where_it_stands() -> Result<()> {
    let rules = rules(&["(deduce {:when #{(?f :syntax/form `(app/badge ?text))} \
         :assert #{(?f :syntax/expansion* `[:span {:class \"badge\"} ?text])} :name :app/badge})"])?;
    let core = core(
        &rules,
        "(deduce (?t :app/row {:html [:li (app/badge ?x) [:b (app/badge \"new\")]]}) \
         (?t :todo/title ?x))",
    )?;
    assert_eq!(
        shown(&core.assert),
        ["(?t :app/row {:html [:li [:span {:class \"badge\"} ?x] \
          [:b [:span {:class \"badge\"} \"new\"]]]})"]
    );
    Ok(())
}

/// "The form around a form inside is not tried again": a rule matches a
/// form as its author wrote it, or as an expansion wrote it, and never
/// as the expansion of one of its parts left it.
#[dialog_common::test]
fn the_form_around_a_form_inside_is_not_tried_again() -> Result<()> {
    let rules = rules(&[
        "(deduce {:when #{(?f :syntax/form `(app/total (app/cost ?a ?b)))} \
         :assert #{(?f :syntax/expansion* `(?a :app/total ?b))} :name :app/total})",
        "(deduce {:when #{(?f :syntax/form `(app/price ?x))} \
         :assert #{(?f :syntax/expansion* `(app/cost ?x 1))} :name :app/price})",
    ])?;
    // At the top level no rule matches, and the part is not expanded to
    // make one match.
    assert_eq!(taken(&rules, "(app/total (app/price ?x))")?, []);
    // As a premise, the part is expanded in place, and the form around
    // it stays as that left it.
    let premise = "(deduce (?x :app/known true) (app/total (app/price ?x)))";
    assert_eq!(
        taken(&rules, premise)?,
        [
            ("deduce".to_string(), false),
            ("app/price".to_string(), true)
        ]
    );
    assert_eq!(
        shown(&core(&rules, premise)?.when),
        ["(app/total (app/cost ?x 1))"]
    );
    // Written as the rule's pattern has it, the rule matches.
    assert_eq!(
        shown(
            &core(
                &rules,
                "(deduce (?x :app/known true) (app/total (app/cost ?x 1)))"
            )?
            .when
        ),
        ["(?x :app/total 1)"]
    );
    Ok(())
}

/// "A rule reads the parts of its form as written": the rule for the
/// form around applies, and the rule for the form inside does not.
#[dialog_common::test]
fn a_rule_reads_the_parts_of_its_form_as_written() -> Result<()> {
    let rules = rules(&[
        "(deduce {:when #{(?f :syntax/form `(app/outer (app/inner ?x)))} \
         :assert #{(?f :syntax/expansion* `(deduce (thing:1 :app/seen ?x)))} :name :app/outer})",
        "(deduce {:when #{(?f :syntax/form `(app/inner ?x))} \
         :assert #{(?f :syntax/expansion* `(thing:1 :app/inner ?x))} :name :app/inner})",
    ])?;
    assert_eq!(
        taken(&rules, "(app/outer (app/inner 1))")?,
        [
            ("app/outer".to_string(), false),
            ("deduce".to_string(), false)
        ]
    );
    assert_eq!(
        shown(&core(&rules, "(app/outer (app/inner 1))")?.assert),
        ["(thing:1 :app/seen 1)"]
    );
    Ok(())
}

/// What an expansion left in place is expanded afterwards: a part that
/// the rule for the form around wrote into its expansion as it took it.
#[dialog_common::test]
fn a_part_an_expansion_left_in_place_is_expanded_afterwards() -> Result<()> {
    let rules = rules(&[
        OVERDUE,
        "(deduce {:when #{(?f :syntax/form `(app/when-late ?head ?premise))} \
         :assert #{(?f :syntax/expansion* `(deduce ?head ?premise))} :name :app/when-late})",
    ])?;
    let form = "(app/when-late (?t :app/late true) (app/overdue ?t))";
    assert_eq!(
        taken(&rules, form)?,
        [
            ("app/when-late".to_string(), false),
            ("deduce".to_string(), false),
            ("app/overdue".to_string(), true)
        ]
    );
    assert_eq!(
        shown(&core(&rules, form)?.when),
        ["(?t :todo/overdue true)"]
    );
    Ok(())
}

/// An `(assert …)` inside an `effect` is the effect's own, what it
/// writes, and is never expanded by itself. A premise of the effect is
/// expanded once the effect is.
#[dialog_common::test]
fn an_assert_inside_an_effect_is_the_effects_own() -> Result<()> {
    let rules = rules(&["(deduce {:when #{(?f :syntax/form `(app/open ?t))} \
         :assert #{(?f :syntax/expansion* `(?t :todo/done false))} :name :app/open})"])?;
    let form = "(effect (?todo :todo/toggle! {}) :name :app.todo/flip \
                (app/open ?todo) (assert (?todo :todo/done true)))";
    assert_eq!(
        taken(&rules, form)?,
        [
            ("effect".to_string(), false),
            ("app/open".to_string(), true)
        ]
    );
    let core = core(&rules, form)?;
    assert_eq!(core.kind, phase::Kind::Induce);
    assert_eq!(
        shown(&core.when),
        ["(?todo :todo/toggle! {})", "(?todo :todo/done false)"]
    );
    assert_eq!(shown(&core.assert), ["(?todo :todo/done true)"]);
    Ok(())
}

/// "A form inside a backtick is not expanded": the pattern and the
/// template of a rule about syntax are syntax that the rule holds. A
/// form in them is not expanded where it stands.
#[dialog_common::test]
fn a_form_a_rule_about_syntax_holds_is_not_expanded() -> Result<()> {
    const LATE: &str = "(deduce {:when #{(?f :syntax/form `(app/late (app/overdue ?t)))} \
         :assert #{(?f :syntax/expansion* `(deduce (?t :app/late true) (app/overdue ?t)))} :name :app/late})";
    let rules = rules(&[OVERDUE, LATE])?;
    assert_eq!(taken(&rules, LATE)?, []);
    // The rule matches its pattern as written, and the form its
    // expansion holds is expanded once the expansion stands in a form.
    let form = "(app/late (app/overdue todo:1))";
    assert_eq!(
        taken(&rules, form)?,
        [
            ("app/late".to_string(), false),
            ("deduce".to_string(), false),
            ("app/overdue".to_string(), true)
        ]
    );
    assert_eq!(
        shown(&core(&rules, form)?.when),
        ["(todo:1 :todo/overdue true)"]
    );
    Ok(())
}

/// "A pattern whose operator is a variable refuses the rule" and "No
/// rule expands a fact without a subject": a rule is for the operator
/// its pattern names, a fact has none, and nothing of a refused rule is
/// kept.
#[dialog_common::test]
fn a_rule_is_for_the_operator_its_pattern_names() -> Result<()> {
    let mut rules = rules(&[OVERDUE])?;
    let before = rules.rules().count();
    for pattern in ["(?core ... ?parts)", "(:bug/close! ?payload)"] {
        let refused = rules.define(&one(&format!(
            "(deduce {{:when #{{(?f :syntax/form `{pattern})}} :assert #{{(?f :syntax/expansion* `(thing:1 :app/seen true))}} \
             :name :app/any}})"
        )));
        assert!(
            matches!(&refused, Err((at, Error::Refused(why)))
                if at == &vec![Segment::Item(0)] && why.contains("its pattern applies none")),
            "{pattern}: {refused:?}"
        );
        assert_eq!(rules.rules().count(), before, "{pattern}");
    }
    // A fact without its subject is no form of a rule, at the top level
    // or inside a form.
    assert_eq!(taken(&rules, "(:bug/close! {:ident \"BUG-15\"})")?, []);
    assert_eq!(
        taken(
            &rules,
            "(deduce (?b :bug/closed true) (:bug/close! {:ident ?b}))"
        )?,
        [("deduce".to_string(), false)]
    );
    Ok(())
}

/// A rule that concludes several forms gives each of them in the place
/// of the form inside, where several can stand: among the premises of a
/// rule, among the parts of a list and of an application. Where one
/// form must stand, the form is refused.
#[dialog_common::test]
fn a_form_inside_becomes_several_where_several_can_stand() -> Result<()> {
    let rules = rules(&["(deduce {:when #{(?f :syntax/form `(app/due ?t ?d))} \
         :assert #{(?f :syntax/expansion* `(?t :todo/due ?d)) (?f :syntax/expansion* `(?t :todo/done false))} :name :app/due})"])?;
    let core = core(
        &rules,
        "(deduce (?t :app/pending ?d) (?t :todo/title ?x) (app/due ?t ?d) (unless (app/due ?t 0)))",
    )?;
    assert_eq!(
        shown(&core.when),
        [
            "(?t :todo/title ?x)",
            "(?t :todo/due ?d)",
            "(?t :todo/done false)"
        ]
    );
    assert_eq!(
        shown(&core.unless),
        ["(?t :todo/due 0)", "(?t :todo/done false)"]
    );
    let refused = rules.steps(&one(
        "(deduce (?t :app/pending {:due (app/due ?t ?d)}) (?t :todo/title ?x))",
    ));
    assert!(
        matches!(&refused, Err((_, Error::Refused(why)))
            if why.contains("expands to 2 forms") && why.contains("where one form stands")),
        "{refused:?}"
    );
    Ok(())
}

/// A form inside that expands to a form with rules is expanded again in
/// its place, and the forms inside what it expands to after it.
#[dialog_common::test]
fn a_form_inside_is_expanded_until_no_rule_matches_it() -> Result<()> {
    let rules = rules(&[
        OVERDUE,
        "(deduce {:when #{(?f :syntax/form `(app/stale ?t))} \
         :assert #{(?f :syntax/expansion* `(app/overdue ?t))} :name :app/stale})",
        "(deduce {:when #{(?f :syntax/form `(app/neither ?a ?b))} \
         :assert #{(?f :syntax/expansion* `(unless ?a ?b))} :name :app/neither})",
    ])?;
    let form = "(deduce (?t :app/fine true) (?t :todo/title ?x) \
                (app/neither (app/stale ?t) (?t :todo/done true)))";
    assert_eq!(
        taken(&rules, form)?,
        [
            ("deduce".to_string(), false),
            ("app/neither".to_string(), true),
            ("app/stale".to_string(), true),
            ("app/overdue".to_string(), true)
        ]
    );
    assert_eq!(
        shown(&core(&rules, form)?.unless),
        ["(?t :todo/overdue true)", "(?t :todo/done true)"]
    );
    Ok(())
}

/// "The bound counts one chain of steps": forms inside a form, however
/// many, each take their own steps, and one that never reaches a form no
/// rule matches is refused at the bound.
#[dialog_common::test]
fn the_bound_counts_one_chain_of_steps() -> Result<()> {
    let rules = rules(&[
        OVERDUE,
        "(deduce {:when #{(?f :syntax/form `(app/again ?t))} \
         :assert #{(?f :syntax/expansion* `(app/again [?t]))} :name :app/again})",
        "(deduce {:when #{(?f :syntax/form `(app/same ?t))} \
         :assert #{(?f :syntax/expansion* `(app/same ?t))} :name :app/same})",
    ])?;
    // More forms inside than one chain may take steps.
    let many: String = (0..48)
        .map(|at| format!("(app/overdue ?t{at})"))
        .collect::<Vec<_>>()
        .join(" ");
    let core = core(&rules, &format!("(deduce (thing:1 :app/all true) {many})"))?;
    assert_eq!(core.when.len(), 48);
    assert_eq!(core.when[47].form.to_string(), "(?t47 :todo/overdue true)");
    // A chain that grows is refused at the bound, through the rules on
    // its way.
    let endless = rules.steps(&one("(deduce (thing:1 :app/all true) (app/again ?t))"));
    assert!(
        matches!(&endless, Err((_, Error::Endless(endless)))
            if endless.through.first().map(String::as_str) == Some("deduce")
                && endless.through.iter().filter(|rule| *rule == "app/again").count() >= 1),
        "{endless:?}"
    );
    // A chain that comes back to a form it was is refused as a cycle.
    let cycle = rules.steps(&one("(deduce (thing:1 :app/all true) (app/same ?t))"));
    assert!(
        matches!(&cycle, Err((_, Error::Cycle(_, through)))
            if through == &["deduce".to_string(), "app/same".to_string()]),
        "{cycle:?}"
    );
    Ok(())
}

/// Each step inside a form keeps the form as it then stands, and burns
/// what copying it takes. So the steps inside one form cost as the
/// square of their number, and a rule with very many forms inside runs
/// out of budget and is refused. Measured 2026-12-22: 302 forms that each
/// give one fact are taken and 303 are not; 213 that each give three
/// premises are taken. This pins that 200 are taken, and that the
/// refusal says what ran out.
#[dialog_common::test]
fn many_forms_inside_one_rule_are_taken_until_the_budget_runs_out() -> Result<()> {
    let rules = rules(&[OVERDUE])?;
    let rule = |count: usize| {
        let many: String = (0..count)
            .map(|at| format!("(app/overdue ?t{at})"))
            .collect::<Vec<_>>()
            .join(" ");
        format!("(deduce (thing:1 :app/all true) {many})")
    };
    assert_eq!(core(&rules, &rule(200))?.when.len(), 200);
    let spent = rules.steps(&one(&rule(2000)));
    assert!(
        matches!(&spent, Err((_, Error::Endless(endless)))
            if endless.past.contains("budget")
                && endless.past.contains("each step inside the form copying it")),
        "{:?}",
        spent.map(|steps| steps.len())
    );
    Ok(())
}

/// A rule that refuses a form inside refuses the form around it, and
/// says so at the part as it was written. A form inside that goes past
/// a bound is said where it was written too.
#[dialog_common::test]
fn a_refusal_of_a_form_inside_is_said_where_it_was_written() -> Result<()> {
    let rules = rules(&[
        "(deduce {:when #{(?f :syntax/form `(app/todo ?t))} \
         :assert #{(refusal ?t \"is no todo\")} :name :app/todo})",
        "(deduce {:when #{(?f :syntax/form `(app/again ?t))} \
         :assert #{(?f :syntax/expansion* `(app/again [?t]))} :name :app/again})",
    ])?;
    let refused = rules.steps(&one(
        "(deduce (?x :app/known true) (?x :todo/title ?y) (unless (app/todo :nope)))",
    ));
    assert!(
        matches!(&refused, Err((at, Error::Refused(why)))
            if at == &vec![Segment::Item(2), Segment::Item(0), Segment::Item(0)]
                && why == ":nope is no todo"),
        "{refused:?}"
    );
    let endless = rules.steps(&one(
        "(deduce (?x :app/known true) (?x :todo/title ?y) (app/again ?x))",
    ));
    assert!(
        matches!(&endless, Err((at, Error::Endless(_))) if at == &vec![Segment::Item(2)]),
        "{endless:?}"
    );
    Ok(())
}

/// A variable that only a rule's expansion names is its own at each
/// use: two uses of one rule inside a form never share it, and the two
/// forms one use gives share theirs.
#[dialog_common::test]
fn two_uses_of_a_rule_inside_a_form_share_no_variable() -> Result<()> {
    let rules = rules(&["(deduce {:when #{(?f :syntax/form `(app/due-soon ?t))} \
         :assert #{(?f :syntax/expansion* `(?t :todo/due ?due)) \
                   (?f :syntax/expansion* `(?due :due/soon true))} :name :app/due-soon})"])?;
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
    assert_eq!(named.len(), 6, "{premises:?}");
    Ok(())
}

/// A form inside a form the notation reads itself, and no core form, is
/// left as it is: a rule revoked by its trigger and name is no `effect`
/// to expand.
#[dialog_common::test]
fn a_form_inside_what_is_no_core_form_is_left_alone() -> Result<()> {
    let rules = rules(&[OVERDUE])?;
    assert_eq!(
        taken(
            &rules,
            "(retract (effect :todo/toggle! :name :app.todo/flip))"
        )?,
        []
    );
    assert_eq!(
        taken(&rules, "(select (?t :todo/title ?x) (app/overdue ?t))")?,
        []
    );
    Ok(())
}

/// Through a notebook: a rule about syntax for a premise, a concept that
/// uses it under `unless`, and what the concept derives.
#[dialog_common::test]
async fn it_derives_through_a_form_inside_a_premise() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"
(claim (:todo/title text) {:the :app.todo/title :cardinality :one})
(claim (:todo/done boolean) {:the :app.todo/done :cardinality :one})
(claim (:todo/open {:title text}) {:the :app.todo/open})
(deduce {:when #{(?f :syntax/form `(app/done ?t))} :assert #{(?f :syntax/expansion* `(?t :todo/done true))} :name :app/done})
(concept (?t :todo/open {:title ?title})
  (?t :todo/title ?title)
  (unless (app/done ?t)))
"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (todo:1 :todo/title "milk" :todo/done false))"#)
        .await?;
    notebook
        .submit(r#"(assert (todo:2 :todo/title "eggs" :todo/done true))"#)
        .await?;
    assert_eq!(
        notebook.submit("(select (?t :todo/open ?open))").await?.0,
        [r#"(todo:1 :todo/open {:title "milk"})"#]
    );
    Ok(())
}
