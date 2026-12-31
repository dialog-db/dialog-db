//! The way down, phase by phase (`guide/src/definitions.md`): Bob's
//! grocery forms read, expanded to `deduce` and `induce` in short names,
//! resolved to the primitive forms, and compiled; the primitive forms
//! read as input; claims told apart by signature; the primitive forms
//! held to the engine's premises; and each decision of 2026-12-06 the
//! notation now follows, or the engine limit it meets.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::phase::{self, Core, Relations};
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax};
use dialog_query::DeductiveRule;

#[path = "support/asking.rs"]
mod asking;
#[path = "support/driven.rs"]
mod driven;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's forms: the claims, `item`, and the toggle.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The forms of `text`, read.
fn forms(text: &str) -> Result<Vec<Syntax>> {
    Ok(phase::read(text)?)
}

/// The relations the claims and the concept of `text` declare, as the
/// analyzer declares them.
fn relations(text: &str) -> Result<Relations> {
    let mut relations = Relations::new();
    let refused = phase::declare(&forms(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations)
}

/// The first rule of `text` that has a part applying `word`, without what is
/// said of it, which the check takes off before any phase reads it.
fn form(text: &str, word: &str) -> Result<Syntax> {
    forms(text)?
        .into_iter()
        .map(|form| match form {
            Syntax::Said(form, _) => *form,
            form => form,
        })
        .find(|form| {
            form.applies() == Some("rule")
                && form
                    .operand()
                    .is_some_and(|parts| parts.items.iter().any(|it| it.applies() == Some(word)))
        })
        .ok_or_else(|| anyhow::anyhow!("no {word}"))
}

/// `text` read as one form, for comparing with one a phase gave.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text`, a core form, read: the reader gives `(induce {:when …})`
/// as the call of its keys, and a phase the map; both read as one core
/// form, printed the one way.
fn core_form(text: &str) -> Syntax {
    Core::read(&one(text))
        .expect("a core form")
        .expect("a core form")
        .form()
}

/// Reading puts the comment above a form in it, as its `:description`,
/// right after its head, or after an effect's `:name`, which follows its
/// head (listing F2).
#[dialog_common::test]
fn it_reads_the_comment_above_a_form_as_its_description() -> Result<()> {
    assert_eq!(
        form(GROCERY, "assert")?,
        one(r#"(rule (_ :grocery/toggle! {:item ?item})
                 :description "Toggling an item flips whether it is done."
                 (?item :grocery/item {:done ?done})
                 (?done boolean-not ?flipped)
                 (assert (?item :grocery/done ?flipped)))"#)
    );
    Ok(())
}

/// Expanding the toggle takes one step, `rule`, to an `induce` in
/// short names that fires on the toggle (listing E1). A rule that concludes
/// takes two, `rule` and `deduce`: `item` expands to a `deduce` named by its
/// relation (listing E2). A fact on its own takes two: to `assert`, and
/// on.
#[dialog_common::test]
fn it_expands_to_the_core_forms_one_step_at_a_time() -> Result<()> {
    let toggle = form(GROCERY, "assert")?;
    let step = phase::expand_once(&toggle)
        .map_err(|(_, error)| error)?
        .expect("a step");
    assert_eq!(step.rule, "rule");
    assert!(step.path.is_empty());
    assert_eq!(
        step.form,
        core_form(
            r#"(induce
                 {:when        #{(_ :grocery/toggle! {:item ?item})
                                 (?item :grocery/item {:done ?done})
                                 (?done boolean-not ?flipped)}
                  :assert      #{(?item :grocery/done ?flipped)}
                  :retract     #{}
                  :on          _
                  :description "Toggling an item flips whether it is done."})"#
        )
    );
    // A core form expands no further, and reads back as itself.
    assert!(
        phase::expand_once(&step.form)
            .map_err(|(_, e)| e)?
            .is_none()
    );
    let core = Core::read(&step.form)
        .map_err(|(_, error)| error)?
        .expect("a core form");
    assert_eq!(core.form(), step.form);

    // A concept of a short name expands to its `deduce` alone, and
    // derives into the claim declared for it.
    let concludes = |rule: &Syntax| {
        let step = phase::expand_once(rule).map_err(|(_, error)| error)?;
        let step = step.expect("a step");
        assert_eq!(step.rule, "rule");
        let step = phase::expand_once(&step.form).map_err(|(_, error)| error)?;
        anyhow::Ok(step.expect("a step"))
    };
    let item = concludes(&form(GROCERY, "deduce")?)?;
    assert_eq!(item.rule, "deduce");
    let [deduce] = item.forms().try_into().expect("one form");
    assert_eq!(
        deduce,
        core_form(
            r#"(deduce
                 {:when        #{(?item :grocery/name ?name)
                                 (?item :grocery/done ?done)}
                  :assert      #{(?item :grocery/item {:name ?name :done ?done})}
                  :name        :grocery/item
                  :description "Something on the list."})"#
        )
    );
    // One that writes its relation in full expands to two forms: the
    // claim of it, its members the variables its body binds, and the
    // `deduce`.
    let full = concludes(&one(
        "(rule (deduce (?item :demo.grocery/entry {:name ?name})) (?item :grocery/name ?name))",
    ))?;
    let [claim, deduce] = full.forms().try_into().expect("two forms");
    assert_eq!(
        claim,
        one("(concept :demo.grocery/entry :the demo.grocery/entry :as {:name ?name})")
    );
    assert_eq!(
        deduce,
        core_form(
            r#"(deduce {:when #{(?item :grocery/name ?name)}
                        :assert #{(?item :demo.grocery/entry {:name ?name})}
                        :name :demo.grocery/entry})"#
        )
    );

    // A write made once and a command on its own are core forms as they
    // are written: no rule applies to either.
    for (written, core) in [
        (
            "(:grocery/toggle! {:item item:1})",
            "(assert (:grocery/toggle! {:item item:1}))",
        ),
        (
            "(assert (item:1 :grocery/done false))",
            "(assert (item:1 :grocery/done false))",
        ),
        (
            "(retract (item:1 :grocery/done false))",
            "(retract (item:1 :grocery/done false))",
        ),
    ] {
        let written = one(written);
        assert!(
            phase::expand_once(&written)
                .map_err(|(_, error)| error)?
                .is_none(),
            "{written}"
        );
        let expanded = phase::expand(&written)
            .map_err(|(_, error)| error)?
            .expect("a core form");
        assert_eq!(expanded.form(), one(core), "{written}");
        assert_eq!(
            Core::read(&expanded.form())
                .map_err(|(_, error)| error)?
                .map(|core| core.form()),
            Some(one(core)),
            "{written}: read back"
        );
    }
    Ok(())
}

/// `form` as a step shows it: a core form printed the one way, and,
/// where a step gave several forms ([`phase::expand::SEVERAL`]), each of
/// them so, in order, as a tuple: `[(concept …) (deduce …)]`.
fn shown(form: &Syntax) -> String {
    let one_way = |form: &Syntax| match Core::read(form) {
        Ok(Some(core)) => core.form().to_string(),
        _ => form.to_string(),
    };
    let each = |forms: &[Syntax]| {
        format!(
            "[{}]",
            forms.iter().map(one_way).collect::<Vec<_>>().join(" ")
        )
    };
    match (form, form.applies(), form.operand()) {
        (Syntax::Tuple(forms), _, _) => each(forms),
        (_, Some(phase::expand::SEVERAL), Some(operand)) => each(&operand.items),
        _ => one_way(form),
    }
}

/// Every step `form` takes by `rules`: the rule that applied, where,
/// and the form it gave.
fn chain(rules: &phase::Words, form: &Syntax) -> Result<Vec<(String, Vec<Segment>, String)>> {
    Ok(rules
        .steps(form)
        .map_err(|(_, error)| error)?
        .iter()
        .map(|step| (step.rule.clone(), step.path.clone(), shown(&step.form)))
        .collect())
}

/// `rule` applied at `path`, giving `text`.
fn step(rule: &str, path: Vec<Segment>, text: &str) -> (String, Vec<Segment>, String) {
    (rule.to_string(), path, shown(&one(text)))
}

/// Expanding is the prelude's rules about syntax, one applied a step,
/// each step naming the rule and where in the form it applied: the
/// toggle sent and an `(assert …)` are core forms, which no rule takes;
/// the flip is made an `induce` by `rule` in one step (listing E1);
/// `item` a `deduce` by `rule` and `deduce` (listing E2).
#[dialog_common::test]
fn it_expands_by_the_rules_of_the_prelude_naming_each() -> Result<()> {
    let prelude = &phase::Words::new();
    for core in [
        "(:grocery/toggle! {:item item:1})",
        "(assert (:grocery/toggle! {:item item:1}))",
        "(retract (item:1 :grocery/done true))",
        "(deduce {:when #{(?i :grocery/name ?n) (unless (?i :grocery/done true))}
                  :assert #{(?i :grocery/label ?n)}})",
    ] {
        assert_eq!(chain(prelude, &one(core))?, [], "{core}");
    }
    assert_eq!(
        chain(prelude, &form(GROCERY, "assert")?)?,
        [step(
            "rule",
            vec![],
            r#"(induce
                 {:when        #{(_ :grocery/toggle! {:item ?item})
                                 (?item :grocery/item {:done ?done})
                                 (?done boolean-not ?flipped)}
                  :assert      #{(?item :grocery/done ?flipped)}
                  :retract     #{}
                  :on          _
                  :description "Toggling an item flips whether it is done."})"#
        )]
    );
    assert_eq!(
        chain(prelude, &form(GROCERY, "deduce")?)?[1..],
        [step(
            "deduce",
            vec![],
            r#"(deduce
                 {:when        #{(?item :grocery/name ?name)
                                 (?item :grocery/done ?done)}
                  :assert      #{(?item :grocery/item {:name ?name :done ?done})}
                  :name        :grocery/item
                  :description "Something on the list."})"#
        )]
    );
    // A concept of a relation written in full stands for two forms, the
    // claim and the `deduce`, in one step: `(unless …)` is a premise of
    // the core form, and no rule takes it.
    assert_eq!(
        chain(
            prelude,
            &one(r#"(rule (deduce (?item :demo.grocery/open {:name ?name}))
                      (?item :grocery/name ?name)
                      (unless (?item :grocery/done true))
                      (unless (?name = "milk")))"#)
        )?[1..],
        [step(
            "deduce",
            vec![],
            r#"[(concept :demo.grocery/open :the demo.grocery/open :as {:name ?name})
                        (deduce {:when   #{(?item :grocery/name ?name)
                                           (unless (?item :grocery/done true))
                                           (unless (?name = "milk"))}
                                 :assert #{(?item :demo.grocery/open {:name ?name})}
                                 :name   :demo.grocery/open})]"#
        ),]
    );
    Ok(())
}

/// Dialog has a word for each written form of the agreed spelling and no
/// other. `retract`, `unless` and an `assert` with no premise are none: they
/// are the core's.
/// A written form added here, or taken away, is a change to the table in
/// `src/phase/expand/word.rs`. A view is no word of this table:
/// `view/html` is a built-in macro.
#[dialog_common::test]
fn it_has_a_word_for_each_written_form_and_no_other() -> Result<()> {
    let words = phase::Words::new();
    assert!(words.builtin("view/html").is_some());
    for (written, steps) in [
        (
            "(rule (?i :a.b/go! {}) (assert (?i :a.b/done true)))",
            &["rule"][..],
        ),
        (
            "(rule (deduce (?i :a.b/x {:n ?n})) (?i :a.b/y ?n))",
            &["rule", "deduce"],
        ),
    ] {
        let taken: Vec<String> = chain(&words, &one(written))?
            .into_iter()
            .map(|(step, ..)| step)
            .collect();
        assert_eq!(taken, steps, "{written}");
    }
    for written in [
        "(deduce {:when #{(?i :a.b/y ?n)} :assert #{(?i :a.b/x ?n)}})",
        "(assert (item:1 :a.b/done true))",
        "(retract (item:1 :a.b/done true))",
        "(unless (?i :a.b/done true))",
        "(app/toggle :a.b/done)",
    ] {
        assert_eq!(chain(&words, &one(written))?, [], "{written}");
    }
    Ok(())
}

/// A fact of several relations is split, one fact a relation, by the
/// reader's work and before any rule applies, not by a rule about
/// syntax: what `(assert …)` asserts is already the set of the facts.
#[dialog_common::test]
fn it_reads_a_fact_of_several_relations_before_any_rule_applies() -> Result<()> {
    let written = one(r#"(item:1 :grocery/name "milk" :grocery/done false)"#);
    assert_eq!(
        phase::read::facts(&written),
        one(r#"#{(item:1 :grocery/name "milk") (item:1 :grocery/done false)}"#)
    );
    let asserted = one(r#"(assert (item:1 :grocery/name "milk" :grocery/done false))"#);
    assert_eq!(
        phase::expand(&asserted)
            .map_err(|(_, error)| error)?
            .expect("a core form")
            .form(),
        one(r#"(assert #{(item:1 :grocery/name "milk") (item:1 :grocery/done false)})"#)
    );
    // Each member is said where it was written: the fact, and which of
    // its relations it is.
    let core = phase::expand(&asserted)
        .map_err(|(_, error)| error)?
        .expect("a core form");
    assert_eq!(
        core.assert
            .iter()
            .map(|member| (member.at.clone(), member.pair))
            .collect::<Vec<_>>(),
        [
            (vec![Segment::Item(0)], Some(0)),
            (vec![Segment::Item(0)], Some(1))
        ]
    );
    Ok(())
}

/// `(all form…)` is no form: a rule about syntax that stands for several
/// forms concludes several `(syntax …)` (the maintainer, 2026-12-13), so
/// `all` is refused as any name nothing defines is, here `frobnicate`,
/// with the same variant and the same words. What a step that gave
/// several holds them in, [`phase::expand::SEVERAL`], is the notation's
/// own: a document naming it is refused `Reserved`.
#[dialog_common::test]
fn it_refuses_all_as_any_name_nothing_defines() -> Result<()> {
    let write = "(assert (item:1 :grocery/done true))";
    let fact = "(item:1 :grocery/done true)";
    let other = "(item:2 :grocery/done true)";
    // At the top level, as a write's head, and as a premise.
    for written in [
        format!("(NAME {write})"),
        format!("(assert (NAME {fact} {other}))"),
        format!("(rule {fact} @name :grocery/x (NAME {other}) (assert {fact}))"),
    ] {
        let all = refusals(&written.replace("NAME", "all"))?;
        let unknown = refusals(&written.replace("NAME", "frobnicate"))?;
        assert!(
            matches!(
                (all.as_slice(), unknown.as_slice()),
                ([Error::Unknown(_)], [Error::Unknown(_)])
                    | ([Error::Refused(_)], [Error::Refused(_)])
            ),
            "{written}: {all:?} beside {unknown:?}"
        );
        assert_eq!(
            all.iter().map(ToString::to_string).collect::<Vec<_>>(),
            unknown
                .iter()
                .map(|error| error.to_string().replace("frobnicate", "all"))
                .collect::<Vec<_>>(),
            "{written}"
        );
    }
    let several = refusals(&format!("({} {write})", phase::expand::SEVERAL))?;
    assert!(
        matches!(several.as_slice(), [Error::Reserved(said)] if said.contains(phase::expand::SEVERAL)),
        "{several:?}"
    );
    Ok(())
}

/// `(all …)` is refused as a name nothing defines is in every place it
/// can be written: alone, as a write's head or premise, in a `select`'s
/// report or premise, and as a `rule`'s head. The same variant, the same
/// words (the name aside), at the same path and span; nothing is written.
/// The other name is `zap`, of `all`'s length, so the spans compare;
/// `frobnicate` refuses alike (`it_refuses_all_as_any_name_nothing_defines`).
#[dialog_common::test]
async fn all_is_refused_as_a_name_nothing_defines_is_in_every_position() -> Result<()> {
    let fact = "(item:1 :grocery/done true)";
    let other = "(item:2 :grocery/done true)";
    let read = "(?i :grocery/done ?d)";
    // Each refusal's variant, words, path and span.
    type Said = (String, String, Vec<Segment>, String);
    let diagnosed = |text: &str| -> Result<Vec<Said>> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let claims: String = forms(GROCERY)?
            .iter()
            .filter(|form| matches!(form.applies(), Some("concept")))
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        let checked = check(&analyzer, &claims);
        analyzer.applied(&checked);
        anyhow::ensure!(checked.refusals().next().is_none());
        let checked = check(&analyzer, text);
        Ok(checked
            .refusals()
            .map(|diagnostic| {
                let variant = format!("{:?}", diagnostic.refusal)
                    .split('(')
                    .take(2)
                    .collect::<Vec<_>>()
                    .join("(");
                (
                    variant,
                    diagnostic.message.clone(),
                    diagnostic.path.clone(),
                    format!("{:?}", diagnostic.span),
                )
            })
            .collect())
    };
    for written in [
        format!("(NAME (assert {fact}))"),
        format!("(assert (NAME {fact} {other}))"),
        format!("(rule {fact} @name :grocery/x (NAME {other}) (assert {fact}))"),
        format!("(select (NAME {read} {read}))"),
        asking(&format!("{read} (NAME {read})")),
    ] {
        let all = diagnosed(&written.replace("NAME", "all"))?;
        let unknown = diagnosed(&written.replace("NAME", "zap"))?;
        assert_eq!(all.len(), 1, "{written}: {all:?}");
        assert_eq!(
            all,
            unknown
                .iter()
                .map(|(variant, message, path, span)| (
                    variant.replace("zap", "all"),
                    message.replace("zap", "all"),
                    path.clone(),
                    span.clone()
                ))
                .collect::<Vec<_>>(),
            "{written}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(GROCERY).await?;
        let given = notebook
            .submit(&written.replace("NAME", "all"))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&given, Err(Ok(Error::Unknown(_) | Error::Refused(_)))),
            "{written}: {given:?}"
        );
        assert_eq!(
            notebook.submit(&asking(&read)).await?.0,
            Vec::<String>::new(),
            "{written}: nothing is written"
        );
    }
    Ok(())
}

/// A rule about syntax concluding several `(syntax …)` drops none: a
/// member that is no core form, a word nothing defines or a constant, is
/// refused as the single conclusion is, with the same words, said as that member and never as the name that
/// holds several. Nothing of the use is written, its assert included. A
/// `select` is a form like any other, and answers.
#[dialog_common::test]
async fn a_rule_concluding_several_forms_refuses_one_that_is_no_core_form() -> Result<()> {
    let rule = |conclusions: &str| {
        format!(
            "(deduce {{:when #{{(?f :syntax-form `(app/twice ?a))}} :assert #{{{conclusions}}}}} @name :twice)"
        )
    };
    let use_ = "(app/twice (item:1 :grocery/done true))";
    for (several, single) in [
        (
            "(?f :syntax-expansion* `(assert ?a)) (?f :syntax-expansion* `(frobnicate ?a))",
            "(?f :syntax-expansion* `(frobnicate ?a))",
        ),
        (
            "(?f :syntax-expansion* `(assert ?a)) (?f :syntax-expansion* `42)",
            "(?f :syntax-expansion* `42)",
        ),
        (
            "(?f :syntax-expansion* `(assert ?a)) (?f :syntax-expansion* `(select ?a))",
            "(?f :syntax-expansion* `(select ?a))",
        ),
    ] {
        let both = driven_refusals(&format!("{}\n{use_}", rule(several))).await?;
        let one = driven_refusals(&format!("{}\n{use_}", rule(single))).await?;
        let mut notebook = Notebook::open().await?;
        notebook.submit(GROCERY).await?;
        let given = notebook
            .submit(&format!("{}\n{use_}", rule(several)))
            .await
            .map_err(|error| error.downcast::<Error>());
        // A form may stand for a select beside a write, and both are done.
        if single.contains("(select") {
            assert_eq!((&both, &one), (&Vec::new(), &Vec::new()));
            let row = "(item:1 :grocery/done true)".to_string();
            assert!(
                matches!(&given, Ok((rows, _)) if rows == &[row]),
                "{given:?}"
            );
            continue;
        }
        let ([both], [one]) = (both.as_slice(), one.as_slice()) else {
            panic!("{several}: {both:?} beside {one:?}");
        };
        assert!(
            matches!(both, Error::Unknown(_) | Error::Refused(_)),
            "{several}: {both:?}"
        );
        let (both_said, one_said) = (both.to_string(), one.to_string());
        // A rule refused where it is written is refused with the rule in
        // its words, and the two rules differ.
        let why = |said: &str| match said.starts_with("(deduce ") {
            true => said.split_once("}): ").map(|(_, why)| why.to_string()),
            false => Some(said.to_string()),
        };
        assert_eq!(why(&both_said), why(&one_said), "{several}");
        assert!(
            !both_said.contains(phase::expand::SEVERAL),
            "{several}: {both_said}"
        );
        assert!(
            matches!(&given, Err(Ok(Error::Refused(_) | Error::Unknown(_)))),
            "{several}: {given:?}"
        );
        assert_eq!(
            notebook.submit("(select (?i :grocery/done ?d))").await?.0,
            Vec::<String>::new(),
            "{several}: nothing is written"
        );
    }
    Ok(())
}

/// A rule about syntax the prelude writes refuses a form at the part the
/// author wrote: the relation a rule says after `:the`.
#[dialog_common::test]
fn it_says_a_refusal_of_a_rule_about_syntax_at_the_written_part() -> Result<()> {
    let refused = |text: &str| -> Result<Vec<(Vec<Segment>, Error)>> {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, &format!("{GROCERY}\n{text}"));
        Ok(checked
            .refusals()
            .filter_map(|diagnostic| {
                diagnostic
                    .refusal
                    .clone()
                    .map(|error| (diagnostic.path.clone(), error))
            })
            .collect())
    };
    let the = refused(
        "(rule (deduce (?item :grocery/entry {:name ?name})) :the :demo.grocery/entry
           (?item :grocery/name ?name))",
    )?;
    assert!(
        matches!(the.as_slice(), [(path, Error::Refused(message))]
            if path == &[Segment::Item(9), Segment::Item(2)] && message.contains("says `:the`")),
        "{the:?}"
    );
    Ok(())
}

/// A document may write a rule about syntax for a written form of its
/// own, here `app/toggle`, which expands to a `rule`. Its use runs:
/// the command flips the flag.
#[dialog_common::test]
async fn it_expands_a_written_form_a_document_defines() -> Result<()> {
    const TOGGLE: &str = r#"(deduce {:when   #{(?f :syntax-form `(app/toggle ?flag ?command))}
         :assert #{(?f :syntax-expansion* `(rule (_ ?command {:item ?item})
                             (?item ?flag ?was)
                             (?was boolean-not ?flipped)
                             (assert (?item ?flag ?flipped))))}} @name :grocery/toggle)"#;
    const USE: &str = "(app/toggle :grocery/done :grocery/toggle!)";
    // Through the analyzer, with the claims alone: the rule is kept, and
    // its use is a rule like any.
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{claims}\n{TOGGLE}\n{USE}"))
        .await?;
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk" :grocery/done false))"#)
        .await?;
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done true)"]
    );
    Ok(())
}

/// A use under `unless` names the premise it is of, counted as they are
/// written: a fact of several relations is one.
#[dialog_common::test]
fn it_numbers_a_use_under_unless_by_its_premise() -> Result<()> {
    const RULE: &str = r#"
        (concept :m/go :the xyz.m/go :as text)
        (concept :m/a :the xyz.m/a :as any)
        (concept :m/c :the xyz.m/c :as any)
        (concept :m/d :the xyz.m/d :as any)
        (concept :out/r :the xyz.out/r :as any)
        (rule (deduce (?x :out/r* ?g))
          (?x :m/go ?g) (unless (?x :m/a* 5 :m/c* 3)) (unless (?x :m/d* 1)))"#;
    let core = phase::expand(&form(RULE, "deduce")?)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    let resolved = phase::resolve(&core, &relations(RULE)?).map_err(|(_, e)| e)?;
    let mut under: Vec<_> = resolved
        .uses
        .iter()
        .filter(|used| used.produced.0 == "unless")
        .map(|used| (used.name.to_string(), used.produced.1))
        .collect();
    under.sort();
    assert_eq!(
        under,
        [(":m/a*", 0), (":m/c*", 0), (":m/d*", 1)].map(|(name, at)| (name.to_string(), at))
    );
    Ok(())
}

/// Resolving the toggle gives the primitive `induce` (listing R1, with
/// the record of the command and of `item` each one value), and a use
/// for each short name, with the part it produced (listing U).
#[dialog_common::test]
fn it_resolves_the_toggle_to_its_primitive_form_and_its_uses() -> Result<()> {
    let relations = relations(GROCERY)?;
    let core = phase::expand(&form(GROCERY, "assert")?)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    let resolved = phase::resolve(&core, &relations).map_err(|(_, e)| e)?;
    assert_eq!(
        resolved.primitive.form(),
        core_form(
            r#"(induce
                 {:when   #{(:channel claim-one
                              {:the :demo.grocery/toggle :of _
                               :is {:item (entity ?item) ... _}})
                            (:memory claim-one
                              {:the :demo.grocery/item :of ?item
                               :is {:done (boolean ?done) ... _}})
                            (?done boolean-not ?flipped)}
                  :assert #{(:memory claim-one
                              {:the :demo.grocery/done :of ?item :is ?flipped})}
                  :on          :demo.grocery/toggle
                  :description "Toggling an item flips whether it is done."})"#
        )
    );
    let uses: Vec<String> = resolved
        .uses
        .iter()
        .map(|used| {
            let printed = used.form().to_string();
            // The reference of a claim is a hash: shown as its kind.
            printed
                .split_whitespace()
                .map(|word| match word.split_once(':') {
                    Some((kind @ ("concept" | "inferred"), _)) => format!("{kind}:‹›"),
                    _ => word.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    assert_eq!(
        uses,
        [
            "{:name :grocery/toggle! :refers concept:‹› :produced [:when 0]}",
            "{:name :grocery/item :refers concept:‹› :produced [:when 1]}",
            "{:name :grocery/done :refers concept:‹› :produced [:assert 0]}",
        ]
    );

    let item = phase::expand(&form(GROCERY, "deduce")?)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(
        phase::resolve(&item, &relations)
            .map_err(|(_, e)| e)?
            .primitive
            .bare()
            .form(),
        core_form(
            r#"(deduce
                 {:when   #{(:memory claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})
                            (:memory claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
                  :assert #{(_ claim-one {:the :demo.grocery/item :of ?item
                                           :is {:name ?name :done ?done}})}})"#
        )
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `claims`, and
/// the shapes it keeps, each as it is laid out.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{claims}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Shaped(shaped) => {
                // The rules it is stored as by their entities: a compiled
                // rule holds variables numbered as it was compiled.
                let stored: Vec<_> = shaped.stored.iter().map(DeductiveRule::this).collect();
                let mut shape = (**shaped).clone();
                shape.stored.clear();
                shape.source = None;
                Some(format!("shaped {shape:?} stored {stored:?}"))
            }
            _ => None,
        })
        .collect())
}

/// The primitive forms, given as text, compile to the rules the written
/// forms do: the same entities.
#[dialog_common::test]
fn it_compiles_the_primitive_forms_to_the_rules_the_written_ones_compile_to() -> Result<()> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let written = rules(GROCERY, "")?;
    assert_eq!(written.len(), 3, "{written:?}");
    let primitive = rules(
        &claims,
        r#"(deduce
             {:when   #{(:memory claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})
                        (:memory claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
              :assert #{(_ claim-one {:the :demo.grocery/item :of ?item
                                       :is {:name ?name :done ?done}})}})
           (induce
             {:when   #{(:channel claim-one
                          {:the :demo.grocery/toggle :of _
                           :is {:item (entity ?item) ... _}})
                        (:memory claim-one
                          {:the :demo.grocery/item :of ?item
                           :is {:done (boolean ?done) ... _}})
                        (?done boolean-not ?flipped)}
              :assert #{(:memory claim-one
                          {:the :demo.grocery/done :of ?item :is ?flipped})}
              :on     :demo.grocery/toggle})
           (deduce
             {:when   #{(:memory claim-one
                          {:the :demo.grocery/item :of ?item
                           :is {:name (text ?name) :done (boolean ?done) ... _}})}
              :assert #{(_ claim-one 
                          {:the :demo.grocery/row :of ?item
                           :is {:html [:li
                                       [:input {:type "checkbox" :checked ?done
                                                :on/change (grocery/toggle! {:item ?item})}]
                                       ?name]}})}})"#,
    )?;
    assert_eq!(primitive, written);
    Ok(())
}

/// What a rule is called is no part of it: an `induce` with a `:name` is
/// refused where it is compiled, with `:on` or without.
#[dialog_common::test]
fn it_refuses_a_name_among_the_parts_of_an_induce() -> Result<()> {
    let relations = relations(GROCERY)?;
    for on in ["", ":on :grocery/toggle!"] {
        let core = phase::expand(&one(&format!(
            "(induce {{:when   #{{(_ :grocery/toggle! {{:item ?item}})
                                (?item :grocery/done ?done) (?done boolean-not ?flipped)}}
                      :assert #{{(?item :grocery/done ?flipped)}}
                      :name   :grocery/flip {on}}})"
        )))
        .map_err(|(_, e)| e)?
        .expect("a core form");
        let resolved = phase::resolve(&core, &relations).map_err(|(_, e)| e)?;
        let refused = phase::compile(&resolved.primitive);
        assert!(
            matches!(&refused, Err(Error::NameWithin(name)) if name == ":grocery/flip"),
            "{on}: {refused:?}"
        );
    }
    Ok(())
}

/// The toggle runs: a command flips an item's flag, through the concept,
/// whose record is one value.
#[dialog_common::test]
async fn it_runs_the_toggle() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(r#"(assert (item:1 :grocery/name "milk" :grocery/done false))"#)
        .await?;
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done true)"]
    );
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/item {:name ?n}))")
            .await?
            .0,
        [r#"(item:1 :grocery/item {:done true :name "milk"})"#]
    );
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done false)"]
    );
    Ok(())
}

/// Two claims of one name and different value types are both kept; a use
/// resolves to the one its terms fit. A use that fits both is refused,
/// naming both, and one that fits neither, naming both.
#[dialog_common::test]
fn it_tells_claims_of_one_name_apart_by_their_signature() -> Result<()> {
    let claims = "(concept :grocery/size :the demo.grocery/label :as text)
       (concept :grocery/size :the demo.grocery/count :as natural)";
    let relations = relations(claims)?;
    let resolve = |text: &str| {
        let core = phase::expand(&one(text))?.expect("a core form");
        phase::resolve(&core, &relations).map(|resolved| resolved.primitive.bare().form())
    };
    assert_eq!(
        resolve("(assert (item:1 :grocery/size \"large\"))").map_err(|(_, e)| e)?,
        core_form(
            r#"(assert (:memory claim-one {:the :demo.grocery/label :of item:1 :is "large"}))"#
        )
    );
    assert_eq!(
        resolve("(assert (item:1 :grocery/size 3))").map_err(|(_, e)| e)?,
        core_form(
            r#"(assert (:memory claim-one {:the :demo.grocery/count :of item:1 :is (natural 3)}))"#
        )
    );
    assert_eq!(
        resolve(
            "(induce {:when   #{(?i :grocery/size (text ?s))}
                          :assert #{(?i :grocery/size 3)}})"
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:when #{(:memory claim-one {:the :demo.grocery/label :of ?i :is (text ?s)})}
                        :assert #{(:memory claim-one {:the :demo.grocery/count :of ?i :is (natural 3)})}})"#
        )
    );
    let ambiguous = resolve(
        "(induce {:when   #{(?i :grocery/size ?s)}
                                      :assert #{(?i :grocery/size 3)}})",
    );
    assert!(
        matches!(&ambiguous, Err((_, Error::Several(_, heads, _))) if heads == &[
            "(:grocery/size natural)".to_string(),
            "(:grocery/size text)".to_string(),
        ]),
        "{ambiguous:?}"
    );
    let unfitting = resolve("(assert (item:1 :grocery/size true))");
    assert!(
        matches!(&unfitting, Err((_, Error::Unfitting(_, claims))) if claims.len() == 2),
        "{unfitting:?}"
    );
    Ok(())
}

/// A refusal raised by the resolve phase is said at the part of the form
/// as written: here the relation of the second relation of a fact
/// written with two, which expanding made a member of its own.
#[dialog_common::test]
fn it_says_a_refusal_of_the_resolve_phase_at_the_written_part() -> Result<()> {
    let text = format!(
        "{GROCERY}\n(rule (_ :grocery/toggle! {{:item ?i}}) @name :grocery/priced\n  \
         (?i :grocery/name ?n :grocery/price ?p)\n  (assert (?i :grocery/done true)))"
    );
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &text);
    let refused: Vec<_> = checked.refusals().collect();
    let [refused] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert!(matches!(&refused.refusal, Some(Error::Undeclared(name)) if name == ":grocery/price"));
    assert_eq!(
        refused.path,
        vec![Segment::Item(9), Segment::Item(1), Segment::Item(2)]
    );
    let span = refused.span.expect("a place");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        &lines[span.start.line as usize][span.start.column as usize..],
        ":grocery/price ?p)"
    );
    Ok(())
}

/// Every kind of premise a stored rule body holds on this branch has a
/// primitive spelling, both ways: read, made the engine's premise, and
/// given back, it is the form it was. A fact the compile step makes is
/// the attribute premise of its relation, given back as that fact; a
/// concept read is given back a fact a field.
#[dialog_common::test]
fn it_spells_every_kind_of_engine_premise_both_ways() -> Result<()> {
    use dialog_notation::phase::{Premise, engine};
    use dialog_query::Proposition;
    use dialog_query::constraint::Constraint;
    let kind = |proposition: &Proposition| match proposition {
        Proposition::Attribute(_) => "attribute",
        Proposition::OptionalAttribute(_) => "optional attribute",
        Proposition::Concept(_) => "concept",
        Proposition::Formula(_) => "formula",
        Proposition::Constraint(Constraint::Equality(_)) => "==",
        Proposition::Constraint(Constraint::LessThan(_)) => "<",
        Proposition::Constraint(Constraint::AtMost(_)) => "<=",
        Proposition::Constraint(Constraint::GreaterThan(_)) => ">",
        Proposition::Constraint(Constraint::AtLeast(_)) => ">=",
        Proposition::Constraint(Constraint::StartsWith(_)) => "starts-with",
        Proposition::Constraint(Constraint::TypeOf(_)) => "type",
        Proposition::Constraint(Constraint::Coalesce(_)) => "coalesce",
        Proposition::Constraint(Constraint::Partition(_)) => "collection-partition",
        Proposition::Resolver(_) => "resolver",
        Proposition::Shaped(_) => "shaped",
    };
    for (text, expected) in [
        (
            "(_ claim-one {:the :demo.grocery/done :of ?item :is (boolean ?done)})",
            "attribute",
        ),
        (
            "(:channel claim-one {:the :demo.grocery/toggle :of _ :is ?payload})",
            "attribute",
        ),
        (
            "(_ claim-one {:the :demo.todo/due :of ?todo :is (option (text ?due))})",
            "optional attribute",
        ),
        ("(?done boolean-not ?flipped)", "formula"),
        ("({:of ?n :with 1} math-sum ?total)", "formula"),
        ("(?a = ?b)", "=="),
        ("(?n < 10)", "<"),
        ("(?n <= 10)", "<="),
        ("(?n > 10)", ">"),
        ("(?n >= 10)", ">="),
        (r#"(?name starts-with "Oat")"#, "starts-with"),
        ("(text ?name)", "type"),
        ("({:source ?a :fallback ?b} coalesce ?c)", "coalesce"),
        ("(?node tree-block {:bytes ?bytes})", "resolver"),
        ("(?key key-part {:kind ?kind})", "formula"),
    ] {
        let premise = Premise::read(&one(text))?;
        let proposition = engine::proposition(&premise)?;
        assert_eq!(kind(&proposition), expected, "{text}");
        let back = engine::premises(&proposition)?;
        assert_eq!(
            back,
            std::slice::from_ref(&premise),
            "{text}: {proposition:?}"
        );
        assert_eq!(back[0].form().to_string(), one(text).to_string(), "{text}");
    }
    // A fact as the compile step makes it: the attribute premise of its
    // relation, its value typed as it is written.
    let compiled = phase::compile(
        &phase::Definition::read(&one(
            "(deduce {:when #{(_ claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})}
                      :assert #{(_ claim-many {:the :demo.grocery/tag :of ?item :is ?name})}})",
        ))
        .map_err(|(_, e)| e)?,
    )?;
    let [Step::Deduce(rule)] = compiled.steps.as_slice() else {
        panic!("{:?}", compiled.steps);
    };
    let when = &rule.descriptor().when;
    assert_eq!(kind(&when[0]), "attribute");
    let back = engine::premises(&when[0])?;
    let [Premise::Fact(fact)] = back.as_slice() else {
        panic!("{back:?}");
    };
    assert_eq!(fact.the, phase::The::Attribute("demo.grocery/name".into()));
    assert_eq!(fact.selector, phase::Selector::One);
    assert!(
        fact.is.to_string().starts_with("(text ?"),
        "{}",
        fact.form()
    );
    // A record in a fact's value, in what `entity-from` is given, and a
    // read of a keyed collection's entry by its key: each one premise
    // holding what was written in its cell, given back as written (the
    // entity a write is about named `?this`, as a stored rule names it).
    let compiled = phase::compile(
        &phase::Definition::read(&one(
            "(induce {:when #{(_ claim-many {:the :demo.grocery/item :of ?item :is {:name ?name ... _}})
                              ({:payload {:item ?item}} entity-from ?e)
                              (_ claim-one {:the {:domain :app.list.item :name ?key} :of ?list :is ?item})}
                      :assert #{(:memory claim-many {:the :demo.grocery/tag :of ?e :is ?name})}})",
        ))
        .map_err(|(_, e)| e)?,
    )?;
    let [Step::Induce(rule)] = compiled.steps.as_slice() else {
        panic!("{:?}", compiled.steps);
    };
    let when = &rule.descriptor().induce.when;
    assert_eq!(when.len(), 3, "{when:?}");
    let mut shown = Vec::new();
    for proposition in when {
        assert_eq!(kind(proposition), "shaped", "{proposition}");
        let back = engine::premises(proposition)?;
        let [premise] = back.as_slice() else {
            panic!("{back:?}");
        };
        shown.push(premise.form().to_string());
    }
    shown.sort();
    assert_eq!(
        shown,
        [
            "(_ claim-many {:the :demo.grocery/item :of ?item :is {:name ?name ... _}})",
            "(_ claim-one {:the {:domain :app.list.item :name ?key} :of ?list :is ?item})",
            "({:payload {:item ?item}} entity-from ?this)",
        ]
    );
    // A partition holds the pattern its members are told by in its
    // cell: the one premise, given back as written.
    let compiled = phase::compile(
        &phase::Definition::read(&one(
            r#"(deduce {:when #{(_ claim-one {:the :demo.grocery/tags :of ?item :is ?tags})
                              ({:of ?tags :by ["new" _]} collection-partition {:match ?new :rest _})}
                      :assert #{(_ claim-one {:the :demo.grocery/new :of ?item :is ?new})}})"#,
        ))
        .map_err(|(_, e)| e)?,
    )?;
    let [Step::Deduce(rule)] = compiled.steps.as_slice() else {
        panic!("{:?}", compiled.steps);
    };
    let descriptor = rule.descriptor();
    let partitions: Vec<&Proposition> = descriptor
        .when
        .iter()
        .filter(|proposition| kind(proposition) == "collection-partition")
        .collect();
    let [partition] = partitions.as_slice() else {
        panic!("{:?}", descriptor.when);
    };
    let back = engine::premises(partition)?;
    let [premise] = back.as_slice() else {
        panic!("{back:?}");
    };
    assert_eq!(
        premise.form().to_string(),
        r#"({:of ?tags :by ["new" _]} collection-partition {:match ?new :rest _})"#
    );
    Ok(())
}

/// A record may hold a member that may be missing, `(option text)`, in
/// every phase: in a claim's value type, in a premise's record, in a
/// head. A command with `:due` and one without are each read back by a
/// rule that reads `(option ?due)`, and the todo of the one without has
/// no due date (`design/relations/haiku/guide.md`, "Commands").
#[dialog_common::test]
async fn it_reads_and_writes_a_member_that_may_be_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :todo/create :the app.todo/create
                 :as {:title text :due (option text)})
               (concept :todo/title :the app.todo/title :as text)
               (concept :todo/due :the app.todo/due :as (option text))
               (concept :todo/card :the app.todo/card
                 :as {:title text :due (option text)})

               (induce {:when   #{(_ :todo/create! {:title ?title :due (option ?due)})
                                  ({:title ?title} entity-from ?todo)}
                        :assert #{(?todo :todo/title ?title :todo/due (option ?due))
                                  (?todo :todo/card {:title ?title :due (option ?due)})}})"#,
        )
        .await?;
    notebook
        .submit(
            r#"(:todo/create! {:title "Buy milk" :due "today"})
               (:todo/create! {:title "Call mom"})"#,
        )
        .await?;
    let titles = notebook.submit("(select (?t :todo/title ?x))").await?.0;
    assert_eq!(titles.len(), 2, "{titles:?}");
    let dues = notebook.submit("(select (?t :todo/due _))").await?.0;
    assert_eq!(dues.len(), 1, "{dues:?}");
    assert!(dues[0].ends_with(r#":todo/due "today")"#), "{dues:?}");
    let mut cards: Vec<String> = notebook
        .submit("(select (?t :todo/card {:title ?x :due (option ?d)}))")
        .await?
        .0
        .into_iter()
        .map(|row| {
            row.split_once(" :todo/card ")
                .map(|(_, card)| card.to_string())
                .unwrap_or(row)
        })
        .collect();
    cards.sort();
    assert_eq!(
        cards,
        [
            r#"{:due "today" :title "Buy milk"})"#,
            r#"{:title "Call mom"})"#,
        ]
    );
    Ok(())
}

/// A record's member is written with a keyword, `{:text entity}`, and a
/// dictionary's key type with a bare type word, `{text entity}`: two
/// things, in a claim and in a fact, read and printed apart.
#[dialog_common::test]
async fn it_tells_a_member_named_as_a_type_word_from_a_dictionary() -> Result<()> {
    let record = one("(concept :doc/meta :the demo.doc/meta :as {:text text})");
    let dictionary = one("(concept :doc/index :the demo.doc.index :as {text entity})");
    // The reader reads the record the name is applied to as the call of
    // its fields, `(:doc/meta {:text text})`; the claim shows it back as
    // the record, and the dictionary as the dictionary.
    let shown = |claim: &Syntax| -> Result<String> {
        Ok(phase::Claim::read(claim)
            .map_err(|(_, e)| e)?
            .spelled()
            .to_string())
    };
    assert_eq!(
        shown(&record)?,
        "(concept :doc/meta :the demo.doc/meta :as {:text text})"
    );
    assert_eq!(
        shown(&dictionary)?,
        "(concept :doc/index :the demo.doc.index :as {text entity})"
    );
    let typed = |claim: &Syntax| -> Result<phase::Type> {
        Ok(phase::Claim::read(claim).map_err(|(_, e)| e)?.value)
    };
    assert!(matches!(typed(&record)?, phase::Type::Record(members) if members[0].0 == "text"));
    assert!(matches!(typed(&dictionary)?, phase::Type::Keyed { key, .. } if key == "text"));

    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{record}\n{dictionary}")).await?;
    notebook
        .submit(r#"(assert (doc:1 :doc/meta {:text "hello"})) (assert (doc:1 :doc/index {"intro" doc:2}))"#)
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?d :doc/meta {:text ?t}))")
            .await?
            .0,
        [r#"(doc:1 :doc/meta {:text "hello"})"#]
    );
    assert_eq!(
        notebook.submit("(select (?d :doc/index {?k ?v}))").await?.0,
        ["(doc:1 :doc/index {\"intro\" doc:2})"]
    );
    Ok(())
}

/// The refusals `text` meets, after `GROCERY`'s claims alone.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{claims}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// [`refusals`], the rules about syntax of `text` read by the driver.
async fn driven_refusals(text: &str) -> Result<Vec<Error>> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = driven::check(&analyzer, &format!("{claims}\n{text}")).await?;
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Every `:the` is `domain/name`, its domain holding a `.`.
#[dialog_common::test]
fn it_refuses_an_attribute_whose_domain_has_no_dot() -> Result<()> {
    let refused = refusals("(concept :grocery/size :the grocery/size :as text)")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("dotted domain")),
        "{refused:?}"
    );
    assert!(refusals("(concept :grocery/size :the demo.grocery/size :as text)")?.is_empty());
    Ok(())
}

/// A concept's relation is the claim declared for it, or written in
/// full in its head, or, where no claim declares its name, the claim it
/// infers (`tests/inferred.rs`). One whose record no claim of its name
/// has is refused, naming the relation and saying what to write. A
/// concept says no `:the`.
#[dialog_common::test]
async fn it_takes_a_concepts_relation_from_a_claim_or_from_its_head() -> Result<()> {
    let concept = "(rule (deduce (?item :grocery/entry {:name ?name}))
       (?item :grocery/name ?name))";
    let refused = refusals(concept)?;
    assert!(
        matches!(refused.as_slice(), [Error::ClaimlessConcept(_, name, _)] if name == "grocery/entry"),
        "{refused:?}"
    );
    assert!(
        refusals(&format!(
            "(concept :grocery/entry :the demo.grocery/entry :as {{:name text}})
             {concept}"
        ))?
        .is_empty()
    );
    let refused = refusals(&format!(
        "(concept :grocery/entry :the demo.grocery/entry :as {{:label text}})
         {concept}"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)]
            if message.contains("`:grocery/entry`")
                && message.contains("declare a concept for it")
                && message.contains("write the relation in full")),
        "{refused:?}"
    );
    let said = refusals(
        "(rule (deduce (?item :grocery/entry {:name ?name})) :the :demo.grocery/entry
           (?item :grocery/name ?name))",
    )?;
    assert!(
        matches!(said.as_slice(), [Error::Refused(message)] if message.contains("says `:the`")),
        "{said:?}"
    );
    // Written in full, the relation is the attribute, and a read of it
    // is answered the record.
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(rule (deduce (?item :demo.grocery/entry {:name ?name})) (?item :grocery/name ?name))
               (assert (item:1 :grocery/name "milk"))"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :demo.grocery/entry {:name ?n}))")
            .await?
            .0,
        [r#"(item:1 :demo.grocery/entry {:name "milk"})"#]
    );
    Ok(())
}

/// A document's rule about syntax that doubles a form at each step is
/// refused as an expansion that does not end, past what the form may
/// grow to, long before the steps run out. One that nests a form deeper
/// at each step is refused too, in the words of whichever way the rules are
/// evaluated.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_that_grows_a_form_without_bound() -> Result<()> {
    for (word, template, deep) in [
        ("app/grow", "(app/grow [?x ?x])", false),
        ("app/nest", "(app/nest [[[[[[[[?x]]]]]]]])", true),
    ] {
        let refused = driven_refusals(&format!(
            "(deduce {{:when #{{(?f :syntax-form `({word} ?x))}} \
             :assert #{{(?f :syntax-expansion* `{template})}}}})
             ({word} 1)",
        ))
        .await?;
        assert!(
            match refused.as_slice() {
                [Error::Endless(endless)] => !deep && endless.form == format!("({word} 1)"),
                [Error::Refused(why)] => deep && why.contains("128 deep"),
                _ => false,
            },
            "{word}: {refused:?}"
        );
    }
    Ok(())
}

/// The refusals of each of `documents`, checked one after another by one
/// analyzer, after `GROCERY`'s claims alone.
fn refusals_in_turn(documents: &[&str]) -> Result<Vec<Vec<Error>>> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &claims);
    analyzer.applied(&checked);
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(documents
        .iter()
        .map(|document| {
            check(&analyzer, document)
                .refusals()
                .filter_map(|diagnostic| diagnostic.refusal.clone())
                .collect()
        })
        .collect())
}

/// The signatures of the claims of `name` the forms of `text` declare.
fn signatures(text: &str, name: &str) -> Result<Vec<String>> {
    let mut relations = Relations::new();
    let refused = phase::declare(&forms(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations
        .claims(name)
        .iter()
        .map(|claim| claim.signature())
        .collect())
}

/// A concept that reads a concept written below it declares one claim,
/// the shape of its head whatever the one below reads, and a read of it is
/// not refused as fitting several: a relation's claim is its name, not the
/// type each pass inferred for it. So for a chain of three written in reverse.
#[dialog_common::test]
async fn it_declares_one_claim_for_a_concept_that_reads_one_below_it() -> Result<()> {
    let pair = r#"
      (rule (deduce (?l :demo.a/listing {:title ?t})) (?l :demo.b/entry {:title ?t}))
      (rule (deduce (?e :demo.b/entry {:title ?t})) (?e :grocery/name ?t))"#;
    let refused = refusals(&format!(
        "{pair}\n(select (?l :demo.a/listing {{:title ?t}}))"
    ))?;
    assert!(refused.is_empty(), "{refused:?}");
    assert_eq!(
        signatures(&format!("{GROCERY}\n{pair}"), "demo.a/listing")?,
        ["(:demo.a/listing {:title any})"]
    );

    let chain = r#"
      (rule (deduce (?x :demo.c/top {:title ?t})) (?x :demo.b/middle {:title ?t}))
      (rule (deduce (?x :demo.b/middle {:title ?t})) (?x :demo.a/bottom {:title ?t}))
      (rule (deduce (?e :demo.a/bottom {:title ?t})) (?e :grocery/name ?t))"#;
    let refused = refusals(&format!("{chain}\n(select (?x :demo.c/top {{:title ?t}}))"))?;
    assert!(refused.is_empty(), "{refused:?}");
    for name in ["demo.c/top", "demo.b/middle", "demo.a/bottom"] {
        assert_eq!(
            signatures(&format!("{GROCERY}\n{chain}"), name)?,
            [format!("(:{name} {{:title any}})")]
        );
    }

    // Written in reverse and run, the top of the chain is answered.
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(&format!(
            "{chain}\n(assert (item:1 :grocery/name \"milk\"))"
        ))
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?x :demo.c/top {:title ?t}))")
            .await?
            .0,
        [r#"(item:1 :demo.c/top {:title "milk"})"#]
    );
    Ok(())
}

/// A concept checked again, edited so that a member is of another type,
/// by the analyzer that checked it before: neither definition is judged by
/// the type the other gives the member, whichever is first, and a read of the
/// concept fits both.
#[dialog_common::test]
fn it_takes_a_concept_edited_so_that_a_member_is_of_another_type() -> Result<()> {
    let name = "(rule (deduce (?e :demo.b/entry {:v ?v})) (?e :grocery/name ?v))
         (select (?e :demo.b/entry {:v ?v}))";
    let done = "(rule (deduce (?e :demo.b/entry {:v ?v})) (?e :grocery/done ?v))
         (select (?e :demo.b/entry {:v ?v}))";
    for turns in [[name, done, name], [done, name, done]] {
        let refused = refusals_in_turn(&turns)?;
        assert!(refused.iter().all(Vec::is_empty), "{turns:?}: {refused:?}");
    }
    Ok(())
}

/// A document in the agreed spelling may not claim, or write, a name
/// the notation writes itself, a relation it derives, `dialog.n.c.…`,
/// by a claim or by a command. Each is refused as `Reserved`, and nothing of the document is declared: a
/// later document that reads the claim finds none.
#[dialog_common::test]
fn it_refuses_a_document_that_claims_or_writes_a_name_the_notation_writes() -> Result<()> {
    const DERIVED: &str = "dialog.n.c.abcdefghijklmnopqrstuvwxyz/is";
    for (text, name, short) in [
        (
            format!(
                "(concept :x/y :the {DERIVED} :as text)
                 (deduce {{:when #{{(?e :grocery/name ?n)}} :assert #{{(?e :x/y ?n)}}}})"
            ),
            DERIVED,
            "x/y",
        ),
        (
            format!("(concept :x/forge :the {DERIVED} :as {{:rows any}})"),
            DERIVED,
            "x/forge",
        ),
    ] {
        // The form that names it is refused as `Reserved`; a form that
        // reads the claim it would have declared finds none.
        let refused = refusals(&text)?;
        assert!(
            matches!(refused.first(), Some(Error::Reserved(said)) if said.contains(name))
                && refused[1..]
                    .iter()
                    .all(|error| matches!(error, Error::Undeclared(_))),
            "{text}: {refused:?}"
        );
        // Nothing declared, by the phases or by the analyzer.
        let mut relations = Relations::new();
        let declared = phase::declare(&forms(&text)?, &mut relations);
        assert!(
            declared
                .iter()
                .any(|(_, (_, error))| matches!(error, Error::Reserved(_))),
            "{declared:?}"
        );
        assert!(relations.claims(short).is_empty(), "{text}");
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let each = dialog_notation::compiler::check_forms(&analyzer, &text);
        analyzer.applied(&each);
        assert!(
            each.refusals()
                .any(|refused| matches!(&refused.refusal, Some(Error::Reserved(_)))),
            "{:?}",
            each.diagnostics()
        );
        let read = check(&analyzer, &format!("(select (?e :{short} ?v))"));
        assert!(
            read.refusals()
                .any(|refused| matches!(&refused.refusal, Some(Error::Undeclared(_)))),
            "{text}: {:?}",
            read.diagnostics()
        );
    }
    // A view that repeats a part still claims and writes the rows itself.
    let view = refusals(
        "(concept :list/view :the app.list/view :as {:html any})
         (concept :list/name :the app.list/name :as text)
         (concept :list/item :the app.list.item :as {text entity})
         (concept :todo/title :the app.todo/title :as text)
         (view/html (?list :list/view ?view)
           (?list :list/name ?name)
           (?list :list/item {?position ?todo})
           (?todo :todo/title ?title)
           (?view = [:section [:h1 ?name] [:ul ... (distinct [:li ?title])]]))",
    )?;
    assert!(view.is_empty(), "{view:?}");
    Ok(())
}

/// A select in the older spelling that a constraint, `(?v = "a")`, puts
/// through the phases keeps the checks the older spelling makes of what
/// a document writes: a name of the notation's is `Reserved`, a
/// parameter name of another domain and one too long are refused.
/// The claims of the haiku todo list a count is read over.
const LISTS: &str = r#"
  (concept :list/item :the app.list.item :as {text entity})
  (concept :todo/status :the app.todo/status :as [:todo :done])"#;

/// A count is a concept's, of the rows its premises match, grouped by
/// its head. Where it cannot be counted so, in a select or inside
/// `(unless …)`, it is refused, never dropped.
#[dialog_common::test]
fn it_refuses_a_count_it_cannot_count_and_never_drops_one() -> Result<()> {
    for text in [
        "(select {:l ?l :t ?t} (?l :list/item {_ ?t}) (?n count ?t))",
        "(concept :list/none :the app.list/none :as any) (rule (deduce (?l :list/none ?n))
           (?l :list/item {_ ?t})
           (unless (?t :todo/status :done) (?n count ?t)))",
    ] {
        let refused = refusals(&format!("{LISTS}\n{text}"))?;
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("count")),
            "{text}: {refused:?}"
        );
    }
    // The count a concept gathers in its head is counted, for each list
    // a read of its entries naming only the list roots.
    let counted = refusals(&format!(
        "{LISTS}
         (concept :list/open :the app.list/open :as {{:n any}})
         (rule (deduce (?l :list/open {{:n (count ?t)}}))
           (?l :list/item {{_ _}}) (?l :list/item {{_ ?t}}) (?t :todo/status :todo))"
    ))?;
    assert!(counted.is_empty(), "{counted:?}");
    Ok(())
}

/// A handler in markup a rule or a concept computes as a value is refused
/// where it is written, `Error::Handler`, and nothing is installed:
/// nothing draws such markup, so the handler would never fire. Each
/// handler there once derived an invocation of its own; a handler is
/// now held only in a view's markup (`tests/view_shapes.rs`,
/// `a_handler_in_markup_no_view_holds_is_refused`).
#[dialog_common::test]
fn it_refuses_a_handler_in_a_concepts_markup() -> Result<()> {
    let text = format!(
        r#"{GROCERY}
(concept :grocery/pair :the demo.grocery/pair :as {{:a any :b any}})
(rule (deduce (?item :grocery/pair {{:a ?a :b ?b}}))
  (?item :grocery/name ?name)
  (?a = [:button {{:onclick (:grocery/toggle! {{:item ?item}})}} ?name])
  (?b = [:button {{:onclick (:grocery/toggle! {{:item item:9}})}} "nine"]))"#
    );
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &text);
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect();
    assert!(
        refused.iter().any(|error| matches!(error,
            Error::Handler(handler, why) if handler.contains(":onclick") && why.contains("view"))),
        "{refused:?}"
    );
    // A refused document is refused whole: nothing of it is installed.
    assert!(checked.steps().is_empty(), "{:?}", checked.steps());
    Ok(())
}

/// Two reads of a keyed collection's entries at any key, `{_ ?x}`, each
/// take their own key: one list's entry at "a" and another's at "b" are
/// a pair. A collection holds several entries, so the concept of the
/// pairs holds several a subject, starred.
#[dialog_common::test]
async fn it_reads_two_entries_at_any_key_each_at_its_own() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LISTS).await?;
    notebook
        .submit(
            r#"(assert (list:1 :list/item {"a" item:1}))
               (assert (list:2 :list/item {"b" item:2}))"#,
        )
        .await?;
    // One read alone answers its entry.
    let (one, _) = notebook.submit("(select (?a :list/item {_ ?x}))").await?;
    assert_eq!(one.len(), 2, "{one:?}");
    notebook
        .submit(
            "(concept :list/pair :the app.list/pair :as {:x entity :y entity})
             (rule (deduce (?a :list/pair* {:x ?x :y ?y}))
               (?a :list/item {_ ?x})
               (?b :list/item {_ ?y})
               (?b = list:2))",
        )
        .await?;
    let (rows, _) = notebook
        .submit("(select (?a :list/pair* {:x ?x :y ?y}))")
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// The record a concept of a record answers is held in a variable no
/// variable of the concept can be: one named `?record-1` by the author
/// is the author's.
#[dialog_common::test]
async fn it_keeps_a_concepts_record_apart_from_the_authors_variables() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk"))
               (concept :grocery/card :the demo.grocery/card :as {:name text :other text})
               (rule (deduce (?i :grocery/card {:name ?n :other ?record-1}))
                 (?i :grocery/name ?n)
                 (?record-1 = "x"))"#,
        )
        .await?;
    let (rows, _) = notebook
        .submit("(select (?i :grocery/card {:name ?n :other ?o}))")
        .await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// Every type word a claim may type a value by is a type the engine's
/// premise holds: `(integer ?x)`, a sized one and `(symbol ?x)` too.
#[dialog_common::test]
fn it_spells_a_type_check_of_every_type_word_for_the_engine() -> Result<()> {
    use dialog_notation::phase::{Premise, engine};
    for text in [
        "(integer ?x)",
        "(integer32 ?x)",
        "(symbol ?x)",
        "(natural ?x)",
        "(text ?x)",
    ] {
        let premise = Premise::read(&one(text))?;
        let proposition = engine::proposition(&premise);
        assert!(proposition.is_ok(), "{text}: {proposition:?}");
    }
    Ok(())
}

/// A form `check_forms` refuses declares nothing: a concept refused
/// after its head was declared leaves no concept of that name for the
/// next document.
#[dialog_common::test]
fn it_keeps_no_declaration_of_a_form_check_forms_refuses() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let checked = dialog_notation::compiler::check_forms(
        &analyzer,
        &format!("{claims}\n(rule (deduce (?x :app.my/q ?y)) (?x :grocery/name ?y) (nope ?x))"),
    );
    analyzer.applied(&checked);
    assert!(
        checked.refusals().next().is_some(),
        "{:?}",
        checked.diagnostics()
    );
    let read = check(&analyzer, "(select (?x :app.my/q ?y))");
    let refused: Vec<Error> = read
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Undeclared(name)] if name == ":app.my/q"),
        "{refused:?}"
    );
    Ok(())
}

/// A word Dialog keeps for its own, one of the core's or of the agreed
/// spelling, or a built-in macro, takes no rule of a document.
#[dialog_common::test]
async fn it_refuses_a_document_rule_for_a_word_of_dialogs() -> Result<()> {
    for word in ["concept", "rule", "assert", "unless", "view/html"] {
        let refused = driven_refusals(&format!(
            "(deduce {{:when #{{(?f :syntax-form `({word} ?x))}} \
             :assert #{{(?f :syntax-expansion* `(assert ?x))}}}})",
        ))
        .await?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)]
                if why.contains(&format!("the operator `{word}`, which is Dialog-DB's own"))),
            "{word}: {refused:?}"
        );
    }
    Ok(())
}

/// A rule about syntax that a form expands to is refused, and says that it
/// is not in force, so a use of it is not taken for a misspelt word alone.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_that_a_form_expands_to() -> Result<()> {
    let refused = driven_refusals(
        "(concept :g/name :the xyz.g/name :as text)
         (rule (deduce (?f :syntax-expansion* `(rule (deduce (?g :syntax-expansion* (assert (?w :g/name \"x\"))))
                                                       (?g :syntax-form (app/named ?w)))))
                 (?f :syntax-form `(app/define ?w)))
         (app/define ?q)
         (app/named x:1)",
    )
    .await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(why), Error::Unknown(form)]
            if why.contains("is a rule about syntax") && form == "(app/named x:1)"),
        "{refused:?}"
    );
    Ok(())
}

/// A rule about syntax concluding many forms is refused past the limit
/// it crosses, and the refusal says that limit as it is (R11): the syntax
/// nodes an expansion of the form may hold. The bound on steps counts one
/// chain of them, so how many forms one step gives does not reach it.
#[dialog_common::test]
async fn it_says_the_limit_a_rule_concluding_many_forms_crosses() -> Result<()> {
    let concluding = |count: usize, form: &dyn Fn(usize) -> String| {
        let conclusions: Vec<String> = (0..count)
            .map(|at| format!("(?f :syntax-expansion* `{})", form(at)))
            .collect();
        format!(
            "(concept :g/done :the xyz.g/done :as boolean) (concept :g/seen :the xyz.g/seen :as integer)
             (deduce {{:when #{{(?f :syntax-form `(app/many))}} :assert #{{{}}}}} @name :many)
             (app/many)",
            conclusions.join(" ")
        )
    };
    // A `deduce` in its short form is rewritten to the core form.
    let deduced = |at: usize| format!("(rule (deduce (?x :g/done true)) (?x :g/seen {at}))");
    // A write is a core form already, and takes no step of its own.
    let written = |at: usize| format!("(assert (x:{at} :g/done true))");
    assert_eq!(
        driven_refusals(&concluding(33, &deduced)).await?,
        Vec::<Error>::new()
    );
    assert_eq!(
        driven_refusals(&concluding(33, &written)).await?,
        Vec::<Error>::new()
    );
    let refused = driven_refusals(&concluding(200, &written)).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.past.starts_with("the limit of 1056 syntax nodes for this input, \
                                         with expansions of ")),
        "{refused:?}"
    );
    Ok(())
}

/// A document's rule about syntax applies to a whole form: a premise
/// under `unless` it would expand is refused as any unknown premise is,
/// not a panic; and the same rule's expansion of a whole form to what is
/// no core form is refused. Nothing of either document is kept.
#[dialog_common::test]
async fn it_refuses_an_unless_that_expands_to_no_form() -> Result<()> {
    let rule = "(concept :todo/title :the xyz.todo/title :as text)
        (deduce {:when   #{(?f :syntax-form `(app/nothing ?x))}
                 :assert #{(?f :syntax-expansion* `(frobnicate ?x))}} @name :app/nothing)";
    let refusals = async |text: &str| -> Result<(Vec<Error>, usize)> {
        let checked = driven::check(&Analyzer::new()?, &format!("{rule}\n{text}")).await?;
        Ok((
            checked
                .refusals()
                .filter_map(|diagnostic| diagnostic.refusal.clone())
                .collect(),
            checked.steps().len(),
        ))
    };
    let (refused, steps) =
        refusals("(select {:t ?t :x ?x} (?t :todo/title ?x) (unless (app/nothing ?x)))").await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(form)] if form == "(frobnicate ?x)"),
        "{refused:?}"
    );
    assert_eq!(steps, 0);
    let (refused, steps) = refusals("(app/nothing todo:1)").await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(form)] if form == "(frobnicate todo:1)"),
        "{refused:?}"
    );
    assert_eq!(steps, 0);
    Ok(())
}
