//! Rules about syntax evaluated by the rule engine
//! (`dialog_notation::syntax_rules`), checked against what the expander
//! before it gave. That one matched a rule about syntax itself, with no
//! engine, and is gone; `fixtures/expander-before.json` holds what it
//! made of each form these tests compare, written down by it at
//! `db7a60c4a`, the commit before it was removed.
//!
//! An author writes a rule as the notation spells any rule: it reads a
//! form by a pattern after a backtick and concludes facts about the
//! form. The rules are lowered to ordinary rules over the facts a form
//! is kept as, the forms of a text are held in memory, and the engine is
//! asked one query a relation over all of them. An expansion is a form
//! asked about again in the next round; the loop of rounds is the
//! driver's, and so are its bounds.
//!
//! A pattern is matched by the notation's matcher and a template
//! filled by the notation's fill, the ones that expander used, so
//! the rules of `fixtures/core-form.clj` are written here with the
//! fixture's own patterns and templates and checked form for form.
//!
//! The timing tests print lines that start with `SLICE ` (`SLICE port `
//! for the fifteen rules of the core form, `SLICE rules=` for a text of
//! many rules) and assert nothing about time:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test syntax_rules_engine -- --nocapture
//! ```
//!
//! `SLICE_COUNTS=1,10` sets how many forms the first two hold,
//! `SLICE_RULES=50,400` how many rules the third reads, and
//! `SLICE_LATER=20` how many forms it compiles one at a time after the
//! first two.

#![allow(deprecated)]

use std::collections::BTreeMap;
use std::time::Duration;

use dialog_common::time::Instant;

use anyhow::{Context, Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::phase;
use dialog_notation::syntax_rules::{Eval, Expanded, Outcome, Rules, lower};
use dialog_notation::{Analyzer, Error, Step, Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims of the relations the rules of `app/do` reach their result
/// through.
const DO_CLAIMS: &str = r#"
(concept :app-do/assert :the app.do.form/assert :as any)
(concept :app-do/retract :the app.do.form/retract :as any)
"#;

/// `app/do` as facts of its form: each fact an effect asserts, each one
/// it retracts, and the one `induce` that pulls them.
const DO_RULES: [&str; 3] = [
    r#"(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))"#,
    r#"(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/retract
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))"#,
    r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts})))
  @name :app.do/induce
  (?f :syntax-form `(app/do {:when (option #{... ?premises}) ... ?keys}))
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))"#,
];

/// The claims and the rules of `app/do`, the rules in the order written
/// or the opposite one.
fn do_rules(reversed: bool) -> String {
    let mut rules: Vec<&str> = DO_RULES.to_vec();
    if reversed {
        rules.reverse();
    }
    format!("{DO_CLAIMS}\n{}", rules.join("\n"))
}

/// Retagging, as `tests/core_form.rs` writes it.
const RETAG: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// Two asserts and one retract.
const TWO_ASSERTS: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (assert (?i :item/name "seen")) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// No retract.
const NO_RETRACT: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// No assert.
const NO_ASSERT: &str = r#"(app/do {:effect #{(retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// Two premises.
const TWO_PREMISES: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b}) (?i :item/name ?n)}})"#;

/// The relations the forms above read and write.
const ITEMS: &str = r#"
(concept :item/name :the xyz.item/name :as text)
(concept :item/tag :the xyz.item/tag :as text)
(concept :item/retag :the xyz.item/retag :as {:item entity :from text :to text})
(concept :item/add :the xyz.item/add :as {:name text})
"#;

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// What the expander before the driver gave of `form`, `kind` saying
/// which of its answers: the forms its last step gave (`last`), each core
/// form it came to (`cores`), or its one core form (`sets`).
fn before(kind: &str, form: &str) -> Result<Vec<String>> {
    let given: BTreeMap<String, BTreeMap<String, Vec<String>>> =
        serde_json::from_str(include_str!("fixtures/expander-before.json"))?;
    let form = tree(form)?.to_string();
    given
        .get(kind)
        .and_then(|given| given.get(&form))
        .cloned()
        .with_context(|| format!("the expander before was not asked for {kind} of {form}"))
}

/// The form the last step of the expander before gave of `form`.
fn before_last(form: &str) -> Result<Syntax> {
    let given = before("last", form)?;
    tree(given.first().context("a form")?)
}

/// How two results are compared: each is printed and read again, so
/// that both are as the reader gives a form; every named part of the
/// form that is the empty set is left out, since one side writes
/// `:retract #{}` where the other writes no `:retract`; and what is
/// left is named by the reference of the value it is kept as
/// (`Syntax::entity`), which does not depend on the order a set's
/// members or a call's named parts were written in.
fn normal(form: &Syntax) -> Result<String> {
    let mut read = tree(&form.to_string())?;
    if let Some(operand) = read.operand_mut() {
        operand
            .terms
            .retain(|_, term| *term != dialog_notation::syntax_rules::empty_set());
    }
    Ok(read.entity()?.to_string())
}

/// What the rules `text` writes make of each of `forms`.
async fn expanded(text: &str, forms: &[&str]) -> Result<Vec<Result<Expanded, Error>>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read(text)?;
    let forms: Vec<Syntax> = forms.iter().map(|form| tree(form)).collect::<Result<_>>()?;
    Ok(rules.expand(&forms, &operator).await?)
}

/// What the rules of `text` that `expanded` went through are called.
fn went(text: &str, expanded: &Expanded) -> Result<Vec<String>> {
    Ok(Rules::read(text)?.names(&expanded.through))
}

/// The one form the rules `text` writes make of `form`.
async fn one(text: &str, form: &str) -> Result<Syntax> {
    let mut expanded = expanded(text, &[form]).await?;
    let expanded = expanded.remove(0)?;
    match expanded.forms.as_slice() {
        [one] => Ok(one.clone()),
        forms => bail!("{form} came to {} forms", forms.len()),
    }
}

/// How a refusal names the rule `text` writes under `name`: the name and
/// the first characters of the entity the rule is told by, between
/// backticks.
fn said(text: &str, name: &str) -> Result<String> {
    let rules = Rules::read(text)?;
    let at = rules
        .lowered()
        .iter()
        .position(|rule| rule.name.as_deref() == Some(name))
        .with_context(|| format!("a rule called {name}"))?;
    let entity = rules.told()[at].to_string();
    let (_, hash) = entity.rsplit_once(':').context("a rule's entity")?;
    Ok(format!("`{name}#{}`", &hash[..6]))
}

/// What the rules `text` writes make of `form`, each as text, and the
/// warnings said of it.
async fn kept(text: &str, form: &str) -> Result<(Vec<String>, Vec<String>)> {
    let expanded = expanded(text, &[form]).await?.remove(0)?;
    let made = expanded.forms.iter().map(Syntax::to_string).collect();
    Ok((made, expanded.warnings))
}

/// Whether `warnings` are one warning that `form` is concluded of
/// differently by the rules named `names` in `text`, and says what to do.
fn warned_of(text: &str, form: &str, names: [&str; 2], warnings: &[String]) -> Result<()> {
    let [warning] = warnings else {
        bail!("one warning: {warnings:?}");
    };
    anyhow::ensure!(warning.starts_with(form), "{warning}");
    for name in names {
        anyhow::ensure!(warning.contains(&said(text, name)?), "{name}: {warning}");
    }
    for advice in ["uninstall one", "rename the operator", "`unless`"] {
        anyhow::ensure!(warning.contains(advice), "{warning}");
    }
    Ok(())
}

/// Why the rules `text` writes refuse `form`.
async fn refusal(text: &str, form: &str) -> Result<Error> {
    match expanded(text, &[form]).await?.remove(0) {
        Err(error) => Ok(error),
        Ok(expanded) => bail!(
            "{form} is not refused: {:?}",
            expanded
                .forms
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        ),
    }
}

/// Each rule lowers to ordinary rules: text the reader reads back as
/// the same trees, which name no syntax and no relation of an author's
/// writing but the ones the rule names.
#[dialog_common::test]
fn a_rule_lowers_to_ordinary_rules() -> Result<()> {
    for rule in DO_RULES {
        let lowered = lower(&tree(rule)?)?;
        println!(
            "SLICE lowered `{}` to {} rule(s):\n{}",
            lowered.name.as_deref().unwrap_or("a rule with no name"),
            lowered.rules.len(),
            lowered.text()
        );
        for made in &lowered.rules {
            let text = made.to_string();
            assert_eq!(tree(&text)?, *made, "{text} reads back as it was made");
            assert!(!text.contains('`'), "{text} holds no syntax");
            assert!(!text.contains(":syntax-form"), "{text}");
        }
        assert_eq!(lowered.words, ["app/do"]);
    }
    // A key the pattern may find left out is the matcher's to say, so a
    // rule is one rule whatever its pattern.
    for rule in DO_RULES {
        assert_eq!(lower(&tree(rule)?)?.rules.len(), 1);
    }
    Ok(())
}

/// `app/do` comes to the `induce` the expander before gave with the
/// fixture's rules, whichever order the rules are written in.
#[dialog_common::test]
async fn app_do_comes_to_the_induce_the_expander_before_gave() -> Result<()> {
    for reversed in [false, true] {
        let rules = do_rules(reversed);
        for form in [RETAG, TWO_ASSERTS, NO_RETRACT, NO_ASSERT, TWO_PREMISES] {
            let made = one(&rules, form).await?;
            let expected = before_last(form)?;
            assert_eq!(
                normal(&made)?,
                normal(&expected)?,
                "reversed={reversed}: {form}\n engine: {made}\n before: {expected}"
            );
        }
    }
    Ok(())
}

/// A form with two asserts and one retract: each fact is in the set of
/// its kind.
#[dialog_common::test]
async fn a_form_with_two_asserts_and_one_retract() -> Result<()> {
    let made = one(&do_rules(false), TWO_ASSERTS).await?;
    let expected = tree(
        r#"(induce {:when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}
                    :assert #{(?i :item/tag* ?b) (?i :item/name "seen")}
                    :retract #{(?i :item/tag* ?a)}})"#,
    )?;
    assert_eq!(normal(&made)?, normal(&expected)?, "{made}");
    Ok(())
}

/// A form with no retract: the set of what it retracts is empty.
#[dialog_common::test]
async fn a_form_with_no_retract() -> Result<()> {
    let made = one(&do_rules(false), NO_RETRACT).await?;
    assert_eq!(
        made.operand()
            .and_then(|operand| operand.terms.get("retract")),
        Some(&dialog_notation::syntax_rules::empty_set()),
        "{made}"
    );
    let expected = tree(
        r#"(induce {:when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}
                    :assert #{(?i :item/tag* ?b)}})"#,
    )?;
    assert_eq!(normal(&made)?, normal(&expected)?, "{made}");
    Ok(())
}

/// A form that leaves `:when` out is taken by the pattern that names it
/// as a set of whatever members, as the matcher before took it.
#[dialog_common::test]
async fn a_form_that_leaves_a_key_out() -> Result<()> {
    let form = "(app/do {:effect #{(assert (item:1 :item/name \"milk\"))}})";
    let made = one(&do_rules(false), form).await?;
    let expected = before_last(form)?;
    assert_eq!(normal(&made)?, normal(&expected)?, "{made} and {expected}");
    Ok(())
}

/// What the rules give compiles with the compiler as it is.
#[dialog_common::test]
async fn the_result_compiles() -> Result<()> {
    let made = one(&do_rules(false), RETAG).await?;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{ITEMS}\n{made}"));
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("{made} is refused: {}", refused.message);
    }
    assert!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Induce(_))),
        "{made} compiles to an induction"
    );
    Ok(())
}

/// The claims of the relations the rules of `app/assert-each` reach its
/// expansion through.
const EACH_CLAIMS: &str = r#"
(concept :app-each/effect :the app.each.form/effect :as any)
"#;

/// `app/assert-each` as facts of its form: an effect for each fact it
/// names, and the one `app/do` they come to. Its expansion is a form the
/// rules of `app/do` take in the next round.
const EACH_RULES: [&str; 2] = [
    r#"(rule (deduce (?f :app-each/effect* `(assert ?fact))) @name :app.each/effect
  (?f :syntax-form `(app/assert-each #{... ?facts} ... ?premises))
  (?facts collection-member ?fact))"#,
    r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect ?effects :when #{... ?premises}})))
  @name :app.each/do
  (?f :syntax-form `(app/assert-each #{... ?facts} ... ?premises))
  (?f :app-each/effect* ?each) (?effects = (distinct ?each)))"#,
];

/// The rules of `app/do` and of `app/assert-each` together.
fn each_rules() -> String {
    format!(
        "{}\n{EACH_CLAIMS}\n{}",
        do_rules(false),
        EACH_RULES.join("\n")
    )
}

/// `app/assert-each` expands to an `app/do`, which is asked about again
/// and comes to the `induce`: two rounds, the loop outside the engine.
#[dialog_common::test]
async fn an_expansion_is_a_form_the_rules_take_again() -> Result<()> {
    let form = r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
        (_ :item/add! {:name ?n})
        ({:name ?n} entity-from ?i))"#;
    let mut expanded = expanded(&each_rules(), &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(
        went(&each_rules(), &expanded)?,
        ["app.each/do"],
        "one expansion"
    );
    let [made] = expanded.forms.as_slice() else {
        bail!("{} forms", expanded.forms.len());
    };
    let expected = tree(
        r#"(induce {:when #{(_ :item/add! {:name ?n}) ({:name ?n} entity-from ?i)}
                    :assert #{(?i :item/name ?n) (?i :item/tag* "new")}})"#,
    )?;
    assert_eq!(normal(made)?, normal(&expected)?, "{made}");

    // It is what the expander before made of the form with the fixture's
    // rules, and it compiles.
    let expected = before_last(form)?;
    assert_eq!(normal(made)?, normal(&expected)?, "{made} and {expected}");
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{ITEMS}\n{made}"));
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("{made} is refused: {}", refused.message);
    }
    Ok(())
}

/// A form of each kind in one text: every form is asked about in the
/// same rounds, and each comes to its own result.
#[dialog_common::test]
async fn the_forms_of_a_text_are_asked_about_together() -> Result<()> {
    let each = r#"(app/assert-each #{(?i :item/name ?n)} (_ :item/add! {:name ?n}))"#;
    let plain = "(concept :item/name :the xyz.item/name :as text)";
    let expanded = expanded(&each_rules(), &[RETAG, each, plain, NO_RETRACT, RETAG]).await?;
    let forms: Vec<Vec<Syntax>> = expanded
        .into_iter()
        .map(|expanded| expanded.map(|expanded| expanded.forms))
        .collect::<Result<_, _>>()?;
    assert!(forms.iter().all(|forms| forms.len() == 1));
    assert_eq!(forms[0][0].applies(), Some("induce"));
    assert_eq!(forms[1][0].applies(), Some("induce"));
    // A form of a word no rule here takes stands as written.
    assert_eq!(forms[2][0], tree(plain)?);
    assert_eq!(forms[3][0].applies(), Some("induce"));
    // The same form written twice comes to the same result twice.
    assert_eq!(forms[0], forms[4]);
    assert_ne!(forms[0], forms[3]);
    Ok(())
}

/// A form that expands to itself is refused as a cycle, and
/// so is one that comes back to a form it was.
#[dialog_common::test]
async fn a_form_that_expands_to_itself_is_a_cycle() -> Result<()> {
    let itself = r#"(rule (deduce (?f :syntax-expansion* `(app/same ?x))) @name :same
  (?f :syntax-form `(app/same ?x)))"#;
    let error = refusal(itself, "(app/same 1)").await?;
    assert!(
        matches!(&error, Error::Cycle(form, through)
            if form == "(app/same 1)" && through == &["same".to_string()]),
        "{error:?}"
    );

    let around = r#"
(rule (deduce (?f :syntax-expansion* `(app/pong ?x))) @name :ping
  (?f :syntax-form `(app/ping ?x)))
(rule (deduce (?f :syntax-expansion* `(app/ping ?x))) @name :pong
  (?f :syntax-form `(app/pong ?x)))"#;
    let error = refusal(around, "(app/ping 1)").await?;
    assert!(
        matches!(&error, Error::Cycle(form, through)
            if form == "(app/ping 1)" && through == &["ping".to_string(), "pong".to_string()]),
        "{error:?}"
    );

    // A whole text says the names its author gave, too.
    let (operator, _profile) = test_session_with_peer().await;
    let text = format!("{around}\n(app/ping 1)");
    let checked =
        dialog_notation::syntax_rules::check_written(&Analyzer::new()?, &text, &operator).await?;
    let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
    assert!(
        refused
            .iter()
            .any(|error| matches!(error, Some(Error::Cycle(_, through))
            if through == &["ping".to_string(), "pong".to_string()])),
        "{refused:?}"
    );
    Ok(())
}

/// A form still expanding after the steps `STEPS` allows one
/// form is refused with its own error.
#[dialog_common::test]
async fn a_chain_longer_than_the_limit_is_refused() -> Result<()> {
    let deeper = r#"(rule (deduce (?f :syntax-expansion* `(app/deeper [?x]))) @name :deeper
  (?f :syntax-form `(app/deeper ?x)))"#;
    let error = refusal(deeper, "(app/deeper 1)").await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(endless.form, "(app/deeper 1)");
    assert!(
        endless
            .past
            .contains("the limit of 32 rewrites per input form"),
        "{}",
        endless.past
    );
    assert_eq!(endless.through.len(), 33, "{:?}", endless.through);
    Ok(())
}

/// A form that grows past what the driver lets a form grow to is
/// refused with its own error, long before the limit of steps.
#[dialog_common::test]
async fn a_form_that_grows_without_end_is_refused() -> Result<()> {
    let wider = r#"(rule (deduce (?f :syntax-expansion* `(app/wider [?x ?x ?x ?x]))) @name :wider
  (?f :syntax-form `(app/wider ?x)))"#;
    let error = refusal(wider, "(app/wider 1)").await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(endless.form, "(app/wider 1)");
    assert!(endless.past.contains("syntax nodes"), "{}", endless.past);
    assert!(endless.through.len() < 10, "{:?}", endless.through);
    Ok(())
}

/// Two rules that conclude different expansions of one form are both
/// kept, with one warning that names both and says what to do, whichever
/// order the rules are written in. Two that conclude the same expansion
/// are given once and nothing is said.
#[dialog_common::test]
async fn two_rules_with_different_expansions_are_both_kept() -> Result<()> {
    let hi = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert (?who :greeting/text "hi"))}})))
  @name :greet/hi
  (?f :syntax-form `(app/greet ?who)))"#;
    let hello = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert (?who :greeting/text "hello"))}})))
  @name :greet/hello
  (?f :syntax-form `(app/greet ?who)))"#;
    let again = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert (?who :greeting/text "hi"))}})))
  @name :greet/hi-again
  (?f :syntax-form `(app/greet ?who)))"#;
    let mut either = Vec::new();
    for rules in [format!("{hi}\n{hello}"), format!("{hello}\n{hi}")] {
        let text = format!("{}\n{rules}", do_rules(false));
        let (made, warnings) = kept(&text, "(app/greet ?p)").await?;
        assert_eq!(made.len(), 2, "{made:?}");
        for (made, text) in made.iter().zip(["hello", "hi"]) {
            let expected = tree(&format!(
                r#"(induce {{:assert #{{(?p :greeting/text "{text}")}}}})"#
            ))?;
            assert_eq!(normal(&tree(made)?)?, normal(&expected)?, "{made}");
        }
        warned_of(
            &text,
            "(app/greet ?p)",
            ["greet/hello", "greet/hi"],
            &warnings,
        )?;
        either.push((made, warnings));
    }
    assert_eq!(either[0], either[1], "the same in either order");

    let (made, warnings) = kept(
        &format!("{}\n{hi}\n{again}", do_rules(false)),
        "(app/greet ?p)",
    )
    .await?;
    assert_eq!(made.len(), 1, "{made:?}");
    assert!(warnings.is_empty(), "{warnings:?}");
    Ok(())
}

/// Two rules that conclude different results of one form by one relation
/// are kept the same way; two that conclude the same result are given
/// once.
#[dialog_common::test]
async fn two_rules_with_different_results_are_both_kept() -> Result<()> {
    let rule = |name: &str, text: &str| {
        format!(
            r#"(rule (deduce (?f :syntax-induction* `(induce {{:when #{{(_ :greeting/greet! {{:who ?who}})}} :assert #{{(?who :greeting/text "{text}")}}}})))
  @name {name}
  (?f :syntax-form `(app/greet ?who)))"#
        )
    };
    let text = format!(
        "{}\n{}",
        rule(":greet/hi", "hi"),
        rule(":greet/hello", "hello")
    );
    let (made, warnings) = kept(&text, "(app/greet ?p)").await?;
    assert_eq!(made.len(), 2, "{made:?}");
    warned_of(
        &text,
        "(app/greet ?p)",
        ["greet/hello", "greet/hi"],
        &warnings,
    )?;

    let (made, warnings) = kept(
        &format!(
            "{}\n{}",
            rule(":greet/hi", "hi"),
            rule(":greet/again", "hi")
        ),
        "(app/greet ?p)",
    )
    .await?;
    assert_eq!(made.len(), 1, "{made:?}");
    assert!(warnings.is_empty(), "{warnings:?}");
    Ok(())
}

/// A form its rules conclude an expansion and a result of is both: the
/// result, and what the expansion comes to, with a warning that names the
/// two rules.
#[dialog_common::test]
async fn a_form_with_an_expansion_and_a_result_is_both() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-expansion* `(app/said ?who "hi"))) @name :greet/expand
  (?f :syntax-form `(app/greet ?who)))
(rule (deduce (?f :syntax-induction* `(induce {:assert #{(?who :greeting/text "hello")}}))) @name :greet/induce
  (?f :syntax-form `(app/greet ?who)))"#;
    let (made, warnings) = kept(rules, "(app/greet ?p)").await?;
    assert_eq!(
        made,
        [
            r#"(induce {:assert #{(?p :greeting/text "hello")}})"#,
            r#"(app/said ?p "hi")"#
        ]
    );
    warned_of(
        rules,
        "(app/greet ?p)",
        ["greet/expand", "greet/induce"],
        &warnings,
    )
}

/// Each expansion of a form is taken on by the rules on its own, in the
/// order of the text of the expansions and not of the rounds they end
/// in, and a form two of them come to is given once.
#[dialog_common::test]
async fn each_expansion_goes_on_by_itself() -> Result<()> {
    let rules = r#"
(deduce {:when #{(?f :syntax-form `(app/all ?x))}
         :assert #{(?f :syntax-expansion* `(app/a-long ?x))
                   (?f :syntax-expansion* `(app/b-short ?x))
                   (?f :syntax-expansion* `(app/c-same ?x))}} @name :app/all)
(rule (deduce (?f :syntax-expansion* `(app/long ?x))) @name :app/a-long
  (?f :syntax-form `(app/a-long ?x)))
(rule (deduce (?f :syntax-expansion* `(out/long ?x))) @name :app/long
  (?f :syntax-form `(app/long ?x)))
(rule (deduce (?f :syntax-expansion* `(out/short ?x))) @name :app/b-short
  (?f :syntax-form `(app/b-short ?x)))
(rule (deduce (?f :syntax-expansion* `(out/short ?x))) @name :app/c-same
  (?f :syntax-form `(app/c-same ?x)))"#;
    let expanded = expanded(rules, &["(app/all 1)"]).await?.remove(0)?;
    let made: Vec<String> = expanded.forms.iter().map(Syntax::to_string).collect();
    assert_eq!(made, ["(out/long 1)", "(out/short 1)"]);
    // One rule that gives several is no pair.
    assert!(expanded.warnings.is_empty(), "{:?}", expanded.warnings);
    Ok(())
}

/// A rule that gives two expansions at every step is refused while what
/// it was given is small, and not after every form it could reach.
#[dialog_common::test]
async fn expansions_that_double_at_each_step_are_refused() -> Result<()> {
    let rules = r#"
(deduce {:when #{(?f :syntax-form `(app/twice ?x))}
         :assert #{(?f :syntax-expansion* `(app/twice [0 ?x]))
                   (?f :syntax-expansion* `(app/twice [1 ?x]))}} @name :app/twice)"#;
    let error = refusal(rules, "(app/twice 1)").await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(endless.form, "(app/twice 1)");
    assert!(endless.past.contains("parts together"), "{}", endless.past);
    Ok(())
}

/// A form of a word no rule takes is left for the compiler, which
/// refuses it as unknown; a form of a word a rule takes that no
/// rule concludes anything about is refused the same way.
#[dialog_common::test]
async fn a_form_nothing_says_the_meaning_of_is_unknown() -> Result<()> {
    let form = "(app/nothing 1)";
    let mut expanded = expanded(&do_rules(false), &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(expanded.forms, [tree(form)?], "the form stands as written");

    let refused = |text: &str| -> Result<Option<Error>> {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, text);
        analyzer.applied(&checked);
        Ok(checked
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone()))
    };
    let after = refused(&expanded.forms[0].to_string())?;
    assert!(matches!(&after, Some(Error::Unknown(_))), "{after:?}");
    assert_eq!(after, refused(form)?);

    // `app/same` is taken by a rule whose pattern this form does not
    // fit.
    let rule = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert ?x)}}))) @name :same
  (?f :syntax-form `(app/same ?x)))"#;
    let error = refusal(rule, "(app/same 1 2)").await?;
    assert_eq!(error, Error::Unknown("(app/same 1 2)".into()));
    Ok(())
}

/// The rules of `app/do`, and one that says what is wrong with a form
/// whose effect is neither an assert nor a retract.
fn guarded_rules() -> String {
    format!(
        r#"{}
(concept :app-do/known :the app.do.form/known :as any)
(rule (deduce (?f :app-do/known* `(assert ?fact))) @name :app.do/known-assert
  (?f :app-do/assert* ?fact))
(rule (deduce (?f :app-do/known* `(retract ?fact))) @name :app.do/known-retract
  (?f :app-do/retract* ?fact))
(rule (deduce (?f :syntax-error* "an effect of app/do is (assert fact) or (retract fact)"))
  @name :app.do/effects
  (?f :syntax-form `(app/do {{:effect #{{... ?effects}} ... ?keys}}))
  (?effects collection-member ?effect)
  (unless (?f :app-do/known* ?effect)))"#,
        do_rules(false)
    )
}

/// A rule concludes an error about a form, and the form is refused with
/// what the rule says. A form the rule finds nothing wrong with stands.
#[dialog_common::test]
async fn a_rule_refuses_a_form_by_concluding_an_error() -> Result<()> {
    let rules = guarded_rules();
    let wrong = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (derive (?i :item/name ?b))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;
    let error = refusal(&rules, wrong).await?;
    let Error::Refused(why) = &error else {
        bail!("{error:?}");
    };
    assert!(
        why.contains("an effect of app/do is (assert fact) or (retract fact)"),
        "{why}"
    );
    assert!(why.starts_with("(app/do "), "{why}");

    let made = one(&rules, RETAG).await?;
    assert_eq!(made.applies(), Some("induce"), "{made}");
    Ok(())
}

/// A rule concludes a warning about a form, and the form stands, the
/// warning given beside what it comes to.
#[dialog_common::test]
async fn a_rule_warns_about_a_form_that_stands() -> Result<()> {
    let rules = format!(
        r#"{}
(rule (deduce (?f :syntax-warning* "an app/do with no :when runs for every command"))
  @name :app.do/unguarded
  (?f :syntax-form `(app/do {{:effect ?effects}})))"#,
        do_rules(false)
    );
    let mut expanded = expanded(
        &rules,
        &[
            "(app/do {:effect #{(assert (item:1 :item/name \"milk\"))}})",
            RETAG,
        ],
    )
    .await?;
    let (unguarded, guarded) = (expanded.remove(0)?, expanded.remove(0)?);
    assert_eq!(
        unguarded.warnings,
        ["an app/do with no :when runs for every command"]
    );
    assert_eq!(unguarded.forms.len(), 1);
    assert!(guarded.warnings.is_empty(), "{:?}", guarded.warnings);
    Ok(())
}

/// One form comes to a claim and a deduction, each concluded by a rule
/// of its own: the claims are given before the deductions.
#[dialog_common::test]
async fn a_form_comes_to_a_claim_and_a_deduction() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-deduction* `(rule (deduce ?head) ?premise))) @name :app.kept/deduce
  (?f :syntax-form `(app/kept ?relation ?head ?premise)))
(rule (deduce (?f :syntax-concept* `(concept ?relation :the xyz.item/seen :as any))) @name :app.kept/claim
  (?f :syntax-form `(app/kept ?relation ?head ?premise)))"#;
    let mut expanded = expanded(
        rules,
        &["(app/kept :item/seen (?i :item/seen true) (?i :item/tag* ?t))"],
    )
    .await?;
    let made = expanded.remove(0)?;
    let texts: Vec<String> = made.forms.iter().map(Syntax::to_string).collect();
    assert_eq!(
        texts,
        [
            "(concept :item/seen :the xyz.item/seen :as any)",
            "(rule (deduce (?i :item/seen true)) (?i :item/tag* ?t))"
        ]
    );
    Ok(())
}

/// What is still refused when a rule is lowered, each by name. None is
/// about how a pattern is matched: each is about what the rule means.
#[dialog_common::test]
fn what_a_rule_may_not_mean_is_refused_by_name() -> Result<()> {
    let refused = [
        // The relation of an expansion with no star.
        (
            r#"(rule (deduce (?f :syntax-expansion `(app/do {:effect #{(assert ?x)}})))
  (?f :syntax-form `(app/one ?x)))"#,
            "`:syntax-expansion*`",
        ),
        // A pattern that applies no word.
        (
            r#"(deduce {:when   #{(?f :syntax-form `(?word ?x))}
         :assert #{(?f :app.any/form true)}})"#,
            "a pattern that does not apply a word",
        ),
        // A refusal concluded as a rule concluded one before.
        (
            r#"(rule (deduce (refusal "no"))
  (?f :syntax-form `(app/one ?x)))"#,
            "a conclusion that is no fact of a form",
        ),
        // A shape left to another rule that shares a variable with this
        // one.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ?x)))
  (?f :syntax-form `(app/n ?x ... ?rest))
  (unless (?f :syntax-form `(app/n ?x :skip))))"#,
            "a variable of a pattern under `unless` that the rule names elsewhere",
        ),
        // A variable only the template names, named once.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out (?new :item/name ?x))))
  (?f :syntax-form `(app/f ?x)))"#,
            "names ?new once",
        ),
        // A variable only the template names, where the parts not named
        // stand: it holds nothing to repeat.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert ?x) ... ?new} :when #{... ?new}})))
  (?f :syntax-form `(app/one ?x)))"#,
            "it repeats nothing",
        ),
        // A template that repeats a variable holding one form.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ... ?x)))
  (?f :syntax-form `(app/p ?x)))"#,
            "it repeats nothing",
        ),
        // A repeat inside a repeat, which the notation's fill never
        // fills.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ... [... ?x])))
  (?f :syntax-form `(app/p ... ?x)))"#,
            "`...` inside a template that is itself written after `...`",
        ),
        // A pattern no form fits: the matcher never matches `...` inside
        // a pattern it repeats.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ... ?x)))
  (?f :syntax-form `(app/p ... [... ?x])))"#,
            "`...` inside a pattern that is itself written after `...`",
        ),
        // A pattern no form fits: one variable one form and several.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ?x)))
  (?f :syntax-form `(app/p ?x ... ?x)))"#,
            "a variable is one thing wherever it stands",
        ),
        // A pattern no form fits: one variable the rest of a list and
        // the rest of a set, which are never the same.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out [... ?r])))
  (?f :syntax-form `(app/t [... ?r] #{... ?r})))"#,
            "a variable is one thing wherever it stands",
        ),
        // A pattern after `...` among the entries of a struct, which the
        // matcher never looks at.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ?x)))
  (?f :syntax-form `(app/p ?x {:a 1 ... (b ?c)})))"#,
            "among the entries of a struct in a pattern",
        ),
        // Syntax inside syntax.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(out ?x)))
  (?f :syntax-form `(app/p `?x)))"#,
            "a backtick inside a pattern",
        ),
    ];
    for (rule, names) in refused {
        let error = match lower(&tree(rule)?) {
            Err(error) => error.to_string(),
            Ok(lowered) => bail!("{rule} lowered to {}", lowered.text()),
        };
        assert!(error.contains(names), "{rule}: {error}");
    }
    Ok(())
}

/// What the lowering refused while the engine's own patterns had to say
/// a pattern, each with a form and what the rule makes of it now that
/// the notation's matcher reads the pattern.
const ONCE_REFUSED: [(&str, &str, &str, &[&str]); 12] = [
    (
        "a part after `... rest`, and a template for each part",
        r#"(rule (deduce (?f :syntax-expansion* `(out [... (assert ?fact)] [... ?key] [... ?value] [... ?premise]))) @name :r
  (?f :syntax-form `(app/a #{... ?fact} ... {?key ?value} ... ?premise)))"#,
        "(app/a #{1 2} :name :n (p) (q))",
        &["(out [(assert 1) (assert 2)] [:name] [:n] [(p) (q)])"],
    ),
    (
        "`... pattern`, a pattern for each remaining part",
        r#"(rule (deduce (?f :syntax-expansion* `(out [... ?a]))) @name :r
  (?f :syntax-form `(app/i ... (item ?a))))"#,
        "(app/i (item 1) (item 2))",
        &["(out [1 2])"],
    ),
    (
        "a set's rest read elsewhere",
        r#"(rule (deduce (?f :syntax-expansion* `(out #{... ?fact} [... ?effect]))) @name :r
  (?f :syntax-form `(app/c #{... (assert ?fact) ... ?effect})))"#,
        "(app/c #{(assert 1) (retract 2)})",
        &["(out #{1} [(retract 2)])"],
    ),
    (
        "several kinds of member of one set",
        r#"(rule (deduce (?f :syntax-expansion* `(out #{... ?a} #{... ?b}))) @name :r
  (?f :syntax-form `(app/d #{... (assert ?a) ... (retract ?b) ... ?others})))"#,
        "(app/d #{(retract 2) (assert 1) (keep 3)})",
        &["(out #{1} #{2})"],
    ),
    (
        "a set of a member written out and a kind of member, and no others",
        r#"(rule (deduce (?f :syntax-expansion* `(out #{... ?a}))) @name :r
  (?f :syntax-form `(app/o #{... (left ?a) :kept})))"#,
        "(app/o #{(left 1) :kept (left 2)})",
        &["(out #{1 2})"],
    ),
    (
        "a variable map key",
        r#"(rule (deduce (?f :syntax-expansion* `(out ?k ?v))) @name :r
  (?f :syntax-form `(app/j [{?k ?v}])))"#,
        "(app/j [{:a 1}])",
        &["(out :a 1)"],
    ),
    (
        "an all-rest key nested inside the form",
        r#"(rule (deduce (?f :syntax-expansion* `(out [... ?w]))) @name :r
  (?f :syntax-form `(app/k (inner {:when (option #{... ?w}) ... _}))))"#,
        "(app/k (inner {:other 1}))",
        &["(out [])"],
    ),
    (
        "more than 3 optional keys",
        r#"(rule (deduce (?f :syntax-expansion* `(out [... ?a] [... ?b] [... ?c] [... ?d]))) @name :r
  (?f :syntax-form `(app/l {:a (option #{... ?a}) :b (option #{... ?b}) :c (option #{... ?c}) :d (option #{... ?d})})))"#,
        "(app/l {:a #{1}})",
        &["(out [1] [] [] [])"],
    ),
    (
        "a quote inside a pattern",
        r#"(rule (deduce (?f :syntax-expansion* `(out ?x))) @name :r
  (?f :syntax-form `(app/m '?x)))"#,
        "(app/m '(a b))",
        &["(out (a b))"],
    ),
    (
        "`unless` of a form pattern, the form it lets through",
        r#"(rule (deduce (?f :syntax-expansion* `(out ?x))) @name :r
  (?f :syntax-form `(app/n ?x ... ?rest))
  (unless (?f :syntax-form `(app/n ?y :skip))))"#,
        "(app/n 1 2)",
        &["(out 1)"],
    ),
    (
        "`unless` of a form pattern, the form it stops",
        r#"(rule (deduce (?f :syntax-expansion* `(out ?x))) @name :r
  (?f :syntax-form `(app/n ?x ... ?rest))
  (unless (?f :syntax-form `(app/n ?y :skip))))"#,
        "(app/n 1 :skip)",
        &[],
    ),
    (
        "a key left out whose members a premise reads",
        r#"(rule (deduce (?f :syntax-expansion* `(out ?premises))) @name :r
  (?f :syntax-form `(app/s {:when (option #{... ?premises}) ... ?keys}))
  (?premises = ?premises))"#,
        "(app/s {:name :n})",
        &["(out #{})"],
    ),
];

/// Each of them lowers to one rule now and gives what it should where
/// the inversion evaluates the rules: the pattern is the notation's
/// matcher's to read and the template the notation's to fill.
///
/// The inversion is asked by name, whatever way the environment
/// chooses (`SYNTAX_EVAL`): this is a claim about it. Which of these
/// the engine alone does not say yet is listed, case by case, in the
/// table of `tests/syntax_differential.rs`, which fails where one it
/// lists is said and where one it does not list is not.
#[dialog_common::test]
async fn what_the_engine_could_not_say_is_said() -> Result<()> {
    use dialog_notation::syntax_rules::Eval;
    let (operator, _profile) = test_session_with_peer().await;
    for (what, rule, form, expected) in ONCE_REFUSED {
        let lowered = lower(&tree(rule)?).map_err(|error| anyhow::anyhow!("{what}: {error}"))?;
        let rules = Rules::read_by(rule, Eval::Inverted)?;
        let gave: Vec<String> = match rules.expand(&[tree(form)?], &operator).await?.remove(0) {
            Ok(expanded) => expanded.forms.iter().map(ToString::to_string).collect(),
            Err(Error::Unknown(_)) => Vec::new(),
            Err(error) => bail!("{what}: {form} is refused: {error}"),
        };
        assert_eq!(gave, expected, "{what}: {}", lowered.text());
    }
    Ok(())
}

/// A set pattern whose parts do not say which of them holds a member
/// is refused where the rule is read, by the engine's own reason, and
/// no form is asked of it: a part of variables written without `...`,
/// alone, beside others alike and beside the rest, which reads as a
/// first member a set has none of; two runs that say the same of a
/// member; and two open maps one member can fit.
#[dialog_common::test]
async fn a_set_pattern_that_tells_no_part_from_another_is_refused_where_it_is_read() -> Result<()> {
    use dialog_notation::syntax_rules::{Eval, lower_by};
    use dialog_query::SetPatternError;
    let rule = |pattern: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(out))) @name :app/w\n  (?f :syntax-form `(app/w {pattern})))"
        )
    };
    for eval in [Eval::Inverted, Eval::Engine] {
        for pattern in [
            "#{... (a ?a) ... (a ?b) ... (z ?z)}",
            "#{... {:a 1 ... _} ... {:b 2 ... _}}",
        ] {
            let refused = lower_by(&tree(&rule(pattern))?, eval);
            assert!(
                matches!(
                    &refused,
                    Err(Error::SetPattern(written, SetPatternError::EqualSpecificity { .. }))
                        if written.contains("app/w")
                ),
                "{pattern} by {eval:?}: {refused:?}"
            );
            assert!(matches!(
                Rules::read_by(&rule(pattern), eval),
                Err(Error::SetPattern(
                    _,
                    SetPatternError::EqualSpecificity { .. }
                ))
            ));
        }
        for pattern in [
            "#{?a}",
            "#{?a ?b ?c ?d ?e}",
            "#{(a ?a) (z 1)}",
            "#{(a _) ...}",
            "#{?first ... ?rest}",
            "#{... ?rest ?first}",
        ] {
            let refused = lower_by(&tree(&rule(pattern))?, eval);
            let Err(Error::SetPattern(written, why @ SetPatternError::VariablePart { .. })) =
                &refused
            else {
                bail!("{pattern} by {eval:?}: {refused:?}");
            };
            assert!(written.contains("app/w"), "{written}");
            // It says what to write instead.
            let said = why.to_string();
            assert!(
                said.contains("to take every member that fits")
                    && said.contains("collection-member"),
                "{said}"
            );
        }
    }
    Ok(())
}

/// A set is parted in one pass over its members, each asked of each
/// part once: forty members of one kind beside one of another, which
/// cost more than two million tries while a set pattern meant every way
/// of choosing four of them, is matched like any other form, and a form
/// that holds a member no part takes is left alone.
#[dialog_common::test]
async fn a_set_of_many_members_is_parted_in_one_pass() -> Result<()> {
    let rule = r#"(rule (deduce (?f :syntax-expansion* `(out #{... ?a}))) @name :app/v
  (?f :syntax-form `(app/v #{... (a ?a) :z})))"#;
    let members: Vec<String> = (10..50).map(|at| format!("(a {at})")).collect();
    let many = format!("(app/v #{{{} :z}})", members.join(" "));
    let none = format!("(app/v #{{{}}})", members.join(" "));
    let mut expanded = expanded(
        rule,
        &[&many, &none, "(app/v #{:z})", "(app/v #{:z (b 1)})"],
    )
    .await?;
    let (many, none, alone, other) = (
        expanded.remove(0),
        expanded.remove(0),
        expanded.remove(0),
        expanded.remove(0),
    );
    let taken: Vec<String> = (10..50).map(|at| at.to_string()).collect();
    assert_eq!(
        many?.forms,
        [tree(&format!("(out #{{{}}})", taken.join(" ")))?]
    );
    assert!(matches!(none, Err(Error::Unknown(_))), "{none:?}");
    assert_eq!(alone?.forms, [tree("(out #{})")?]);
    assert!(matches!(other, Err(Error::Unknown(_))), "{other:?}");
    Ok(())
}

/// `(app/overdue ?t)` stands for a fact.
const OVERDUE: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The members of each set of the core form `form` is, as text, each set
/// in order: its premises, what must not hold, what it concludes and
/// what it retracts. A form written as the notation spells a rule is
/// brought to its core form by the notation's own rules.
fn sets(form: &Syntax) -> Result<[Vec<String>; 4]> {
    let core = phase::Words::new()
        .expand(form)
        .map_err(|(_, error)| anyhow::anyhow!("{error}"))?
        .with_context(|| format!("{form} is no core form"))?;
    let unless: Vec<phase::Member> = core.unless.iter().flatten().cloned().collect();
    let shown = |members: &[phase::Member]| {
        let mut shown: Vec<String> = members
            .iter()
            .map(|member| member.form.to_string())
            .collect();
        shown.sort();
        shown
    };
    Ok([
        shown(&core.when),
        shown(&unless),
        shown(&core.assert),
        shown(&core.retract),
    ])
}

/// The sets of the core form the expander before made of `form`.
fn before_sets(form: &str) -> Result<[Vec<String>; 4]> {
    let given = before("sets", form)?;
    sets(&tree(given.first().context("a form")?)?)
}

/// A form a rule takes, written among the premises of a rule, is
/// expanded in its place: the head and the other premises are as
/// written. It is what the expander before gave.
#[dialog_common::test]
async fn a_form_among_the_premises_is_expanded_in_its_place() -> Result<()> {
    let form = "(rule (deduce (?t :app/late true)) (?t :todo/title ?x) (app/overdue ?t))";
    let mut expanded = expanded(OVERDUE, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(OVERDUE, &expanded)?, ["app/overdue"]);
    let [made] = expanded.forms.as_slice() else {
        bail!("{} forms", expanded.forms.len());
    };
    assert_eq!(
        sets(made)?,
        [
            vec![
                "(?t :todo/overdue true)".to_string(),
                "(?t :todo/title ?x)".to_string()
            ],
            vec![],
            vec!["(?t :app/late true)".to_string()],
            vec![]
        ],
        "{made}"
    );
    assert_eq!(sets(made)?, before_sets(form)?);
    Ok(())
}

/// A form inside is expanded at any depth: under `unless`, and in
/// markup, in a head as in a premise. Two forms inside one form are each
/// expanded in their own place.
#[dialog_common::test]
async fn a_form_inside_is_expanded_at_any_depth() -> Result<()> {
    let form =
        "(rule (deduce (?t :app/on-time true)) (?t :todo/title ?x) (unless (app/overdue ?t)))";
    let made = one(OVERDUE, form).await?;
    let [when, unless, ..] = sets(&made)?;
    assert_eq!(when, ["(?t :todo/title ?x)"]);
    assert_eq!(unless, ["(?t :todo/overdue true)"]);
    assert_eq!(sets(&made)?, before_sets(form)?);

    let badge = r#"(rule (deduce (?f :syntax-expansion* `[:span {:class "badge"} ?text])) @name :app/badge
  (?f :syntax-form `(app/badge ?text)))"#;
    let form = "(rule (deduce (?t :app/row {:html [:li (app/badge ?x) [:b (app/badge \"new\")]]})) \
                (?t :todo/title ?x))";
    let mut expanded = expanded(badge, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(badge, &expanded)?, ["app/badge", "app/badge"]);
    let made = &expanded.forms[0];
    assert_eq!(
        sets(made)?[2],
        ["(?t :app/row {:html [:li [:span {:class \"badge\"} ?x] \
          [:b [:span {:class \"badge\"} \"new\"]]]})"]
    );
    assert_eq!(sets(made)?, before_sets(form)?);
    Ok(())
}

/// Two different forms inside one form, each by a rule of its own.
#[dialog_common::test]
async fn two_forms_inside_one_form_are_each_expanded() -> Result<()> {
    let rules = format!(
        r#"{OVERDUE}
(rule (deduce (?f :syntax-expansion* `(?t :todo/title ?title))) @name :app/titled
  (?f :syntax-form `(app/titled ?t ?title)))"#
    );
    let form = "(rule (deduce (?t :app/late ?x)) (app/titled ?t ?x) (app/overdue ?t))";
    let mut expanded = expanded(&rules, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(&rules, &expanded)?, ["app/titled", "app/overdue"]);
    let [when, ..] = sets(&expanded.forms[0])?;
    assert_eq!(when, ["(?t :todo/overdue true)", "(?t :todo/title ?x)"]);
    Ok(())
}

/// What is quoted is data: a form inside a quote, or inside the backtick
/// of a rule about syntax, is not expanded where it stands.
#[dialog_common::test]
async fn a_form_inside_a_quote_is_not_expanded() -> Result<()> {
    let quoted = "(rule (deduce (?t :app/code '(app/overdue ?t))) (?t :todo/title ?x))";
    let rule = "(rule (deduce (?f :syntax-expansion* `(rule (deduce (?t :app/late true)) (app/overdue ?t)))) \
                @name :app/late (?f :syntax-form `(app/late (app/overdue ?t))))";
    let both = "(rule (deduce (?t :app/code '(app/overdue ?t))) (app/overdue ?t))";
    let mut expanded = expanded(OVERDUE, &[quoted, rule, both]).await?;
    for written in [quoted, rule] {
        let expanded = expanded.remove(0)?;
        assert!(expanded.through.is_empty(), "{:?}", expanded.through);
        // What is said of the form, `@name`, is no part of what it comes to.
        let written = match tree(written)? {
            Syntax::Said(form, _) => *form,
            form => form,
        };
        assert_eq!(expanded.forms, [written]);
    }
    // Beside a form that is expanded, the quoted one stays.
    let expanded = expanded.remove(0)?;
    assert_eq!(went(OVERDUE, &expanded)?, ["app/overdue"]);
    let [when, _, assert, _] = sets(&expanded.forms[0])?;
    assert_eq!(when, ["(?t :todo/overdue true)"]);
    assert_eq!(assert, ["(?t :app/code '(app/overdue ?t))"]);
    Ok(())
}

/// A form inside that expands to a form a rule takes is expanded again
/// in its place, and the forms inside what it expands to after it. It is
/// what the expander before gave, through the same rules in the same
/// order.
#[dialog_common::test]
async fn a_form_inside_is_expanded_until_no_rule_takes_it() -> Result<()> {
    let rules = format!(
        r#"{OVERDUE}
(rule (deduce (?f :syntax-expansion* `(app/overdue ?t))) @name :app/stale
  (?f :syntax-form `(app/stale ?t)))
(rule (deduce (?f :syntax-expansion* `(unless ?a ?b))) @name :app/neither
  (?f :syntax-form `(app/neither ?a ?b)))"#
    );
    let form = "(rule (deduce (?t :app/fine true)) (?t :todo/title ?x) \
                (app/neither (app/stale ?t) (?t :todo/done true)))";
    let mut expanded = expanded(&rules, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(
        went(&rules, &expanded)?,
        ["app/neither", "app/stale", "app/overdue"]
    );
    let made = &expanded.forms[0];
    assert_eq!(
        sets(made)?[1],
        ["(?t :todo/done true)", "(?t :todo/overdue true)"]
    );
    assert_eq!(sets(made)?, before_sets(form)?);
    Ok(())
}

/// The form around a form inside is not asked about again: a rule takes
/// a form as its author wrote it, or as an expansion wrote it, and never
/// as the expansion of one of its parts left it. As the expander before.
#[dialog_common::test]
async fn the_form_around_a_form_inside_is_not_asked_about_again() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-expansion* `(?a :app/total ?b))) @name :app/total
  (?f :syntax-form `(app/total (app/cost ?a ?b))))
(rule (deduce (?f :syntax-expansion* `(app/cost ?x 1))) @name :app/price
  (?f :syntax-form `(app/price ?x)))"#;
    // As a premise, the part is expanded in place, and the form around
    // it stays as that left it.
    let premise = "(rule (deduce (?x :app/known true)) (app/total (app/price ?x)))";
    let mut expanded = expanded(rules, &[premise]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(rules, &expanded)?, ["app/price"]);
    assert_eq!(
        sets(&expanded.forms[0])?[0],
        ["(app/total (app/cost ?x 1))"]
    );
    assert_eq!(sets(&expanded.forms[0])?, before_sets(premise)?);
    // Written as the rule's pattern has it, the rule takes it.
    let written = "(rule (deduce (?x :app/known true)) (app/total (app/cost ?x 1)))";
    let made = one(rules, written).await?;
    assert_eq!(sets(&made)?[0], ["(?x :app/total 1)"]);
    assert_eq!(sets(&made)?, before_sets(written)?);
    Ok(())
}

/// A rule reads the parts of its form as written: the rule for the form
/// around applies, and the rule for the form inside does not. And what
/// an expansion left in place is expanded afterwards. As the
/// expander before.
#[dialog_common::test]
async fn a_form_is_expanded_before_the_forms_inside_it() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-expansion* `(deduce {:assert #{(thing:1 :app/seen ?x)}}))) @name :app/outer
  (?f :syntax-form `(app/outer (app/inner ?x))))
(rule (deduce (?f :syntax-expansion* `(thing:1 :app/inner ?x))) @name :app/inner
  (?f :syntax-form `(app/inner ?x)))"#;
    let form = "(app/outer (app/inner 1))";
    let mut expanded = expanded(rules, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(rules, &expanded)?, ["app/outer"]);
    assert_eq!(sets(&expanded.forms[0])?[2], ["(thing:1 :app/seen 1)"]);
    assert_eq!(sets(&expanded.forms[0])?, before_sets(form)?);

    let rules = format!(
        r#"{OVERDUE}
(rule (deduce (?f :syntax-expansion* `(rule (deduce ?head) ?premise))) @name :app/when-late
  (?f :syntax-form `(app/when-late ?head ?premise)))"#
    );
    let form = "(app/when-late (?t :app/late true) (app/overdue ?t))";
    let mut expanded = self::expanded(&rules, &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(went(&rules, &expanded)?, ["app/when-late", "app/overdue"]);
    assert_eq!(sets(&expanded.forms[0])?[0], ["(?t :todo/overdue true)"]);
    assert_eq!(sets(&expanded.forms[0])?, before_sets(form)?);
    Ok(())
}

/// A premise of a `rule` is expanded once the effect is its core
/// form, as the expander before did, and one of a `select` where it stands.
/// A form inside any other form that is no core form is left alone.
#[dialog_common::test]
async fn a_core_form_and_a_select_are_looked_into() -> Result<()> {
    let rules = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/done false))) @name :app/open
  (?f :syntax-form `(app/open ?t)))"#;
    let form = "(rule (?todo :todo/toggle! {}) :name :app.todo/flip \
                (app/open ?todo) (assert (?todo :todo/done true)))";
    let made = one(rules, form).await?;
    // The form stays as its author spelled it, the form inside expanded.
    assert_eq!(made.applies(), Some("rule"), "{made}");
    let [when, _, assert, _] = sets(&made)?;
    assert_eq!(
        when,
        ["(?todo :todo/done false)", "(?todo :todo/toggle! {})"]
    );
    assert_eq!(assert, ["(?todo :todo/done true)"]);
    assert_eq!(sets(&made)?, before_sets(form)?);

    let asked = one(
        rules,
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (app/open ?t))",
    )
    .await?;
    let expected = tree(
        "(query (deduce (my:row :my/row* {:t ?t :x ?x})) (?t :todo/title ?x) (?t :todo/done false))",
    )?;
    assert_eq!(asked, expected);

    let left = "(uninstall (rule :todo/toggle! :name :app.todo/flip))";
    let mut expanded = expanded(rules, &[left]).await?;
    let expanded = expanded.remove(0)?;
    assert!(expanded.through.is_empty(), "{left}");
    assert_eq!(expanded.forms, [tree(left)?], "{left}");
    Ok(())
}

/// The bounds hold through the forms inside a form. Each form inside
/// takes its own chain of steps, so more of them than one chain may take
/// steps are all taken; one that comes back to a form it was is a cycle,
/// one that never ends is refused at the limit of steps, and one that
/// grows is refused when the written form has grown past its bound.
#[dialog_common::test]
async fn the_bounds_hold_through_the_forms_inside() -> Result<()> {
    let rules = format!(
        r#"{OVERDUE}
(rule (deduce (?f :syntax-expansion* `(app/again [?t]))) @name :app/again
  (?f :syntax-form `(app/again ?t)))
(rule (deduce (?f :syntax-expansion* `(app/same ?t))) @name :app/same
  (?f :syntax-form `(app/same ?t)))
(rule (deduce (?f :syntax-expansion* `(app/wide [?t ?t ?t ?t]))) @name :app/wide
  (?f :syntax-form `(app/wide ?t)))"#
    );
    let many: String = (0..48)
        .map(|at| format!("(app/overdue ?t{at})"))
        .collect::<Vec<_>>()
        .join(" ");
    let made = one(
        &rules,
        &format!("(rule (deduce (thing:1 :app/all true)) {many})"),
    )
    .await?;
    let [when, ..] = sets(&made)?;
    assert_eq!(when.len(), 48);
    assert!(when.contains(&"(?t47 :todo/overdue true)".to_string()));

    let written = "(rule (deduce (thing:1 :app/all true)) (app/same ?t))";
    let error = refusal(&rules, written).await?;
    assert!(
        matches!(&error, Error::Cycle(form, through)
            if *form == tree(written)?.to_string() && through == &["app/same".to_string()]),
        "{error:?}"
    );

    let written = "(rule (deduce (thing:1 :app/all true)) (app/again ?t))";
    let error = refusal(&rules, written).await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(endless.form, tree(written)?.to_string());
    assert!(
        endless
            .past
            .contains("the limit of 32 rewrites per input form"),
        "{}",
        endless.past
    );
    assert_eq!(endless.through.len(), 33, "{:?}", endless.through);

    let error = refusal(
        &rules,
        "(rule (deduce (thing:1 :app/all true)) (app/wide ?t))",
    )
    .await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert!(endless.past.contains("syntax nodes"), "{}", endless.past);
    assert!(endless.through.len() < 10, "{:?}", endless.through);
    Ok(())
}

/// A form inside that its rules conclude a result of is refused: a
/// claim, an induction or a deduction is what a form written on its own
/// stands for. An error a rule concludes about a form inside refuses the
/// form around it, and a warning is said of it.
#[dialog_common::test]
async fn what_a_rule_concludes_about_a_form_inside() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-induction* `(induce {:assert #{(?who :greeting/text "hi")}}))) @name :app/greet
  (?f :syntax-form `(app/greet ?who)))
(rule (deduce (?f :syntax-error* "app/never stands for nothing")) @name :app/never
  (?f :syntax-form `(app/never ?x)))
(rule (deduce (?f :syntax-expansion* `(?t :todo/done false))) @name :app/open
  (?f :syntax-form `(app/open ?t)))
(rule (deduce (?f :syntax-warning* "app/open is the old word for app/pending")) @name :app/open-is-old
  (?f :syntax-form `(app/open ?t)))"#;
    let error = refusal(
        rules,
        "(rule (deduce (?p :app/greeted true)) (app/greet ?p))",
    )
    .await?;
    let Error::Refused(why) = &error else {
        bail!("{error:?}");
    };
    for part in [
        "(app/greet ?p) is written inside (rule (deduce ",
        "a result of it",
        "`:syntax-expansion*`",
    ] {
        assert!(why.contains(part), "{why}");
    }

    let error = refusal(
        rules,
        "(rule (deduce (?p :app/x true)) (unless (app/never ?p)))",
    )
    .await?;
    let Error::Refused(why) = &error else {
        bail!("{error:?}");
    };
    assert!(
        why.starts_with("(app/never ?p): ") && why.contains("app/never stands for nothing"),
        "{why}"
    );

    let mut expanded = expanded(
        rules,
        &["(rule (deduce (?t :app/todo true)) (app/open ?t))"],
    )
    .await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(
        expanded.warnings,
        ["app/open is the old word for app/pending"]
    );
    assert_eq!(sets(&expanded.forms[0])?[0], ["(?t :todo/done false)"]);
    Ok(())
}

/// `(app/not-late ?t)`: its expansion names `?due`, which no part of
/// its pattern is.
const NOT_LATE: &str = r#"(rule (deduce (?f :syntax-expansion* `(unless (?t :todo/due ?due) (?due :due/late true))))
  @name :app/not-late
  (?f :syntax-form `(app/not-late ?t)))"#;

/// `(app/late-rule relation)`: the rule it stands for names `?t` and
/// `?due`, which no part of its pattern is.
const LATE_RULE: &str = r#"(rule (deduce (?f :syntax-deduction* `(rule (deduce (?t ?relation true)) (?t :todo/due ?due) (?due :due/late true))))
  @name :app/late-rule
  (?f :syntax-form `(app/late-rule ?relation)))"#;

/// The variables of `form` that an expansion named apart, as often as
/// they are named: each ends in `-` and twelve digits of hexadecimal.
fn own(form: &Syntax) -> Vec<String> {
    let mut named = Vec::new();
    form.variables(&mut named);
    named.retain(|name| {
        name.rsplit_once('-').is_some_and(|(_, tag)| {
            tag.len() == 12 && tag.chars().all(|digit| digit.is_ascii_hexdigit())
        })
    });
    named
}

/// A variable only the template names is new at each use of the rule:
/// three uses inside one form, two of them the same form at two places,
/// share no variable, and the two places one use names its variable at
/// share it.
#[dialog_common::test]
async fn a_variable_only_the_template_names_is_new_at_each_use() -> Result<()> {
    let form = "(rule (deduce (?a :app/both ?b)) (app/not-late ?a) (app/not-late ?b) \
                [(app/not-late ?a)])";
    let made = one(NOT_LATE, form).await?;
    println!("SLICE own variables: {form}\n  comes to {made}");
    let named = own(&made);
    assert_eq!(named.len(), 6, "{made}");
    let distinct: std::collections::BTreeSet<&String> = named.iter().collect();
    assert_eq!(distinct.len(), 3, "{made}");
    for name in &distinct {
        assert!(name.starts_with("due-"), "{name}");
        assert_eq!(named.iter().filter(|other| other == name).count(), 2);
    }

    // Two written forms that use one rule share no variable, and each
    // of them names every variable of its own.
    let mut expanded = expanded(
        LATE_RULE,
        &["(app/late-rule :app/late)", "(app/late-rule :app/overdue)"],
    )
    .await?;
    let (late, overdue) = (expanded.remove(0)?, expanded.remove(0)?);
    let (late, overdue) = (own(&late.forms[0]), own(&overdue.forms[0]));
    assert_eq!(late.len(), 4, "{late:?}");
    assert_eq!(overdue.len(), 4, "{overdue:?}");
    assert!(late.iter().all(|name| !overdue.contains(name)));
    Ok(())
}

/// The name a variable is given is the same wherever and whenever the
/// written form is expanded: alone, among other forms in any place,
/// twice in one text, and with the rules written in another order
/// beside other rules.
#[dialog_common::test]
async fn a_variable_named_apart_is_named_the_same_wherever_its_form_is() -> Result<()> {
    let inside = "(rule (deduce (?a :app/both ?b)) (app/not-late ?a) (app/not-late ?b) \
                  [(app/not-late ?a)])";
    let whole = "(app/late-rule :app/late)";
    let rules = format!("{NOT_LATE}\n{LATE_RULE}");
    let alone_inside = one(&rules, inside).await?;
    let alone_whole = one(&rules, whole).await?;
    assert!(!own(&alone_inside).is_empty() && !own(&alone_whole).is_empty());
    // What is made is a form like any other: its text reads back as a
    // form that names the same variables.
    for made in [&alone_inside, &alone_whole] {
        let sorted = |form: &Syntax| {
            let mut named = own(form);
            named.sort();
            named
        };
        assert_eq!(sorted(&tree(&made.to_string())?), sorted(made));
    }

    let other = "(rule (deduce (?x :app/fine true)) (app/not-late ?x))";
    let among = expanded(
        &format!("{OVERDUE}\n{LATE_RULE}\n{NOT_LATE}"),
        &[
            other,
            whole,
            inside,
            "(app/late-rule :app/x)",
            inside,
            whole,
        ],
    )
    .await?;
    let among: Vec<Syntax> = among
        .into_iter()
        .map(|expanded| expanded.map(|mut expanded| expanded.forms.remove(0)))
        .collect::<Result<_, _>>()?;
    assert_eq!(among[1], alone_whole);
    assert_eq!(among[5], alone_whole);
    assert_eq!(among[2], alone_inside);
    assert_eq!(among[4], alone_inside);
    Ok(())
}

/// A variable the expansion names once, which no part of the pattern
/// is, refuses the rule: it joins nothing, a variable of the pattern
/// misspelt or a part that `_` says.
#[dialog_common::test]
fn a_variable_only_the_template_names_once_refuses_the_rule() -> Result<()> {
    let rule = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert (?new :item/name ?x))}})))
  (?f :syntax-form `(app/one ?x)))"#;
    for error in [lower(&tree(rule)?).err(), Rules::read(rule).err()] {
        let Some(Error::Refused(why)) = &error else {
            bail!("{error:?}");
        };
        for part in ["names ?new once", "new at each use of the rule", "`_`"] {
            assert!(why.contains(part), "{why}");
        }
    }
    Ok(())
}

/// A rule whose variables were named apart compiles as any rule does.
#[dialog_common::test]
async fn a_rule_with_variables_named_apart_compiles() -> Result<()> {
    let made = one(LATE_RULE, "(app/late-rule :todo/late)").await?;
    let mut analyzer = Analyzer::new()?;
    let claims = r#"
(concept :todo/late :the xyz.todo/late :as boolean)
(concept :todo/due :the xyz.todo/due :as entity)
(concept :due/late :the xyz.due/late :as boolean)"#;
    let mut trees = dialog_notation::parse(claims)?;
    trees.push(made.clone());
    let checked = dialog_notation::compiler::check_trees(&analyzer, trees);
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("{made} is refused: {}", refused.message);
    }
    assert!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Deduce(_))),
        "{made} compiles to a deduction"
    );
    Ok(())
}

/// The claims of the relations the rules of the whole core form reach
/// their results through.
const CORE_CLAIMS: &str = r#"
(concept :app-do/assert :the app.do.form/assert :as any)
(concept :app-do/retract :the app.do.form/retract :as any)
(concept :app-do/derive :the app.do.form/derive :as any)
(concept :do/writes :the app.do.form/writes :as boolean)
(concept :do/derives :the app.do.form/derives :as boolean)
(concept :app-each/effect :the app.each.form/effect :as any)
"#;

/// `fixtures/core-form.clj` as rules on the engine: `app/do` with its
/// three kinds of effect, and the forms over it.
///
/// Work inside one form is facts of the form: each fact an effect
/// asserts, retracts or derives, and whether the form writes and
/// whether it derives. What it asserts and retracts is one `induce`,
/// what it derives one `deduce`, each over the same premises. Each form
/// over `do` is sugar for it, and concludes the `do` it stands for as
/// its expansion.
const CORE_RULES: [&str; 14] = [
    // The facts of a `do`, one rule a kind of effect.
    r#"(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))"#,
    r#"(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/retract
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))"#,
    r#"(rule (deduce (?f :app-do/derive* ?fact)) @name :app.do/derive
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(derive ?fact)))"#,
    // Whether it writes, and whether it derives.
    r#"(rule (deduce (?f :do/writes true)) @name :app.do/writes-what-it-asserts
  (?f :app-do/assert* ?fact))"#,
    r#"(rule (deduce (?f :do/writes true)) @name :app.do/writes-what-it-retracts
  (?f :app-do/retract* ?fact))"#,
    r#"(rule (deduce (?f :do/derives true)) @name :app.do/derives
  (?f :app-do/derive* ?fact))"#,
    // Writing: the one `induce`. Deriving: the one `deduce`. A `do` of
    // both stands for the two.
    r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts})))
  @name :app.do/induce
  (?f :syntax-form `(app/do {:when (option #{... ?premises}) ... ?keys}))
  (?f :do/writes true)
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))"#,
    r#"(rule (deduce (?f :syntax-deduction* `(deduce {:when #{... ?premises} :assert ?derives})))
  @name :app.do/deduce
  (?f :syntax-form `(app/do {:when (option #{... ?premises}) ... ?keys}))
  (?f :do/derives true)
  (?f :app-do/derive* ?each) (?derives = (distinct ?each)))"#,
    // The effect each fact of a form over `do` stands for.
    r#"(rule (deduce (?f :app-each/effect* `(assert ?fact))) @name :app.each/assert
  (?f :syntax-form `(app/assert-each #{... ?facts} ... ?premises))
  (?facts collection-member ?fact))"#,
    r#"(rule (deduce (?f :app-each/effect* `(retract ?fact))) @name :app.each/retract
  (?f :syntax-form `(app/retract-each #{... ?facts} ... ?premises))
  (?facts collection-member ?fact))"#,
    r#"(rule (deduce (?f :app-each/effect* `(derive ?fact))) @name :app.each/derive
  (?f :syntax-form `(app/derive-each #{... ?facts} ... ?premises))
  (?facts collection-member ?fact))"#,
    // The `do` a form over it stands for: its expansion.
    r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect ?effects :when #{... ?premises}})))
  @name :app/assert-each
  (?f :syntax-form `(app/assert-each #{... ?facts} ... ?premises))
  (?f :app-each/effect* ?each) (?effects = (distinct ?each)))"#,
    r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect ?effects :when #{... ?premises}})))
  @name :app/retract-each
  (?f :syntax-form `(app/retract-each #{... ?facts} ... ?premises))
  (?f :app-each/effect* ?each) (?effects = (distinct ?each)))"#,
    r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect ?effects :when #{... ?premises}})))
  @name :app/derive-each
  (?f :syntax-form `(app/derive-each #{... ?facts} ... ?premises))
  (?f :app-each/effect* ?each) (?effects = (distinct ?each)))"#,
];

/// Deriving one fact, the last of the fixture's forms over `do`.
const DERIVE_RULE: &str = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(derive ?fact)} :when #{... ?premises}})))
  @name :app/derive
  (?f :syntax-form `(app/derive ?fact ... ?premises)))"#;

/// The claims and the rules of the whole core form, the rules in the
/// order written or the opposite one.
fn core_rules(reversed: bool) -> String {
    let mut rules: Vec<&str> = CORE_RULES.to_vec();
    rules.push(DERIVE_RULE);
    if reversed {
        rules.reverse();
    }
    format!("{CORE_CLAIMS}\n{}", rules.join("\n"))
}

/// The forms the expander before made of `form`: the one its last step
/// gave, or each of the several that step held.
fn before_forms(form: &str) -> Result<Vec<Syntax>> {
    before("last", form)?
        .iter()
        .map(|form| tree(form))
        .collect()
}

/// Check that the rules `text` writes make of `form` what the
/// expander before made of it with the fixture's rules, form for form.
async fn same_as_before(text: &str, form: &str) -> Result<Vec<Syntax>> {
    let mut expanded = expanded(text, &[form]).await?;
    let made = expanded.remove(0)?.forms;
    let expected = before_forms(form)?;
    let shown = |forms: &[Syntax]| forms.iter().map(Syntax::to_string).collect::<Vec<_>>();
    assert_eq!(
        made.iter().map(normal).collect::<Result<Vec<_>>>()?,
        expected.iter().map(normal).collect::<Result<Vec<_>>>()?,
        "{form}\n engine: {:#?}\n before: {:#?}",
        shown(&made),
        shown(&expected)
    );
    Ok(made)
}

/// The forms `tests/core_form.rs` writes with the forms over `do`, but
/// for the keyword pairs after the effects of the first.
const ADD: &str = r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#;
const FRESH: &str = r#"(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new"))"#;
const NAMED: &str = r#"(app/derive-each #{(?i :item/named ?n) (?i :item/known ?n)}
  (?i :item/name ?n))"#;

/// A `do` of both, as `tests/core_form.rs` writes the two it runs.
const ASSERTING: &str = "(app/do {:effect #{(assert (?i :item/tag* ?n)) (derive (?i :item/named ?n))} :when #{(?i :item/name ?n)}})";
const RETRACTING: &str = "(app/do {:effect #{(retract (?i :item/tag* ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/fresh ?n)}})";

/// Every rule of the port lowers to ordinary rules.
#[dialog_common::test]
fn the_rules_of_the_core_form_lower_to_ordinary_rules() -> Result<()> {
    let rules = Rules::read(&core_rules(false))?;
    assert_eq!(rules.lowered().len(), CORE_RULES.len() + 1);
    for word in [
        "app/do",
        "app/assert-each",
        "app/retract-each",
        "app/derive-each",
        "app/derive",
    ] {
        assert!(rules.takes(word), "{word}");
    }
    Ok(())
}

/// The core form and the forms over it come to what the expander
/// before gave with the rules of `fixtures/core-form.clj`, for every case
/// `tests/core_form.rs` writes but the keyword pairs after the effects
/// of a form over `do`, whichever order the rules are written in: a `do`
/// that writes one `induce`, one that derives one `deduce`, one of both
/// the two, the `induce` first; each form over `do` the `do` it stands
/// for.
#[dialog_common::test]
async fn the_core_form_comes_to_what_the_expander_before_gave() -> Result<()> {
    for reversed in [false, true] {
        let rules = core_rules(reversed);
        // Writing alone.
        for form in [RETAG, TWO_ASSERTS, NO_RETRACT, NO_ASSERT, TWO_PREMISES] {
            let made = same_as_before(&rules, form).await?;
            assert_eq!(made.len(), 1, "{form}");
            assert_eq!(made[0].applies(), Some("induce"), "{form}");
        }
        // Deriving alone.
        let deriving = "(app/do {:effect #{(derive (?i :item/named ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/name ?n)}})";
        let made = same_as_before(&rules, deriving).await?;
        assert_eq!(made.len(), 1);
        assert_eq!(made[0].applies(), Some("deduce"));
        // Both: the `induce`, then the `deduce`.
        for form in [ASSERTING, RETRACTING] {
            let made = same_as_before(&rules, form).await?;
            let kinds: Vec<Option<&str>> = made.iter().map(Syntax::applies).collect();
            assert_eq!(kinds, [Some("induce"), Some("deduce")], "{form}");
        }
        // The forms over `do`.
        for (form, kind) in [
            (ADD, "induce"),
            (FRESH, "deduce"),
            (NAMED, "deduce"),
            (
                "(app/retract-each #{(?i :item/tag* \"new\") (?i :item/name ?n)} (?i :item/fresh ?n))",
                "induce",
            ),
        ] {
            let made = same_as_before(&rules, form).await?;
            assert_eq!(made.len(), 1, "{form}");
            assert_eq!(made[0].applies(), Some(kind), "{form}");
        }
    }
    Ok(())
}

/// The claims of the relations the port of `fixtures/core-form.clj`
/// keeps the facts of a form under.
const PORT_CLAIMS: &str = r#"
(concept :app-do/assert :the app.do.form/assert :as any)
(concept :app-do/retract :the app.do.form/retract :as any)
(concept :app-do/derive :the app.do.form/derive :as any)
(concept :app-do/writes :the app.do.form/writes :as boolean)
(concept :app-do/derives :the app.do.form/derives :as boolean)
"#;

/// `app/do` of `fixtures/core-form.clj` in the new style: the facts of the form (each fact an effect asserts,
/// retracts and derives, written as an effect or under a key of its
/// kind), whether it writes and whether it derives, and one rule for
/// each core form that gathers them.
const PORT_DO: [(&str, &str); 11] = [
    (
        "app.do/assert",
        r#"(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))"#,
    ),
    (
        "app.do/retract",
        r#"(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/retract
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))"#,
    ),
    (
        "app.do/derive",
        r#"(rule (deduce (?f :app-do/derive* ?fact)) @name :app.do/derive
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(derive ?fact)))"#,
    ),
    (
        "app.do/assert-key",
        r#"(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert-key
  (?f :syntax-form `(app/do {:assert #{... ?facts} ... ?keys}))
  (?facts collection-member ?fact))"#,
    ),
    (
        "app.do/retract-key",
        r#"(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/retract-key
  (?f :syntax-form `(app/do {:retract #{... ?facts} ... ?keys}))
  (?facts collection-member ?fact))"#,
    ),
    (
        "app.do/deduce-key",
        r#"(rule (deduce (?f :app-do/derive* ?fact)) @name :app.do/deduce-key
  (?f :syntax-form `(app/do {:deduce #{... ?facts} ... ?keys}))
  (?facts collection-member ?fact))"#,
    ),
    (
        "app.do/writes-assert",
        r#"(rule (deduce (?f :app-do/writes* true)) @name :app.do/writes-assert
  (?f :app-do/assert* ?fact))"#,
    ),
    (
        "app.do/writes-retract",
        r#"(rule (deduce (?f :app-do/writes* true)) @name :app.do/writes-retract
  (?f :app-do/retract* ?fact))"#,
    ),
    (
        "app.do/derives",
        r#"(rule (deduce (?f :app-do/derives* true)) @name :app.do/derives
  (?f :app-do/derive* ?fact))"#,
    ),
    (
        "app.do/induce",
        r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts})))
  @name :app.do/induce
  (?f :syntax-form `(app/do {:when (option #{... ?premises}) ... ?keys}))
  (?f :app-do/writes* true)
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))"#,
    ),
    (
        "app.do/deduce",
        r#"(rule (deduce (?f :syntax-deduction* `(deduce {:when #{... ?premises} :assert ?derives})))
  @name :app.do/deduce
  (?f :syntax-form `(app/do {:when (option #{... ?premises}) ... ?keys}))
  (?f :app-do/derives* true)
  (?f :app-do/derive* ?each) (?derives = (distinct ?each)))"#,
    ),
];

/// The forms over `app/do` of `fixtures/core-form.clj` in the new
/// style: each is sugar for an `app/do`, so each concludes the one form
/// compiled in its place, by the fixture's own pattern and template.
/// `app/derive` leaves out the fixture's `(fact ?fact)`, a test of
/// the expander before that is no relation a rule reads.
const PORT_OVER: [(&str, &str); 4] = [
    (
        "app/assert-each",
        r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}})))
  @name :app/assert-each
  (?f :syntax-form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/retract-each",
        r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{... (retract ?fact)} :when #{... ?premise} ... {?key ?value}})))
  @name :app/retract-each
  (?f :syntax-form `(app/retract-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive-each",
        r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{... (derive ?fact)} :when #{... ?premise} ... {?key ?value}})))
  @name :app/derive-each
  (?f :syntax-form `(app/derive-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive",
        r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(derive ?fact)} :when #{... ?premise} ... {?key ?value}})))
  @name :app/derive
  (?f :syntax-form `(app/derive ?fact ... {?key ?value} ... ?premise)))"#,
    ),
];

/// The fifteen rules of the port with their claims, the rules in the
/// order written or the opposite one.
fn port(reversed: bool) -> String {
    let mut rules: Vec<&str> = PORT_DO
        .iter()
        .chain(PORT_OVER.iter())
        .map(|(_, rule)| *rule)
        .collect();
    if reversed {
        rules.reverse();
    }
    format!("{PORT_CLAIMS}\n{}", rules.join("\n"))
}

/// Every form `tests/core_form.rs` writes, and more of each kind.
const PORT_FORMS: [(&str, &str); 14] = [
    (
        "assert-each with keyword pairs",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} :name :add :doc "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#,
    ),
    (
        "assert-each",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#,
    ),
    (
        "retract-each",
        r#"(app/retract-each #{(?i :item/tag* "new")} (_ :item/add! {:name ?n}) (?i :item/name ?n))"#,
    ),
    (
        "derive",
        r#"(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new"))"#,
    ),
    (
        "derive-each",
        r#"(app/derive-each #{(?i :item/named ?n) (?i :item/known ?n)}
  (?i :item/name ?n))"#,
    ),
    (
        "do of effects",
        r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#,
    ),
    (
        "do of keys",
        r#"(app/do {:assert #{(?i :item/tag* ?b)} :retract #{(?i :item/tag* ?a)}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#,
    ),
    (
        "do that writes and derives",
        "(app/do {:effect #{(assert (?i :item/tag* ?n)) (derive (?i :item/named ?n))} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do that derives alone",
        "(app/do {:effect #{(derive (?i :item/named ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do with no when",
        r#"(app/do {:effect #{(assert (item:1 :item/name "milk"))}})"#,
    ),
    (
        "do of effects that retracts and derives",
        "(app/do {:effect #{(retract (?i :item/tag* ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/fresh ?n)}})",
    ),
    (
        "do of keys that asserts and derives",
        "(app/do {:assert #{(?i :item/tag* ?n)} :deduce #{(?i :item/named ?n)} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do of keys that retracts and derives",
        "(app/do {:retract #{(?i :item/tag* ?n)} :deduce #{(?i :item/known ?n)} :when #{(?i :item/fresh ?n)}})",
    ),
    (
        "assert-each of one fact with keyword pairs",
        r#"(app/assert-each #{(?i :item/name ?n)} :name :add :doc "an item" (_ :item/add! {:name ?n}) ({:name ?n} entity-from ?i))"#,
    ),
];

/// The core forms the expander before made of `form` with the fixture's
/// rules, in order, each compared as [`normal`] says.
fn before_cores(form: &str) -> Result<Vec<String>> {
    before("cores", form)?
        .iter()
        .map(|core| normal(&tree(core)?))
        .collect()
}

/// The port is fifteen rules, each lowered to one rule.
#[dialog_common::test]
fn the_port_of_the_core_form_lowers_a_rule_to_a_rule() -> Result<()> {
    assert_eq!(PORT_DO.len() + PORT_OVER.len(), 15);
    for (name, rule) in PORT_DO.iter().chain(PORT_OVER.iter()) {
        let lowered = lower(&tree(rule)?).map_err(|error| anyhow::anyhow!("{name}: {error}"))?;
        assert_eq!(lowered.name.as_deref(), Some(*name));
        assert_eq!(lowered.rules.len(), 1, "{name}: {}", lowered.text());
    }
    assert_eq!(Rules::read(&port(false))?.lowered().len(), 15);
    Ok(())
}

/// The port, with the patterns and templates of `fixtures/core-form.clj`
/// as the fixture writes them, makes of every form of
/// `tests/core_form.rs` the core forms the expander before made of it with
/// the fixture's rules, in the same order, whichever order the rules are
/// written in.
#[dialog_common::test]
async fn the_port_of_the_core_form_gives_what_the_expander_before_gave() -> Result<()> {
    let forms: Vec<&str> = PORT_FORMS.iter().map(|(_, form)| *form).collect();
    for reversed in [false, true] {
        let expanded = expanded(&port(reversed), &forms).await?;
        for ((what, form), expanded) in PORT_FORMS.iter().zip(expanded) {
            let expected = before_cores(form)?;
            assert!(!expected.is_empty(), "{what}: the expander before took it");
            let expanded = expanded.map_err(|error| anyhow::anyhow!("{what}: {error}"))?;
            let made: Vec<String> = expanded.forms.iter().map(normal).collect::<Result<_>>()?;
            println!(
                "SLICE port reversed={reversed} form=\"{what}\" forms={} through={:?} same_as_before={}",
                expanded.forms.len(),
                expanded.through,
                made == expected
            );
            assert_eq!(
                made,
                expected,
                "{what}, reversed={reversed}: {:?}",
                expanded
                    .forms
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}

/// The keyword pairs after the effects of a form over `do` are keys of
/// the `do`, which lets them be: `... {?key ?value}` among the parts of
/// a call is the matcher's to read.
#[dialog_common::test]
async fn the_keyword_pairs_after_the_effects_are_keys_of_the_do() -> Result<()> {
    let form = r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} :name :add :doc "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#;
    for reversed in [false, true] {
        let made = same_as_before(&port(reversed), form).await?;
        assert_eq!(made.len(), 1);
        assert_eq!(made[0].applies(), Some("induce"));
        let text = made[0].to_string();
        // The pairs are keys of the `do`, not premises of the `induce`.
        assert!(!text.contains(":add"), "{text}");
        assert!(!text.contains("an item, tagged new"), "{text}");
    }
    Ok(())
}

/// The example of `tests/core_form.rs`, written with the forms over
/// `do`, compiles to an `induce`, two `deduce`s and an `induce`, as it
/// did through the expander before.
#[dialog_common::test]
async fn the_example_of_the_core_form_compiles() -> Result<()> {
    let expanded = expanded(&core_rules(false), &[ADD, FRESH, NAMED, RETAG]).await?;
    let mut trees = dialog_notation::parse(
        r#"
(concept :item/name :the xyz.item/name :as text)
(concept :item/tag :the xyz.item/tag :as text)
(concept :item/fresh :the xyz.item/fresh :as text)
(concept :item/named :the xyz.item/named :as text)
(concept :item/known :the xyz.item/known :as text)
(concept :item/add :the xyz.item/add :as {:name text})
(concept :item/retag :the xyz.item/retag :as {:item entity :from text :to text})"#,
    )?;
    for expanded in expanded {
        trees.extend(expanded?.forms);
    }
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::compiler::check_trees(&analyzer, trees);
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    let kinds: Vec<&str> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(_) => Some("induce"),
            Step::Deduce(_) => Some("deduce"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["induce", "deduce", "deduce", "induce"]);
    Ok(())
}

/// Adding an item, as an `app/do`.
const ADDING: &str = r#"(app/do {:effect #{(assert (?i :item/name ?n))}
     :when #{(_ :item/add! {:name ?n}) ({:name ?n} entity-from ?i)}})"#;

/// The forms `checked` analyzed to, each named by the reference of the
/// value it is kept as, which does not depend on the order the members
/// of a set or the entries of a struct are written in: a rule on the
/// engine gives a set in the order its value keeps, and a hand writes
/// it in another.
fn analyzed(checked: &dialog_notation::Checked) -> Result<Vec<String>> {
    checked
        .analyzed()
        .iter()
        .map(|form| Ok(form.entity()?.to_string()))
        .collect()
}

/// The steps `checked` compiled to: a rule by its kind and the entity
/// it is installed as, anything else as it prints.
fn compiled(checked: &dialog_notation::Checked) -> Vec<String> {
    checked
        .steps()
        .iter()
        .map(|step| match step {
            Step::Deduce(rule) => format!("deduce {}", rule.this()),
            Step::Induce(rule) => format!("induce {}", rule.this()),
            other => format!("{other:?}"),
        })
        .collect()
}

/// A text that defines `app/do` as rules on the engine and uses it in
/// two forms compiles to what the same text compiles to with the two
/// uses written out by hand as the `induce` each stands for: the same
/// analyzed forms and the same compiled steps, each step said of the
/// form that uses the rule.
#[dialog_common::test]
async fn a_text_that_defines_rules_about_syntax_and_uses_them_compiles() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let defined = format!("{ITEMS}\n{}\n{RETAG}\n{ADDING}", do_rules(false));
    let by_hand = format!(
        r#"{ITEMS}
(induce {{:when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}})}}
         :assert #{{(?i :item/tag* ?b)}}
         :retract #{{(?i :item/tag* ?a)}}}})
(induce {{:when #{{(_ :item/add! {{:name ?n}}) ({{:name ?n}} entity-from ?i)}}
         :assert #{{(?i :item/name ?n)}}}})"#
    );
    let mut analyzer = Analyzer::new()?;
    let checked =
        dialog_notation::syntax_rules::check_written(&analyzer, &defined, &operator).await?;
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    let mut plain = Analyzer::new()?;
    let expected = check(&plain, &by_hand);
    plain.applied(&expected);
    if let Some(refused) = expected.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    assert_eq!(analyzed(&checked)?, analyzed(&expected)?);
    assert_eq!(compiled(&checked), compiled(&expected));
    // The relations of forms the rules reach their result through are
    // no part of what the text declares.
    assert_eq!(checked.declarations().len(), expected.declarations().len());
    assert_eq!(
        checked
            .steps()
            .iter()
            .filter(|step| matches!(step, Step::Induce(_)))
            .count(),
        2
    );
    // The comparison tells rules apart: the same text with one fact of
    // one `induce` written otherwise compiles to other steps.
    let another = Analyzer::new()?;
    let other = check(
        &another,
        &by_hand.replace(
            ":retract #{(?i :item/tag* ?a)}",
            ":retract #{(?i :item/tag* ?b)}",
        ),
    );
    assert!(
        other.refusals().next().is_none(),
        "{:?}",
        other.diagnostics()
    );
    assert_ne!(compiled(&checked), compiled(&other));
    assert_ne!(analyzed(&checked)?, analyzed(&other)?);
    // Each step is said of the form that uses the rule: the last two
    // forms of the text.
    let forms = dialog_notation::parse(&defined)?.len();
    let uses: Vec<usize> = checked
        .steps()
        .iter()
        .zip(checked.step_forms())
        .filter(|(step, _)| matches!(step, Step::Induce(_)))
        .map(|(_, form)| *form)
        .collect();
    assert_eq!(uses, [forms - 2, forms - 1]);

    // The analyzer keeps what the text defines, as it does after
    // `check`: a later text reads its relations.
    let later = check(&analyzer, "(?i :item/name ?n)");
    analyzer.applied(&later);
    assert!(
        later.refusals().next().is_none(),
        "{:?}",
        later.diagnostics()
    );
    Ok(())
}

/// A text that uses a form no rule of it defines is refused as
/// it is with no rules:
/// nothing says the meaning of the form.
#[dialog_common::test]
async fn a_text_that_uses_a_form_it_does_not_define_is_unknown() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let text = format!("{ITEMS}\n{}\n{RETAG}\n(app/nothing 1)", do_rules(false));
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert_eq!(refusals.len(), 1, "{:?}", checked.diagnostics());
    assert_eq!(
        refusals[0].refusal,
        Some(Error::Unknown("(app/nothing 1)".into()))
    );
    // It is what `check` says of the form, said at the form in this
    // text.
    let mut plain = Analyzer::new()?;
    let expected = check(&plain, "(app/nothing 1)");
    plain.applied(&expected);
    assert_eq!(
        expected
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone()),
        refusals[0].refusal
    );
    let span = refusals[0].span.context("said where it is written")?;
    assert_eq!(span.text(&text), Some("(app/nothing 1)"));
    // The text is refused whole.
    assert!(checked.steps().is_empty());

    // A text that defines no rule about syntax is checked as it is.
    let plain = format!("{ITEMS}\n(app/nothing 1)");
    let checked =
        dialog_notation::syntax_rules::check_written(&analyzer, &plain, &operator).await?;
    analyzer.applied(&checked);
    assert_eq!(
        checked
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone()),
        Some(Error::Unknown("(app/nothing 1)".into()))
    );
    Ok(())
}

/// What the rules refuse and warn of is said at the form, in the text: a
/// warning stands beside what the text compiles to, the warning of two
/// rules that conclude different things of a form among them, and a form
/// a rule refuses refuses the text, which compiles to nothing.
#[dialog_common::test]
async fn what_the_rules_say_of_a_form_is_said_where_it_is_written() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let warns = r#"(rule (deduce (?f :syntax-warning* "an app/do with no :when runs for every command"))
  @name :app.do/unguarded
  (?f :syntax-form `(app/do {:effect ?effects})))"#;
    let unguarded = r#"(app/do {:effect #{(assert (item:1 :item/name "milk"))}})"#;
    let text = format!("{ITEMS}\n{}\n{warns}\n{unguarded}", do_rules(false));
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let warning = checked
        .diagnostics()
        .iter()
        .find(|said| said.message == "an app/do with no :when runs for every command")
        .context("the warning")?;
    let span = warning.span.context("said where it is written")?;
    assert_eq!(span.text(&text), Some(unguarded));
    assert!(!checked.steps().is_empty());

    let rule = |name: &str, text: &str| {
        format!(
            r#"(rule (deduce (?f :syntax-induction* `(induce {{:when #{{(_ :item/add! {{:name ?who}})}} :assert #{{(?who :item/name "{text}")}}}})))
  @name {name}
  (?f :syntax-form `(app/greet ?who)))"#
        )
    };
    let text = format!(
        "{ITEMS}\n{}\n{}\n(app/greet ?p)",
        rule(":greet/hi", "hi"),
        rule(":greet/hello", "hello")
    );
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let [warning] = checked.diagnostics() else {
        bail!("one warning: {:?}", checked.diagnostics());
    };
    // The rules alone, with no claim beside them, say what their names mean.
    let names = "#{(concept :item/name :the xyz.item/name :as text)
                   (concept :item/add :the xyz.item/add :as {:name text})}";
    let meant =
        |name: &str, text: &str| rule(name, text).replace(name, &format!("{name} :names {names}"));
    warned_of(
        &format!(
            "{}\n{}",
            meant(":greet/hi", "hi"),
            meant(":greet/hello", "hello")
        ),
        "(app/greet ?p)",
        ["greet/hello", "greet/hi"],
        std::slice::from_ref(&warning.message),
    )?;
    let span = warning.span.context("said where it is written")?;
    assert_eq!(span.text(&text), Some("(app/greet ?p)"));
    assert_eq!(checked.steps().len(), 2, "both are compiled");

    let text = format!(
        "{ITEMS}\n(rule (deduce (?f :syntax-error* \"greet nobody\")) (?f :syntax-form `(app/greet ?p)))\n(app/greet ?p)"
    );
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator).await?;
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert_eq!(refusals.len(), 1, "{:?}", checked.diagnostics());
    let span = refusals[0].span.context("said where it is written")?;
    assert_eq!(span.text(&text), Some("(app/greet ?p)"));
    assert!(checked.steps().is_empty());
    assert!(checked.analyzed().is_empty());

    // A rule the lowering refuses is the error of the text.
    let text = format!(
        "{ITEMS}\n(rule (deduce (?f :syntax-expansion `(app/do {{:effect #{{(assert ?x)}}}}))) (?f :syntax-form `(app/one ?x)))"
    );
    let error = dialog_notation::syntax_rules::check_written(&analyzer, &text, &operator)
        .await
        .err()
        .context("refused")?;
    assert!(
        error.to_string().contains("`:syntax-expansion*`"),
        "{error}"
    );
    Ok(())
}

/// A concept that uses a rule about syntax under `unless`, in a text
/// that defines the rule: the form inside is expanded, the concept stays
/// a concept, and the text compiles to what it compiles to with the
/// fact written by hand.
#[dialog_common::test]
async fn a_text_compiles_through_a_form_inside_a_concept() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let claims = r#"
(concept :todo/title :the app.todo/title :as text)
(concept :todo/done :the app.todo/done :as boolean)
(concept :todo/open :the app.todo/open :as {:title text})"#;
    let defined = format!(
        r#"{claims}
(rule (deduce (?f :syntax-expansion* `(?t :todo/done true))) @name :app/done
  (?f :syntax-form `(app/done ?t)))
(rule (deduce (?t :todo/open {{:title ?title}}))
  (?t :todo/title ?title)
  (unless (app/done ?t)))"#
    );
    let by_hand = format!(
        r#"{claims}
(rule (deduce (?t :todo/open {{:title ?title}}))
  (?t :todo/title ?title)
  (unless (?t :todo/done true)))"#
    );
    let mut analyzer = Analyzer::new()?;
    let checked =
        dialog_notation::syntax_rules::check_written(&analyzer, &defined, &operator).await?;
    analyzer.applied(&checked);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    let mut plain = Analyzer::new()?;
    let expected = check(&plain, &by_hand);
    plain.applied(&expected);
    assert_eq!(analyzed(&checked)?, analyzed(&expected)?);
    assert_eq!(compiled(&checked), compiled(&expected));
    assert_eq!(checked.declarations().len(), expected.declarations().len());
    assert!(!checked.steps().is_empty());
    Ok(())
}

/// Two rules for one operator, one for any greeting and one for the
/// greeting of the world, both take `(app/greet :world)`: it comes to
/// both, with a warning that names them. The general rule that leaves the shape of the other to
/// it, by an `unless` of the form read by that pattern, no longer takes
/// the form: each form has one rule, whichever order they are written
/// in.
#[dialog_common::test]
async fn a_rule_leaves_a_shape_to_another_with_unless() -> Result<()> {
    let anyone = |narrowing: &str| {
        format!(
            r#"(rule (deduce (?f :syntax-expansion* `(app/do {{:effect #{{(assert (?who :greeting/text "hi"))}}}})))
  @name :greet/anyone
  (?f :syntax-form `(app/greet ?who)){narrowing})"#
        )
    };
    let world = r#"(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{(assert (world:1 :greeting/text "hello, world"))}})))
  @name :greet/world
  (?f :syntax-form `(app/greet :world)))"#;

    // Without the narrowing, both rules give the form both take.
    let both = format!("{}\n{}\n{world}", do_rules(false), anyone(""));
    let (made, warnings) = kept(&both, "(app/greet :world)").await?;
    assert_eq!(made.len(), 2, "{made:?}");
    warned_of(
        &both,
        "(app/greet :world)",
        ["greet/anyone", "greet/world"],
        &warnings,
    )?;

    // With it, each form has one rule.
    let narrowing = "\n  (unless (?f :syntax-form `(app/greet :world)))";
    for rules in [
        format!("{}\n{}\n{world}", do_rules(false), anyone(narrowing)),
        format!("{world}\n{}\n{}", anyone(narrowing), do_rules(true)),
    ] {
        let mut expanded = expanded(&rules, &["(app/greet :world)", "(app/greet ?p)"]).await?;
        let (world, anyone) = (expanded.remove(0)?, expanded.remove(0)?);
        assert!(world.warnings.is_empty(), "{:?}", world.warnings);
        assert_eq!(went(&rules, &world)?, ["greet/world"]);
        assert_eq!(went(&rules, &anyone)?, ["greet/anyone"]);
        assert_eq!(
            normal(&world.forms[0])?,
            normal(&tree(
                r#"(induce {:assert #{(world:1 :greeting/text "hello, world")}})"#
            )?)?
        );
        assert_eq!(
            normal(&anyone.forms[0])?,
            normal(&tree(r#"(induce {:assert #{(?p :greeting/text "hi")}})"#)?)?
        );
    }
    Ok(())
}

/// The pattern under `unless` says a shape, with variables and blanks
/// of its own: a rule for a tag of one thing leaves a tag written with
/// a list of two to another rule.
#[dialog_common::test]
async fn a_shape_left_to_another_rule_is_a_pattern_of_its_own() -> Result<()> {
    let rules = r#"
(rule (deduce (?f :syntax-expansion* `(?t :item/tag* ?x))) @name :tag/one
  (?f :syntax-form `(app/tag ?t ?x))
  (unless (?f :syntax-form `(app/tag _ [?first ?second]))))
(rule (deduce (?f :syntax-expansion* `(?t :item/tags [?x ?y]))) @name :tag/two
  (?f :syntax-form `(app/tag ?t [?x ?y])))"#;
    let lowered = lower(&tree(
        r#"(rule (deduce (?f :syntax-expansion* `(?t :item/tag* ?x))) @name :tag/one
  (?f :syntax-form `(app/tag ?t ?x))
  (unless (?f :syntax-form `(app/tag _ [?first ?second]))))"#,
    )?)?;
    println!("SLICE narrowing lowers to:\n{}", lowered.text());
    assert_eq!(
        lowered.rules.len(),
        2,
        "the rule, and the rule of the shape"
    );
    for made in &lowered.rules {
        let text = made.to_string();
        assert_eq!(tree(&text)?, *made, "{text} reads back as it was made");
        assert!(!text.contains('`'), "{text} holds no syntax");
    }
    assert_eq!(lowered.words, ["app/tag"]);

    let mut expanded = expanded(
        rules,
        &[
            "(rule (deduce (?i :app/tagged true)) (app/tag ?i \"new\"))",
            "(rule (deduce (?i :app/tagged true)) (app/tag ?i [\"new\" \"old\"]))",
            "(rule (deduce (?i :app/tagged true)) (app/tag ?i [\"new\"]))",
        ],
    )
    .await?;
    let (one, two, list) = (
        expanded.remove(0)?,
        expanded.remove(0)?,
        expanded.remove(0)?,
    );
    assert_eq!(went(rules, &one)?, ["tag/one"]);
    assert_eq!(sets(&one.forms[0])?[0], ["(?i :item/tag* \"new\")"]);
    assert_eq!(went(rules, &two)?, ["tag/two"]);
    assert_eq!(
        sets(&two.forms[0])?[0],
        ["(?i :item/tags [\"new\" \"old\"])"]
    );
    // A list of one is no list of two: the rule for one thing takes it.
    assert_eq!(went(rules, &list)?, ["tag/one"]);
    assert_eq!(sets(&list.forms[0])?[0], ["(?i :item/tag* [\"new\"])"]);

    // A variable of the pattern that the rule names elsewhere would join
    // the shape to the rest of the rule, and is refused.
    let joined = r#"(rule (deduce (?f :syntax-expansion* `(?t :item/tag* ?x))) @name :tag/one
  (?f :syntax-form `(app/tag ?t ?x))
  (unless (?f :syntax-form `(app/tag ?t [?x ?second]))))"#;
    let error = lower(&tree(joined)?).err().context("refused")?.to_string();
    assert!(
        error.contains("a variable of a pattern under `unless` that the rule names elsewhere")
            && error.contains("not yet supported on the engine"),
        "{error}"
    );
    Ok(())
}

fn ms(duration: Duration) -> String {
    format!("{:.3}", duration.as_secs_f64() * 1000.0)
}

/// `median min max` of `times`, in milliseconds.
fn spread(times: &mut [Duration]) -> String {
    times.sort();
    format!(
        "median_ms={} min_ms={} max_ms={} runs={}",
        ms(times[times.len() / 2]),
        ms(times[0]),
        ms(times[times.len() - 1]),
        times.len()
    )
}

/// The `at`th `app/do` of run `run`: retagging with one more premise,
/// whose constant differs, so that no two forms are one.
fn nth(run: usize, at: usize) -> String {
    format!(
        "(app/do {{:effect #{{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}}
         :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) (?i :item/batch {})}}}})",
        run * 1_000_000 + at
    )
}

/// How many forms each measured run holds: 1, 10, 100 and 1000, or the
/// numbers `SLICE_COUNTS` lists, `SLICE_COUNTS=1,10`.
fn counts() -> Vec<usize> {
    match std::env::var("SLICE_COUNTS") {
        Ok(listed) => listed
            .split(',')
            .filter_map(|count| count.trim().parse().ok())
            .collect(),
        Err(_) => vec![1, 10, 100, 1000],
    }
}

/// What the slice costs, printed and not asserted: the rules read once,
/// then 1, 10, 100 and 1000 distinct `app/do` forms through the driver,
/// whole and stage by stage. Reading the text of the forms is not timed.
/// What the expander before took beside it is in
/// `design/macros/expander-inventory.md`.
#[dialog_common::test]
async fn it_reports_what_the_slice_costs() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let text = do_rules(false);

    // Once a text of rules: lowering alone, and reading whole, which is
    // parsing, lowering, checking and compiling the lowered rules and
    // the queries.
    let written: Vec<Syntax> = DO_RULES
        .iter()
        .map(|rule| tree(rule))
        .collect::<Result<_>>()?;
    let (mut lowering, mut reading) = (Vec::new(), Vec::new());
    for _ in 0..5 {
        let started = Instant::now();
        for rule in &written {
            lower(rule)?;
        }
        lowering.push(started.elapsed());
        let started = Instant::now();
        Rules::read(&text)?;
        reading.push(started.elapsed());
    }
    let rules = Rules::read(&text)?;
    let lowered: usize = rules.lowered().iter().map(|rule| rule.rules.len()).sum();
    println!(
        "SLICE once lower rules={} lowered={lowered} {}",
        DO_RULES.len(),
        spread(&mut lowering)
    );
    println!(
        "SLICE once read_rules (parse, lower, check, compile) rules={} lowered={lowered} {}",
        DO_RULES.len(),
        spread(&mut reading)
    );
    for count in counts() {
        let runs = if count >= 1000 { 3 } else { 5 };
        let forms: Vec<Vec<Syntax>> = (0..=runs)
            .map(|run| (0..count).map(|at| tree(&nth(run, at))).collect())
            .collect::<Result<_>>()?;

        // A run of forms no timed run holds, to warm up.
        rules.expand(&forms[0], &operator).await?;

        let mut whole = Vec::new();
        let (mut held, mut stored, mut asked, mut concluded) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut answers = 0;
        for forms in &forms[1..] {
            let started = Instant::now();
            let expanded = rules.expand(forms, &operator).await?;
            whole.push(started.elapsed());
            for (form, expanded) in forms.iter().zip(expanded) {
                let expanded = expanded?;
                let [made] = expanded.forms.as_slice() else {
                    bail!("{form} came to {} forms", expanded.forms.len());
                };
                anyhow::ensure!(made.applies() == Some("induce"), "{made}");
            }

            // The same round, stage by stage.
            let asking: Vec<&Syntax> = forms.iter().collect();
            let started = Instant::now();
            let facts = rules.held(&asking)?;
            held.push(started.elapsed());
            let started = Instant::now();
            let (memory, entities) = rules.stored(facts)?;
            stored.push(started.elapsed());
            let started = Instant::now();
            let answered = rules.asked(&memory, &entities, &operator).await?;
            asked.push(started.elapsed());
            answers = answered.len();
            let started = Instant::now();
            let outcomes = rules.concluded(&asking, &entities, answered);
            concluded.push(started.elapsed());
            anyhow::ensure!(
                outcomes.iter().all(
                    |(outcome, _)| matches!(outcome, Outcome::Made { results, .. } if results.len() == 1)
                ),
                "every form has one result"
            );
        }
        println!("SLICE n={count} driver_whole {}", spread(&mut whole));
        println!(
            "SLICE n={count} stage values_and_entities {}",
            spread(&mut held)
        );
        println!("SLICE n={count} stage storing {}", spread(&mut stored));
        println!(
            "SLICE n={count} stage queries (one a relation, answers={answers}) {}",
            spread(&mut asked)
        );
        println!("SLICE n={count} stage decoding {}", spread(&mut concluded));
        let median = |times: &[Duration]| times[times.len() / 2];
        println!(
            "SLICE n={count} per_form_us driver={:.1}",
            median(&whole).as_secs_f64() * 1e6 / count as f64
        );
    }
    Ok(())
}

/// The `at`th form of a run for the port: the forms of
/// `tests/core_form.rs` in turn, each made distinct by a premise.
fn nth_of_the_port(run: usize, at: usize) -> String {
    let batch = format!("(?i :item/batch {})", run * 1_000_000 + at);
    match at % 5 {
        0 => format!(
            r#"(app/assert-each #{{(?i :item/name ?n) (?i :item/tag* "new")}} :name :add :doc "an item, tagged new"
  (_ :item/add! {{:name ?n}})
  ({{:name ?n}} entity-from ?i)
  {batch})"#
        ),
        1 => format!(
            r#"(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new")
  {batch})"#
        ),
        2 => format!(
            "(app/derive-each #{{(?i :item/named ?n) (?i :item/known ?n)}}
  (?i :item/name ?n)
  {batch})"
        ),
        3 => format!(
            "(app/do {{:effect #{{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}}
     :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) {batch}}}}})"
        ),
        _ => format!(
            "(app/do {{:assert #{{(?i :item/tag* ?b)}} :retract #{{(?i :item/tag* ?a)}}
     :when #{{(_ :item/retag! {{:item ?i :from ?a :to ?b}}) {batch}}}}})"
        ),
    }
}

/// What the fifteen rules of the port cost, printed and not asserted: 1,
/// 10, 100 and 1000 distinct forms, the five kinds `tests/core_form.rs`
/// writes in turn, through the driver.
#[dialog_common::test]
async fn it_reports_what_the_port_costs() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read(&port(false))?;
    for count in counts() {
        let runs = if count >= 1000 { 3 } else { 5 };
        let forms: Vec<Vec<Syntax>> = (0..=runs)
            .map(|run| {
                (0..count)
                    .map(|at| tree(&nth_of_the_port(run, at)))
                    .collect()
            })
            .collect::<Result<_>>()?;

        // A run of forms no timed run holds, to warm up.
        for expanded in rules.expand(&forms[0], &operator).await? {
            expanded?;
        }

        let mut whole = Vec::new();
        let (mut held, mut stored, mut asked, mut concluded) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for forms in &forms[1..] {
            let started = Instant::now();
            let expanded = rules.expand(forms, &operator).await?;
            whole.push(started.elapsed());
            for expanded in expanded {
                expanded?;
            }

            // The first round, stage by stage.
            let asking: Vec<&Syntax> = forms.iter().collect();
            let started = Instant::now();
            let facts = rules.held(&asking)?;
            held.push(started.elapsed());
            let started = Instant::now();
            let (memory, kept) = rules.stored(facts)?;
            stored.push(started.elapsed());
            let started = Instant::now();
            let answered = rules.asked(&memory, &kept, &operator).await?;
            asked.push(started.elapsed());
            let started = Instant::now();
            rules.concluded(&asking, &kept, answered);
            concluded.push(started.elapsed());
        }
        println!("SLICE port n={count} driver_whole {}", spread(&mut whole));
        println!(
            "SLICE port n={count} first_round stage values_and_entities {}",
            spread(&mut held)
        );
        println!(
            "SLICE port n={count} first_round stage storing {}",
            spread(&mut stored)
        );
        println!(
            "SLICE port n={count} first_round stage queries {}",
            spread(&mut asked)
        );
        println!(
            "SLICE port n={count} first_round stage decoding {}",
            spread(&mut concluded)
        );
        let median = |times: &[Duration]| times[times.len() / 2];
        println!(
            "SLICE port n={count} per_form_us driver={:.1}",
            median(&whole).as_secs_f64() * 1e6 / count as f64
        );
    }
    Ok(())
}

/// How many rules of how many words each measured text of rules holds:
/// 3 and 20, or the numbers `SLICE_RULES` lists, `SLICE_RULES=50,100`.
fn rule_counts() -> Vec<usize> {
    match std::env::var("SLICE_RULES") {
        Ok(listed) => listed
            .split(',')
            .filter_map(|count| count.trim().parse().ok())
            .collect(),
        Err(_) => vec![3, 20],
    }
}

/// How many forms are compiled one at a time once the first two are:
/// 20, or `SLICE_LATER`.
fn later_compiles() -> usize {
    std::env::var("SLICE_LATER")
        .ok()
        .and_then(|count| count.trim().parse().ok())
        .unwrap_or(20)
        .max(1)
}

/// The rule of the `at`th word of a text of many: one pattern and one
/// expansion, to an `app/do`.
fn nth_rule(at: usize) -> String {
    format!(
        "(rule (deduce (?f :syntax-expansion* `(app/do {{:effect #{{(assert ?fact)}} :when #{{... ?premise}}}})))
  @name :many/w{at}
  (?f :syntax-form `(many/w{at} ?fact ... ?premise)))"
    )
}

/// A form of the `at`th word.
fn nth_use(at: usize) -> String {
    format!("(many/w{at} (?i :item/tag* ?b) (_ :item/retag! {{:item ?i :from ?a :to ?b}}))")
}

/// What reading a text of many rules costs, printed and not asserted:
/// the three rules of `app/do` and `rules` rules of as many words, read
/// by the driver (`Rules::read`: parse, lower, check, compile), then
/// the first form compiled after it, of one word, and a second of
/// another.
#[dialog_common::test]
async fn it_reports_what_reading_many_rules_costs() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    for count in rule_counts() {
        let mut text = do_rules(false);
        for at in 0..count {
            text.push('\n');
            text.push_str(&nth_rule(at));
        }
        let started = Instant::now();
        let rules = Rules::read(&text)?;
        let reading = started.elapsed();
        let lowered: usize = rules.lowered().iter().map(|rule| rule.rules.len()).sum();
        let (first, second) = (tree(&nth_use(0))?, tree(&nth_use(count / 2))?);
        let started = Instant::now();
        let one = rules
            .expand(std::slice::from_ref(&first), &operator)
            .await?;
        let first_compile = started.elapsed();
        let started = Instant::now();
        let two = rules
            .expand(std::slice::from_ref(&second), &operator)
            .await?;
        let second_compile = started.elapsed();
        // Each later form a text of its own, every one of another word.
        let mut later = Vec::new();
        for at in 0..later_compiles() {
            let form = tree(&nth_use((at * 7 + 1) % count))?;
            let started = Instant::now();
            rules.expand(std::slice::from_ref(&form), &operator).await?;
            later.push(started.elapsed());
        }
        println!(
            "SLICE rules={} read lowered={lowered} read_ms={} per_rule_us={:.1} \
             first_compile_ms={} second_compile_ms={} later_compile {}",
            count + DO_RULES.len(),
            ms(reading),
            reading.as_secs_f64() * 1e6 / (count + DO_RULES.len()) as f64,
            ms(first_compile),
            ms(second_compile),
            spread(&mut later),
        );

        for expanded in one.into_iter().chain(two) {
            assert_eq!(expanded?.forms.len(), 1);
        }
    }
    Ok(())
}

/// Two words, each with a rule that takes the facts its form asserts
/// and a rule that gathers them into an `induce`, all four by the one
/// relation, so the two gathering rules read one fold; and a rule that
/// reads no pattern, which warns of every form that asserts.
fn two_words(reversed: bool) -> String {
    let word = |word: &str| {
        let named = word.replace('/', ".");
        format!(
            r#"(rule (deduce (?f :pair/assert* ?fact)) @name :{named}/assert
  (?f :syntax-form `({word} {{:effect #{{... ?effects}} ... ?keys}}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))
(rule (deduce (?f :syntax-induction* `(induce {{:when #{{... ?premises}} :assert ?asserts}})))
  @name :{named}/induce
  (?f :syntax-form `({word} {{:when (option #{{... ?premises}}) ... ?keys}}))
  (?f :pair/assert* ?each) (?asserts = (distinct ?each)))"#
        )
    };
    let mut words = [word("pair/left"), word("pair/right")];
    if reversed {
        words.reverse();
    }
    format!(
        r#"(concept :pair/assert :the pair.form/assert :as any)
(concept :pair/asserts :the pair.form/asserts :as boolean)
{}
(rule (deduce (?f :pair/asserts true)) @name :pair/asserts
  (?f :pair/assert* ?fact))
(rule (deduce (?f :syntax-warning* "it asserts")) @name :pair/warns
  (?f :pair/asserts true))
(rule (deduce (?f :syntax-expansion* `(pair/left {{:effect #{{(assert ?fact)}} :when #{{... ?premise}}}})))
  @name :pair/short
  (?f :syntax-form `(pair/short ?fact ... ?premise))
  (unless (?f :syntax-form `(pair/short ?only))))"#,
        words.join("\n")
    )
}

/// A round is asked by the rules whose words its forms apply, and what
/// they conclude is what every rule of the text concludes: each form
/// asked about alone comes to what it comes to asked about beside forms
/// of every other word. The rules here are the ones a word's rules
/// share with another's: a fold two gathering rules read, a relation
/// rules of two words conclude and a rule with no pattern reads, and a
/// word whose expansion is a form of another.
#[dialog_common::test]
async fn a_form_is_asked_by_the_rules_of_its_word_as_by_all() -> Result<()> {
    let forms = [
        "(pair/left {:effect #{(assert (?i :item/tag* ?b))} :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})",
        "(pair/right {:effect #{(assert (?i :item/name ?n))} :when #{(_ :item/add! {:name ?n})}})",
        "(pair/short (?i :item/tag* ?b) (_ :item/retag! {:item ?i :from ?a :to ?b}))",
        "(pair/short (?i :item/tag* ?b))",
    ];
    for reversed in [false, true] {
        let text = two_words(reversed);
        let together = expanded(&text, &forms).await?;
        for (form, together) in forms.iter().zip(&together) {
            // Rules read anew, so that nothing is kept of a round of
            // another word.
            let alone = expanded(&text, &[form]).await?.remove(0);
            assert_eq!(&alone, together, "reversed={reversed} {form}");
        }
        let left = together[0].clone()?;
        assert_eq!(left.warnings.len(), 1, "{left:?}");
        assert_eq!(
            normal(&left.forms[0])?,
            normal(&tree(
                "(induce {:when #{(_ :item/retag! {:item ?i :from ?a :to ?b})} :assert #{(?i :item/tag* ?b)}})"
            )?)?
        );
        let right = together[1].clone()?;
        assert_eq!(
            normal(&right.forms[0])?,
            normal(&tree(
                "(induce {:when #{(_ :item/add! {:name ?n})} :assert #{(?i :item/name ?n)}})"
            )?)?
        );
        // The short form comes to the left one's result through its
        // expansion, asked about in a round of the left word alone.
        let short = together[2].clone()?;
        assert_eq!(went(&text, &short)?, ["pair/short"]);
        assert_eq!(normal(&short.forms[0])?, normal(&left.forms[0])?);
        // The shape the short word's rule leaves to another: no rule
        // says its meaning.
        assert!(together[3].is_err(), "{:?}", together[3]);

        // One set of rules asked about a form of each word in turn, and
        // then about all of them: what was kept of a round of one word
        // serves no round of another.
        let (operator, _profile) = test_session_with_peer().await;
        let rules = Rules::read(&text)?;
        let trees: Vec<Syntax> = forms.iter().map(|form| tree(form)).collect::<Result<_>>()?;
        for (at, tree) in trees.iter().enumerate() {
            let alone = rules.expand(std::slice::from_ref(tree), &operator).await?;
            assert_eq!(alone[0], together[at], "reversed={reversed} {tree}");
        }
        assert_eq!(rules.expand(&trees, &operator).await?, together);
    }
    Ok(())
}

/// Rules that read a part by `test`, as it holds and under `unless`. A
/// part follows the one read, since a struct written last is the form's
/// named parts.
fn testing(test: &str) -> String {
    format!(
        "(rule (deduce (?f :syntax-expansion* `(app/is ?w 0))) (?f :syntax-form `(app/ask ?w 0)) ({test} ?w))
         (rule (deduce (?f :syntax-expansion* `(app/not ?w 0))) (?f :syntax-form `(app/ask ?w 0))
           (unless ({test} ?w)))"
    )
}

/// A test beside the pattern says what a part of the form is, and its
/// negation holds of every part it does not hold of: a type, of the
/// constants it reads, and a kind of node, as it is written.
#[dialog_common::test]
async fn a_test_beside_the_pattern_says_what_a_part_is() -> Result<()> {
    const PARTS: [&str; 11] = [
        ":urgent",
        "person:ada",
        "\"text\"",
        "4",
        "true",
        "[1 2]",
        "#{1 2}",
        "{:a 1}",
        "?x",
        "(app/call 1)",
        "4.5",
    ];
    let holds: [(&str, &[usize]); 13] = [
        ("keyword", &[0]),
        // A keyword names an entity.
        ("entity", &[0, 1]),
        ("text", &[2]),
        ("integer", &[3]),
        ("natural", &[3]),
        ("float", &[3, 10]),
        ("boolean", &[4]),
        ("list", &[5]),
        ("set", &[6]),
        ("map", &[7]),
        ("variable", &[8]),
        ("application", &[9]),
        ("relation", &[]),
    ];
    let (operator, _profile) = test_session_with_peer().await;
    let forms: Vec<Syntax> = PARTS
        .iter()
        .map(|part| tree(&format!("(app/ask {part} 0)")))
        .collect::<Result<_>>()?;
    for eval in [Eval::Inverted, Eval::Engine] {
        for (test, of) in holds {
            let rules = Rules::read_by(&testing(test), eval).context(test)?;
            for (at, made) in rules.expand(&forms, &operator).await?.iter().enumerate() {
                let made = made
                    .as_ref()
                    .map_err(|error| anyhow::anyhow!("{eval:?} ({test} {}): {error}", PARTS[at]))?;
                let word = match of.contains(&at) {
                    true => "app/is",
                    false => "app/not",
                };
                assert_eq!(
                    made.forms
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>(),
                    [tree(&format!("({word} {} 0)", PARTS[at]))?.to_string()],
                    "{eval:?} ({test} {})",
                    PARTS[at]
                );
            }
        }
    }
    Ok(())
}

/// A test is of one part: a variable that takes several is refused where
/// the rule is read, and a member of what it takes is tested alone.
#[dialog_common::test]
async fn a_test_is_of_one_part_and_not_of_a_run() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    for eval in [Eval::Inverted, Eval::Engine] {
        let several =
            "(rule (deduce (?f :syntax-expansion* `(app/is))) (?f :syntax-form `(app/ask ... ?w))
             (keyword ?w))";
        let refused = Rules::read_by(several, eval).expect_err("a test of several parts");
        assert!(
            matches!(refused, Error::Refused(_)),
            "{eval:?}: {refused:?}"
        );

        let rules = Rules::read_by(
            "(concept :app/key :the app.form/key :as any)
             (rule (deduce (?f :app/key* ?one)) (?f :syntax-form `(app/ask #{... ?w}))
               (?w collection-member ?one) (keyword ?one))
             (rule (deduce (?f :syntax-expansion* `(app/keys #{... ?keys})))
               (?f :syntax-form `(app/ask #{... ?w})) (?f :app/key* ?each) (?keys = (distinct ?each)))",
            eval,
        )?;
        let made = rules
            .expand(&[tree("(app/ask #{:a 1 :b \"c\"})")?], &operator)
            .await?
            .remove(0)?;
        assert_eq!(
            made.forms
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            [tree("(app/keys #{:a :b})")?.to_string()],
            "{eval:?}"
        );
    }
    Ok(())
}

/// What is said of a form is no part of what a rule takes: the form is
/// expanded as it is without it.
#[dialog_common::test]
async fn a_form_that_says_something_of_itself_is_expanded_without_it() -> Result<()> {
    let rules =
        "(rule (deduce (?f :syntax-expansion* `(app/is ?w))) (?f :syntax-form `(app/ask ?w)))";
    assert_eq!(
        one(rules, "(app/ask 1 @name :add)").await?,
        tree("(app/is 1)")?
    );
    Ok(())
}

/// A rule, a form and what the form comes to: the text of its forms in
/// order, or a part of its refusal.
type Case<'a> = (&'a str, &'a str, Result<&'a [&'a str], &'a str>);

/// Both ways of evaluating rules about syntax.
const BOTH: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// What each of `cases`, a rule and a form, comes to by each of
/// `ways` of evaluating rules: the text of its forms, or a part of its refusal.
async fn comes_to(ways: &[Eval], cases: &[Case<'_>]) -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    for (rules, form, expected) in cases {
        for eval in ways.iter().copied() {
            let rules = Rules::read_by(rules, eval).with_context(|| rules.to_string())?;
            let form = tree(form)?;
            let mut made = rules
                .expand(std::slice::from_ref(&form), &operator)
                .await
                .with_context(|| format!("{eval:?} {form}"))?;
            match (made.remove(0), expected) {
                (Ok(made), Ok(expected)) => {
                    let expected: Vec<String> = expected
                        .iter()
                        .map(|text| Ok(tree(text)?.to_string()))
                        .collect::<Result<_>>()?;
                    let mut made: Vec<String> =
                        made.forms.iter().map(ToString::to_string).collect();
                    made.sort();
                    assert_eq!(made, expected, "{eval:?} {form}");
                }
                (Err(error), Err(expected)) => {
                    assert!(
                        matches!(&error, Error::Refused(_) | Error::Unknown(_))
                            && error.to_string().contains(expected),
                        "{eval:?} {form}: {error}"
                    );
                }
                (made, _) => bail!("{eval:?} {form} came to {made:?}"),
            }
        }
    }
    Ok(())
}

/// A test is of a part wherever the rule has it from: another name for
/// it, a part of a part, and the key of a map, which is a keyword.
#[dialog_common::test]
async fn a_test_follows_a_part_through_the_premises() -> Result<()> {
    let renamed = "(rule (deduce (?f :syntax-expansion* `(app/is ?z)))
         (?f :syntax-form `(app/ask ?x)) (?z = ?x) (keyword ?z))
         (rule (deduce (?f :syntax-expansion* `(app/not ?x)))
         (?f :syntax-form `(app/ask ?x)) (?z = ?x) (unless (keyword ?z)))";
    let inner = "(rule (deduce (?f :syntax-expansion* `(app/is)))
         (?f :syntax-form `(app/ask #{... ?all})) (?all collection-member ?one)
         (?one = `(assert ?x)) (keyword ?x))
         (rule (deduce (?f :syntax-expansion* `(app/not)))
         (?f :syntax-form `(app/ask #{... ?all})) (?all collection-member ?one)
         (?one = `(assert ?x)) (unless (keyword ?x)))";
    let keys = "(rule (deduce (?f :syntax-expansion* `(app/is ?v)))
         (?f :syntax-form `(app/ask {?k ?v} 0)) (keyword ?k))
         (rule (deduce (?f :syntax-expansion* `(app/not ?v)))
         (?f :syntax-form `(app/ask {?k ?v} 0)) (unless (keyword ?k)))";
    comes_to(
        &BOTH,
        &[
            (renamed, "(app/ask :k)", Ok(&["(app/is :k)"])),
            (renamed, "(app/ask 1)", Ok(&["(app/not 1)"])),
            (inner, "(app/ask #{(assert :k) 2})", Ok(&["(app/is)"])),
            (inner, "(app/ask #{(assert 1) 2})", Ok(&["(app/not)"])),
            (keys, "(app/ask {:k 1} 0)", Ok(&["(app/is 1)"])),
        ],
    )
    .await?;
    Ok(())
}

/// A variable that is no part a pattern of the rule takes holds a tree
/// another rule passed on, of which a test would never hold: the rule is
/// refused where it is read, under `unless` too.
#[dialog_common::test]
fn a_test_of_what_is_no_part_of_the_form_is_refused() -> Result<()> {
    for test in ["(keyword ?x)", "(unless (keyword ?x))"] {
        let rules = format!(
            "(concept :my/part :the my.form/part :as any)
             (rule (deduce (?f :my/part* ?x)) (?f :syntax-form `(app/a ?x)))
             (rule (deduce (?f :syntax-expansion* `(app/is)))
               (?f :syntax-form `(app/a _)) (?f :my/part* ?x) {test})"
        );
        for eval in [Eval::Inverted, Eval::Engine] {
            let refused = Rules::read_by(&rules, eval).err().context("refused")?;
            assert!(
                matches!(&refused, Error::Refused(why) if why.contains("?x is no part")),
                "{eval:?}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// A premise that reads a member of the rest of a call reads its parts,
/// whether or not the rule writes the rest too, and none of its named
/// parts.
#[dialog_common::test]
async fn a_member_of_the_rest_of_a_call_is_one_of_its_parts() -> Result<()> {
    let each = "(rule (deduce (?f :syntax-expansion* `(app/one ?x)))
         (?f :syntax-form `(app/ask ... ?all)) (?all collection-member ?x))";
    let both = "(rule (deduce (?f :syntax-expansion* `(app/one ?x ... ?all)))
         (?f :syntax-form `(app/ask ... ?all)) (?all collection-member ?x))";
    let without = "(concept :my/has :the my.form/has :as any)
         (rule (deduce (?f :my/has* true))
           (?f :syntax-form `(app/ask ... ?all)) (?all collection-member 1))
         (rule (deduce (?f :syntax-expansion* `(app/one ... ?all)))
           (?f :syntax-form `(app/ask ... ?all)) (unless (?f :my/has* true)))
         (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/ask ... _)))";
    comes_to(
        &BOTH,
        &[
            (each, "(app/ask 1 :k)", Ok(&["(app/one 1)", "(app/one :k)"])),
            (
                both,
                "(app/ask 1 :k)",
                Ok(&["(app/one 1 1 :k)", "(app/one :k 1 :k)"]),
            ),
            (
                without,
                "(app/ask 2 :k)",
                Ok(&["(app/any)", "(app/one 2 :k)"]),
            ),
            (without, "(app/ask 2 1)", Ok(&["(app/any)"])),
            // A struct is one of them.
            (
                each,
                "(app/ask 1 {:b 3})",
                Ok(&["(app/one 1)", "(app/one {:b 3})"]),
            ),
        ],
    )
    .await
}

/// A part with something said of it, `(foo 1 @name :add)`, is taken and
/// written like any other.
#[dialog_common::test]
async fn a_part_that_something_is_said_of_is_a_part() -> Result<()> {
    let rule =
        "(rule (deduce (?f :syntax-expansion* `(app/one ?x))) (?f :syntax-form `(app/ask ?x))
         (unless (keyword ?x)))";
    comes_to(
        &BOTH,
        &[(
            rule,
            "(app/ask (foo 1 @name :add))",
            Ok(&["(app/one (foo 1 @name :add))"]),
        )],
    )
    .await
}

/// A form that nests deeper than a value can is refused, that form
/// alone, naming it; so is one a rule makes too deep. The reader takes
/// a form 64 deep, which some values are not.
#[dialog_common::test]
async fn a_form_that_nests_too_deep_is_refused_alone() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules =
        "(rule (deduce (?f :syntax-expansion* `(assert ?w))) (?f :syntax-form `(app/ask ?w)))";
    let nested = |deep: usize| {
        tree(&format!(
            "(app/ask {}1{})",
            "[".repeat(deep),
            "]".repeat(deep)
        ))
    };
    for eval in [Eval::Inverted, Eval::Engine] {
        let rules = Rules::read_by(rules, eval)?;
        let mut refusals = 0;
        for deep in 55..=63 {
            let forms = [nested(3)?, nested(deep)?, nested(4)?];
            let made = rules.expand(&forms, &operator).await?;
            assert!(made[0].is_ok() && made[2].is_ok(), "{eval:?} {deep}");
            let Err(refused) = &made[1] else {
                assert!(deep < 63, "{eval:?} {deep}");
                continue;
            };
            refusals += 1;
            let said = refused.to_string();
            assert!(
                matches!(refused, Error::Refused(_))
                    && said.contains("128 deep")
                    && said.contains("app/ask"),
                "{eval:?} {deep}: {said}"
            );
        }
        assert!(refusals >= 1, "{eval:?}: {refusals}");
    }
    Ok(())
}

/// An error that says the part it is of, `{:at ?part :reason "…"}`, is
/// told by its reason and the part, and a warning the same.
#[dialog_common::test]
async fn an_error_says_its_reason_of_its_part() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let error = r#"(rule (deduce (?f :syntax-error* {:at ?w :reason "a greeting is text"}))
         (?f :syntax-form `(app/ask ?w)) (integer ?w))"#;
    comes_to(
        &BOTH,
        &[(
            error,
            "(app/ask 4)",
            Err("(app/ask 4): 4: a greeting is text"),
        )],
    )
    .await?;
    let itself = r#"(rule (deduce (?f :syntax-error* {:at ?f :reason "has no head"}))
         (?f :syntax-form `(app/ask _)))"#;
    comes_to(
        &BOTH,
        &[(itself, "(app/ask 4)", Err("(app/ask 4): has no head"))],
    )
    .await?;
    let warning = r#"(rule (deduce (?f :syntax-warning* {:at ?w :reason "a greeting is text"}))
         (?f :syntax-form `(app/ask ?w)))
         (rule (deduce (?f :syntax-expansion* `(app/is))) (?f :syntax-form `(app/ask _)))"#;
    for eval in [Eval::Inverted, Eval::Engine] {
        let rules = Rules::read_by(warning, eval)?;
        let made = rules.expand(&[tree("(app/ask :k)")?], &operator).await?;
        let made = made[0]
            .as_ref()
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        assert_eq!(made.warnings.len(), 1, "{:?}", made.warnings);
        assert!(
            made.warnings[0].contains(":k: a greeting is text"),
            "{:?}",
            made.warnings
        );
    }
    Ok(())
}

/// `rule`, with what `TEST` of it stands for, and beside it the rule that
/// denies the test.
fn told_apart(pattern: &str, test: &str) -> String {
    format!(
        "(rule (deduce (?f :syntax-expansion* `(app/is))) (?f :syntax-form `{pattern}) {test})
         (rule (deduce (?f :syntax-expansion* `(app/not))) (?f :syntax-form `{pattern}) (unless {test}))"
    )
}

/// A part compared with what a rule writes out is compared by what it
/// writes: a constant, a list, a map, or what stands after a backtick.
#[dialog_common::test]
async fn a_part_is_compared_with_what_a_rule_writes_out() -> Result<()> {
    let is: Result<&[&str], &str> = Ok(&["(app/is)"]);
    let not: Result<&[&str], &str> = Ok(&["(app/not)"]);
    let text = r#""s""#;
    for (test, part, expected) in [
        ("(?x = 1)", "1", is),
        ("(?x = 1)", "2", not),
        ("(?x = 1)", ":k", not),
        ("(1 = ?x)", "1", is),
        ("(?x = 1.0)", "1", is),
        ("(?x = :k)", ":k", is),
        ("(?x = :k)", "k", not),
        (r#"(?x = "s")"#, text, is),
        (r#"(?x = "s")"#, ":s", not),
        ("(?x = true)", "true", is),
        ("(?x = true)", "false", not),
        ("(?x = [1])", "[1]", is),
        ("(?x = [1])", "[1 2]", not),
        ("(?x = [1])", "(1)", not),
        ("(?x = `1)", "1", is),
        ("(?x = `(foo 1))", "(foo 1)", is),
        ("(?x = `(foo 1))", "(foo 2)", not),
        ("(?x = '(foo 1))", "(foo 1)", is),
        ("(?x = '(foo 1))", "(foo 2)", not),
        ("(?x > 1)", "2", is),
        ("(?x > 1)", "1", not),
        ("(?x > 1)", ":k", not),
        ("(1 < ?x)", "2", is),
        ("(1 < ?x)", "1", not),
        ("(?x >= 1)", "1", is),
        ("(?x < 1)", "0", is),
        ("(?x < 1)", "1", not),
        ("(?x <= 1)", "2", not),
    ] {
        let rules = told_apart("(app/a ?x)", test);
        let form = format!("(app/a {part})");
        comes_to(&BOTH, &[(&rules, &form, expected)]).await?;
    }
    // By another name for the part, and for the constant.
    let named =
        "(deduce {:when #{(?f :syntax-form `(app/a ?x)) (?z = 1) (?y = ?z) (unless (?x = ?y))}
                          :assert #{(?f :syntax-expansion* `(app/not))}})
         (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/a _)))";
    comes_to(
        &BOTH,
        &[
            (named, "(app/a 1)", Ok(&["(app/any)"])),
            (named, "(app/a 2)", Ok(&["(app/any)", "(app/not)"])),
        ],
    )
    .await?;
    let renamed = "(deduce {:when #{(?f :syntax-form `(app/a ?x)) (?z = 1) (?x = ?z)}
                            :assert #{(?f :syntax-expansion* `(app/is))}})";
    comes_to(&BOTH, &[(renamed, "(app/a 1)", is)]).await
}

/// A member of a run is asked for by what the rule writes out.
#[dialog_common::test]
async fn a_run_is_asked_for_what_a_rule_writes_out() -> Result<()> {
    for written in ["1", "`1"] {
        for pattern in ["[... ?xs]", "#{... ?xs}", "0 ... ?xs"] {
            let rules = format!(
                "(rule (deduce (?f :syntax-expansion* `(app/is)))
                 (?f :syntax-form `(app/a {pattern})) (?xs collection-member {written}))
                 (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/a ... _)))"
            );
            let form = |second: &str| match pattern {
                "0 ... ?xs" => format!("(app/a 0 1 {second})").replace("1 3", "2 3"),
                run => format!("(app/a {})", run.replace("... ?xs", &format!("2 {second}"))),
            };
            comes_to(
                &BOTH,
                &[
                    (&rules, &form("1"), Ok(&["(app/any)", "(app/is)"])),
                    (&rules, &form("3"), Ok(&["(app/any)"])),
                ],
            )
            .await?;
        }
    }
    Ok(())
}

/// What cannot be asked of a part is refused where the rule is read, and
/// never accepted as what holds of nothing.
#[dialog_common::test]
fn what_a_part_cannot_be_asked_is_refused() -> Result<()> {
    let passed = "(concept :my/part :the my.form/part :as any)
         (rule (deduce (?f :my/part* ?x)) (?f :syntax-form `(app/a ?x)))";
    for (before, pattern, test, why) in [
        (
            "",
            "(app/a ?x)",
            "({:of ?x :with 1} math-sum ?y)",
            "?x holds a part",
        ),
        ("", "(app/a ?x ?y)", "(?x > ?y)", "?x holds a part"),
        ("", "(app/a ?x)", "(?x = [?y])", "after a backtick"),
        (
            "",
            "(app/a ?x)",
            "({:of 1 :with 1} math-sum ?z) (unless (?x = ?z))",
            "what a formula gives",
        ),
        (
            "",
            "(app/a ?x)",
            "({:of 1 :with 1} math-sum ?w) (?z = ?w) (unless (?x = ?z))",
            "what a formula gives",
        ),
        ("", "(app/a ?x)", "(?x collection-member 1)", "one part"),
        ("", "(app/a [... ?x])", "(?x = 1)", "takes several parts"),
        (
            "",
            "(app/a [... ?x])",
            "(unless (?x collection-member 1))",
            "under `unless`",
        ),
        (
            passed,
            "(app/a _)",
            "(?f :my/part* ?x) (?x = 1)",
            "no part that a pattern",
        ),
        (
            passed,
            "(app/a _)",
            "(?f :my/part* ?x) (unless (?x = 1))",
            "no part that a pattern",
        ),
    ] {
        let rules = format!(
            "{before} (rule (deduce (?f :syntax-expansion* `(app/is))) (?f :syntax-form `{pattern}) {test})"
        );
        for eval in BOTH {
            let refused = Rules::read_by(&rules, eval)
                .err()
                .with_context(|| format!("{eval:?} {test}"))?;
            assert!(
                refused.to_string().contains(why),
                "{eval:?} {test}: {refused}"
            );
        }
    }
    Ok(())
}

/// A value a rule concludes is a value: another rule compares it as any
/// rule does.
#[dialog_common::test]
async fn a_value_another_rule_concludes_is_compared_as_a_value() -> Result<()> {
    let rules = "(concept :my/way :the my.form/way :as any)
         (rule (deduce (?f :my/way* 1)) (?f :syntax-form `(app/a :k)))
         (rule (deduce (?f :my/way* 2)) (?f :syntax-form `(app/a :l)))
         (deduce {:when #{(?f :syntax-form `(app/a _)) (?f :my/way* ?x) (?x = 1)}
                  :assert #{(?f :syntax-expansion* `(app/is))}})
         (rule (deduce (?f :syntax-expansion* `(app/more)))
           (?f :syntax-form `(app/a _)) (?f :my/way* ?x) (?x > 1))";
    comes_to(
        &BOTH,
        &[
            (rules, "(app/a :k)", Ok(&["(app/is)"])),
            (rules, "(app/a :l)", Ok(&["(app/more)"])),
        ],
    )
    .await
}

/// The key a pattern takes from a map is the keyword it is written as:
/// written out, compared, and put back as a key.
#[dialog_common::test]
async fn a_key_a_pattern_takes_is_a_keyword() -> Result<()> {
    let rule = |to: &str, from: &str| {
        format!("(rule (deduce (?f :syntax-expansion* `{to})) (?f :syntax-form `{from}))")
    };
    let out = rule("(app/o ?k ?v)", "(app/a 0 {?k ?v})");
    let back = rule("(app/o 0 {?k ?v})", "(app/a 0 {?k ?v})");
    let twice = rule("(app/is)", "(app/a {?k ?v} ?k)");
    let any = rule("(app/any)", "(app/a ... _)");
    let twice = format!("{twice} {any}");
    let asked = told_apart("(app/a 0 {?k ?v})", "(?k = :k)");
    comes_to(
        &[Eval::Inverted],
        &[
            (&out, "(app/a 0 {:k 1})", Ok(&["(app/o :k 1)"])),
            (&back, "(app/a 0 {:k 1})", Ok(&["(app/o 0 {:k 1})"])),
            (&twice, "(app/a {:k 1} :k)", Ok(&["(app/any)", "(app/is)"])),
            (&twice, "(app/a {:k 1} k)", Ok(&["(app/any)"])),
            (&asked, "(app/a 0 {:k 1})", Ok(&["(app/is)"])),
            (&asked, "(app/a 0 {:l 1})", Ok(&["(app/not)"])),
        ],
    )
    .await
}

/// A run is told from an empty one, and any part is a blank.
#[dialog_common::test]
async fn a_run_is_told_from_an_empty_one() -> Result<()> {
    let empty = told_apart("(app/a [... ?xs])", "(?xs = [])");
    let quoted = told_apart("(app/a [... ?xs])", "(?xs = `[])");
    let named = "(rule (deduce (?f :syntax-expansion* `(app/some)))
         (?f :syntax-form `(app/a [... ?xs])) (?z = []) (unless (?xs = ?z)))
         (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/a _)))";
    let blank = "(rule (deduce (?f :syntax-expansion* `(app/any)))
         (?f :syntax-form `(app/a ?x)) (?x = _))";
    comes_to(
        &BOTH,
        &[
            (&empty, "(app/a [])", Ok(&["(app/is)"])),
            (&empty, "(app/a [1])", Ok(&["(app/not)"])),
            (&quoted, "(app/a [])", Ok(&["(app/is)"])),
            (&quoted, "(app/a [1])", Ok(&["(app/not)"])),
            (named, "(app/a [])", Ok(&["(app/any)"])),
            (named, "(app/a [1])", Ok(&["(app/any)", "(app/some)"])),
            (blank, "(app/a 1)", Ok(&["(app/any)"])),
        ],
    )
    .await
}

/// What another rule passed on is a tree, which no value written out equals
/// and no type is of, so a read that asks for one is refused, as the same
/// said by `=` is. Compared with what stands after a backtick it is found.
#[dialog_common::test]
async fn a_part_passed_on_is_read_as_no_value() -> Result<()> {
    let rules = |read: &str| {
        format!(
            "(concept :my/part :the my.form/part :as any)
             (rule (deduce (?f :my/part* ?x)) (?f :syntax-form `(app/a ?x)))
             (rule (deduce (?f :syntax-expansion* `(app/is))) (?f :syntax-form `(app/a _)) {read})
             (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/a _)))"
        )
    };
    for read in [
        "(?f :my/part* 1)",
        "(?f :my/part* \"one\")",
        "(?f :my/part* {:a 1})",
        "(?f :my/part* {:a _})",
        "(?f :my/part* [1 2])",
        "(?f :my/part* [?one ... _])",
        "(?f :my/part* #{1 ... _})",
        "(?f :my/part* (integer ?n))",
        "(?f :my/part* (integer _))",
        "(?f :my/part* ?n) (?n = 1)",
        "(unless (?f :my/part* 1))",
    ] {
        for eval in BOTH {
            let given = Rules::read_by(&rules(read), eval);
            assert!(
                matches!(given, Err(Error::Refused(_))),
                "{read}: {:?}",
                given.err()
            );
        }
    }
    // A form after a quote is a tree as well.
    for passed in ["'(foo 1)", "'sym"] {
        let rules =
            rules("(?f :my/part* 1)").replace(":my/part* ?x", &format!(":my/part* {passed}"));
        assert!(
            matches!(Rules::read_by(&rules, Eval::Engine), Err(Error::Refused(_))),
            "{passed}"
        );
    }
    let quoted = rules("(?f :my/part* ?p) (?p = `1)");
    comes_to(
        &BOTH,
        &[
            (&quoted, "(app/a 1)", Ok(&["(app/any)", "(app/is)"])),
            (&quoted, "(app/a 2)", Ok(&["(app/any)"])),
        ],
    )
    .await
}

/// A part another rule passed on is a tree, and is compared with what
/// stands after a backtick or a quote.
#[dialog_common::test]
async fn a_part_passed_on_is_compared_with_what_is_quoted() -> Result<()> {
    let rules = |test: &str| {
        format!(
            "(concept :my/part :the my.form/part :as any)
             (rule (deduce (?f :my/part* ?x)) (?f :syntax-form `(app/a ?x)))
             (rule (deduce (?f :syntax-expansion* `(app/is)))
               (?f :syntax-form `(app/a _)) (?f :my/part* ?p) {test})
             (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/a _)))"
        )
    };
    for (written, part) in [
        ("`(foo 1)", "(foo 1)"),
        ("`[1]", "[1]"),
        ("`#{1}", "#{1}"),
        ("`name", "name"),
        ("'(foo 1)", "(foo 1)"),
    ] {
        let rules = rules(&format!("(?p = {written})"));
        comes_to(
            &BOTH,
            &[
                (
                    &rules,
                    &format!("(app/a {part})"),
                    Ok(&["(app/any)", "(app/is)"]),
                ),
                (&rules, "(app/a (foo 2))", Ok(&["(app/any)"])),
            ],
        )
        .await?;
    }
    let denied = rules("(unless (?p = '(foo 1)))");
    comes_to(
        &BOTH,
        &[
            (&denied, "(app/a (foo 1))", Ok(&["(app/any)"])),
            (&denied, "(app/a (foo 2))", Ok(&["(app/any)", "(app/is)"])),
        ],
    )
    .await
}

/// The engine leaves out a rule with which a recursion makes values without
/// end, and answers what the others say. A rule about syntax left out would
/// be a conclusion missing, so the form is refused, and why is said.
#[dialog_common::test]
async fn a_recursion_without_end_is_refused_and_not_left_out() -> Result<()> {
    let counts = "(concept :my/depth :the my.form/depth :as integer)
         (rule (deduce (?f :my/depth* 0)) (?f :syntax-form `(app/deep _)))
         (rule (deduce (?f :my/depth* ?n)) @name :counts-on
           (?f :my/depth* ?m) ({:of ?m :with 1} math-sum ?n))
         (rule (deduce (?f :syntax-expansion* `(app/any))) (?f :syntax-form `(app/deep _)))
         (rule (deduce (?f :syntax-expansion* `(app/three)))
           (?f :syntax-form `(app/deep _)) (?f :my/depth* 3))";
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(counts, Eval::Engine)?;
    let refused = rules.expand(&[tree("(app/deep 1)")?], &operator).await;
    let Err(Error::Unsettled(rule, why)) = refused else {
        bail!("{refused:?}");
    };
    assert_eq!(rule, rules.told()[1]);
    assert!(
        why.contains("with the rule concluding :my.form/depth"),
        "{why}"
    );
    Ok(())
}

#[dialog_common::test]
async fn a_tag_inside_a_pattern_matches_only_its_call() -> Result<()> {
    let rule = "(rule (deduce (?f :syntax-expansion* ?amount))
        (?f :syntax-form `(shop/total #shop/cents ?amount)))";
    assert_eq!(one(rule, "(shop/total #shop/cents 7)").await?, tree("7")?);
    let other = "(shop/total (shop/dollars 7))";
    assert_eq!(refusal(rule, other).await?, Error::Unknown(other.into()));
    Ok(())
}

#[dialog_common::test]
async fn competing_tag_expansions_warn_as_calls_do() -> Result<()> {
    let rules = "(rule (deduce (?f :syntax-expansion* 1)) @name :shop/one
                    (?f :syntax-form `#shop/price ?amount))
                 (rule (deduce (?f :syntax-expansion* 2)) @name :shop/two
                    (?f :syntax-form `(shop/price ?amount)))";
    let tag = kept(rules, "#shop/price 7").await?;
    assert_eq!(tag, kept(rules, "(shop/price 7)").await?);
    assert_eq!(tag.1.len(), 1);
    Ok(())
}
