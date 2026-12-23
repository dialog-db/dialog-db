//! Rules about syntax evaluated by the rule engine
//! (`dialog_notation::syntax_rules`), beside today's expander
//! (`dialog_notation::phase::Rules`), which they are checked against.
//!
//! An author writes a rule as the notation spells any rule: it reads a
//! form by a pattern after a backtick and concludes facts about the
//! form. The rules are lowered to ordinary rules over the facts a form
//! is kept as, the forms of a text are held in memory, and the engine is
//! asked one query a relation over all of them. An expansion is a form
//! asked about again in the next round; the loop of rounds is the
//! driver's, and so are its bounds.
//!
//! The timing test prints lines that start with `SLICE ` and asserts
//! nothing about time:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test syntax_rules_engine -- --nocapture
//! ```

#![allow(deprecated)]

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use dialog_notation::phase::{self, Rule};
use dialog_notation::syntax_rules::formula::Spent;
use dialog_notation::syntax_rules::{Expanded, Outcome, Rules, Way, lower, lower_by};
use dialog_notation::{Analyzer, Error, Step, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims of the relations the rules of `app/do` reach their result
/// through.
const DO_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
"#;

/// `app/do` as facts of its form: each fact an effect asserts, each one
/// it retracts, and the one `induce` that pulls them.
const DO_RULES: [&str; 3] = [
    r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))"#,
    r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/retract
  (?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?others} ... ?keys})))"#,
    r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#,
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
(claim (:item/name text) :xyz.item/name)
(claim (:item/tag* text) :xyz.item/tag)
(claim (:item/retag {:item entity :from text :to text}) :xyz.item/retag)
(claim (:item/add {:name text}) :xyz.item/add)
"#;

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// Today's expander with the rules of `fixtures/core-form.clj` defined.
fn expander() -> Result<phase::Rules> {
    let mut rules = phase::Rules::prelude();
    let trees: Vec<Syntax> = read(include_str!("fixtures/core-form.clj"))?
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?;
    let written: Vec<(usize, &Syntax)> = trees
        .iter()
        .enumerate()
        .filter(|(_, tree)| Rule::is(tree))
        .collect();
    let refused = rules.define_all(written);
    if !refused.is_empty() {
        bail!("the fixture's rules were refused: {refused:?}");
    }
    Ok(rules)
}

/// What today's expander makes of `form`: the form its last step gives.
fn todays(rules: &phase::Rules, form: &Syntax) -> Result<Syntax> {
    let steps = rules
        .steps(form)
        .map_err(|(_, error)| anyhow::anyhow!("{error}"))?;
    Ok(steps.last().context("a step")?.form.clone())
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

/// How the tests here lower a pattern: as patterns of the engine, or,
/// with `SLICE_WAY=formula`, as a premise asking the notation's matcher.
/// The measurement prints both whichever is chosen.
fn way() -> Way {
    match std::env::var("SLICE_WAY").as_deref() {
        Ok("formula") => Way::Formula,
        _ => Way::Patterns,
    }
}

/// What the rules `text` writes make of each of `forms`.
async fn expanded(text: &str, forms: &[&str]) -> Result<Vec<Result<Expanded, Error>>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(text, way())?;
    let forms: Vec<Syntax> = forms.iter().map(|form| tree(form)).collect::<Result<_>>()?;
    Ok(rules.expand(&forms, &operator).await?)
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
            lowered.name,
            lowered.rules.len(),
            lowered.text()
        );
        for made in &lowered.rules {
            let text = made.to_string();
            assert_eq!(tree(&text)?, *made, "{text} reads back as it was made");
            assert!(!text.contains('`'), "{text} holds no syntax");
            assert!(!text.contains(":syntax/form"), "{text}");
            assert!(!Rule::is(made), "{text} is no rule of today's expander");
        }
        assert_eq!(lowered.words, ["app/do"]);
    }
    // A key the pattern may find left out makes two rules, one with the
    // key and one without.
    assert_eq!(lower(&tree(DO_RULES[0])?)?.rules.len(), 1);
    assert_eq!(lower(&tree(DO_RULES[2])?)?.rules.len(), 2);
    Ok(())
}

/// `app/do` comes to the `induce` today's expander gives with the
/// fixture's rules, whichever order the rules are written in.
#[dialog_common::test]
async fn app_do_comes_to_the_induce_todays_expander_gives() -> Result<()> {
    let todays_rules = expander()?;
    for reversed in [false, true] {
        let rules = do_rules(reversed);
        for form in [RETAG, TWO_ASSERTS, NO_RETRACT, NO_ASSERT, TWO_PREMISES] {
            let made = one(&rules, form).await?;
            let expected = todays(&todays_rules, &tree(form)?)?;
            assert_eq!(
                normal(&made)?,
                normal(&expected)?,
                "reversed={reversed}: {form}\n engine: {made}\n today: {expected}"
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
/// as a set of whatever members, as today's matcher takes it.
#[dialog_common::test]
async fn a_form_that_leaves_a_key_out() -> Result<()> {
    let form = "(app/do {:effect #{(assert (item:1 :item/name \"milk\"))}})";
    let made = one(&do_rules(false), form).await?;
    let expected = todays(&expander()?, &tree(form)?)?;
    assert_eq!(normal(&made)?, normal(&expected)?, "{made} and {expected}");
    Ok(())
}

/// What the rules give compiles with the compiler as it is.
#[dialog_common::test]
async fn the_result_compiles() -> Result<()> {
    let made = one(&do_rules(false), RETAG).await?;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{ITEMS}\n{made}"));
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
(claim (:app.each/effect* any) :app.each.form/effect)
"#;

/// `app/assert-each` as facts of its form: an effect for each fact it
/// names, and the one `app/do` they come to. Its expansion is a form the
/// rules of `app/do` take in the next round.
const EACH_RULES: [&str; 2] = [
    r#"(deduce (?f :app.each/effect* `(assert ?fact)) :name :app.each/effect
  (?f :syntax/form `(app/assert-each #{?fact ... ?others} ... ?premises)))"#,
    r#"(deduce (?f :syntax/expansion `(app/do {:effect ?effects :when #{... ?premises}}))
  :name :app.each/do
  (?f :syntax/form `(app/assert-each #{... ?facts} ... ?premises))
  (?f :app.each/effect* (distinct ?effects)))"#,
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
        ({:name ?n} entity/from ?i))"#;
    let mut expanded = expanded(&each_rules(), &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(expanded.through, ["app.each/do"], "one expansion");
    let [made] = expanded.forms.as_slice() else {
        bail!("{} forms", expanded.forms.len());
    };
    let expected = tree(
        r#"(induce {:when #{(_ :item/add! {:name ?n}) ({:name ?n} entity/from ?i)}
                    :assert #{(?i :item/name ?n) (?i :item/tag* "new")}})"#,
    )?;
    assert_eq!(normal(made)?, normal(&expected)?, "{made}");

    // It is what today's expander makes of the form with the fixture's
    // rules, and it compiles.
    let todays = todays(&expander()?, &tree(form)?)?;
    assert_eq!(normal(made)?, normal(&todays)?, "{made} and {todays}");
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{ITEMS}\n{made}"));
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
    let plain = "(claim (:item/name text) :xyz.item/name)";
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

/// A form that expands to itself is refused as a cycle, with today's
/// error, and so is one that comes back to a form it was.
#[dialog_common::test]
async fn a_form_that_expands_to_itself_is_a_cycle() -> Result<()> {
    let itself = r#"(deduce (?f :syntax/expansion `(app/same ?x)) :name :same
  (?f :syntax/form `(app/same ?x)))"#;
    let error = refusal(itself, "(app/same 1)").await?;
    assert!(
        matches!(&error, Error::Cycle(form, through)
            if form == "(app/same 1)" && through == &["same".to_string()]),
        "{error:?}"
    );

    let around = r#"
(deduce (?f :syntax/expansion `(app/pong ?x)) :name :ping
  (?f :syntax/form `(app/ping ?x)))
(deduce (?f :syntax/expansion `(app/ping ?x)) :name :pong
  (?f :syntax/form `(app/pong ?x)))"#;
    let error = refusal(around, "(app/ping 1)").await?;
    assert!(
        matches!(&error, Error::Cycle(form, through)
            if form == "(app/ping 1)" && through == &["ping".to_string(), "pong".to_string()]),
        "{error:?}"
    );
    Ok(())
}

/// A form still expanding after the steps today's expander allows one
/// form is refused with today's error.
#[dialog_common::test]
async fn a_chain_longer_than_the_limit_is_refused() -> Result<()> {
    let deeper = r#"(deduce (?f :syntax/expansion `(app/deeper [?x])) :name :deeper
  (?f :syntax/form `(app/deeper ?x)))"#;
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

/// A form that grows past what today's expander lets a form grow to is
/// refused with today's error, long before the limit of steps.
#[dialog_common::test]
async fn a_form_that_grows_without_end_is_refused() -> Result<()> {
    let wider = r#"(deduce (?f :syntax/expansion `(app/wider [?x ?x ?x ?x])) :name :wider
  (?f :syntax/form `(app/wider ?x)))"#;
    let error = refusal(wider, "(app/wider 1)").await?;
    let Error::Endless(endless) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(endless.form, "(app/wider 1)");
    assert!(endless.past.contains("syntax nodes"), "{}", endless.past);
    assert!(endless.through.len() < 10, "{:?}", endless.through);
    Ok(())
}

/// Two rules that conclude different expansions of one form are refused,
/// naming the form and both rules and saying what to do, whichever order
/// the rules are written in. Two that conclude the same expansion agree.
#[dialog_common::test]
async fn two_rules_with_different_expansions_are_refused() -> Result<()> {
    let hi = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hi"))}}))
  :name :greet/hi
  (?f :syntax/form `(app/greet ?who)))"#;
    let hello = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hello"))}}))
  :name :greet/hello
  (?f :syntax/form `(app/greet ?who)))"#;
    let again = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hi"))}}))
  :name :greet/hi-again
  (?f :syntax/form `(app/greet ?who)))"#;
    let mut messages = Vec::new();
    for rules in [format!("{hi}\n{hello}"), format!("{hello}\n{hi}")] {
        let error = refusal(&format!("{}\n{rules}", do_rules(false)), "(app/greet ?p)").await?;
        let Error::Several(form, rules, why) = &error else {
            bail!("{error:?}");
        };
        assert_eq!(form, "(app/greet ?p)");
        assert_eq!(rules, &["`greet/hello`", "`greet/hi`"]);
        for advice in ["retract one", "rename the operator", "`unless`"] {
            assert!(why.contains(advice), "{why}");
        }
        messages.push(error.to_string());
    }
    assert_eq!(messages[0], messages[1], "the same in either order");
    println!("SLICE conflict: {}", messages[0]);

    let made = one(
        &format!("{}\n{hi}\n{again}", do_rules(false)),
        "(app/greet ?p)",
    )
    .await?;
    assert_eq!(made.applies(), Some("induce"), "{made}");
    Ok(())
}

/// Two rules that conclude different results of one form by one relation
/// are refused the same way; two that conclude the same result agree.
#[dialog_common::test]
async fn two_rules_with_different_results_are_refused() -> Result<()> {
    let rule = |name: &str, text: &str| {
        format!(
            r#"(deduce (?f :syntax/induction* `(induce {{:when #{{(_ :greeting/greet! {{:who ?who}})}} :assert #{{(?who :greeting/text "{text}")}}}}))
  :name {name}
  (?f :syntax/form `(app/greet ?who)))"#
        )
    };
    let error = refusal(
        &format!(
            "{}\n{}",
            rule(":greet/hi", "hi"),
            rule(":greet/hello", "hello")
        ),
        "(app/greet ?p)",
    )
    .await?;
    let Error::Several(form, rules, why) = &error else {
        bail!("{error:?}");
    };
    assert_eq!(form, "(app/greet ?p)");
    assert_eq!(rules, &["`greet/hello`", "`greet/hi`"]);
    assert!(why.contains(":syntax/induction*"), "{why}");

    let made = one(
        &format!(
            "{}\n{}",
            rule(":greet/hi", "hi"),
            rule(":greet/again", "hi")
        ),
        "(app/greet ?p)",
    )
    .await?;
    assert_eq!(made.applies(), Some("induce"), "{made}");
    Ok(())
}

/// A form its rules conclude an expansion and a result of is refused,
/// naming the rules of each.
#[dialog_common::test]
async fn a_form_with_an_expansion_and_a_result_is_refused() -> Result<()> {
    let rules = r#"
(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?who :greeting/text "hi"))}}))
  :name :greet/expand
  (?f :syntax/form `(app/greet ?who)))
(deduce (?f :syntax/induction* `(induce {:assert #{(?who :greeting/text "hi")}}))
  :name :greet/induce
  (?f :syntax/form `(app/greet ?who)))"#;
    let error = refusal(rules, "(app/greet ?p)").await?;
    let Error::Refused(why) = &error else {
        bail!("{error:?}");
    };
    for part in [
        "(app/greet ?p)",
        "`greet/expand`",
        "`greet/induce`",
        "not both",
    ] {
        assert!(why.contains(part), "{why}");
    }
    Ok(())
}

/// A form of a word no rule takes is left for the compiler, which
/// refuses it as it does today; a form of a word a rule takes that no
/// rule concludes anything about is refused the same way.
#[dialog_common::test]
async fn a_form_nothing_says_the_meaning_of_is_unknown() -> Result<()> {
    let form = "(app/nothing 1)";
    let mut expanded = expanded(&do_rules(false), &[form]).await?;
    let expanded = expanded.remove(0)?;
    assert_eq!(expanded.forms, [tree(form)?], "the form stands as written");

    let refused = |text: &str| -> Result<Option<Error>> {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, text);
        Ok(checked
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone()))
    };
    let after = refused(&expanded.forms[0].to_string())?;
    assert!(matches!(&after, Some(Error::Unknown(_))), "{after:?}");
    assert_eq!(after, refused(form)?, "as today");

    // `app/same` is taken by a rule whose pattern this form does not
    // fit.
    let rule = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(assert ?x)}})) :name :same
  (?f :syntax/form `(app/same ?x)))"#;
    let error = refusal(rule, "(app/same 1 2)").await?;
    assert_eq!(error, Error::Unknown("(app/same 1 2)".into()));
    Ok(())
}

/// The rules of `app/do`, and one that says what is wrong with a form
/// whose effect is neither an assert nor a retract.
fn guarded_rules() -> String {
    format!(
        r#"{}
(claim (:app.do/known* any) :app.do.form/known)
(deduce (?f :app.do/known* `(assert ?fact)) :name :app.do/known-assert
  (?f :app.do/assert* ?fact))
(deduce (?f :app.do/known* `(retract ?fact)) :name :app.do/known-retract
  (?f :app.do/retract* ?fact))
(deduce (?f :syntax/error* "an effect of app/do is (assert fact) or (retract fact)")
  :name :app.do/effects
  (?f :syntax/form `(app/do {{:effect #{{?effect ... ?others}} ... ?keys}}))
  (unless (?f :app.do/known* ?effect)))"#,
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
(deduce (?f :syntax/warning* "an app/do with no :when runs for every command")
  :name :app.do/unguarded
  (?f :syntax/form `(app/do {{:effect ?effects}})))"#,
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
(deduce (?f :syntax/deduction* `(deduce ?head ?premise)) :name :app.kept/deduce
  (?f :syntax/form `(app/kept ?relation ?head ?premise)))
(deduce (?f :syntax/claim* `(claim (?relation any))) :name :app.kept/claim
  (?f :syntax/form `(app/kept ?relation ?head ?premise)))"#;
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
            "(claim (:item/seen any))",
            "(deduce (?i :item/seen true) (?i :item/tag* ?t))"
        ]
    );
    Ok(())
}

/// What the lowering cannot say yet is refused, naming it and saying
/// that it is not yet supported on the engine: nothing is lowered to a
/// rule that means something else.
#[dialog_common::test]
fn what_cannot_be_lowered_yet_is_refused() -> Result<()> {
    let refused = [
        // A pattern each part not named is to match.
        (
            r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)}}))
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
            "a part written after `... rest`",
        ),
        // A template written once for each part.
        (
            r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)}}))
  (?f :syntax/form `(app/assert-each #{... ?fact})))"#,
            "a template written once for each part",
        ),
        // Every member left once one is named, read elsewhere.
        (
            r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... ?effect} :assert #{?fact}}))
  (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?effect}})))"#,
            "every member a pattern leaves once it has named one",
        ),
        // Several members of one set named in one pattern.
        (
            r#"(deduce (?f :app.do/pair* ?a)
  (?f :syntax/form `(app/do {:effect #{(assert ?a) (retract ?b) ... ?others}})))"#,
            "several members of one set named in a pattern",
        ),
        // Today's relation of a rewrite, one a rule.
        (
            r#"(deduce (?f :syntax/expansion* `(app/do {:effect #{(assert ?x)}}))
  (?f :syntax/form `(app/one ?x)))"#,
            "`:syntax/expansion*`",
        ),
        // A variable only the template names.
        (
            r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(assert (?new :item/name ?x))}}))
  (?f :syntax/form `(app/one ?x)))"#,
            "a variable only a template names",
        ),
        // A pattern that applies no word.
        (
            r#"(deduce (?f :app.any/form true)
  (?f :syntax/form `(?word ?x)))"#,
            "a pattern that does not apply a word",
        ),
        // A refusal concluded as today's rules conclude one.
        (
            r#"(deduce (refusal "no")
  (?f :syntax/form `(app/one ?x)))"#,
            "a conclusion that is no fact of a form",
        ),
    ];
    for (rule, names) in refused {
        let error = match lower(&tree(rule)?) {
            Err(error) => error.to_string(),
            Ok(lowered) => bail!("{rule} lowered to {}", lowered.text()),
        };
        assert!(error.contains(names), "{rule}: {error}");
        assert!(
            error.contains("not yet supported on the engine"),
            "{rule}: {error}"
        );
    }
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

/// What the slice costs beside today's expander, by each way of
/// lowering a pattern (`way=patterns`, `way=formula`), printed and not
/// asserted: the rules read once, then 1, 10, 100 and 1000 distinct
/// `app/do` forms through the driver, whole and stage by stage, and
/// through today's expander with the fixture's rules. Reading the text
/// of the forms is the same work on both sides and is not timed.
#[dialog_common::test]
async fn it_reports_what_the_slice_costs() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let text = do_rules(false);
    for way in Way::ALL {
        let w = way.word();

        // Once a text of rules: lowering alone, and reading whole, which is
        // parsing, lowering, checking and compiling the lowered rules and
        // the queries.
        let written: Vec<Syntax> = DO_RULES
            .iter()
            .map(|rule| tree(rule))
            .collect::<Result<_>>()?;
        let (mut lowering, mut reading, mut defining) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..5 {
            let started = Instant::now();
            for rule in &written {
                lower_by(rule, way)?;
            }
            lowering.push(started.elapsed());
            let started = Instant::now();
            Rules::read_by(&text, way)?;
            reading.push(started.elapsed());
            let started = Instant::now();
            expander()?;
            defining.push(started.elapsed());
        }
        let rules = Rules::read_by(&text, way)?;
        let lowered: usize = rules.lowered().iter().map(|rule| rule.rules.len()).sum();
        println!(
            "SLICE way={w} once lower rules={} lowered={lowered} {}",
            DO_RULES.len(),
            spread(&mut lowering)
        );
        println!(
            "SLICE way={w} once read_rules (parse, lower, check, compile) rules={} lowered={lowered} {}",
            DO_RULES.len(),
            spread(&mut reading)
        );
        println!(
            "SLICE way={w} once todays_expander (prelude and the fixture's rules defined) {}",
            spread(&mut defining)
        );

        let todays_rules = expander()?;
        for count in counts() {
            let runs = if count >= 1000 { 3 } else { 5 };
            let forms: Vec<Vec<Syntax>> = (0..=runs)
                .map(|run| (0..count).map(|at| tree(&nth(run, at))).collect())
                .collect::<Result<_>>()?;

            // A run of forms no timed run holds, to warm both sides.
            rules.expand(&forms[0], &operator).await?;
            for form in &forms[0] {
                todays(&todays_rules, form)?;
            }

            let mut whole = Vec::new();
            let mut today = Vec::new();
            let (mut held, mut stored, mut asked, mut concluded) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let mut answers = 0;
            let mut spent = Spent::default();
            for forms in &forms[1..] {
                let started = Instant::now();
                for form in forms {
                    todays(&todays_rules, form)?;
                }
                today.push(started.elapsed());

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
                Spent::reset();
                let started = Instant::now();
                let answered = rules.asked(&memory, &operator).await?;
                asked.push(started.elapsed());
                spent = Spent::so_far();
                answers = answered.len();
                let started = Instant::now();
                let outcomes = rules.concluded(&asking, &entities, answered);
                concluded.push(started.elapsed());
                anyhow::ensure!(
                outcomes.iter().all(
                    |(outcome, _)| matches!(outcome, Outcome::Results(forms) if forms.len() == 1)
                ),
                "every form has one result"
            );
            }
            // One form checked against today's result, as the tests above
            // compare them.
            let made = rules.expand(&forms[1][..1], &operator).await?.remove(0)?;
            assert_eq!(
                normal(&made.forms[0])?,
                normal(&todays(&todays_rules, &forms[1][0])?)?
            );

            println!(
                "SLICE way={w} n={count} driver_whole {}",
                spread(&mut whole)
            );
            println!(
                "SLICE way={w} n={count} todays_expander {}",
                spread(&mut today)
            );
            println!(
                "SLICE way={w} n={count} stage values_and_entities {}",
                spread(&mut held)
            );
            println!(
                "SLICE way={w} n={count} stage storing {}",
                spread(&mut stored)
            );
            println!(
                "SLICE way={w} n={count} stage queries (one a relation, answers={answers}) {}",
                spread(&mut asked)
            );
            println!(
                "SLICE way={w} n={count} stage decoding {}",
                spread(&mut concluded)
            );
            // Inside the queries of the last run: what the notation's
            // two formulas were asked and took. Other tests of this
            // binary run beside this one, so run it alone for these.
            println!(
                "SLICE way={w} n={count} inside_queries match_calls={} match_rows={} \
                 fill_calls={} read_form_ms={} match_ms={} record_ms={} read_bindings_ms={} \
                 fill_ms={} write_ms={}",
                spent.matches,
                spent.rows,
                spent.fills,
                ms(Duration::from_nanos(spent.reading)),
                ms(Duration::from_nanos(spent.matching)),
                ms(Duration::from_nanos(spent.recording)),
                ms(Duration::from_nanos(spent.binding)),
                ms(Duration::from_nanos(spent.filling)),
                ms(Duration::from_nanos(spent.writing)),
            );
            let median = |times: &[Duration]| times[times.len() / 2];
            println!(
                "SLICE way={w} n={count} per_form_us driver={:.1} todays_expander={:.1} ratio={:.1}",
                median(&whole).as_secs_f64() * 1e6 / count as f64,
                median(&today).as_secs_f64() * 1e6 / count as f64,
                median(&whole).as_secs_f64() / median(&today).as_secs_f64()
            );
        }
    }
    Ok(())
}
