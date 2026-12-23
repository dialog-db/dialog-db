//! The two ways a rule about syntax reads a form
//! (`dialog_notation::syntax_rules::Way`), side by side: as patterns of
//! the engine, and as one premise asking the notation's matcher as a
//! formula.
//!
//! The tests print lines that start with `SLICE ` saying what each way
//! lowers, refuses and gives:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test syntax_match_formula -- --nocapture
//! ```

#![allow(deprecated)]

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use dialog_notation::phase::{self, Rule};
use dialog_notation::syntax_rules::{Expanded, Rules, Way, lower_by};
use dialog_notation::{Analyzer, Error, Step, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The claims of the relations the port of `fixtures/core-form.clj`
/// keeps the facts of a form under.
const PORT_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/derive* any) :app.do.form/derive)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(claim (:app.do/derives* boolean) :app.do.form/derives)
"#;

/// `app/do` of `fixtures/core-form.clj` in the new style, the same by
/// either way: the facts of the form (each fact an effect asserts,
/// retracts and derives, written as an effect or under a key of its
/// kind), whether it writes and whether it derives, and one rule for
/// each core form that gathers them.
const PORT_DO: [(&str, &str); 11] = [
    (
        "app.do/assert",
        r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/retract",
        r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/retract
  (?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/derive",
        r#"(deduce (?f :app.do/derive* ?fact) :name :app.do/derive
  (?f :syntax/form `(app/do {:effect #{(derive ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/assert-key",
        r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert-key
  (?f :syntax/form `(app/do {:assert #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/retract-key",
        r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/retract-key
  (?f :syntax/form `(app/do {:retract #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/deduce-key",
        r#"(deduce (?f :app.do/derive* ?fact) :name :app.do/deduce-key
  (?f :syntax/form `(app/do {:deduce #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/writes-assert",
        r#"(deduce (?f :app.do/writes* true) :name :app.do/writes-assert
  (?f :app.do/assert* ?fact))"#,
    ),
    (
        "app.do/writes-retract",
        r#"(deduce (?f :app.do/writes* true) :name :app.do/writes-retract
  (?f :app.do/retract* ?fact))"#,
    ),
    (
        "app.do/derives",
        r#"(deduce (?f :app.do/derives* true) :name :app.do/derives
  (?f :app.do/derive* ?fact))"#,
    ),
    (
        "app.do/induce",
        r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/writes* true)
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#,
    ),
    (
        "app.do/deduce",
        r#"(deduce (?f :syntax/deduction* `(deduce {:when #{... ?premises} :assert ?derives}))
  :name :app.do/deduce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/derives* true)
  (?f :app.do/derive* (distinct ?derives)))"#,
    ),
];

/// The forms over `app/do` of `fixtures/core-form.clj` in the new
/// style: each is sugar for an `app/do`, so each concludes the one form
/// compiled in its place, by the fixture's own pattern and template.
/// `app/derive` leaves out the fixture's `(fact ?fact)`, a test of
/// today's expander that is no relation a rule reads.
const PORT_OVER: [(&str, &str); 4] = [
    (
        "app/assert-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/retract-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (retract ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/retract-each
  (?f :syntax/form `(app/retract-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (derive ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/derive-each
  (?f :syntax/form `(app/derive-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(derive ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/derive
  (?f :syntax/form `(app/derive ?fact ... {?key ?value} ... ?premise)))"#,
    ),
];

/// The claims of the relations the forms over `app/do` reach their
/// expansion through where they are written for the engine's patterns.
const OVER_CLAIMS: &str = r#"
(claim (:app.each/assert* any) :app.each.form/assert)
(claim (:app.each/retract* any) :app.each.form/retract)
(claim (:app.each/derive* any) :app.each.form/derive)
"#;

/// The forms over `app/do` as far as the engine's patterns say them: a
/// pattern takes no part after `... rest`, so the keyword pairs written
/// between the effects and the premises cannot be told from premises,
/// and a template is not written once for each part, so each effect is
/// a fact of the form that one rule gathers.
const PATTERNS_OVER: [(&str, &str); 7] = [
    (
        "app.each/assert",
        r#"(deduce (?f :app.each/assert* `(assert ?fact)) :name :app.each/assert
  (?f :syntax/form `(app/assert-each #{?fact ... ?others} ... ?premises)))"#,
    ),
    (
        "app/assert-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect ?effects :when #{... ?premises}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?facts} ... ?premises))
  (?f :app.each/assert* (distinct ?effects)))"#,
    ),
    (
        "app.each/retract",
        r#"(deduce (?f :app.each/retract* `(retract ?fact)) :name :app.each/retract
  (?f :syntax/form `(app/retract-each #{?fact ... ?others} ... ?premises)))"#,
    ),
    (
        "app/retract-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect ?effects :when #{... ?premises}}))
  :name :app/retract-each
  (?f :syntax/form `(app/retract-each #{... ?facts} ... ?premises))
  (?f :app.each/retract* (distinct ?effects)))"#,
    ),
    (
        "app.each/derive",
        r#"(deduce (?f :app.each/derive* `(derive ?fact)) :name :app.each/derive
  (?f :syntax/form `(app/derive-each #{?fact ... ?others} ... ?premises)))"#,
    ),
    (
        "app/derive-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect ?effects :when #{... ?premises}}))
  :name :app/derive-each
  (?f :syntax/form `(app/derive-each #{... ?facts} ... ?premises))
  (?f :app.each/derive* (distinct ?effects)))"#,
    ),
    (
        "app/derive",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(derive ?fact)} :when #{... ?premises}}))
  :name :app/derive
  (?f :syntax/form `(app/derive ?fact ... ?premises)))"#,
    ),
];

fn text_of(claims: &[&str], rules: &[&[(&str, &str)]]) -> String {
    let mut text = claims.join("\n");
    for (_, rule) in rules.iter().flat_map(|rules| rules.iter()) {
        text.push('\n');
        text.push_str(rule);
    }
    text
}

/// The whole port as its author writes it, the same text by either way.
fn port() -> String {
    text_of(&[PORT_CLAIMS], &[&PORT_DO, &PORT_OVER])
}

/// The port as far as the engine's patterns say it.
fn patterns_port() -> String {
    text_of(&[PORT_CLAIMS, OVER_CLAIMS], &[&PORT_DO, &PATTERNS_OVER])
}

/// The forms of the fixture's own tests (`tests/core_form.rs`), and
/// more of each kind.
const FORMS: [(&str, &str); 10] = [
    (
        "assert-each with keyword pairs",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} :name :add :doc "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity/from ?i))"#,
    ),
    (
        "assert-each",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
  (_ :item/add! {:name ?n})
  ({:name ?n} entity/from ?i))"#,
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
];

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

/// How two results are compared, as `tests/syntax_rules_engine.rs`
/// compares them: printed and read again, every named part that is the
/// empty set left out, and named by the reference of its value.
fn normal(form: &Syntax) -> Result<String> {
    let mut read = tree(&form.to_string())?;
    if let Some(operand) = read.operand_mut() {
        operand
            .terms
            .retain(|_, term| *term != dialog_notation::syntax_rules::empty_set());
    }
    Ok(read.entity()?.to_string())
}

/// The core forms today's expander makes of `form`, compared as
/// [`normal`] says.
fn todays(rules: &phase::Rules, form: &Syntax) -> Result<BTreeSet<String>> {
    let cores = rules
        .expand_all(form)
        .map_err(|(_, error)| anyhow::anyhow!("{error}"))?;
    cores.iter().map(|core| normal(&core.form())).collect()
}

/// What the rules `text` writes, lowered in `way`, make of each of
/// `forms`.
async fn expanded(text: &str, way: Way, forms: &[&str]) -> Result<Vec<Result<Expanded, Error>>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(text, way)?;
    let forms: Vec<Syntax> = forms.iter().map(|form| tree(form)).collect::<Result<_>>()?;
    Ok(rules.expand(&forms, &operator).await?)
}

/// The text of each form the rule `rule`, lowered in `way`, makes of
/// `form`, in order; or why the form is refused.
async fn made(rule: &str, way: Way, form: &str) -> Result<Result<Vec<String>, Error>> {
    let mut expanded = expanded(rule, way, &[form]).await?;
    Ok(expanded.remove(0).map(|expanded| {
        expanded
            .forms
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    }))
}

/// One line for a refusal.
fn brief(error: &impl std::fmt::Display) -> String {
    let text = error.to_string().replace('\n', " ");
    match text.char_indices().nth(240) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text,
    }
}

/// Each rule of the port, lowered by each way: which the way says, and
/// which it refuses and why. The whole port is the same text for both.
#[dialog_common::test]
fn each_rule_of_the_port_by_each_way() -> Result<()> {
    let lowers = |way: Way, rules: &[(&str, &str)], set: &str| -> Result<Vec<bool>> {
        let mut said = Vec::new();
        for (name, rule) in rules {
            match lower_by(&tree(rule)?, way) {
                Ok(lowered) => {
                    println!(
                        "SLICE port way={} set={set} rule={name} lowers rules={} premises={}",
                        way.word(),
                        lowered.rules.len(),
                        lowered
                            .rules
                            .iter()
                            .map(|rule| rule
                                .operand()
                                .map_or(0, |operand| operand.items.len().saturating_sub(1))
                                .to_string())
                            .collect::<Vec<_>>()
                            .join("+"),
                    );
                    println!("{}", lowered.text());
                    said.push(true);
                }
                Err(error) => {
                    println!(
                        "SLICE port way={} set={set} rule={name} REFUSED {}",
                        way.word(),
                        brief(&error)
                    );
                    said.push(false);
                }
            }
        }
        Ok(said)
    };
    // By the formula, every rule of the port lowers.
    assert!(
        lowers(Way::Formula, &PORT_DO, "do")?
            .iter()
            .all(|said| *said)
    );
    assert!(
        lowers(Way::Formula, &PORT_OVER, "over")?
            .iter()
            .all(|said| *said)
    );
    // By the engine's patterns, the rules of `app/do` lower, and none of
    // the forms over it as the fixture writes them.
    assert!(
        lowers(Way::Patterns, &PORT_DO, "do")?
            .iter()
            .all(|said| *said)
    );
    assert_eq!(
        lowers(Way::Patterns, &PORT_OVER, "over")?,
        [false, false, false, false]
    );
    // Rewritten for the patterns, they lower by both.
    assert!(
        lowers(Way::Patterns, &PATTERNS_OVER, "over-for-patterns")?
            .iter()
            .all(|said| *said)
    );
    // Each text is checked and compiled whole.
    for (way, text, what) in [
        (Way::Formula, port(), "port"),
        (Way::Patterns, patterns_port(), "port-for-patterns"),
        (Way::Formula, patterns_port(), "port-for-patterns"),
    ] {
        let rules = Rules::read_by(&text, way)?;
        println!(
            "SLICE port way={} text={what} compiles authored={} lowered={}",
            way.word(),
            rules.lowered().len(),
            rules
                .lowered()
                .iter()
                .map(|rule| rule.rules.len())
                .sum::<usize>()
        );
    }
    let refused = Rules::read_by(&port(), Way::Patterns)
        .err()
        .context("the port as the fixture writes it is refused by the patterns")?;
    println!(
        "SLICE port way=patterns text=port REFUSED {}",
        brief(&refused)
    );
    Ok(())
}

/// By the formula, the port makes of each form what today's expander
/// makes of it with the fixture's rules: the same core forms.
#[dialog_common::test]
async fn the_port_by_the_formula_gives_what_todays_expander_gives() -> Result<()> {
    let todays_rules = expander()?;
    let forms: Vec<&str> = FORMS.iter().map(|(_, form)| *form).collect();
    let expanded = expanded(&port(), Way::Formula, &forms).await?;
    for ((what, form), expanded) in FORMS.iter().zip(expanded) {
        let expected = todays(&todays_rules, &tree(form)?)?;
        let expanded = expanded.map_err(|error| anyhow::anyhow!("{what}: {error}"))?;
        let made: BTreeSet<String> = expanded.forms.iter().map(normal).collect::<Result<_>>()?;
        println!(
            "SLICE port way=formula form=\"{what}\" forms={} through={:?} same_as_today={}",
            expanded.forms.len(),
            expanded.through,
            made == expected
        );
        assert_eq!(
            made,
            expected,
            "{what}: {:?}",
            expanded
                .forms
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

/// By the engine's patterns, the port as far as they say it: the same
/// as today's for every form but the one that writes keyword pairs
/// after its effects, which it takes for premises.
#[dialog_common::test]
async fn the_port_by_the_patterns_as_far_as_it_goes() -> Result<()> {
    let todays_rules = expander()?;
    let forms: Vec<&str> = FORMS.iter().map(|(_, form)| *form).collect();
    let expanded = expanded(&patterns_port(), Way::Patterns, &forms).await?;
    let mut same = Vec::new();
    for ((what, form), expanded) in FORMS.iter().zip(expanded) {
        let expected = todays(&todays_rules, &tree(form)?)?;
        let outcome = match &expanded {
            Ok(expanded) => {
                let made: BTreeSet<String> =
                    expanded.forms.iter().map(normal).collect::<Result<_>>()?;
                format!(
                    "forms={} through={:?} same_as_today={}",
                    expanded.forms.len(),
                    expanded.through,
                    made == expected
                )
            }
            Err(error) => format!("REFUSED {}", brief(error)),
        };
        println!("SLICE port way=patterns form=\"{what}\" {outcome}");
        same.push(outcome.ends_with("same_as_today=true"));
    }
    assert_eq!(
        same,
        [false, true, true, true, true, true, true, true, true, true],
        "every form but the first"
    );
    Ok(())
}

/// What the lowering to the engine's patterns refuses, each with a form
/// and what the rule should make of it. By the formula each lowers,
/// compiles and gives it.
const REFUSED_BY_PATTERNS: [(&str, &str, &str, &[&str]); 13] = [
    (
        "a part after `... rest`, and a template for each part",
        r#"(deduce (?f :syntax/expansion `(out [... (assert ?fact)] [... ?key] [... ?value] [... ?premise])) :name :r
  (?f :syntax/form `(app/a #{... ?fact} ... {?key ?value} ... ?premise)))"#,
        "(app/a #{1 2} :name :n (p) (q))",
        &["(out [(assert 1) (assert 2)] [:name] [:n] [(p) (q)])"],
    ),
    (
        "`... pattern`, a pattern for each remaining part",
        r#"(deduce (?f :syntax/expansion `(out [... ?a])) :name :r
  (?f :syntax/form `(app/i ... (item ?a))))"#,
        "(app/i (item 1) (item 2))",
        &["(out [1 2])"],
    ),
    (
        "a set's rest read elsewhere",
        r#"(deduce (?f :syntax/expansion `(out ?fact [... ?effect])) :name :r
  (?f :syntax/form `(app/c #{(assert ?fact) ... ?effect})))"#,
        "(app/c #{(assert 1) (retract 2)})",
        &["(out 1 [(retract 2)])"],
    ),
    (
        "several named members of one set",
        r#"(deduce (?f :syntax/expansion `(out ?a ?b)) :name :r
  (?f :syntax/form `(app/d #{(assert ?a) (retract ?b) ... ?others})))"#,
        "(app/d #{(retract 2) (assert 1) (keep 3)})",
        &["(out 1 2)"],
    ),
    (
        "a set of several members with a variable among them and no `...`",
        r#"(deduce (?f :syntax/claim* `(claim (?a ?b))) :name :r
  (?f :syntax/form `(app/o #{?a ?b})))"#,
        "(app/o #{1 2})",
        &["(claim (1 2))", "(claim (2 1))"],
    ),
    (
        "a variable map key",
        r#"(deduce (?f :syntax/expansion `(out ?k ?v)) :name :r
  (?f :syntax/form `(app/j [{?k ?v}])))"#,
        "(app/j [{:a 1}])",
        &["(out a 1)"],
    ),
    (
        "an all-rest key nested inside the form",
        r#"(deduce (?f :syntax/expansion `(out [... ?w])) :name :r
  (?f :syntax/form `(app/k (inner {:when #{... ?w} ... _}))))"#,
        "(app/k (inner {:other 1}))",
        &["(out [])"],
    ),
    (
        "more than 3 optional keys",
        r#"(deduce (?f :syntax/expansion `(out [... ?a] [... ?b] [... ?c] [... ?d])) :name :r
  (?f :syntax/form `(app/l {:a #{... ?a} :b #{... ?b} :c #{... ?c} :d #{... ?d}})))"#,
        "(app/l {:a #{1}})",
        &["(out [1] [] [] [])"],
    ),
    (
        "a quote inside a pattern",
        r#"(deduce (?f :syntax/expansion `(out ?x)) :name :r
  (?f :syntax/form `(app/m '?x)))"#,
        "(app/m '(a b))",
        &["(out (a b))"],
    ),
    (
        "`unless` of a form pattern, the form it lets through",
        r#"(deduce (?f :syntax/expansion `(out ?x)) :name :r
  (?f :syntax/form `(app/n ?x ... ?rest))
  (unless (?f :syntax/form `(app/n ?y :skip))))"#,
        "(app/n 1 2)",
        &["(out 1)"],
    ),
    (
        "`unless` of a form pattern, the form it stops",
        r#"(deduce (?f :syntax/expansion `(out ?x)) :name :r
  (?f :syntax/form `(app/n ?x ... ?rest))
  (unless (?f :syntax/form `(app/n ?y :skip))))"#,
        "(app/n 1 :skip)",
        &[],
    ),
    (
        "one variable taking the parts not named in two places of different kinds",
        r#"(deduce (?f :syntax/expansion `(out [... ?r])) :name :r
  (?f :syntax/form `(app/t [... ?r] #{... ?r})))"#,
        "(app/t [1 2] #{1 2})",
        &["(out [1 2])"],
    ),
    (
        "a key left out whose members a premise reads",
        r#"(deduce (?f :syntax/expansion `(out ?premises)) :name :r
  (?f :syntax/form `(app/s {:when #{... ?premises} ... ?keys}))
  (?premises = ?premises))"#,
        "(app/s {:name :n})",
        &["(out [])"],
    ),
];

/// Each entry of the refusal list, by each way: refused by the engine's
/// patterns, and by the formula lowered, compiled and run on a form.
#[dialog_common::test]
async fn what_the_patterns_refuse_the_formula_says() -> Result<()> {
    for (what, rule, form, expected) in REFUSED_BY_PATTERNS {
        let by_patterns = match lower_by(&tree(rule)?, Way::Patterns) {
            Ok(lowered) => bail!("{what} lowers by the patterns to {}", lowered.text()),
            Err(error) => brief(&error),
        };
        println!("SLICE refusal way=patterns \"{what}\" REFUSED {by_patterns}");
        let lowered = lower_by(&tree(rule)?, Way::Formula)
            .map_err(|error| anyhow::anyhow!("{what} by the formula: {error}"))?;
        let outcome = made(rule, Way::Formula, form).await?;
        let gave = match &outcome {
            Ok(forms) => forms.clone(),
            Err(Error::Unknown(_)) => Vec::new(),
            Err(error) => bail!("{what}: {form} is refused: {error}"),
        };
        println!(
            "SLICE refusal way=formula \"{what}\" lowers rules={} and {form} gives {gave:?}",
            lowered.rules.len()
        );
        assert_eq!(gave, expected, "{what}: {}", lowered.text());
    }
    Ok(())
}

/// A variable only a template names is a new one at each use of the
/// rule: refused by the patterns, and by the formula renamed by what
/// the template is filled with, so two forms' are two variables.
#[dialog_common::test]
async fn a_variable_only_a_template_names_is_new_for_each_form() -> Result<()> {
    let rule = r#"(deduce (?f :syntax/expansion `(out (?new :item/name ?x))) :name :r
  (?f :syntax/form `(app/f ?x)))"#;
    let refused = lower_by(&tree(rule)?, Way::Patterns)
        .err()
        .context("refused by the patterns")?;
    println!(
        "SLICE refusal way=patterns \"a variable only a template names\" REFUSED {}",
        brief(&refused)
    );
    let mut names = Vec::new();
    for form in ["(app/f 1)", "(app/f 2)", "(app/f 1)"] {
        let forms = made(rule, Way::Formula, form)
            .await?
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let [one] = forms.as_slice() else {
            bail!("{forms:?}");
        };
        assert!(one.starts_with("(out (?new["), "{one}");
        names.push(one.clone());
    }
    println!("SLICE refusal way=formula \"a variable only a template names\" gives {names:?}");
    assert_ne!(names[0], names[1], "two forms, two variables");
    assert_eq!(names[0], names[2], "the same form, the same variable");
    Ok(())
}

/// What both ways still refuse: neither is about how a pattern is
/// matched.
#[dialog_common::test]
fn what_both_ways_refuse() -> Result<()> {
    let refused = [
        (
            "today's relation of a rewrite",
            r#"(deduce (?f :syntax/expansion* `(app/do {:effect #{(assert ?x)}}))
  (?f :syntax/form `(app/one ?x)))"#,
            "`:syntax/expansion*`",
        ),
        (
            "a pattern that applies no word",
            r#"(deduce (?f :app.any/form true)
  (?f :syntax/form `(?word ?x)))"#,
            "a pattern that does not apply a word",
        ),
        (
            "a refusal concluded as today's rules conclude one",
            r#"(deduce (refusal "no")
  (?f :syntax/form `(app/one ?x)))"#,
            "a conclusion that is no fact of a form",
        ),
        (
            "a premise that reads what the rules about syntax conclude",
            r#"(deduce (?f :syntax/warning* "expanded")
  (?f :syntax/form `(app/one ?x))
  (?f :syntax/expansion ?any))"#,
            "a premise that reads what the rules about syntax conclude",
        ),
        (
            "`unless` of a form pattern that shares a variable with the rule",
            r#"(deduce (?f :syntax/expansion `(out ?x))
  (?f :syntax/form `(app/n ?x ... ?rest))
  (unless (?f :syntax/form `(app/n ?x :skip))))"#,
            "a form read under `unless`",
        ),
        (
            "a test of today's expander beside the pattern",
            r#"(deduce (?f :syntax/expansion `(out ?fact))
  (?f :syntax/form `(app/derive ?fact))
  (fact ?fact))"#,
            "",
        ),
    ];
    for (what, rule, names) in refused {
        for way in Way::ALL {
            // The last is lowered, and refused when the lowered rule is
            // checked: `(fact ?fact)` is no premise of an ordinary rule.
            let error = match lower_by(&tree(rule)?, way) {
                Err(error) => error.to_string(),
                Ok(_) => match Rules::read_by(rule, way) {
                    Err(error) => error.to_string(),
                    Ok(_) => bail!("{what} is accepted by {}", way.word()),
                },
            };
            println!(
                "SLICE refusal way={} \"{what}\" REFUSED {}",
                way.word(),
                brief(&error)
            );
            assert!(error.contains(names), "{what}: {error}");
        }
    }
    Ok(())
}

/// A template that cannot be filled: the patterns refuse the rule when
/// it is lowered; by the formula the rule is accepted and each form it
/// takes is refused when it is expanded, saying why.
#[dialog_common::test]
async fn a_template_that_cannot_be_filled() -> Result<()> {
    let rule = r#"(deduce (?f :syntax/expansion `(out ... ?x)) :name :r
  (?f :syntax/form `(app/p ?x)))"#;
    let by_patterns = lower_by(&tree(rule)?, Way::Patterns)
        .err()
        .context("refused by the patterns")?;
    println!(
        "SLICE error way=patterns when=lowering {}",
        brief(&by_patterns)
    );
    assert!(lower_by(&tree(rule)?, Way::Formula).is_ok());
    assert!(Rules::read_by(rule, Way::Formula).is_ok());
    let mut expanded = expanded(rule, Way::Formula, &["(app/p 1)", "(app/other 2)"]).await?;
    let (refused, other) = (expanded.remove(0), expanded.remove(0));
    let Err(Error::Refused(why)) = &refused else {
        bail!("{refused:?}");
    };
    println!("SLICE error way=formula when=expanding {}", brief(why));
    assert!(why.contains("repeats nothing"), "{why}");
    // The other form of the same text stands: one form's failure fails
    // no query.
    assert_eq!(other?.forms, [tree("(app/other 2)")?]);
    Ok(())
}

/// A pattern that is no pattern the matcher reads, here a set that
/// writes `...` twice with nothing between: by the formula nothing
/// looks at the pattern until a form is matched.
#[dialog_common::test]
async fn a_pattern_with_more_ways_than_are_kept() -> Result<()> {
    // Five patterns over twelve members: 12*11*10*9*8 ways.
    let rule = r#"(deduce (?f :syntax/claim* `(claim (?a ?b ?c ?d ?e))) :name :r
  (?f :syntax/form `(app/w #{?a ?b ?c ?d ?e ... ?others})))"#;
    assert!(Rules::read_by(rule, Way::Formula).is_ok());
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(rule, Way::Formula)?;
    let failed = rules
        .expand(
            &[
                tree("(app/w #{1 2 3 4 5 6 7 8 9 10 11 12})")?,
                tree("(app/w #{1 2 3 4 5})")?,
            ],
            &operator,
        )
        .await
        .err()
        .context("the query fails")?;
    println!("SLICE error way=formula when=expanding {}", brief(&failed));
    assert!(
        failed.to_string().contains("more than 1024 ways"),
        "{failed}"
    );
    Ok(())
}

/// A rule lowered by the formula, asked where the environment holds no
/// matcher: the query fails saying which formula is not supplied. It is
/// not a rule set aside, and not a query that answers nothing.
#[dialog_common::test]
async fn a_rule_asked_where_no_matcher_is_held_fails_the_query() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(&port(), Way::Formula)?;
    let form = tree(FORMS[1].1)?;
    let (memory, _) = rules.stored(rules.held(&[&form])?)?;
    let failed = rules
        .asked_as_held(&memory, &operator)
        .await
        .err()
        .context("the query fails")?;
    println!("SLICE unsupplied {}", brief(&failed));
    assert!(
        failed
            .to_string()
            .contains("is declared and no implementation of it is held where the query runs"),
        "{failed}"
    );
    // Supplied, the same rules answer.
    assert_eq!(rules.asked(&memory, &operator).await?.len(), 1);
    Ok(())
}

/// A rule lowered by the formula is an ordinary rule as stored: it is
/// written as JSON and read back the same rule, with the same identity;
/// its pattern is there as text; and two rules that differ in their
/// pattern alone are two rules.
#[dialog_common::test]
fn a_rule_by_the_formula_is_stored_read_and_named() -> Result<()> {
    let compiled = |rule: &str| -> Result<Vec<dialog_query::DeductiveRule>> {
        let lowered = lower_by(&tree(rule)?, Way::Formula)?;
        let mut analyzer = Analyzer::new()?;
        let claims = format!("{}\n{PORT_CLAIMS}", dialog_notation::syntax_rules::CLAIMS);
        anyhow::ensure!(check(&mut analyzer, &claims).refusals().next().is_none());
        let checked = check(&mut analyzer, &lowered.text());
        if let Some(refusal) = checked.refusals().next() {
            bail!("{}", refusal.message);
        }
        Ok(checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some((**rule).clone()),
                _ => None,
            })
            .collect())
    };
    let rules = compiled(PORT_DO[0].1)?;
    let [rule] = rules.as_slice() else {
        bail!("{} rules", rules.len());
    };
    let stored = serde_json::to_string(rule)?;
    println!("SLICE stored bytes={} {stored}", stored.len());
    assert!(stored.contains(r#""assert":"syntax/match""#), "{stored}");
    assert!(
        stored.contains("(app/do {:effect #{(assert ?fact) ...} ... _})"),
        "the pattern is there as text, what nothing reads left out: {stored}"
    );
    let back: dialog_query::DeductiveRule = serde_json::from_str(&stored)?;
    // Two readings of one rule differ in the names the analysis made
    // up, so they are compared as stored.
    assert_eq!(
        serde_json::to_string(&back)?,
        stored,
        "read back the same rule"
    );
    assert_eq!(back.this(), rule.this(), "with the same identity");
    assert_eq!(compiled(PORT_DO[0].1)?[0].this(), rule.this());
    // The rule of `retract` differs in its pattern's word alone.
    let other = compiled(&PORT_DO[1].1.replace("retract*", "assert*"))?;
    assert_ne!(other[0].this(), rule.this());
    Ok(())
}
