//! Experiments for the second review of
//! `design/macros/stored-definitions-design.md` (at `e362962f`) under the
//! lens of the engine and identity
//! (`design/macros/stored-definitions/review2-identity.md`).
//!
//! The design now stores a rule about syntax as the ordinary rules the
//! notation compiles it to on the engine alone. These tests ask what
//! that compile gives: whether two spellings of one rule are the same
//! rules, what two rules that mean the same do when both are in force,
//! whether two authored rules can share a compiled rule, and in what
//! order the value of a form keeps a set.
//!
//! Every test prints lines that start `REVIEW2`; the review cites them.
//!
//! Run: `cargo test -p dialog-notation --test stored_definitions_review2_identity -- --nocapture --test-threads=1`.
//!
//! Native only: it reads what a compile gives, which does not differ in
//! the browser. The driver's own tests cover both targets.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;

use anyhow::{Result, anyhow};
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

/// The ordinary rules a source text's rules about syntax compile to on
/// the engine alone: each rule's entity, with the length of its body.
fn entities(text: &str) -> Result<BTreeMap<String, usize>> {
    let rules = Rules::read_by(text, Eval::Engine).map_err(|error| anyhow!("{error}"))?;
    Ok(rules
        .compiled()
        .map(|rule| (rule.this().to_string(), rule.encode().len()))
        .collect())
}

/// A rule about syntax under the name `app/r`. The name is the same in
/// every spelling compared, since as built a compiled rule holds its
/// name in what it concludes.
fn rule(template: &str, pattern: &str) -> String {
    format!("(deduce (?f :syntax/expansion `{template}) :name :app/r (?f :syntax/form `{pattern}))")
}

/// The first characters of each entity, for a line of output.
fn short(entities: &BTreeMap<String, usize>) -> Vec<String> {
    entities
        .keys()
        .map(|entity| entity.chars().take(13).collect())
        .collect()
}

/// Whether two spellings of one rule compile to the same rules. The
/// design says of its four example rules that each "written with other
/// variable names, and with its premises, members and entries in another
/// order, compiles to the same entities". This asks it of shapes those
/// four do not have.
#[test]
fn two_spellings_of_one_rule_as_compiled() -> Result<()> {
    let pairs = [
        (
            "names",
            rule("(app/both ?a ?b)", "(app/x ?a ?b)"),
            rule("(app/both ?x ?y)", "(app/x ?x ?y)"),
        ),
        (
            "named parts in another order",
            rule("(app/done ?w ?e)", "(app/x {:when ?w :effect ?e})"),
            rule("(app/done ?w ?e)", "(app/x {:effect ?e :when ?w})"),
        ),
        (
            "a once-named variable and a blank",
            rule("(app/one ?a)", "(app/x ?a ?unused)"),
            rule("(app/one ?a)", "(app/x ?a _)"),
        ),
        (
            "two unlike members of a set in another order",
            rule("(app/both ?a ?b)", "(app/x #{(first ?a) (second ?b)})"),
            rule("(app/both ?a ?b)", "(app/x #{(second ?b) (first ?a)})"),
        ),
        (
            "two alike members, the template's use of them exchanged",
            rule("(app/both ?a ?b)", "(app/x #{(item ?a) (item ?b)})"),
            rule("(app/both ?b ?a)", "(app/x #{(item ?a) (item ?b)})"),
        ),
        (
            "two alike members that nothing tells apart",
            rule("(app/both #{?a ?b})", "(app/x #{(item ?a) (item ?b)})"),
            rule("(app/both #{?y ?x})", "(app/x #{(item ?x) (item ?y)})"),
        ),
        (
            "three members and a rest in another order",
            rule(
                "(app/all ?a ?b ?c)",
                "(app/x #{(first ?a) (second ?b) (third ?c) ... ?more})",
            ),
            rule(
                "(app/all ?a ?b ?c)",
                "(app/x #{(third ?c) ... ?more (first ?a) (second ?b)})",
            ),
        ),
        (
            "a set in the template in another order",
            rule("(app/both #{(p ?a) (q ?b)})", "(app/x ?a ?b)"),
            rule("(app/both #{(q ?b) (p ?a)})", "(app/x ?a ?b)"),
        ),
        (
            "entries under variable keys in another order",
            rule("(app/both ?x ?y)", "(app/x {?k (a ?x) ?j (b ?y)})"),
            rule("(app/both ?x ?y)", "(app/x {?j (b ?y) ?k (a ?x)})"),
        ),
    ];
    for (label, one, other) in pairs {
        match (entities(&one), entities(&other)) {
            (Ok(one), Ok(other)) => println!(
                "REVIEW2 spelled {label}: the same rules: {}; {:?} and {:?}",
                one.keys().eq(other.keys()),
                short(&one),
                short(&other)
            ),
            (one, other) => println!(
                "REVIEW2 spelled {label}: not compiled: {:?}; {:?}",
                one.err().map(|error| error.to_string()),
                other.err().map(|error| error.to_string())
            ),
        }
    }
    Ok(())
}

/// What a compile gives for forms when the rules of `text` are in force.
async fn gives(text: &str, eval: Eval, forms: &[&str]) -> Result<Vec<String>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = match Rules::read_by(text, eval) {
        Ok(rules) => rules,
        Err(error) => return Ok(vec![format!("the rules are refused: {error}")]),
    };
    let mut answers = Vec::new();
    for form in forms {
        let read = read(form)?;
        let syntax = Syntax::try_from(read.first().ok_or_else(|| anyhow!("a form"))?)?;
        answers.push(match rules.expand(&[syntax], &operator).await {
            Ok(mut expanded) => match expanded.remove(0) {
                Ok(expanded) => format!(
                    "{:?}",
                    expanded
                        .forms
                        .iter()
                        .map(|form| form.to_string())
                        .collect::<Vec<_>>()
                ),
                Err(error) => format!("refused: {error}"),
            },
            Err(error) => format!("failed: {error}"),
        });
    }
    Ok(answers)
}

/// Two rules that mean the same and are two entities, both in force, as
/// they are once two replicas that spelled one rule two ways have
/// synced. The design calls this "a duplicate, not a divergence": "Both
/// are in force and give equal expansions, which are one." Asked here
/// for a plain template and for one with a variable of its own.
#[tokio::test]
async fn two_rules_that_mean_the_same_both_in_force() -> Result<()> {
    let spelled = |name: &str, template: &str, pattern: &str| {
        format!(
            "(deduce (?f :syntax/expansion `{template}) :name :{name} (?f :syntax/form `{pattern}))"
        )
    };
    let form = "(app/x #{(first 1) (second 2)})";
    for (label, template) in [
        ("plain", "(app/both ?a ?b)"),
        ("own variable", "(concept (?t ?a ?b) (?t :memo/text ?b))"),
    ] {
        let one = spelled("app/r", template, "(app/x #{(first ?a) (second ?b)})");
        let other = spelled("app/r", template, "(app/x #{(second ?b) (first ?a)})");
        let renamed = spelled("app/s", template, "(app/x #{(second ?b) (first ?a)})");
        for eval in [Eval::Engine, Eval::Inverted] {
            println!(
                "REVIEW2 both {label} {eval:?}: one alone {:?}",
                gives(&one, eval, &[form]).await?
            );
            println!(
                "REVIEW2 both {label} {eval:?}: two spellings under one name {:?}",
                gives(&format!("{one}\n{other}"), eval, &[form]).await?
            );
            println!(
                "REVIEW2 both {label} {eval:?}: two spellings under two names {:?}",
                gives(&format!("{one}\n{renamed}"), eval, &[form]).await?
            );
        }
    }
    Ok(())
}

/// The same for a set that the template writes: the two spellings are
/// two rules (see `two_spellings_of_one_rule_as_compiled`), and each
/// builds the set's value itself.
#[tokio::test]
async fn two_spellings_of_a_set_in_a_template_both_in_force() -> Result<()> {
    let one = "(deduce (?f :syntax/expansion `(app/both #{(p ?a) (q ?b)})) :name :app/r \
               (?f :syntax/form `(app/x ?a ?b)))";
    let other = "(deduce (?f :syntax/expansion `(app/both #{(q ?b) (p ?a)})) :name :app/s \
                 (?f :syntax/form `(app/x ?a ?b)))";
    for form in ["(app/x 1 2)", "(app/x 2 1)"] {
        for eval in [Eval::Engine, Eval::Inverted] {
            println!(
                "REVIEW2 template set {form} {eval:?}: one {:?}; the other {:?}; both {:?}",
                gives(one, eval, &[form]).await?,
                gives(other, eval, &[form]).await?,
                gives(&format!("{one}\n{other}"), eval, &[form]).await?
            );
        }
    }
    Ok(())
}

/// Whether two authored rules can compile to a rule they share. One
/// authored rule compiles to several where a set may be empty. If one
/// of those is also what another authored rule compiles to, then
/// retracting either authored rule by its compiled rules takes a rule
/// from the other.
#[test]
fn two_authored_rules_and_the_rules_they_share() -> Result<()> {
    let cases = [
        (
            "the empty set, and a set of any members",
            rule("(app/seen true)", "(app/x #{})"),
            rule("(app/seen true)", "(app/x #{... _})"),
        ),
        (
            "a set of any members, and the same with a name for them",
            rule("(app/seen true)", "(app/x #{... _})"),
            rule("(app/seen true)", "(app/x #{... ?members})"),
        ),
        (
            "any members written back, and the empty set giving the empty set",
            rule("(app/seen #{... ?m})", "(app/x #{... ?m})"),
            rule("(app/seen #{})", "(app/x #{})"),
        ),
    ];
    for (label, one, other) in cases {
        match (entities(&one), entities(&other)) {
            (Ok(one), Ok(other)) => {
                let shared = one
                    .keys()
                    .filter(|entity| other.contains_key(*entity))
                    .count();
                println!(
                    "REVIEW2 shared {label}: {} and {} rules, {shared} shared; {:?} and {:?}",
                    one.len(),
                    other.len(),
                    short(&one),
                    short(&other)
                );
            }
            (one, other) => println!(
                "REVIEW2 shared {label}: not compiled: {:?}; {:?}",
                one.err().map(|error| error.to_string()),
                other.err().map(|error| error.to_string())
            ),
        }
    }
    Ok(())
}

/// Whether what a rule compiles to depends on what else the source text
/// holds: a claim for a relation its template names.
#[test]
fn a_compile_beside_a_claim_for_a_name_in_its_template() -> Result<()> {
    let overdue = "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue \
                   (?f :syntax/form `(app/overdue ?t)))";
    let alone = entities(overdue)?;
    for claim in [
        "(claim (:todo/overdue boolean) :xyz.todo/overdue)",
        "(claim (:todo/overdue* text) :xyz.todo/late)",
    ] {
        match entities(&format!("{claim}\n{overdue}")) {
            Ok(beside) => println!(
                "REVIEW2 claim {claim}: the same rules as alone: {}",
                alone.keys().eq(beside.keys())
            ),
            Err(error) => println!("REVIEW2 claim {claim}: not compiled: {error}"),
        }
    }
    Ok(())
}

/// The order in which the value of a form keeps the members of a set:
/// what a rule that read them by position would see. A form is turned
/// into its value and read back.
#[test]
fn the_order_a_value_keeps_a_set_in() -> Result<()> {
    for text in [
        "#{1 2}",
        "#{2 1}",
        "#{(item 1) (other 2)}",
        "#{(item 2) (other 1)}",
        "#{(other 1) (item 2)}",
        "#{(b 1) (a 2)}",
        "#{(a 20) (a 3)}",
        "#{(a \"b\") (a 3)}",
        "#{[9] 5 :k (a 1) \"s\"}",
        "#{(a 1 2) (b 1)}",
    ] {
        let read = read(text)?;
        let syntax = Syntax::try_from(read.first().ok_or_else(|| anyhow!("a form"))?)?;
        let value = syntax.value().map_err(|error| anyhow!("{error}"))?;
        let back = Syntax::try_from(&value).map_err(|error| anyhow!("{error}"))?;
        println!("REVIEW2 order {text} is kept as {back}");
    }
    Ok(())
}

/// Which of the engine's formulas a set pattern compiles to today, by
/// what its members are. The maintainer has not taken
/// `collection/apart`; this says which patterns that leaves with no
/// compiled form.
#[test]
fn what_a_set_pattern_compiles_with() -> Result<()> {
    for pattern in [
        "#{... ?all}",
        "#{?m}",
        "#{?first ... ?rest}",
        "#{?a ?b}",
        "#{(item ?a)}",
        "#{(item ?a) ... ?rest}",
        "#{(item ?a) (other ?b)}",
    ] {
        let text = rule("(app/seen true)", &format!("(app/x {pattern})"));
        match Rules::read_by(&text, Eval::Engine) {
            Ok(rules) => {
                let written: String = rules
                    .lowered()
                    .iter()
                    .flat_map(|lowered| lowered.rules.iter().map(|rule| rule.to_string()))
                    .collect();
                println!(
                    "REVIEW2 formula {pattern}: {} rule(s); collection/member: {}; \
                     collection/apart: {}",
                    rules.compiled().count(),
                    written.contains("collection/member"),
                    written.contains("collection/apart")
                );
            }
            Err(error) => println!("REVIEW2 formula {pattern}: not compiled: {error}"),
        }
    }
    Ok(())
}
