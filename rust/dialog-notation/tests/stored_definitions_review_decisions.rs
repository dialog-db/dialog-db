//! Experiments for the review of
//! `design/macros/stored-definitions-design.md` against the maintainer's
//! recorded decisions
//! (`design/macros/stored-definitions/review-decisions.md`).
//!
//! Each test runs the driver that exists on this branch and prints
//! lines that start with `REVIEW`. What each shows is said in its
//! documentation and in the review:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test stored_definitions_review_decisions -- --nocapture
//! ```

#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context, Result, bail};
use dialog_notation::syntax_rules::Rules;
use dialog_notation::{Analyzer, Declaration, Step, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// A rule about syntax whose template writes two relations by their
/// short names. Its text names no claim.
const LATE: &str = r#"(deduce (?f :syntax/expansion `(deduce (?t :todo/late ?v) (?t :todo/overdue ?v))) :name :app/late
  (?f :syntax/form `(app/late ?t ?v)))"#;

/// The entities of the rules a text compiles to, with the driver that
/// evaluates rules about syntax.
async fn deduced(text: &str) -> Result<Vec<String>> {
    let (operator, _profile) = test_session_with_peer().await;
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::syntax_rules::check(&mut analyzer, text, &operator).await?;
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

/// One rule about syntax, the same text on both sides, used where two
/// different claims of the short name its template writes are in force.
///
/// The design stores the template's `:todo/overdue` as the keyword the
/// author wrote (part 2.3, "constant"; the measured body of rule (a)
/// holds `{"entity:": "todo/overdue:"}`), and its test builds each body
/// from the rule's text alone. So the stored rule is the same bytes on
/// both sides here. What a use of it compiles to is not: the short name
/// is resolved where the rule is used, by the claims in force there.
#[tokio::test]
async fn a_template_resolves_its_names_where_it_is_used() -> Result<()> {
    let with = |overdue: &str| {
        format!(
            "(claim (:todo/late boolean) :xyz.todo/late)\n(claim (:todo/overdue boolean) \
             {overdue})\n{LATE}\n(app/late ?todo ?flag)"
        )
    };
    let here = deduced(&with(":xyz.todo/overdue")).await?;
    let there = deduced(&with(":abc.todo/overdue")).await?;
    println!(
        "REVIEW template names, claim xyz.todo/overdue in force: the use compiles to {here:?}"
    );
    println!(
        "REVIEW template names, claim abc.todo/overdue in force: the use compiles to {there:?}"
    );
    println!(
        "REVIEW template names: one rule text, one use, two claims in force: the same rule: {}",
        here == there
    );
    assert_eq!(here.len(), 1);
    assert_eq!(there.len(), 1);
    assert_ne!(
        here, there,
        "the use compiles to another rule under another claim of the short name"
    );
    Ok(())
}

/// A template's own variable (one no pattern binds), written `?due` in
/// one spelling of a rule and `?d` in another.
///
/// The design names every variable of a rule `~N` and keeps the written
/// name only in the source map, which nothing but printing may read
/// (part 3, "What must never depend on the map"). The driver that
/// exists names such a variable, at each use, by its written name and
/// a tag. So the form a use expands to holds the written name.
#[tokio::test]
async fn a_templates_own_variable_keeps_its_written_name_in_the_expansion() -> Result<()> {
    let rule = |own: &str| {
        format!(
            r#"(deduce (?f :syntax/expansion `(deduce (?t :todo/late ?{own}) (?t :todo/overdue ?{own}))) :name :app/late
  (?f :syntax/form `(app/late ?t)))"#
        )
    };
    let (operator, _profile) = test_session_with_peer().await;
    let mut made = Vec::new();
    for own in ["due", "d"] {
        let rules = Rules::read(&rule(own))?;
        let forms = [tree("(app/late ?todo)")?];
        let mut expanded = rules.expand(&forms, &operator).await?;
        let expanded = expanded.remove(0)?;
        let text: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
        println!("REVIEW own variable written ?{own}: the use expands to {text:?}");
        made.push(text);
    }
    println!(
        "REVIEW own variable: two spellings of one rule give one expansion, as text: {}",
        made[0] == made[1]
    );
    assert_ne!(made[0], made[1]);
    Ok(())
}

/// Whether the reader takes the names the design prints a body back
/// with, `?~0`, when no map is held (part 2.7, "Printed back from the
/// body alone"; conformance case 26 reads a printed rule again).
#[test]
fn a_rule_printed_from_its_body_alone_is_read_again() -> Result<()> {
    const TEXT: &str = "(claim (:todo/text text) :xyz.todo/text)\n(claim (:todo/loud text) \
                        :xyz.todo.loud/text)\n(deduce (?this :todo/loud ?~0) (?this :todo/text \
                        ?~0))";
    match read(TEXT) {
        Err(error) => println!("REVIEW printed back: the reader refuses `?~0`: {error}"),
        Ok(_) => {
            let mut analyzer = Analyzer::new()?;
            let checked = check(&mut analyzer, TEXT);
            match checked.refusals().next() {
                Some(refused) => println!(
                    "REVIEW printed back: read, and refused at the check: {}",
                    refused.message
                ),
                None => println!(
                    "REVIEW printed back: read and accepted, {} step(s)",
                    checked.steps().len()
                ),
            }
        }
    }
    Ok(())
}

/// What the notation's own claims come to as the attribute descriptor
/// the engine declares, which is what the design stores a claim as
/// (part 2.7, "A claim"; its measurement declares a descriptor built by
/// hand, of text with one value, and reads no `claim`).
///
/// Printed for a scalar, a list of choices, two records that differ in
/// their fields, and two keyed collections that differ in their key:
/// the claim as the notation holds it, and the descriptor.
#[test]
fn what_a_claim_is_as_an_attribute_descriptor() -> Result<()> {
    const CLAIMS: &str = r#"
(claim (:todo/text text) :xyz.todo/text)
(claim (:todo/state [:open :done]) :xyz.todo/state)
(claim (:item/add {:name text}) :xyz.item/add)
(claim (:item/retag {:item entity :from text :to text}) :xyz.item/retag)
(claim (:channel/log {text entity}) :xyz.channel.log)
(claim (:notebook/at* {position entity}) :xyz.notebook.at)
"#;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, CLAIMS);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    for declaration in checked.declarations() {
        let Declaration::Claim(declared) = declaration else {
            continue;
        };
        println!(
            "REVIEW claim {}: the notation holds value {:?}, cardinality {:?}; the descriptor              the engine declares is {:?}",
            declared.claim.form,
            declared.claim.value,
            declared.claim.cardinality,
            declared.descriptor
        );
    }
    Ok(())
}

/// Two claims of one attribute that differ in what the notation checks
/// a value against (a record's fields, a list's choices) come to one
/// descriptor, and so to one stored declaration under the design.
#[test]
fn two_claims_that_differ_in_their_fields_are_one_descriptor() -> Result<()> {
    const PAIRS: [(&str, &str, &str); 2] = [
        (
            "a record's fields",
            "(claim (:item/add {:name text}) :xyz.item/add)",
            "(claim (:item/add {:name text :note text}) :xyz.item/add)",
        ),
        (
            "a list's choices",
            "(claim (:todo/state [:open :done]) :xyz.todo/state)",
            "(claim (:todo/state [:open :closed]) :xyz.todo/state)",
        ),
    ];
    for (what, one, other) in PAIRS {
        let mut descriptors = Vec::new();
        for text in [one, other] {
            let mut analyzer = Analyzer::new()?;
            let checked = check(&mut analyzer, text);
            if let Some(refused) = checked.refusals().next() {
                bail!("refused: {}", refused.message);
            }
            let declared = checked
                .declarations()
                .iter()
                .find_map(|declaration| match declaration {
                    Declaration::Claim(declared) => Some(declared.descriptor.clone()),
                    _ => None,
                })
                .context("the document declares a claim")?;
            descriptors.push(declared);
        }
        let same = descriptors[0] == descriptors[1];
        println!("REVIEW two claims that differ in {what}: one descriptor: {same}");
        assert!(same, "the descriptor does not hold {what}");
    }
    Ok(())
}
