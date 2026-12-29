//! A number written in a read is seen through the type of the claim it is
//! written under, as a stored number is (#1592): over a stored `4.3`,
//! `(?p :a/int 4)` finds it, as `(?p :a/int ?v) (?v = 4)` does, for an
//! `integer` reads `4.3` as `4`. In every form, in either premise order,
//! asked anew and kept live. The two spellings are one rule. A record that
//! holds `4.3` where its claim says `integer` does not fit the claim, so a
//! read of the member finds it by neither spelling.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Step};
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/driven.rs"]
mod driven;
use driven::check;

/// The numbers stored, and what an `integer` reads each as.
const STORED: [(&str, i64); 7] = [
    ("4", 4),
    ("4.0", 4),
    ("4.3", 4),
    ("5", 5),
    ("3.9", 3),
    ("-4", -4),
    ("-3.5", -4),
];

/// The number each question writes out.
const ASKED: [(&str, f64); 4] = [("4", 4.0), ("4.0", 4.0), ("-4", -4.0), ("5", 5.0)];

/// The places in [`STORED`] of the numbers a claim of `word` reads as
/// `asked`.
fn met(word: &str, asked: f64) -> BTreeSet<String> {
    STORED
        .iter()
        .enumerate()
        .filter(|(_, (stored, whole))| match word {
            "natural" => *whole >= 0 && *whole as f64 == asked,
            "integer" => *whole as f64 == asked,
            _ => stored.parse() == Ok(asked),
        })
        .map(|(at, _)| format!("p:{at}"))
        .collect()
}

/// The entities of `rows`, each printed `(p:1 …)`.
fn entities(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.strip_prefix('(')?.split(' ').next())
        .map(ToString::to_string)
        .collect()
}

/// Every form that reads the number written out under a claim of `word`
/// and does not answer the entities [`met`] names.
async fn asked(word: &str, many: &str) -> Result<Vec<String>> {
    let mut document = format!(
        "(concept :x/typed :the nb.x/n :as {word}) (concept :x/all :the nb.x/n :as any)\n\
         (concept :x/member :the nb.x/record :as {{:n {word}}}) (concept :x/record :the nb.x/record :as {{:n any}})\n\
         (concept :x/go :the nb.x/go :as boolean)\n"
    );
    let every: BTreeSet<String> = (0..STORED.len()).map(|at| format!("p:{at}")).collect();
    let mut questions = Vec::new();
    for (at, (spelled, number)) in ASKED.iter().enumerate() {
        // No natural is below zero: a claim of `natural` refuses it.
        if word == "natural" && *number < 0.0 {
            continue;
        }
        let whole = met(word, *number);
        // A record fits its claim only where each member is of its type.
        let member = met("any", *number);
        let unmet: BTreeSet<String> = every.difference(&whole).cloned().collect();
        for (by, (read, tie)) in [
            (format!("(?p :x/typed{many} {spelled})"), String::new()),
            (
                format!("(?p :x/typed{many} ?v)"),
                format!("(?v = {spelled})"),
            ),
            (format!("(?p :x/member {{:n {spelled}}})"), String::new()),
            (
                "(?p :x/member {:n ?v})".to_string(),
                format!("(?v = {spelled})"),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("{at}x{by}");
            let go = "(?p :x/go true)";
            let met = match read.contains(":x/member") {
                true => &member,
                false => &whole,
            };
            for out in ["a", "b", "u", "e", "h"] {
                document +=
                    &format!("(concept :o/{out}{name} :the nb.o/{out}{name} :as boolean)\n");
            }
            document += &format!("(concept :k/c{name} :the nb.k/c{name} :as {{:x entity}})\n");
            document += &format!(
                "(rule (deduce (?p :o/a{name} true)) {go} {read} {tie})\n\
                 (rule (deduce (?p :o/b{name} true)) {tie} {read} {go})\n\
                 (rule (deduce (?p :k/c{name} {{:x ?p}})) {read} {tie})\n\
                 (rule (?p :x/go! true) @name :app/e{name} {read} {tie} (assert (?p :o/e{name} true)))\n\
                 (rule {read} @name :app/h{name} {tie} (unless (?p :o/h{name} true)) (assert (?p :o/h{name} true)))\n"
            );
            questions.extend([
                (format!("(select {read} {tie})"), met.clone()),
                (format!("(select {go} {read} {tie})"), met.clone()),
                (format!("(select (?p :o/a{name} true))"), met.clone()),
                (format!("(select (?p :o/b{name} true))"), met.clone()),
                (format!("(select (?p :k/c{name} {{:x ?p}}))"), met.clone()),
                (format!("(select (?p :o/e{name} true))"), met.clone()),
                (format!("(select (?p :o/h{name} true))"), met.clone()),
            ]);
            // A rule negates one plain read: no tie beside it, no pattern.
            if by == 0 {
                document += &format!("(rule (deduce (?p :o/u{name} true)) {go} (unless {read}))\n");
                questions.extend([
                    (format!("(select (?p :o/u{name} true))"), unmet.clone()),
                    (format!("(select {go} (unless {read}))"), unmet.clone()),
                ]);
            }
        }
    }
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&document).await.context("the rules")?;
    assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");

    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    let mut live = Vec::new();
    for (select, expected) in &questions {
        let query = notebook.select(select).with_context(|| select.clone())?;
        // Keeps the rule that a select of facts is reported by in place.
        let standing = Live::over(stack.clone()).standing(&query)?;
        let mut held = stack.subscription(query.select.clone());
        held.poll(&notebook.operator).await?;
        live.push((select, expected, held, standing));
    }
    for (at, (number, _)) in STORED.iter().enumerate() {
        for write in [
            format!("(assert (p:{at} :x/all{many} {number}))"),
            format!("(assert (p:{at} :x/record {{:n {number}}}))"),
            format!("(assert (p:{at} :x/go true))"),
            format!("(assert (p:{at} :x/go! true))"),
        ] {
            let (_, said) = notebook.submit(&write).await?;
            assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
        }
    }

    let mut wrong = Vec::new();
    for (select, expected, mut held, _standing) in live {
        let found = entities(&notebook.submit(select).await?.0);
        if found != *expected {
            wrong.push(format!("{word}: {select}: {found:?}, not {expected:?}"));
        }
        held.poll(&notebook.operator).await?;
        if held.results().len() != expected.len() {
            let rows = held.results().len();
            wrong.push(format!(
                "{word}: {select}: live {rows} rows, not {expected:?}"
            ));
        }
    }
    Ok(wrong)
}

#[dialog_common::test]
async fn it_reads_a_written_number_through_the_claims_type() -> Result<()> {
    let mut wrong = Vec::new();
    for word in ["natural", "integer", "float", "any"] {
        for many in ["*", ""] {
            wrong.extend(asked(word, many).await?);
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// The rules `document` compiles to, by identity, or what it refuses.
async fn identities(document: &str) -> Result<Vec<String>> {
    let checked = check(
        &Analyzer::new()?,
        &format!(
            "(concept :x/int :the nb.x/n :as integer) (concept :x/all :the nb.x/n :as any)\n\
             (concept :o/a :the nb.o/a :as boolean)\n{document}"
        ),
    )
    .await?;
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{}", refused.message);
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

/// A number written in a read and one tied to its variable mean one thing,
/// so they are one rule, however the number is spelled and wherever the tie
/// stands.
#[dialog_common::test]
async fn it_is_one_rule_with_the_number_tied_to_the_read() -> Result<()> {
    let written = identities("(rule (deduce (?p :o/a true)) (?p :x/int 4))").await?;
    assert_eq!(written.len(), 1);
    for body in [
        "(?p :x/int 4.0)",
        "(?p :x/int ?v) (?v = 4)",
        "(?v = 4) (?p :x/int ?v)",
        "(4 = ?w) (?p :x/int ?w)",
    ] {
        assert_eq!(
            identities(&format!("(rule (deduce (?p :o/a true)) {body})")).await?,
            written,
            "{body}"
        );
    }
    let exact = identities("(rule (deduce (?p :o/a true)) (?p :x/all 4))").await?;
    assert_ne!(
        exact, written,
        "a claim of `any` reads each number as it is"
    );
    Ok(())
}

/// A number no value of the claim's type is, is refused where it is
/// written, as a write of it is.
#[dialog_common::test]
async fn it_refuses_a_number_the_claims_type_does_not_hold() {
    for body in ["(?p :x/int 4.3)", "(?p :x/int ?v) (?v = 4.3)"] {
        let refused = identities(&format!("(rule (deduce (?p :o/a true)) {body})")).await;
        let said = refused.expect_err(body).to_string();
        assert!(said.contains("4.3") && said.contains("integer"), "{said}");
    }
}

/// A whole number an `i64` does not hold, up to the greatest `u64`, is found
/// under `integer`, whose values are wider: by a select, in a keyed entry,
/// under `unless` and through a rule, as its tied spelling finds it.
#[dialog_common::test]
async fn it_finds_an_integer_above_the_greatest_i64() -> Result<()> {
    for number in [
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
    ] {
        let mut notebook = Notebook::open().await?;
        for document in [
            "(concept :x/t :the nb.x/n :as integer) (concept :x/all :the nb.x/n :as any)
             (concept :x/k :the nb.k :as {text integer}) (concept :x/kall :the nb.k :as {text any})
             (concept :x/d :the nb.x/d :as integer)"
                .to_string(),
            format!("(rule (deduce (?p :x/d 1)) (?p :x/t {number}))"),
            format!("(assert (p:9 :x/all {number})) (assert (p:8 :x/all 1))"),
            format!("(assert (p:9 :x/kall {{\"a\" {number}}}))"),
        ] {
            notebook.submit(&document).await?;
        }
        for (select, found) in [
            (format!("(select (?p :x/t {number}))"), "p:9"),
            (format!("(select (?p :x/t ?v) (?v = {number}))"), "p:9"),
            (format!("(select (?p :x/k {{\"a\" {number}}}))"), "p:9"),
            (
                format!("(select (?p :x/all ?v) (unless (?p :x/t {number})))"),
                "p:8",
            ),
            ("(select (?p :x/d ?v))".to_string(), "p:9"),
        ] {
            let (rows, _) = notebook.submit(&select).await.context(select.clone())?;
            assert_eq!(
                entities(&rows),
                BTreeSet::from([found.to_string()]),
                "{select}"
            );
        }
    }
    Ok(())
}

/// A number tied to a variable that some read reads, and read again under
/// `unless` by a claim whose type holds no such number, leaves nothing out:
/// no `integer` is `4.3`. Each form refuses it alike, and says why.
#[dialog_common::test]
async fn it_refuses_an_unless_of_a_number_its_claim_does_not_hold() -> Result<()> {
    const CLAIMS: &str =
        "(concept :x/int :the nb.x/n :as integer) (concept :x/all :the nb.x/n :as any)
        (concept :o/a :the nb.o/a :as boolean) (concept :k/c :the nb.k/c :as {:x any})";
    let body = "(?p :x/all ?v) (unless (?p :x/int ?v)) (?v = 4.3)";
    for form in [
        format!("(select {body})"),
        format!("(rule (deduce (?p :o/a true)) {body})"),
        format!("(rule (deduce (?p :k/c {{:x ?v}})) {body})"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        let refused = notebook.submit(&form).await;
        assert!(
            matches!(
                refused.as_ref().map_err(|error| error.downcast_ref()),
                Err(Some(dialog_notation::Error::Refused(why)))
                    if why.contains("`4.3` is no integer")
            ),
            "{form}: {refused:?}"
        );
    }
    Ok(())
}

/// A rule stored with the number in its read, as an earlier build or a peer
/// stores it, says no claim's type: it answers the numbers that are `4`, and
/// the rule this build stores for the same text answers beside it what an
/// `integer` reads as `4`.
#[dialog_common::test]
async fn it_leaves_a_stored_rule_the_meaning_it_was_stored_with() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :x/int :the nb.x/n :as integer) (concept :x/all :the nb.x/n :as any)\n\
             (concept :o/new :the nb.o/new :as boolean) (concept :o/old :the nb.o/old :as boolean)\n\
             (rule (deduce (?p :o/new true)) (?p :x/int 4))",
        )
        .await?;
    let stored: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "old": { "the": "nb.o/old", "as": "boolean:" } } },
        "when": [
            {
                "assert": { "the": { "symbol:": "nb.x/n" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": 4 }
            },
            { "assert": "==", "where": { "this": { "?": { "name": "old" } }, "is": true } }
        ]
    }))?;
    let rule = stored.compile()?;
    notebook
        .branch
        .transact(|transaction| {
            let rule = rule.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(rule)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    for (at, (number, _)) in STORED.iter().enumerate() {
        notebook
            .submit(&format!("(assert (p:{at} :x/all {number}))"))
            .await?;
    }
    for (rule, expected) in [("old", met("any", 4.0)), ("new", met("integer", 4.0))] {
        let rows = notebook
            .submit(&format!("(select (?p :o/{rule} true))"))
            .await?
            .0;
        assert_eq!(entities(&rows), expected, "{rule}");
    }
    Ok(())
}

/// A whole number no float holds, stored by a claim that keeps it, is found
/// through a claim of `float` by the number written in the read, in either
/// spelling, as by the same number tied to a variable: a float reads it as
/// the float nearest to it, on both sides of the comparison.
#[dialog_common::test]
async fn it_finds_a_number_past_the_floats_as_it_is_written() -> Result<()> {
    const NUMBER: &str = "9007199254740993";
    let mut notebook = Notebook::open().await?;
    for (at, many) in ["", "*"].into_iter().enumerate() {
        let document = format!(
            "(concept :b/n{at} :the nb.big{at}/n :as natural) (concept :b/a{at} :the nb.big{at}/n :as any)\n\
             (concept :b/f{at} :the nb.big{at}/n :as float)\n\
             (assert (p:1 :b/n{at}{many} {NUMBER})) (assert (p:2 :b/a{at}{many} {NUMBER}))"
        );
        let (_, said) = notebook.submit(&document).await?;
        assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");
        let both = BTreeSet::from(["p:1".to_string(), "p:2".to_string()]);
        for read in [
            format!("(select (?p :b/f{at}{many} ?x) (?x = {NUMBER}))"),
            format!("(select (?p :b/f{at}{many} {NUMBER}))"),
            format!("(select (?p :b/f{at}{many} (natural {NUMBER})))"),
        ] {
            let rows = notebook.submit(&read).await?.0;
            assert_eq!(entities(&rows), both, "{read}: {rows:?}");
        }
    }
    Ok(())
}
