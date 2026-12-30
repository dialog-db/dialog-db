//! A number is written through its claim's type: over a stored 4.3, an
//! integer 4 changes nothing, since that is what the claim reads there
//! already, and a 5 replaces it (#1510). An assert, an effect and an
//! `induce` write alike, into the primary and the session, and a stored rule
//! writes the same on a replica that has the rule and not the claim.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::phase::{self, Kind, engine};
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::{DeductiveRule, InductiveRule};
use futures_util::TryStreamExt as _;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// One relation claimed as each type, and a command.
const CLAIMS: &str = "(concept :i/score :the demo.p/score :as integer)
    (concept :n/score :the demo.p/score :as natural)
    (concept :f/score :the demo.p/score :as float)
    (concept :a/score :the demo.p/score :as any)
    (concept :p/touch :the demo.p/touch :as {:item entity :to any})";

/// The number stored, the claim it is written over through, the number
/// written, and the number then stored.
const WRITES: [(&str, &str, &str, &str); 10] = [
    ("4.3", ":i/score", "4", "4.3"),
    ("4.3", ":n/score", "4", "4.3"),
    ("4.3", ":f/score", "4", "4"),
    ("4.3", ":a/score", "4", "4"),
    ("4.3", ":i/score", "5", "5"),
    ("4.3", ":n/score", "5", "5"),
    ("-4.3", ":i/score", "-5", "-4.3"),
    ("-4.3", ":i/score", "-4", "-4"),
    ("-4.3", ":a/score", "-5", "-5"),
    ("4", ":i/score", "4", "4"),
];

/// The documents that write `number` to `p:1` through `claim`, in `layer`,
/// in each way there is.
fn ways(claim: &str, number: &str, layer: &str) -> [(&'static str, Vec<String>); 5] {
    let write = |of: &str, is: &str| format!("({of} {claim} {is}{layer})");
    let effect = |premises: &str, is: &str| {
        format!(
            "(rule (_ :p/touch! {{:item ?p :to ?to}}) @name :demo.p/touched {premises}
               (assert {}))",
            write("?p", is)
        )
    };
    let touch = format!("(:p/touch! {{:item p:1 :to {number}}})");
    [
        ("assert", vec![format!("(assert {})", write("p:1", number))]),
        (
            "effect of a number",
            vec![effect("", number), touch.clone()],
        ),
        (
            "effect of a tied variable",
            vec![effect(&format!("(?n = {number})"), "?n"), touch.clone()],
        ),
        (
            "effect of a variable",
            vec![effect("", "?to"), touch.clone()],
        ),
        (
            "induce",
            vec![
                format!(
                    "(induce {{:when #{{(_ :p/touch! {{:item ?p :to ?to}})}}
                               :assert #{{{}}}}})",
                    write("?p", number)
                ),
                touch,
            ],
        ),
    ]
}

/// The numbers `p:1` holds, as they are stored.
async fn stored(notebook: &mut Notebook) -> Result<Vec<String>> {
    Ok(notebook.submit("(select (p:1 :a/score ?n))").await?.0)
}

#[dialog_common::test]
async fn it_writes_a_number_through_its_claims_type_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for layer in ["", " :in :session"] {
        for (held, claim, number, after) in WRITES {
            for (way, documents) in ways(claim, number, layer) {
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                notebook
                    .submit(&format!("(assert (p:1 :a/score {held}{layer}))"))
                    .await?;
                for document in &documents {
                    if let Err(error) = notebook.submit(document).await {
                        wrong.push(format!("{way}: {document}: {error:#}"));
                    }
                }
                let select = match layer {
                    "" => "(select (p:1 :a/score ?n))",
                    _ => "(select (p:1 :a/score ?n :in :session))",
                };
                let found = notebook.submit(select).await?.0;
                if found.len() != 1 || !found[0].contains(&format!(" :a/score {after}")) {
                    wrong.push(format!(
                        "{way}: {number} through {claim} over {held}{layer}: {found:?}"
                    ));
                }
            }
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

/// A round that retracts the 4.3 and writes 4 through a type the 4.3 reads as
/// 4 under leaves the 4, as a text saying the two in order does: in one rule,
/// or in two, whichever fires first. A 5 written in the same round takes the
/// place of the 4.3 instead, and a 4.3 also asserted stays.
#[dialog_common::test]
async fn it_writes_the_number_where_its_round_retracts_what_it_reads() -> Result<()> {
    let mut wrong = Vec::new();
    for layer in ["", " :in :session"] {
        let retract = format!("(retract (?p :a/score 4.3{layer}))");
        let write = |claim: &str, is: &str| format!("(assert (?p {claim} {is}{layer}))");
        let four = write(":i/score", "4");
        let effects = |bodies: &[&str]| -> String {
            let named = bodies.iter().enumerate().map(|(at, body)| {
                format!("(rule (_ :p/touch! {{:item ?p}}) @name :demo.e/e{at} {body})")
            });
            named.collect::<Vec<_>>().join(" ")
        };
        let rule = format!(
            "(induce {{:when #{{(_ :p/touch! {{:item ?p}})}}
                       :retract #{{(?p :a/score 4.3{layer})}}
                       :assert #{{(?p :i/score 4{layer})}}}})"
        );
        let five = write(":a/score", "5");
        let same = write(":a/score", "4.3");
        for (rules, after) in [
            (rule, "4"),
            (effects(&[&retract, &four]), "4"),
            (effects(&[&four, &retract]), "4"),
            (effects(&[&retract, &four, &five]), "5"),
            (effects(&[&five, &four, &retract]), "5"),
            (effects(&[&retract, &four, &same]), "4.3"),
            (effects(&[&four]), "4.3"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook
                .submit(&format!("(assert (p:1 :a/score 4.3{layer}))"))
                .await?;
            notebook.submit(&rules).await?;
            notebook.submit("(:p/touch! {:item p:1 :to 4})").await?;
            let found = notebook
                .submit(&format!("(select (p:1 :a/score ?n{layer}))"))
                .await?
                .0;
            if found != [format!("(p:1 :a/score {after}{layer})")]
                && found != [format!("(p:1 :a/score {after})")]
            {
                wrong.push(format!("{rules}: {found:?}, not {after}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An app that reads a stored 4.3 as 4 retracts the 4 it reads, and the 4.3
/// is gone: that is how it writes a 4 it means (#1510). By an app or a rule,
/// in one commit or in two. A number the type reads as another stays.
#[dialog_common::test]
async fn it_retracts_the_number_its_type_reads() -> Result<()> {
    let mut wrong = Vec::new();
    for layer in ["", " :in :session"] {
        let fact = |of: &str, claim: &str, is: &str| format!("({of} {claim} {is}{layer})");
        let effect = |at: usize, body: &str| {
            format!("(rule (_ :p/touch! {{:item ?p :to {at}}}) @name :demo.e/e{at} {body})")
        };
        let touch = |at: usize| format!("(:p/touch! {{:item p:1 :to {at}}})");
        for (claim, number, after, rewritten) in [
            (":i/score", "4", None, "4"),
            (":n/score", "4", None, "4"),
            (":i/score", "5", Some("4.3"), "5"),
            (":a/score", "4", Some("4.3"), "4"),
            (":a/score", "4.3", None, "4.3"),
        ] {
            let retract = format!("(retract {})", fact("p:1", claim, number));
            let assert = format!("(assert {})", fact("p:1", claim, number));
            let retracting = format!("(retract {})", fact("?p", claim, number));
            let asserting = format!("(assert {})", fact("?p", claim, number));
            let induce = format!(
                "(induce {{:when #{{(_ :p/touch! {{:item ?p}})}} :retract #{{{}}} :assert #{{{}}}}})",
                fact("?p", claim, number),
                fact("?p", claim, number)
            );
            // Two retractions in one round with the write are settled by the
            // round: a 4.3 also written there stays.
            let one = Some(rewritten);
            let ways: Vec<(&str, Vec<String>, Option<&str>)> = vec![
                ("app, retract", vec![retract.clone()], after),
                ("app, one text", vec![format!("{retract} {assert}")], one),
                ("app, two texts", vec![retract, assert], one),
                (
                    "effect, retract",
                    vec![effect(1, &retracting), touch(1)],
                    after,
                ),
                (
                    "effects, two commits",
                    vec![
                        effect(1, &retracting),
                        effect(2, &asserting),
                        touch(1),
                        touch(2),
                    ],
                    one,
                ),
                (
                    "effect, one round",
                    vec![effect(1, &format!("{retracting} {asserting}")), touch(1)],
                    one,
                ),
                ("induce, one round", vec![induce, touch(1)], one),
            ];
            for (way, documents, after) in ways {
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                notebook
                    .submit(&format!("(assert {})", fact("p:1", ":a/score", "4.3")))
                    .await?;
                for document in &documents {
                    if let Err(error) = notebook.submit(document).await {
                        wrong.push(format!("{way}: {document}: {error:#}"));
                    }
                }
                let select = format!("(select {})", fact("p:1", ":a/score", "?n"));
                let found = notebook.submit(&select).await?.0;
                let right = match after {
                    None => found.is_empty(),
                    Some(after) => {
                        found == [fact("p:1", ":a/score", after)]
                            || found == [format!("(p:1 :a/score {after})")]
                    }
                };
                if !right {
                    wrong.push(format!(
                        "{way}: {number} through {claim}{layer}: {found:?}, not {after:?}"
                    ));
                }
            }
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

/// Puts `numbers` in the cell of `p:1` beside what it holds, a commit each,
/// as a pull leaves what replicas wrote apart, the last the newest. It is the
/// one writer of the branch, so no commit loses a race.
#[allow(deprecated)]
async fn beside(notebook: &mut Notebook, numbers: &[f64]) -> Result<()> {
    for number in numbers {
        let mut changes = Changes::new();
        changes.associate(
            "demo.p/score".parse()?,
            "p:1".parse()?,
            Value::Float(*number),
            Cardinality::Many,
        );
        let transaction = notebook.branch.transaction().assert(changes);
        let commit = transaction.commit().publish();
        commit.perform(&notebook.operator).await?;
        notebook.branch.refresh(&notebook.operator).await?;
    }
    Ok(())
}

/// Every number the cell of `p:1` stores.
async fn kept(notebook: &Notebook) -> Result<Vec<String>> {
    let cell = Selector::new()
        .the("demo.p/score".parse()?)
        .of("p:1".parse()?);
    let rows = notebook.branch.claims().select(cell);
    let rows: Vec<_> = rows
        .perform(&notebook.operator)
        .await?
        .try_collect()
        .await?;
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        kept.push(format!("{:?}", row.to_owned()?.is));
    }
    kept.sort();
    Ok(kept)
}

/// A cell that two replicas wrote apart holds a 4.3 and a 4.7, and an integer
/// reads the newest as 4. Retracting that 4 takes the claim it was read from,
/// and the other is read next, a 4 again. An effect a command fires runs for
/// that command once, so it takes one of the two.
#[dialog_common::test]
async fn it_retracts_one_of_two_numbers_its_type_reads_alike() -> Result<()> {
    const COMMAND: &str = "(rule (_ :p/touch! {:item ?p :to _}) (?p :i/score ?n) @name :demo.e/once
         (retract (?p :i/score ?n)))";
    let touch = "(:p/touch! {:item p:1 :to 4})";
    let mut wrong = Vec::new();
    for (first, second) in [(4.3, 4.7), (4.7, 4.3)] {
        for (way, rule, act) in [
            ("app", None, "(retract (p:1 :i/score 4))"),
            ("command", Some(COMMAND), touch),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            if let Some(rule) = rule {
                notebook.submit(rule).await?;
            }
            beside(&mut notebook, &[first, second]).await?;
            for left in [vec![format!("Float({first:?})")], vec![]] {
                notebook.submit(act).await?;
                let found = kept(&notebook).await?;
                if found != left {
                    wrong.push(format!(
                        "{way}, {first} then {second}: {found:?}, not {left:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// With no command, an effect takes every number its read answers. One that
/// takes the last alone leaves the other, which reads as 4 as well: what it
/// acted on holds as before, so the commit that installs it is refused, and
/// takes neither. Synced by a peer, or of another commit, it is set aside. An
/// `induce` with no `:on` is refused alike, and one stored before runs for what
/// the pull brought: it takes the last, and leaves the other as it reads as the
/// same 4.
#[dialog_common::test]
async fn it_retracts_what_an_effect_reads_until_none_is_left() -> Result<()> {
    const ONE: &str = "(rule (?p :i/score ?n) @name :demo.e/one (retract (?p :i/score ?n)))";
    const EVERY: &str = "(rule (?p :i/score* ?n) @name :demo.e/all (retract (?p :i/score* ?n)))";
    const INDUCE: &str = "(induce {:when #{(?p :i/score ?n)} :retract #{(?p :i/score ?n)}})";
    let both = || vec!["Float(4.3)".to_string(), "Float(4.7)".to_string()];
    let mut wrong = Vec::new();
    let other = vec!["Float(4.3)".to_string()];
    for (rule, own, synced) in [
        (ONE, both(), both()),
        (EVERY, vec![], vec![]),
        (INDUCE, both(), other),
    ] {
        for pulled in [false, true] {
            let left = if pulled { &synced } else { &own };
            let (mut ours, mut theirs) = Notebook::open_two().await?;
            ours.submit(CLAIMS).await?;
            ours.submit("(concept :t/label :the demo.t/label :as text)")
                .await?;
            if pulled {
                ours.submit(rule).await?;
                theirs.submit(CLAIMS).await?;
                beside(&mut theirs, &[4.3, 4.7]).await?;
                pull(&mut ours, &theirs).await?;
                ours.branch.refresh(&ours.operator).await?;
            } else {
                beside(&mut ours, &[4.3, 4.7]).await?;
                let submitted = ours.submit(rule).await;
                match submitted.as_ref().map_err(|error| error.downcast_ref()) {
                    Ok(_) => assert_eq!(rule, EVERY),
                    Err(Some(Error::Unending(_))) => assert_ne!(rule, EVERY),
                    refused => panic!("{rule}: {refused:?}"),
                }
            }
            // What a pull brought fires at the next commit, whatever that
            // writes. Those after it touch nothing the rule reads, and run
            // it no more.
            for text in ["one", "two"] {
                ours.submit(&format!("(assert (p:2 :t/label \"{text}\"))"))
                    .await?;
                let found = kept(&ours).await?;
                if found != *left {
                    wrong.push(format!("{rule}, pulled {pulled}, commit {text}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Everything `from` holds, on the branch of `into`.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// The same on a replica that pulled the rule and knows no claim but `any`:
/// the stored rule says the type it writes through.
#[dialog_common::test]
async fn it_writes_through_the_type_a_stored_rule_says() -> Result<()> {
    const THEIRS: &str = "(concept :a/score :the demo.p/score :as any)
        (concept :p/touch :the demo.p/touch :as {:item entity :to any})";
    let mut wrong = Vec::new();
    for (held, claim, number, after) in WRITES {
        for (way, documents) in ways(claim, number, "") {
            let [rule, touch] = documents.as_slice() else {
                continue;
            };
            let (mut ours, mut theirs) = Notebook::open_two().await?;
            ours.submit(CLAIMS).await?;
            ours.submit(&format!("(assert (p:1 :a/score {held}))"))
                .await?;
            ours.submit(rule).await?;
            pull(&mut theirs, &ours).await?;
            theirs.submit(THEIRS).await?;
            theirs.submit(touch).await?;
            let found = stored(&mut theirs).await?;
            if found != [format!("(p:1 :a/score {after})")] {
                wrong.push(format!(
                    "{way}: {number} through {claim} over {held}: {found:?}"
                ));
            }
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

/// Two rules that write 4 through two types are two rules, since they leave
/// a 4.3 differently, and one written twice is one.
#[dialog_common::test]
fn it_tells_rules_apart_by_the_type_they_write_through() -> Result<()> {
    let named = |claim: &str| -> Result<String> {
        let text = format!(
            "{CLAIMS} (induce {{:when #{{(_ :p/touch! {{:item ?p :to ?to}})}}
                               :assert #{{(?p {claim} 4)}}}})"
        );
        let checked = check(&Analyzer::new()?, &text);
        let mut rules = checked.steps().iter().filter_map(|step| match step {
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        rules.next().ok_or_else(|| anyhow!("no rule: {text}"))
    };
    let integer = named(":i/score")?;
    assert_eq!(integer, named(":i/score")?);
    assert_ne!(integer, named(":n/score")?);
    assert_ne!(integer, named(":a/score")?);
    Ok(())
}

/// A stored rule shown back as text says the type each number is written
/// through, and reads as the rule it is: the number written out or a
/// variable, concluded, stored or retracted, under each claim.
#[dialog_common::test]
fn it_shows_the_type_a_number_is_written_through() -> Result<()> {
    let compiled = |text: &str| -> Result<Step> {
        let checked = check(&Analyzer::new()?, text);
        checked
            .steps()
            .iter()
            .find(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
            .cloned()
            .ok_or_else(|| anyhow!("no rule: {text}: {:?}", checked.diagnostics()))
    };
    for claim in [":i/score", ":n/score", ":f/score", ":a/score", ":s/score"] {
        for is in ["4", "?n"] {
            for (kind, set) in [
                ("induce", "assert"),
                ("induce", "retract"),
                ("deduce", "assert"),
            ] {
                let from = match kind {
                    "deduce" => format!("(?p {claim} ?n)"),
                    _ => format!("(?p {claim} ?n) (_ :p/touch! {{:item ?p :to _}})"),
                };
                let text = format!(
                    "{CLAIMS} (concept :s/score :the demo.p/score :as natural8)
                     (concept :o/score :the demo.p/other :as {})
                     ({kind} {{:when #{{{from}}} :{set} #{{(?p {} {is})}}}})",
                    match claim {
                        ":i/score" => "integer",
                        ":n/score" => "natural",
                        ":f/score" => "float",
                        ":s/score" => "natural8",
                        _ => "any",
                    },
                    match kind {
                        "deduce" => ":o/score",
                        _ => claim,
                    },
                );
                let (shown, entity) = match compiled(&text)? {
                    Step::Deduce(rule) => {
                        let body = DeductiveRule::read(&rule.encode())?
                            .definition()
                            .ok_or_else(|| anyhow!("a rule of writes"))?
                            .deduce;
                        let shown = engine::shown(
                            Kind::Deduce,
                            &body.when,
                            &body.unless,
                            &body.assert,
                            &[],
                        )?;
                        (shown, rule.this())
                    }
                    Step::Induce(rule) => {
                        let body = InductiveRule::read(&rule.encode())?.descriptor().induce;
                        let shown = engine::shown(
                            Kind::Induce,
                            &body.when,
                            &body.unless,
                            &body.assert,
                            &body.retract,
                        )?;
                        (shown, rule.this())
                    }
                    step => return Err(anyhow!("{step:?} is no rule")),
                };
                let again = phase::compile(&shown)?;
                let again = again.steps.iter().find_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this()),
                    Step::Induce(rule) => Some(rule.this()),
                    _ => None,
                });
                assert_eq!(again, Some(entity), "{text}\nshown as {}", shown.form());
                if (kind, claim, is) == ("induce", ":i/score", "4") && set == "assert" {
                    let shown = shown.form().to_string();
                    assert!(shown.contains(":is (integer 4)"), "{shown}");
                }
            }
        }
    }
    Ok(())
}

/// The ways a rule concludes `is` through `relation` for each `p:1` that has
/// a kind.
fn conclusions(relation: &str, is: &str) -> [(&'static str, String); 4] {
    let head = format!("(?p {relation} {is})");
    [
        (
            "deduce as a map",
            format!("(deduce {{:when #{{(?p :p/kind ?k)}} :assert #{{{head}}}}})"),
        ),
        ("rule", format!("(rule (deduce {head}) (?p :p/kind ?k))")),
        (
            "rule, a premise read twice",
            format!("(rule (deduce {head}) (?p :p/kind ?k) (?p :p/kind _))"),
        ),
        (
            "rule of a tied variable",
            format!("(rule (deduce (?p {relation} ?n)) (?p :p/kind ?k) (?n = {is}))"),
        ),
    ]
}

/// A claim of `:o/is` of each type of `types`, and what [`conclusions`] read.
fn claimed(kind: &str) -> String {
    format!(
        "(concept :p/kind :the demo.p/kind :as entity) (concept :o/is :the demo.o/is :as {kind})"
    )
}

/// The rule `form` is under `claims`, or what it is refused for.
fn rule(claims: &str, form: &str) -> Result<Result<DeductiveRule, Vec<Error>>> {
    rule_by(&Analyzer::new()?, &format!("{claims} {form}"))
}

/// The one rule of `form`, checked by `analyzer`, or what it is refused for.
fn rule_by(analyzer: &Analyzer, form: &str) -> Result<Result<DeductiveRule, Vec<Error>>> {
    let checked = check(analyzer, form);
    let refusals = checked.refusals();
    let refused: Vec<Error> = refusals.filter_map(|it| it.refusal.clone()).collect();
    if !refused.is_empty() {
        return Ok(Err(refused));
    }
    let rules = checked.steps().iter().filter_map(|step| match step {
        Step::Deduce(rule) => Some(DeductiveRule::clone(rule)),
        _ => None,
    });
    let rules: Vec<_> = rules.collect();
    let [rule] = rules.as_slice() else {
        return Err(anyhow!("{form}: {:?}", checked.diagnostics()));
    };
    Ok(Ok(rule.clone()))
}

/// What a rule concludes is a number of its claim's type, however the number
/// is spelled: one rule, with one body, whichever way it is written. Each answers the number, and the text it is shown as is the rule.
#[dialog_common::test]
async fn it_concludes_a_number_of_its_claims_type() -> Result<()> {
    let mut wrong = Vec::new();
    for (kind, spellings, answered) in [
        ("integer", ["1", "1.0"], "1"),
        ("integer", ["-1", "-1.0"], "-1"),
        ("natural", ["1", "1.0"], "1"),
        ("natural8", ["200", "200.0"], "200"),
        ("float", ["1", "1.0"], "1.0"),
        (
            "integer",
            ["9223372036854775808", "9223372036854775808.0"],
            "9223372036854775808",
        ),
        (
            "integer128",
            ["1e19", "10000000000000000000"],
            "10000000000000000000",
        ),
        ("integer", ["-1e19", "-10e18"], "-10000000000000000000"),
        (
            "integer",
            ["1e30", "10e29"],
            "1000000000000000000000000000000",
        ),
        (
            "natural",
            ["1e30", "10e29"],
            "1000000000000000000000000000000",
        ),
        (
            "float",
            ["9007199254740993", "9007199254740992"],
            "9007199254740992.0",
        ),
    ] {
        let claims = claimed(kind);
        let mut stored = Vec::new();
        for is in spellings {
            for (at, (way, form)) in conclusions(":o/is", is).into_iter().enumerate() {
                let rule = match rule(&claims, &form)? {
                    Ok(rule) => rule,
                    Err(refused) => {
                        wrong.push(format!("{way}: {form} under {kind}: {refused:?}"));
                        continue;
                    }
                };
                // The third reads its premise twice, and is a rule of its own.
                if at != 2 {
                    stored.push((rule.this(), rule.encode()));
                }
                let body = DeductiveRule::read(&rule.encode())?.definition();
                let body = body.ok_or_else(|| anyhow!("a rule of writes"))?.deduce;
                let shown =
                    engine::shown(Kind::Deduce, &body.when, &body.unless, &body.assert, &[])?;
                // The text it is shown as is the rule, with no claim to read.
                let shown = shown.form().to_string().replace("?~", "?v");
                let again = self::rule("", &shown)?;
                if again.as_ref().map(DeductiveRule::this) != Ok(rule.this()) {
                    wrong.push(format!("{way}: {form} under {kind} is shown as {shown}"));
                }

                let mut notebook = Notebook::open().await?;
                notebook.submit(&claims).await?;
                notebook.submit("(assert (p:1 :p/kind k:1))").await?;
                notebook.submit(&form).await?;
                let found = notebook.submit("(select (p:1 :o/is ?n))").await?.0;
                if found != [format!("(p:1 :o/is {answered})")] {
                    wrong.push(format!("{way}: {form} under {kind} answers {found:?}"));
                }
            }
        }
        stored.dedup();
        if stored.len() != 1 {
            wrong.push(format!(
                "{spellings:?} under {kind} are {} rules",
                stored.len()
            ));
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

/// Under `any` there is no type to say but the one it is spelled in, so `1`
/// and `1.0` are two conclusions, as before.
#[dialog_common::test]
fn it_concludes_a_number_as_spelled_under_any() -> Result<()> {
    let claims = claimed("any");
    let entity = |form: &str| -> Result<_> {
        let rule = rule(&claims, form)?;
        Ok(rule.map_err(|refused| anyhow!("{refused:?}"))?.this())
    };
    let [whole, point] = ["1", "1.0"].map(|is| conclusions(":o/is", is));
    for ((way, whole), (_, point)) in whole.iter().zip(&point) {
        assert_ne!(entity(whole)?, entity(point)?, "{way}");
    }
    Ok(())
}

/// A number the claim's type does not have is refused at the check, in a
/// rule however it is written and in an effect alike, by itself, in a record and as an
/// entry, and so is a list where a number stands. Nothing asks for a claim of
/// another type.
#[dialog_common::test]
fn it_refuses_a_conclusion_its_claim_does_not_have() -> Result<()> {
    // A rule given as a map says a number past 64 bits by its digits.
    let digits = |words: &str| {
        words
            .replace(
                "1.7014118346046924e38",
                &format!("17014118346046924{}", "0".repeat(22)),
            )
            .replace("1e30", &format!("1{}", "0".repeat(30)))
    };
    for (kind, is, why) in [
        ("natural", "1.5", "`1.5` is no natural"),
        ("natural", "-1", "`-1` is no natural"),
        ("integer", "1.5", "`1.5` is no integer"),
        ("natural8", "300", "`300` is no natural8"),
        ("text", "1", "`1` is no text"),
        ("{:a integer}", "{:a 1.5}", "`1.5` is no integer"),
        ("integer", "[1 2]", "[1 2] where integer stands"),
        ("text", "[1 2]", "[1 2] where text stands"),
        (
            "[:a :b]",
            "[:a :b]",
            "[:a :b] where one of `:a`, `:b` stands",
        ),
        ("natural", "-1e30", "`-1e30` is no natural"),
        (
            "integer",
            "1.7014118346046924e38",
            "`1.7014118346046924e38` is no integer",
        ),
        ("natural64", "1e30", "`1e30` is no natural64"),
    ] {
        let claims = claimed(kind);
        let said = digits(&format!("(?p :o/is {is}) {why}"));
        // The last ties the number to a variable, which a record or a list
        // of a head is not closed to.
        let ways = conclusions(":o/is", is);
        for (way, form) in &ways[..3] {
            let refused = rule(&claims, form)?.err();
            assert!(
                matches!(refused.as_deref(), Some([Error::Refused(words)]) if digits(words) == said),
                "{way}: {form} under {kind}: {refused:?}"
            );
        }
        // An effect is refused in the same words. What it retracts may be
        // what stood before the concept said otherwise, and is not judged so.
        let effect = format!(
            "(concept :p/touch :the demo.p/touch :as {{:item entity}})
             (rule (_ :p/touch! {{:item ?p}}) (assert (?p :o/is {is})))"
        );
        let refused = rule(&claims, &effect)?.err();
        assert!(
            matches!(refused.as_deref(), Some([Error::Refused(words)]) if digits(words) == said),
            "by an effect: {is} under {kind}: {refused:?}"
        );
    }
    Ok(())
}

/// A rule whose record holds a number derives into the claim whose
/// member has it, beside variables, and of two claims of one name into the
/// one that does; where both do, it is refused for that, as a write is.
#[dialog_common::test]
async fn it_finds_the_concept_of_a_number_a_rule_concludes() -> Result<()> {
    for is in ["1", "1.0"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&claimed("{:a integer :k entity}")).await?;
        notebook.submit("(assert (p:1 :p/kind k:1))").await?;
        let form = format!("(rule (deduce (?p :o/is {{:a {is} :k ?k}})) (?p :p/kind ?k))");
        notebook.submit(&form).await?;
        let found = notebook
            .submit("(select (p:1 :o/is {:a ?a :k ?k}))")
            .await?
            .0;
        assert_eq!(found, ["(p:1 :o/is {:a 1 :k k:1})"], "{form}");
    }
    // A document is refused two claims that share a number, so each is of a
    // document of its own, checked while the other was not there yet.
    let mut both = Analyzer::new()?;
    let float = "(concept :o/is :the demo.o/real :as float)";
    let apart = [check(&both, &claimed("integer")), check(&both, float)];
    apart.iter().for_each(|checked| both.applied(checked));
    for (way, form) in conclusions(":o/is", "1") {
        let refused = rule_by(&both, &form)?.err();
        assert!(
            matches!(refused.as_deref(), Some([Error::Several(..)])),
            "{way}: {refused:?}"
        );
    }
    let (_, half) = &conclusions(":o/is", "1.5")[1];
    assert!(rule_by(&both, half)?.is_ok(), "one claim has a half");
    Ok(())
}

/// A rule an older build stored with the type its number was spelled in
/// keeps answering, beside the one its text is now: one value, whichever
/// is elected, and one in a relation of many.
#[dialog_common::test]
async fn it_answers_beside_a_rule_stored_with_the_spelled_type() -> Result<()> {
    for (star, kind, spelled, is, answered) in [
        ("", "integer", "natural", "1", "1"),
        ("*", "integer", "natural", "1", "1"),
        ("", "float", "natural", "1", "1.0"),
        ("*", "float", "natural", "1", "1.0"),
        ("", "natural", "float", "1.0", "1"),
        ("*", "natural", "float", "1.0", "1"),
    ] {
        let claims = |kind: &str| {
            format!(
                "(concept :p/kind :the demo.p/kind :as entity) (concept :o/is :the demo.o/is :as {kind})"
            )
        };
        let form = format!("(rule (deduce (?p :o/is{star} {is})) (?p :p/kind ?k))");
        // What the text was before: a number concluded as it is spelled.
        let (mut ours, mut theirs) = Notebook::open_two().await?;
        ours.submit(&claims(spelled)).await?;
        ours.submit("(assert (p:1 :p/kind k:1))").await?;
        ours.submit(&form).await?;
        pull(&mut theirs, &ours).await?;
        theirs.submit(&claims(kind)).await?;
        let select = format!("(select (p:1 :o/is{star} ?n))");
        let one = [format!("(p:1 :o/is{star} {answered})")];
        assert_eq!(theirs.submit(&select).await?.0, one, "the stored rule");
        theirs.submit(&form).await?;
        assert_eq!(theirs.submit(&select).await?.0, one, "both rules");
        let entity = |kind: &str| -> Result<_> {
            let rule = rule(&claims(kind), &form)?;
            Ok(rule.map_err(|refused| anyhow!("{refused:?}"))?.this())
        };
        let (older, newer) = (entity(spelled)?, entity(kind)?);
        assert_ne!(older, newer, "{form} under {kind}");
        theirs.submit(&format!("(uninstall {older})")).await?;
        assert_eq!(theirs.submit(&select).await?.0, one, "the rule left");
    }
    Ok(())
}

/// A whole number past 64 bits that the claim's type has is written by an
/// assert and by an effect as a rule concludes it, and taken out by either.
#[dialog_common::test]
async fn it_writes_and_retracts_a_whole_number_past_64_bits() -> Result<()> {
    for (kind, is) in [
        ("integer", "9223372036854775808"),
        ("integer", "-1e19"),
        ("integer", "1e30"),
        ("natural", "1e30"),
        ("natural", "1.7014118346046923e38"),
        ("integer", "1.7014118346046923e38"),
    ] {
        let mut found = Vec::new();
        for form in [
            format!("(assert (p:1 :o/is {is}))"),
            format!("(rule (deduce (?p :o/is {is})) (?p :p/kind ?k))"),
            format!(
                "(concept :p/touch :the demo.p/touch :as {{:item entity}})
                 (rule (_ :p/touch! {{:item ?p}}) (assert (?p :o/is {is})))
                 (assert (touch:1 :p/touch! {{:item p:1}}))"
            ),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claimed(kind)).await?;
            notebook.submit("(assert (p:1 :p/kind k:1))").await?;
            notebook.submit(&form).await?;
            found.push(notebook.submit("(select (p:1 :o/is ?n))").await?.0);
            let pinned = format!("(select (?p :o/is {is}))");
            assert_eq!(
                notebook.submit(&pinned).await?.0.len(),
                1,
                "{form}, by {pinned}"
            );
        }
        // What takes it out names it in the same words.
        for retract in [
            format!("(retract (p:1 :o/is {is}))"),
            format!(
                "(concept :p/touch :the demo.p/touch :as {{:item entity}})
                 (rule (_ :p/touch! {{:item ?p}}) (retract (?p :o/is {is})))
                 (assert (touch:1 :p/touch! {{:item p:1}}))"
            ),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claimed(kind)).await?;
            notebook
                .submit(&format!("(assert (p:1 :o/is {is}))"))
                .await?;
            notebook.submit(&retract).await?;
            let left = notebook.submit("(select (p:1 :o/is ?n))").await?.0;
            assert!(left.is_empty(), "{retract} under {kind} leaves {left:?}");
        }
        assert_eq!(found[0].len(), 1, "{is} under {kind}");
        assert!(
            found.iter().all(|one| *one == found[0]),
            "{is} under {kind}: {found:?}"
        );
    }
    Ok(())
}

/// Taking back the newest value of a cell uncovers the one before it, and an
/// `induce` with no command that reads the cell fires on that one, for the
/// entity it is of and no other.
#[dialog_common::test]
async fn it_fires_on_the_value_a_retraction_uncovers() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :t/seen :the demo.t/seen :as any)
             (induce {:when #{(?p :a/score ?n)} :assert #{(?p :t/seen ?n)}})",
        )
        .await?;
    // After the rule: one installed over a fact it holds for has to end.
    notebook.submit("(assert (p:2 :a/score 8.5))").await?;
    beside(&mut notebook, &[4.3, 4.7]).await?;
    notebook
        .submit("(assert (p:1 :t/seen 0)) (assert (p:2 :t/seen 0))")
        .await?;
    let seen = "(select (?p :t/seen ?n))";
    let (rows, _) = notebook.submit(seen).await?;
    assert_eq!(rows, ["(p:1 :t/seen 0)", "(p:2 :t/seen 0)"]);
    notebook.submit("(retract (p:1 :a/score 4.7))").await?;
    let (rows, _) = notebook.submit(seen).await?;
    assert_eq!(rows, ["(p:1 :t/seen 4.3)", "(p:2 :t/seen 0)"]);
    Ok(())
}
