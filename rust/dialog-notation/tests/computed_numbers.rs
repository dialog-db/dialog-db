//! A number a premise makes, a count or a length, equals a stored number of
//! the same value, whatever type reads it (#1440): tied to it by one
//! variable, one `=` or several, in every place premises stand and in every
//! order of them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, renderers};

/// `c:1` has six values, a text of six, a greatest number of six and each
/// number six. `c:2` has two values, a text of two and each number three.
const FACTS: &str = r#"
(concept :c/n :the fm.c/n :as natural) (concept :c/i :the fm.c/i :as integer)
(concept :c/j :the fm.c/j :as integer8) (concept :c/f :the fm.c/f :as float)
(concept :c/a :the fm.c/a :as any) (concept :c/z :the fm.c/z :as any)
(concept :c/l :the fm.c/l :as text) (concept :c/x :the fm.c/x :as text) (concept :c/s :the fm.c/s :as text)
(concept :c/u :the fm.c/u :as entity) (concept :c/m :the fm.c/m :as natural)
(concept :c/k :the fm.c/k :as natural) (assert (c:1 :c/k 6)) (assert (c:2 :c/k 2))
(assert (c:1 :c/m* 6)) (assert (c:1 :c/m* 2)) (assert (c:2 :c/m* 2))
(assert (c:1 :c/n 6 :c/i 6 :c/j 6 :c/f 6.0 :c/a 6 :c/z 6.0 :c/l "one" :c/x "abcdef" :c/u c:1))
(assert (c:1 :c/s* "u")) (assert (c:1 :c/s* "v")) (assert (c:1 :c/s* "w"))
(assert (c:1 :c/s* "x")) (assert (c:1 :c/s* "y")) (assert (c:1 :c/s* "z"))
(assert (c:2 :c/n 3 :c/i 3 :c/j 3 :c/f 3.0 :c/a 3 :c/z 3.0 :c/l "two" :c/x "ab" :c/u c:2))
(assert (c:2 :c/s* "u")) (assert (c:2 :c/s* "v"))"#;

/// What makes a number, into `%`.
const MADE: [(&str, &[&str]); 3] = [
    ("count", &["(?c :c/s* ?each)", "(% = (count ?each))"]),
    ("greatest", &["(?c :c/m* ?each)", "(% = (max ?each))"]),
    ("length", &["(?c :c/x ?w)", "(?w text-length %)"]),
];

/// The relation of each number type a stored number is read through.
const READ: [&str; 6] = ["n", "i", "j", "f", "a", "z"];

/// How the number made, `?m`, is tied to the one read, `?b`.
const TIED: [(&str, &str, &str, &[&str]); 4] = [
    ("one variable", "?n", "?n", &[]),
    ("one =", "?m", "?b", &["(?m = ?b)"]),
    ("two =", "?m", "?b", &["(?n = ?m)", "(?n = ?b)"]),
    (
        "three =",
        "?m",
        "?b",
        &["(?n = ?m)", "(?k = ?n)", "(?b = ?k)"],
    ),
];

/// Where the premises stand, `%`, and what reads the answer there, `#` the
/// number of the case.
const PLACES: [(&str, &str, &str); 5] = [
    (
        "select",
        "",
        "(query (deduce (my:row :my/row* {:c ?c :l ?l})) (?c :c/l ?l) %)",
    ),
    (
        "deduce",
        "(concept :out/d# :the fm.out/d# :as text) (rule (deduce (?c :out/d# ?l)) (?c :c/l ?l) %)",
        "(?c :out/d# ?l)",
    ),
    (
        "concept",
        "(concept :out/c# :the fm.out/c# :as {:l text}) (rule (deduce (?c :out/c# {:l ?l})) (?c :c/l ?l) %)",
        "(?c :out/c# {:l ?l})",
    ),
    (
        "page",
        "(view/html (?c :out/p# [:p ?l]) (?c :c/l ?l) %)",
        "(?c :out/p# ?h)",
    ),
    (
        "effect",
        "(concept :out/e# :the fm.out/e# :as text) (concept :go/x# :the fm.go/x# :as {:c entity})
         (rule (?g :go/x#! {:c ?c}) @name :app.go/x# (?c :c/l ?l) % (assert (?c :out/e# ?l)))",
        "(?c :out/e# ?l)",
    ),
];

/// Every order of `premises`, up to four of them, and else as written and in
/// reverse.
fn orders(premises: &[String]) -> Vec<Vec<String>> {
    if premises.len() > 3 {
        let reversed = premises.iter().rev().cloned().collect();
        return vec![premises.to_vec(), reversed];
    }
    match premises {
        [] => vec![Vec::new()],
        _ => (0..premises.len())
            .flat_map(|at| {
                let mut rest = premises.to_vec();
                let first = rest.remove(at);
                orders(&rest).into_iter().map(move |mut order| {
                    order.insert(0, first.clone());
                    order
                })
            })
            .collect(),
    }
}

#[dialog_common::test]
async fn it_equals_a_stored_number_of_its_value() -> Result<()> {
    let mut wrong = Vec::new();
    let mut asked = 0;
    for (made, makes) in MADE {
        for (tie, m, b, ties) in TIED {
            for read in READ {
                for apart in [false, true] {
                    let mut premises: Vec<String> = makes
                        .iter()
                        .map(|premise| premise.replace('%', m))
                        .collect();
                    match apart {
                        false => premises.push(format!("(?c :c/{read} {b})")),
                        true => {
                            premises.push("(?c :c/u ?u)".to_string());
                            premises.push(format!("(?u :c/{read} {b})"));
                        }
                    }
                    premises.extend(ties.iter().map(|tie| tie.to_string()));
                    let mut notebook = Notebook::open_with(renderers()).await?;
                    notebook.submit(FACTS).await?;
                    for order in orders(&premises) {
                        for (place, defines, asks) in PLACES {
                            // An effect takes no fold in its premises.
                            if (made, place) == ("count", "effect") {
                                continue;
                            }
                            asked += 1;
                            let said = |text: &str| {
                                text.replace('#', &asked.to_string())
                                    .replace('%', &order.join(" "))
                            };
                            let of = async {
                                if !defines.is_empty() {
                                    notebook.submitted(&said(defines)).await?;
                                }
                                if place == "effect" {
                                    for of in ["c:1", "c:2"] {
                                        let sent = format!("(assert (:go/x{asked}! {{:c {of}}}))");
                                        notebook.submitted(&sent).await?;
                                    }
                                }
                                notebook.submitted(&said(asks)).await
                            };
                            let found = match of.await {
                                Ok((rows, _)) if rows.len() == 1 && rows[0].contains("c:1") => {
                                    continue;
                                }
                                Ok((rows, _)) => format!("{rows:?}"),
                                Err(error) => format!("{error:#}").replace('\n', " "),
                            };
                            wrong.push(format!(
                                "{made} | {tie} | {read}{} | {place} | {} | {found}",
                                if apart { " apart" } else { "" },
                                order.join(" "),
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {asked} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// `answers` without the number type a refusal says the premises read.
fn but_for_its_type(answers: &[String]) -> Vec<String> {
    let refused = |answer: &String| {
        let (before, after) = answer.split_once("which its premises read as ")?;
        let (read, after) = after.split_once(", ")?;
        let after = after.replace(&format!("no {read} is"), "no number is");
        Some(format!("{before}{after}"))
    };
    let answers = answers.iter();
    answers
        .map(|answer| refused(answer).unwrap_or_else(|| answer.clone()))
        .collect()
}

/// A number a premise makes and another reads is written as a natural read
/// in its place is: by the same claims, as the same value, and refused for
/// the same reason whatever the order. Read as two types, the refusal names
/// one of them, which need not be the same.
#[dialog_common::test]
async fn it_writes_the_number_as_a_natural_that_is_read() -> Result<()> {
    let mut wrong = Vec::new();
    for read in READ {
        for claim in ["natural", "integer", "float", "any", "text"] {
            let written = async |makes: &[&str]| -> Result<Vec<String>> {
                let mut premises: Vec<String> = makes
                    .iter()
                    .map(|premise| premise.replace('%', "?n"))
                    .collect();
                premises.push(format!("(?c :c/{read} ?n)"));
                let mut found = Vec::new();
                for order in orders(&premises) {
                    let mut notebook = Notebook::open_with(renderers()).await?;
                    notebook.submit(FACTS).await?;
                    let rule = format!(
                        "(concept :out/w :the fm.out/w :as {claim}) (rule (deduce (?c :out/w ?n)) {})",
                        order.join(" ")
                    );
                    found.push(match notebook.submitted(&rule).await {
                        Err(error) => format!("refused: {error:#}"),
                        Ok(_) => {
                            let (rows, _) = notebook.submitted("(?c :out/w ?n)").await?;
                            assert_eq!(rows.len(), 1, "{rule}");
                            rows.join(" ")
                        }
                    });
                }
                found.dedup();
                Ok(found)
            };
            let expected = written(&["(?c :c/k %)"]).await?;
            for (made, makes) in MADE {
                let found = written(makes).await?;
                // One answer in every order, words and all.
                if found.len() != 1 || but_for_its_type(&found) != but_for_its_type(&expected) {
                    wrong.push(format!(
                        "{made} | {read} | {claim} | {found:?}, not {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A standing select, and one of what a rule derives, follow both numbers:
/// a value more takes the count past the stored number, and the row away, and
/// the stored number written anew brings it back.
#[dialog_common::test]
async fn it_follows_a_count_and_the_number_it_equals() -> Result<()> {
    for (read, seven) in [("n", "7"), ("i", "7"), ("f", "7.0"), ("a", "7")] {
        let mut notebook = Notebook::open_with(renderers()).await?;
        notebook.submit(FACTS).await?;
        let premises =
            format!("(?c :c/l ?l) (?c :c/{read} ?n) (?c :c/s* ?each) (?n = (count ?each))");
        notebook
            .submit(&format!(
                "(concept :out/d :the fm.out/d :as text) (rule (deduce (?c :out/d ?l)) {premises})"
            ))
            .await?;
        let live = Live::new(notebook.branch.clone());
        let env = notebook.operator.clone();
        for select in [asking(&premises), "(?c :out/d ?l)".into()] {
            let mut standing = live.standing(notebook.select(&select)?)?;
            let mut rows = Vec::new();
            let first = standing.poll(&env).await?;
            rows.push(first.map(|rows| rows.len()));
            for write in [
                r#"(assert (c:1 :c/s* "more"))"#.to_string(),
                format!("(assert (c:1 :c/{read} {seven}))"),
                format!(
                    r#"(retract (c:1 :c/s* "more")) (assert (c:1 :c/{read} {}))"#,
                    seven.replace('7', "6")
                ),
            ] {
                notebook.submit(&write).await?;
                rows.push(standing.poll(&env).await?.map(|rows| rows.len()));
            }
            // What the last write leaves is one row, as before it.
            assert_eq!(rows[..3], [Some(1), Some(0), Some(1)], "{read}: {select}");
            assert!(
                matches!(rows[3], None | Some(1)),
                "{read}: {select}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A number made is no text, boolean, entity, symbol or bytes: tied to a
/// read of one, however and in whatever order, it is refused at the check.
#[dialog_common::test]
fn it_refuses_a_tie_to_what_is_no_number() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["text", "boolean", "entity", "symbol", "bytes"] {
        let mut analyzer = Analyzer::new()?;
        let claims = format!("{FACTS} (concept :c/other :the fm.c/other :as {kind})");
        let claims = check(&analyzer, &claims);
        assert!(claims.refusals().next().is_none());
        analyzer.applied(&claims);
        for (made, makes) in MADE {
            for (tie, m, b, ties) in TIED {
                let mut premises: Vec<String> = makes
                    .iter()
                    .map(|premise| premise.replace('%', m))
                    .collect();
                premises.push(format!("(?c :c/other {b})"));
                premises.extend(ties.iter().map(|tie| tie.to_string()));
                for order in orders(&premises) {
                    let premises = order.join(" ");
                    for form in [
                        "(query (deduce (my:row :my/row* {:c ?c :l ?l})) (?c :c/l ?l) %)",
                        "(rule (deduce (?c :c/l \"x\")) %)",
                    ] {
                        let checked = check(&analyzer, &form.replace('%', &premises));
                        let refused = checked.refusals().next();
                        let refused = refused.and_then(|refused| refused.refusal.clone());
                        if !matches!(refused, Some(Error::Refused(_) | Error::Mistyped(_))) {
                            wrong.push(format!("{made} | {tie} | {kind} | {form} | {premises}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A length beside a read of `any` is a natural, and is refused where it is
/// written into a claim of another number type, as it is without that read. A
/// rule of that shape an earlier release took, stored here or by a peer, goes
/// on answering and is not set aside.
#[dialog_common::test]
async fn it_keeps_a_stored_rule_that_writes_a_length_into_a_float() -> Result<()> {
    use dialog_corpus::{Changes, Statement as _};

    const CLAIMED: &str = "(concept :o/float :the fm.o/float :as float)";
    // As the release before this one compiled the first form refused below.
    let var = |name: &str, kind: &str| {
        let kind = serde_json::json!({ kind: {} });
        serde_json::json!({ "?": { "name": name, "type": { "type": kind } } })
    };
    let read = |the: &str, name: &str, kind: &str| {
        serde_json::json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": var("this", "entity"), "is": var(name, kind) }
        })
    };
    let rule: dialog_query::DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "?n": { "the": "fm.o/float" } } },
        "when": [
            read("fm.c/z", "?n", "float"),
            read("fm.c/x", "?w", "text"),
            {
                "assert": "text/length",
                "where": { "of": var("?w", "text"), "is": var("?n", "uint") }
            }
        ]
    }))?;

    let mut notebook = Notebook::open_with(renderers()).await?;
    notebook.submit(FACTS).await?;
    notebook.submit(CLAIMED).await?;
    let mut changes = Changes::new();
    rule.clone().assert(&mut changes);
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let (rows, _) = notebook.submit("(?c :o/float ?n)").await?;
    assert_eq!(rows, ["(c:1 :o/float 6.0)"]);
    notebook
        .submit(
            "(concept :aside/cycle :the dialog.rule/quarantined :as any)
             (concept :aside/why :the dialog.rule/invalid :as any)",
        )
        .await?;
    let (aside, _) = notebook
        .submit("(?r :aside/cycle* ?w) (?r :aside/why* ?w)")
        .await?;
    assert!(aside.is_empty(), "{aside:?}");

    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, &format!("{FACTS} {CLAIMED}"));
    analyzer.applied(&claims);
    for beside in ["(?c :c/z ?n)", ""] {
        let new =
            format!("(rule (deduce (?c :o/float ?n)) {beside} (?c :c/x ?w) (?w text-length ?n))");
        let refused = check(&analyzer, &new);
        let refused = refused
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone());
        assert!(
            matches!(refused, Some(Error::Mistyped(_))),
            "{beside}: {refused:?}"
        );
    }
    Ok(())
}

/// A select whose own first fact is one of the premises answers as a rule of
/// them does, in every order that starts with a fact: also where the number
/// divides, and beside a read that may be missing. There what a formula makes
/// or the greatest of a relation is met in its own number type alone, and the
/// check says why. So does it where a greatest divides beside a read of
/// another type, as two reads of claims are no one operand.
#[dialog_common::test]
async fn it_asks_the_same_in_a_select_as_in_a_rule() -> Result<()> {
    let mut wrong = Vec::new();
    for (made, makes) in MADE {
        for read in READ {
            for optional in [false, true] {
                for divides in [false, true] {
                    // A number of no type said is no operand yet.
                    if divides && matches!(read, "a" | "z") {
                        continue;
                    }
                    let value = if optional { "(option ?n)" } else { "?n" };
                    let mut premises: Vec<String> = makes
                        .iter()
                        .map(|premise| premise.replace('%', "?n"))
                        .collect();
                    premises.push(format!("(?c :c/{read} {value})"));
                    if divides {
                        premises.push("({:of 6 :by ?n} math-quotient ?q)".to_string());
                    }
                    let refused = if made != "count" && optional && matches!(read, "i" | "f") {
                        Some("may be missing")
                    } else if made == "greatest" && divides && read != "n" {
                        Some("no one number type")
                    } else {
                        None
                    };
                    let mut notebook = Notebook::open_with(renderers()).await?;
                    notebook.submit(FACTS).await?;
                    for (at, order) in orders(&premises).into_iter().enumerate() {
                        let body = order.join(" ");
                        let rule = format!(
                            "(concept :out/r{at} :the fm.out/r{at} :as text)
                             (rule (deduce (?c :out/r{at} ?l)) (?c :c/l ?l) {body})"
                        );
                        let mut asked = vec![(
                            format!(
                                "(query (deduce (my:row :my/row* [?c ?l])) (?c :c/l ?l) {body})"
                            ),
                            None,
                        )];
                        asked.push((format!("(?c :out/r{at} ?l)"), Some(rule)));
                        // An optional read first is no select yet (#1124).
                        // A greatest read first is that of the select's rows, and one
                        // that is counted is no row of it.
                        let first = order[0].starts_with("(?c :c/")
                            && !order[0].contains("option")
                            && !order[0].contains("(max")
                            && !order[0].contains("?each");
                        if first {
                            asked.push((asking(&body), None));
                        }
                        for (select, rule) in asked {
                            let found = async {
                                if let Some(rule) = &rule {
                                    notebook.submitted(rule).await?;
                                }
                                notebook.submitted(&select).await
                            };
                            let wrongly = match found.await {
                                Ok((rows, _))
                                    if refused.is_none()
                                        && rows.len() == 1
                                        && rows[0].contains("c:1") =>
                                {
                                    continue;
                                }
                                Ok((rows, _)) => format!("{rows:?}"),
                                Err(error) => {
                                    let said = format!("{error:#}").replace('\n', " ");
                                    if refused.is_some_and(|refused| said.contains(refused)) {
                                        continue;
                                    }
                                    said
                                }
                            };
                            let form = rule.unwrap_or(select);
                            wrong.push(format!("{made} | {read} | {form} | {wrongly}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}
