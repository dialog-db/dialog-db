//! A number a premise makes, a count or a length, equals a stored number of
//! the same value, whatever type reads it (#1440): tied to it by one
//! variable, one `=` or several, in every place premises stand and in every
//! order of them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::{Notebook, renderers};

/// `c:1` has six values, a text of six, a greatest number of six and each
/// number six. `c:2` has two
/// values, a text of two and each number three.
const FACTS: &str = r#"
(claim (:c/n natural) :fm.c/n) (claim (:c/i integer) :fm.c/i)
(claim (:c/j integer8) :fm.c/j) (claim (:c/f float) :fm.c/f)
(claim (:c/g float32) :fm.c/g) (claim (:c/a any) :fm.c/a) (claim (:c/z any) :fm.c/z)
(claim (:c/l text) :fm.c/l) (claim (:c/x text) :fm.c/x) (claim (:c/s* text) :fm.c/s)
(claim (:c/u entity) :fm.c/u) (claim (:c/m* natural) :fm.c/m)
(claim (:c/k natural) :fm.c/k) (assert (c:1 :c/k 6)) (assert (c:2 :c/k 2))
(assert (c:1 :c/m* 6)) (assert (c:1 :c/m* 2)) (assert (c:2 :c/m* 2))
(assert (c:1 :c/n 6 :c/i 6 :c/j 6 :c/f 6.0 :c/g 6.0 :c/a 6 :c/z 6.0 :c/l "one" :c/x "abcdef" :c/u c:1))
(assert (c:1 :c/s* "u")) (assert (c:1 :c/s* "v")) (assert (c:1 :c/s* "w"))
(assert (c:1 :c/s* "x")) (assert (c:1 :c/s* "y")) (assert (c:1 :c/s* "z"))
(assert (c:2 :c/n 3 :c/i 3 :c/j 3 :c/f 3.0 :c/g 3.0 :c/a 3 :c/z 3.0 :c/l "two" :c/x "ab" :c/u c:2))
(assert (c:2 :c/s* "u")) (assert (c:2 :c/s* "v"))"#;

/// What makes a number, into `%`.
const MADE: [(&str, &[&str]); 3] = [
    ("count", &["(?c :c/s* (count %))"]),
    ("greatest", &["(?c :c/m* (max %))"]),
    ("length", &["(?c :c/x ?w)", "(?w text/length %)"]),
];

/// The relation of each number type a stored number is read through.
const READ: [&str; 7] = ["n", "i", "j", "f", "g", "a", "z"];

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
    ("select", "", "(select (?c :c/l ?l) %)"),
    (
        "deduce",
        "(claim (:out/d# text) :fm.out/d#) (deduce (?c :out/d# ?l) (?c :c/l ?l) %)",
        "(select (?c :out/d# ?l))",
    ),
    (
        "concept",
        "(concept (?c :out/c# {:l ?l}) (?c :c/l ?l) %)",
        "(select (?c :out/c# {:l ?l}))",
    ),
    (
        "page",
        "(view/html (?c :out/p# [:p ?l]) (?c :c/l ?l) %)",
        "(select (?c :out/p# ?h))",
    ),
    (
        "effect",
        "(claim (:out/e# text) :fm.out/e#) (claim (:go/x# {:c entity}) :fm.go/x#)
         (effect (?g :go/x#! {:c ?c}) @name :app.go/x# (?c :c/l ?l) % (assert (?c :out/e# ?l)))",
        "(select (?c :out/e# ?l))",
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

/// A number a premise makes and another reads is written as a natural read
/// in its place is: by the same claims, as the same value, and refused in the
/// same words.
#[dialog_common::test]
async fn it_writes_the_number_as_a_natural_that_is_read() -> Result<()> {
    let mut wrong = Vec::new();
    for read in READ {
        for claim in ["natural", "integer", "float", "float32", "any", "text"] {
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
                        "(claim (:out/w {claim}) :fm.out/w) (deduce (?c :out/w ?n) {})",
                        order.join(" ")
                    );
                    found.push(match notebook.submitted(&rule).await {
                        Err(error) => format!("refused: {error:#}"),
                        Ok(_) => {
                            let (rows, _) = notebook.submitted("(select (?c :out/w ?n))").await?;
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
                if found != expected {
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

/// A number made is no text, boolean, entity, symbol or bytes: tied to a
/// read of one, however and in whatever order, it is refused at the check.
#[dialog_common::test]
fn it_refuses_a_tie_to_what_is_no_number() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["text", "boolean", "entity", "symbol", "bytes"] {
        let mut analyzer = Analyzer::new()?;
        let claims = format!("{FACTS} (claim (:c/other {kind}) :fm.c/other)");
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
                    for form in ["(select (?c :c/l ?l) %)", "(deduce (?c :c/l \"x\") %)"] {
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
