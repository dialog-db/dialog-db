//! A variable tied by `=` to a number no float holds exactly asks, under
//! `unless`, what the number written there asks (#2075): 2^53 + 1 is met by
//! the float nearest it, 2^53, wherever a float stands. A premise outside
//! `unless` types its variables and one under it types none, so the tied
//! variable held the number as written, which no float equals, and the
//! `unless` left nothing out.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (concept :a/f :the xyz.a/f :as float)
    (concept :a/n :the xyz.a/n :as natural)
    (concept :a/t :the xyz.a/t :as text)
    (concept :o/v :the xyz.o/v :as any)";

/// Reads each number of a subject, by the type of its claim.
const READS: &str = "(?p :a/t ?x) (?p :a/f ?y) (?p :a/n ?n)";

/// Each subject's float, natural and text.
const FACTS: [(&str, &str, &str); 5] = [
    ("t:beyond", "9007199254740992.0", "9007199254740993"),
    ("t:edge", "9007199254740992.0", "9007199254740992"),
    ("t:whole", "1.0", "1"),
    ("t:tenth", "0.1", "7"),
    ("t:quarter", "0.25", "8"),
];

/// Premises that `?r` is given to, tied to a number: the number, the
/// premise, and the subjects it holds of, which `unless` leaves out.
const PREMISES: [(&str, &str, &[&str]); 15] = [
    (
        "9007199254740993",
        "(?x float-parse ?r)",
        &["t:beyond", "t:edge"],
    ),
    ("9007199254740993", "(?r = ?y)", &["t:beyond", "t:edge"]),
    ("9007199254740993", "(?y = ?r)", &["t:beyond", "t:edge"]),
    ("9007199254740993", "(?p :a/f ?r)", &["t:beyond", "t:edge"]),
    (
        "9007199254740993",
        "({:of ?y :with 0.0} math-sum ?r)",
        &["t:beyond", "t:edge"],
    ),
    // A sum of written numbers alone is exact, and `0.0` is `0` (#2344): it is
    // the number itself, which no float is.
    ("9007199254740993", "({:of ?r :with 0.0} math-sum ?y)", &[]),
    (
        "9007199254740993",
        "({:of ?n :by 1} math-quotient ?r)",
        &["t:beyond", "t:edge"],
    ),
    // A natural holds it, so there it is met exactly.
    ("9007199254740993", "(?n = ?r)", &["t:beyond"]),
    ("9007199254740993", "(?p :a/n ?r)", &["t:beyond"]),
    (
        "9007199254740993",
        "({:of ?n :with 0} math-sum ?r)",
        &["t:beyond"],
    ),
    // Numbers a float holds, or reads as the one written.
    (
        "9007199254740992",
        "(?x float-parse ?r)",
        &["t:beyond", "t:edge"],
    ),
    ("1", "(?p :a/f ?r)", &["t:whole"]),
    ("1.0", "(?x float-parse ?r)", &["t:whole"]),
    ("0.1", "(?x float-parse ?r)", &["t:tenth"]),
    ("0.1", "(?r = ?y)", &["t:tenth"]),
];

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect()
}

/// The subjects `text` answers, or what refuses it.
async fn said(notebook: &mut Notebook, text: &str) -> Result<BTreeSet<String>, String> {
    let (rows, said) = notebook
        .submit(text)
        .await
        .map_err(|error| format!("{error:#}"))?;
    match said.iter().find_map(|said| said.refusal.as_ref()) {
        Some(refusal) => Err(refusal.to_string()),
        None => Ok(subjects(&rows)),
    }
}

/// The subjects `rule` concludes of [`FACTS`], stored before they are, or
/// those a select of `body` finds, or what refuses either.
async fn answered(rule: Option<&str>, body: &str) -> Result<Result<BTreeSet<String>, String>> {
    let mut notebook = Notebook::open().await?;
    let facts: String = FACTS
        .iter()
        .map(|(subject, float, natural)| {
            format!(
                "(assert ({subject} :a/f {float})) (assert ({subject} :a/n {natural})) \
                 (assert ({subject} :a/t \"{float}\"))"
            )
        })
        .collect();
    let mut found = Ok(BTreeSet::new());
    for text in [
        CLAIMS,
        rule.unwrap_or_default(),
        &facts,
        &match rule {
            Some(_) => "(select (?p :o/v ?o))".to_string(),
            None => asking(body),
        },
    ] {
        if text.is_empty() {
            continue;
        }
        found = said(&mut notebook, text).await;
        if found.is_err() {
            break;
        }
    }
    Ok(found)
}

/// Each spelling of the tie and the `unless`, both ways round, and through
/// a second variable.
fn bodies(number: &str, premise: &str) -> Vec<String> {
    let unless = format!("(unless {premise})");
    [
        format!("(?r = {number})"),
        format!("({number} = ?r)"),
        format!("(?r = ?q) (?q = {number})"),
        format!("(?q = {number}) (?q = ?r)"),
    ]
    .iter()
    .flat_map(|tie| {
        [
            format!("{READS} {tie} {unless}"),
            format!("{READS} {unless} {tie}"),
            format!("{tie} {unless} {READS}"),
        ]
    })
    .collect()
}

/// A rule stored before any fact is, and a select, leave out exactly the
/// subjects the premise holds of; so does a rule that concludes the tied
/// number itself. A whole number says the same with a point (#2169).
#[dialog_common::test]
async fn it_asks_under_unless_for_the_number_as_written_there() -> Result<()> {
    let mut wrong = Vec::new();
    let mut asked: Vec<(String, &str, &[&str])> = Vec::new();
    for (number, premise, held) in PREMISES {
        asked.push((number.to_string(), premise, held));
        if !number.contains('.') {
            asked.push((format!("{number}.0"), premise, held));
        }
    }
    for (number, premise, held) in asked {
        let expected: BTreeSet<String> = FACTS
            .iter()
            .map(|(subject, ..)| subject.to_string())
            .filter(|subject| !held.contains(&subject.as_str()))
            .collect();
        for body in bodies(&number, premise) {
            for (word, rule) in [
                ("select", None),
                (
                    "assert",
                    Some(format!("(rule (deduce (?p :o/v 1)) {body})")),
                ),
                (
                    "deduce",
                    Some(format!(
                        "(deduce {{:when #{{{body}}} :assert #{{(?p :o/v ?r)}}}})"
                    )),
                ),
            ] {
                // A select begins with a premise that names its subject.
                if word == "select" && !body.starts_with(READS) {
                    continue;
                }
                // A select and an `assert` are lowered with the number in the
                // variable's place, and are refused as one written there is:
                // the engine takes no whole number for what `float-parse` gives.
                if word != "deduce" && !number.contains('.') && premise.contains("float-parse") {
                    continue;
                }
                match answered(rule.as_deref(), &body).await? {
                    Ok(found) if found == expected => {}
                    other => wrong.push(format!("{word} {body}: {other:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
