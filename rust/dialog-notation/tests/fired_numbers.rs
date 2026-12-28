//! An effect fires on a number as a rule of the same body reads it: where
//! the claim its head reads is of a type that reads the number stored as
//! another, the effect writes what the rule concludes (#1120).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The head an effect fires by, the rest of its body, and what it writes.
const BODIES: [(&str, &str, &str); 8] = [
    ("(?x :a/n* ?v)", "", "?v"),
    ("(?x :a/n* _)", "", "true"),
    ("(?x :a/one ?v)", "", "?v"),
    ("(?x :a/n* ?v)", "(?v > 1)", "?v"),
    ("(?x :a/n* ?v)", "(?x :b/n* ?v)", "?v"),
    ("(?x :a/n* ?v)", "(?x :b/any* ?v)", "?v"),
    ("(?x :a/one ?v)", "(?x :b/one ?w)", "[?v ?w]"),
    ("(?x :a/n* 2)", "", "true"),
];

/// What each document of `commits` leaves to be read of `body`: by a rule,
/// and written by an `induce` that fires on the head alone and by one that
/// fires on all it reads. An effect does not take back what it wrote, so the rows of the
/// rule after every commit are the ones to compare.
async fn written(
    claim: &str,
    body: (&str, &str, &str),
    commits: &[String],
) -> Result<[Vec<String>; 3]> {
    let (head, rest, value) = body;
    let on = head.split_whitespace().nth(1).unwrap_or_default();
    let mut notebook = Notebook::open().await?;
    for line in [
        format!(
            "(concept :a/n :the eg.a/n :as {claim}) (concept :a/raw :the eg.a/n :as any)
             (concept :a/one :the eg.a/one :as {claim}) (concept :a/rawone :the eg.a/one :as any)
             (concept :b/n :the eg.b/n :as {claim}) (concept :b/any :the eg.b/n :as any)
             (concept :b/one :the eg.b/one :as {claim}) (concept :b/rawone :the eg.b/one :as any)
             (concept :o/rule :the eg.o/rule :as any) (concept :o/effect :the eg.o/effect :as any)
             (concept :o/induce :the eg.o/induce :as any)"
        ),
        format!("(rule (deduce (?x :o/rule* {value})) {head} {rest})"),
        format!(
            "(induce {{:on {on} :when #{{{head} {rest} (?written = {value}) (unless (?x :o/effect* ?written))}}
                :assert #{{(?x :o/effect* {value})}}}}
               @name :ef.x/e)"
        ),
        format!("(induce {{:when #{{{head} {rest}}} :assert #{{(?x :o/induce* {value})}}}})"),
    ] {
        notebook.submit(&line).await?;
    }
    // A number is one however it is spelled: a rule's 2.0 is stored and read
    // back through `any` as 2.
    let plain = |row: String| {
        row.replace(".0)", ")")
            .replace(".0]", "]")
            .replace(".0 ", " ")
    };
    let said = |rows: Vec<String>, form: &str| {
        let mut rows: Vec<String> = (rows.into_iter())
            .map(|row| plain(row.replace(&format!(":o/{form}*"), ":o/rule*")))
            .collect();
        rows.sort();
        rows
    };
    let mut concluded = std::collections::BTreeSet::new();
    for commit in commits {
        notebook.submit(commit).await?;
        concluded.extend(said(
            notebook.submit("(select (?x :o/rule* ?v))").await?.0,
            "rule",
        ));
    }
    let effect = notebook.submit("(select (?x :o/effect* ?v))").await?.0;
    let induce = notebook.submit("(select (?x :o/induce* ?v))").await?.0;
    Ok([
        concluded.into_iter().collect(),
        said(effect, "effect"),
        said(induce, "induce"),
    ])
}

/// The number written alone, after another, and beside a second field.
#[dialog_common::test]
async fn it_fires_on_the_number_its_heads_type_reads() -> Result<()> {
    let mut wrong = Vec::new();
    let mut rows = 0;
    for (claim, numbers) in [
        ("integer", ["2.5", "2.0", "-2.5"]),
        ("natural", ["2.5", "2.0", "-2.5"]),
        ("float", ["9007199254740993", "2", "2.5"]),
        ("any", ["2.5", "2.0", "2"]),
    ] {
        for number in numbers {
            let both = format!(
                "(assert (s:1 :a/raw* {number})) (assert (s:1 :b/any* {number}))
                 (assert (s:1 :a/rawone {number})) (assert (s:1 :b/rawone {number}))"
            );
            let one = "(assert (s:1 :a/raw* 1)) (assert (s:1 :b/any* 1))
                       (assert (s:1 :a/rawone 1)) (assert (s:1 :b/rawone 1))";
            let second =
                format!("(assert (s:1 :b/any* {number})) (assert (s:1 :b/rawone {number}))");
            let first =
                format!("(assert (s:1 :a/raw* {number})) (assert (s:1 :a/rawone {number}))");
            for commits in [
                vec![both.clone()],
                vec![one.to_string(), both.clone()],
                vec![second.clone(), first.clone()],
            ] {
                for body in BODIES {
                    let [rule, effect, induce] = written(claim, body, &commits).await?;
                    rows += rule.len();
                    if rule != effect || rule != induce {
                        wrong.push(format!(
                            "{claim} {number} {body:?} over {} commits: rule {rule:?}, effect {effect:?}, induce {induce:?}",
                            commits.len()
                        ));
                    }
                }
            }
        }
    }
    // That the bodies are asked at all: 292 rows today. The body that joins
    // `:b/any` finds only the numbers that both hold as one (#1081). Fewer
    // rows than this means a body no longer answers: a fault to look for, not
    // a number to lower.
    assert!(rows > 280, "the bodies answer something: {rows}");
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
