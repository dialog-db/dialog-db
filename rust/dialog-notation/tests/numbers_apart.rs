//! Every read of a variable gives a number in its own way, and what a premise
//! makes, or the head types, is one more way (#1807): a stored `3.5` read as
//! `any` is not the 3 that a length or a count is.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;
use std::collections::BTreeMap;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// `b:N` holds the number at N of [`STORED`] under each relation of a type,
/// a text of three and three values.
const CLAIMS: &str = r#"
(concept :b/any :the fm.b/any :as any) (concept :b/natural :the fm.b/natural :as natural)
(concept :b/integer :the fm.b/integer :as integer) (concept :b/float :the fm.b/float :as float)
(concept :b/natural8 :the fm.b/natural8 :as natural8)
(concept :b/word :the fm.b/word :as text) (concept :b/s :the fm.b/s :as text)
(concept :b/two :the fm.b/two :as any)"#;

const TYPES: [&str; 5] = ["any", "natural", "integer", "float", "natural8"];

/// A number, and whether it is the 3 it is met with.
const STORED: [(&str, bool); 5] = [
    ("3", true),
    ("3.0", true),
    ("3.5", false),
    ("4", false),
    ("2.5", false),
];

/// `premises` in every order.
fn orders(premises: &[String]) -> Vec<Vec<String>> {
    if premises.len() < 2 {
        return vec![premises.to_vec()];
    }
    let mut found = Vec::new();
    for at in 0..premises.len() {
        let mut rest = premises.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first.clone());
            found.push(order);
        }
    }
    found
}

/// `body` in a rule that writes `?n` into a claim of type `head`, or as a
/// select where `head` is `None`: each subject and the number it has.
async fn concluded(
    notebook: &mut Notebook,
    at: usize,
    head: Option<&str>,
    body: &str,
) -> Result<BTreeMap<usize, String>> {
    let rows = match head {
        None => notebook.submitted(&asking(body)).await?.0,
        Some(head) => {
            let rule = format!(
                "(concept :o/x{at} :the fm.o/x{at} :as {head}) (rule (deduce (?b :o/x{at} ?n)) {body})"
            );
            notebook.submitted(&rule).await?;
            let asked = format!("(select (?b :o/x{at} ?n))");
            notebook.submitted(&asked).await?.0
        }
    };
    rows.iter()
        .map(|row| {
            let subject = row
                .split("b:")
                .nth(1)
                .and_then(|rest| rest.split(' ').next());
            let subject = subject
                .context("no subject")?
                .trim_end_matches([')', ']'])
                .parse()?;
            let number = match head {
                None => String::new(),
                Some(_) => row
                    .rsplit(' ')
                    .next()
                    .unwrap_or_default()
                    .trim_end_matches([')', ']'])
                    .into(),
            };
            Ok((subject, number))
        })
        .collect()
}

/// A length, a count, a stored 3 and one tied by `=`, beside a read of each
/// type that is there, may be missing or is under `unless`, in every order,
/// selected and written into claims of four types: the two meet where the
/// stored number is the 3, whatever type it is written into.
#[dialog_common::test]
async fn it_meets_numbers_as_stored_whatever_type_they_are_written_into() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for (at, (stored, is)) in STORED.iter().enumerate() {
        for of in TYPES {
            // A claim of whole numbers takes no other.
            if *is || of == "any" || of == "float" || !stored.contains(".5") {
                let fact = format!("(assert (b:{at} :b/{of} {stored}))");
                notebook.submit(&fact).await?;
            }
        }
        notebook
            .submit(&format!(
                "(assert (b:{at} :b/two 3 :b/word \"abc\")) (assert (b:{at} :b/s* \"u\")) \
                 (assert (b:{at} :b/s* \"v\")) (assert (b:{at} :b/s* \"w\"))"
            ))
            .await?;
    }
    let mut at = 0;
    let mut wrong = Vec::new();
    for makes in [
        vec!["(?b :b/word ?w)", "(?w text-length ?n)"],
        vec!["(?b :b/s* ?each)", "(?n = (count ?each))"],
        vec!["(?b :b/two ?n)"],
        vec!["(?b :b/two ?m)", "(?m = ?n)"],
    ] {
        for of in TYPES {
            for (read, met) in [
                (format!("(?b :b/{of} ?n)"), true),
                (format!("(?b :b/{of} (option ?n))"), true),
                (format!("(unless (?b :b/{of} ?n))"), false),
            ] {
                let mut premises: Vec<String> = makes.iter().map(|p| p.to_string()).collect();
                // Nothing says which `?b` is beside an option of `any` or an
                // `unless`, but what a count is made of. What does stands last
                // in every order, since it reads no number.
                let optional = read.contains("option") || read.contains("unless");
                let counts = makes.iter().any(|makes| makes.contains("count"));
                let which = match optional && counts {
                    true => " (?b :b/word _)",
                    false => "",
                };
                premises.push(read);
                for head in [None, Some("any"), Some("integer"), Some("natural")] {
                    for order in orders(&premises) {
                        at += 1;
                        let body = order.join(" ") + which;
                        let number = head.map(|_| "3").unwrap_or_default();
                        let expected: BTreeMap<usize, String> = (0..STORED.len())
                            .filter(|at| STORED[*at].1 == met)
                            .map(|at| (at, number.to_string()))
                            .collect();
                        match concluded(&mut notebook, at, head, &body).await {
                            Ok(found) if found == expected => {}
                            Ok(found) => wrong.push(format!("{head:?}: {body}: {found:?}")),
                            // A select wants what a premise needs before it,
                            // and no value of a float claim, nor of a whole
                            // one beside an option, is known to be the type.
                            Err(_) if head.is_none() || of != "any" => {}
                            Err(refused) => wrong.push(format!("{head:?}: {body}: {refused:#}")),
                        }
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Two reads of `any` that hold one number meet, and the claim they are
/// written into then sees it through its type: a stored 3.5 is the integer 3.
#[dialog_common::test]
async fn it_sees_the_number_two_reads_meet_in_through_the_claim() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (b:0 :b/any 3.5 :b/two 3.5)) (assert (b:1 :b/any 3.5 :b/two 3))")
        .await?;
    let body = "(?b :b/any ?n) (?b :b/two ?n)";
    for (at, (head, number)) in [
        ("integer", "3"),
        ("natural", "3"),
        ("any", "3.5"),
        ("float", "3.5"),
    ]
    .into_iter()
    .enumerate()
    {
        let found = concluded(&mut notebook, at, Some(head), body).await?;
        assert_eq!(found, BTreeMap::from([(0, number.to_string())]), "{head}");
        // So does a member of a record, read back as stored.
        for (made, kind, stored) in [
            ("{:a ?n}", "{:a %}", "{:a %}"),
            ("{:a ?n :b [1 ?m]}", "{:a % :b any}", "{:a % :b [1 3.5]}"),
            ("{:a (option ?n)}", "{:a (option %)}", "{:a %}"),
        ] {
            let body = format!("{body} (?b :b/any ?m)");
            let (relation, kind) = (format!("r{at}{}", made.len()), kind.replace('%', head));
            let rule = format!(
                "(concept :r/{relation} :the fm.r/{relation} :as {kind})
                 (concept :raw/{relation} :the fm.r/{relation} :as any)
                 (rule (deduce (?b :r/{relation} {made})) {body})"
            );
            notebook.submit(&rule).await?;
            let every = format!("(select (?b :raw/{relation} ?v))");
            let rows = notebook.submit(&every).await?.0;
            let stored = stored.replace('%', number);
            assert_eq!(rows, [format!("(b:0 :raw/{relation} {stored})")], "{head}");
        }
    }
    Ok(())
}

/// A rule that reads the relation it writes, a round after another, compares as
/// one that does not: the integer 3 of the subject before, itself written for a
/// 3.5, meets a stored 3 and 3.0, and no 3.5.
#[dialog_common::test]
async fn it_meets_by_value_in_every_round_of_a_loop() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :b/next :the fm.b/next :as entity) \
             (assert (b:0 :b/any 3.5 :b/two 3.5 :b/next b:1)) \
             (assert (b:1 :b/any 3 :b/next b:2)) (assert (b:2 :b/any 3.0 :b/next b:3)) \
             (assert (b:3 :b/any 3.5 :b/two 3 :b/next b:4)) (assert (b:4 :b/any 3))",
        )
        .await?;
    let body = [
        "(?a :o/n* ?n)".to_string(),
        "(?a :b/next ?b)".into(),
        "(?b :b/any ?n)".into(),
    ];
    for (at, order) in orders(&body).into_iter().enumerate() {
        let order = order.join(" ").replace(":o/n*", &format!(":o/n{at}*"));
        notebook
            .submit(&format!(
                "(concept :o/n{at} :the fm.o/n{at} :as integer)
                 (rule (deduce (?b :o/n{at}* ?n)) (?b :b/any ?n) (?b :b/two ?n))
                 (rule (deduce (?b :o/n{at}* ?n)) {order})"
            ))
            .await?;
        let asked = format!("(select (?b :o/n{at}* ?n))");
        let mut rows = notebook.submit(&asked).await?.0;
        rows.sort();
        assert_eq!(
            rows,
            [0, 1, 2].map(|b| format!("(b:{b} :o/n{at}* 3)")),
            "{order}"
        );
    }
    Ok(())
}

/// What is no number is never written into a claim of one, and a number is
/// written as the claim sees it, however many premises give the variable, one
/// of them under `unless`, by a rule and by an effect, as a value and as a
/// member of a record. Read back through a claim of `any`, which says what is
/// stored.
#[dialog_common::test]
async fn it_writes_no_text_into_a_claim_of_a_number() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :b/go :the fm.b/go :as entity) \
             (assert (b:0 :b/any \"3\" :b/two \"3\")) (assert (b:1 :b/any 3.5 :b/two 3.5)) \
             (assert (b:2 :b/any true :b/two true))",
        )
        .await?;
    let bodies = [
        "(?b :b/any ?n)",
        "(?b :b/any ?n) (?b :b/two ?n)",
        "(?b :b/any ?n) (unless (?b :b/float ?n))",
        "(?b :b/any ?m) (?n = ?m) (?b :b/two ?m)",
    ];
    for (at, body) in bodies.into_iter().enumerate() {
        notebook
            .submit(&format!(
                "(concept :d/x{at} :the fm.d/x{at} :as integer) (concept :raw/d{at} :the fm.d/x{at} :as any)
                 (concept :e/x{at} :the fm.e/x{at} :as integer) (concept :raw/e{at} :the fm.e/x{at} :as any)
                 (concept :r/x{at} :the fm.r/x{at} :as {{:a integer :b text}}) (concept :raw/r{at} :the fm.r/x{at} :as any)"
            ))
            .await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?b :d/x{at} ?n)) {body})
                 (rule (deduce (?b :r/x{at} {{:a ?n :b \"x\"}})) {body})
                 (rule (_ :b/go! ?b) @name :app.write/x{at} {body} (assert (?b :e/x{at} ?n)))"
            ))
            .await?;
    }
    for at in 0..3 {
        notebook
            .submit(&format!("(assert (:b/go! b:{at}))"))
            .await?;
    }
    for (at, body) in bodies.into_iter().enumerate() {
        for (raw, stored) in [
            (format!(":raw/d{at}"), "3"),
            (format!(":raw/r{at}"), "{:a 3 :b \"x\"}"),
            (format!(":raw/e{at}"), "3"),
        ] {
            let rows = notebook.submit(&format!("(select (?b {raw} ?v))")).await?.0;
            assert_eq!(rows, [format!("(b:1 {raw} {stored})")], "{body}");
        }
    }
    Ok(())
}

/// What a rule concludes is the same however it is asked: for every row, for
/// one number, by a live query that hears of one read after another, of
/// another entity than the rule's, and by an effect that one of the reads
/// sets off. Each binds a variable of the premises from outside them.
#[dialog_common::test]
async fn it_concludes_alike_however_it_is_asked() -> Result<()> {
    let bodies = [
        "(?b :b/any ?n) (?b :b/two ?n)",
        "(?b :b/any ?n) (?b :b/two ?m) (?m = ?n)",
        "(?b :b/any ?n) (unless (?b :b/word \"no\")) (?b :b/two ?n)",
    ];
    for (body, (head, number)) in bodies
        .iter()
        .flat_map(|body| [("integer", "3"), ("natural", "3"), ("any", "3.5")].map(|to| (*body, to)))
    {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(concept :q/at :the fm.q/at :as entity) (concept :o/out :the fm.o/out :as {head}) \
                 (concept :o/by :the fm.o/by :as {head}) (concept :e/out :the fm.e/out :as {head}) \
                 (rule (deduce (?b :o/out ?n)) {body}) \
                 (rule (deduce (?q :o/by ?n)) (?q :q/at ?b) {body}) \
                 (rule (?b :b/two ?n) @name :app.write/out (?b :b/any ?n) \
                   (unless (?b :e/out _)) (assert (?b :e/out ?n))) \
                 (assert (q:0 :q/at b:0)) (assert (q:1 :q/at b:1))"
            ))
            .await?;
        let every = "(select (?q :o/by ?n))";
        let query = notebook.select(every)?;
        let mut standing = Live::new(notebook.branch.clone()).standing(&query)?;
        standing.poll(&notebook.operator).await?;
        let mut held: Vec<String> = Vec::new();
        let row = |of: &str, relation: &str| format!("({of} {relation} {number})");
        let steps: [(&str, &[&str]); 6] = [
            ("(assert (b:0 :b/any 3.5))", &[]),
            ("(assert (b:0 :b/two 3.5))", &["q:0"]),
            ("(assert (b:1 :b/two 3))", &["q:0"]),
            ("(assert (b:1 :b/any 3.5))", &["q:0"]),
            ("(assert (b:1 :b/two 3.5))", &["q:0", "q:1"]),
            ("(assert (b:0 :b/two 3))", &["q:1"]),
        ];
        for (step, there) in steps {
            notebook.submit(step).await?;
            let expected: Vec<String> = there.iter().map(|of| row(of, ":o/by")).collect();
            let mut anew = notebook.submitted(every).await?.0;
            anew.sort();
            assert_eq!(anew, expected, "{head}: {body} after {step}");
            if let Some(answers) = standing.poll(&notebook.operator).await? {
                held = answers.iter().map(ToString::to_string).collect();
                held.sort();
            }
            assert_eq!(held, expected, "live, {head}: {body} after {step}");
        }
        for (asked, expected) in [
            (
                format!("(select (?b :o/out {number}))"),
                vec![row("b:1", ":o/out")],
            ),
            (
                format!("(select (b:1 :o/out {number}))"),
                vec![row("b:1", ":o/out")],
            ),
            ("(select (?b :o/out 4))".to_string(), vec![]),
            (
                format!("(select (?q :o/by {number}))"),
                vec![row("q:1", ":o/by")],
            ),
        ] {
            assert_eq!(
                notebook.submitted(&asked).await?.0,
                expected,
                "{head}: {body}, {asked}"
            );
        }
        let mut written = notebook.submitted("(select (?b :e/out ?n))").await?.0;
        written.sort();
        let effects = [row("b:0", ":e/out"), row("b:1", ":e/out")];
        assert_eq!(written, effects, "effect, {head}");
    }
    Ok(())
}
