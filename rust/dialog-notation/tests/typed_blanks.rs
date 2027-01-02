//! A type written on `_` in the fact a select reports is that type on a
//! variable the select does not name: the select answers as it does with
//! the variable written, whether other premises follow or not (#1451).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :m/a :the xyz.m/a :as any)
    (concept :m/b :the xyz.m/b :as any)
    (concept :m/one :the xyz.m/one :as any)
    (concept :m/s :the xyz.m/s :as #[:a :b])
    (concept :m/r :the xyz.m/r :as {:v any})
    (concept :m/e :the xyz.m.e :as {keyword any})";

const FACTS: &str = "(assert (t:1 :m/a* \"x\")) (assert (t:1 :m/a* :a))
    (assert (t:1 :m/a* 5)) (assert (t:2 :m/a* 7))
    (assert (t:1 :m/b* 1)) (assert (t:2 :m/b* 2))
    (assert (t:1 :m/one \"x\")) (assert (t:1 :m/s :a))
    (assert (t:1 :m/r* {:v \"x\"})) (assert (t:2 :m/r* {:v 3}))
    (assert (t:1 :m/e* {:k \"x\"})) (assert (t:2 :m/e* {:k 3}))";

/// Facts with a type on a `_`, and the entities they hold of.
const TYPED: [(&str, &[&str]); 16] = [
    ("(?x :m/a* (text _))", &["t:1"]),
    ("(?x :m/a* (keyword _))", &["t:1"]),
    ("(?x :m/a* (integer _))", &["t:1", "t:2"]),
    ("(?x :m/a* (any _))", &["t:1", "t:2"]),
    ("(?x :m/a* (boolean _))", &[]),
    ("(?x :m/a* (#[:a] _))", &["t:1"]),
    ("(?x :m/a* (#[:b] _))", &[]),
    ("(?x :m/one (text _))", &["t:1"]),
    ("(?x :m/s (#[:a] _))", &["t:1"]),
    ("(?x :m/r* {:v (text _)})", &["t:1"]),
    ("(?x :m/e* {:k (text _)})", &["t:1"]),
    ("(?x :m/e* {_ (text _)})", &["t:1"]),
    ("(?x :m/e* {?k (integer _)})", &["t:2"]),
    ("(?x :m/a* (text _) :m/one (text _))", &["t:1"]),
    ("(?x :m/a* (integer _) :m/e* {:k (integer _)})", &["t:2"]),
    ("(?x :m/a* (integer _) :m/one (#[:a] _))", &[]),
];

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// The rows `text` answers.
async fn rows(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// The entity of each row, once.
fn entities(rows: &[String]) -> Vec<&str> {
    let mut found: Vec<&str> = rows
        .iter()
        .filter_map(|row| row.trim_matches(['(', '[', ']']).split(' ').next())
        .collect();
    found.sort_unstable();
    found.dedup();
    found
}

/// `fact` with each `(word _)` in it holding a variable of its own.
fn named(fact: &str) -> String {
    let mut parts = fact.split(" _)");
    let mut written = parts.next().unwrap_or_default().to_string();
    for (at, part) in parts.enumerate() {
        written.push_str(&format!(" ?w{at}){part}"));
    }
    written
}

/// Reported alone, before another premise and after it, a typed `_`
/// holds of the entities it matches, and reported says the rows a
/// variable there says.
#[dialog_common::test]
async fn it_answers_a_typed_blank_wherever_it_is_written() -> Result<()> {
    let mut notebook = notebook().await?;
    for (fact, expected) in TYPED {
        let variable = named(fact);
        for after in ["", " (?x :m/b* ?v)"] {
            // Beside another premise a select says what to show.
            let asking = |fact: &str| match after {
                "" => format!("{fact}"),
                _ => format!("(query (deduce (my:row :my/row* [?x])) {fact}{after})"),
            };
            let blank = rows(&mut notebook, &asking(fact)).await?;
            assert_eq!(entities(&blank), expected, "{fact}{after}");
            let written = rows(&mut notebook, &asking(&variable)).await?;
            assert_eq!(blank, written, "{fact}{after} beside {variable}{after}");
        }
        let second = rows(
            &mut notebook,
            &format!("(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) {fact})"),
        )
        .await?;
        assert_eq!(entities(&second), expected, "{fact} second");
    }
    Ok(())
}

/// A listing types the value of any relation of a fact that says several,
/// whichever is written first.
#[dialog_common::test]
async fn it_reads_a_listing_in_any_relation_of_a_fact() -> Result<()> {
    let mut notebook = notebook().await?;
    for held in ["_", "?w"] {
        for (fact, swapped) in [
            (
                format!("(?x :m/s (#[:a] {held}) :m/b* ?v)"),
                format!("(?x :m/b* ?v :m/s (#[:a] {held}))"),
            ),
            (
                format!("(?x :m/s (option (#[:a] {held})) :m/b* ?v)"),
                format!("(?x :m/b* ?v :m/s (option (#[:a] {held})))"),
            ),
        ] {
            let first = rows(
                &mut notebook,
                &format!("(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) {fact})"),
            )
            .await?;
            let second = rows(
                &mut notebook,
                &format!("(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) {swapped})"),
            )
            .await?;
            assert!(!first.is_empty(), "{fact}");
            assert_eq!(first, second, "{fact} beside {swapped}");
        }
    }
    Ok(())
}

/// What `unless` leaves out of a typed `_` is what the select of it
/// answers.
#[dialog_common::test]
async fn it_leaves_out_what_a_typed_blank_matches() -> Result<()> {
    let mut notebook = notebook().await?;
    for (fact, expected) in TYPED {
        // A key in `unless` is bound by another premise or written out,
        // and a fact of several relations there is read as each of them.
        if fact.contains("{?k") || fact.contains("{_") || fact.matches(" :m/").count() > 1 {
            continue;
        }
        let (rule, unless) = asking::unless(fact, &["?x"]);
        notebook.submit(&rule).await?;
        let text = format!("(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) {unless})");
        let left: Vec<&str> = ["t:1", "t:2"]
            .into_iter()
            .filter(|entity| !expected.contains(entity))
            .collect();
        let answered = rows(&mut notebook, &text).await?;
        assert_eq!(entities(&answered), left, "{text}");
    }
    Ok(())
}

/// A `_` that may be missing, reported, is refused or answered as a
/// variable there is, and no refusal says a name the author never wrote.
#[dialog_common::test]
async fn it_reads_a_blank_that_may_be_missing_as_a_variable_there() -> Result<()> {
    let mut notebook = notebook().await?;
    for word in ["(option _)", "(option (text _))"] {
        for (before, after) in [("", ""), ("", " (?x :m/b* ?v)"), (":m/a* ?a ", "")] {
            let ask = |value: &str| {
                format!(
                    "(query (deduce (my:row :my/row* [?x])) (?x {before}:m/one {value}){after})"
                )
            };
            let blank = notebook.submitted(&ask(word)).await;
            let variable = notebook.submitted(&ask(&word.replace('_', "?w"))).await;
            match (blank, variable) {
                (Ok(blank), Ok(variable)) => assert_eq!(blank.0, variable.0, "{}", ask(word)),
                (Err(blank), Err(variable)) => {
                    let blank = format!("{blank:#}");
                    // Each quotes what was written.
                    let variable = format!("{variable:#}").replace("?w", "_");
                    assert_eq!(blank, variable, "{}", ask(word));
                    assert!(!blank.contains("dialog.n.report"), "{blank}");
                }
                (blank, variable) => panic!("{}: {blank:?} beside {variable:?}", ask(word)),
            }
        }
    }
    Ok(())
}

/// What `text` is refused with.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<String> {
    match notebook.submit(text).await {
        Ok((rows, _)) => Err(anyhow!("{text} answers {rows:?}")),
        Err(error) => Ok(format!("{error:#}")),
    }
}

/// A type the claim does not hold is refused in the words of its author,
/// whichever premise and whichever relation it is written in.
#[dialog_common::test]
async fn it_refuses_a_type_on_a_blank_as_written() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit("(concept :m/t :the xyz.m/t :as text) (concept :m/u :the xyz.m/u :as {:u text :w any}) (concept :m/k :the xyz.m.k :as {text text})")
        .await?;
    let first = refusal(&mut notebook, "(?x :m/t (integer _))").await?;
    assert!(
        first.contains("(integer _) is typed integer, and the value is text"),
        "{first}"
    );
    for (relation, value, written) in [
        (":m/t", "(integer _)", "(integer _)"),
        (":m/t", "(#[:a] _)", "(#[:a] _)"),
        (":m/t", "(option (integer _))", "(integer _)"),
        (":m/u", "{:u (integer _)}", "(integer _)"),
        (":m/k*", "{\"p\" (integer _)}", "(integer _)"),
    ] {
        for text in [
            format!("(?x {relation} {value})"),
            format!(
                "(query (deduce (my:row :my/row* [?x])) (?x {relation} {value}) (?x :m/b* ?v))"
            ),
            format!(
                "(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) (?x {relation} {value}))"
            ),
            format!("(?x {relation} {value} :m/b* ?v)"),
            format!("(?x :m/b* ?v {relation} {value})"),
        ] {
            let said = refusal(&mut notebook, &text).await?;
            assert!(said.contains(written), "{text}: {said}");
            assert!(
                !said.contains("?_") && !said.contains("?matched"),
                "{text}: {said}"
            );
        }
    }
    Ok(())
}

/// A member that may be missing and is not named is refused wherever it is
/// written.
#[dialog_common::test]
async fn it_refuses_a_blank_member_that_may_be_missing_in_every_place() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit("(concept :m/u :the xyz.m/u :as {:u any :w any})")
        .await?;
    for value in ["{:u (option _)}", "{:u (option (text _))}"] {
        for text in [
            format!("(?x :m/u {value})"),
            format!("(query (deduce (my:row :my/row* [?x])) (?x :m/u {value}) (?x :m/b* ?v))"),
            format!("(query (deduce (my:row :my/row* [?x ?v])) (?x :m/b* ?v) (?x :m/u {value}))"),
            format!("(?x :m/u {value} :m/b* _)"),
            format!("(?x :m/b* _ :m/u {value})"),
        ] {
            let said = refusal(&mut notebook, &text).await?;
            assert!(said.contains("not supported yet"), "{text}: {said}");
        }
    }
    Ok(())
}

/// Each value that holds nothing is a value wherever it is written, beside a
/// type on a `_` or not: the empty set's tree holds a `_` that is no blank.
#[dialog_common::test]
async fn it_reads_an_empty_value_as_a_value_beside_a_blank() -> Result<()> {
    for empty in ["#{}", "[]", "{}", "\"\"", "#{1 2}"] {
        let facts = [
            format!("(assert (t:1 :m/a* {empty}))"),
            format!("(assert (t:1 :m/r* {{:v {empty}}}))"),
            format!("(assert (t:1 :m/e* {{:k {empty}}}))"),
            "(assert (t:2 :m/a* \"x\")) (assert (t:2 :m/r* {:v \"x\"}))
             (assert (t:2 :m/e* {:k \"x\"})) (assert (t:1 :m/s :a)) (assert (t:2 :m/s :a))"
                .to_string(),
            "(assert (t:1 :m/b* 1)) (assert (t:2 :m/b* 2))".to_string(),
        ];
        let mut stored = Notebook::open().await?;
        stored.submit(CLAIMS).await?;
        for fact in &facts {
            stored.submit(fact).await?;
        }
        for read in [
            format!(":m/a* {empty}"),
            format!(":m/r* {{:v {empty}}}"),
            format!(":m/e* {{:k {empty}}}"),
            format!(":m/e* {{_ {empty}}}"),
        ] {
            for fact in [
                format!("(?x {read})"),
                format!("(?x :m/b* ?v {read})"),
                format!("(?x {read} :m/b* ?v)"),
                format!("(?x :m/b* (integer _) {read})"),
                format!("(?x {read} :m/s (#[:a] _))"),
            ] {
                for select in [
                    asking(&fact),
                    asking(&format!("{fact} (?x :m/b* ?n)")),
                    format!("(query (deduce (my:row :my/row* [?x ?n])) (?x :m/b* ?n) {fact})"),
                ] {
                    let answered = rows(&mut stored, &select).await?;
                    assert_eq!(entities(&answered), ["t:1"], "{select}");
                }
                let mut derived = Notebook::open().await?;
                derived.submit(CLAIMS).await?;
                derived
                    .submit("(concept :out/o :the xyz.out/o :as any) (concept :out/f :the xyz.out/f :as any)
                             (concept :out/go :the xyz.out/go :as any)")
                    .await?;
                derived
                    .submit(&format!(
                        "(rule (deduce (?x :out/o* true)) (?x :m/b* ?n) {fact})
                         (rule (?x :out/go! _) @name :app/e (?x :m/b* ?n) {fact} (assert (?x :out/f* true)))"
                    ))
                    .await?;
                for fact in &facts {
                    derived.submit(fact).await?;
                }
                let go = "(assert (t:1 :out/go! 1)) (assert (t:2 :out/go! 1))";
                derived.submit(go).await?;
                for select in ["(?x :out/o* ?v)", "(?x :out/f* ?v)"] {
                    let answered = rows(&mut derived, select).await?;
                    assert_eq!(entities(&answered), ["t:1"], "{fact}: {select}");
                }
            }
            // A key in `unless` is bound by another premise or written out.
            if read.contains("{_") {
                continue;
            }
            let (rule, unless) = asking::unless(&format!("(?x {read})"), &["?x"]);
            stored.submit(&rule).await?;
            let select =
                format!("(query (deduce (my:row :my/row* [?x ?n])) (?x :m/b* ?n) {unless})");
            let answered = rows(&mut stored, &select).await?;
            assert_eq!(entities(&answered), ["t:2"], "{select}");
        }
    }
    Ok(())
}
