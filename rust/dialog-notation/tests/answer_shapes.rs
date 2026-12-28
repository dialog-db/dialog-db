//! The shapes a relation's value takes in a select of several relations
//! (A5): a keyed entry, a blank or a pattern at any depth, in a record,
//! an entry, a list or a map inside a record. Each is answered with the
//! value it matched, and whatever the check accepts runs: no shape is
//! accepted and then refused when it is answered.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(concept :t/name :the xyz.t/name :as text)
    (concept :t/num :the xyz.t/num :as integer)
    (concept :t/tag :the xyz.t/tag :as text)
    (concept :t/rec :the xyz.t/rec :as {:name text :a integer :c (option text)})
    (concept :t/nest :the xyz.t/nest :as {:inner any})
    (concept :t/tags :the xyz.t/tags :as any)
    (concept :t/at :the xyz.t.at :as {text entity})
    (concept :t/kv :the xyz.t.kv :as {text any})"#;

const HELD: &[&str] = &[
    r#"(assert (x:1 :t/name "A"))"#,
    r#"(assert (x:2 :t/name "C"))"#,
    r#"(assert (x:1 :t/num 7))"#,
    r#"(assert (x:1 :t/tag* "p"))"#,
    r#"(assert (x:1 :t/tag* "q"))"#,
    r#"(assert (x:1 :t/rec {:name "R" :a 1}))"#,
    r#"(assert (x:1 :t/nest {:inner {:z "zz" :y {"m" 2}}}))"#,
    r#"(assert (x:1 :t/tags ["a" "b" "c"]))"#,
    r#"(assert (x:1 :t/at* {"k" y:1}))"#,
    r#"(assert (x:1 :t/at* {"j" y:2}))"#,
    r#"(assert (x:1 :t/kv* {"k" {:title "T" :n 1}}))"#,
];

async fn holding(writes: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for write in writes {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

/// A keyed entry among several relations, its value written with `_`, a
/// variable, a record pattern or a nested record pattern, is answered
/// with the entry it matched; two entries of one collection, each a
/// relation of its own, are each answered with their own.
#[dialog_common::test]
async fn a_keyed_entry_among_several_relations_is_said_as_the_entry_it_matched() -> Result<()> {
    let mut notebook = holding(HELD).await?;
    for (select, expected) in [
        (
            r#"(select (?x :t/name ?a :t/at* {"k" _}))"#,
            vec![r#"(x:1 :t/name "A" :t/at* {"k" y:1})"#],
        ),
        (
            r#"(select (?x :t/name ?a :t/at* {"k" ?v}))"#,
            vec![r#"(x:1 :t/name "A" :t/at* {"k" y:1})"#],
        ),
        (
            r#"(select (?x :t/at* {"k" _} :t/at* {"j" _}))"#,
            vec![r#"(x:1 :t/at* {"k" y:1} :t/at* {"j" y:2})"#],
        ),
        (
            r#"(select (?x :t/name ?a :t/kv* {"k" {:n 1}}))"#,
            vec![r#"(x:1 :t/name "A" :t/kv* {"k" {:n 1 :title "T"}})"#],
        ),
        (
            r#"(select (?x :t/name ?a :t/kv* {"k" {:title _ ...}}))"#,
            vec![r#"(x:1 :t/name "A" :t/kv* {"k" {:n 1 :title "T"}})"#],
        ),
        (
            r#"(select (?x :t/name ?a :t/nest {:inner {:y {"m" _}}}))"#,
            // A map's keys are said as keywords, as any answer says them.
            vec![r#"(x:1 :t/name "A" :t/nest {:inner {:y {:m 2} :z "zz"}})"#],
        ),
    ] {
        let (rows, _) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}");
    }
    Ok(())
}

/// The values a relation of each kind may be written with: a variable,
/// a constant, `_`, and patterns at every depth the kind has.
fn shapes() -> Vec<(&'static str, Vec<&'static str>)> {
    vec![
        (":t/name", vec!["?a", "\"A\"", "_"]),
        (":t/num", vec!["?n", "7", "_"]),
        (":t/tag*", vec!["?g", "\"p\"", "_"]),
        (
            ":t/rec",
            vec![
                "?r",
                "_",
                "{:a 1}",
                "{:a _}",
                "{:a ?ra ...}",
                "{:a _ ... _}",
                "{:name ?rn :c (option ?rc)}",
            ],
        ),
        (
            ":t/nest",
            vec![
                "_",
                "{:inner _}",
                "{:inner {:z _}}",
                "{:inner {:y {\"m\" _}}}",
                "{:inner {:y {\"m\" ?m}}}",
            ],
        ),
        (
            ":t/tags",
            vec![
                "_",
                "[_ ...]",
                "[\"a\" _ _]",
                "[?t1 ... ?trest]",
                "[_ ... _]",
            ],
        ),
        (
            ":t/at*",
            vec!["{\"k\" _}", "{\"k\" ?e}", "{?k ?e}", "{?k _}", "{_ ?e}"],
        ),
        (
            ":t/kv*",
            vec![
                "{\"k\" _}",
                "{\"k\" {:n _}}",
                "{\"k\" {:title ?kt ...}}",
                "{?kk {:n 1}}",
            ],
        ),
    ]
}

/// Every pair of relations, each written in every shape it may take:
/// the check accepts each (no shape here is one an author may not
/// write), and what it accepts answers without error, never refused once
/// accepted, with neither the older label form nor a relation whose
/// value is left out.
#[dialog_common::test]
async fn whatever_the_check_accepts_of_several_relations_answers() -> Result<()> {
    let notebook = holding(HELD).await?;
    let shapes = shapes();
    let mut selects = Vec::new();
    for (at, (first, firsts)) in shapes.iter().enumerate() {
        for (second, seconds) in shapes.iter().skip(at + 1) {
            for one in firsts {
                for two in seconds {
                    selects.push(format!("(select (?x {first} {one} {second} {two}))"));
                }
            }
        }
    }
    let mut accepted = 0;
    let mut answered = 0;
    for select in &selects {
        let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = dialog_notation::compiler::check(&analyzer, &format!("{CLAIMS} {select}"));
        // Every shape here is one an author may write: the check accepts
        // it, never refusing it for a reason of the notation's own.
        if let Some(refusal) = checked.refusals().next() {
            anyhow::bail!("{select} is refused: {}", refusal.message);
        }
        accepted += 1;
        let applied = dialog_notation::apply(
            &mut analyzer,
            &notebook.branch,
            &checked,
            &notebook.operator,
        )
        .await
        .map_err(|error| anyhow::anyhow!("{select}: accepted, then {error:?}"))?;
        for form in applied.answers.forms {
            let rows = form
                .answered
                .map_err(|error| anyhow::anyhow!("{select}: accepted, then {error:?}"))?;
            for row in rows {
                answered += 1;
                let printed = row.to_string();
                assert!(
                    printed.starts_with("(x:"),
                    "{select}: {printed} is said as a fact of its subject"
                );
                assert!(
                    !printed.contains("dialog.n.") && labelled(&printed).is_none(),
                    "{select}: {printed} is said in the agreed spelling"
                );
                let relations = printed.matches(" :t/").count();
                assert_eq!(relations, 2, "{select}: {printed} says both relations");
            }
        }
    }
    assert_eq!(accepted, selects.len(), "every select is accepted");
    assert!(answered > 0, "the accepted selects answer");
    Ok(())
}

/// The first field label of the spelling before the agreed one, `name:`
/// of `(xyz.t x:1 name: "A")`, outside a string in `printed`: a word
/// ending in `:`. An entity, `x:1`, a keyword, `:name`, and a relation,
/// `:t/name`, are none.
fn labelled(printed: &str) -> Option<String> {
    let mut word = String::new();
    let mut quoted = false;
    let mut escaped = false;
    for c in printed.chars().chain([' ']) {
        if quoted {
            match (escaped, c) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => quoted = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => quoted = true,
            ' ' | '(' | ')' | '[' | ']' | '{' | '}' => {
                if word.len() > 1 && word.ends_with(':') && !word.starts_with(':') {
                    return Some(word);
                }
                word.clear();
            }
            c => word.push(c),
        }
    }
    None
}

/// The spelling check fails on a row with a field label, and passes on
/// the agreed spelling, a string holding a label included.
#[dialog_common::test]
fn it_tells_a_field_label_from_the_agreed_spelling() {
    assert_eq!(
        labelled(r#"(xyz.t x:1 name: "A")"#).as_deref(),
        Some("name:")
    );
    assert_eq!(
        labelled(r#"(xyz.t x:1 rec: {:name "R" :a 1})"#).as_deref(),
        Some("rec:")
    );
    assert_eq!(labelled(r#"(x:1 :t/name "A" :t/num 7)"#), None);
    assert_eq!(
        labelled(r#"(x:1 :t/rec {:name "R" :a 1} :t/name "a: b")"#),
        None
    );
    assert_eq!(labelled(r#"(x:1 :t/at* {"k" y:1} :t/name "A")"#), None);
}
