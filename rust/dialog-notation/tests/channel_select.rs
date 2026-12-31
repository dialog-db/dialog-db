//! A select that names `:channel`, or writes `!`, reads the channel and
//! nothing else, as a rule's condition does (#2348): once the turn is over
//! it finds nothing, whatever the other layers hold.

use anyhow::Result;
use dialog_notation::Analyzer;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What every test holds, `LAYER` being where it is stored: a name, a
/// record, a name a rule deduces, one never written, and two rules that ask
/// for the channel themselves.
const HELD: &[&str] = &[
    "(concept :g/name :the d.g/name :as text)
     (concept :g/record :the d.g/record :as {:n text})
     (concept :g/up :the d.g/up :as text)
     (concept :g/never :the d.g/never :as text)
     (concept :g/seen :the d.g/seen :as text)
     (concept :g/quiet :the d.g/quiet :as text)",
    "(rule (deduce (?i :g/up ?n)) (?i :g/name ?n :in LAYER))",
    "(rule (deduce (?i :g/seen ?n)) (?i :g/name ?n :in :channel))",
    "(rule (deduce (?i :g/quiet ?n))
       (?i :g/name ?n :in LAYER) (unless (?i :g/name _ :in :channel)))",
    r#"(assert (item:3 :g/name "Bread" :in LAYER))"#,
    r#"(assert (item:3 :g/record {:n "Bread"} :in LAYER))"#,
];

/// The selects that ask for the channel, which holds nothing.
const EMPTY: &[&str] = &[
    "(select (?i :g/name ?n :in :channel))",
    "(select (?i :g/name! ?n))",
    "(select (?i :g/name* ?n :in :channel))",
    "(select (item:3 :g/name ?n :in :channel))",
    r#"(select (?i :g/name "Bread" :in :channel))"#,
    "(select (?i :g/name ?n :in channel:))",
    "(select (?i :g/name ?n :in channel:outbox))",
    "(select (?i :g/record {:n ?n} :in :channel))",
    "(select (?i :g/record ?r :in :channel))",
    "(select (?i :g/up ?n :in :channel))",
    "(select (?i :g/never ?n :in :channel))",
    "(select {:i ?i} (?i :g/name _ :in LAYER) (?i :g/name ?n :in :channel))",
    "(select {:i ?i :n ?n} (?i :g/name ?n :in :channel) (?i :g/name ?m :in :channel))",
    "(select (?i :g/seen ?n))",
];

/// The selects that find what is stored, with their answers.
const FOUND: &[(&str, &str)] = &[
    (
        "(select (?i :g/name ?n :in LAYER))",
        r#"(item:3 :g/name "Bread")"#,
    ),
    ("(select (?i :g/up ?n))", r#"(item:3 :g/up "Bread")"#),
    (
        "(select {:i ?i :n ?n} (?i :g/name ?n :in LAYER) (unless (?i :g/name _ :in :channel)))",
        r#"(item:3 :g/name "Bread")"#,
    ),
    (
        "(select {:i ?i :n ?n} (?i :g/name ?n :in LAYER) (unless (?i :g/name! _)))",
        r#"(item:3 :g/name "Bread")"#,
    ),
    ("(select (?i :g/quiet ?n))", r#"(item:3 :g/quiet "Bread")"#),
];

const LAYERS: &[&str] = &[":memory", ":session"];

/// A notebook that holds [`HELD`] in `layer`.
async fn holding(layer: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in HELD {
        notebook.submit(&text.replace("LAYER", layer)).await?;
    }
    Ok(notebook)
}

/// On a branch.
#[dialog_common::test]
async fn it_selects_from_the_channel_alone_on_a_branch() -> Result<()> {
    for layer in LAYERS {
        let mut notebook = holding(layer).await?;
        for select in EMPTY {
            let (rows, _) = notebook.submit(&select.replace("LAYER", layer)).await?;
            assert!(rows.is_empty(), "{layer} {select}: {rows:?}");
        }
        for (select, row) in FOUND {
            let (rows, _) = notebook.submit(&select.replace("LAYER", layer)).await?;
            assert_eq!(rows, [*row], "{layer} {select}");
        }
    }
    Ok(())
}

/// On a stack, whose memory and session are layers of its own.
#[dialog_common::test]
async fn it_selects_from_the_channel_alone_on_a_stack() -> Result<()> {
    for layer in LAYERS {
        let notebook = Notebook::open().await?;
        let env = &notebook.operator;
        let stack = notebook.branch.stack().perform(env).await?;
        let mut analyzer = Analyzer::new()?;
        for text in HELD {
            let document = check(&analyzer, &text.replace("LAYER", layer));
            let (transaction, _) =
                dialog_notation::stage(stack.transaction(), &analyzer, &document, env).await?;
            transaction.commit().publish().perform(env).await?;
            analyzer.applied(&document);
        }
        let empty = EMPTY.iter().map(|select| (*select, None));
        let found = FOUND.iter().map(|(select, row)| (*select, Some(*row)));
        for (select, row) in empty.chain(found) {
            let document = check(&analyzer, &select.replace("LAYER", layer));
            let mut rows = Vec::new();
            for form in dialog_notation::answer(&stack, &document, env).await.forms {
                rows.extend(form.answered?.iter().map(|row| row.to_string()));
            }
            let expected: Vec<&str> = row.into_iter().collect();
            assert_eq!(rows, expected, "{layer} {select}");
        }
    }
    Ok(())
}

/// A select kept standing finds nothing either, at first and after another
/// stored write, while one of the layer they are stored in hears of both.
#[dialog_common::test]
async fn it_keeps_a_select_of_the_channel_standing() -> Result<()> {
    for layer in LAYERS {
        let mut notebook = holding(layer).await?;
        let live = Live::new(notebook.branch.clone());
        let mut standing = Vec::new();
        for (text, heard) in [
            ("(select (?i :g/name ?n :in :channel))", false),
            ("(select (?i :g/name! ?n))", false),
            ("(select (?i :g/name ?n :in LAYER))", true),
        ] {
            let query = notebook.select(&text.replace("LAYER", layer))?;
            standing.push((text, heard, live.standing(&query)?));
        }
        for count in [1, 2] {
            notebook.branch.refresh(&notebook.operator).await?;
            for (text, heard, select) in &mut standing {
                let rows = select.poll(&notebook.operator).await?.unwrap_or_default();
                let expected = if *heard { count } else { 0 };
                assert_eq!(rows.len(), expected, "{layer} {text}: {rows:?}");
            }
            notebook
                .submit(&format!(r#"(assert (item:4 :g/name "Milk" :in {layer}))"#))
                .await?;
        }
    }
    Ok(())
}
