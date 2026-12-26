//! A value stated again, over a newer one a rule derives, is what a read
//! answers next (#1300): of a relation, and of an entry of a collection by
//! its key, asked once and kept live, whether the rule was saved before or
//! comes in the document that states the value again. Stated once more it
//! writes nothing. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A claim, the rule deriving it, the statement of its value and the read.
const RELATIONS: [[&str; 4]; 4] = [
    [
        "(claim (:a/d text) :app.a/d)",
        "(deduce (?p :a/d ?t) (?p :r/from ?t))",
        "(assert (p:1 :a/d \"yes\"))",
        "(select (p:1 :a/d ?v))",
    ],
    [
        "(claim (:a/d {text text}) :app.ad)",
        "(deduce (?p :a/d {\"k\" ?t}) (?p :r/from ?t))",
        "(assert (p:1 :a/d {\"k\" \"yes\"}))",
        "(select (p:1 :a/d {\"k\" ?v}))",
    ],
    [
        "(claim (:a/d {text text}) :app.ad) (claim (:r/key text) :app.r/key)",
        "(deduce (?p :a/d {?k ?t}) (?p :r/from ?t) (?p :r/key ?k))",
        "(assert (p:1 :a/d {\"k\" \"yes\"}))",
        "(select (p:1 :a/d {\"k\" ?v}))",
    ],
    [
        "(claim (:a/d {text text}) :app.ad) (claim (:a/k text) :app.ad/k)",
        "(deduce (?p :a/d {\"k\" ?t}) (?p :r/from ?t))",
        "(assert (p:1 :a/k \"yes\"))",
        "(select (p:1 :a/d {\"k\" ?v}))",
    ],
];

async fn answers_what_is_stated_again<E: Writer>(
    [claim, rule, statement, read]: [&str; 4],
    apart: bool,
    mut notebook: Notebook<E>,
) -> Result<()> {
    let context = format!("{rule} {statement}, the rule saved before: {apart}");
    let claims = format!("{claim} (claim (:r/from text) :app.r/from)");
    let query = {
        let mut reader = Notebook::open().await?;
        reader.submit(&claims).await?;
        reader.select(read)?
    };
    let mut live = Live::new(notebook.branch.clone()).standing(&query)?;
    let again = match apart {
        true => statement.to_string(),
        false => format!("{rule} {statement}"),
    };
    let keyed = match claim.contains(":r/key") {
        true => "(assert (p:1 :r/key \"k\"))",
        false => "",
    };
    let mut documents = vec![(format!("{claims} {statement}"), "yes")];
    if apart {
        documents.push((rule.to_string(), "yes"));
    }
    let derived = if apart { "open" } else { "yes" };
    documents.push((format!("(assert (p:1 :r/from \"open\")) {keyed}"), derived));
    documents.push((again, "yes"));
    let mut held = Vec::new();
    for (document, expected) in documents {
        let (_, said) = notebook.submit(&document).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{context}, {document}: {said:?}"
        );
        let found = notebook.submit(read).await?.0;
        if let Some(rows) = live.poll(&notebook.operator).await? {
            held = rows.iter().map(ToString::to_string).collect();
        }
        assert_eq!(found.len(), 1, "{context}, after {document}: {found:?}");
        assert!(
            found[0].contains(&format!("\"{expected}\"")),
            "{context}, after {document}: {found:?}, not {expected}"
        );
        assert_eq!(held, found, "{context}, live, after {document}");
    }
    let settled = notebook.branch.revision();
    notebook.submit(statement).await?;
    assert_eq!(notebook.branch.revision(), settled, "{context}: a repeat");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_what_is_stated_again() -> Result<()> {
    for relation in RELATIONS {
        for apart in [true, false] {
            answers_what_is_stated_again(relation, apart, Notebook::open().await?).await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_what_is_stated_again` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_what_is_stated_again_on_the_filesystem() -> Result<()> {
    for relation in RELATIONS {
        for apart in [true, false] {
            let root = tempfile::tempdir()?;
            let (session, branch) = support::filesystem::branch(root.path()).await?;
            answers_what_is_stated_again(relation, apart, Notebook::on(session, branch)?).await?;
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
