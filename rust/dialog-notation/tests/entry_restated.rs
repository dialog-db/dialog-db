//! A value stated again, over a newer one a rule derives, is what a read
//! answers next (#1300): of a relation, and of an entry of a collection by
//! its key, asked once and kept live, whether the rule was saved before or
//! comes in the document that states the value again. Stated once more it
//! writes nothing. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use anyhow::Context as _;
use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_repository::{Download, PullEnv, ResolveEnv};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A claim, the rule deriving it, the statement of its value and the read.
const RELATIONS: [[&str; 4]; 4] = [
    [
        "(concept :a/d :the app.a/d :as text)",
        "(rule (deduce (?p :a/d ?t)) (?p :r/from ?t))",
        "(assert (p:1 :a/d \"yes\"))",
        "(select (p:1 :a/d ?v))",
    ],
    [
        "(concept :a/d :the app.ad :as {text text})",
        "(rule (deduce (?p :a/d {\"k\" ?t})) (?p :r/from ?t))",
        "(assert (p:1 :a/d {\"k\" \"yes\"}))",
        "(select (p:1 :a/d {\"k\" ?v}))",
    ],
    [
        "(concept :a/d :the app.ad :as {text text}) (concept :r/key :the app.r/key :as text)",
        "(rule (deduce (?p :a/d {?k ?t})) (?p :r/from ?t) (?p :r/key ?k))",
        "(assert (p:1 :a/d {\"k\" \"yes\"}))",
        "(select (p:1 :a/d {\"k\" ?v}))",
    ],
    [
        "(concept :a/d :the app.ad :as {text text}) (concept :a/k :the app.ad/k :as text)",
        "(rule (deduce (?p :a/d {\"k\" ?t})) (?p :r/from ?t))",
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
    let claims = format!("{claim} (concept :r/from :the app.r/from :as text)");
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

/// A relation of one value that a rule derives, and an effect that writes it.
const DERIVED: &str = "(concept :j/a :the app.j/a :as natural)
    (concept :j/c :the app.j/c :as natural)
    (concept :j/go :the app.j/go :as natural)
    (rule (deduce (?x :j/a ?v)) (?x :j/c ?v))
    (rule (?x :j/go ?go) @name :app.j/again
      (assert (?x :j/a 1)) (retract (?x :j/go ?go)))";

/// A write is what a read answers next where the value read before it is
/// derived and an older stored claim says the same as that (#2067): written
/// by hand and by an effect, whether the two claims are of two replicas or of
/// one.
async fn answers_over_a_value_stored_and_derived<E: Writer + PullEnv + ResolveEnv>(
    write: &str,
    mut main: Notebook<E>,
    other: Option<Notebook<E>>,
) -> Result<()> {
    main.submit(DERIVED).await?;
    main.submit("(assert (n:0 :j/a 0))").await?;
    let context = format!("{write}, of two replicas: {}", other.is_some());
    match other {
        Some(mut other) => {
            other.submit(DERIVED).await?;
            other.submit("(assert (n:0 :j/a 1))").await?;
            let upstream = main.branch.set_upstream(&other.branch);
            upstream.perform(&main.operator).await?;
            let pull = main.branch.pull(Download::MinimalRanges);
            pull.perform(&main.operator).await?;
        }
        None => {
            main.submit("(assert (n:0 :j/c 1))").await?;
            main.submit("(assert (n:0 :j/a 1))").await?;
        }
    }
    main.submit("(assert (n:0 :j/c 0))").await?;
    let read = "(select (n:0 :j/a ?v))";
    assert_eq!(main.submit(read).await?.0, ["(n:0 :j/a 0)"], "{context}");
    main.submit(write).await?;
    assert_eq!(main.submit(read).await?.0, ["(n:0 :j/a 1)"], "{context}");
    Ok(())
}

const WRITES: [&str; 2] = ["(assert (n:0 :j/a 1))", "(assert (n:0 :j/go 1))"];

#[dialog_common::test]
async fn it_answers_a_write_over_a_value_stored_and_derived() -> Result<()> {
    for write in WRITES {
        answers_over_a_value_stored_and_derived(write, Notebook::open().await?, None).await?;
        let (main, other) = Notebook::open_two().await?;
        answers_over_a_value_stored_and_derived(write, main, Some(other)).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_a_write_over_a_value_stored_and_derived` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_write_over_a_value_stored_and_derived_on_the_filesystem() -> Result<()> {
    for write in WRITES {
        for replicas in [1, 2] {
            let root = tempfile::tempdir()?;
            let names = &["main", "other"][..replicas];
            let (session, branches) = support::filesystem::branches(root.path(), names).await?;
            let mut opened = Vec::new();
            for branch in branches {
                opened.push(Notebook::on(session.clone(), branch)?);
            }
            let mut opened = opened.into_iter();
            let main = opened.next().context("main")?;
            answers_over_a_value_stored_and_derived(write, main, opened.next()).await?;
        }
    }
    Ok(())
}

/// A save replaces the value stored under one a rule concludes: once the rule
/// concludes nothing and the save is retracted, the value before it is not
/// back, as it is not without the rule.
async fn answers_nothing_once_the_save_is_retracted<E: Writer>(
    mut notebook: Notebook<E>,
    rule: &str,
    concluded: &str,
) -> Result<()> {
    let claims = "(concept :n/e :the app.n/e :as text) (concept :n/r :the app.n/r :as natural)";
    notebook.submit(&format!("{claims} {rule}")).await?;
    for (document, expected) in [
        ("(assert (p:1 :n/e \"a\"))", Some("a")),
        ("(assert (p:1 :n/r 1))", Some(concluded)),
        ("(assert (p:1 :n/e \"c\"))", Some("c")),
        ("(retract (p:1 :n/r 1))", Some("c")),
        ("(retract (p:1 :n/e \"c\"))", None),
    ] {
        notebook.submit(document).await?;
        let found = notebook.submit("(select (p:1 :n/e ?v))").await?.0;
        let expected: Vec<String> = expected
            .map(|value| format!("(p:1 :n/e \"{value}\")"))
            .into_iter()
            .collect();
        assert_eq!(found, expected, "after {document}, the rule: {rule}");
    }
    Ok(())
}

/// The rule, and what is read once it concludes.
const CONCLUDES: [(&str, &str); 2] = [
    ("(rule (deduce (?p :n/e \"b\")) (?p :n/r 1))", "b"),
    ("", "a"),
];

#[dialog_common::test]
async fn it_answers_nothing_once_the_save_is_retracted() -> Result<()> {
    for (rule, concluded) in CONCLUDES {
        let notebook = Notebook::open().await?;
        answers_nothing_once_the_save_is_retracted(notebook, rule, concluded).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_answers_nothing_once_the_save_is_retracted` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_nothing_once_the_save_is_retracted_on_the_filesystem() -> Result<()> {
    for (rule, concluded) in CONCLUDES {
        let root = tempfile::tempdir()?;
        let (session, branch) = support::filesystem::branch(root.path()).await?;
        let notebook = Notebook::on(session, branch)?;
        answers_nothing_once_the_save_is_retracted(notebook, rule, concluded).await?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
