//! Two concepts that hold one value and read each other answer, whichever
//! order their definitions come in and however they are split into documents,
//! and after a pull; nothing is set aside (#1326). Run on the volatile and
//! the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::apply::Writer;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What says what was set aside, and the relation the concepts read.
const CLAIMS: &str = "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
(concept :rule/error :the dialog.rule/error :as text)
(concept :c/k :the xyz.c/k :as keyword)";

/// The concepts' own relations: named by their definitions where those come
/// in one document, and claimed where a document reads one defined later.
const NAMES: &str =
    "(concept :k/b :the xyz.k/b :as {:m any}) (concept :k/r :the xyz.k/r :as {:m any})";

const DEFINITIONS: [&str; 3] = [
    "(concept :k/b :the xyz.k/b :as {:m any}) (rule (deduce (?x :k/b {:m ?v})) (?x :c/k ?v))",
    "(concept :k/r :the xyz.k/r :as {:m any}) (rule (deduce (?x :k/r {:m ?v})) (?x :k/b {:m ?v}))",
    "(concept :k/b :the xyz.k/b :as {:m any}) (rule (deduce (?x :k/b {:m ?v})) (?x :k/r {:m ?v}))",
];

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

/// How many definitions come in each document.
const SPLITS: [&[usize]; 4] = [&[3], &[1, 2], &[2, 1], &[1, 1, 1]];

async fn answers<E: Writer>(notebook: &mut Notebook<E>, arrival: &str) -> Result<()> {
    for (name, expected) in [("k/r", "(x:1 :k/r {:m :a})"), ("k/b", "(x:1 :k/b {:m :a})")] {
        let select = format!("(select (?x :{name} {{:m ?v}}))");
        let (rows, _) = notebook.submit(&select).await?;
        assert_eq!(rows, [expected], "{arrival}");
    }
    for name in ["rule/quarantined*", "rule/error*"] {
        let (aside, _) = notebook
            .submit(&format!("(select (?r :{name} ?of))"))
            .await?;
        assert!(aside.is_empty(), "{arrival}: {aside:?}");
    }
    Ok(())
}

/// Submit the definitions as they arrive, and the fact they answer from.
/// Answers the documents that say what the names mean.
async fn arrive<E: Writer>(
    notebook: &mut Notebook<E>,
    order: [usize; 3],
    split: &[usize],
    names: &str,
) -> Result<Vec<String>> {
    let mut documents = vec![CLAIMS.to_string()];
    if !names.is_empty() {
        documents.push(names.to_string());
    }
    let mut definitions = order.iter().map(|at| DEFINITIONS[*at]);
    for length in split {
        let document: Vec<&str> = definitions.by_ref().take(*length).collect();
        documents.push(document.join("\n"));
    }
    for document in &documents {
        notebook.submit(document).await?;
    }
    notebook.submit("(assert (x:1 :c/k :a))").await?;
    Ok(documents)
}

#[dialog_common::test]
async fn it_answers_concepts_that_read_each_other_however_they_arrive() -> Result<()> {
    for order in ORDERS {
        let split = SPLITS.map(|split| (split, NAMES));
        for (split, names) in [(SPLITS[0], "")].into_iter().chain(split) {
            let arrival = format!("{order:?} in {split:?}, claimed {}", !names.is_empty());
            let (mut one, mut other) = Notebook::open_two().await?;
            let documents = arrive(&mut one, order, split, names).await?;
            answers(&mut one, &arrival).await?;

            // On a replica that pulled them.
            other
                .branch
                .set_upstream(&one.branch)
                .perform(&other.operator)
                .await?;
            other
                .branch
                .pull(dialog_repository::Download::MinimalRanges)
                .perform(&other.operator)
                .await?;
            let documents: Vec<&str> = documents.iter().map(String::as_str).collect();
            other.reopen(&documents)?;
            answers(&mut other, &format!("{arrival}, pulled")).await?;
        }
    }
    Ok(())
}

/// The same on the filesystem provider, which is not built for the web:
/// [`it_answers_concepts_that_read_each_other_however_they_arrive`] is what
/// runs there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_concepts_that_read_each_other_on_a_filesystem_branch() -> Result<()> {
    for order in ORDERS {
        for split in SPLITS {
            let root = tempfile::tempdir()?;
            let (session, branch) = support::filesystem::branch(root.path()).await?;
            let mut notebook = Notebook::on(session, branch)?;
            arrive(&mut notebook, order, split, NAMES).await?;
            answers(&mut notebook, &format!("{order:?} in {split:?}")).await?;
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
