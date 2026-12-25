//! `(max ?v)` and `(min ?v)` of a concept that reads itself, `(?x :k/r*
//! (max ?v))` in a rule's body, answer the greatest and the least value of
//! each entity (#1378), in every order and split of the document, asked once
//! and kept live. `last` stands in no premise, and is refused where it is
//! written. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:c/n* integer) :xyz.c/n) (claim (:c/up entity) :xyz.c/up)
(claim (:k/r* any) :app.k/r) (claim (:out/any* any) :app.out/any)";

/// The concept, its second definition reading it: of the entity itself, or
/// of its parent.
const DEFINITIONS: [(&str, [&str; 2]); 2] = [
    (
        "(concept (?x :k/r* ?v) (?x :k/r* ?v) (?x :c/n* ?v))",
        ["(p:1 :out/any* 5)", "(p:2 :out/any* 3)"],
    ),
    (
        "(concept (?x :k/r* ?v) (?x :c/up ?y) (?y :k/r* ?v))",
        ["(p:1 :out/any* 5)", "(p:2 :out/any* 5)"],
    ),
];

const FACTS: &str = "(assert (p:1 :c/n* 1)) (assert (p:1 :c/n* 5))
(assert (p:2 :c/n* 3)) (assert (p:2 :c/up p:1))";

/// Every order of three forms.
const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

const SELECT: &str = "(select (?x :out/any* ?v))";

#[dialog_common::test]
async fn it_picks_of_a_concept_that_reads_itself_in_any_order() -> Result<()> {
    let base = "(concept (?x :k/r* ?v) (?x :c/n* ?v))";
    for (recursive, expected) in DEFINITIONS {
        for (pick, expected) in [("max", expected), ("min", ["(p:1 :out/any* 1)", ""])] {
            let reader = format!("(concept (?x :out/any* ?v) (?x :k/r* ({pick} ?v)))");
            for order in ORDERS {
                let forms = order.map(|at| [base, recursive, reader.as_str()][at]);
                // In one document, and each form in one of its own.
                let mut whole = Notebook::open().await?;
                whole
                    .submit(&format!("{CLAIMS} {} {FACTS}", forms.join(" ")))
                    .await?;
                let whole = whole.submit(SELECT).await?.0;
                assert_eq!(whole.len(), 2, "{forms:?}");
                for row in expected.iter().filter(|row| !row.is_empty()) {
                    assert!(whole.iter().any(|it| it == row), "{forms:?}: {whole:?}");
                }
                let mut split = Notebook::open().await?;
                split.submit(&format!("{CLAIMS} {FACTS}")).await?;
                for form in forms {
                    split.submit(form).await?;
                }
                let split = split.submit(SELECT).await?.0;
                assert_eq!(split, whole, "{forms:?}, split");
            }
        }
    }
    Ok(())
}

/// Values stored under the relation itself are ranked with those derived, in
/// whichever order they were written: by a rule, and in a concept's head. The
/// relation is a `deduce`'s, since nothing is stored under a concept.
#[dialog_common::test]
async fn it_ranks_every_value_stored_under_the_relation() -> Result<()> {
    for (recursive, _) in DEFINITIONS {
        let Some((_, premises)) = recursive.split_once("(concept (?x :k/r* ?v) ") else {
            anyhow::bail!("{recursive} defines the relation");
        };
        let premises = premises.trim_end_matches(')');
        let recursive = format!("(deduce {{:when #{{{premises})}} :assert #{{(?x :k/r* ?v)}}}})");
        for order in ORDERS {
            for (pick, expected) in [("max", 9), ("min", 0)] {
                let mut notebook = Notebook::open().await?;
                notebook
                    .submit(&format!(
                        "{CLAIMS}
                         (deduce {{:when #{{(?x :c/n* ?v)}} :assert #{{(?x :k/r* ?v)}}}}) {recursive}
                         (concept (?x :out/any* ?v) (?x :k/r* ({pick} ?v)))
                         (concept (?x :out/head {{:at ({pick} ?v)}}) (?x :k/r* ?v))
                         (assert (p:1 :c/n* 5)) (assert (p:2 :c/up p:1))"
                    ))
                    .await?;
                for value in order.map(|at| [0, 9, 3][at]) {
                    notebook
                        .submit(&format!("(assert (p:1 :k/r* {value}))"))
                        .await?;
                }
                for (relation, value, row) in [
                    ("out/any*", "?v", expected.to_string()),
                    ("out/head", "{:at ?v}", format!("{{:at {expected}}}")),
                ] {
                    let rows = notebook
                        .submit(&format!("(select (?x :{relation} {value}))"))
                        .await?
                        .0;
                    let parent = format!("(p:1 :{relation} {row})");
                    assert!(
                        rows.contains(&parent),
                        "{pick}, {recursive}, {order:?}: {rows:?}"
                    );
                    // The parent's values, those stored among them, are the
                    // child's where the concept reads the parent's.
                    let child = format!("(p:2 :{relation} {row})");
                    assert_eq!(
                        rows.contains(&child),
                        recursive.contains(":c/up"),
                        "{pick}, {recursive}, {order:?}: {rows:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Kept live, the rule answers what it answers anew after each write.
async fn picks_live<E: Writer>(mut notebook: Notebook<E>, select: &str) -> Result<()> {
    let query = {
        let mut reader = Notebook::open().await?;
        reader.submit(CLAIMS).await?;
        reader.select(select)?
    };
    let mut live = Live::new(notebook.branch.clone()).standing(&query)?;
    let mut held = Vec::new();
    for (write, expected) in [
        (FACTS, vec!["(p:1 :out/any* 5)", "(p:2 :out/any* 5)"]),
        (
            "(assert (p:1 :c/n* 9))",
            vec!["(p:1 :out/any* 9)", "(p:2 :out/any* 9)"],
        ),
        (
            "(retract (p:1 :c/n* 9)) (retract (p:1 :c/n* 5))",
            vec!["(p:1 :out/any* 1)", "(p:2 :out/any* 3)"],
        ),
        ("(retract (p:1 :c/n* 1))", vec!["(p:2 :out/any* 3)"]),
    ] {
        if write == FACTS {
            notebook
                .submit(&format!(
                    "{CLAIMS} (concept (?x :k/r* ?v) (?x :c/n* ?v)) {}
                     (concept (?x :out/any* ?v) (?x :k/r* (max ?v)))",
                    DEFINITIONS[1].0
                ))
                .await?;
        }
        notebook.submit(write).await?;
        assert_eq!(notebook.submit(select).await?.0, expected, "after {write}");
        if let Some(rows) = live.poll(&notebook.operator).await? {
            held = rows.iter().map(ToString::to_string).collect();
            held.sort();
        }
        assert_eq!(held, expected, "live, after {write}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_pick_live_on_a_volatile_branch() -> Result<()> {
    picks_live(Notebook::open().await?, SELECT).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_keeps_the_pick_live_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_pick_live_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    picks_live(Notebook::on(session, branch)?, SELECT).await
}

/// `last` is a pick of a head's field alone, so a premise never asks a
/// concept that reads itself for the cause it would rank by.
#[dialog_common::test]
async fn it_refuses_last_in_a_premise_where_it_is_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{CLAIMS} {}", DEFINITIONS[0].0))
        .await?;
    let error = notebook
        .submit("(concept (?x :out/any* ?v) (?x :k/r* (last ?v)))")
        .await
        .expect_err("a premise takes no last")
        .downcast::<Error>()?;
    assert!(matches!(error, Error::Refused(_)), "{error:?}");
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
