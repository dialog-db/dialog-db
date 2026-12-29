//! A claim and a concept of one name (#1848). The claim gives the relation a
//! place for facts, the concept is a rule that concludes it, and what is
//! written stands beside what is derived: a starred relation answers both,
//! and one of one value the newer, the same on every replica.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::live::Live;
use dialog_repository::{Branch, Download};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

const CLAIMS: &str = "(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/bought :the demo.grocery/bought :as entity)
(concept :grocery/item :the demo.grocery/item :as {:name text})
(concept :grocery/label :the demo.grocery/label :as text)";

const CONCEPTS: &str = "(concept :grocery/item :the demo.grocery/item :as {:name text})
                        (rule (deduce (?i :grocery/item {:name ?n})) (?i :grocery/name ?n))
(rule (deduce (?i :grocery/label* ?n)) (?i :grocery/name ?n))";

const ITEM: &str = "(select (item:milk :grocery/item {:name ?n}))";
const LABEL: &str = "(select (item:milk :grocery/label* ?n))";

fn item(name: &str) -> String {
    format!("(item:milk :grocery/item {{:name \"{name}\"}})")
}

fn labels(names: &[&str]) -> Vec<String> {
    let label = |name: &&str| format!("(item:milk :grocery/label* \"{name}\")");
    names.iter().map(label).collect()
}

/// Writes of a relation a concept derives, each with the item and the
/// labels read after it.
fn writes() -> Vec<(String, &'static str, Vec<&'static str>)> {
    vec![
        (
            r#"(assert (item:milk :grocery/name "Milk"))"#.into(),
            "Milk",
            vec!["Milk"],
        ),
        (
            format!("(assert {})", item("Oat milk")),
            "Oat milk",
            vec!["Milk"],
        ),
        (
            r#"(assert (item:milk :grocery/label* "White"))"#.into(),
            "Oat milk",
            vec!["Milk", "White"],
        ),
        // The rule's fact is the newer now.
        (
            r#"(assert (item:milk :grocery/name "Whole milk"))"#.into(),
            "Whole milk",
            vec!["White", "Whole milk"],
        ),
        // An effect writes it too.
        (
            r#"(rule (?i :grocery/bought ?shop) (retract (?i :grocery/bought ?shop))
                 (assert (?i :grocery/item {:name "Bought"})))
               (assert (item:milk :grocery/bought shop:x))"#
                .into(),
            "Bought",
            vec!["White", "Whole milk"],
        ),
        // What is taken back is what was written; the rule still concludes.
        (
            format!(
                "(retract {}) (retract (item:milk :grocery/label* \"White\"))",
                item("Bought")
            ),
            "Whole milk",
            vec!["Whole milk"],
        ),
    ]
}

macro_rules! follow {
    ($open:expr, $documents:expr) => {
        let mut notebook = $open;
        for document in $documents {
            notebook.submit(document).await?;
        }
        let env = notebook.operator.clone();
        let mut kept = Live::new(notebook.branch.clone()).standing(notebook.select(ITEM)?)?;
        let mut current = Vec::new();
        for (write, name, named) in writes() {
            notebook.submit(&write).await?;
            let read = notebook.submit(ITEM).await?.0;
            assert_eq!(read, [item(name)], "after {write}");
            let mut read = notebook.submit(LABEL).await?.0;
            read.sort();
            assert_eq!(read, labels(&named), "after {write}");
            if let Some(rows) = kept.poll(&env).await? {
                current = rows.iter().map(ToString::to_string).collect();
            }
            assert_eq!(current, [item(name)], "kept, after {write}");
        }
    };
}

/// In one document the claims stand before the concepts or after them, and
/// in two the claims come first.
#[dialog_common::test]
async fn it_writes_beside_what_a_concept_derives() -> Result<()> {
    let first = format!("{CLAIMS}\n{CONCEPTS}");
    let last = format!("{CONCEPTS}\n{CLAIMS}");
    for documents in [vec![first.as_str()], vec![&last], vec![CLAIMS, CONCEPTS]] {
        follow!(Notebook::open().await?, documents);
    }
    Ok(())
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_writes_beside_what_a_concept_derives` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_beside_what_a_concept_derives_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    follow!(Notebook::on(session, branch)?, [CLAIMS, CONCEPTS]);
    Ok(())
}

/// A concept and the `deduce` it stands for are one rule, and a write beside
/// either is answered alike.
#[dialog_common::test]
async fn it_is_the_rule_a_deduce_writes() -> Result<()> {
    let deduce =
        "(deduce {:when #{(?i :grocery/name ?n)} :assert #{(?i :grocery/item {:name ?n})}})";
    let concept = "(concept :grocery/item :the demo.grocery/item :as {:name text})
                   (rule (deduce (?i :grocery/item {:name ?n})) (?i :grocery/name ?n))";
    let mut answers = Vec::new();
    for rule in [concept, deduce] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(rule).await?;
        for write in [
            r#"(assert (item:milk :grocery/name "Milk"))"#.to_string(),
            format!("(assert {})", item("Oat milk")),
        ] {
            notebook.submit(&write).await?;
            answers.push(notebook.submit(ITEM).await?.0);
        }
    }
    let (concluded, deduced) = answers.split_at(2);
    assert_eq!(concluded, deduced);
    assert_eq!(concluded[1], [item("Oat milk")]);
    Ok(())
}

/// Of two claims of one name, a write of either is taken, the one a concept
/// derives into among them. A record another claim's is refused as before.
#[dialog_common::test]
async fn it_writes_each_claim_of_a_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :item/name :the xyz.item/name :as text)
               (concept :pair/card :the xyz.pair/card :as {:name text})
               (concept :pair/card :the xyz.pair/other :as {:title text})
               (rule (deduce (?i :pair/card {:title ?t})) (?i :item/name ?t))"#,
        )
        .await?;
    for fact in [
        r#"(i:5 :pair/card {:name "plain"})"#,
        r#"(i:5 :pair/card {:title "written"})"#,
    ] {
        notebook.submit(&format!("(assert {fact})")).await?;
    }
    let read = notebook
        .submit("(select (i:5 :pair/card {:title ?t}))")
        .await?;
    assert_eq!(read.0, [r#"(i:5 :pair/card {:title "written"})"#]);
    let refused = notebook
        .submit(r#"(assert (i:5 :pair/card {:other "x"}))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(refused, Err(Ok(Error::Unfitting(..)))),
        "{refused:?}"
    );
    Ok(())
}

async fn pull(into: &Notebook, from: &Branch) -> Result<()> {
    let env = &into.operator;
    into.branch.set_upstream(from).perform(env).await?;
    into.branch
        .pull(Download::MinimalRanges)
        .perform(env)
        .await?;
    Ok(())
}

/// One replica defines the concept and another writes the relation, neither
/// knowing of the other: after a sync both read the same.
#[dialog_common::test]
async fn it_reads_alike_on_two_replicas() -> Result<()> {
    let (mut alice, mut bob) = Notebook::open_two().await?;
    alice.submit(&format!("{CLAIMS}\n{CONCEPTS}")).await?;
    bob.submit(CLAIMS).await?;
    alice
        .submit(r#"(assert (item:milk :grocery/name "Milk"))"#)
        .await?;
    bob.submit("(assert (item:eggs :grocery/name \"Eggs\"))")
        .await?;
    bob.submit("(assert (item:eggs :grocery/name \"Brown eggs\"))")
        .await?;
    bob.submit(&format!("(assert {})", item("Oat milk")))
        .await?;
    pull(&alice, &bob.branch).await?;
    pull(&bob, &alice.branch).await?;
    for notebook in [&mut alice, &mut bob] {
        assert_eq!(notebook.submit(ITEM).await?.0, [item("Oat milk")]);
    }
    bob.submit(r#"(assert (item:milk :grocery/name "Whole milk"))"#)
        .await?;
    pull(&alice, &bob.branch).await?;
    for notebook in [&mut alice, &mut bob] {
        assert_eq!(notebook.submit(ITEM).await?.0, [item("Whole milk")]);
    }
    Ok(())
}

/// The claim is asked for however the rule is written: with `rule`, with
/// something said of it, and by a macro, alone or beside a view.
#[dialog_common::test]
async fn it_refuses_a_rule_no_claim_declares_however_it_is_written() -> Result<()> {
    const NAME: &str = "(concept :grocery/name :the demo.grocery/name :as text)";
    const RULE: &str = "(deduce (?i :grocery/item {:name ?n})) (?i :grocery/name ?n)";
    // The relations are what the form gives, whose claims are its document's.
    const MADE: &str = "(rule (deduce (?i ?item {:name ?n})) (?i :grocery/name ?n))";
    const VIEW: &str = "(view/html (?i ?page [:p ?n]) (?i :grocery/name ?n))";
    let made = |forms: &[&str]| {
        let conclude = |form: &&str| format!("(?f :syntax-expansion* `{form})");
        let conclusions: Vec<_> = forms.iter().map(conclude).collect();
        format!(
            "(deduce {{:when #{{(?f :syntax-form `(app/items ?i ?n ?item ?page))}} :assert #{{{}}}}}) \
             (app/items ?i ?n :grocery/item :grocery/page)",
            conclusions.join(" ")
        )
    };
    for text in [
        format!("(rule {RULE})"),
        format!("(rule {RULE} @name :app/items)"),
        made(&[MADE]),
        made(&[VIEW, MADE]),
        made(&[MADE, VIEW]),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(NAME).await?;
        let refused = notebook.submit(&text).await.expect_err("refused");
        let said = refused.downcast::<Error>()?;
        assert!(
            matches!(&said, Error::ClaimlessConcept(_, name, _) if name == "grocery/item"),
            "{text}: {said:?}"
        );
        let mut notebook = Notebook::open().await?;
        let claim = "(concept :grocery/item :the demo.grocery/item :as {:name text})";
        notebook.submit(&format!("{NAME} {claim} {text}")).await?;
        // What a rule beside a view concludes is written as any relation is.
        notebook
            .submit(r#"(assert (item:eggs :grocery/item {:name "Eggs"}))"#)
            .await?;
    }
    Ok(())
}

/// A concept whose name no claim declares is refused, `Error::ClaimlessConcept`,
/// with the claim to write, and nothing of its document is kept. With that
/// claim beside it, before it or after, it is accepted and answers.
#[dialog_common::test]
async fn it_refuses_a_concept_no_claim_declares() -> Result<()> {
    const NAME: &str = "(concept :grocery/name :the demo.grocery/name :as text)
(assert (item:milk :grocery/name \"Milk\"))";
    for (concept, claim, select, row) in [
        (
            "(rule (deduce (?i :grocery/item {:name ?n})) (?i :grocery/name ?n))",
            "(concept :grocery/item :the domain.name/item :as {:name text})",
            ITEM,
            item("Milk"),
        ),
        (
            "(rule (deduce (?i :grocery/label* ?n)) (?i :grocery/name ?n))",
            "(concept :grocery/label :the domain.name/label :as text)",
            LABEL,
            "(item:milk :grocery/label* \"Milk\")".to_string(),
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(NAME).await?;
        let before = notebook.branch.revision();
        let refused = notebook
            .submit(&format!(
                "(assert (item:eggs :grocery/name \"kept?\"))\n{concept}"
            ))
            .await;
        let said = refused.expect_err("refused").downcast::<Error>()?;
        assert!(matches!(said, Error::ClaimlessConcept(..)), "{said:?}");
        assert!(said.to_string().contains(claim), "{said}");
        assert_eq!(notebook.branch.revision(), before);
        let written = claim.replace("domain.name", "demo.grocery");
        for document in [
            format!("{written}\n{concept}"),
            format!("{concept}\n{written}"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&format!("{NAME}\n{document}")).await?;
            assert_eq!(notebook.submit(select).await?.0, [row.as_str()]);
        }
    }
    Ok(())
}

/// A replica holding what an earlier release stored for a concept no claim
/// declared, a rule concluding `concept.grocery/item`, opens and answers as
/// before; the same concept written with its claim is a rule of its own
/// beside it, which reads of its name answer, and the earlier rule is
/// retracted by its identity.
async fn an_earlier_rule_stands(mut notebook: Notebook) -> Result<()> {
    const EARLIER: &str = "(concept :grocery/name :the demo.grocery/name :as text)
(concept :earlier/item :the concept.grocery/item :as {:name text})
(rule (deduce (?i :earlier/item {:name ?n})) (?i :grocery/name ?n))
(assert (item:milk :grocery/name \"Milk\"))";
    const READ: &str = "(select (item:milk :earlier/item {:name ?n}))";
    let earlier = "(item:milk :earlier/item {:name \"Milk\"})";
    notebook.submit(EARLIER).await?;
    assert_eq!(notebook.submit(READ).await?.0, [earlier]);

    notebook.submit(&format!("{CLAIMS}\n{CONCEPTS}")).await?;
    assert_eq!(notebook.submit(ITEM).await?.0, [item("Milk")]);
    notebook
        .submit(&format!("(assert {})", item("Oat milk")))
        .await?;
    assert_eq!(notebook.submit(ITEM).await?.0, [item("Oat milk")]);
    assert_eq!(notebook.submit(READ).await?.0, [earlier]);

    let checked = dialog_notation::compiler::check(&dialog_notation::Analyzer::new()?, EARLIER);
    let rule = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            dialog_notation::Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .expect("a rule");
    notebook.submit(&format!("(uninstall {rule})")).await?;
    assert!(notebook.submit(READ).await?.0.is_empty());
    assert_eq!(notebook.submit(ITEM).await?.0, [item("Oat milk")]);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_rule_of_a_concept_no_claim_declared() -> Result<()> {
    an_earlier_rule_stands(Notebook::open().await?).await
}
