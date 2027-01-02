//! An `unless` that ties a value that may be missing to a record or a tuple
//! keeps the subjects whose value is missing, as one that ties it to a
//! number does: a missing value is no record (#1908). It was accepted, and
//! every read of it failed at a subject without the value.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::apply::Writer;
use dialog_repository::PullEnv;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// `x:3` holds neither value, and `x:4` holds a tuple and no other.
const FACTS: &str = r#"
(concept :a/t :the xyz.a/t :as text)
(concept :k/q :the xyz.k/q :as any)
(concept :k/r :the xyz.k/r :as any)
(assert (x:1 :a/t "a")) (assert (x:1 :k/q {:m 1 :n {:o 1 :p 2}})) (assert (x:1 :k/r 1))
(assert (x:2 :a/t "b")) (assert (x:2 :k/q {:m 2 :n {:o 1}})) (assert (x:2 :k/r 5))
(assert (x:3 :a/t "c"))
(assert (x:4 :a/t "d")) (assert (x:4 :k/q [1 2]))"#;

/// What `?g` is tied to under the `unless`, what else is read for it, and
/// the subjects left.
const TIES: [(&str, &str, &[u8]); 8] = [
    ("4", "", &[1, 2, 3, 4]),
    ("{:m 1 ... _}", "", &[2, 3, 4]),
    ("{:m 2 :n {:o 1}}", "", &[1, 3, 4]),
    ("{:n {:p 2 ... _} ... _}", "", &[2, 3, 4]),
    ("{:m 1 :n _}", "", &[2, 3, 4]),
    ("[1 2]", "", &[1, 2, 3]),
    ("[_ 2]", "", &[1, 2, 3]),
    ("{:m ?h ... _}", "(?p :k/r (option ?h))", &[2, 3, 4]),
];

/// Every order of `items`.
fn orders(items: &[String]) -> Vec<Vec<String>> {
    items.iter().fold(vec![Vec::new()], |orders, item| {
        let longer = orders.into_iter().flat_map(|order: Vec<String>| {
            (0..=order.len()).map(move |at| {
                let mut order = order.clone();
                order.insert(at, item.clone());
                order
            })
        });
        longer.collect()
    })
}

/// The premises that read `?g`, tie it to `tied` under an `unless`, either
/// side first, and read what `beside` says.
fn premises(tied: &str, beside: &str, turned: bool) -> Vec<String> {
    let tie = match turned {
        true => format!("(unless ({tied} = ?g))"),
        false => format!("(unless (?g = {tied}))"),
    };
    let mut premises = vec!["(?p :a/t ?t)".into(), "(?p :k/q (option ?g))".into(), tie];
    premises.extend((!beside.is_empty()).then(|| beside.to_string()));
    premises
}

/// The subjects `x:1` to `x:4` that `rows` name, in their order.
fn named(rows: &[String]) -> Vec<u8> {
    let held = |at: &u8| rows.iter().any(|row| row.contains(&format!("x:{at} ")));
    (1..=4).filter(held).collect()
}

/// The rows of `text`, nothing of which is refused.
async fn answered<E: Writer>(notebook: &mut Notebook<E>, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{text}: {said:?}"
    );
    Ok(rows)
}

/// A select, a `deduce` in both spellings, a concept and an `induce` of the
/// same premises keep the same subjects, in every order of the premises and
/// of the tie's two sides.
#[dialog_common::test]
async fn it_keeps_what_has_no_value_in_every_form_and_order() -> Result<()> {
    let mut wrong = Vec::new();
    for (tied, beside, kept) in TIES {
        for turned in [false, true] {
            let mut notebook = Notebook::open().await?;
            answered(&mut notebook, FACTS).await?;
            for (at, order) in orders(&premises(tied, beside, turned))
                .into_iter()
                .enumerate()
            {
                let body = order.join(" ");
                // A select begins with a read of what is there.
                if body.starts_with("(?p :a/t") {
                    let rows = answered(&mut notebook, &asking(&body)).await?;
                    if named(&rows) != kept {
                        wrong.push(format!("(select {body}): {rows:?}"));
                    }
                }
                for (form, rule) in [
                    ("s", format!("(rule (deduce (?p :s/a{at} ?t)) {body})")),
                    (
                        "w",
                        format!("(deduce {{:when #{{{body}}} :assert #{{(?p :w/a{at} ?t)}}}})"),
                    ),
                    (
                        "c",
                        format!("(rule (deduce (?p :c/a{at} {{:v ?t}})) {body})"),
                    ),
                    (
                        "i",
                        format!(
                            "(induce {{:when #{{{body} (unless (?p :i/a{at} _))}} \
                                      :assert #{{(?p :i/a{at} ?t)}}}})"
                        ),
                    ),
                ] {
                    let claim = match form {
                        "c" => format!("(concept :c/a{at} :the xyz.c/a{at} :as {{:v any}})\n"),
                        _ => format!("(concept :{form}/a{at} :the xyz.{form}/a{at} :as any)\n"),
                    };
                    answered(&mut notebook, &format!("{claim}{rule}")).await?;
                    let read = format!("(select (?p :{form}/a{at} ?v))");
                    let rows = answered(&mut notebook, &read).await?;
                    if named(&rows) != kept {
                        wrong.push(format!("{rule}: {rows:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Such a rule that a peer wrote answers once it is pulled, the fact a value
/// was missing from is then followed, and a read beside it answers as before.
async fn answers_a_peers_rule<E: Writer + PullEnv>(
    main: &mut Notebook<E>,
    peer: &mut Notebook<E>,
) -> Result<()> {
    let body = premises("{:m 1 ... _}", "", false).join(" ");
    let rule = format!(
        "(concept :o/s :the xyz.o/s :as any)\n(rule (deduce (?p :o/s ?t)) {body})\n\
         (concept :o/c :the xyz.o/c :as {{:v any}})\n\
         (rule (deduce (?p :o/c {{:v ?t}})) {body})"
    );
    answered(
        main,
        "(concept :b/n :the xyz.b/n :as natural) (assert (y:1 :b/n 7))",
    )
    .await?;
    answered(peer, FACTS).await?;
    answered(peer, &rule).await?;
    let download = dialog_repository::Download::MinimalRanges;
    main.branch
        .set_upstream(&peer.branch)
        .perform(&main.operator)
        .await?;
    main.branch.pull(download).perform(&main.operator).await?;
    main.reopen(&[
        "(concept :b/n :the xyz.b/n :as natural) (assert (y:1 :b/n 7))",
        FACTS,
        &rule,
    ])?;
    let reads = ["(select (?p :o/s ?v))", "(select (?p :o/c ?v))"];
    for read in reads {
        assert_eq!(named(&answered(main, read).await?), [2, 3, 4], "{read}");
    }
    answered(main, "(assert (x:3 :k/q {:m 1}))").await?;
    for read in reads {
        assert_eq!(named(&answered(main, read).await?), [2, 4], "{read}");
    }
    let rows = answered(main, "(select (?y :b/n ?n))").await?;
    assert_eq!(rows, ["(y:1 :b/n 7)"]);
    Ok(())
}

/// A peer's rule on the volatile provider.
#[dialog_common::test]
async fn it_answers_a_peers_rule_on_a_volatile_branch() -> Result<()> {
    let (mut main, mut peer) = Notebook::open_two().await?;
    answers_a_peers_rule(&mut main, &mut peer).await
}

/// A peer's rule on the filesystem provider.
///
/// Native only: the filesystem provider is the native one. The web run of
/// `it_answers_a_peers_rule_on_a_volatile_branch` pins the same in a browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_peers_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branches) = filesystem::branches(root.path(), &["main", "other"]).await?;
    let [main, other] = &branches[..] else {
        anyhow::bail!("two branches");
    };
    let mut main = Notebook::on(operator.clone(), main.clone())?;
    let mut peer = Notebook::on(operator, other.clone())?;
    answers_a_peers_rule(&mut main, &mut peer).await
}

/// A session on a peer kept on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;
