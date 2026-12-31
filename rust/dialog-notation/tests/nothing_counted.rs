//! `(count ?x)` in a head is 0, and `(distinct ?x)` the empty set, where
//! nothing is found; what each is counted for is named by a condition outside
//! of what is counted, or the rule is refused.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = r#"
    (concept :post/title :the app.post/title :as text)
    (concept :post/tag :the app.post/tag :as text)
    (concept :post/mark :the app.post/mark :as natural)
    (concept :post/link :the app.post/link :as entity)
    (concept :out/one :the app.out/one :as any)
    (concept :out/two :the app.out/two :as any)"#;

/// `p:1` has two tags, two marks and a link to `p:2`, which has a title alone.
const HELD: &str = r#"
    (assert (p:1 :post/title "a"))
    (assert (p:1 :post/tag* "x"))
    (assert (p:1 :post/tag* "y"))
    (assert (p:1 :post/mark* 3))
    (assert (p:1 :post/mark* 5))
    (assert (p:1 :post/link* p:2))
    (assert (p:2 :post/title "b"))"#;

const TITLE: &str = "(?p :post/title _)";
const TAG: &str = "(?p :post/tag* ?t)";

/// What `:out/one` is for `p:1` and `p:2`, `-` where it is no fact, under a
/// rule that deduces `head` of `body`.
async fn answers(head: &str, body: &str) -> Result<[String; 2]> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMED).await?;
    notebook.submit(HELD).await?;
    let heads = format!("(deduce {{:assert #{{{head}}} :when #{{{body}}}}})");
    notebook.submit(&heads).await?;
    let mut found = [String::new(), String::new()];
    for (found, post) in found.iter_mut().zip(["p:1", "p:2"]) {
        let read = notebook
            .submit(&format!("(select ({post} :out/one ?v))"))
            .await?
            .0;
        *found = match read.as_slice() {
            [] => "-".into(),
            [one] => one
                .trim_start_matches(&format!("({post} :out/one "))
                .trim_end_matches(')')
                .into(),
            several => format!("{several:?}"),
        };
    }
    Ok(found)
}

/// Alone, in a record, starred, beside another fact, and through a relation
/// that is read the other way round.
#[dialog_common::test]
async fn it_gives_zero_and_the_empty_set_where_nothing_is_found() -> Result<()> {
    let linked = "(?p :post/title _) (?q :post/link* ?p)";
    let both = &format!("{TITLE} {TAG}");
    let marked = &format!("{both} (?p :post/mark* ?m)");
    for (head, body, wanted) in [
        ("(?p :out/one (count ?t))", both.as_str(), ["2", "0"]),
        (
            "(?p :out/one (distinct ?t))",
            both,
            [r##"#{"x" "y"}"##, "#{}"],
        ),
        ("(?p :out/one {:n (count ?t)})", both, ["{:n 2}", "{:n 0}"]),
        ("(?p :out/one* (count ?t))", both, ["2", "0"]),
        (
            "(?p :out/one (count ?t)) (?p :out/two (distinct ?m))",
            marked,
            ["2", "0"],
        ),
        ("(?p :out/one (count ?q))", linked, ["0", "1"]),
        // Of nothing none is the greatest.
        ("(?p :out/one (max ?m))", marked, ["5", "-"]),
    ] {
        assert_eq!(answers(head, body).await?, wanted, "{head} of {body}");
    }
    Ok(())
}

/// A constant is what it is, whatever is found: it needs no condition.
#[dialog_common::test]
async fn it_counts_nothing_for_a_constant() -> Result<()> {
    assert_eq!(
        answers(
            "(p:1 :out/one (count ?t))",
            r#"(_ :post/tag* ?t) (?t starts-with "z")"#
        )
        .await?,
        ["0", "-"]
    );
    Ok(())
}

/// Only what is counted says which post is meant, so one without could have no
/// 0: refused, and the message shows the condition that is missing.
#[dialog_common::test]
fn it_refuses_a_count_for_what_nothing_else_names() -> Result<()> {
    for (head, body) in [
        ("(count ?t)", TAG),
        ("(distinct ?t)", TAG),
        ("{:n (count ?t)}", TAG),
        ("(count ?q)", "(?q :post/link* ?p)"),
    ] {
        let text = format!("{CLAIMED}\n(rule (deduce (?p :out/one {head})) {body})");
        let checked = check(&Analyzer::new()?, &text);
        let refused: Vec<_> = checked.refusals().collect();
        assert_eq!(refused.len(), 1, "{head}: {refused:?}");
        assert!(
            matches!(&refused[0].refusal, Some(Error::GathersUnbound(_, free)) if free == "?p"),
            "{head}: {:?}",
            refused[0]
        );
        assert!(refused[0].message.contains("(?p :app/name _)"), "{head}");
    }
    Ok(())
}
