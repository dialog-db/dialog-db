//! `(count ?x)` in a head is 0, and `(distinct ?x)` the empty set, where
//! nothing is found; what each is counted for is named by a condition outside
//! of what is counted, or the rule is refused. `(?n = (count ?x))` says the
//! same in a premise, and other premises may read `?n`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = r#"
    (concept :post/title :the app.post/title :as text)
    (concept :post/tag :the app.post/tag :as text)
    (concept :post/mark :the app.post/mark :as natural)
    (concept :post/link :the app.post/link :as entity)
    (concept :post/entry :the app.post.entry :as {text natural})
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
    (assert (p:1 :post/entry* {"a" 1}))
    (assert (p:1 :post/entry* {"b" 2}))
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
        answers("(p:1 :out/one (count ?t))", "(p:9 :post/tag* ?t)").await?,
        ["0", "-"]
    );
    Ok(())
}

/// Only what is counted says which post is meant, so one without could have no
/// 0: refused, and the message shows the condition that is missing.
#[dialog_common::test]
fn it_refuses_a_count_for_what_nothing_else_names() -> Result<()> {
    for (head, body, line) in [
        ("(count ?t)", TAG, "(?p :post/tag* _)"),
        ("(distinct ?t)", TAG, "(?p :post/tag* _)"),
        ("{:n (count ?t)}", TAG, "(?p :post/tag* _)"),
        ("[... (distinct ?t)]", TAG, "(?p :post/tag* _)"),
        ("(count ?q)", "(?q :post/link* ?p)", "(_ :post/link* ?p)"),
    ] {
        let text = format!("{CLAIMED}\n(rule (deduce (?p :out/one {head})) {body})");
        let checked = check(&Analyzer::new()?, &text);
        let refused: Vec<_> = checked.refusals().collect();
        assert_eq!(refused.len(), 1, "{head}: {refused:?}");
        assert!(
            matches!(&refused[0].refusal, Some(Error::Shape(ShapeError::Unrooted { free, line: shown }))
                if free == "p" && shown == line),
            "{head}: {:?}",
            refused[0]
        );
        assert!(refused[0].message.contains(line), "{head}");
        // The line it shows is all that is missing.
        let cured = text.replace(body, &format!("{body} {line}"));
        assert_eq!(
            check(&Analyzer::new()?, &cured).refusals().count(),
            0,
            "{cured}"
        );
    }
    Ok(())
}

/// A premise names a count or a set, and others read it.
#[dialog_common::test]
async fn it_names_a_count_in_a_premise() -> Result<()> {
    let counted = format!("{TITLE} {TAG} (?n = (count ?t))");
    let gathered = format!("(?p :post/title ?x) {TAG} (?s = (distinct ?t))");
    // A post's link leads to one with a title and no tag.
    let linked = format!("{TITLE} (?p :post/link* ?q) (?q :post/title ?x) (?q :post/tag* ?t)");
    for (head, body, wanted) in [
        ("(?p :out/one ?n)", counted.clone(), ["2", "0"]),
        (
            "(?p :out/one {:n ?n})",
            counted.clone(),
            ["{:n 2}", "{:n 0}"],
        ),
        (
            "(?p :out/one ?n)",
            format!("{counted} (?n > 0)"),
            ["2", "-"],
        ),
        (
            "(?p :out/one ?n)",
            format!("{counted} (?n < 2)"),
            ["-", "0"],
        ),
        (
            "(?p :out/one ?m)",
            format!("{counted} ({{:of ?n :with 1}} math-sum ?m)"),
            ["3", "1"],
        ),
        (
            "(?p :out/one ?s)",
            gathered.clone(),
            [r##"#{"x" "y"}"##, "#{}"],
        ),
        (
            "(?p :out/one ?x)",
            format!("{gathered} (?s = #{{}})"),
            ["-", "\"b\""],
        ),
        // Through a post that nothing else names, and each count its own
        // branch: a title is there though no tag is.
        (
            "(?p :out/one {:x ?a :t ?b})",
            format!("{linked} (?a = (count ?x)) (?b = (count ?t))"),
            ["{:t 0 :x 1}", "{:t 0 :x 0}"],
        ),
        (
            "(?p :out/one {:x ?a :t ?b})",
            format!("{linked} (?a = (count ?x)) (?b = (count ?t)) (?a > ?b)"),
            ["{:t 0 :x 1}", "-"],
        ),
        // The number a condition holds is met, and says which posts there are.
        (
            "(?p :out/one ?n)",
            format!("{TAG} (?p :post/mark* ?n) (?n = (count ?t))"),
            ["-", "-"],
        ),
        // The post and its title are tied by the first condition: an entry at the
        // title leads to what is counted alone.
        (
            "(?p :out/one {:x ?x :n ?n})",
            format!("(?p :post/title ?x) (?p :post/entry* {{?x ?e}}) (?n = (count ?e)) (?n < 9)"),
            ["{:n 1 :x \"a\"}", "{:n 0 :x \"b\"}"],
        ),
        // One for each value of what the head names beside it.
        (
            "(?p :out/one* {:t ?t :n (count ?m)})",
            format!("{TAG} (?p :post/mark* ?m) (?t = \"x\")"),
            ["{:n 2 :t \"x\"}", "-"],
        ),
    ] {
        assert_eq!(answers(head, &body).await?, wanted, "{head} of {body}");
    }
    Ok(())
}

/// A count that no premise reads is the one the head could say: one rule.
#[dialog_common::test]
fn it_stores_a_named_count_as_one_in_the_head() -> Result<()> {
    let stored = |head: &str, body: &str| -> Result<String> {
        let text = format!("{CLAIMED}\n(rule (deduce (?p :out/one {head})) {TITLE} {TAG} {body})");
        let checked = check(&Analyzer::new()?, &text);
        let mut rules = checked.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        rules
            .next()
            .ok_or_else(|| anyhow::anyhow!("{text}: {:?}", checked.refusals().count()))
    };
    for word in ["count", "distinct"] {
        let said = stored(&format!("({word} ?t)"), "")?;
        assert_eq!(stored("?n", &format!("(?n = ({word} ?t))"))?, said);
        assert_eq!(stored("?n", &format!("(({word} ?t) = ?n)"))?, said);
    }
    Ok(())
}

/// What a premise can't say of a count, with what to write in its place.
#[dialog_common::test]
fn it_refuses_a_count_that_is_not_of_its_own() -> Result<()> {
    let refused = |body: &str| -> Result<Error> {
        let text = format!("{CLAIMED}\n(rule (deduce (?p :out/one ?n)) {TITLE} {body})");
        let checked = check(&Analyzer::new()?, &text);
        let mut refused = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone());
        refused
            .next()
            .ok_or_else(|| anyhow::anyhow!("taken: {text}"))
    };
    // A read names what is read, never what that comes to.
    let error = refused("(?p :post/tag* (count ?n))")?;
    assert!(
        matches!(&error, Error::Unsupported(why)
            if why.contains("`(?p :post/tag* ?each) (?n = (count ?each))`")),
        "{error:?}"
    );
    // Of all of them at once, beside one of them.
    let marks = "(?p :post/mark* ?m) (?n = (count ?m))";
    let error = refused(&format!("{marks} (?n > ?m)"))?;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("beside ?m")),
        "{error:?}"
    );
    // Of a post that nothing else says there is.
    let text = format!("{CLAIMED}\n(rule (deduce (?p :out/one ?n)) {marks} (?n > 1))");
    let checked = check(&Analyzer::new()?, &text);
    let error = checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone());
    assert!(
        matches!(&error, Some(Error::Shape(ShapeError::Unrooted { free, line }))
            if free == "p" && line == "(?p :post/mark* _)"),
        "{error:?}"
    );
    Ok(())
}
