//! A type an author writes in what each item of a list matches, `[... {:a (text
//! _)}]`, is asked of every item, wherever the pattern stands.

use anyhow::{Context as _, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const FACTS: &str = r#"
(concept :k/m :the xyz.k/m :as any)
(concept :k/n :the xyz.k/n :as any)
(concept :k/out :the xyz.k/out :as any)
(assert (s:text :k/m [{:a "b"}]))
(assert (s:num :k/m [{:a 4}]))
(assert (s:mixed :k/m [{:a "b"} {:a 4}]))
(assert (s:words :k/m ["a" "b"]))
(assert (s:none :k/m []))"#;

/// The names of the subjects a select of `premises` gives, by their own.
async fn found(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let rows = notebook.submit(text).await.context(text.to_string())?.0;
    let mut names: Vec<String> = rows
        .iter()
        .filter_map(|row| row.trim_start_matches('(').split([' ', ')']).next())
        .map(|name| name.trim_start_matches("s:").to_string())
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// Each pattern with the subjects it holds of, what a blank or a variable of
/// that type says alike.
const PATTERNS: [(&str, &[&str]); 9] = [
    ("[{:a (text _)}]", &["text"]),
    ("[... {:a (text _)}]", &["none", "text"]),
    ("[... {:a (text ?x)}]", &["none", "text"]),
    ("[... {:a (natural ?x)}]", &["none", "num"]),
    ("[... {:a ?x}]", &["mixed", "none", "num", "text"]),
    ("[... (text _)]", &["none", "words"]),
    ("[... (text ?x)]", &["none", "words"]),
    ("[(text _) ... (text ?x)]", &["words"]),
    ("[... {:a (text ?x)} {:a (natural _)}]", &["mixed", "num"]),
];

#[dialog_common::test]
async fn it_asks_the_type_of_each_item() -> Result<()> {
    let mut wrong = Vec::new();
    let every = ["mixed", "none", "num", "text", "words"];
    for (pattern, expected) in PATTERNS {
        let others: Vec<&str> = every
            .into_iter()
            .filter(|name| !expected.contains(name))
            .collect();
        for (rule, select, expected) in [
            ("", format!("(select (?t :k/m {pattern}))"), expected),
            (
                "",
                format!("(select (?t :k/m ?v) (?v = {pattern}))"),
                expected,
            ),
            (
                "(rule (deduce (?t :k/out true)) (?t :k/m PATTERN))",
                "(select (?t :k/out ?o))".into(),
                expected,
            ),
            (
                "(rule (deduce (?t :k/out true)) (?t :k/m ?v) (?v = PATTERN))",
                "(select (?t :k/out ?o))".into(),
                expected,
            ),
            (
                "(rule (deduce (?t :k/out true)) (?t :k/m _) (unless (?t :k/m PATTERN)))",
                "(select (?t :k/out ?o))".into(),
                &others[..],
            ),
        ] {
            // An `unless` binds nothing, so it says a variable as a blank.
            let pattern = match rule.contains("unless") {
                true => pattern.replace("?x", "_"),
                false => pattern.to_string(),
            };
            let rule = rule.replace("PATTERN", &pattern);
            let mut notebook = Notebook::open().await?;
            notebook.submit(FACTS).await?;
            if !rule.is_empty()
                && let Err(error) = notebook.submit(&rule).await
            {
                wrong.push(format!("{rule}: {error:#}"));
                continue;
            }
            match found(&mut notebook, &select).await {
                Ok(names) if names == expected => {}
                other => wrong.push(format!("{rule} {select}: {other:?}, not {expected:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The variable holds the list of what it took of each item, and a rule
/// concludes that.
#[dialog_common::test]
async fn it_takes_the_values_of_every_item() -> Result<()> {
    for pattern in [
        "[... {:a (text ?x)}]",
        "[... {:a ?x}]",
        "[... {:a (natural ?x)}]",
        "[... (text ?x)]",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(FACTS).await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?t :k/out ?x)) (?t :k/m {pattern}))"
            ))
            .await?;
        let rows = notebook.submit("(select (?t :k/out ?x))").await?.0;
        let has = |row: &str| rows.iter().any(|found| found == row);
        assert!(has("(s:none :k/out [])"), "{pattern}: {rows:?}");
        assert_eq!(
            has(r#"(s:text :k/out ["b"])"#),
            !pattern.contains("natural") && pattern.contains(":a"),
            "{pattern}: {rows:?}"
        );
        assert_eq!(
            has("(s:num :k/out [4])"),
            !pattern.contains("text"),
            "{pattern}: {rows:?}"
        );
        assert_eq!(
            has(r#"(s:words :k/out ["a" "b"])"#),
            pattern == "[... (text ?x)]",
            "{pattern}: {rows:?}"
        );
    }
    Ok(())
}

/// Of a relation of one value the newest the pattern holds of is found, and a
/// newer one with another type in it hides nothing.
#[dialog_common::test]
async fn it_finds_the_value_an_item_of_another_type_would_hide() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(FACTS).await?;
    // Two that are not known to follow one another are both held.
    notebook
        .submit(r#"(assert (s:both :k/n* [{:a "b"}])) (assert (s:both :k/n* [{:a 4}]))"#)
        .await?;
    for pattern in [
        "[{:a (text _)}]",
        "[... {:a (text _)}]",
        "[... {:a (text ?x)}]",
        "[... {:a (natural ?x)}]",
    ] {
        let names = found(&mut notebook, &format!("(select (?t :k/n {pattern}))")).await?;
        assert_eq!(names, ["both"], "{pattern}");
    }
    let names = found(&mut notebook, "(select (?t :k/n [... {:a (boolean ?x)}]))").await?;
    assert_eq!(names, [""; 0]);
    Ok(())
}
