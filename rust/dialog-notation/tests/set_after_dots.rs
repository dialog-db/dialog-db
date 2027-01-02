//! A set after `...`: a tuple takes its members, and so does another set, where
//! the set was read, `?tags`, and where it is gathered, `(distinct ?t)`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const STORED: &str = r#"
    (concept :s/tag :the demo.s/tag :as text)
    (concept :s/set :the demo.s/set :as any)
    (concept :s/name :the demo.s/name :as text)
    (concept :o/a :the demo.o/a :as any)
    (assert (s:1 :s/name "one" :s/set #{2 1 "b"})) (assert (s:2 :s/name "two" :s/set #{}))
    (assert (s:1 :s/tag* "b")) (assert (s:1 :s/tag* "a"))"#;

async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(STORED).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(text).await.context(text.to_string())?;
    rows.sort();
    Ok(rows)
}

/// A set that was read, and one that is gathered, in a tuple and in a set: what
/// a rule concludes and what a select shows is the same, in the same order.
#[dialog_common::test]
async fn it_takes_the_members_of_a_set_wherever_dots_stand() -> Result<()> {
    for (value, premise, one, two) in [
        ("[9 ... ?set]", "(?s :s/set ?set)", r#"[9 "b" 1 2]"#, "[9]"),
        (
            "[9 ... ?set 8]",
            "(?s :s/set ?set)",
            r#"[9 "b" 1 2 8]"#,
            "[9 8]",
        ),
        (
            "[9 ... (distinct ?t)]",
            "(?s :s/tag* ?t)",
            r#"[9 "a" "b"]"#,
            "[9]",
        ),
        ("#{1 ... ?set}", "(?s :s/set ?set)", r#"#{"b" 1 2}"#, "#{1}"),
        (
            r#"#{"a" 9 ... (distinct ?t)}"#,
            "(?s :s/tag* ?t)",
            r#"#{"a" "b" 9}"#,
            r#"#{"a" 9}"#,
        ),
        (
            "{:in #{9 ... (distinct ?t)}}",
            "(?s :s/tag* ?t)",
            r#"{:in #{"a" "b" 9}}"#,
            "{:in #{9}}",
        ),
    ] {
        let mut notebook = open().await?;
        let rule = format!("(rule (deduce (?s :o/a {value})) (?s :s/name _) {premise})");
        answers(&mut notebook, &rule).await?;
        assert_eq!(
            answers(&mut notebook, "(?s :o/a ?v)").await?,
            [format!("(s:1 :o/a {one})"), format!("(s:2 :o/a {two})")],
            "{rule}"
        );
        // What is stored is shown as a rule that is the same one.
        let stored = "(?rule :syntax `(rule ... _))";
        let shown = answers(&mut notebook, stored).await?;
        let [rule] = shown.as_slice() else {
            anyhow::bail!("{shown:?}");
        };
        let form = (rule.split_once('\'')).context("no form")?.1;
        answers(&mut notebook, &form[..form.len() - 1]).await?;
        assert_eq!(answers(&mut notebook, stored).await?, shown, "{form}");

        let select = format!(
            "(query (deduce (my:row :my/row* {{:v {value}}})) (s:1 :s/name _) {})",
            premise.replace("?s ", "s:1 ")
        );
        assert_eq!(
            answers(&mut notebook, &select).await?,
            [format!("{{:v {one}}}")],
            "{select}"
        );
    }
    Ok(())
}

/// `[9 ... ?rest]` is one tuple of the tuple `["a" "b"]` and of the set `#{"a"
/// "b"}`, so a tuple that is read is equal to it whichever of them another
/// condition reads, in whatever order the conditions stand. Where none does,
/// `?rest` is the tuple.
#[dialog_common::test]
async fn it_compares_a_tuple_with_the_collection_read_beside_it() -> Result<()> {
    let mut notebook = open().await?;
    let facts = r#"
        (concept :l/all :the demo.l/all :as any)
        (concept :l/rest :the demo.l/rest :as any)
        (assert (l:1 :l/all [9 "a" "b"])) (assert (l:2 :l/all [9 "b" "a"])) (assert (l:3 :l/all [9]))
        (assert (r:1 :l/rest ["a" "b"])) (assert (r:2 :l/rest #{"b" "a"}))
        (assert (r:3 :l/rest ["b" "a"])) (assert (r:4 :l/rest #{})) (assert (r:5 :l/rest []))"#;
    answers(&mut notebook, facts).await?;
    let pairs = [
        "[l:1 r:1]",
        "[l:1 r:2]",
        "[l:2 r:3]",
        "[l:3 r:4]",
        "[l:3 r:5]",
    ];
    for premises in [
        "(?l :l/all ?all) (?r :l/rest ?rest) (?all = [9 ... ?rest])",
        "(?r :l/rest ?rest) (?all = [9 ... ?rest]) (?l :l/all ?all)",
        "(?all = [9 ... ?rest]) (?l :l/all ?all) (?r :l/rest ?rest)",
        "(?l :l/all [9 ... ?rest]) (?r :l/rest ?rest)",
        "(?r :l/rest ?same) (?l :l/all ?all) (?all = [9 ... ?rest]) (?rest = ?same)",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l ?r])) {premises})");
        assert_eq!(answers(&mut notebook, &select).await?, pairs, "{select}");
    }
    // Read of the same entity, and of one that is named.
    answers(&mut notebook, r#"(assert (l:1 :l/rest #{"a" "b"}))"#).await?;
    for premises in [
        "(?l :l/rest ?rest) (?l :l/all ?all) (?all = [9 ... ?rest])",
        "(l:1 :l/rest ?rest) (?l :l/all ?all) (?all = [9 ... ?rest])",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l])) {premises})");
        assert_eq!(
            answers(&mut notebook, &select).await?,
            ["[l:1]"],
            "{select}"
        );
    }
    for premises in [
        "(?l :l/all ?all) (?all = [9 ... ?rest])",
        "(?l :l/all [9 ... ?rest])",
        "(?l :l/all ?all) (?all = [9 ... ?rest]) (?all = [?n ... ?other])",
        "(?l :l/all ?all) (?all = [9 ... ?rest]) (?rest = ?same)",
    ] {
        let select = format!("(query (deduce (my:row :my/row* [?l ?rest])) {premises})");
        assert_eq!(
            answers(&mut notebook, &select).await?,
            [r#"[l:1 ["a" "b"]]"#, r#"[l:2 ["b" "a"]]"#, "[l:3 []]"],
            "{select}"
        );
    }
    Ok(())
}
