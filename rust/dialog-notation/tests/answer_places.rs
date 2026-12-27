//! A fact of several relations with a pattern among them, read where a
//! select is not the only reader: in a view's premises, and in a concept
//! a subscription keeps standing. Each answers what the plain select of
//! the same fact answers (A5), which is answered by a report the notation
//! derives for the select alone.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, beside_unstored};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"(claim :t/name :the xyz.t/name :as text)
    (claim :t/rec :the xyz.t/rec :as {:name text :a integer :c (option text)})
    (claim :t/tag* :the xyz.t/tag :as text)"#;

const HELD: &[&str] = &[
    r#"(assert (x:1 :t/name "A"))"#,
    r#"(assert (x:2 :t/name "B"))"#,
    r#"(assert (x:3 :t/name "C"))"#,
    r#"(assert (x:1 :t/rec {:name "R" :a 1}))"#,
    r#"(assert (x:2 :t/rec {:name "S" :a 1 :c "c"}))"#,
    r#"(assert (x:3 :t/rec {:name "T" :a 2}))"#,
    r#"(assert (x:1 :t/tag* "p"))"#,
    r#"(assert (x:1 :t/tag* "q"))"#,
    r#"(assert (x:2 :t/tag* "r"))"#,
];

/// The fact read by every test here: a name, and a record matched by a
/// pattern naming one member.
const FACT: &str = "(?x :t/name ?a :t/rec {:a 1 ...})";

async fn holding(definitions: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{CLAIMS} {definitions}")).await?;
    assert!(beside_unstored(&said).is_empty(), "{said:?}");
    for write in HELD {
        notebook.submit(write).await?;
    }
    Ok(notebook)
}

/// The plain select of [`FACT`]: the subjects and names it answers.
async fn plain(notebook: &mut Notebook) -> Result<Vec<(String, String)>> {
    let (rows, _) = notebook.submit(&format!("(select {FACT})")).await?;
    assert_eq!(
        rows,
        vec![
            r#"(x:1 :t/name "A" :t/rec {:a 1 :name "R"})"#,
            r#"(x:2 :t/name "B" :t/rec {:a 1 :c "c" :name "S"})"#,
        ]
    );
    Ok(rows
        .iter()
        .map(|row| {
            let subject = row
                .trim_start_matches('(')
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .to_string();
            let name = row.split('"').nth(1).unwrap_or_default().to_string();
            (subject, name)
        })
        .collect())
}

/// A view whose premises read [`FACT`] draws a row for each match the
/// plain select answers, and none for the subject the pattern leaves
/// out.
#[dialog_common::test]
async fn a_view_reading_several_relations_with_a_pattern_answers_as_the_select() -> Result<()> {
    let mut notebook = holding(&format!("(view/html (?x :t/card [:p ?a]) {FACT})")).await?;
    let expected: Vec<String> = plain(&mut notebook)
        .await?
        .into_iter()
        .map(|(subject, name)| format!(r#"({subject} :t/card {{:html [:p "{name}"]}})"#))
        .collect();
    let (rows, _) = notebook.submit("(select (?x :t/card ?h))").await?;
    assert_eq!(rows, expected);
    Ok(())
}

/// A concept gathering over [`FACT`], kept standing by a subscription
/// (`Live::watch`), holds a value for each subject the plain select
/// answers, with the subject's tags, and none for the one the pattern
/// leaves out.
#[dialog_common::test]
async fn a_subscription_over_several_relations_with_a_pattern_answers_as_the_select() -> Result<()>
{
    let definitions = format!(
        "(claim :t/card :the xyz.t/card :as {{:name text :tags any}})
                 (assert (?x :t/card {{:name ?a :tags (distinct ?g)}}) {FACT} (?x :t/tag* ?g))"
    );
    let mut notebook = holding(&definitions).await?;
    let plain = plain(&mut notebook).await?;

    let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = dialog_notation::compiler::check(
        &analyzer,
        &format!("{CLAIMS} {definitions} (select (?x :t/card ?c))"),
    );
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            dialog_notation::Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("the select is subscribed: {:?}", checked.steps()))?;
    let leveled = dialog_notation::live::Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut mount = dialog_notation::view::mount::Mount::new(leveled.chains().to_vec())?;
    let mut host = subscription.shaped.host();
    let mut leveled = leveled;
    notebook.branch.refresh(&notebook.operator).await?;
    let edits = mount.apply(leveled.poll(&notebook.operator).await?)?;
    host.apply(&edits)?;
    let mut held: Vec<String> = host
        .values()
        .iter()
        .map(|(_, value)| value.to_string())
        .collect();
    held.sort();
    let tags = |subject: &str| match subject {
        "x:1" => r#"#{"p" "q"}"#,
        _ => r#"#{"r"}"#,
    };
    let mut expected: Vec<String> = plain
        .iter()
        .map(|(subject, name)| format!(r#"{{:name "{name}" :tags {}}}"#, tags(subject)))
        .collect();
    expected.sort();
    assert_eq!(held, expected);

    // A select of the concept answers the same subjects.
    let (rows, _) = notebook.submit("(select (?x :t/card ?c))").await?;
    let subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| row.trim_start_matches('(').split_whitespace().next())
        .map(str::to_string)
        .collect();
    let plain_subjects: Vec<String> = plain.into_iter().map(|(subject, _)| subject).collect();
    assert_eq!(subjects, plain_subjects);
    Ok(())
}
