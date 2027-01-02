//! A field of a record a rule or a query concludes gathers by `max` and `min`
//! as it does by `count` and `distinct`: for the thing in front, and saying
//! nothing of the fields beside it. The record picked whole says so,
//! `(max {:age ?age :name ?name} :by ?age)`.

#[path = "support/row.rs"]
mod row;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::Error;
use dialog_notation::view::shape::ShapeError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Red has Ann, 40, and Bob, 12; blue has Cy, 7.
const TEAMS: &str = r#"
    (concept :team/name :the demo.team/name :as text)
    (concept :person/team :the demo.person/team :as entity)
    (concept :person/name :the demo.person/name :as text)
    (concept :person/age :the demo.person/age :as natural)
    (concept :team/about :the demo.team/about :as any)
    (assert (team:red :team/name "Red")) (assert (team:blue :team/name "Blue"))
    (assert (p:ann :person/team team:red)) (assert (p:ann :person/name "Ann")) (assert (p:ann :person/age 40))
    (assert (p:bob :person/team team:red)) (assert (p:bob :person/name "Bob")) (assert (p:bob :person/age 12))
    (assert (p:cy :person/team team:blue)) (assert (p:cy :person/name "Cy")) (assert (p:cy :person/age 7))"#;

const PEOPLE: &str =
    "(?team :team/name ?title) (?p :person/team ?team) (?p :person/age ?age) (?p :person/name ?name)";

async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(TEAMS).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook.submit(text).await.context(text.to_string())?;
    let mut rows: Vec<String> = rows.iter().map(row::value).collect();
    rows.sort();
    Ok(rows)
}

/// What `value` comes to for each team, in a query and in the rule it is a try
/// of.
async fn each(value: &str) -> Result<Vec<String>> {
    let mut notebook = open().await?;
    let about = format!("(deduce (?team :team/about {value})) {PEOPLE}");
    let asked = answers(&mut notebook, &format!("(query {about})")).await?;
    answers(&mut notebook, &format!("(rule {about})")).await?;
    let ruled = answers(&mut notebook, "(?team :team/about ?about)").await?;
    assert_eq!(asked, ruled, "{value}");
    Ok(asked)
}

async fn refusal(notebook: &mut Notebook, text: &str) -> Result<ShapeError> {
    let Err(refused) = notebook.submit(text).await else {
        anyhow::bail!("{text} is taken");
    };
    match refused.downcast_ref::<Error>() {
        Some(Error::Shape(refused)) => Ok(refused.clone()),
        _ => anyhow::bail!("{text} is refused otherwise: {refused:#}"),
    }
}

/// The greatest and the least stand beside a count and beside one another, each
/// gathered of everyone.
#[dialog_common::test]
async fn it_gathers_each_field_for_itself() -> Result<()> {
    assert_eq!(
        each("{:name ?title :size (count ?p) :oldest (max ?age)}").await?,
        [
            r#"(team:blue :team/about {:name "Blue" :oldest 7 :size 1})"#,
            r#"(team:red :team/about {:name "Red" :oldest 40 :size 2})"#,
        ]
    );
    assert_eq!(
        each("{:youngest (min ?age) :oldest (max ?age) :names (distinct ?name)}").await?,
        [
            r#"(team:blue :team/about {:names #{"Cy"} :oldest 7 :youngest 7})"#,
            r#"(team:red :team/about {:names #{"Ann" "Bob"} :oldest 40 :youngest 12})"#,
        ]
    );
    assert_eq!(
        each("{:name ?title :oldest (max ?age)}").await?,
        [
            r#"(team:blue :team/about {:name "Blue" :oldest 7})"#,
            r#"(team:red :team/about {:name "Red" :oldest 40})"#,
        ]
    );
    Ok(())
}

/// So does an item of a list, and a field of a record inside another.
#[dialog_common::test]
async fn it_gathers_however_deep_it_stands() -> Result<()> {
    assert_eq!(
        each("[?title (min ?age) (max ?age) (count ?p)]").await?,
        [
            r#"(team:blue :team/about ["Blue" 7 7 1])"#,
            r#"(team:red :team/about ["Red" 12 40 2])"#,
        ]
    );
    assert_eq!(
        each("{:name ?title :ages {:from (min ?age) :to (max ?age)}}").await?,
        [
            r#"(team:blue :team/about {:ages {:from 7 :to 7} :name "Blue"})"#,
            r#"(team:red :team/about {:ages {:from 12 :to 40} :name "Red"})"#,
        ]
    );
    Ok(())
}

/// The record inside it is picked whole.
#[dialog_common::test]
async fn it_picks_the_record_written_inside() -> Result<()> {
    assert_eq!(
        each("(max {:age ?age :name ?name} :by ?age)").await?,
        [
            r#"(team:blue :team/about {:age 7 :name "Cy"})"#,
            r#"(team:red :team/about {:age 40 :name "Ann"})"#,
        ]
    );
    Ok(())
}

/// A field beside it that takes several values is refused, as beside a count,
/// and the refusal shows the record to pick.
#[dialog_common::test]
async fn it_refuses_what_has_several_values_beside_it() -> Result<()> {
    let mut notebook = open().await?;
    for word in ["query", "rule"] {
        let text =
            format!("({word} (deduce (?team :team/about {{:age (max ?age) :name ?name}})) {PEOPLE})");
        let refused = refusal(&mut notebook, &text).await?;
        let ShapeError::Unpicked(of, _, pick) = &refused else {
            anyhow::bail!("{refused}");
        };
        assert_eq!(of, "name");
        assert_eq!(pick, "(max {:age ?age :name ?name} :by ?age)");
        let text = text.replace("(max ?age)", "(count ?age)");
        let refused = refusal(&mut notebook, &text).await?;
        assert!(matches!(refused, ShapeError::Undetermined(_)), "{refused}");
    }
    assert!(answers(&mut notebook, "(?team :team/about ?about)").await?.is_empty());
    Ok(())
}
