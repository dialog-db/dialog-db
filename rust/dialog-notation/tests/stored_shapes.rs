//! A rule whose value is a record holding a count, a set or a list, stored
//! and read by a program that never saw its form: it answers what its
//! author's own program answers, asked once and kept live, and a rule reads
//! it as it reads any relation.

use anyhow::{Context, Result, bail};
use dialog_corpus::Value;
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Checked, Step, Syntax, answer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(claim :list/name :the app.list/name :as text)
(claim :list/owner :the app.list/owner :as text)
(claim :item/list :the app.item/list :as entity)
(claim :item/title :the app.item/title :as text)
(claim :item/price :the app.item/price :as natural)
(claim :item/tag* :the app.item/tag :as text)
(claim :list/shape :the app.list/shape :as any)
(claim :list/read* :the app.list/read :as any)
"#;

const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries" :list/owner "Bob"))
(assert (l:2 :list/name "Hardware" :list/owner "Ann"))
(assert (l:3 :list/name "Empty" :list/owner "Bob"))
(assert (i:1 :item/list l:1 :item/title "Milk" :item/price 3))
(assert (i:2 :item/list l:1 :item/title "Eggs" :item/price 4))
(assert (i:3 :item/list l:2 :item/title "Nails" :item/price 3))
(assert (i:1 :item/tag* "cold"))
(assert (i:1 :item/tag* "white"))
(assert (i:2 :item/tag* "white"))
"#;

/// What is written after the first answers, one document at a time: a row
/// changes, comes, goes and moves, and a list gains its first.
const CHANGES: [&str; 6] = [
    r#"(assert (i:1 :item/title "Oat milk"))"#,
    r#"(assert (i:4 :item/list l:3 :item/title "Salt" :item/price 1))"#,
    r#"(assert (i:3 :item/tag* "sharp"))"#,
    r#"(retract (i:1 :item/tag* "white"))"#,
    r#"(assert (i:2 :item/list l:2))"#,
    r#"(assert (l:1 :list/name "Food"))"#,
];

/// The premises every shape reads.
const ITEMS: &str = "(?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t)";

/// The shapes, each a head and its premises.
fn shapes() -> Vec<String> {
    let of = |value: &str, premises: &str| format!("(assert (?l :list/shape {value}) {premises})");
    vec![
        of("{:name ?n :many (count ?i)}", ITEMS),
        of("{:name ?n :titles (distinct ?t)}", ITEMS),
        of("{:name ?n :items [... #{?t}]}", ITEMS),
        of("{:name ?n :items [... #{{:title ?t}}]}", ITEMS),
        of(
            "{:name ?n :items [... #{{:title ?t :tags (count ?g)}}]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:name ?n :items [... #{{:title ?t :tags [... #{?g}]}}]}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
        of(
            "{:name ?n :items [... #{?t}] :tags (distinct ?g)}",
            &format!("{ITEMS} (?i :item/tag* ?g)"),
        ),
    ]
}

struct Program<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?,
            env,
        };
        program.write(CLAIMS).await?;
        Ok(program)
    }

    async fn check(&self, text: &str) -> Result<Checked> {
        let checked = check(&self.analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        Ok(checked)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = self.check(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env)
            .await
            .with_context(|| text.to_string())?;
        Ok(())
    }

    async fn ask(&self, text: &str) -> Result<Vec<Value>> {
        let checked = self.check(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?);
        }
        values(&rows)
    }

    /// `text`, a select of what is stored, kept live.
    async fn keep(&self, text: &str) -> Result<Standing> {
        let checked = self.check(text).await?;
        let [Step::Query(query)] = checked.steps() else {
            bail!("{text}: no select of what is stored");
        };
        Ok(Live::from(self.branch).standing(&**query)?)
    }
}

/// The values `rows` are, in one order: a record's fields are in none.
fn values(rows: &[Syntax]) -> Result<Vec<Value>> {
    let mut values = rows
        .iter()
        .map(Syntax::value)
        .collect::<Result<Vec<_>, _>>()?;
    values.sort_by_key(|value| value.reference().as_bytes().to_vec());
    Ok(values)
}

#[dialog_common::test]
async fn it_answers_a_stored_shape_as_its_author_does_asked_and_live() -> Result<()> {
    const SELECT: &str = "(select (?l :list/shape ?v))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, shape) in shapes().iter().enumerate() {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(shape).await?;
        author.write(FACTS).await?;

        let reader = Program::open(&branch, &env).await?;
        let mut live = reader.keep(SELECT).await?;
        let first = author.ask(SELECT).await?;
        assert!(!first.is_empty(), "{shape}");
        assert_eq!(reader.ask(SELECT).await?, first, "{shape}");
        let mut shown = live.poll(&env).await?.context("the first answers")?;
        assert_eq!(values(&shown)?, first, "{shape}");
        for change in CHANGES {
            author.write(change).await?;
            let now = author.ask(SELECT).await?;
            assert_eq!(reader.ask(SELECT).await?, now, "{shape} after {change}");
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
            assert_eq!(values(&shown)?, now, "{shape} kept live after {change}");
        }
    }
    Ok(())
}

/// A rule of the reader's own, over a shape it never saw: a count to
/// compare, a list to be rid of and a whole record, each live.
#[dialog_common::test]
async fn it_reads_a_stored_shape_in_a_rule_of_its_own() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let shapes = shapes();
    for (at, (shape, rule, first, then)) in [
        (
            &shapes[0],
            "(assert (?l :list/read* ?n) (?l :list/shape {:name ?n :many ?m}) (?m > 1))",
            vec!["Groceries"],
            vec!["Hardware"],
        ),
        (
            &shapes[2],
            r#"(assert (?l :list/read* ?n) (?l :list/shape {:name ?n :items ?all}) (unless (?all = [])))"#,
            vec!["Groceries", "Hardware"],
            vec!["Empty", "Groceries", "Hardware"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(shape).await?;
        author.write(FACTS).await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(rule).await?;
        let mut live = reader.keep("(select (?l :list/read* ?n))").await?;
        let names = |rows: &[Syntax]| {
            let mut said: Vec<String> = rows.iter().map(ToString::to_string).collect();
            said.sort_by_key(|row| row.split('"').nth(1).map(str::to_string));
            said
        };
        let holds = |rows: &[String], expected: &[&str]| {
            rows.len() == expected.len()
                && rows.iter().zip(expected).all(|(row, name)| row.contains(name))
        };
        let mut shown = live.poll(&env).await?.context("the first answers")?;
        assert!(holds(&names(&shown), &first), "{rule}: {shown:?}");
        for change in &CHANGES[..5] {
            author.write(change).await?;
            if let Some(rows) = live.poll(&env).await? {
                shown = rows;
            }
        }
        assert!(holds(&names(&shown), &then), "{rule}: {shown:?}");
    }
    Ok(())
}
