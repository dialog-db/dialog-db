//! What a review of #2138 found in the rules and forms a branch holds of a
//! view: each test fails until its issue is cured.

use anyhow::{Context, Result, bail};
use dialog_corpus::{Changes, Composite, Entity, Selector, Statement as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Checked, Meta, Step, answer, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::rule::statement::source_attr;
use dialog_query::stream::TryStreamExt as _;
use dialog_repository::Branch;
use dialog_repository::helpers::arrive;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(claim :list/name :the app.list/name :as text)
(claim :item/list :the app.item/list :as entity)
(claim :item/shop :the app.item/shop :as entity)
(claim :item/title :the app.item/title :as text)
(claim :item/tag :the app.item/tag :as text)
(claim :list/data :the app.list/data :as any)
(claim :a/part :the app.a/part :as {:html any})
(claim :z/whole :the app.z/whole :as {:html any})
"#;

/// Two items of one shop, each with a tag.
const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries"))
(assert (i:1 :item/list l:1 :item/shop shop:1 :item/title "Milk"))
(assert (i:2 :item/list l:1 :item/shop shop:1 :item/title "Eggs"))
(assert (i:1 :item/tag* "cold"))
(assert (i:2 :item/tag* "white"))
"#;

/// A program over a branch, which knows what its own documents say.
struct Program<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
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

    async fn write(&mut self, text: &str) -> Result<Checked> {
        let checked = self.check(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env).await?;
        Ok(checked)
    }

    /// What `text`, a select, answers, with whether it is drawn and what is
    /// said of it.
    async fn ask(&self, text: &str) -> Result<(Vec<String>, bool, Vec<String>)> {
        let checked = self.check(text).await?;
        let drawn = matches!(checked.steps(), [Step::Subscribed(_)]);
        let said = checked
            .diagnostics()
            .iter()
            .map(|said| said.message.clone());
        let said = said.collect();
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok((rows, drawn, said))
    }
}

/// The entity of the rule `checked` stores the view of `relation` as.
fn stored(checked: &Checked, relation: &str) -> Result<Entity> {
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(shaped) if shaped.name == relation => Some(shaped.rule()?.this()),
            _ => None,
        })
        .context("the rule of the view")
}

/// The form the view of `relation` that `checked` stores is written as.
fn form(checked: &Checked, relation: &str) -> Result<Value> {
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(shaped) if shaped.name == relation => shaped.source.clone(),
            _ => None,
        })
        .context("the form of the view")
}

/// The fact that `rule` is written as `is`, which no document may write: a
/// peer's arrives written.
fn beside(rule: &Entity, is: &Value) -> Result<Meta> {
    Ok(Meta {
        the: "dialog.meta/shape".parse()?,
        of: rule.clone(),
        is: is.clone(),
    })
}

/// What the author calls a variable is no part of a rule: these are one rule,
/// as two plain rules that differ so are.
#[dialog_common::test]
fn it_stores_one_rule_whatever_its_variables_are_called() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let told = dialog_notation::compiler::check(&analyzer, CLAIMS);
    analyzer.applied(&told);
    let rule = |list: &str, name: &str| -> Result<Entity> {
        let text = format!(
            "(assert (?{list} :list/data {{:name ?{name} :items [... (distinct [?{name} ?t])]}})
               (?{list} :list/name ?{name}) (?i :item/list ?{list}) (?i :item/title ?t))"
        );
        stored(
            &dialog_notation::compiler::check(&analyzer, &text),
            "app.list/data",
        )
    };
    assert_eq!(rule("l", "n")?, rule("list", "name")?);
    assert_eq!(rule("l", "n")?, rule("n", "l")?);
    Ok(())
}

/// Items grouped by what they have in common, a list or a count of what each
/// has inside: a group is one row for the program that wrote the rule, and for
/// every other.
#[dialog_common::test]
async fn it_answers_a_group_once_on_every_device() -> Result<()> {
    for inside in ["[... (distinct ?g)]", "(count ?g)"] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(FACTS).await?;
        let text = format!(
            "(assert (?l :list/data {{:shops [... (distinct {{:shop ?s :tags {inside}}})]}})
               (?l :list/name _) (?i :item/list ?l) (?i :item/shop ?s) (?i :item/tag* ?g))"
        );
        author.write(&text).await?;
        let select = "(select (l:1 :list/data ?v))";
        let other = Program::open(&branch, &env).await?;
        assert_eq!(other.ask(select).await?.0, author.ask(select).await?.0);
    }
    Ok(())
}

/// A second form a peer writes beside the rule of a view, the author's own but
/// for what it says it reads, leaves every view drawn.
#[dialog_common::test]
async fn it_draws_a_view_whatever_a_form_beside_one_it_reads_says() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let views = author
        .write(
            "(view/html (?i :a/part [:li ?t]) (?i :item/title ?t))
             (view/html (?l :z/whole [:ul ... (distinct ?row)])
               (?l :list/name _) (?i :item/list ?l) (?i :a/part {:html ?row}))",
        )
        .await?;
    let select = "(select (l:1 :z/whole {:html ?html}))";
    let before = Program::open(&branch, &env).await?.ask(select).await?;
    assert!(before.1, "{before:?}");

    let Value::Composite(own) = form(&views, "app.a/part")? else {
        bail!("a form is a map");
    };
    let reads = Value::String("reads".into());
    let whole = Composite::set([Value::String("app.z/whole".into())])?;
    let entries = own.entries().map(|(key, value)| match key == reads {
        true => (key, Value::Composite(whole.clone())),
        false => (key, value),
    });
    let mut changes = Changes::new();
    let rule = stored(&views, "app.a/part")?;
    beside(&rule, &Value::Composite(Composite::map(entries)?))?.assert(&mut changes);
    arrive(&branch, &env, changes).await?;
    assert_eq!(
        Program::open(&branch, &env).await?.ask(select).await?,
        before
    );
    Ok(())
}

/// A view whose rule the replica set aside, its body damaged, shows what a
/// read of it answers.
#[dialog_common::test]
async fn it_draws_no_view_whose_rule_is_set_aside() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let views = author
        .write("(view/html (?i :a/part [:li ?t]) (?i :item/title ?t))")
        .await?;
    let rule = stored(&views, "app.a/part")?;
    let body = Selector::new().the(source_attr()).of(rule.clone());
    let read = branch.claims().select(body).perform(&env).await?;
    let mut read = std::pin::pin!(read);
    let body = read.try_next().await?.context("a body")?.to_owned()?.is;
    let of = |is: Value| Meta {
        the: source_attr(),
        of: rule.clone(),
        is,
    };
    let mut changes = Changes::new();
    of(body).retract(&mut changes);
    of(Value::Bytes(vec![1, 2, 3])).assert(&mut changes);
    arrive(&branch, &env, changes).await?;
    let reader = Program::open(&branch, &env).await?;
    let read = "(select (i:1 :a/part ?v) (i:1 :item/title _))";
    assert_eq!(reader.ask(read).await?.0, Vec::<String>::new());
    let (rows, drawn, said) = reader.ask("(select (i:1 :a/part {:html ?html}))").await?;
    assert_eq!((rows, drawn), (vec![], false), "{said:?}");
    Ok(())
}
