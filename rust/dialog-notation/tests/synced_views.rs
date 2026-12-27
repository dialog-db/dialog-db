//! A view one program stores, drawn by another that never read its form:
//! the form is kept beside the view's rule (`dialog.meta/shape`) and
//! compiled again, and counts only where it is that very rule and the
//! page's policy takes its markup. Every other view a branch holds is
//! answered whole, and a warning says why it is not drawn.

use anyhow::{Context, Result, bail};
use dialog_corpus::{Entity, Value};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::policy::{Policies, Policy};
use dialog_notation::{
    Analyzer, Attribute, Checked, Error, Meta, Step, Syntax, answer, apply, check, read,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What both programs claim.
const CLAIMS: &str = r#"
(claim :list/name :the app.list/name :as text)
(claim :item/list :the app.item/list :as entity)
(claim :item/title :the app.item/title :as text)
(claim :item/done :the app.item/done :as boolean)
(claim :item/check :the app.item/check :as {:item entity})
(claim :item/view :the app.item/view :as {:html any})
(claim :list/view :the app.list/view :as {:html any})
"#;

/// An item's row, which sends a command, and the list that shows each.
const VIEWS: &str = r#"
(view/html (?i :item/view [:li ?t [:button {:onclick (:item/check! {:item ?i})} "Done"]])
  (?i :item/title ?t))
(view/html (?l :list/view [:section [:h1 ?n] [:ul ... #{?row}]])
  (?l :list/name ?n) (?i :item/list ?l) (?i :item/view {:html ?row}))
"#;

const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries"))
(assert (i:1 :item/list l:1 :item/title "Milk"))
(assert (i:2 :item/list l:1 :item/title "Eggs"))
"#;

const SHOWN: &str = "(select (l:1 :list/view {:html ?html}))";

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

/// The form the view `checked` stores is written as beside its rule.
fn form(checked: &Checked) -> Result<Value> {
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(shaped) => shaped.source.clone(),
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

#[dialog_common::test]
async fn it_draws_a_view_another_program_stored() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(VIEWS).await?;
    author.write(FACTS).await?;

    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn, "{said:?}");
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(rows, author.ask(SHOWN).await?.0);
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].contains("Milk") && rows[0].contains("Eggs"),
        "{rows:?}"
    );

    // One changed item is one edit of the page, not the page again.
    let checked = reader.check(SHOWN).await?;
    let [Step::Subscribed(subscription)] = checked.steps() else {
        bail!("the view is subscribed to");
    };
    let mut leveled = Live::from(&branch).watch(subscription)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    mount.apply(leveled.poll(&env).await?)?;
    author
        .write(r#"(assert (i:1 :item/title "Oat milk"))"#)
        .await?;
    let edits = mount.apply(leveled.poll(&env).await?)?;
    assert_eq!(edits.len(), 1, "{edits:?}");
    Ok(())
}

/// A program that defines a view reading one it found on the branch puts
/// that one in its place, as the program that wrote both does.
#[dialog_common::test]
async fn it_reads_a_stored_view_into_one_of_its_own() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let (item, list) = VIEWS.split_once("(view/html (?l").context("two views")?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(item).await?;
    author.write(FACTS).await?;

    let mut other = Program::open(&branch, &env).await?;
    other.write(&format!("(view/html (?l{list}")).await?;
    let (rows, drawn, said) = other.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    author.write(&format!("(view/html (?l{list}")).await?;
    assert_eq!(rows, author.ask(SHOWN).await?.0);
    Ok(())
}

/// A form that is not the rule it is written beside is a peer's word for
/// what the view is, and is not taken: beside the author's it changes
/// nothing, and alone the view is answered as the rule says, and said to be
/// drawn by none. Every other view is drawn.
#[dialog_common::test]
async fn it_reads_whole_a_view_whose_form_is_another_rule() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let item = author
        .write("(view/html (?i :item/view [:li ?t]) (?i :item/title ?t))")
        .await?;
    author.write(FACTS).await?;
    let list = author
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    let rule = stored(&item, "app.item/view")?;
    let own = form(&item)?;

    let whole = [
        r#"(i:1 :item/view {:html [:li "Milk"]})"#,
        r#"(i:2 :item/view {:html [:li "Eggs"]})"#,
    ];
    let select = "(select (?i :item/view ?v))";
    let garbage = Syntax::try_from(&read("[1 2]")?[0])?.value()?;
    for written in [form(&list)?, garbage] {
        for alone in [false, true] {
            let mut transaction = branch.transaction().assert(beside(&rule, &written)?);
            transaction = match alone {
                true => transaction.retract(beside(&rule, &own)?),
                false => transaction.assert(beside(&rule, &own)?),
            };
            transaction.commit().publish().perform(&env).await?;
            let reader = Program::open(&branch, &env).await?;
            let (rows, drawn, said) = reader.ask(select).await?;
            assert_eq!(rows, whole);
            assert_eq!(drawn, !alone);
            assert_eq!(said.len(), usize::from(alone), "{said:?}");
            assert!(
                said.iter().all(|why| why.contains("read whole, not drawn")),
                "{said:?}"
            );
            assert!(reader.ask("(select (l:1 :list/view {:html ?h}))").await?.1);
        }
        let taken = branch.transaction().retract(beside(&rule, &written)?);
        taken.commit().publish().perform(&env).await?;
    }
    Ok(())
}

/// Accepts every element and attribute, as no page's policy does.
#[derive(Clone, Copy, Debug)]
struct Careless;

impl Policy for Careless {
    fn element(&self, _: &str, _: &Syntax) -> Result<(), Error> {
        Ok(())
    }

    fn attribute(&self, _: &str, _: &str, _: &Attribute) -> Result<(), Error> {
        Ok(())
    }
}

/// A peer whose program lets a view script the page stores one: the page of
/// another holds it to its own policy, and does not draw it.
#[dialog_common::test]
async fn it_holds_a_stored_view_to_the_policy_of_the_page() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program {
        analyzer: Analyzer::new()?.with_policies(Policies::new().with("ui", Careless)),
        ..Program::open(&branch, &env).await?
    };
    author.write(CLAIMS).await?;
    author.write(FACTS).await?;
    author
        .write("(view/html (?l :list/view [:script ?n]) (?l :list/name ?n))")
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(!drawn);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        matches!(said.as_slice(), [why] if why.contains("script")),
        "{said:?}"
    );
    Ok(())
}

/// Two programs that define one view apart leave two rules, and a reader
/// draws neither: it is answered as the engine elects, and is told which to
/// retract. Once one is retracted the other is drawn.
#[dialog_common::test]
async fn it_warns_of_two_views_of_one_relation() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut one = Program::open(&branch, &env).await?;
    let first = one
        .write(r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#)
        .await?;
    one.write(FACTS).await?;
    let mut two = Program::open(&branch, &env).await?;
    let second = two
        .write(r#"(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))"#)
        .await?;

    let mut reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(!drawn);
    let (first, second) = (
        stored(&first, "app.list/view")?.to_string(),
        stored(&second, "app.list/view")?.to_string(),
    );
    assert!(
        matches!(said.as_slice(), [why] if why.contains(&first) && why.contains(&second)),
        "{said:?}"
    );
    reader.write(&format!("(retract {first})")).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#]);
    Ok(())
}

/// A program that defines its view again, and one that retracts it, leave
/// nothing of the old one for another to draw.
#[dialog_common::test]
async fn it_takes_a_view_back_with_its_form() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    author
        .write(r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#)
        .await?;
    let again = author
        .write(r#"(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))"#)
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, _) = reader.ask(SHOWN).await?;
    assert!(drawn);
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#]);

    let rule = stored(&again, "app.list/view")?;
    author.write(&format!("(retract {rule})")).await?;
    for program in [&author, &reader] {
        let (rows, drawn, said) = program.ask(SHOWN).await?;
        assert!(
            rows.is_empty() && !drawn && said.is_empty(),
            "{rows:?} {said:?}"
        );
    }
    Ok(())
}
