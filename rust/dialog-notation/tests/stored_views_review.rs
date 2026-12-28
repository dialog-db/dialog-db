//! What a review of #2138 found in the rules and forms a branch holds of a
//! view: each test fails until its issue is cured.

use anyhow::{Context, Result, bail};
use dialog_corpus::{Changes, Composite, Entity, Selector, Statement as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::{
    Analyzer, Checked, Meta, Parameters, Said, Step, Syntax, answer, apply, check,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::rule::statement::source_attr;
use dialog_query::stream::TryStreamExt as _;
use dialog_repository::Branch;
use dialog_repository::helpers::arrive;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :item/list :the app.item/list :as entity)
(concept :item/shop :the app.item/shop :as entity)
(concept :item/title :the app.item/title :as text)
(concept :item/tag :the app.item/tag :as text)
(concept :list/data :the app.list/data :as any)
(concept :a/part :the app.a/part :as {:html any})
(concept :z/whole :the app.z/whole :as {:html any})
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
            rows.extend(form.answered?.into_iter().map(|row| keyed(row).to_string()));
        }
        rows.sort();
        Ok((rows, drawn, said))
    }
}

/// `row` with the entries of each map in the order of their keys. A program
/// shows those of a view it wrote itself in the order they are written, and
/// those of one it read in the order they are stored.
fn keyed(row: Syntax) -> Syntax {
    let all = |items: Vec<Syntax>| items.into_iter().map(keyed).collect::<Vec<_>>();
    match row {
        Syntax::Map(entries) => {
            let mut entries: Vec<_> = (entries.into_iter())
                .map(|(key, value)| (key, keyed(value)))
                .collect();
            entries.sort_by_key(|(key, _)| key.to_string());
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(all(items)),
        Syntax::Application(of, Parameters { items, terms }) => Syntax::Application(
            of,
            Parameters {
                items: all(items),
                terms: (terms.into_iter())
                    .map(|(key, value)| (key, keyed(value)))
                    .collect(),
            },
        ),
        Syntax::Said(of, said) => Syntax::Said(
            of,
            (said.into_iter())
                .map(|Said { key, values }| Said {
                    key,
                    values: all(values),
                })
                .collect(),
        ),
        other => other,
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

/// What the shapes below read beside [`CLAIMS`].
const SHARED: &str = r#"
(concept :v/a :the app.v/a :as text)
(concept :v/b :the app.v/b :as text)
(concept :v/c :the app.v/c :as entity)
(concept :v/tag :the app.v/tag :as text)
(concept :v/log :the app.v.log :as {position entity})
(concept :v/data :the app.v/data :as any)
"#;

/// Each shape that shares two or more variables with what stands above a list
/// in it: every one of 21 shapes tried whose identity followed its names.
const NAMED: [&str; 3] = [
    "(rule (deduce (?l :v/data {:n ?n :m [... (distinct [?n ?t])]})) \
     (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
    "(rule (deduce (?l :v/data {:m [... (distinct [?t ... (distinct [?g ?t ?l])])]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:n ?n :m [... (distinct [?t ... (distinct [?g ?t ?n])])]})) \
     (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t) (?i :v/tag* ?g))",
];

/// Groups with a list, a keyed list or a count inside, which every device but
/// the author's answered with a row for each item. The first five lead back to
/// the list by a second way; the others by one.
const GROUPS: [&str; 13] = [
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... {?k ?e}]})]})) \
     (?l :v/c ?x) (?i :v/c ?x) (?i :v/c ?c) (?i :v/log* {?k ?e}))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... (distinct ?g)]})]})) \
     (?l :v/c ?x) (?i :v/c ?x) (?i :v/c ?c) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in (count ?g)})]})) \
     (?l :v/c ?x) (?i :v/c ?x) (?i :v/c ?c) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :n ?n :in [... (distinct ?g)]})]})) \
     (?l :v/c ?x) (?i :v/c ?x) (?i :v/c ?c) (?c :list/name ?n) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :n ?n :in [... {?k {:e ?e :t ?t}}]})]})) \
     (?l :v/c ?x) (?i :v/c ?x) (?i :v/c ?c) (?c :list/name ?n) (?i :v/log* {?k ?e}) (?e :item/title ?t))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... (distinct ?g)]})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... (distinct ?g)]})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/a _) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in (count ?g)})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in (count ?g)})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/a _) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... (distinct ?g)] :also [... (distinct ?b)]})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/tag* ?g) (?i :v/b* ?b))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :n ?n :in [... (distinct ?g)]})]})) \
     (?l :list/name _) (?l :v/a ?x) (?i :item/list ?l) (?i :v/a ?x) (?i :v/c ?c) (?c :list/name ?n) (?i :v/tag* ?g))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... {?k ?e}]})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/log* {?k ?e}))",
    "(rule (deduce (?l :v/data {:m [... (distinct {:c ?c :in [... {?k {:e ?e :t ?t}}]})]})) \
     (?l :list/name _) (?i :item/list ?l) (?i :v/c ?c) (?i :v/log* {?k ?e}) (?e :item/title ?t))",
];

/// Three items of one list, all of one group.
const GROUPED: &str = r#"
(assert (l:1 :list/name "L" :v/a "x" :v/c c:1))
(assert (c:1 :list/name "C"))
(assert (i:1 :item/list l:1 :v/c c:1 :v/a "x"))
(assert (i:2 :item/list l:1 :v/c c:1 :v/a "x"))
(assert (i:3 :item/list l:1 :v/c c:1 :v/a "x"))
(assert (i:1 :v/tag* "one"))
(assert (i:2 :v/tag* "two"))
(assert (i:1 :v/b* "p"))
(assert (e:1 :item/title "E1"))
(assert (e:2 :item/title "E2"))
(assert (i:1 :v/log* {"N1" e:1}))
(assert (i:2 :v/log* {"N2" e:2}))
"#;

/// `text` with each variable, a letter, as `to` names it.
fn renamed(text: &str, to: impl Fn(u8) -> u8) -> String {
    let mut after = false;
    text.chars()
        .map(|letter| {
            let named = after && letter.is_ascii_lowercase();
            after = letter == '?';
            match (named, u8::try_from(letter)) {
                (true, Ok(name)) => char::from(to(name)),
                _ => letter,
            }
        })
        .collect()
}

/// What the author calls a variable is no part of a rule: a shape is one rule
/// under any names, as a plain rule is.
#[dialog_common::test]
fn it_stores_one_rule_whatever_its_variables_are_called() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let told = dialog_notation::compiler::check(&analyzer, &format!("{CLAIMS}{SHARED}"));
    analyzer.applied(&told);
    let rule = |text: &str| {
        let checked = dialog_notation::compiler::check(&analyzer, text);
        stored(&checked, "app.v/data").with_context(|| text.to_string())
    };
    let mut wrong = Vec::new();
    for shape in NAMED {
        let own = rule(shape)?;
        for other in [
            renamed(shape, |name| b'a' + b'z' - name),
            renamed(shape, |name| b'a' + (name - b'a' + 13) % 26),
        ] {
            if rule(&other)? != own {
                wrong.push(other);
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "another rule than its own:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// Items grouped by what they have in common, with a list or a count of what
/// each has inside: a group is one row for the program that wrote the rule, and
/// for every other.
#[dialog_common::test]
async fn it_answers_a_group_once_on_every_device() -> Result<()> {
    let mut wrong = Vec::new();
    for shape in GROUPS {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(SHARED).await?;
        author.write(GROUPED).await?;
        author.write(shape).await?;
        let mut other = Program::open(&branch, &env).await?;
        other.write(SHARED).await?;
        let select = "(select (l:1 :v/data ?v))";
        let (own, read) = (author.ask(select).await?.0, other.ask(select).await?.0);
        assert_eq!(own.len(), 1, "{shape}: {own:?}");
        if read != own {
            wrong.push(format!("{shape}\n  author {own:?}\n  other  {read:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} differ:\n{}",
        wrong.len(),
        GROUPS.len(),
        wrong.join("\n")
    );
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
