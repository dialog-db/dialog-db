//! `effect`, the prelude's word for an inductive rule, called by a name
//! (target notation C4, R59 to R61). Its parts stand in any order
//! (#2132, the maintainer, 2026-12-27):
//!
//! ```clj
//! (effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/flip
//!   (?todo :todo/status ?s)
//!   (?s boolean-not ?next)
//!   (assert (?todo :todo/status ?next)))
//! ```
//!
//! It expands to the core `induce` with `:on _`: what fires it is told
//! from what it reads: the command, or every relation of an effect that
//! reads none. The rule is labeled with them (`InductiveRule::labeled`),
//! stored beside its body as `dialog.rule/trigger`. Its name is no part
//! of the rule: it is a `dialog.meta/name` fact beside it, one of as many
//! as were said. `(retract (effect :todo/toggle! @name :app.todo/flip))`
//! revokes the effects the relation fires that go by the name, whoever
//! said it; `@name _` every effect it fires.
//!
//! The scenarios that store run on the volatile and the filesystem
//! providers.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Cardinality, Entity, Statement as _, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::apply::{Installation, Stray};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, ApplyError, Did, Error, Step, apply};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::AttributeDescriptor;
use dialog_query::rule::canonical::{Label, Trigger};
use dialog_repository::Branch;
use std::collections::BTreeSet;

#[path = "support/driven.rs"]
mod driven;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// To-dos, two causes declared in no layer, sent and read through `!`,
/// and the relations their effects write.
const CLAIMS: &str = r#"(claim :todo/title :the app.todo/title :as text)
(claim :todo/status :the app.todo/status :as boolean)
(claim :todo/seen :the app.todo/seen :as boolean)
(claim :todo/toggle :the app.todo/toggle :as {:item entity})
(claim :todo/rename :the app.todo/rename :as {:item entity :title text})
(claim :rule/name :the dialog.meta/name :as any)
(claim :rule/trigger :the dialog.rule/trigger :as any)
(claim :rule/source :the dialog.rule/source :as any)"#;

/// Flips a to-do's status when it is toggled.
const FLIP: &str = r#"(effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/flip
  (?todo :todo/status ?s)
  (?s boolean-not ?next)
  (assert (?todo :todo/status ?next)))"#;

/// The entity `FLIP` was stored under while its name was part of its
/// body, and the name its body held.
const NAMED_FLIP: &str = "rule:9xTchLurCcTPnDPhY4igqNATfKvZszaVA8wE4HiPrsmM";

/// `FLIP`, written as the core `induce` it expands to.
const FLIP_INDUCE: &str = r#"(induce {:when   #{(?c :todo/toggle! {:item ?todo})
                   (?todo :todo/status ?s)
                   (?s boolean-not ?next)}
         :assert #{(?todo :todo/status ?next)}
         :on     :todo/toggle!}
  @name :app.todo/flip)"#;

/// Marks a to-do seen when it is toggled: another effect on the trigger.
const SEEN: &str = r#"(effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/seen
  (?todo :todo/status ?s)
  (assert (?todo :todo/seen true)))"#;

/// Renames a to-do: an effect on another trigger, called by `FLIP`'s name.
const RENAME: &str = r#"(effect (?c :todo/rename! {:item ?todo :title ?title}) @name :app.todo/flip
  (?todo :todo/status ?s)
  (retract (?todo :todo/title _))
  (assert (?todo :todo/title ?title)))"#;

/// An `induce` called by a name and written with no trigger.
const UNTRIGGERED: &str = "(induce {:when   #{(?c :todo/toggle! {:item ?todo})
                                               (unless (?todo :todo/status true))}
                                    :assert #{(?todo :todo/seen true)}}
                             @name :app.todo/x)";

/// An analyzer that reads views as the notebook's does.
fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// The inductive rules `text` compiles to, checked after `CLAIMS`.
fn induced(text: &str) -> Result<Vec<dialog_query::InductiveRule>> {
    let mut analyzer = analyzer()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    assert!(claims.refusals().next().is_none());
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text} is refused: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .collect())
}

/// The one inductive rule `text` compiles to.
fn one_induced(text: &str) -> Result<dialog_query::InductiveRule> {
    match induced(text)?.as_slice() {
        [rule] => Ok(rule.clone()),
        other => anyhow::bail!("one rule of {text}: {other:?}"),
    }
}

/// What the check refuses `text` with, after `CLAIMS`.
fn refusal(text: &str) -> Result<Error> {
    let mut analyzer = analyzer()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    let checked = check(&analyzer, text);
    let refused = checked
        .refusals()
        .next()
        .ok_or_else(|| anyhow::anyhow!("{text} is accepted"))?;
    refused
        .refusal
        .clone()
        .ok_or_else(|| anyhow::anyhow!("{text} is refused with no error: {}", refused.message))
}

/// The symbol `name`, a relation's name.
fn symbol(name: &str) -> Value {
    Value::Symbol(name.parse().expect("a relation's name"))
}

/// The value the keyword `:name` is kept as.
fn keyword(name: &str) -> Value {
    Value::Entity(format!("{name}:").parse().expect("a keyword"))
}

/// The label `trigger` says.
fn label(trigger: &str) -> Label {
    Label {
        trigger: Some(trigger.into()),
    }
}

/// An effect expands to the core `induce` it stands for: the two compile
/// to one rule, labeled with the trigger resolved to the attribute
/// its claim keeps, and fire alike.
#[dialog_common::test]
async fn an_effect_fires_as_the_induce_it_expands_to() -> Result<()> {
    let effect = one_induced(FLIP)?;
    let core = one_induced(FLIP_INDUCE)?;
    assert_eq!(effect.this(), core.this());
    assert_eq!(effect.label(), &label("app.todo/toggle"));
    assert_eq!(core.label(), effect.label());
    for rule in [FLIP, FLIP_INDUCE] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(rule).await?;
        notebook
            .submit("(assert (todo:1 :todo/status false))")
            .await?;
        notebook.submit("(:todo/toggle! {:item todo:1})").await?;
        let (rows, _) = notebook.submit("(select (todo:1 :todo/status ?s))").await?;
        assert_eq!(rows, vec!["(todo:1 :todo/status true)"], "{rule}");
        notebook.submit("(:todo/toggle! {:item todo:1})").await?;
        let (rows, _) = notebook.submit("(select (todo:1 :todo/status ?s))").await?;
        assert_eq!(rows, vec!["(todo:1 :todo/status false)"], "{rule}");
    }
    Ok(())
}

/// Every order of `parts`, as an effect called `name`, the name after the
/// first of them.
fn orders(name: &str, parts: &[&str]) -> Vec<String> {
    fn of(parts: &[&str]) -> Vec<Vec<String>> {
        if parts.is_empty() {
            return vec![Vec::new()];
        }
        let mut orders = Vec::new();
        for (at, first) in parts.iter().enumerate() {
            let rest = [&parts[..at], &parts[at + 1..]].concat();
            for mut order in of(&rest) {
                order.insert(0, first.to_string());
                orders.push(order);
            }
        }
        orders
    }
    of(parts)
        .into_iter()
        .map(|mut order| {
            order[0].push_str(&format!(" @name {name}"));
            format!("(effect {})", order.join(" "))
        })
        .collect()
}

/// The parts of `FLIP`.
const FLIPS: [&str; 4] = [
    "(?c :todo/toggle! {:item ?todo})",
    "(?todo :todo/status ?s)",
    "(?s boolean-not ?next)",
    "(assert (?todo :todo/status ?next))",
];

/// An effect's parts, what it reads and what it writes, stand in any order:
/// each order is the one rule, under the entity it had with its command
/// first, fired by the command.
#[dialog_common::test]
fn an_effect_is_one_rule_in_each_order_of_its_parts() -> Result<()> {
    let flip = one_induced(FLIP)?;
    let orders = orders(":app.todo/flip", &FLIPS);
    assert_eq!(orders.len(), 24);
    for text in orders {
        let rule = one_induced(&text)?;
        assert_eq!(rule.this(), flip.this(), "{text}");
        assert_eq!(rule.label(), &label("app.todo/toggle"), "{text}");
    }
    Ok(())
}

/// What is said of an effect after its first part is said of it whichever
/// part is first, `:description` as `@name`.
#[dialog_common::test]
fn what_is_said_after_the_first_part_is_said_of_the_effect() -> Result<()> {
    use dialog_notation::phase;
    let said = ":description \"Flips.\"";
    let [command, status, not, write] = FLIPS;
    let mut entities = Vec::new();
    for text in [
        format!("(effect {command} {said} {status} {not} {write})"),
        format!("(effect {write} {said} {not} {status} {command})"),
    ] {
        entities.push(one_induced(&text)?.this());
        let form = phase::read(&text)?.remove(0);
        let core = phase::expand(&form).map_err(|(_, error)| error)?;
        let core = core.expect("a core form").form().to_string();
        assert!(core.contains(said), "{core}");
    }
    assert_eq!(entities[0], entities[1]);
    Ok(())
}

/// A toggle flips a status once, whichever part of the effect is written
/// first and whichever last, and so does the effect in two orders in one
/// repository, which is stored once.
async fn flips_once_in_each_order<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    desk.apply("(assert (todo:1 :todo/status false))").await?;
    let [command, status, not, write] = FLIPS;
    let mut on = false;
    let mut stored = Vec::new();
    for parts in [
        [command, status, not, write],
        [status, command, not, write],
        [write, not, status, command],
        [status, write, command, not],
    ] {
        let text = format!("(effect {})", parts.join(" "));
        stored.push(desk.install(&text).await?);
        for _ in 0..2 {
            desk.apply("(:todo/toggle! {:item todo:1})").await?;
            on = !on;
            let rows = desk.rows("(select (todo:1 :todo/status ?s))").await?;
            assert_eq!(rows, [format!("(todo:1 :todo/status {on})")], "{text}");
        }
        // A write of what it reads fires nothing.
        desk.apply("(assert (todo:1 :todo/title \"Milk\"))").await?;
        desk.apply(&format!("(assert (todo:1 :todo/status {on}))"))
            .await?;
        let rows = desk.rows("(select (todo:1 :todo/status ?s))").await?;
        assert_eq!(rows, [format!("(todo:1 :todo/status {on})")], "{text}");
    }
    stored.dedup();
    assert_eq!(stored.len(), 1, "{stored:?}");
    Ok(())
}

/// The parts of an effect that needs two commands, and what it reads.
const BOTH: [&str; 4] = [
    "(_ :todo/toggle! {:item ?todo})",
    "(_ :todo/rename! {:item ?todo :title ?title})",
    "(?todo :todo/status false)",
    "(assert (?todo :todo/title ?title))",
];

/// An effect that reads two commands is one rule in each order, stored with
/// the first of them by name. It fires in the turn that holds both,
/// whichever is written first, once, and on neither alone, nor on what it
/// reads beside them. A revoke finds it by either command, and by no
/// relation it reads beside them.
async fn needs_both_commands<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let both = one_induced(&orders(":app.todo/both", &BOTH)[0])?;
    assert_eq!(both.label(), &label("app.todo/rename"));
    for text in orders(":app.todo/both", &BOTH) {
        assert_eq!(one_induced(&text)?.this(), both.this(), "{text}");
    }
    assert_eq!(
        both.triggers().collect::<Vec<_>>(),
        ["app.todo/rename", "app.todo/toggle"]
    );
    // A command read by a part of its record is one of them as well, and one
    // read where there is one is not.
    for (rename, triggers) in [
        (
            "_ {:item ?todo}",
            &["app.todo/rename", "app.todo/toggle"][..],
        ),
        ("_ {:title ?title}", &["app.todo/rename", "app.todo/toggle"]),
        ("?todo (option ?r)", &["app.todo/toggle"]),
    ] {
        let (subject, read) = rename.split_once(' ').unwrap_or_default();
        let text = format!(
            "(effect {} ({subject} :todo/rename! {read}) (assert (?todo :todo/seen true)))",
            BOTH[0]
        );
        let rule = one_induced(&text)?;
        assert_eq!(rule.triggers().collect::<Vec<_>>(), triggers, "{text}");
    }
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let text = format!(
        "(effect {} @name :app.todo/both {})",
        BOTH[0],
        BOTH[1..].join(" ")
    );
    let toggle = "(:todo/toggle! {:item todo:1})";
    let rename = |title: &str| format!("(:todo/rename! {{:item todo:1 :title \"{title}\"}})");
    let title = "(select (todo:1 :todo/title ?t))";
    for by in [":todo/toggle!", ":todo/rename!"] {
        let rule = desk.install(&text).await?;
        desk.apply("(assert (todo:1 :todo/title \"old\")) (assert (todo:1 :todo/status true))")
            .await?;
        desk.apply("(assert (todo:1 :todo/status false))").await?;
        desk.apply(toggle).await?;
        desk.apply(&rename("one")).await?;
        assert_eq!(
            desk.rows(title).await?,
            ["(todo:1 :todo/title \"old\")"],
            "{by}"
        );
        desk.apply(&format!("{} {toggle}", rename("two"))).await?;
        assert_eq!(
            desk.rows(title).await?,
            ["(todo:1 :todo/title \"two\")"],
            "{by}"
        );
        desk.apply(&format!("{toggle} {}", rename("three"))).await?;
        assert_eq!(
            desk.rows(title).await?,
            ["(todo:1 :todo/title \"three\")"],
            "{by}"
        );
        let beside = "(retract (effect :todo/status @name :app.todo/both))";
        assert!(revoked(&desk.apply(beside).await?.0).is_empty());
        let revoke = format!("(retract (effect {by} @name :app.todo/both))");
        assert_eq!(revoked(&desk.apply(&revoke).await?.0), [rule], "{by}");
        desk.apply(&format!("{toggle} {}", rename("four"))).await?;
        assert_eq!(
            desk.rows(title).await?,
            ["(todo:1 :todo/title \"three\")"],
            "{by}"
        );
    }

    // It sleeps while the claim of either command is revoked, and says so.
    let rule = desk.install(&text).await?;
    for command in ["app.todo/toggle", "app.todo/rename"] {
        let claim = || {
            anyhow::Ok(AttributeDescriptor::new(
                command.parse()?,
                "",
                Cardinality::One,
                None,
            ))
        };
        desk.branch
            .transaction()
            .revoke(&claim()?)?
            .commit()
            .publish()
            .perform(&desk.operator)
            .await?;
        desk.branch.refresh(&desk.operator).await?;
        let dormant = "(claim :rule/dormant :the dialog.rule/dormant :as any)
            (select (?r :rule/dormant* ?t))";
        assert_eq!(
            desk.rows(dormant).await?,
            [format!("({rule} :rule/dormant* {command})")],
            "{command}"
        );
        desk.apply(&format!("{toggle} {}", rename("asleep")))
            .await?;
        assert_eq!(
            desk.rows(title).await?,
            ["(todo:1 :todo/title \"three\")"],
            "{command}"
        );
        desk.branch
            .transaction()
            .declare(&claim()?)?
            .commit()
            .publish()
            .perform(&desk.operator)
            .await?;
        desk.branch.refresh(&desk.operator).await?;
    }
    desk.apply(&format!("{toggle} {}", rename("awake"))).await?;
    assert_eq!(desk.rows(title).await?, ["(todo:1 :todo/title \"awake\")"]);
    Ok(())
}

/// The parts of an effect that reads two stored relations and no command.
const TITLED: [&str; 3] = [
    "(?todo :todo/title _)",
    "(?todo :todo/status true)",
    "(assert (?todo :todo/seen true))",
];

/// An effect that reads several relations and no command fires on each. In
/// each order of its parts it is one rule, which names them all, and a revoke
/// finds it by either.
#[dialog_common::test]
async fn it_fires_on_each_of_several_relations() -> Result<()> {
    let mut rules = BTreeSet::new();
    for text in orders(":app.todo/titled", &TITLED) {
        let rule = one_induced(&text)?;
        let fires = ["app.todo/status", "app.todo/title"].map(String::from);
        assert_eq!(rule.label().trigger, Trigger::new(fires), "{text}");
        assert_eq!(
            rule.triggers().collect::<Vec<_>>(),
            ["app.todo/status", "app.todo/title"]
        );
        // As stored it is the rule it was.
        let stored =
            dialog_query::InductiveRule::read(&rule.encode()).map_err(anyhow::Error::msg)?;
        assert_eq!(stored.this(), rule.this());
        assert_eq!(stored.label(), rule.label());
        rules.insert(rule.this());
    }
    // The set written out is the one the effect comes to.
    let written = "(induce {:on #{:todo/status :todo/title}
        :when #{(?todo :todo/title _) (?todo :todo/status true)}
        :assert #{(?todo :todo/seen true)}})";
    rules.insert(one_induced(written)?.this());
    assert_eq!(rules.len(), 1);
    // One of the two alone is another rule, the one an older build stored.
    let one = one_induced(&written.replace("#{:todo/status :todo/title}", ":todo/title"))?;
    assert_eq!(one.label(), &label("app.todo/title"));
    assert!(!rules.contains(&one.this()));

    // One concluded by a rule beside one stored, and an entry, which fires
    // nothing yet.
    let shown = "(claim :todo/shown :the app.todo/shown :as {:title text})
        (claim :todo/tags :the app.todo.tags :as {text any})
        (assert (?t :todo/shown {:title ?n}) (?t :todo/title ?n))";
    let mut analyzer = analyzer()?;
    for claims in [CLAIMS, shown] {
        let checked = check(&analyzer, claims);
        assert_eq!(checked.refusals().next(), None);
        analyzer.applied(&checked);
    }
    let concluded = "(effect (?t :todo/shown {:title ?n}) (?t :todo/status true)
        (assert (?t :todo/seen true)))";
    assert_eq!(check(&analyzer, concluded).refusals().next(), None);
    let entry = "(effect (?t :todo/tags* {\"home\" ?v}) (?t :todo/status true)
        (assert (?t :todo/seen true)))";
    let checked = check(&analyzer, entry);
    let refused = checked.refusals().next().and_then(|it| it.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::EntryTrigger(on)) if on == ":todo/tags*"),
        "{refused:?}"
    );
    // A set names a relation, and one the premises read.
    for (on, untriggered) in [("#{}", false), ("#{:todo/title :todo/seen}", true)] {
        let refused = refusal(&written.replace("#{:todo/status :todo/title}", on))?;
        assert_eq!(
            matches!(refused, Error::Untriggered(_)),
            untriggered,
            "{refused:?}"
        );
        assert_eq!(
            matches!(refused, Error::Unnamed(..)),
            !untriggered,
            "{refused:?}"
        );
    }
    Ok(())
}

/// One relation fires an effect of no command, whatever else stands beside
/// it: the same relation again, one it reads where there is one, one that
/// must not hold. In each order it is one rule, of that relation.
#[dialog_common::test]
fn it_counts_only_what_an_effect_must_read() -> Result<()> {
    let write = "(assert (?t :todo/seen true))";
    for beside in [
        "(?other :todo/title ?n)",
        "(?t :todo/status (option ?s))",
        "(unless (?t :todo/status true))",
    ] {
        let mut rules = BTreeSet::new();
        for text in orders(":app.todo/one", &["(?t :todo/title ?n)", beside, write]) {
            let rule = one_induced(&text)?;
            assert_eq!(rule.label(), &label("app.todo/title"), "{text}");
            rules.insert(rule.this());
        }
        assert_eq!(rules.len(), 1, "{beside}");
    }
    // Read only where there is one, it fires on that.
    let rule = one_induced(
        "(effect (todo:1 :todo/status (option ?s)) (assert (todo:1 :todo/seen true)))",
    )?;
    assert_eq!(rule.label(), &label("app.todo/status"));
    Ok(())
}

/// An effect of several relations writes once for each to-do as its match is
/// completed, whichever fact completes it. A person's edit of what it wrote
/// stands while another to-do is completed, and a fact that must not hold
/// completes nothing. One that takes back what it reads fires once.
async fn fires_whichever_completes_the_match<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    desk.apply(
        "(claim :todo/label :the app.todo/label :as text)
         (claim :todo/hidden :the app.todo/hidden :as boolean)
         (claim :todo/asked :the app.todo/asked :as boolean)
         (claim :todo/count :the app.todo/count :as integer)
         (effect (assert (?t :todo/label ?n)) (?t :todo/title ?n) (?t :todo/status true)
            (unless (?t :todo/hidden true)) (unless (?t :todo/label _)))
         (effect (?t :todo/asked true) (?t :todo/count ?n) ({:of ?n :with 1} math-sum ?m)
            (assert (?t :todo/count ?m)) (retract (?t :todo/asked true)))",
    )
    .await?;
    let label = async |desk: &mut Desk<S>, todo: &str| {
        desk.rows(&format!("(select ({todo} :todo/label ?l))"))
            .await
    };
    let edited = ["(todo:1 :todo/label \"edited\")"];
    for (todo, first, second) in [
        ("todo:1", "title \"a\"", "status true"),
        ("todo:2", "status true", "title \"b\""),
        ("todo:3", "title \"c\"", "status true"),
    ] {
        desk.apply(&format!("(assert ({todo} :todo/{first}))"))
            .await?;
        assert!(label(&mut desk, todo).await?.is_empty(), "{todo}");
        desk.apply(&format!("(assert ({todo} :todo/{second}))"))
            .await?;
        assert_eq!(label(&mut desk, todo).await?.len(), 1, "{todo}");
        if todo == "todo:1" {
            let edit = "(assert (todo:1 :todo/label \"edited\"))";
            desk.apply(edit).await?;
        }
        assert_eq!(label(&mut desk, "todo:1").await?, edited, "{todo}");
    }

    desk.apply("(assert (todo:4 :todo/hidden true)) (assert (todo:4 :todo/title \"d\"))")
        .await?;
    desk.apply("(assert (todo:4 :todo/status true))").await?;
    desk.apply("(retract (todo:4 :todo/hidden true))").await?;
    assert_eq!(
        label(&mut desk, "todo:4").await?,
        ["(todo:4 :todo/label \"d\")"],
        "a guard that is lifted completes the match"
    );
    assert_eq!(label(&mut desk, "todo:1").await?, edited);

    let counted = "(select (todo:1 :todo/count ?n))";
    desk.apply("(assert (todo:1 :todo/count 0))").await?;
    for (write, count) in [("asked true", 1), ("asked true", 2), ("count 7", 7)] {
        desk.apply(&format!("(assert (todo:1 :todo/{write}))"))
            .await?;
        let expected = format!("(todo:1 :todo/count {count})");
        assert_eq!(desk.rows(counted).await?, [expected], "{write}");
    }
    Ok(())
}

/// The three ways an effect of several relations goes round: it feeds itself,
/// two feed each other, and one feeds a rule whose conclusion it reads.
const ROUND: [&str; 3] = [
    "(effect (?t :todo/status true) (?t :todo/count ?n) ({:of ?n :with 1} math-sum ?m)
        (assert (?t :todo/count ?m)))",
    "(effect (?t :todo/status true) (?t :todo/count ?n) ({:of ?n :with 1} math-sum ?m)
        (assert (?t :todo/next ?m)))
     (effect (?t :todo/status true) (?t :todo/next ?n) ({:of ?n :with 1} math-sum ?m)
        (assert (?t :todo/count ?m)))",
    "(assert (?t :todo/next ?m) (?t :todo/count ?n) ({:of ?n :with 1} math-sum ?m))
     (effect (?t :todo/status true) (?t :todo/next ?m) (assert (?t :todo/count ?m)))",
];

/// What the round of `ROUND` reads and writes, and how a reader asks what a
/// commit set aside.
const COUNTED: &str = "(claim :todo/count :the app.todo/count :as integer)
     (claim :todo/next :the app.todo/next :as integer)
     (claim :rule/aside :the dialog.rule/set-aside :as text)";

/// An effect that goes round is stopped after 16 rounds. Where the commit
/// that starts it installs it, that commit is refused and writes nothing.
/// Where it was there before, as one a peer wrote is, the commit lands, what
/// the round wrote does not, the report names each effect of it, and the
/// effect beside it writes.
async fn stops_what_goes_round<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
    round: &str,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    const COUNT: &str = "(select (?t :todo/count ?n))";
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    desk.apply(COUNTED).await?;
    desk.apply("(assert (todo:1 :todo/count 0))").await?;

    let refused = desk
        .apply(&format!("{round} (assert (todo:1 :todo/status true))"))
        .await;
    let error = refused.err();
    assert!(
        matches!(
            error.as_ref().and_then(|error| error.downcast_ref()),
            Some(ApplyError::Commit(
                dialog_repository::CommitError::InductionDivergence(_)
            ))
        ),
        "{error:?}"
    );
    assert!(
        desk.rows("(select (todo:1 :todo/status ?s))")
            .await?
            .is_empty()
    );
    assert!(
        desk.rows("(select (?r :rule/trigger* ?t))")
            .await?
            .is_empty()
    );

    let (did, _) = desk.apply(round).await?;
    let effects: BTreeSet<String> = did
        .iter()
        .filter_map(|did| match did {
            Did::Installed(Installation::Induction, Some(rule)) => Some(rule.to_string()),
            _ => None,
        })
        .collect();
    desk.apply(
        "(effect (?t :todo/status true) (?t :todo/count _) (unless (?t :todo/seen true))
            (assert (?t :todo/seen true)))",
    )
    .await?;
    desk.apply("(assert (todo:1 :todo/status true))").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        ["(todo:1 :todo/status true)"]
    );
    assert!(desk.seen("todo:1").await?);
    assert_eq!(desk.rows(COUNT).await?, ["(todo:1 :todo/count 0)"]);
    let aside = desk
        .rows("(select (?r :rule/aside* ?why :in :session))")
        .await?;
    // Without one of two that feed each other, the other never ends its match
    // and is set aside for that.
    let (said, others): (Vec<&String>, Vec<_>) = aside
        .iter()
        .partition(|said| said.contains("did not settle"));
    let [said] = said.as_slice() else {
        anyhow::bail!("one effect does not settle: {aside:?}");
    };
    assert!(effects.iter().any(|effect| said.contains(effect)), "{said}");
    assert_eq!(others.len(), effects.len() - 1, "{others:?}");
    for said in others {
        assert!(said.contains("holds as before"), "{said}");
        assert!(effects.iter().any(|effect| said.contains(effect)), "{said}");
    }

    desk.apply("(assert (todo:2 :todo/title \"b\"))").await?;
    desk.apply("(assert (todo:1 :todo/count 5))").await?;
    assert_eq!(desk.rows(COUNT).await?, ["(todo:1 :todo/count 5)"]);
    Ok(())
}

/// Two other ways to write such an effect: on a command, and on one relation a
/// rule concludes of them. The second writes once for each to-do as it
/// comes to hold, whichever part comes second, and a person's edit of what
/// it wrote stands while another to-do comes to hold (#2128). Beside it, an
/// effect an older build stored on the first of several relations still
/// fires, on that relation alone, and a revoke finds it.
async fn takes_either_way_out<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let older = "(induce {:on :todo/title
        :when #{(?todo :todo/title _) (?todo :todo/status true)
                (unless (?todo :todo/seen true))}
        :assert #{(?todo :todo/seen true)}} @name :app.todo/titled)";
    let old = desk.install(older).await?;
    desk.apply("(assert (todo:1 :todo/title \"a\"))").await?;
    desk.apply("(assert (todo:1 :todo/status true))").await?;
    assert!(!desk.seen("todo:1").await?, "it fires on a title");
    desk.apply("(assert (todo:2 :todo/status true))").await?;
    desk.apply("(assert (todo:2 :todo/title \"b\"))").await?;
    assert!(desk.seen("todo:2").await?);
    let revoke = "(retract (effect :todo/title @name :app.todo/titled))";
    assert_eq!(revoked(&desk.apply(revoke).await?.0), [old]);

    desk.apply(&format!(
        "(effect {} {} (_ :todo/toggle! {{:item ?todo}}) {})",
        TITLED[0], TITLED[1], TITLED[2]
    ))
    .await?;
    assert!(!desk.seen("todo:1").await?);
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert!(desk.seen("todo:1").await?);

    desk.apply(
        "(claim :todo/ready :the app.todo/ready :as {:title text})
         (claim :todo/label :the app.todo/label :as text)
         (assert (?t :todo/ready {:title ?n}) (?t :todo/title ?n) (?t :todo/status true))
         (effect (?t :todo/ready {:title ?n}) (unless (?t :todo/label _))
            (assert (?t :todo/label ?n)))",
    )
    .await?;
    let label = async |desk: &mut Desk<S>, todo: &str| {
        desk.rows(&format!("(select ({todo} :todo/label ?l))"))
            .await
    };
    assert_eq!(
        label(&mut desk, "todo:1").await?,
        ["(todo:1 :todo/label \"a\")"]
    );
    desk.apply("(assert (todo:1 :todo/label \"edited\"))")
        .await?;
    for (todo, writes) in [
        (
            "todo:3",
            [
                "(assert (todo:3 :todo/title \"c\"))",
                "(assert (todo:3 :todo/status true))",
            ],
        ),
        (
            "todo:4",
            [
                "(assert (todo:4 :todo/status true))",
                "(assert (todo:4 :todo/title \"d\"))",
            ],
        ),
    ] {
        desk.apply(writes[0]).await?;
        assert!(label(&mut desk, todo).await?.is_empty(), "{todo}");
        desk.apply(writes[1]).await?;
        assert_eq!(label(&mut desk, todo).await?.len(), 1, "{todo}");
        assert_eq!(
            label(&mut desk, "todo:1").await?,
            ["(todo:1 :todo/label \"edited\")"],
            "{todo}"
        );
    }
    Ok(())
}

/// Two orders of an effect that a peer and this replica define are one rule
/// once they meet, and a toggle flips once.
#[dialog_common::test]
async fn two_replicas_that_write_it_in_two_orders_hold_one_effect() -> Result<()> {
    let (mut ours, mut theirs) = Notebook::open_two().await?;
    let [command, status, not, write] = FLIPS;
    for notebook in [&mut ours, &mut theirs] {
        notebook.submit(CLAIMS).await?;
    }
    ours.submit(&format!("(effect {command} {status} {not} {write})"))
        .await?;
    theirs
        .submit(&format!("(effect {write} {status} {not} {command})"))
        .await?;
    theirs
        .submit("(assert (todo:1 :todo/status false))")
        .await?;
    ours.branch
        .set_upstream(&theirs.branch)
        .perform(&ours.operator)
        .await?;
    ours.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&ours.operator)
        .await?;
    ours.branch.refresh(&ours.operator).await?;
    ours.submit("(:todo/toggle! {:item todo:1})").await?;
    let (rows, _) = ours.submit("(select (todo:1 :todo/status ?s))").await?;
    assert_eq!(rows, ["(todo:1 :todo/status true)"]);
    let (rules, _) = ours.submit("(select (?r :rule/trigger* ?t))").await?;
    assert_eq!(rules.len(), 1, "{rules:?}");
    Ok(())
}

/// What `text`, checked after `CLAIMS` by each way of checking, is warned of
/// that its own write fires it again.
fn refires(text: &str) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for check in [check, dialog_notation::compiler::check_forms] {
        let mut analyzer = analyzer()?;
        analyzer.applied(&check(&analyzer, CLAIMS));
        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None, "{text}");
        let said = checked.diagnostics().iter();
        let said = said.filter(|said| said.message.contains(dialog_notation::REFIRES));
        all.push(said.map(|said| said.message.clone()).collect::<Vec<_>>());
    }
    assert_eq!(all[0], all[1], "{text}");
    Ok(all.remove(0))
}

/// An effect that reads no command and asserts what it reads, as it stands
/// or through a rule, is taken with a warning, in each order of its parts:
/// its own write fires it again. One that reads a command is not warned of,
/// nor one that writes something else or takes back what it reads.
#[dialog_common::test]
fn it_warns_of_an_effect_its_own_write_fires() -> Result<()> {
    let [command, status, not, write] = FLIPS;
    for text in orders(":app.todo/flip", &[status, not, write]) {
        let said = refires(&text)?;
        assert!(
            matches!(said.as_slice(), [one] if one.contains(write)),
            "{text}: {said:?}"
        );
    }
    let derived = "(claim :todo/shown :the app.todo/shown :as {:done boolean})
        (assert (?t :todo/shown {:done ?d}) (?t :todo/status ?d))
        (effect (?todo :todo/shown {:done ?s}) (?s boolean-not ?next)
          (assert (?todo :todo/status ?next)))";
    assert_eq!(refires(derived)?.len(), 1);
    for quiet in [
        format!("(effect {status} {not} {write} {command})"),
        "(effect (?t :todo/title _) (assert (?t :todo/seen true)))".to_string(),
        "(effect (?t :todo/status ?s) (retract (?t :todo/status ?s)))".to_string(),
        TITLED_BY_TRIGGER.to_string(),
    ] {
        assert!(refires(&quiet)?.is_empty(), "{quiet}");
    }
    Ok(())
}

/// A rule fired by the title alone, that asserts another relation it reads.
const TITLED_BY_TRIGGER: &str = "(induce {:on :todo/title
    :when #{(?t :todo/title _) (?t :todo/status ?s) (?s boolean-not ?n)}
    :assert #{(?t :todo/status ?n)}})";

/// An effect warned of so: one that comes to rest works, one that does not
/// fails the commit that would run it, which writes nothing.
#[dialog_common::test]
async fn an_effect_its_own_write_fires_comes_to_rest_or_fails_its_commit() -> Result<()> {
    let count = "(claim :todo/count :the app.todo/count :as integer)";
    let to_three = "(effect (?t :todo/count ?n) (?n < 3) ({:of ?n :with 1} math-sum ?m)
        (assert (?t :todo/count ?m)))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(count).await?;
    notebook.submit(to_three).await?;
    notebook.submit("(assert (todo:1 :todo/count 0))").await?;
    let (rows, _) = notebook.submit("(select (todo:1 :todo/count ?n))").await?;
    assert_eq!(rows, ["(todo:1 :todo/count 3)"]);

    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    desk.apply("(assert (todo:1 :todo/status false))").await?;
    let [_, status, not, write] = FLIPS;
    let refused = desk
        .apply(&format!("(effect {status} {not} {write})"))
        .await;
    let error = refused.err();
    assert!(
        matches!(
            error.as_ref().and_then(|error| error.downcast_ref()),
            Some(ApplyError::Commit(
                dialog_repository::CommitError::InductionDivergence(_)
            ))
        ),
        "{error:?}"
    );
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        ["(todo:1 :todo/status false)"]
    );
    assert!(
        desk.rows("(select (?r :rule/source* ?s))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// An effect that reads no fact that must hold is refused, whatever else it
/// says: nothing would fire it.
#[dialog_common::test]
fn it_refuses_an_effect_nothing_fires() -> Result<()> {
    for (text, why) in [
        ("(effect)", "reads nothing and writes nothing"),
        ("(effect (?t :todo/title _))", "writes nothing"),
        (
            "(effect (assert (todo:1 :todo/seen true)))",
            "nothing fires it",
        ),
        (
            "(effect (assert (todo:1 :todo/seen true)) (unless (todo:1 :todo/title _)))",
            "nothing fires this effect",
        ),
        (
            "(effect (true = ?s) (assert (todo:1 :todo/seen ?s)))",
            "nothing fires it",
        ),
    ] {
        let refused = refusal(text)?;
        assert!(
            matches!(&refused, Error::Refused(said) if said.contains(why)),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// An effect whose head reads an entry of a collection is refused as one,
/// whether its key is written or a variable, and not as one whose trigger
/// no premise reads. What the refusal says to write instead is taken, and
/// fires on the entries it reads and on no other.
#[dialog_common::test]
async fn an_effect_on_an_entry_is_refused_and_what_it_says_to_write_fires() -> Result<()> {
    const TAGS: &str = "(claim :todo/tags :the app.todo.tags :as {text any})
(claim :todo/home :the app.todo/home :as any)";
    let mut analyzer = analyzer()?;
    let claims = check(&analyzer, TAGS);
    assert!(claims.refusals().next().is_none());
    analyzer.applied(&claims);
    for (key, fired) in [("\"home\"", vec!["1"]), ("?k", vec!["1", "2"])] {
        let head = format!("(?x :todo/tags* {{{key} ?v}})");
        let effect = format!("(effect {head} @name :app.todo/home (assert (?x :todo/home* ?v)))");
        let checked = check(&analyzer, &effect);
        let refused = checked.refusals().next().and_then(|it| it.refusal.clone());
        assert!(
            matches!(&refused, Some(Error::EntryTrigger(on)) if on == ":todo/tags*"),
            "{effect}: {refused:?}"
        );

        // The entry named in full is one the premise reads as well.
        let full = format!(
            "(induce {{:when #{{{head}}} :on :app.todo.tags/home :assert \
             #{{(?x :todo/home* ?v)}}}} @name :app.todo/home)"
        );
        let checked = check(&analyzer, &full);
        let refused = checked.refusals().next().and_then(|it| it.refusal.clone());
        assert!(
            matches!(&refused, Some(Error::EntryTrigger(on)) if on == ":app.todo.tags/home"),
            "{full}: {refused:?}"
        );

        let mut notebook = Notebook::open().await?;
        notebook.submit(TAGS).await?;
        notebook
            .submit(&format!(
                "(induce {{:when #{{{head}}} :assert #{{(?x :todo/home* ?v)}}}})"
            ))
            .await?;
        for write in [r#"{"home" 1}"#, r#"{"away" 2}"#] {
            notebook
                .submit(&format!("(assert (todo:1 :todo/tags* {write}))"))
                .await?;
        }
        let (mut rows, _) = notebook.submit("(select (todo:1 :todo/home* ?v))").await?;
        rows.sort();
        let fired: Vec<String> = fired
            .iter()
            .map(|value| format!("(todo:1 :todo/home* {value})"))
            .collect();
        assert_eq!(rows, fired, "{key}");
    }
    Ok(())
}

/// An entry its premise does not read, and one of another collection, are
/// refused as a trigger no premise reads.
#[dialog_common::test]
async fn a_trigger_naming_an_entry_no_premise_reads_is_untriggered() -> Result<()> {
    let mut analyzer = analyzer()?;
    let claims = check(
        &analyzer,
        "(claim :todo/tags :the app.todo.tags :as {text any})
(claim :todo/home :the app.todo/home :as any)",
    );
    assert!(claims.refusals().next().is_none());
    analyzer.applied(&claims);
    for on in [":app.todo.tags/away", ":app.todo.notes/home"] {
        let induce = format!(
            "(induce {{:when #{{(?x :todo/tags* {{\"home\" ?v}})}} :on {on} \
             :assert #{{(?x :todo/home* ?v)}}}} @name :app.todo/home)"
        );
        let checked = check(&analyzer, &induce);
        let refused = checked.refusals().next().and_then(|it| it.refusal.clone());
        assert!(
            matches!(&refused, Some(Error::Untriggered(named)) if named == on),
            "{induce}: {refused:?}"
        );
    }
    Ok(())
}

/// The subjectless head, `(:todo/toggle! {:item ?todo})`, is a trigger as
/// one with a subject is.
#[dialog_common::test]
fn a_subjectless_head_is_a_trigger() -> Result<()> {
    let rule = one_induced(
        r#"(effect (:todo/toggle! {:item ?todo}) @name :app.todo/flip
             (?todo :todo/status ?s)
             (?s boolean-not ?next)
             (assert (?todo :todo/status ?next)))"#,
    )?;
    assert_eq!(rule.label(), &label("app.todo/toggle"));
    Ok(())
}

/// An `induce` written with no `:on` compiles to the rule it compiled to
/// before an effect could be written: labeled with nothing, so its
/// identity and body are what they were, whatever it is called; an effect
/// is another rule, and it is one rule whatever it is called.
#[dialog_common::test]
fn an_unlabeled_induce_keeps_its_identity() -> Result<()> {
    let body = r#"#{(?c :todo/toggle! {:item ?todo})
                   (?todo :todo/status ?s)
                   (?s boolean-not ?next)}"#;
    let plain = one_induced(&format!(
        "(induce {{:when {body} :assert #{{(?todo :todo/status ?next)}}}})"
    ))?;
    let named = one_induced(&format!(
        "(induce {{:when {body} :assert #{{(?todo :todo/status ?next)}}}} @name :app.todo/flip)"
    ))?;
    assert!(plain.label().is_empty());
    assert_eq!(named.this(), plain.this());
    assert_eq!(named.encode(), plain.encode());
    let unlabeled = plain.clone().labeled(Label::default())?;
    assert_eq!(unlabeled.this(), plain.this());
    assert_eq!(unlabeled.encode(), plain.encode());
    let flip = one_induced(FLIP)?;
    assert_ne!(flip.this(), plain.this());
    for said in ["@name :app.todo/other", ""] {
        let other = one_induced(&FLIP.replace("@name :app.todo/flip", said))?;
        assert_eq!(other.this(), flip.this(), "{said}");
        assert_eq!(other.encode(), flip.encode(), "{said}");
    }
    Ok(())
}

/// Every malformed effect is refused at the check, each with its own
/// variant: a trigger no premise reads, `Error::Untriggered`; a trigger
/// that is no relation's, `Error::Unnamed`; a name that is no keyword,
/// `Error::SaidType`; a name among its parts,
/// `Error::NameWithin`; `:on` on a `deduce`, `Error::Untriggerable`; and
/// an `effect` that reads or writes nothing, the prelude's refusal,
/// `Error::Refused`, saying which.
#[dialog_common::test]
fn a_malformed_effect_is_refused_at_the_check() -> Result<()> {
    let unread = refusal(
        "(induce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen true)}
                  :on :todo/toggle!})",
    )?;
    assert!(
        matches!(&unread, Error::Untriggered(on) if on == ":todo/toggle!"),
        "{unread:?}"
    );
    let unread = refusal(
        "(induce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen true)}
                  :on :app.todo/toggle})",
    )?;
    assert!(matches!(&unread, Error::Untriggered(_)), "{unread:?}");
    for on in [":flip", r#""todo/toggle""#] {
        let unnamed = refusal(&format!(
            "(induce {{:when #{{(?c :todo/toggle! {{:item ?todo}})}}
                       :assert #{{(?todo :todo/seen true)}} :on {on}}})"
        ))?;
        assert!(
            matches!(&unnamed, Error::Unnamed(key, said) if key == "on" && said == on),
            "{on}: {unnamed:?}"
        );
    }
    let deduced = refusal(
        "(deduce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen ?s)}
                  :on :todo/status})",
    )?;
    assert!(
        matches!(&deduced, Error::Untriggerable(on) if on == ":todo/status"),
        "{deduced:?}"
    );
    for (text, says) in [
        ("(effect)", "reads nothing and writes nothing"),
        (
            "(effect @name :app.todo/flip (assert (todo:1 :todo/seen true)))",
            "nothing fires it",
        ),
        (
            "(effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/flip
               (?todo :todo/status ?s))",
            "writes nothing",
        ),
    ] {
        let refused = refusal(text)?;
        assert!(
            matches!(&refused, Error::Refused(why) if why.contains(says)),
            "{text}: {refused:?}"
        );
    }
    for name in ["app:flip", r#""app.todo/flip""#] {
        let named = refusal(&format!(
            "(effect (?c :todo/toggle! {{:item ?todo}}) @name {name}
               (assert (?todo :todo/seen true)))"
        ))?;
        assert!(
            matches!(&named, Error::SaidType(key, ..) if key == "name"),
            "{name}: {named:?}"
        );
    }
    for within in [
        "(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip
           (assert (?todo :todo/seen true)))",
        "(induce {:when #{(?c :todo/toggle! {:item ?todo})} :on :todo/toggle!
                  :assert #{(?todo :todo/seen true)} :name :app.todo/flip})",
        "(induce {:when #{(?c :todo/toggle! {:item ?todo})}
                  :assert #{(?todo :todo/seen true)} :name :app.todo/flip})",
        "(retract (effect :todo/toggle! :name :app.todo/flip))",
    ] {
        let named = refusal(within)?;
        assert!(
            matches!(&named, Error::NameWithin(name) if name == ":app.todo/flip"),
            "{within}: {named:?}"
        );
    }
    Ok(())
}

/// A `deduce`'s `:name`, a concept's relation, is taken as it was: it
/// labels nothing.
#[dialog_common::test]
fn a_deductions_name_is_still_taken() -> Result<()> {
    let mut analyzer = analyzer()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    let checked = check(
        &analyzer,
        "(deduce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen ?s)}} @name :app.todo/seen)",
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.refusals().next()
    );
    Ok(())
}

/// A malformed revoke is refused at the check: one with no name, one of
/// a trigger no claim declares, `Error::Undeclared`, and one whose name is
/// no keyword, `Error::SaidType`. A refused document writes nothing.
#[dialog_common::test]
async fn a_malformed_revoke_is_refused_at_the_check() -> Result<()> {
    let refused = refusal("(retract (effect :todo/toggle!))")?;
    assert!(
        matches!(&refused, Error::Refused(why) if why.contains("revokes no effect")),
        "{refused:?}"
    );
    let refused = refusal("(retract (effect :todo/toggle! @my/title :app.todo/flip))")?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    let refused = refusal("(retract (effect :todo/nothing! @name :app.todo/flip))")?;
    assert!(matches!(&refused, Error::Undeclared(_)), "{refused:?}");
    let refused = refusal("(retract (effect :todo/toggle! @name \"flip\"))")?;
    assert!(
        matches!(&refused, Error::SaidType(key, ..) if key == "name"),
        "{refused:?}"
    );

    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FLIP).await?;
    let before = notebook.branch.revision();
    let refused = notebook
        .submit("(assert (todo:1 :todo/status false)) (retract (effect :todo/toggle! @name 1))")
        .await;
    let error = refused.expect_err("the document is refused");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::SaidType(key, ..)) if key == "name"),
        "{error:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is written");
    Ok(())
}

/// A name needs no domain: an effect called `:flip` is revoked by it.
#[dialog_common::test]
async fn it_revokes_an_effect_whose_name_has_no_domain() -> Result<()> {
    let mut desk = {
        let (operator, branch) = volatile().await?;
        Desk::new(operator, branch)?
    };
    desk.apply(CLAIMS).await?;
    let flip = desk
        .install(&FLIP.replace(":app.todo/flip", ":flip"))
        .await?;
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :flip))")
        .await?;
    assert_eq!(revoked(&did), [flip]);
    Ok(())
}

/// A branch a document is checked and applied to, through one analyzer.
struct Desk<S: PeerSpace> {
    operator: Peer<S, Session>,
    branch: Branch,
    analyzer: Analyzer,
}

impl<S: PeerSpace + 'static> Desk<S>
where
    Peer<S, Session>: Writer,
{
    fn new(operator: Peer<S, Session>, branch: Branch) -> Result<Self> {
        Ok(Desk {
            operator,
            branch,
            analyzer: analyzer()?,
        })
    }

    /// `text` applied: what each form did, and the rows it answered.
    async fn apply(&mut self, text: &str) -> Result<(Vec<Did>, Vec<String>)> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text} is refused: {}", refused.message);
        }
        let applied = match apply(&mut self.analyzer, &self.branch, &checked, &self.operator).await
        {
            Ok(applied) => applied,
            Err(ApplyError::Refused(refused)) => anyhow::bail!("{}", refused.message),
            Err(error) => return Err(error.into()),
        };
        let did = applied
            .report
            .forms
            .into_iter()
            .flat_map(|form| form.did)
            .collect();
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            if let Ok(answered) = form.answered {
                rows.extend(answered.iter().map(ToString::to_string));
            }
        }
        rows.sort();
        Ok((did, rows))
    }

    /// The rows `select` answers.
    async fn rows(&mut self, select: &str) -> Result<Vec<String>> {
        Ok(self.apply(select).await?.1)
    }

    /// The entity of the rule `text`, one effect, installs.
    async fn install(&mut self, text: &str) -> Result<Entity> {
        let (did, _) = self.apply(text).await?;
        let installed: Vec<Entity> = did
            .iter()
            .filter_map(|did| match did {
                Did::Installed(Installation::Induction, Some(rule)) => Some(rule.clone()),
                _ => None,
            })
            .collect();
        match installed.as_slice() {
            [rule] => Ok(rule.clone()),
            other => anyhow::bail!("one rule of {text}: {other:?}"),
        }
    }

    /// Every `dialog.rule/*` value stored under `rule` of `attribute`.
    async fn stored(&mut self, rule: &Entity, attribute: &str) -> Result<Vec<String>> {
        self.rows(&format!("(select ({rule} :rule/{attribute}* ?v))"))
            .await
    }

    /// Whether to-do `todo` is marked seen.
    async fn seen(&mut self, todo: &str) -> Result<bool> {
        Ok(!self
            .rows(&format!("(select ({todo} :todo/seen true))"))
            .await?
            .is_empty())
    }
}

/// The rules a report says a revoke took: its one `Did::Revoked`, which
/// is there whether it took any or none.
fn revoked(did: &[Did]) -> Vec<Entity> {
    let revokes: Vec<&Vec<Entity>> = did
        .iter()
        .filter_map(|did| match did {
            Did::Revoked { rules, .. } => Some(rules),
            _ => None,
        })
        .collect();
    match revokes.as_slice() {
        [rules] => (*rules).clone(),
        _ => panic!("one revoke: {did:?}"),
    }
}

/// The effects a report says a revoke took a name of and left.
fn kept(did: &[Did]) -> Vec<Entity> {
    did.iter()
        .filter_map(|did| match did {
            Did::Revoked { kept, .. } => Some(kept.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// What a report says a revoke found set aside.
fn strayed(did: &[Did]) -> Vec<(Entity, Stray)> {
    did.iter()
        .filter_map(|did| match did {
            Did::Strayed(rule, stray) => Some((rule.clone(), stray.clone())),
            _ => None,
        })
        .collect()
}

/// Three effects, two on the toggle under two names and one on the
/// rename under the first's name. Stored, each has its name and the
/// attribute it fires on beside its body. A revoke by the trigger and a
/// name takes the one effect on the trigger under the name and leaves the
/// other two, which fire on; revoking it again takes nothing and is no
/// error; `@name _` takes every effect left on the trigger; and an effect
/// revoked fires no more.
async fn revokes<S: PeerSpace + 'static>(operator: Peer<S, Session>, branch: Branch) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = desk.install(FLIP).await?;
    let seen = desk.install(SEEN).await?;
    let rename = desk.install(RENAME).await?;

    let names = desk.stored(&flip, "name").await?;
    assert!(
        matches!(names.as_slice(), [one] if one.contains("app.todo/flip")),
        "{names:?}"
    );
    let triggers = desk.stored(&flip, "trigger").await?;
    assert!(
        matches!(triggers.as_slice(), [one] if one.contains("app.todo/toggle")),
        "{triggers:?}"
    );
    let triggers = desk.stored(&rename, "trigger").await?;
    assert!(
        matches!(triggers.as_slice(), [one] if one.contains("app.todo/rename")),
        "{triggers:?}"
    );

    desk.apply(r#"(assert (todo:1 :todo/status false)) (assert (todo:1 :todo/title "milk"))"#)
        .await?;
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status true)"]
    );
    assert!(desk.seen("todo:1").await?);

    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
        .await?;
    assert_eq!(revoked(&did), vec![flip.clone()]);
    assert!(
        did.iter()
            .any(|did| matches!(did, Did::Revoked { trigger, name, .. }
            if trigger == "app.todo/toggle" && name.as_deref() == Some("app.todo/flip"))),
        "{did:?}"
    );
    assert!(desk.stored(&flip, "source").await?.is_empty());
    assert!(desk.stored(&flip, "name").await?.is_empty());
    assert!(desk.stored(&flip, "trigger").await?.is_empty());
    assert_eq!(desk.stored(&seen, "source").await?.len(), 1);
    assert_eq!(desk.stored(&rename, "source").await?.len(), 1);

    // The flip fires no more; the other effect on the toggle does, and
    // the effect of the flip's name on the rename does.
    desk.apply("(assert (todo:2 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:2})").await?;
    assert_eq!(
        desk.rows("(select (todo:2 :todo/status ?s))").await?,
        vec!["(todo:2 :todo/status false)"]
    );
    assert!(desk.seen("todo:2").await?);
    desk.apply(r#"(:todo/rename! {:item todo:1 :title "eggs"})"#)
        .await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/title ?t))").await?,
        vec![r#"(todo:1 :todo/title "eggs")"#]
    );

    // Revoking what is no longer there takes nothing, and is no error.
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
        .await?;
    assert!(revoked(&did).is_empty(), "{did:?}");

    // Every effect left on the toggle, whatever its name.
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name _))")
        .await?;
    assert_eq!(revoked(&did), vec![seen.clone()]);
    assert!(
        did.iter()
            .any(|did| matches!(did, Did::Revoked { trigger, name: None, .. }
            if trigger == "app.todo/toggle")),
        "{did:?}"
    );
    assert!(desk.stored(&seen, "source").await?.is_empty());
    assert_eq!(desk.stored(&rename, "source").await?.len(), 1);
    desk.apply("(assert (todo:3 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:3})").await?;
    assert!(!desk.seen("todo:3").await?);
    desk.apply(r#"(:todo/rename! {:item todo:1 :title "bread"})"#)
        .await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/title ?t))").await?,
        vec![r#"(todo:1 :todo/title "bread")"#]
    );
    Ok(())
}

/// An effect defined and revoked in one document: the revoke finds it
/// through the transaction, and it is not kept.
async fn revokes_in_one_document<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = one_induced(FLIP)?.this();
    let (did, _) = desk
        .apply(&format!(
            "{FLIP}\n(retract (effect :todo/toggle! @name :app.todo/flip))"
        ))
        .await?;
    assert_eq!(revoked(&did), vec![flip.clone()]);
    assert!(desk.stored(&flip, "source").await?.is_empty());
    Ok(())
}

/// Two effects of one body under two names are one rule with two names, and
/// a name a peer said of it, landed as a peer's data is, is a name as any
/// other. A revoke by one of them takes that name, and the rule stands and
/// fires by those left; it goes with the last, whichever that is.
async fn goes_with_its_last_name<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let other = FLIP.replace(":app.todo/flip", ":app.todo/invert");
    let names = ["app.todo/flip", "app.todo/invert", "peer.todo/turn"];
    for first in 0..names.len() {
        let flip = desk.install(FLIP).await?;
        assert_eq!(desk.install(&other).await?, flip, "one rule");
        let mut changes = dialog_corpus::Changes::new();
        for is in [
            keyword("peer.todo/turn"),
            // No name, so nothing the effect stands by.
            Value::String("peer.todo/turn".into()),
        ] {
            changes.record(
                "dialog.meta/name".parse()?,
                flip.clone(),
                is,
                dialog_corpus::Cardinality::Many,
            );
        }
        dialog_repository::helpers::arrive(&desk.branch, &desk.operator, changes).await?;
        desk.branch.refresh(&desk.operator).await?;
        assert_eq!(desk.stored(&flip, "name").await?.len(), 4);

        let (did, _) = desk
            .apply("(retract (effect :todo/toggle! @name :app.todo/seen))")
            .await?;
        assert_eq!((revoked(&did), kept(&did)), (vec![], vec![]), "{did:?}");
        for at in 0..names.len() {
            let name = names[(first + at) % names.len()];
            let (did, _) = desk
                .apply(&format!("(retract (effect :todo/toggle! @name :{name}))"))
                .await?;
            assert!(strayed(&did).is_empty(), "{did:?}");
            let last = at + 1 == names.len();
            let (gone, stands) = match last {
                true => (vec![flip.clone()], vec![]),
                false => (vec![], vec![flip.clone()]),
            };
            assert_eq!((revoked(&did), kept(&did)), (gone, stands), "{name}");
            let left = desk.stored(&flip, "name").await?;
            assert_eq!(left.len(), if last { 0 } else { 3 - at }, "{left:?}");
            assert!(
                !left
                    .iter()
                    .any(|left| left.contains(name) && !left.contains('"'))
            );
            assert_eq!(
                desk.stored(&flip, "source").await?.len(),
                usize::from(!last)
            );
            desk.apply("(assert (todo:1 :todo/status false))").await?;
            desk.apply("(:todo/toggle! {:item todo:1})").await?;
            assert_eq!(
                desk.rows("(select (todo:1 :todo/status ?s))").await?,
                vec![format!("(todo:1 :todo/status {})", !last)]
            );
        }
    }
    Ok(())
}

/// A name is changed by giving the new one and revoking the old, in one
/// document and in two, whichever is written first: the effect stands by
/// the new name and fires. `@name _` takes it with every name.
async fn renames<S: PeerSpace + 'static>(operator: Peer<S, Session>, branch: Branch) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let new = FLIP.replace(":app.todo/flip", ":app.todo/invert");
    let revoke = "(retract (effect :todo/toggle! @name :app.todo/flip))";
    let flip = one_induced(FLIP)?.this();
    for texts in [
        vec![FLIP.to_string(), format!("{new} {revoke}")],
        vec![FLIP.to_string(), format!("{revoke} {new}")],
        vec![FLIP.to_string(), new.clone(), revoke.to_string()],
        vec![FLIP.to_string(), revoke.to_string(), new.clone()],
        // Defined, revoked and defined again: the last is no repeat.
        vec![format!("{FLIP} {revoke} {new}")],
        vec![format!("{FLIP} {new} {revoke}")],
        vec![format!("{FLIP} {revoke} {new} {revoke}")],
    ] {
        for text in &texts {
            desk.apply(text).await?;
        }
        assert_eq!(
            desk.stored(&flip, "name").await?,
            vec![format!("({flip} :rule/name* :app.todo/invert)")],
            "{texts:?}"
        );
        assert_eq!(desk.stored(&flip, "source").await?.len(), 1, "{texts:?}");
        desk.apply("(assert (todo:1 :todo/status false))").await?;
        let sent = check(&desk.analyzer, "(:todo/toggle! {:item todo:1})");
        assert!(sent.diagnostics().is_empty(), "{:?}", sent.diagnostics());
        desk.apply("(:todo/toggle! {:item todo:1})").await?;
        assert_eq!(
            desk.rows("(select (todo:1 :todo/status ?s))").await?,
            vec!["(todo:1 :todo/status true)"],
            "{texts:?}"
        );
        let (did, _) = desk
            .apply("(retract (effect :todo/toggle! @name _))")
            .await?;
        assert_eq!(revoked(&did), vec![flip.clone()]);
        assert!(desk.stored(&flip, "name").await?.is_empty());
    }
    // Under one name, defined, revoked and defined again.
    desk.apply(&format!("{FLIP} {revoke} {FLIP}")).await?;
    assert_eq!(desk.stored(&flip, "source").await?.len(), 1);
    assert_eq!(desk.stored(&flip, "name").await?.len(), 1);
    // Retracted by its entity between, it stands too.
    desk.apply("(retract (effect :todo/toggle! @name _))")
        .await?;
    desk.apply(&format!("{FLIP} (retract {flip}) {new}"))
        .await?;
    assert_eq!(desk.stored(&flip, "source").await?.len(), 1);
    Ok(())
}

/// An effect stored while its name was part of its body, under the entity
/// that body had, with its `dialog.rule/name`: a revoke finds it by that
/// name; and an upgrade moves it to the entity it has now, called by the
/// same name, where it fires and is revoked as any other.
async fn finds_an_effect_stored_with_its_name<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = one_induced(FLIP)?;
    let was: Entity = NAMED_FLIP.parse()?;
    let body = named(&flip.encode(), "app.todo/flip")?;
    let store = || -> Result<dialog_corpus::Changes> {
        let mut changes = dialog_corpus::Changes::new();
        for (the, is) in [
            ("dialog.rule/source", Value::Bytes(body.clone())),
            ("dialog.rule/trigger", symbol("app.todo/toggle")),
            ("dialog.rule/name", symbol("app.todo/flip")),
            (
                "dialog.rule/on",
                "on:app.todo/toggle".parse::<Entity>()?.into(),
            ),
        ] {
            changes.record(
                the.parse()?,
                was.clone(),
                is,
                dialog_corpus::Cardinality::Many,
            );
        }
        Ok(changes)
    };
    let revoke = "(retract (effect :todo/toggle! @name :app.todo/flip))";

    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, store()?).await?;
    desk.branch.refresh(&desk.operator).await?;
    let (did, _) = desk.apply(revoke).await?;
    assert_eq!(revoked(&did), vec![was.clone()], "before an upgrade");
    assert!(desk.stored(&was, "source").await?.is_empty());

    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, store()?).await?;
    let upgraded = desk.branch.upgrade_rules().perform(&desk.operator).await?;
    assert_eq!(upgraded.reinstalled, vec![(was.clone(), flip.this())]);
    desk.branch.refresh(&desk.operator).await?;
    assert!(desk.stored(&was, "source").await?.is_empty());
    assert_eq!(
        desk.stored(&flip.this(), "name").await?,
        vec![format!("({} :rule/name* :app.todo/flip)", flip.this())]
    );
    desk.apply("(assert (todo:1 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status true)"]
    );
    let (did, _) = desk.apply(revoke).await?;
    assert_eq!(revoked(&did), vec![flip.this()], "after it");
    Ok(())
}

/// `body` holding `name`, as an effect's was stored while its name was
/// part of it.
fn named(body: &[u8], name: &str) -> Result<Vec<u8>> {
    use ipld_core::ipld::Ipld;
    fn name_beside_trigger(ipld: &mut Ipld, name: &str) -> bool {
        match ipld {
            Ipld::Map(entries) if entries.contains_key("trigger") => {
                entries.insert("name".into(), Ipld::String(name.into()));
                true
            }
            Ipld::Map(entries) => entries
                .values_mut()
                .any(|value| name_beside_trigger(value, name)),
            Ipld::List(items) => items.iter_mut().any(|item| name_beside_trigger(item, name)),
            _ => false,
        }
    }
    let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    assert!(name_beside_trigger(&mut ipld, name), "it holds a trigger");
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
}

/// Another effect's body a peer stored beside an effect's own takes no
/// part in what a revoke takes: each of two effects holds the other's
/// body too, so for one of them the other's is read first, and each is
/// revoked by its own trigger and name.
async fn another_body_hides_no_effect<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = desk.install(FLIP).await?;
    let rename = desk.install(RENAME).await?;
    let mut changes = dialog_corpus::Changes::new();
    for (of, body) in [
        (&flip, one_induced(RENAME)?.encode()),
        (&rename, one_induced(FLIP)?.encode()),
    ] {
        changes.record(
            "dialog.rule/source".parse()?,
            of.clone(),
            Value::Bytes(body),
            dialog_corpus::Cardinality::Many,
        );
    }
    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, changes).await?;
    desk.branch.refresh(&desk.operator).await?;
    for (trigger, rule) in [(":todo/toggle!", flip), (":todo/rename!", rename)] {
        assert_eq!(desk.stored(&rule, "source").await?.len(), 2);
        let (did, _) = desk
            .apply(&format!("(retract (effect {trigger} @name _))"))
            .await?;
        assert_eq!(revoked(&did), vec![rule.clone()], "{trigger}");
        assert!(strayed(&did).is_empty(), "{did:?}");
        assert!(desk.stored(&rule, "source").await?.is_empty());
    }
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_revokes_an_effect_beside_another_body_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    another_body_hides_no_effect(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_revokes_an_effect_beside_another_body_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    another_body_hides_no_effect(operator, branch).await
}

/// A session and the `main` branch of a fresh repository, on the volatile
/// provider.
async fn volatile() -> Result<(
    Peer<dialog_storage::provider::storage::VolatileSpace, Session>,
    Branch,
)> {
    let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_flips_once_in_each_order_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    flips_once_in_each_order(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_flips_once_in_each_order_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    flips_once_in_each_order(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_needs_both_commands_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    needs_both_commands(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_needs_both_commands_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    needs_both_commands(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_takes_either_way_out_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    takes_either_way_out(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_either_way_out_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    takes_either_way_out(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_revokes_effects_by_trigger_and_name_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    revokes(operator, branch).await
}

/// On the filesystem provider. Native only: the filesystem provider is
/// the native one; in the browser a branch is kept in IndexedDB and OPFS,
/// and the web run of
/// `it_revokes_effects_by_trigger_and_name_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    revokes(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_revokes_an_effect_defined_in_the_same_document_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    revokes_in_one_document(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_revokes_an_effect_defined_in_the_same_document_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    revokes_in_one_document(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_effect_goes_with_its_last_name_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    goes_with_its_last_name(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_effect_goes_with_its_last_name_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    goes_with_its_last_name(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_finds_an_effect_stored_with_its_name_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    finds_an_effect_stored_with_its_name(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_finds_an_effect_stored_with_its_name_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    finds_an_effect_stored_with_its_name(operator, branch).await
}

/// Claims of one short name kept under two attributes, `:todo/x` told
/// apart by its record.
const TWO_X: &str = r#"(claim :todo/x :the app.x/a :as {:a text})
(claim :todo/x :the app.x/b :as {:b text})"#;

/// A trigger of a short name that names two attributes is refused at the
/// check, `Error::Ambiguous`, naming both: an `induce`'s `:on` its
/// premises read as two claims, and a revoke's trigger, which is resolved
/// by its name alone.
#[dialog_common::test]
fn an_ambiguous_trigger_is_refused_at_the_check() -> Result<()> {
    for text in [
        "(induce {:when #{(?t :todo/x {:a ?v}) (?t :todo/x {:b ?w})}
                  :assert #{(?t :todo/seen true)} :on :todo/x})",
        "(retract (effect :todo/x @name _))",
    ] {
        let refused = refusal(&format!("{TWO_X}\n{text}"))?;
        assert!(
            matches!(&refused, Error::Ambiguous(on, attributes)
                if on == ":todo/x" && *attributes == [":app.x/a", ":app.x/b"]),
            "{text}: {refused:?}"
        );
    }
    // Written in full, the attribute is revoked.
    assert!(
        refusal(&format!("{TWO_X}\n(retract (effect :app.x/a @name _))")).is_err(),
        "accepted"
    );
    Ok(())
}

/// An effect's body that writes one fact a write, its layer inside the
/// fact: anything else is refused, saying how it is written.
#[dialog_common::test]
fn a_miswritten_effect_write_is_refused_saying_how() -> Result<()> {
    for (write, says) in [
        (
            "(assert (?todo :todo/seen true) (?todo :todo/status true))",
            "is no one fact",
        ),
        (
            "(assert (?todo :todo/seen true) :in :session)",
            "`:in` goes inside the fact",
        ),
    ] {
        let refused = refusal(&format!(
            "(effect (?c :todo/toggle! {{:item ?todo}}) @name :app.todo/flip
               (?todo :todo/status ?s)
               {write})"
        ))?;
        assert!(
            matches!(&refused, Error::Refused(why) if why.contains(says)),
            "{write}: {refused:?}"
        );
    }
    for (write, word) in [
        ("(assert* [(?todo :todo/seen true)])", "`assert*`"),
        ("(retract* [(?todo :todo/seen _)])", "`retract*`"),
    ] {
        let refused = refusal(&format!(
            "(effect (?c :todo/toggle! {{:item ?todo}}) @name :app.todo/flip
               (?todo :todo/status ?s)
               {write})"
        ))?;
        assert!(
            matches!(&refused, Error::Retired(form, _) if form == word),
            "{write}: {refused:?}"
        );
    }
    Ok(())
}

/// What must not hold is written `(unless …)` among an effect's premises,
/// and the effect fires only while it does not.
#[dialog_common::test]
async fn an_effect_says_what_must_not_hold_with_unless() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/flip
               (?todo :todo/status ?s)
               (unless (?todo :todo/seen true))
               (?s boolean-not ?next)
               (assert (?todo :todo/status ?next)))",
        )
        .await?;
    notebook
        .submit("(assert (todo:1 :todo/status false)) (assert (todo:2 :todo/status false)) (assert (todo:2 :todo/seen true))")
        .await?;
    notebook
        .submit("(:todo/toggle! {:item todo:1}) (:todo/toggle! {:item todo:2})")
        .await?;
    let (rows, _) = notebook.submit("(select (?t :todo/status ?s))").await?;
    assert_eq!(
        rows,
        vec!["(todo:1 :todo/status true)", "(todo:2 :todo/status false)"]
    );
    Ok(())
}

/// An `induce` with no `:on` fires on all it reads, so no revoke, which
/// names a trigger, takes it, whatever it is called: the revoke says it
/// took nothing, and the rule fires on. It is retracted by its entity.
#[dialog_common::test]
async fn a_revoke_takes_no_rule_written_without_a_trigger() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let rule = desk.install(UNTRIGGERED).await?;
    assert_eq!(desk.stored(&rule, "name").await?.len(), 1);
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/x))")
        .await?;
    assert!(revoked(&did).is_empty(), "{did:?}");
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert!(desk.seen("todo:1").await?, "the rule fires on");
    desk.apply(&format!("(retract {rule})")).await?;
    assert!(desk.stored(&rule, "name").await?.is_empty());
    Ok(())
}

/// A rule a revoke of the same document took is retracted by its entity
/// too, in either order: the one applied second takes nothing and says
/// so, `Did::NoRule` or a `Did::Revoked` of no rule, and the rest is
/// written.
#[dialog_common::test]
async fn a_rule_retracted_twice_in_a_document_is_taken_once() -> Result<()> {
    let revoke = "(retract (effect :todo/toggle! @name :app.todo/flip))";
    for revoke_first in [true, false] {
        let (operator, branch) = volatile().await?;
        let mut desk = Desk::new(operator, branch)?;
        desk.apply(CLAIMS).await?;
        let flip = desk.install(FLIP).await?;
        let retract = format!("(retract {flip})");
        let both = match revoke_first {
            true => format!("{revoke} {retract}"),
            false => format!("{retract} {revoke}"),
        };
        let (did, _) = desk
            .apply(&format!(
                "{both} {retract} (assert (todo:1 :todo/status false))"
            ))
            .await?;
        let taken = did
            .iter()
            .map(|did| match did {
                Did::Uninstalled(rule) => usize::from(*rule == flip),
                Did::Revoked { rules, .. } => rules.iter().filter(|rule| **rule == flip).count(),
                _ => 0,
            })
            .sum::<usize>();
        let nothing = did
            .iter()
            .filter(|did| matches!(did, Did::NoRule(rule) if *rule == flip))
            .count();
        assert_eq!((taken, nothing), (1, usize::from(revoke_first)), "{did:?}");
        assert!(
            did.iter().any(|did| matches!(did, Did::Asserted(_))),
            "{did:?}"
        );
    }
    Ok(())
}

/// What a revoke finds under the trigger index that the bodies do not
/// bear out, each written as a peer's data arrives: a rule whose body
/// does not decode and a rule whose body fires on another trigger. Beside
/// them, a name that is no symbol names nothing. Each rule is reported, `Did::Strayed`, and none is
/// taken: the effect on the trigger is.
async fn reports_what_is_set_aside<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = desk.install(FLIP).await?;
    let rename = desk.install(RENAME).await?;
    let forged: Entity = "rule:forged".parse()?;
    let mut changes = dialog_corpus::Changes::new();
    for (the, of, is) in [
        ("dialog.rule/source", &forged, Value::Bytes(vec![1, 2, 3])),
        ("dialog.rule/trigger", &forged, symbol("app.todo/toggle")),
        ("dialog.rule/trigger", &rename, symbol("app.todo/toggle")),
        ("dialog.meta/name", &flip, Value::String("flip".into())),
    ] {
        changes.record(
            the.parse()?,
            of.clone(),
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, changes).await?;
    desk.branch.refresh(&desk.operator).await?;

    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
        .await?;
    assert_eq!(revoked(&did), vec![flip.clone()]);
    let mut found = strayed(&did);
    found.sort_by_key(|(rule, _)| rule.to_string());
    let mut expected = vec![
        (forged.clone(), Stray::Undecodable),
        (
            rename.clone(),
            Stray::Trigger(Some("app.todo/rename".into())),
        ),
    ];
    expected.sort_by_key(|(rule, _)| rule.to_string());
    assert_eq!(found, expected);
    assert_eq!(desk.stored(&rename, "source").await?.len(), 1, "kept");
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn a_revoke_reports_what_is_set_aside_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    reports_what_is_set_aside(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_revoke_reports_what_is_set_aside_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    reports_what_is_set_aside(operator, branch).await
}

/// `FLIP` as it was written before an effect could be, a top-level
/// `assert` with premises, in the core `induce` it expanded to: no `:on`
/// and no `:name` stored, so labeled with nothing.
const OLD_FLIP: &str = r#"(induce {:when   #{(?c :todo/toggle! {:item ?todo})
                   (?todo :todo/status ?s :in _)
                   (?s boolean-not ?next)}
         :assert #{(?todo :todo/status ?next)}})"#;

/// The entity `OLD_FLIP` is stored under, which the top-level `assert`
/// with premises it was written as compiled to before it was retired
/// (`an_unlabeled_induce_keeps_its_identity` pinned the two as one rule
/// until then). Its premise named no layer, stored blank, which a rule
/// premise writes `:in _` since a premise naming no layer reads
/// `:in :memory` (decision A', 2026-12-20).
const OLD_FLIP_RULE: &str = "rule:5Yc3H89oncAAuyNzMrxVmzCQMXuAYjHiBQf4LzukAYoC";

/// A top-level `retract` or `retract*` with premises, with or without
/// `:name` and `:on`, and one a document's own rule about syntax writes, is
/// refused at the check, `Error::PremisedWrite`, saying to write an
/// `effect`; a document holding one is refused whole and writes nothing. An
/// `assert` with premises is a rule (`assert_rule.rs`).
#[dialog_common::test]
async fn a_premised_top_level_retract_is_refused_at_the_check() -> Result<()> {
    for (text, word) in [
        (
            "(retract (?todo :todo/seen true) (?c :todo/toggle! {:item ?todo}))",
            "(retract ",
        ),
        (
            "(retract* [(?todo :todo/seen true)] (?c :todo/toggle! {:item ?todo}))",
            "(retract* ",
        ),
        (
            "(retract (?todo :todo/seen true) :name :app.todo/x
               (?c :todo/toggle! {:item ?todo}))",
            "(retract ",
        ),
        (
            "(retract (?todo :todo/seen true) :on :todo/toggle! :name :app.todo/x
               (?c :todo/toggle! {:item ?todo}))",
            "(retract ",
        ),
        (
            "(retract (?todo :todo/seen true) layer: x (?c :todo/toggle! {:item ?todo}))",
            "(retract ",
        ),
    ] {
        let refused = refusal(text)?;
        assert!(
            matches!(&refused, Error::PremisedWrite(form) if form.starts_with(word)),
            "{text}: {refused:?}"
        );
        assert!(refused.to_string().contains("(effect "), "{refused}");
    }
    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let before = desk.branch.revision();
    let text = "(assert (todo:1 :todo/status false))
                (retract (?todo :todo/seen true) (?c :todo/toggle! {:item ?todo}))";
    let checked = check(&desk.analyzer, text);
    assert!(
        checked.steps().is_empty(),
        "a refused document keeps nothing"
    );
    let refused = checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone());
    assert!(
        matches!(&refused, Some(Error::PremisedWrite(form)) if form.starts_with("(retract ")),
        "{refused:?}"
    );
    assert!(desk.apply(text).await.is_err());
    assert_eq!(desk.branch.revision(), before, "nothing is written");
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert!(!desk.seen("todo:1").await?, "no rule was installed");
    assert!(
        desk.rows("(select (todo:1 :todo/status ?s))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// So is one a rule about syntax writes, in its template or by a premise
/// a form of its word is given.
#[dialog_common::test]
async fn it_refuses_a_write_with_premises_a_rule_about_syntax_gives() -> Result<()> {
    let mut analyzer = analyzer()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    for text in [
        "(deduce {:when   #{(?f :syntax-form `(app/mark))}
                  :assert #{(?f :syntax-expansion* `(retract (?todo :todo/seen true)
                                      (_ :todo/toggle! {:item ?todo})))}})
         (app/mark)",
        "(deduce {:when   #{(?f :syntax-form `(app/mark ?todo ?p))}
                  :assert #{(?f :syntax-expansion* `(retract (?todo :todo/seen true) ?p))}})
         (app/mark ?todo (?c :todo/toggle! {:item ?todo}))",
    ] {
        let checked = driven::check(&analyzer, text).await?;
        let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            matches!(refused.as_slice(), [Some(Error::PremisedWrite(form))]
                if form.starts_with("(retract ")),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// A top-level `assert` or `retract` with no premise writes once: it is
/// taken, installs no rule, and a fact it wrote and one retracted later
/// stays retracted however the commands it might have read are sent.
#[dialog_common::test]
async fn a_premise_free_top_level_write_writes_once() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let (did, _) = desk.apply("(assert (todo:1 :todo/seen true))").await?;
    assert!(
        !did.iter().any(|did| matches!(did, Did::Installed(..))),
        "{did:?}"
    );
    assert!(desk.seen("todo:1").await?);
    let (did, _) = desk.apply("(retract (todo:1 :todo/seen true))").await?;
    assert!(
        !did.iter().any(|did| matches!(did, Did::Installed(..))),
        "{did:?}"
    );
    assert!(!desk.seen("todo:1").await?);
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert!(!desk.seen("todo:1").await?, "nothing writes it again");
    Ok(())
}

/// A rule a peer stored in the form a top-level `assert` with premises
/// compiled to before it was retired, the unlabeled `induce` of
/// `OLD_FLIP`, arrived as a peer's data does, loads and answers: it fires
/// on the toggle, beside an effect installed here, which fires as before.
/// Nothing rewrites it. A revoke by the effect's name does not take it,
/// as its name was never stored, and says so; retracting it by its
/// entity and submitting the effect in its place migrates it.
async fn an_old_form_rule_loads<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let old = one_induced(OLD_FLIP)?;
    assert!(old.label().is_empty());
    let entity = old.this();
    assert_eq!(entity.to_string(), OLD_FLIP_RULE, "the rule stored before");
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    desk.install(SEEN).await?;
    let mut changes = dialog_corpus::Changes::new();
    old.assert(&mut changes);
    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, changes).await?;
    desk.branch.refresh(&desk.operator).await?;
    assert_eq!(desk.stored(&entity, "source").await?.len(), 1);

    desk.apply("(assert (todo:1 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status true)"],
        "the peer's rule fires"
    );
    assert!(desk.seen("todo:1").await?, "the effect beside it fires");

    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
        .await?;
    assert!(revoked(&did).is_empty(), "{did:?}");
    assert_eq!(desk.stored(&entity, "source").await?.len(), 1, "kept");

    let (did, _) = desk.apply(&format!("(retract {entity}) {FLIP}")).await?;
    assert!(
        did.iter()
            .any(|did| matches!(did, Did::Installed(Installation::Induction, Some(_)))),
        "{did:?}"
    );
    assert!(desk.stored(&entity, "source").await?.is_empty());
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status false)"],
        "the effect fires in its place"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_old_form_rule_a_peer_stored_loads_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    an_old_form_rule_loads(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_old_form_rule_a_peer_stored_loads_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    an_old_form_rule_loads(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_renames_an_effect_in_either_order_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    renames(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_renames_an_effect_in_either_order_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    renames(operator, branch).await
}

/// An effect changed and applied again under its name stands beside the one it
/// was changed from, and both fire (#1774): a name is a fact about each. A
/// revoke by the name takes both.
#[dialog_common::test]
async fn it_keeps_an_effect_beside_a_changed_one_of_its_name() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = desk.install(FLIP).await?;
    let changed = desk
        .install(&SEEN.replace(":app.todo/seen", ":app.todo/flip"))
        .await?;
    assert_ne!(flip, changed);
    desk.apply("(assert (todo:1 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status true)"]
    );
    assert!(desk.seen("todo:1").await?);
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
        .await?;
    let gone: std::collections::BTreeSet<_> = revoked(&did).into_iter().collect();
    assert_eq!(gone, [flip, changed].into());
    Ok(())
}

/// An `induce` given a name and no trigger is taken with a warning: a
/// revoke finds an effect by its trigger, so none finds it by the name.
#[dialog_common::test]
fn it_warns_of_a_name_on_a_rule_with_no_trigger() -> Result<()> {
    let warned = |text: &str| -> Result<Vec<String>> {
        let mut all = Vec::new();
        for check in [check, dialog_notation::compiler::check_forms] {
            let mut analyzer = analyzer()?;
            analyzer.applied(&check(&analyzer, CLAIMS));
            let checked = check(&analyzer, text);
            assert_eq!(checked.refusals().next(), None);
            let said = checked.diagnostics().iter();
            let said: Vec<String> = said
                .filter(|said| said.message.contains(dialog_notation::UNREVOCABLE))
                .map(|said| said.message.clone())
                .collect();
            all.push(said);
        }
        assert_eq!(all[0], all[1]);
        Ok(all.remove(0))
    };
    let said = warned(UNTRIGGERED)?;
    assert!(
        matches!(said.as_slice(), [one] if one.contains("@name :app.todo/x")),
        "{said:?}"
    );
    assert!(warned(FLIP_INDUCE)?.is_empty());
    assert!(warned(FLIP)?.is_empty());
    Ok(())
}

/// What is refused says what to write: a `:name` of what is no name is not
/// told to write that same value after `@name`, and a revoke that names no
/// effect says how each is taken, one without a name too.
#[dialog_common::test]
fn it_says_what_to_write_of_a_name() -> Result<()> {
    let text = FLIP.replace("@name :app.todo/flip", ":name 5");
    let refused = refusal(&text)?;
    assert!(matches!(&refused, Error::NameWithin(name) if name == "5"));
    assert!(!refused.to_string().contains("@name 5"), "{refused}");
    let refused = refusal("(retract (effect :todo/toggle!))")?.to_string();
    for way in ["@name :app.todo/flip", "@name _", "(retract rule:"] {
        assert!(refused.contains(way), "{refused}");
    }
    Ok(())
}

/// One replica revokes the last name an effect has there while another,
/// that has not heard of it, gives it a new one. Once each has the other's,
/// whichever pulled first, both hold the same: the effect stands, by its new
/// name alone.
#[dialog_common::test]
async fn two_replicas_agree_on_an_effect_renamed_and_revoked_at_once() -> Result<()> {
    for here_first in [true, false] {
        let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&operator, &profile).await;
        let here = repo.branch("here").open().perform(&operator).await?;
        let there = repo.branch("there").open().perform(&operator).await?;
        here.set_upstream(&there).perform(&operator).await?;
        there.set_upstream(&here).perform(&operator).await?;
        let pull = async |into: &Branch| -> Result<()> {
            into.pull(dialog_repository::Download::MinimalRanges)
                .perform(&operator)
                .await?;
            Ok(())
        };
        let mut ours = Desk::new(operator.clone(), here.clone())?;
        let mut theirs = Desk::new(operator.clone(), there.clone())?;
        ours.apply(CLAIMS).await?;
        let flip = ours.install(FLIP).await?;
        pull(&there).await?;
        theirs.apply(CLAIMS).await?;

        let (did, _) = ours
            .apply("(retract (effect :todo/toggle! @name :app.todo/flip))")
            .await?;
        assert_eq!(revoked(&did), vec![flip.clone()]);
        theirs
            .apply(&FLIP.replace(":app.todo/flip", ":app.todo/invert"))
            .await?;
        let order = match here_first {
            true => [&here, &there],
            false => [&there, &here],
        };
        for branch in order {
            pull(branch).await?;
        }
        for desk in [&mut ours, &mut theirs] {
            assert_eq!(desk.stored(&flip, "source").await?.len(), 1);
            assert_eq!(desk.stored(&flip, "trigger").await?.len(), 1);
            assert_eq!(
                desk.stored(&flip, "name").await?,
                vec![format!("({flip} :rule/name* :app.todo/invert)")],
                "here first: {here_first}"
            );
        }
    }
    Ok(())
}

/// Two replicas each revoke one of an effect's two names, and neither has
/// heard of the other. Each leaves the effect the name it does not revoke, so
/// once merged it has none and fires on, on both. A select lists it, and
/// `@name _` takes it.
#[dialog_common::test]
async fn an_effect_two_replicas_took_a_name_of_each_has_none_and_stands() -> Result<()> {
    let nameless = "(select (?r :rule/trigger* ?t) (unless (?r :rule/name* _)))";
    let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &profile).await;
    let here = repo.branch("here").open().perform(&operator).await?;
    let there = repo.branch("there").open().perform(&operator).await?;
    here.set_upstream(&there).perform(&operator).await?;
    there.set_upstream(&here).perform(&operator).await?;
    let mut ours = Desk::new(operator.clone(), here.clone())?;
    let mut theirs = Desk::new(operator.clone(), there.clone())?;
    ours.apply(CLAIMS).await?;
    let flip = ours.install(FLIP).await?;
    ours.apply(&FLIP.replace(":app.todo/flip", ":app.todo/invert"))
        .await?;
    there
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    theirs.apply(CLAIMS).await?;

    for (desk, name) in [(&mut ours, "flip"), (&mut theirs, "invert")] {
        let (did, _) = desk
            .apply(&format!(
                "(retract (effect :todo/toggle! @name :app.todo/{name}))"
            ))
            .await?;
        assert_eq!(kept(&did), vec![flip.clone()], "{name}");
        assert!(desk.rows(nameless).await?.is_empty(), "{name}");
    }
    for branch in [&here, &there] {
        branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await?;
    }
    for desk in [&mut ours, &mut theirs] {
        assert!(desk.stored(&flip, "name").await?.is_empty());
        assert_eq!(
            desk.rows(nameless).await?,
            vec![format!("({flip} :rule/trigger* app.todo/toggle)")]
        );
        desk.apply(r#"(assert (todo:1 :todo/status false))"#)
            .await?;
        desk.apply("(:todo/toggle! {:item todo:1})").await?;
        assert_eq!(
            desk.rows("(select (todo:1 :todo/status ?s))").await?,
            vec!["(todo:1 :todo/status true)".to_string()],
            "it fires on"
        );
        let (did, _) = desk
            .apply("(retract (effect :todo/toggle! @name _))")
            .await?;
        assert_eq!(revoked(&did), vec![flip.clone()]);
        assert!(desk.stored(&flip, "source").await?.is_empty());
    }
    Ok(())
}

/// The names of an effect are in force with it once its document landed: an
/// analyzer told of each document, with no branch to read, holds an effect of
/// two names until its last is revoked. A command nothing kept reads is warned
/// of, which says when.
#[dialog_common::test]
fn an_analyzer_told_of_two_names_holds_the_effect_until_the_last() -> Result<()> {
    let mut analyzer = analyzer()?;
    let mut land = |text: &str| -> Result<bool> {
        let checked = check(&analyzer, text);
        assert!(checked.refusals().next().is_none(), "{text}");
        analyzer.applied(&checked);
        let sent = check(&analyzer, "(:todo/toggle! {:item todo:1})");
        assert!(sent.refusals().next().is_none(), "{text}");
        Ok(sent.diagnostics().is_empty())
    };
    let revoke = |name: &str| format!("(retract (effect :todo/toggle! @name :app.todo/{name}))");
    assert!(!land(CLAIMS)?, "nothing reads it yet");
    assert!(land(FLIP)?);
    assert!(land(&FLIP.replace(":app.todo/flip", ":app.todo/invert"))?);
    assert!(land(&revoke("flip"))?, "it goes by the other name");
    assert!(land(&revoke("flip"))?, "a name it no longer has");
    assert!(!land(&revoke("invert"))?, "it went with its last");
    // One retracted by its entity takes its names with it.
    let flip = one_induced(FLIP)?.this();
    assert!(land(FLIP)?);
    assert!(!land(&format!("(retract {flip})"))?);
    assert!(land(&FLIP.replace(":app.todo/flip", ":app.todo/invert"))?);
    assert!(land(&revoke("flip"))?);
    assert!(!land(&revoke("invert"))?);
    Ok(())
}

/// A revoke written again after the effect was defined again is no repeat of
/// the first: of one document the last word stands, and the effect is gone,
/// with its name.
async fn revokes_again<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = one_induced(FLIP)?.this();
    let revoke = "(retract (effect :todo/toggle! @name :app.todo/flip))";
    for revoke in [revoke, "(retract (effect :todo/toggle! @name _))"] {
        for times in 1..4 {
            let text = format!("{FLIP} {revoke} ").repeat(times);
            desk.apply(&text).await?;
            assert!(desk.stored(&flip, "source").await?.is_empty(), "{text}");
            assert!(desk.stored(&flip, "name").await?.is_empty(), "{text}");
            desk.apply(&format!("{text} {FLIP}")).await?;
            assert_eq!(desk.stored(&flip, "source").await?.len(), 1, "{text}");
            assert_eq!(desk.stored(&flip, "name").await?.len(), 1, "{text}");
            desk.apply(revoke).await?;
        }
    }
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_revokes_an_effect_again_in_one_document_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    revokes_again(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_revokes_an_effect_again_in_one_document_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    revokes_again(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_fires_whichever_completes_the_match_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    fires_whichever_completes_the_match(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_whichever_completes_the_match_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    fires_whichever_completes_the_match(operator, branch).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_stops_what_goes_round_on_a_volatile_branch() -> Result<()> {
    for round in ROUND {
        let (operator, branch) = volatile().await?;
        stops_what_goes_round(operator, branch, round).await?;
    }
    Ok(())
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stops_what_goes_round_on_a_filesystem_branch() -> Result<()> {
    for round in ROUND {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        stops_what_goes_round(operator, branch, round).await?;
    }
    Ok(())
}
