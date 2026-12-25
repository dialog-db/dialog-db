//! `effect`, the prelude's word for an inductive rule fired by one
//! relation and called by a name (target notation C4, R58 to R61):
//!
//! ```clj
//! (effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip
//!   (?todo :todo/status ?s)
//!   (?s boolean/not ?next)
//!   (assert (?todo :todo/status ?next)))
//! ```
//!
//! It expands to the core `induce` with `:on`, the head's relation, and
//! `:name`. The check resolves `:on` through the claims to the attribute
//! the head reads, and the rule is labeled with both
//! (`InductiveRule::labeled`), stored beside its body as
//! `dialog.rule/trigger` and `dialog.rule/name`. `(retract (effect
//! :todo/toggle! :name :app.todo/flip))` revokes the effects stored on
//! the trigger whose body holds the name; `:name _` every effect on it.
//! A `dialog.rule/name` a peer left beside a rule its body does not hold
//! takes no part in which rule a revoke takes, and the revoke reports it,
//! `Did::Strayed`.
//!
//! The scenarios that store run on the volatile and the filesystem
//! providers.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Entity, Statement as _, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::apply::{Installation, Stray};
use dialog_notation::{Analyzer, ApplyError, Did, Error, Step, apply, check};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_repository::Branch;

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
const CLAIMS: &str = r#"(claim (:todo/title text) :app.todo/title)
(claim (:todo/status boolean) :app.todo/status)
(claim (:todo/seen boolean) :app.todo/seen)
(claim (:todo/toggle {:item entity}) :app.todo/toggle)
(claim (:todo/rename {:item entity :title text}) :app.todo/rename)
(claim (:rule/name* any) :dialog.rule/name)
(claim (:rule/trigger* any) :dialog.rule/trigger)
(claim (:rule/source* any) :dialog.rule/source)"#;

/// Flips a to-do's status when it is toggled.
const FLIP: &str = r#"(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (assert (?todo :todo/status ?next)))"#;

/// `FLIP`, written as the core `induce` it expands to.
const FLIP_INDUCE: &str = r#"(induce {:when   #{(?c :todo/toggle! {:item ?todo})
                   (?todo :todo/status ?s)
                   (?s boolean/not ?next)}
         :assert #{(?todo :todo/status ?next)}
         :on     :todo/toggle!
         :name   :app.todo/flip})"#;

/// Marks a to-do seen when it is toggled: another effect on the trigger.
const SEEN: &str = r#"(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/seen
  (?todo :todo/status ?s)
  (assert (?todo :todo/seen true)))"#;

/// Renames a to-do: an effect on another trigger, called by `FLIP`'s name.
const RENAME: &str = r#"(effect (?c :todo/rename! {:item ?todo :title ?title}) :name :app.todo/flip
  (?todo :todo/status ?s)
  (retract (?todo :todo/title _))
  (assert (?todo :todo/title ?title)))"#;

/// An `induce` called by a name and written with no trigger: its name is
/// stored nowhere.
const UNLABELED: &str = "(induce {:when   #{(?c :todo/toggle! {:item ?todo})}
                                  :assert #{(?todo :todo/seen true)}
                                  :name   :app.todo/x})";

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

/// The label `name` and `trigger` say.
fn label(name: &str, trigger: &str) -> Label {
    Label {
        name: Some(name.into()),
        trigger: Some(trigger.into()),
    }
}

/// An effect expands to the core `induce` it stands for: the two compile
/// to one rule, labeled with the name and the trigger resolved to the
/// attribute its claim keeps, and fire alike.
#[dialog_common::test]
async fn an_effect_fires_as_the_induce_it_expands_to() -> Result<()> {
    let effect = one_induced(FLIP)?;
    let core = one_induced(FLIP_INDUCE)?;
    assert_eq!(effect.this(), core.this());
    assert_eq!(effect.label(), &label("app.todo/flip", "app.todo/toggle"));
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

/// An effect whose head reads an entry of a collection is refused as one,
/// whether its key is written or a variable, and not as one whose trigger
/// no premise reads. What the refusal says to write instead is taken, and
/// fires on the entries it reads and on no other.
#[dialog_common::test]
async fn an_effect_on_an_entry_is_refused_and_what_it_says_to_write_fires() -> Result<()> {
    const TAGS: &str = "(claim (:todo/tags* {text any}) :app.todo.tags)
(claim (:todo/home* any) :app.todo/home)";
    let mut analyzer = analyzer()?;
    let claims = check(&analyzer, TAGS);
    assert!(claims.refusals().next().is_none());
    analyzer.applied(&claims);
    for (key, fired) in [("\"home\"", vec!["1"]), ("?k", vec!["1", "2"])] {
        let head = format!("(?x :todo/tags* {{{key} ?v}})");
        let effect = format!("(effect {head} :name :app.todo/home (assert (?x :todo/home* ?v)))");
        let checked = check(&analyzer, &effect);
        let refused = checked.refusals().next().and_then(|it| it.refusal.clone());
        assert!(
            matches!(&refused, Some(Error::EntryTrigger(on)) if on == ":todo/tags*"),
            "{effect}: {refused:?}"
        );

        // The entry named in full is one the premise reads as well.
        let full = format!(
            "(induce {{:when #{{{head}}} :on :app.todo.tags/home :name :app.todo/home :assert \
             #{{(?x :todo/home* ?v)}}}})"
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
        "(claim (:todo/tags* {text any}) :app.todo.tags)
(claim (:todo/home* any) :app.todo/home)",
    );
    assert!(claims.refusals().next().is_none());
    analyzer.applied(&claims);
    for on in [":app.todo.tags/away", ":app.todo.notes/home"] {
        let induce = format!(
            "(induce {{:when #{{(?x :todo/tags* {{\"home\" ?v}})}} :on {on} :name \
             :app.todo/home :assert #{{(?x :todo/home* ?v)}}}})"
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
        r#"(effect (:todo/toggle! {:item ?todo}) :name :app.todo/flip
             (?todo :todo/status ?s)
             (?s boolean/not ?next)
             (assert (?todo :todo/status ?next)))"#,
    )?;
    assert_eq!(rule.label(), &label("app.todo/flip", "app.todo/toggle"));
    Ok(())
}

/// An `induce` written with neither `:on` nor `:name` compiles to the rule
/// it compiled to before an effect could be written: labeled with
/// nothing, so its identity and body are what they were. A `:name` alone
/// is a fact about the rule, as it was, and stored nowhere; an effect is
/// another rule.
#[dialog_common::test]
fn an_unlabeled_induce_keeps_its_identity() -> Result<()> {
    let body = r#"#{(?c :todo/toggle! {:item ?todo})
                   (?todo :todo/status ?s)
                   (?s boolean/not ?next)}"#;
    let plain = one_induced(&format!(
        "(induce {{:when {body} :assert #{{(?todo :todo/status ?next)}}}})"
    ))?;
    let named = one_induced(&format!(
        "(induce {{:when {body} :assert #{{(?todo :todo/status ?next)}} :name :app.todo/flip}})"
    ))?;
    assert!(plain.label().is_empty());
    assert_eq!(named.this(), plain.this());
    assert_eq!(named.encode(), plain.encode());
    let unlabeled = plain.clone().labeled(Label::default())?;
    assert_eq!(unlabeled.this(), plain.this());
    assert_eq!(unlabeled.encode(), plain.encode());
    assert_ne!(one_induced(FLIP)?.this(), plain.this());
    Ok(())
}

/// Every malformed effect is refused at the check, each with its own
/// variant: a trigger no premise reads, `Error::Untriggered`; a trigger or
/// a name that is no relation's, `Error::Unnamed`; `:on` on a `deduce`,
/// `Error::Untriggerable`; and an `effect` with no head, no `:name` or no
/// write, the prelude's refusal, `Error::Refused`, saying which.
#[dialog_common::test]
fn a_malformed_effect_is_refused_at_the_check() -> Result<()> {
    let unread = refusal(
        "(induce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen true)}
                  :on :todo/toggle! :name :app.todo/flip})",
    )?;
    assert!(
        matches!(&unread, Error::Untriggered(on) if on == ":todo/toggle!"),
        "{unread:?}"
    );
    let unread = refusal(
        "(induce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen true)}
                  :on :app.todo/toggle :name :app.todo/flip})",
    )?;
    assert!(matches!(&unread, Error::Untriggered(_)), "{unread:?}");
    for (on, name, key) in [
        (":flip", ":app.todo/flip", "on"),
        (r#""todo/toggle""#, ":app.todo/flip", "on"),
        (":todo/toggle!", ":flip", "name"),
        (":todo/toggle!", r#""app.todo/flip""#, "name"),
    ] {
        let unnamed = refusal(&format!(
            "(induce {{:when #{{(?c :todo/toggle! {{:item ?todo}})}}
                       :assert #{{(?todo :todo/seen true)}} :on {on} :name {name}}})"
        ))?;
        assert!(
            matches!(&unnamed, Error::Unnamed(said, _) if said == key),
            "{on} {name}: {unnamed:?}"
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
        ("(effect)", "has no head"),
        (
            "(effect :name :app.todo/flip (assert (todo:1 :todo/seen true)))",
            "has no head",
        ),
        (
            "(effect (?c :todo/toggle! {:item ?todo}) (?todo :todo/status ?s)
               (assert (?todo :todo/seen true)))",
            "with no name",
        ),
        (
            r#"(effect (?c :todo/toggle! {:item ?todo}) :name "flip"
                 (assert (?todo :todo/seen true)))"#,
            "is no keyword",
        ),
        (
            "(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip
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
    let named = refusal(
        "(effect (?c :todo/toggle! {:item ?todo}) :name :flip
           (assert (?todo :todo/seen true)))",
    )?;
    assert!(
        matches!(&named, Error::Unnamed(key, _) if key == "name"),
        "{named:?}"
    );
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
        "(deduce {:when #{(?todo :todo/status ?s)} :assert #{(?todo :todo/seen ?s)}
                  :name :app.todo/seen})",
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
/// no relation's, `Error::Unnamed`. A refused document writes nothing.
#[dialog_common::test]
async fn a_malformed_revoke_is_refused_at_the_check() -> Result<()> {
    let refused = refusal("(retract (effect :todo/toggle!))")?;
    assert!(
        matches!(&refused, Error::Refused(why) if why.contains("revokes no effect")),
        "{refused:?}"
    );
    let refused = refusal("(retract (effect :todo/toggle! :title :app.todo/flip))")?;
    assert!(matches!(&refused, Error::Refused(_)), "{refused:?}");
    let refused = refusal("(retract (effect :todo/nothing! :name :app.todo/flip))")?;
    assert!(matches!(&refused, Error::Undeclared(_)), "{refused:?}");
    let refused = refusal("(retract (effect :todo/toggle! :name :flip))")?;
    assert!(
        matches!(&refused, Error::Unnamed(key, _) if key == "name"),
        "{refused:?}"
    );

    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FLIP).await?;
    let before = notebook.branch.revision();
    let refused = notebook
        .submit("(assert (todo:1 :todo/status false)) (retract (effect :todo/toggle! :name :flip))")
        .await;
    let error = refused.expect_err("the document is refused");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Unnamed(key, _)) if key == "name"),
        "{error:?}"
    );
    assert_eq!(notebook.branch.revision(), before, "nothing is written");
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
/// rename under the first's name. Stored, each holds its name and the
/// attribute it fires on beside its body. A revoke by the trigger and a
/// name takes the one effect on the trigger under the name and leaves the
/// other two, which fire on; revoking it again takes nothing and is no
/// error; `:name _` takes every effect left on the trigger; and an effect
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
        .apply("(retract (effect :todo/toggle! :name :app.todo/flip))")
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
        .apply("(retract (effect :todo/toggle! :name :app.todo/flip))")
        .await?;
    assert!(revoked(&did).is_empty(), "{did:?}");

    // Every effect left on the toggle, whatever its name.
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! :name _))")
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
            "{FLIP}\n(retract (effect :todo/toggle! :name :app.todo/flip))"
        ))
        .await?;
    assert_eq!(revoked(&did), vec![flip.clone()]);
    assert!(desk.stored(&flip, "source").await?.is_empty());
    Ok(())
}

/// A `dialog.rule/name` a peer left beside an effect, which its body does
/// not hold, arrives as a peer's data does. A revoke by that name does not
/// take the effect, which fires on, and reports the stray name,
/// `Did::Strayed`; a revoke by the name its body holds takes it, and every
/// fact stored under it, the stray name included.
async fn a_stray_name_takes_no_rule<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    branch: Branch,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let flip = desk.install(FLIP).await?;

    let mut changes = dialog_corpus::Changes::new();
    changes.record(
        "dialog.rule/name".parse()?,
        flip.clone(),
        symbol("app.todo/seen"),
        dialog_corpus::Cardinality::Many,
    );
    dialog_repository::helpers::arrive(&desk.branch, &desk.operator, changes).await?;
    desk.branch.refresh(&desk.operator).await?;
    assert_eq!(desk.stored(&flip, "name").await?.len(), 2);

    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! :name :app.todo/seen))")
        .await?;
    assert!(revoked(&did).is_empty(), "{did:?}");
    assert_eq!(
        strayed(&did),
        vec![(flip.clone(), Stray::Name(symbol("app.todo/seen")))]
    );
    desk.apply("(assert (todo:1 :todo/status false))").await?;
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert_eq!(
        desk.rows("(select (todo:1 :todo/status ?s))").await?,
        vec!["(todo:1 :todo/status true)"],
        "the effect fires on"
    );

    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! :name :app.todo/flip))")
        .await?;
    assert_eq!(revoked(&did), vec![flip.clone()]);
    assert_eq!(
        strayed(&did),
        vec![(flip.clone(), Stray::Name(symbol("app.todo/seen")))]
    );
    assert!(desk.stored(&flip, "name").await?.is_empty());
    assert!(desk.stored(&flip, "source").await?.is_empty());
    Ok(())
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
            .apply(&format!("(retract (effect {trigger} :name _))"))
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
async fn a_peers_stray_name_takes_no_rule_on_a_volatile_branch() -> Result<()> {
    let (operator, branch) = volatile().await?;
    a_stray_name_takes_no_rule(operator, branch).await
}

/// On the filesystem provider. Native only, as
/// `it_revokes_effects_by_trigger_and_name_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_peers_stray_name_takes_no_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    a_stray_name_takes_no_rule(operator, branch).await
}

/// Claims of one short name kept under two attributes, `:todo/x` told
/// apart by its record.
const TWO_X: &str = r#"(claim (:todo/x {:a text}) :app.x/a)
(claim (:todo/x {:b text}) :app.x/b)"#;

/// A trigger of a short name that names two attributes is refused at the
/// check, `Error::Ambiguous`, naming both: an `induce`'s `:on` its
/// premises read as two claims, and a revoke's trigger, which is resolved
/// by its name alone.
#[dialog_common::test]
fn an_ambiguous_trigger_is_refused_at_the_check() -> Result<()> {
    for text in [
        "(induce {:when #{(?t :todo/x {:a ?v}) (?t :todo/x {:b ?w})}
                  :assert #{(?t :todo/seen true)} :on :todo/x})",
        "(retract (effect :todo/x :name _))",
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
        refusal(&format!("{TWO_X}\n(retract (effect :app.x/a :name _))")).is_err(),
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
            "(effect (?c :todo/toggle! {{:item ?todo}}) :name :app.todo/flip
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
            "(effect (?c :todo/toggle! {{:item ?todo}}) :name :app.todo/flip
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
            "(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip
               (?todo :todo/status ?s)
               (unless (?todo :todo/seen true))
               (?s boolean/not ?next)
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

/// An `induce` written with `:name` and no `:on` is taken, with a warning that names it and says how to
/// make it revocable; a revoke by its name takes nothing, and says so, a
/// `Did::Revoked` of no rule, and the rule fires on.
#[dialog_common::test]
async fn a_name_without_a_trigger_is_warned_and_its_revoke_reports_nothing_taken() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let mut desk = Desk::new(operator, branch)?;
    desk.apply(CLAIMS).await?;
    let checked = check(&desk.analyzer, UNLABELED);
    assert!(checked.refusals().next().is_none());
    let warnings: Vec<&str> = checked
        .diagnostics()
        .iter()
        .filter(|diagnostic| diagnostic.refusal.is_none())
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    assert!(
        warnings.iter().any(|message| message
            .contains("the rule `:name :app.todo/x` is written with no `:on`")
            && message.contains("its name is not stored")
            && message.contains("add `:on <trigger>`")
            && message.contains("or write it as an `effect`")),
        "{warnings:?}"
    );
    desk.install(UNLABELED).await?;
    let (did, _) = desk
        .apply("(retract (effect :todo/toggle! :name :app.todo/x))")
        .await?;
    assert!(
        did.iter()
            .any(|did| matches!(did, Did::Revoked { trigger, name, rules }
            if trigger == "app.todo/toggle"
                && name.as_deref() == Some("app.todo/x")
                && rules.is_empty())),
        "{did:?}"
    );
    desk.apply("(:todo/toggle! {:item todo:1})").await?;
    assert!(desk.seen("todo:1").await?, "the rule fires on");
    Ok(())
}

/// A rule a revoke of the same document took is retracted by its entity
/// too, in either order: the one applied second takes nothing and says
/// so, `Did::NoRule` or a `Did::Revoked` of no rule, and the rest is
/// written.
#[dialog_common::test]
async fn a_rule_retracted_twice_in_a_document_is_taken_once() -> Result<()> {
    let revoke = "(retract (effect :todo/toggle! :name :app.todo/flip))";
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
/// does not decode, a rule whose body fires on another trigger, and a
/// name that is no symbol. Each is reported, `Did::Strayed`, and none is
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
        ("dialog.rule/name", &flip, Value::String("flip".into())),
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
        .apply("(retract (effect :todo/toggle! :name :app.todo/flip))")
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
        (flip.clone(), Stray::Name(Value::String("flip".into()))),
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
                   (?s boolean/not ?next)}
         :assert #{(?todo :todo/status ?next)}})"#;

/// The entity `OLD_FLIP` is stored under, which the top-level `assert`
/// with premises it was written as compiled to before it was retired
/// (`an_unlabeled_induce_keeps_its_identity` pinned the two as one rule
/// until then). Its premise named no layer, stored blank, which a rule
/// premise writes `:in _` since a premise naming no layer reads
/// `:in :memory` (decision A', 2026-12-20).
const OLD_FLIP_RULE: &str = "rule:5Yc3H89oncAAuyNzMrxVmzCQMXuAYjHiBQf4LzukAYoC";

/// A top-level write with premises is retired (R58): each spelling of it,
/// `assert`, `retract`, `assert*` and `retract*`, with or without `:name`
/// and `:on`, and one a document's own rule about syntax writes, is
/// refused at the check, `Error::PremisedWrite`, saying to write an
/// `effect`; a document holding one is refused whole and writes nothing.
#[dialog_common::test]
async fn a_premised_top_level_write_is_refused_at_the_check() -> Result<()> {
    for (text, word) in [
        (
            "(assert (?todo :todo/seen true) (?c :todo/toggle! {:item ?todo}))",
            "(assert ",
        ),
        (
            "(retract (?todo :todo/seen true) (?c :todo/toggle! {:item ?todo}))",
            "(retract ",
        ),
        (
            "(assert* [(?todo :todo/seen true)] (?c :todo/toggle! {:item ?todo}))",
            "(assert* ",
        ),
        (
            "(retract* [(?todo :todo/seen true)] (?c :todo/toggle! {:item ?todo}))",
            "(retract* ",
        ),
        (
            "(assert (?todo :todo/seen true) :name :app.todo/x
               (?c :todo/toggle! {:item ?todo}))",
            "(assert ",
        ),
        (
            "(assert (?todo :todo/seen true) :on :todo/toggle! :name :app.todo/x
               (?c :todo/toggle! {:item ?todo}))",
            "(assert ",
        ),
        (
            "(deduce {:when   #{(expand (app/mark))}
                      :assert #{(syntax (assert (?todo :todo/seen true)
                                          (?c :todo/toggle! {:item ?todo})))}
                      :name   :app/mark})
             (app/mark)",
            "(assert ",
        ),
        (
            "(assert (?todo :todo/seen true) layer: x (?c :todo/toggle! {:item ?todo}))",
            "(assert ",
        ),
        (
            "(deduce {:when   #{(expand (app/mark ?p))}
                      :assert #{(syntax (assert (?todo :todo/seen true) ?p))}
                      :name   :app/mark})
             (app/mark (?c :todo/toggle! {:item ?todo}))",
            "(assert ",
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
                (assert (?todo :todo/seen true) (?c :todo/toggle! {:item ?todo}))";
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
        matches!(&refused, Some(Error::PremisedWrite(form)) if form.starts_with("(assert ")),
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
        .apply("(retract (effect :todo/toggle! :name :app.todo/flip))")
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
