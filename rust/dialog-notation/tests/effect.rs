//! `effect`, the prelude's word for an inductive rule fired by one
//! relation and called by a name (target notation C4, R58 to R61):
//!
//! ```clj
//! (effect (?c :todo/toggle! {:item ?todo}) @name :app.todo/flip
//!   (?todo :todo/status ?s)
//!   (?s boolean-not ?next)
//!   (assert (?todo :todo/status ?next)))
//! ```
//!
//! It expands to the core `induce` with `:on`, the head's relation. The
//! check resolves `:on` through the claims to the attribute the head
//! reads, and the rule is labeled with it (`InductiveRule::labeled`),
//! stored beside its body as `dialog.rule/trigger`. Its name is no part
//! of the rule: it is a `dialog.meta/name` fact beside it, one of as many
//! as were said. It is taken out of force by its entity
//! (`tests/uninstall.rs`).
//!
//! The scenarios that store run on the volatile and the filesystem
//! providers.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_notation::apply::Installation;
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, ApplyError, Did, Error, Step, apply};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_repository::Branch;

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
/// an `effect` with no head or no write, the prelude's refusal,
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
        ("(effect)", "has no head"),
        (
            "(effect @name :app.todo/flip (assert (todo:1 :todo/seen true)))",
            "has no head",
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

/// Claims of one short name kept under two attributes, `:todo/x` told
/// apart by its record.
const TWO_X: &str = r#"(claim :todo/x :the app.x/a :as {:a text})
(claim :todo/x :the app.x/b :as {:b text})"#;

/// A trigger of a short name that names two attributes is refused at the
/// check, `Error::Ambiguous`, naming both: an `induce`'s `:on` its
/// premises read as two claims.
#[dialog_common::test]
fn an_ambiguous_trigger_is_refused_at_the_check() -> Result<()> {
    let text = "(induce {:when #{(?t :todo/x {:a ?v}) (?t :todo/x {:b ?w})}
                  :assert #{(?t :todo/seen true)} :on :todo/x})";
    let refused = refusal(&format!("{TWO_X}\n{text}"))?;
    assert!(
        matches!(&refused, Error::Ambiguous(on, attributes)
            if on == ":todo/x" && *attributes == [":app.x/a", ":app.x/b"]),
        "{refused:?}"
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
/// Nothing rewrites it. Uninstalling it and submitting the effect in its
/// place migrates it.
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

    let (did, _) = desk.apply(&format!("(uninstall {entity}) {FLIP}")).await?;
    assert!(
        did.iter()
            .any(|did| matches!(did, Did::Installed(Installation::Induction, Some(_)))),
        "{did:?}"
    );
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
/// the module says of what runs in a browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_old_form_rule_a_peer_stored_loads_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    an_old_form_rule_loads(operator, branch).await
}

/// An effect changed and applied again under its name stands beside the one it
/// was changed from, and both fire (#1774): a name is a fact about each.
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
    Ok(())
}

/// What is refused says what to write: a `:name` of what is no name is not
/// told to write that same value after `@name`.
#[dialog_common::test]
fn it_says_what_to_write_of_a_name() -> Result<()> {
    let text = FLIP.replace("@name :app.todo/flip", ":name 5");
    let refused = refusal(&text)?;
    assert!(matches!(&refused, Error::NameWithin(name) if name == "5"));
    assert!(!refused.to_string().contains("@name 5"), "{refused}");
    Ok(())
}
