//! `(uninstall rule:…)` takes a stored definition out of force by its
//! entity: the facts it is indexed by go, and its body and what was said of it
//! stay. A claim is one fact, and goes whole.
//!
//! The scenarios that store run on the volatile and the filesystem
//! providers.

use anyhow::{Result, anyhow};
use base58::ToBase58 as _;
use dialog_corpus::{Cardinality, Changes, Composite, Relation, Selector, Update as _, Value};
use dialog_notation::apply::{Applied, Writer};
use dialog_notation::{Analyzer, ApplyError, Did, Error, apply, check_on as check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use futures_util::TryStreamExt as _;
use std::collections::BTreeMap;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :x/toggle :the demo.x/toggle :as {:item entity})
(concept :x/title :the demo.x/title :as text)
(concept :x/log :the demo.x/log :as text)
(concept :x/loud :the demo.x/loud :as text)
(concept :x/quiet :the demo.x/quiet :as text)";

const RULE: &str = "(rule (deduce (?i :x/loud ?t)) @name :app.x/louder (?i :x/title ?t))";

const EFFECT: &str =
    "(rule (_ :x/toggle! {:item ?i}) @name :app.x/logs (assert (?i :x/log \"on\")))";

const MACRO: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/greet ?who))}
  :assert #{(?f :syntax-expansion* `(assert (?who :x/log \"hello\")))}})";

/// A branch, and what a document is applied to it with. Each document is read
/// by an analyzer of its own, as another program reads it.
struct Desk<'e, E> {
    branch: &'e Branch,
    env: &'e E,
}

impl<E: Writer> Desk<'_, E> {
    async fn apply(&self, text: &str) -> Result<Applied> {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            return Err(anyhow!("{text}: {refused:?}"));
        }
        Ok(apply(&mut analyzer, self.branch, &checked, self.env).await?)
    }

    /// The entities of the definitions `text` installs.
    async fn install(&self, text: &str) -> Result<Vec<String>> {
        let applied = self.apply(text).await?;
        let did = applied.report.forms.iter().flat_map(|form| &form.did);
        let installed = did.filter_map(|did| match did {
            Did::Installed(_, Some(entity)) => Some(entity.to_string()),
            Did::Claimed(claim) => Some(claim.this.to_string()),
            _ => None,
        });
        Ok(installed.collect())
    }

    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let mut rows = Vec::new();
        for form in self.apply(select).await?.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// The facts stored of `entity`, each its name and its value.
    async fn facts(&self, entity: &str) -> Result<Vec<(String, Value)>> {
        let selector = Selector::new().of(entity.parse()?);
        let rows = self.branch.claims().select(selector).perform(self.env);
        let rows: Vec<_> = rows.await?.try_collect().await?;
        let mut facts = Vec::new();
        for row in rows {
            let fact = row.to_owned()?;
            facts.push((fact.the.to_string(), fact.is));
        }
        Ok(facts)
    }

    /// The names of the facts stored of `entity`, each once.
    async fn stored(&self, entity: &str) -> Result<Vec<String>> {
        let facts = self.facts(entity).await?;
        let mut names: Vec<_> = facts.into_iter().map(|(name, _)| name).collect();
        names.sort();
        names.dedup();
        Ok(names)
    }

    /// The one body stored under `entity`.
    async fn body(&self, entity: &str) -> Result<Value> {
        let mut facts = self.facts(entity).await?;
        facts.retain(|(name, _)| name == "dialog.rule/source");
        match facts.as_slice() {
            [(_, body)] => Ok(body.clone()),
            other => Err(anyhow!("one body of {entity}: {other:?}")),
        }
    }

    async fn in_force(&self, entity: &str) -> Result<bool> {
        let stored = self.stored(entity).await?;
        let finding = ["derives", "on", "operator"].map(|name| format!("dialog.rule/{name}"));
        Ok(stored.iter().any(|name| finding.contains(name)))
    }
}

/// The definition a refusal says is not in force, where that is why.
fn not_installed(refused: anyhow::Error) -> Result<String> {
    match refused.downcast::<ApplyError>()? {
        ApplyError::Refused(refused) => match refused.refusal {
            Some(Error::NotInstalled(entity)) => Ok(entity),
            other => Err(anyhow!("{other:?}")),
        },
        other => Err(anyhow!("{other:?}")),
    }
}

/// Runs `$scenario` on both providers. In a browser a peer is kept in
/// IndexedDB and OPFS, and the volatile one is run there alone.
macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, peer) = test_session_with_peer().await;
            let repo = test_repo(&operator, &peer).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            $scenario(Desk {
                branch: &branch,
                env: &operator,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, branch) = filesystem::branch(root.path()).await?;
            $scenario(Desk {
                branch: &branch,
                env: &operator,
            })
            .await
        }
    };
}

/// A rule, an effect and a rule about syntax each stop, keep their body, and
/// are back once they are written again.
async fn stops_each_kind<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    let mut rules = Vec::new();
    for (text, name) in [(RULE, true), (EFFECT, true), (MACRO, false)] {
        let [rule] = &desk.install(text).await?[..] else {
            return Err(anyhow!("{text} is one definition"));
        };
        let before = desk.stored(rule).await?;
        assert!(desk.in_force(rule).await?, "{before:?}");
        assert_eq!(before.contains(&"dialog.meta/name".to_string()), name);
        rules.push((text, rule.clone(), before));
    }
    let loud = "(select (?i :x/loud ?t))";
    let logged = "(select (?i :x/log ?t))";
    assert_eq!(desk.rows(loud).await?.len(), 1);

    for (_, rule, before) in &rules {
        let applied = desk.apply(&format!("(uninstall {rule})")).await?;
        let mut did = applied.report.forms.iter().flat_map(|form| &form.did);
        assert!(did.any(|did| matches!(did, Did::Uninstalled(of) if of.to_string() == *rule)));
        let mut left = before.clone();
        left.retain(|name| !name.starts_with("dialog.rule/") || name == "dialog.rule/source");
        assert!(left.contains(&"dialog.rule/source".to_string()));
        assert_eq!(desk.stored(rule).await?, left);
    }
    assert!(desk.rows(loud).await?.is_empty());
    desk.apply("(:x/toggle! {:item item:1})").await?;
    assert!(desk.rows(logged).await?.is_empty());
    assert!(desk.apply("(app/greet item:2)").await.is_err());

    for (text, rule, before) in &rules {
        assert_eq!(desk.install(text).await?, std::slice::from_ref(rule));
        assert_eq!(desk.stored(rule).await?, *before);
    }
    assert_eq!(desk.rows(loud).await?.len(), 1);
    desk.apply("(:x/toggle! {:item item:1})").await?;
    desk.apply("(app/greet item:2)").await?;
    assert_eq!(
        desk.rows(logged).await?,
        ["(item:1 :x/log \"on\")", "(item:2 :x/log \"hello\")"]
    );
    Ok(())
}
on_both!(
    stops_each_kind,
    it_stops_a_definition_of_each_kind_on_a_volatile_branch,
    it_stops_a_definition_of_each_kind_on_a_filesystem_branch
);

/// A claim goes whole: nothing says what it was, and its name is free.
async fn takes_a_claim<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let claims = desk.install(CLAIMS).await?;
    let title = &claims[1];
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    desk.apply(&format!("(uninstall {title})")).await?;
    assert!(desk.stored(title).await?.is_empty());
    assert!(desk.apply("(select (?i :x/title ?t))").await.is_err());
    let again = desk.apply(&format!("(uninstall {title})")).await;
    assert_eq!(not_installed(again.expect_err("it is gone"))?, *title);
    desk.apply("(concept :x/title :the demo.x/title :as text)")
        .await?;
    assert_eq!(desk.rows("(select (?i :x/title ?t))").await?.len(), 1);
    Ok(())
}
on_both!(
    takes_a_claim,
    it_takes_a_claim_whole_on_a_volatile_branch,
    it_takes_a_claim_whole_on_a_filesystem_branch
);

/// One that is not in force refuses its document, whole: one never stored,
/// and one uninstalled before. The same form written twice is one.
async fn refuses_what_is_not_in_force<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    let rule = desk.install(RULE).await?.remove(0);
    let effect = desk.install(EFFECT).await?.remove(0);
    desk.apply(&format!("(uninstall {rule})")).await?;
    let head = desk.branch.revision();
    for (gone, text) in [
        ("rule:absent", "(uninstall rule:absent)".to_string()),
        (&rule, format!("(uninstall {rule})")),
    ] {
        let text = format!("(assert (item:1 :x/title \"milk\")) {text}");
        let refused = desk.apply(&text).await.expect_err("nothing to take");
        assert_eq!(not_installed(refused)?, gone, "{text}");
        assert_eq!(desk.branch.revision(), head, "nothing is written: {text}");
    }
    let gone = format!("(uninstall {effect})");
    desk.apply(&format!("{gone} {gone}")).await?;
    assert!(!desk.in_force(&effect).await?);
    Ok(())
}
on_both!(
    refuses_what_is_not_in_force,
    it_refuses_an_uninstall_of_what_is_not_in_force_on_a_volatile_branch,
    it_refuses_an_uninstall_of_what_is_not_in_force_on_a_filesystem_branch
);

/// `retract` takes facts: one of a definition is refused at the check, and
/// says `uninstall`; so is an `uninstall` of anything but an entity.
#[dialog_common::test]
async fn it_refuses_a_retract_of_a_definition() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch: &branch,
        env: &operator,
    };
    desk.apply(CLAIMS).await?;
    let effect = desk.install(EFFECT).await?.remove(0);
    let head = branch.revision();
    let analyzer = Analyzer::new()?;
    for definition in [
        effect.as_str(),
        "(rule :x/toggle! @name :app.x/logs)",
        EFFECT,
    ] {
        let text = format!("(retract {definition})");
        let checked = check(&analyzer, &branch, &text, &operator).await?;
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(&refused[..], [one] if matches!(&one.refusal, Some(Error::Uninstalls(_)))),
            "{text}: {refused:?}"
        );
        assert!(refused[0].message.contains("(uninstall rule:"));
    }
    for text in [
        "(uninstall (rule :x/toggle! @name :app.x/logs))",
        "(uninstall)",
        "(uninstall ?rule)",
    ] {
        let checked = check(&analyzer, &branch, text, &operator).await?;
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(&refused[..], [one] if matches!(&one.refusal, Some(Error::Refused(_)))),
            "{text}: {refused:?}"
        );
    }
    assert_eq!(branch.revision(), head);
    assert!(desk.in_force(&effect).await?);
    Ok(())
}

/// A library a space holds is moved to its next version in one document:
/// what the first installed is uninstalled, then what the next holds is
/// written. What both hold stays in force, and so does what a
/// person added. One a person has taken out already is left out of the
/// document, or it is refused, whole.
async fn upgrades_a_library<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let dropped = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t))";
    let changed = EFFECT.replace("\"on\"", "\"off\"");
    let added = "(rule (deduce (?i :x/quiet \"new\")) (?i :x/title ?t))";
    let first = [RULE, EFFECT, MACRO, dropped].join("\n");
    let next = [RULE, &changed, MACRO, added].join("\n");
    desk.apply(CLAIMS).await?;
    let old = desk.install(&first).await?;
    assert_eq!(old.len(), 4);
    let own = "(rule (deduce (?i :x/loud \"mine\")) (?i :x/title ?t))";
    let mine = desk.install(own).await?.remove(0);
    let out: String = old.iter().map(|it| format!("(uninstall {it})\n")).collect();

    let new = desk.install(&format!("{out}{next}")).await?;
    for (at, rule) in old.iter().enumerate() {
        assert_eq!(desk.in_force(rule).await?, at == 0 || at == 2, "{at}");
    }
    assert_eq!(new.len(), 4, "{new:?}");
    for rule in new.iter().chain([&mine]) {
        assert!(desk.in_force(rule).await?);
    }

    let back: String = new.iter().map(|it| format!("(uninstall {it})\n")).collect();
    desk.apply(&format!("{back}{first}")).await?;
    for rule in &old {
        assert!(desk.in_force(rule).await?);
    }
    assert!(!desk.in_force(&new[1]).await?);

    desk.apply(&format!("(uninstall {})", old[3])).await?;
    let head = desk.branch.revision();
    let refused = desk.apply(&format!("{out}{next}")).await;
    assert_eq!(not_installed(refused.expect_err("one is gone"))?, old[3]);
    assert_eq!(desk.branch.revision(), head);
    Ok(())
}
on_both!(
    upgrades_a_library,
    it_upgrades_a_library_in_one_document_on_a_volatile_branch,
    it_upgrades_a_library_in_one_document_on_a_filesystem_branch
);

/// What is out of force is reported neither as invalid nor as in error, and
/// takes no part in a cycle: a rule that would close one with it is accepted.
#[dialog_common::test]
async fn it_counts_no_definition_out_of_force() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch: &branch,
        env: &operator,
    };
    desk.apply(CLAIMS).await?;
    let one = "(rule (deduce (?i :x/loud ?t)) (?i :x/title ?t) (unless (?i :x/quiet ?t)))";
    let other = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t) (unless (?i :x/loud ?t)))";
    let first = desk.install(one).await?.remove(0);
    let closes = desk.install(MACRO).await?.remove(0);
    for rule in [&first, &closes] {
        desk.apply(&format!("(uninstall {rule})")).await?;
    }
    let second = desk.install(other).await?.remove(0);
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    assert_eq!(desk.rows("(select (?i :x/quiet ?t))").await?.len(), 1);
    for report in ["quarantined", "invalid", "error"] {
        let select = format!(
            "(concept :rule/{report} :the dialog.rule/{report} :as any) \
             (select (?r :rule/{report}* ?why))"
        );
        assert_eq!(desk.rows(&select).await?, [""; 0], "{report}");
    }
    assert!(desk.in_force(&second).await?);
    Ok(())
}

/// An effect does not run in the document that uninstalls it, on either side of
/// the command, and neither does one that reads a rule the document uninstalls.
async fn runs_nothing_it_uninstalls<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    let logged = "(select (?i :x/log ?t))";
    for first in [true, false] {
        let effect = desk.install(EFFECT).await?.remove(0);
        let gone = format!("(uninstall {effect})");
        let send = "(:x/toggle! {:item item:1})";
        desk.apply(&match first {
            true => format!("{gone} {send}"),
            false => format!("{send} {gone}"),
        })
        .await?;
        assert_eq!(desk.rows(logged).await?, [""; 0], "{first}");
    }

    let loud = desk.install(RULE).await?.remove(0);
    let reads = "(rule (?i :x/loud ?t) (unless (?i :x/log ?t)) (assert (?i :x/log ?t)))";
    desk.install(reads).await?;
    let text = format!("(uninstall {loud}) (assert (item:2 :x/title \"milk\"))");
    desk.apply(&text).await?;
    assert_eq!(desk.rows(logged).await?, [""; 0]);
    desk.apply(EFFECT).await?;
    desk.apply("(:x/toggle! {:item item:1})").await?;
    assert_eq!(desk.rows(logged).await?.len(), 1, "one in force runs");
    Ok(())
}
on_both!(
    runs_nothing_it_uninstalls,
    it_runs_no_effect_where_it_is_uninstalled_on_a_volatile_branch,
    it_runs_no_effect_where_it_is_uninstalled_on_a_filesystem_branch
);

/// A rule about syntax that takes part whatever the operator, since it reads
/// what the others conclude, says nothing once it is uninstalled.
async fn silences_a_rule_of_every_form<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    desk.install(MACRO).await?;
    let refuses = "(deduce {
      :when   #{(?f :syntax-form `(app/greet ?x)) (?f :syntax-expansion* ?e)}
      :assert #{(?f :syntax-error* \"not allowed\")}})";
    let refuses = desk.install(refuses).await?.remove(0);
    assert!(desk.apply("(app/greet item:1)").await.is_err());
    desk.apply(&format!("(uninstall {refuses})")).await?;
    desk.apply("(app/greet item:1)").await?;
    let again = desk.apply(&format!("(uninstall {refuses})")).await;
    assert_eq!(not_installed(again.expect_err("it is gone"))?, refuses);
    Ok(())
}
on_both!(
    silences_a_rule_of_every_form,
    it_silences_a_rule_of_every_form_on_a_volatile_branch,
    it_silences_a_rule_of_every_form_on_a_filesystem_branch
);

/// A document's forms are expanded by the rules about syntax that stand at its
/// end: not by one it uninstalls, wherever the form is, and by the one it writes
/// in its place. One it writes and then uninstalls is out of force, stored
/// before or not, and one it uninstalls and writes again stands.
async fn expands_by_what_stands<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    let old = desk.install(MACRO).await?.remove(0);
    let gone = format!("(uninstall {old})");
    let new = MACRO.replace("hello", "welcome");
    for text in [
        format!("{gone} (app/greet item:1)"),
        format!("(app/greet item:1) {gone}"),
    ] {
        assert!(desk.apply(&text).await.is_err(), "{text}");
        assert!(desk.in_force(&old).await?, "nothing is written: {text}");
    }
    desk.apply(&format!("{gone} {new} (app/greet item:1)"))
        .await?;
    let logged = "(select (?i :x/log ?t))";
    assert_eq!(desk.rows(logged).await?, ["(item:1 :x/log \"welcome\")"]);
    assert!(!desk.in_force(&old).await?);

    // Written and then uninstalled, out of force before and then in force.
    for before in ["", MACRO] {
        desk.apply(before).await?;
        desk.apply(&format!("{MACRO} {gone}")).await?;
        assert!(!desk.in_force(&old).await?, "{before}");
        assert_eq!(desk.stored(&old).await?, ["dialog.rule/source"]);
    }
    // Uninstalled between two writings, it stands.
    desk.apply(&format!("{MACRO} {gone} {MACRO}")).await?;
    assert!(desk.in_force(&old).await?);
    desk.apply(&format!("{gone} {MACRO}")).await?;
    assert!(desk.in_force(&old).await?);
    Ok(())
}
on_both!(
    expands_by_what_stands,
    it_expands_by_the_rules_that_stand_on_a_volatile_branch,
    it_expands_by_the_rules_that_stand_on_a_filesystem_branch
);

/// A claim uninstalled in the document that claims its name of another
/// attribute makes way for it, for the analyzer that knew it as for a new one.
#[dialog_common::test]
async fn it_claims_a_name_the_document_uninstalls() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let first = "(concept :x/a :the demo.x/a :as text)";
    let checked = check(&analyzer, &branch, first, &operator).await?;
    let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
    let mut did = applied.report.forms.iter().flat_map(|form| &form.did);
    let claim = did.find_map(|did| match did {
        Did::Claimed(claim) => Some(claim.this.to_string()),
        _ => None,
    });
    let claim = claim.ok_or_else(|| anyhow!("one claim is saved"))?;
    let other = "(concept :x/a :the demo.x/aa :as text)";
    let alone = check(&analyzer, &branch, other, &operator).await?;
    assert_eq!(
        alone.refusals().count(),
        1,
        "it takes the place of the first"
    );
    let text = format!("(uninstall {claim}) {other} (assert (item:1 :x/a \"new\"))");
    let checked = check(&analyzer, &branch, &text, &operator).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    apply(&mut analyzer, &branch, &checked, &operator).await?;
    let selector = Selector::new().the("demo.x/aa".parse()?);
    let rows = branch.claims().select(selector).perform(&operator).await?;
    assert_eq!(rows.try_collect::<Vec<_>>().await?.len(), 1);
    Ok(())
}

/// An effect takes no definition out, and says where an `uninstall` stands.
#[dialog_common::test]
async fn it_refuses_an_uninstall_inside_an_effect() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let analyzer = Analyzer::new()?;
    let text = format!("{CLAIMS} (rule (_ :x/toggle! {{:item ?i}}) (uninstall ?i))");
    let checked = check(&analyzer, &branch, &text, &operator).await?;
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(&refused[..], [one] if one.message.contains("stands on its own in a document")),
        "{refused:?}"
    );
    Ok(())
}

/// Every error the space reports of its stored rules, by rule.
const ERRORS: &str = "(concept :rule/error :the dialog.rule/error :as any)
(select (?r :rule/error* ?why))";

/// Lands `facts` of `entity` as a peer's, by the path a peer's data takes,
/// which refuses nothing.
async fn arrive<E: Writer>(
    desk: &Desk<'_, E>,
    entity: &str,
    facts: Vec<(&str, Value)>,
) -> Result<()> {
    let mut changes = Changes::new();
    for (name, is) in facts {
        let the = format!("dialog.rule/{name}").parse::<Relation>()?;
        changes.associate(the, entity.parse()?, is, Cardinality::Many);
    }
    dialog_repository::helpers::arrive(desk.branch, desk.env, changes).await?;
    Ok(())
}

/// A body a peer stored that is no rule of its entity goes whole with one
/// `uninstall`, whichever index stands beside it, and nothing is said of it
/// after. One stored beside a sound rule goes with the rule's index, and the
/// rule's own body stays.
async fn takes_a_body_that_is_no_rule_whole<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    let indexes = [
        "conclusion",
        "derives",
        "reads",
        "induces",
        "on",
        "trigger",
        "operator",
    ];
    let broken = || ("source", Value::Bytes(b"no rule".to_vec()));
    let index = || -> Result<Value> { Ok(Value::Entity("on:demo.x/title".parse()?)) };
    for beside in indexes.into_iter().map(Some).chain([None]) {
        let entity = format!("rule:left-{}", beside.unwrap_or("alone"));
        let mut facts = vec![broken()];
        if let Some(name) = beside {
            facts.push((name, index()?));
        }
        arrive(&desk, &entity, facts).await?;
        let said = desk.rows(ERRORS).await?;
        assert!(
            matches!(said.as_slice(), [one] if one.contains(&entity)),
            "{entity}: {said:?}"
        );
        desk.apply(&format!("(uninstall {entity})")).await?;
        assert_eq!(desk.stored(&entity).await?, [""; 0], "{entity}");
        assert_eq!(desk.rows(ERRORS).await?, [""; 0], "{entity}");
    }

    let sound = desk.install(RULE).await?.remove(0);
    let own = desk.body(&sound).await?;
    let text = || ("source", Value::String("no rule".into()));
    // Beside the rule in force, as bytes and as another value, and then beside
    // it once it is uninstalled.
    for (in_force, stray) in [(true, broken()), (true, text()), (false, broken())] {
        if in_force {
            desk.install(RULE).await?;
        }
        assert_eq!(desk.in_force(&sound).await?, in_force);
        arrive(&desk, &sound, vec![stray]).await?;
        assert_eq!(desk.rows(ERRORS).await?.len(), 1, "the one beside it");
        desk.apply(&format!("(uninstall {sound})")).await?;
        assert_eq!(desk.rows(ERRORS).await?, [""; 0]);
        assert!(!desk.in_force(&sound).await?);
        assert_eq!(desk.body(&sound).await?, own);
    }
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    assert_eq!(desk.rows("(select (?i :x/loud ?t))").await?, [""; 0]);
    desk.install(RULE).await?;
    assert_eq!(desk.rows("(select (?i :x/loud ?t))").await?.len(), 1);
    Ok(())
}

on_both!(
    takes_a_body_that_is_no_rule_whole,
    it_takes_a_body_that_is_no_rule_whole_on_a_volatile_branch,
    it_takes_a_body_that_is_no_rule_whole_on_a_filesystem_branch
);

/// An `uninstall` takes a body stored under the rule's own entity alone. A copy
/// of another rule's body that a peer stored there goes, and the other rule,
/// which its own index finds, keeps every fact and still answers.
async fn leaves_what_another_rule_holds<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const OTHER: &str = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t))";
    desk.apply(CLAIMS).await?;
    let sound = desk.install(RULE).await?.remove(0);
    let other = desk.install(OTHER).await?.remove(0);
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    let copied = desk.body(&other).await?;
    arrive(&desk, &sound, vec![("source", copied.clone())]).await?;
    let (own, held) = (desk.facts(&sound).await?, desk.facts(&other).await?);
    assert!(own.contains(&("dialog.rule/source".to_string(), copied.clone())));

    desk.apply(&format!("(uninstall {sound})")).await?;
    let left = desk.facts(&sound).await?;
    let bodies = left.iter().filter(|(the, _)| the == "dialog.rule/source");
    let bodies: Vec<_> = bodies.map(|(_, is)| is).collect();
    assert!(matches!(bodies.as_slice(), [one] if **one != copied));
    assert_eq!(desk.facts(&other).await?, held);
    assert_eq!(desk.rows("(select (?i :x/loud ?t))").await?, [""; 0]);
    assert_eq!(desk.rows("(select (?i :x/quiet ?t))").await?.len(), 1);
    assert_eq!(desk.rows(ERRORS).await?, [""; 0]);
    Ok(())
}

on_both!(
    leaves_what_another_rule_holds,
    it_leaves_what_another_rule_holds_on_a_volatile_branch,
    it_leaves_what_another_rule_holds_on_a_filesystem_branch
);

/// A body a newer release wrote is a definition this one cannot read, so an
/// `uninstall` takes what finds it and leaves the body: one of a later format,
/// and a definition of a later version. It is out of force after, and a second
/// `uninstall` is refused.
async fn keeps_a_body_of_a_newer_release<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.apply(CLAIMS).await?;
    let known = desk.install(MACRO).await?.remove(0);
    let definition = later(&desk.body(&known).await?)?;
    let reference = definition.reference().as_bytes().to_base58();
    desk.apply(&format!("(uninstall {known})")).await?;

    let format = BTreeMap::from([("format", dialog_query::rule::body::FORMAT + 1)]);
    let body = Value::Bytes(serde_ipld_dagcbor::to_vec(&format)?);
    for (entity, index, body) in [
        ("rule:newer".to_string(), "on:demo.x/title", body),
        (
            format!("deduce:2:{reference}"),
            "operator:app/greet",
            definition,
        ),
    ] {
        let name = index.split(':').next().unwrap_or_default();
        let index = Value::Entity(index.parse()?);
        arrive(&desk, &entity, vec![("source", body), (name, index)]).await?;
        assert!(desk.in_force(&entity).await?, "{entity}");
        desk.apply(&format!("(uninstall {entity})")).await?;
        assert_eq!(desk.stored(&entity).await?, ["dialog.rule/source"]);
        let again = desk.apply(&format!("(uninstall {entity})")).await;
        let refused = again.err().ok_or_else(|| anyhow!("{entity} is refused"))?;
        assert_eq!(not_installed(refused)?, entity);
    }
    Ok(())
}

/// The stored `definition` as one of version 2.
fn later(definition: &Value) -> Result<Value> {
    let none = || anyhow!("{definition:?} is no stored definition");
    let Value::Composite(form) = definition else {
        return Err(none());
    };
    let parts: Vec<Value> = form.items().collect();
    let [word, Value::Composite(body)] = parts.as_slice() else {
        return Err(none());
    };
    let version = Value::String("version".into());
    let said = body.entries().filter(|(key, _)| *key != version);
    let two = (version.clone(), Value::String("2".into()));
    let body = Composite::map(said.chain([two]))?;
    let form = Composite::list([word.clone(), Value::Composite(body)])?;
    Ok(Value::Composite(form))
}

on_both!(
    keeps_a_body_of_a_newer_release,
    it_keeps_a_body_of_a_newer_release_on_a_volatile_branch,
    it_keeps_a_body_of_a_newer_release_on_a_filesystem_branch
);

/// Two rules whose bodies a peer stored each under the other as well. The
/// `uninstall` of one takes both copies and leaves the other installed with
/// every fact of its own, and an upgrade puts back neither. Where they conclude
/// different relations, nothing finds the copy under the other, which stays
/// until an upgrade takes it.
async fn takes_crossed_copies<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const ALIKE: &str = "(rule (deduce (?i :x/loud ?t)) (?i :x/log ?t))";
    const APART: &str = "(rule (deduce (?i :x/quiet ?t)) (?i :x/log ?t))";
    desk.apply(CLAIMS).await?;
    desk.apply("(assert (item:1 :x/title \"milk\")) (assert (item:2 :x/log \"on\"))")
        .await?;
    for (text, head, found) in [(ALIKE, "loud", true), (APART, "quiet", false)] {
        let sound = desk.install(RULE).await?.remove(0);
        let other = desk.install(text).await?.remove(0);
        let own = desk.body(&sound).await?;
        let copied = desk.body(&other).await?;
        let before = desk.facts(&other).await?;
        let mut held = before.clone();
        arrive(&desk, &sound, vec![("source", copied)]).await?;
        arrive(&desk, &other, vec![("source", own.clone())]).await?;
        if !found {
            held = desk.facts(&other).await?;
        }

        desk.apply(&format!("(uninstall {sound})")).await?;
        assert!(!desk.in_force(&sound).await?, "{head}");
        assert_eq!(desk.body(&sound).await?, own, "{head}");
        assert_eq!(desk.facts(&other).await?, held, "{head}");
        let answered = desk.rows(&format!("(select (?i :x/{head} ?t))")).await?;
        assert!(
            matches!(answered.as_slice(), [one] if one.contains("item:2")),
            "{head}: {answered:?}"
        );
        let upgraded = desk.branch.upgrade_rules().perform(desk.env).await?;
        assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
        assert_eq!(upgraded.uninstalled.is_empty(), found, "{upgraded:?}");
        assert!(!desk.in_force(&sound).await?, "{head}");
        assert_eq!(desk.facts(&other).await?, before, "{head}");
    }
    Ok(())
}

on_both!(
    takes_crossed_copies,
    it_takes_crossed_copies_on_a_volatile_branch,
    it_takes_crossed_copies_on_a_filesystem_branch
);

/// The engine's own retraction of a rule holds as well whatever a peer stored
/// beside its body, and takes nothing of the rule whose body a copy is.
async fn retracts_beside_a_body_a_peer_stored<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const OTHER: &str = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t))";
    desk.apply(CLAIMS).await?;
    desk.apply("(assert (item:1 :x/title \"milk\"))").await?;
    let other = desk.install(OTHER).await?.remove(0);
    let held = desk.facts(&other).await?;
    for stray in [Value::Bytes(b"no rule".to_vec()), desk.body(&other).await?] {
        let sound = desk.install(RULE).await?.remove(0);
        let Value::Bytes(body) = desk.body(&sound).await? else {
            return Err(anyhow!("{sound} is stored as bytes"));
        };
        let rule = dialog_query::DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;
        arrive(&desk, &sound, vec![("source", stray.clone())]).await?;
        desk.branch
            .transact(|transaction| {
                let rule = rule.clone();
                async move { Ok::<_, dialog_repository::CommitError>(transaction.retract(rule)) }
            })
            .perform(desk.env)
            .await?;
        assert!(!desk.in_force(&sound).await?);
        assert_eq!(desk.body(&sound).await?, stray, "what a peer stored stays");
        assert_eq!(desk.facts(&other).await?, held);
        assert_eq!(desk.rows("(select (?i :x/loud ?t))").await?, [""; 0]);
        assert_eq!(desk.rows("(select (?i :x/quiet ?t))").await?.len(), 1);
        desk.apply(&format!("(uninstall {sound})")).await?;
        // What its form said of it is no part of a rule.
        assert_eq!(desk.stored(&sound).await?, ["dialog.meta/name"]);
        assert_eq!(desk.facts(&other).await?, held);
    }
    Ok(())
}

on_both!(
    retracts_beside_a_body_a_peer_stored,
    it_retracts_beside_a_body_a_peer_stored_on_a_volatile_branch,
    it_retracts_beside_a_body_a_peer_stored_on_a_filesystem_branch
);

/// Every mix of four bodies a peer may store beside a rule's own, with the
/// rule's index, with none, and with each index fact alone, and with the rule
/// stored under another entity too, as an earlier release's is. One `uninstall`
/// takes the rule out of force and every such body with it, and leaves the
/// rule's own body and the other rule. An upgrade puts nothing back.
async fn uninstalls_once_whatever_is_beside<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const OTHER: &str = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t))";
    const INDEXES: [&str; 9] = [
        "its own",
        "none",
        "conclusion",
        "derives",
        "reads",
        "induces",
        "on",
        "trigger",
        "operator",
    ];
    desk.apply(CLAIMS).await?;
    let other = desk.install(OTHER).await?.remove(0);
    let held = desk.facts(&other).await?;
    let strays = [
        Value::Bytes(b"no rule".to_vec()),
        Value::String("no rule".into()),
        desk.body(&other).await?,
        Value::Bytes(b"nor this".to_vec()),
    ];
    let mut wrong = Vec::new();
    for (at, index) in INDEXES.into_iter().enumerate() {
        for mix in 0..16 {
            if index == "none" && mix == 0 {
                continue;
            }
            let elsewhere = (at + mix) % 2 == 0;
            let text = format!(
                "(rule (deduce (?i :x/loud ?t)) (?i :x/title ?t) (?i :x/log \"{at} {mix}\"))"
            );
            let rule = desk.install(&text).await?.remove(0);
            let own = desk.body(&rule).await?;
            let mut facts = desk.facts(&rule).await?;
            facts.retain(|(name, _)| name == "dialog.rule/conclusion");
            if index != "its own" {
                desk.apply(&format!("(uninstall {rule})")).await?;
            }
            if elsewhere {
                let mut facts = vec![("conclusion", facts.remove(0).1)];
                facts.push(("source", own.clone()));
                arrive(&desk, &format!("rule:away-{at}-{mix}"), facts).await?;
            }
            let mut beside: Vec<_> = strays
                .iter()
                .enumerate()
                .filter(|(at, _)| mix & (1 << at) != 0)
                .map(|(_, stray)| ("source", stray.clone()))
                .collect();
            if !["its own", "none"].contains(&index) {
                beside.push((index, Value::Entity("on:demo.x/title".parse()?)));
            }
            arrive(&desk, &rule, beside).await?;

            desk.apply(&format!("(uninstall {rule})")).await?;
            let mut faults = Vec::new();
            for step in ["uninstalled", "upgraded"] {
                if step == "upgraded" {
                    desk.branch.upgrade_rules().perform(desk.env).await?;
                }
                let mut left = desk.facts(&rule).await?;
                left.retain(|(name, _)| name.starts_with("dialog.rule/"));
                if left != [("dialog.rule/source".to_string(), own.clone())] {
                    faults.push(format!("{step}: left {}", left.len()));
                }
                if !desk.rows(ERRORS).await?.is_empty() {
                    faults.push(format!("{step}: reported"));
                }
                if desk.facts(&other).await? != held {
                    faults.push(format!("{step}: the other rule"));
                }
            }
            if !faults.is_empty() {
                wrong.push(format!("{index}, {mix:04b}, {elsewhere}: {faults:?}"));
            }
        }
    }
    assert_eq!(wrong, [""; 0]);
    Ok(())
}

on_both!(
    uninstalls_once_whatever_is_beside,
    it_uninstalls_once_whatever_is_beside_on_a_volatile_branch,
    it_uninstalls_once_whatever_is_beside_on_a_filesystem_branch
);

/// Every mix of what a peer may store beside a rule's own body, over every
/// index: one `uninstall` is enough, takes the rule out of force, leaves its
/// own body and leaves the other rule alone; an upgrade puts nothing back.
async fn zz_every_mix<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const OTHER: &str = "(rule (deduce (?i :x/quiet ?t)) (?i :x/title ?t))";
    desk.apply(CLAIMS).await?;
    let other = desk.install(OTHER).await?.remove(0);
    let copied = desk.body(&other).await?;
    let held = desk.facts(&other).await?;
    let (mut at, mut wrong) = (0, 0);
    let indexes = ["own", "none", "conclusion", "derives", "reads", "induces", "on", "trigger", "operator"];
    for index in indexes {
        for mix in 0..16u8 {
            for elsewhere in [false, true] {
                at += 1;
                let text = format!("(rule (deduce (?i :x/loud ?t)) (?i :x/title ?t) (?i :x/log \"{at}\"))");
                let rule = desk.install(&text).await?.remove(0);
                let own = desk.body(&rule).await?;
                let facts = desk.facts(&rule).await?;
                if index != "own" {
                    desk.apply(&format!("(uninstall {rule})")).await?;
                }
                let mut stray = Vec::new();
                if mix & 1 != 0 { stray.push(("source", Value::Bytes(b"no rule".to_vec()))); }
                if mix & 2 != 0 { stray.push(("source", Value::String("no rule".into()))); }
                if mix & 4 != 0 { stray.push(("source", copied.clone())); }
                if mix & 8 != 0 { stray.push(("source", Value::Bytes(b"nor this".to_vec()))); }
                if !["own", "none"].contains(&index) {
                    stray.push((index, Value::Entity("on:demo.x/title".parse()?)));
                }
                if stray.is_empty() && index == "none" { continue; }
                if !stray.is_empty() { arrive(&desk, &rule, stray).await?; }
                let away = format!("rule:away-{at}");
                if elsewhere {
                    let concluded = facts.iter().find(|(the, _)| the == "dialog.rule/conclusion");
                    let Some((_, concluded)) = concluded else { return Err(anyhow!("{facts:?}")) };
                    arrive(&desk, &away, vec![("source", own.clone()), ("conclusion", concluded.clone())]).await?;
                }
                let mut faults = Vec::new();
                if let Err(error) = desk.apply(&format!("(uninstall {rule})")).await {
                    faults.push(format!("refused {error:.60}"));
                }
                if desk.in_force(&rule).await? { faults.push("in force".into()); }
                let bodies: Vec<_> = desk.facts(&rule).await?.into_iter()
                    .filter(|(the, _)| the == "dialog.rule/source").map(|(_, is)| is).collect();
                if !bodies.contains(&own) { faults.push("own body gone".into()); }
                if bodies.len() > 1 { faults.push(format!("{} strays left", bodies.len() - 1)); }
                let said = desk.rows(ERRORS).await?;
                if said.iter().any(|row| row.contains(&rule)) { faults.push("still reported".into()); }
                if desk.facts(&other).await? != held { faults.push("other rule touched".into()); }
                if elsewhere {
                    desk.branch.upgrade_rules().perform(desk.env).await?;
                    if desk.in_force(&rule).await? { faults.push("BACK after upgrade".into()); }
                }
                if !faults.is_empty() { wrong += 1; }
                println!("ZM index={index} mix={mix:04b} elsewhere={elsewhere}: {}", if faults.is_empty() { "ok".into() } else { faults.join(", ") });
                // What is left goes, so that the next case starts clean.
                for name in [&rule, &away] {
                    let _ = desk.apply(&format!("(uninstall {name})")).await;
                    let _ = desk.apply(&format!("(uninstall {name})")).await;
                }
            }
        }
    }
    println!("ZM wrong {wrong} of {at}");
    Ok(())
}

#[tokio::test]
async fn zz_every_mix_volatile() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    zz_every_mix(Desk { branch: &branch, env: &operator }).await
}
