//! `(uninstall rule:…)` takes a stored definition out of force by its
//! entity: the facts it is indexed by go, and its body and what was said of it
//! stay. A claim is one fact, and goes whole.
//!
//! The scenarios that store run on the volatile and the filesystem
//! providers.

use anyhow::{Result, anyhow};
use dialog_corpus::Selector;
use dialog_notation::apply::{Applied, Writer};
use dialog_notation::{Analyzer, ApplyError, Did, Error, apply, check_on as check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;
use futures_util::TryStreamExt as _;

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

    /// The names of the facts stored of `entity`, each once.
    async fn stored(&self, entity: &str) -> Result<Vec<String>> {
        let selector = Selector::new().of(entity.parse()?);
        let rows = self.branch.claims().select(selector).perform(self.env);
        let rows: Vec<_> = rows.await?.try_collect().await?;
        let mut names = Vec::new();
        for row in rows {
            names.push(row.to_owned()?.the.to_string());
        }
        names.sort();
        names.dedup();
        Ok(names)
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

/// A typed head keeps the values of its type alone, in a loop as out of one.
#[tokio::test]
async fn zz_typed_head_in_a_loop() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    const ERR: &str = "(concept :rule/error :the dialog.rule/error :as any) (select (?r :rule/error* ?why))";
    const NAMES: &str = "(concept :p/a :the demo.p/a :as any) (concept :p/b :the demo.p/b :as any) (concept :p/c :the demo.p/c :as any)
        (concept :n/a :the demo.p/a :as integer) (concept :s/a :the demo.p/a :as text) (concept :s/c :the demo.p/c :as text)";
    let programs: [(&str, &[&str]); 6] = [
        ("apart", &["(rule (deduce (?x :n/a* ?v)) (?x :p/c* ?v))"]),
        ("loop of two, head integer", &["(rule (deduce (?x :p/c* ?v)) (?x :p/a* ?v))", "(rule (deduce (?x :n/a* ?v)) (?x :p/c* ?v))"]),
        ("the same, other order", &["(rule (deduce (?x :n/a* ?v)) (?x :p/c* ?v))", "(rule (deduce (?x :p/c* ?v)) (?x :p/a* ?v))"]),
        ("loop of two, head text", &["(rule (deduce (?x :p/c* ?v)) (?x :p/a* ?v))", "(rule (deduce (?x :s/a* ?v)) (?x :p/c* ?v))"]),
        ("loop of two, read as text", &["(rule (deduce (?x :p/c* ?v)) (?x :p/a* ?v))", "(rule (deduce (?x :p/a* ?v)) (?x :s/c* ?v))"]),
        ("loop, head and read text", &["(rule (deduce (?x :s/c* ?v)) (?x :p/b* ?v))", "(rule (deduce (?x :p/b* ?v)) (?x :s/c* ?v))"]),
    ];
    for (at, (told, rules)) in programs.iter().enumerate() {
        let branch = repo.branch(format!("loop-{at}").as_str()).open().perform(&operator).await?;
        let desk = Desk { branch: &branch, env: &operator };
        desk.apply(NAMES).await?;
        desk.apply("(assert (item:1 :p/a* -1)) (assert (item:1 :p/a* \"a\")) (assert (item:1 :p/b* -2)) (assert (item:1 :p/b* \"b\")) (assert (item:1 :p/c* -3)) (assert (item:1 :p/c* \"c\"))").await?;
        for rule in *rules {
            let saved = desk.apply(rule).await.map(|_| ());
            println!("ZL {told} | {rule} | {}", saved.map_or_else(|e| format!("{e:.300}"), |()| "saved".into()));
        }
        for name in ["p/a", "p/b", "p/c"] {
            println!("ZL {told} | {name}: {:?}", desk.rows(&format!("(select (?x :{name}* ?v))")).await.map_err(|e| format!("{e:.200}")));
        }
        println!("ZL {told} | said {:?}", desk.rows(ERR).await.map_err(|e| format!("{e:.200}")));
    }
    // The same rules, built as descriptors.
    let field = |the: &str, as_: Option<&str>| {
        let mut field = serde_json::json!({ "the": the, "cardinality": "many" });
        if let Some(as_) = as_ { field["as"] = serde_json::json!(as_); }
        field
    };
    let int = Some("integer:");
    let programs = [
        ("apart", vec![(("demo.p/a", int), "demo.p/c")]),
        ("loop, head integer", vec![(("demo.p/c", None), "demo.p/a"), (("demo.p/a", int), "demo.p/c")]),
        ("loop, head text", vec![(("demo.p/c", None), "demo.p/a"), (("demo.p/a", Some("text:")), "demo.p/c")]),
    ];
    for (at, (told, rules)) in programs.into_iter().enumerate() {
        let branch = repo.branch(format!("built-{at}").as_str()).open().perform(&operator).await?;
        let desk = Desk { branch: &branch, env: &operator };
        desk.apply(NAMES).await?;
        desk.apply("(assert (item:1 :p/a* -1)) (assert (item:1 :p/a* \"a\")) (assert (item:1 :p/c* -3)) (assert (item:1 :p/c* \"c\"))").await?;
        for ((to, to_as), from) in rules {
            let rule: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": [{ "attribute": field(to, to_as), "of": { "?": { "name": "this" } }, "is": { "?": { "name": "v" } } }],
                "when": [{ "assert": { "the": { "symbol:": from }, "cardinality": "many" },
                    "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "v" } } } }]
            }))?;
            let rule = rule.compile()?;
            let saved = branch.transaction().assert(rule).commit().publish().perform(&operator).await;
            println!("ZL built {told} | {to}:{to_as:?} <- {from} | {:?}", saved.map(|_| ()).map_err(|e| e.to_string()));
        }
        for name in ["p/a", "n/a", "s/a", "p/c"] {
            println!("ZL built {told} | {name}: {:?}", desk.rows(&format!("(select (?x :{name}* ?v))")).await.map_err(|e| format!("{e:.200}")));
        }
        println!("ZL built {told} | said {:?}", desk.rows(ERR).await.map_err(|e| format!("{e:.200}")));
    }
    Ok(())
}
