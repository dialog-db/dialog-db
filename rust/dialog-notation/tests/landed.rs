//! A check changes nothing: what a document defines and retracts is in
//! force once its host says it is on the branch
//! ([`Analyzer::applied`]). A document that uses what another defines is
//! refused until then, as it would find nothing on the branch.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms, check_trees};
use dialog_notation::{Analyzer, ApplyError, Checked, Error, Step, answer, apply, parse, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, CommitError};

#[path = "../examples/layered_todo/host.rs"]
#[allow(dead_code)]
mod host;
use host::Host;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

const CLAIMS: &str = "(concept :task/name :the app.task/name :as text)
(concept :task/done :the app.task/done :as boolean)
(concept :task/flag :the app.task/flag :as boolean)
(concept :task/view :the app.task/view :as any)
(concept :task/busy :the app.task/busy :as boolean)
(concept :sub/task :the app.sub/task :as entity)
(concept :sub/name :the app.sub/name :as text)";

const TASK: &str = r#"(assert (t:1 :task/name "a" :task/done false))"#;

/// A concept of the tasks not done.
const OPEN: &str = "(concept :task/open :the app.task/open :as any) (rule (deduce (?t :task/open ?n)) (?t :task/name ?n) (?t :task/done false))";

/// Writes into a layer the branch does not have: the check takes it, the
/// commit is refused, and nothing of its document lands.
const NOWHERE: &str = r#"(assert (t:9 :task/name "z" :in session:nowhere))"#;

/// The same through the example's host, whose stack binds its session.
const UNBOUND: &str = r#"(assert (t:9 :task/name "z" :in memory:nowhere))"#;

/// Documents using the concept, each with a document written after it, the
/// select that shows what it made and what that answers where the concept
/// is on the branch.
const USES: [(&str, &str, &str, &[&str]); 4] = [
    (
        "(select (?t :task/open ?n))",
        "",
        "(select (?t :task/open ?n))",
        &[r#"(t:1 :task/open "a")"#],
    ),
    (
        "(rule (deduce (?t :task/flag true)) (?t :task/open _))",
        "",
        "(select (?t :task/flag ?n))",
        &["(t:1 :task/flag true)"],
    ),
    (
        "(rule (deduce (?t :task/flag true)) (?t :task/name _) (unless (?t :task/open _)))",
        "",
        "(select (?t :task/flag ?n))",
        &[],
    ),
    (
        "(rule (?t :task/open _) @name :app.task/mark (unless (?t :task/flag true)) (assert (?t :task/flag true)))",
        r#"(assert (t:2 :task/name "b" :task/done false))"#,
        "(select (?t :task/flag ?n))",
        &["(t:1 :task/flag true)", "(t:2 :task/flag true)"],
    ),
];

/// A branch and the analyzer of what a host said is on it.
struct Kept<'a, E> {
    branch: Branch,
    analyzer: Analyzer,
    env: &'a E,
}

fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// The refusals of `checked`.
fn refusals(checked: &Checked) -> Vec<Error> {
    checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect()
}

/// `checked`, nothing of it refused.
fn taken(checked: Checked) -> Result<Checked> {
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

impl<'a, E: Writer> Kept<'a, E> {
    /// `branch` with `documents` on it.
    async fn open(branch: Branch, env: &'a E, documents: &[&str]) -> Result<Self> {
        let mut kept = Kept {
            branch,
            analyzer: analyzer()?,
            env,
        };
        for document in documents {
            kept.write(document).await?;
        }
        Ok(kept)
    }

    async fn write(&mut self, text: &str) -> Result<Checked> {
        let checked = taken(check(&self.analyzer, text))?;
        self.land(&checked).await?;
        Ok(checked)
    }

    /// Apply `checked`, which is in force once it landed.
    async fn land(&mut self, checked: &Checked) -> Result<(), ApplyError> {
        apply(&mut self.analyzer, &self.branch, checked, self.env).await?;
        Ok(())
    }

    /// What `select` answers, as text, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = taken(check(&self.analyzer, select))?;
        let mut rows = Vec::new();
        for form in answer(&self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

/// Whether `errors` are the one refusal of a relation nothing declares.
fn undeclared(errors: &[Error]) -> bool {
    matches!(errors, [Error::Undeclared(name)] if name == ":task/open")
}

/// A way to check a document.
type Way = fn(&Analyzer, &str) -> Result<Checked>;

/// The three ways a document is checked.
fn ways() -> [(&'static str, Way); 3] {
    [
        ("whole", |analyzer, text| Ok(check(analyzer, text))),
        ("form by form", |analyzer, text| {
            Ok(check_forms(analyzer, text))
        }),
        ("as trees", |analyzer, text| {
            Ok(check_trees(analyzer, parse(text)?))
        }),
    ]
}

/// A concept only checked, or checked and failed to land, is used by
/// nothing: each use of it is refused as undeclared and writes nothing.
/// Once it lands each use is taken and answers.
#[dialog_common::test]
async fn it_refuses_a_use_of_what_never_landed() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut opened = 0;
    for (way, checked) in ways() {
        for (used, then, select, answered) in USES {
            for fails in [false, true] {
                opened += 1;
                let name = format!("b{opened}");
                let branch = repo.branch(name.as_str()).open().perform(&env).await?;
                let mut kept = Kept::open(branch, &env, &[CLAIMS, TASK]).await?;
                let case = format!("{way}, failed {fails}: {used}");

                if fails {
                    let failing = checked(&kept.analyzer, &format!("{OPEN}\n{NOWHERE}"))?;
                    let landed = kept.land(&taken(failing)?).await;
                    assert!(
                        matches!(
                            landed,
                            Err(ApplyError::Commit(CommitError::UnboundLayer { .. }))
                        ),
                        "{case}: {landed:?}"
                    );
                } else {
                    taken(checked(&kept.analyzer, OPEN)?)?;
                }
                let before = kept.branch.revision();
                let refused = checked(&kept.analyzer, used)?;
                assert!(undeclared(&refusals(&refused)), "{case}");
                assert!(refused.steps().is_empty(), "{case}");
                let applied = apply(&mut kept.analyzer, &kept.branch, &refused, &env).await;
                assert!(
                    way == "form by form" || matches!(applied, Err(ApplyError::Refused(_))),
                    "{case}"
                );
                assert_eq!(kept.branch.revision(), before, "{case}: nothing is written");

                let open = taken(checked(&kept.analyzer, OPEN)?)?;
                kept.land(&open).await?;
                let used = taken(checked(&kept.analyzer, used)?)?;
                kept.land(&used).await?;
                if !then.is_empty() {
                    kept.write(then).await?;
                }
                assert_eq!(kept.rows(select).await?, answered, "{case}");
            }
        }
    }
    Ok(())
}

/// A rule the branch still holds is not forgotten by a retraction only
/// checked: a send of the command it reads is said nothing of, and is
/// warned of once the retraction lands.
#[dialog_common::test]
async fn it_forgets_a_rule_once_its_retraction_lands() -> Result<()> {
    const CLOSES: &str = "(concept :task/close :the app.task/close :as {:task entity})
(induce {:when   #{(_ :task/close! {:task ?t})}
         :assert #{(?t :task/done true)}})";
    const SENDS: &str = "(:task/close! {:task t:1})";
    let unread = |analyzer: &Analyzer| {
        check(analyzer, SENDS)
            .diagnostics()
            .iter()
            .any(|said| said.unread.as_deref() == Some("app.task/close"))
    };
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut kept = Kept::open(branch, &env, &[CLAIMS]).await?;
    let closes = kept.write(CLOSES).await?;
    let rule = closes
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .context("the rule")?;
    let retraction = taken(check(&kept.analyzer, &format!("(uninstall {rule})")))?;
    assert!(!unread(&kept.analyzer), "the branch holds the rule");
    kept.land(&retraction).await?;
    assert!(unread(&kept.analyzer), "nothing reads the command");
    Ok(())
}

/// Documents two hosts of one branch land, each checked by an analyzer that
/// does not know the other, are both in force in one told of both, and a
/// later document is told the same of them in either order. A concept both define has both definitions, as the
/// branch holds both rules; a relation both claim, each for an attribute
/// of its own, is refused as ambiguous where a use fits both.
#[dialog_common::test]
async fn it_puts_documents_checked_apart_in_force_in_either_order() -> Result<()> {
    let first = format!(
        "{OPEN}
(concept :task/own :the app.first/own :as text)
(concept :task/both :the app.first/both :as text)
(concept :task/pair :the app.task/pair :as any)
(rule (deduce (?t :task/pair ?n)) (?t :task/name ?n))"
    );
    let second = "(concept :task/closed :the app.task/closed :as any) (rule (deduce (?t :task/closed ?n)) (?t :task/name ?n) (?t :task/done true))
(concept :task/open :the app.task/open :as any)
(rule (deduce (?t :task/open ?n)) (?t :task/name ?n) (?t :task/done true))
(concept :task/other :the app.second/other :as text)
(concept :task/both :the app.second/both :as text)
(rule (deduce (?t :task/flag true)) (?t :task/closed _))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut told = Vec::new();
    for order in [[0, 1], [1, 0]] {
        let name = format!("o{}", order[0]);
        let branch = repo.branch(name.as_str()).open().perform(&env).await?;
        let mut kept = Kept::open(
            branch,
            &env,
            &[
                CLAIMS,
                TASK,
                r#"(assert (t:2 :task/name "b" :task/done true))"#,
            ],
        )
        .await?;
        let apart = [
            taken(check(&kept.analyzer, &first))?,
            taken(check(&kept.analyzer, second))?,
        ];
        let each = [kept.analyzer.clone(), kept.analyzer.clone()];
        for at in order {
            let mut host = each[at].clone();
            apply(&mut host, &kept.branch, &apart[at], &env).await?;
            kept.analyzer.applied(&apart[at]);
        }
        assert_eq!(
            kept.rows("(select (?t :task/open ?n))").await?,
            [r#"(t:1 :task/open "a")"#, r#"(t:2 :task/open "b")"#],
            "{order:?}: both definitions stand"
        );
        assert_eq!(
            kept.rows("(select (?t :task/closed ?n))").await?,
            [r#"(t:2 :task/closed "b")"#],
            "{order:?}"
        );
        assert_eq!(kept.rows("(select (?t :task/pair ?n))").await?.len(), 2);
        let both = refusals(&check(&kept.analyzer, "(select (?t :task/both ?n))"));
        assert!(
            matches!(both.as_slice(), [Error::Several(_, claims, _)]
                if claims.iter().any(|claim| claim.contains(":the app.first/both "))
                    && claims.iter().any(|claim| claim.contains(":the app.second/both "))),
            "{order:?}: {both:?}"
        );
        let mut said = Vec::new();
        for document in [
            "(select (?t :task/own ?n))",
            "(select (?t :task/other ?n))",
            "(rule (deduce (?t :task/busy true)) (?t :task/open _) (?t :task/closed _))",
            r#"(assert (t:1 :task/open "x"))"#,
            r#"(assert (t:1 :task/pair "x"))"#,
        ] {
            let checked = check(&kept.analyzer, document);
            said.push((
                checked
                    .analyzed()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                checked
                    .diagnostics()
                    .iter()
                    .map(|said| said.message.clone())
                    .collect::<Vec<_>>(),
            ));
        }
        told.push(said);

        // Either document is taken again as it stands, and changes
        // nothing; a name of its own reaches the attribute meant.
        for (again, read) in [(first.as_str(), "?n"), (second, "(text ?n)")] {
            kept.write(again).await?;
            let select = format!("(select (?t :task/both {read}))");
            let both = refusals(&check(&kept.analyzer, &select));
            assert!(
                matches!(both.as_slice(), [Error::Several(_, claims, _)] if claims.len() == 2),
                "{order:?}: {both:?}"
            );
        }
        kept.write("(concept :task/mine :the app.first/both :as text)")
            .await?;
        kept.write(r#"(assert (t:1 :task/mine "chosen"))"#).await?;
        assert_eq!(
            kept.rows("(select (?t :task/mine ?n))").await?,
            [r#"(t:1 :task/mine "chosen")"#],
            "{order:?}"
        );
    }
    assert_eq!(told[0], told[1], "one state, whichever landed first");
    Ok(())
}

/// An analyzer opened over a branch that holds the documents already knows
/// them once it is told so, as the one that applied them does, and a
/// document said to have landed twice is in force once: its rule retracted
/// is forgotten.
#[dialog_common::test]
async fn it_knows_a_reopened_branch_once_told_what_it_holds() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    const PAGE: &str = "(view/html (?t :task/page [:p ?n]) (?t :task/name ?n))";
    let documents = [CLAIMS, TASK, PAGE];
    drop(Kept::open(branch, &env, &documents).await?);

    let branch = repo.branch("main").open().perform(&env).await?;
    let mut kept = Kept::open(branch, &env, &[]).await?;
    for document in documents {
        let held = taken(check(&kept.analyzer, document))?;
        kept.analyzer.applied(&held);
        kept.analyzer.applied(&held);
    }
    assert_eq!(
        kept.rows("(select (?t :task/page {:html ?n}))").await?,
        [r#"(t:1 :task/page {:html [:p "a"]})"#]
    );
    let page = taken(check(&kept.analyzer, PAGE))?;
    let rule = page
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(view) => view.stored.last().map(|rule| rule.this()),
            _ => None,
        })
        .context("the rule")?;
    let retraction = taken(check(&kept.analyzer, &format!("(uninstall {rule})")))?;
    kept.land(&retraction).await?;
    let read = check(&kept.analyzer, "(select (?t :task/page {:html ?n}))");
    assert!(
        matches!(refusals(&read).as_slice(), [Error::Undeclared(name)] if name == ":task/page"),
        "forgotten once retracted"
    );
    Ok(())
}

/// The example's host: a document only read ([`Host::rows`]) and one whose
/// commit failed define nothing, and one that landed does.
#[dialog_common::test]
async fn it_defines_nothing_in_the_example_host_until_a_send_lands() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let document = format!(
        "{CLAIMS}
(concept :task/page :the app.task/page :as {{:html any}})
{TASK}
(view/html (?t :task/page ?h) (?t :task/name ?n) (?h = [:p ?n]))
(select (t:1 :task/page ?v))"
    );
    let select = "(select (?t :task/open ?n))";
    let mut host = Host::open(branch.clone(), &document, true, &env).await?;
    host.rows(OPEN, &env).await?;
    assert!(host.rows(select, &env).await.is_err(), "only read");
    let failed = host.send(&format!("{OPEN}\n{UNBOUND}"), &env).await;
    assert!(
        failed.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<CommitError>(),
            Some(CommitError::UnboundLayer { .. })
        )),
        "{failed:?}"
    );
    assert!(host.rows(select, &env).await.is_err(), "failed to land");
    host.send(OPEN, &env).await?;
    assert_eq!(host.rows(select, &env).await?, [r#"(t:1 :task/open "a")"#]);

    let mut reopened = Host::open(branch, &format!("{document}\n{OPEN}"), false, &env).await?;
    assert_eq!(
        reopened.rows(select, &env).await?,
        [r#"(t:1 :task/open "a")"#],
        "a branch that holds the document"
    );
    Ok(())
}

/// A task's view, kept as a shape.
const VIEW: &str = "(rule (deduce (?t :task/view {:name ?n :subs [... (distinct {:name ?l})]}))
  (?t :task/name ?n) (?s :sub/task ?t) (?s :sub/name ?l))";

/// A rule that reads the view as stored.
const BUSY: &str = "(rule (deduce (?t :task/busy true)) (?t :task/view ?v))";

/// [`VIEW`] and [`BUSY`] checked before either landed are each accepted.
/// The one applied second is refused as out of date, whichever it is: by
/// `apply`, and by `stage` on the branch and through a stack. Nothing is
/// written and nothing is put in force. Checked again it is applied. A
/// document checked before facts alone landed is applied.
async fn refuses_what_was_checked_before_another_landed<E: Writer>(
    branch: Branch,
    env: &E,
    first: &str,
    second: &str,
) -> Result<()> {
    let mut kept = Kept::open(branch, env, &[CLAIMS]).await?;
    let landing = taken(check(&kept.analyzer, first))?;
    let waiting = taken(check(&kept.analyzer, second))?;
    kept.write(TASK).await?;
    kept.land(&landing).await?;

    let before = kept.branch.revision();
    let current = check(&kept.analyzer, OPEN);
    let applied = kept.land(&waiting).await;
    assert!(matches!(applied, Err(ApplyError::Stale)), "{applied:?}");
    assert!(
        ApplyError::Stale.to_string().contains("check it again"),
        "{}",
        ApplyError::Stale
    );
    let staged = stage(kept.branch.transaction(), &kept.analyzer, &waiting, env).await;
    assert!(matches!(staged.err(), Some(ApplyError::Stale)));
    let stack = kept.branch.stack().perform(env).await?;
    let staged = stage(stack.transaction(), &kept.analyzer, &waiting, env).await;
    assert!(matches!(staged.err(), Some(ApplyError::Stale)));
    kept.branch.refresh(env).await?;
    assert_eq!(kept.branch.revision(), before, "nothing is written");
    assert!(kept.analyzer.is_current(&current), "nothing is in force");

    let again = taken(check(&kept.analyzer, second))?;
    kept.land(&again).await?;
    let current = taken(check(&kept.analyzer, OPEN))?;
    kept.land(&current).await?;
    assert_eq!(
        kept.rows("(select (?t :task/open ?n))").await?,
        [r#"(t:1 :task/open "a")"#]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_to_apply_what_was_checked_before_another_landed() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (name, first, second) in [("one", VIEW, BUSY), ("other", BUSY, VIEW)] {
        let branch = repo.branch(name).open().perform(&env).await?;
        refuses_what_was_checked_before_another_landed(branch, &env, first, second).await?;
    }
    Ok(())
}

/// The same on the filesystem provider, which the browser does not have:
/// [`it_refuses_to_apply_what_was_checked_before_another_landed`] covers it
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_to_apply_what_was_checked_before_another_landed_on_a_filesystem_branch()
-> Result<()> {
    for (first, second) in [(VIEW, BUSY), (BUSY, VIEW)] {
        let root = tempfile::tempdir()?;
        let (env, branch) = filesystem::branch(root.path()).await?;
        refuses_what_was_checked_before_another_landed(branch, &env, first, second).await?;
    }
    Ok(())
}
