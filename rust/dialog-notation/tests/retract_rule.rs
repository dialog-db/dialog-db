//! Retracting a stored rule by its entity, `(retract rule:<hash>)`
//! (`design/macros/definitions-on-the-branch.md`, section 10, piece 0).
//!
//! A rule is kept on a branch as `dialog.rule/*` facts under its entity:
//! its `source` body, the concept it concludes (`conclusion` or
//! `induces`) and the indexes that find it (`reads` and `derives`, or
//! `on`). Retracting it takes away every one of them as they are stored,
//! so a deductive rule derives nothing and an inductive one fires no
//! more from the next commit, on this branch and on one that pulls the
//! retraction. What an inductive rule wrote stays. The spelling is the
//! smallest form that takes a rule's entity, provisional until the
//! maintainer picks one.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, ApplyError, Checked, Did, Error, Step, apply, compile, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[path = "support/driven.rs"]
mod driven;
#[path = "support/session.rs"]
mod session;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// To-dos, a deductive rule that derives each one's loud title, and an
/// inductive rule that marks each one seen when its title comes.
const CONCEPTS: &str = r#"
    (claim :todo/title :the xyz.todo/title :as text)
    (claim :todo/loud :the xyz.todo.loud/title :as text)
    (claim :todo/seen :the xyz.todo.seen/title :as text)"#;

const DEDUCE: &str = "(deduce (?t :todo/loud ?x) (?t :todo/title ?x))";
const INDUCE: &str = "(induce {:when   #{(?t :todo/title ?x)}
                               :assert #{(?t :todo/seen ?x)}})";

/// Check `text` and tell `analyzer` it is on the branch, as a host does once
/// it is applied: a later document is read beside what it defines.
fn landed(analyzer: &mut Analyzer, text: &str) -> Checked {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    checked
}

/// The claim that reads the rule index `attribute`, every value of it.
fn index_claim(attribute: &str) -> String {
    format!("(claim :rule/{attribute}* :the dialog.rule/{attribute} :as any)")
}

/// Every attribute a rule is stored under.
const RULE_ATTRIBUTES: [&str; 6] = ["source", "conclusion", "induces", "reads", "derives", "on"];

/// A document applied to `branch`, and its answers as text, sorted.
async fn submit<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>, ApplyError> {
    let checked = check(analyzer, text);
    let applied = apply(analyzer, branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(answered) = form.answered {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// The entity of the one rule `branch` stores under `index`
/// (`derives` for a deductive rule, `induces` for an inductive one).
async fn rule_of<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    index: &str,
) -> Result<String> {
    let rows = submit(
        analyzer,
        branch,
        operator,
        &format!("{} (select (?r :rule/{index}* ?v))", index_claim(index)),
    )
    .await?;
    let mut rules: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.split_whitespace()
                .map(|word| word.trim_start_matches('('))
                .find(|word| word.starts_with("rule:"))
        })
        .map(str::to_string)
        .collect();
    rules.dedup();
    match rules.as_slice() {
        [rule] => Ok(rule.clone()),
        other => anyhow::bail!("one rule under {index}: {other:?} of {rows:?}"),
    }
}

/// The `dialog.rule/*` facts stored under `rule`, by attribute.
async fn stored<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    rule: &str,
) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for attribute in RULE_ATTRIBUTES {
        for row in submit(
            analyzer,
            branch,
            operator,
            &format!(
                "{} (select ({rule} :rule/{attribute}* ?v))",
                index_claim(attribute)
            ),
        )
        .await?
        {
            held.push(format!("{attribute}: {row}"));
        }
    }
    Ok(held)
}

async fn loud<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
) -> Result<Vec<String>> {
    Ok(submit(analyzer, branch, operator, "(select (?t :todo/loud ?x))").await?)
}

async fn seen<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
) -> Result<Vec<String>> {
    Ok(submit(analyzer, branch, operator, "(select (?t :todo/seen ?x))").await?)
}

/// The analyzer of a branch that holds the concepts and `rules`.
async fn installed<E: Writer>(branch: &Branch, operator: &E, rules: &str) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(
        &mut analyzer,
        branch,
        operator,
        &format!("{CONCEPTS}\n{rules}"),
    )
    .await?;
    Ok(analyzer)
}

/// A deductive rule retracted by its entity: every fact it was stored
/// as is gone, it derives nothing from the next commit, and the report
/// says which rule went.
async fn retracts_a_deductive_rule<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = installed(branch, operator, DEDUCE).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    assert_eq!(
        loud(&mut analyzer, branch, operator).await?.len(),
        1,
        "the rule derives"
    );
    let rule = rule_of(&mut analyzer, branch, operator, "derives").await?;
    assert!(
        !stored(&mut analyzer, branch, operator, &rule)
            .await?
            .is_empty()
    );

    let checked = check(&analyzer, &format!("(retract {rule})"));
    let applied = apply(&mut analyzer, branch, &checked, operator).await?;
    let entity: Entity = rule.parse()?;
    assert!(
        applied.report.forms.iter().any(|form| form
            .did
            .iter()
            .any(|did| matches!(did, Did::Uninstalled(gone) if *gone == entity))),
        "{:?}",
        applied.report.forms
    );
    assert_eq!(
        stored(&mut analyzer, branch, operator, &rule).await?,
        Vec::<String>::new()
    );
    assert_eq!(
        loud(&mut analyzer, branch, operator).await?,
        Vec::<String>::new()
    );
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:2 :todo/title "eggs"))"#,
    )
    .await?;
    assert_eq!(
        loud(&mut analyzer, branch, operator).await?,
        Vec::<String>::new(),
        "nor from a commit after"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_a_deductive_rule_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    retracts_a_deductive_rule(&branch, &operator).await
}

/// On the filesystem provider. Native only: in the browser a peer is
/// kept in IndexedDB and OPFS, and the web run of
/// `it_retracts_a_deductive_rule_on_a_volatile_branch` pins it there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_a_deductive_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    retracts_a_deductive_rule(&branch, &operator).await
}

/// An inductive rule retracted fires no more from the next commit, and
/// what it wrote before stays: no migration takes it away.
async fn retracts_an_inductive_rule<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = installed(branch, operator, INDUCE).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    assert_eq!(
        seen(&mut analyzer, branch, operator).await?.len(),
        1,
        "the rule fires"
    );
    let rule = rule_of(&mut analyzer, branch, operator, "induces").await?;

    submit(
        &mut analyzer,
        branch,
        operator,
        &format!("(retract {rule})"),
    )
    .await?;
    assert_eq!(
        stored(&mut analyzer, branch, operator, &rule).await?,
        Vec::<String>::new()
    );
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:2 :todo/title "eggs"))"#,
    )
    .await?;
    assert_eq!(
        seen(&mut analyzer, branch, operator).await?,
        vec![r#"(todo:1 :todo/seen "milk")"#],
        "what it wrote stays, and it writes nothing more"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_an_inductive_rule_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    retracts_an_inductive_rule(&branch, &operator).await
}

/// On the filesystem provider; see the deductive rule's for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_an_inductive_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    retracts_an_inductive_rule(&branch, &operator).await
}

/// A view watched over what a deductive rule derives moves when the rule
/// is retracted: its rows go.
#[dialog_common::test]
async fn it_moves_a_watched_view_over_a_retracted_rule() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = installed(&branch, &operator, DEDUCE).await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    let asked = "(claim :todo/loud-title :the xyz.todo.loud/title :as text)\n\
         (claim :todo/shout :the xyz.todo/shout :as {:html any})\n\
         (view/html (?t :todo/shout ?h) (?t :todo/loud-title ?x) (?h = [:b ?x]))\n\
         (select (?t :todo/shout {:html ?h}))";
    let checked = check(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
        asked,
    );
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no view: {:?}", checked.diagnostics()))?;
    let live = Live::new(branch.clone());
    let mut watched = live.watch(&subscription)?;
    let mut mount = Mount::new(watched.chains().to_vec())?;
    let mut page = HtmlMount::new(
        StringHost::default(),
        Places::shaped(&subscription.shaped, &dialog_html::policies())?,
    )?;
    page.apply(&mount.apply(watched.poll(&operator).await?)?)?;
    assert_eq!(page.host().html(), "<b>milk</b>");

    let rule = rule_of(&mut analyzer, &branch, &operator, "derives").await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        &format!("(retract {rule})"),
    )
    .await?;
    page.apply(&mount.apply(watched.poll(&operator).await?)?)?;
    assert_eq!(page.host().html(), "", "the view moves to no rows");
    Ok(())
}

/// A select kept standing over what a deductive rule derives moves when
/// the rule is retracted: its rows go.
#[dialog_common::test]
async fn it_moves_a_standing_selection_over_a_retracted_rule() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = installed(&branch, &operator, DEDUCE).await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    let checked = check(&analyzer, "(select (?t :todo/loud ?x))");
    let query = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select: {:?}", checked.diagnostics()))?;
    let live = Live::new(branch.clone());
    let mut standing = live.standing(query)?;
    let first = standing.poll(&operator).await?.unwrap_or_default();
    assert_eq!(
        first.iter().map(ToString::to_string).collect::<Vec<_>>(),
        [r#"(todo:1 :todo/loud "milk")"#]
    );

    let rule = rule_of(&mut analyzer, &branch, &operator, "derives").await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        &format!("(retract {rule})"),
    )
    .await?;
    let moved = standing.poll(&operator).await?;
    assert_eq!(moved, Some(Vec::new()), "the selection moves to no rows");
    Ok(())
}

/// A branch that pulled a live rule, and then pulls its retraction,
/// stops deriving: the retraction syncs as any change does. The second
/// replica is a second branch of the repository, pulling from the first
/// (`set_upstream`); no helper this crate's tests reach connects two
/// peers without a server.
#[dialog_common::test]
async fn it_stops_a_rule_on_a_branch_that_pulls_its_retraction() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let here = repo.branch("main").open().perform(&operator).await?;
    let there = repo.branch("other").open().perform(&operator).await?;
    there.set_upstream(&here).perform(&operator).await?;
    let pull = || async {
        there
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&operator)
            .await
    };

    let mut analyzer = installed(&here, &operator, DEDUCE).await?;
    submit(
        &mut analyzer,
        &here,
        &operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    pull().await?;
    let mut theirs = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut theirs, &there, &operator, CONCEPTS).await?;
    assert_eq!(
        loud(&mut theirs, &there, &operator).await?.len(),
        1,
        "the pulled rule derives"
    );

    let rule = rule_of(&mut analyzer, &here, &operator, "derives").await?;
    submit(
        &mut analyzer,
        &here,
        &operator,
        &format!("(retract {rule})"),
    )
    .await?;
    pull().await?;
    assert_eq!(
        stored(&mut theirs, &there, &operator, &rule).await?,
        Vec::<String>::new()
    );
    assert_eq!(
        loud(&mut theirs, &there, &operator).await?,
        Vec::<String>::new(),
        "and stops once the retraction is pulled"
    );
    Ok(())
}

/// `rule` as a release before body format 6 stored it: its concept's
/// descriptor, in format 4, which this release still reads, under the
/// identity its writes give. A transaction refuses a body that is no
/// rule as it stands, so the earlier body is one the engine reads.
fn in_format_4(rule: &dialog_query::DeductiveRule) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Envelope {
        format: u64,
        rule: dialog_query::DeductiveRuleDescriptor,
    }
    Ok(serde_ipld_dagcbor::to_vec(&Envelope {
        format: 4,
        rule: rule.descriptor(),
    })?)
}

/// A rule whose body is stored in an earlier format, 4, as a release
/// before this one wrote it: encoding the rule again gives other bytes,
/// and still the engine's retraction of the rule withdraws every body
/// stored for it, the earlier one too, so nothing is left behind, as
/// this pins. An earlier body that arrives again alone, `(retract
/// rule:…)` retracts as it is stored, so `Branch::upgrade_rules` finds
/// nothing of the rule to install again.
async fn retracts_a_rule_stored_in_an_earlier_format<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = installed(branch, operator, DEDUCE).await?;
    let rule = rule_of(&mut analyzer, branch, operator, "derives").await?;
    let compiled = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(&format!("{CONCEPTS}\n{DEDUCE}"))?)
        .analyzed
        .iter()
        .find_map(|tree| match compile(tree).ok()?.as_slice() {
            [Step::Deduce(rule)] => Some((**rule).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no deductive rule"))?;
    assert_eq!(compiled.this().to_string(), rule);
    let current = compiled.encode();
    let earlier = in_format_4(&compiled)?;
    assert_ne!(earlier, current);
    // The body as the earlier release's engine stored it: no application
    // writes a rule's storage (R39).
    let source = |bytes: Vec<u8>| dialog_query::rule::statement::RuleFact {
        the: dialog_query::rule::statement::source_attr(),
        of: compiled.this(),
        is: Value::Bytes(bytes),
    };
    branch
        .transact(|transaction| {
            let (current, earlier) = (current.clone(), earlier.clone());
            async move {
                Ok::<_, dialog_repository::CommitError>(
                    transaction.retract(source(current)).assert(source(earlier)),
                )
            }
        })
        .perform(operator)
        .await?;
    let held = stored(&mut analyzer, branch, operator, &rule).await?;
    assert_eq!(
        held.iter().filter(|row| row.starts_with("source:")).count(),
        1,
        "one body, the earlier one: {held:?}"
    );

    // The engine's retraction of the rule withdraws every body stored
    // for it, the earlier one too, though the bytes it encodes are not
    // the ones stored: nothing of the rule is left behind.
    branch
        .transact(|transaction| {
            let compiled = compiled.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.retract(compiled)) }
        })
        .perform(operator)
        .await?;
    assert_eq!(
        stored(&mut analyzer, branch, operator, &rule).await?,
        Vec::<String>::new(),
        "the engine's retraction leaves no body behind"
    );

    // A body in the earlier format that arrives alone, with no index
    // (a sync cut short), is retracted by `(retract rule:…)` as it is
    // stored.
    branch
        .transact(|transaction| {
            let earlier = earlier.clone();
            async move {
                Ok::<_, dialog_repository::CommitError>(transaction.assert(source(earlier)))
            }
        })
        .perform(operator)
        .await?;
    let left = stored(&mut analyzer, branch, operator, &rule).await?;
    assert!(
        matches!(left.as_slice(), [only] if only.starts_with("source:")),
        "the earlier body alone: {left:?}"
    );
    submit(
        &mut analyzer,
        branch,
        operator,
        &format!("(retract {rule})"),
    )
    .await?;
    assert_eq!(
        stored(&mut analyzer, branch, operator, &rule).await?,
        Vec::<String>::new()
    );
    // Nothing is left for the upgrade to find: it rewrites and installs
    // nothing, and the rule derives nothing after it.
    let upgraded = branch.upgrade_rules().perform(operator).await?;
    assert!(
        upgraded.rewritten.is_empty() && upgraded.reinstalled.is_empty(),
        "{upgraded:?}"
    );
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:7 :todo/title "after"))"#,
    )
    .await?;
    assert_eq!(
        loud(&mut analyzer, branch, operator).await?,
        Vec::<String>::new(),
        "the retracted rule derives nothing after an upgrade"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_a_rule_stored_in_an_earlier_format_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    retracts_a_rule_stored_in_an_earlier_format(&branch, &operator).await
}

/// On the filesystem provider; see the deductive rule's for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_a_rule_stored_in_an_earlier_format_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    retracts_a_rule_stored_in_an_earlier_format(&branch, &operator).await
}

/// Retracting an entity no rule is stored under takes nothing, and the
/// report says so, `Did::NoRule`, naming it: an entity of other facts, one
/// nothing is stored under, a rule's once its rule is gone, and one a
/// peer left the indexes of a rule under with no body. What is stored
/// under each stays, and the document's other forms are applied.
async fn takes_nothing_where_no_rule_is<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut analyzer = installed(branch, operator, DEDUCE).await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    let rule = rule_of(&mut analyzer, branch, operator, "derives").await?;
    submit(
        &mut analyzer,
        branch,
        operator,
        &format!("(retract {rule})"),
    )
    .await?;
    let forged: Entity = "rule:forged".parse()?;
    let mut changes = Changes::new();
    changes.record(
        "dialog.rule/reads".parse()?,
        forged.clone(),
        Value::Entity("on:xyz.todo/title".parse()?),
        Cardinality::Many,
    );
    dialog_repository::helpers::arrive(branch, operator, changes).await?;
    branch.refresh(operator).await?;
    let indexed = stored(&mut analyzer, branch, operator, "rule:forged").await?;
    assert_eq!(indexed.len(), 1, "{indexed:?}");

    for (at, gone) in ["todo:1", "rule:absent", &rule, "rule:forged"]
        .into_iter()
        .enumerate()
    {
        let entity: Entity = gone.parse()?;
        let before = branch.revision();
        let checked = check(&analyzer, &format!("(retract {gone})"));
        let applied = apply(&mut analyzer, branch, &checked, operator).await?;
        assert!(
            matches!(applied.report.forms.as_slice(), [form]
                if matches!(form.did.as_slice(), [Did::NoRule(named)] if *named == entity)),
            "{gone}: {:?}",
            applied.report.forms
        );
        assert_eq!(branch.revision(), before, "{gone}: nothing is written");
        submit(
            &mut analyzer,
            branch,
            operator,
            &format!(r#"(retract {gone}) (assert (todo:2{at} :todo/title "beside"))"#),
        )
        .await?;
    }
    assert_eq!(
        submit(
            &mut analyzer,
            branch,
            operator,
            "(select (?t :todo/title ?x))"
        )
        .await?,
        vec![
            r#"(todo:1 :todo/title "milk")"#,
            r#"(todo:20 :todo/title "beside")"#,
            r#"(todo:21 :todo/title "beside")"#,
            r#"(todo:22 :todo/title "beside")"#,
            r#"(todo:23 :todo/title "beside")"#,
        ],
        "todo:1 is untouched, and what is beside each is written"
    );
    assert_eq!(
        stored(&mut analyzer, branch, operator, "rule:forged").await?,
        indexed,
        "what the peer left stays"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_takes_nothing_where_no_rule_is_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    takes_nothing_where_no_rule_is(&branch, &operator).await
}

/// On the filesystem provider; see the deductive rule's for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_nothing_where_no_rule_is_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    takes_nothing_where_no_rule_is(&branch, &operator).await
}

/// A rule installed and then retracted by one peer stops on another peer
/// that pulls each, through a provisioned S3 server: the retraction syncs
/// between peers as between branches. The second peer derives once it
/// pulls the rule, and nothing, with none of the rule's facts left, once
/// it pulls the retraction.
///
/// Native and behind `integration-tests` only: the server is provisioned
/// natively, and this crate declares no `web-integration-tests`, so no web
/// run covers two peers. `it_stops_a_rule_on_a_branch_that_pulls_its_retraction`
/// covers a pulled retraction on the web, between branches.
#[cfg(all(not(target_arch = "wasm32"), feature = "integration-tests"))]
#[dialog_common::test]
async fn it_stops_a_rule_on_a_peer_that_pulls_its_retraction(
    s3: dialog_remote_s3::helpers::S3Address,
) -> Result<()> {
    let (writer, here, subject) = support::s3::joined(&s3, None).await?;
    let mut analyzer = installed(&here, &writer, DEDUCE).await?;
    submit(
        &mut analyzer,
        &here,
        &writer,
        r#"(assert (todo:1 :todo/title "milk"))"#,
    )
    .await?;
    here.push().perform(&writer).await?;

    let (reader, there, _) = support::s3::joined(&s3, Some(subject)).await?;
    let pull = || async {
        there
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&reader)
            .await
    };
    pull().await?;
    let mut theirs = Analyzer::new()?.with_policies(dialog_html::policies());
    submit(&mut theirs, &there, &reader, CONCEPTS).await?;
    assert_eq!(
        loud(&mut theirs, &there, &reader).await?.len(),
        1,
        "the pulled rule derives on the other peer"
    );

    let rule = rule_of(&mut analyzer, &here, &writer, "derives").await?;
    submit(&mut analyzer, &here, &writer, &format!("(retract {rule})")).await?;
    here.push().perform(&writer).await?;
    pull().await?;
    assert_eq!(
        stored(&mut theirs, &there, &reader, &rule).await?,
        Vec::<String>::new()
    );
    assert_eq!(
        loud(&mut theirs, &there, &reader).await?,
        Vec::<String>::new(),
        "and stops once the retraction is pulled"
    );
    Ok(())
}

/// A claim of a concept's name, under the concept's own attribute or
/// another, is refused while a definition stands, `Error::Supplants`, and
/// the concept is read as before. Once every definition is retracted, in a
/// text before it or in its own, wherever the retraction is written in that,
/// it is taken, and the concept written with it answers as where the claim
/// came first.
#[dialog_common::test]
async fn it_takes_a_claim_of_a_concept_the_text_retracts() -> Result<()> {
    const BASE: &str = "(claim :c/k :the xyz.c/k :as natural) (assert (c:1 :c/k 1))";
    const CONCEPT: &str = "(concept (?t :k/a {:x ?x}) (?t :c/k ?x))";
    const ROWS: [&str; 1] = ["(c:1 :k/a {:x 1})"];
    let select = "(select (?t :k/a ?v))";
    for claim in [
        "(claim :k/a :the concept.k/a :as {:x natural})",
        "(claim :k/a :the xyz.k/a :as {:x natural})",
    ] {
        let mut first = session::Notebook::open().await?;
        for text in [BASE, claim, CONCEPT] {
            first.submit(text).await?;
        }
        assert_eq!(first.submit(select).await?.0, ROWS);

        let mut analyzer = Analyzer::new()?;
        landed(&mut analyzer, BASE);
        let rule = landed(&mut analyzer, CONCEPT)
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            })
            .expect("the concept's rule");
        let retract = format!("(retract {rule})");
        for texts in [
            vec![retract.clone(), format!("{claim} {CONCEPT}")],
            vec![format!("{retract} {claim} {CONCEPT}")],
            vec![format!("{claim} {retract} {CONCEPT}")],
        ] {
            let mut notebook = session::Notebook::open().await?;
            for text in [BASE, CONCEPT] {
                notebook.submit(text).await?;
            }
            let refused = notebook.submit(claim).await.expect_err("it stands");
            assert!(
                matches!(refused.downcast_ref(), Some(Error::Supplants(_, _, true))),
                "{refused:?}"
            );
            assert_eq!(notebook.submit(select).await?.0, ROWS);
            for text in &texts {
                notebook.submit(text).await?;
            }
            assert_eq!(notebook.submit(select).await?.0, ROWS, "{texts:?}");
        }
    }
    Ok(())
}

/// A concept's name is no relation once its last rule is retracted, as to a
/// session that never read it: a write through it is refused, `Undeclared`,
/// so a claim of the name under another attribute cuts nothing off
/// (#1180), and is taken (#1355).
#[dialog_common::test]
async fn it_takes_a_claim_of_a_retracted_concepts_name() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        "(claim :c/k :the xyz.c/k :as natural)
         (assert (c:1 :c/k 1))
         (concept (?t :k/a {:x ?x}) (?t :c/k ?x))",
    )
    .await?;
    let rule = rule_of(&mut analyzer, &branch, &operator, "derives").await?;
    submit(
        &mut analyzer,
        &branch,
        &operator,
        &format!("(retract {rule})"),
    )
    .await?;
    let before = branch.revision();
    let refused = submit(
        &mut analyzer,
        &branch,
        &operator,
        "(assert (c:2 :k/a {:x 2}))",
    )
    .await;
    assert!(
        matches!(&refused, Err(ApplyError::Refused(found))
            if matches!(found.refusal, Some(dialog_notation::Error::Undeclared(..)))),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before);
    submit(
        &mut analyzer,
        &branch,
        &operator,
        "(claim :k/a :the xyz.k/a :as {:x natural}) (assert (c:2 :k/a {:x 2}))",
    )
    .await?;
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
    #[cfg(feature = "integration-tests")]
    pub mod s3;
}

/// Claims, facts and a claim to derive into, for the concepts below.
const KEPT: &str = r#"
    (claim :c/any :the xyz.c/any :as any)
    (claim :c/k :the xyz.c/k :as text)
    (claim :c/n :the xyz.c/n :as integer)
    (claim :o/v* :the xyz.o/v :as any)
    (assert (x:1 :c/k "a")) (assert (x:1 :c/n 3)) (assert (x:1 :c/any "z"))
    (assert (x:2 :c/k "b"))"#;
const W: &str = "(concept (?x :k/w* {:m ?v}) (?x :c/k ?v))";

/// An analyzer that read `texts`, each taken with no warning.
fn having(texts: &[&str]) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?;
    for text in texts {
        let checked = landed(&mut analyzer, text);
        assert!(checked.diagnostics().is_empty(), "{text}: {checked:?}");
    }
    Ok(analyzer)
}

/// The retraction of the rule `definition` is stored as, read after `KEPT`.
fn retraction(definition: &str) -> Result<String> {
    let mut analyzer = having(&[KEPT])?;
    let rule = landed(&mut analyzer, definition)
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        })
        .expect("a rule");
    Ok(format!("(retract {rule})"))
}

/// A text that retracts a concept's last definition and uses the concept is
/// refused as the two are in two texts, `Undeclared`, in either order, by
/// `check` and `check_forms`, unless it defines or claims the name anew.
#[dialog_common::test]
fn it_refuses_a_use_of_a_concept_its_own_text_retracts() -> Result<()> {
    let retract = retraction(W)?;
    for used in [
        "(deduce (?x :o/v* true) (?x :c/n _) (unless (?x :k/w* _)))",
        "(deduce (?x :o/v* ?v) (?x :k/w* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/w* {:m ?v}))",
        "(select (?x :k/w* ?v))",
        r#"(assert (x:9 :k/w* {:m "c"}))"#,
    ] {
        for text in [format!("{retract} {used}"), format!("{used} {retract}")] {
            let mut analyzer = having(&[KEPT, W])?;
            let forms = check_forms(&analyzer, &text);
            for checked in [landed(&mut analyzer, &text), forms] {
                let refusals: Vec<_> = checked.refusals().collect();
                assert!(
                    matches!(&refusals[..], [one] if matches!(one.refusal, Some(Error::Undeclared(..)))),
                    "{text}: {refusals:?}"
                );
            }
            // Refused whole, it retracted nothing.
            let read = landed(&mut analyzer, "(select (?x :k/w* {:m ?v}))");
            assert!(read.refusals().next().is_none(), "{text}: {read:?}");
        }
    }
    for anew in [
        W.to_string(),
        format!("(claim :k/w* :the xyz.mine/w :as {{:m text}}) {W}"),
    ] {
        for text in [
            format!("{retract} {anew} (select (?x :k/w* {{:m ?v}}))"),
            format!("{retract} (select (?x :k/w* {{:m ?v}})) {anew}"),
        ] {
            let mut analyzer = having(&[KEPT, W])?;
            let checked = landed(&mut analyzer, &text);
            assert!(checked.refusals().next().is_none(), "{text}: {checked:?}");
        }
    }
    Ok(())
}

/// A claim that a read of a defined concept fits too is refused, whatever
/// order the definitions came in: one that shares a member with a
/// definition, whatever else it has (`{:m ?v}` names some members only). One
/// that no read by a member fits is taken: a record of a member no
/// definition gives, or a text. The concept is read by its member as before
/// beside either.
#[dialog_common::test]
fn it_refuses_a_claim_a_concepts_value_fits_too() -> Result<()> {
    const W1: &str = "(concept (?x :k/w* {:m ?v}) (?x :c/n ?v))";
    const W2: &str = "(concept (?x :k/w* {:n ?v}) (?x :c/n ?v))";
    const B: &str = "(concept (?x :k/b* {:m ?v}) (?x :k/w* {:m ?v}))";
    const MQ: &str = "(concept (?x :k/w* {:m ?v :q ?q}) (?x :c/any ?v) (?x :c/n ?q))";
    for (before, claim, refused) in [
        (&[W][..], "(claim :k/w* :the xyz.mine/w :as any)", true),
        (&[W], "(claim :k/w* :the xyz.mine/w :as {:m text})", true),
        (
            &[W],
            "(claim :k/w* :the xyz.mine/w :as {:m text :n (option integer)})",
            true,
        ),
        (
            &[W],
            "(claim :k/w* :the xyz.mine/w :as {:m any :z text})",
            true,
        ),
        (
            &[W],
            "(claim :k/w* :the xyz.mine/w :as {:m text :z text})",
            true,
        ),
        (
            &[W1, W2],
            "(claim :k/w* :the xyz.mine/w :as {:n integer :z text})",
            true,
        ),
        (
            &[MQ],
            "(claim :k/w* :the xyz.mine/w :as {:m text :q text})",
            true,
        ),
        (
            &[W1, B, W2],
            "(claim :k/b* :the xyz.mine/b :as {:m text})",
            true,
        ),
        (
            &[W1, W2, B],
            "(claim :k/b* :the xyz.mine/b :as {:m text})",
            true,
        ),
        (
            &[W2, W1, B],
            "(claim :k/b* :the xyz.mine/b :as {:m text})",
            true,
        ),
        (&[W], "(claim :k/w* :the xyz.mine/w :as text)", false),
        (&[W], "(claim :k/w* :the xyz.mine/w :as {:z text})", false),
    ] {
        let mut analyzer = having(&[KEPT])?;
        for text in before {
            assert!(landed(&mut analyzer, text).refusals().next().is_none());
        }
        let checked = landed(&mut analyzer, claim);
        let refusals: Vec<_> = checked.refusals().collect();
        assert_eq!(
            matches!(&refusals[..], [one] if matches!(one.refusal, Some(Error::Supplants(_, _, true)))),
            refused,
            "{before:?} {claim}: {refusals:?}"
        );
        let read = landed(&mut analyzer, "(select (?x :k/w* {:m ?v}))");
        assert!(
            read.refusals().next().is_none(),
            "{before:?} {claim}: {read:?}"
        );
    }
    Ok(())
}

/// Of a concept and a claim of its name that shares a member with it and has
/// one more, whichever is written second is refused, in one text or in two.
/// Were both taken, `{:m (text ?v)}` would read the claim and answer nothing.
#[dialog_common::test]
async fn it_refuses_a_concept_and_a_claim_that_share_a_member_in_either_order() -> Result<()> {
    for claim in [
        "(claim :k/w* :the xyz.mine/w :as {:m any :z text})",
        "(claim :k/w* :the xyz.mine/w :as {:m text :z text})",
    ] {
        for texts in [vec![claim, W], vec![W, claim]] {
            let mut notebook = session::Notebook::open().await?;
            notebook.submit(KEPT).await?;
            assert!(notebook.submit(&texts.concat()).await.is_err(), "{texts:?}");
            notebook.submit(texts[0]).await?;
            assert!(notebook.submit(texts[1]).await.is_err(), "{texts:?}");
            if texts[0] == W {
                for read in ["?v", "{:m ?v}", "{:m (text ?v)}", r#"{:m "a"}"#] {
                    let select = format!("(select (x:1 :k/w* {read}))");
                    assert_eq!(
                        notebook.submit(&select).await?.0,
                        [r#"(x:1 :k/w* {:m "a"})"#],
                        "{claim} {read}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A write of a relation that two names derive, `:k/w` and `:k/w*`, is
/// refused naming one of them, whichever was defined first.
#[dialog_common::test]
fn it_names_one_relation_of_two_in_either_order() -> Result<()> {
    const ONE: &str = "(concept (?x :k/w {:m ?v}) (?x :c/k ?v))";
    let mut named = Vec::new();
    for texts in [[KEPT, W, ONE], [KEPT, ONE, W]] {
        let mut analyzer = having(&texts)?;
        for write in [
            r#"(assert (x:1 :k/w {:m "q"}))"#,
            r#"(assert (x:1 :k/w* {:m "q"}))"#,
        ] {
            let checked = landed(&mut analyzer, write);
            let refusal = checked.refusals().next().and_then(|it| it.refusal.clone());
            match refusal {
                Some(Error::Derived(derived)) => named.push(derived.relation.clone()),
                other => panic!("{write}: {other:?}"),
            }
        }
    }
    assert_eq!(named, vec![":k/w"; 4]);
    Ok(())
}

/// A retraction that leaves a rule kept before reading nothing says so, at
/// the retraction: the concept derives into another attribute now, no
/// definition of it is left, or none left has the member the rule reads.
/// It says nothing where the rule reads on.
#[dialog_common::test]
fn it_warns_of_a_rule_a_retraction_leaves_reading_nothing() -> Result<()> {
    const BOTH: &str = "(concept (?x :k/w* {:m ?v :n ?v}) (?x :c/any ?v))";
    const READS_M: &str = "(deduce (?x :o/v* ?v) (?x :k/w* {:m ?v}))";
    const READS_N: &str = "(deduce (?x :o/v* ?v) (?x :k/w* {:n ?v}))";
    const MAY_N: &str = "(deduce (?x :o/v* ?v) (?x :k/w* {:m ?v :n (option ?n)}))";
    let mine = format!("(claim :k/w* :the xyz.mine/w :as {{:m text}}) {W}");
    for (definition, reader, anew, warned) in [
        (W, READS_M, mine.as_str(), true),
        (W, READS_M, "", true),
        (W, READS_M, W, false),
        (BOTH, READS_N, W, true),
        (BOTH, READS_M, W, false),
        (BOTH, MAY_N, W, false),
        (W, READS_M, BOTH, false),
    ] {
        let retract = retraction(definition)?;
        let mut texts = vec![format!("{retract} {anew}"), format!("{anew} {retract}")];
        if anew == definition {
            // Written last, the retraction takes it away.
            texts.pop();
        }
        for text in texts {
            let mut analyzer = having(&[KEPT, definition])?;
            assert!(landed(&mut analyzer, reader).refusals().next().is_none());
            let forms = check_forms(&analyzer, &text);
            for checked in [landed(&mut analyzer, &text), forms] {
                assert!(checked.refusals().next().is_none(), "{text}: {checked:?}");
                let said: Vec<String> = checked
                    .diagnostics()
                    .iter()
                    .map(|diagnostic| diagnostic.message.clone())
                    .filter(|message| message.contains("a rule of :o/v* reads of :k/w*"))
                    .collect();
                assert_eq!(
                    said.len(),
                    usize::from(warned),
                    "{reader} {text}: {checked:?}"
                );
            }
        }
    }
    Ok(())
}

/// Of a rule defined and retracted in one text the later stands, as of a
/// fact, whether the branch held it before. What uses it is held to that
/// wherever it is written: taken where the definition is the later, and
/// refused, `Undeclared`, where the retraction is, with nothing written.
#[dialog_common::test]
async fn it_leaves_the_later_of_a_rule_defined_and_retracted() -> Result<()> {
    const READER: &str = "(deduce (?x :o/v* ?v) (?x :k/w* {:m ?v}))";
    const ROWS: [&str; 2] = ["(x:1 :o/v* \"a\")", "(x:2 :o/v* \"b\")"];
    const READ: &str = "(select (?x :k/w* {:m ?v}))";
    let retract = retraction(W)?;
    let r = retract.as_str();
    for held in [false, true] {
        let open = async || -> Result<session::Notebook> {
            let mut notebook = session::Notebook::open().await?;
            notebook.submit(KEPT).await?;
            if held {
                notebook.submit(W).await?;
            }
            Ok(notebook)
        };
        for (forms, stands) in [
            (&[r, W][..], true),
            (&[W, r, W], true),
            (&[W, r], false),
            (&[r, W, r], false),
        ] {
            let text = forms.join(" ");
            let mut notebook = open().await?;
            notebook.submit(&text).await?;
            // The branch holds the rule or not, whatever the analyzer says.
            let rule = r.trim_start_matches("(retract ").trim_end_matches(')');
            let mut asking = Analyzer::new()?;
            let checked = check(
                &asking,
                &format!(
                    "(claim :rule/source :the dialog.rule/source :as any) \
                     (select ({rule} :rule/source ?s))"
                ),
            );
            let applied =
                apply(&mut asking, &notebook.branch, &checked, &notebook.operator).await?;
            let mut rows = 0;
            for form in applied.answers.forms {
                rows += form.answered?.len();
            }
            assert_eq!(rows, usize::from(stands), "{text}, held before: {held}");
            assert_eq!(notebook.submit(READ).await.is_ok(), stands, "{text}");
            // A use of it, in every place.
            for at in 0..=forms.len() {
                let mut with = forms.to_vec();
                with.insert(at, READER);
                let text = with.join(" ");
                let mut analyzer = having(&[KEPT])?;
                if held {
                    landed(&mut analyzer, W);
                }
                let apart = check_forms(&analyzer, &text);
                for checked in [landed(&mut analyzer, &text), apart] {
                    let refusals: Vec<_> =
                        checked.refusals().map(|refusal| &refusal.refusal).collect();
                    match stands {
                        true => assert!(refusals.is_empty(), "{text}: {refusals:?}"),
                        false => assert!(
                            matches!(&refusals[..], [Some(Error::Undeclared(..))]),
                            "{text}: {refusals:?}"
                        ),
                    }
                }
                let mut notebook = open().await?;
                let before = notebook.branch.revision();
                let submitted = notebook.submit(&text).await;
                assert_eq!(submitted.is_ok(), stands, "{text}, held before: {held}");
                if stands {
                    let mut rows = notebook.submit("(select (?x :o/v* ?v))").await?.0;
                    rows.sort();
                    assert_eq!(rows, ROWS, "{text}, held before: {held}");
                } else {
                    assert_eq!(notebook.branch.revision(), before, "{text}");
                }
            }
        }
    }
    Ok(())
}

/// A form may stand for several rules: a text that writes one and retracts
/// one of its rules alone is refused, `RetractedPart`, naming the rule and
/// what it derives, and nothing of it is written; form by form the
/// retraction alone is. Retracted in a text after it, that rule goes and
/// the other stays, and one text may retract them all.
#[dialog_common::test]
async fn it_refuses_the_retraction_of_one_rule_of_a_form_its_text_writes() -> Result<()> {
    const BOTH: &str = "(deduce {:when #{(?form :syntax-form `(app/both ?a ?b))}
                                 :assert #{(?form :syntax-expansion* `(concept (?t ?a {:m ?y}) (?t :c/k ?y)))
                                           (?form :syntax-expansion* `(concept (?t ?b {:m ?y}) (?t :c/k ?y)))}})";
    const FORM: &str = "(app/both :k/w* :k/z*)";
    const READS: [&str; 2] = ["(select (?x :k/w* {:m ?v}))", "(select (?x :k/z* {:m ?v}))"];
    let analyzer = having(&[KEPT])?;
    let rules: Vec<_> = driven::check(&analyzer, &format!("{BOTH} {FORM}"))
        .await?
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some((
                rule.this().to_string(),
                rule.conclusion().with().iter().next()?.1.the().to_string(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(rules.len(), 2);
    let w = rules.iter().find(|(_, of)| of.ends_with("k/w"));
    let (rule, relation) = w.expect("the rule of :k/w");
    let retract = format!("(retract {rule})");
    let open = async || -> Result<session::Notebook> {
        let mut notebook = session::Notebook::open().await?;
        notebook.submit(KEPT).await?;
        notebook.submit(BOTH).await?;
        Ok(notebook)
    };
    for uses in ["", READS[0], READS[1]] {
        let text = format!("{FORM} {uses} {retract}");
        let whole = driven::check(&analyzer, &format!("{BOTH} {text}")).await?;
        let apart = driven::check_forms(&analyzer, &format!("{BOTH} {text}")).await?;
        for checked in [&whole, &apart] {
            let refusals: Vec<_> = checked.refusals().map(|refusal| &refusal.refusal).collect();
            assert!(
                matches!(&refusals[..], [Some(Error::RetractedPart(named, of))]
                    if named == rule && of == relation),
                "{text}: {refusals:?}"
            );
        }
        assert!(whole.steps().is_empty());
        assert!(
            !apart
                .steps()
                .iter()
                .any(|step| matches!(step, Step::Unrule(_)))
        );
        let mut notebook = open().await?;
        let before = notebook.branch.revision();
        assert!(notebook.submit(&text).await.is_err());
        assert_eq!(notebook.branch.revision(), before, "{text}");
    }
    let mut notebook = open().await?;
    notebook.submit(FORM).await?;
    notebook.submit(&retract).await?;
    assert!(notebook.submit(READS[0]).await.is_err());
    assert_eq!(notebook.submit(READS[1]).await?.0.len(), 2);
    let every: String = rules
        .iter()
        .map(|(rule, _)| format!(" (retract {rule})"))
        .collect();
    let mut notebook = open().await?;
    notebook.submit(&format!("{FORM}{every}")).await?;
    for read in READS {
        assert!(notebook.submit(read).await.is_err());
    }
    Ok(())
}

/// Of a fact asserted and retracted in one text the later stands.
#[dialog_common::test]
async fn it_leaves_the_later_of_a_fact_asserted_and_retracted() -> Result<()> {
    const ASSERT: &str = r#"(assert (x:9 :c/k "f"))"#;
    const RETRACT: &str = r#"(retract (x:9 :c/k "f"))"#;
    for held in [false, true] {
        for (text, rows) in [
            (format!("{ASSERT} {RETRACT}"), 0),
            (format!("{RETRACT} {ASSERT}"), 1),
        ] {
            let mut notebook = session::Notebook::open().await?;
            notebook.submit(KEPT).await?;
            if held {
                notebook.submit(ASSERT).await?;
            }
            notebook.submit(&text).await?;
            let found = notebook.submit("(select (x:9 :c/k ?v))").await?.0;
            assert_eq!(found.len(), rows, "{text}, held before: {held}");
        }
    }
    Ok(())
}

/// A claim is not stored, so there is none to retract: a text that writes
/// one and its retraction is refused, in either order, and declares nothing.
#[dialog_common::test]
fn it_retracts_no_claim() -> Result<()> {
    const CLAIM: &str = "(claim :k/c :the xyz.k/c :as text)";
    let retract = format!("(retract {CLAIM})");
    for text in [format!("{CLAIM} {retract}"), format!("{retract} {CLAIM}")] {
        let mut analyzer = having(&[KEPT])?;
        let checked = landed(&mut analyzer, &text);
        let refusals: Vec<_> = checked.refusals().map(|refusal| &refusal.refusal).collect();
        assert!(
            matches!(&refusals[..], [Some(Error::Unknown(..))]),
            "{text}: {refusals:?}"
        );
        let read = landed(&mut analyzer, "(select (?x :k/c ?v))");
        assert!(read.refusals().next().is_some());
    }
    Ok(())
}

/// The refusal of a write of a concept names what its definitions read, not
/// what one retracted did, in one order: as a session that never read that
/// one says it.
#[dialog_common::test]
fn it_names_what_the_definitions_left_read() -> Result<()> {
    const W1: &str = "(concept (?x :k/w* {:m ?v}) (?x :c/n ?v))";
    const W2: &str = "(concept (?x :k/w* {:m ?v}) (?x :c/any ?v))";
    let write = r#"(assert (x:1 :k/w* {:m "c"}))"#;
    let said = |texts: &[&str]| -> Result<String> {
        let mut analyzer = having(texts)?;
        let checked = landed(&mut analyzer, write);
        let refusal = checked.refusals().next().expect("a refusal");
        assert!(
            matches!(refusal.refusal, Some(Error::Derived(..))),
            "{refusal:?}"
        );
        Ok(refusal.message.clone())
    };
    let retract = retraction(W)?;
    assert_eq!(said(&[KEPT, W, W1, &retract])?, said(&[KEPT, W1])?);
    assert_eq!(said(&[KEPT, W2, W1])?, said(&[KEPT, W1, W2])?);
    Ok(())
}

/// A retract of a name alone is refused, whatever the session has read, and
/// says the entity of each rule of that name it knows, in one order however
/// the definitions came; retracting those takes the concept away.
#[dialog_common::test]
async fn it_refuses_a_retract_by_a_name() -> Result<()> {
    let one = "(concept (?t :k/w* ?x) (?t :todo/title ?x))";
    let other = "(concept (?t :k/w* ?x) (?t :todo/seen ?x))";
    let mut told = Vec::new();
    for order in [[one, other], [other, one]] {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?;
        submit(&mut analyzer, &branch, &operator, CONCEPTS).await?;
        for name in [":k/w*", ":k/w", ":todo/title", ":k/none"] {
            let checked = check(&analyzer, &format!("(retract {name})"));
            let refused: Vec<_> = checked
                .refusals()
                .filter_map(|d| d.refusal.clone())
                .collect();
            assert!(
                matches!(refused.as_slice(), [Error::ByName(said, rules)]
                    if format!(":{said}") == name && rules.is_empty()),
                "{name}: {refused:?}"
            );
        }
        for definition in order {
            submit(&mut analyzer, &branch, &operator, definition).await?;
        }
        let mut rules = Vec::new();
        for name in [":k/w*", ":k/w"] {
            let before = branch.revision();
            let text = format!("(retract {name})");
            for checked in [check(&analyzer, &text), check_forms(&analyzer, &text)] {
                let refused: Vec<_> = checked
                    .refusals()
                    .filter_map(|d| d.refusal.clone())
                    .collect();
                let [Error::ByName(_, named)] = refused.as_slice() else {
                    anyhow::bail!("{name}: {refused:?}");
                };
                assert_eq!(named.len(), 2, "{name}");
                rules = named.clone();
            }
            assert_eq!(branch.revision(), before);
        }
        told.push(rules.clone());
        let retract: String = rules
            .iter()
            .map(|rule| format!("(retract {rule})"))
            .collect();
        submit(&mut analyzer, &branch, &operator, &retract).await?;
        let select = check(&analyzer, "(select (?t :k/w* ?x))");
        if select.refusals().next().is_none() {
            let applied = apply(&mut analyzer, &branch, &select, &operator).await?;
            for form in applied.answers.forms {
                assert_eq!(form.answered?.len(), 0, "the concept answers nothing");
            }
        }
    }
    assert_eq!(told[0], told[1], "one order, however the definitions came");
    Ok(())
}
