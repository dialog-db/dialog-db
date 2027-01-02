//! What a read left out, said to the document's caller
//! (`design/macros/design-partial-writes.md`).
//!
//! The branch holds a rule this replica leaves out of every read that
//! reaches it: two rules as a peer's arrive, since a commit that closes their
//! loop is refused, `xyz.test/p` from
//! `xyz.test/base` unless `xyz.test/q`, and `xyz.test/q` from
//! `xyz.test/p`, which program analysis sets aside as a cycle through
//! negation when a read assembles them. A write whose read reaches it is
//! applied with the rows its read gave, and reports the rule; an answer
//! reports it once for its form; each is a warning at the form, never a
//! refusal; and a read that reaches no such rule reports nothing.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, MAX_DEPTH, Statement as _, Update as _, Value,
};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::store::Read;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, ApplyError, LeftOut, Segment, Severity, Step, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use dialog_query::{Parameters, Term, the};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::json;

type Operator = Peer<VolatileSpace, Session>;

/// A branch holding the pair of rules and `xyz.test/base` of
/// `id:alice`, and the entity of the rule it leaves out.
async fn seeded() -> Result<(Operator, Branch, Entity)> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let left_out = seed(&branch, &session).await?;
    Ok((session, branch, left_out))
}

/// The pair of rules and `xyz.test/base` of `id:alice`, committed to
/// `branch` through `session`, and the entity of the rule it leaves out.
async fn seed<E: Writer>(branch: &Branch, session: &E) -> Result<Entity> {
    Ok(seeded_rule(branch, session).await?.this())
}

/// [`seed`], and the rule it leaves out.
async fn seeded_rule<E: Writer>(
    branch: &Branch,
    session: &E,
) -> Result<dialog_query::DeductiveRule> {
    let negating: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "xyz.test/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "p" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    let closing: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "q" } } }
        }]
    }))?;
    let closing = closing.compile()?;
    let left_out = closing.clone();
    for rule in [negating.compile()?, closing] {
        let mut arriving = Changes::new();
        rule.assert(&mut arriving);
        dialog_repository::arrive(branch, session, arriving).await?;
        branch.refresh(session).await?;
    }
    branch
        .transaction()
        .assert(
            the!("xyz.test/base")
                .of("id:alice".parse::<Entity>()?)
                .is(true),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(left_out)
}

/// Whether `left` is the rule `rule`, left out.
fn is_rule(left: &LeftOut, rule: &Entity) -> bool {
    matches!(left, LeftOut::Rule { rule: left, .. } if left == rule)
}

/// Every entity holding `xyz.out/seen` on `branch`.
async fn seen(branch: &Branch, session: &Operator) -> Result<Vec<Entity>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "seen": { "the": "xyz.out/seen", "as": "boolean:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("seen".into(), Term::var("seen"));
    let rows = branch
        .read(ConceptQuery { predicate, terms }, &[], session)
        .await?;
    Ok(rows.rows.iter().map(|row| row.entity().clone()).collect())
}

/// What the read asks: `:test/p` (`xyz.test/p`), which the left-out rule is
/// reached from.
const READ: &str = "(concept :test/p :the xyz.test/p :as boolean)\n(select (?x :test/p ?p))";

/// T1. A select whose read reaches the left-out rule answers the rows the
/// rest of its read gave, and reports the rule left out.
#[dialog_common::test]
async fn it_answers_what_its_read_gave_and_reports_the_rule_left_out() -> Result<()> {
    let (session, branch, rule) = seeded().await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, READ);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
    let [asked] = applied.answers.forms.as_slice() else {
        anyhow::bail!("one select answers: {:?}", applied.answers.forms);
    };
    assert!(
        asked.left_out.iter().any(|left| is_rule(left, &rule)),
        "{:?}",
        asked.left_out
    );
    let rows = asked.answered.as_ref().expect("rows");
    assert_eq!(rows.len(), 1, "the one row the read gave: {rows:?}");
    assert_eq!(rows[0].to_string(), "(id:alice :test/p true)");
    Ok(())
}

/// T3. What a read left out is a warning at its form, saying the
/// relation the rule concludes as the author writes it; nothing is
/// refused.
#[dialog_common::test]
async fn it_says_a_rule_left_out_as_a_warning_at_its_form() -> Result<()> {
    let (session, branch, rule) = seeded().await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, READ);
    let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
    let warnings: Vec<_> = applied
        .answers
        .diagnostics
        .iter()
        .filter(|diagnostic| {
            diagnostic
                .left_out
                .as_ref()
                .is_some_and(|left| is_rule(left, &rule))
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{:?}", applied.answers.diagnostics);
    let warning = warnings[0];
    assert_eq!(warning.severity(), Severity::Warning);
    assert!(warning.refusal.is_none());
    assert!(
        matches!(warning.path.first(), Some(Segment::Item(1))),
        "{:?}",
        warning.path
    );
    assert!(
        warning.message.contains("`xyz.test/q`") && !warning.message.contains("on:"),
        "{}",
        warning.message
    );
    assert!(checked.refusals().next().is_none());
    Ok(())
}

/// A rule a peer wrote whose head names a layer its body binds to a text,
/// which is no layer, is said with the variable as its author wrote it: the stored body
/// names it `?~1`, and the warning, the author's `?place`, as the source
/// map kept beside the rule has it.
#[dialog_common::test]
async fn it_says_the_layer_of_a_rule_left_out_as_its_author_wrote_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let place = json!({ "?": { "name": "place" } });
    let placed: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "p": { "the": "xyz.test/p", "as": "boolean:", "in": place.clone() }
        } },
        "when": [{
            "assert": { "with": { "base": { "the": "xyz.test/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "p" } } }
        }, {
            "assert": { "with": { "at": { "the": "xyz.test/at", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "at": place }
        }]
    }))?;
    let placed = placed.compile()?;
    let rule = placed.this();
    let mut changes = Changes::new();
    placed.assert(&mut changes);
    // As a peer's rule arrives: a local commit refuses it.
    dialog_repository::arrive(&branch, &session, changes).await?;
    branch.refresh(&session).await?;

    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, READ);
    let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
    let warnings: Vec<_> = applied
        .answers
        .diagnostics
        .iter()
        .filter_map(|diagnostic| Some((diagnostic.left_out.as_ref()?, &diagnostic.message)))
        .collect();
    assert!(
        matches!(
            warnings.as_slice(),
            [(LeftOut::Rule { rule: left, reason, .. }, message)]
                if *left == rule
                    && reason.contains("?place")
                    && message.contains("?place")
                    && !message.contains("?~")
        ),
        "{warnings:?}"
    );
    Ok(())
}

/// A rule of a peer that puts what `xyz.test/held` holds in a list, and one
/// value held that already nests as deep as a value may: the read answers
/// the other row, and says at its form which rule left a row out, and why.
#[dialog_common::test]
async fn it_says_which_rule_left_a_row_out_for_a_value_too_deep() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let held = json!({ "?": { "name": "held" } });
    let listing: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "xyz.test/listed", "cardinality": "many" },
            "of": { "?": { "name": "this" } },
            "is": { "match": { "list": [held.clone()] } }
        }],
        "when": [{
            "assert": { "the": { "symbol:": "xyz.test/held" }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "this" } }, "is": held }
        }]
    }))?;
    let listing = listing.compile()?;
    let rule = listing.this();
    let mut changes = Changes::new();
    listing.assert(&mut changes);
    let mut deep = Value::String("core".into());
    for _ in 0..MAX_DEPTH {
        deep = Value::Composite(Composite::list([deep])?);
    }
    for (of, is) in [("id:alice", deep), ("id:bob", Value::String("flat".into()))] {
        changes.associate("xyz.test/held".parse()?, of.parse()?, is, Cardinality::Many);
    }
    dialog_repository::arrive(&branch, &session, changes).await?;
    branch.refresh(&session).await?;

    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let text =
        "(concept :test/listed :the xyz.test/listed :as any)\n(select (?x :test/listed* ?p))";
    let checked = check(&analyzer, text);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
    let [asked] = applied.answers.forms.as_slice() else {
        anyhow::bail!("one select answers: {:?}", applied.answers.forms);
    };
    let rows = asked.answered.as_ref().expect("rows");
    assert_eq!(rows.len(), 1, "{rows:?}");
    let warnings: Vec<_> = applied
        .answers
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.left_out.is_some())
        .collect();
    let [warning] = warnings.as_slice() else {
        anyhow::bail!("one warning: {warnings:?}");
    };
    assert_eq!(warning.severity(), Severity::Warning);
    assert!(warning.refusal.is_none());
    assert!(matches!(warning.path.first(), Some(Segment::Item(1))));
    assert!(
        warning.message.contains(&rule.to_string())
            && warning.message.contains("nested deeper than 128"),
        "{}",
        warning.message
    );
    Ok(())
}

/// T4. A document with a refusal applies nothing, the read that reaches
/// the left-out rule and the write beside it alike.
#[dialog_common::test]
async fn it_applies_nothing_of_a_refused_document_whatever_was_left_out() -> Result<()> {
    let (session, branch, _) = seeded().await?;
    let text = format!(
        "{READ}\n(concept :out/seen :the xyz.out/seen :as boolean)\n(assert (id:bob :out/seen true))\n(select (?x :nowhere/seen ?y))"
    );
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &text);
    assert!(
        checked.refusals().next().is_some(),
        "the last form is refused"
    );
    let applied = apply(&mut analyzer, &branch, &checked, &session).await;
    assert!(
        matches!(applied, Err(ApplyError::Refused(_))),
        "{applied:?}"
    );
    assert!(seen(&branch, &session).await?.is_empty());
    Ok(())
}

/// The query of `xyz.test/` `field` of every entity.
fn of(field: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": format!("xyz.test/{field}"), "as": "boolean:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// T5. A read that reaches the rule reports it, and one that reaches no
/// rule left out reports nothing, on a branch, a stack and both
/// transactions.
#[dialog_common::test]
async fn it_reports_what_each_store_left_out_and_nothing_else() -> Result<()> {
    let (session, branch, rule) = seeded().await?;
    let stack = branch.stack().perform(&session).await?;
    let transaction = branch.transaction();
    let staged = stack.transaction();

    let reached = [
        branch.read(of("p")?, &[], &session).await?.left_out,
        stack.read(of("p")?, &[], &session).await?.left_out,
        transaction.read(of("p")?, &[], &session).await?.left_out,
        staged.read(of("p")?, &[], &session).await?.left_out,
    ];
    for left_out in &reached {
        assert!(
            left_out.iter().any(|left| is_rule(left, &rule)),
            "{left_out:?}"
        );
    }
    let unreached = [
        branch.read(of("base")?, &[], &session).await?.left_out,
        stack.read(of("base")?, &[], &session).await?.left_out,
        transaction.read(of("base")?, &[], &session).await?.left_out,
        staged.read(of("base")?, &[], &session).await?.left_out,
    ];
    for left_out in &unreached {
        assert!(left_out.is_empty(), "{left_out:?}");
    }
    Ok(())
}

/// Two rules kept as shapes, each its value gathered with `distinct`:
/// one reads only `xyz.test/base`, which reaches no rule, the other
/// `xyz.test/p` too, which the left-out rule is reached from; and the
/// select of each one's value, which its subscription answers.
const SHAPED: &str = "(concept :test/base :the xyz.test/base :as boolean)
(concept :test/p :the xyz.test/p :as boolean)
(concept :out/bases :the xyz.out/bases :as {:bases any})
(rule (deduce (?x :out/bases {:bases (distinct ?b)})) (?x :test/base _) (?x :test/base* ?b))
(concept :out/ps :the xyz.out/ps :as {:ps any})
(rule (deduce (?x :out/ps {:ps (distinct ?p)})) (?x :test/base _) (?x :test/p* ?p))
(select (?x :out/bases ?bases))
(select (?x :out/ps ?ps))";

/// T6. A select its subscription answers, of a rule kept as a shape,
/// reports what its reads left out as a plain select does: the rule in
/// its answer, and a warning at its form; and one whose reads reach no
/// rule left out reports nothing.
async fn reports_what_a_subscription_left_out<E: Writer>(branch: Branch, session: E) -> Result<()> {
    let rule = seed(&branch, &session).await?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, SHAPED);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
    let [unreached, asked] = applied.answers.forms.as_slice() else {
        anyhow::bail!("each select answers: {:?}", applied.answers.forms);
    };
    assert!(unreached.answered.is_ok(), "{:?}", unreached.answered);
    assert!(unreached.left_out.is_empty(), "{:?}", unreached.left_out);
    assert!(asked.answered.is_ok(), "{:?}", asked.answered);
    assert!(
        asked.left_out.iter().any(|left| is_rule(left, &rule)),
        "{:?}",
        asked.left_out
    );
    let warnings: Vec<_> = applied
        .answers
        .diagnostics
        .iter()
        .filter(|diagnostic| {
            diagnostic
                .left_out
                .as_ref()
                .is_some_and(|left| is_rule(left, &rule))
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{:?}", applied.answers.diagnostics);
    assert_eq!(warnings[0].severity(), Severity::Warning);
    assert!(warnings[0].refusal.is_none());
    assert!(
        matches!(warnings[0].path.first(), Some(Segment::Item(at)) if *at == asked.form),
        "{:?}",
        warnings[0].path
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reports_what_a_subscription_left_out_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    reports_what_a_subscription_left_out(branch, session).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_what_a_subscription_left_out_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    reports_what_a_subscription_left_out(branch, session).await
}

/// T7. What a select kept live left out is said with its updates, read
/// from the evaluation that gave the rows, the select's subscription's
/// own: a view's levels ([`Live::watch`](dialog_notation::live::Live::watch))
/// and a plain select's ([`Live::standing`](dialog_notation::live::Live::standing))
/// say the rule left out on the first poll; once the rule is retracted
/// the poll after says nothing left out; asserted again, the poll after
/// says it again. A select whose reads reach no such rule says nothing
/// each time.
async fn reports_what_a_live_select_left_out<E: Writer>(branch: Branch, session: E) -> Result<()> {
    let rule = seeded_rule(&branch, &session).await?;
    let entity = rule.this();
    let document = format!("{SHAPED}\n(select (?x :test/p ?p))");
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &document);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    apply(&mut analyzer, &branch, &checked, &session).await?;
    let live: dialog_notation::live::Live = (&branch).into();
    let watched = Subscription::edits(&analyzer, &checked)?;
    let mut watched = watched
        .iter()
        .map(|subscription| live.watch(subscription))
        .collect::<Result<Vec<_>, _>>()?;
    // What a select of a value a rule builds answers is kept as any other is.
    let mut standing = Vec::new();
    for step in checked.steps() {
        if let Step::Query(query) = step {
            standing.push(live.standing(&**query)?);
        }
    }
    let [unreached, reached] = watched.as_mut_slice() else {
        anyhow::bail!("each shaped select is watched");
    };
    let [_, built, standing] = standing.as_mut_slice() else {
        anyhow::bail!("each select is kept");
    };
    let mut said = async |round: &str, left: bool| -> Result<()> {
        unreached.poll(&session).await?;
        reached.poll(&session).await?;
        built.poll(&session).await?;
        standing.poll(&session).await?;
        assert!(
            unreached.left_out().is_empty(),
            "{round}: {:?}",
            unreached.left_out()
        );
        for (what, left_out) in [
            ("levels", reached.left_out()),
            ("select of what a rule builds", built.left_out()),
            ("select", standing.left_out()),
        ] {
            assert_eq!(
                left_out.iter().any(|left| is_rule(left, &entity)),
                left,
                "{round}, {what}: {left_out:?}"
            );
            assert!(
                left_out.iter().all(|left| is_rule(left, &entity)),
                "{round}, {what}: {left_out:?}"
            );
        }
        Ok(())
    };
    said("first", true).await?;
    branch
        .transaction()
        .retract(rule.clone())
        .commit()
        .publish()
        .perform(&session)
        .await?;
    branch.refresh(&session).await?;
    said("retracted", false).await?;
    let mut arriving = Changes::new();
    rule.assert(&mut arriving);
    dialog_repository::arrive(&branch, &session, arriving).await?;
    branch.refresh(&session).await?;
    said("arrived again", true).await?;
    Ok(())
}

#[dialog_common::test]
async fn it_reports_what_a_live_select_left_out_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    reports_what_a_live_select_left_out(branch, session).await
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_what_a_live_select_left_out_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    reports_what_a_live_select_left_out(branch, session).await
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
