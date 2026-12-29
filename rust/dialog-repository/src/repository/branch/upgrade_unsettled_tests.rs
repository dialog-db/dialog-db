//! `Branch::migrate` moves every rule, one whose firings do not
//! settle among them (#1734). Such a rule was the branch's before the
//! upgrade, so it is set aside as one a branch holds is: it is moved, what
//! it derived does not land, and the upgrade names it. What an author
//! installs that does not settle is refused as before.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Entity, Fact, Instruction, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::InductiveRule;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, CommitError, RulesUpgraded};

/// Entities an earlier release stored rules under: not their identities
/// here, so each rule is inert until the upgrade moves it.
const FIRST: &str = "rule:11111111111111111111111111111111";
const SECOND: &str = "rule:22222222222222222222222222222222";
const THIRD: &str = "rule:33333333333333333333333333333333";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, kind: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "is": { "the": the, "as": kind } } },
        "where": { "this": var("this"), "is": var(is) }
    })
}

/// Labels whoever has a name with it.
fn labels() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/name", "text:", "label")]
    }))?)
}

/// Writes one more than each number `from` holds into `to`, beside what is
/// there, for whoever has a name. One that replaced what it counts from would
/// be left by the migration at the first number.
fn counts(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": {
            "next": { "the": to, "as": "natural:", "cardinality": "many" }
        } },
        "when": [
            read("user/name", "text:", "name"),
            {
                "assert": { "with": {
                    "is": { "the": from, "as": "natural:", "cardinality": "many" }
                } },
                "where": { "this": var("this"), "is": var("before") }
            },
            {
                "assert": "math/sum",
                "where": { "of": var("before"), "with": { "natural:": 1 }, "is": var("next") }
            }
        ]
    }))?)
}

fn text(is: &str) -> Value {
    Value::String(is.to_string())
}

/// `facts`, as another replica wrote them.
async fn arrived<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let changes = facts
        .iter()
        .map(|(the, of, is)| {
            Ok(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: of.parse()?,
                    is: is.clone(),
                },
                Cardinality::One,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    arrive(branch, session, changes.into_iter().collect()).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Writes the name of `of`, as any commit here would.
async fn names<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &str,
    name: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(
            dialog_query::the!("user/name")
                .of(of.parse::<Entity>()?)
                .is(name.to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().of(of.parse()?).the(the.parse()?))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The rules the branch says were set aside for not settling.
fn unsettled(branch: &Branch, among: &[Entity]) -> Result<Vec<Entity>> {
    let mut said = Vec::new();
    for rule in among {
        let reasons = branch.overlay().scan(
            &Selector::new()
                .the("dialog.rule/set-aside".parse()?)
                .of(rule.clone()),
        );
        if reasons
            .iter()
            .any(|fact| matches!(&fact.is, Value::String(why) if why.contains("did not settle")))
        {
            said.push(rule.clone());
        }
    }
    Ok(said)
}

/// A branch holding `held` in this release's form, `stored` as an earlier
/// release stored them, and Ann, whose name and counts arrived since the
/// rules last ran here.
async fn branch_of<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    held: &[InductiveRule],
    stored: &[(&str, &InductiveRule)],
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(
        dialog_query::the!("plain/note")
            .of("id:note".parse::<Entity>()?)
            .is("opened".to_string()),
    );
    for rule in held {
        transaction = transaction.assert(rule.clone());
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    let source = source_attr().to_string();
    let bodies: Vec<_> = stored
        .iter()
        .map(|(of, rule)| (source.as_str(), *of, Value::Bytes(rule.encode())))
        .collect();
    arrived(&branch, session, &bodies).await?;
    let zero = Value::UnsignedInt(0);
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        ("count/a", "id:ann", zero.clone()),
        ("count/a", "id:dan", zero),
    ];
    arrived(&branch, session, &facts).await?;
    Ok(branch)
}

/// The upgrade moves every rule and sets aside the ones that do not
/// settle, naming them, whether one feeds itself, two feed each other or
/// one feeds a rule the branch held already. The other rule fires, in the
/// upgrade and after it, and nothing a set-aside rule derived lands.
async fn moves_every_rule<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let labels = labels()?;
    let alone = counts("count/a", "count/a")?;
    let there = counts("count/a", "count/b")?;
    let back = counts("count/b", "count/a")?;
    let rules = [alone.this(), there.this(), back.this()];
    let cases = [
        (vec![], vec![(FIRST, &labels), (SECOND, &alone)]),
        (
            vec![],
            vec![(FIRST, &labels), (SECOND, &there), (THIRD, &back)],
        ),
        (vec![back.clone()], vec![(FIRST, &labels), (SECOND, &there)]),
    ];
    for (case, (held, stored)) in cases.into_iter().enumerate() {
        let branch = branch_of(session, peer, &held, &stored).await?;
        let upgraded = branch.migrate().perform(session).await?.rules;
        branch.refresh(session).await?;

        let mut moved = upgraded.reinstalled.clone();
        moved.sort();
        let mut expected = stored
            .iter()
            .map(|(of, rule)| Ok((of.parse()?, rule.this())))
            .collect::<Result<Vec<(Entity, Entity)>>>()?;
        expected.sort();
        assert_eq!(moved, expected, "case {case}: every rule is moved");
        assert_eq!(
            upgraded.unsettled.len(),
            1,
            "case {case}: one rule less, and the rest settle: {upgraded:?}"
        );
        assert_eq!(
            unsettled(&branch, &rules)?,
            upgraded.unsettled,
            "case {case}: the branch says why of the rule the upgrade names"
        );
        assert_eq!(
            values(&branch, session, "out/label", "id:ann").await?,
            vec![text("Ann")],
            "case {case}: what the other rule had not met fires it"
        );
        assert_eq!(
            values(&branch, session, "count/a", "id:ann").await?,
            vec![Value::UnsignedInt(0)],
            "case {case}: nothing the rule set aside derived lands"
        );

        let again = branch.migrate().perform(session).await?.rules;
        assert_eq!(again, RulesUpgraded::default(), "case {case}");

        names(&branch, session, "id:dan", "Dan").await?;
        assert_eq!(
            values(&branch, session, "out/label", "id:dan").await?,
            vec![text("Dan")],
            "case {case}: a later commit fires the other rule"
        );
        assert_eq!(
            values(&branch, session, "count/a", "id:dan").await?,
            vec![Value::UnsignedInt(0)],
            "case {case}: and sets the one that does not settle aside again"
        );
    }
    Ok(())
}

/// A rule the author of a commit installs that does not settle is refused
/// with `InductionDivergence`, nothing written, on a branch whose upgrade
/// just set the like of it aside.
async fn refuses_an_authors_own<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let alone = counts("count/a", "count/a")?;
    let branch = branch_of(session, peer, &[], &[(FIRST, &alone)]).await?;
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert_eq!(upgraded.unsettled, vec![alone.this()], "{upgraded:?}");
    branch.refresh(session).await?;

    let own = counts("count/c", "count/c")?;
    let before = branch.revision();
    let refused = branch
        .transaction()
        .assert(own.clone())
        .assert(
            dialog_query::the!("count/c")
                .of("id:ann".parse::<Entity>()?)
                .is(0u64),
        )
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(refused, Err(CommitError::InductionDivergence(_))),
        "{refused:?}"
    );
    branch.refresh(session).await?;
    assert_eq!(branch.revision(), before, "nothing is written");
    let source = source_attr().to_string();
    assert_eq!(
        values(&branch, session, &source, own.this().as_str()).await?,
        Vec::<Value>::new(),
        "the rule is not installed"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_moves_every_rule_past_one_that_does_not_settle_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    moves_every_rule(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_an_authors_own_rule_after_an_upgrade_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_an_authors_own(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_moves_every_rule_past_one_that_does_not_settle_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_every_rule_past_one_that_does_not_settle_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    moves_every_rule(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_refuses_an_authors_own_rule_after_an_upgrade_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_an_authors_own_rule_after_an_upgrade_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refuses_an_authors_own(&session, &peer).await
}
