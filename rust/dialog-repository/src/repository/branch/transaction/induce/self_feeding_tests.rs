//! A rule that feeds itself under cardinality one.
//!
//! `xyz.n/v` is an integer of cardinality one. The rule reads `v` of an
//! entity and, while it is below a bound, asserts `v + 1` for it. One
//! commit asserts `v = 0`: each round of induction reads the value the
//! round before wrote and writes the next, so the commit counts up to the
//! bound in as many rounds, and a write under cardinality one succeeds
//! the claim it replaces, a claim an earlier round of the same commit
//! wrote included. The cell is left with one claim, the bound.
//!
//! Induction stops a commit whose rules still write after
//! [`MAX_ROUNDS`](super::MAX_ROUNDS) rounds. Counting to `bound` takes
//! `bound` rounds that write and one that finds nothing left to do, so
//! a bound of `MAX_ROUNDS - 1` is the largest a commit settles. Past it
//! the rule's firings are set aside, whole, and reported under
//! `dialog.rule/set-aside`: the commit lands with what it staged, since
//! what a rule derives never fails a commit (the rule may be a peer's).
//! A commit installing the rule itself is refused with
//! `InductionDivergence`, its writer being the one who can act.
//!
//! Under cardinality many the same rule keeps every value it writes:
//! the cell accumulates `0` to the bound, and counting past the round
//! limit is set aside the same way.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::MAX_ROUNDS;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Relation, Selector, Update, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::InductiveRule;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `xyz.n/v`, an integer of `cardinality`.
fn v(cardinality: Cardinality) -> Json {
    json!({ "the": "xyz.n/v", "as": "integer:", "cardinality": cardinality.name() })
}

fn relation() -> Relation {
    "xyz.n/v".parse().expect("a test attribute parses")
}

fn entity() -> Entity {
    "n:1".parse().expect("a test entity parses")
}

/// `assert! xyz.n{v: ?prev + 1} when xyz.n{this: ?this, v: ?prev},
/// ?prev < bound`, `v` of `cardinality`.
fn count_up(bound: i64, cardinality: Cardinality) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "v": v(cardinality) } },
        "when": [
            {
                "assert": { "with": { "v": v(cardinality) } },
                "where": { "this": var("this"), "v": var("prev") }
            },
            { "assert": "<", "where": { "of": var("prev"), "with": bound } },
            {
                "assert": "math/sum",
                "where": { "of": var("prev"), "with": 1, "is": var("v") }
            }
        ]
    }))?)
}

/// Every claim of `v` of the entity the branch holds.
async fn claims<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Value>> {
    branch.refresh(session).await?;
    let selector = Selector::new().the(relation()).of(entity());
    let stream = branch.claims().select(selector).perform(session).await?;
    let facts: Vec<_> = stream.collect().await;
    let mut values = facts
        .into_iter()
        .map(|item| Ok(item.and_then(|view| view.to_owned())?.is))
        .collect::<Result<Vec<_>>>()?;
    values.sort_by_key(|value| match value {
        Value::UnsignedInt(n) => *n,
        _ => u128::MAX,
    });
    Ok(values)
}

/// `n` as the claim of `v` it is stored as: a non-negative integer is
/// stored as a natural.
fn natural(n: i64) -> Result<Value> {
    Ok(Value::UnsignedInt(u128::try_from(n)?))
}

/// Installs the rule counting up to `bound` under `cardinality`, then
/// commits `v = 0`.
async fn count<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    bound: i64,
    cardinality: Cardinality,
) -> Result<(Branch, Result<(), CommitError>)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(count_up(bound, cardinality)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let mut zero = Changes::new();
    zero.associate(relation(), entity(), Value::SignedInt(0), cardinality);
    let committed = branch
        .transaction()
        .assert(zero)
        .commit()
        .publish()
        .perform(session)
        .await
        .map(|_| ());
    Ok((branch, committed))
}

/// Counting up within the round bound leaves one claim, the bound.
async fn counts_to_the_bound<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let largest = i64::from(MAX_ROUNDS) - 1;
    for bound in [3, 5, 8, largest] {
        let (branch, committed) = count(session, peer, bound, Cardinality::One).await?;
        committed?;
        assert_eq!(
            claims(&branch, session).await?,
            vec![natural(bound)?],
            "counting up to {bound} leaves one claim, {bound}"
        );
    }
    Ok(())
}

/// Under cardinality many, counting up within the round bound keeps
/// every value written: `0` to the bound.
async fn accumulates_under_many<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for bound in [3, 8, i64::from(MAX_ROUNDS) - 1] {
        let (branch, committed) = count(session, peer, bound, Cardinality::Many).await?;
        committed?;
        assert_eq!(
            claims(&branch, session).await?,
            (0..=bound).map(natural).collect::<Result<Vec<_>>>()?,
            "counting up to {bound} under many keeps every value"
        );
    }
    Ok(())
}

/// Counting past the round bound with a rule an earlier commit installed
/// sets the rule's firings aside, whole, under either cardinality: the
/// commit lands with what it staged, `v = 0`, alone, and the branch's
/// `session:` says why under `dialog.rule/set-aside` of the rule. The
/// rule may be one a peer wrote, and what a rule derives never fails the
/// commit that fires it.
async fn sets_aside_past_the_round_bound<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (bound, cardinality) in [
        (i64::from(MAX_ROUNDS), Cardinality::One),
        (20, Cardinality::One),
        (i64::from(MAX_ROUNDS), Cardinality::Many),
    ] {
        let (branch, committed) = count(session, peer, bound, cardinality).await?;
        committed?;
        assert_eq!(
            claims(&branch, session).await?,
            vec![natural(0)?],
            "counting up to {bound} under {cardinality:?} lands the staged value alone"
        );
        let rule = count_up(bound, cardinality)?.this();
        let reasons: Vec<Fact> = branch.overlay().scan(
            &Selector::new()
                .the("dialog.rule/set-aside".parse()?)
                .of(rule),
        );
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(
            matches!(&reasons[0].is, Value::String(reason) if reason.contains("did not settle")),
            "{reasons:?}"
        );
    }
    Ok(())
}

/// A commit that installs the rule and stages `v = 0` together is
/// refused when counting runs past the round bound: the rule is this
/// commit's writer's, who can act on it, so `InductionDivergence` says
/// so and nothing is written, the rule included.
async fn refuses_installing_past_the_round_bound<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let rule = count_up(i64::from(MAX_ROUNDS), Cardinality::One)?;
    let installed = rule.this();
    let mut zero = Changes::new();
    zero.associate(relation(), entity(), Value::SignedInt(0), Cardinality::One);
    let committed = branch
        .transaction()
        .assert(rule)
        .assert(zero)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(committed, Err(CommitError::InductionDivergence(_))),
        "installing a rule that does not settle is refused, got {committed:?}"
    );
    assert_eq!(claims(&branch, session).await?, Vec::<Value>::new());
    let stream = branch
        .claims()
        .select(
            Selector::new()
                .the("dialog.rule/source".parse()?)
                .of(installed),
        )
        .perform(session)
        .await?;
    let bodies: Vec<_> = stream.collect().await;
    assert!(bodies.is_empty(), "the rule is not installed");
    Ok(())
}

#[dialog_common::test]
async fn it_counts_to_the_bound_under_cardinality_one_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    counts_to_the_bound(&session, &peer).await
}

#[dialog_common::test]
async fn it_accumulates_under_cardinality_many_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    accumulates_under_many(&session, &peer).await
}

#[dialog_common::test]
async fn it_sets_aside_past_the_round_bound_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    sets_aside_past_the_round_bound(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_installing_past_the_round_bound_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_installing_past_the_round_bound(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_counts_to_the_bound_under_cardinality_one_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_counts_to_the_bound_under_cardinality_one_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    counts_to_the_bound(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_accumulates_under_cardinality_many_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_accumulates_under_cardinality_many_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    accumulates_under_many(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_sets_aside_past_the_round_bound_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_past_the_round_bound_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    sets_aside_past_the_round_bound(&session, &peer).await
}
