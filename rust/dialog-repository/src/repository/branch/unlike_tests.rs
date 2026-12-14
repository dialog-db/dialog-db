//! Two synced rules deriving one relation and typing it differently: the
//! one standing first, by when it was installed and then by identity,
//! types it, and the other is set aside and reported, the same one on
//! every replica, whichever order a replica received them in. A local
//! author of the notation is refused at its check (`Error::Unlike`);
//! this is the peer half, written as a peer's data arrives. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

/// `x/v` derived from `x/<from>`, typed `as`.
fn deriving(from: &str, as_: &str) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "v": { "the": "x/v", "as": as_ } } },
        "when": [{
            "assert": { "with": { "value": { "the": format!("x/{from}"), "as": as_ } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `x/v` as an integer, derived from `x/n`.
fn integer() -> Result<DeductiveRule> {
    deriving("n", "integer:")
}

/// `x/v` as text, derived from `x/s`.
fn text() -> Result<DeductiveRule> {
    deriving("s", "text:")
}

/// Land `rule` on `branch` as a peer's data arrives.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<()> {
    let mut changes = Changes::new();
    rule.clone().assert(&mut changes);
    arrive(branch, operator, changes).await?;
    Ok(())
}

/// Pull `from` into `into`.
async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    operator: &Peer<S, Session>,
) -> Result<()> {
    into.pull(Download::MinimalRanges)
        .from(from)
        .perform(operator)
        .await?;
    Ok(())
}

/// The values of `the` read of `of` through `branch`, typed `as`.
async fn read<S: PeerSpace, T: dialog_query::types::Scalar + Ord>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
    as_: &str,
    of: &Entity,
) -> Result<Vec<T>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": the, "as": as_ }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut values: Vec<T> = rows
        .iter()
        .map(|row| Ok(row.get::<T>("value")?))
        .collect::<Result<_>>()?;
    values.sort();
    Ok(values)
}

/// The rules `branch` answers under `attribute`, with what each is
/// answered with, typed `as`, sorted.
async fn answered<S: PeerSpace, T: dialog_query::types::Scalar + Ord>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    attribute: &str,
    as_: &str,
) -> Result<Vec<(Entity, T)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": attribute, "as": as_ }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, T)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<T>("value")?)))
        .collect::<Result<_>>()?;
    listed.sort();
    Ok(listed)
}

/// Two peers each write one definition of `x/v`: the first an integer,
/// at the first edition, the second text, at the second. Two replicas
/// pull them in opposite orders. Each opens, sets aside exactly the text
/// definition, the later, and reports it under `dialog.rule/quarantined`
/// and as `unlike` under `dialog.rule/error`; reads `x/v` from the
/// integer definition alone; and answers an unrelated read as before.
async fn opposite_orders_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, unrelated): (Entity, Entity) = ("id:alice".parse()?, "id:other".parse()?);
    let (integer, text) = (integer()?, text()?);

    // The first peer writes the integer definition at its first edition.
    let first = repo.branch("first").open().perform(operator).await?;
    plant(&first, operator, &integer).await?;
    // The second writes data first, so its text definition stands at
    // its second edition.
    let second = repo.branch("second").open().perform(operator).await?;
    second
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .assert(the!("x/w").of(unrelated.clone()).is("w".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&second, operator, &text).await?;

    let one = repo.branch("one").open().perform(operator).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    pull(&one, &first, operator).await?;
    pull(&one, &second, operator).await?;
    pull(&other, &second, operator).await?;
    pull(&other, &first, operator).await?;

    let mut seen = Vec::new();
    for (name, replica) in [("one", &one), ("other", &other)] {
        // The replica opens.
        let reopened = repo.branch(name).open().perform(operator).await?;
        assert_eq!(reopened.revision(), replica.revision(), "{name}");
        let quarantined =
            answered::<_, Entity>(replica, operator, "dialog.rule/quarantined", "entity:")
                .await?
                .into_iter()
                .map(|(rule, _)| rule)
                .collect::<Vec<_>>();
        assert_eq!(
            quarantined,
            vec![text.this()],
            "{name}: exactly the later definition is set aside"
        );
        let errors = answered::<_, String>(replica, operator, "dialog.rule/error", "text:").await?;
        let [(rule, error)] = errors.as_slice() else {
            anyhow::bail!("{name}: one rule is answered as an error: {errors:?}");
        };
        assert_eq!(*rule, text.this(), "{name}");
        assert!(error.contains("unlike: "), "{name}: {error}");
        assert!(
            error.contains("x/v") && error.contains(&integer.this().to_string()),
            "{name}: the error names the relation and the rule kept: {error}"
        );
        assert_eq!(
            read::<_, i64>(replica, operator, "x/v", "integer:", &alice).await?,
            vec![1],
            "{name}: the kept definition answers"
        );
        assert_eq!(
            read::<_, String>(replica, operator, "x/w", "text:", &unrelated).await?,
            vec!["w".to_string()],
            "{name}: an unrelated read answers as before"
        );
        seen.push((quarantined, errors));
    }
    assert_eq!(seen[0], seen[1], "both replicas keep the same definition");
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_sets_aside_the_later_of_two_synced_definitions_typing_a_relation_otherwise()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                opposite_orders_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
