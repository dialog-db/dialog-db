//! A rule a peer stored whose `unless` reads, as a float, a variable tied to
//! a number no float holds (#2075): 2^53 + 1 is the float nearest it there,
//! 2^53, as it is where the number is written in the read itself. The rule
//! is stored before any fact is, and nothing stored is rewritten.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// 2^53 + 1, the first whole number no float holds.
const BEYOND: u64 = 9_007_199_254_740_993;

/// The float nearest [`BEYOND`], which is what the notation stores where it
/// is written in the read of a float.
const NEAREST: f64 = 9_007_199_254_740_992.0;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// Concludes `attribute` for each title whose subject has no `doc/weight`,
/// a float, that is `weight`, `beside` holding too.
fn unweighed(attribute: &str, weight: Json, beside: &[Json]) -> Result<DeductiveRule> {
    let mut when = beside.to_vec();
    when.push(json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": var("this"), "title": var("text") }
    }));
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": when,
        "unless": [{
            "assert": { "with": { "weight": { "the": "doc/weight", "as": "float:" } } },
            "where": { "this": var("this"), "weight": weight }
        }]
    }))?)
}

/// The subjects a read of `attribute` answers on `branch`.
async fn subjects<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut found: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    found.sort();
    Ok(found)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let tie =
        |this: &str, is: Json| json!({ "assert": "==", "where": { "this": var(this), "is": is } });
    let repo = test_repo(session, peer).await;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    for rule in [
        unweighed("mail/written", json!(NEAREST), &[])?,
        unweighed("mail/tied", var("k"), &[tie("k", json!(BEYOND))])?,
        unweighed(
            "mail/through",
            var("k"),
            &[tie("k", var("l")), tie("l", json!(BEYOND))],
        )?,
    ] {
        (&rule).assert(&mut changes);
    }
    arrive(&remote, session, changes).await?;
    let local = repo.branch("main").open().perform(session).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let mut facts = local.transaction();
    for (of, weight) in [("doc:near", NEAREST), ("doc:other", 1.5)] {
        let of = of.parse::<Entity>()?;
        facts = facts
            .assert(
                dialog_query::the!("doc/title")
                    .of(of.clone())
                    .is("a title".to_owned()),
            )
            .assert(dialog_query::the!("doc/weight").of(of).is(weight));
    }
    facts.commit().publish().perform(session).await?;

    let left = vec!["doc:other".parse::<Entity>()?];
    for attribute in ["mail/written", "mail/tied", "mail/through"] {
        assert_eq!(
            subjects(&local, session, attribute).await?,
            left,
            "{attribute}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_tied_number_as_a_float_under_unless_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On wasm there is no filesystem: the volatile test beside it runs there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_tied_number_as_a_float_under_unless_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
