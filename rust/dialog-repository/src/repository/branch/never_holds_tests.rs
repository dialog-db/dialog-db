//! Rules a peer stored that this release's notation refuses where they are
//! written, since they can never do what they say (#1849, #1274): one whose
//! premises tie a variable to two values, and one whose `unless` leaves
//! nothing out. Each is held, is no error, and changes no other answer: the
//! first never fires, and the second concludes for every row.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{DeductiveRule, InductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The premises of a rule: `doc/title` read as `?text`, and `beside`.
fn when(beside: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let title = json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "text" } }
        }
    });
    std::iter::once(title)
        .chain(beside.iter().cloned())
        .collect()
}

/// `?name` tied to `is`.
fn tie(name: &str, is: serde_json::Value) -> serde_json::Value {
    json!({ "assert": "==", "where": { "this": { "?": { "name": name } }, "is": is } })
}

/// What a read of `attribute` answers on `branch`: each subject and text.
async fn texts<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect())
}

/// `of`'s title, `is`, committed on `branch`.
async fn entitled<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    of: &str,
    is: &str,
) -> Result<()> {
    let title = dialog_query::the!("doc/title")
        .of(of.parse::<Entity>()?)
        .is(is.to_owned());
    branch
        .transaction()
        .assert(title)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

async fn never_holds_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let contradicted = [tie("k", json!(1)), tie("k", json!(2))];
    let write = |attribute: &str| json!({ "with": { "text": { "the": attribute, "as": "text:", "in": "memory:" } } });
    let effect = |attribute: &str, beside: &[serde_json::Value]| -> Result<InductiveRule> {
        Ok(serde_json::from_value(
            json!({ "assert!": write(attribute), "when": when(beside) }),
        )?)
    };
    let never = effect("mail/never", &contradicted)?;
    let always = effect("mail/always", &[])?;
    let concluded: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "text": { "the": "mail/unread", "as": "text:" } } },
        "when": when(&[tie("k", json!(3.5))]),
        "unless": [{
            "assert": { "with": { "n": { "the": "doc/count", "as": "integer:" } } },
            "where": { "this": { "?": { "name": "this" } }, "n": { "?": { "name": "k" } } }
        }]
    }))?;

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    entitled(&local, session, "doc:1", "hello").await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&never).assert(&mut changes);
    (&always).assert(&mut changes);
    (&concluded).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let local = repo.branch("main").open().perform(session).await?;
    entitled(&local, session, "doc:2", "there").await?;
    let titled = |titles: &[(&str, &str)]| -> Result<Vec<(Entity, String)>> {
        titles
            .iter()
            .map(|(of, is)| Ok((of.parse::<Entity>()?, is.to_string())))
            .collect()
    };
    let read = async |attribute: &str| -> Result<Vec<(Entity, String)>> {
        let mut read = texts(&local, session, attribute).await?;
        read.sort();
        Ok(read)
    };
    let both = titled(&[("doc:1", "hello"), ("doc:2", "there")])?;
    for rule in [never.this(), concluded.this()] {
        assert!(
            !rule_facts(&local, session, &rule).await?.is_empty(),
            "the peer's rule is held"
        );
    }
    for diagnostic in ["dialog.rule/invalid", "dialog.rule/error"] {
        assert_eq!(read(diagnostic).await?, Vec::new(), "{diagnostic}");
    }
    assert_eq!(read("doc/title").await?, both, "the commit lands");
    assert_eq!(read("mail/never").await?, Vec::new(), "it never fires");
    assert!(
        read("mail/always").await?.contains(&both[1]),
        "the effect beside it fires"
    );
    assert_eq!(read("mail/unread").await?, both, "it leaves nothing out");
    Ok(())
}

#[dialog_common::test]
async fn it_holds_a_peers_rule_that_can_never_hold_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    never_holds_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_a_peers_rule_that_can_never_hold_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    never_holds_scenario(&session, &peer).await
}
