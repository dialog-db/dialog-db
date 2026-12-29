//! A later link of a staged chain reads and writes the layers of the
//! stack the chain was committed through, each as the links before it
//! left it (dialog-db/dialog-db#1039): publishing a chain leaves every
//! layer what publishing its links one at a time leaves it. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use base58::ToBase58 as _;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{CommitError, LayerDeclaration, LayerType, PublishError, Stack, TransactionQuery};

const LAYERS: [&str; 5] = [
    "memory:",
    "memory:notes",
    "session:",
    "session:a",
    "session:new",
];

/// One write: a relation of `doc:1`, its value, the layer, and whether it
/// is asserted or retracted.
type Write = (&'static str, &'static str, &'static str, bool);

/// `writes`, each named for its layer (the primary's for none), under
/// cardinality many.
fn batch(writes: &[Write]) -> Result<Changes> {
    let mut changes = Changes::new();
    let doc: Entity = "doc:1".parse()?;
    for (the, is, layer, asserted) in writes {
        let the: Relation = the.parse()?;
        let is = Value::String((*is).into());
        let into: Entity = layer.parse()?;
        match (*layer == "memory:", asserted) {
            (true, true) => changes.associate(the, doc.clone(), is, Cardinality::Many),
            (true, false) => changes.dissociate(the, doc.clone(), is),
            (false, true) => changes.associate_in(into, the, doc.clone(), is, Cardinality::Many),
            (false, false) => changes.dissociate_in(into, the, doc.clone(), is),
        }
    }
    Ok(changes)
}

/// A read of every value of `the` of `doc:1` in `layer`, into `?v`.
fn values_in(the: &str, layer: &str) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::from("doc:1".parse::<Entity>()?),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(layer.parse()?)));
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

/// `rows` of `the` in `layer`, as text.
fn spelled(the: &str, layer: &str, rows: &[PremiseRow]) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| match row.get("v") {
            Some(Value::String(value)) => format!("{layer} {the} {value}"),
            other => format!("{layer} {the} {other:?}"),
        })
        .collect();
    rows.sort();
    rows
}

/// What `stack` holds of `doc/tag` and `doc/copy` of `doc:1`, layer by
/// layer.
async fn held<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for layer in LAYERS {
        for the in ["doc/tag", "doc/copy"] {
            let query = values_in(the, layer)?;
            let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
            held.extend(spelled(the, layer, &rows));
        }
    }
    Ok(held)
}

/// [`held`], in the middle of a transaction, which `query` opens a read
/// of.
async fn staged<'a, S: PeerSpace>(
    query: impl Fn() -> TransactionQuery<'a>,
    env: &'a Peer<S, Session>,
) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for layer in LAYERS {
        for the in ["doc/tag", "doc/copy"] {
            let rows: Vec<PremiseRow> = query()
                .select(values_in(the, layer)?)
                .perform(env)
                .try_vec()
                .await?;
            held.extend(spelled(the, layer, &rows));
        }
    }
    Ok(held)
}

/// A rule copying a `doc/tag` both `memory:notes` and `session:a` hold
/// into `doc/copy` in `memory:notes`.
fn copy_rule() -> Result<InductiveRule> {
    let tagged = |layer: &str| {
        json!({
            "assert": { "with": {
                "tag": { "the": "doc/tag", "as": "text:", "in": layer, "cardinality": "many" }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "tag": { "?": { "name": "copy" } }
            }
        })
    };
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "copy": {
            "the": "doc/copy", "as": "text:", "in": "memory:notes", "cardinality": "many"
        } } },
        "when": [tagged("memory:notes"), tagged("session:a")]
    }))?)
}

/// A stack over a primary that declares `memory:notes` and holds
/// [`copy_rule`], and whose session overlay holds the tag `overlaid`.
async fn fixture<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>)) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            "memory:notes".parse()?,
            LayerType::Branch,
        ))
        .assert(copy_rule()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut overlaid = Changes::new();
    overlaid.associate(
        "doc/tag".parse()?,
        "doc:1".parse()?,
        Value::String("overlaid".into()),
        Cardinality::Many,
    );
    branch.overlay().assert(overlaid)?;
    Ok(branch.stack().perform(session).await?)
}

/// The links of one chain, each a list of writes.
fn chains() -> Vec<Vec<Vec<Write>>> {
    vec![
        // The layer is first written by the second link.
        vec![
            vec![("doc/tag", "p", "memory:", true)],
            vec![("doc/tag", "n", "memory:notes", true)],
        ],
        // Each link writes on what the last left the layer, and takes out
        // what an earlier one wrote.
        vec![
            vec![
                ("doc/tag", "one", "memory:notes", true),
                ("doc/tag", "one", "session:a", true),
                ("doc/tag", "one", "session:new", true),
            ],
            vec![
                ("doc/tag", "two", "memory:notes", true),
                ("doc/tag", "two", "session:new", true),
                ("doc/tag", "overlaid", "memory:", false),
            ],
            vec![
                ("doc/tag", "one", "memory:notes", false),
                ("doc/tag", "one", "session:new", false),
                ("doc/tag", "three", "session:", true),
            ],
        ],
        // The rule reads what an earlier link wrote into one layer and
        // this link into the other.
        vec![
            vec![("doc/tag", "both", "memory:notes", true)],
            vec![("doc/tag", "both", "session:a", true)],
            vec![("doc/tag", "last", "memory:", true)],
        ],
        vec![
            vec![("doc/tag", "both", "session:a", true)],
            vec![("doc/tag", "both", "memory:notes", true)],
        ],
    ]
}

/// Every chain of [`chains`], published as one, leaves each layer what
/// its links published one at a time leave it; and each link reads, as it
/// opens, what the links before it left.
async fn as_one_at_a_time<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (index, links) in chains().into_iter().enumerate() {
        let apart = fixture(&peers).await?;
        let mut after = Vec::new();
        for link in &links {
            apart
                .transaction()
                .assert(batch(link)?)
                .commit()
                .publish()
                .perform(env)
                .await?;
            after.push(held(&apart, env).await?);
        }
        for amend in [false, true] {
            let stack = fixture(&peers).await?;
            let before = held(&stack, env).await?;
            let mut chain = stack
                .transaction()
                .assert(batch(&links[0])?)
                .commit()
                .perform(env)
                .await?;
            for (at, link) in links.iter().enumerate().skip(1) {
                let transaction = chain.transaction();
                assert_eq!(
                    staged(|| transaction.query(), env).await?,
                    after[at - 1],
                    "chain {index}, amend {amend}: link {at} as it opens"
                );
                let mut commit = transaction.assert(batch(link)?).commit();
                if amend {
                    commit = commit.amend();
                }
                chain = commit.perform(env).await?;
            }
            assert_eq!(
                held(&stack, env).await?,
                before,
                "chain {index}, amend {amend}: a staged chain shows in no layer"
            );
            chain.publish().perform(env).await?;
            assert_eq!(
                Some(&held(&stack, env).await?),
                after.last(),
                "chain {index}, amend {amend}: published"
            );
            // The durable layer is read where the primary points it by a
            // stack that did not commit the chain, too.
            let fresh = stack.primary().stack().perform(env).await?;
            let durable = |rows: Vec<String>| -> Vec<String> {
                rows.into_iter()
                    .filter(|row| row.starts_with("memory:"))
                    .collect()
            };
            assert_eq!(
                durable(held(&fresh, env).await?),
                durable(held(&stack, env).await?),
                "chain {index}, amend {amend}: a stack opened afresh"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_the_layers_as_its_links_published_apart_do() -> Result<()> {
    as_one_at_a_time(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_the_layers_as_its_links_published_apart_do_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    as_one_at_a_time(filesystem_session_with_peer(root.path()).await?).await
}

/// A rule that stores, for each `doc/ready`, the revision
/// `channel:mail` stands at as `doc/moved` in `memory:notes`.
fn moved_rule() -> Result<InductiveRule> {
    let moved = json!({
        "the": "doc/moved", "as": "text:", "in": "memory:notes", "cardinality": "many"
    });
    let this = json!({ "?": { "name": "this" } });
    let at = json!({ "?": { "name": "moved" } });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "moved": moved } },
        "when": [
            {
                "assert": { "with": { "ready": {
                    "the": "doc/ready", "as": "text:", "in": "memory:", "cardinality": "many"
                } } },
                "where": { "this": this, "ready": { "?": {} } }
            },
            {
                "assert": { "with": { "at": {
                    "the": "dialog.layer/revision", "as": "text:", "in": "session:"
                } } },
                "where": { "this": "channel:mail", "at": at }
            }
        ],
        "unless": [{
            "assert": { "with": { "moved": moved } },
            "where": { "this": this, "moved": at }
        }]
    }))?)
}

/// The revision a later link reads of a channel, and a rule stores, is one
/// the channel stands at once the chain has published: each link that wrote
/// into the channel lands as a tick of its own, as its links published one at
/// a time land (dialog-db/dialog-db#1263). A link that writes nothing into it
/// lands no tick there.
async fn stores_where_a_channel_stands<S: PeerSpace>(
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let env = &peers.0;
    let links: [Write; 4] = [
        ("doc/tag", "m", "channel:mail", true),
        ("doc/other", "p", "memory:", true),
        ("doc/tag", "n", "channel:mail", true),
        ("doc/ready", "yes", "memory:", true),
    ];
    let mut stood = Vec::new();
    for chained in [false, true] {
        let stack = fixture(&peers).await?;
        let rule = stack.transaction().assert(moved_rule()?);
        rule.commit().publish().perform(env).await?;
        let mail = stack.channel(&"channel:mail".parse()?)?;
        if chained {
            let first = stack.transaction().assert(batch(&links[..1])?);
            let mut chain = first.commit().perform(env).await?;
            for link in &links[1..] {
                let next = chain.transaction().assert(batch(&[*link])?);
                chain = next.commit().perform(env).await?;
            }
            chain.publish().perform(env).await?;
        } else {
            for link in &links {
                let link = stack.transaction().assert(batch(&[*link])?);
                link.commit().publish().perform(env).await?;
            }
        }
        let query = values_in("doc/moved", "memory:notes")?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        assert_eq!(
            spelled("doc/moved", "memory:notes", &rows),
            [format!(
                "memory:notes doc/moved {}",
                mail.revision().as_bytes().to_base58()
            )],
            "chained: {chained}"
        );
        stood.push((mail.revision(), mail.sequence()));
    }
    assert_eq!(stood[0], stood[1]);
    Ok(())
}

#[dialog_common::test]
async fn it_stores_a_channel_revision_the_published_chain_stands_at() -> Result<()> {
    stores_where_a_channel_stands(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_a_channel_revision_the_published_chain_stands_at_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    stores_where_a_channel_stands(filesystem_session_with_peer(root.path()).await?).await
}

/// A chain whose publish loses the head writes nothing, whichever link
/// wrote into a layer.
async fn lost_race<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let stack = fixture(&peers).await?;
    let first = stack
        .transaction()
        .assert(batch(&[("doc/tag", "p", "memory:", true)])?)
        .commit()
        .perform(env)
        .await?;
    let chain = first
        .assert(batch(&[
            ("doc/tag", "n", "memory:notes", true),
            ("doc/tag", "s", "session:new", true),
        ])?)
        .commit()
        .perform(env)
        .await?;
    stack
        .transaction()
        .assert(batch(&[("doc/tag", "won", "memory:", true)])?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    let before = held(&stack, env).await?;
    let lost = chain.publish().perform(env).await.map(|_| ());
    assert!(
        matches!(
            lost,
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{lost:?}"
    );
    assert_eq!(held(&stack, env).await?, before);
    Ok(())
}

#[dialog_common::test]
async fn it_writes_no_layer_when_its_publish_loses() -> Result<()> {
    lost_race(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_no_layer_when_its_publish_loses_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    lost_race(filesystem_session_with_peer(root.path()).await?).await
}

/// A layer an earlier link of the chain declares is built by the publish:
/// a later link's write into it is refused, naming it, and one after the
/// publish lands. A link that withdraws a declaration, or declares beside
/// one, is carried to the stack by the publish whichever link it is.
async fn declared_by_a_link<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let stack = fixture(&peers).await?;
    let first = stack
        .transaction()
        .assert(batch(&[("doc/tag", "p", "memory:", true)])?)
        .commit()
        .perform(env)
        .await?;
    let declared = first
        .assert(LayerDeclaration::new(
            "memory:late".parse()?,
            LayerType::Branch,
        ))
        .commit()
        .perform(env)
        .await?;
    declared.publish().perform(env).await?;
    assert!(stack.layers().contains(&"memory:late".parse()?));
    stack
        .assert(batch(&[("doc/tag", "l", "memory:late", true)])?)
        .perform(env)
        .await?;

    let first = stack
        .transaction()
        .assert(LayerDeclaration::new(
            "memory:later".parse()?,
            LayerType::Branch,
        ))
        .commit()
        .perform(env)
        .await?;
    let refused = first
        .assert(batch(&[("doc/tag", "l", "memory:later", true)])?)
        .commit()
        .perform(env)
        .await
        .map(|_| ());
    assert!(
        matches!(&refused, Err(CommitError::UnboundLayer { layer, .. }) if layer == "memory:later"),
        "{refused:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_declares_a_layer_in_a_later_link() -> Result<()> {
    declared_by_a_link(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_declares_a_layer_in_a_later_link_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    declared_by_a_link(filesystem_session_with_peer(root.path()).await?).await
}
