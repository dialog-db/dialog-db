//! The identifiers of definitions in a real store: facts are committed
//! on entities named `deduce:1:…`, `induce:y:…`, `claim:z0:…` and so
//! on, and the tree the branch's head names is walked over one range
//! of the entity index for each question a replica asks of versions.
//!
//! An entity stands in a key of that index as its whole text, closed by
//! a zero byte (`dialog-corpus`, `model/ordkey.rs`), so a range of
//! entities is a range of keys. The lowest key of the entities that
//! begin with `p` is `p` with nothing after it; the highest used here
//! is `p` followed by 256 bytes `FE`, as the corpus's own prefix scan
//! does. Only the tree takes two bounds: the repository's select and
//! the corpus's scan take one prefix.

use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use anyhow::{Context as _, Result};
use base58::ToBase58;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::{
    Entity, EntityKey, EntityKeyPart, Index, Key, KeyView as _, KeyViewConstruct, KeyViewMut as _,
    Selector,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::the;
use futures_util::TryStreamExt as _;

use super::version::spelled;

/// The versions stored: the first two, and each side of the two places
/// a character is added to the spelling.
const VERSIONS: [u64; 6] = [1, 2, 34, 35, 69, 70];

const KINDS: [&str; 3] = ["claim", "deduce", "induce"];

/// Entities that are no definition of these kinds, around them in the
/// order of bytes: a scheme one of the kinds begins, schemes that begin
/// with one, a version no reader knows, and today's `rule:`.
const OTHERS: [&str; 7] = [
    "dedu:1:near",
    "deduce-old:1:near",
    "deduced:1:near",
    "deduce:A:unread",
    "induct:1:near",
    "rule:4i6w1qZ6yCmNV5TzbDqXYxn9vGfJmWBDdxdWkR4N1U7t",
    "zebra:1:last",
];

/// The lowest key of the entities that begin with `prefix`.
fn lowest(prefix: &str) -> Key {
    <EntityKey<Key> as KeyViewConstruct>::min()
        .set_entity(EntityKeyPart(prefix.as_bytes()))
        .into_key()
}

/// The highest key of the entities that begin with `prefix`.
fn highest(prefix: &str) -> Key {
    let mut bytes = prefix.as_bytes().to_vec();
    bytes.extend([0xFE; 256]);
    <EntityKey<Key> as KeyViewConstruct>::max()
        .set_entity(EntityKeyPart(&bytes))
        .into_key()
}

/// The identifier of the `nth` definition of `kind` and `version`, with
/// a reference as long as a real one.
fn identifier(kind: &str, version: u64, nth: u8) -> String {
    let reference = blake3::hash(&[kind.as_bytes(), &version.to_be_bytes(), &[nth]].concat());
    format!(
        "{kind}:{}:{}",
        spelled(version),
        reference.as_bytes().to_base58()
    )
}

/// The version an identifier of `kind` says, where it is one of those
/// stored.
fn version_of(kind: &str, identifier: &str) -> Option<u64> {
    let rest = identifier.strip_prefix(kind)?.strip_prefix(':')?;
    let (spelling, _) = rest.split_once(':')?;
    VERSIONS
        .into_iter()
        .find(|version| spelled(*version) == spelling)
}

#[dialog_common::test]
async fn the_versions_of_a_kind_are_ranges_of_the_entity_index() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;

    let mut stored: BTreeSet<String> = OTHERS.iter().map(|other| other.to_string()).collect();
    for kind in KINDS {
        for version in VERSIONS {
            stored.extend((0..3).map(|nth| identifier(kind, version, nth)));
        }
    }
    let mut facts = Vec::new();
    for name in &stored {
        let entity: Entity = name.parse()?;
        assert_eq!(&entity.to_string(), name, "an entity keeps its text");
        facts.push((entity, name.clone()));
    }
    branch
        .transact(|mut transaction| {
            let facts = facts.clone();
            async move {
                for (entity, name) in facts {
                    transaction = transaction.assert(the!("demo/name").of(entity).is(name));
                }
                Ok::<_, dialog_repository::CommitError>(transaction)
            }
        })
        .perform(&session)
        .await?;

    let head = branch.revision().context("the branch has a head")?;
    let tree = Index::at(branch.subject(), NodeHash::from(*head.tree.hash()));
    let named = |key: Key| -> String {
        String::from_utf8_lossy(EntityKey(key).entity().raw()).into_owned()
    };
    // What a range holds, walked forwards and backwards: the backward
    // walk is the forward one reversed.
    let walked = |range: RangeInclusive<Key>| {
        let (tree, session) = (&tree, &session);
        async move {
            let forwards: Vec<String> = tree
                .stream_range(range.clone(), session)
                .map_ok(|entry| named(entry.key))
                .try_collect()
                .await?;
            let mut backwards: Vec<String> = tree
                .stream_range_reverse(range, session)
                .map_ok(|entry| named(entry.key))
                .try_collect()
                .await?;
            assert!(forwards.first() <= forwards.last());
            backwards.reverse();
            assert_eq!(forwards, backwards);
            anyhow::Ok(forwards)
        }
    };
    // The stored identifiers of `kind` whose version `keep` takes, in
    // the order of their bytes.
    let expected = |kind: &str, keep: &dyn Fn(u64) -> bool| -> Vec<String> {
        stored
            .iter()
            .filter(|name| version_of(kind, name).is_some_and(keep))
            .cloned()
            .collect()
    };

    for kind in KINDS {
        for version in VERSIONS {
            let at = format!("{kind}:{}:", spelled(version));
            // Exactly one version.
            let one = walked(lowest(&at)..=highest(&at)).await?;
            assert_eq!(one, expected(kind, &|held| held == version), "{at}");
            assert_eq!(one.len(), 3);
            // The repository's select takes the same prefix.
            let mut selected: Vec<String> = branch
                .claims()
                .select(Selector::new().of_starting_with(&at))
                .to_owned()
                .perform(&session)
                .await?
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .map(|fact| fact.of.to_string())
                .collect();
            selected.sort();
            assert_eq!(selected, one, "{at}");

            // Every version from this one up. `deduce:A:unread` lies
            // above every version up to `9` and below the rest: what a
            // range of several versions holds is still to be read as
            // an identifier.
            let from = walked(lowest(&at)..=highest(&format!("{kind}:"))).await?;
            let from: Vec<String> = from
                .into_iter()
                .filter(|name| version_of(kind, name).is_some())
                .collect();
            assert_eq!(from, expected(kind, &|held| held >= version), "{at} up");

            // Every version below this one: up to the key just under
            // this version's lowest.
            let under: Vec<String> = tree
                .stream_range(lowest(&format!("{kind}:"))..lowest(&at), &session)
                .map_ok(|entry| named(entry.key))
                .try_collect()
                .await?;
            let mut backwards: Vec<String> = tree
                .stream_range_reverse(lowest(&format!("{kind}:"))..lowest(&at), &session)
                .map_ok(|entry| named(entry.key))
                .try_collect()
                .await?;
            backwards.reverse();
            assert_eq!(under, backwards);
            let under: Vec<String> = under
                .into_iter()
                .filter(|name| version_of(kind, name).is_some())
                .collect();
            assert_eq!(under, expected(kind, &|held| held < version), "{at} below");
        }
        // The kind whole: its 18 definitions and nothing of a scheme
        // that begins with it or that it begins.
        let whole = walked(lowest(&format!("{kind}:"))..=highest(&format!("{kind}:"))).await?;
        let unread: Vec<&String> = whole
            .iter()
            .filter(|name| version_of(kind, name).is_none())
            .collect();
        assert_eq!(whole.len() - unread.len(), 18, "{kind}");
        assert_eq!(
            unread,
            match kind {
                "deduce" => vec!["deduce:A:unread"],
                _ => Vec::<&str>::new(),
            }
        );
    }
    Ok(())
}
