//! The merge of one fact against a model, over every state of three writes
//! (#1384): a write stands unless a side that had seen it withdrew it.
//!
//! Each side has seen some of the writes and withdrawn some of those, and
//! the two may share a sync base, any state both have been through. The
//! merge is the one a pull makes: the difference of one side from the base,
//! screened and integrated onto the other.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::{Blocks, test_catalog};
use dialog_search_tree::{Manifest, Prefetch};
use futures_util::StreamExt as _;

use super::{data_scope, history_scope, screen_data, screen_history};
use crate::history::{Cause, Claim, Context, Edition, Origin, Record, Version};
use crate::key::varkey::{build_key, parse_key};
use crate::tree::{Corpus, CorpusExt as _};
use crate::{
    ATTRIBUTE_KEY_TAG, ArchiveDelta, Datum, EntityKey, Fact, Key, State, VALUE_KEY_TAG, Value,
};

/// The keys of the claim at `key`, an entity-ordered key, at the entity,
/// attribute and value orderings.
fn orderings(key: &Key) -> anyhow::Result<[Key; 3]> {
    let mut parts = parse_key(key.as_ref()).ok_or_else(|| anyhow::anyhow!("the key parses"))?;
    parts.tag = ATTRIBUTE_KEY_TAG;
    let attribute = Key::from(build_key(&parts));
    parts.tag = VALUE_KEY_TAG;
    Ok([key.clone(), attribute, Key::from(build_key(&parts))])
}

/// How many writes of the fact there are.
const WRITES: usize = 3;

/// What a side knows of one write.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Known {
    Unseen,
    Standing,
    Withdrawn,
}
use Known::*;

/// What a side knows of every write.
type Side = [Known; WRITES];

/// Whose record withdraws a write: the base's, which both sides hold, or a
/// side's own.
#[derive(Clone, Copy, Debug)]
enum Author {
    Base = 10,
    Ours = 20,
    Theirs = 30,
}

/// The write numbered `index`.
fn write(index: usize) -> Version {
    Version::new(Origin::from([1 + index as u8; 32]), Edition::new(1))
}

/// The versions of the writes `side` knows as `known`.
fn writes(side: &Side, known: Known) -> Vec<Version> {
    (0..WRITES)
        .filter(|index| side[*index] == known)
        .map(write)
        .collect()
}

/// A retraction by `origin` that covers `versions`.
fn retraction(origin: u8, versions: Vec<Version>) -> anyhow::Result<(Key, State<Datum>)> {
    let record = Record::Retract(Claim {
        the: "item/size".parse()?,
        of: "item:1".parse()?,
        is: Value::String("large".into()),
        cause: Cause::new(versions),
    });
    let version = Version::new(Origin::from([origin; 32]), Edition::new(9));
    Ok(record.into_entry(&version, &Manifest::default()))
}

/// The key of the fact, and its entry with the writes `versions`.
fn entry(versions: &[Version]) -> anyhow::Result<(Key, State<Datum>)> {
    let fact = Fact {
        the: "item/size".parse()?,
        of: "item:1".parse()?,
        is: Value::String("large".into()),
        cause: None,
    };
    let mut datum = Datum::for_fact(&fact);
    datum.absorb_versions(versions);
    let key = EntityKey::from_fact(&fact, &Manifest::default()).into_key();
    Ok((key, State::Added(datum)))
}

/// The retractions `author` made between `from` and `to`: one for each
/// write, or one for all of them `together`.
fn withdrawn(
    from: &Side,
    to: &Side,
    author: Author,
    together: bool,
) -> anyhow::Result<Vec<(Key, State<Datum>)>> {
    let new: Vec<usize> = (0..WRITES)
        .filter(|index| to[*index] == Withdrawn && from[*index] != Withdrawn)
        .collect();
    if new.is_empty() {
        return Ok(Vec::new());
    }
    if together {
        let versions = new.into_iter().map(write).collect();
        return Ok(vec![retraction(author as u8 + 9, versions)?]);
    }
    new.into_iter()
        .map(|index| retraction(author as u8 + index as u8, vec![write(index)]))
        .collect()
}

/// A tree that holds what `side` knows, with `records` beside it.
async fn tree(
    side: &Side,
    records: Vec<(Key, State<Datum>)>,
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let mut entries = records;
    let standing = writes(side, Standing);
    if !standing.is_empty() {
        let (key, value) = entry(&standing)?;
        let keys = orderings(&key)?;
        entries.extend(keys.map(|key| (key, value.clone())));
    }
    let mut tree = Corpus::empty_in(test_catalog());
    let mut delta = ArchiveDelta::zero();
    tree.record(store, &mut delta, entries.into()).await?;
    delta.flush_into(store);
    Ok(tree)
}

/// `theirs` merged into `ours` from `base`, as a pull does it.
async fn merged(
    base: &Corpus,
    ours: &Corpus,
    seen: &Side,
    theirs: &Corpus,
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let mut context = Context::new();
    for index in (0..WRITES).filter(|index| seen[*index] != Unseen) {
        context.record(write(index));
    }
    let (history, data) = (history_scope(), data_scope());
    let changes =
        |scope| base.differentiate_within_with(theirs, scope, store, store, Prefetch::Eager);
    let screened = screen_history(changes(&history), ours.clone(), store.clone())
        .chain(screen_data(changes(&data), context));
    let mut delta = ArchiveDelta::zero();
    let merged = ours
        .edit()
        .integrate(screened, store)
        .await?
        .persist(delta.nodes())?;
    delta.flush_into(store);
    Ok(merged)
}

/// Every state a write can be in on both sides and in a base they share,
/// where a side never goes back on what it knew.
fn states() -> Vec<[Known; 3]> {
    let all = [Unseen, Standing, Withdrawn];
    let mut states = Vec::new();
    for ours in all {
        for theirs in all {
            for base in all {
                if base <= ours && base <= theirs {
                    states.push([base, ours, theirs]);
                }
            }
        }
    }
    states
}

#[dialog_common::test]
async fn a_write_stands_unless_a_side_that_had_seen_it_withdrew_it() -> anyhow::Result<()> {
    let states = states();
    let (key, _) = entry(&[write(0)])?;
    let mut tried = 0;
    for first in &states {
        for second in &states {
            for third in &states {
                let of = |side: usize| [first[side], second[side], third[side]];
                let (base, ours, theirs) = (of(0), of(1), of(2));
                let expected: Side = [0, 1, 2].map(|index| ours[index].max(theirs[index]));
                for shape in 0..4 {
                    let store = Blocks::new();
                    let shared = withdrawn(&[Unseen; WRITES], &base, Author::Base, false)?;
                    let own = |side, author, together| -> anyhow::Result<_> {
                        let mut records = shared.clone();
                        records.extend(withdrawn(&base, side, author, together)?);
                        Ok(records)
                    };
                    let our_records = own(&ours, Author::Ours, shape & 1 == 1)?;
                    let their_records = own(&theirs, Author::Theirs, shape & 2 == 2)?;
                    let base_tree = tree(&base, shared.clone(), &store).await?;
                    let our_tree = tree(&ours, our_records, &store).await?;
                    let their_tree = tree(&theirs, their_records, &store).await?;

                    let one = merged(&base_tree, &our_tree, &ours, &their_tree, &store).await?;
                    let other = merged(&base_tree, &their_tree, &theirs, &our_tree, &store).await?;
                    let again = merged(&base_tree, &one, &expected, &their_tree, &store).await?;
                    let standing = writes(&expected, Standing);
                    let held = match standing.is_empty() {
                        true => None,
                        false => Some(entry(&standing)?.1),
                    };
                    let case = format!("base {base:?}, ours {ours:?}, theirs {theirs:?}, {shape}");
                    assert_eq!(one.get(&key, &store).await?, held, "{case}");
                    assert_eq!(one.root(), other.root(), "the other way, {case}");
                    assert_eq!(one.root(), again.root(), "merged twice, {case}");
                    tried += 1;
                }
            }
        }
    }
    assert_eq!(tried, 14 * 14 * 14 * 4);
    Ok(())
}
