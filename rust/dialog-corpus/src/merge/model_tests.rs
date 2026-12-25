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

use super::{data_scope, history_scope, screen_data, screen_history, taken};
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

/// The two values of the cell every commit of the second model writes.
const VALUES: [&str; 2] = ["red", "blue"];

/// What a side knows of one commit that wrote both values: nothing, or for
/// each value whether the write stands.
type Commit = Option<[bool; 2]>;

/// What a side knows of the two commits.
type Tags = [Commit; 2];

/// The claim that the item is tagged `value`, by a record with this cause.
fn tag(value: usize, cause: Vec<Version>) -> anyhow::Result<Claim> {
    Ok(Claim {
        the: "item/tag".parse()?,
        of: "item:1".parse()?,
        is: Value::String(VALUES[value].into()),
        cause: Cause::new(cause),
    })
}

/// The version of the retraction of `value` by `author`.
fn retracted_by(author: Author, value: usize) -> Version {
    let origin = Origin::from([author as u8 + value as u8; 32]);
    Version::new(origin, Edition::new(9))
}

/// The commits that wrote `value` and stand in `tags`.
fn standing(tags: &Tags, value: usize) -> Vec<Version> {
    (0..2)
        .filter(|commit| tags[*commit].is_some_and(|writes| writes[value]))
        .map(write)
        .collect()
}

/// The records of the retractions between `from` and `to`, by `author`: one
/// a value, which names every write of it that went. Each has its
/// coverage record beside it.
fn untagged(from: &Tags, to: &Tags, author: Author) -> anyhow::Result<Vec<(Key, State<Datum>)>> {
    let mut entries = Vec::new();
    for value in 0..2 {
        let gone: Vec<Version> = (0..2)
            .filter(|commit| {
                to[*commit].is_some_and(|writes| !writes[value])
                    && from[*commit].is_none_or(|writes| writes[value])
            })
            .map(write)
            .collect();
        if !gone.is_empty() {
            let record = Record::Retract(tag(value, gone)?);
            let version = retracted_by(author, value);
            entries.extend(record.coverage_entry(&version));
            entries.push(record.into_entry(&version, &Manifest::default()));
        }
    }
    Ok(entries)
}

/// The fact of a tag.
fn tag_fact(value: usize) -> anyhow::Result<Fact> {
    let claim = tag(value, Vec::new())?;
    Ok(Fact {
        the: claim.the,
        of: claim.of,
        is: claim.is,
        cause: None,
    })
}

/// The key a tag stands at, entity first.
fn tag_key(value: usize) -> anyhow::Result<Key> {
    Ok(EntityKey::from_fact(&tag_fact(value)?, &Manifest::default()).into_key())
}

/// A tree that holds what a side knows: the tags that stand, the records of
/// the commits it has seen, and `retractions`.
async fn tagged(
    tags: &Tags,
    retractions: Vec<(Key, State<Datum>)>,
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let mut entries = retractions;
    for value in 0..2 {
        for commit in (0..2).filter(|commit| tags[*commit].is_some()) {
            let record = Record::Assert(tag(value, Vec::new())?);
            entries.push(record.into_entry(&write(commit), &Manifest::default()));
        }
        let versions = standing(tags, value);
        if !versions.is_empty() {
            let mut datum = Datum::for_fact(&tag_fact(value)?);
            datum.absorb_versions(&versions);
            let keys = orderings(&tag_key(value)?)?;
            entries.extend(keys.map(|key| (key, State::Added(datum.clone()))));
        }
    }
    let mut tree = Corpus::empty_in(test_catalog());
    let mut delta = ArchiveDelta::zero();
    tree.record(store, &mut delta, entries.into()).await?;
    delta.flush_into(store);
    Ok(tree)
}

/// Every state one commit of both values can be in on the base and on both
/// sides: a side has seen all of a commit or nothing of it, and never goes
/// back on what it knew.
fn commits() -> Vec<[Commit; 3]> {
    let known = [
        None,
        Some([true, true]),
        Some([true, false]),
        Some([false, true]),
        Some([false, false]),
    ];
    let follows = |base: Commit, side: Commit| match (base, side) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(base), Some(side)) => (0..2).all(|value| base[value] || !side[value]),
    };
    let mut states = Vec::new();
    for base in known {
        for ours in known {
            for theirs in known {
                if follows(base, ours) && follows(base, theirs) {
                    states.push([base, ours, theirs]);
                }
            }
        }
    }
    states
}

/// Two commits that each write both values of a cell, in every state: a
/// retraction takes out the value it retracts, and never the other one of
/// the same commit (#1419).
#[dialog_common::test]
async fn a_retraction_leaves_the_other_value_its_commit_wrote() -> anyhow::Result<()> {
    let states = commits();
    let mut tried = 0;
    for first in &states {
        for second in &states {
            let of = |side: usize| [first[side], second[side]];
            let (base, ours, theirs) = (of(0), of(1), of(2));
            let expected: Tags = [0, 1].map(|commit| match (ours[commit], theirs[commit]) {
                (Some(ours), Some(theirs)) => {
                    Some([0, 1].map(|value| ours[value] && theirs[value]))
                }
                (ours, theirs) => ours.or(theirs),
            });
            let store = Blocks::new();
            let shared = untagged(&[None; 2], &base, Author::Base)?;
            let own = |side, author| -> anyhow::Result<_> {
                let mut records = shared.clone();
                records.extend(untagged(&base, side, author)?);
                Ok(records)
            };
            let base_tree = tagged(&base, shared.clone(), &store).await?;
            let our_tree = tagged(&ours, own(&ours, Author::Ours)?, &store).await?;
            let their_tree = tagged(&theirs, own(&theirs, Author::Theirs)?, &store).await?;

            let one = merged(
                &base_tree,
                &our_tree,
                &tags_seen(&ours),
                &their_tree,
                &store,
            )
            .await?;
            let other = merged(
                &base_tree,
                &their_tree,
                &tags_seen(&theirs),
                &our_tree,
                &store,
            )
            .await?;
            let again =
                merged(&base_tree, &one, &tags_seen(&expected), &their_tree, &store).await?;
            let case = format!("base {base:?}, ours {ours:?}, theirs {theirs:?}");
            for (value, name) in VALUES.into_iter().enumerate() {
                let held = match one.get(&tag_key(value)?, &store).await? {
                    Some(State::Added(datum)) => datum.versions().copied().collect(),
                    _ => Vec::new(),
                };
                assert_eq!(held, standing(&expected, value), "{name}, {case}");
            }
            assert_eq!(one.root(), other.root(), "the other way, {case}");
            assert_eq!(one.root(), again.root(), "merged twice, {case}");
            tried += 1;
        }
    }
    assert_eq!(tried, 50 * 50);
    Ok(())
}

/// The commits a side has seen, as [`merged`] takes them.
fn tags_seen(tags: &Tags) -> Side {
    let seen = |commit: Commit| commit.map_or(Unseen, |_| Standing);
    [seen(tags[0]), seen(tags[1]), Unseen]
}

/// What a retraction of `red` takes of the values one commit wrote, where the
/// receiver holds `held` of them and `tree` answers for the history.
async fn taken_of(
    held: &Tags,
    retraction: &(Key, State<Datum>),
    tree: &Corpus,
    store: &Blocks,
) -> anyhow::Result<Vec<Key>> {
    let (key, State::Added(record)) = retraction else {
        anyhow::bail!("a retraction is a record");
    };
    let mut named = Vec::new();
    for value in 0..2 {
        let versions = standing(held, value);
        if !versions.is_empty() {
            let mut datum = Datum::for_fact(&tag_fact(value)?);
            datum.absorb_versions(&versions);
            assert!(record.names(&datum));
            named.push((tag_key(value)?, datum));
        }
    }
    let covered = taken((key, record), named, tree, store).await?;
    Ok(covered.into_iter().map(|covered| covered.key).collect())
}

/// Where the retracted value still stands at the commit a retraction names,
/// the receiver's cell says the commit wrote it: the history is not read, and
/// a merge waits for no round trip more. The tree given here holds no
/// history, so a rule that asked it would take `blue` out. Where the value
/// stands no more, the history is what keeps `blue`.
#[dialog_common::test]
async fn it_reads_no_history_where_the_retracted_value_stands() -> anyhow::Result<()> {
    let store = Blocks::default();
    let none = Corpus::empty_in(test_catalog());
    let wrote: Tags = [Some([true, true]), None];
    let without: Tags = [Some([false, true]), None];
    let retractions = untagged(&wrote, &without, Author::Ours)?;
    assert_eq!(retractions.len(), 2, "a record and its coverage record");
    let (red, blue) = (tag_key(0)?, tag_key(1)?);
    for retraction in &retractions {
        let taken = taken_of(&wrote, retraction, &none, &store).await?;
        assert_eq!(taken, vec![red.clone()], "nothing is asked of the history");
    }
    // The receiver retracted `red` itself, and holds `blue` alone.
    let history = tagged(&wrote, retractions.clone(), &store).await?;
    for retraction in &retractions {
        let taken = taken_of(&without, retraction, &history, &store).await?;
        assert!(taken.is_empty(), "the history says the commit wrote red");
        let taken = taken_of(&without, retraction, &none, &store).await?;
        assert_eq!(taken, vec![blue.clone()], "and here it was asked");
    }
    Ok(())
}
