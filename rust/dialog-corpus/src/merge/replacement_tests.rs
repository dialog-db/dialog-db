//! What a commit took out of a cell where it was made is what a merge takes
//! out of the cell anywhere else (#1419): of the values one commit wrote, a
//! replacement takes out the one it replaced and leaves the others.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use dialog_search_tree::helpers::{Blocks, canonical, test_subject};
use dialog_search_tree::{Change, Entry, Manifest, Prefetch};
use futures_util::{StreamExt as _, stream};

use super::{covered_keys, data_scope, history_scope, screen_data, screen_history};
use crate::history::named::{ClaimName, Named};
use crate::history::{Cause, Claim, Context, Edition, Origin, Record, Version};
use crate::key::varkey::{build_key, parse_key};
use crate::tree::{Corpus, CorpusExt as _};
use crate::{
    ArchiveDelta, Cardinality, Datum, EntityKey, Fact, Instruction, Key, State, Value,
    ValueDataType,
};

/// The values of the cell: three texts, and three numbers, of which a read
/// through the type of whole numbers takes the first two for one.
fn values() -> [Value; 6] {
    [
        Value::String("red".into()),
        Value::String("blue".into()),
        Value::String("green".into()),
        Value::UnsignedInt(4),
        Value::Float(4.3),
        Value::UnsignedInt(5),
    ]
}

/// One write to the cell, of a value by its place in [`values`].
#[derive(Clone, Copy, Debug)]
enum Write {
    Add(usize),
    Replace(usize),
    /// [`Replace`], of a number through the type of whole numbers.
    Through(usize),
    Retract(usize),
}
use Write::*;

/// Every write of a text.
const TEXTS: [Write; 9] = [
    Add(0),
    Add(1),
    Add(2),
    Replace(0),
    Replace(1),
    Replace(2),
    Retract(0),
    Retract(1),
    Retract(2),
];

/// Every write of a number.
const NUMBERS: [Write; 11] = [
    Add(3),
    Add(4),
    Add(5),
    Replace(3),
    Replace(4),
    Replace(5),
    Through(3),
    Through(5),
    Retract(3),
    Retract(4),
    Retract(5),
];

/// The values that stand, each with the commits it stands at.
type Held = BTreeSet<(usize, Version)>;

fn commit(origin: u8, edition: u64) -> Version {
    Version::new(Origin::from([origin; 32]), Edition::new(edition))
}

fn tag(value: usize) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: "item/tag".parse()?,
        of: "item:1".parse()?,
        is: values()[value].clone(),
    })
}

fn tag_key(value: usize) -> anyhow::Result<Key> {
    Ok(EntityKey::from_fact(&tag(value)?, &Manifest::default()).into_key())
}

/// `tree` with one commit of `writes` made to it.
async fn with(
    tree: &Corpus,
    version: Version,
    writes: &[Write],
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let writes = writes
        .iter()
        .map(|write| {
            Ok(match write {
                Add(value) => Instruction::Assert(tag(*value)?, Cardinality::Many),
                Replace(value) => Instruction::Assert(tag(*value)?, Cardinality::One),
                Through(value) => {
                    Instruction::AssertThrough(tag(*value)?, ValueDataType::UnsignedInt)
                }
                Retract(value) => Instruction::Retract(tag(*value)?),
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut tree = tree.clone();
    let mut delta = ArchiveDelta::zero();
    tree.apply_versioned(store, &mut delta, Some(version), stream::iter(writes))
        .await?;
    delta.flush_into(store);
    Ok(tree)
}

async fn held(tree: &Corpus, store: &Blocks) -> anyhow::Result<Held> {
    let mut held = Held::new();
    for value in 0..values().len() {
        if let Some(State::Added(datum)) = tree.get(&tag_key(value)?, store).await? {
            held.extend(datum.versions().map(|version| (value, *version)));
        }
    }
    Ok(held)
}

/// `theirs` merged into `ours`, which has seen the commits `seen`.
async fn merged(
    base: &Corpus,
    ours: &Corpus,
    seen: &[Version],
    theirs: &Corpus,
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let mut context = Context::new();
    for version in seen {
        context.record(*version);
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

/// Every commit of up to `most` writes, each one of `every`.
fn commits(every: &[Write], most: usize) -> Vec<Vec<Write>> {
    let mut all: Vec<Vec<Write>> = vec![Vec::new()];
    let mut from = 0;
    for _ in 0..most {
        let until = all.len();
        for at in from..until {
            for write in every {
                let mut longer = all[at].clone();
                longer.push(*write);
                all.push(longer);
            }
        }
        from = until;
    }
    all.split_off(1)
}

/// Every commit of up to three writes, over a cell in which one commit wrote
/// several values and another may have written some of them too, merged with
/// what another replica did meanwhile, both ways.
async fn merges_what_was_taken_out(every: &[Write], from: usize) -> anyhow::Result<()> {
    let (red, blue, green) = (from, from + 1, from + 2);
    let (first, second) = (commit(1, 1), commit(2, 1));
    let (ours, theirs) = (commit(3, 2), commit(4, 2));
    let seen = [first, second];
    let before: [[&[Write]; 2]; 4] = [
        [&[Add(red), Add(blue)], &[]],
        [&[Add(red), Add(blue), Add(green)], &[]],
        [&[Add(red), Add(blue), Add(green)], &[Add(blue)]],
        [&[Add(red), Add(blue)], &[Add(blue), Add(green)]],
    ];
    let mut tried = 0;
    for [one, two] in before {
        let store = Blocks::new();
        let base = with(&Corpus::empty_in(test_subject()), first, one, &store).await?;
        let base = with(&base, second, two, &store).await?;
        let stood = held(&base, &store).await?;
        for writes in commits(every, 3) {
            let meanwhile: &[&[Write]] = match writes.len() {
                3 => &[&[]],
                _ => &[&[], &[Add(red)], &[Replace(green)], &[Retract(blue)]],
            };
            let our_tree = with(&base, ours, &writes, &store).await?;
            let we_hold = held(&our_tree, &store).await?;
            for other in meanwhile {
                let their_tree = with(&base, theirs, other, &store).await?;
                let they_hold = held(&their_tree, &store).await?;
                // A write stands unless a side that had seen it took it out.
                let expected: Held = we_hold
                    .union(&they_hold)
                    .filter(|write| {
                        !stood.contains(write)
                            || (we_hold.contains(write) && they_hold.contains(write))
                    })
                    .copied()
                    .collect();
                let here = merged(&base, &our_tree, &seen, &their_tree, &store).await?;
                let there = merged(&base, &their_tree, &seen, &our_tree, &store).await?;
                let case = format!("{one:?}, {two:?}, then {writes:?} beside {other:?}");
                assert_eq!(held(&here, &store).await?, expected, "here, {case}");
                assert_eq!(held(&there, &store).await?, expected, "there, {case}");
                let roots = [
                    canonical(&here, &store).await?,
                    canonical(&there, &store).await?,
                ];
                assert_eq!(roots[0], roots[1], "one tree, {case}");
                tried += 1;
            }
        }
    }
    let some = every.len();
    assert_eq!(tried, 4 * ((some + some * some) * 4 + some * some * some));
    Ok(())
}

#[dialog_common::test]
async fn a_merge_takes_out_what_the_commit_took_out() -> anyhow::Result<()> {
    merges_what_was_taken_out(&TEXTS, 0).await
}

/// The same of numbers, some written through their type: a write that finds
/// its number held already by another takes out nothing, there and here.
#[dialog_common::test]
async fn a_merge_takes_out_the_numbers_the_commit_took_out() -> anyhow::Result<()> {
    merges_what_was_taken_out(&NUMBERS, 3).await
}

/// A write that replaces a value and, with it, a claim this release cannot
/// read takes out two. Its record has room to name one, so the commit retracts
/// each, and a merge takes out both and leaves the third value the same
/// commit wrote.
#[dialog_common::test]
async fn a_replacement_that_evicts_an_unread_claim_takes_out_the_two() -> anyhow::Result<()> {
    let store = Blocks::new();
    let (first, second, ours) = (commit(1, 1), commit(2, 2), commit(3, 3));
    let empty = Corpus::empty_in(test_subject());
    let base = with(&empty, first, &[Add(0), Add(1)], &store).await?;
    // Bytes that are no text, spilled out of their key, and the key said to
    // be one of a text.
    let mut tree = base.clone();
    let mut delta = ArchiveDelta::zero();
    let bytes = Fact {
        is: Value::Bytes(vec![0xff; 4096]),
        ..tag(0)?
    };
    let stored = EntityKey::from_fact(&bytes, &Manifest::default()).into_key();
    let write = Instruction::Assert(bytes, Cardinality::Many);
    tree.apply_versioned(&store, &mut delta, Some(first), stream::iter([write]))
        .await?;
    delta.flush_into(&store);
    let mut parts = parse_key(stored.as_ref()).ok_or_else(|| anyhow::anyhow!("the key parses"))?;
    parts.value_type = ValueDataType::String;
    let unread = Key::from(build_key(&parts));
    let mut datum = Datum::default();
    datum.version = Some(first);
    let keys = covered_keys(&unread).ok_or_else(|| anyhow::anyhow!("the key parses"))?;
    let entries: Vec<_> = keys
        .into_iter()
        .map(|key| (key, State::Added(datum.clone())))
        .collect();
    let mut delta = ArchiveDelta::zero();
    tree.record(&store, &mut delta, entries.into()).await?;
    delta.flush_into(&store);
    // `blue` stands at a later write too, so it is the one replaced.
    let base = with(&tree, second, &[Add(1)], &store).await?;

    let replaced = with(&base, ours, &[Replace(2)], &store).await?;
    assert_eq!(replaced.get(&unread, &store).await?, None);
    let left = held(&replaced, &store).await?;
    assert_eq!(left, Held::from([(0, first), (2, ours)]));
    let merged = merged(&base, &base, &[first, second], &replaced, &store).await?;
    assert_eq!(held(&merged, &store).await?, left);
    assert_eq!(merged.get(&unread, &store).await?, None);
    assert_eq!(
        canonical(&merged, &store).await?,
        canonical(&replaced, &store).await?
    );
    Ok(())
}

/// The record of the assertion of `green` that names the commit which wrote
/// the three values, with these bytes in the slot for what it takes out.
fn replacement(slot: Option<[u8; 32]>) -> anyhow::Result<Entry<Key, State<Datum>>> {
    let green = tag(2)?;
    let record = Record::Assert(Claim {
        the: green.the,
        of: green.of,
        is: green.is,
        cause: Cause::new(vec![commit(1, 1)]),
    });
    let (key, value) = record.into_entry(&commit(3, 2), &Manifest::default());
    let State::Added(datum) = value else {
        anyhow::bail!("a record is an added entry");
    };
    // As an entry of any release is read: the slot is `cause` on the wire.
    let mut stored = serde_json::to_value(datum)?;
    stored["cause"] = serde_json::to_value(slot)?;
    Ok(Entry::new(
        key,
        State::Added(serde_json::from_value(stored)?),
    ))
}

/// A record that says which value it replaced takes out that one, and those
/// of its own value only when it says so. One that does not, as an older
/// release writes it, and one that says it in a form this release does not
/// know, take out all the commit wrote, as they always did.
#[dialog_common::test]
async fn a_record_that_names_no_claim_takes_out_all_at_its_versions() -> anyhow::Result<()> {
    let store = Blocks::new();
    let wrote = [Add(0), Add(1), Add(2)];
    let empty = Corpus::empty_in(test_subject());
    let tree = with(&empty, commit(1, 1), &wrote, &store).await?;
    let red = ClaimName::of(&tag_key(0)?);
    assert!(red.is_some());
    let named = |own, other: Option<ClaimName>| {
        let beside = other.is_some();
        Some(Named { own, other, beside }.to_bytes())
    };
    let mut unknown = Named::default().to_bytes();
    unknown[0] |= 1 << 7;
    for (slot, left) in [
        (named(false, red), vec![1, 2]),
        (named(true, red), vec![1]),
        (named(true, None), vec![0, 1]),
        (named(false, None), vec![0, 1, 2]),
        (None, vec![]),
        (Some(unknown), vec![]),
        (Some([0; 32]), vec![]),
    ] {
        let incoming = stream::iter([Ok(Change::Add(replacement(slot)?))]);
        let screened = screen_history(incoming, tree.clone(), store.clone());
        let mut delta = ArchiveDelta::zero();
        let merged = tree
            .edit()
            .integrate(screened, &store)
            .await?
            .persist(delta.nodes())?;
        delta.flush_into(&store);
        let values: Vec<usize> = held(&merged, &store)
            .await?
            .into_iter()
            .map(|(value, _)| value)
            .collect();
        assert_eq!(values, left, "{slot:?}");
    }
    Ok(())
}
