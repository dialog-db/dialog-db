//! What a commit took out of a cell where it was made is what a merge takes
//! out of the cell anywhere else (#1419): of the values one commit wrote, a
//! replacement takes out the one it replaced and leaves the others.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use dialog_search_tree::helpers::{Blocks, canonical, test_subject};
use dialog_search_tree::{Change, Entry, Manifest, Prefetch};
use futures_util::{StreamExt as _, pin_mut, stream};

use super::{
    coverage_range, coverage_scope, covered_keys, data_scope, history_scope, screen_data,
    screen_history, surviving, taken,
};
use crate::history::named::{ClaimName, Named};
use crate::history::{Cause, Claim, Context, Edition, Origin, Record, Version};
use crate::key::varkey::{ValuePayload, build_key, parse_key};
use crate::tree::{Corpus, CorpusExt as _};
use crate::{
    ArchiveDelta, Cardinality, Datum, EntityKey, Fact, Instruction, Key, State, Value,
    ValueDataType,
};

/// The three values a cell is given.
#[derive(Clone, Copy, Debug)]
enum Cell {
    /// Three texts.
    Texts,
    /// Three values of three types, all of the same bytes.
    SameBytes,
    /// Three numbers, two of them of the same bytes.
    Numbers,
    /// Three numbers, of which a read through the type of whole numbers takes
    /// the first two for one.
    Rounded,
}
use Cell::*;

impl Cell {
    fn values(self) -> anyhow::Result<[Value; 3]> {
        Ok(match self {
            Texts => ["red", "blue", "green"].map(|text| Value::String(text.into())),
            SameBytes => [
                Value::String("id:a".into()),
                Value::Entity("id:a".parse()?),
                Value::Bytes(b"id:a".to_vec()),
            ],
            Numbers => [
                Value::SignedInt(-1),
                Value::UnsignedInt(u128::MAX),
                Value::Float(4.0),
            ],
            Rounded => [
                Value::UnsignedInt(4),
                Value::Float(4.3),
                Value::UnsignedInt(5),
            ],
        })
    }

    /// Every write to it that is tried.
    fn writes(self) -> Vec<Write> {
        let mut writes = EVERY.to_vec();
        if let Rounded = self {
            writes.extend([Through(0), Through(2)]);
        }
        writes
    }
}

/// How a merge reads what the other side took out.
#[derive(Clone, Copy, Debug)]
enum Read {
    /// By its history records.
    History,
    /// By the coverage records of both, as a graft does.
    Coverage,
}

/// One write to the cell, of a value by its place in [`Cell::values`].
#[derive(Clone, Copy, Debug)]
enum Write {
    Add(usize),
    Replace(usize),
    /// [`Replace`], of a number through the type of whole numbers.
    Through(usize),
    Retract(usize),
}
use Write::*;

/// Every write of a value as it is.
const EVERY: [Write; 9] = [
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

/// The values that stand, each with the commits it stands at.
type Held = BTreeSet<(usize, Version)>;

fn commit(origin: u8, edition: u64) -> Version {
    Version::new(Origin::from([origin; 32]), Edition::new(edition))
}

fn tag(cell: Cell, value: usize) -> anyhow::Result<Fact> {
    Ok(Fact {
        the: "item/tag".parse()?,
        of: "item:1".parse()?,
        is: cell.values()?[value].clone(),
    })
}

fn tag_key(cell: Cell, value: usize) -> anyhow::Result<Key> {
    Ok(EntityKey::from_fact(&tag(cell, value)?, &Manifest::default()).into_key())
}

/// `tree` with one commit of `writes` made to it.
async fn with(
    cell: Cell,
    tree: &Corpus,
    version: Version,
    writes: &[Write],
    store: &Blocks,
) -> anyhow::Result<Corpus> {
    let writes = writes
        .iter()
        .map(|write| {
            Ok(match write {
                Add(value) => Instruction::Assert(tag(cell, *value)?, Cardinality::Many),
                Replace(value) => Instruction::Assert(tag(cell, *value)?, Cardinality::One),
                Through(value) => {
                    Instruction::AssertThrough(tag(cell, *value)?, ValueDataType::UnsignedInt)
                }
                Retract(value) => Instruction::Retract(tag(cell, *value)?),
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

async fn held(cell: Cell, tree: &Corpus, store: &Blocks) -> anyhow::Result<Held> {
    let mut held = Held::new();
    for value in 0..3 {
        if let Some(State::Added(datum)) = tree.get(&tag_key(cell, value)?, store).await? {
            held.extend(datum.versions().map(|version| (value, *version)));
        }
    }
    Ok(held)
}

/// `theirs` merged into `ours`, which has seen the commits `seen`.
async fn merged(
    read: Read,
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
    let (history, coverage, data) = (history_scope(), coverage_scope(), data_scope());
    let changes =
        |scope| base.differentiate_within_with(theirs, scope, store, store, Prefetch::Eager);
    let news = screen_data(changes(&data), context);
    let mut edit = match read {
        Read::History => {
            let screened = screen_history(changes(&history), ours.clone(), store.clone());
            ours.edit().integrate(screened.chain(news), store).await?
        }
        Read::Coverage => {
            let all = changes(&history).chain(news);
            ours.edit().integrate(all, store).await?
        }
    };
    if let Read::Coverage = read {
        // As a graft repairs what it stitched, by the records of both sides.
        let mut covered = Vec::new();
        for side in [ours, theirs] {
            let records =
                base.differentiate_within_with(side, &coverage, store, store, Prefetch::Eager);
            pin_mut!(records);
            while let Some(record) = records.next().await {
                let Change::Add(record) = record? else {
                    continue;
                };
                let State::Added(datum) = record.value else {
                    continue;
                };
                let range = coverage_range(&record.key).expect("the record's cell reads");
                let mut named = Vec::new();
                {
                    let entries = edit.stream_range(range, store);
                    pin_mut!(entries);
                    while let Some(entry) = entries.next().await {
                        let entry = entry?;
                        if let State::Added(held) = entry.value
                            && datum.names(&held)
                        {
                            named.push((entry.key, held));
                        }
                    }
                }
                covered.extend(taken((&record.key, &datum), named, side, store).await?);
            }
        }
        for (key, left) in surviving(covered) {
            for key in covered_keys(&key).expect("the claim's key parses") {
                edit = match &left {
                    None => edit.delete(&key, store).await?,
                    Some(datum) => {
                        let entry = State::Added(datum.clone());
                        edit.insert(key, entry, store).await?
                    }
                };
            }
        }
    }
    let mut delta = ArchiveDelta::zero();
    let merged = edit.persist(delta.nodes())?;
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

/// Every commit of up to `most` writes, over a cell in which one commit wrote
/// several values and another may have written some of them too, merged with
/// what another replica did meanwhile, both ways.
async fn takes_out_what_the_commit_took_out(
    cell: Cell,
    read: Read,
    most: usize,
) -> anyhow::Result<()> {
    let every = cell.writes();
    let (first, second) = (commit(1, 1), commit(2, 1));
    let (ours, theirs) = (commit(3, 2), commit(4, 2));
    let seen = [first, second];
    let before: [[&[Write]; 2]; 4] = [
        [&[Add(0), Add(1)], &[]],
        [&[Add(0), Add(1), Add(2)], &[]],
        [&[Add(0), Add(1), Add(2)], &[Add(1)]],
        [&[Add(0), Add(1)], &[Add(1), Add(2)]],
    ];
    let mut tried = 0;
    for [one, two] in before {
        let store = Blocks::new();
        let base = with(cell, &Corpus::empty_in(test_subject()), first, one, &store).await?;
        let base = with(cell, &base, second, two, &store).await?;
        let stood = held(cell, &base, &store).await?;
        for writes in commits(&every, most) {
            let meanwhile: &[&[Write]] = match writes.len() {
                3 => &[&[]],
                _ => &[&[], &[Add(0)], &[Replace(2)], &[Retract(1)]],
            };
            let our_tree = with(cell, &base, ours, &writes, &store).await?;
            let we_hold = held(cell, &our_tree, &store).await?;
            for other in meanwhile {
                let their_tree = with(cell, &base, theirs, other, &store).await?;
                let they_hold = held(cell, &their_tree, &store).await?;
                // A write stands unless a side that had seen it took it out.
                let expected: Held = we_hold
                    .union(&they_hold)
                    .filter(|write| {
                        !stood.contains(write)
                            || (we_hold.contains(write) && they_hold.contains(write))
                    })
                    .copied()
                    .collect();
                let here = merged(read, &base, &our_tree, &seen, &their_tree, &store).await?;
                let there = merged(read, &base, &their_tree, &seen, &our_tree, &store).await?;
                let case = format!("{one:?}, {two:?}, then {writes:?} beside {other:?}");
                assert_eq!(held(cell, &here, &store).await?, expected, "here, {case}");
                assert_eq!(held(cell, &there, &store).await?, expected, "there, {case}");
                let roots = [
                    canonical(&here, &store).await?,
                    canonical(&there, &store).await?,
                ];
                assert_eq!(roots[0], roots[1], "one tree, {case}");
                tried += 1;
            }
        }
    }
    // Beside each commit of one or two writes four others are tried, beside
    // one of three none.
    let some = every.len();
    let of_three = if most == 3 { some.pow(3) } else { 0 };
    assert_eq!(tried, 4 * ((some + some.pow(2)) * 4 + of_three));
    Ok(())
}

#[dialog_common::test]
async fn a_merge_takes_out_what_the_commit_took_out() -> anyhow::Result<()> {
    takes_out_what_the_commit_took_out(Texts, Read::History, 3).await
}

/// The same of numbers, some written through their type: a write that finds
/// its number held already by another takes out nothing, there and here.
#[dialog_common::test]
async fn a_merge_takes_out_the_numbers_the_commit_took_out() -> anyhow::Result<()> {
    takes_out_what_the_commit_took_out(Rounded, Read::History, 3).await
}

/// The same where a merge reads the coverage records alone, and where values
/// of the cell have the same bytes and differ in their type.
#[dialog_common::test]
async fn a_merge_tells_values_of_the_same_bytes_apart() -> anyhow::Result<()> {
    for (cell, read) in [
        (Texts, Read::Coverage),
        (SameBytes, Read::History),
        (SameBytes, Read::Coverage),
        (Numbers, Read::History),
        (Numbers, Read::Coverage),
        (Rounded, Read::Coverage),
    ] {
        takes_out_what_the_commit_took_out(cell, read, 2).await?;
    }
    Ok(())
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
    let base = with(Texts, &empty, first, &[Add(0), Add(1)], &store).await?;
    // Bytes that are no text, spilled out of their key, and the key said to
    // be one of a text.
    let mut tree = base.clone();
    let mut delta = ArchiveDelta::zero();
    let bytes = Fact {
        is: Value::Bytes(vec![0xff; 4096]),
        ..tag(Texts, 0)?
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
    let base = with(Texts, &tree, second, &[Add(1)], &store).await?;

    let replaced = with(Texts, &base, ours, &[Replace(2)], &store).await?;
    assert_eq!(replaced.get(&unread, &store).await?, None);
    let left = held(Texts, &replaced, &store).await?;
    assert_eq!(left, Held::from([(0, first), (2, ours)]));
    let merged = merged(
        Read::History,
        &base,
        &base,
        &[first, second],
        &replaced,
        &store,
    )
    .await?;
    assert_eq!(held(Texts, &merged, &store).await?, left);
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
    let green = tag(Texts, 2)?;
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
    let tree = with(Texts, &empty, commit(1, 1), &wrote, &store).await?;
    let red = ClaimName::of(&tag_key(Texts, 0)?);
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
        let values: Vec<usize> = held(Texts, &merged, &store)
            .await?
            .into_iter()
            .map(|(value, _)| value)
            .collect();
        assert_eq!(values, left, "{slot:?}");
    }
    Ok(())
}

/// A coverage record as 0.5.0 stores it holds the hash of
/// the value and not its type. It parses, and a retraction takes out what it
/// did: every value of the cell with that hash, and no other.
#[dialog_common::test]
async fn a_coverage_record_without_a_type_is_told_by_its_hash() -> anyhow::Result<()> {
    for (cell, left) in [(Texts, vec![1, 2]), (SameBytes, vec![])] {
        let store = Blocks::new();
        let (first, second) = (commit(1, 1), commit(2, 2));
        let empty = Corpus::empty_in(test_subject());
        let base = with(cell, &empty, first, &[Add(0), Add(1), Add(2)], &store).await?;
        let tag = tag(cell, 0)?;
        let record = Record::Retract(Claim {
            the: tag.the,
            of: tag.of,
            is: tag.is,
            cause: Cause::new(vec![first]),
        });
        let (key, entry) = record
            .coverage_entry(&second, &Manifest::default())
            .ok_or_else(|| anyhow::anyhow!("the record covers"))?;
        let State::Added(datum) = entry else {
            anyhow::bail!("a record is an added entry");
        };
        let mut parts = parse_key(key.as_ref()).ok_or_else(|| anyhow::anyhow!("it parses"))?;
        let ValuePayload::Spilled { hash, .. } = &mut parts.value else {
            anyhow::bail!("a coverage key holds a hash");
        };
        *hash = cell.values()?[0].to_reference().to_vec();
        let key = Key::from(build_key(&parts));

        let mut named = Vec::new();
        for value in 0..3 {
            let claim = tag_key(cell, value)?;
            if let Some(State::Added(held)) = base.get(&claim, &store).await? {
                named.push((claim, held));
            }
        }
        assert_eq!(named.len(), 3);
        let gone: Vec<Key> = taken((&key, &datum), named, &base, &store)
            .await?
            .into_iter()
            .map(|covered| covered.key)
            .collect();
        for value in 0..3 {
            let stays = !gone.contains(&tag_key(cell, value)?);
            assert_eq!(stays, left.contains(&value), "{cell:?}, {value}");
        }
    }
    Ok(())
}
