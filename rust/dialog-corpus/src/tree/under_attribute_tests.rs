//! A scan of a range of values under one attribute reads past the facts of
//! the others: it finds every row, and reads no block that holds only theirs.

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::cmp::Ordering::{self, Equal, Greater, Less};

use dialog_search_tree::helpers::{Holding, test_subject};
use dialog_search_tree::{Manifest, PersistentTree, Relevance as _};
use futures_util::{TryStreamExt as _, stream};

use super::{Corpus, CorpusExt as _, UnderAttribute, spill_cache};
use crate::helpers::CountingBlocks;
use crate::key::fact_index_keys;
use crate::selector::Constrained;
use crate::{ArchiveDelta, Cardinality, Fact, Instruction, NUMBER_BAND, Selector, Value};

fn fact(the: &str, of: usize, is: Value) -> anyhow::Result<Fact> {
    let of = (of as u32).wrapping_mul(2_654_435_761);
    Ok(Fact {
        the: the.parse()?,
        of: format!("id:{of:08x}").parse()?,
        is,
    })
}

/// A tree of `batches`, each applied on its own, so that the later ones are
/// still buffered above the leaves they belong to.
async fn tree(
    value_encoding: u32,
    batches: Vec<Vec<Instruction>>,
) -> anyhow::Result<(Corpus, CountingBlocks)> {
    let store = CountingBlocks::new();
    let manifest = Manifest {
        value_encoding,
        ..Manifest::default()
    };
    let mut tree: Corpus = PersistentTree::empty_with_manifest(test_subject(), manifest);
    for batch in batches {
        let mut delta = ArchiveDelta::zero();
        tree.apply(&store, &mut delta, stream::iter(batch)).await?;
        store.flush(&mut delta);
    }
    Ok((tree, store))
}

fn assert(fact: Fact) -> Instruction {
    Instruction::Assert(fact, Cardinality::Many)
}

/// `4 <= value < 5`, across the number types.
fn fours(the: &str) -> anyhow::Result<Selector<Constrained>> {
    Ok(Selector::new()
        .the(the.parse()?)
        .is_at_least(Value::UnsignedInt(4))
        .is_less_than(Value::UnsignedInt(5))
        .across_numbers())
}

/// What a scan of `selector` finds, on a handle whose node cache is cold,
/// and how many blocks it reads.
async fn scanned(
    tree: &Corpus,
    store: &CountingBlocks,
    selector: Selector<Constrained>,
) -> anyhow::Result<(Vec<Fact>, usize)> {
    store.reset();
    let cold = Corpus::at(test_subject(), tree.root().clone());
    let rows: Vec<Fact> = cold
        .scan_owned(store.clone(), spill_cache(), selector.clone())
        .try_collect()
        .await?;
    let reads = store.reads();

    // The same whether or not the reader says that it takes every row, where
    // what is read is kept.
    let mut kept = Vec::new();
    for selector in [selector.clone(), selector.clone().taken_whole()] {
        store.reset();
        let cold = Corpus::at(test_subject(), tree.root().clone());
        let found: Vec<Fact> = cold
            .scan_owned(Holding::new(store), spill_cache(), selector)
            .try_collect()
            .await?;
        assert_eq!(found, rows);
        kept.push(store.reads());
    }
    assert_eq!(
        kept[1], kept[0],
        "taken whole, a scan reads the same blocks"
    );

    let cold = Corpus::at(test_subject(), tree.root().clone());
    let reverse: Vec<_> = cold
        .scan_reverse(store.clone(), spill_cache(), selector)
        .try_collect()
        .await?;
    let mut reverse: Vec<Fact> = reverse
        .into_iter()
        .map(|view| view.to_owned())
        .collect::<Result<_, _>>()?;
    reverse.reverse();
    assert_eq!(
        reverse, rows,
        "the reverse scan is the forward scan reversed"
    );
    Ok((rows, reads))
}

/// Every value and attribute beside one another, some of them written, or
/// taken back, after the rest: each scan finds what a look at every fact does.
#[dialog_common::test]
async fn it_finds_every_row_among_other_attributes() -> anyhow::Result<()> {
    let attributes = ["a/a", "m/l", "m/m", "m/ma", "m/n", "z/z"];
    let mut held = Vec::new();
    for number in 0..9_000 {
        let the = attributes[number % attributes.len()];
        let is = match number % 7 {
            0..=2 => Value::UnsignedInt(4),
            3 => Value::Float(4.0 + (number % 1000) as f64 / 1000.0),
            4 => Value::UnsignedInt(5),
            5 => Value::SignedInt(-(number as i128 % 3)),
            _ => Value::String(["open", "done"][number % 2].into()),
        };
        held.push(fact(the, number, is)?);
    }
    let (first, late) = held.split_at(8_800);
    let taken: Vec<Fact> = first.iter().step_by(90).cloned().collect();
    let batches = vec![
        first.iter().cloned().map(assert).collect(),
        late.iter().cloned().map(assert).collect(),
        taken.iter().cloned().map(Instruction::Retract).collect(),
    ];
    held.retain(|fact| !taken.contains(fact));

    let key = |fact: &Fact| format!("{fact:?}");
    for encoding in [NUMBER_BAND, 0] {
        let (tree, store) = tree(encoding, batches.clone()).await?;
        for the in attributes.into_iter().chain(["m/none"]) {
            let text = Selector::new()
                .the(the.parse()?)
                .is_at_least(Value::String("done".into()))
                .is_less_than(Value::String("p".into()));
            let begun = Selector::new().the(the.parse()?).is_starting_with("do");
            let selectors = [(fours(the)?, "four"), (text, "text"), (begun, "begun")];
            for (selector, asked) in selectors {
                let (rows, _) = scanned(&tree, &store, selector).await?;
                let mut rows: Vec<String> = rows.iter().map(key).collect();
                let mut expected: Vec<String> = held
                    .iter()
                    .filter(|fact| fact.the.to_string() == the)
                    .filter(|fact| match (&fact.is, asked) {
                        // Keyed by type, a scan across numbers is one of the
                        // whole attribute, met by its reader.
                        (Value::String(_), "four") => encoding != NUMBER_BAND,
                        (_, "four") if encoding != NUMBER_BAND => true,
                        (Value::UnsignedInt(number), "four") => *number == 4,
                        (Value::Float(number), "four") => (4.0..5.0).contains(number),
                        (Value::String(_), "text") => true,
                        (Value::String(text), "begun") => text == "done",
                        _ => false,
                    })
                    .map(|fact| {
                        // The band reads a whole float back as a natural.
                        let mut fact = fact.clone();
                        if let Value::Float(number) = fact.is
                            && number == 4.0
                            && encoding == NUMBER_BAND
                        {
                            fact.is = Value::UnsignedInt(4);
                        }
                        key(&fact)
                    })
                    .collect();
                rows.sort();
                expected.sort();
                assert_eq!(rows.len(), expected.len(), "{the} {asked} {encoding}");
                assert_eq!(rows, expected, "{the} {asked} {encoding}");
            }
        }
    }
    Ok(())
}

/// The blocks a scan reads follow from its own rows: 12,000 facts of the
/// same number in another attribute, sorted before it or after, add a level
/// of the tree and the edges of their run, and none of their leaves.
#[dialog_common::test]
async fn it_reads_no_block_of_another_attribute() -> anyhow::Result<()> {
    let mut reads = Vec::new();
    for beside in [None, Some("a/a"), Some("z/z")] {
        let mut facts = Vec::new();
        for number in 0..5_000 {
            let is = Value::UnsignedInt(if number == 7 { 4 } else { number as u128 + 100 });
            facts.push(fact("m/m", number, is)?);
        }
        for number in 0..12_000 {
            if let Some(the) = beside {
                facts.push(fact(the, number, Value::UnsignedInt(4))?);
            }
        }
        let (tree, store) =
            tree(NUMBER_BAND, vec![facts.into_iter().map(assert).collect()]).await?;
        let (rows, read) = scanned(&tree, &store, fours("m/m")?).await?;
        assert_eq!(rows.len(), 1, "beside {beside:?}");
        reads.push(read);
        if let Some(the) = beside {
            let (rows, all) = scanned(&tree, &store, fours(the)?).await?;
            assert_eq!(rows.len(), 12_000);
            assert!(all > 10, "the run of {the} is many blocks: {all}");
        }
    }
    assert!(
        reads.iter().all(|read| *read <= reads[0] + 3),
        "blocks read beside nothing, before and after: {reads:?}"
    );
    Ok(())
}

/// What is passed over is proven to hold nothing: where the ends of a span
/// lie in two values, are cut short, or are not told, it is read.
#[dialog_common::test]
fn it_passes_over_only_what_holds_nothing() -> anyhow::Result<()> {
    let manifest = Manifest {
        value_encoding: NUMBER_BAND,
        ..Manifest::default()
    };
    let key = |the: &str, is: Value| -> anyhow::Result<Vec<u8>> {
        let [_, _, key] = <[_; 3]>::from(fact_index_keys(&fact(the, 1, is)?, &manifest));
        Ok(key.as_ref().to_vec())
    };
    let four = || Value::UnsignedInt(4);
    let sought = UnderAttribute::of(&fours("m/m")?);
    let (l, m, ma, n) = (
        key("m/l", four())?,
        key("m/m", four())?,
        key("m/ma", four())?,
        key("m/n", four())?,
    );
    let holds = |from: &[u8], to: &[u8]| sought.may_hold(Some(from), Some(to));

    assert!(!holds(&ma, &n), "after it");
    assert!(!holds(&key("a/a", four())?, &l), "before it");
    assert!(holds(&l, &m), "the span ends within its facts");
    assert!(holds(&m, &ma), "the span begins within its facts");
    assert!(holds(&l, &n), "it lies between");
    assert!(holds(&n, &key("a/a", Value::Float(4.5))?), "two values");
    assert!(holds(&n[..2], &n), "cut short");
    assert!(sought.may_hold(None, Some(&l)) && sought.may_hold(Some(&n), None));

    let whole = UnderAttribute::of(&Selector::new().the("m/m".parse()?));
    assert!(!whole.selects() && whole.may_hold(Some(&ma), Some(&n)));
    Ok(())
}

/// A text that goes on past a zero byte begins, in its key, as the one that
/// ends there does, and is another value: a subtree from the one to the other
/// holds what lies between.
#[dialog_common::test]
async fn it_finds_a_text_that_goes_on_past_a_zero() -> anyhow::Result<()> {
    let mut facts = Vec::new();
    for number in 0..4_000 {
        facts.push(fact("n/n", number, Value::String("ab".into()))?);
        facts.push(fact("z/z", number, Value::String("ab\0d".into()))?);
    }
    for number in 0..3 {
        facts.push(fact("m/m", number, Value::String("ab\0c".into()))?);
    }
    let (tree, store) = tree(NUMBER_BAND, vec![facts.into_iter().map(assert).collect()]).await?;
    let asked = Selector::new()
        .the("m/m".parse()?)
        .is_at_least(Value::String("a".into()))
        .is_less_than(Value::String("b".into()));
    assert_eq!(scanned(&tree, &store, asked).await?.0.len(), 3);
    Ok(())
}

/// Numbers that look random, the same for one seed.
struct Random(u64);

impl Random {
    fn below(&mut self, most: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % most as u64) as usize
    }
}

/// Over random trees of texts, bytes and numbers, a range read under an
/// attribute answers what the range read under every attribute, which passes
/// over nothing, holds of it.
#[dialog_common::test]
async fn it_answers_as_a_read_that_passes_over_nothing() -> anyhow::Result<()> {
    let attributes = ["a/a", "m/l", "m/m", "m/ma", "m/n", "z/z"];
    let mut found = 0;
    for seed in 1..=24u64 {
        let mut random = Random(seed * 7_919);
        let kind = seed as usize % 4;
        let value = |random: &mut Random| -> anyhow::Result<Value> {
            let mut text = |letters: &[char]| -> String {
                (0..random.below(4))
                    .map(|_| letters[random.below(letters.len())])
                    .collect()
            };
            Ok(match kind {
                0 => Value::String(text(&['a', 'b', 'c'])),
                1 => Value::String(text(&['\0', '\u{1}', 'b'])),
                2 => Value::Bytes(
                    text(&['\0', '\u{1}', 'b'])
                        .bytes()
                        .map(|b| if b == b'b' { 255 } else { b })
                        .collect(),
                ),
                _ => match random.below(3) {
                    0 => Value::UnsignedInt(random.below(300) as u128 / 40),
                    1 => Value::SignedInt(-(random.below(300) as i128 / 40)),
                    _ => Value::Float(random.below(300) as f64 / 40.0),
                },
            })
        };
        let mut held = Vec::new();
        for number in 0..6_000 {
            // Some attributes hold little.
            let the = attributes[match random.below(40) {
                0 => 2,
                1 => 4,
                n => [0, 1, 3, 5][n % 4],
            }];
            held.push(fact(the, number, value(&mut random)?)?);
        }
        let (first, late) = held.split_at(5_700);
        let batches = vec![
            first.iter().cloned().map(assert).collect(),
            late.iter().cloned().map(assert).collect(),
            first
                .iter()
                .step_by(31)
                .cloned()
                .map(Instruction::Retract)
                .collect(),
        ];
        let (tree, store) = tree(NUMBER_BAND, batches).await?;
        for _ in 0..60 {
            let the = attributes[random.below(6)];
            let (low, high, form) = (value(&mut random)?, value(&mut random)?, random.below(5));
            let ranged = |selector: Selector<Constrained>| {
                let selector = match form {
                    0 => selector.is_at_least(low.clone()).is_less_than(high.clone()),
                    1 => selector
                        .is_greater_than(low.clone())
                        .is_at_most(high.clone()),
                    2 => selector.is_at_least(low.clone()),
                    3 => selector.is_at_most(high.clone()),
                    _ => selector.is_at_least(low.clone()).is_at_most(high.clone()),
                };
                if kind == 3 {
                    selector.across_numbers()
                } else {
                    selector
                }
            };
            let (rows, _) =
                scanned(&tree, &store, ranged(Selector::new().the(the.parse()?))).await?;
            let cold = Corpus::at(test_subject(), tree.root().clone());
            let all: Vec<Fact> = cold
                .scan_owned(
                    store.clone(),
                    spill_cache(),
                    ranged(Selector::new().the_starting_with("")),
                )
                .try_collect()
                .await?;
            let all: Vec<Fact> = all
                .into_iter()
                .filter(|fact| fact.the.to_string() == the)
                .collect();
            found += all.len();
            assert!(
                rows == all,
                "seed {seed}, {the}, form {form} of {low:?} and {high:?}: {} of {} rows",
                rows.len(),
                all.len()
            );
        }
    }
    assert!(found > 100_000, "the ranges hold rows: {found}");
    Ok(())
}

/// Over random trees, some of texts, bytes and numbers together, a range read
/// under an attribute answers what the whole attribute holds of it, compared
/// here: a fault in a range, and not in what it passes over alone, shows too.
#[dialog_common::test]
async fn it_answers_as_the_whole_attribute_compared_here() -> anyhow::Result<()> {
    fn order(a: &Value, b: &Value) -> Option<Ordering> {
        let number = |v: &Value| match v {
            Value::UnsignedInt(n) => Some(*n as f64),
            Value::SignedInt(n) => Some(*n as f64),
            Value::Float(n) => Some(*n),
            _ => None,
        };
        match (a, b) {
            (Value::String(a), Value::String(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
            (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
            _ => number(a)?.partial_cmp(&number(b)?),
        }
    }
    let attributes = ["a/a", "m/l", "m/m", "m/ma", "m/n", "z/z"];
    let mut found = 0;
    for seed in 101..=116u64 {
        let mut random = Random(seed * 104_729);
        let mixed = seed % 4 == 0;
        let of_kind = |random: &mut Random, kind: usize| -> Value {
            let mut text = |letters: &[char]| -> String {
                (0..random.below(5))
                    .map(|_| letters[random.below(letters.len())])
                    .collect()
            };
            match kind {
                0 => Value::String(text(&['a', 'b', 'é'])),
                1 => Value::String(text(&['\0', '\u{1}', 'b'])),
                2 => Value::Bytes(
                    text(&['\0', '\u{1}', 'b'])
                        .bytes()
                        .map(|b| if b == b'b' { 255 } else { b })
                        .collect(),
                ),
                _ => match random.below(3) {
                    0 => Value::UnsignedInt(random.below(300) as u128 / 40),
                    1 => Value::SignedInt(-(random.below(300) as i128 / 40)),
                    _ => Value::Float(random.below(600) as f64 / 40.0 - 7.5),
                },
            }
        };
        let pick = |random: &mut Random| match mixed {
            true => random.below(4),
            false => seed as usize % 4,
        };
        let mut held = Vec::new();
        for number in 0..6_000 {
            let the = attributes[match random.below(40) {
                0 => 2,
                1 => 4,
                n => [0, 1, 3, 5][n % 4],
            }];
            let kind = pick(&mut random);
            held.push(fact(the, number, of_kind(&mut random, kind))?);
        }
        let (first, late) = held.split_at(5_700);
        let batches = vec![
            first.iter().cloned().map(assert).collect(),
            late.iter().cloned().map(assert).collect(),
            first
                .iter()
                .step_by(31)
                .cloned()
                .map(Instruction::Retract)
                .collect(),
        ];
        let (tree, store) = tree(NUMBER_BAND, batches).await?;
        for _ in 0..60 {
            let the = attributes[random.below(6)];
            let kind = pick(&mut random);
            let (low, high, form) = (
                of_kind(&mut random, kind),
                of_kind(&mut random, kind),
                random.below(5),
            );
            let base = Selector::new().the(the.parse()?);
            let asked = match form {
                0 => base.is_at_least(low.clone()).is_less_than(high.clone()),
                1 => base.is_greater_than(low.clone()).is_at_most(high.clone()),
                2 => base.is_at_least(low.clone()),
                3 => base.is_at_most(high.clone()),
                _ => base.is_greater_than(low.clone()).is_less_than(high.clone()),
            };
            let asked = if kind == 3 {
                asked.across_numbers()
            } else {
                asked
            };
            let (rows, _) = scanned(&tree, &store, asked).await?;
            let cold = Corpus::at(test_subject(), tree.root().clone());
            let whole: Vec<Fact> = cold
                .scan_owned(
                    store.clone(),
                    spill_cache(),
                    Selector::new().the(the.parse()?),
                )
                .try_collect()
                .await?;
            let mut expected: Vec<String> = whole
                .iter()
                .filter(|fact| {
                    let (l, h) = (order(&fact.is, &low), order(&fact.is, &high));
                    match form {
                        0 => matches!(l, Some(Greater | Equal)) && h == Some(Less),
                        1 => l == Some(Greater) && matches!(h, Some(Less | Equal)),
                        2 => matches!(l, Some(Greater | Equal)),
                        3 => matches!(h, Some(Less | Equal)),
                        _ => l == Some(Greater) && h == Some(Less),
                    }
                })
                .map(|fact| format!("{fact:?}"))
                .collect();
            let mut rows: Vec<String> = rows.iter().map(|fact| format!("{fact:?}")).collect();
            rows.sort();
            expected.sort();
            found += expected.len();
            assert!(
                rows == expected,
                "seed {seed}, {the}, form {form} of {low:?} and {high:?}: {} of {} rows",
                rows.len(),
                expected.len()
            );
        }
    }
    assert!(found > 100_000, "the ranges hold rows: {found}");
    Ok(())
}
