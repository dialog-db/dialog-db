//! A tree whose manifest sets `value_order` to [`SPLIT_VALUE_ORDER`] keys a
//! scalar claim's third order attribute-first (tag 7) and an entity claim's
//! value-first (tag 2); one that leaves it at 0 keys every claim's third
//! order value-first. Both answer every selector alike; only what a scan
//! reads differs (`research/split-value-index`).

#![allow(unexpected_cfgs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_search_tree::helpers::test_subject;
use dialog_search_tree::{Manifest, PersistentTree, SPLIT_VALUE_ORDER, helpers::Blocks};
use futures_util::{TryStreamExt as _, stream};

use super::{Corpus, CorpusExt as _, SpillCache, selector_range};
use crate::key::varkey::parse_key_ref;
use crate::selector::Constrained;
use crate::{
    ATTRIBUTE_VALUE_KEY_TAG, ArchiveDelta, Cardinality, Entity, Fact, Instruction, Key, Relation,
    Selector, State, VALUE_KEY_TAG, Value, ValueDataType,
};

/// Attributes of each value type.
const K: usize = 8;

/// Rows, each with every attribute.
const ROWS: usize = 60;

fn manifest(value_order: u32) -> Manifest {
    Manifest {
        value_order,
        ..Manifest::default()
    }
}

fn the(name: String) -> Relation {
    name.parse().expect("an attribute")
}

fn row(i: usize) -> Entity {
    format!("id:row-{i:03}").parse().expect("an entity")
}

fn target(i: usize) -> Entity {
    format!("id:target-{i}").parse().expect("an entity")
}

/// Row `i`'s claims: K timestamps and K texts that interleave in value
/// order across attributes, and two references.
fn facts() -> Vec<Fact> {
    let mut facts = Vec::new();
    for i in 0..ROWS {
        for j in 0..K {
            facts.push(Fact {
                the: the(format!("split.int/a{j}")),
                of: row(i),
                is: Value::SignedInt(1_000 * i as i128 + j as i128),
                cause: None,
            });
            facts.push(Fact {
                the: the(format!("split.text/a{j}")),
                of: row(i),
                is: Value::String(format!("v{i:03}.{j}")),
                cause: None,
            });
        }
        for r in 0..2 {
            facts.push(Fact {
                the: the(format!("split.ref/r{r}")),
                of: row(i),
                is: Value::Entity(target((i + r) % 6)),
                cause: None,
            });
        }
    }
    facts
}

/// A tree written under `value_order`, holding `facts` asserted under
/// `cardinality`.
async fn tree(
    value_order: u32,
    facts: Vec<Fact>,
    cardinality: Cardinality,
) -> anyhow::Result<(Corpus, Blocks)> {
    let store = Blocks::new();
    let mut tree: Corpus =
        PersistentTree::empty_with_manifest(test_subject(), manifest(value_order));
    let mut delta = ArchiveDelta::zero();
    let instructions = facts
        .into_iter()
        .map(move |fact| Instruction::Assert(fact, cardinality));
    tree.apply(&store, &mut delta, stream::iter(instructions))
        .await?;
    delta.flush_into(&store);
    Ok((tree, store))
}

/// What `selector` answers, as sorted debug lines.
async fn answer(
    tree: &Corpus,
    store: &Blocks,
    selector: Selector<Constrained>,
) -> anyhow::Result<Vec<String>> {
    let rows: Vec<Fact> = tree
        .clone()
        .scan_owned(store.clone(), SpillCache::with_budget(0), selector)
        .try_collect()
        .await?;
    let mut lines: Vec<String> = rows
        .iter()
        .map(|fact| format!("{} {} {:?}", fact.of, fact.the, fact.is))
        .collect();
    lines.sort();
    Ok(lines)
}

/// How many live entries the range `selector`'s scan reads holds.
async fn scanned(
    tree: &Corpus,
    store: &Blocks,
    selector: &Selector<Constrained>,
) -> anyhow::Result<usize> {
    let manifest = tree.manifest(store).await?;
    let range = selector_range(&selector.clone().for_manifest(&manifest), &manifest);
    let entries: Vec<_> = tree.stream_range(range, store).try_collect().await?;
    Ok(entries
        .iter()
        .filter(|entry| matches!(entry.value, State::Added(_)))
        .count())
}

fn selectors() -> Vec<(&'static str, Selector<Constrained>)> {
    let int = || the("split.int/a0".into());
    let text = || the("split.text/a3".into());
    let reference = || the("split.ref/r1".into());
    vec![
        (
            "int range of one attribute",
            Selector::new()
                .the(int())
                .is_between(Value::SignedInt(10_000), Value::SignedInt(19_999)),
        ),
        (
            "open int range of one attribute",
            Selector::new()
                .the(int())
                .is_at_least(Value::SignedInt(50_000)),
        ),
        (
            "text prefix of one attribute",
            Selector::new().the(text()).is_starting_with("v01"),
        ),
        (
            "exact int of one attribute",
            Selector::new().the(int()).is(Value::SignedInt(7_000)),
        ),
        (
            "exact text of one attribute",
            Selector::new()
                .the(text())
                .is(Value::String("v007.3".into())),
        ),
        (
            "exact text, no attribute",
            Selector::new().is(Value::String("v007.3".into())),
        ),
        (
            "text prefix, no attribute",
            Selector::new().is_starting_with("v05"),
        ),
        (
            "int range, no attribute",
            Selector::new().is_between(Value::SignedInt(3_000), Value::SignedInt(3_005)),
        ),
        (
            "backlink, no attribute",
            Selector::new().is(Value::Entity(target(2))),
        ),
        (
            "backlink of one attribute",
            Selector::new()
                .the(reference())
                .is(Value::Entity(target(2))),
        ),
        (
            "attribute domain and text prefix",
            Selector::new()
                .with_domain(&"split.text".parse().expect("a domain"))
                .is_starting_with("v02"),
        ),
        ("one attribute", Selector::new().the(int())),
        ("one entity", Selector::new().of(row(4))),
        (
            "one entity's text prefix",
            Selector::new().of(row(4)).is_starting_with("v004"),
        ),
    ]
}

/// Every selector answers the same rows from a tree keyed either way, and
/// none answers nothing (each is a real lookup).
#[dialog_common::test]
async fn it_answers_every_selector_alike_under_both_orders() -> anyhow::Result<()> {
    let (main, main_store) = tree(0, facts(), Cardinality::Many).await?;
    let (split, split_store) = tree(SPLIT_VALUE_ORDER, facts(), Cardinality::Many).await?;
    for (name, selector) in selectors() {
        let expected = answer(&main, &main_store, selector.clone()).await?;
        let actual = answer(&split, &split_store, selector).await?;
        assert!(!expected.is_empty(), "{name}: answers something");
        assert_eq!(actual, expected, "{name}");
    }
    Ok(())
}

/// A range or prefix on one attribute reads that attribute's entries alone
/// under the split, and every overlapping attribute's under the value-first
/// order: the scanned range holds K times the answer there.
#[dialog_common::test]
async fn it_reads_one_attribute_s_range_alone_under_the_split() -> anyhow::Result<()> {
    let (main, main_store) = tree(0, facts(), Cardinality::Many).await?;
    let (split, split_store) = tree(SPLIT_VALUE_ORDER, facts(), Cardinality::Many).await?;
    // An inclusive integer bound's key range ends at the next whole number
    // (`ValueBound::upper_edge`), so the upper bound stops one short of the
    // next row's value.
    let range = Selector::new()
        .the(the("split.int/a0".into()))
        .is_between(Value::SignedInt(10_000), Value::SignedInt(19_998));
    let prefix = Selector::new()
        .the(the("split.text/a0".into()))
        .is_starting_with("v01");
    for (name, selector) in [("range", range), ("prefix", prefix)] {
        let rows = answer(&split, &split_store, selector.clone()).await?.len();
        assert_eq!(rows, 10, "{name}: ten rows");
        assert_eq!(
            scanned(&split, &split_store, &selector).await?,
            rows,
            "{name}: the split reads the attribute's own entries"
        );
        assert_eq!(
            scanned(&main, &main_store, &selector).await?,
            K * rows,
            "{name}: the value-first order reads every attribute's"
        );
    }
    Ok(())
}

/// Under the split, every scalar claim's third key is attribute-first and
/// every entity claim's value-first; the value-first tree holds no
/// attribute-first key at all.
#[dialog_common::test]
async fn it_keys_scalars_attribute_first_and_entities_value_first() -> anyhow::Result<()> {
    for (value_order, scalar_tag) in [
        (0, VALUE_KEY_TAG),
        (SPLIT_VALUE_ORDER, ATTRIBUTE_VALUE_KEY_TAG),
    ] {
        let (tree, store) = tree(value_order, facts(), Cardinality::Many).await?;
        let mut scalars = 0;
        let mut entities = 0;
        let all = Key::min()..=Key::max();
        let entries: Vec<_> = tree.stream_range(all, &store).try_collect().await?;
        for entry in entries {
            let tag = entry.key.as_ref()[0];
            if tag != VALUE_KEY_TAG && tag != ATTRIBUTE_VALUE_KEY_TAG {
                continue;
            }
            let parts = parse_key_ref(entry.key.as_ref()).expect("parses");
            if parts.value_type == ValueDataType::Entity {
                assert_eq!(tag, VALUE_KEY_TAG, "an entity value stays value-first");
                entities += 1;
            } else {
                assert_eq!(tag, scalar_tag, "a scalar value under order {value_order}");
                scalars += 1;
            }
        }
        assert_eq!(scalars, ROWS * 2 * K);
        assert_eq!(entities, ROWS * 2);
    }
    Ok(())
}

/// A claim that replaces another under `One` erases the replaced claim's
/// attribute-first key: the range finds the new value, never the old.
#[dialog_common::test]
async fn it_erases_a_replaced_scalar_s_attribute_first_key() -> anyhow::Result<()> {
    let (mut tree, store) = tree(SPLIT_VALUE_ORDER, facts(), Cardinality::One).await?;
    let the = the("split.int/a0".into());
    let mut delta = ArchiveDelta::zero();
    let replace = Instruction::Assert(
        Fact {
            the: the.clone(),
            of: row(12),
            is: Value::SignedInt(999_999),
            cause: None,
        },
        Cardinality::One,
    );
    tree.apply(&store, &mut delta, stream::iter([replace]))
        .await?;
    delta.flush_into(&store);

    let old = Selector::new()
        .the(the.clone())
        .is(Value::SignedInt(12_000));
    assert!(answer(&tree, &store, old.clone()).await?.is_empty());
    assert_eq!(
        scanned(&tree, &store, &old).await?,
        0,
        "the old key is gone"
    );
    let new = Selector::new()
        .the(the)
        .is_at_least(Value::SignedInt(999_000));
    assert_eq!(answer(&tree, &store, new).await?.len(), 1);
    Ok(())
}
