//! Rewriting a tree under another value encoding.
//!
//! A tree's manifest decides how its keys lay a number out: in one band
//! for every number ([`NUMBER_BAND`](crate::NUMBER_BAND)), or in a band
//! per number type, as the release before the band wrote. The rewrite
//! walks every entry of a tree in key order, re-keys each entry whose
//! value slot holds a number under the target encoding, and inserts it
//! into an empty tree under the target manifest. Leaf values are copied
//! as they are: a datum carries its versions and a history record its
//! claim, and neither depends on how the key lays its value out.
//!
//! The result is canonical, so two replicas rewriting the same tree
//! produce the same root. That is what lets a merge treat a tree an
//! earlier release wrote and its rewrite as one tree, and a migration
//! two replicas run on their own converge.

use crate::reads::*;
use std::mem;

use dialog_search_tree::Manifest;
use futures_util::TryStreamExt as _;

use crate::key::varkey::{ValuePayload, build_key, parse_key, unparsed};
use crate::merge::full_scope;
use crate::model::decode_value;
use crate::tree::{Corpus, CorpusExt as _};
use crate::{
    ArchiveDelta, BLOB_KEY_TAG, CONTEXT_KEY_TAG, DialogCorpusError, Key, ValueDataType,
    encode_key_value_owned,
};

/// How many entries one edit batch of the rewrite inserts.
///
/// The root depends on it: a last batch too small to fill the buffer of the
/// root node stays there. So replicas come to one root only while all of them
/// write batches of this size.
const BATCH: usize = 4096;

/// `key`, as the same key reads under `value_encoding`: a number in its
/// value slot is decoded from the band the key carries and encoded in the
/// band the target keys it in; every other value slot is as it was. A
/// blob-index key names a blob by its hash, and a context-region key an
/// origin; neither has a value slot, so both are as they were. A key that
/// does not parse, such as one of a value type this release does not know,
/// is passed over ([`pass_over`](crate::pass_over)) and kept as it was:
/// this release cannot tell whether its value is a number.
pub fn rekey(key: &[u8], value_encoding: u32) -> Result<Key, DialogCorpusError> {
    // Neither the blob index nor the context region has a value slot: a
    // blob key names a blob by its hash, a context key names an origin.
    if matches!(key.first(), Some(&BLOB_KEY_TAG) | Some(&CONTEXT_KEY_TAG)) {
        return Ok(Key::from(key.to_vec()));
    }
    let Some(mut parts) = parse_key(key) else {
        crate::pass_over(Some(key), unparsed(key));
        return Ok(Key::from(key.to_vec()));
    };
    let numeric = matches!(
        parts.value_type,
        ValueDataType::UnsignedInt
            | ValueDataType::SignedInt
            | ValueDataType::Float
            | ValueDataType::Number
    );
    if numeric && let ValuePayload::Inline(payload) = &parts.value {
        let (value, rest) = decode_value(parts.value_type, payload).ok_or_else(|| {
            DialogCorpusError::InvalidKey("a stored key's number does not decode".to_string())
        })?;
        if !rest.is_empty() {
            return Err(DialogCorpusError::InvalidKey(
                "a stored key's number has trailing bytes".to_string(),
            ));
        }
        parts.value_type = value.data_type().band(value_encoding);
        parts.value = ValuePayload::Inline(encode_key_value_owned(&value, value_encoding));
    }
    Ok(Key::from(build_key(&parts)))
}

/// `source`, rewritten under `manifest`: every entry re-keyed by
/// [`rekey`] for the manifest's `value_encoding`, inserted into an empty
/// tree created under `manifest`. The new tree's nodes land in `delta`;
/// the caller persists them. Every read goes through `store`, which keeps
/// the nodes the new tree seals if it keeps any.
pub async fn rekey_tree<S>(
    source: &Corpus,
    store: &S,
    delta: &mut ArchiveDelta,
    manifest: Manifest,
) -> Result<Corpus, DialogCorpusError>
where
    S: Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Clone,
{
    let value_encoding = manifest.value_encoding;
    let mut target = Corpus::empty_with_manifest(source.subject().clone(), manifest);
    let [range] = full_scope();
    let stream = source.stream_range_handles(range, store, ());
    tokio::pin!(stream);
    let mut batch = Vec::with_capacity(BATCH);
    while let Some(entry) = stream.try_next().await? {
        batch.push((rekey(entry.key.as_ref(), value_encoding)?, entry.value));
        if batch.len() == BATCH {
            let entries = mem::replace(&mut batch, Vec::with_capacity(BATCH));
            target.record(store, delta, entries.into()).await?;
        }
    }
    if !batch.is_empty() {
        target.record(store, delta, batch.into()).await?;
    }
    Ok(target)
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]
    use dialog_search_tree::helpers::test_subject;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use dialog_search_tree::{Manifest, PersistentTree, helpers::Blocks};
    use futures_util::{TryStreamExt as _, stream};

    use super::rekey_tree;
    use crate::tree::{Corpus, CorpusExt as _, SpillCache};
    use crate::{
        ArchiveDelta, BlobIndexExt as _, BlobRecord, Cardinality, Entity, Fact, Instruction,
        NUMBER_BAND, Relation, Selector, Value,
    };

    fn size() -> Relation {
        "item/size".parse().expect("parses")
    }

    /// One item per value, with a text label beside its size, so the tree
    /// holds keys the rewrite leaves alone next to keys it moves.
    fn items(values: &[Value]) -> anyhow::Result<Vec<Instruction>> {
        let mut instructions = Vec::new();
        for value in values {
            let of = Entity::new()?;
            instructions.push(Instruction::Assert(
                Fact {
                    the: size(),
                    of: of.clone(),
                    is: value.clone(),
                },
                Cardinality::Many,
            ));
            instructions.push(Instruction::Assert(
                Fact {
                    the: "item/label".parse()?,
                    of,
                    is: Value::String(format!("{value:?}")),
                },
                Cardinality::Many,
            ));
        }
        Ok(instructions)
    }

    async fn tree(store: &Blocks, instructions: Vec<Instruction>) -> anyhow::Result<Corpus> {
        let mut tree: Corpus =
            PersistentTree::empty_with_manifest(test_subject(), Manifest::default());
        let mut delta = ArchiveDelta::zero();
        tree.apply(store, &mut delta, stream::iter(instructions))
            .await?;
        delta.flush_into(store);
        Ok(tree)
    }

    async fn sizes(tree: &Corpus, store: &Blocks) -> anyhow::Result<Vec<Value>> {
        let rows: Vec<Fact> = tree
            .clone()
            .scan_owned(
                store.clone(),
                SpillCache::with_budget(0),
                Selector::new().the(size()),
            )
            .try_collect()
            .await?;
        let mut values: Vec<Value> = rows.into_iter().map(|row| row.is).collect();
        values.sort_by(|a, b| number(a).total_cmp(&number(b)));
        Ok(values)
    }

    fn number(value: &Value) -> f64 {
        match value {
            Value::UnsignedInt(value) => *value as f64,
            Value::SignedInt(value) => *value as f64,
            Value::Float(value) => *value,
            _ => f64::NAN,
        }
    }

    async fn rekeyed(tree: &Corpus, store: &Blocks, value_encoding: u32) -> anyhow::Result<Corpus> {
        let manifest = Manifest {
            value_encoding,
            ..tree.manifest(store).await?
        };
        let mut delta = ArchiveDelta::zero();
        let rewritten = rekey_tree(tree, store, &mut delta, manifest).await?;
        delta.flush_into(store);
        Ok(rewritten)
    }

    /// A tree rewritten under the per-type bands and back under the one
    /// band is the tree it started from, root for root: the rewrite loses
    /// nothing and its result is canonical. Under the per-type bands the
    /// same numbers read back, each in the band the rewrite put it in.
    #[dialog_common::test]
    async fn it_rewrites_a_tree_losslessly_and_deterministically() -> anyhow::Result<()> {
        let store = Blocks::new();
        let values = vec![
            Value::UnsignedInt(3),
            Value::SignedInt(-2),
            Value::Float(2.5),
            Value::Float(5.0),
            Value::UnsignedInt(u64::MAX as u128 + 1),
        ];
        let original = tree(&store, items(&values)?).await?;
        assert_eq!(
            original.manifest(&store).await?.value_encoding,
            NUMBER_BAND,
            "a new tree keys numbers in one band"
        );

        let legacy = rekeyed(&original, &store, 0).await?;
        assert_eq!(legacy.manifest(&store).await?.value_encoding, 0);
        assert_ne!(legacy.root(), original.root());
        let read = sizes(&legacy, &store).await?;
        assert_eq!(read.len(), values.len());
        for (read, written) in read.iter().zip(sizes(&original, &store).await?.iter()) {
            assert!(read.same_number(written), "{read:?} is {written:?}");
        }

        let restored = rekeyed(&legacy, &store, NUMBER_BAND).await?;
        assert_eq!(restored.root(), original.root(), "the round trip is exact");
        let again = rekeyed(&legacy, &store, NUMBER_BAND).await?;
        assert_eq!(
            again.root(),
            restored.root(),
            "the rewrite is deterministic"
        );
        Ok(())
    }

    /// A tree an earlier release wrote can hold blob-index entries, whose
    /// keys are a tag and a hash rather than an entity, attribute and
    /// value. The rewrite carries them over as they are, beside the facts
    /// it re-keys.
    #[dialog_common::test]
    async fn it_rewrites_a_tree_holding_blob_index_entries() -> anyhow::Result<()> {
        let store = Blocks::new();
        let values = vec![Value::UnsignedInt(3), Value::Float(2.5)];
        let original = tree(&store, items(&values)?).await?;
        let mut legacy = rekeyed(&original, &store, 0).await?;

        let hash = [7u8; 32];
        let (key, state) = BlobRecord::new(4096).legacy_entry(&hash);
        let mut delta = ArchiveDelta::zero();
        legacy = legacy
            .edit()
            .insert(key, state, &store)
            .await?
            .persist(delta.nodes())?;
        delta.flush_into(&store);

        let upgraded = rekeyed(&legacy, &store, NUMBER_BAND).await?;
        assert_eq!(upgraded.manifest(&store).await?.value_encoding, NUMBER_BAND);
        for (read, written) in sizes(&upgraded, &store)
            .await?
            .iter()
            .zip(sizes(&original, &store).await?.iter())
        {
            assert!(read.same_number(written), "{read:?} is {written:?}");
        }
        assert_eq!(
            upgraded.get_blob(&store, &hash).await?,
            Some(BlobRecord::new(4096)),
            "the blob-index entry survives the rewrite"
        );
        Ok(())
    }

    /// The entity of number `at`. Its name shares a long prefix with the next
    /// one's, as the entities of one import do.
    fn numbered(at: usize) -> anyhow::Result<Entity> {
        Ok(format!("item:{}{at:06}", "entity/".repeat(8)).parse()?)
    }

    /// The rewrite of a larger tree has the root it had when each entry was
    /// written after the one before it. Two replicas that rewrite a tree have
    /// to come to one root, whichever release each runs, so the way it is
    /// written must not show. The sizes end in batches of different lengths:
    /// a short last one stays in the buffer of the root.
    #[dialog_common::test]
    async fn it_rewrites_a_larger_tree_to_the_root_it_always_had() -> anyhow::Result<()> {
        for (count, root) in [
            (
                700,
                "a5954b0ba2024f549b21d0c16629598c99c5f392825bcd6ac0cab7b7727b72f6",
            ),
            (
                1400,
                "18168c11f97613024d32c4cdb938e4092995869a69dd13101e0bf9ef151c69b9",
            ),
            (
                2803,
                "f4c6541013021af7d639909249e95ae75386affdbf4cb3b5a7bccddc89d42a7f",
            ),
        ] {
            let store = Blocks::new();
            let mut facts = Vec::new();
            for at in 0..count {
                let is = match at % 3 {
                    0 => Value::UnsignedInt(at as u128),
                    1 => Value::Float(at as f64 / 2.0),
                    _ => Value::String("done".repeat(at % 50)),
                };
                let of = numbered(at)?;
                facts.push(Instruction::Assert(
                    Fact {
                        the: size(),
                        of,
                        is,
                    },
                    Cardinality::Many,
                ));
            }
            let original = tree(&store, facts).await?;
            let legacy = rekeyed(&original, &store, 0).await?;
            let read: String = legacy
                .root()
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            assert_eq!(read, root, "{count} facts");
        }
        Ok(())
    }
}
