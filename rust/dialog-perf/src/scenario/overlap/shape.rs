//! What a scenario's tree looks like, and which of its nodes a read or a
//! commit touches: the instruments `research/split-value-index` traces
//! its unknowns with (`overlap-shape`, `DIALOG_PERF_TRACE` on
//! `overlap-append`, and `DIALOG_PERF_SHAPE` on any scenario).
//!
//! [`census`] walks the branch's tree from its root and adds `shape.*`
//! counters: nodes and bytes per level, entries and key bytes per key
//! region (the key's tag byte) in the leaves, and the ops buffered in the
//! index nodes per region. [`trace`] runs one query kind cold and adds
//! `path.<kind>.*` counters: the blocks it read by level, and the
//! buffered ops riding the index nodes it read. [`writes`] sorts the
//! blocks a commit wrote into leaves and index nodes, by the regions their
//! keys fall in.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::{Result, anyhow};
use dialog_common::{Blake3Hash, Buffer};
use dialog_corpus::Key;
use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load;
use dialog_search_tree::NodeBody;

use super::Query;
use crate::env::{Env, Moved};

/// One node of the tree, as the census found it.
pub struct Node {
    /// Its depth below the root (the root is 0).
    pub level: usize,
    /// Whether it is a leaf segment.
    pub leaf: bool,
    /// The ops buffered in it (an index node's novelty).
    pub buffered: usize,
}

/// The regions a node's keys fall in, as their tag bytes joined by `+`.
fn regions(tags: &BTreeSet<u8>) -> String {
    tags.iter()
        .map(|tag| tag.to_string())
        .collect::<Vec<_>>()
        .join("+")
}

/// What a decoded node holds: whether it is a leaf, the tags of its keys
/// (a leaf's entries, an index node's separators and buffered ops), its
/// entries per tag with their key bytes, and its buffered ops per tag.
struct Contents {
    leaf: bool,
    tags: BTreeSet<u8>,
    entries: BTreeMap<u8, (usize, usize)>,
    buffered: BTreeMap<u8, usize>,
    children: Vec<Blake3Hash>,
}

fn contents(node: &CorpusNode) -> Result<Contents> {
    let mut out = Contents {
        leaf: false,
        tags: BTreeSet::new(),
        entries: BTreeMap::new(),
        buffered: BTreeMap::new(),
        children: Vec::new(),
    };
    match node.body() {
        NodeBody::Segment(segment) => {
            out.leaf = true;
            let mut keys = segment.keys::<Key>()?;
            while let Some((_, key)) = keys.next_key()? {
                let tag = key.first().copied().unwrap_or(u8::MAX);
                out.tags.insert(tag);
                let entry = out.entries.entry(tag).or_default();
                entry.0 += 1;
                entry.1 += key.len();
            }
        }
        NodeBody::Index(index) => {
            for at in 0..index.len() {
                out.children.push(index.hash_at(at)?.clone());
                if let Some(&tag) = index.separator(at)?.first() {
                    out.tags.insert(tag);
                }
            }
            for buffer in index.buffers() {
                let mut keys = buffer.keys::<Key>()?;
                while let Some((_, key)) = keys.next_key()? {
                    let tag = key.first().copied().unwrap_or(u8::MAX);
                    out.tags.insert(tag);
                    *out.buffered.entry(tag).or_default() += 1;
                }
            }
        }
    }
    Ok(out)
}

/// Walk the branch's tree from its root, add the `shape.*` counters, and
/// return every node it holds by hash.
pub async fn census(env: &Env) -> Result<HashMap<[u8; 32], Node>> {
    let revision = env
        .branch
        .revision()
        .ok_or_else(|| anyhow!("the branch has no tree"))?;
    let catalog = env.branch.archive().index();
    let manifest_of = |node: &CorpusNode| node.manifest();
    let mut nodes = HashMap::new();
    let mut stack = vec![(Blake3Hash::from(*revision.tree.hash()), 0usize)];
    while let Some((hash, level)) = stack.pop() {
        let block: Buffer = Load::new(catalog.clone(), hash.clone())
            .perform(&env.operator)
            .await?
            .ok_or_else(|| anyhow!("reachable node {hash} missing"))?;
        let size = block.as_ref().len();
        let node = CorpusNode::try_from(block)?;
        let held = contents(&node)?;
        env.count(&format!("shape.level{level}.nodes"), 1);
        env.count(&format!("shape.level{level}.bytes"), size as u64);
        if held.leaf {
            for (tag, (entries, raw)) in &held.entries {
                env.count(&format!("shape.leaf.t{tag}.entries"), *entries as u64);
                env.count(&format!("shape.leaf.t{tag}.raw_keys"), *raw as u64);
                env.count(&format!("shape.leaf.t{tag}.leaves"), 1);
            }
            if held.tags.len() == 1 {
                let tag = regions(&held.tags);
                let attribution = node.attribution(&manifest_of(&node)?)?;
                env.count(&format!("shape.pure.t{tag}.leaves"), 1);
                env.count(&format!("shape.pure.t{tag}.bytes"), size as u64);
                env.count(&format!("shape.pure.t{tag}.keys"), attribution.keys as u64);
                env.count(
                    &format!("shape.pure.t{tag}.raw_keys"),
                    attribution.raw_keys as u64,
                );
                env.count(
                    &format!("shape.pure.t{tag}.values"),
                    attribution.values as u64,
                );
                env.count(
                    &format!("shape.pure.t{tag}.entries"),
                    attribution.entries as u64,
                );
            } else {
                env.count("shape.mixed.leaves", 1);
            }
        } else {
            for (tag, ops) in &held.buffered {
                env.count(&format!("shape.novelty.t{tag}.ops"), *ops as u64);
            }
            env.count(
                &format!("shape.level{level}.children"),
                held.children.len() as u64,
            );
            for child in held.children.iter().rev() {
                stack.push((child.clone(), level + 1));
            }
        }
        nodes.insert(
            *hash.as_bytes(),
            Node {
                level,
                leaf: held.leaf,
                buffered: held.buffered.values().sum(),
            },
        );
    }
    let depth = nodes.values().map(|node| node.level + 1).max().unwrap_or(0);
    env.count("shape.depth", depth as u64);
    Ok(nodes)
}

/// Run `query` once with every cache let go of, and add what it read by
/// level of `nodes`: `path.<kind>.level<L>.blocks` and `.bytes`, the ops
/// buffered in the index nodes it read, and `path.<kind>.other` for a
/// block that is not a node of the tree.
pub async fn trace(
    env: &Env,
    size: usize,
    query: Query,
    nodes: &HashMap<[u8; 32], Node>,
) -> Result<()> {
    let name = query.name();
    env.forget();
    env.capture();
    query.run(env, size).await?;
    for moved in env.captured() {
        if moved.written {
            continue;
        }
        match nodes.get(&moved.hash) {
            Some(node) => {
                let level = node.level;
                env.count(&format!("path.{name}.level{level}.blocks"), 1);
                env.count(
                    &format!("path.{name}.level{level}.bytes"),
                    moved.bytes.len() as u64,
                );
                if !node.leaf {
                    env.count(&format!("path.{name}.buffered"), node.buffered as u64);
                }
            }
            None => {
                env.count(&format!("path.{name}.other.blocks"), 1);
                env.count(
                    &format!("path.{name}.other.bytes"),
                    moved.bytes.len() as u64,
                );
            }
        }
    }
    Ok(())
}

/// Sort the blocks a commit wrote (`moved`) into `write.leaf.<regions>`,
/// `write.index.<regions>` and `write.other`, blocks and bytes each, and
/// the ops the written index nodes buffer per region
/// (`write.buffered.t<tag>`).
pub fn writes(env: &Env, moved: &[Moved]) {
    for block in moved.iter().filter(|block| block.written) {
        let decoded = CorpusNode::try_from(Buffer::from(block.bytes.clone()))
            .map_err(anyhow::Error::from)
            .and_then(|node| contents(&node));
        let (kind, held) = match decoded {
            Ok(held) if held.leaf => ("leaf", Some(held)),
            Ok(held) => ("index", Some(held)),
            Err(_) => ("other", None),
        };
        let label = match &held {
            Some(held) => format!("write.{kind}.{}", regions(&held.tags)),
            None => "write.other".to_string(),
        };
        env.count(&format!("{label}.blocks"), 1);
        env.count(&format!("{label}.bytes"), block.bytes.len() as u64);
        if let Some(held) = held {
            for (tag, ops) in held.buffered {
                env.count(&format!("write.buffered.t{tag}"), ops as u64);
            }
        }
    }
}
