//! How much of a scenario's tree sits in force-split runs: the census
//! `research/forced-run-widening` measures their frequency with
//! (`DIALOG_PERF_RUNS` on any scenario).
//!
//! A force-split run is a frame the coin did not cut, too heavy for one
//! leaf, stored as several leaves of one parent joined by forced seams.
//! A forced seam's stored separator is longer than the manifest's
//! `max_separator`, which no natural seam's is, so the census finds the
//! runs from the index nodes above the leaves alone: consecutive leaf
//! children whose seam carries an over-bound separator are one run.
//!
//! [`census`] walks the branch's tree and adds `runs.*` counters, per key
//! region (the leading key byte) and in total (`all`): the entries, the
//! frames holding any (a run is one frame, every other leaf is one), the
//! frames that are runs, the entries in runs, and the longest run holding
//! any, in entries; and in total, the leaves and the leaves in runs.

use std::collections::BTreeMap;

use anyhow::{Result, anyhow};
use dialog_common::{Blake3Hash, Buffer};
use dialog_corpus::Key;
use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load;
use dialog_search_tree::NodeBody;

use crate::env::Env;

/// One leaf under an index node: its entries per key region.
struct Leaf {
    entries: BTreeMap<u8, u64>,
}

/// Counts per key region.
#[derive(Default)]
struct Tally {
    leaves: u64,
    entries: u64,
    frames: u64,
    runs: u64,
    run_leaves: u64,
    run_entries: u64,
    longest: u64,
}

async fn load(env: &Env, hash: &Blake3Hash) -> Result<CorpusNode> {
    let catalog = env.branch.archive().index();
    let block: Buffer = Load::new(catalog, hash.clone())
        .perform(&env.operator)
        .await?
        .ok_or_else(|| anyhow!("reachable node {hash} missing"))?;
    Ok(CorpusNode::try_from(block)?)
}

fn leaf(node: &CorpusNode) -> Result<Option<Leaf>> {
    let NodeBody::Segment(segment) = node.body() else {
        return Ok(None);
    };
    let mut keys = segment.keys::<Key>()?;
    let mut entries = BTreeMap::new();
    while let Some((_, key)) = keys.next_key()? {
        *entries
            .entry(key.first().copied().unwrap_or(u8::MAX - 1))
            .or_default() += 1;
    }
    Ok(Some(Leaf { entries }))
}

/// Walk the branch's tree and add the `runs.*` counters.
pub async fn census(env: &Env) -> Result<()> {
    let revision = env
        .branch
        .revision()
        .ok_or_else(|| anyhow!("the branch has no tree"))?;
    let root = load(env, &Blake3Hash::from(*revision.tree.hash())).await?;
    let bound = root.manifest()?.max_separator as usize;
    let mut tallies: BTreeMap<u8, Tally> = BTreeMap::new();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        let NodeBody::Index(index) = node.body() else {
            continue;
        };
        // Each child, with whether the seam before it is forced.
        let mut leaves = Vec::new();
        for at in 0..index.len() {
            let child = load(env, index.hash_at(at)?).await?;
            match leaf(&child)? {
                Some(found) => {
                    let forced = at > 0 && index.separator(at)?.len() > bound;
                    leaves.push((found, forced));
                }
                None => stack.push(child),
            }
        }
        // Group the leaves into frames: a forced seam joins a leaf to the
        // frame before it.
        let mut frames: Vec<Vec<Leaf>> = Vec::new();
        for (found, forced) in leaves {
            match frames.last_mut() {
                Some(frame) if forced => frame.push(found),
                _ => frames.push(vec![found]),
            }
        }
        for frame in frames {
            let run = frame.len() > 1;
            let mut held: BTreeMap<u8, u64> = BTreeMap::new();
            for leaf in &frame {
                for (region, count) in &leaf.entries {
                    *held.entry(*region).or_default() += count;
                }
            }
            let total: u64 = held.values().sum();
            held.insert(u8::MAX, total);
            // A frame counts once in every region it holds entries of.
            for (region, entries) in held {
                let tally = tallies.entry(region).or_default();
                tally.entries += entries;
                tally.frames += 1;
                if run {
                    tally.runs += 1;
                    tally.run_entries += entries;
                    tally.longest = tally.longest.max(total);
                }
            }
            let tally = tallies.entry(u8::MAX).or_default();
            tally.leaves += frame.len() as u64;
            if run {
                tally.run_leaves += frame.len() as u64;
            }
        }
    }
    for (region, tally) in tallies {
        let name = if region == u8::MAX {
            "all".to_string()
        } else {
            format!("t{region}")
        };
        for (what, count) in [
            ("leaves", tally.leaves),
            ("entries", tally.entries),
            ("frames", tally.frames),
            ("runs", tally.runs),
            ("run_leaves", tally.run_leaves),
            ("run_entries", tally.run_entries),
            ("longest", tally.longest),
        ] {
            // Leaves are counted in total only.
            if region != u8::MAX && what.ends_with("leaves") {
                continue;
            }
            env.count(&format!("runs.{name}.{what}"), count);
        }
    }
    Ok(())
}
