//! Walking a tree for everything it reaches.
//!
//! [`Traversable::traverse_available`] answers "what does this tree
//! reference, and what of it do we actually hold" in one pass. That is a
//! different question from the differential's "what changed between these
//! two trees", and diffing against an empty tree to ask it does more work:
//! the differential eagerly expands the whole target before yielding
//! anything, and is then walked again.
//!
//! Absence is not corruption. A node the storage does not hold is reported
//! as [`Visit::Absent`] and the walk carries on with the rest of its
//! queue; bytes that *are* held but do not match the hash they were stored
//! under still fail it. The first is an incomplete replica, which is a
//! legitimate thing to walk; the second is a damaged one, which is not.
//!
//! What hangs beneath an absent node is unreachable by definition, so it
//! is not reported at all -- a sparse walk yields a frontier, never a
//! complete inventory of what is missing.

use crate::nodes::{Preload, Read};
use async_stream::try_stream;
use dialog_capability::Provider;
use dialog_common::{Blake3Hash, ConditionalSync};
use futures_core::Stream;
use futures_util::stream::FuturesUnordered;
use rkyv::{
    Deserialize, Serialize,
    bytecheck::CheckBytes,
    de::Pool,
    rancor::Strategy,
    ser::{Serializer, allocator::ArenaHandle, sharing::Share},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};
use std::collections::VecDeque;

use crate::{
    DialogSearchTreeError, Distribution, Key, NodeBody, PersistentNode, PersistentTree, Relevance,
    Value,
};

/// What a gap-tolerant traversal found at one position in the tree.
#[derive(Debug, Clone)]
pub enum Visit<K, V> {
    /// The node was read.
    Present(PersistentNode<K, V>),
    /// The tree references this node, but the storage does not hold it.
    /// Whatever hangs beneath it is unreachable and will not be reported.
    Absent(Blake3Hash),
}

impl<K, V> Visit<K, V> {
    /// The node, if it was present.
    pub fn node(&self) -> Option<&PersistentNode<K, V>> {
        match self {
            Visit::Present(node) => Some(node),
            Visit::Absent(_) => None,
        }
    }
}

/// Walks a tree for every node it reaches.
pub trait Traversable<Key, Value>
where
    Key: self::Key,
    Value: self::Value,
{
    /// Stream every node this tree reaches, reporting the ones storage does
    /// not hold rather than failing on the first.
    ///
    /// Breadth-first from the root. Child hashes are read out of each
    /// node's already-decoded body, so descending costs no extra reads.
    fn traverse_available<'a, Env>(
        &'a self,
        storage: &'a Env,
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync;

    /// [`traverse_available`](Self::traverse_available) restricted to
    /// `scope`: a child subtree whose key span cannot intersect any range
    /// is never descended into, and — against a backend that reaches a
    /// remote on a miss — never fetched.
    ///
    /// This is what lets a caller materialize some regions of a
    /// tag-partitioned tree and leave others by reference (see
    /// `dialog_corpus::merge::data_scope`).
    ///
    /// Pruning is conservative in the same direction as
    /// [`TreeDifference::compute_within`](crate::TreeDifference::compute_within):
    /// it may keep a node the scope does not need, never drop one it does.
    fn traverse_available_within<'a, Env>(
        &'a self,
        storage: &'a Env,
        scope: &'a [core::ops::RangeInclusive<Vec<u8>>],
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync;

    /// [`traverse_available_within`](Self::traverse_available_within) that
    /// passes over the subtrees of `scope` that hold no key `sought` is
    /// after, as a scan of the range with it does.
    fn traverse_available_for<'a, Env, Sought>(
        &'a self,
        storage: &'a Env,
        scope: &'a [core::ops::RangeInclusive<Vec<u8>>],
        sought: Sought,
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Sought: Relevance + 'a;
}

impl<Key, Value, D> Traversable<Key, Value> for PersistentTree<Key, Value, D>
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value: for<'b> Serialize<
        Strategy<Serializer<AlignedVec, ArenaHandle<'b>, Share>, rkyv::rancor::Error>,
    >,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    D: Distribution,
{
    fn traverse_available<'a, Env>(
        &'a self,
        storage: &'a Env,
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        traverse::<Key, Value, Env, ()>(
            self.stored_root().cloned(),
            storage,
            self.reading().clone(),
            None,
            (),
        )
    }

    fn traverse_available_within<'a, Env>(
        &'a self,
        storage: &'a Env,
        scope: &'a [core::ops::RangeInclusive<Vec<u8>>],
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
    {
        traverse::<Key, Value, Env, ()>(
            self.stored_root().cloned(),
            storage,
            self.reading().clone(),
            Some(scope),
            (),
        )
    }

    fn traverse_available_for<'a, Env, Sought>(
        &'a self,
        storage: &'a Env,
        scope: &'a [core::ops::RangeInclusive<Vec<u8>>],
        sought: Sought,
    ) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
    where
        Env: Provider<Read<PersistentNode<Key, Value>>>
            + Provider<Preload<PersistentNode<Key, Value>>>
            + ConditionalSync,
        Sought: Relevance + 'a,
    {
        traverse::<Key, Value, Env, Sought>(
            self.stored_root().cloned(),
            storage,
            self.reading().clone(),
            Some(scope),
            sought,
        )
    }
}

/// The walk shared by [`Traversable::traverse_available`] and
/// [`Traversable::traverse_available_within`]; `scope` of `None` keeps
/// every child.
fn traverse<'a, Key, Value, Env, Sought>(
    root: Option<Blake3Hash>,
    env: &'a Env,
    reading: crate::Reading,
    scope: Option<&'a [core::ops::RangeInclusive<Vec<u8>>]>,
    sought: Sought,
) -> impl Stream<Item = Result<Visit<Key, Value>, DialogSearchTreeError>> + 'a
where
    Key: self::Key + ConditionalSync + 'static,
    Value: self::Value + ConditionalSync + 'static,
    Value::Archived: for<'b> CheckBytes<
            Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
        > + Deserialize<Value, Strategy<Pool, rkyv::rancor::Error>>
        + ConditionalSync,
    Env: Provider<Read<PersistentNode<Key, Value>>>
        + Provider<Preload<PersistentNode<Key, Value>>>
        + ConditionalSync,
    Sought: Relevance + 'a,
{
    use futures_util::StreamExt as _;

    // Boxed before the walk is made, so that a walk after every key in its
    // scope is larger by one empty pointer only.
    let sought = sought.selects().then(|| Box::new(sought));
    try_stream! {
        if let Some(root) = root {
            // A continuation queue rather than levels: the root goes out,
            // and every node that lands queues its children behind
            // whatever is already waiting. Against a backend that reaches
            // a remote on a miss the wall clock is still depth
            // round-trips, but no read waits for its slowest sibling
            // before its own children go out -- a level walk paid that
            // barrier once per level, a round trip of idle transport
            // slots each time. Reads are polled BY this generator, so on
            // wasm (where the poll issues the request) every queued read
            // is on the wire together.
            //
            // Nothing here meters the reads out. Every queued read is
            // committed work the walk has decided it needs, bounded by
            // the tree's fanout and the caller's scope, and a cap at this
            // level cost a round trip per wave (lifting a cap of 16
            // measured 28.6 -> 9.2 download rounds intercontinental,
            // 31.7 -> 23.4 broadband, with duplicate fetches at zero
            // throughout, since a cap changes WHEN blocks are fetched,
            // never WHICH). How many may cross the wire at once, and
            // which go first, is the hydration scheduler's to decide per
            // remote site (`dialog_common::Scheduler`): a demand read is
            // admitted ahead of this walk's reads there, and a read still
            // queued there is dropped for free when the walk ends.
            //
            // Beside each node, where its keys begin and end, as far as the
            // nodes above it say, for a walk that asks (see [`Relevance`]).
            type Extent = (Option<Vec<u8>>, Option<Vec<u8>>);
            let mut queue: VecDeque<(Blake3Hash, Option<Box<Extent>>)> =
                VecDeque::from([(root, None)]);
            let mut reads = FuturesUnordered::new();
            loop {
                while let Some((hash, extent)) = queue.pop_front() {
                    let reading = &reading;
                    reads.push(async move {
                        // Read through the node cache, so a node it holds
                        // is answered from memory. A load verifies the bytes
                        // against the hash it was asked for, so `None`
                        // here is genuinely "not stored" -- a corrupt
                        // block raises instead, and still fails the walk.
                        let node = reading.read(&hash).perform(env).await;
                        (hash, extent, node)
                    });
                }
                let Some((hash, extent, node)) = reads.next().await else {
                    break;
                };
                let Some(node) = node? else {
                    yield Visit::Absent(hash);
                    continue;
                };

                if let NodeBody::Index(index) = node.body() {
                    match scope {
                        None => {
                            for link in index.links()? {
                                queue.push_back((link.node, None));
                            }
                        }
                        Some(scope) => {
                            // Keep exactly the children a read of the
                            // scope descends into. A read routes by the
                            // separators alone (`ArchivedIndex::route`,
                            // with a key below every separator clamped to
                            // child 0) and merges only the buffer of the
                            // link it took, and a write buffers each op on
                            // the link that same rule picks, so an op in
                            // a link's buffer lies in that link's routed
                            // span. The spans therefore settle relevance
                            // by themselves: no buffer is decoded, and no
                            // separator is rebuilt, which on a tree whose
                            // every block is local was most of a walk.
                            let mut kept = vec![false; index.len()];
                            for range in scope {
                                let first = index.route(range.start())?;
                                let last = index
                                    .children_within(core::ops::Bound::Included(range.end()))?
                                    .max(first + 1)
                                    .min(index.len());
                                for keep in kept.iter_mut().take(last).skip(first) {
                                    *keep = true;
                                }
                            }
                            for (at, keep) in kept.into_iter().enumerate() {
                                if !keep {
                                    continue;
                                }
                                let mut child = None;
                                if let Some(sought) = &sought {
                                    let above = extent.as_deref();
                                    let from = match at {
                                        0 => above.and_then(|(from, _)| from.clone()),
                                        at => Some(index.separator(at)?),
                                    };
                                    let to = match at + 1 < index.len() {
                                        true => Some(index.separator(at + 1)?),
                                        false => above.and_then(|(_, to)| to.clone()),
                                    };
                                    if !sought.may_hold(from.as_deref(), to.as_deref()) {
                                        continue;
                                    }
                                    child = Some(Box::new((from, to)));
                                }
                                queue.push_back((index.hash_at(at)?.clone(), child));
                            }
                        }
                    }
                }

                yield Visit::Present(node);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]

    use crate::helpers::Blocks;
    use anyhow::Result;
    use futures_util::StreamExt as _;

    use super::{Traversable as _, Visit};
    use crate::{Delta, PersistentTree};

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A tree deep enough to have real index nodes, keyed so the leading
    /// byte partitions it into regions the way the fact tree's tag
    /// byte does.
    async fn tagged_tree(
        storage: &mut Blocks,
        tags: &[u8],
        per_tag: u32,
    ) -> Result<PersistentTree<[u8; 5], Vec<u8>>> {
        let mut tree = PersistentTree::<[u8; 5], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for tag in tags {
            for i in 0..per_tag {
                let mut key = [0u8; 5];
                key[0] = *tag;
                key[1..].copy_from_slice(&i.to_be_bytes());
                tree = tree
                    .edit()
                    .insert(key, vec![*tag; 512], storage)
                    .await?
                    .persist(&mut delta)?;
                for (_, node) in delta.flush() {
                    storage.store(
                        node.buffer()
                            .expect("a node built from its block has one")
                            .clone(),
                    );
                }
            }
        }
        Ok(tree)
    }

    /// [`tagged_tree`] over any backend, so a test can observe the reads.
    async fn tagged_tree_over(
        storage: &crate::helpers::ObservingBlocks,
        tags: &[u8],
        per_tag: u32,
    ) -> Result<PersistentTree<[u8; 5], Vec<u8>>> {
        let mut tree = PersistentTree::<[u8; 5], Vec<u8>>::empty_in(crate::helpers::test_subject());
        let mut delta = Delta::zero();
        for tag in tags {
            for i in 0..per_tag {
                let mut key = [0u8; 5];
                key[0] = *tag;
                key[1..].copy_from_slice(&i.to_be_bytes());
                tree = tree
                    .edit()
                    .insert(key, vec![*tag; 512], storage)
                    .await?
                    .persist(&mut delta)?;
                for (_, node) in delta.flush() {
                    storage.store(
                        node.buffer()
                            .expect("a node built from its block has one")
                            .clone(),
                    );
                }
            }
        }
        Ok(tree)
    }

    /// A deep, narrow tree: a segment target small enough that a thousand
    /// tiny entries branch several levels deep, so a walk that pays a
    /// barrier per level pays several.
    async fn paced_tree_over(
        storage: &crate::helpers::ObservingBlocks,
        keys: core::ops::Range<u32>,
    ) -> Result<PersistentTree<[u8; 4], Vec<u8>>> {
        let manifest = crate::Manifest {
            max_segment: 512,
            frame_ceiling_factor: 0,
            ..crate::Manifest::default()
        };
        let mut tree = PersistentTree::<[u8; 4], Vec<u8>>::empty_with_manifest(
            crate::helpers::test_subject(),
            manifest,
        );
        let mut delta = Delta::zero();
        for i in keys {
            tree = tree
                .edit()
                .insert(i.to_be_bytes(), vec![i as u8], storage)
                .await?
                .persist(&mut delta)?;
            for (_, node) in delta.flush() {
                storage.store(
                    node.buffer()
                        .expect("a node built from its block has one")
                        .clone(),
                );
            }
        }
        Ok(tree)
    }

    fn tag_span(tag: u8) -> core::ops::RangeInclusive<Vec<u8>> {
        vec![tag]..=vec![tag, 0xFF, 0xFF, 0xFF, 0xFF]
    }

    /// Every entry a scoped walk's nodes hold that falls inside the scope
    /// must be exactly the set an unscoped walk would have surfaced there:
    /// pruning may cost extra nodes, never in-scope entries.
    #[dialog_common::test]
    async fn it_keeps_every_in_scope_entry() -> Result<()> {
        let mut storage = Blocks::new();
        let tree = tagged_tree(&mut storage, &[0, 1, 3], 1200).await?;
        let scope = [tag_span(0)];

        let collect = |scoped: bool| {
            let storage = &storage;
            let tree = &tree;
            let scope = &scope;
            async move {
                let visits = if scoped {
                    futures_util::future::Either::Left(
                        tree.traverse_available_within(storage, scope),
                    )
                } else {
                    futures_util::future::Either::Right(tree.traverse_available(storage))
                };
                futures_util::pin_mut!(visits);
                let mut keys: Vec<Vec<u8>> = Vec::new();
                let mut nodes = 0usize;
                while let Some(visit) = visits.next().await {
                    if let Visit::Present(node) = visit? {
                        nodes += 1;
                        if let crate::NodeBody::Segment(segment) = node.body() {
                            segment.for_each_entry::<[u8; 5], _>(|key, _| {
                                keys.push(key.to_vec());
                                Ok(())
                            })?;
                        }
                    }
                }
                keys.sort();
                anyhow::Ok((keys, nodes))
            }
        };

        let (all_keys, all_nodes) = collect(false).await?;
        let (scoped_keys, scoped_nodes) = collect(true).await?;

        let in_scope = |key: &Vec<u8>| key.first() == Some(&0u8);
        let expected: Vec<Vec<u8>> = all_keys.iter().filter(|k| in_scope(k)).cloned().collect();
        let got: Vec<Vec<u8>> = scoped_keys
            .iter()
            .filter(|k| in_scope(k))
            .cloned()
            .collect();

        assert_eq!(
            got, expected,
            "a scoped walk must surface every in-scope entry the full walk holds"
        );
        assert!(
            scoped_nodes < all_nodes,
            "scoping must actually prune: visited {scoped_nodes} of {all_nodes} nodes"
        );
        Ok(())
    }

    /// The whole key space as one scope is the unscoped walk.
    #[dialog_common::test]
    async fn it_matches_the_unscoped_walk_at_full_scope() -> Result<()> {
        let mut storage = Blocks::new();
        let tree = tagged_tree(&mut storage, &[0, 1, 3], 200).await?;
        let full = [Vec::new()..=vec![0xFF; 5]];

        let hashes = |scoped: bool| {
            let storage = &storage;
            let tree = &tree;
            let full = &full;
            async move {
                let visits = if scoped {
                    futures_util::future::Either::Left(
                        tree.traverse_available_within(storage, full),
                    )
                } else {
                    futures_util::future::Either::Right(tree.traverse_available(storage))
                };
                futures_util::pin_mut!(visits);
                let mut seen = Vec::new();
                while let Some(visit) = visits.next().await {
                    if let Visit::Present(node) = visit? {
                        seen.push(node.hash().clone());
                    }
                }
                seen.sort();
                anyhow::Ok(seen)
            }
        };

        assert_eq!(hashes(true).await?, hashes(false).await?);
        Ok(())
    }

    /// An in-scope op that exists ONLY as buffered novelty must keep the
    /// child it routes to.
    ///
    /// This pins the direction the scoped walk must never take: dropping a
    /// child whose in-scope content sits below every stored key. Such an
    /// op routes to child 0 (a key below every separator clamps there), so
    /// the walk keeps child 0 for a scope below the first separator, as
    /// the read it warms for descends into it.
    #[dialog_common::test]
    async fn it_keeps_a_child_whose_only_in_scope_content_is_buffered() -> Result<()> {
        let mut storage = Blocks::new();

        // Stored content is tag 2 and tag 3 only: every stored key, and
        // every separator, sits outside the tag-1 scope.
        let tree = tagged_tree(&mut storage, &[2, 3], 1200).await?;

        // Tag-1 keys exist ONLY as buffered novelty.
        let mut hitchhiker = crate::HitchhikerTree::open(&tree);
        for i in 0..4u32 {
            let mut key = [0u8; 5];
            key[0] = 1;
            key[1..].copy_from_slice(&i.to_be_bytes());
            hitchhiker = hitchhiker.insert(key, vec![0u8; 8], &storage).await?;
        }
        let mut delta = Delta::zero();
        let root = hitchhiker.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(
                node.buffer()
                    .expect("a node built from its block has one")
                    .clone(),
            );
        }
        let tree = PersistentTree::<[u8; 5], Vec<u8>>::at(crate::helpers::test_subject(), root);

        // Fixture check: the ops must live as novelty, or this pins nothing.
        let buffered = |tree: &PersistentTree<[u8; 5], Vec<u8>>| {
            let storage = &storage;
            let tree = tree.clone();
            async move {
                let visits = tree.traverse_available(storage);
                futures_util::pin_mut!(visits);
                let mut count = 0usize;
                while let Some(visit) = visits.next().await {
                    if let Visit::Present(node) = visit?
                        && let crate::NodeBody::Index(index) = node.body()
                    {
                        count += index
                            .all_novelty::<[u8; 5]>()?
                            .into_iter()
                            .filter(|entry| entry.key[0] == 1)
                            .count();
                    }
                }
                anyhow::Ok(count)
            }
        };
        assert_eq!(
            buffered(&tree).await?,
            4,
            "fixture: the in-scope ops must live as novelty, not in a leaf"
        );

        let scope = [tag_span(1)];
        let mut found = 0usize;
        let visits = tree.traverse_available_within(&storage, &scope);
        futures_util::pin_mut!(visits);
        while let Some(visit) = visits.next().await {
            if let Visit::Present(node) = visit? {
                match node.body() {
                    crate::NodeBody::Segment(segment) => {
                        segment.for_each_entry::<[u8; 5], _>(|key, _| {
                            if key[0] == 1 {
                                found += 1;
                            }
                            Ok(())
                        })?;
                    }
                    crate::NodeBody::Index(index) => {
                        found += index
                            .all_novelty::<[u8; 5]>()?
                            .into_iter()
                            .filter(|entry| entry.key[0] == 1)
                            .count();
                    }
                }
            }
        }

        assert_eq!(
            found, 4,
            "a scoped walk must surface in-scope ops that live only as novelty"
        );
        Ok(())
    }

    /// In-scope ops buffered between two stored regions are reached, and
    /// the walk decodes no buffer to reach them: the spans a read routes by
    /// are where a write buffered them.
    #[dialog_common::test]
    async fn it_reaches_ops_buffered_between_stored_regions() -> Result<()> {
        let mut storage = Blocks::new();
        let tree = tagged_tree(&mut storage, &[0, 3], 1200).await?;

        let mut hitchhiker = crate::HitchhikerTree::open(&tree);
        for i in 0..4u32 {
            let mut key = [0u8; 5];
            key[0] = 1;
            key[1..].copy_from_slice(&i.to_be_bytes());
            hitchhiker = hitchhiker.insert(key, vec![0u8; 8], &storage).await?;
        }
        let mut delta = Delta::zero();
        let root = hitchhiker.persist(&mut delta)?;
        for (_, node) in delta.flush() {
            storage.store(node.buffer()?.clone());
        }
        let tree = PersistentTree::<[u8; 5], Vec<u8>>::at(crate::helpers::test_subject(), root);

        let scope = [tag_span(1)];
        let before = crate::helpers::buffer_decodes();
        let mut nodes = Vec::new();
        {
            let visits = tree.traverse_available_within(&storage, &scope);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                if let Visit::Present(node) = visit? {
                    nodes.push(node);
                }
            }
        }
        assert_eq!(
            crate::helpers::buffer_decodes() - before,
            0,
            "the walk decides which children to keep without decoding a buffer"
        );

        assert!(
            nodes.iter().any(|node| matches!(
                node.body(),
                crate::NodeBody::Index(index) if index.novelty_len() > 0
            )),
            "fixture: the walk must pass buffers it could have decoded"
        );
        let visited = nodes.len();
        let mut found = 0usize;
        for node in &nodes {
            match node.body() {
                crate::NodeBody::Segment(segment) => {
                    segment.for_each_entry::<[u8; 5], _>(|key, _| {
                        if key[0] == 1 {
                            found += 1;
                        }
                        Ok(())
                    })?;
                }
                crate::NodeBody::Index(index) => {
                    found += index
                        .all_novelty::<[u8; 5]>()?
                        .into_iter()
                        .filter(|entry| entry.key[0] == 1)
                        .count();
                }
            }
        }

        let mut all = 0usize;
        {
            let visits = tree.traverse_available(&storage);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                if matches!(visit?, Visit::Present(_)) {
                    all += 1;
                }
            }
        }
        assert_eq!(found, 4, "every in-scope op is reached, buffered or stored");
        assert!(
            visited < all,
            "the scope still prunes: visited {visited} of {all}"
        );
        Ok(())
    }

    /// A scope the tree's keys cannot meet prunes every child whose span
    /// is bounded away from it.
    ///
    /// The rightmost child is the documented exception: a link carries only
    /// a lower bound, and the last one has no successor to bound it above,
    /// so its span runs open to the top of the key space and it is kept.
    /// That is the conservative direction — over-retain, never over-drop —
    /// and it is the same bound `TreeDifference::retain_scope` works with.
    #[dialog_common::test]
    async fn it_prunes_a_scope_the_tree_cannot_meet() -> Result<()> {
        let mut storage = Blocks::new();
        let tree = tagged_tree(&mut storage, &[0, 1], 400).await?;
        let scope = [tag_span(0xFE)];

        let mut all = 0usize;
        {
            let visits = tree.traverse_available(&storage);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                if matches!(visit?, Visit::Present(_)) {
                    all += 1;
                }
            }
        }

        let mut pruned = 0usize;
        {
            let visits = tree.traverse_available_within(&storage, &scope);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                if matches!(visit?, Visit::Present(_)) {
                    pruned += 1;
                }
            }
        }

        assert!(
            all > 2,
            "the fixture must have real branching to prune (got {all} nodes)"
        );
        assert!(
            pruned < all,
            "an unmeetable scope must prune: kept {pruned} of {all}"
        );
        Ok(())
    }

    /// The per-level fan-out must survive a consumer that takes ONE item
    /// per poll.
    ///
    /// The level's reads live inside this generator, and the generator
    /// only runs while its consumer polls it. A consumer that awaits each
    /// visit before asking for the next is the common shape (a download
    /// draining the walk), so the fan-out has to hold under exactly that
    /// discipline, and it has to be asserted: a reactor-backed runtime
    /// would carry the sockets regardless of who polls and hide a walk
    /// that had quietly gone one read at a time.
    ///
    /// `ObservingBlocks` yields once inside every read, so an overlap
    /// here means the reads genuinely coexisted rather than merely
    /// completing back to back.
    /// The walk is a continuation queue, not a level walk: a node's
    /// children are queued the moment it lands, so under a connection
    /// cap a child is requested while its parent's siblings
    /// are still in flight. A level walk drains a level before opening
    /// the next -- every read of the level awaited before the next
    /// level's first goes out -- which over a capped transport is a
    /// round trip of idle slots per level; on a deep tree that is most
    /// of the walk.
    #[dialog_common::test]
    async fn it_walks_without_level_barriers() -> Result<()> {
        use crate::helpers::ObservingBlocks;

        // Two slots, like a browser holding few connections to a host:
        // the cap is what makes the reader's shape visible in the order
        // reads start and complete (see `ObservingBlocks::with_capacity`).
        let backend = ObservingBlocks::with_capacity(2);
        let storage = backend.clone();
        let tree = paced_tree_over(&storage, 0..1200).await?;
        let levels = backend
            .levels_of::<[u8; 4], Vec<u8>>(tree.root().clone())
            .await?;
        assert!(
            levels.len() >= 3,
            "the fixture must be deep (got {} levels)",
            levels.len()
        );

        backend.reset();
        let visits = tree.traverse_available(&storage);
        futures_util::pin_mut!(visits);
        let mut seen = 0usize;
        while let Some(visit) = visits.next().await {
            match visit? {
                Visit::Present(_) => seen += 1,
                Visit::Absent(hash) => panic!("a complete tree has no absent node: {hash}"),
            }
        }
        assert!(seen > 8, "the walk must visit a real tree (saw {seen})");

        let overlapped = levels
            .windows(2)
            .filter(|pair| pair[0].len() > 1)
            .any(|pair| backend.requested_before_level_completed(&pair[0], &pair[1]));
        assert!(
            overlapped,
            "no child read was requested while its parent's level was still in flight, \
             over {} levels: the walk waits for the slowest read of each level \
             before it opens the next",
            levels.len()
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_overlaps_a_level_under_a_one_item_consumer() -> Result<()> {
        use crate::helpers::ObservingBlocks;

        let backend = ObservingBlocks::new();
        let storage = backend.clone();
        // Wide enough that a level holds many siblings to overlap.
        let tree = tagged_tree_over(&storage, &[0u8, 1, 3], 1200).await?;

        backend.reset();
        let visits = tree.traverse_available(&storage);
        futures_util::pin_mut!(visits);
        let mut seen = 0usize;
        while let Some(visit) = visits.next().await {
            match visit? {
                Visit::Present(_) => seen += 1,
                Visit::Absent(hash) => panic!("a complete tree has no absent node: {hash}"),
            }
        }

        let peak = backend.peak_reads_in_flight();
        assert!(seen > 3, "the walk must visit a real tree (saw {seen})");
        assert!(
            peak > 1,
            "a level's reads must overlap even when the consumer takes one \
             item per poll: peak was {peak} over {seen} nodes, so each read \
             cost its own round trip",
        );

        Ok(())
    }

    /// The same overlap, observed THROUGH A NESTED GENERATOR, the shape
    /// the download actually has.
    ///
    /// `snapshot.rs` wraps this walk in its own `try_stream!`: the outer
    /// generator drains `traverse` with a `while let` and yields each
    /// block onward, so the level's reads sit two generators deep under a
    /// one-item-per-poll consumer. The direct-consumer sibling pins the
    /// fan-out itself; this one pins that relaying it does not lose it.
    /// (The #492 hunt once suspected exactly this nesting; it was
    /// measured innocent, and the pin keeps it that way.)
    #[dialog_common::test]
    async fn it_overlaps_a_level_through_a_nested_generator() -> Result<()> {
        use crate::helpers::ObservingBlocks;

        let backend = ObservingBlocks::new();
        let storage = backend.clone();
        let tree = tagged_tree_over(&storage, &[0u8, 1, 3], 1200).await?;

        backend.reset();
        // Wrap the walk the way the snapshot export does: an outer
        // generator that drains it and re-yields each visit.
        let relayed = async_stream::try_stream! {
            let visits = tree.traverse_available(&storage);
            futures_util::pin_mut!(visits);
            while let Some(visit) = visits.next().await {
                let visit: Visit<[u8; 5], Vec<u8>> = visit?;
                yield visit;
            }
        };
        type Relayed = std::pin::Pin<
            Box<
                dyn futures_core::Stream<
                        Item = Result<Visit<[u8; 5], Vec<u8>>, crate::DialogSearchTreeError>,
                    >,
            >,
        >;
        let mut relayed: Relayed = Box::pin(relayed);

        let mut seen = 0usize;
        while let Some(visit) = relayed.next().await {
            match visit? {
                Visit::Present(_) => seen += 1,
                Visit::Absent(hash) => panic!("a complete tree has no absent node: {hash}"),
            }
        }

        let peak = backend.peak_reads_in_flight();
        assert!(seen > 3, "the walk must visit a real tree (saw {seen})");
        assert!(
            peak > 1,
            "a level's reads must still overlap when the walk is relayed \
             through an outer generator: peak was {peak} over {seen} nodes.",
        );

        Ok(())
    }
}
