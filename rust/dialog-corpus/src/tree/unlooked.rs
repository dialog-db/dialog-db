//! Writing without having looked.
//!
//! A write looks up what stands where it lands, so that a later retraction
//! covers every claim there. On a replica that holds a part of the tree the
//! leaf may be elsewhere, and with the remote away it cannot be had. A batch
//! that is let to ([`Told::unlooked`](super::Told::unlooked)) then writes on
//! what the replica does hold: what stood in the leaf stays, as beside a write
//! made on another device at the same time.
//!
//! One case does not come out alike. Where the leaf held the very value
//! written, both are at one key, and the versions the leaf held are gone from
//! the tree without a record that covers them, which a merge rests on not
//! happening. So the batch says which keys it wrote without looking, and
//! whoever commits it reads them once the remote answers and puts those
//! versions back, before anything leaves the device.

use std::sync::atomic::{AtomicBool, Ordering};

use dialog_capability::{Provider, Resume, Subject};
use dialog_common::ConditionalSync;
use dialog_search_tree::{DialogSearchTreeError, HitchhikerTree, Manifest, nodes};

use super::CorpusNode;
use crate::{ArchiveDelta, Datum, DialogCorpusError, Key, State};

/// The nodes `S` holds itself, with one that it does not hold read as a node
/// with nothing in it. It never asks a remote, and tells whether it came to
/// such a node ([`missed`](Self::missed)).
pub(super) struct AsHeld<'a, S> {
    store: &'a S,
    nothing: CorpusNode,
    missed: AtomicBool,
}

impl<'a, S> AsHeld<'a, S> {
    pub(super) fn new(
        store: &'a S,
        subject: &Subject,
        manifest: &Manifest,
    ) -> Result<Self, DialogCorpusError> {
        let empty: HitchhikerTree<Key, State<Datum>> =
            HitchhikerTree::empty(subject.clone(), manifest.clone());
        let mut delta = ArchiveDelta::zero();
        let root = empty.persist(delta.nodes())?;
        let nothing = delta.node(&root).ok_or_else(|| {
            DialogCorpusError::Tree("a tree with nothing in it has no root".to_string())
        })?;
        Ok(Self {
            store,
            nothing,
            missed: AtomicBool::new(false),
        })
    }

    /// Whether a read came to a node the replica does not hold, so that what
    /// it gave may leave out what stands.
    pub(super) fn missed(&self) -> bool {
        self.missed.load(Ordering::Relaxed)
    }
}

impl<S> Provider<nodes::Read<CorpusNode>> for AsHeld<'_, S>
where
    S: Provider<nodes::Read<CorpusNode>> + ConditionalSync,
{
    fn execute<'a>(
        &'a self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'a, Result<Option<CorpusNode>, DialogSearchTreeError>> {
        Resume::later(async move {
            Ok(match read.locally().perform(self.store).await? {
                Some(node) => Some(node),
                None => {
                    self.missed.store(true, Ordering::Relaxed);
                    Some(self.nothing.clone())
                }
            })
        })
    }
}

impl<S> Provider<nodes::Preload<CorpusNode>> for AsHeld<'_, S>
where
    S: ConditionalSync,
{
    fn execute<'a>(&'a self, _preload: nodes::Preload<CorpusNode>) -> Resume<'a, ()> {
        Resume::now(())
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use anyhow::Result;
    use dialog_capability::{Provider, Resume};
    use dialog_common::Buffer;
    use dialog_effects::archive::ArchiveError;
    use dialog_effects::{Rejection, blob};
    use dialog_search_tree::helpers::{Blocks, test_subject};
    use dialog_search_tree::{DialogSearchTreeError, Manifest, nodes};
    use dialog_storage::DialogStorageError;
    use futures_util::stream;

    use crate::history::{Edition, Origin, Version};
    use crate::key::history_key_of;
    use crate::merge::covered_keys;
    use crate::tree::hidden::{Outcome, Unseen, settled};
    use crate::tree::{Corpus, CorpusExt as _, CorpusNode, Replaced, Stamp, Told, WriteScope};
    use crate::{
        ArchiveDelta, BufferedBatch, Cardinality, DialogCorpusError, EntityKey, Fact, Instruction,
        Key, SpineSlot, Value, apply_buffered, coverage_key,
    };

    /// How the remote of a [`Part`] answers.
    #[derive(Clone, Copy)]
    enum Remote {
        /// Not at all: there is no network.
        Away,
        /// That it does not do this.
        Refuses,
    }

    /// A replica that holds some of the nodes, and a remote with the rest.
    #[derive(Clone)]
    struct Part {
        here: Blocks,
        remote: Remote,
        asked: Arc<AtomicUsize>,
    }

    impl Provider<nodes::Read<CorpusNode>> for Part {
        fn execute(
            &self,
            read: nodes::Read<CorpusNode>,
        ) -> Resume<'_, Result<Option<CorpusNode>, DialogSearchTreeError>> {
            Resume::later(async move {
                let local = read.local;
                if let Some(node) = read.perform(&self.here).await? {
                    return Ok(Some(node));
                }
                if local {
                    return Ok(None);
                }
                self.asked.fetch_add(1, Ordering::Relaxed);
                let reason = "asked of the remote".to_string();
                Err(DialogStorageError::Rejected(match self.remote {
                    Remote::Away => Rejection::Unavailable {
                        reason,
                        retry_after: None,
                    },
                    Remote::Refuses => Rejection::Unsupported { reason },
                })
                .into())
            })
        }
    }

    impl Provider<nodes::Preload<CorpusNode>> for Part {
        fn execute(&self, _preload: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
            Resume::now(())
        }
    }

    impl Provider<blob::Load> for Part {
        fn execute(&self, load: blob::Load) -> Resume<'_, Result<Option<Buffer>, ArchiveError>> {
            Provider::<blob::Load>::execute(&self.here, load)
        }
    }

    fn fact(at: usize, value: &str) -> Fact {
        Fact {
            the: "test/field".parse().unwrap(),
            of: format!("user:{at}").parse().unwrap(),
            is: Value::String(value.to_string()),
        }
    }

    fn version(origin: u8, edition: u64) -> Version {
        Version::new(Origin::from([origin; 32]), Edition::new(edition))
    }

    /// A tree of 600 users on `whole`, and a replica that holds its root alone.
    async fn part(whole: &Blocks, remote: Remote) -> Result<(Corpus, Part)> {
        let mut tree = Corpus::empty_in(test_subject());
        let mut delta = ArchiveDelta::zero();
        let users = (0..600).map(|at| Instruction::Assert(fact(at, "old"), Cardinality::Many));
        apply_buffered(
            &mut tree,
            whole,
            &mut delta,
            Some(version(1, 1)),
            stream::iter(users.collect::<Vec<_>>()),
            true,
        )
        .await?;
        delta.flush_into(whole);
        let here = Blocks::new();
        here.store(whole.get(tree.root()).expect("the root was stored"));
        let part = Part {
            here,
            remote,
            asked: Arc::default(),
        };
        Ok((tree, part))
    }

    /// Commits `writes` on what `part` holds, and gives the tree with the keys
    /// written without a look.
    async fn write(
        whole: &Blocks,
        tree: &Corpus,
        part: &Part,
        writes: Vec<Instruction>,
    ) -> Result<(Corpus, Vec<Key>), DialogCorpusError> {
        let mut keys = Vec::new();
        let batch = BufferedBatch::apply_telling(
            &SpineSlot::new(),
            tree,
            part,
            Stamp::Fresh(version(2, 2)),
            Replaced::default(),
            stream::iter(writes),
            WriteScope::Application,
            Told {
                unlooked: Some(&mut keys),
                ..Told::default()
            },
        )
        .await?;
        let mut delta = ArchiveDelta::zero();
        let tree = batch.seal(part, &mut delta, false).await?;
        delta.flush_into(whole);
        Ok((tree, keys))
    }

    /// The values of user `at`, with the versions each stands under.
    async fn held(whole: &Blocks, tree: &Corpus, at: usize) -> Result<Vec<(Value, Vec<Version>)>> {
        let Fact { the, of, .. } = fact(at, "");
        let mut held = Vec::new();
        for value in ["new", "old"] {
            let key = EntityKey::from_fact(&fact(at, value), &tree.manifest(whole).await?);
            if let Some(crate::State::Added(datum)) = tree.get(&key.into_key(), whole).await? {
                held.push((
                    Value::String(value.to_string()),
                    datum.versions().copied().collect(),
                ));
            }
        }
        assert_eq!(
            tree.select_data(whole.clone(), &of, &the).await?.len(),
            held.len()
        );
        Ok(held)
    }

    /// With the remote away an assertion lands on what the replica holds, and
    /// the batch names the key of each. What stood in the leaf stays, but for
    /// the versions at the very key written: those are what must be put back.
    #[dialog_common::test]
    async fn it_names_the_keys_it_wrote_without_a_look() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let writes = [
            (fact(3, "old"), Cardinality::Many),
            (fact(300, "new"), Cardinality::One),
            (fact(9000, "new"), Cardinality::One),
        ];
        let manifest = tree.manifest(&whole).await?;
        let expected: Vec<Key> = writes
            .iter()
            .map(|(fact, _)| EntityKey::from_fact(fact, &manifest).into_key())
            .collect();
        let writes = writes.map(|(fact, cardinality)| Instruction::Assert(fact, cardinality));

        let (written, keys) = write(&whole, &tree, &part, writes.to_vec()).await?;

        assert_eq!(keys, expected);
        let (old, new) = (
            Value::String("old".to_string()),
            Value::String("new".to_string()),
        );
        assert_eq!(
            held(&whole, &written, 3).await?,
            [(old.clone(), vec![version(2, 2)])],
            "the version that stood there is what the key is named for"
        );
        assert_eq!(
            held(&whole, &written, 300).await?,
            [
                (new.clone(), vec![version(2, 2)]),
                (old.clone(), vec![version(1, 1)])
            ]
        );
        assert_eq!(
            held(&whole, &written, 9000).await?,
            [(new, vec![version(2, 2)])]
        );
        assert_eq!(
            held(&whole, &written, 4).await?,
            [(old, vec![version(1, 1)])]
        );
        Ok(())
    }

    /// A replica that holds the leaf names nothing, and neither does a write
    /// that finds its value in what the replica holds and so writes nothing.
    #[dialog_common::test]
    async fn it_names_no_key_it_looked_at_or_did_not_write() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let full = Part {
            here: whole.clone(),
            ..part.clone()
        };
        let one = |value| Instruction::Assert(fact(3, value), Cardinality::One);
        let (_, keys) = write(&whole, &tree, &full, vec![one("new")]).await?;
        assert_eq!(keys, []);

        let (_, keys) = write(&whole, &tree, &part, vec![one("new"), one("new")]).await?;
        assert_eq!(keys.len(), 1);
        Ok(())
    }

    /// One write that finds the remote away is enough: the rest of the batch
    /// does not ask it again.
    #[dialog_common::test]
    async fn it_asks_a_remote_that_is_away_no_more_than_a_batch_that_fails() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let writes: Vec<_> = (0..600)
            .step_by(40)
            .map(|at| Instruction::Assert(fact(at, "old"), Cardinality::Many))
            .collect();
        let refused = BufferedBatch::apply_telling(
            &SpineSlot::new(),
            &tree,
            &part,
            Stamp::Fresh(version(2, 2)),
            Replaced::default(),
            stream::iter(writes.clone()),
            WriteScope::Application,
            Told::default(),
        )
        .await;
        assert!(matches!(
            refused.err(),
            Some(DialogCorpusError::Rejected(Rejection::Unavailable { .. }))
        ));
        let today = part.asked.swap(0, Ordering::Relaxed);
        assert!(today > 1);

        let (_, keys) = write(&whole, &tree, &part, writes.clone()).await?;
        assert_eq!(keys.len(), writes.len());
        assert_eq!(part.asked.load(Ordering::Relaxed), today);
        Ok(())
    }

    /// A retraction says which claims it withdraws, so it is refused where it
    /// cannot see them. So is an assertion whose remote did answer.
    #[dialog_common::test]
    async fn it_refuses_a_retraction_and_an_answered_read() -> Result<()> {
        let whole = Blocks::new();
        let (tree, away) = part(&whole, Remote::Away).await?;
        let retract = vec![Instruction::Retract(fact(3, "old"))];
        let refused = write(&whole, &tree, &away, retract).await.err();
        assert!(
            matches!(
                refused,
                Some(DialogCorpusError::Rejected(Rejection::Unavailable { .. }))
            ),
            "{refused:?}"
        );

        let (tree, refusing) = part(&whole, Remote::Refuses).await?;
        for cardinality in [Cardinality::Many, Cardinality::One] {
            let assert = vec![Instruction::Assert(fact(3, "old"), cardinality)];
            let refused = write(&whole, &tree, &refusing, assert).await.err();
            assert!(
                matches!(
                    refused,
                    Some(DialogCorpusError::Rejected(Rejection::Unsupported { .. }))
                ),
                "{refused:?}"
            );
        }
        Ok(())
    }

    /// What settling `writes`, each a key and the version it was written
    /// under on `before`, makes of `tree`.
    async fn settle(
        whole: &Blocks,
        tree: &Corpus,
        before: &Corpus,
        writes: &[(Key, Version)],
    ) -> Result<(Corpus, usize)> {
        let writes: Vec<Unseen> = writes
            .iter()
            .map(|(key, version)| Unseen {
                before: before.clone(),
                key: key.clone(),
                version: *version,
                late: false,
            })
            .collect();
        let (entries, _) = settled(tree, &writes, &version(2, 9), whole).await?;
        let count = entries.len();
        let (mut tree, mut delta) = (tree.clone(), ArchiveDelta::zero());
        tree.record(whole, &mut delta, entries.into()).await?;
        delta.flush_into(whole);
        Ok((tree, count))
    }

    /// Commits `writes` under `version` with everything at hand.
    async fn commit(
        whole: &Blocks,
        tree: &Corpus,
        version: Version,
        writes: Vec<Instruction>,
    ) -> Result<Corpus> {
        let (mut tree, mut delta) = (tree.clone(), ArchiveDelta::zero());
        let writes = stream::iter(writes);
        apply_buffered(&mut tree, whole, &mut delta, Some(version), writes, true).await?;
        delta.flush_into(whole);
        Ok(tree)
    }

    /// The versions a record of `by` covers for the fact.
    async fn covered(
        whole: &Blocks,
        tree: &Corpus,
        by: Version,
        fact: &Fact,
    ) -> Result<Vec<Version>> {
        let key = coverage_key(&by, &fact.of, &fact.the, &fact.is, &Manifest::default());
        Ok(match tree.get(&key, whole).await? {
            Some(crate::State::Added(datum)) => datum.supersedes.clone(),
            _ => Vec::new(),
        })
    }

    /// The versions a write hid are put back beside it while it stands, and
    /// covered by a record once it was taken out. Settled again, nothing is
    /// left to do for the first, and the second comes to the same.
    #[dialog_common::test]
    async fn it_puts_back_or_covers_what_a_write_hid() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let assert = |at, value| Instruction::Assert(fact(at, value), Cardinality::Many);
        let writes = vec![assert(3, "old"), assert(9000, "new")];
        let (written, keys) = write(&whole, &tree, &part, writes).await?;
        let notes: Vec<(Key, Version)> = keys.into_iter().map(|key| (key, version(2, 2))).collect();

        let (standing, count) = settle(&whole, &written, &tree, &notes).await?;
        assert_eq!(count, 3, "one fact in three orders, and no record");
        let old = Value::String("old".to_string());
        let both = vec![version(1, 1), version(2, 2)];
        assert_eq!(held(&whole, &standing, 3).await?, [(old, both)]);
        let (_, count) = settle(&whole, &standing, &tree, &notes).await?;
        assert_eq!(count, 0, "it is settled");

        let retract = vec![Instruction::Retract(fact(3, "old"))];
        let taken = commit(&whole, &written, version(2, 3), retract).await?;
        let gone = fact(3, "old");
        assert_eq!(
            covered(&whole, &taken, version(2, 3), &gone).await?,
            [version(2, 2)],
            "whoever took it out saw this one alone"
        );
        let (taken, count) = settle(&whole, &taken, &tree, &notes).await?;
        assert_eq!(count, 2, "a record and what it covers");
        assert_eq!(held(&whole, &taken, 3).await?, []);
        assert_eq!(
            covered(&whole, &taken, version(2, 9), &gone).await?,
            [version(1, 1)]
        );
        Ok(())
    }

    /// Two such writes at one key, the later over a tree that does not show the
    /// earlier: each asks for its own, the later first.
    #[dialog_common::test]
    async fn it_settles_a_write_that_hid_another() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let old = || vec![Instruction::Assert(fact(3, "old"), Cardinality::Many)];
        let (first, keys) = write(&whole, &tree, &part, old()).await?;
        let key = keys[0].clone();
        // The tree a commit under a later version leaves where it saw nothing.
        let last = version(2, 4);
        let bare = Corpus::empty_in(test_subject());
        let other = commit(&whole, &bare, last, old()).await?;
        let mut hiding = first.clone();
        let mut delta = ArchiveDelta::zero();
        let mut entries = Vec::new();
        for key in covered_keys(&key).expect("the key reads") {
            let entry = other.get(&key, &whole).await?.expect("it was written");
            entries.push((key, entry));
        }
        let record = history_key_of(&key, &last);
        let entry = other.get(&record, &whole).await?.expect("it is recorded");
        entries.push((record, entry));
        hiding.record(&whole, &mut delta, entries.into()).await?;
        delta.flush_into(&whole);

        let unseen = |before: &Corpus, version| Unseen {
            before: before.clone(),
            key: key.clone(),
            version,
            late: false,
        };
        let writes = [unseen(&tree, version(2, 2)), unseen(&first, last)];
        let (entries, outcomes) = settled(&hiding, &writes, &version(2, 9), &whole).await?;
        assert_eq!(outcomes, [Outcome::Hid, Outcome::Hid]);
        let mut delta = ArchiveDelta::zero();
        hiding.record(&whole, &mut delta, entries.into()).await?;
        delta.flush_into(&whole);
        assert_eq!(
            held(&whole, &hiding, 3).await?,
            [(
                Value::String("old".to_string()),
                vec![version(1, 1), version(2, 2), last]
            )]
        );
        Ok(())
    }

    /// A commit that stopped before its head moved leaves its version to the
    /// next, and its note names a write that never was. What stands is left.
    #[dialog_common::test]
    async fn it_leaves_what_stands_where_the_write_never_landed() -> Result<()> {
        let whole = Blocks::new();
        let (tree, part) = part(&whole, Remote::Away).await?;
        let old = vec![Instruction::Assert(fact(3, "old"), Cardinality::Many)];
        let (_, keys) = write(&whole, &tree, &part, old).await?;

        let other = vec![Instruction::Assert(fact(4, "new"), Cardinality::Many)];
        let next = commit(&whole, &tree, version(2, 2), other).await?;
        let notes = [(keys[0].clone(), version(2, 2))];
        let (next, count) = settle(&whole, &next, &tree, &notes).await?;
        assert_eq!(count, 0);
        assert_eq!(
            held(&whole, &next, 3).await?,
            [(Value::String("old".to_string()), vec![version(1, 1)])]
        );
        Ok(())
    }
}
