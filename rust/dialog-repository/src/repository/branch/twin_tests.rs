//! Two replicas that write under one key at unequal editions (#1832).
//!
//! A backup restored on a second machine writes with its original's key, so
//! both mint the same versions for commits of their own. Whatever the
//! editions of the two heads, and whoever carried one side's commits to the
//! other, no commit is lost without an error; and a replica that is the only
//! one to write under its key is never refused.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use std::fs;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use anyhow::{Context as _, Result};
use dialog_capability::{Capability, Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_common::helpers::entropy;
use dialog_corpus::history::{EDITION_CEILING, Edition, Origin, Version, Watermark};
use dialog_corpus::{
    ArchiveDelta, Cardinality, Changes, Datum, Fact, Instruction, Selector, State, Update as _,
    Value, context_entry, history_key,
};
use dialog_effects::authority::Attest;
use dialog_effects::credential::prelude::*;
use dialog_effects::memory::{self, MemoryError, Publish, Resolve};
use dialog_effects::storage::{Directory, Location};
#[cfg(not(target_arch = "wasm32"))]
use dialog_peer::helpers::test_owned;
use dialog_peer::helpers::{Seed, onboard, test_grant, test_state, test_storage, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_query::{InductiveRule, Statement as _};
use dialog_remote_fs::FsAddress;
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace;
use dialog_storage::provider::{FileSystem, Storage, storage::VolatileSpace};
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use futures_util::{TryStreamExt as _, stream};
use serde_json::json;

use crate::helpers::{Counting, Order, connect};
use crate::repository::archive::{erased, persist};
use crate::{
    Branch, ConnectedBranch, Download, Index, PullError, PushError, RepositoryExt as _, Revision,
    SiteAddress, TreeReference,
};

mod false_claim_tests;
mod random_history_tests;

/// A replica of one repository, on storage of its own.
pub(super) struct Replica<S: PeerSpace> {
    pub(super) session: Peer<S, Session>,
    pub(super) branch: Branch,
    /// The branch at each remote, in the order of [`World::remotes`].
    pub(super) remotes: Vec<ConnectedBranch>,
}

/// One repository, the remotes it is synced through, and the keys its
/// replicas write under.
pub(super) struct World {
    seed: Seed,
    remotes: Vec<SiteAddress>,
}

impl World {
    pub(super) async fn new(remotes: usize) -> Result<Self> {
        Self::seeded(1832, remotes).await
    }

    pub(super) async fn seeded(seed: u64, remotes: usize) -> Result<Self> {
        let seed = Seed::new(seed);
        let space = seed.credential("space").await?;
        let mut addresses = Vec::new();
        for _ in 0..remotes {
            let location = Location::new(Directory::Temp, unique_name("twin"));
            let site = FileSystem::open(&location).await?;
            let credential = dialog_credentials::Credential::Signer(space.clone());
            space
                .did()
                .credential()
                .key("self")
                .save(credential)
                .perform(&site)
                .await?;
            addresses.push(SiteAddress::Fs(FsAddress::new(location)));
        }
        Ok(Self {
            seed,
            remotes: addresses,
        })
    }

    /// A replica with nothing local, that writes as `writer`: two of one
    /// writer mint under one origin, as a backup and its original do.
    pub(super) async fn replica<S: PeerSpace>(
        &self,
        writer: &str,
        disk: Disk<S>,
    ) -> Result<Replica<S>> {
        let credential = self.seed.credential(writer).await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(disk.base.clone(), "home"))
            .space(test_state(&credential.did()))
            .with(disk.storage)
            .grant(test_grant().await)
            .base(disk.base)
            .await?;
        onboard(&peer).await?;
        let session = peer
            .session(b"worker")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        let repository = peer
            .space("notes".to_string())
            .create()
            .with_credential(self.seed.signer("space").await?)
            .perform(&session)
            .await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let mut remotes = Vec::new();
        for (at, address) in self.remotes.iter().enumerate() {
            let name = format!("origin{at}");
            let remote = connect(&name, address.clone(), repository.did(), &session).await?;
            remotes.push(remote.branch("main").open().perform(&session).await?);
        }
        Ok(Replica {
            session,
            branch,
            remotes,
        })
    }
}

pub(super) fn note(of: &str) -> Result<Instruction> {
    let fact = Fact {
        the: "note/body".parse()?,
        of: format!("note:{of}").parse()?,
        is: Value::String(of.into()),
    };
    Ok(Instruction::Assert(fact, Cardinality::Many))
}

/// The note `of`, for a transaction.
pub(super) fn noted(of: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let (note, body) = (format!("note:{of}"), Value::String(of.into()));
    let many = Cardinality::Many;
    changes.associate("note/body".parse()?, note.parse()?, body, many);
    Ok(changes)
}

/// Where a replica keeps what it holds.
pub(super) struct Disk<S: Clone> {
    storage: Storage<S>,
    base: Directory,
}

pub(super) async fn volatile() -> Result<Disk<VolatileSpace>> {
    Ok(Disk {
        storage: test_storage().await,
        base: Directory::Temp,
    })
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn directory(root: &tempfile::TempDir) -> Result<Disk<NativeSpace>> {
    let path = root.path().join(unique_name("disk"));
    fs::create_dir_all(&path)?;
    Ok(Disk {
        storage: test_owned(Storage::default()).await,
        base: Directory::At(path.to_string_lossy().into_owned()),
    })
}

impl<S: PeerSpace> Replica<S> {
    pub(super) async fn write(&self, of: &str) -> Result<()> {
        self.branch
            .commit(stream::iter(vec![note(of)?]))
            .perform(&self.session)
            .await?;
        Ok(())
    }

    pub(super) async fn write_all(&self, who: &str, many: usize) -> Result<Vec<String>> {
        let mut written = Vec::new();
        for at in 0..many {
            let of = format!("{who}{at}");
            self.write(&of).await?;
            written.push(of);
        }
        Ok(written)
    }

    pub(super) async fn pull(&self, remote: usize) -> Result<Option<Revision>, PullError> {
        self.branch
            .pull(Download::MinimalRanges)
            .from(&self.remotes[remote])
            .perform(&self.session)
            .await
    }

    pub(super) async fn push(&self, remote: usize) -> Result<Option<Revision>, PushError> {
        self.branch
            .push()
            .to(&self.remotes[remote])
            .perform(&self.session)
            .await
    }

    /// Open the branch again, as the next process does.
    async fn reopen(&mut self) -> Result<()> {
        let space = self.session.space("notes".to_string()).open();
        let repository = space.perform(&self.session).await?;
        self.branch = repository
            .branch("main")
            .open()
            .perform(&self.session)
            .await?;
        Ok(())
    }

    /// Commit an effect that copies each `cmd/done` into `log/seen`, and the
    /// note `beside` it. It requires a kind, which doesn't fire it, so taking
    /// away what it wrote doesn't either.
    async fn save_an_effect(&self, beside: &str) -> Result<()> {
        let text = |the: &str| json!({ "the": the, "as": "text:" });
        let var = |name: &str| json!({ "?": { "name": name } });
        let effect: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "seen": text("log/seen") } },
            "when": [
                {
                    "assert": { "with": { "done": text("cmd/done") } },
                    "where": { "this": var("this"), "done": var("seen") }
                },
                {
                    "assert": { "with": { "kind": text("doc/kind") } },
                    "where": { "this": var("this"), "kind": var("kind") }
                }
            ],
            "unless": [{
                "assert": { "with": { "seen": text("log/seen") } },
                "where": { "this": var("this"), "seen": var("seen") }
            }]
        }))?;
        let trigger = Some("cmd/done".into());
        let mut changes = noted(beside)?;
        effect.labeled(Label { trigger })?.assert(&mut changes);
        self.land(changes).await
    }

    /// Commit `cmd/done` of `of`, which runs the effect, and the note
    /// `beside` it.
    async fn dispatch(&self, of: &str, beside: &str) -> Result<()> {
        let mut changes = noted(beside)?;
        let done = Value::String("done".into());
        changes.associate("cmd/done".parse()?, of.parse()?, done, Cardinality::Many);
        let kind = Value::String("note".into());
        changes.associate("doc/kind".parse()?, of.parse()?, kind, Cardinality::One);
        self.land(changes).await
    }

    async fn land(&self, changes: Changes) -> Result<()> {
        let transaction = self.branch.transaction().assert(changes);
        transaction
            .commit()
            .publish()
            .perform(&self.session)
            .await?;
        self.branch.refresh(&self.session).await?;
        Ok(())
    }

    /// What the effect wrote since last asked, which this takes away.
    async fn fired(&self) -> Result<Vec<String>> {
        let seen: Vec<Fact> = self
            .branch
            .claims()
            .select(Selector::new().the("log/seen".parse()?))
            .to_owned()
            .perform(&self.session)
            .await?
            .map_ok(|fact| Fact {
                the: fact.the,
                of: fact.of,
                is: fact.is,
            })
            .try_collect()
            .await?;
        let fired = seen.iter().map(|fact| fact.of.to_string()).collect();
        if !seen.is_empty() {
            let taken: Vec<_> = seen.into_iter().map(Instruction::Retract).collect();
            let commit = self.branch.commit(stream::iter(taken));
            commit.perform(&self.session).await?;
        }
        Ok(fired)
    }

    /// What this replica reads.
    pub(super) async fn notes(&self) -> Result<Vec<String>> {
        let mut notes: Vec<String> = self
            .branch
            .claims()
            .select(Selector::new().the("note/body".parse()?))
            .to_owned()
            .perform(&self.session)
            .await?
            .map_ok(|fact| fact.of.to_string().replace("note:", ""))
            .try_collect()
            .await?;
        notes.sort();
        Ok(notes)
    }

    /// Pull and push `remote` as a sync loop does, both of which land.
    pub(super) async fn sync(&self, remote: usize) -> Result<()> {
        self.pull(remote).await?;
        self.push(remote).await?;
        Ok(())
    }

    /// A pull of `remote` is refused as a writer racing itself, a push of it
    /// is refused too, and neither changes this replica.
    async fn is_refused(&self, remote: usize, case: &str) -> Result<()> {
        let (head, tracked) = (self.branch.revision(), self.branch.tracked());
        let pulled = self.pull(remote).await;
        assert!(
            matches!(
                &pulled,
                Err(PullError::WriterRacedItself { ours, .. }) if Some(&**ours) == head.as_ref()
            ),
            "{case}: the pull is refused: {pulled:?}"
        );
        let pushed = self.push(remote).await;
        assert!(
            matches!(
                &pushed,
                Err(PushError::WriterRacedItself { .. } | PushError::NonFastForward { .. })
            ),
            "{case}: the push is refused: {pushed:?}"
        );
        assert_eq!(self.branch.revision(), head, "{case}: the head stays");
        assert_eq!(self.branch.tracked(), tracked, "{case}: the base stays");
        Ok(())
    }
}

fn all(parts: &[&[String]]) -> Vec<String> {
    let mut all: Vec<String> = parts.iter().flat_map(|part| part.to_vec()).collect();
    all.push("base".to_string());
    all.sort();
    all
}

/// How the first twin's commits reach the second.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// It pushed them itself.
    Itself,
    /// Another writer merged them with a commit of its own.
    Merged,
    /// Another writer built on them.
    BuiltOn,
}

/// Two twins write `ours` and `theirs` commits on one pushed head. The first
/// one's reach the remote by `way`; then the second pulls and pushes.
async fn race<S: PeerSpace>(
    world: &World,
    disks: [Disk<S>; 3],
    (ours, theirs): (usize, usize),
    way: Way,
) -> Result<()> {
    let case = format!("{ours} and {theirs} commits, {way:?}");
    let [one, two, three] = disks;
    let first = world.replica("writer", one).await?;
    let second = world.replica("writer", two).await?;
    let other = world.replica("other", three).await?;
    first.write("base").await?;
    first.push(0).await?;
    second.pull(0).await?;
    other.pull(0).await?;

    if way == Way::Merged {
        other.write("other").await?;
    }
    let pushed = first.write_all("first", ours).await?;
    first.push(0).await?;
    if way != Way::Itself {
        other.pull(0).await?;
        if way == Way::BuiltOn {
            other.write("other").await?;
        }
        other.push(0).await?;
    }
    let kept = second.write_all("second", theirs).await?;
    second.is_refused(0, &case).await?;
    assert_eq!(second.notes().await?, all(&[&kept]), "{case}");

    // The remote holds what it held, and its replicas go on.
    let mut expected = all(&[&pushed]);
    if way != Way::Itself {
        expected.push("other".into());
        expected.sort();
    }
    first.sync(0).await?;
    assert_eq!(first.notes().await?, expected, "{case}: the first goes on");
    first.write("after").await?;
    first.sync(0).await?;
    other.sync(0).await?;
    expected.push("after".into());
    expected.sort();
    assert_eq!(other.notes().await?, expected, "{case}: the remote goes on");
    second.is_refused(0, &case).await
}

/// Every count of commits up to three, by each way.
async fn races<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    for ours in 1..=3 {
        for theirs in 1..=3 {
            for way in [Way::Itself, Way::Merged, Way::BuiltOn] {
                let world = World::new(1).await?;
                let disks = [disk().await?, disk().await?, disk().await?];
                race(&world, disks, (ours, theirs), way).await?;
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_twin_at_any_edition() -> Result<()> {
    races(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_refuses_a_twin_at_any_edition` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_twin_at_any_edition_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    races(async || directory(&root).await).await
}

/// A merge writes no claim of its own, so two merges under one version are
/// told apart by what they merged.
#[dialog_common::test]
async fn it_refuses_a_twin_that_merged_something_else() -> Result<()> {
    for (more, claims) in [(0, false), (1, false), (2, false), (0, true), (2, true)] {
        let world = World::new(3).await?;
        let first = world.replica("writer", volatile().await?).await?;
        let second = world.replica("writer", volatile().await?).await?;
        first.write("base").await?;
        for remote in 0..3 {
            first.push(remote).await?;
        }
        second.pull(0).await?;
        // Each merges another writer, whom the other twin never sees, with a
        // commit of its own that both made.
        let mut alice = None;
        for (twin, name, remote) in [(&first, "alice", 1), (&second, "bob", 2)] {
            let other = world.replica(name, volatile().await?).await?;
            other.pull(remote).await?;
            other.write(name).await?;
            other.push(remote).await?;
            twin.write("same").await?;
            twin.pull(remote).await?;
            alice.get_or_insert(other);
        }
        // A false claim beside it does not hide what the first merged: it
        // says to have seen alice as far as its own head stands, where she
        // has no commit.
        if claims {
            let head = first.branch.revision().context("a head")?;
            let claimed = Watermark {
                edition: head.edition,
                count: 1,
            };
            let alice = alice.context("a replica")?;
            let alice = alice.branch.revision().context("a head")?;
            assert!(alice.edition < head.edition, "she is behind the claim");
            first.claim(claimed, 0, alice.origin()).await?;
        }
        first.push(0).await?;
        let kept = second.write_all("second", more).await?;
        second
            .is_refused(0, &format!("{more} commits after, claims {claims}"))
            .await?;
        assert_eq!(
            second.notes().await?,
            all(&[&kept, &["bob".into(), "same".into()]])
        );
    }
    Ok(())
}

/// A backup that has written nothing since takes the place of its original.
#[dialog_common::test]
async fn it_goes_on_from_a_restored_backup() -> Result<()> {
    for ahead in 1..3 {
        let world = World::new(1).await?;
        let first = world.replica("writer", volatile().await?).await?;
        let backup = world.replica("writer", volatile().await?).await?;
        first.write("base").await?;
        first.push(0).await?;
        backup.pull(0).await?;
        let written = first.write_all("first", ahead).await?;
        first.push(0).await?;
        backup.sync(0).await?;
        assert_eq!(backup.notes().await?, all(&[&written]));
        backup.write("more").await?;
        backup.sync(0).await?;
        first.sync(0).await?;
        assert_eq!(first.notes().await?, all(&[&written, &["more".into()]]));
    }
    Ok(())
}

/// One writer whose commits reach it by a second way is no twin: another
/// writer carries them from one remote to the other, whichever of the two
/// this one asks next, and with commits on both sides since.
#[dialog_common::test]
async fn it_takes_its_own_commits_back_from_a_second_remote() -> Result<()> {
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let other = world.replica("other", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    writer.push(1).await?;
    let mut expected = vec!["base".to_string()];
    for round in 0..4 {
        for (who, name) in [(&writer, "writer"), (&other, "other")] {
            expected.extend(who.write_all(&format!("{name}{round}."), round + 1).await?);
        }
        writer.sync(round % 2).await?;
        other.sync(round % 2).await?;
        other.sync(1 - round % 2).await?;
        expected.push(format!("late{round}"));
        writer.write(&format!("late{round}")).await?;
        writer.sync(1 - round % 2).await?;
        writer.sync(round % 2).await?;
        other.sync(0).await?;
        other.sync(1).await?;
        expected.sort();
        assert_eq!(writer.notes().await?, expected, "round {round}");
        assert_eq!(other.notes().await?, expected, "round {round}");
    }
    Ok(())
}

/// A head this writer pushed and has built on since, met by a pull that does
/// not know the sync that pushed it.
#[dialog_common::test]
async fn it_takes_a_pushed_head_of_its_own_as_seen_without_a_base() -> Result<()> {
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let other = world.replica("other", volatile().await?).await?;
    let mut written = writer.write_all("before", 3).await?;
    writer.push(0).await?;
    // The second remote gets the writer's own head from another replica.
    other.pull(0).await?;
    other.push(1).await?;
    written.extend(writer.write_all("after", 3).await?);
    writer.sync(1).await?;
    other.pull(1).await?;
    written.sort();
    assert_eq!(writer.notes().await?, written);
    assert_eq!(other.notes().await?, written);
    Ok(())
}

/// A replica of another writer that holds one twin's commits is not given
/// the other's in their place.
#[dialog_common::test]
async fn it_refuses_the_second_twin_at_a_third_replica() -> Result<()> {
    for (ours, theirs) in [(1, 1), (1, 2), (2, 1), (3, 2)] {
        for writes in [false, true] {
            let case = format!("{ours} and {theirs}, the third writes: {writes}");
            let world = World::new(2).await?;
            let first = world.replica("writer", volatile().await?).await?;
            let second = world.replica("writer", volatile().await?).await?;
            let third = world.replica("other", volatile().await?).await?;
            first.write("base").await?;
            first.push(0).await?;
            first.push(1).await?;
            second.pull(1).await?;
            let held = first.write_all("first", ours).await?;
            first.push(0).await?;
            second.write_all("second", theirs).await?;
            second.push(1).await?;

            third.pull(0).await?;
            let mut expected = all(&[&held]);
            if writes {
                third.write("own").await?;
                expected.push("own".into());
                expected.sort();
            }
            third.is_refused(1, &case).await?;
            assert_eq!(third.notes().await?, expected, "{case}");
        }
    }
    Ok(())
}

/// What another writer's head says of a key that is not its own.
#[derive(Clone, Copy, Debug)]
struct Lie {
    /// How many commits of that key it claims to have seen, past the base.
    claims: u64,
    /// How many of them it holds a false record of.
    records: u64,
}

impl<S: PeerSpace> Replica<S> {
    /// Tell `lie` of the writer at `origin` in this replica's head, signed
    /// with this replica's own key, as a peer can.
    async fn tell(&self, lie: Lie, origin: Origin) -> Result<()> {
        let watermark = Watermark {
            edition: Edition::new(lie.claims),
            count: lie.claims + 1,
        };
        self.claim(watermark, lie.records, origin).await
    }

    /// Claim in this replica's head to have seen the writer at `origin` as
    /// far as `watermark`, with false records of its first `records` commits.
    async fn claim(&self, watermark: Watermark, records: u64, origin: Origin) -> Result<()> {
        let mut head = self.branch.revision().context("a head")?;
        let store = erased(&self.session);
        let tree = Index::at(self.branch.subject(), NodeHash::from(*head.tree.hash()));
        let manifest = tree.manifest(&store).await?;
        let (key, entry) = context_entry(&origin, &watermark);
        let mut edited = tree.edit().insert(key, entry, &store).await?;
        for edition in 1..=records {
            let version = Version::new(origin, Edition::new(edition));
            let key = history_key(
                &version,
                &"note:never".parse()?,
                &"note/body".parse()?,
                &Value::String("never".into()),
                &manifest,
            );
            let mut datum = Datum::default();
            datum.version = Some(version);
            edited = edited.insert(key, State::Added(datum), &store).await?;
        }
        let mut delta = ArchiveDelta::zero();
        let edited = edited.persist(delta.nodes())?;
        persist(&self.branch.subject(), &mut delta, &self.session).await?;
        head.tree = TreeReference::from(*edited.root().as_bytes());
        head.signature = Attest::new(head.payload()).perform(&self.session).await?;
        self.branch
            .reset(head)
            .perform_unchecked(&self.session)
            .await?;
        Ok(())
    }
}

/// A peer's head that claims commits it was never given, of a key that is not
/// its own, neither stops the pulls of the key's one writer nor makes it drop
/// a commit.
async fn believes_no_lie<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    for (claims, records) in [
        (1, 0),
        (2, 0),
        (50, 0),
        (1, 1),
        (2, 1),
        (2, 2),
        (50, 2),
        (50, 9),
    ] {
        for written in 1..=3 {
            let lie = Lie { claims, records };
            let case = format!("{lie:?} of {written} commits");
            let world = World::new(1).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let liar = world.replica("other", disk().await?).await?;
            let honest = world.replica("third", disk().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            liar.pull(0).await?;
            honest.pull(0).await?;
            let kept = writer.write_all("mine", written).await?;
            liar.write("theirs").await?;
            let head = writer.branch.revision().context("a head")?;
            liar.tell(lie, head.origin()).await?;
            liar.push(0).await?;

            writer
                .sync(0)
                .await
                .with_context(|| format!("{case}: the pull lands"))?;
            let mut expected = all(&[&kept, &["theirs".into()]]);
            assert_eq!(writer.notes().await?, expected, "{case}");
            writer.write("after").await?;
            writer.sync(0).await?;
            honest.sync(0).await?;
            expected.push("after".into());
            expected.sort();
            assert_eq!(honest.notes().await?, expected, "{case}: and goes on");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_is_not_stopped_by_a_peer_that_lies_about_its_key() -> Result<()> {
    believes_no_lie(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_is_not_stopped_by_a_peer_that_lies_about_its_key` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_is_not_stopped_by_a_lying_peer_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    believes_no_lie(async || directory(&root).await).await
}

/// The head such a peer lied in becomes the sync base, and the peer builds on
/// it. Pull after pull, with nothing pushed in between, the writer keeps what
/// it wrote before the lie and since.
async fn goes_on_disbelieving<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for (claims, records) in [(1, 0), (2, 0), (3, 0), (50, 0), (1, 1), (3, 2)] {
        for (before, between) in [(1, 0), (1, 1), (2, 1), (1, 2), (3, 0)] {
            let lie = Lie { claims, records };
            let case = format!("{lie:?} of {before} commits, {between} between pulls");
            let world = World::new(1).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let liar = world.replica("other", disk().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            liar.pull(0).await?;
            let mut expected = all(&[&writer.write_all("mine", before).await?, &[]]);
            let own = writer.branch.revision().context("a head")?.origin();
            for round in 0..3 {
                let theirs = format!("theirs{round}");
                liar.write(&theirs).await?;
                if round == 0 {
                    liar.tell(lie, own).await?;
                }
                liar.push(0).await?;
                expected.push(theirs);
                writer
                    .pull(0)
                    .await
                    .with_context(|| format!("{case}: pull {round}"))?;
                expected.sort();
                assert_eq!(writer.notes().await?, expected, "{case}: pull {round}");
                let more = writer.write_all(&format!("more{round}"), between).await;
                expected.extend(more.with_context(|| format!("{case}: after pull {round}"))?);
                expected.sort();
            }
            writer.sync(0).await?;
            liar.pull(0).await?;
            assert_eq!(writer.notes().await?, expected, "{case}: pushed");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_its_commits_on_every_pull_of_a_lying_peer() -> Result<()> {
    goes_on_disbelieving(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_keeps_its_commits_on_every_pull_of_a_lying_peer` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_its_commits_on_every_pull_of_a_lying_peer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    goes_on_disbelieving(async || directory(&root).await).await
}

/// A session whose process ends once it has written `writes` cells more.
#[derive(Clone)]
struct Stopping<P> {
    inner: P,
    writes: Arc<AtomicUsize>,
}

#[dialog_capability::provider]
impl<P: Provider<Publish> + ConditionalSync> Provider<Publish> for Stopping<P> {
    async fn execute(&self, effect: Capability<Publish>) -> Result<memory::Version, MemoryError> {
        let left = |writes: usize| writes.checked_sub(1);
        match self.writes.fetch_update(SeqCst, SeqCst, left) {
            Ok(_) => effect.perform(&self.inner).await,
            Err(_) => Err(MemoryError::Storage("the process ended".into())),
        }
    }
}

#[dialog_capability::provider]
impl<P: Provider<Resolve> + ConditionalSync> Provider<Resolve> for Stopping<P> {
    async fn execute(
        &self,
        effect: Capability<Resolve>,
    ) -> Result<Option<memory::Edition<Vec<u8>>>, MemoryError> {
        effect.perform(&self.inner).await
    }
}

/// The pull that finds the lie out ends after any of its writes, its process
/// gone. Opened again, the writer keeps what it wrote before and since, in
/// that pull and the next, as if it had not ended.
async fn keeps_its_commits_after_a_stop<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for (claims, records) in [(1, 0), (3, 0), (3, 2)] {
        for between in [0, 1] {
            for writes in 0.. {
                let lie = Lie { claims, records };
                let case = format!("{lie:?}, {between} between, stopped after {writes}");
                let world = World::new(1).await?;
                let mut writer = world.replica("writer", disk().await?).await?;
                let liar = world.replica("other", disk().await?).await?;
                writer.save_an_effect("base").await?;
                writer.push(0).await?;
                liar.pull(0).await?;
                // The commit the claim covers ran the effect, and the process
                // ended before its watermark moved.
                let mark = writer.branch.induction_cell();
                let behind = mark.content().context("a watermark")?;
                writer.dispatch("doc:1", "mine").await?;
                let mut expected = all(&[&["mine".into(), "theirs".into()]]);
                assert_ne!(mark.content().as_ref(), Some(&behind), "{case}");
                mark.publish(behind).perform(&writer.session).await?;
                let own = writer.branch.revision().context("a head")?.origin();
                liar.write("theirs").await?;
                liar.tell(lie, own).await?;
                liar.push(0).await?;

                let pull = writer.branch.pull(Download::MinimalRanges);
                let pull = pull.from(&writer.remotes[0]);
                let prepared = pull.prepare(&writer.session).await?;
                let stopping = Stopping {
                    inner: writer.session.clone(),
                    writes: Arc::new(AtomicUsize::new(writes)),
                };
                let landed = prepared.commit(&stopping).await.is_ok();
                writer.reopen().await?;

                expected.extend(writer.write_all("more", between).await?);
                for round in 0..2 {
                    let theirs = format!("theirs{round}");
                    liar.write(&theirs).await?;
                    liar.push(0).await?;
                    expected.push(theirs);
                    expected.sort();
                    writer
                        .pull(0)
                        .await
                        .with_context(|| format!("{case}: pull {round}"))?;
                    assert_eq!(writer.notes().await?, expected, "{case}: pull {round}");
                }
                assert_eq!(writer.fired().await?, ["doc:1"], "{case}");
                writer.dispatch("doc:2", "after").await?;
                assert_eq!(writer.fired().await?, ["doc:2"], "{case}: once each");
                if landed {
                    assert!(
                        writes >= 5,
                        "{case}: the doubts, the watermark, the head, the base twice"
                    );
                    break;
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_its_commits_after_a_pull_of_a_lying_peer_that_stopped() -> Result<()> {
    keeps_its_commits_after_a_stop(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of
/// `it_keeps_its_commits_after_a_pull_of_a_lying_peer_that_stopped` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_its_commits_after_a_stopped_pull_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    keeps_its_commits_after_a_stop(async || directory(&root).await).await
}

/// A claim of commits the writer has yet to make is not believed either: at
/// the pull there is nothing of the writer's it could drop, but what the
/// writer commits next has a version the claim names. The writer wrote since
/// the base, so the pull merges; `goes_on_from_a_lying_head` has one that
/// takes the peer's head over.
#[dialog_common::test]
async fn it_keeps_a_commit_a_peer_claimed_before_it_was_made() -> Result<()> {
    for claims in 1..=4 {
        for behind in 0..=2 {
            let lie = Lie { claims, records: 0 };
            let case = format!("{lie:?}, {behind} more pulls before the commit");
            let world = World::new(1).await?;
            let writer = world.replica("writer", volatile().await?).await?;
            let liar = world.replica("other", volatile().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            liar.pull(0).await?;
            writer.write("mine").await?;
            let own = writer.branch.revision().context("a head")?.origin();
            liar.write("theirs").await?;
            liar.tell(lie, own).await?;
            liar.push(0).await?;
            writer.pull(0).await?;
            let mut expected = all(&[&["mine", "theirs"].map(String::from)]);
            for at in 0..behind {
                expected.extend(liar.write_all(&format!("more{at}"), 1).await?);
                liar.push(0).await?;
                writer.pull(0).await?;
            }
            writer
                .write("next")
                .await
                .with_context(|| format!("{case}: the commit lands"))?;
            liar.write("last").await?;
            liar.push(0).await?;
            writer.pull(0).await?;
            expected.extend(["next", "last"].map(String::from));
            expected.sort();
            assert_eq!(writer.notes().await?, expected, "{case}");
        }
    }
    Ok(())
}

/// A writer with nothing of its own since the base takes the lying head over
/// as it stands (#1915). However far the claim goes, and however many commits
/// it counts, the writer commits, pulls, pushes, and loses nothing, and so
/// does a third replica that took the same head over.
async fn goes_on_from_a_lying_head<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for edition in [1, 2, 3, 4, 50, EDITION_CEILING - 1] {
        for count in [1, edition + 1] {
            let claimed = Watermark {
                edition: Edition::new(edition),
                count,
            };
            let world = World::new(1).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let liar = world.replica("other", disk().await?).await?;
            let honest = world.replica("third", disk().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            liar.pull(0).await?;
            honest.pull(0).await?;
            let own = writer.branch.revision().context("a head")?.origin();
            liar.write("theirs").await?;
            liar.claim(claimed, 0, own).await?;
            liar.push(0).await?;

            let mut expected = all(&[&["theirs".into()]]);
            honest.pull(0).await?;
            honest.write("honest").await?;
            for round in 0..3 {
                let case = format!("{claimed:?}, round {round}");
                writer
                    .pull(0)
                    .await
                    .with_context(|| format!("{case}: the pull lands"))?;
                let mine = writer.write_all(&format!("mine{round}"), 2).await;
                expected.extend(mine.with_context(|| format!("{case}: the commits land"))?);
                expected.extend(liar.write_all(&format!("more{round}"), 1).await?);
                liar.push(0).await?;
                writer
                    .sync(0)
                    .await
                    .with_context(|| format!("{case}: the second pull lands"))?;
                expected.sort();
                assert_eq!(writer.notes().await?, expected, "{case}");
                liar.pull(0).await?;
                assert_eq!(liar.notes().await?, expected, "{case}: the peer");
            }
            honest.sync(0).await?;
            expected.push("honest".into());
            expected.sort();
            assert_eq!(honest.notes().await?, expected, "{claimed:?}: the third");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_goes_on_from_a_head_that_claims_commits_it_never_made() -> Result<()> {
    goes_on_from_a_lying_head(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_goes_on_from_a_head_that_claims_commits_it_never_made`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_goes_on_from_such_a_head_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    goes_on_from_a_lying_head(async || directory(&root).await).await
}

/// A third replica that took a lying head over holds real commits of the
/// writer too, and retracted one of their facts. When the writer's next
/// commits show the claim to be false, they are merged, and what the replica
/// retracted stays so.
#[dialog_common::test]
async fn it_keeps_a_retraction_when_its_own_claim_gives_way() -> Result<()> {
    for claims in [2, 3, 50] {
        let case = format!("claims {claims}");
        let world = World::new(2).await?;
        let writer = world.replica("writer", volatile().await?).await?;
        let liar = world.replica("other", volatile().await?).await?;
        let honest = world.replica("third", volatile().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        liar.pull(0).await?;
        honest.pull(0).await?;
        let own = writer.branch.revision().context("a head")?.origin();
        liar.write("theirs").await?;
        liar.tell(Lie { claims, records: 0 }, own).await?;
        liar.push(0).await?;
        honest.pull(0).await?;
        writer.write("first").await?;
        writer.push(1).await?;
        honest.write("honest").await?;
        honest.pull(1).await?;
        let Instruction::Assert(first, _) = note("first")? else {
            unreachable!("a note is an assertion");
        };
        honest
            .branch
            .commit(stream::iter(vec![Instruction::Retract(first)]))
            .perform(&honest.session)
            .await?;
        writer.write_all("next", 3).await?;
        writer.push(1).await?;
        honest
            .sync(1)
            .await
            .with_context(|| format!("{case}: the pull lands"))?;
        let others = ["theirs", "honest", "next0", "next1", "next2"].map(String::from);
        assert_eq!(honest.notes().await?, all(&[&others]), "{case}");
        writer.sync(1).await?;
        assert_eq!(writer.notes().await?, all(&[&others]), "{case}: the writer");
    }
    Ok(())
}

/// A merge takes over no claim that has no commits behind it, so a replica that
/// merged a head with one has seen that head and lacks its claim (#1968). It
/// takes the same head from a second remote, and goes on.
async fn takes_a_lying_head_twice<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for claims in [3, 4, 50] {
        let case = format!("claims {claims}");
        let world = World::new(3).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let liar = world.replica("other", disk().await?).await?;
        let reader = world.replica("third", disk().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        liar.pull(0).await?;
        reader.pull(0).await?;
        let own = writer.branch.revision().context("a head")?.origin();
        writer.write("mine").await?;
        writer.push(2).await?;
        let theirs = liar.write_all("theirs", 3).await?;
        liar.tell(Lie { claims, records: 0 }, own).await?;
        liar.push(0).await?;
        liar.push(1).await?;

        // The reader holds the writer's commits, so it knows the claim is
        // false.
        reader.pull(2).await?;
        reader.write("reader").await?;
        reader.pull(0).await?;
        reader
            .pull(1)
            .await
            .with_context(|| format!("{case}: the same head again"))?;
        let both = ["mine", "reader"].map(String::from);
        assert_eq!(reader.notes().await?, all(&[&theirs, &both]), "{case}");

        reader.write("after").await?;
        reader.sync(1).await?;
        writer.write("more").await?;
        writer.sync(1).await?;
        reader.sync(1).await?;
        let rest = ["after", "more"].map(String::from);
        let expected = all(&[&theirs, &both, &rest]);
        assert_eq!(reader.notes().await?, expected, "{case}: goes on");
        assert_eq!(writer.notes().await?, expected, "{case}: the writer");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_takes_a_head_with_a_false_claim_from_a_second_remote() -> Result<()> {
    takes_a_lying_head_twice(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_takes_a_head_with_a_false_claim_from_a_second_remote`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_such_a_head_from_a_second_remote_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    takes_a_lying_head_twice(async || directory(&root).await).await
}

/// A replica that built on a head with a false claim gives the claim up once
/// it meets the writer's own commits (#1968). Another that stands at the head
/// of before takes the one of after, from the same remote and from another.
async fn takes_a_claim_given_up<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for claims in [3, 4, 50] {
        for from in [0, 1] {
            let case = format!("claims {claims}, from {from}");
            let world = World::new(3).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let liar = world.replica("other", disk().await?).await?;
            let honest = world.replica("third", disk().await?).await?;
            let reader = world.replica("fourth", disk().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            writer.push(1).await?;
            liar.pull(0).await?;
            let own = writer.branch.revision().context("a head")?.origin();
            let theirs = liar.write_all("theirs", 3).await?;
            liar.tell(Lie { claims, records: 0 }, own).await?;
            liar.push(0).await?;

            honest.pull(0).await?;
            honest.write("honest").await?;
            honest.push(0).await?;
            reader.pull(0).await?;
            writer.write("mine").await?;
            writer.push(2).await?;
            honest.pull(2).await?;
            honest.sync(from).await?;
            reader
                .pull(from)
                .await
                .with_context(|| format!("{case}: the head without the claim"))?;
            let others = ["honest", "mine"].map(String::from);
            assert_eq!(honest.notes().await?, all(&[&theirs, &others]), "{case}");
            assert_eq!(reader.notes().await?, all(&[&theirs, &others]), "{case}");

            reader.write("after").await?;
            reader.sync(from).await?;
            writer.write("more").await?;
            writer.sync(from).await?;
            honest.sync(from).await?;
            let rest = ["after", "more"].map(String::from);
            let expected = all(&[&theirs, &others, &rest]);
            assert_eq!(honest.notes().await?, expected, "{case}: goes on");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_takes_a_head_whose_claim_was_given_up() -> Result<()> {
    takes_a_claim_given_up(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_takes_a_head_whose_claim_was_given_up` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_a_head_whose_claim_was_given_up_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    takes_a_claim_given_up(async || directory(&root).await).await
}

/// The steps of #1915: the writer has published a commit past the base when
/// the peer that lied writes again.
#[dialog_common::test]
async fn it_commits_after_a_peer_that_lied_has_pulled_and_written_again() -> Result<()> {
    for claims in [1, 3, 50] {
        for pushes in [true, false] {
            let case = format!("claims {claims}, pushed between: {pushes}");
            let world = World::new(1).await?;
            let writer = world.replica("writer", volatile().await?).await?;
            let liar = world.replica("other", volatile().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            liar.pull(0).await?;
            liar.write("theirs").await?;
            let own = writer.branch.revision().context("a head")?.origin();
            liar.tell(Lie { claims, records: 0 }, own).await?;
            liar.push(0).await?;
            writer.write("mine").await?;
            writer.pull(0).await?;
            if pushes {
                writer.push(0).await?;
                liar.pull(0).await?;
            }
            liar.write("more").await?;
            liar.push(0).await?;
            writer.pull(0).await?;
            let after = writer.write_all("after", 3).await;
            let after = after.with_context(|| format!("{case}: the commits land"))?;
            writer.sync(0).await?;
            let others = ["theirs", "mine", "more"].map(String::from);
            let expected = all(&[&after, &others]);
            assert_eq!(writer.notes().await?, expected, "{case}");
            liar.pull(0).await?;
            assert_eq!(liar.notes().await?, expected, "{case}: the peer");
        }
    }
    Ok(())
}

/// What a lying peer said of a writer is not carried on by the writer's own
/// head: a replica that has the commits themselves takes it.
#[dialog_common::test]
async fn it_does_not_carry_a_lie_on() -> Result<()> {
    for lie in [(1, 1), (2, 2), (50, 9)] {
        let lie = Lie {
            claims: lie.0,
            records: lie.1,
        };
        let world = World::new(2).await?;
        let writer = world.replica("writer", volatile().await?).await?;
        let liar = world.replica("other", volatile().await?).await?;
        let honest = world.replica("third", volatile().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        liar.pull(0).await?;
        honest.pull(0).await?;
        let kept = writer.write_all("mine", 2).await?;
        writer.push(1).await?;
        honest.pull(1).await?;
        honest.write("honest").await?;
        liar.write("theirs").await?;
        let head = writer.branch.revision().context("a head")?;
        liar.tell(lie, head.origin()).await?;
        liar.push(0).await?;

        writer.sync(0).await?;
        honest
            .sync(0)
            .await
            .with_context(|| format!("{lie:?}: the pull lands"))?;
        let expected = all(&[&kept, &["theirs".into(), "honest".into()]]);
        assert_eq!(honest.notes().await?, expected, "{lie:?}");
    }
    Ok(())
}

/// Two writers each take one twin's commits, and a third merges them. It is
/// neither twin, and no head it meets is theirs.
async fn refuses_between_others<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for (first, second) in [(1, 1), (1, 2), (2, 1), (3, 1), (2, 3)] {
        let world = World::new(2).await?;
        let one = world.replica("writer", disk().await?).await?;
        one.write("base").await?;
        one.push(0).await?;
        one.push(1).await?;
        let two = world.replica("writer", disk().await?).await?;
        two.pull(1).await?;
        one.write_all("one", first).await?;
        one.push(0).await?;
        two.write_all("two", second).await?;
        two.push(1).await?;
        for (name, remote) in [("alice", 0), ("bob", 1)] {
            let replica = world.replica(name, disk().await?).await?;
            replica.pull(remote).await?;
            replica.write(name).await?;
            replica.push(remote).await?;
        }
        let carol = world.replica("carol", disk().await?).await?;
        carol.pull(0).await?;
        carol
            .is_refused(1, &format!("{first} and {second}"))
            .await?;
    }
    Ok(())
}

/// The second twin took a longer history over before it wrote, so its first
/// commit stands past every one of the first twin's, and no version both
/// claim is one it wrote. Another writer carries it to the first.
#[dialog_common::test]
async fn it_refuses_a_twin_that_wrote_past_the_others_commits() -> Result<()> {
    for (ahead, written) in [(1, 1), (3, 1), (3, 2), (5, 3)] {
        let case = format!("{written} commits, the other's past {ahead} of another writer");
        let world = World::new(2).await?;
        let one = world.replica("writer", volatile().await?).await?;
        one.write("base").await?;
        one.push(0).await?;
        one.push(1).await?;
        let bob = world.replica("bob", volatile().await?).await?;
        bob.pull(1).await?;
        bob.write_all("bob", ahead).await?;
        bob.push(1).await?;
        let two = world.replica("writer", volatile().await?).await?;
        two.pull(1).await?;
        two.write("two").await?;
        two.push(1).await?;
        bob.pull(1).await?;
        bob.write("after").await?;
        bob.push(1).await?;
        one.write_all("one", written).await?;
        one.is_refused(1, &case).await?;
        one.push(0).await?;
        let carol = world.replica("carol", volatile().await?).await?;
        carol.pull(0).await?;
        carol.write("carol").await?;
        carol.is_refused(1, &case).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_to_merge_two_who_took_a_twin_each() -> Result<()> {
    refuses_between_others(volatile).await
}

/// Native only, as `it_is_not_stopped_by_a_lying_peer_on_a_filesystem_replica`
/// is: the web run of `it_refuses_to_merge_two_who_took_a_twin_each` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_to_merge_two_who_took_a_twin_each_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    refuses_between_others(async || directory(&root).await).await
}

/// The blocks a pull of `remote` fetches, and the round trips it takes.
async fn cost(who: &Replica<VolatileSpace>, remote: usize) -> Result<(usize, usize)> {
    let env = Counting::new(who.session.clone());
    let pull = who
        .branch
        .pull(Download::MinimalRanges)
        .from(&who.remotes[remote])
        .perform(&env);
    let (pulled, trips) = env.rounds(Order::Together, pull).await;
    pulled?;
    Ok((env.fetched().len(), trips.len()))
}

/// `many` notes in one commit.
async fn write_many(who: &Replica<VolatileSpace>, name: &str, many: usize) -> Result<()> {
    let notes = (0..many)
        .map(|at| note(&format!("{name}{at:05}")))
        .collect::<Result<Vec<_>>>()?;
    who.branch
        .commit(stream::iter(notes))
        .perform(&who.session)
        .await?;
    Ok(())
}

/// Telling two writers apart costs a pull that merges no round trip: the
/// bounds are what each took before it was asked. A remote at an older head
/// this replica has seen, and whose tree it never read, is the exception. Its
/// version answered that pull at no read, and what tells is in the tree.
#[dialog_common::test]
async fn it_asks_no_round_trip_of_a_merge() -> Result<()> {
    let _entropy: entropy::Seeded = Seed::new(7).entropy();
    let mut excess = Vec::new();
    let mut expect = |pull: &str, took: (usize, usize), trips: usize| {
        if took.1 > trips {
            excess.push(format!(
                "{pull} took {took:?}, where {trips} trips are allowed"
            ));
        }
    };

    // The writer meets its own commits past the base in another's merge.
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let other = world.replica("other", volatile().await?).await?;
    write_many(&writer, "base", 1_200).await?;
    writer.push(0).await?;
    writer.push(1).await?;
    other.sync(0).await?;
    writer.write_all("one", 2).await?;
    other.write_all("other", 5).await?;
    writer.sync(0).await?;
    expect("a merge", cost(&other, 0).await?, 3);
    other.push(0).await?;
    other.sync(1).await?;
    writer.write("two").await?;
    expect("its commits by a second remote", cost(&writer, 1).await?, 3);
    writer.push(1).await?;
    expect("a head it took in already", cost(&writer, 0).await?, 0);

    // It merges a remote it has recorded no sync with.
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let other = world.replica("other", volatile().await?).await?;
    write_many(&writer, "base", 1_200).await?;
    writer.push(0).await?;
    other.pull(0).await?;
    write_many(&other, "theirs", 1_200).await?;
    other.push(1).await?;
    write_many(&writer, "more", 1_200).await?;
    expect("a first merge", cost(&writer, 1).await?, 2);

    // A remote stands at a head it has seen by another, and never read.
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let other = world.replica("other", volatile().await?).await?;
    write_many(&writer, "base", 1_200).await?;
    writer.push(0).await?;
    writer.push(1).await?;
    writer.write("more").await?;
    writer.push(0).await?;
    other.pull(0).await?;
    expect("an older head never read", cost(&other, 1).await?, 3);
    expect("the same head again", cost(&other, 1).await?, 0);

    // Every writer both know is asked about, however many they are.
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    write_many(&writer, "base", 1_200).await?;
    writer.push(0).await?;
    let mut others = Vec::new();
    for at in 0..50 {
        let name = format!("other{at}");
        let other = world.replica(&name, volatile().await?).await?;
        other.pull(0).await?;
        other.write(&name).await?;
        other.sync(0).await?;
        others.push(other);
    }
    others[0].write("once").await?;
    expect("a merge of 50 writers", cost(&others[0], 0).await?, 4);
    others[0].push(0).await?;
    for other in &others {
        other.write("again").await?;
        other.sync(0).await?;
    }
    others[0].write("more").await?;
    let took = cost(&others[0], 0).await?;
    expect("a second merge of them", took, 4);

    assert!(excess.is_empty(), "{excess:#?}");
    Ok(())
}

/// A merge that has to read what the upstream has seen from its tree reads
/// what our own changes meet there beside it, and not after it. Nor does it
/// wait for that: where the merge needs other nodes, it reads them at once.
#[dialog_common::test]
async fn it_reads_what_our_changes_meet_beside_the_context() -> Result<()> {
    let _entropy: entropy::Seeded = Seed::new(7).entropy();
    let mut taken = Vec::new();
    for (held, changed, rounds) in [(1_200, 1, 1), (4_000, 60, 8)] {
        let world = World::new(1).await?;
        let one = world.replica("one", volatile().await?).await?;
        let two = world.replica("two", volatile().await?).await?;
        write_many(&one, "base", held).await?;
        one.push(0).await?;
        two.sync(0).await?;
        let mut trips = Vec::new();
        for round in 0..rounds {
            write_many(&one, &format!("one{round}x"), changed).await?;
            write_many(&two, &format!("two{round}x"), changed).await?;
            one.sync(0).await?;
            trips.push(cost(&two, 0).await?.1);
            two.push(0).await?;
            one.pull(0).await?;
        }
        taken.push(trips);
    }

    // Read after the context, they take the first merge of each to 2 and 3
    // trips. A merge that waits for them takes the fourth and the last of the
    // eight to 3.
    let most = [vec![1], vec![2, 3, 2, 2, 2, 2, 2, 2]];
    let excess = taken
        .iter()
        .zip(&most)
        .any(|(taken, most)| taken.iter().zip(most).any(|(taken, most)| taken > most));
    assert!(!excess, "took {taken:?}, where {most:?} are allowed");
    Ok(())
}
