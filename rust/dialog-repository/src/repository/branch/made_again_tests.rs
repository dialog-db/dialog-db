//! A branch made again under the name of a deleted one gives out no version
//! the deleted one used (#2402), and leaves nothing of it behind. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_corpus::{Entity, Fact, Selector, Statement as _, Value};
use dialog_effects::MethodExt as _;
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_effects::branch::prelude::*;
use dialog_effects::memory::{Publish, Resolve};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::the;
use futures_util::TryStreamExt as _;

use super::upstream::Bases;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::registry::forget;
use crate::{
    Branch, BranchReference, CommitError, Download, LayerDeclaration, LayerType, PublishError,
    RepositoryMemoryExt as _, Revision, branch_of,
};

type Opened<S> = (Peer<S, Session>, Peer<S>);

/// A space with a commit on `main`.
struct Space<S: PeerSpace> {
    env: Peer<S, Session>,
    subject: Subject,
    main: Branch,
}

impl<S: PeerSpace> Space<S> {
    async fn new((env, peer): Opened<S>) -> Result<Self> {
        let repo = test_repo(&env, &peer).await;
        let main = repo.branch("main").open().perform(&env).await?;
        let subject = Subject::from(main.of().clone());
        let space = Self { env, subject, main };
        space.write(&space.main, "doc:start").await?;
        Ok(space)
    }

    fn named(&self, name: &str) -> BranchReference {
        self.subject.branch(name)
    }

    async fn open(&self, name: &str) -> Result<Branch> {
        Ok(self.named(name).open().perform(&self.env).await?)
    }

    async fn make(&self, name: &str, at: Option<Revision>) -> Result<Branch> {
        let make = self.subject.clone().writer().branches().branch(name);
        match at {
            Some(head) => make.create().revision(head).perform(&self.env).await?,
            None => make.create().perform(&self.env).await?,
        };
        self.open(name).await
    }

    async fn delete(&self, name: &str) -> Result<()> {
        let head = self.open(name).await?.revision();
        let branches = self.subject.clone().voider().branches();
        branches
            .branch(name)
            .delete(head)
            .perform(&self.env)
            .await?;
        Ok(())
    }

    async fn write(&self, branch: &Branch, of: &str) -> Result<Revision, CommitError> {
        let doc: Entity = of.parse().expect("an entity");
        let note = the!("doc/note").of(doc).is(of.to_string());
        let commit = branch.transaction().assert(note).commit();
        commit.publish().perform(&self.env).await
    }

    async fn read(&self, branch: &Branch) -> Result<BTreeSet<String>> {
        branch.refresh(&self.env).await?;
        let notes = Selector::new().the("doc/note".parse()?);
        let claims = branch.claims().select(notes).to_owned();
        let found: Vec<Fact> = claims.perform(&self.env).await?.try_collect().await?;
        Ok(found.into_iter().map(|fact| fact.of.to_string()).collect())
    }

    /// The revisions the layers of `branch` were ever pointed at.
    async fn layered(&self, branch: &Branch) -> Result<BTreeSet<Entity>> {
        let pointers = Selector::new().the("dialog.branch/revision".parse()?);
        let claims = branch.claims().select(pointers).to_owned();
        let found: Vec<Fact> = claims.perform(&self.env).await?.try_collect().await?;
        let entity = |fact: Fact| match fact.is {
            Value::Entity(entity) => Some(entity),
            _ => None,
        };
        Ok(found.into_iter().filter_map(entity).collect())
    }

    async fn under_its_name(&self, branch: &Branch) -> Result<Entity> {
        let identity = Identify.perform(&self.env).await?;
        Ok(branch_of(branch.of(), identity.profile(), branch.name()))
    }
}

fn docs(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// Every write reaches `main`, wherever the second branch begins and however
/// many commits each of the two makes.
async fn merges_scenario<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let space = Space::new(on).await?;
    let start = space.main.revision();
    let mut all = docs(&["doc:start"]);
    let mut used = BTreeSet::new();
    let mut round = 0;
    for from in ["start", "main", "nothing"] {
        for (first, second) in [(1, 1), (1, 2), (2, 1)] {
            for commits in [first, second] {
                round += 1;
                let at = match from {
                    "start" => start.clone(),
                    "main" => space.main.revision(),
                    _ => None,
                };
                let side = space.make("side", at).await?;
                for commit in 0..commits {
                    let doc = format!("doc:{round}/{commit}");
                    let head = space.write(&side, &doc).await?;
                    let version = format!("{:?}", head.version());
                    assert!(used.insert(version), "{doc} takes a version used before");
                    all.insert(doc);
                }
                let pull = space.main.pull(Download::MinimalRanges).from(&side);
                pull.perform(&space.env).await?;
                assert_eq!(space.read(&space.main).await?, all, "from {from}");
                space.delete("side").await?;
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_loses_no_write_of_a_branch_made_again() -> Result<()> {
    merges_scenario(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_loses_no_write_of_a_branch_made_again_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    merges_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// A handle that knows the name from before the delete, with a head or
/// without one, mints on the line of the name as it is now.
async fn handles_scenario<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let space = Space::new(on).await?;
    let start = space.main.revision();
    let empty = space.open("side").await?;
    let first = space.make("side", start.clone()).await?;
    let mut used = Vec::new();
    for doc in ["doc:a", "doc:b"] {
        used.push(space.write(&first, doc).await?.version());
    }
    space.delete("side").await?;

    let refused = space.write(&empty, "doc:c").await;
    assert!(matches!(
        refused,
        Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
    ));
    assert_eq!(
        space.open("side").await?.revision(),
        None,
        "nothing is written"
    );
    let head = space.write(&empty, "doc:c").await?;
    assert_ne!(head.origin(), used[0].origin);

    let refused = space.write(&first, "doc:d").await;
    assert!(matches!(
        refused,
        Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
    ));
    first.refresh(&space.env).await?;
    let next = space.write(&first, "doc:d").await?;
    assert_eq!(next.origin(), head.origin(), "one line for both handles");
    Ok(())
}

#[dialog_common::test]
async fn it_mints_on_the_line_of_the_name_through_an_older_handle() -> Result<()> {
    handles_scenario(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_mints_on_the_line_of_the_name_through_an_older_handle_on_the_filesystem() -> Result<()>
{
    let root = tempfile::tempdir()?;
    handles_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// The line stays when the branch is opened again, and when its cell is gone
/// or does not decode.
async fn kept_scenario<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let space = Space::new(on).await?;
    let start = space.main.revision();
    let first = space.make("side", start.clone()).await?;
    let named = space.write(&first, "doc:a").await?;
    assert_eq!(named.branch, space.under_its_name(&first).await?);
    space.delete("side").await?;

    let made = space.make("side", start).await?;
    let head = space.write(&made, "doc:b").await?;
    assert_ne!(head.branch, named.branch);
    drop(made);
    let again = space.open("side").await?;
    assert_eq!(space.write(&again, "doc:c").await?.branch, head.branch);

    let cell = space.named("side").cell::<Entity>("line");
    cell.resolve().perform(&space.env).await?;
    cell.retract().perform(&space.env).await?;
    let again = space.open("side").await?;
    assert_eq!(space.write(&again, "doc:d").await?.branch, head.branch);

    let damaged = space.named("side").cell::<u64>("line");
    damaged.publish(7).perform(&space.env).await?;
    let again = space.open("side").await?;
    assert_eq!(space.write(&again, "doc:e").await?.branch, head.branch);
    space.delete("side").await?;
    assert_eq!(space.open("side").await?.revision(), None);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_line_of_a_branch_made_again() -> Result<()> {
    kept_scenario(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_line_of_a_branch_made_again_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    kept_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// What a deleted branch held beside its head is gone, whatever its cells
/// hold.
async fn cleared_scenario<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let space = Space::new(on).await?;
    let side = space.make("side", space.main.revision()).await?;
    space.write(&side, "doc:a").await?;
    space.write(&space.main, "doc:b").await?;
    let pull = side.pull(Download::MinimalRanges).from(&space.main);
    pull.perform(&space.env).await?;
    let kept = ["tracking", "induction", "owed", "alone"];
    for name in ["owed", "alone"] {
        fill(space.named("side"), name, &space.env).await?;
    }
    space.delete("side").await?;

    for name in kept {
        let cell = space.named("side").cell::<u64>(name);
        let held = cell.resolve().effect.perform(&space.env).await?;
        assert!(held.is_none(), "{name} is left behind");
    }
    let side = space.open("side").await?;
    let line = side.own_line().entity().context("a line of its own")?;
    assert_eq!(side.based(), Bases::of_line(line));
    Ok(())
}

/// Delete `name` as 0.5.1 does: its head, what it tracked and its watermark
/// go, and the registry forgets it. No line is left for the next one.
async fn delete_as_0_5<S: PeerSpace>(space: &Space<S>, name: &str) -> Result<()> {
    let branch = space.named(name);
    for cell in ["revision", "tracking", "induction"] {
        let cell = branch.cell::<u64>(cell);
        let held = cell.resolve().effect.perform(&space.env).await?;
        if let Some(held) = held {
            cell.retract().expecting(held.version, &space.env).await?;
        }
    }
    let registry = space.subject.registry().open().perform(&space.env).await?;
    let operator = Identify.perform(&space.env).await?;
    forget(&registry, &operator, name, &space.env).await?;
    Ok(())
}

/// A branch that 0.5.1 deleted left no line, and the registry still tells
/// that it was there: the next one of its name mints on a line of its own.
/// One that was made and never deleted keeps its name's.
async fn deleted_before_scenario<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let space = Space::new(on).await?;
    let start = space.main.revision();
    for (name, empty) in [("side", false), ("bare", true)] {
        let at = || start.clone().filter(|_| !empty);
        space.make(name, at()).await?;
        let first = space.make(name, at()).await?;
        assert_eq!(first.own_line().entity(), None, "{name}: it is the first");
        let named = space.write(&first, "doc:a").await?;
        delete_as_0_5(&space, name).await?;

        let made = space.make(name, at()).await?;
        let head = space.write(&made, "doc:b").await?;
        assert_ne!(head.branch, named.branch, "{name}");
        // And the line it minted on is used up as well.
        delete_as_0_5(&space, name).await?;
        let again = space.make(name, at()).await?;
        let last = space.write(&again, "doc:c").await?;
        assert_ne!(last.branch, head.branch, "{name}");
        assert_ne!(last.branch, named.branch, "{name}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_gives_a_line_to_a_branch_an_earlier_release_deleted() -> Result<()> {
    deleted_before_scenario(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_gives_a_line_to_a_branch_an_earlier_release_deleted_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    deleted_before_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// Something in the cell `name` that this release does not read.
async fn fill<Env>(branch: BranchReference, name: &str, env: &Env) -> Result<()>
where
    Env: dialog_capability::Provider<Publish>
        + dialog_capability::Provider<Resolve>
        + dialog_common::ConditionalSync,
{
    let cell = branch.cell::<u64>(name);
    let held = cell.resolve().effect.perform(env).await?;
    let marker = cell.checkpoint_at(held.map(|held| held.version));
    marker.publish(7, env).await?;
    Ok(())
}

#[dialog_common::test]
async fn it_leaves_nothing_of_a_deleted_branch() -> Result<()> {
    cleared_scenario(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_nothing_of_a_deleted_branch_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    cleared_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// The layers of a branch made again mint on lines of their own too.
#[dialog_common::test]
async fn it_gives_the_layers_of_a_branch_made_again_versions_of_their_own() -> Result<()> {
    let space = Space::new(test_session_with_peer().await).await?;
    let notes: Entity = "memory:notes".parse()?;
    let declared = LayerDeclaration::new(notes.clone(), LayerType::Branch);
    let commit = space.main.transaction().assert(declared).commit();
    commit.publish().perform(&space.env).await?;
    let start = space.main.revision();

    let mut used = BTreeSet::new();
    for doc in ["doc:a", "doc:b"] {
        let side = space.make("side", start.clone()).await?;
        let stack = side.stack().perform(&space.env).await?;
        let note = the!("doc/note")
            .of(doc.parse::<Entity>()?)
            .is(doc.to_string());
        let write = stack.transaction().assert(note.at(notes.clone())).commit();
        write.publish().perform(&space.env).await?;
        side.refresh(&space.env).await?;
        let layered = space.layered(&side).await?;
        assert!(!layered.is_empty(), "the layer has a revision");
        for revision in layered {
            assert!(
                used.insert(revision),
                "a version of the layer is used twice"
            );
        }
        space.delete("side").await?;
    }
    Ok(())
}
