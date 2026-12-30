//! Settling the notes that are open for a branch's head, before anything
//! leaves the device and before another line is merged into it.

use std::sync::Arc;

use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Context, Version};
use dialog_corpus::tree::CorpusExt as _;
use dialog_corpus::tree::hidden::{Outcome, Unseen, settled};
use dialog_corpus::{ArchiveDelta, DialogCorpusError};
use dialog_effects::Rejection;
use dialog_effects::authority::{Identify, OperatorExt as _};

use super::{Lost, Noted, Unlooked};
use crate::repository::archive::{erased, persist};
use crate::repository::branch::context::{full_context, head_observes, held, recalled};
use crate::repository::branch::pull::{lost_publish, move_head, record_merge};
use crate::repository::branch::repair::repaired;
use crate::repository::branch::resolve::ResolveEnv;
use crate::repository::memory::Checkpoint;
use crate::{Branch, Index, PublishError, PullError, Revision, Routes, TreeReference};
use dialog_effects::memory::Current;

/// What to do where a note is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settling {
    /// Settle it, in a head minted on top.
    Mints,
    /// Settle it so, and ask again for what was set aside. Its answer fails
    /// nothing.
    Retries,
    /// Say that the head [`moved`]: for a caller that holds the write lock,
    /// under which nothing is to be read of a remote.
    Refuses,
}

/// A head with no note open.
pub(crate) struct Settled {
    /// To publish through what is made of it: a save that lands meanwhile may
    /// have written without a look, and fails that publish.
    pub(crate) head: Checkpoint<Revision>,
    pub(crate) revision: Option<Revision>,
}

/// The head is not the one that was settled: what meant to use it runs again,
/// as after any lost publish.
pub(crate) fn moved() -> PullError {
    PullError::Publish(PublishError::VersionMismatch {
        expected: None,
        current: Current::Unknown,
    })
}

/// Settle every write of `branch`'s head that was made without a look: what it
/// hid is put back beside it, or covered where it was taken out since, in a
/// head minted on top of the one there is. Where nothing was hidden, no head
/// is minted.
///
/// It is decided before anything is merged into the head: once the head has
/// taken another line in, a key that somebody took out there looks like one
/// this device took out.
///
/// The trees are read without the write lock, so that no save waits for them.
/// The head moves only from the one that was judged. If this handle moved it
/// meanwhile, it is judged again. If another one did, this fails with
/// [`PublishError::VersionMismatch`], as a pull through a stale handle does: the
/// head this handle knows would lose every time.
///
/// With no remote to ask, a block that is not here says nothing of what is
/// there: one may be known to a branch that is not open. That fails as a remote
/// that does not answer does.
///
/// Where what stood at a key is held nowhere, or does not verify, its note is set
/// aside and reported, and the rest is settled. It would fail every sync to come.
/// A pull asks for it again ([`Settling::Retries`]).
///
/// With no note open this reads the cell that says so, and nothing else.
pub(crate) async fn settle<Env: ResolveEnv>(
    branch: &Branch,
    settling: Settling,
    env: &Env,
) -> Result<Settled, PullError> {
    let unlooked = branch.unlooked();
    loop {
        let head = branch.revision.checkpoint();
        let judged = branch.revision.version();
        let Some(local) = branch.revision() else {
            let revision = None;
            return Ok(Settled { head, revision });
        };
        let mut standing = unlooked.standing(&local.tree, env).await?;
        if settling == Settling::Retries {
            standing.extend(unlooked.aside());
        }
        let mut notes: Vec<Unlooked> = Vec::new();
        let mut writes: Vec<Unseen> = Vec::new();
        // Whether the head says for certain that it has seen the write.
        let mut seen: Vec<bool> = Vec::new();
        // Whether a sync waits for it.
        let mut waits: Vec<bool> = Vec::new();
        for noted in &standing {
            let Some(certain) = is_open(branch, &local, noted, env).await? else {
                continue;
            };
            if let Some(write) = noted.note.unseen(&branch.reference, noted.late) {
                notes.push(noted.note.clone());
                writes.push(write);
                seen.push(certain);
                waits.push(!noted.late);
            }
        }
        if notes.is_empty() {
            unlooked.passed(&local.tree);
            let revision = Some(local);
            return Ok(Settled { head, revision });
        }
        if settling == Settling::Refuses {
            return Err(moved());
        }

        let store = erased(env);
        let subject = branch.subject();
        let tree = Index::at(subject.clone(), NodeHash::from(*local.tree.hash()));
        let authority = Identify.perform(env).await?;
        let line = crate::branch_of(branch.of(), authority.profile(), branch.name());
        let revision = local
            .advance(local.tree.clone(), line, authority.did())
            .map_err(DialogCorpusError::from)?;
        let settled = settled(&tree, &writes, &revision.version(), &store).await;
        let (entries, outcomes) = settled.map_err(|error| PullError::Unsettled {
            branch: branch.name().to_string(),
            facts: said(&notes),
            reason: error,
        })?;
        let asked = Routes::of(env).fetches(branch.of());
        let is_lost = |outcome: &Outcome| matches!(outcome, Outcome::Lost(_));
        if !asked
            && outcomes
                .iter()
                .zip(&waits)
                .any(|(is, waits)| *waits && is_lost(is))
        {
            let why = "no open branch of this space tracks a remote to ask for it";
            return Err(PullError::Unsettled {
                branch: branch.name().to_string(),
                facts: said(&notes),
                reason: DialogCorpusError::Rejected(Rejection::unavailable(why)),
            });
        }
        let (mut hid, mut void, mut lost) = (Vec::new(), Vec::new(), Vec::new());
        for ((note, outcome), certain) in notes.into_iter().zip(outcomes).zip(seen) {
            match outcome {
                Outcome::Hid => hid.push(note),
                Outcome::Bare => void.push(note),
                // The head has seen the version and has no such write under
                // it: it is another commit's, and this one never landed.
                Outcome::Absent if certain => void.push(note),
                Outcome::Absent => {}
                Outcome::Lost(reason) => lost.push(Lost { note, reason }),
            }
        }
        // Written down at once: it is so whether or not the rest lands.
        unlooked.set_aside(lost, env).await?;
        if entries.is_empty() {
            let by = local.version();
            unlooked.settle(&hid, &void, by, env).await?;
            let revision = Some(local);
            return Ok(Settled { head, revision });
        }

        let (contexts, history) = (branch.contexts(), branch.history(env));
        let known = full_context(&local, &contexts, &subject, &store, &history).await?;
        let known = recalled(known, &local, &subject, store).await?;
        let mut tree = if known.sound {
            tree
        } else {
            repaired(&subject, tree, &local, &known.context, store, env).await?
        };
        let mut delta = ArchiveDelta::zero();
        tree.record(&store, &mut delta, entries.into()).await?;
        let mut revision = revision;
        revision.tree = TreeReference::from(*tree.root().as_bytes());
        let mut context = Context::clone(&known.context);
        let carried = branch.dropped().advance(&mut context, revision.version());
        let revision = record_merge::<_, PullError>(
            revision,
            (authority.profile(), vec![local.version()], &carried),
            &context,
            &[held(&local, &known.context)],
            (&mut tree, &mut delta),
            store,
            env,
        )
        .await?;
        persist(&subject, &mut delta, env).await?;

        let writer = branch.writer();
        let landed = {
            let _landing = writer.lock().await;
            let landing = move_head(branch, head, &revision, env).await;
            landing.map(|_| branch.revision.checkpoint())
        };
        let head = match landed {
            Err(error) if lost_publish(&error) && branch.revision.version() != judged => continue,
            landed => landed?,
        };
        branch
            .contexts()
            .insert(revision.version(), Arc::new(context));
        unlooked
            .settle(&hid, &void, revision.version(), env)
            .await?;
        let revision = Some(revision);
        return Ok(Settled { head, revision });
    }
}

/// Whether `noted` is open for `head`, which has seen the write and none of the
/// commits that settled it: `None` where it is not, and otherwise whether the
/// head says for certain that it has seen the write.
async fn is_open<Env: ResolveEnv>(
    branch: &Branch,
    head: &Revision,
    noted: &Noted,
    env: &Env,
) -> Result<Option<bool>, DialogCorpusError> {
    let (contexts, store, subject) = (branch.contexts(), erased(env), branch.subject());
    let sees = async |version: Version| {
        let records = branch.records();
        head_observes(head, &version, &contexts, &records, &subject, &store).await
    };
    // A head that cannot tell is taken to hold it: the write is asked for in
    // its history next.
    let seen = sees(noted.note.version()).await?;
    if seen == Some(false) {
        return Ok(None);
    }
    for by in &noted.by {
        if sees(*by).await? == Some(true) {
            return Ok(None);
        }
    }
    Ok(Some(seen.is_some()))
}

/// What `notes` are about, as an error says it: the first few.
fn said(notes: &[Unlooked]) -> String {
    const SAID: usize = 3;
    let mut facts: Vec<String> = notes.iter().take(SAID).map(Unlooked::said).collect();
    if notes.len() > SAID {
        facts.push(format!("{} more", notes.len() - SAID));
    }
    facts.join(", ")
}
