//! The line a branch mints its versions on, where that is not the one its
//! name gives.
//!
//! A version is an origin and an edition, and a replica takes a version it
//! has seen for the same revision. The origin comes from the head's `branch`
//! entity and its issuer, and that entity from the branch's name. So a branch
//! made again under the name of a deleted one would count its editions from
//! the start, or from the head it was made of, on the origin the deleted one
//! used, and give versions out twice (#2402): a branch or a peer that has the
//! first takes the second for it, and drops its writes.
//!
//! So a branch that is deleted leaves an entity of its own, at random, for
//! the next one of its name to mint under, in the place of the entity of the
//! name. A snapshot signs its revisions so too, and nothing compares the
//! entity with the one of the name: to a peer it is one more writer. A branch
//! whose name was never deleted here holds none, and mints under its name.
//!
//! The entity is kept in a cell of its own, and a copy of it in the bases
//! cell. The cell is written before the head is taken away, so there is never
//! a name without a head whose line is used up. Where the cell is gone, the
//! copy stands in for it.

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::Entity;
use dialog_effects::memory::{Publish, Resolve, Retract};
use futures_util::future::try_join;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::BTreeSet;
use std::fmt::Debug;

use super::induction::Owed;
use super::upstream::Bases;
use crate::{BranchReference, Cell, CommitError, PublishError, ResolveError, RetractError};

/// The line a branch mints on, as one handle of it knows it.
#[derive(Debug, Clone)]
pub(crate) struct OwnLine {
    cell: Cell<Entity>,
    bases: Cell<Bases>,
}

impl OwnLine {
    /// The line of `branch`, whose bases cell a handle holds as `bases`.
    pub(crate) fn of(branch: &BranchReference, bases: Cell<Bases>) -> Self {
        Self {
            cell: branch.line(),
            bases,
        }
    }

    /// The entity the branch mints under in place of the one of its name, or
    /// `None` where it mints under its name.
    pub(crate) fn entity(&self) -> Option<Entity> {
        let copy = || self.bases.read(|bases| bases.line().cloned()).flatten();
        self.cell.content().or_else(copy)
    }

    /// Read the line, and the bases cell beside it.
    ///
    /// Read after the head was: a line is written before the head of the
    /// branch it replaces goes, so whoever finds no head finds the line of
    /// the next one.
    pub(crate) async fn resolve<Env>(&self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<Resolve>,
    {
        let ((), ()) = try_join(self.read(env), self.bases.resolve().perform(env)).await?;
        if self.cell.content().is_none() && self.entity().is_some() {
            tracing::warn!(
                branch = self.cell.name(),
                "the line of a branch made again is gone, and its copy is used"
            );
        }
        Ok(())
    }

    /// Whether a head of the branch may still be minted under `line`. A
    /// handle may have slept through a delete, and the branch made again may
    /// have no head or begin at the one the handle holds, so that its head
    /// says nothing.
    pub(crate) async fn stands<Env>(
        &self,
        line: Option<&Entity>,
        env: &Env,
    ) -> Result<bool, ResolveError>
    where
        Env: Provider<Resolve>,
    {
        self.read(env).await?;
        Ok(self.entity().as_ref() == line)
    }

    /// Read the cell. One that does not decode is as good as gone, and stops
    /// no branch from opening.
    pub(crate) async fn read<Env>(&self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<Resolve>,
    {
        match self.cell.resolve().perform(env).await {
            Err(ResolveError::Damaged { reason, .. }) => {
                tracing::warn!(reason, "the line of a branch does not decode");
                Ok(())
            }
            done => done,
        }
    }
}

impl BranchReference {
    /// The cell holding the entity this branch mints under in place of the
    /// one of its name.
    fn line(&self) -> Cell<Entity> {
        self.cell("line")
    }

    /// Give the next branch of this name a line of its own to mint on, before
    /// the head of this one is taken away.
    ///
    /// Where the head then stays, the branch goes on under the new line,
    /// which nothing has used.
    pub async fn renew<Env>(&self, env: &Env) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    {
        let line = Entity::new()?;
        store(&self.line(), line, env).await
    }

    /// Give a branch without a head a line of its own, where an earlier one of
    /// its name went without leaving it one. The copy of the line is written
    /// with it, since the one held may be of a line that is used up, and goes
    /// with what the earlier branch last synced.
    pub async fn renew_unheaded<Env>(&self, env: &Env) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
    {
        let line = Entity::new()?;
        store(&self.line(), line.clone(), env).await?;
        store(&self.bases(), Bases::of_line(line), env).await
    }

    /// Take away what a branch whose head is gone leaves in its cells, but
    /// for the line the next one of its name mints on.
    pub async fn clear<Env>(&self, env: &Env) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve> + Provider<Retract> + ConditionalSync,
    {
        let line = OwnLine::of(self, self.bases());
        line.read(env).await?;
        empty(&self.tracking(), env).await?;
        empty(&self.induction(), env).await?;
        empty(&self.cell::<Owed>("owed"), env).await?;
        empty(&self.cell::<BTreeSet<Entity>>("alone"), env).await?;
        match line.cell.content() {
            Some(line) => store(&self.bases(), Bases::of_line(line), env).await,
            None => empty(&self.bases(), env).await,
        }
    }
}

/// Write `content` into `cell`, whatever it holds, and whether or not that
/// decodes.
async fn store<T, Env>(cell: &Cell<T>, content: T, env: &Env) -> Result<(), CommitError>
where
    T: Serialize + DeserializeOwned + Clone + ConditionalSync + Debug,
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
{
    loop {
        let held = cell.resolve().effect.perform(env).await;
        let version = held.map_err(ResolveError::from)?.map(|held| held.version);
        let marker = cell.checkpoint_at(version);
        match marker.publish(content.clone(), env).await {
            Err(PublishError::VersionMismatch { .. }) => continue,
            done => return Ok(done?),
        }
    }
}

/// Empty `cell`, whatever it holds, and whether or not that decodes.
async fn empty<T, Env>(cell: &Cell<T>, env: &Env) -> Result<(), CommitError>
where
    T: Serialize + DeserializeOwned + Clone + ConditionalSync + Debug,
    Env: Provider<Retract> + Provider<Resolve> + ConditionalSync,
{
    loop {
        let held = cell.resolve().effect.perform(env).await;
        let Some(held) = held.map_err(ResolveError::from)? else {
            return Ok(());
        };
        match cell.retract().expecting(held.version, env).await {
            Err(RetractError::VersionMismatch { .. }) => continue,
            Err(error) => return Err(CommitError::Induction(error.to_string())),
            Ok(()) => return Ok(()),
        }
    }
}
