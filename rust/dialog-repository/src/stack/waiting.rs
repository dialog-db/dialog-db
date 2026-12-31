//! The effects a branch holds back while a durable layer does not read
//! ([`Stack::waiting`]).

use dialog_common::{Arrange as _, Gather as _};
use std::collections::BTreeSet;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::Entity;
use dialog_effects::memory::Resolve;

use super::Stack;
use crate::CommitError;
use crate::repository::branch::induction::Behind;

/// An effect that did not run with the others, as a layer it needs did not
/// read then, and what it waits for now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingEffect {
    /// The effect. `None` stands for whatever effects `held_in` holds, which
    /// cannot be named: the layer does not read, or did not when they were
    /// left.
    pub effect: Option<Entity>,
    /// The layer that holds it: [`MEMORY`](crate::MEMORY) for the primary.
    pub held_in: Entity,
    /// The layers it waits for, by name: those that do not read, and the one
    /// that lacks a block or a large value the effect asked for and no store
    /// answered. The primary is one where a peer took a fact the effect is
    /// found by and the leaf that tells whether it holds another is not here.
    ///
    /// Where a layer did not read, it fires at the first commit through a stack
    /// at which every one does. Where one lacks what it asked for, that is the
    /// first commit after a sync, or after any read, that fetched it. Empty
    /// where nothing is known to be away, and the next commit fires it.
    pub layers: Vec<Entity>,
}

/// Command listing the effects that wait. Built by [`Stack::waiting`]; run
/// with [`perform`](Self::perform).
pub struct WaitingEffects<'a> {
    stack: &'a Stack,
}

impl Stack {
    /// The effects that wait for a durable layer to read, and for which, by
    /// the layer that holds them.
    ///
    /// A commit lands though an effect it wakes needs a layer that does not
    /// read, and leaves the effect to fire later. One whose layer never reads
    /// again, as no store holds a block of it, is listed here for as long.
    ///
    /// What waits is kept by this replica, so a stack opened again lists it
    /// too. Which layers do not read is as the stack last found them.
    pub fn waiting(&self) -> WaitingEffects<'_> {
        WaitingEffects { stack: self }
    }
}

impl WaitingEffects<'_> {
    /// List them, reading what this replica keeps of its own and no layer.
    pub async fn perform<Env>(self, env: &Env) -> Result<Vec<WaitingEffect>, CommitError>
    where
        Env: Provider<Resolve> + ConditionalSync,
    {
        let primary = self.stack.primary();
        // A writer that ended before it moved the mark left what waits beside
        // the head.
        let head = primary.revision();
        let owed = primary.owed();
        let owed = owed.beside(primary.induction_cell(), head.as_ref(), env);
        let Some((_, owes)) = owed.await? else {
            return Ok(Vec::new());
        };
        if owes.behind.is_empty() {
            return Ok(Vec::new());
        }
        let durables = self.stack.durables();
        let lines = durables.lines(&durables.pinned());
        let unread = |holder: &Entity| {
            // A layer's own effects wait for each claim of it.
            let lines = lines.iter().filter(|line| {
                line.blocked.is_some() || (line.layer == *holder && !line.unread.is_empty())
            });
            lines.map(|line| line.layer.clone()).collect::<Vec<_>>()
        };
        let waiting = owes.behind.into_iter().flat_map(|behind| {
            let Behind {
                layer, marks, rest, ..
            } = behind;
            let layers = unread(&layer);
            let named = marks.into_iter().flat_map(|mark| {
                let lacks = mark.lacks.map(|lack| lack.blocks).unwrap_or_default();
                let lacks: BTreeSet<Entity> = lacks.into_iter().map(|it| it.layer).gather();
                let rules = mark.rules.into_iter();
                rules.map(move |rule| (Some(rule), lacks.clone()))
            });
            let effects: Vec<_> = named.chain(rest.map(|_| (None, BTreeSet::new()))).collect();
            effects.into_iter().map(move |(effect, lacks)| {
                let mut layers = layers.clone();
                let known: BTreeSet<Entity> = layers.iter().cloned().gather();
                layers.extend(lacks.difference(&known).cloned());
                WaitingEffect {
                    effect,
                    held_in: layer.clone(),
                    layers,
                }
            })
        });
        let mut waiting: Vec<WaitingEffect> = waiting.collect();
        waiting.arrange_by_key(|it| {
            let effect = it.effect.as_ref().map(ToString::to_string);
            (it.held_in.to_string(), effect)
        });
        Ok(waiting)
    }
}
