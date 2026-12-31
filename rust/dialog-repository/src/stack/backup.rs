//! Backing up a stack's session layers, and restoring them on a stack
//! opened afresh, in this process or another.
//!
//! A stack's [`SESSION`](crate::SESSION) layer and the session layers
//! it created, `session:<name>`, live in memory and are gone with the
//! process. [`Stack::backup`] takes
//! them as a [`Backup`], which serializes; [`OpenStack::restore`] opens a
//! stack on the same branch holding them again:
//!
//! ```no_run
//! # use dialog_repository::{Backup, Branch};
//! # async fn example(stack: dialog_repository::Stack, branch: Branch, env: impl dialog_repository::StackEnv) -> anyhow::Result<()> {
//! let bytes = serde_json::to_vec(&stack.backup())?;
//! // ... carried to another worker, which opens its own handle ...
//! let backup: Backup = serde_json::from_slice(&bytes)?;
//! let stack = branch.stack().restore(backup).perform(&env).await?;
//! # Ok(())
//! # }
//! ```
//!
//! What a backup holds and what it leaves out:
//!
//! - every row of `session:` and of each session layer the stack
//!   created, tombstones among them ([`Ephemeral::export`]), with the revision
//!   the layer stood at as its `dialog.layer/revision` row renders it;
//! - the primary's branch entity, and the revision the stack last
//!   recorded the primary at, as its `dialog.branch/revision` row names
//!   it (the revision's entity);
//! - not the channels, whose rows live one tick; not the durable
//!   layers, which the primary points at and which a restored stack reads
//!   where the primary points them then; and not the primary's session
//!   overlay ([`Branch::overlay`](crate::Branch::overlay)), which is the
//!   embedder's and which the stack never writes.
//!
//! Restoring creates each backed-up session layer on the new stack, by
//! its name, and replays its rows into it, then recomputes the rows that
//! describe the process that took the backup rather than the session:
//! the revision row of a channel other than the loopback
//! ([`Stack::channel`]) and a provider's discovery row
//! ([`Stack::provide`]) are not restored, and are written again when
//! a dispatch writes into the channel and the embedder registers the
//! provider again. A layer an earlier release held under a name whose
//! scheme does not say its type, a backed-up session layer not named
//! `session:<name>` or a channel `session:` declares under a name other
//! than `channel:<name>` (`mail:box`), is dropped, with its rows and its
//! type and revision rows in `session:`, the restore goes on, and
//! [`Stack::dropped_layers`] reports it. The revision rows are diffed
//! as at any open: a layer that stood where its row said when the backup
//! was taken is recorded where its replayed rows leave it, and one that
//! had moved unrecorded, like the primary when it moved while the backup
//! was away (a commit or a pull through another handle), is the first
//! dispatch's stimulus, so a rule premised on its revision fires once.
//!
//! A backup is process-local state carried by the embedder: nothing of
//! it is stored or synced by dialog.

use dialog_common::Arrange as _;
use std::collections::HashSet;

use base58::ToBase58 as _;
use dialog_corpus::{Cardinality, Change, Changes, Entity, Relation, Update as _, Value};
use serde::{Deserialize, Serialize};

use super::{OpenStack, Stack};
use crate::Moment;
use crate::placement::{
    LegacyLayer, LegacyType, is_channel, is_session, layer_type_attr, revision_attr, session_layer,
};
use crate::stack::registry::Registry;
use crate::{CommitError, Ephemeral, channel_layer, provided_attr};

/// A stack's session layers, as [`Stack::backup`] takes them: restore
/// it with [`OpenStack::restore`]. Serializes with any serde format.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Backup {
    branch: Entity,
    primary: Option<Entity>,
    layers: Vec<LayerBackup>,
}

/// One session layer of a [`Backup`]: its name, its rows, and the
/// revision it stood at.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LayerBackup {
    layer: Entity,
    revision: String,
    rows: Changes,
}

impl LayerBackup {
    /// The layer's name: [`session_layer`] or a `session:<name>` the
    /// stack created.
    pub fn layer(&self) -> &Entity {
        &self.layer
    }

    /// The revision the layer stood at, as its `dialog.layer/revision`
    /// row renders it: the base58 hash of its instant chain, and of
    /// `session:` its chain as it stood before the records that followed
    /// its last change.
    pub fn revision(&self) -> &str {
        &self.revision
    }

    /// Every row the layer held, each tombstone as the retraction that
    /// hides its fact ([`Ephemeral::export`]).
    pub fn rows(&self) -> &Changes {
        &self.rows
    }

    fn of(layer: Entity, memory: &Ephemeral, revision: impl AsRef<[u8]>) -> Self {
        Self {
            layer,
            revision: revision.as_ref().to_base58(),
            rows: memory.export(),
        }
    }

    /// Whether `own`, the backed-up rows of `session:`, records this
    /// layer where it stood: its `dialog.layer/revision` row there is the
    /// revision the backup took it at.
    fn recorded_in(&self, own: Option<&LayerBackup>) -> bool {
        let at = Value::String(self.revision.clone());
        own.is_some_and(|own| {
            own.rows.iter().any(|(of, the, change)| {
                *of == self.layer
                    && *the == revision_attr()
                    && matches!(change, Change::Assert(is, _) if *is == at)
            })
        })
    }
}

impl Backup {
    /// The branch entity of the primary of the stack the backup was taken
    /// of: a restore on a stack of any other is refused.
    pub fn branch(&self) -> &Entity {
        &self.branch
    }

    /// The entity of the revision the stack had last recorded its primary
    /// at, as its `dialog.branch/revision` row names it; `None` for a
    /// primary with no revision.
    pub fn primary(&self) -> Option<&Entity> {
        self.primary.as_ref()
    }

    /// The session layers backed up: `session:` first, then those the
    /// stack created, in the order it did.
    pub fn layers(&self) -> &[LayerBackup] {
        &self.layers
    }

    /// Refuse a restore on the stack whose primary's branch entity is
    /// `branch`, unless it is the one the backup was taken of.
    pub(crate) fn check(&self, branch: &Entity) -> Result<(), CommitError> {
        if self.branch == *branch {
            return Ok(());
        }
        Err(CommitError::ForeignBackup {
            backup: self.branch.to_string(),
            branch: branch.to_string(),
        })
    }

    /// Replay the backed-up rows into the new stack's layers,
    /// `registry`: `session:`'s into its own, and each other session
    /// layer's into the layer of its name, created now. Of `session:`'s
    /// rows, those describing the process that took the backup are left
    /// out: the discovery rows of its providers, and every row of a
    /// channel other than the loopback.
    ///
    /// A layer an earlier release held under a name whose scheme does
    /// not say its type is dropped and reported: a backed-up session
    /// layer whose name is not `session:<name>`, with its rows, and a
    /// layer `session:` declares a session layer or a channel under such
    /// a name (`mail:box` declared `channel:`). So is a layer `session:`
    /// records a `dialog.layer/revision` row of under a name of neither
    /// `session:` nor `channel:`, the only layers such a row describes: a
    /// channel an earlier release's schema declared under another name
    /// (`inbox:`), whose row is all `session:` holds of it. It is reported
    /// with the type `schema`, the legacy layers the primary's schema
    /// declares, gives it, and as a channel when the schema gives none:
    /// a backup took every session layer of the stack, so a layer it
    /// recorded and did not take was a channel. Of each, `session:`'s
    /// `dialog.layer/type` and `dialog.layer/revision` rows are not
    /// replayed; any other row of its entity is.
    pub(crate) fn replay(
        &self,
        registry: &Registry,
        schema: &[LegacyLayer],
    ) -> Result<Replayed, CommitError> {
        let session = session_layer();
        let own_backup = self.layers.iter().find(|layer| layer.layer == session);
        let target = |layer: &Entity| -> Option<Ephemeral> {
            if *layer == session {
                return Some(registry.own().clone());
            }
            is_session(layer).then(|| registry.bind_session(layer))
        };
        let mut dropped: Vec<LegacyLayer> = self
            .layers
            .iter()
            .filter(|layer| !is_session(&layer.layer))
            .map(|layer| LegacyLayer {
                layer: layer.layer.clone(),
                declared: LegacyType::Session,
            })
            .collect();
        if let Some(own) = own_backup {
            let (declared, revision) = (layer_type_attr(), revision_attr());
            let mut recorded = Vec::new();
            for (of, the, change) in own.rows.iter() {
                if *the == revision && !is_session(of) && !is_channel(of) {
                    recorded.push(of.clone());
                }
                if *the != declared {
                    continue;
                }
                if let Change::Assert(is, _) = change
                    && let Some(legacy) = LegacyLayer::declared(of, is)
                    && !dropped.iter().any(|known| known.layer == legacy.layer)
                {
                    dropped.push(legacy);
                }
            }
            for layer in recorded {
                if dropped.iter().any(|known| known.layer == layer) {
                    continue;
                }
                let declared = schema
                    .iter()
                    .find(|legacy| legacy.layer == layer)
                    .map_or(LegacyType::Channel, |legacy| legacy.declared);
                dropped.push(LegacyLayer { layer, declared });
            }
        }
        dropped.arrange_by_key(|legacy| legacy.layer.to_string());
        let names: HashSet<Entity> = dropped.iter().map(|legacy| legacy.layer.clone()).collect();
        let mut stale = HashSet::new();
        // One time for every layer: the backup keeps which row of a cell
        // is the newer within a layer, and not between two.
        let written = Moment::next();
        for layer in &self.layers {
            let Some(memory) = target(&layer.layer) else {
                continue;
            };
            let rows = if layer.layer == session {
                own_rows(&layer.rows, &names)
            } else {
                layer.rows.clone()
            };
            memory.replay(rows, written)?;
            if !layer.recorded_in(own_backup) {
                stale.insert(layer.layer.clone());
            }
        }
        Ok(Replayed { stale, dropped })
    }
}

/// What [`Backup::replay`] did.
pub(crate) struct Replayed {
    /// The layers that had moved since `session:` last recorded them
    /// when the backup was taken: their rows are left as the backup
    /// holds them, to be the first dispatch's stimulus.
    pub(crate) stale: HashSet<Entity>,
    /// The layers dropped, sorted by name.
    pub(crate) dropped: Vec<LegacyLayer>,
}

/// The rows of a backed-up `session:` a restore replays: all but the
/// discovery rows of the providers registered on the stack that took
/// the backup, every row of a channel it held other than the loopback,
/// and the type and revision rows of a layer in `dropped`.
fn own_rows(rows: &Changes, dropped: &HashSet<Entity>) -> Changes {
    let loopback = channel_layer();
    let created = |of: &Entity| *of != loopback && is_channel(of);
    let provided = provided_attr();
    let describing = [layer_type_attr(), revision_attr()];
    without(rows, |of, the| {
        created(of) || *the == provided || (dropped.contains(of) && describing.contains(the))
    })
}

/// `rows` but those whose entity and attribute `leave` picks.
fn without(rows: &Changes, leave: impl Fn(&Entity, &Relation) -> bool) -> Changes {
    let mut kept = Changes::new();
    for (of, the, change) in rows.iter() {
        if leave(of, the) {
            continue;
        }
        match change {
            Change::Assert(is, cardinality) => {
                kept.associate(the.clone(), of.clone(), is.clone(), *cardinality)
            }
            Change::AssertThrough(is, lens) => kept.associate_through(
                the.clone(),
                of.clone(),
                is.clone(),
                Cardinality::One,
                Some(*lens),
            ),
            Change::Retract(is) => kept.dissociate(the.clone(), of.clone(), is.clone()),
            Change::RetractThrough(is, cardinality, lens) => {
                kept.dissociate_through(the.clone(), of.clone(), is.clone(), *cardinality, *lens)
            }
        }
    }
    kept
}

impl Stack {
    /// Back up the stack's session layers: every row of
    /// [`SESSION`](crate::SESSION) and of each session layer the stack
    /// created, with the revision each stood at, and where the stack
    /// last recorded the primary. Channels, durable layers and the
    /// primary's session overlay are not backed up (see the
    /// [module docs](self)). Restore it with [`OpenStack::restore`].
    ///
    /// A session layer holding nothing, no fact and no tombstone, is left
    /// out, and so are its revision row and its record in `session:`: a
    /// layer written and emptied again, or opened and never written,
    /// reads as one never written, and a restore does not create it
    /// until a dispatch writes into it or the host opens it again.
    pub fn backup(&self) -> Backup {
        let own = self.own();
        let revision = revision_attr();
        let mut empty = HashSet::new();
        let mut sessions = Vec::new();
        for (layer, memory) in &self.sessions() {
            let backed = LayerBackup::of(layer.clone(), memory, memory.settled().as_bytes());
            if backed.rows.is_empty() {
                empty.insert(layer.clone());
            } else {
                sessions.push(backed);
            }
        }
        let mut own_backup = LayerBackup::of(session_layer(), own, own.settled().as_bytes());
        if !empty.is_empty() {
            // The layer's record goes with it: it lives as long as the
            // layer does.
            let declared = layer_type_attr();
            own_backup.rows = without(&own_backup.rows, |of, the| {
                empty.contains(of) && (*the == revision || *the == declared)
            });
        }
        let mut layers = vec![own_backup];
        layers.extend(sessions);
        Backup {
            branch: self.inner.branch.clone(),
            primary: self.inner.observed.get(),
            layers,
        }
    }
}

impl OpenStack {
    /// Open the stack holding what `backup` holds (see the
    /// [module docs](self)): `session:` and each backed-up session layer,
    /// created by its name, start with the rows it held. A backup taken of a stack on another branch fails the
    /// open with [`CommitError::ForeignBackup`] before any layer is read
    /// or built.
    pub fn restore(mut self, backup: Backup) -> Self {
        self.backup = Some(backup);
        self
    }
}

// `session:` and the session layers live in memory, so nothing
// here is storage-shaped: the tests run on the volatile provider alone,
// and no filesystem run applies.
#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::helpers::test_repo;
    use crate::{Branch, Revision, memory_layer};
    use anyhow::Result;
    use dialog_corpus::{Selector, Statement};
    use dialog_peer::Peer;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::attribute::Cardinality;
    use dialog_query::attribute::Relation as QueryRelation;
    use dialog_query::query::Output;
    use dialog_query::{InductiveRule, Term};
    use dialog_storage::provider::storage::VolatileSpace;

    type Operator = Peer<VolatileSpace, dialog_peer::Session>;

    /// The values of `the` on `of` a memory layer holds, as text, sorted.
    fn held(memory: &Ephemeral, the: &str, of: &Entity) -> Result<Vec<String>> {
        let selector = Selector::new()
            .the(the.parse::<dialog_corpus::Relation>()?)
            .of(of.clone());
        let mut rows: Vec<String> = memory
            .scan(&selector)
            .into_iter()
            .map(|fact| format!("{:?}", fact.is))
            .collect();
        rows.sort();
        Ok(rows)
    }

    fn layer_of<'a>(stack: &'a Stack, name: &Entity) -> &'a Ephemeral {
        stack
            .layer(name)
            .and_then(|layer| layer.ephemeral())
            .expect("a layer held in memory")
    }

    fn flag(doc: &str, at: &Entity) -> Result<impl Statement + use<>> {
        Ok(dialog_query::the!("ui/selected")
            .of(doc.parse::<Entity>()?)
            .is(true)
            .at(at.clone()))
    }

    fn entity_text(revision: &Revision) -> String {
        format!("{:?}", Value::Entity(revision.entity()))
    }

    /// A commit of a title through `branch`, moving its head.
    async fn commit(branch: &Branch, env: &Operator, title: &str) -> Result<()> {
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of("doc:0".parse::<Entity>()?)
                    .is(title.to_string()),
            )
            .commit()
            .publish()
            .perform(env)
            .await?;
        Ok(())
    }

    /// A rule writing the primary's `dialog.branch/revision`, read in
    /// `session:`, into `session:state` as `seen/branch-revision`.
    fn watch_primary() -> Result<InductiveRule> {
        Ok(serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": {
                    "revision": {
                        "the": "seen/branch-revision", "as": "Entity", "pick": "last",
                        "in": "session:state"
                    }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "revision": {
                                "the": "dialog.branch/revision", "as": "Entity",
                                "in": "session:"
                            }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "revision": { "?": { "name": "revision" } }
                    }
                }
            ],
            "unless": [{
                "assert": {
                    "with": {
                        "revision": {
                            "the": "seen/branch-revision", "as": "Entity",
                            "in": "session:state"
                        }
                    }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "revision": { "?": { "name": "revision" } }
                }
            }]
        }))?)
    }

    /// A backup round-trips through `serde_json` whole: every layer's
    /// rows, revisions, the primary's branch and revision.
    #[dialog_common::test]
    async fn it_round_trips_through_serde_json() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let state: Entity = "session:state".parse()?;
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(flag("doc:1", &state)?)
            .assert(flag("doc:2", &session_layer())?)
            .perform(&operator)
            .await?;
        let backup = stack.backup();
        assert_eq!(
            backup
                .layers()
                .iter()
                .map(|layer| layer.layer().clone())
                .collect::<Vec<_>>(),
            vec![session_layer(), state.clone()],
            "session: first, then the session layers a write created"
        );
        assert_eq!(
            Some(backup.branch()),
            stack.branch_of(&memory_layer()),
            "of the primary's branch"
        );
        assert_eq!(
            backup.primary(),
            stack.primary().revision().map(|at| at.entity()).as_ref(),
            "where the stack recorded the primary"
        );
        let bytes = serde_json::to_vec(&backup)?;
        let back: Backup = serde_json::from_slice(&bytes)?;
        assert_eq!(back, backup);
        Ok(())
    }

    /// Tonk's `export_overlays` / `import_overlays` is `backup` /
    /// `restore` across two stacks on two `Branch` handles of one
    /// repository: the restored stack reads every backed-up row of
    /// `session:` and of the session layer a write created, through its
    /// layers and through a query. What described the process that took
    /// the backup is not restored: its providers' discovery rows and the
    /// channel it created.
    #[dialog_common::test]
    async fn it_restores_every_session_row_on_a_fresh_stack() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let state: Entity = "session:state".parse()?;
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(flag("doc:1", &state)?)
            .assert(flag("doc:2", &session_layer())?)
            .perform(&operator)
            .await?;
        let concept = dialog_query::ConceptDescriptor::try_from([(
            "node",
            dialog_query::AttributeDescriptor::new(
                dialog_query::the!("cmd.fetch/node"),
                "",
                Cardinality::One,
                None,
            ),
        )])?;
        stack.provide(crate::Provider::new(&concept, |_| async {
            Ok(Changes::new())
        }))?;
        let mailbox: Entity = "channel:box".parse()?;
        stack.channel(&mailbox)?;
        let bytes = serde_json::to_vec(&stack.backup())?;

        let handle = repo.branch("main").open().perform(&operator).await?;
        let restored = handle
            .stack()
            .restore(serde_json::from_slice(&bytes)?)
            .perform(&operator)
            .await?;
        let own = layer_of(&restored, &session_layer());
        assert_eq!(
            held(own, "ui/selected", &"doc:2".parse()?)?,
            vec!["Boolean(true)".to_string()],
            "session:'s row"
        );
        assert_eq!(
            held(
                layer_of(&restored, &state),
                "ui/selected",
                &"doc:1".parse()?
            )?,
            vec!["Boolean(true)".to_string()],
            "the session layer's row"
        );
        let query = restored.query();
        let read = query
            .select(dialog_query::AttributeQuery::from(
                Term::<QueryRelation>::from(QueryRelation::from(
                    "ui/selected".parse::<dialog_corpus::Relation>()?,
                ))
                .of(Term::<Entity>::var("of"))
                .is(Term::<bool>::var("is")),
            ))
            .perform(&operator);
        let mut docs: Vec<String> = Output::try_vec(read)
            .await?
            .into_iter()
            .map(|claim| claim.of.to_string())
            .collect();
        docs.sort();
        assert_eq!(docs, vec!["doc:1".to_string(), "doc:2".to_string()]);
        assert!(
            held(own, "dialog.provider/command", &session_layer())?.is_empty(),
            "no provider is registered on the restored stack"
        );
        assert!(
            restored.layer(&mailbox).is_none(),
            "nor the channel the other created"
        );
        assert!(
            held(own, "dialog.layer/revision", &mailbox)?.is_empty(),
            "nor its revision row"
        );
        let mut expected = handle.stack().perform(&operator).await?.layers();
        expected.push(state.clone());
        assert_eq!(restored.layers(), expected);
        assert!(
            handle.overlay().is_empty(),
            "nothing restored into the overlay"
        );
        Ok(())
    }

    /// A layer that moved while the backup was away is the restored
    /// stack's first dispatch's stimulus, once: the primary, committed
    /// through another handle between the backup and the restore, fires
    /// a rule premised on its `dialog.branch/revision` at the first
    /// dispatch and not at the second. The session layer, which stood
    /// where its row said, is recorded again at open where its replayed
    /// rows left it, so it is no stimulus.
    #[dialog_common::test]
    async fn it_takes_a_layer_moved_while_backed_up_as_stimulus_once() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let state: Entity = "session:state".parse()?;
        let stack = branch.stack().perform(&operator).await?;
        stack
            .assert(flag("doc:1", &state)?)
            .perform(&operator)
            .await?;
        stack.assert(watch_primary()?).perform(&operator).await?;
        let primary = stack
            .branch_of(&memory_layer())
            .expect("the primary's branch")
            .clone();
        let backup = stack.backup();
        let backed_up = stack.primary().revision().expect("a head");
        assert_eq!(backup.primary(), Some(&backed_up.entity()));

        commit(&branch, &operator, "Away").await?;
        let handle = repo.branch("main").open().perform(&operator).await?;
        let moved = handle.revision().expect("a head");
        assert_ne!(moved, backed_up);
        let restored = handle.stack().restore(backup).perform(&operator).await?;
        let memory = layer_of(&restored, &state).clone();
        let own = layer_of(&restored, &session_layer()).clone();
        let chain = {
            let hash = memory.revision().hash;
            format!("{:?}", Value::String(hash.as_bytes().to_base58()))
        };
        assert_eq!(
            held(&own, "dialog.layer/revision", &state)?,
            vec![chain],
            "the session layer is recorded where its replayed rows left it"
        );
        let seen = || held(&memory, "seen/branch-revision", &primary);
        assert_ne!(
            seen()?,
            vec![entity_text(&moved)],
            "not yet fired on the move"
        );

        let sequence = memory.revision().sequence;
        restored.assert(Changes::new()).perform(&operator).await?;
        assert_eq!(seen()?, vec![entity_text(&moved)], "fired on the move");
        assert_eq!(memory.revision().sequence, sequence + 1, "once");
        restored.assert(Changes::new()).perform(&operator).await?;
        assert_eq!(
            memory.revision().sequence,
            sequence + 1,
            "and not again: nothing moved since"
        );
        Ok(())
    }

    /// A backup of a stack on one branch restored on another is refused
    /// with `ForeignBackup` before any layer is built, and nothing is
    /// written: not the branch's overlay, not its head.
    #[dialog_common::test]
    async fn it_refuses_a_backup_of_another_branch() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let main = repo.branch("main").open().perform(&operator).await?;
        let stack = main.stack().perform(&operator).await?;
        stack
            .assert(flag("doc:1", &session_layer())?)
            .perform(&operator)
            .await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        let head = other.revision();
        let opened = other
            .stack()
            .restore(stack.backup())
            .perform(&operator)
            .await;
        assert!(
            matches!(opened, Err(CommitError::ForeignBackup { .. })),
            "{:?}",
            opened.err()
        );
        assert!(
            other.overlay().is_empty(),
            "nothing written into the overlay"
        );
        other.refresh(&operator).await?;
        assert_eq!(other.revision(), head, "nor committed");
        Ok(())
    }

    /// A backup restores every session layer it names, by name, with no
    /// declaration in the schema. What an earlier release's stack held
    /// under a name whose scheme does not say its type is dropped and
    /// reported by [`Stack::dropped_layers`], and the rest is restored:
    /// a backed-up session layer of no session name (here `control:tab`)
    /// with its rows, and the channels the earlier release declared in
    /// `session:`, its loopback `control:` and `mail:box`, whose type and
    /// revision rows are not replayed into `session:`. Any other row of
    /// their entities in `session:` is.
    #[dialog_common::test]
    async fn it_restores_the_rest_of_a_backup_naming_no_session_layer() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (state, tab): (Entity, Entity) = ("session:state".parse()?, "session:tab".parse()?);
        let stack = branch.stack().perform(&operator).await?;
        assert!(
            stack.dropped_layers().is_empty(),
            "a fresh stack drops none"
        );
        stack
            .assert(flag("doc:1", &state)?)
            .assert(flag("doc:2", &tab)?)
            .assert(flag("doc:3", &session_layer())?)
            .assert(flag("mail:box", &session_layer())?)
            .perform(&operator)
            .await?;
        let backup = stack.backup();
        assert_eq!(backup.layers().len(), 3);

        let handle = repo.branch("main").open().perform(&operator).await?;
        let restored = handle
            .stack()
            .restore(backup.clone())
            .perform(&operator)
            .await?;
        assert_eq!(
            held(layer_of(&restored, &tab), "ui/selected", &"doc:2".parse()?)?,
            vec!["Boolean(true)".to_string()],
            "a session layer no schema declares is restored by its name"
        );
        assert!(restored.dropped_layers().is_empty(), "nothing dropped");

        // What an earlier release's backup holds: a session layer it
        // declared `control:tab`, and in `session:` the type and
        // revision rows of its loopback and of a channel it declared.
        let foreign: Entity = "control:tab".parse()?;
        let (control, mail): (Entity, Entity) = ("control:".parse()?, "mail:box".parse()?);
        let renamed = serde_json::to_string(&backup)?.replace("session:tab", "control:tab");
        let mut backup: Backup = serde_json::from_str(&renamed)?;
        let channel_type = Value::Entity("channel:".parse()?);
        for of in [&control, &mail] {
            backup.layers[0].rows.associate(
                layer_type_attr(),
                of.clone(),
                channel_type.clone(),
                dialog_corpus::Cardinality::One,
            );
            backup.layers[0].rows.associate(
                revision_attr(),
                of.clone(),
                Value::String("3".into()),
                dialog_corpus::Cardinality::One,
            );
        }
        assert!(
            backup
                .layers()
                .iter()
                .any(|layer| *layer.layer() == foreign)
        );
        let handle = repo.branch("main").open().perform(&operator).await?;
        let restored = handle.stack().restore(backup).perform(&operator).await?;
        let dropped: Vec<(String, LegacyType)> = restored
            .dropped_layers()
            .iter()
            .map(|legacy| (legacy.layer.to_string(), legacy.declared))
            .collect();
        assert_eq!(
            dropped,
            vec![
                ("control:".to_string(), LegacyType::Channel),
                ("control:tab".to_string(), LegacyType::Session),
                ("mail:box".to_string(), LegacyType::Channel),
            ],
            "each layer dropped is reported with what it was held as"
        );
        assert!(
            restored.layer(&foreign).is_none(),
            "the layer of no session name is not built"
        );
        assert!(!restored.layers().contains(&foreign));
        let own = layer_of(&restored, &session_layer());
        assert_eq!(
            held(own, "ui/selected", &"doc:3".parse()?)?,
            vec!["Boolean(true)".to_string()]
        );
        assert_eq!(
            held(
                layer_of(&restored, &state),
                "ui/selected",
                &"doc:1".parse()?
            )?,
            vec!["Boolean(true)".to_string()]
        );
        for layer in [&foreign, &control, &mail] {
            assert!(
                held(own, "dialog.layer/revision", layer)?.is_empty(),
                "{layer}: its revision row is dropped"
            );
            assert!(
                held(own, "dialog.layer/type", layer)?.is_empty(),
                "{layer}: and its type row"
            );
        }
        assert_eq!(
            held(own, "ui/selected", &mail)?,
            vec!["Boolean(true)".to_string()],
            "a row of the entity that describes no layer is restored"
        );
        Ok(())
    }

    /// A session layer written and emptied again, as a name mistyped and
    /// retracted, is held by the stack for its life, and left out of its
    /// backup with its revision row in `session:`: the restored stack
    /// holds no layer of that name. A layer holding only a tombstone hides
    /// a fact beneath it, and is backed up.
    #[dialog_common::test]
    async fn it_leaves_an_emptied_session_layer_out_of_the_backup() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut typos = Vec::new();
        for at in 0..5 {
            let typo: Entity = format!("session:typo{at}").parse()?;
            stack
                .assert(flag("doc:1", &typo)?)
                .perform(&operator)
                .await?;
            stack
                .invocation()
                .retract(flag("doc:1", &typo)?)
                .perform(&operator)
                .await?;
            typos.push(typo);
        }
        let hiding: Entity = "session:hiding".parse()?;
        stack
            .invocation()
            .retract(flag("doc:2", &hiding)?)
            .perform(&operator)
            .await?;
        for typo in &typos {
            assert!(
                stack.layers().contains(typo),
                "{typo}: held for the stack's life"
            );
            assert!(layer_of(&stack, typo).export().is_empty(), "{typo}: empty");
        }

        let backup = stack.backup();
        let names: Vec<Entity> = backup
            .layers()
            .iter()
            .map(|layer| layer.layer().clone())
            .collect();
        assert_eq!(names, vec![session_layer(), hiding.clone()]);
        let own_rows = &backup.layers()[0].rows;
        for typo in &typos {
            assert!(
                !own_rows
                    .iter()
                    .any(|(of, the, _)| of == typo && *the == revision_attr()),
                "{typo}: no revision row backed up"
            );
        }

        let handle = repo.branch("main").open().perform(&operator).await?;
        let restored = handle.stack().restore(backup).perform(&operator).await?;
        for typo in &typos {
            assert!(restored.layer(typo).is_none(), "{typo}: not restored");
        }
        assert_eq!(
            layer_of(&restored, &hiding).export(),
            layer_of(&stack, &hiding).export(),
            "the tombstone is restored"
        );
        assert!(restored.dropped_layers().is_empty());
        Ok(())
    }

    /// A backup as an earlier release wrote it restores, and what it held
    /// under names whose scheme does not say their type is dropped and
    /// reported once. The earlier release recorded a revision row in
    /// `session:` for each channel its schema declared, and wrote no type
    /// row there for one declared in the schema rather than through the
    /// stack: such a row (`inbox:`, `outbox:`, `tray:`) is not replayed,
    /// and its layer is reported with the type the schema declares it, or
    /// as a channel where the schema says nothing. The selection row is
    /// replayed and means nothing. The restored stack takes a dispatch,
    /// and a second backup and restore of it hold none of those rows and
    /// drop nothing more.
    #[dialog_common::test]
    async fn it_restores_a_backup_an_earlier_release_took() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let tab: Entity = "session:tab".parse()?;
        stack
            .assert(flag("doc:1", &tab)?)
            .assert(flag("doc:2", &session_layer())?)
            .perform(&operator)
            .await?;
        let json = serde_json::to_string(&stack.backup())?.replace("session:tab", "tab:1");
        let mut backup: Backup = serde_json::from_str(&json)?;
        let rows = &mut backup.layers[0].rows;
        for of in ["control:", "mail:box"] {
            let of: Entity = of.parse()?;
            rows.associate(
                layer_type_attr(),
                of.clone(),
                Value::Entity("channel:".parse()?),
                dialog_corpus::Cardinality::One,
            );
            rows.associate(
                revision_attr(),
                of,
                Value::String("3".into()),
                dialog_corpus::Cardinality::One,
            );
        }
        for of in ["inbox:", "outbox:", "tray:"] {
            rows.associate(
                revision_attr(),
                of.parse()?,
                Value::String("9".into()),
                dialog_corpus::Cardinality::One,
            );
        }
        rows.associate(
            "dialog.session/layer".parse()?,
            session_layer(),
            Value::Entity("tab:1".parse()?),
            dialog_corpus::Cardinality::One,
        );
        // The earlier release's schema declares `inbox:` a channel and
        // `tray:` a session layer; it says nothing of `outbox:`. This
        // release refuses such a write to the overlay, so it is planted
        // unguarded, as a store the earlier release wrote holds it.
        let mut schema = Changes::new();
        for (of, kind) in [("inbox:", "channel:"), ("tray:", "session:")] {
            schema.associate(
                layer_type_attr(),
                of.parse()?,
                Value::Entity(kind.parse()?),
                dialog_corpus::Cardinality::One,
            );
        }
        let handle = repo.branch("main").open().perform(&operator).await?;
        handle.overlay().apply_unguarded(schema)?;

        let restored = handle.stack().restore(backup).perform(&operator).await?;
        let dropped: Vec<(String, LegacyType)> = restored
            .dropped_layers()
            .iter()
            .map(|legacy| (legacy.layer.to_string(), legacy.declared))
            .collect();
        assert_eq!(
            dropped,
            vec![
                ("control:".to_string(), LegacyType::Channel),
                ("inbox:".to_string(), LegacyType::Channel),
                ("mail:box".to_string(), LegacyType::Channel),
                ("outbox:".to_string(), LegacyType::Channel),
                ("tab:1".to_string(), LegacyType::Session),
                ("tray:".to_string(), LegacyType::Session),
            ],
            "each reported once"
        );
        let names = [
            "control:", "inbox:", "mail:box", "outbox:", "tab:1", "tray:",
        ];
        let unrecorded = |stack: &Stack| -> Result<()> {
            let own = layer_of(stack, &session_layer());
            for name in names {
                let of: Entity = name.parse()?;
                assert!(
                    held(own, "dialog.layer/revision", &of)?.is_empty(),
                    "{name}: no revision row"
                );
                assert!(
                    held(own, "dialog.layer/type", &of)?.is_empty(),
                    "{name}: no type row"
                );
            }
            Ok(())
        };
        unrecorded(&restored)?;
        assert_eq!(
            held(
                layer_of(&restored, &session_layer()),
                "ui/selected",
                &"doc:2".parse()?
            )?,
            vec!["Boolean(true)".to_string()]
        );
        restored
            .assert(flag("doc:9", &"session:x".parse()?)?)
            .perform(&operator)
            .await?;

        let again = restored.backup();
        let handle = repo.branch("main").open().perform(&operator).await?;
        let twice = handle.stack().restore(again).perform(&operator).await?;
        assert!(
            twice.dropped_layers().is_empty(),
            "nothing is left to drop: {:?}",
            twice.dropped_layers()
        );
        unrecorded(&twice)?;
        Ok(())
    }
}
