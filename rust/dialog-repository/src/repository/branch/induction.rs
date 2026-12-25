//! What this replica's rules have yet to run over in the durable layers.
//!
//! The primary's mark (`BranchReference::induction`) is the revision the
//! inductive rules last ran through. What a layer received since is told
//! from where the primary at the mark pointed it. That is lost when the
//! mark moves on and the rules did not run over the layer: a commit on the
//! branch alone reads no layer, and a tree a peer pushed part of does not
//! read. Such a commit writes here, before it moves the mark, over which
//! trees of the layer the rules did run.
//!
//! A layer that does not read may hold rules too, and they run over nothing
//! while it is away, not over what other layers receive nor over what this
//! replica writes. The other rules go on. So the cell also says at which mark
//! the rules of such a layer last ran, and what they were owed then. When the
//! layer reads again its rules, and no others, run over what came since.
//!
//! A layer two replicas moved is pointed at two trees, and one of them may not
//! read. The rules the other holds run meanwhile, so what the cell says of the
//! layer is of the rest of its rules: it names the trees whose rules ran. When
//! those go away too, it says at which mark they last ran beside.
//!
//! The cell is replica-local, beside the mark. A release that does not know
//! it moves the mark and leaves it, so what it holds counts only for the
//! revision it names: at any other mark nothing is owed.

use std::sync::Arc;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use dialog_corpus::Entity;
use dialog_corpus::history::Edition;
use dialog_effects::memory::{Publish, Resolve};
use futures_util::future::try_join;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::{Cell, CommitError, PublishError, ResolveError, Revision, TreeReference};

/// What is owed at each mark a writer may leave the branch at.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Owed {
    marks: Vec<OwedAt>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct OwedAt {
    /// The mark at which `owes` stands.
    at: Revision,
    owes: Owes,
}

/// What the rules have yet to run over at one mark.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Owes {
    /// What every rule but those of `behind` is owed.
    pub(crate) layers: Vec<Debt>,
    /// The layers whose own rules stand at an earlier mark.
    pub(crate) behind: Vec<Behind>,
}

impl Owes {
    pub(crate) fn is_empty(&self) -> bool {
        self.layers.is_empty() && self.behind.is_empty()
    }
}

/// A layer whose rules did not run since the mark `at`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Behind {
    pub(crate) layer: Entity,
    pub(crate) at: Revision,
    /// What its rules were owed at that mark.
    pub(crate) owed: Vec<Debt>,
    /// The trees of it that read, where another does not: the rules they
    /// hold did run since, and are not behind.
    pub(crate) stood: Vec<TreeReference>,
    /// Where the rules `stood` holds last ran, once none of it reads.
    pub(crate) since: Option<Stand>,
}

/// A mark some rules last ran at, and what they were owed then.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Stand {
    pub(crate) at: Revision,
    pub(crate) owed: Vec<Debt>,
}

impl Behind {
    /// The layer as a commit that reads none of it leaves it, the rules that
    /// were not behind standing at the mark `at` with `owed`.
    pub(crate) fn away(mut self, at: &Revision, owed: &[Debt]) -> Self {
        if !self.stood.is_empty() && self.since.is_none() {
            self.since = Some(Stand {
                at: at.clone(),
                owed: owed.to_vec(),
            });
        }
        self
    }
}

/// Which rules of a layer.
#[derive(Debug, Clone)]
pub(crate) enum Rules {
    /// Those no such tree holds.
    But(Vec<TreeReference>),
    /// Those such a tree holds.
    Of(Vec<TreeReference>),
}

/// The rules of a layer that do not run with the others.
#[derive(Debug, Clone)]
pub(crate) struct Asleep {
    pub(crate) layer: Entity,
    pub(crate) rules: Rules,
}

/// A layer the rules have yet to run over.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Debt {
    pub(crate) layer: Entity,
    /// The trees of it they ran over: none where it stood nowhere.
    pub(crate) ran: Vec<TreeReference>,
    /// The trees they ran over that its claims which read name now, where
    /// others do not read: the next ones take their place.
    pub(crate) stood: Vec<TreeReference>,
    /// The trees the claims that do not read name.
    pub(crate) unread: Vec<TreeReference>,
    /// What this replica wrote into it since, its own commits' rules having
    /// run over that: the rows `wrote` holds and no tree of `beneath` does.
    pub(crate) beneath: Vec<TreeReference>,
    pub(crate) wrote: Option<TreeReference>,
}

impl Debt {
    /// A debt of `layer`, over whose trees `ran` the rules did run.
    pub(crate) fn new(layer: Entity, ran: Vec<TreeReference>) -> Self {
        Self {
            layer,
            ran,
            stood: Vec::new(),
            unread: Vec::new(),
            beneath: Vec::new(),
            wrote: None,
        }
    }

    /// Every tree the rules ran over.
    pub(crate) fn over(&self) -> impl Iterator<Item = &TreeReference> {
        self.ran.iter().chain(&self.stood)
    }

    /// The debt once the rules ran over `stands`, every claim that reads,
    /// and `unread` alone is owed.
    ///
    /// A claim that does not read may hold what a tree the rules ran over
    /// before does, so that tree stays known. It may hold nothing of one
    /// that came after it, and such a tree is known only while a claim names
    /// it: what is kept does not grow with the commits made meanwhile.
    pub(crate) fn caught_up(
        mut self,
        stands: Vec<TreeReference>,
        unread: Vec<TreeReference>,
    ) -> Self {
        if unread.iter().any(|tree| !self.unread.contains(tree)) {
            for tree in self.stood {
                if !self.ran.contains(&tree) {
                    self.ran.push(tree);
                }
            }
        }
        if self.wrote.as_ref().is_some_and(|it| stands.contains(it)) {
            self.beneath.clear();
            self.wrote = None;
        }
        self.stood = stands;
        self.unread = unread;
        self
    }
}

/// A debt as a commit's induction leaves it, before the commit's own writes
/// into the layer are minted.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Owing {
    pub(crate) debt: Debt,
    /// Whether the rules ran over every claim of the layer that reads, and
    /// what is owed is a claim that does not.
    pub(crate) caught_up: bool,
    /// The trees the layer's readable claims name.
    pub(crate) stands: Vec<TreeReference>,
}

impl Owing {
    /// The debt once the commit left the layer at the tree `wrote`, where
    /// it wrote into it.
    pub(crate) fn after(self, wrote: Option<TreeReference>) -> Debt {
        let mut debt = self.debt;
        let Some(wrote) = wrote.filter(|wrote| !self.stands.contains(wrote)) else {
            return debt;
        };
        if self.caught_up {
            debt.stood = vec![wrote];
            return debt;
        }
        for tree in self.stands {
            if debt.wrote.as_ref() != Some(&tree) && !debt.beneath.contains(&tree) {
                debt.beneath.push(tree);
            }
        }
        debt.wrote = Some(wrote);
        debt
    }
}

/// Where a commit leaves the rules of a layer that were behind the others.
#[derive(Debug, Clone)]
pub(crate) enum Lagging {
    /// They did not run: the layer does not read.
    Stays(Behind),
    /// Those of the claims that read ran, and are where the others are. The
    /// rest did not.
    InPart(Behind),
    /// They ran, over all but what is owed.
    Ran { layer: Entity, owed: Vec<Owing> },
}

impl Lagging {
    pub(crate) fn layer(&self) -> &Entity {
        match self {
            Lagging::Stays(behind) | Lagging::InPart(behind) => &behind.layer,
            Lagging::Ran { layer, .. } => layer,
        }
    }
}

/// What a commit's induction leaves owed, before the commit's own writes are
/// minted.
#[derive(Debug, Clone, Default)]
pub(crate) struct Outstanding {
    pub(crate) layers: Vec<Owing>,
    pub(crate) behind: Vec<Lagging>,
}

impl Outstanding {
    /// The layers whose rules do not run in this commit.
    pub(crate) fn asleep(&self) -> Vec<Asleep> {
        let asleep = self.behind.iter().filter_map(|lagging| match lagging {
            Lagging::Stays(behind) => Some(Asleep {
                layer: behind.layer.clone(),
                rules: Rules::But(match behind.since {
                    None => behind.stood.clone(),
                    Some(_) => Vec::new(),
                }),
            }),
            Lagging::InPart(_) | Lagging::Ran { .. } => None,
        });
        asleep.collect()
    }

    /// What is owed once the commit left the branch at `tip`, and each layer
    /// it wrote into at the tree `wrote` answers.
    pub(crate) fn after(
        self,
        tip: &Revision,
        wrote: impl Fn(&Entity) -> Option<TreeReference>,
    ) -> Owes {
        let after = |owing: Vec<Owing>| -> Vec<Debt> {
            let owing = owing.into_iter().map(|owing| {
                let wrote = wrote(&owing.debt.layer);
                owing.after(wrote)
            });
            owing.collect()
        };
        let layers = after(self.layers);
        let mut behind = Vec::new();
        for lagging in self.behind {
            behind.push(match lagging {
                Lagging::Stays(behind) => behind,
                Lagging::InPart(mut behind) => {
                    if let Some(wrote) = wrote(&behind.layer) {
                        behind.stood = vec![wrote];
                    }
                    behind
                }
                Lagging::Ran { layer, owed } => {
                    let owed = after(owed);
                    // They stand where the others do.
                    if owed == layers {
                        continue;
                    }
                    Behind {
                        layer,
                        at: tip.clone(),
                        owed,
                        stood: Vec::new(),
                        since: None,
                    }
                }
            });
        }
        Owes { layers, behind }
    }
}

/// The cell of [`Owed`], as one handle of a branch reads and writes it.
///
/// Clones share it, and cost no allocation: a read clones its branch.
#[derive(Debug, Clone)]
pub(crate) struct OwedCell(Arc<Held>);

#[derive(Debug)]
struct Held {
    cell: Cell<Owed>,
    clear: Clear,
}

/// The tree of the mark at which nothing is known to be owed, which spares
/// the next commit the read. A tree holds its own revision's record, so it
/// tells the mark, and costs no allocation to keep.
///
/// Every handle of a branch one environment opens shares it, so the first
/// commit of a handle opened again does not read the cell either.
#[derive(Debug, Clone, Default)]
pub(crate) struct Clear(Arc<RwLock<Option<TreeReference>>>);

impl Clear {
    /// Whether nothing is known to be owed at the mark of tree `mark`.
    fn at(&self, mark: &TreeReference) -> bool {
        self.0.read().as_ref() == Some(mark)
    }

    fn set(&self, mark: Option<TreeReference>) {
        *self.0.write() = mark;
    }
}

impl OwedCell {
    pub(crate) fn of(branch: &BranchReference, clear: Clear) -> Self {
        Self(Arc::new(Held {
            cell: branch.cell("owed"),
            clear,
        }))
    }

    /// What the handles of the branch share.
    pub(crate) fn clear(&self) -> Clear {
        self.0.clear.clone()
    }

    /// What is owed at `mark`. Read after the mark was, as it is written
    /// before the mark moves.
    async fn at<Env>(&self, mark: &Revision, env: &Env) -> Result<Owes, CommitError>
    where
        Env: Provider<Resolve>,
    {
        if self.0.clear.at(&mark.tree) {
            return Ok(Owes::default());
        }
        if !self.resolve(env).await? {
            return Ok(Owes::default());
        }
        let owed = self.held(mark);
        if owed.is_empty() {
            self.0.clear.set(Some(mark.tree.clone()));
        }
        Ok(owed)
    }

    /// The mark as `mark` holds it now and what is owed at it, read
    /// together: `None` where the rules never ran.
    ///
    /// What is owed at a mark is written before the mark moves to it, so
    /// the two read at once agree only where the mark is the one this
    /// handle knew before. Where another writer moved it, what is owed is
    /// read again.
    pub(crate) async fn beside<Env>(
        &self,
        mark: &Cell<Revision>,
        env: &Env,
    ) -> Result<Option<(Revision, Owes)>, CommitError>
    where
        Env: Provider<Resolve> + ConditionalSync,
    {
        let known = mark.read(|mark| mark.tree.clone());
        let clear = known.as_ref().is_some_and(|known| self.0.clear.at(known));
        let standing = async {
            mark.resolve().perform(env).await?;
            Ok::<_, CommitError>(())
        };
        let owed = async {
            match clear || known.is_none() {
                true => Ok(false),
                false => self.resolve(env).await,
            }
        };
        let ((), read) = try_join(standing, owed).await?;
        let Some(at) = mark.content() else {
            return Ok(None);
        };
        if known.as_ref() != Some(&at.tree) {
            let owed = self.at(&at, env).await?;
            return Ok(Some((at, owed)));
        }
        if !read {
            return Ok(Some((at, Owes::default())));
        }
        let owed = self.held(&at);
        if owed.is_empty() {
            self.0.clear.set(Some(at.tree.clone()));
        }
        Ok(Some((at, owed)))
    }

    /// Read the cell. `false` where what it holds is of no form this
    /// release reads: nothing is told from it then, and it is left as it
    /// is, rather than fail every commit.
    async fn resolve<Env>(&self, env: &Env) -> Result<bool, CommitError>
    where
        Env: Provider<Resolve>,
    {
        match self.0.cell.resolve().perform(env).await {
            Ok(_) => Ok(true),
            Err(ResolveError::Decode(reason)) => {
                tracing::warn!(
                    reason,
                    "what the rules owe the durable layers does not decode"
                );
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn held(&self, mark: &Revision) -> Owes {
        self.0
            .cell
            .content()
            .and_then(|owed| owed.marks.into_iter().find(|owed| owed.at == *mark))
            .map(|owed| owed.owes)
            .unwrap_or_default()
    }

    /// Record that `owes` is owed at `tip`, the revision the mark, last
    /// seen at `standing`, is about to move to. Nothing is written where
    /// nothing is owed at it.
    ///
    /// What is owed at `standing` is kept, as the mark may never move, and
    /// so is what is owed at a later revision, which another writer is
    /// moving it to.
    pub(crate) async fn record<Env>(
        &self,
        standing: Option<Edition>,
        tip: &Revision,
        owes: Owes,
        env: &Env,
    ) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        while self.held(tip) != owes {
            let mut owed = self.0.cell.content().unwrap_or_default();
            owed.marks.retain(|owed| {
                owed.at != *tip && standing.is_none_or(|standing| owed.at.edition >= standing)
            });
            if !owes.is_empty() {
                owed.marks.push(OwedAt {
                    at: tip.clone(),
                    owes: owes.clone(),
                });
            }
            match self.0.cell.publish(owed).perform(env).await {
                Ok(()) => {}
                Err(PublishError::VersionMismatch { .. }) => {
                    if !self.resolve(env).await? {
                        break;
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        let clear = owes.is_empty().then(|| tip.tree.clone());
        self.0.clear.set(clear);
        Ok(())
    }
}
