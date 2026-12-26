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
//! An effect may meet a layer that does not read though its own layer does,
//! the primary among them. The commit lands without that firing, and the
//! effect is left behind by its name, as those of an away layer are.
//!
//! An effect a commit on the branch alone installs has met no layer. That is
//! kept apart, in the `alone` cell, which only a commit that installs or saves
//! an effect reads: saved again through a stack, the effect runs over what the
//! branch alone did not show it.
//!
//! The cell is replica-local, beside the mark. A release that does not know
//! it moves the mark and leaves it, so what it holds counts only for the
//! revision it names: at any other mark nothing is owed.

use std::sync::Arc;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

use dialog_corpus::Entity;
use dialog_corpus::history::Edition;
use dialog_effects::memory::{Publish, Resolve};
use futures_util::future::try_join;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::placement::memory_layer;
use crate::{Cell, CommitError, PublishError, ResolveError, Revision, TreeReference};

/// What is owed at each mark a writer may leave the branch at.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Owed {
    #[serde(default)]
    marks: Vec<OwedAt>,
    /// Where the rules of an earlier release stopped here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inherited: Option<Inherited>,
}

#[cfg(test)]
impl Owed {
    /// Whether anything is owed at any mark.
    pub(crate) fn owes(&self) -> bool {
        !self.marks.is_empty()
    }
}

/// What this replica held when a release that reads this first ran its rules.
///
/// A rule an earlier release stored is inert until `Branch::upgrade_rules`
/// moves it, and the mark moves on meanwhile. What it had met is what the
/// replica held where the earlier release left the mark, or, where none was
/// left, what this release adopted as met. Written once a branch, before the
/// mark first moves, and never moved. A store without it is read as if the
/// rules stopped at the mark.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Inherited {
    /// The tree of the primary there: none where the branch held nothing.
    pub(crate) at: Option<TreeReference>,
}

impl Inherited {
    /// Where they stopped, for a commit built on the tree `base` that is
    /// about to move the mark `standing` on: there, or, where no rule ever
    /// ran here, at `base`, which this release adopts as met.
    ///
    /// None where this release wrote the mark, and so has recorded it. A
    /// mark it wrote at a head an earlier release minted does not tell, and
    /// the cell is asked.
    pub(crate) fn before(
        standing: Option<&Revision>,
        base: Option<&TreeReference>,
    ) -> Option<Self> {
        let at = match standing {
            Some(mark) if !matches!(mark.format.level(), Ok(0)) => return None,
            Some(mark) => Some(&mark.tree),
            None => base,
        };
        Some(Self { at: at.cloned() })
    }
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
    /// What rules an upgrade moved are owed beside: they were inert while the
    /// others ran over it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) moved: Vec<Late>,
}

impl Owes {
    pub(crate) fn is_empty(&self) -> bool {
        self.layers.is_empty() && self.behind.is_empty() && self.moved.is_empty()
    }
}

/// Rules of the primary that an upgrade moved, which stand at the mark with
/// the others but for some layers: `owed` tells of each over which trees of it
/// they ran. Of any other layer they are owed what the others are.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Late {
    pub(crate) rules: BTreeSet<Entity>,
    pub(crate) owed: Vec<Debt>,
}

impl Late {
    /// What they are owed in all, where the others are owed `layers`.
    pub(crate) fn with(&self, layers: &[Debt]) -> Vec<Debt> {
        let own = |debt: &&Debt| self.owed.iter().any(|own| own.layer == debt.layer);
        let others = layers.iter().filter(|debt| !own(debt));
        self.owed.iter().chain(others).cloned().collect()
    }
}

/// Where the rules of a layer stand that did not all run with the others.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Behind {
    pub(crate) layer: Entity,
    /// Rules of it known by name, by the mark they last ran at.
    pub(crate) marks: Vec<Mark>,
    /// Those that ran with the others.
    pub(crate) level: BTreeSet<Entity>,
    /// Where every rule of it not named here stands: with the others where
    /// there is none. A layer that does not read holds rules nobody can name.
    pub(crate) rest: Option<Stand>,
}

/// Rules that last ran at one mark.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Mark {
    pub(crate) rules: BTreeSet<Entity>,
    pub(crate) stand: Stand,
    /// The rules among them an upgrade moved after that mark, and the
    /// entities they left. They had met what stood there, under those, so
    /// their own rows since install nothing.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) moved: BTreeSet<Entity>,
}

/// A mark some rules last ran at, and what they were owed then.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Stand {
    pub(crate) at: Revision,
    pub(crate) owed: Vec<Debt>,
}

impl Behind {
    /// A layer whose rules all stand with the others.
    pub(crate) fn level(layer: Entity) -> Self {
        Self {
            layer,
            marks: Vec::new(),
            level: BTreeSet::new(),
            rest: None,
        }
    }

    /// Add `rules`, which stand at `stand`.
    pub(crate) fn mark(&mut self, rules: BTreeSet<Entity>, stand: Stand) {
        self.mark_moved(rules, stand, BTreeSet::new());
    }

    /// Add `rules`, which stand at `stand` and of which an upgrade moved
    /// `moved` since ([`Mark::moved`]).
    pub(crate) fn mark_moved(
        &mut self,
        rules: BTreeSet<Entity>,
        stand: Stand,
        moved: BTreeSet<Entity>,
    ) {
        if rules.is_empty() {
            return;
        }
        match self.marks.iter_mut().find(|mark| mark.stand == stand) {
            Some(mark) => {
                mark.rules.extend(rules);
                mark.moved.extend(moved);
            }
            None => self.marks.push(Mark {
                rules,
                stand,
                moved,
            }),
        }
    }

    /// Forget where `rules` stood.
    fn forget(&mut self, rules: &BTreeSet<Entity>) {
        self.level.retain(|rule| !rules.contains(rule));
        for mark in &mut self.marks {
            mark.rules.retain(|rule| !rules.contains(rule));
            mark.moved.retain(|rule| !rules.contains(rule));
        }
        self.marks.retain(|mark| !mark.rules.is_empty());
    }

    /// Take the rules that stand at `now`, where the others do, as level with
    /// them.
    pub(crate) fn settle(&mut self, now: &Stand) {
        self.rest.take_if(|rest| rest == now);
        for mark in take(&mut self.marks) {
            match mark.stand == *now {
                true => self.level.extend(mark.rules),
                false => self.marks.push(mark),
            }
        }
    }

    /// The layer once the others leave the mark `now` and none of its rules
    /// do.
    pub(crate) fn stays(mut self, now: &Stand) -> Self {
        let level = take(&mut self.level);
        match self.rest {
            None => self.rest = Some(now.clone()),
            Some(_) => self.mark(level, now.clone()),
        }
        self
    }

    /// The rules named as behind, which a commit that leaves them there does
    /// not run.
    pub(crate) fn asleep(&self) -> Asleep {
        let rules = self
            .marks
            .iter()
            .flat_map(|mark| mark.rules.iter().cloned());
        Asleep {
            layer: self.layer.clone(),
            rules: Some(rules.collect()),
        }
    }

    /// Put `rule` alone at `stand`, wherever it stood.
    fn postpone(&mut self, rule: Entity, stand: Stand, moved: BTreeSet<Entity>) {
        let rules = BTreeSet::from([rule]);
        self.forget(&rules);
        self.mark_moved(rules, stand, moved);
    }

    /// Whether `rule` is named.
    pub(crate) fn names(&self, rule: &Entity) -> bool {
        self.level.contains(rule) || self.marks.iter().any(|mark| mark.rules.contains(rule))
    }
}

/// The rules of a layer that do not run with the others: every one where
/// `rules` is `None`.
#[derive(Debug, Clone)]
pub(crate) struct Asleep {
    pub(crate) layer: Entity,
    pub(crate) rules: Option<BTreeSet<Entity>>,
}

impl Asleep {
    /// Whether `rule` of `layer` is one.
    pub(crate) fn holds(&self, layer: &Entity, rule: &Entity) -> bool {
        self.layer == *layer && self.rules.as_ref().is_none_or(|rules| rules.contains(rule))
    }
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
    /// `debt`, which a commit that reads no layer leaves as it is.
    pub(crate) fn still(debt: Debt) -> Self {
        Self {
            debt,
            caught_up: false,
            stands: Vec::new(),
        }
    }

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

/// Where a commit leaves the rules of a layer that do not all stand with the
/// others.
#[derive(Debug, Clone)]
pub(crate) struct Lagging {
    /// Those that did not run, and those that ran with the others.
    pub(crate) behind: Behind,
    /// Those that caught up in turns of their own, by what each is left owed.
    pub(crate) ran: Vec<(BTreeSet<Entity>, Vec<Owing>)>,
    /// Those the commit does not run though it reads them.
    pub(crate) asleep: Option<Asleep>,
}

/// What a commit's induction leaves owed, before the commit's own writes are
/// minted.
#[derive(Debug, Clone, Default)]
pub(crate) struct Outstanding {
    pub(crate) layers: Vec<Owing>,
    pub(crate) behind: Vec<Lagging>,
    /// The rules an upgrade moved, by what each is left owed beside the
    /// others ([`Late`]).
    pub(crate) moved: Vec<(BTreeSet<Entity>, Vec<Owing>)>,
    /// The rules the commit installed itself, which stand with the others.
    pub(crate) installed: BTreeSet<Entity>,
    pub(crate) alone: Alone,
}

/// What a commit does to the effects known to have met no layer.
#[derive(Debug, Clone, Default)]
pub(crate) struct Alone {
    /// Those it installs on the branch alone.
    pub(crate) installed: BTreeSet<Entity>,
    /// Those it runs, or installs, through a stack.
    pub(crate) met: BTreeSet<Entity>,
}

impl Alone {
    /// Do what `next` does after this.
    pub(crate) fn extend(&mut self, next: Self) {
        self.met.retain(|rule| !next.installed.contains(rule));
        self.installed.retain(|rule| !next.met.contains(rule));
        self.installed.extend(next.installed);
        self.met.extend(next.met);
    }
}

impl Outstanding {
    /// The rules that do not run in this commit.
    pub(crate) fn asleep(&self) -> Vec<Asleep> {
        let asleep = self.behind.iter().filter_map(|it| it.asleep.clone());
        asleep.collect()
    }

    /// Forget what `rules` of `layer` were left owed: they start anew.
    pub(crate) fn restart(&mut self, layer: &Entity, rules: &BTreeSet<Entity>) {
        let keep = |rule: &Entity| !rules.contains(rule);
        for (late, _) in &mut self.moved {
            late.retain(keep);
        }
        for lagging in self
            .behind
            .iter_mut()
            .filter(|it| it.behind.layer == *layer)
        {
            for (ran, _) in &mut lagging.ran {
                ran.retain(keep);
            }
            lagging.ran.retain(|(ran, _)| !ran.is_empty());
            lagging.behind.forget(rules);
            if let Some(Asleep {
                rules: Some(asleep),
                ..
            }) = &mut lagging.asleep
            {
                asleep.retain(keep);
            }
        }
    }

    /// Leave `rule` of `layer`, whose firing met a layer that does not read,
    /// at `stand`, where it stood before the commit, with what an upgrade
    /// `moved` since ([`Mark::moved`]).
    pub(crate) fn postpone(
        &mut self,
        layer: &Entity,
        rule: &Entity,
        stand: &Stand,
        moved: &BTreeSet<Entity>,
    ) {
        if *layer == memory_layer() {
            // Where it stands now tells what it is owed of every layer.
            for (late, _) in &mut self.moved {
                late.remove(rule);
            }
        }
        let at = match self.behind.iter().position(|it| it.behind.layer == *layer) {
            Some(at) => at,
            None => {
                self.behind.push(Lagging {
                    behind: Behind::level(layer.clone()),
                    ran: Vec::new(),
                    asleep: None,
                });
                self.behind.len() - 1
            }
        };
        let lagging = &mut self.behind[at];
        for (rules, _) in &mut lagging.ran {
            rules.remove(rule);
        }
        lagging.ran.retain(|(rules, _)| !rules.is_empty());
        lagging
            .behind
            .postpone(rule.clone(), stand.clone(), moved.clone());
        let asleep = lagging.asleep.get_or_insert_with(|| Asleep {
            layer: layer.clone(),
            rules: Some(BTreeSet::new()),
        });
        if let Some(rules) = &mut asleep.rules {
            rules.insert(rule.clone());
        }
    }

    /// What is owed once the commit left the branch at `tip`, and each layer
    /// it wrote into at the tree `wrote` answers.
    pub(crate) fn after(
        self,
        tip: &Revision,
        wrote: impl Fn(&Entity) -> Option<TreeReference>,
    ) -> Owes {
        let stand = |owing: Vec<Owing>| {
            let owed = owing.into_iter().map(|owing| {
                let wrote = wrote(&owing.debt.layer);
                owing.after(wrote)
            });
            Stand {
                at: tip.clone(),
                owed: owed.collect(),
            }
        };
        let now = stand(self.layers);
        let mut behind = Vec::new();
        for lagging in self.behind {
            let mut left = lagging.behind;
            for (rules, owing) in lagging.ran {
                left.mark(rules, stand(owing));
            }
            left.settle(&now);
            if left.rest.is_none() {
                // The rest stand with the others, and so need no name.
                left.level.clear();
                if left.marks.is_empty() {
                    continue;
                }
            } else if wrote(&left.layer).is_some() {
                let installed = self.installed.iter().filter(|rule| !left.names(rule));
                let installed: Vec<Entity> = installed.cloned().collect();
                left.level.extend(installed);
            }
            behind.push(left);
        }
        let moved = self.moved.into_iter().filter_map(|(rules, owing)| {
            let owed = stand(owing).owed;
            let late = !rules.is_empty() && !owed.is_empty() && owed != now.owed;
            late.then_some(Late { rules, owed })
        });
        let moved = moved.collect();
        Owes {
            layers: now.owed,
            behind,
            moved,
        }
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
    /// The effects installed on the branch alone and in no stack since.
    alone: Cell<BTreeSet<Entity>>,
}

/// The tree of the mark at which nothing is known to be owed, which spares
/// the next commit the read. A tree holds its own revision's record, so it
/// tells the mark, and costs no allocation to keep.
///
/// Every handle of a branch one environment opens shares it, so the first
/// commit of a handle opened again does not read the cell either.
#[derive(Debug, Clone, Default)]
pub(crate) struct Clear(Arc<RwLock<Option<TreeReference>>>, Arc<RwLock<Moves>>);

/// The rules the bodies of an earlier release in one tree move to, each with
/// the entities that hold them there. The tree does not change, so it is read
/// once.
type Moves = Option<(TreeReference, Arc<BTreeMap<Entity, BTreeSet<Entity>>>)>;

impl Clear {
    /// Whether nothing is known to be owed at the mark of tree `mark`.
    fn at(&self, mark: &TreeReference) -> bool {
        self.0.read().as_ref() == Some(mark)
    }

    fn set(&self, mark: Option<TreeReference>) {
        *self.0.write() = mark;
    }

    /// What the bodies of `tree` move to, where it was read.
    pub(crate) fn moves(
        &self,
        tree: &TreeReference,
    ) -> Option<Arc<BTreeMap<Entity, BTreeSet<Entity>>>> {
        let moves = self.1.read();
        let (at, moves) = moves.as_ref()?;
        (at == tree).then(|| moves.clone())
    }

    pub(crate) fn set_moves(
        &self,
        tree: TreeReference,
        moves: Arc<BTreeMap<Entity, BTreeSet<Entity>>>,
    ) {
        *self.1.write() = Some((tree, moves));
    }
}

impl OwedCell {
    pub(crate) fn of(branch: &BranchReference, clear: Clear) -> Self {
        Self(Arc::new(Held {
            cell: branch.cell("owed"),
            alone: branch.cell("alone"),
            clear,
        }))
    }

    /// What the handles of the branch share.
    pub(crate) fn clear(&self) -> Clear {
        self.0.clear.clone()
    }

    /// The effects installed on the branch alone and in no stack since:
    /// `None` where the cell is of no form this release reads, which may name
    /// any. It is left as it is, rather than fail a commit.
    pub(crate) async fn alone<Env>(
        &self,
        env: &Env,
    ) -> Result<Option<BTreeSet<Entity>>, CommitError>
    where
        Env: Provider<Resolve>,
    {
        match self.0.alone.resolve().perform(env).await {
            Ok(_) => Ok(Some(self.0.alone.content().unwrap_or_default())),
            Err(ResolveError::Decode(reason)) => {
                tracing::warn!(reason, "the effects that met no layer do not decode");
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Note what a commit does to those effects, `did`, which has read them.
    /// Nothing is written where that is nothing.
    pub(crate) async fn note<Env>(&self, did: Alone, env: &Env) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        loop {
            let held = self.0.alone.content().unwrap_or_default();
            let mut alone = held.clone();
            alone.retain(|rule| !did.met.contains(rule));
            alone.extend(did.installed.iter().cloned());
            if alone == held {
                return Ok(());
            }
            match self.0.alone.publish(alone).perform(env).await {
                Ok(()) => return Ok(()),
                Err(PublishError::VersionMismatch { .. }) => {
                    match self.0.alone.resolve().perform(env).await {
                        Ok(_) => {}
                        Err(ResolveError::Decode(_)) => return Ok(()),
                        Err(error) => return Err(error.into()),
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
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

    /// Where the rules of an earlier release stopped, where it is recorded.
    pub(crate) async fn inherited<Env>(&self, env: &Env) -> Result<Option<Inherited>, CommitError>
    where
        Env: Provider<Resolve>,
    {
        self.resolve(env).await?;
        Ok(self.0.cell.content().and_then(|owed| owed.inherited))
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

    /// Read what [`record`](Self::record) needs of the cell, before the head
    /// is published: a read that fails then fails a commit that has not
    /// landed. Gives `inherited` where it is to be recorded.
    ///
    /// A commit that owes nothing on a mark this release wrote reads
    /// nothing.
    pub(crate) async fn prepare<Env>(
        &self,
        inherited: Option<Inherited>,
        owes: &Owes,
        env: &Env,
    ) -> Result<Option<Inherited>, CommitError>
    where
        Env: Provider<Resolve>,
    {
        // A handle that knows that nothing is owed has not read the cell,
        // and a write needs it as it stands.
        let unread = !owes.is_empty() && self.0.cell.content().is_none();
        if inherited.is_none() && !unread {
            return Ok(None);
        }
        let read = self.resolve(env).await?;
        let held = self.0.cell.content();
        let recorded = held.is_some_and(|owed| owed.inherited.is_some());
        Ok(inherited.filter(|_| read && !recorded))
    }

    /// Record that `owes` is owed at `tip`, the revision the mark, last
    /// seen at `standing`, is about to move to. Nothing is written where
    /// nothing is owed at it.
    ///
    /// What is owed at `standing` is kept, as the mark may never move, and
    /// so is what is owed at a later revision, which another writer is
    /// moving it to.
    ///
    /// `inherited` is written with it, where none is recorded.
    pub(crate) async fn record<Env>(
        &self,
        standing: Option<Edition>,
        tip: &Revision,
        owes: Owes,
        inherited: Option<Inherited>,
        env: &Env,
    ) -> Result<(), CommitError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        loop {
            let mut owed = self.0.cell.content().unwrap_or_default();
            let recorded = inherited.is_none() || owed.inherited.is_some();
            if recorded && self.held(tip) == owes {
                break;
            }
            owed.inherited = owed.inherited.or_else(|| inherited.clone());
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

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;
    use dialog_storage::{CborEncoder, Encoder};
    use serde::{Deserialize, Serialize};

    use super::{Inherited, Owed};

    /// The cell as a build before `inherited` wrote and read it.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Before {
        marks: Vec<()>,
    }

    /// A cell stored before the field is read, and one stored with it is
    /// read by a build that does not know the field.
    #[dialog_common::test]
    async fn it_reads_a_cell_stored_without_the_inherited_place() -> Result<()> {
        let (_, bytes) = CborEncoder.encode(&Before { marks: vec![] }).await?;
        let owed: Owed = CborEncoder.decode(&bytes).await?;
        assert_eq!(owed, Owed::default());

        let owed = Owed {
            marks: Vec::new(),
            inherited: Some(Inherited { at: None }),
        };
        let (_, bytes) = CborEncoder.encode(&owed).await?;
        assert_eq!(CborEncoder.decode::<Owed>(&bytes).await?, owed);
        let before: Before = CborEncoder.decode(&bytes).await?;
        assert!(before.marks.is_empty());
        Ok(())
    }
}
