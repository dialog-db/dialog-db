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
//! A commit moves the head first and the mark after it. Another writer of the
//! replica that commits between the two, or the next one after a process that
//! ended there, finds a mark behind a head whose rules did run. So a commit
//! that woke a rule writes here, before it moves the head, what is owed at the
//! revision it is about to land, even where that is nothing: a head named here
//! is one the rules ran up to, wherever the mark stands. So does one that goes
//! on from such a head, whether or not it wakes a rule.
//!
//! An effect a commit on the branch alone installs has met no layer. That is
//! kept apart, in the `alone` cell, which only a commit that installs or saves
//! an effect reads: saved again through a stack, the effect runs over what the
//! branch alone did not show it. It is written before the head too: whoever
//! finds the head named does not run the effect again, and could not tell.
//!
//! The cell is replica-local, beside the mark. A release that does not know
//! it moves the mark and leaves it, so what it holds counts only for the
//! revision it names: at any other mark nothing is owed.

use std::sync::Arc;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;

use dialog_common::Blake3Hash;
use dialog_corpus::Entity;
use dialog_corpus::history::Edition;
use dialog_effects::memory::{Publish, Resolve};
use futures_util::TryFutureExt as _;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
use futures_util::future::try_join;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::reference::BranchReference;
use crate::placement::memory_layer;
use crate::{Cell, CommitError, PublishError, PullError, ResolveError, Revision, TreeReference};

/// What is owed at each mark a writer may leave the branch at.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Owed {
    #[serde(default)]
    marks: Vec<OwedAt>,
    /// Where the rules of an earlier release stopped here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inherited: Option<Inherited>,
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

#[cfg(test)]
impl Owed {
    /// Whether anything is owed at a mark it names.
    pub(crate) fn owes(&self) -> bool {
        self.marks.iter().any(|owed| !owed.owes.is_empty())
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
    /// The rules this replica took back while the ones of `behind` waited.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) withdrew: Vec<Withdrew>,
}

/// A rule this replica retracted itself, which wakes nothing, while others
/// waited. Once they run, what came since tells no more who retracted it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Withdrew {
    pub(crate) layer: Entity,
    pub(crate) rule: Entity,
    /// Whether the rule was installed again since. Where it is gone once more,
    /// a peer took it.
    pub(crate) back: bool,
}

impl Withdrew {
    /// Note in `withdrew` that this replica took `rule` of `layer` back.
    pub(crate) fn note(withdrew: &mut Vec<Self>, layer: Entity, rule: Entity) {
        withdrew.retain(|it| it.layer != layer || it.rule != rule);
        withdrew.push(Self {
            layer,
            rule,
            back: false,
        });
    }

    /// Note in `withdrew` that `rule` of `layer` was installed.
    pub(crate) fn returned(withdrew: &mut [Self], layer: &Entity, rule: &Entity) {
        for it in withdrew {
            it.back |= it.layer == *layer && it.rule == *rule;
        }
    }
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
    /// Those named as behind that lost a fact they are found by, where whether
    /// they hold another did not read here: they wait until that is known, and
    /// are gone where they hold none.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) leaving: BTreeSet<Entity>,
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
    /// What a read of theirs asked for and no store answered, where they wait
    /// for that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lacks: Option<Box<Lack>>,
}

/// What a rule waits for that no store answered.
///
/// It is kept so that a commit tells from the local store alone whether the
/// rule can run, and asks no remote for it: a sync does, beside its pull.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Lack {
    /// What was not held when a read of the rule asked for it.
    pub(crate) blocks: Vec<Missing>,
    /// What the rule reads, as the rule indexes name it: a commit that touches
    /// none of it leaves the rule waiting as it is.
    pub(crate) reads: BTreeSet<Entity>,
    /// Whether the last commit touched some of it, and the rule could not run
    /// there. A commit reads through the rules it withdraws, and what it takes
    /// back still arrives in it, so the rule is tried once more in the next.
    #[serde(default)]
    pub(crate) again: bool,
}

/// A block a layer names that was not held here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Missing {
    /// The layer whose tree names it.
    pub(crate) layer: Entity,
    pub(crate) block: Blake3Hash,
    /// Whether it is a value too large for its row, or else a block of the
    /// tree.
    pub(crate) value: bool,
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
            leaving: BTreeSet::new(),
        }
    }

    /// Add `rules`, which stand at `stand`.
    pub(crate) fn mark(&mut self, rules: BTreeSet<Entity>, stand: Stand) {
        self.mark_moved(rules, stand, BTreeSet::new(), None);
    }

    /// Add `rules`, which stand at `stand` and of which an upgrade moved
    /// `moved` since ([`Mark::moved`]), and which wait for what they lack
    /// ([`Mark::lacks`]).
    pub(crate) fn mark_moved(
        &mut self,
        rules: BTreeSet<Entity>,
        stand: Stand,
        moved: BTreeSet<Entity>,
        lacks: Option<Box<Lack>>,
    ) {
        if rules.is_empty() {
            return;
        }
        let alike = |mark: &&mut Mark| mark.stand == stand && mark.lacks == lacks;
        match self.marks.iter_mut().find(alike) {
            Some(mark) => {
                mark.rules.extend(rules);
                mark.moved.extend(moved);
            }
            None => self.marks.push(Mark {
                rules,
                stand,
                moved,
                lacks,
            }),
        }
    }

    /// Forget where `rules` stood.
    fn forget(&mut self, rules: &BTreeSet<Entity>) {
        self.level.retain(|rule| !rules.contains(rule));
        self.leaving.retain(|rule| !rules.contains(rule));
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
    fn postpone(
        &mut self,
        rule: Entity,
        stand: Stand,
        moved: BTreeSet<Entity>,
        lacks: Option<Box<Lack>>,
    ) {
        let rules = BTreeSet::from([rule]);
        self.forget(&rules);
        self.mark_moved(rules, stand, moved, lacks);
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
    /// The rules this replica took back while others waited ([`Withdrew`]).
    pub(crate) withdrew: Vec<Withdrew>,
    /// The rules the commit installed itself, which stand with the others.
    pub(crate) installed: BTreeSet<Entity>,
    /// The rules the commit withdrew, by the layer that held them: they are owed
    /// nothing any more ([`restart`](Self::restart)), here and in the commit it
    /// follows in a batch.
    pub(crate) withdrawn: Vec<(Entity, BTreeSet<Entity>)>,
    /// Whether what the commit writes or what arrived before it touched a
    /// rule, or it goes on from a head named ahead of the mark
    /// ([`OwedCell::goes_on`]): any other leaves nothing that could fire
    /// twice.
    pub(crate) woke: bool,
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
    /// What installs `installed` on the branch alone and nothing else.
    pub(crate) fn installing(installed: BTreeSet<Entity>) -> Self {
        let met = BTreeSet::new();
        Self { installed, met }
    }

    /// Do what `next` does after this.
    pub(crate) fn extend(&mut self, next: Self) {
        self.met.retain(|rule| !next.installed.contains(rule));
        self.installed.retain(|rule| !next.met.contains(rule));
        self.installed.extend(next.installed);
        self.met.extend(next.met);
    }
}

impl Outstanding {
    /// Whether rules stand at an earlier mark than the others.
    pub(crate) fn waits(&self) -> bool {
        !self.behind.is_empty()
    }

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

    /// Forget what the rules of `withdrawn` were left owed.
    pub(crate) fn withdraw(&mut self, withdrawn: Vec<(Entity, BTreeSet<Entity>)>) {
        for (layer, rules) in &withdrawn {
            self.restart(layer, rules);
        }
        self.withdrawn.extend(withdrawn);
    }

    /// The rules of the primary named as behind that may have left
    /// ([`Behind::leaving`]).
    pub(crate) fn leaving(&self) -> BTreeSet<Entity> {
        let own = memory_layer();
        let own = self.behind.iter().filter(|it| it.behind.layer == own);
        own.flat_map(|it| it.behind.leaving.iter().cloned())
            .collect()
    }

    /// Say of `rule` of the primary, named as behind, whether it may have left
    /// ([`Behind::leaving`]).
    pub(crate) fn may_leave(&mut self, rule: &Entity, may: bool) {
        let own = memory_layer();
        let own = self.behind.iter_mut().filter(|it| it.behind.layer == own);
        for lagging in own {
            match may {
                true => lagging.behind.leaving.insert(rule.clone()),
                false => lagging.behind.leaving.remove(rule),
            };
        }
    }

    /// The mark of the primary's that names `rule`, one that did not run.
    pub(crate) fn mark_of(&self, rule: &Entity) -> Option<&Mark> {
        let own = memory_layer();
        let own = self.behind.iter().filter(|it| it.behind.layer == own);
        let mut marks = own.flat_map(|it| &it.behind.marks);
        marks.find(|mark| mark.rules.contains(rule))
    }

    /// Leave `rule` of `layer`, whose firing met a layer that does not read,
    /// at `stand`, where it stood before the commit, with what an upgrade
    /// `moved` since ([`Mark::moved`]) and what it `lacks` ([`Mark::lacks`]).
    pub(crate) fn postpone(
        &mut self,
        layer: &Entity,
        rule: &Entity,
        stand: &Stand,
        moved: &BTreeSet<Entity>,
        lacks: &Option<Box<Lack>>,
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
            .postpone(rule.clone(), stand.clone(), moved.clone(), lacks.clone());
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
        // Where none waits, what came before the mark is asked for no more.
        let mut withdrew = self.withdrew;
        if behind.is_empty() {
            withdrew.clear();
        }
        Owes {
            layers: now.owed,
            behind,
            moved,
            withdrew,
        }
    }
}

/// Why the mark, or the cell beside it, could not be read or written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum MarkError {
    #[error(transparent)]
    Resolve(#[from] ResolveError),
    #[error(transparent)]
    Publish(#[from] PublishError),
}

impl From<MarkError> for CommitError {
    fn from(error: MarkError) -> Self {
        match error {
            MarkError::Resolve(error) => error.into(),
            MarkError::Publish(error) => error.into(),
        }
    }
}

impl From<MarkError> for PullError {
    fn from(error: MarkError) -> Self {
        match error {
            MarkError::Resolve(error) => error.into(),
            MarkError::Publish(error) => error.into(),
        }
    }
}

/// What naming a head is waited for by.
#[cfg(not(target_arch = "wasm32"))]
type Naming<'a> = BoxFuture<'a, Result<(), CommitError>>;
#[cfg(target_arch = "wasm32")]
type Naming<'a> = LocalBoxFuture<'a, Result<(), CommitError>>;

/// What names a head before it stands: the cell of a branch, by an env that
/// writes it, which one that mints a commit need not be.
pub(crate) trait NameHead: ConditionalSync {
    /// Say that the rules owe `owes` at `tip`, even where that is nothing if
    /// `woke`, and that `installed` are effects that met no layer.
    fn name(
        &self,
        tip: Revision,
        owes: Owes,
        woke: bool,
        installed: BTreeSet<Entity>,
    ) -> Naming<'_>;
}

/// The cell `owed` beside `mark`, written through `env`.
pub(crate) struct CellBeside<'a, Env> {
    pub(crate) owed: &'a OwedCell,
    pub(crate) mark: &'a Cell<Revision>,
    /// The tree of the head the commit builds on.
    pub(crate) base: Option<TreeReference>,
    pub(crate) env: &'a Env,
}

impl<Env> NameHead for CellBeside<'_, Env>
where
    Env: Provider<Publish> + Provider<Resolve> + ConditionalSync,
{
    fn name(
        &self,
        tip: Revision,
        owes: Owes,
        woke: bool,
        installed: BTreeSet<Entity>,
    ) -> Naming<'_> {
        Box::pin(async move {
            let mark = self.mark.content();
            let inherited = Inherited::before(mark.as_ref(), self.base.as_ref());
            let standing = mark.map(|mark| mark.edition);
            let named = self
                .owed
                .record(standing, &tip, owes, woke, inherited, self.env);
            let noted = self.owed.note(Alone::installing(installed), self.env);
            try_join(named.map_err(CommitError::from), noted).await?;
            Ok(())
        })
    }
}

/// What a commit that woke or installed a rule writes beside its blocks.
pub(crate) struct Before<'a> {
    pub(crate) names: &'a dyn NameHead,
    pub(crate) owing: Outstanding,
    /// The layers the commit wrote into, and the tree of each.
    pub(crate) wrote: Vec<(Entity, TreeReference)>,
}

impl Before<'_> {
    /// Name `tip`, the revision the commit mints.
    pub(crate) async fn write(self, tip: Revision) -> Result<(), CommitError> {
        let Self {
            names,
            mut owing,
            wrote,
        } = self;
        let woke = owing.woke;
        let installed = take(&mut owing.alone.installed);
        let owes = owing.after(&tip, |layer| {
            let wrote = wrote.iter().find(|(written, _)| written == layer);
            wrote.map(|(_, tree)| tree.clone())
        });
        names.name(tip, owes, woke, installed).await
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
pub(crate) struct Clear(Arc<RwLock<Known>>);

/// What [`Clear`] keeps.
#[derive(Debug, Default)]
struct Known {
    clear: Option<TreeReference>,
    /// The tree of the last head the cell is known not to name. What names a
    /// head is written before it, so that stays so.
    unnamed: Option<TreeReference>,
    /// The rules the bodies of an earlier release in one tree move to, each
    /// with the entities that hold them there. The tree does not change, so it
    /// is read once.
    moves: Option<(TreeReference, Moves)>,
}

/// The rules that bodies of an earlier release move to, each with the entities
/// that hold them.
type Moves = Arc<BTreeMap<Entity, BTreeSet<Entity>>>;

impl Clear {
    /// Whether nothing is known to be owed at the mark of tree `mark`.
    fn at(&self, mark: &TreeReference) -> bool {
        self.0.read().clear.as_ref() == Some(mark)
    }

    fn set(&self, mark: Option<TreeReference>) {
        self.0.write().clear = mark;
    }

    /// Whether the cell is known not to name the head of tree `head`.
    fn unnamed(&self, head: &TreeReference) -> bool {
        self.0.read().unnamed.as_ref() == Some(head)
    }

    fn pass(&self, head: TreeReference) {
        self.0.write().unnamed = Some(head);
    }

    /// What the bodies of `tree` move to, where it was read.
    pub(crate) fn moves(&self, tree: &TreeReference) -> Option<Moves> {
        let known = self.0.read();
        let (at, moves) = known.moves.as_ref()?;
        (at == tree).then(|| moves.clone())
    }

    pub(crate) fn set_moves(&self, tree: TreeReference, moves: Moves) {
        self.0.write().moves = Some((tree, moves));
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
            if did.installed.is_empty() && did.met.is_empty() {
                return Ok(());
            }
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
    async fn at<Env>(&self, mark: &Revision, env: &Env) -> Result<Owes, MarkError>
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
    /// together: `None` where the rules never ran. Where the mark is behind
    /// `head` and the commit that landed `head` ran the rules up to it, it is
    /// `head`, and what that commit left owed.
    ///
    /// What is owed at a mark is written before the mark moves to it, so
    /// the two read at once agree only where the mark is the one this
    /// handle knew before. Where another writer moved it, what is owed is
    /// read again.
    pub(crate) async fn beside<Env>(
        &self,
        mark: &Cell<Revision>,
        head: Option<&Revision>,
        env: &Env,
    ) -> Result<Option<(Revision, Owes)>, MarkError>
    where
        Env: Provider<Resolve> + ConditionalSync,
    {
        let known = mark.read(|mark| mark.tree.clone());
        let ahead = |mark: Option<&TreeReference>| {
            head.filter(|head| {
                mark.is_none_or(|mark| *mark != head.tree) && !self.0.clear.unnamed(&head.tree)
            })
        };
        let clear = known
            .as_ref()
            .is_some_and(|known| self.0.clear.at(known) && ahead(Some(known)).is_none());
        let standing = async {
            mark.resolve().perform(env).await?;
            Ok::<_, MarkError>(())
        };
        let owed = async {
            match clear || known.is_none() {
                true => Ok(false),
                false => self.resolve(env).await,
            }
        };
        let ((), mut read) = try_join(standing, owed).await?;
        let at = mark.content();
        let mut since = false;
        if let Some(head) = ahead(at.as_ref().map(|at| &at.tree)) {
            // What names the head was written before the head, so any read of
            // the cell since the head was read finds it.
            if !read {
                read = self.resolve(env).await?;
                since = true;
            }
            if read && let Some(owed) = self.named(head) {
                return Ok(Some((head.clone(), owed)));
            }
            if read {
                self.0.clear.pass(head.tree.clone());
            }
        }
        let Some(at) = at else {
            return Ok(None);
        };
        if !since && known.as_ref() != Some(&at.tree) {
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

    /// Move `mark` to `head`, where it is behind and the commit that landed
    /// `head` ran the rules up to it. Asked before `head` is built on by what
    /// runs no rules, a pull or a raw commit: the cell names no head after
    /// that one, and what the rules ran over would be told from the mark
    /// alone.
    pub(crate) async fn settle<Env>(
        &self,
        mark: &Cell<Revision>,
        head: Option<&Revision>,
        env: &Env,
    ) -> Result<(), MarkError>
    where
        Env: Provider<Resolve> + Provider<Publish> + ConditionalSync,
    {
        let Some(head) = head.filter(|head| !self.0.clear.unnamed(&head.tree)) else {
            return Ok(());
        };
        if mark.read(|mark| mark.tree == head.tree) == Some(true) {
            return Ok(());
        }
        match self.beside(mark, Some(head), env).await? {
            Some((at, _)) if at == *head => {}
            _ => return Ok(()),
        }
        // At the head already, or past it: this handle read a head others
        // have gone on from since, and the mark went with them.
        if mark.read(|mark| mark.edition >= head.edition) == Some(true) {
            return Ok(());
        }
        // Lost to another writer, the mark is where that one left it.
        match mark.publish(head.clone()).perform(env).await {
            Ok(()) | Err(PublishError::VersionMismatch { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Note that no rules ran for the commit or pull that landed `head`, so
    /// that nobody looks for it here.
    pub(crate) fn pass(&self, head: &Revision) {
        self.0.clear.pass(head.tree.clone());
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
    async fn resolve<Env>(&self, env: &Env) -> Result<bool, MarkError>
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
        self.named(mark).unwrap_or_default()
    }

    /// What the cell says is owed at `mark`, where it names it.
    fn named(&self, mark: &Revision) -> Option<Owes> {
        self.naming(mark, Owes::clone)
    }

    /// `read` of what the cell says is owed at `mark`, where it names it.
    fn naming<R>(&self, mark: &Revision, read: impl FnOnce(&Owes) -> R) -> Option<R> {
        let named = self.0.cell.read(|owed| {
            let named = owed.marks.iter().find(|owed| owed.at == *mark);
            named.map(|owed| read(&owed.owes))
        });
        named.flatten()
    }

    /// Whether `mark`, as last read, is behind a `head` the cell names. A
    /// commit that goes on from one names its own, though it wakes no rule:
    /// nobody finds the name of a head another stands on.
    pub(crate) fn goes_on(&self, mark: &Cell<Revision>, head: &Revision) -> bool {
        mark.read(|mark| mark.tree == head.tree) != Some(true)
            && self.naming(head, |_| ()).is_some()
    }

    /// Record that `owes` is owed at `tip`, the revision the mark, last
    /// seen at `standing`, is about to move to. Where nothing is owed at it,
    /// it is written only if `name` says so.
    ///
    /// What is owed at `standing` is kept, as the mark may never move, and
    /// so is what is owed at a later revision, which another writer is
    /// moving it to.
    ///
    /// `inherited` is written with it, where none is recorded: before the
    /// mark moves, and so before a head is named that it may be moved to.
    pub(crate) async fn record<Env>(
        &self,
        standing: Option<Edition>,
        tip: &Revision,
        owes: Owes,
        name: bool,
        inherited: Option<Inherited>,
        env: &Env,
    ) -> Result<(), MarkError>
    where
        Env: Provider<Publish> + Provider<Resolve>,
    {
        let name = name || !owes.is_empty();
        // Written unread it would be refused where another handle wrote it.
        let unread = (name || inherited.is_some()) && self.0.cell.read(|_| ()).is_none();
        let readable = !unread || self.resolve(env).await?;
        let due = || {
            let recorded = self.0.cell.read(|owed| owed.inherited.is_some());
            let names = || self.naming(tip, |named| *named != owes).unwrap_or(name);
            (inherited.is_some() && recorded != Some(true)) || names()
        };
        while readable && due() {
            let held = self.0.cell.read(|owed| {
                let kept = owed.marks.iter().filter(|owed| {
                    owed.at != *tip && standing.is_none_or(|standing| owed.at.edition >= standing)
                });
                (kept.cloned().collect(), owed.inherited.clone())
            });
            let (marks, recorded): (_, Option<Inherited>) = held.unwrap_or_default();
            let mut owed = Owed {
                marks,
                inherited: recorded.or_else(|| inherited.clone()),
            };
            if name {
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

    use super::{Behind, Debt, Inherited, Owed, Owes, Withdrew};
    use crate::placement::memory_layer;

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

    /// What is owed at a mark as a build before `withdrew` wrote and read it.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct OwesBefore {
        layers: Vec<Debt>,
        behind: Vec<Behind>,
    }

    /// What waits in a cell stored before the rules this replica took back were
    /// noted is read as it stands, with none noted, and a build that does not
    /// know them reads what waits in a cell stored with them.
    #[dialog_common::test]
    async fn it_reads_what_waits_stored_without_the_rules_taken_back() -> Result<()> {
        let layer = memory_layer();
        let behind = vec![Behind::level(layer.clone())];
        let layers = vec![Debt::new(layer.clone(), Vec::new())];
        let before = OwesBefore {
            layers: layers.clone(),
            behind: behind.clone(),
        };
        let (_, bytes) = CborEncoder.encode(&before).await?;
        let owes: Owes = CborEncoder.decode(&bytes).await?;
        assert_eq!((&owes.layers, &owes.behind), (&layers, &behind));
        assert!(owes.withdrew.is_empty());
        let (_, again) = CborEncoder.encode(&owes).await?;
        assert_eq!(again, bytes, "none noted, it is stored as it was");

        let mut owes = owes;
        Withdrew::note(&mut owes.withdrew, layer, "rule:x".parse()?);
        let (_, bytes) = CborEncoder.encode(&owes).await?;
        assert_eq!(CborEncoder.decode::<Owes>(&bytes).await?, owes);
        let before: OwesBefore = CborEncoder.decode(&bytes).await?;
        assert_eq!((before.layers, before.behind), (layers, behind));
        Ok(())
    }
}
