//! Commit-time induction: trigger-indexed dispatch of inductive rules.
//!
//! Runs as step 0 of a transaction commit
//! ([`TransactionCommit::perform`](super::TransactionCommit::perform)),
//! before the durable batch is applied. The commit's delta — durable
//! asserts, durable retracts, and dispatched transients alike — seeds a
//! round loop:
//!
//! 1. The round's stimulus yields the set of *touched attributes*; each
//!    probes the `dialog.rule/on` trigger index (against the transaction
//!    view, so rules installed in the same commit fire). Rules that
//!    don't watch a touched attribute are never loaded, planned, or
//!    evaluated — dispatch cost follows the delta, not the rule
//!    population. An effect, a rule written with a trigger
//!    (`dialog.rule/trigger`), is indexed by all it reads and fires on
//!    its trigger alone: a candidate whose trigger the round did not
//!    touch is passed over ([`trigger`]).
//! 2. Each candidate's body evaluates against the frozen round view
//!    (branch ⊕ durable changes ⊕ this round's transients). Sibling
//!    rules in a round read identical state.
//! 3. Bound heads emit facts by cardinality (`Replace` for one,
//!    `Assert` for many). A head cell landing in
//!    [`channel:`](crate::CHANNEL), the loopback, routes to the next
//!    round's stimulus and is never committed: one whose descriptor
//!    names `in: channel:`, and every cell naming no layer of a head
//!    concept carrying the `dialog.concept/transient` marker (a
//!    command). A durable head passes a novelty check (an instruction
//!    that leaves the view unchanged contributes nothing) and folds into
//!    the commit.
//! 4. The loop ends when a round produces no novelty and no
//!    transients, or errors after [`MAX_ROUNDS`] rounds — the runaway
//!    guard for self-feeding cascades.
//!
//! A candidate is evaluated *seeded* (the round's rows bound into the
//! premises that read them) or *in full*. A seed finds the matches a
//! row is part of: the row's value at the row's entity. So a candidate
//! premised on an attribute that changed *derivedly*, one a deductive
//! rule concludes from something the round touched, is evaluated in
//! full, written by a row of the round or not. The cases this covers:
//!
//! - A rule deriving an attribute from itself for another entity (an
//!   event mirroring another's kind): the row seeds the entity written,
//!   and the mirror is another entity.
//! - A rule deriving an attribute at the entity written but at another
//!   value (an alias added to a kind): the seed binds the value written.
//! - A rule deriving an attribute from another one (a kind from a tag):
//!   the row of the other attribute seeds nothing of a rule that reads
//!   only the derived one, at whatever entity.
//! - Chains: the closure follows rule after rule, so an attribute
//!   derived from one derived from what was written is derived too.
//! - A rule with several premises, one reading a touched attribute:
//!   whatever its other premises read, its conclusion changed derivedly.
//! - A deductive rule installed in the round: its conclusions are
//!   derived, whatever the round writes.
//! - A retraction touches its attribute as an assertion does, so what
//!   is derived from it is derived-touched alike.
//!
//! A candidate with a premise reading a touched attribute directly (an
//! attribute read, not a concept premise) is evaluated in full too: a
//! seed binds rows into concept premises only.
//!
//! For an effect only its trigger decides this, and an evaluation in full
//! writes only the matches whose trigger row the round touched
//! ([`trigger`]). An effect the round itself installs fires on what
//! already holds, as any rule does.
//!
//! A rule with no trigger writes only for the matches that come to hold in
//! the round ([`fire_new`], [`Emits::stood`]): what it wrote for a match that
//! goes on holding stands as a writer has since left it, edited or taken
//! back. One that a commit installs over facts writes for what holds already,
//! and is refused where a match goes on holding as it ends, as an effect is.
//! A state before that does not read sets the firing aside, as for an effect
//! on a derived relation: what it would have written cannot be told from what
//! it wrote before.
//!
//! A narrower test, firing in full only when a rule can derive for an
//! entity other than the one its touched premises read, is not sound:
//! the second and third cases above derive at the entity read and are
//! still missed by a seed. The full evaluation costs a scan of the
//! candidate's relation each round an attribute is both written and
//! derived from something touched.
//!
//! What is deliberately *not* here yet (see `notes/inductive-rules.md`):
//! the per-head trigger footprint and alpha-discrimination caches that
//! keep hot-attribute fan-out flat, and delta-restricted body
//! evaluation. A `retract!` head is here: its firing retracts what it
//! names (`Polarity::Retract`).

use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_search_tree::nodes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Change, Changes, DialogCorpusError, Entity, Fact, HeldValues, Instruction,
    Relation, Select, Selector, Standing, Statement, Undo, Value, ValueDataType,
};
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::Identify;
use dialog_effects::memory::Resolve;
use dialog_query::attribute::The;
use dialog_query::concept::query::Installed;
use dialog_query::error::TypeError;
use dialog_query::rule::inductive::Polarity;
use dialog_query::rule::statement::Reach;
use dialog_query::type_system::Type as Kind;
use dialog_query::unmade::Maker;
use dialog_query::{
    Any, Binding, ConceptDescriptor, ConceptQuery, DeductiveRule, Environment, EvaluationError,
    InductiveRule, Match, Planner, Premise, Proposition, Term, Type,
};
use futures_util::future::{self, Either, join, join_all, try_join, try_join_all, try_join3};
use futures_util::{FutureExt as _, StreamExt as _, TryStreamExt, stream};
use parking_lot::Mutex;

use super::batch::{self, beside};
use super::succession::{self, Derives, cells_ahead, replace};
use super::{DurableLayer, StackContext};
use crate::Ephemeral;
use crate::Moment;
use crate::placement::{
    channel_layer, is_channel, is_layer, memory_layer, session_layer, take_dispatched,
};
use crate::repository::archive::TreeEnv;
use crate::repository::branch::attributes::Declarations;
use crate::repository::branch::induction::{
    Asleep, Lack, Missed, Missing, Outstanding, Stand, Withdrew,
};
use crate::repository::branch::session::{Composite, QueryEnv, shared_metadata};
use crate::repository::source::View;
use crate::rules::error::{Derived, Held, set_aside_cell};
use crate::rules::error::{Hydrated, judge as judge_body};
use crate::rules::{
    TriggerFootprint, derives_attr, is_body, on_attr, reads_attr, source_attr, source_bodies,
    source_selector, sources_of, stored_source_selector, transient_attr,
};
use crate::stack::durable::{
    Durables, Lacked, Local, Unread, claims, corrupt, judge, read_failure,
};
use crate::stack::effect::invoked;
use crate::untyped::Untyped;
use crate::{CommitError, Entry, RemoteSite, Report, Revision, Staged};
use commanded::Commanded;
use dormancy::{Dormancy, revocations};
use held::HeldClaims;
pub(super) use lag::withdrew;
use lag::{Arrivals, Install, Turn};
pub(crate) use lag::{arrivals, awaits_migration, stored_before, unmigrated};
pub(crate) use ring::Withdrawn;
use ring::{Broken, Does, Firing as Turned, Firings, Link, Moved, Moves, Rests};
use std::fmt::Display;
use std::iter::{once, zip};
use std::mem::take;
use std::ops::Range;
use std::pin::pin;
use std::slice::from_ref;
use std::sync::{Arc, LazyLock};
use trigger::{
    Acted, Bound, Holding, Stimulus, Trigger, arrivals_undone, before, bound, come_to_hold,
    fire_lifted, fire_triggered, moved_matches, still_holds, triggered_matches,
};

/// What [`induce`] gives back: the transients the rules emitted, each
/// round's writes into layers (its tick), how many rounds ran, and what
/// a rule derived that was set aside rather than written, each the rule
/// and why ([`set_aside_derived`]), and what the rules asserted into the
/// durable layers ([`Held::durable`]), the layers they did not run over, and
/// the rules that were withdrawn.
pub(crate) type Induced = (
    Changes,
    Vec<Vec<(Entity, Changes)>>,
    u32,
    Vec<(Entity, String)>,
    Vec<Derived>,
    Outstanding,
    Withdrawn,
);

/// How [`induce`] ended.
pub(crate) enum Induction {
    /// The rounds ran.
    Ran(Box<Induced>),
    /// A rule was about to read what the commit's writes leave, and settling
    /// them changed what they are: nothing was fired, and the rounds start
    /// over from the settled writes and these transients. With the rules set
    /// aside in settling them.
    Settled(Changes, Vec<(Entity, String)>),
}

/// Round bound for the induction loop: a cascade still emitting
/// transients or novelty after this many rounds is taken not to settle, or
/// after twice as many as there are rules deriving, where that is more
/// ([`Firings::bound`]). One rule of each cycle that kept firing itself is set
/// aside, the one installed last, and the rounds run again without it; a rule
/// the commit installs itself fails the commit instead (the posture SQL
/// databases take with recursive trigger depth, for the writer who can act on
/// it).
pub(crate) const MAX_ROUNDS: u32 = 16;

/// What an induction reads beside the writes it reacts to.
#[derive(Clone, Copy)]
pub(crate) struct Reads<'a> {
    /// The layers, as the commit found them.
    pub(crate) composite: &'a Composite,
    /// The durable ones among them, each with the claims of its pointer:
    /// none on a branch alone.
    pub(crate) durables: &'a [DurableLayer],
    /// Whether the commit reads the layers of a stack, or is one on the
    /// branch alone, which reads none and leaves them owed.
    pub(crate) stacked: bool,
    /// What the stack knows of the durable ones: where a read of this commit
    /// finds that the tree of one does not read through, it says so there.
    pub(crate) state: Option<&'a Durables>,
    /// The layers whose rules an earlier link of the chain left behind.
    pub(crate) asleep: &'a [Asleep],
    /// The rules this replica took back while others waited.
    pub(crate) withdrew: &'a [Withdrew],
    /// What the commit declares, withdraws and revokes.
    pub(crate) declarations: &'a Declarations,
    /// The commands the commit's author sends, and what they write into other
    /// channels: not what those channels brought, nor the stack's own rows.
    pub(crate) sent: &'a Changes,
    /// Whether the commit writes rules the line holds in another form
    /// ([`Staged::restates`]).
    pub(crate) restates: bool,
    /// Where the commit names the rules it set aside for not settling, and
    /// those that left rows out for a value past a limit, if its author asked ([`Staged::report`]).
    pub(crate) report: Option<&'a Report>,
    /// What the rules run over beside the commit's own writes.
    pub(crate) firing: Firing<'a>,
}

/// What the rules of a commit run over beside its own writes.
#[derive(Clone, Copy, Default)]
pub(crate) enum Firing<'a> {
    /// What arrived since the mark: any commit but a migration's.
    #[default]
    Lag,
    /// Nothing, and not the commit's own writes: a link of a migration, whose
    /// rules run once it is whole ([`TransactionBatch::migrate`]).
    ///
    /// [`TransactionBatch::migrate`]: crate::TransactionBatch::migrate
    Held,
    /// These rows of the primary, which arrived before the migration whose last
    /// link this is.
    Over(&'a Run),
}

/// Rules by their entity, each with the effects that went as it came and that
/// wrote a relation it writes.
pub(crate) type Replacing = BTreeMap<Entity, Vec<InductiveRule>>;

/// What the last link of a migration runs its rules over, and what comes of it.
#[derive(Default)]
pub(crate) struct Run {
    pub(crate) rows: Vec<Instruction>,
    /// The effects that take the place of others, among those that run over
    /// all that holds.
    pub(crate) replaced: Replacing,
    /// Each rule that was set aside, and why.
    pub(crate) aside: Mutex<BTreeSet<(Entity, String)>>,
}

/// Whose rules a pass of the first round runs, and over what.
#[derive(Clone, Default)]
struct Pass {
    /// The rules of a layer that alone run; none where every layer's do.
    own: Option<Asleep>,
    /// Where the rules of `own` last ran.
    /// Boxed, as every commit carries this through its rounds.
    stand: Option<Box<Stand>>,
    /// The layers whose rules are not run here for being held by them.
    skip: Vec<Asleep>,
    stimulus: Stimulus,
    /// Where what arrived stands in `stimulus`.
    arrived: Range<usize>,
    /// The installs that left with it, as [`Arrivals::dated`].
    dated: Vec<Install>,
}

impl Pass {
    /// The rules of `filed` this pass runs. One that a layer outside `skip`
    /// holds too, or memory does, runs with that layer's.
    fn runs(
        &self,
        filed: BTreeMap<Entity, Named>,
        dispatch: &Dispatch<'_>,
        overlay: &OverlayTriggers,
    ) -> BTreeMap<Entity, Named> {
        if self.skip.is_empty() && self.own.is_none() {
            return filed;
        }
        let primary = memory_layer();
        let holders: Vec<Option<&Entity>> = dispatch.lines().map(|(holder, _)| holder).collect();
        let mut runs = BTreeMap::new();
        for (rule, named) in filed {
            // Saved again where it waits, it waits on.
            let saved = overlay.holders.get(&rule).into_iter().flatten();
            let mut saved = saved.map(|holder| holder.as_ref());
            let mut elsewhere = named.is_empty()
                || dispatch.held.sources.contains_key(&rule)
                || saved.any(|saved| {
                    !named.iter().any(|at| holders.get(*at) == Some(&saved))
                        || !self.names(saved.unwrap_or(&primary), &rule)
                });
            let mut owned = false;
            for holder in named.iter().filter_map(|at| holders.get(*at)) {
                let layer = holder.unwrap_or(&primary);
                elsewhere = elsewhere || !self.skips(layer, &rule);
                owned = owned || self.owns(layer, &rule);
            }
            let runs_here = match self.own {
                None => elsewhere,
                Some(_) => owned && !elsewhere,
            };
            if runs_here {
                runs.insert(rule, named);
            }
        }
        runs
    }

    /// The rules of `filed` that wait by name, and so are not run here.
    fn waiting(
        &self,
        filed: &BTreeMap<Entity, Named>,
        dispatch: &Dispatch<'_>,
        asleep: &[Asleep],
    ) -> BTreeMap<Entity, Named> {
        if self.own.is_some() || asleep.iter().all(|it| it.rules.is_none()) {
            return BTreeMap::new();
        }
        let primary = memory_layer();
        let holders: Vec<&Entity> = dispatch
            .lines()
            .map(|(holder, _)| holder.unwrap_or(&primary))
            .collect();
        let waits = |rule: &Entity, named: &Named| {
            !named.is_empty()
                && named.iter().all(|at| {
                    let layer = holders.get(*at);
                    layer.is_some_and(|layer| {
                        let mut named = asleep.iter().filter(|it| it.rules.is_some());
                        named.any(|it| it.holds(layer, rule))
                    })
                })
        };
        let waiting = filed.iter().filter(|(rule, named)| waits(rule, named));
        waiting
            .map(|(rule, named)| (rule.clone(), named.clone()))
            .collect()
    }

    /// Whether `rule`, saved into `layers` under `key`, was in force before
    /// the round, in a layer whose rules this pass runs or where it waits and
    /// is saved again: one of the lines `named`, which hold its body and file
    /// it there. A session layer counts for what is saved into itself alone: it
    /// is of one session, and a handle puts a rule there that never ran.
    fn held(
        &self,
        rule: &Entity,
        key: &Entity,
        layers: &BTreeSet<Entity>,
        named: &Named,
        dispatch: &Dispatch<'_>,
    ) -> bool {
        let primary = memory_layer();
        let mut holders = dispatch.lines().enumerate();
        let line = holders.any(|(at, (holder, _))| {
            let layer = holder.unwrap_or(&primary);
            named.contains(&at)
                && (!self.skips(layer, rule) || layers.contains(layer) && self.names(layer, rule))
        });
        line || dispatch.held.sources.contains_key(rule)
            && dispatch.held.on.get(key).is_some_and(|filed| {
                filed.iter().any(|(holder, held)| {
                    held == rule
                        && holder
                            .as_ref()
                            .is_some_and(|holder| layers.contains(holder))
                })
            })
    }

    /// Whether `rule` of `layer` waits by name, for this pass or in it.
    fn names(&self, layer: &Entity, rule: &Entity) -> bool {
        let mut named = self.skip.iter().chain(&self.own);
        named.any(|it| it.rules.is_some() && it.holds(layer, rule))
    }

    fn skips(&self, layer: &Entity, rule: &Entity) -> bool {
        self.skip.iter().any(|asleep| asleep.holds(layer, rule))
    }

    fn owns(&self, layer: &Entity, rule: &Entity) -> bool {
        self.own.as_ref().is_some_and(|own| own.holds(layer, rule))
    }

    /// Whether this pass runs `rule`, which the row at `at` of its stimulus
    /// installs in `layer`.
    fn installs(&self, at: usize, layer: &Entity, rule: &Entity) -> bool {
        let arrived = self.arrived.contains(&at);
        match self.own {
            Some(_) => arrived && self.owns(layer, rule),
            None => !arrived || !self.skips(layer, rule),
        }
    }
}

/// The writes an induction reacts to and adds to.
pub(crate) struct Writes<'w, 'a> {
    pub(crate) changes: &'w mut Changes,
    /// Those of them still left to the tree, to be settled before a rule
    /// reads what they leave.
    pub(crate) deferred: Option<&'w mut succession::Deferred<'a>>,
}

/// Run commit-time induction over `changes` + `transients`, folding
/// durable novelty into `changes`. Transients never enter `changes`;
/// they are visible to rule bodies for exactly one round, as rows of
/// [`channel:`](crate::CHANNEL). A write of `changes` or of `transients`
/// into `channel:` is a transient too.
///
/// Returns every transient a rule head emitted, across all rounds, the
/// writes each round's heads landed in a layer, one entry per round
/// that wrote one, in round order, and how many rounds ran: each round
/// is a tick, and a layer takes each tick's writes as an instant of its
/// own. The dispatched `transients` are not part of the first two. The
/// writes `transients` names for a layer are stimulus too, read as rows
/// of that layer. The layered writes stay in `changes` as well, merged,
/// which is how each round's view reads every earlier round's.
///
/// Through a stack (a composite holding the loopback), each command
/// entity a round's stimulus carries in `channel:` is marked as
/// invoked in that round: its `dialog.command/invoked` row, naming the
/// round, is a row of `channel:` beside the command's own for that one
/// round (see [`invoked`]), and is no emitted transient.
pub(crate) async fn induce<Env>(
    view: &View<'_>,
    reads: Reads<'_>,
    writes: Writes<'_, '_>,
    mut transients: Changes,
    layers: Option<Held<'_>>,
    env: &Env,
) -> Result<Induction, CommitError>
where
    Env: Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<Identify>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + Holds
        + ConditionalSync
        + 'static,
{
    let composite = reads.composite;
    let Writes {
        changes,
        deferred: mut unjudged,
    } = writes;
    let given = &reads;
    let reads_layers = reads.stacked;
    // A write into the loopback is a dispatch: it is this tick's
    // stimulus, read as a row of `channel:`, and lands nowhere.
    let dispatched = take_dispatched(&mut transients);
    transients.merge(dispatched);
    let dispatched = take_dispatched(changes);
    transients.merge(dispatched);
    let start = unjudged
        .as_ref()
        .filter(|unjudged| unjudged.is_open())
        .map(|_| transients.clone());

    // Transients never commit, so an asset among them would be dropped:
    // refuse the commit before anything is written instead.
    if transients.has_assets() {
        return Err(DialogCorpusError::AssetsUnsupported("a dispatched transient".into()).into());
    }
    // Through a stack, every command is marked in the round it is
    // stimulus of: the first, for the ones dispatched.
    let marks = composite.channels.contains(&channel_layer());
    if marks {
        let marked = invoked(&transients, 1);
        transients.merge(marked);
    }

    // Round 1 stimulus: everything the commit changes, plus the
    // watermark lag — facts that entered the branch since the last
    // inducing instant (a pull, a raw commit, a crash between publish
    // and induce). Every head advance is an instant; the lag is how a
    // missed one is caught up.
    //
    // The stimulus written into the primary or a session or memory layer
    // comes first, and what a channel carries after it: a rule body among
    // the first installs its rule, one among the rest is a channel's
    // data, which runs no rule (`installable` counts the first).
    if matches!(reads.firing, Firing::Held) {
        let owing = Outstanding::default();
        return Ok(Induction::Ran(Box::new((
            Changes::new(),
            Vec::new(),
            0,
            Vec::new(),
            Vec::new(),
            owing,
            Withdrawn::default(),
        ))));
    }
    let catches_up = matches!(reads.firing, Firing::Over(..));
    let went = |rule: &Entity| match reads.firing {
        Firing::Over(run) => run.replaced.get(rule).map_or(&[][..], Vec::as_slice),
        _ => &[],
    };
    let mut stimulus = Stimulus::default();
    stimulus.land(changes.clone().into_instructions());
    stimulus.land_layered(changes);
    // Where the arrivals stand in it: the state before the first round is
    // the branch with them undone (see `arrivals_undone`).
    let arrived = stimulus.rows.len();
    let Arrivals {
        rows,
        beside,
        rules,
        turns,
        mut owing,
        dated,
        stand,
    } = match reads.firing {
        Firing::Over(run) => Arrivals {
            rows: vec![(memory_layer(), run.rows.clone())],
            ..Arrivals::default()
        },
        _ => arrivals(view, reads, changes, false, env).await?,
    };
    if let Some((branch, head)) = view.branch().zip(view.revision()) {
        owing.woke |= branch.owed().goes_on(branch.induction_cell(), head);
    }
    // The layers whose rules do not run in this commit.
    let asleep = match reads.asleep.is_empty() {
        true => owing.asleep(),
        false => reads.asleep.to_vec(),
    };
    let mut skip = asleep.clone();
    skip.extend(turns.iter().map(|turn| turn.own.clone()));
    let mut behind: Vec<Pass> = Vec::new();
    for (at, turn) in turns.into_iter().enumerate() {
        let Turn {
            own,
            stand,
            rows,
            own_rows,
            dated,
        } = turn;
        let mut stimulus = stimulus.clone();
        // Before what arrived, as this commit's own writes are: a rule that
        // left here changes what derives for none.
        for (layer, rows) in own_rows {
            stimulus.land_in(layer, rows);
        }
        let arrived = stimulus.rows.len();
        for (layer, rows) in rows {
            stimulus.land_in(layer, rows);
        }
        let arrived = arrived..stimulus.rows.len();
        stimulus.dispatch(&transients);
        if stimulus.is_empty() {
            continue;
        }
        let mut skip = skip.clone();
        // A rule an earlier turn's layer holds ran with it.
        skip.drain(asleep.len()..asleep.len() + at);
        behind.push(Pass {
            own: Some(own),
            stand: Some(Box::new(stand)),
            skip,
            stimulus,
            arrived,
            dated,
        });
    }
    for (layer, rows) in rows {
        stimulus.land_in(layer, rows);
    }
    let arrived = arrived..stimulus.rows.len();
    // A layer two replicas moved is read here at every claim of it, so what
    // each brings fires once, with what the other holds, before a merge
    // makes one tree of them.
    let beside = (!beside.is_empty()).then(|| {
        let mut read = composite.clone();
        read.names.resize(read.sources.len(), None);
        for (layer, source) in beside {
            read.sources.push(source);
            read.names.push(Some(layer));
        }
        Box::new(read)
    });
    let composite = beside.as_deref().unwrap_or(composite);
    stimulus.dispatch(&transients);
    let mut induced = Changes::new();
    let mut ticks = Vec::new();
    let mut aside: Vec<(Entity, String)> = Vec::new();
    // What the rules left out for a value past a limit, for the commit's
    // report.
    let mut outgrown: Vec<Entry> = Vec::new();
    let mut asserted: Vec<Derived> = Vec::new();
    let mut every = Pass {
        own: None,
        stand: stand.map(Box::new),
        skip,
        stimulus,
        arrived,
        dated,
    };
    if every.stimulus.is_empty() && behind.is_empty() {
        return Ok(Induction::Ran(Box::new((
            induced,
            ticks,
            0,
            aside,
            asserted,
            owing,
            Withdrawn::default(),
        ))));
    }
    // What a run that does not settle starts again from: the first
    // round's stimulus and transients, kept once a first round derived
    // something and so before a second round runs (a run of one round
    // settled, and most commits fire no rule), and the commit's own
    // writes, which every round's fold notes what it replaced of, so a
    // start again undoes the folds instead of the commit's writes being
    // copied up front.
    let mut first: Option<Box<FirstRound>> = None;
    let mut folded = Undo::default();
    // Rules whose firings did not settle within `MAX_ROUNDS`: they fire
    // no more in this commit, and each is reported once.
    let mut unsettled: BTreeSet<Entity> = BTreeSet::new();
    let mut unsettled_reasons: Vec<(Entity, String)> = Vec::new();
    // Rules whose firing met a layer that does not read, each with the layers
    // that hold it and where it stood: they do not fire in this commit, and
    // run over what it wrote once the layer reads.
    let mut postponed: BTreeMap<Entity, Postponed> = BTreeMap::new();
    // The rules this commit installs itself: its writer is there to be told
    // that one cannot run, so none of them waits.
    let mut installing: BTreeSet<Entity> = BTreeSet::new();
    // Whether one that waits fired in an earlier round, so the rounds run again
    // without it: what it derived there it would derive a second time later.
    let mut rerun = false;

    // Committed trigger structures, resolved once per induction: the
    // footprint (which `on:` keys exist at all — the O(1) gate) and
    // the head it was scanned at, which keys every committed-slice
    // cache lookup below. The overlay slice is never head-cached; it
    // is re-scanned each round (cheap, in-memory) so rules installed
    // by this very commit — or by a rule during induction — fire.
    // Rules run from the primary, the durable layers and the session
    // layers, and from no channel: each durable layer's committed tree
    // is dispatched as the primary's is, and what the session layers
    // hold is scanned once here.
    let dispatch = match rules {
        Some(dispatch) => dispatch,
        None => Dispatch::over(view.clone(), composite, env).await?,
    };
    // Which effects sleep, their triggers revoked: read once a trigger,
    // and only for a rule that has one.
    let mut dormancy = Dormancy::new(reads.declarations);

    // The identity is resolved once: it only feeds the schema-metadata
    // overlay of the round view, which does not change across rounds.
    let operator = Identify.perform(env).await?;

    // This round's transient facts, the rows of `channel:`. Round 1
    // sees the dispatched commands; round N+1 sees only the transients
    // round N emitted — a transient lives for exactly one round. Their
    // writes into other layers (a session's revision rows) are read as
    // those layers.
    let mut transient_overlay = transients;

    let mut round: u32 = 0;
    // The rules whose firing derived something in this run, each with the
    // round it last did: what a cycle that does not settle is made of.
    let mut firings = Firings::default();
    // The rules the commit, or what arrived before it, withdraws.
    let mut gone = Withdrawn::default();
    // What the round before this one read, and how many of its staged
    // layers after the first two are writes that land: the state before
    // this round is it without that round's transients. `None` in the
    // first round, which starts from the head without what arrived.
    // Boxed, as few commits run a second round.
    let mut previous: Option<(Box<QueryEnv<'_>>, usize)> = None;
    // What a read for a rule's firing answered. Where it met a layer that does
    // not read, the rule waits for the layer if it may, and the round goes on.
    macro_rules! or_later {
        ($rounds:lifetime, $answer:expr, $rule:expr, $postponable:expr) => {
            match $answer {
                Ok(answer) => answer,
                Err(error) => {
                    let Some(mut waits) = $postponable() else {
                        return Err(error);
                    };
                    // The first read to meet a block that a layer's tree
                    // lacks does not name the layer: the tree read wherever
                    // the stack reads it itself.
                    // Boxed, so a commit whose reads succeed does not carry it.
                    let lacks = lacking(given, &error, Some(&mut owing.missed), crate::erased(env));
                    let lacks = Box::pin(lacks).await;
                    if lacks.is_none() && !is_unread(&error) {
                        return Err(error);
                    }
                    waits.lacks = lacks.map(|missing| {
                        Box::new(Lack {
                            blocks: vec![missing],
                            reads: take(&mut waits.reads),
                            again: false,
                        })
                    });
                    tracing::warn!(
                        rule = %$rule,
                        %error,
                        "an effect met a layer that does not read, and fires once it does"
                    );
                    postponed.insert($rule, waits);
                    if round > 1 {
                        rerun = true;
                        continue $rounds;
                    }
                    continue;
                }
            }
        };
    }

    // The matches each effect acted on, in any round.
    let mut acted: BTreeMap<Entity, Acted> = BTreeMap::new();
    // The rules this commit installs itself: written with no trigger, one is
    // held to an end here, where its author can act, and in no later commit.
    let mut installs: BTreeSet<Entity> = BTreeSet::new();
    let restates = reads.restates;
    // Those a stored effect acts on without an end, each left out of what it
    // fires on, and how many times the rounds ran again for them.
    let mut left: BTreeMap<Entity, (u32, HashSet<Bound>)> = BTreeMap::new();
    // The effects that are to wait where they fire again, and the ones that
    // could not wait for others.
    let mut deferred: Option<Box<Deferred>> = None;
    // The author's commands the round before handed on, and why the first
    // match that answers one cannot be written.
    let mut handed = Commanded::default();
    let mut unanswered: Option<CommitError> = None;
    'rounds: loop {
        let settled = every.stimulus.is_empty() && behind.is_empty();
        if settled {
            // The commit has settled: no match an effect acted on may still
            // hold in the state it leaves, or the effect would act on it
            // again for good.
            let Some((view, landing)) = &previous else {
                break;
            };
            if acted.is_empty() {
                break;
            }
            // Boxed with that state, as most commits fire no effect.
            let holding = Box::pin(async {
                let settled = before(view, *landing);
                dispatch
                    .holding(take(&mut acted), &settled, changes, &mut aside, env)
                    .await
            });
            let (mut holding, unread) = holding.await?;
            let start = first.as_ref();
            // What the effects that wait here lack, where some do.
            let awaits = match holding.is_empty() {
                true => None,
                false => awaited(&postponed, &asleep, &owing),
            };
            // An effect whose body does not read any more, by what the commit
            // wrote, waits as where its firing had met that. So does one that
            // holds on while others wait: one of them may be what ends it.
            let mut waits = Vec::new();
            for (entity, error) in unread {
                match start {
                    Some(_) => waits.push((entity, Await::Unread(error))),
                    None => return Err(error),
                }
            }
            if let Some(blocks) = &awaits
                && let Some(start) = start
            {
                let mut started = once(&start.every).chain(&start.behind);
                let again = started.any(|pass| pass.stimulus.moves_rules());
                holding.retain(|holding| {
                    let asked = deferred.as_ref().map(|deferred| &deferred.asked);
                    let asks = asked.is_none_or(|asked| !asked.contains(&holding.entity));
                    if asks {
                        let blocks = blocks.clone();
                        let waiting = Await::Others { blocks, again };
                        waits.push((holding.entity.clone(), waiting));
                    }
                    !asks
                });
            }
            let defers = !waits.is_empty();
            if defers {
                deferred.get_or_insert_default().waits.extend(waits);
            }
            if holding.is_empty() && !defers {
                break;
            }
            // As where the rounds run out, below: what a rule the commit does
            // not install acts on is left out before one it installs fails it.
            // The match alone is, and the effect acts on every other: one that
            // a peer's data keeps from ending stops nothing else. Leaving it
            // out can keep another from ending, one start again after the
            // other, so an effect that goes on so is set aside whole.
            let installing = match reads.restates {
                true => BTreeSet::new(),
                false => installed_rules(changes),
            };
            let (own, stored): (Vec<_>, Vec<_>) = holding
                .into_iter()
                .partition(|holding| installing.contains(&holding.entity));
            if stored.is_empty()
                && !defers
                && let Some(Unended { rule, held, .. }) = own.into_iter().next()
            {
                // What it holds for may end once what others wait for reads.
                if awaits.is_some()
                    && let Some(unread) = unread_layer(given)
                {
                    return Err(unread);
                }
                return Err(CommitError::EffectHolds {
                    effect: rule.this(),
                    held,
                });
            }
            for Unended {
                entity,
                rule,
                matches,
                held,
            } in stored
            {
                let (again, leaves) = left.entry(entity.clone()).or_default();
                leaves.extend(matches);
                *again += 1;
                if *again > MAX_ROUNDS {
                    // What was said of its first match is no longer all of it.
                    unsettled_reasons.retain(|(of, _)| *of != entity);
                    let reason = format!(
                        "rule {entity} was set aside: each time the matches it has no end for \
                         were left out, another had none, {MAX_ROUNDS} times over"
                    );
                    unsettled_reasons.push((entity.clone(), reason));
                    unsettled.insert(entity);
                } else if *again == 1 {
                    let error = CommitError::EffectHolds {
                        effect: rule.this(),
                        held,
                    };
                    let reason =
                        format!("rule {entity} was set aside where it has no end: {error}");
                    unsettled_reasons.push((entity, reason));
                }
            }
            // Where no second round ran, none of them changed anything, and
            // there is nothing to take back.
            let Some(start) = start else {
                break;
            };
            changes.undo(take(&mut folded));
            firings.clear();
            every = start.every.clone();
            behind = start.behind.clone();
            previous = None;
            transient_overlay = start.transients.clone();
            induced = Changes::new();
            ticks = Vec::new();
            aside = Vec::new();
            unanswered = None;
            outgrown = Vec::new();
            asserted = Vec::new();
            round = 0;
            continue;
        }
        round += 1;
        if round > firings.bound() || rerun {
            // What a rule derives never fails the commit that fires it
            // (the rule may be one a peer wrote): a run that does not
            // settle sets aside one rule of each cycle that kept firing by
            // itself, whole, and starts again without them, so what the
            // other rules derive lands and nothing the set-aside rules
            // derived in any round does. Each run sets aside at least one
            // more rule, so it ends. Which rule goes is the same
            // on every replica that holds the cycle ([`ring`]). A rule this
            // commit installs itself is the last installed, and its writer is
            // there to act: it is refused instead.
            let Some(start) = &first else {
                return Err(ring::divergence(MAX_ROUNDS, None));
            };
            if take(&mut rerun) {
                // Another rule waits, so the rounds go another way.
                changes.undo(take(&mut folded));
            } else {
                let ran = round - 1;
                // Boxed, so a commit whose rounds settle does not carry it.
                let links = Box::pin(async {
                    let overlay = OverlayTriggers::scan(changes);
                    let turning = firings.turning().into_iter();
                    let links =
                        turning.map(|(rule, named)| dispatch.link(rule, named, &overlay, env));
                    try_join_all(links).await
                });
                let links: Vec<Link> = links.await?.into_iter().flatten().collect();
                changes.undo(take(&mut folded));
                let mut broken = ring::broken(&links, &firings.turns());
                if broken.is_empty() {
                    // Nothing says why they go on, so what derived last goes.
                    let ended = firings.ended_in(ran).into_iter();
                    broken.extend(ended.map(|rule| Broken {
                        rule,
                        installed: Installed::Pending,
                        beside: Vec::new(),
                    }));
                }
                // An upgrade's commit installs no rule in that sense: one it
                // moves was the line's before it, whoever wrote it, and is
                // set aside as one held is. Refusing would leave every other
                // rule of the line unmoved. Nor does saving a rule again that
                // is held.
                let installing = match reads.restates {
                    true => BTreeSet::new(),
                    false => installed_rules(changes),
                };
                let own = |it: &Broken| {
                    it.installed == Installed::Pending && installing.contains(&it.rule)
                };
                if broken.is_empty() || broken.iter().any(own) {
                    return Err(ring::divergence(ran, broken.into_iter().find(own)));
                }
                for Broken { rule, beside, .. } in broken {
                    unsettled_reasons.push((rule.clone(), ring::reason(&rule, &beside, ran)));
                    unsettled.insert(rule);
                }
            }
            firings.clear();
            every = start.every.clone();
            behind = start.behind.clone();
            previous = None;
            transient_overlay = start.transients.clone();
            induced = Changes::new();
            ticks = Vec::new();
            aside = Vec::new();
            unanswered = None;
            outgrown = Vec::new();
            asserted = Vec::new();
            acted = BTreeMap::new();
            round = 0;
            continue;
        }

        // The overlay's trigger slice: rules, markers, and support
        // edges staged in this transaction (including novelty from
        // earlier rounds).
        let overlay = OverlayTriggers::scan(changes);

        // The frozen round view: branch ⊕ durable changes ⊕ this
        // round's transients, through the same layered QueryEnv a
        // transaction query uses, so rule bodies read exactly what a
        // mid-transaction query would: the writes as staged layers
        // beside the shared metadata. Each layer's writes, the earlier
        // rounds' heads landing in it among them, are read as that
        // layer, so a round reads the state the ticks before it left. A
        // memory layer the composite holds reads them as a copy of
        // itself with them applied, as the ticks will land at publish,
        // so a head under `last` succeeds the layer's own row of the
        // cell; over no stack, `session:` is the branch's session
        // overlay, read the same way (see [`Composite::absorb`]); a layer
        // it does not hold reads them as a staged layer.
        let (written, layered, shares) = staged(composite, changes);
        let landing = shares.len();
        let mut control = transient_overlay.clone();
        let transient_shares = control.take_shares();
        let view = QueryEnv::over(layered, shared_metadata(from_ref(view), &operator), env)
            .with_layers(
                [written, Staged::from(control).in_layer(channel_layer())]
                    .into_iter()
                    .chain(shares)
                    .chain(
                        transient_shares
                            .into_iter()
                            .map(|(layer, share)| Staged::from(share).in_layer(layer)),
                    )
                    .collect(),
            )
            .keeping_judged()
            .driving(Provider::<dialog_corpus::Speculation>::execute(env, ()).await);

        // Tests measure what a round reads, through a counting cover.
        #[cfg(test)]
        let view = view.with_demand(crate::Demand::counting_into(oracle::rows_counter()));

        let mut novelty = Changes::new();
        // What this round's heads said of the claims the view holds: the
        // ones asserted again, no news, so not in `novelty`, and the ones
        // an assertion under one succeeds (see `note_held_claim`).
        let mut held_claims = HeldClaims::default();
        let mut emitted_transients = Changes::new();
        // What the round reads of the author's commands, and hands on of them.
        // What a run that started again had handed on is none of it.
        let received = take(&mut handed);
        let commanded = match round {
            1 => Commanded::of(given.sent),
            _ => received,
        };
        let mut handing = Changes::new();
        let mut stored = hashbrown::HashSet::new();
        // One pass runs the rules over what the round reacts to. In the
        // first, each layer that was behind the others then runs its own
        // over what came since it last did.
        for pass in once(&every).chain(&behind) {
            let Pass {
                stimulus,
                arrived,
                dated,
                ..
            } = pass;
            // Probe keys straight off the instructions — no schema lookup.
            // The rows are kept too: assert/replace rows seed
            // delta-restricted evaluation; retract and replace *attributes*
            // decide when a candidate needs the full-body fallback (a
            // removal can newly enable a rule only through `unless`, which
            // a seed cannot express).
            let mut assert_rows: Vec<Fact> = Vec::new();
            let mut retract_attrs: BTreeSet<Relation> = BTreeSet::new();
            let mut retract_rows: Vec<&Fact> = Vec::new();
            let mut replace_attrs: BTreeSet<Relation> = BTreeSet::new();
            for instruction in &stimulus.rows {
                match instruction {
                    Instruction::AssertThrough(a, _) => {
                        assert_rows.push(a.clone());
                        replace_attrs.insert(a.the.clone());
                    }
                    Instruction::Assert(a, policy) => {
                        assert_rows.push(a.clone());
                        if policy.elects() {
                            replace_attrs.insert(a.the.clone());
                        }
                    }
                    Instruction::Retract(a) => {
                        retract_attrs.insert(a.the.clone());
                        retract_rows.push(a);
                    }
                }
            }
            // Reach is tracked per attribute, or per keyed half of a
            // domain for a collection: a stimulus row touches its own
            // attribute, and a rule reading or writing a collection
            // reaches every attribute of that half.
            let mut touched: BTreeSet<Reach> = stimulus
                .rows
                .iter()
                .map(|instruction| Reach::Relation(instruction.fact().the.clone()))
                .collect();

            // Installation handles current state: a rule is itself a fact,
            // so the circumstance "rule exists ∧ premises hold" completes
            // at the commit that installs it — the same instant semantics
            // as any other conjunction, and the propagator discipline
            // (attaching alerts once over current contents). An installed
            // inductive rule (its `dialog.rule/on` rows in this stimulus —
            // whether staged here or arriving through the watermark lag)
            // becomes a full-evaluation candidate; an installed deductive
            // rule (its `dialog.rule/reads` rows) makes its conclusions
            // derived-touched, so rules premised on the newly derivable
            // concepts re-evaluate. So does one whose retraction arrived: what
            // another rule derives where it answered nothing (`unless`), or
            // what it stood over in a cell of one value, comes to hold without
            // it. One this commit retracts itself wakes nothing: it answers
            // until the commit has landed, so what it concludes would fire.
            //
            // A rule that was held already and is saved again is not
            // installed: it has met what holds. One that arrives so brings no
            // `dialog.rule/on` row (see [`arrivals`]); one a commit saves is
            // looked up below. One whose index row stood and whose body arrives
            // is: it did not run without.
            let on = on_attr();
            let reads = reads_attr();
            let derives_key = derives_attr();
            let mut installed: BTreeSet<Entity> = BTreeSet::new();
            // The layers a rule's install arrived in.
            let mut brought: BTreeMap<Entity, BTreeSet<Entity>> = BTreeMap::new();
            // The rules saved under each key of the index, and into which
            // layers.
            let mut saved: BTreeMap<Entity, BTreeMap<Entity, BTreeSet<Entity>>> = BTreeMap::new();
            // The rules whose body arrived, and where.
            let mut embodied: BTreeSet<(Holder, Entity)> = BTreeSet::new();
            let mut installed_deductive: BTreeSet<Entity> = BTreeSet::new();
            let mut withdrawn: Vec<(&Entity, &Value)> = Vec::new();
            let arriving = |at: &usize| round == 1 && arrived.contains(at);
            // The index rows of deductive rules that left the primary as they
            // arrived there: a peer wrote what was held there too, and the
            // claim is dated anew. The rule derives what it did, unless its
            // date changes which rules are set aside. One saved again in a
            // durable layer is installed there again.
            let primary = memory_layer();
            let own = |(layer, _): &(&Entity, &Instruction)| **layer == primary;
            let mut redated: BTreeSet<Entity> = BTreeSet::new();
            let held: BTreeSet<(&Entity, &Relation, &Entity, &Entity)> = match round {
                1 => stimulus
                    .placed(arrived)
                    .filter(own)
                    .filter_map(|(layer, row)| match row {
                        Instruction::Retract(Fact {
                            the,
                            of,
                            is: Value::Entity(key),
                        }) if [&reads, &derives_key].contains(&the) => Some((layer, the, of, key)),
                        _ => None,
                    })
                    .collect(),
                _ => BTreeSet::new(),
            };
            // The bodies that arrived, each where the same may have left.
            let bodied: HashSet<(&Entity, &Entity, &Value)> = match round {
                1 => stimulus
                    .placed(arrived)
                    .filter(own)
                    .filter_map(|(layer, row)| match row {
                        Instruction::Assert(Fact { the, of, is: body }, _)
                            if *the == *SOURCE && is_body(body) =>
                        {
                            Some((layer, of, body))
                        }
                        _ => None,
                    })
                    .collect(),
                _ => HashSet::new(),
            };
            let again = |layer: &Entity, row: &Fact| match &row.is {
                Value::Entity(key) => held.contains(&(layer, &row.the, &row.of, key)),
                _ => false,
            };
            let installable = 0..stimulus.installable;
            gone.note(stimulus.placed(&installable).map(|(_, row)| row));
            let installable = stimulus.placed(&installable);
            // The bodies the round says, by the rule each is stored under.
            let mut said: BTreeMap<&Entity, Vec<&Value>> = BTreeMap::new();
            for (at, (layer, instruction)) in installable.enumerate() {
                if let Instruction::Assert(Fact { the, of, is: body }, _) = instruction
                    && *the == *SOURCE
                    && is_body(body)
                {
                    said.entry(of).or_default().push(body);
                }
                match instruction {
                    Instruction::Assert(a, _) if a.the == on => {
                        if round == 1 && !pass.installs(at, layer, &a.of) {
                            continue;
                        }
                        if arriving(&at) {
                            installed.insert(a.of.clone());
                            let layers = brought.entry(a.of.clone()).or_default();
                            layers.insert(layer.clone());
                        } else if let Value::Entity(key) = &a.is {
                            let under = saved.entry(key.clone()).or_default();
                            under.entry(a.of.clone()).or_default().insert(layer.clone());
                        }
                    }
                    Instruction::Assert(Fact { the, of, is: body }, _)
                        if *the == *SOURCE
                            && arriving(&at)
                            && pass.installs(at, layer, of)
                            && dispatch.view.rule_cache().judged(of, body).is_ok() =>
                    {
                        embodied.extend(holder(layer).map(|holder| (holder, of.clone())));
                    }
                    Instruction::Assert(a, _)
                        if (a.the == reads || a.the == derives_key)
                            && arriving(&at)
                            && again(layer, a) =>
                    {
                        redated.insert(a.of.clone());
                    }
                    Instruction::Assert(a, _) if a.the == reads => {
                        installed_deductive.insert(a.of.clone());
                    }
                    // A rule whose index row alone arrived may be another
                    // than the one that stood there.
                    Instruction::Assert(a, _) if a.the == derives_key && arriving(&at) => {
                        installed_deductive.insert(a.of.clone());
                    }
                    Instruction::Retract(Fact { the, of, is: body })
                        if *the == *SOURCE && arriving(&at) && is_body(body) =>
                    {
                        match bodied.contains(&(layer, of, body)) {
                            true => {
                                redated.insert(of.clone());
                            }
                            false => withdrawn.push((of, body)),
                        }
                    }
                    _ => {}
                }
            }
            if !redated.is_empty() {
                // Boxed, so a commit no such row arrived before does not
                // carry it. What does not read is not told, and wakes what
                // reads it.
                let same = Box::pin(async {
                    let now = view.set_aside().await?;
                    if now.is_empty() {
                        return Ok::<_, EvaluationError>(true);
                    }
                    let then = arrivals_undone(&view, composite, stimulus.placed(arrived), dated);
                    Ok(now == then.set_aside().await?)
                });
                if !same.await.unwrap_or(false) {
                    installed_deductive.append(&mut redated);
                }
            }
            // What changed derivedly this round: every attribute a
            // deductive rule concludes from something touched, or that a
            // deductive rule installed this round concludes, whether or
            // not a row of the round also writes it (see
            // [`expand_through_deduction`](Dispatch::expand_through_deduction)).
            let mut derived: BTreeSet<Reach> = BTreeSet::new();
            let mut bodies = Vec::new();
            let unnamed = Named::default();
            for entity in &installed_deductive {
                let cache = dispatch.view.rule_cache();
                let mut said = said.get(entity).into_iter().flatten();
                let said = said.find_map(|body| match cache.stored(entity, body) {
                    Ok(Hydrated::Deductive(rule)) => Some(rule),
                    _ => None,
                });
                match said {
                    Some(rule) => bodies.push(rule),
                    // Its index rows arrived without its body.
                    None => {
                        let deductive = dispatch.deductive(entity, &unnamed, &overlay, env);
                        bodies.extend(deductive.await?);
                    }
                }
            }
            // The body a retraction names is in the retraction.
            for (entity, body) in withdrawn {
                if let Ok(Hydrated::Deductive(body)) =
                    dispatch.view.rule_cache().stored(entity, body)
                {
                    bodies.push(body);
                }
            }
            for body in bodies {
                for (_, field) in body.conclusion().with().iter() {
                    let reach = Reach::of(field.descriptor().the());
                    derived.insert(reach.clone());
                    touched.insert(reach);
                }
            }

            // Which rules derive the relations the round's heads write: the
            // view stands for the whole round.
            let mut derives = Derives::default();

            // Close the touched set over derivation: a base-fact write
            // reaches inductive rules premised on the derived concepts it
            // (transitively) supports through deductive rules.
            //
            // What the branch holds revoked is asked for beside it, and beside
            // the rules found, where a rule fires on what the round touched: it
            // decides whether that one sleeps, and waits for none of them. So
            // is whether what the rules it brings conclude is a command: their
            // bodies are at hand.
            let watched = dispatch.files_on(&touched, &overlay);
            let brings = saved.values().flat_map(BTreeMap::keys);
            let brings: Vec<Entity> = brings.chain(&installed).cloned().collect();
            let mut revoked = pin!(
                async {
                    // One that fails is asked again, and says so, where a rule
                    // needs it.
                    let revoked = async {
                        if watched {
                            let _ = Box::pin(revocations(&dispatch.view, env)).await;
                        }
                    };
                    let commands = async {
                        let mut heads = Vec::new();
                        for rule in &brings {
                            let rule = dispatch.load(rule, &unnamed, &overlay, env);
                            if let Ok(Some(rule)) = Box::pin(rule).await {
                                heads.push(rule.conclusion().this());
                            }
                        }
                        let _ = dispatch.transients(&heads, &overlay, env).await;
                    };
                    join(revoked, commands).await;
                }
                .fuse()
            );
            let expanding =
                dispatch.expand_through_deduction(&mut touched, &mut derived, &overlay, env);
            batch::beside(pin!(expanding), &mut revoked).await?;

            // Trigger-indexed discovery: footprint gate, then one
            // `dialog.rule/on` lookup (head-cached) per surviving attribute.
            // Nothing ever enumerates all rules.
            let filed = dispatch.rules(
                Watch::On,
                touched.iter().flat_map(Reach::probes),
                &overlay,
                env,
            );
            // Beside it, whether each rule the round saves was in force where
            // it is filed: one that was not is installed.
            embodied.retain(|(_, rule)| !installed.contains(rule));
            let starts = !saved.is_empty() || !installed.is_empty() || !embodied.is_empty();
            let saves = saved.into_iter().map(async |(key, rules)| {
                let bodied = dispatch.bodied(&key, rules.keys(), &overlay, env).await?;
                let unnamed = Named::default();
                let (held, new): (Vec<_>, Vec<_>) =
                    rules.into_iter().partition(|(rule, layers)| {
                        let named = bodied.get(rule).unwrap_or(&unnamed);
                        pass.held(rule, &key, layers, named, &dispatch)
                    });
                Ok::<_, CommitError>((held, new))
            });
            // And which of them met no layer yet.
            let alone = async {
                match dispatch.view.branch().filter(|_| starts) {
                    Some(branch) => branch.owed().alone(env).await,
                    None => Ok(Some(BTreeSet::new())),
                }
            };
            // A body that arrived alone installs where its index row stands
            // beside it. Without one it is what a withdrawal left.
            let whole = try_join_all(embodied.iter().map(async |(holder, rule)| {
                let filed = dispatch.files(holder, rule, &overlay, env).await?;
                Ok::<_, CommitError>(filed.then_some((holder, rule)))
            }));
            let saves = try_join3(try_join_all(saves), alone, whole);
            let (filed, (saves, alone, whole)) =
                batch::beside(pin!(try_join(filed, saves)), &mut revoked).await?;
            for (holder, rule) in whole.into_iter().flatten() {
                installed.insert(rule.clone());
                let layer = holder.clone().unwrap_or_else(memory_layer);
                brought.entry(rule.clone()).or_default().insert(layer);
            }
            // Where that is not known any may be one: better one that runs
            // twice than one that never does.
            let is_alone = |rule: &Entity| alone.as_ref().is_none_or(|alone| alone.contains(rule));
            // The rules held and saved again that ran on the branch alone,
            // and so have met what it holds and nothing else.
            let mut apart: BTreeSet<Entity> = BTreeSet::new();
            for (held, new) in saves {
                for (rule, _) in new {
                    if !restates {
                        installs.insert(rule.clone());
                    }
                    installing.insert(rule.clone());
                    installed.insert(rule);
                }
                let held = held.into_iter().map(|(rule, _)| rule);
                apart.extend(held.filter(|rule| reads_layers && is_alone(rule)));
            }
            apart.retain(|rule| !installed.contains(rule));
            match reads_layers {
                true => {
                    let ran = installed.iter().chain(&apart);
                    let met = ran.filter(|rule| is_alone(rule)).cloned();
                    owing.alone.met.extend(met);
                }
                false => owing.alone.installed.extend(installed.iter().cloned()),
            }
            installed.extend(apart.iter().cloned());
            // One that has yet to meet the layers is run over them for this
            // save, which no later commit would do for it.
            installing.extend(apart.iter().cloned());
            let waiting = pass.waiting(&filed, &dispatch, &asleep);
            let mut candidates = pass.runs(filed, &dispatch, &overlay);
            for entity in &installed {
                candidates.entry(entity.clone()).or_default();
            }

            // Attributes that changed derivedly: a candidate premised on
            // one is evaluated in full, since a row seeds only the facts
            // it is, and a fact derived from it is another. An attribute a
            // row of the round writes is among them when a deductive rule
            // also concludes it from something touched: the row seeds its
            // own value at its own entity, and what the rule derives from
            // the round's rows (for another entity, at another value, or
            // from another attribute) is found only in full.
            let expanded = derived;

            // What the round reacts to that no later commit finds again: the
            // rows of a channel or of a session layer.
            let passing = || Passing::of(stimulus, given.durables);
            // A rule that waits is passed over, but for what passes with this
            // commit.
            for (entity, named) in waiting {
                let Some(rule) = dispatch.load(&entity, &named, &overlay, env).await? else {
                    continue;
                };
                if passing().wakes(&rule, &expanded) {
                    match unread_layer(given) {
                        Some(unread) => return Err(unread),
                        None => {
                            candidates.insert(entity, named);
                        }
                    }
                }
            }
            let mut woken = Vec::new();
            for (entity, named) in candidates {
                if unsettled.contains(&entity) {
                    continue;
                }
                let loading = dispatch.load(&entity, &named, &overlay, env);
                let Some(rule) = batch::beside(pin!(loading), &mut revoked).await? else {
                    continue;
                };
                // An effect fires on its trigger alone, whatever else its body
                // reads, and the index files it under all of that: one whose
                // trigger the round did not touch is passed over. One the
                // round installs meets what holds already, as any rule does.
                let trigger = match installed.contains(&entity) {
                    true => None,
                    false => Trigger::of(&rule),
                };
                let lifted = trigger.as_ref().is_some_and(|trigger| {
                    trigger.is_lifted(&retract_attrs, &assert_rows, &expanded)
                });
                let wakes = trigger
                    .as_ref()
                    .is_none_or(|trigger| trigger.wakes(&assert_rows, &expanded));
                if !wakes && !lifted {
                    continue;
                }
                // A rule woken for nothing (`without_command`, below) has
                // nothing to say of the head. An effect does whatever
                // becomes of it: it answers its trigger in this commit, and
                // is not to meet it again beside what a later one brings.
                owing.woke |= trigger.is_some() || Trigger::of(&rule).is_some();
                // An effect whose trigger's claim is revoked is dormant: kept,
                // and firing on nothing (`dialog.rule/dormant` reports it).
                if dormancy.sleeps(&rule, &dispatch.view, env).await? {
                    continue;
                }
                if postponed.contains_key(&entity) {
                    if passing().wakes(&rule, &expanded)
                        && let Some(unread) = unread_layer(given)
                    {
                        return Err(unread);
                    }
                    continue;
                }
                woken.push((entity, named, rule, trigger, (wakes, lifted)));
            }
            // Which of their heads are transient is asked of all at once, so
            // none waits for another.
            let heads = woken
                .iter()
                .map(|(_, _, rule, ..)| rule.conclusion().this());
            let heads: Vec<Entity> = heads.collect();
            let transient_heads = dispatch.transients(&heads, &overlay, env).await;
            // The rules that take the place of others, as they come, and what
            // some of them gave already.
            let replacing: Vec<(Entity, InductiveRule)> = match round {
                1 => (woken.iter())
                    .filter(|(entity, _, _, trigger, _)| {
                        trigger.is_none() && !went(entity).is_empty()
                    })
                    .map(|(entity, _, rule, ..)| (entity.clone(), rule.clone()))
                    .collect(),
                _ => Vec::new(),
            };
            let mut evaluated = HashMap::new();
            // The state before the round, once a rule asks for it.
            let mut stood = None;
            for ((entity, named, rule, trigger, (wakes, lifted)), transient_head) in
                woken.into_iter().zip(transient_heads)
            {
                // Where a layer's tree does not say whether the head is
                // transient, the rule waits for the layer, as for one that
                // does not read at all.
                let (transient_head, unsaid) = match transient_head {
                    Ok(transient_head) => (transient_head, None),
                    Err(error) => (false, Some(error)),
                };
                // Where the rule stands and what holds it, if its firing may be
                // left for a later commit: that one has to find again all that
                // wakes it here, and has to land what it derives.
                let postponable = || {
                    let stand = pass.stand.as_ref()?;
                    let installs =
                        installing.contains(&entity) || dispatch.held.sources.contains_key(&entity);
                    if installs
                        || transient_head
                        || !lands(&rule, given.durables)
                        || passing().wakes(&rule, &expanded)
                    {
                        return None;
                    }
                    let lines: Vec<_> = dispatch.lines().map(|(holder, _)| holder).collect();
                    let holders = named.iter().filter_map(|at| lines.get(*at));
                    // One that is here for its install alone is held where that
                    // arrived, and the install is after the stand.
                    let brought = brought.get(&entity).into_iter().flatten().cloned();
                    let holders: BTreeSet<Entity> = holders
                        .map(|holder| holder.cloned().unwrap_or_else(memory_layer))
                        .chain(brought)
                        .collect();
                    let holders: Vec<Entity> = holders.into_iter().collect();
                    (!holders.is_empty()).then(|| Postponed {
                        rule: rule.this(),
                        holders,
                        stand: Stand::clone(stand),
                        reads: premise_reach(&rule).indexed(),
                        lacks: None,
                    })
                };
                if let Some(error) = unsaid {
                    or_later!('rounds, Err::<(), _>(error), entity, postponable);
                }
                match deferred.as_mut().and_then(|it| it.waits.remove(&entity)) {
                    None => {}
                    Some(Await::Unread(error)) => {
                        or_later!('rounds, Err::<(), _>(error), entity, postponable);
                    }
                    // One that cannot wait goes on, and is held to its end.
                    Some(Await::Others { blocks, again }) => match postponable() {
                        None => {
                            let deferred = deferred.get_or_insert_default();
                            deferred.asked.insert(entity.clone());
                        }
                        Some(mut waits) => {
                            waits.lacks = (!blocks.is_empty()).then(|| {
                                Box::new(Lack {
                                    blocks,
                                    reads: take(&mut waits.reads),
                                    again,
                                })
                            });
                            postponed.insert(entity, waits);
                            if round > 1 {
                                rerun = true;
                                continue 'rounds;
                            }
                            continue;
                        }
                    },
                }
                // One that writes into a layer that does not read waits for it,
                // as the write would be refused, and the commit with it.
                if writes_unread(&rule, given.durables)
                    && let Some(waits) = postponable()
                {
                    postponed.insert(entity, waits);
                    if round > 1 {
                        rerun = true;
                        continue 'rounds;
                    }
                    continue;
                }
                // A rule needing a relation derived that no rule here
                // derives, a fold rule a peer removed, is set aside rather
                // than fired as if the relation held nothing, and says so.
                if !rule.needs().is_empty() {
                    match view.unmet_boxed(rule.needs()).await {
                        Ok(None) => {}
                        Ok(Some(relation)) => {
                            owing.woke = true;
                            aside.push((
                                entity.clone(),
                                format!(
                                    "rule {entity} was set aside: {}",
                                    crate::RuleError::Needs { relation }
                                ),
                            ));
                            continue;
                        }
                        Err(error) => {
                            owing.woke = true;
                            let reason = evaluation(&rule, "what it needs", error);
                            let reason = or_later!('rounds, reason, entity, postponable);
                            aside.push((entity.clone(), reason));
                            continue;
                        }
                    }
                }
                // Delta restriction: bind stimulus rows into the premises
                // they match and evaluate with those bindings fixed, so
                // cost follows the delta's join fan-out rather than
                // relation size. What a retraction uncovers is read at the
                // entity it is of. The full-body fallback covers what a
                // seed cannot express: enabling by removal (`unless` over
                // a retracted or superseded fact), premises that changed
                // derivedly through the deductive closure, and a touched
                // relation a premise reads directly, which a seed binds
                // into no premise.
                let PremiseReach {
                    positive,
                    unless,
                    direct,
                } = premise_reach(&rule);
                // An effect is seeded by its trigger's rows, and evaluated in
                // full where its trigger changed derivedly or is read
                // directly; no other premise decides it. In full, only the
                // matches of a trigger row the round touched are written.
                // A record every commit writes has moved for each match of a
                // rule that reads it, and no row of the round says so: a fact
                // beside it that the round touched wakes them all.
                let beside_records = || {
                    let mut facts = touched.iter().filter(|a| !is_record(a));
                    reads_records(&rule) && facts.any(|a| positive.iter().any(|p| p.overlaps(a)))
                };
                let full = match &trigger {
                    Some(trigger) => wakes && trigger.in_full(&direct, &expanded),
                    None => {
                        installed.contains(&entity)
                            || expanded.iter().any(|a| {
                                positive.iter().chain(unless.iter()).any(|p| p.overlaps(a))
                            })
                            || touched.iter().any(|a| direct.iter().any(|d| d.overlaps(a)))
                            || beside_records()
                            || retract_attrs
                                .iter()
                                .any(|a| unless.iter().any(|u| u.covers(a)))
                            || replace_attrs
                                .iter()
                                .any(|a| unless.iter().any(|u| u.covers(a)))
                    }
                };
                // What the rule or the data it reads makes a firing raise is
                // set aside with the rule named, and the commit lands; what
                // the store fails with fails it (see [`Judge`]).
                let mut reasons = Vec::new();
                let judge = Judge { held: layers };
                // A firing in full reads the whole body, and a premise over a
                // command with no row this round ends it with nothing: skip it.
                if full {
                    let without = dispatch
                        .without_command(&rule, &overlay, &view, env, &mut reasons)
                        .await;
                    if or_later!('rounds, without, entity, postponable) {
                        owing.woke |= !reasons.is_empty();
                        aside.extend(reasons.into_iter().map(|reason| (entity.clone(), reason)));
                        continue;
                    }
                }
                // The rule reads what the commit's writes leave: they are settled
                // now, unless no rule concludes any of what they write. This is
                // the first firing of the first round, so nothing was derived.
                // Where that takes a layer that does not read, the rule waits
                // for it, and the writes are still the tree's to settle.
                let settled = match unjudged.as_deref_mut() {
                    Some(unjudged) if unjudged.is_open() => Box::pin(unjudged.settle()).await,
                    _ => Ok(None),
                };
                if let Some((cells, without)) = or_later!('rounds, settled, entity, postponable) {
                    replace(changes, cells);
                    return Ok(Induction::Settled(start.unwrap_or_default(), without));
                }
                owing.woke = true;
                // Each firing derives apart, and each of its matches is judged
                // apart: a match deriving what a commit would refuse is set
                // aside whole, and the rule's other matches land.
                let mut derived = Changes::new();
                let mut held = HeldClaims::default();
                let mut emitted = Changes::new();
                let mut refused = None;
                let mut handing_on = Changes::new();
                let mut stored_on = hashbrown::HashSet::new();
                // A rule with no trigger writes where its conditions come to
                // hold. A match that held before the round was written for
                // then, and what was written since stands.
                // What it reads of the records every commit writes, such as the
                // revision a branch stands at, moves with no round to run it.
                let comes_to_hold =
                    trigger.is_none() && !installed.contains(&entity) && !reads_records(&rule);
                if comes_to_hold && stood.is_none() {
                    // Boxed, so a commit with no such rule does not carry it.
                    stood = Some(Box::new(match &previous {
                        Some((view, landing)) => before(view, *landing),
                        None => arrivals_undone(&view, composite, stimulus.placed(arrived), dated),
                    }));
                }
                let mut emits = Emits {
                    rule: &entity,
                    stood: stood.as_deref().filter(|_| comes_to_hold),
                    novelty: &mut derived,
                    held_claims: &mut held,
                    transients: &mut emitted,
                    derives: &mut derives,
                    judge,
                    aside: &mut reasons,
                    leaves: left.get(&entity).map(|(_, leaves)| leaves),
                    catches_up: catches_up && rule.fires_on().is_empty(),
                    ends: installs.contains(&entity),
                    acted: Vec::new(),
                    commanded: Some(&commanded).filter(|commanded| !commanded.is_empty()),
                    unanswered: &mut refused,
                    handing: &mut handing_on,
                    stored: &mut stored_on,
                    turned: firings.notes(round).then(Vec::new),
                };
                let fired = match (full, &trigger) {
                    (true, None) if round == 1 && apart.contains(&entity) => {
                        let mut alone = composite.clone();
                        alone.sources.truncate(1);
                        alone.names.truncate(1);
                        alone.memories.clear();
                        let met = arrivals_undone(&view, &alone, stimulus.placed(arrived), dated);
                        // Boxed, so a commit that fires none does not carry it.
                        Box::pin(fire_unmet(&rule, transient_head, &view, &met, &mut emits)).await
                    }
                    (true, None) if round == 1 && !went(&entity).is_empty() => {
                        let found = match evaluated.remove(&entity) {
                            Some(found) => found,
                            None => {
                                let after =
                                    replacing.iter().skip_while(|(rule, _)| *rule != entity);
                                let after = after.skip(1).take(FIRED_TOGETHER - 1);
                                let group: Vec<_> = once((&entity, &rule))
                                    .chain(after.map(|(entity, rule)| (entity, rule)))
                                    .collect();
                                let met = arrivals_undone(
                                    &view,
                                    composite,
                                    stimulus.placed(arrived),
                                    dated,
                                );
                                // Boxed, so a commit that fires none does not carry it.
                                evaluated = Box::pin(replaced(&group, went, &view, &met)).await;
                                (evaluated.remove(&entity))
                                    .expect("a rule of the group is evaluated")
                            }
                        };
                        let went = went(&entity);
                        // Boxed, so a commit that fires none does not carry it.
                        let fired: Untyped<'_, _> = Box::pin(fire_for(
                            &rule,
                            went,
                            transient_head,
                            &view,
                            found,
                            &mut emits,
                        ));
                        fired.await
                    }
                    (true, None) if installed.contains(&entity) => {
                        fire(&rule, transient_head, &view, &mut emits).await
                    }
                    (true, None) => {
                        // Boxed, so a commit that fires none does not carry it.
                        Box::pin(fire_new(&rule, transient_head, stimulus, &view, &mut emits)).await
                    }
                    (true, Some(trigger)) => {
                        let (view, previous) = (&view, &previous);
                        let undone = trigger.derived(&expanded);
                        // Boxed, with the state before it, so a commit that
                        // fires none does not carry them.
                        Box::pin(async {
                            let before = undone.then(|| match previous {
                                Some((view, landing)) => before(view, *landing),
                                None => arrivals_undone(
                                    view,
                                    composite,
                                    stimulus.placed(arrived),
                                    dated,
                                ),
                            });
                            let fired = pin!(fire_triggered(
                                &rule,
                                trigger,
                                transient_head,
                                stimulus,
                                view,
                                before.as_ref(),
                                &mut emits,
                            ));
                            // The commit reads the cells it writes itself once
                            // its rules have run. They are read beside the
                            // first firing that reads the tree, which waits
                            // for none.
                            let own = pin!(async {
                                if round == 1 {
                                    lag::landing(&dispatch.view, changes, env).await;
                                }
                            });
                            match future::select(own, fired).await {
                                Either::Left(((), fired)) => fired.await,
                                Either::Right((fired, _)) => fired,
                            }
                        })
                        .await
                    }
                    (false, None) => {
                        match fire_seeded(&rule, transient_head, &assert_rows, &view, &mut emits)
                            .await
                        {
                            Ok(()) => {
                                // Boxed, so a commit that takes no fact back
                                // does not carry it.
                                let retracted = (&retract_rows[..], &assert_rows[..]);
                                Box::pin(fire_uncovered(
                                    &rule,
                                    transient_head,
                                    retracted,
                                    &view,
                                    &mut emits,
                                ))
                                .await
                            }
                            failed => failed,
                        }
                    }
                    // A guard alone woke it, and is seen to below.
                    (false, Some(_)) if !wakes => Ok(()),
                    (false, Some(trigger)) => {
                        let rows = trigger.rows(stimulus);
                        fire_seeded(&rule, transient_head, &rows, &view, &mut emits).await
                    }
                };
                or_later!('rounds, fired, entity, postponable);
                if let Some(trigger) = trigger.as_ref().filter(|_| lifted) {
                    let (view, previous) = (&view, &previous);
                    // Boxed with the state before it, as above.
                    let fired = Box::pin(async {
                        let before = match previous {
                            Some((view, landing)) => before(view, *landing),
                            None => {
                                arrivals_undone(view, composite, stimulus.placed(arrived), dated)
                            }
                        };
                        fire_lifted(
                            &rule,
                            trigger,
                            transient_head,
                            stimulus,
                            (&retract_attrs, &expanded),
                            (view, &before),
                            &mut emits,
                        )
                        .await
                    })
                    .await;
                    or_later!('rounds, fired, entity, postponable);
                }
                let turned = emits.turned.take();
                let met = take(&mut emits.acted);
                if !met.is_empty() {
                    let trigger = Trigger::of(&rule);
                    let trigger = trigger.unwrap_or_else(|| Trigger::of_every_read(&rule));
                    let acted = acted.entry(entity.clone()).or_insert_with(|| Acted {
                        rule: rule.clone(),
                        trigger,
                        matches: Vec::new(),
                    });
                    acted.matches.extend(met);
                }
                aside.extend(reasons.into_iter().map(|reason| (entity.clone(), reason)));
                unanswered = unanswered.or(refused);
                absorb(&mut handing, handing_on);
                stored.extend(stored_on);
                if !derived.is_empty() || !emitted.is_empty() {
                    firings.note(&entity, round, &named);
                    if let Some(turned) = turned {
                        let landed = [&derived, &emitted].into_iter().flat_map(|changes| {
                            let layered = changes.iter_in().map(|(_, of, the, _)| (of, the));
                            layered.chain(changes.iter().map(|(of, the, _)| (of, the)))
                        });
                        let landed: BTreeSet<_> = landed.collect();
                        for mut turn in turned {
                            turn.writes.retain(|moved| match &moved.the {
                                Reach::Relation(the) => landed.contains(&(&moved.of, the)),
                                Reach::Domain { .. } => false,
                            });
                            if !turn.writes.is_empty() {
                                firings.turned(round, turn);
                            }
                        }
                    }
                }
                if let Some(held) = layers
                    && !held.durable.is_empty()
                {
                    asserted.extend(
                        derived
                            .iter_in()
                            .filter(|(layer, _, _, change)| {
                                change.asserted().is_some() && held.durable.contains(layer)
                            })
                            .map(|(layer, of, the, _)| Derived {
                                rule: entity.clone(),
                                the: the.clone(),
                                of: of.clone(),
                                layer: layer.clone(),
                            }),
                    );
                }
                absorb(&mut novelty, derived);
                held_claims.absorb(held);
                absorb(&mut emitted_transients, emitted);
            }
        }
        // What a rule makes past a limit is no row, which stops nothing else
        // the round derives, and is reported beside what was set aside: of
        // the rules that fired, and of the rules they read.
        view.settle_left_out().await;
        for entry in view.left_out() {
            if let Entry::RowsLeftOut {
                rule: Some(rule),
                limit,
            } = &entry
            {
                // One that waits for a layer did not run: what it left out it
                // leaves out, and says, once it does.
                // This is for the effect's own rule alone. A rule it read is
                // reported now and again then: another effect may have read
                // the same answer and fired, and nothing says which did.
                if postponed.values().any(|waits| waits.rule == *rule) {
                    continue;
                }
                let reason = format!(
                    "rule {rule} left out what it would derive of a value {limit}, which no \
                     value may be"
                );
                aside.push((rule.clone(), reason));
                outgrown.push(entry);
            }
        }

        // A round is one instant: its rules fire in no order the outcome
        // may depend on, so a claim one rule retracts and another asserts
        // in it is retracted and asserted at once, and holds afterwards
        // (the old value retracted, the new one asserted, and the two
        // coincide). The assertion of a claim the view holds is no news
        // and wrote nothing, unless a newer one stands over it, when it is
        // written again; a `retract!` head's retraction of it is
        // withdrawn here, once every candidate has fired, so the claim
        // keeps the row it had and the round leaves it unchanged. That is
        // also what lets an `assert!` rule and a `retract!` rule meeting
        // on a held claim settle instead of flipping it round after
        // round. A claim an assertion under one succeeds in the round is
        // replaced, whatever else asserts it, and stays retracted.
        held_claims.settle(&mut novelty);

        // Fold durable novelty into the commit; promote this round's
        // emissions to the next round's stimulus. The incoming
        // transients simply expire — nothing entered `changes`, so
        // there is no sweep.
        // The round's writes into layers are its tick: kept apart, so
        // each layer takes them as one instant, and folded into
        // `changes` too, so the next round's view reads them.
        let mut next = Stimulus::default();
        next.land_layered(&novelty);
        next.land(novelty.clone().into_instructions());
        next.dispatch(&emitted_transients);
        // Another round runs: keep what this first one started from, as
        // nothing below has moved it yet.
        let stand = every.stand.clone();
        if first.is_none() && !next.is_empty() {
            first = Some(Box::new(FirstRound {
                every: take(&mut every),
                behind: take(&mut behind),
                transients: take(&mut transient_overlay),
            }));
        }
        every = Pass {
            own: None,
            stand,
            skip: asleep.clone(),
            stimulus: next,
            arrived: 0..0,
            dated: Vec::new(),
        };
        behind.clear();
        let shares = novelty.take_shares();
        for (layer, share) in &shares {
            changes.merge_noting(share.clone().into_layer(layer.clone()), &mut folded);
        }
        if !shares.is_empty() {
            ticks.push(shares);
        }
        changes.merge_noting(novelty, &mut folded);
        emitted_transients.clone().assert(&mut induced);
        if marks {
            let marked = invoked(&emitted_transients, round + 1);
            every.stimulus.dispatch(&marked);
            emitted_transients.merge(marked);
        }
        if !handing.is_empty() {
            handed = Commanded::handed(&handing, stored);
        }
        transient_overlay = emitted_transients;
        previous = Some((Box::new(view), landing));
    }

    // Said once the rounds have settled: a match that a rule set aside for not
    // settling led to is none of the commit's.
    if let Some(unanswered) = unanswered {
        return Err(unanswered);
    }
    if let Some(report) = reads.report {
        for rule in unsettled {
            report.record(Entry::Unsettled { rule });
        }
        for entry in outgrown {
            report.record(entry);
        }
    }
    aside.extend(unsettled_reasons);
    owing.installed = installed_rules(changes);
    // Whoever finds the head that lands finds beside it what waits.
    owing.woke |= !postponed.is_empty();
    for (rule, postponed) in &postponed {
        // It met none of what this commit would have shown it.
        owing.alone.met.remove(rule);
        let Postponed {
            holders,
            stand,
            lacks,
            ..
        } = postponed;
        for layer in holders {
            owing.postpone(layer, rule, stand, lacks);
        }
    }
    Ok(Induction::Ran(Box::new((
        induced, ticks, round, aside, asserted, owing, gone,
    ))))
}

/// How a rule whose firing met a layer that does not read waits for it.
struct Postponed {
    /// Its identity, which a rule an earlier release stored is not held under.
    rule: Entity,
    /// The layers that hold it.
    holders: Vec<Entity>,
    /// Where it stood before the commit.
    stand: Stand,
    /// What it reads ([`Lack::reads`]).
    reads: BTreeSet<Entity>,
    /// What it asked for and no store answered, where that is known.
    lacks: Option<Box<Lack>>,
}

/// The effects that fired and are to wait after all.
#[derive(Default)]
struct Deferred {
    /// Those that wait where they fire again.
    waits: BTreeMap<Entity, Await>,
    /// Those that could not wait for others, and are held to their end.
    asked: BTreeSet<Entity>,
}

/// Why an effect that fired is to wait after all.
enum Await {
    /// What it reads does not read in the state the commit left.
    Unread(CommitError),
    /// It holds on there while others wait, for `blocks` where that is known.
    /// It is tried `again` with the next commit where this one moves rules, as
    /// what waits may be gone by then.
    Others { blocks: Vec<Missing>, again: bool },
}

/// What the effects that do not run in this commit lack: those it `postponed`
/// and those that waited before it. `None` where every effect runs.
fn awaited(
    postponed: &BTreeMap<Entity, Postponed>,
    asleep: &[Asleep],
    owing: &Outstanding,
) -> Option<Vec<Missing>> {
    let sleeps = |asleep: &Asleep| asleep.rules.as_ref().is_none_or(|rules| !rules.is_empty());
    if postponed.is_empty() && !asleep.iter().any(sleeps) {
        return None;
    }
    let before = owing.behind.iter().flat_map(|it| &it.behind.marks);
    let before = before.filter_map(|mark| mark.lacks.as_ref());
    let here = postponed.values().filter_map(|it| it.lacks.as_ref());
    let mut blocks: Vec<Missing> = Vec::new();
    for missing in here.chain(before).flat_map(|lack| &lack.blocks) {
        if !blocks.contains(missing) {
            blocks.push(missing.clone());
        }
    }
    Some(blocks)
}

/// The rows a round reacts to that a later commit does not find again: those
/// of a channel, and of a layer whose content lives as long as the session.
struct Passing<'a> {
    rows: Vec<&'a Fact>,
    /// The relations some of them take a fact of.
    retracted: BTreeSet<Relation>,
    /// Whether any is an application's, which a rule may derive from.
    derives: bool,
}

impl<'a> Passing<'a> {
    fn of(stimulus: &'a Stimulus, durables: &[DurableLayer]) -> Self {
        let primary = memory_layer();
        let every = 0..stimulus.rows.len();
        let rows = stimulus.placed(&every).filter(|(layer, _)| {
            **layer != primary && !durables.iter().any(|durable| durable.layer == **layer)
        });
        let rows: Vec<&Instruction> = rows.map(|(_, row)| row).collect();
        let taken = rows.iter().filter_map(|row| match row {
            Instruction::Retract(fact) => Some(fact.the.clone()),
            _ => None,
        });
        let retracted = taken.collect();
        let rows: Vec<&Fact> = rows
            .into_iter()
            .map(|row| match row {
                Instruction::Assert(fact, _)
                | Instruction::AssertThrough(fact, _)
                | Instruction::Retract(fact) => fact,
            })
            .collect();
        let derives = rows.iter().any(|row| !induction_ignores(row.the.as_str()));
        Self {
            rows,
            retracted,
            derives,
        }
    }

    /// Whether `rule` may be woken by one of them, `derived` being what
    /// changed derivedly in the round.
    fn wakes(&self, rule: &InductiveRule, derived: &BTreeSet<Reach>) -> bool {
        if self.rows.is_empty() {
            return false;
        }
        let none = BTreeSet::new();
        let derived = match self.derives {
            true => derived,
            false => &none,
        };
        if let Some(trigger) = Trigger::of(rule) {
            let rows: Vec<Fact> = self.rows.iter().map(|&row| row.clone()).collect();
            return trigger.wakes(&rows, derived)
                || trigger.is_lifted(&self.retracted, &rows, derived);
        }
        let PremiseReach {
            positive,
            unless,
            direct,
        } = premise_reach(rule);
        let mut reads = positive.iter().chain(&unless).chain(&direct);
        reads.any(|read| {
            self.rows.iter().any(|row| read.covers(&row.the))
                || derived.iter().any(|reach| read.overlaps(reach))
        })
    }
}

/// Whether all `rule` derives lands in the primary or in one of `durables`,
/// each named by the rule itself.
fn lands(rule: &InductiveRule, durables: &[DurableLayer]) -> bool {
    rule.conclusion().with().iter().all(|(_, field)| {
        let descriptor = field.descriptor();
        descriptor.layer().is_none()
            || descriptor.constant_layer().is_some_and(|layer| {
                layer == memory_layer() || durables.iter().any(|durable| durable.layer == layer)
            })
    })
}

/// Whether `rule` names a layer it writes into that does not read.
fn writes_unread(rule: &InductiveRule, durables: &[DurableLayer]) -> bool {
    let mut away = durables.iter().filter(|it| it.blocked.is_some()).peekable();
    if away.peek().is_none() {
        return false;
    }
    let away: Vec<&Entity> = away.map(|durable| &durable.layer).collect();
    rule.conclusion().with().iter().any(|(_, field)| {
        let layer = field.descriptor().constant_layer();
        layer.is_some_and(|layer| away.contains(&&layer))
    })
}

/// What the read that failed with `error` asked for and no store answered: a
/// block the tree of a durable layer lacks. Where it was asked of a remote too,
/// it goes on `found`: once the commit's writes are minted, the tree the layer
/// stands at is held as one that does not read through
/// ([`Durables::keep_missed`]). A commit that is refused leaves none held.
///
/// Or a value too large for its row that such a layer holds a key of. The tree
/// reads then, and the rule that asked alone waits.
///
/// Where the layer was held as one that does not read before, what it was found
/// to lack.
async fn lacking(
    given: &Reads<'_>,
    error: &CommitError,
    found: Option<&mut Vec<Missed>>,
    store: &dyn TreeEnv,
) -> Option<Missing> {
    let state = given.state.filter(|_| !corrupt(error))?;
    let unread = is_unread(error);
    let text = error.to_string();
    let lack = |layer: &Entity, block, value| {
        Some(Missing {
            layer: layer.clone(),
            block,
            value,
        })
    };
    for durable in given.durables {
        let blocked = durable.blocked.as_ref().map(|(claim, _)| &claim.tree);
        let stands = durable.revision.as_ref().map(|revision| &revision.tree);
        let Some(tree) = blocked.or(stands) else {
            continue;
        };
        let known = state.faulted(tree).map(|why| why.reason);
        let text = match (unread, &known) {
            (true, Some(known)) => known,
            (true, None) => continue,
            (false, _) => &text,
        };
        // Boxed, so a commit whose reads succeed does not carry the walk.
        let Some(block) = Box::pin(state.missing_block(tree, text, store)).await else {
            continue;
        };
        if unread {
            return lack(&durable.layer, block, false);
        }
        let missing = lack(&durable.layer, block, false);
        if let Some(found) = found
            && known.is_none()
            && let Some(missing) = missing.clone()
        {
            let tree = tree.clone();
            let why = Unread::away(read_failure(error));
            found.push(Missed { tree, missing, why });
        }
        return missing;
    }
    if unread {
        return None;
    }
    for durable in given.durables {
        let Some(revision) = &durable.revision else {
            continue;
        };
        let value = Box::pin(state.missing_value(&revision.tree, &text, store)).await;
        if let Some(value) = value {
            return lack(&durable.layer, value, true);
        }
    }
    None
}

/// Whether `error` says that a durable layer does not read.
fn is_unread(error: &CommitError) -> bool {
    matches!(
        error,
        CommitError::Fact(DialogCorpusError::UnreadLayer { .. })
    )
}

/// The error of a read that takes the first durable layer that does not read,
/// as the commit found it or as a read of the commit found since.
fn unread_layer(given: &Reads<'_>) -> Option<CommitError> {
    given.durables.iter().find_map(|durable| {
        let (tree, reason) = match (&durable.blocked, &durable.revision) {
            (Some((claim, why)), _) => (claim.tree.to_string(), why.reason.clone()),
            (None, Some(revision)) => {
                let why = given.state?.faulted(&revision.tree)?;
                (revision.tree.to_string(), why.reason)
            }
            (None, None) => return None,
        };
        Some(CommitError::Fact(DialogCorpusError::UnreadLayer {
            layer: durable.layer.clone(),
            tree,
            reason,
        }))
    })
}

/// Merge one firing's `firing` into the round's `round`. A round where
/// one rule fires, the common case, takes the firing's batch as it is:
/// it was written as the round's would have been, and a merge into an
/// empty batch would only copy it cell by cell.
fn absorb(round: &mut Changes, firing: Changes) {
    if round.is_empty() {
        *round = firing;
    } else {
        round.merge(firing);
    }
}

/// What an induction run's first round read besides the commit's own
/// writes, kept to start the run again when its rounds do not settle.
struct FirstRound {
    /// The first round's passes.
    every: Pass,
    behind: Vec<Pass>,
    /// The transients the first round read.
    transients: Changes,
}

/// The rules `changes` installs: each entity it asserts a
/// `dialog.rule/source` of, in the primary or in a layer.
fn installed_rules(changes: &Changes) -> BTreeSet<Entity> {
    let source = source_attr();
    let mut rules: BTreeSet<Entity> = changes
        .iter()
        .filter(|(_, the, change)| **the == source && matches!(change, Change::Assert(..)))
        .map(|(of, _, _)| of.clone())
        .collect();
    rules.extend(
        changes
            .iter_in()
            .filter(|(_, _, the, change)| **the == source && matches!(change, Change::Assert(..)))
            .map(|(_, of, _, _)| of.clone()),
    );
    rules
}

/// What a dispatch reads rules with: every capability a committed probe
/// of a line needs.
pub(crate) trait RuleEnv:
    Provider<BlobRead>
    + Provider<Get>
    + Provider<Put>
    + Provider<Resolve>
    + Provider<ArchiveLoad>
    + Provider<nodes::Write<CorpusNode>>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + Provider<BlobLoad>
    + Provider<dialog_corpus::Preload>
    + Provider<dialog_corpus::Speculation>
    + Provider<Fork<RemoteSite, Resolve>>
    + Holds
    + ConditionalSync
{
}

impl<Env> RuleEnv for Env where
    Env: Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + Holds
        + ConditionalSync
{
}

/// Where a rule fact is held: `None` for the primary, `memory:`, else
/// the session or durable layer it is written into.
type Holder = Option<Entity>;

/// The holder of what is written into `layer`, or `None` for a channel,
/// which holds no rule: its rows are stimulus and data, never a rule
/// body that runs (`design/notation-integration.md` §2 L0).
fn holder(layer: &Entity) -> Option<Holder> {
    if is_channel(layer) {
        None
    } else if *layer == memory_layer() {
        Some(None)
    } else {
        Some(Some(layer.clone()))
    }
}

/// The trigger dispatch of one induction run over the layers rules run
/// from: the primary, each durable layer and each session layer, never a
/// channel.
///
/// The primary's committed side and each durable layer's are a line
/// (branch or snapshot), the head every cache entry is keyed by, and the
/// trigger footprint (the O(1) gate). All committed lookups flow through
/// the line's shared [`RuleCache`](crate::RuleCache) under the
/// established disciplines — discovery head-keyed, hydrated bodies
/// content-addressed, the overlay never head-cached. What the session
/// layers and the lines' session overlays hold is scanned once per run,
/// in memory, as [`held`](Self::held).
pub(crate) struct Dispatch<'a> {
    view: View<'a>,
    footprint: Arc<TriggerFootprint>,
    /// Each durable layer's committed tree, by the layer's name,
    /// dispatched as the primary's is.
    layers: Vec<(Entity, Dispatch<'a>)>,
    /// The rule facts the session layers and the lines' session overlays
    /// hold, each by its holder.
    held: OverlayTriggers,
}

/// The [lines](Dispatch::lines) whose committed index names a rule, each by
/// its place among them. Empty where only memory names it, or the round
/// that installs it.
type Named = BTreeSet<usize>;

/// A slice of rule facts by holder: the transaction's, rules, markers
/// and support edges staged (or derived) in this very commit and their
/// retractions, re-scanned each round, or what the session layers hold.
/// What a channel carries is in neither.
#[derive(Default)]
struct OverlayTriggers {
    /// `on:` entity → inductive-rule entities asserted, by holder.
    on: HashMap<Entity, Vec<(Holder, Entity)>>,
    /// `on:` entity → deductive-rule entities asserted, by holder.
    reads: HashMap<Entity, Vec<(Holder, Entity)>>,
    /// Rule entity → every `dialog.rule/source` body asserted there.
    sources: HashMap<Entity, Vec<Value>>,
    /// Rule entity → where those bodies are asserted.
    holders: HashMap<Entity, BTreeSet<Holder>>,
    /// Concepts marked transient.
    transient: BTreeSet<Entity>,
    /// Concepts whose transient marker the primary's writes retract.
    unmarked: BTreeSet<Entity>,
    /// Rule entities uninstalled or whose own `dialog.rule/source` is
    /// retracted, each from its holder: excluded from dispatch there, even if the
    /// committed slice still lists them. Withdrawing another body from
    /// beside a rule's own leaves the rule, and so does saving it again
    /// after it is withdrawn.
    removed: BTreeSet<(Holder, Entity)>,
}

impl OverlayTriggers {
    /// The rule facts `changes` writes into the primary and into every
    /// session or durable layer, and none it writes into a channel.
    fn scan(changes: &Changes) -> Self {
        let mut slice = OverlayTriggers::default();
        for (entity, attribute, change) in changes.iter() {
            slice.note(&None, entity, attribute, change);
        }
        for (layer, entity, attribute, change) in changes.iter_in() {
            if let Some(holder) = holder(layer) {
                slice.note(&holder, entity, attribute, change);
            }
        }
        slice.uninstall(changes);
        slice
    }

    /// Take the rules `changes` uninstalls as removed: those it takes a fact
    /// from that they are filed by, with nothing written of the body. Where a
    /// body goes too, which rule goes is told by it ([`note`](Self::note)).
    fn uninstall(&mut self, changes: &Changes) {
        let mut taken: BTreeSet<(Holder, Entity)> = BTreeSet::new();
        let mut note = |holder: Holder, entity: &Entity, the: &Relation, change: &Change| {
            let files = *the == *ON || *the == *READS;
            if files && matches!(change, Change::Retract(_)) {
                taken.insert((holder, entity.clone()));
            }
        };
        for (entity, the, change) in changes.iter() {
            note(None, entity, the, change);
        }
        for (layer, entity, the, change) in changes.iter_in() {
            if let Some(holder) = holder(layer) {
                note(holder, entity, the, change);
            }
        }
        if taken.is_empty() {
            return;
        }
        let mut kept = |holder: Holder, entity: &Entity, the: &Relation, change: &Change| {
            let files = *the == *ON || *the == *READS;
            if *the == *SOURCE || (files && matches!(change, Change::Assert(..))) {
                taken.remove(&(holder, entity.clone()));
            }
        };
        for (entity, the, change) in changes.iter() {
            kept(None, entity, the, change);
        }
        for (layer, entity, the, change) in changes.iter_in() {
            if let Some(holder) = holder(layer) {
                kept(holder, entity, the, change);
            }
        }
        self.removed.extend(taken);
    }

    /// The rule facts the lines' session overlays and the session layers
    /// of `composite` hold: what rules run from beside the committed
    /// trees. Through a stack, the primary's session overlay is a part of
    /// the primary, `memory:`, and the stack's own layer is `session:`;
    /// on a line alone, the overlay is `session:`.
    fn held(composite: &Composite) -> Self {
        let mut slice = OverlayTriggers::default();
        let own = composite
            .memories
            .iter()
            .any(|(layer, _)| *layer == session_layer());
        for (index, source) in composite.sources.iter().enumerate() {
            let overlay = match (&composite.session, index) {
                (Some(session), 0) => session,
                _ => source.overlay(),
            };
            let holder = match (index, own) {
                (0, true) => None,
                (0, false) => Some(session_layer()),
                _ => match composite.names.get(index) {
                    Some(Some(name)) => Some(name.clone()),
                    _ => continue,
                },
            };
            slice.hold(&holder, overlay);
        }
        for (layer, memory) in &composite.memories {
            if let Some(holder) = holder(layer) {
                slice.hold(&holder, memory);
            }
        }
        slice
    }

    /// Take the rule facts `memory` holds as held by `holder`.
    fn hold(&mut self, holder: &Holder, memory: &Ephemeral) {
        // A layer of plain facts answers at once.
        if memory.rules().is_none() {
            return;
        }
        for the in [on_attr(), reads_attr(), source_attr(), transient_attr()] {
            for fact in memory.scan(&Selector::new().the(the)) {
                let change = Change::Assert(fact.is, Cardinality::Many);
                self.note(holder, &fact.of, &fact.the, &change);
            }
        }
    }

    fn note(&mut self, holder: &Holder, entity: &Entity, attribute: &Relation, change: &Change) {
        if *attribute == *ON {
            if let Change::Assert(Value::Entity(key), _) = change {
                self.on
                    .entry(key.clone())
                    .or_default()
                    .push((holder.clone(), entity.clone()));
            }
        } else if *attribute == *READS {
            if let Change::Assert(Value::Entity(key), _) = change {
                self.reads
                    .entry(key.clone())
                    .or_default()
                    .push((holder.clone(), entity.clone()));
            }
        } else if *attribute == *SOURCE {
            match change {
                Change::Assert(body, _) if is_body(body) => {
                    let holders = self.holders.entry(entity.clone()).or_default();
                    holders.insert(holder.clone());
                    let bodies = self.sources.entry(entity.clone()).or_default();
                    if !bodies.contains(body) {
                        bodies.push(body.clone());
                    }
                    // Taken back and then saved in one batch, it stands.
                    if !self.removed.is_empty() && judge_body(entity, body).is_ok() {
                        self.removed.remove(&(holder.clone(), entity.clone()));
                    }
                }
                Change::Retract(body) if judge_body(entity, body).is_ok() => {
                    self.removed.insert((holder.clone(), entity.clone()));
                }
                _ => {}
            }
        } else if *attribute == *TRANSIENT {
            match change {
                Change::Assert(..) | Change::AssertThrough(..) => {
                    self.transient.insert(entity.clone());
                }
                Change::Retract(_) | Change::RetractThrough(..) if holder.is_none() => {
                    self.unmarked.insert(entity.clone());
                }
                Change::Retract(_) | Change::RetractThrough(..) => {}
            }
        }
    }

    /// Whether `entity`'s body is retracted from `holder`.
    fn removes(&self, holder: Option<&Entity>, entity: &Entity) -> bool {
        !self.removed.is_empty() && self.removed.contains(&(holder.cloned(), entity.clone()))
    }

    /// The rules this slice holds under `key` of `index` (`on` or
    /// `reads`), less those `overlay` retracts from where they are held.
    fn under<'s>(
        index: &'s HashMap<Entity, Vec<(Holder, Entity)>>,
        key: &Entity,
        overlay: &'s OverlayTriggers,
    ) -> impl Iterator<Item = Entity> + 's {
        index
            .get(key)
            .into_iter()
            .flatten()
            .filter(|(holder, entity)| !overlay.removes(holder.as_ref(), entity))
            .map(|(_, entity)| entity.clone())
    }
}

impl StackContext {
    /// Read, for each durable layer the transaction reads, the rule
    /// triggers its tree holds, which every dispatch over the layer looks
    /// up ([`Dispatch::resolve`]): held by the tree's head from then on,
    /// so the dispatch reads them here once and its induction not again.
    ///
    /// A layer whose tree does not read there (a block under its root
    /// that no store this replica reaches holds, or one it does not hold
    /// and cannot fetch now) is held as a tree that does not read through
    /// ([`Durables::fault`](crate::stack::durable::Durables::fault)), and
    /// the layers are read again at `base`, the primary the commit builds
    /// on, without the claims naming it: the transaction reads and
    /// builds on the layer at the next claim that reads, or as empty, and
    /// the commit goes on. A peer's tree that does not read through fails
    /// no commit. A read this replica's own storage failed to answer, or
    /// answered with bytes that are not the block, fails.
    pub(super) async fn probe<Env: RuleEnv>(
        &mut self,
        base: Option<&Revision>,
        env: &Env,
    ) -> Result<(), CommitError> {
        // Once a claim of a layer at most: each pass reads every layer's
        // triggers or takes a tree out of the layers.
        loop {
            if !probe_lines(&self.state, &self.durables, env).await? {
                return Ok(());
            }
            self.reread(base, env).await?;
        }
    }

    /// Whether the tree a layer of the transaction stands at was found since
    /// not to read through.
    pub(super) fn found(&self) -> bool {
        let mut stands = self.pinned.revisions.iter().flatten();
        stands.any(|revision| self.state.is_faulted(&revision.tree))
    }

    /// Read again where `base` points the layers, without the claims naming a
    /// tree found not to read through.
    pub(super) async fn reread<Env: RuleEnv>(
        &mut self,
        base: Option<&Revision>,
        env: &Env,
    ) -> Result<(), CommitError> {
        let pinned = self
            .state
            .repin(base.map(|head| &head.tree), crate::erased(env))
            .await?;
        self.durables = self.state.lines(&pinned);
        self.composite.read_durables(&self.durables);
        self.pinned = pinned;
        Ok(())
    }
}

/// Read the rule triggers the tree of each of `lines` holds, as every
/// dispatch over the layer does ([`Dispatch::resolve`]), where the
/// tree's head does not hold them yet. A tree that does not read there
/// is held by `state` as one the commits go on without and queries read as
/// before ([`Durables::lacks`]). Answers whether one was found: the layers are
/// then to be read again, without the claims naming it.
///
/// A read this replica's own storage failed to answer, or answered with
/// bytes that are not the block, fails.
pub(crate) async fn probe_lines<Env: RuleEnv>(
    state: &Durables,
    lines: &[DurableLayer],
    env: &Env,
) -> Result<bool, CommitError> {
    let mut faulted = false;
    for durable in lines {
        let Some(revision) = &durable.revision else {
            continue;
        };
        let store = crate::erased(env);
        if !state
            .comes_back(&durable.layer, &revision.tree, store)
            .await
        {
            faulted = true;
            continue;
        }
        let view = durable.view_at(Some(revision));
        if view.rule_cache().footprint(revision).is_some() {
            continue;
        }
        let Err(error) = Dispatch::resolve(view, env).await else {
            continue;
        };
        let local = Local(crate::erased(env));
        if let Err(why) = judge(error, state.triggers(&revision.tree, &local)).await? {
            let missed = state.missing_block(&revision.tree, &why.reason, &local);
            let lacked = Lacked::Triggers(missed.await);
            state.lacks(&revision.tree, lacked, why);
            faulted = true;
        }
    }
    Ok(faulted)
}

/// Read what a dispatch over `composite`, with the primary at `view`,
/// resolves first ([`Dispatch::over`]), every line together: the relations
/// the stored rules watch and read. What is found is kept for the head, so
/// the dispatch that follows reads nothing for a line read here, and this
/// reads nothing where it is kept already. A line that does not read is left
/// to the dispatch, which says why.
pub(crate) async fn ahead<Env: RuleEnv>(view: View<'_>, composite: Option<&Composite>, env: &Env) {
    let layers = composite.into_iter().flat_map(|composite| {
        let lines = composite.sources.iter().zip(&composite.names).skip(1);
        lines
            .filter(|(_, name)| name.is_some())
            .map(|(source, _)| source.as_view())
    });
    let lines = once(view).chain(layers);
    join_all(lines.map(|line| Dispatch::resolve(line, env))).await;
}

/// The trigger-index attributes, built once.
static ON: LazyLock<Relation> = LazyLock::new(on_attr);
static READS: LazyLock<Relation> = LazyLock::new(reads_attr);
static SOURCE: LazyLock<Relation> = LazyLock::new(source_attr);
static TRANSIENT: LazyLock<Relation> = LazyLock::new(transient_attr);

/// Read the rule triggers `view` holds, as its next induction does
/// ([`Dispatch::resolve`]), which then finds them held by the head. What
/// fails here is left to that one to fail.
pub(super) async fn read_triggers<Env: RuleEnv>(view: View<'_>, env: &Env) {
    let _ = Dispatch::resolve(view, env).await;
}

/// An index a rule is found by.
#[derive(Clone, Copy)]
enum Watch {
    /// `dialog.rule/on`: the inductive rules watching a relation.
    On,
    /// `dialog.rule/reads`: the deductive rules whose bodies read one.
    Reads,
}

impl Watch {
    /// This index of `slice`.
    fn of(self, slice: &OverlayTriggers) -> &HashMap<Entity, Vec<(Holder, Entity)>> {
        match self {
            Watch::On => &slice.on,
            Watch::Reads => &slice.reads,
        }
    }
}

impl<'a> Dispatch<'a> {
    /// Resolve the dispatch of an induction over `composite` with the
    /// primary at `view`: the primary's committed slice, each durable
    /// layer's, and what the session layers hold.
    async fn over<Env: RuleEnv>(
        view: View<'a>,
        composite: &'a Composite,
        env: &Env,
    ) -> Result<Dispatch<'a>, CommitError> {
        let mut dispatch = Self::resolve(view, env).await?;
        for (index, source) in composite.sources.iter().enumerate().skip(1) {
            let Some(Some(layer)) = composite.names.get(index) else {
                continue;
            };
            let line = Self::resolve(source.as_view(), env).await?;
            dispatch.layers.push((layer.clone(), line));
        }
        dispatch.held = OverlayTriggers::held(composite);
        Ok(dispatch)
    }

    /// The lines rules run from, the primary's first, each by its holder.
    fn lines(&self) -> impl Iterator<Item = (Option<&Entity>, &Dispatch<'a>)> {
        let layers = self.layers.iter();
        once((None, self)).chain(layers.map(|(layer, line)| (Some(layer), line)))
    }

    /// Whether an inductive rule is stored in any layer rules run from.
    fn watches(&self) -> bool {
        !self.footprint.on.is_empty()
            || !self.held.on.is_empty()
            || self.layers.iter().any(|(_, line)| line.watches())
    }

    /// Resolve the committed dispatch state of one line: its head and
    /// the trigger footprint at it (cached per head; one range scan over
    /// each of `dialog.rule/on` and `dialog.rule/reads` on a miss).
    async fn resolve<Env: RuleEnv>(view: View<'a>, env: &Env) -> Result<Dispatch<'a>, CommitError> {
        let Some(head) = view.revision() else {
            // A line with no commits has no committed rules.
            return Ok(Dispatch {
                view,
                footprint: Arc::default(),
                layers: Vec::new(),
                held: OverlayTriggers::default(),
            });
        };

        let cache = view.rule_cache();
        let footprint = match cache.footprint(head) {
            Some(footprint) => footprint,
            None => {
                let keys = async |the| {
                    let claims = committed(&view, Selector::new().the(the), env).await?;
                    let keys = claims.into_iter().filter_map(|claim| match claim.is {
                        Value::Entity(key) => Some(key),
                        _ => None,
                    });
                    Ok::<_, CommitError>(keys.collect())
                };
                // Together: they can lie in two blocks.
                let (on, reads) = try_join(keys(on_attr()), keys(reads_attr())).await?;
                let footprint = Arc::new(TriggerFootprint { on, reads });
                cache.record_footprint(head.clone(), footprint.clone());
                footprint
            }
        };
        Ok(Dispatch {
            view,
            footprint,
            layers: Vec::new(),
            held: OverlayTriggers::default(),
        })
    }

    /// Whether a rule is filed under what `touched` changes, as far as the
    /// footprints say, which are read already. Whether it has a trigger, and
    /// is not withdrawn, is known once it is loaded.
    fn files_on(&self, touched: &BTreeSet<Reach>, overlay: &OverlayTriggers) -> bool {
        // Most branches hold no rule that fires, and every commit asks.
        let none = self.held.on.is_empty()
            && overlay.on.is_empty()
            && (self.lines()).all(|(_, line)| line.footprint.on.is_empty());
        if none {
            return false;
        }
        let filed = |key: &Entity| {
            self.held.on.contains_key(key)
                || overlay.on.contains_key(key)
                || (self.lines()).any(|(_, line)| line.footprint.on.contains(key))
        };
        touched
            .iter()
            .flat_map(Reach::probes)
            .any(|key| filed(&key))
    }

    /// The rule entities `index` files under any of `keys`, each with its
    /// holder, none for the primary, a session layer or the commit: each committed
    /// slice's (footprint-gated, head-cached), what the session layers
    /// hold, and the overlay's, minus rules the overlay retracts from where
    /// they are held. Each comes with the lines whose committed index names
    /// it, which are where its body is asked for ([`rule`](Self::rule)).
    ///
    /// What a line answers from its footprint or its cache is answered
    /// here, and only what is left is read: together, so none waits for
    /// another. A commit nothing watches sets up no read.
    async fn rules<Env: RuleEnv>(
        &self,
        index: Watch,
        keys: impl Iterator<Item = Entity>,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<BTreeMap<Entity, Named>, CommitError> {
        let mut entities: BTreeMap<Entity, Named> = BTreeMap::new();
        // Where no rule is filed at all, the keys are not computed.
        let filed = self.lines().any(|(_, line)| match index {
            Watch::On => !line.footprint.on.is_empty(),
            Watch::Reads => !line.footprint.reads.is_empty(),
        });
        if !filed && index.of(&self.held).is_empty() && index.of(overlay).is_empty() {
            return Ok(entities);
        }
        let mut unread = Vec::new();
        for key in keys {
            for (at, (holder, line)) in self.lines().enumerate() {
                match line.known(index, &key) {
                    Some(found) => {
                        for entity in found {
                            if !overlay.removes(holder, &entity) {
                                entities.entry(entity).or_default().insert(at);
                            }
                        }
                    }
                    None => unread.push((at, holder, line, key.clone())),
                }
            }
            for slice in [&self.held, overlay] {
                for entity in OverlayTriggers::under(index.of(slice), &key, overlay) {
                    entities.entry(entity).or_default();
                }
            }
        }
        let read = unread
            .iter()
            .map(|(_, _, line, key)| line.committed_rules(index, key, env));
        for ((at, holder, ..), found) in unread.iter().zip(together(read).await?) {
            for entity in found {
                if !overlay.removes(*holder, &entity) {
                    entities.entry(entity).or_default().insert(*at);
                }
            }
        }
        Ok(entities)
    }

    /// Of `rules`, the lines whose committed index files each under `key` and
    /// that hold its own body: where it is in force, but for one `overlay`
    /// takes back there. A row a peer wrote without the body starts nothing.
    ///
    /// Both rows are read among the rule's own facts, where the commit that
    /// saves it writes them, and not in the index: what is filed under the
    /// key may be many rules.
    async fn bodied<Env: RuleEnv>(
        &self,
        key: &Entity,
        rules: impl Iterator<Item = &Entity> + Clone,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<BTreeMap<Entity, Named>, CommitError> {
        let mut asked = Vec::new();
        for (at, (holder, line)) in self.lines().enumerate() {
            let known = line.known(Watch::On, key);
            for rule in rules.clone() {
                let filed = known.as_ref().map(|known| known.contains(rule));
                if filed != Some(false) && !overlay.removes(holder, rule) {
                    asked.push((at, line, rule, filed.is_some()));
                }
            }
        }
        let bodies = try_join_all(asked.into_iter().map(async |(at, line, rule, filed)| {
            let files = async {
                if filed {
                    return Ok(true);
                }
                let selector = Selector::new().the(on_attr()).of(rule.clone());
                let rows = committed(&line.view, selector, env).await?;
                let key = Value::Entity(key.clone());
                Ok(rows.iter().any(|row| row.is == key))
            };
            let bodies = committed(&line.view, source_selector(rule), env);
            let (filed, bodies) = try_join(files, bodies).await?;
            let bodies = source_bodies(bodies);
            let own = filed
                && (line.view.rule_cache().own(rule, bodies, false)).is_some_and(|own| own.is_ok());
            Ok::<_, CommitError>(own.then_some((at, rule)))
        }));
        let mut bodied: BTreeMap<Entity, Named> = BTreeMap::new();
        for (at, rule) in bodies.await?.into_iter().flatten() {
            bodied.entry(rule.clone()).or_default().insert(at);
        }
        Ok(bodied)
    }

    /// Whether the line of `holder` files `rule` under a key, and `overlay`
    /// does not take it back there. Read among the rule's own facts.
    async fn files<Env: RuleEnv>(
        &self,
        holder: &Holder,
        rule: &Entity,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<bool, CommitError> {
        let mut lines = self.lines().filter(|(at, _)| *at == holder.as_ref());
        let Some((at, line)) = lines.next() else {
            return Ok(false);
        };
        if overlay.removes(at, rule) {
            return Ok(false);
        }
        let selector = Selector::new().the(on_attr()).of(rule.clone());
        Ok(!committed(&line.view, selector, env).await?.is_empty())
    }

    /// The rule entities this line's committed tree files under `key`,
    /// where the footprint or the cache says; `None` where the tree is to
    /// be read.
    fn known(&self, index: Watch, key: &Entity) -> Option<Vec<Entity>> {
        let Some(head) = self.view.revision() else {
            return Some(Vec::new());
        };
        let cache = self.view.rule_cache();
        match index {
            Watch::On if !self.footprint.on.contains(key) => Some(Vec::new()),
            Watch::Reads if !self.footprint.reads.contains(key) => Some(Vec::new()),
            Watch::On => cache.triggers(key, head),
            Watch::Reads => cache.reads(key, head),
        }
    }

    /// The rule entities this line's committed tree files under `key`,
    /// read from it, and cached at its head.
    async fn committed_rules<Env: RuleEnv>(
        &self,
        index: Watch,
        key: &Entity,
        env: &Env,
    ) -> Result<Vec<Entity>, CommitError> {
        let Some(head) = self.view.revision() else {
            return Ok(Vec::new());
        };
        let the = match index {
            Watch::On => on_attr(),
            Watch::Reads => reads_attr(),
        };
        let selector = Selector::new().the(the).is(Value::Entity(key.clone()));
        let entities: Vec<Entity> = committed(&self.view, selector, env)
            .await?
            .into_iter()
            .map(|claim| claim.of)
            .collect();
        let cache = self.view.rule_cache();
        match index {
            Watch::On => cache.record_triggers(key.clone(), head.clone(), entities.clone()),
            Watch::Reads => cache.record_reads(key.clone(), head.clone(), entities.clone()),
        }
        Ok(entities)
    }

    /// Close `touched` over the deductive support graph: for each
    /// touched attribute, `dialog.rule/reads` names the deductive rules
    /// whose bodies read it; their conclusions' attributes are
    /// *derived-touched*, collected in `derived` whether or not they
    /// were touched already, and recurse until the frontier is
    /// exhausted.
    /// Composed from per-rule facts at dispatch time, never stored, so
    /// late-installed deductive rules are picked up automatically.
    /// Polarity is deliberately ignored across derived edges: through
    /// negation, an assertion of a base fact can retract a derived one.
    async fn expand_through_deduction<Env: RuleEnv>(
        &self,
        touched: &mut BTreeSet<Reach>,
        derived: &mut BTreeSet<Reach>,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<(), CommitError> {
        let mut frontier: Vec<Reach> = touched.iter().cloned().collect();
        while let Some(reach) = frontier.pop() {
            let probes = once(&reach).flat_map(Reach::probes);
            let readers = self.rules(Watch::Reads, probes, overlay, env).await?;
            for (reader, named) in readers {
                let Some(body) = self.deductive(&reader, &named, overlay, env).await? else {
                    continue;
                };
                for (_, field) in body.conclusion().with().iter() {
                    let reach = Reach::of(field.descriptor().the());
                    derived.insert(reach.clone());
                    if touched.insert(reach.clone()) {
                        frontier.push(reach);
                    }
                }
            }
        }
        Ok(())
    }

    /// Hydrate a deductive body: content-addressed cache, then overlay
    /// bytes, then the bytes a session layer or a committed tree holds.
    /// A dangling or undecodable entry yields `None`, skipped like any
    /// dangling index entry.
    async fn deductive<Env: RuleEnv>(
        &self,
        entity: &Entity,
        named: &Named,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<Option<DeductiveRule>, CommitError> {
        Ok(match self.rule(entity, named, overlay, env).await? {
            Some(Hydrated::Deductive(body)) => Some(body),
            _ => None,
        })
    }

    /// Hydrate the inductive rule stored at `entity`:
    /// content-addressed cache, then overlay bytes, then the bytes a
    /// session layer or a committed tree holds. A dangling trigger-index
    /// entry is skipped rather than failing the commit.
    async fn load<Env: RuleEnv>(
        &self,
        entity: &Entity,
        named: &Named,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<Option<InductiveRule>, CommitError> {
        Ok(match self.rule(entity, named, overlay, env).await? {
            Some(Hydrated::Inductive(rule)) => Some(rule),
            _ => None,
        })
    }

    /// The rule of `entity`: staged in the overlay, held in a session
    /// layer, or committed to the primary or a durable layer, the first
    /// found. A rule is named by its content, so any of them is the same
    /// rule.
    ///
    /// Undecodable bytes, or bytes whose content address is not the
    /// entity they were stored under, are forged or corrupt entries in
    /// the carved-out namespace: inert, like any dangling index entry,
    /// and so is a rule concluding a relation only the notation lays, as
    /// where a read resolves a stored rule
    /// ([`RuleCache::stored`](crate::RuleCache::stored)). This check is
    /// what makes the `dialog.rule/*` reserved-namespace carve-out safe.
    /// They hide no rule either: the body that hashes to the entity is
    /// looked for beside them ([`own_body`](crate::rules::own_body)), and in the next place where
    /// none here does. Each is judged once and remembered either way.
    ///
    /// Where a committed index names the rule, only the lines `named` are
    /// asked: a body in a line that does not name it is what a withdrawal
    /// left there. The first of them holds the rule but where something else
    /// stands in its place, and the others are read together only then. A
    /// rule no committed index names, one held in memory or installed by the
    /// round, is looked for in every line.
    async fn rule<Env: RuleEnv>(
        &self,
        entity: &Entity,
        named: &Named,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<Option<Hydrated>, CommitError> {
        let cache = self.view.rule_cache();
        let own = |bodies: Vec<Value>| cache.own(entity, bodies, true).and_then(Result::ok);
        for held in [&overlay.sources, &self.held.sources] {
            if let Some(rule) = held.get(entity).cloned().and_then(own) {
                return Ok(Some(rule));
            }
        }
        let lines = self.lines().map(|(_, line)| line);
        if named.is_empty() {
            for line in lines {
                if let Some(rule) = own(line.committed_bodies(entity, env).await?) {
                    return Ok(Some(rule));
                }
            }
            return Ok(None);
        }
        let mut naming = lines.enumerate().filter(|(at, _)| named.contains(at));
        if let Some((_, first)) = naming.next()
            && let Some(rule) = own(first.committed_bodies(entity, env).await?)
        {
            return Ok(Some(rule));
        }
        let rest: Vec<_> = naming.collect();
        let read = rest
            .iter()
            .map(|(_, line)| line.committed_bodies(entity, env));
        Ok(together(read).await?.into_iter().find_map(own))
    }

    /// `rule`, which derived, by what of it can wake another rule, and when
    /// it was installed. `None` where it is a rule no longer.
    async fn link<Env: RuleEnv>(
        &self,
        rule: &Entity,
        named: &Named,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<Option<Link>, CommitError> {
        let Some(body) = self.load(rule, named, overlay, env).await? else {
            return Ok(None);
        };
        let mut moves = Moves::of(&body);
        let mut reached = moves.concluded();
        self.expand_through_deduction(&mut reached, &mut moves.derived, overlay, env)
            .await?;
        let installed = self.installed(rule, named, env).await?;
        Ok(Some(Link::new(rule.clone(), installed, &body, moves)))
    }

    /// When `rule` was installed: since when the line its body is read from
    /// has held it. That is the first of the lines `named` that holds one, as
    /// [`rule`](Self::rule) reads it, so the replicas of one stack agree, and
    /// a line whose body no firing needed is not asked: its block may not be
    /// here, and no remote may answer. A rule no line holds, that memory holds
    /// or this commit saves, is newer than every one that is committed.
    async fn installed<Env: RuleEnv>(
        &self,
        rule: &Entity,
        named: &Named,
        env: &Env,
    ) -> Result<Installed, CommitError> {
        let lines = self.lines().map(|(_, line)| line);
        let mut naming = lines.enumerate().filter(|(at, _)| named.contains(at));
        let Some((_, first)) = naming.next() else {
            return Ok(Installed::Pending);
        };
        let mut since = first.held_since(rule, env).await?;
        if since.is_none() {
            let rest: Vec<_> = naming.collect();
            let read = rest.iter().map(|(_, line)| line.held_since(rule, env));
            since = together(read).await?.into_iter().flatten().next();
        }
        Ok(since.map_or(Installed::Pending, Installed::Committed))
    }

    /// Since when this line's tree has held the body of `rule`.
    async fn held_since<Env: RuleEnv>(
        &self,
        rule: &Entity,
        env: &Env,
    ) -> Result<Option<Standing>, CommitError> {
        fn probed(error: impl Into<DialogCorpusError>) -> CommitError {
            CommitError::probing("committed", error)
        }
        if self.view.revision().is_none() {
            return Ok(None);
        }
        let bodies = stored_source_selector(rule);
        let rows = crate::Select::from_view(self.view.clone(), bodies)
            .perform(env)
            .await
            .map_err(probed)?;
        let mut rows = Box::pin(rows);
        let mut since: Option<Standing> = None;
        while let Some(row) = rows.try_next().await.map_err(probed)? {
            let standing = Standing::new(row.first_standing());
            let Fact { of, is, .. } = row.to_owned().map_err(probed)?;
            if of != *rule || !is_body(&is) || judge_body(rule, &is).is_err() {
                continue;
            }
            since = Some(match since {
                Some(since) => since.min(standing),
                None => standing,
            });
        }
        Ok(since)
    }

    /// The effects of `acted` that a match they acted on holds for still in
    /// `settled`, the state the commit leaves. Why one could not be read joins
    /// `aside`, and one whose read failed is given back beside them.
    async fn holding<Env: RuleEnv>(
        &self,
        acted: BTreeMap<Entity, Acted>,
        settled: &QueryEnv<'_>,
        changes: &Changes,
        aside: &mut Vec<(Entity, String)>,
        env: &Env,
    ) -> Result<(Vec<Unended>, Vec<(Entity, CommitError)>), CommitError> {
        let overlay = OverlayTriggers::scan(changes);
        let mut holding = Vec::new();
        let mut unread = Vec::new();
        for (entity, acted) in acted {
            match self.is_sent(&acted.rule, &overlay, env).await {
                Ok(true) => continue,
                Ok(false) => {}
                // A layer does not say whether what the rule reads is a command.
                Err(error) => {
                    unread.push((entity, error));
                    continue;
                }
            }
            match still_holds(&acted, settled).await {
                Ok(Holding::Nothing) => {}
                Ok(Holding::Matches(matches, held)) => holding.push(Unended {
                    entity,
                    rule: acted.rule,
                    matches,
                    held,
                }),
                Ok(Holding::Unread(reason)) => aside.push((entity, reason)),
                Err(error) => unread.push((entity, error)),
            }
        }
        Ok((holding, unread))
    }

    /// Whether `rule` reads what is sent to it, a command or another row of
    /// a channel, where it must hold: that is gone once the commit has
    /// settled, and every match with it.
    async fn is_sent<Env: RuleEnv>(
        &self,
        rule: &InductiveRule,
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Result<bool, CommitError> {
        let mut concepts = Vec::new();
        for premise in &rule.analysis().premises {
            let Premise::Assert(proposition) = premise else {
                continue;
            };
            let channel = |layer: &Value| *layer == Value::Entity(channel_layer());
            match proposition {
                Proposition::Attribute(query) => {
                    if query.layer().as_constant().is_some_and(channel) {
                        return Ok(true);
                    }
                }
                Proposition::Concept(query) => {
                    let mut fields = query.predicate.with().iter();
                    if fields.any(|(_, field)| {
                        let layer = field.descriptor().layer();
                        layer.and_then(Term::as_constant).is_some_and(channel)
                    }) {
                        return Ok(true);
                    }
                    concepts.extend(commands_of(query));
                }
                _ => {}
            }
        }
        let verdicts = self.transients(&concepts, overlay, env).await;
        let verdicts: Result<Vec<bool>, _> = verdicts.into_iter().collect();
        Ok(verdicts?.contains(&true))
    }

    /// Whether each of `concepts` carries the `dialog.concept/transient`
    /// marker: the overlay's verdict wins (marked or unmarked in this very
    /// commit), then a session layer's, else a committed slice's,
    /// head-cached. What no cache answers is read together, over every
    /// line: most concepts are marked in none, which every line has to say. One
    /// that a line does not say, and none marks, has the error of that read.
    async fn transients<Env: RuleEnv>(
        &self,
        concepts: &[Entity],
        overlay: &OverlayTriggers,
        env: &Env,
    ) -> Vec<Result<bool, CommitError>> {
        let mut verdicts = Vec::with_capacity(concepts.len());
        let mut unread = Vec::new();
        for (at, concept) in concepts.iter().enumerate() {
            let mut lines = Vec::new();
            let known = self.known_transient(concept, overlay, &mut lines);
            verdicts.push(Ok(known));
            if !known {
                unread.extend(lines.into_iter().map(|(line, head)| (at, line, head)));
            }
        }
        let read = unread
            .iter()
            .map(|(at, line, head)| line.marked(head, &concepts[*at], env));
        for ((at, ..), marked) in unread.iter().zip(join_all(read).await) {
            if matches!(marked, Ok(true)) || matches!(verdicts[*at], Ok(false)) {
                verdicts[*at] = marked;
            }
        }
        verdicts
    }

    /// Whether `concept` is known to be marked without a read. Where it is
    /// not, the lines whose trees are to be asked are added to `unread`.
    fn known_transient<'s>(
        &'s self,
        concept: &Entity,
        overlay: &OverlayTriggers,
        unread: &mut Vec<(&'s Dispatch<'a>, &'s Revision)>,
    ) -> bool {
        if overlay.transient.contains(concept) {
            return true;
        }
        if overlay.unmarked.contains(concept) {
            return false;
        }
        if self.held.transient.contains(concept) {
            return true;
        }
        for (_, line) in self.lines() {
            let Some(head) = line.view.revision() else {
                continue;
            };
            match line.view.rule_cache().transient(concept, head) {
                Some(true) => return true,
                Some(false) => {}
                None => unread.push((line, head)),
            }
        }
        false
    }

    /// Whether this line's committed tree, at `head`, marks `concept`
    /// transient, read from it and cached.
    ///
    /// The marker is read in the attribute index, where it stands near the
    /// trigger index, whose blocks a replica that dispatches holds: one
    /// asked for by its concept is with that entity's facts, a round trip
    /// of its own. It is one key, however many concepts are marked.
    async fn marked<Env: RuleEnv>(
        &self,
        head: &Revision,
        concept: &Entity,
        env: &Env,
    ) -> Result<bool, CommitError> {
        let archive = self.view.archive();
        let store = crate::erased(env);
        let marker = claims(&archive, &head.tree, &TRANSIENT, Some(concept), store);
        let marker = marker
            .await
            .map_err(|error| CommitError::probing("committed", error))?;
        let verdict = !marker.is_empty();
        let cache = self.view.rule_cache();
        cache.record_transient(concept.clone(), head.clone(), verdict);
        Ok(verdict)
    }

    /// Whether a positive premise of `rule` over a transient concept (a
    /// command) has no row in the round view `view`, so the rule cannot
    /// conclude anything this round.
    ///
    /// Each such premise is evaluated alone, as the body reads it, against
    /// the view the body reads, until its first row. A conjunction one of
    /// whose members has no row has no row, and binding the member's
    /// variables to the rest of the body only removes rows, so a premise
    /// found empty here is empty in every evaluation of the body. That
    /// holds whatever the premise reads: transience only chooses which
    /// premises to look at, the ones that are empty in every round but the
    /// one a command is dispatched in, and cheap to look at. A transient
    /// concept that still holds durable rows, or that a deductive rule
    /// derives, is evaluated as it is and found to have them.
    ///
    /// A premise whose evaluation the rule or the data makes fail ends
    /// the firing too: it is set aside whole, its reason in `aside`
    /// ([`Judge::evaluation`]).
    async fn without_command<'v, Env>(
        &self,
        rule: &InductiveRule,
        overlay: &OverlayTriggers,
        view: &QueryEnv<'v>,
        env: &Env,
        aside: &mut Vec<String>,
    ) -> Result<bool, CommitError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        for premise in &rule.analysis().premises {
            let Premise::Assert(Proposition::Concept(query)) = premise else {
                continue;
            };
            let marked = self.transients(&commands_of(query), overlay, env).await;
            let marked = marked.into_iter().collect::<Result<Vec<bool>, _>>()?;
            if !marked.contains(&true) {
                continue;
            }
            let planned = || {
                Planner::with_types(vec![premise.clone()], rule.analysis().types.clone())
                    .plan(&Environment::new())
            };
            let mut plan = match planned() {
                Ok(plan) => Some(plan),
                Err(error) => {
                    aside.push(planning(rule, "its command premise", error));
                    return Ok(true);
                }
            };
            let first = view
                .setting_aside(|| {
                    // The first run takes the plan made above; a run
                    // again, once a rule of a cycle the read went round
                    // is set aside, plans the premise afresh.
                    let plan = plan
                        .take()
                        .unwrap_or_else(|| planned().expect("a premise planned once plans again"));
                    let mut rows = Box::pin(plan.evaluate(Match::new().seed(), view));
                    async move { rows.try_next().await }
                })
                .await;
            match first {
                Ok(Some(_)) => {}
                Ok(None) => return Ok(true),
                Err(error) => {
                    aside.push(evaluation(rule, "its command premise", error)?);
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Every committed `dialog.rule/source` body of a rule entity.
    async fn committed_bodies<Env>(
        &self,
        entity: &Entity,
        env: &Env,
    ) -> Result<Vec<Value>, CommitError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync,
    {
        if self.view.revision().is_none() {
            return Ok(Vec::new());
        }
        let bodies = stored_source_selector(entity);
        let claims = committed(&self.view, bodies, env).await?;
        Ok(source_bodies(sources_of(entity, claims)))
    }
}

/// Whether induction drops facts under `the`: version-control records
/// (which every commit writes) are excluded from the lag, so catching
/// up over N commits stimulates rules with the *data* those commits
/// changed, not their bookkeeping. What a rule is stored as and a command's
/// marker pass through, so a rule arriving by pull or raw commit
/// installs at this instant. A relation the notation declares
/// (`dialog.concept/value`) is no marker, and wakes no rule.
///
/// A commit whose every fact this drops is an inducing instant with an
/// empty delta; [`Branch::commit`](crate::Branch::commit) carries the
/// watermark over such a commit on that ground.
pub(crate) fn induction_ignores(the: &str) -> bool {
    the.starts_with("dialog.")
        && !the.starts_with("dialog.rule/")
        && the != "dialog.concept/transient"
}

/// What `reads` give, in their order, read together. One alone, as in most
/// commits, is awaited as it is.
async fn together<T>(
    mut reads: impl ExactSizeIterator<Item = impl Future<Output = Result<T, CommitError>>>,
) -> Result<Vec<T>, CommitError> {
    match reads.len() {
        0 => Ok(Vec::new()),
        1 => match reads.next() {
            Some(read) => Ok(vec![read.await?]),
            None => Ok(Vec::new()),
        },
        _ => try_join_all(reads).await,
    }
}

/// Collect the facts a selector matches on the line's committed
/// tree (no overlay — the cacheable slice).
async fn committed<Env>(
    view: &View<'_>,
    selector: Selector<Constrained>,
    env: &Env,
) -> Result<Vec<Fact>, CommitError>
where
    Env: Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<dialog_corpus::Preload>
        + Provider<dialog_corpus::Speculation>
        + Provider<Fork<RemoteSite, Resolve>>
        + dialog_common::Holds
        + ConditionalSync,
{
    let stream = crate::Select::from_view(view.clone(), selector)
        .perform(env)
        .await
        .map_err(|error| CommitError::probing("committed", error))?;
    stream
        .map(|item| item.and_then(|view| view.to_owned()))
        .try_collect()
        .await
        .map_err(|error| CommitError::probing("committed", error))
}

/// Collect the facts a selector matches in the layered view.
async fn select<'a>(
    view: &QueryEnv<'a>,
    selector: Selector<Constrained>,
) -> Result<Vec<Fact>, CommitError> {
    let stream = Provider::<Select<'_>>::execute(view, selector)
        .await
        .map_err(|error| CommitError::probing("dispatch", error))?;
    stream
        .map(|item| item.and_then(|view| view.to_owned()))
        .try_collect()
        .await
        .map_err(|error| CommitError::probing("dispatch", error))
}

/// An effect, and the matches it acted on that hold once the commit has
/// settled.
struct Unended {
    entity: Entity,
    rule: InductiveRule,
    matches: HashSet<Bound>,
    /// The facts it fires on, of the first of them.
    held: Vec<Fact>,
}

/// Where a firing writes what its matches derive, and how each match is
/// judged: transient heads into `transients`, durable heads
/// (novelty-checked against the view) into `novelty`, what they say of
/// the claims the view holds into `held_claims` (see
/// [`note_held_claim`]), and why a match, a seed or the firing was set
/// aside into `aside`.
struct Emits<'e> {
    /// The rule fired, by its entity.
    rule: &'e Entity,
    /// The state before the round, for a rule that writes nothing for a match
    /// it holds.
    stood: Option<&'e QueryEnv<'e>>,
    /// The durable heads the matches derive.
    novelty: &'e mut Changes,
    /// What the heads say of the claims the view holds.
    held_claims: &'e mut HeldClaims,
    /// The heads landing in a channel.
    transients: &'e mut Changes,
    /// Which rules derive the relations the round's heads write.
    derives: &'e mut Derives,
    /// How a match is judged.
    judge: Judge<'e>,
    /// Why what was set aside was.
    aside: &'e mut Vec<String>,
    /// The matches of an effect to write nothing for.
    leaves: Option<&'e HashSet<Bound>>,
    /// Whether the rule, written with no trigger, catches up in a migration: a
    /// match that would replace or take back a stored value is left, whole
    /// ([`undoes`]).
    catches_up: bool,
    /// Whether the rule's matches are to end though it has no trigger.
    ends: bool,
    /// The matches of a rule that are to end which its heads were written
    /// for, whether or not they changed anything.
    acted: Vec<Match>,
    /// The author's commands the round reads, where it reads any.
    commanded: Option<&'e Commanded>,
    /// Why a match that answers one of them cannot be written: the first.
    unanswered: &'e mut Option<CommitError>,
    /// The heads in a channel of the matches that answer one.
    handing: &'e mut Changes,
    /// The values stored facts gave those heads.
    stored: &'e mut hashbrown::HashSet<Value>,
    /// Each match, with all it writes, whether or not that changes anything,
    /// where they are to be noted ([`Firings::notes`]).
    turned: Option<Vec<Turned>>,
}

/// How a firing's matches are judged: against the layers the commit
/// holds, `held`, and with the line's rule cache, `cache`, which judges a
/// rule body a match derives ([`set_aside_cell`]).
///
/// A match that answers a command the commit's author sent and cannot be
/// written refuses the commit ([`commanded`]). Nothing else a rule derives
/// fails the commit that fires it: the rule may be one a peer wrote, and data
/// this replica did not write never makes its commits fail
/// (`.claude/rules/design-principles.md`). What such a firing meets is
/// therefore one of two things. What the rule or the data
/// it reads raises sets aside what it stopped, and is reported: a match
/// deriving a cell a commit would refuse, or whose head the data binds to
/// no layer, no text key or a key its collection cannot hold; a seed whose
/// evaluation raised an evaluation error; a firing in full whose
/// evaluation did. What the store fails with (an evaluation's
/// `EvaluationError::Store`, a probe's read), and a read of a layer that
/// stands at a claim this replica cannot read
/// (`EvaluationError::UnreadLayer`), fails the commit, which can
/// run again: setting the firing aside would drop what it derives for
/// good, as no later commit fires it again for this one's writes.
#[derive(Clone, Copy)]
struct Judge<'c> {
    /// The layers the commit holds.
    held: Option<Held<'c>>,
}

/// The reason `rule` is set aside where evaluating it raised `error`,
/// `what` saying what of it the error stopped; or, for the store's
/// failure, the commit's (see [`Judge`]).
fn evaluation(
    rule: &InductiveRule,
    what: &str,
    error: EvaluationError,
) -> Result<String, CommitError> {
    match error {
        EvaluationError::Store(_) => Err(CommitError::Induction(format!(
            "rule {}, {what}: {error}",
            rule.this()
        ))),
        // A layer standing at a claim this replica cannot read fails the
        // read that takes it, and the commit with it, naming the layer
        // and the block: the rule did not raise it, and setting the
        // firing aside would answer the layer as empty.
        EvaluationError::UnreadLayer {
            layer,
            tree,
            reason,
        } => Err(CommitError::Fact(DialogCorpusError::UnreadLayer {
            layer,
            tree,
            reason,
        })),
        error => Ok(format!(
            "rule {} was set aside in {what}, whose evaluation raised: {error}",
            rule.this()
        )),
    }
}

/// The reason `rule` is set aside where planning `what` of it failed: a
/// plan is the rule's, whatever the store holds.
fn planning(rule: &InductiveRule, what: &str, error: impl Display) -> String {
    format!(
        "rule {} was set aside in {what}, which did not plan: {error}",
        rule.this()
    )
}

/// `composite` with what `changes` writes, as a round reads it: the writes
/// in the primary, the composite with those of the memory layers it holds
/// applied, and the writes in every other layer.
fn staged(composite: &Composite, changes: &Changes) -> (Staged, Composite, Vec<Staged>) {
    let written = Staged::from(changes.clone());
    let mut layered = composite.clone();
    let mut shares: Vec<Staged> = Vec::new();
    for (layer, share) in written.shares() {
        if !layered.absorb(layer, share, Moment::PENDING) {
            shares.push(Staged::from(share.clone()).in_layer(layer.clone()));
        }
    }
    (written, layered, shares)
}

/// What a firing emits, kept from everything.
#[derive(Default)]
struct Scratch {
    novelty: Changes,
    held_claims: HeldClaims,
    transients: Changes,
    derives: Derives,
    aside: Vec<String>,
    unanswered: Option<CommitError>,
    handing: Changes,
    stored: hashbrown::HashSet<Value>,
}

impl Scratch {
    fn emits<'e>(&'e mut self, rule: &'e Entity) -> Emits<'e> {
        Emits {
            rule,
            novelty: &mut self.novelty,
            held_claims: &mut self.held_claims,
            transients: &mut self.transients,
            derives: &mut self.derives,
            judge: Judge { held: None },
            aside: &mut self.aside,
            leaves: None,
            catches_up: false,
            stood: None,
            ends: false,
            acted: Vec::new(),
            commanded: None,
            unanswered: &mut self.unanswered,
            handing: &mut self.handing,
            stored: &mut self.stored,
            turned: None,
        }
    }
}

/// Make the reads the first round makes for the effects that `arrived`, what
/// came into each layer, wakes beside `changes`, and drop what they find: the
/// round then finds them held. The effects are fired as the round fires them,
/// into nothing: those of `only`, where it names some.
async fn foresee<Env: RuleEnv>(
    dispatch: &Dispatch<'_>,
    Reads {
        composite,
        declarations,
        ..
    }: Reads<'_>,
    changes: &Changes,
    arrived: Vec<(Entity, Vec<Instruction>)>,
    only: Option<&BTreeSet<Entity>>,
    env: &Env,
) -> Result<(), CommitError> {
    let mut stimulus = Stimulus::default();
    stimulus.land(changes.clone().into_instructions());
    stimulus.land_layered(changes);
    let from = stimulus.rows.len();
    for (layer, rows) in arrived {
        stimulus.land_in(layer, rows);
    }
    let arrived = from..stimulus.rows.len();
    let rows = stimulus.rows.iter().filter_map(Instruction::asserted);
    let rows = rows.cloned();
    let rows: Vec<Fact> = rows.collect();

    let overlay = OverlayTriggers::scan(changes);
    let relations = rows.iter().map(|row| Reach::Relation(row.the.clone()));
    let mut touched: BTreeSet<Reach> = relations.collect();
    let mut derived = BTreeSet::new();
    dispatch
        .expand_through_deduction(&mut touched, &mut derived, &overlay, env)
        .await?;
    let probes = touched.iter().flat_map(Reach::probes);
    let mut woken = dispatch.rules(Watch::On, probes, &overlay, env).await?;
    if let Some(only) = only {
        woken.retain(|rule, _| only.contains(rule));
    }
    if woken.is_empty() {
        return Ok(());
    }
    let loaded = woken.iter().map(async |(entity, named)| {
        let rule = dispatch.load(entity, named, &overlay, env).await?;
        Ok(rule.map(|rule| (entity, rule)))
    });
    let mut dormancy = Dormancy::new(declarations);
    let mut firing = Vec::new();
    for (entity, rule) in together(loaded).await?.into_iter().flatten() {
        if let Some(trigger) = Trigger::of(&rule).filter(|trigger| trigger.wakes(&rows, &derived))
            && !dormancy.sleeps(&rule, &dispatch.view, env).await?
        {
            firing.push((entity, rule, trigger));
        }
    }
    let (written, layered, shares) = staged(composite, changes);
    let view = QueryEnv::over(layered, Ephemeral::default(), env)
        .with_layers(once(written).chain(shares).collect())
        .keeping_judged()
        .driving(Provider::<dialog_corpus::Speculation>::execute(env, ()).await);
    // A premise is read once the rules concluding it are known, which may take
    // a block of the rule index. What is stored of the entity that woke the
    // rule is asked for beside that.
    let mut cells = HashSet::new();
    for (_, rule, trigger) in &firing {
        cells.extend(trigger.cells(rule, &rows, &stimulus, &derived));
    }
    let mut stored = cells_ahead(&view, cells).fuse();
    let fired = firing.iter().map(async |(entity, rule, trigger)| {
        // Each entity's rows apart, so none waits for another's.
        let mut seeds: BTreeMap<Entity, Vec<Fact>> = BTreeMap::new();
        let full = trigger.in_full(&premise_reach(rule).direct, &derived);
        if !full {
            for row in trigger.rows(&stimulus) {
                seeds.entry(row.of.clone()).or_default().push(row);
            }
        }
        let seeded = seeds.values().map(async |rows| {
            let mut scratch = Scratch::default();
            fire_seeded(rule, false, rows, &view, &mut scratch.emits(entity)).await
        });
        together(seeded).await?;
        if !full {
            return Ok(());
        }
        let before = trigger
            .derived(&derived)
            .then(|| arrivals_undone(&view, composite, stimulus.placed(&arrived), &[]));
        let before = before.as_ref();
        let aside = &mut Vec::new();
        let matches = triggered_matches(rule, trigger, false, &stimulus, &view, before, aside);
        // Each match apart too: what one writes is read beside another's.
        let emitted = Box::pin(matches).await?.into_iter().map(async |matched| {
            let mut scratch = Scratch::default();
            emit_matches(
                rule,
                false,
                vec![matched],
                &view,
                &mut scratch.emits(entity),
            )
            .await
        });
        together(emitted).await?;
        Ok(())
    });
    beside(Box::pin(together(fired)), &mut stored).await?;
    Ok(())
}

/// Evaluate one rule's body against the frozen round view and emit its
/// head for every binding into `emits`. An evaluation in full that raises
/// an error stops there, its stream ending, so the matches it would have
/// found after it are unknown: the firing is set aside whole.
async fn fire<'a>(
    rule: &InductiveRule,
    transient_head: bool,
    view: &QueryEnv<'a>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    #[cfg(test)]
    oracle::fired_in_full();
    let matches: Vec<Match> = match view
        .setting_aside(|| {
            view.collect(
                rule.plan(&Environment::new())
                    .evaluate(Match::new().seed(), view),
            )
        })
        .await
    {
        Ok(matches) => matches,
        Err(error) => {
            emits
                .aside
                .push(evaluation(rule, "its firing in full", error)?);
            return Ok(());
        }
    };
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// As [`fire`], for a rule with no trigger that writes for the matches that
/// came to hold in the round alone: they are read at the entities `stimulus`
/// can have moved, over the state before and `view`, where those can be told,
/// and else everywhere. `emits` holds the state before.
async fn fire_new<'a>(
    rule: &InductiveRule,
    transient_head: bool,
    stimulus: &Stimulus,
    view: &QueryEnv<'a>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    let moved = match emits.stood {
        Some(before) => moved_matches(rule, stimulus, view, before, emits.aside).await?,
        None => None,
    };
    match moved {
        Some(matches) if matches.is_empty() => Ok(()),
        Some(matches) => emit_matches(rule, transient_head, matches, view, emits).await,
        None => fire(rule, transient_head, view, emits).await,
    }
}

/// As [`fire`], for every binding but those `met` holds too, a state the rule
/// ran over: a rule that a durable layer runs apart from its stack. The two are read together.
async fn fire_unmet<'a>(
    rule: &InductiveRule,
    transient_head: bool,
    view: &QueryEnv<'a>,
    met: &QueryEnv<'a>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    let over = async |env: &QueryEnv<'a>| {
        let plan = rule.plan(&Environment::new());
        let matches =
            env.setting_aside(|| env.collect(plan.clone().evaluate(Match::new().seed(), env)));
        matches.await
    };
    let (matches, met) = join(over(view), over(met)).await;
    let (mut matches, met) = match (matches, met) {
        (Ok(matches), Ok(met)) => (matches, met),
        (Err(error), _) | (_, Err(error)) => {
            emits
                .aside
                .push(evaluation(rule, "its firing in full", error)?);
            return Ok(());
        }
    };
    let met: HashSet<_> = met.iter().map(bound).collect();
    matches.retain(|matched| !met.contains(&bound(matched)));
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// The concepts whose being a command makes `query` a read of one: its own,
/// and that of each fact it reads. An effect reads what it fires on of one
/// entity together, a command's facts beside others of it.
fn commands_of(query: &ConceptQuery) -> Vec<Entity> {
    let mut concepts = vec![query.predicate.this()];
    if query.predicate.with().iter().nth(1).is_some() {
        let fields = query.predicate.with().iter();
        concepts.extend(fields.map(|(_, field)| ConceptDescriptor::of_attribute(field).this()));
    }
    concepts
}

/// How many rules that take the place of others are evaluated at once: what they
/// read over a tree held in part is asked for together, and what they give is
/// held until each is fired.
const FIRED_TOGETHER: usize = 64;

/// What a rule matches, evaluated in full.
type Matched = Result<Vec<Match>, EvaluationError>;

/// What each rule of `group` matches over `view`, and what those that `went`
/// for it matched over `met`.
async fn replaced<'w>(
    group: &[(&Entity, &InductiveRule)],
    went: impl Fn(&Entity) -> &'w [InductiveRule],
    view: &QueryEnv<'_>,
    met: &QueryEnv<'_>,
) -> HashMap<Entity, (Matched, Vec<Matched>)> {
    let rules: Vec<&InductiveRule> = group.iter().map(|(_, rule)| *rule).collect();
    let earlier: Vec<&InductiveRule> = group.iter().flat_map(|(entity, _)| went(entity)).collect();
    let (now, earlier) = join(all_in_full(&rules, view), all_in_full(&earlier, met)).await;
    let mut earlier = earlier.into_iter();
    zip(group, now)
        .map(|((entity, _), now)| {
            let earlier = earlier.by_ref().take(went(entity).len()).collect();
            (Entity::clone(entity), (now, earlier))
        })
        .collect()
}

/// Every match of each of `rules` over `env`, evaluated beside each other.
async fn all_in_full(rules: &[&InductiveRule], env: &QueryEnv<'_>) -> Vec<Matched> {
    let plans: Vec<_> = (rules.iter())
        .map(|rule| rule.plan(&Environment::new()))
        .collect();
    let evaluate = async || {
        let reads = plans.iter().map(|plan| {
            let rows = plan.clone().evaluate(Match::new().seed(), env);
            rows.try_collect::<Vec<Match>>()
        });
        let mut found = env.drive(join_all(reads)).await;
        let itself = |found: &Matched| matches!(found, Err(EvaluationError::ReadsItself { .. }));
        match found.iter().position(itself) {
            Some(at) => found.swap_remove(at).map(|_| Vec::new()),
            None => Ok(found),
        }
    };
    match env.setting_aside(evaluate).await {
        Ok(found) => found,
        // One closes a cycle that nothing sets aside. Alone, each says its own.
        Err(_) => {
            let mut found = Vec::with_capacity(rules.len());
            for rule in rules {
                found.push(in_full(rule, env).await);
            }
            found
        }
    }
}

/// As [`fire`], for a rule that takes the place of the effects that `went`,
/// which ran over the state before: a match is left out where they wrote all
/// that it writes, each fact for itself, so that what a person took back of it
/// stays away. One that writes anything they did not is written whole. What the
/// rule matches and what they did were `found` before.
async fn fire_for<'a>(
    rule: &InductiveRule,
    went: &[InductiveRule],
    transient_head: bool,
    view: &QueryEnv<'a>,
    (matches, earlier): (Matched, Vec<Matched>),
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    let mut matches = match matches {
        Ok(matches) => matches,
        Err(error) => {
            emits
                .aside
                .push(evaluation(rule, "its firing in full", error)?);
            return Ok(());
        }
    };
    let mut wrote = HashSet::new();
    for (went, matches) in zip(went, earlier) {
        match matches {
            Ok(matches) => {
                let heads = written_heads(went, &matches).into_iter().flatten();
                wrote.extend(heads.flatten().map(said));
            }
            // One that does not evaluate wrote nothing.
            Err(error) => {
                evaluation(went, "its firing in full", error)?;
            }
        }
    }
    matches.retain(|matched| match written_head(rule, matched) {
        Ok(cells) if !cells.is_empty() => {
            !cells.into_iter().all(|cell| wrote.contains(&said(cell)))
        }
        _ => true,
    });
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// Every match of `rule` over `env`.
fn in_full<'e>(
    rule: &'e InductiveRule,
    env: &'e QueryEnv<'_>,
) -> Untyped<'e, Result<Vec<Match>, EvaluationError>> {
    let plan = rule.plan(&Environment::new());
    let evaluate = move || env.collect(plan.clone().evaluate(Match::new().seed(), env));
    Box::pin(async move { env.setting_aside(evaluate).await })
}

/// What `cell` says of which fact, in which layer.
fn said(cell: WrittenCell) -> (Polarity, Entity, Relation, Value, Option<Entity>) {
    let (polarity, of, the, is, _, _, layer) = cell;
    (polarity, of, the, is, layer)
}

/// The reach of a rule's premises, split three ways: positive concept
/// premises (seedable by an assert/replace row), `unless` premises
/// (only enabled by removal, never seedable), and positive premises
/// that read an attribute directly, which a seed does not bind: a
/// round touching one evaluates the rule in full. A direct read under
/// `unless` is an `unless` premise like any other.
///
/// The premises are the rule's as written: a read of a keyed
/// collection by key reaches the collection, where the premises it
/// runs as read a relation a variable names, which reaches nothing; and
/// a retraction of a whole cell reads the cell to retract it, which
/// does not wake the rule.
fn premise_reach(rule: &InductiveRule) -> PremiseReach {
    use dialog_query::Negation;
    use dialog_query::rule::statement::direct_reach;

    let analysis = rule.analysis();
    let premises = match &analysis.authored {
        Some(authored) => &authored.premises,
        None => &analysis.premises,
    };
    let mut reach = PremiseReach::default();
    for premise in premises {
        let (proposition, negated) = match premise {
            Premise::Assert(proposition) => (proposition, false),
            Premise::Unless(Negation(proposition)) => (proposition, true),
        };
        if let Proposition::Concept(query) = proposition {
            let target = if negated {
                &mut reach.unless
            } else {
                &mut reach.positive
            };
            for (_, field) in query.predicate.with().iter() {
                target.insert(Reach::of(field.descriptor().the()));
            }
        } else if let Some(read) = direct_reach(proposition) {
            if negated {
                reach.unless.insert(read);
            } else {
                reach.direct.insert(read);
            }
        }
    }
    reach
}

/// Whether `rule` reads the records that wake no rule
/// ([`induction_ignores`]).
fn reads_records(rule: &InductiveRule) -> bool {
    let PremiseReach {
        positive,
        unless,
        direct,
    } = premise_reach(rule);
    let mut reads = positive.iter().chain(&unless).chain(&direct);
    reads.any(is_record)
}

/// Whether `reach` is one of the records that wake no rule.
fn is_record(reach: &Reach) -> bool {
    matches!(reach, Reach::Relation(the) if induction_ignores(the.as_str()))
}

/// The facts `matched` rests on: each relation a premise names, with the entity
/// and the value the match has there.
fn rests_on(rule: &InductiveRule, matched: &Match) -> Vec<Rests> {
    use dialog_query::Negation;
    use dialog_query::rule::statement::direct_reach;

    let value = |term: &Term<Any>| match matched.lookup(term) {
        Ok(Binding::Present(value)) => Some(value),
        _ => None,
    };
    let entity = |term: &Term<Any>| match value(term) {
        Some(Value::Entity(entity)) => Some(entity),
        _ => None,
    };
    let mut facts = Vec::new();
    for premise in &rule.analysis().premises {
        let (proposition, unless) = match premise {
            Premise::Assert(proposition) => (proposition, false),
            Premise::Unless(Negation(proposition)) => (proposition, true),
        };
        if let Proposition::Concept(query) = proposition {
            let of = query.terms.get("this").and_then(entity);
            for (name, field) in query.predicate.with().iter() {
                facts.push(Rests {
                    the: Reach::of(field.descriptor().the()),
                    of: of.clone(),
                    is: query.terms.get(name).and_then(value),
                    unless,
                });
            }
        } else if let Some(the) = direct_reach(proposition) {
            let (of, is) = match proposition {
                Proposition::Attribute(query) => {
                    (entity(&Term::from(query.of())), value(query.is()))
                }
                // One that found nothing rests on that.
                Proposition::OptionalAttribute(query) => (entity(&Term::from(query.of())), None),
                _ => (None, None),
            };
            facts.push(Rests {
                the,
                of,
                is,
                unless,
            });
        }
    }
    facts
}

/// What a rule's premises read, as [`premise_reach`] splits it.
#[derive(Default)]
struct PremiseReach {
    /// What positive concept premises read.
    positive: BTreeSet<Reach>,
    /// What `unless` premises read, through a concept or directly.
    unless: BTreeSet<Reach>,
    /// What positive premises reading an attribute directly read.
    direct: BTreeSet<Reach>,
}

impl PremiseReach {
    /// All of it, as the rule indexes name it.
    fn indexed(&self) -> BTreeSet<Entity> {
        let reads = self.positive.iter().chain(&self.unless);
        let reads = reads.chain(&self.direct);
        reads.filter_map(Reach::on_entity).collect()
    }
}

/// Delta-restricted firing: bind stimulus rows into every positive
/// concept premise that names their attributes, then evaluate the body
/// with those bindings fixed — the remaining premises join against the
/// frozen view through the planner as usual. Every new match this
/// round must bind at least one new row into at least one positive
/// premise (removal-enabled and derived-premise firings take the
/// full-body path instead), so seeding is complete for this candidate
/// class while costing the delta's join fan-out, not relation size.
///
/// Several rows of one entity that [`seed_groups`] finds combinable are
/// first bound into one evaluation. It finds every match of the rows
/// seeded one by one when it finds any (see [`seed_groups`] for why);
/// when it finds none, the rows are seeded one by one.
///
/// A seed whose evaluation raises an error the rule or the data made
/// finds nothing, and is set aside with its reason in `emits`: a group's
/// rows are then seeded one by one, so a row's error costs that row's
/// matches alone, and the other rows' land.
async fn fire_seeded<'a>(
    rule: &InductiveRule,
    transient_head: bool,
    rows: &[Fact],
    view: &QueryEnv<'a>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    #[cfg(test)]
    let before = (
        emits.novelty.clone(),
        emits.held_claims.clone(),
        emits.transients.clone(),
        emits.aside.clone(),
    );
    let matches = seeded_matches(rule, rows, view, Seeding::Grouped, emits.aside).await?;
    if !matches.is_empty() {
        emit_matches(rule, transient_head, matches, view, emits).await?;
    }
    // The oracle's own reads are not the firing's.
    #[cfg(test)]
    let read = oracle::rows_read();
    #[cfg(test)]
    oracle::agrees(rule, transient_head, rows, view, before, emits).await?;
    #[cfg(test)]
    oracle::forget_rows(oracle::rows_read() - read);
    Ok(())
}

/// Fire `rule`, an effect with no trigger, for what the facts `retracted`
/// uncovered: a premise that reads the one value of a cell reads the next one
/// once the newest is taken back, and that one is as new to the rule as a row
/// asserted. Each such premise is read at the entity of the fact, whatever
/// value stands there now, and at no other. A cell one of the rows `asserted`
/// is of was seeded by it.
async fn fire_uncovered(
    rule: &InductiveRule,
    transient_head: bool,
    (retracted, asserted): (&[&Fact], &[Fact]),
    view: &QueryEnv<'_>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    if retracted.is_empty() {
        return Ok(());
    }
    let mut matches: Vec<Match> = Vec::new();
    for (at, premise) in rule.analysis().premises.iter().enumerate() {
        let Premise::Assert(Proposition::Concept(query)) = premise else {
            continue;
        };
        let uncovers = |row: &Fact| {
            query.predicate.with().iter().any(|(_, field)| {
                field.cardinality() == dialog_query::Cardinality::One
                    && Reach::of(field.descriptor().the()).covers(&row.the)
            })
        };
        let entities: BTreeSet<&Entity> = retracted
            .iter()
            .filter(|row| uncovers(row))
            .filter(|row| {
                !asserted
                    .iter()
                    .any(|it| it.of == row.of && it.the == row.the)
            })
            .map(|row| &row.of)
            .collect();
        if entities.is_empty() {
            continue;
        }
        let named = subject_named(rule, at);
        let (query, premises) = match &named {
            Some((premises, query)) => (query, Some(premises.as_slice())),
            None => (query, None),
        };
        for of in entities {
            let seeded = || {
                let (mut matched, mut scope) = (Match::new(), Environment::new());
                let this = (query.terms.get("this"), Value::Entity(of.clone()));
                bind_seed(&mut matched, &mut scope, this.0, this.1).then_some((matched, scope))
            };
            match evaluate_seeded(rule, premises, seeded, view).await {
                Ok(found) => matches.extend(found),
                Err(failed) => {
                    let what = format!("its firing for a fact of {of} taken back");
                    emits.aside.push(match failed {
                        Seeded::Evaluation(error) => evaluation(rule, &what, error)?,
                        Seeded::Planning(error) => planning(rule, &what, error),
                    });
                }
            }
        }
    }
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// How [`seeded_matches`] binds a premise's rows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Seeding {
    /// Each row alone: the reference the grouped seeding must equal.
    #[cfg_attr(not(test), allow(dead_code))]
    PerRow,
    /// Combinable rows of one entity together, falling back to each
    /// alone when together they find nothing.
    Grouped,
}

/// The matches a seeded firing of `rule` finds for `rows`, in the order
/// seeding the rows one by one finds them: a group's matches stand at
/// its first row, and a row seeded alone after its group found nothing
/// stands at its own. The order is what [`emit_matches`] writes in, and
/// two matches writing one transient cell under `last` are decided by
/// it: the later replaces the earlier.
///
/// A seed whose evaluation the rule or the data makes fail finds nothing,
/// and its reason joins `aside`: a group that fails is seeded row by row
/// instead, as one that finds nothing is, so only a row that fails alone
/// is set aside.
async fn seeded_matches<'a>(
    rule: &InductiveRule,
    rows: &[Fact],
    view: &QueryEnv<'a>,
    seeding: Seeding,
    aside: &mut Vec<String>,
) -> Result<Vec<Match>, CommitError> {
    let mut seeds: Vec<(usize, Seed)> = Vec::new();
    for (at, premise) in rule.analysis().premises.iter().enumerate() {
        let Premise::Assert(Proposition::Concept(query)) = premise else {
            continue;
        };
        // A premise that leaves its subject unnamed is seeded with the
        // subject named, so the seed binds the entity its rows are
        // about (see [`subject_named`]).
        let (premises, query) = match subject_named(rule, at) {
            Some((premises, query)) => (Some(premises), query),
            None => (None, query.clone()),
        };
        // A stored number is read through the type the rule gives the variable
        // too, so a row's is: a 7.5 of a field of any type is the 7 of the
        // `integer` it is written into, and the rule finds in the store the
        // number it was woken by.
        let query = match rows.iter().any(|row| row.is.data_type().is_number()) {
            true => Planner::typed(query, &rule.analysis().types),
            false => query,
        };
        let groups = match seeding {
            Seeding::Grouped => seed_groups(&query, rows),
            Seeding::PerRow => (0..rows.len()).map(|at| vec![at]).collect(),
        };
        if !groups.is_empty() {
            let seed = Seed {
                premises,
                query,
                groups,
            };
            seeds.push((at, seed));
        }
    }
    // Every seed reads the frozen view alone, so none waits for another.
    let mut found: Vec<((usize, usize), Vec<Match>)> = Vec::new();
    {
        let mut seeded: Vec<Untyped<'_, _>> = Vec::new();
        for (premise, seed) in &seeds {
            for group in &seed.groups {
                seeded.push(Box::pin(async move {
                    let seeded = seeded_group(rule, seed, group, rows, view, seeding);
                    (*premise, seeded.await)
                }));
            }
        }
        let mut seeded = stream::iter(seeded).buffered(SEEDS_TOGETHER);
        while let Some((premise, seeded)) = seeded.next().await {
            let (matches, reasons) = seeded?;
            found.extend(
                matches
                    .into_iter()
                    .map(|(at, found)| ((premise, at), found)),
            );
            aside.extend(reasons);
        }
    }
    // Groups come in the order of their first rows, so only rows
    // seeded alone after their group found nothing are out of
    // place; a stable sort puts them back between the others.
    found.sort_by_key(|(at, _)| *at);
    Ok(found.into_iter().flat_map(|(_, found)| found).collect())
}

/// How many seeds of one firing are evaluated at a time.
const SEEDS_TOGETHER: usize = 16;

/// A concept premise as the rows that touch it are bound into it.
struct Seed {
    /// The rule's premises with this one's subject named, where the rule
    /// leaves it unnamed.
    premises: Option<Vec<Premise>>,
    query: ConceptQuery,
    /// The rows bound together, each by its place among them.
    groups: Vec<Vec<usize>>,
}

/// What one group of rows of `seed` finds, keyed by the row it stands at,
/// and why a row found nothing (see [`seeded_matches`]).
async fn seeded_group(
    rule: &InductiveRule,
    seed: &Seed,
    group: &[usize],
    rows: &[Fact],
    view: &QueryEnv<'_>,
    #[cfg_attr(not(test), allow(unused_variables))] seeding: Seeding,
) -> Result<(Vec<(usize, Vec<Match>)>, Vec<String>), CommitError> {
    let (premises, query) = (seed.premises.as_deref(), &seed.query);
    #[cfg(test)]
    if seeding == Seeding::Grouped {
        oracle::count(if group.len() > 1 { 1 } else { group.len() });
    }
    if group.len() > 1 {
        let together = group.iter().map(|&at| &rows[at]);
        match evaluate_seed(rule, premises, query, together, view).await {
            Ok(together) if !together.is_empty() => {
                return Ok((vec![(group[0], together)], Vec::new()));
            }
            Ok(_) => {}
            // The group's error is some row's, or arises only
            // with the rows together: each row alone says which.
            Err(Seeded::Evaluation(
                error @ (EvaluationError::Store(_) | EvaluationError::UnreadLayer { .. }),
            )) => {
                evaluation(rule, "a seeded firing", error)?;
            }
            Err(_) => {}
        }
    }
    #[cfg(test)]
    if seeding == Seeding::Grouped && group.len() > 1 {
        oracle::count(group.len());
    }
    let (mut found, mut aside) = (Vec::with_capacity(group.len()), Vec::new());
    for &at in group {
        match evaluate_seed(rule, premises, query, [&rows[at]], view).await {
            Ok(alone) => found.push((at, alone)),
            Err(failed) => {
                let what = format!("its firing seeded by {} of {}", rows[at].the, rows[at].of);
                aside.push(match failed {
                    Seeded::Evaluation(error) => evaluation(rule, &what, error)?,
                    Seeded::Planning(error) => planning(rule, &what, error),
                });
            }
        }
    }
    Ok((found, aside))
}

/// Evaluates `rule` with `rows` bound into `query` (see [`seed`]); no
/// matches when the rows do not bind it.
async fn evaluate_seed<'a, 'r>(
    rule: &InductiveRule,
    premises: Option<&[Premise]>,
    query: &ConceptQuery,
    rows: impl IntoIterator<Item = &'r Fact> + Clone,
    view: &QueryEnv<'a>,
) -> Result<Vec<Match>, Seeded> {
    evaluate_seeded(rule, premises, || seed(query, rows.clone()), view).await
}

/// Evaluates `rule` with what `seeded` binds fixed; no matches where it binds
/// nothing. `premises` are the rule's with the subject of the premise seeded
/// named, when the rule leaves it unnamed ([`subject_named`]); they are planned
/// under the types the rule was analyzed to, which say nothing of the one
/// variable added.
async fn evaluate_seeded(
    rule: &InductiveRule,
    premises: Option<&[Premise]>,
    seeded: impl Fn() -> Option<(Match, Environment)>,
    view: &QueryEnv<'_>,
) -> Result<Vec<Match>, Seeded> {
    let planned = || {
        let Some((matched, scope)) = seeded() else {
            return Ok(None);
        };
        let analysis = rule.analysis();
        let body = || premises.map_or_else(|| analysis.premises.clone(), <[Premise]>::to_vec);
        // Made for a plan with a step that makes a value alone: a body is
        // planned for each row that fires it, and few make one.
        let maker = || Maker::new([rule.this()], body(), analysis.types.clone());
        let plan =
            Planner::with_types(body(), analysis.types.clone()).plan_seeded(&scope, &matched)?;
        Ok(plan.map(|plan| (plan.made_by(maker), matched)))
    };
    let Some(first) = planned().map_err(|error: TypeError| Seeded::Planning(error.to_string()))?
    else {
        return Ok(Vec::new());
    };
    let mut first = Some(first);
    view.setting_aside(|| {
        // The first run takes the seed and the plan made above; a run
        // again, once a rule of a cycle the body went round is set aside,
        // seeds and plans the body afresh.
        let (plan, matched) = first.take().unwrap_or_else(|| {
            planned()
                .ok()
                .flatten()
                .expect("a body seeded and planned once is seeded and planned again")
        });
        view.collect(plan.evaluate(matched.seed(), view))
    })
    .await
    .map_err(Seeded::Evaluation)
}

/// Why a seed found no matches: its plan or its evaluation failed.
enum Seeded {
    /// The premises with the subject named did not plan.
    Planning(String),
    /// The evaluation raised an error.
    Evaluation(EvaluationError),
}

/// The premises of `rule` with the subject of the concept premise at
/// `at` named, and that premise as it then reads; `None` when the
/// premise names its subject already, with a variable or a constant.
///
/// A row is a fact of one entity, and it matches a premise as a field
/// of that entity. So the matches a row newly makes through a premise
/// are those where the premise is read at the row's entity. A premise
/// that gives `this` no variable leaves [`seed`] nothing to bind the
/// entity to: the row's value alone would be bound, the premise read at
/// every entity holding that value, and the rule fired for entities
/// the commit did not touch. Naming the subject, in a variable nothing
/// else in the rule reads, gives the seed its place. The variable binds
/// what the unnamed subject matched and constrains nothing else, so a
/// full evaluation finds the same matches with it or without.
fn subject_named(rule: &InductiveRule, at: usize) -> Option<(Vec<Premise>, ConceptQuery)> {
    let premises = &rule.analysis().premises;
    let Premise::Assert(Proposition::Concept(query)) = &premises[at] else {
        return None;
    };
    match query.terms.get("this") {
        None | Some(Term::Variable { name: None, .. }) => {}
        Some(_) => return None,
    }

    // A name no premise, head field or key operand of the rule has: a
    // match binds it, and nothing may read it by accident.
    let mut taken: BTreeSet<String> = BTreeSet::from(["this".to_string()]);
    for premise in premises {
        for (_, term) in premise.parameters().iter() {
            if let Some(name) = term.name() {
                taken.insert(name.to_string());
            }
        }
    }
    for (name, _) in rule.conclusion().with().iter() {
        taken.insert(name.to_string());
        taken.insert(The::key_operand(name));
    }
    taken.extend(rule.writes().variables());
    let mut subject = String::from("subject");
    while taken.contains(&subject) {
        subject.push('\'');
    }

    let mut query = query.clone();
    query
        .terms
        .insert("this".to_string(), Term::<Any>::var(subject));
    let mut premises = premises.clone();
    premises[at] = Premise::Assert(Proposition::Concept(query.clone()));
    Some((premises, query))
}

/// The rows of `rows` that may seed `query` together: the rows of one
/// entity that each bind exactly one field of the premise, a single
/// attribute (not a collection's half, whose key varies by row) read
/// under `last`, no two of them the same field. Every other row is a
/// group of its own; a row naming no field of the premise is in none.
///
/// Bound together, a group finds the matches where every field holds
/// its row's value. Each row alone binds its own field and reads the
/// others free, and a free field under `last` reads the one value its
/// cell elects in the round view. A seeded read yields a row's value
/// only when that value is the one elected. So when the group finds any
/// match, every field's elected value is its row's value, each row alone
/// reads exactly the frame the group bound, and the two find the same
/// matches. When the group finds none, some field elects another value
/// (an overlay row standing above this commit, a derived candidate, a
/// tie with another claim of the cell) or the rest of the body fails;
/// either way [`seeded_matches`] seeds the rows one by one, which is
/// what it did before. No assumption about which layer a read elects
/// from is made here: the engine's own seeded read checks it.
///
/// Groups come in the order of their first rows, and the rows of a
/// group in their own order, so the matches keep the order seeding the
/// rows one by one finds them in.
fn seed_groups(query: &dialog_query::ConceptQuery, rows: &[Fact]) -> Vec<Vec<usize>> {
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut together: BTreeMap<&Entity, (Vec<usize>, BTreeSet<&str>, bool)> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate() {
        let fields: Vec<_> = query
            .predicate
            .with()
            .iter()
            .filter(|(_, field)| Reach::of(field.descriptor().the()).covers(&row.the))
            .collect();
        let [(name, field)] = fields.as_slice() else {
            // Binds no field (nothing to seed) or several: alone.
            if !fields.is_empty() {
                groups.push(vec![at]);
            }
            continue;
        };
        let combinable = field.descriptor().the().attribute().is_some()
            && field.cardinality() == dialog_query::Cardinality::One;
        if !combinable {
            groups.push(vec![at]);
            continue;
        }
        let (members, names, repeated) = together.entry(&row.of).or_default();
        if !names.insert(name) {
            *repeated = true;
        }
        members.push(at);
    }
    for (_, (members, _, repeated)) in together {
        if repeated {
            groups.extend(members.into_iter().map(|at| vec![at]));
        } else {
            groups.push(members);
        }
    }
    groups.sort_by_key(|group| group[0]);
    groups
}

/// Binds `rows` into `query`: each row's value where its attribute
/// matches a field, a number read as the field's type, the key too for a
/// collection field, and its subject as `this`. `None` when a row matches
/// no field, holds a number its field's type does not read, or contradicts a
/// binding (a constant it does not read as, or another row's value).
fn seed<'r>(
    query: &dialog_query::ConceptQuery,
    rows: impl IntoIterator<Item = &'r Fact>,
) -> Option<(Match, Environment)> {
    let mut matched = Match::new();
    let mut scope = Environment::new();
    for row in rows {
        let mut seeded = false;
        for (name, field) in query.predicate.with().iter() {
            let relation = field.descriptor().the();
            if !Reach::of(relation).covers(&row.the) {
                continue;
            }
            let term = query.terms.get(name);
            // A constant is met by the number stored, and a variable takes
            // the number the field's type reads of it, as the premise reads
            // the row: no row of an `integer` is read as a 2.5. A value the
            // type does not read is no fact of the field.
            let value = match (term, field.descriptor().content_type()) {
                (Some(Term::Constant(_)), _) | (_, None) => row.is.clone(),
                (_, Some(declared)) if row.is.data_type().is_number() => {
                    Kind::from(declared).view(row.is.clone())?
                }
                _ => row.is.clone(),
            };
            if !bind_seed(&mut matched, &mut scope, term, value) {
                return None;
            }
            // A collection premise binds the entry's key too: the
            // name half of the row's attribute.
            if relation.attribute().is_none()
                && !bind_seed(
                    &mut matched,
                    &mut scope,
                    query.terms.get(&The::key_operand(name)),
                    Value::String(row.the.name().to_owned()),
                )
            {
                return None;
            }
            seeded = true;
        }
        if !seeded
            || !bind_seed(
                &mut matched,
                &mut scope,
                query.terms.get("this"),
                Value::Entity(row.of.clone()),
            )
        {
            return None;
        }
    }
    Some((matched, scope))
}

/// Bind a seed value into a premise term: a named variable binds (and
/// enters the planning scope), a constant must agree, an anonymous or
/// absent term constrains nothing. Returns `false` when the row is
/// incompatible with the premise.
fn bind_seed(
    matched: &mut Match,
    scope: &mut Environment,
    term: Option<&Term<Any>>,
    value: Value,
) -> bool {
    match term {
        Some(
            term @ Term::Variable {
                name: Some(name), ..
            },
        ) => {
            if matched.bind(term, value).is_err() {
                return false;
            }
            scope.add(name.as_ref());
            true
        }
        // A constant agrees with a row of its number, in whatever type,
        // as a scan for that constant admits the row (#1145).
        Some(Term::Constant(expected)) => value.reads_as(expected),
        Some(Term::Variable { name: None, .. }) | None => true,
    }
}

/// One cell a match writes: the write's polarity, the entity it is
/// about, its attribute, value, cardinality, the type its attribute declares
/// and its layer.
type WrittenCell = (
    Polarity,
    Entity,
    Relation,
    Value,
    dialog_corpus::Cardinality,
    Option<ValueDataType>,
    Option<Entity>,
);

/// What a match writes, as `emit_matches` tells two matches apart: each
/// of its cells, the retractions first.
type WrittenHead = Vec<WrittenCell>;

/// Emit a rule's writes for every produced match: the cells landing in
/// `channel:` into `transients`, the rest (novelty-checked against the
/// frozen view) into `novelty`, and what they say of claims the view
/// holds into `held_claims` (see [`note_held_claim`]). A cell lands in
/// `channel:` when its descriptor names it (`in: channel:`), or names no
/// layer and the head is a command (`transient_head`); a command's cell
/// naming another layer, a channel say, lands there as any head does.
///
/// Each write has its own polarity and its own entity. The writes of one
/// match land together, the retractions first: a fact the match both
/// retracts and asserts is asserted. Its retraction is written before
/// its assertion, and where the view holds the fact already the
/// assertion is no news and reaffirms it, so the round withdraws the
/// retraction (see [`Changes::withdraw_retractions`]) and the fact keeps
/// the row it had.
///
/// Each match is judged apart ([`Judge`]): one whose head the data binds
/// to no layer or to a key that names no attribute, one deriving a cell a
/// commit would refuse ([`set_aside_cell`]), and one whose succession
/// raises an evaluation error, is set aside whole with its reason in
/// `emits`, and the others land. So one bad row a rule reads costs that
/// row's match, not the rule's derivations for unrelated entities.
async fn emit_matches<'a>(
    rule: &InductiveRule,
    transient_head: bool,
    mut matches: Vec<Match>,
    view: &QueryEnv<'a>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    if let Some(leaves) = emits.leaves {
        matches.retain(|matched| !leaves.contains(&bound(matched)));
    }
    if let Some(before) = emits.stood {
        // Boxed, so a rule that asks nothing of it does not carry it.
        match Box::pin(come_to_hold(rule, matches, before)).await? {
            Ok(new) if new.is_empty() => return Ok(()),
            Ok(new) => matches = new,
            Err(reason) => {
                emits.aside.push(reason);
                return Ok(());
            }
        }
    }
    let heads = written_heads(rule, &matches);
    if let Some(turned) = &mut emits.turned {
        let written = matches.iter().zip(&heads);
        turned.extend(written.filter_map(|(matched, head)| {
            let cells = head.as_ref().ok()?.iter();
            let writes = cells.map(|(polarity, of, the, is, cardinality, ..)| Moved {
                the: Reach::Relation(the.clone()),
                of: of.clone(),
                is: is.clone(),
                does: match (polarity, cardinality) {
                    (Polarity::Retract, _) => Does::Retracts,
                    (Polarity::Assert, Cardinality::One) => Does::Replaces,
                    (Polarity::Assert, Cardinality::Many) => Does::Adds,
                },
            });
            Some(Turned {
                rule: emits.rule.clone(),
                reads: rests_on(rule, matched),
                writes: writes.collect(),
            })
        }));
    }
    // Whether each match acts, and has to end: one that writes nothing, its
    // number past the field's range say, has nothing to end.
    let ends = emits.ends || !rule.fires_on().is_empty();
    let mut acts: Vec<bool> = heads
        .iter()
        .map(|head| ends && head.as_ref().is_ok_and(|cells| !cells.is_empty()))
        .collect();

    // A seeded rule is evaluated once per stimulus row a premise names,
    // so an event that carries several of a premise's fields finds the
    // same binding once per field: each distinct head is written once,
    // the first time it is found. The heads are compared where they
    // stand, without a copy, and only when there are two to compare.
    let mut first: Vec<usize> = (0..heads.len()).collect();
    if heads.len() > 1 {
        let mut seen: hashbrown::HashMap<&WrittenHead, usize> =
            hashbrown::HashMap::with_capacity(heads.len());
        for (at, head) in heads.iter().enumerate() {
            if let Ok(head) = head {
                first[at] = *seen.entry(head).or_insert(at);
            }
        }
    }

    // Which matches answer a command. One head found by two is written once,
    // and is the command's where either is.
    let mut answers: Vec<Answer> = heads.iter().map(|_| Answer::default()).collect();
    if let Some(commanded) = emits.commanded {
        for (at, head) in heads.iter().enumerate() {
            let first = first[at];
            let matched = &matches[at];
            if !commanded.answered_by(rule, matched) {
                continue;
            }
            answers[first].command = true;
            match head {
                Err(strays) => {
                    let given = |stray: &Stray| {
                        stray.polarity == Polarity::Assert
                            && commanded.gives(rule, matched, &stray.by)
                    };
                    answers[at].stray = strays.iter().position(given);
                }
                Ok(_) => {
                    let layers = layers_given(rule, matched, commanded);
                    answers[first].layers.extend(layers);
                }
            }
            if transient_head
                || rule
                    .writes()
                    .iter()
                    .any(|(_, write)| write.layer().is_some())
            {
                let kept = commanded.kept(rule, matched).into_iter();
                let kept = kept.filter_map(|name| {
                    matched.lookup(&Term::<Any>::var(name)).ok()?.content().ok()
                });
                emits.stored.extend(kept);
            }
        }
    }

    // Where each distinct head is among those written.
    let mut place = vec![0; heads.len()];
    let mut distinct = Vec::with_capacity(heads.len());
    for (at, head) in heads.into_iter().zip(answers).enumerate() {
        if first[at] == at {
            place[at] = distinct.len();
            distinct.push(head);
        }
    }
    let mut lands = vec![true; distinct.len()];
    emit_beside(rule, transient_head, distinct, &mut lands, view, emits).await?;
    // Every match of a head that is set aside is set aside with it.
    for (at, acts) in acts.iter_mut().enumerate() {
        *acts &= lands[place[first[at]]];
    }
    let acted = zip(matches, acts).filter_map(|(matched, acts)| acts.then_some(matched));
    emits.acted.extend(acted);
    Ok(())
}

/// [`emit_heads`], the cells they all write read beside it where that asks a
/// remote.
async fn emit_beside(
    rule: &InductiveRule,
    transient_head: bool,
    heads: Vec<(Result<WrittenHead, Vec<Stray>>, Answer)>,
    lands: &mut [bool],
    view: &QueryEnv<'_>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    if transient_head || !view.fetches() {
        return emit_heads(rule, transient_head, heads, lands, view, emits).await;
    }
    // Each match is settled after the one before it. Once that asks a remote
    // for a block, the cells they all write in the primary are read beside it.
    let cells = heads
        .iter()
        .flat_map(|(head, _)| head)
        .flatten()
        .filter(|(.., layer)| layer.is_none())
        .map(|(_, of, the, ..)| (the.clone(), of.clone()))
        .collect();
    let mut ahead = cells_ahead(view, cells).fuse();
    beside(
        pin!(emit_heads(rule, transient_head, heads, lands, view, emits)),
        &mut ahead,
    )
    .await
}

/// How a match answers a command the commit's author sent.
#[derive(Default)]
struct Answer {
    /// Whether it answers one.
    command: bool,
    /// Which of the strays of its head is for a key or a layer that is the
    /// command's, or the rule's own.
    stray: Option<usize>,
    /// The layers of its head that are.
    layers: BTreeSet<Entity>,
}

/// A write of a head that the data binds to no cell.
struct Stray {
    /// Whether it asserts or retracts. No cell is what a retraction is to
    /// leave, so a command is never refused for one.
    polarity: Polarity,
    /// Why.
    error: CommitError,
    /// The key or the layer it is refused for.
    by: Term<Any>,
}

/// The layers `matched` writes in that the rule names or a command gives.
fn layers_given(rule: &InductiveRule, matched: &Match, commanded: &Commanded) -> BTreeSet<Entity> {
    let writes = rule.writes().iter();
    writes
        .filter_map(|(_, write)| {
            let layer = write.layer().map(Term::<Any>::from)?;
            let named = Entity::try_from(matched.lookup(&layer).ok()?.content().ok()?).ok()?;
            commanded.gives(rule, matched, &layer).then_some(named)
        })
        .collect()
}

/// Refuse the commit for `reason`, why the rule cannot answer a command, unless
/// another match has it refused.
fn unanswered(emits: &mut Emits<'_>, reason: CommitError) {
    let rule = emits.rule;
    emits
        .unanswered
        .get_or_insert_with(|| CommitError::CommandUnanswered {
            rule: rule.clone(),
            reason: Box::new(reason),
        });
}

/// Emit the writes of `heads`, one match each with whether it answers a
/// command, in order (see [`emit_matches`]). `lands` says of each whether it
/// does: it is made false for one that is set aside.
async fn emit_heads(
    rule: &InductiveRule,
    transient_head: bool,
    heads: Vec<(Result<WrittenHead, Vec<Stray>>, Answer)>,
    lands: &mut [bool],
    view: &QueryEnv<'_>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    let control = channel_layer();
    let this = emits.rule;
    for (at, (cells, answers)) in heads.into_iter().enumerate() {
        // A head the data binds to no layer, or to a key that names no
        // attribute, is the data's: the match is set aside.
        let cells = match cells {
            Ok(cells) => cells,
            Err(mut strays) => {
                if let Some(given) = answers.stray {
                    unanswered(emits, strays.swap_remove(given).error);
                    continue;
                }
                let Some(Stray { error, .. }) = strays.into_iter().next() else {
                    continue;
                };
                note(
                    emits.aside,
                    format!("rule {this} set aside a match: {error}"),
                );
                continue;
            }
        };
        let cells = name_retracted(view, cells, |layer| match layer {
            None => transient_head,
            Some(layer) => *layer == control || view.is_channel(layer),
        })
        .await?;
        // A cell landing in a channel, as a command's cell naming no layer
        // lands in the loopback, is that channel's data; every other one
        // is judged as a commit would judge it, were it staged.
        let mut refused = false;
        for (polarity, of, attribute, value, cardinality, lens, layer) in &cells {
            let layer = match layer {
                None if transient_head => Some(&control),
                layer => layer.as_ref(),
            };
            if layer.is_some_and(|layer| *layer == control || view.is_channel(layer)) {
                continue;
            }
            if let Some(reason) = set_aside_cell(
                this,
                *polarity == Polarity::Retract,
                of,
                attribute,
                value,
                layer,
                emits.judge.held,
            ) {
                // A cell the view already says writes nothing (an
                // assertion it holds, a retraction of what it lacks), so a
                // commit judges nothing of it: only a refusal is checked,
                // the path a firing that derives nothing new never takes.
                let fact = Fact {
                    the: attribute.clone(),
                    of: of.clone(),
                    is: value.clone(),
                };
                let instruction = match polarity {
                    Polarity::Assert => asserting(fact, *cardinality, *lens),
                    Polarity::Retract => Instruction::Retract(fact),
                };
                let held = held_by(view, &instruction, layer).await?;
                if is_novel(&instruction, held.as_ref()) {
                    let held = emits.judge.held;
                    let nowhere = layer.filter(|at| held.is_some_and(|held| !held.lands(at)));
                    match nowhere {
                        Some(layer) if answers.layers.contains(layer) => {
                            let error = CommitError::UnboundLayer {
                                attribute: attribute.to_string(),
                                layer: layer.to_string(),
                            };
                            unanswered(emits, error);
                        }
                        _ => note(emits.aside, reason),
                    }
                    refused = true;
                }
            }
        }
        if refused {
            // For a layer the branch doesn't hold, say: it wrote nothing.
            lands[at] = false;
            continue;
        }
        if emits.catches_up {
            let loops = |layer: Option<&Entity>| match layer {
                None => transient_head,
                Some(layer) => *layer == control || view.is_channel(layer),
            };
            // Boxed, so a commit that is no migration does not carry it.
            if let Some(reason) = Box::pin(undoes(this, view, &cells, loops)).await? {
                note(emits.aside, reason);
                continue;
            }
        }
        // The cells bound for the primary, by polarity: the retractions
        // first, then the assertions, which succession resolves.
        let mut retracted = Changes::new();
        let mut asserted = Changes::new();
        // The cells landing in the loopback, or another channel: the next
        // round's stimulus.
        let mut dispatched = Changes::new();
        // The cells whose descriptor names a layer (`in:`) other than
        // the primary. The layer elects among its own rows of a cell,
        // so a head landing there keeps its cardinality and succeeds no
        // claim of the line.
        let mut shared: Vec<(Entity, Instruction, Polarity)> = Vec::new();
        for (polarity, of, attribute, value, cardinality, lens, layer) in cells {
            let fact = Fact {
                the: attribute,
                of,
                is: value,
            };
            let layer = match layer {
                None if transient_head => Some(control.clone()),
                layer => layer,
            };
            if layer.as_ref() == Some(&control) {
                match polarity {
                    Polarity::Retract => dialog_corpus::Update::dissociate(
                        &mut dispatched,
                        fact.the,
                        fact.of,
                        fact.is,
                    ),
                    Polarity::Assert => dialog_corpus::Update::associate(
                        &mut dispatched,
                        fact.the,
                        fact.of,
                        fact.is,
                        cardinality,
                    ),
                }
                continue;
            }
            // A cell landing in another channel is the next round's
            // stimulus too, read as a row of that channel.
            if let Some(channel) = layer.as_ref().filter(|layer| view.is_channel(layer)) {
                match polarity {
                    Polarity::Retract => dialog_corpus::Update::dissociate_in(
                        &mut dispatched,
                        channel.clone(),
                        fact.the,
                        fact.of,
                        fact.is,
                    ),
                    Polarity::Assert => dialog_corpus::Update::associate_in(
                        &mut dispatched,
                        channel.clone(),
                        fact.the,
                        fact.of,
                        fact.is,
                        cardinality,
                    ),
                }
                continue;
            }
            match (layer, polarity) {
                (Some(layer), Polarity::Retract) => {
                    shared.push((layer, Instruction::Retract(fact), Polarity::Retract));
                }
                (Some(layer), Polarity::Assert) => {
                    let write = asserting(fact, cardinality, lens);
                    shared.push((layer, write, Polarity::Assert));
                }
                // A retraction names the fact it takes (see
                // `name_retracted`), whatever its cardinality.
                (_, Polarity::Retract) => {
                    dialog_corpus::Update::dissociate(&mut retracted, fact.the, fact.of, fact.is);
                }
                // An asserting write writes as its attribute's cardinality
                // says: many appends, and one succeeds the newest claim,
                // resolved against the view at commit.
                (_, Polarity::Assert) => {
                    dialog_corpus::Update::associate_through(
                        &mut asserted,
                        fact.the,
                        fact.of,
                        fact.is,
                        cardinality,
                        lens,
                    );
                }
            }
        }

        // A head written by succession elects the claim it succeeds
        // against the round view, as a transaction's own writes do
        // against the line at commit. The election reads what the rules
        // deriving the cell derive: an evaluation error one of them
        // raises sets this match aside, before any of it lands, and what
        // the store fails with fails the commit.
        let mut kept = HeldClaims::default();
        let news = match Box::pin(super::succession::resolve_against(
            view,
            &mut asserted,
            &mut kept,
            emits.derives,
        ))
        .await
        {
            Ok(news) => news,
            Err(CommitError::Read(error)) => {
                let cell = asserted
                    .iter()
                    .next()
                    .map(|(of, the, _)| format!(" of {the} of {of}"))
                    .unwrap_or_default();
                let what =
                    format!("a match's succession{cell}, read through the rules deriving the cell");
                note(emits.aside, evaluation(rule, &what, error)?);
                lands[at] = false;
                continue;
            }
            Err(error) => return Err(error),
        };
        emits.held_claims.absorb(kept);
        if answers.command && !dispatched.is_empty() {
            dispatched.clone().assert(emits.handing);
        }
        dispatched.assert(emits.transients);
        if shared.is_empty() && retracted.is_empty() && asserted.is_empty() {
            continue;
        }
        let (novelty, held_claims) = (&mut *emits.novelty, &mut *emits.held_claims);
        for (layer, instruction, polarity) in shared {
            let held = held_by(view, &instruction, Some(&layer)).await?;
            // A write under one of a value the layer holds under a newer
            // one is news, and asserts the held claim again all the same:
            // no retraction in the round takes it out.
            let elects = matches!(
                instruction,
                Instruction::Assert(_, dialog_corpus::Cardinality::One)
                    | Instruction::AssertThrough(..)
            );
            let written = || elects.then(|| instruction.fact().is.clone());
            let said = held.clone().or_else(written);
            note_held_claim(
                held_claims,
                Some(&layer),
                &instruction,
                said.as_ref(),
                polarity,
            );
            if is_novel(&instruction, held.as_ref()) {
                match instruction {
                    Instruction::Assert(a, cardinality) => dialog_corpus::Update::associate_in(
                        novelty,
                        layer,
                        a.the,
                        a.of,
                        a.is,
                        cardinality,
                    ),
                    Instruction::AssertThrough(a, lens) => {
                        dialog_corpus::Update::associate_through_in(
                            novelty,
                            layer,
                            a.the,
                            a.of,
                            a.is,
                            dialog_corpus::Cardinality::One,
                            Some(lens),
                        )
                    }
                    Instruction::Retract(a) => {
                        dialog_corpus::Update::dissociate_in(novelty, layer, a.the, a.of, a.is)
                    }
                }
            }
        }
        for (polarity, changes) in [(Polarity::Retract, retracted), (Polarity::Assert, asserted)] {
            for instruction in changes.into_instructions() {
                // One settled to land, though the view may hold it.
                let again =
                    matches!(&instruction, Instruction::Assert(fact, _) if news.contains(fact));
                let held = match again {
                    true => Some(instruction.fact().is.clone()),
                    false => held_by(view, &instruction, None).await?,
                };
                note_held_claim(held_claims, None, &instruction, held.as_ref(), polarity);
                if again || is_novel(&instruction, held.as_ref()) {
                    match instruction {
                        Instruction::Assert(a, policy) => {
                            dialog_corpus::Update::associate(novelty, a.the, a.of, a.is, policy)
                        }
                        Instruction::AssertThrough(a, lens) => {
                            dialog_corpus::Update::associate_through(
                                novelty,
                                a.the,
                                a.of,
                                a.is,
                                dialog_corpus::Cardinality::One,
                                Some(lens),
                            )
                        }
                        Instruction::Retract(a) => {
                            dialog_corpus::Update::dissociate(novelty, a.the, a.of, a.is)
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Why a match writing `cells` is left as `rule` catches up in a migration, or
/// `None` where it only adds to what `view` holds.
///
/// The rule runs over facts the release before this one had not run it over.
/// What stands in a cell it writes may be what a person wrote since, on this
/// device or on one that migrated before it, and nothing says which came last.
/// So it takes the place of no value and takes none back. A cell bound for a
/// channel, which `loops` tells, is no stored one: a command names no layer, and
/// asked of the primary it would stand against facts of the same relation there.
async fn undoes(
    rule: &Entity,
    view: &QueryEnv<'_>,
    cells: &[WrittenCell],
    loops: impl Fn(Option<&Entity>) -> bool,
) -> Result<Option<String>, CommitError> {
    for (polarity, of, the, is, cardinality, lens, layer) in cells {
        if loops(layer.as_ref()) {
            continue;
        }
        let fact = Fact {
            the: the.clone(),
            of: of.clone(),
            is: is.clone(),
        };
        let instruction = match polarity {
            Polarity::Assert => asserting(fact, *cardinality, *lens),
            Polarity::Retract => Instruction::Retract(fact),
        };
        // What a read returns already is not written, and leaves the match
        // whole. A value that stands beneath a later one is not that: written
        // again it would take the later one's place.
        let from = layer.clone().unwrap_or_else(memory_layer);
        let from = match instruction {
            Instruction::Retract(_) => layer.as_ref(),
            _ => Some(&from),
        };
        let held = held_by(view, &instruction, from).await?;
        if !is_novel(&instruction, held.as_ref()) {
            continue;
        }
        let undone = match polarity {
            Polarity::Retract => true,
            Polarity::Assert if *cardinality == dialog_corpus::Cardinality::Many => false,
            Polarity::Assert => {
                let from = layer.clone().unwrap_or_else(memory_layer);
                let (held, _) = super::succession::held_in(view, &from, the, of).await?;
                !held.is_empty()
            }
        };
        if undone {
            return Ok(Some(format!(
                "rule {rule} left a match in the migration: {the} of {of} holds a value, which may \
                 have been written after what the rule reads"
            )));
        }
    }
    Ok(None)
}

/// `cells`, with each retraction as those of the facts it takes in the round
/// view, as a commit names them ([`Change::RetractThrough`]). One bound for a
/// channel, which `loops` tells, is a row of that channel and stays as it is.
async fn name_retracted(
    view: &QueryEnv<'_>,
    cells: Vec<WrittenCell>,
    loops: impl Fn(Option<&Entity>) -> bool,
) -> Result<Vec<WrittenCell>, CommitError> {
    let unnamed = |(polarity, _, _, is, cardinality, lens, layer): &WrittenCell| {
        if *polarity != Polarity::Retract || loops(layer.as_ref()) {
            return None;
        }
        Some(Change::retraction(is.clone(), *cardinality, *lens)).filter(Change::unnamed)
    };
    let name = async |(_, of, the, _, _, _, layer): &WrittenCell, change: Change| {
        let from = layer.clone().unwrap_or_else(memory_layer);
        let (held, _) = super::succession::held_in(view, &from, the, of).await?;
        Ok::<_, CommitError>(change.named(&mut HeldValues::from(held)))
    };
    // Read together: no cell waits for another. A round that retracts
    // nothing, as most do, is left as it is.
    let reads = cells
        .iter()
        .filter_map(|cell| Some(name(cell, unnamed(cell)?)));
    let mut taken = try_join_all(reads).await?.into_iter();
    if taken.len() == 0 {
        return Ok(cells);
    }
    let mut named = Vec::with_capacity(cells.len());
    for cell in cells {
        if unnamed(&cell).is_none() {
            named.push(cell);
            continue;
        }
        let (polarity, of, the, _, cardinality, _, layer) = cell;
        for change in taken.next().into_iter().flatten() {
            let is = change.value().clone();
            let (of, the, layer) = (of.clone(), the.clone(), layer.clone());
            named.push((polarity, of, the, is, cardinality, None, layer));
        }
    }
    Ok(named)
}

/// The write of `fact` under `cardinality` through `lens`, the type its
/// attribute declares, as a batch records it.
fn asserting(
    fact: Fact,
    cardinality: dialog_corpus::Cardinality,
    lens: Option<ValueDataType>,
) -> Instruction {
    match lens.filter(|lens| lens.compares(&fact.is, cardinality)) {
        Some(lens) => Instruction::AssertThrough(fact, lens),
        None => Instruction::Assert(fact, cardinality),
    }
}

/// Note in `held_claims` what a write of `polarity` says of a claim the
/// round view holds, `held` ([`held_by`]): an assertion of it, written
/// again or not, asserts it again, or, an integer 4 over a 4.3, holds by it for another
/// number, and a retraction of it that an assertion under one wrote, the
/// claim a write under one succeeds, replaces it. Every other write says
/// nothing of a held claim the round must weigh: a retracting write's
/// retraction is what the assertions of the round withdraw or give way to
/// (see [`HeldClaims::settle`]).
fn note_held_claim(
    held_claims: &mut HeldClaims,
    layer: Option<&Entity>,
    instruction: &Instruction,
    held: Option<&Value>,
    polarity: Polarity,
) {
    match (instruction, held, polarity) {
        (Instruction::Assert(a, _) | Instruction::AssertThrough(a, _), Some(is), _) => {
            held_claims.hold(layer, &a.the, &a.of, is.clone(), &a.is)
        }
        (Instruction::Retract(a), Some(_), Polarity::Assert) => {
            held_claims.succeed(layer, &a.the, &a.of, a.is.clone())
        }
        _ => {}
    }
}

/// Adds `reason` to what a commit set aside unless it is there already:
/// a seeded rule finds one binding once per stimulus row a premise names,
/// and the match it sets aside is reported once, as a match it keeps is
/// written once.
fn note(aside: &mut Vec<String>, reason: String) {
    if !aside.contains(&reason) {
        aside.push(reason);
    }
}

/// The cells each of `matches` writes, in order: for each write of the
/// rule, the retractions first, the entity and value the match binds its
/// terms to. A write whose entity or value the match leaves unbound (an
/// optional value the body found absent) writes nothing for it. A cell
/// whose descriptor names no layer lands in the primary, and one naming
/// a layer whose name is no layer is refused. Each match is its own
/// result: one whose head the data binds to no layer, or to a key that
/// names no attribute, is refused alone ([`written_head`]).
fn written_heads(rule: &InductiveRule, matches: &[Match]) -> Vec<Result<WrittenHead, Vec<Stray>>> {
    matches
        .iter()
        .map(|matched| written_head(rule, matched))
        .collect()
}

/// The cells `matched` writes (see [`written_heads`]), or why the data it
/// binds names no cell: a layer that is no entity, a key of no text type,
/// or one its collection cannot hold.
fn written_head(rule: &InductiveRule, matched: &Match) -> Result<WrittenHead, Vec<Stray>> {
    let writes = rule.writes();
    let mut cells = Vec::with_capacity(writes.len());
    let mut strays = Vec::new();
    for (polarity, write) in writes.iter() {
        let of = match matched.lookup(&write.of) {
            Ok(Binding::Present(Value::Entity(entity))) => entity,
            _ => continue,
        };
        let Ok(Binding::Present(value)) = matched.lookup(write.value()) else {
            continue;
        };
        // A number a formula makes is of the body until here: the head reads
        // it through its type, and a match past the type's range writes
        // nothing.
        let types = &rule.analysis().types;
        let read = write.value().name();
        let value = match read.and_then(|name| types.concluded_as(name)) {
            Some(kind) => match kind.concluding(value) {
                Some(value) => value,
                None => return Ok(Vec::new()),
            },
            None => value,
        };
        // A collection write lands under `domain/key`, the key being
        // what the body bound to the write's key.
        let relation = write.the();
        let attribute = match relation.attribute() {
            Some(attribute) => attribute,
            None => {
                let Some(key) = &write.key else {
                    continue;
                };
                let text = match matched.lookup(key) {
                    Ok(Binding::Present(Value::String(text))) => text,
                    // A key of no text type names no attribute: the
                    // entry is refused, never dropped unsaid.
                    Ok(Binding::Present(other)) => {
                        strays.push(Stray {
                            polarity,
                            error: CommitError::HeadKeyNotText {
                                rule: rule.this(),
                                attribute: relation.to_string(),
                                value: format!("{other:?}"),
                            },
                            by: key.clone(),
                        });
                        continue;
                    }
                    // A write that leaves the key unbound concludes no
                    // entry, as an unbound field concludes no value.
                    _ => continue,
                };
                match relation.entry(&text) {
                    Ok(entry) => entry,
                    Err(error) => {
                        strays.push(Stray {
                            polarity,
                            error: CommitError::Key {
                                rule: rule.this(),
                                error,
                            },
                            by: key.clone(),
                        });
                        continue;
                    }
                }
            }
        };
        // The layer the cell lands in (`in:`): the descriptor's
        // constant, or the layer the body bound its variable to; with
        // none named, the primary, whose own name is no layer apart.
        // A variable bound to anything but an entity names no layer,
        // and the firing is refused rather than written anywhere.
        let named = match write.layer() {
            Some(Term::Constant(layer)) => Entity::try_from(layer.clone()).ok(),
            Some(layer @ Term::Variable { name, .. }) => {
                let by = || Term::<Any>::from(layer);
                let bound = match name {
                    Some(name) => matched.lookup(&Term::<Any>::var(name.as_ref())).ok(),
                    None => None,
                };
                match bound {
                    Some(Binding::Present(Value::Entity(layer))) => Some(layer),
                    Some(Binding::Present(value)) => {
                        strays.push(Stray {
                            polarity,
                            error: CommitError::HeadLayerNotEntity {
                                rule: rule.this(),
                                attribute: attribute.to_string(),
                                value: format!("{value:?}"),
                            },
                            by: by(),
                        });
                        continue;
                    }
                    _ => {
                        strays.push(Stray {
                            polarity,
                            error: CommitError::HeadLayerNotEntity {
                                rule: rule.this(),
                                attribute: attribute.to_string(),
                                value: "nothing".to_string(),
                            },
                            by: by(),
                        });
                        continue;
                    }
                }
            }
            None => None,
        };
        // A layer whose name is no layer takes no write. There is nothing in
        // it to retract, and an assertion takes the whole match with it: to
        // leave the cell out would land what the match retracts beside it.
        if let Some(named) = named.as_ref().filter(|layer| !is_layer(layer)) {
            if polarity == Polarity::Assert {
                strays.push(Stray {
                    polarity,
                    error: CommitError::UnboundLayer {
                        attribute: attribute.to_string(),
                        layer: named.to_string(),
                    },
                    by: write
                        .layer()
                        .map(Term::<Any>::from)
                        .unwrap_or_else(|| Term::Constant(Value::Entity(named.clone()))),
                });
            }
            continue;
        }
        let layer = named.filter(|layer| *layer != memory_layer());
        // A write that declares no type holds what the body reads.
        let kind = write.attribute.content_type().map(Kind::from);
        let inferred = (write.value().name()).and_then(|name| rule.analysis().types.get(name));
        cells.push((
            polarity,
            of,
            attribute,
            held_as(kind.as_ref().or(inferred), value),
            write.attribute.cardinality(),
            write.attribute.content_type(),
            layer,
        ));
    }
    match strays.is_empty() {
        true => Ok(cells),
        false => Err(strays),
    }
}

/// `value` as a write of the type `kind` holds it: a number in the type, or
/// in the narrowest that holds it where `kind` does not (`300` into
/// `natural:8`), is no one type of number or nothing says one, and any other
/// value as it is. Never another number.
///
/// A match holds the number in one type or another: which premise ran first
/// decides, and whether its row is in this commit, in the type it was
/// written in, or was there before, in the one it is stored in. A fact is
/// stored the same either way, but a command is handed on as the match holds
/// it, so `7` and `7.0` would be two.
fn held_as(kind: Option<&Kind>, value: Value) -> Value {
    const NARROWEST_FIRST: [Type; 4] = [
        Type::UnsignedInt,
        Type::SignedInt,
        Type::Float,
        Type::Decimal,
    ];
    if !value.data_type().is_number() {
        return value;
    }
    // A float has two zeros, which are one number: `-0.0 + 0.0` is `0.0`,
    // and any other float stays as it is.
    let value = match value {
        Value::Float(float) => Value::Float(float + 0.0),
        value => value,
    };
    let held = |kind: &Kind| {
        kind.view(value.clone())
            .filter(|viewed| viewed.same_number(&value))
    };
    // A sized type is one of all numbers, read through its size.
    let sized = |kind: &Kind| match kind {
        Kind::Refined(_, refinement) => !refinement.views.is_empty(),
        Kind::Primitive(_) => false,
    };
    let one = kind.filter(|kind| {
        let numbers = NARROWEST_FIRST
            .iter()
            .filter(|number| kind.primitive_part().contains(**number));
        sized(kind) || numbers.count() == 1
    });
    let narrowest = || {
        let mut numbers = NARROWEST_FIRST.into_iter();
        numbers.find_map(|number| held(&Kind::from(number)))
    };
    one.and_then(held).or_else(narrowest).unwrap_or(value)
}

/// Whether applying `instruction` would change the view, which holds `held`
/// of what it writes ([`held_by`]): asserting a
/// triple already present (or replacing with the value already held)
/// contributes nothing, and neither does retracting an absent triple.
/// This is the fixpoint's convergence test — a rule whose head
/// re-derives existing state terminates for free. The view is the
/// frozen round view, so siblings within a round judge novelty against
/// identical state, and what one sibling's write means beside
/// another's is settled at the end of the round (see
/// [`note_held_claim`]).
fn is_novel(instruction: &Instruction, held: Option<&Value>) -> bool {
    match instruction {
        Instruction::Assert(..) | Instruction::AssertThrough(..) => held.is_none(),
        Instruction::Retract(_) => held.is_some(),
    }
}

/// The value the view holds already where `instruction` writes one, in
/// `layer` when one is named: the value itself, or, of an assertion under
/// cardinality one in a layer, the one a read of the layer returns, through
/// the type it is written through, where that is the number written. The
/// layer may hold the value beside a newer one, which the write succeeds.
async fn held_by<'a>(
    view: &QueryEnv<'a>,
    instruction: &Instruction,
    layer: Option<&Entity>,
) -> Result<Option<Value>, CommitError> {
    let fact = instruction.fact();
    let mut selector = Selector::new()
        .the(fact.the.clone())
        .of(fact.of.clone())
        .is(fact.is.clone());
    if let Some(layer) = layer {
        if let Instruction::Assert(fact, dialog_corpus::Cardinality::One)
        | Instruction::AssertThrough(fact, _) = instruction
        {
            return super::succession::read_as(view, layer, fact, instruction.lens()).await;
        }
        selector = selector.in_layer(layer.clone());
    }
    let present = !select(view, selector).await?.is_empty();
    Ok(present.then(|| fact.is.clone()))
}

/// A differential check, in tests only: every seeded firing also seeds
/// its rows one by one, writes those matches through the same emission
/// against the same frozen view, and what the two write must be the
/// same, novelty and transients alike. Comparing what is written, not
/// the heads found, sees the order of the matches too: two transient
/// writes to one cell under `last` are decided by which comes later.
/// It runs under every test that commits through a rule, so the
/// equivalence [`seed_groups`] argues for is checked wherever those
/// tests reach, not only where a test was written for it.
#[cfg(test)]
mod oracle {
    use super::{
        Derives, Emits, HeldClaims, InductiveRule, QueryEnv, Seeding, emit_matches, seeded_matches,
    };
    use crate::CommitError;
    use dialog_corpus::{Changes, Fact};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Per thread: the test runtime drives each test on one thread.
    thread_local! {
        static EVALUATIONS: Cell<usize> = const { Cell::new(0) };
        static FULL: Cell<usize> = const { Cell::new(0) };
        static BODIES: Cell<usize> = const { Cell::new(0) };
        static ROWS: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    }

    /// The count the round views of this thread add the rows they read
    /// to.
    pub(super) fn rows_counter() -> Arc<AtomicUsize> {
        ROWS.with(Arc::clone)
    }

    /// The rows the round views of this thread read so far.
    pub(super) fn rows_read() -> usize {
        ROWS.with(|rows| rows.load(Ordering::Relaxed))
    }

    /// Takes `n` rows back off the count: reads the oracle made.
    pub(super) fn forget_rows(n: usize) {
        ROWS.with(|rows| rows.fetch_sub(n, Ordering::Relaxed));
    }

    /// The rows the round views of this thread read since the last
    /// call, the oracle's own reads not among them.
    pub(super) fn take_rows_read() -> usize {
        ROWS.with(|rows| rows.swap(0, Ordering::Relaxed))
    }

    /// Notes a rule body evaluated in full on this thread.
    pub(super) fn fired_in_full() {
        FULL.with(|full| full.set(full.get() + 1));
    }

    /// The rule bodies evaluated in full on this thread since the last
    /// call.
    pub(super) fn take_full_firings() -> usize {
        FULL.with(|full| full.replace(0))
    }

    /// Notes `n` bodies read at the entities a round moved on this thread.
    pub(super) fn read_bodies(n: usize) {
        BODIES.with(|bodies| bodies.set(bodies.get() + n));
    }

    /// The bodies read so since the last call.
    pub(super) fn take_bodies_read() -> usize {
        BODIES.with(|bodies| bodies.replace(0))
    }

    /// Notes `n` evaluations of grouped seeding on this thread.
    pub(super) fn count(n: usize) {
        EVALUATIONS.with(|evaluations| evaluations.set(evaluations.get() + n));
    }

    /// The evaluations grouped seeding made on this thread since the
    /// last call, the oracle's own per-row ones not among them.
    pub(super) fn evaluations() -> usize {
        EVALUATIONS.with(|evaluations| evaluations.replace(0))
    }

    /// Seeding the rows of `rows` one by one, from the `before` the
    /// grouped firing started from, writes the `novelty`, `held_claims`
    /// and `transients` the grouped firing wrote; panics with both when
    /// it does not.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn agrees(
        rule: &InductiveRule,
        transient_head: bool,
        rows: &[Fact],
        view: &QueryEnv<'_>,
        before: (Changes, HeldClaims, Changes, Vec<String>),
        emits: &Emits<'_>,
    ) -> Result<(), CommitError> {
        let (mut expected_novelty, mut expected_held_claims, mut expected_transients, mut aside) =
            before;
        // What these reads leave out is not the firing's to report.
        let view = &view.isolated();
        let per_row = seeded_matches(rule, rows, view, Seeding::PerRow, &mut aside).await?;
        if !per_row.is_empty() {
            let mut expected = Emits {
                rule: emits.rule,
                novelty: &mut expected_novelty,
                held_claims: &mut expected_held_claims,
                transients: &mut expected_transients,
                derives: &mut Derives::default(),
                judge: emits.judge,
                aside: &mut aside,
                leaves: emits.leaves,
                catches_up: emits.catches_up,
                stood: emits.stood,
                ends: false,
                acted: Vec::new(),
                commanded: emits.commanded,
                unanswered: &mut None,
                handing: &mut Changes::new(),
                stored: &mut hashbrown::HashSet::new(),
                turned: None,
            };
            emit_matches(rule, transient_head, per_row, view, &mut expected).await?;
        }
        let (novelty, held_claims, transients) =
            (&*emits.novelty, &*emits.held_claims, &*emits.transients);
        assert_eq!(
            emits.aside, &aside,
            "grouped seeding must set aside what seeding row by row sets aside"
        );
        assert_eq!(
            novelty, &expected_novelty,
            "grouped seeding must write the novelty seeding row by row writes"
        );
        assert_eq!(
            held_claims, &expected_held_claims,
            "grouped seeding must note the held claims seeding row by row notes"
        );
        assert_eq!(
            transients, &expected_transients,
            "grouped seeding must write the transients seeding row by row writes"
        );
        Ok(())
    }
}

mod commanded;
mod dormancy;
pub(crate) mod held;
mod lag;
mod ring;
mod trigger;

#[cfg(test)]
mod commanded_tests;

#[cfg(test)]
mod seeded_number_tests;

#[cfg(test)]
mod footprint_tests;

#[cfg(test)]
mod subject_tests;

#[cfg(test)]
mod self_feeding_tests;

#[cfg(test)]
mod follower_tests;

#[cfg(test)]
mod retract_assert_tests;

#[cfg(test)]
mod derived_premise_tests;

#[cfg(test)]
mod attribute_read_tests;

#[cfg(test)]
mod tests {
    use dialog_effects::archive::Load as ArchiveLoad;
    use dialog_effects::blob::Load as BlobLoad;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::oracle;
    use crate::Composite;
    use crate::helpers::{arrive, test_repo};
    use crate::repository::source::Live;
    use crate::rules::Transient;
    use crate::{Branch, CommitError, RemoteSite, Revision};
    use anyhow::Result;
    use dialog_capability::{Fork, Provider};
    use dialog_common::ConditionalSync;
    use dialog_corpus::tree::CorpusNode;
    use dialog_corpus::{
        Cardinality, Changes, Entity, Fact, Instruction, Selector, Update as _, Value,
    };
    use dialog_effects::archive::{Get, Put};
    use dialog_effects::blob::Read as BlobRead;
    use dialog_effects::memory::Resolve;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::rule::statement::on_entities;
    use dialog_query::{AttributeStatement, ConceptDescriptor, InductiveRule};
    use dialog_search_tree::nodes;
    use futures_util::StreamExt as _;
    use serde_json::json;

    /// Collect the values a `(the, of)` pair holds on the branch.
    async fn values<Env>(branch: &Branch, env: &Env, the: &str, of: &Entity) -> Result<Vec<Value>>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let selector = Selector::new().the(the.parse()?).of(of.clone());
        let stream = branch.claims().select(selector).perform(env).await?;
        let facts: Vec<_> = stream.collect().await;
        Ok(facts
            .into_iter()
            .map(|item| item.and_then(|view| view.to_owned()))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|fact| fact.is)
            .collect())
    }

    /// The increment rule: `assert! counter{count: ?prev + 1} when
    /// increment{counter: ?this}, counter{this: ?this, count: ?prev}`.
    fn increment_rule() -> InductiveRule {
        serde_json::from_value(json!({
            "description": "Increment a counter on an increment command",
            "assert!": {
                "with": {
                    "count": { "the": "counter/count", "as": "natural:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "counter": { "the": "cmd.increment/counter", "as": "entity:" }
                        }
                    },
                    "where": {
                        "counter": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": {
                        "with": {
                            "count": { "the": "counter/count", "as": "natural:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "count": { "?": { "name": "prev" } }
                    }
                },
                {
                    "assert": "math/sum",
                    "where": {
                        "of": { "?": { "name": "prev" } },
                        "with": 1,
                        "is": { "?": { "name": "count" } }
                    }
                }
            ]
        }))
        .expect("increment rule compiles")
    }

    /// What a relation of the notation is declared by wakes no rule, and what
    /// marks a command does: both are kept under `dialog.concept/`.
    #[dialog_common::test]
    fn it_wakes_no_rule_for_a_declaration() {
        for (the, ignored) in [
            ("dialog.concept/value", true),
            ("dialog.meta/name", true),
            ("dialog.concept/transient", false),
            ("dialog.rule/deduce", false),
            ("app.todo/title", false),
        ] {
            assert_eq!(super::induction_ignores(the), ignored, "{the}");
        }
    }

    /// The trigger index covers every attribute the body names — the
    /// command's and the durable counter's alike. Durable entries are
    /// what durable-change triggering probes.
    #[dialog_common::test]
    fn it_indexes_all_concept_premise_attributes() {
        let rule = increment_rule();
        let entities: Vec<String> = on_entities(&rule)
            .into_iter()
            .map(|entity| entity.to_string())
            .collect();
        assert_eq!(
            entities,
            vec![
                "on:cmd.increment/counter".to_string(),
                "on:counter/count".to_string()
            ]
        );
    }

    /// A dispatched command fires the rule watching its attribute; the
    /// durable head folds into the same commit; the command itself
    /// never reaches the branch.
    #[dialog_common::test]
    async fn it_induces_counter_increment_from_a_dispatched_command() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let counter: Entity = "ctr:1".parse()?;

        branch
            .transaction()
            .assert(increment_rule())
            .assert(
                dialog_query::the!("counter/count")
                    .of(counter.clone())
                    .is(1u64),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.increment/counter")
                    .of(command)
                    .is(counter.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "counter/count", &counter).await?,
            vec![Value::UnsignedInt(2)],
            "the increment must supersede the prior count"
        );
        let command_entity: Entity = "cmd:1".parse()?;
        assert!(
            values(&branch, &operator, "cmd.increment/counter", &command_entity)
                .await?
                .is_empty(),
            "the dispatched command must never reach the branch"
        );
        Ok(())
    }

    /// The increment rule over a counter declared `integer:`: the band
    /// stores a non-negative count as a natural whatever type wrote it,
    /// so the body's integer view must read the stored natural.
    fn integer_increment_rule() -> InductiveRule {
        serde_json::from_value(json!({
            "description": "Increment an integer counter on an increment command",
            "assert!": {
                "with": {
                    "count": { "the": "counter/count", "as": "integer:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "counter": { "the": "cmd.increment/counter", "as": "entity:" }
                        }
                    },
                    "where": {
                        "counter": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": {
                        "with": {
                            "count": { "the": "counter/count", "as": "integer:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "count": { "?": { "name": "prev" } }
                    }
                },
                {
                    "assert": "math/sum",
                    "where": {
                        "of": { "?": { "name": "prev" } },
                        "with": 1,
                        "is": { "?": { "name": "count" } }
                    }
                }
            ]
        }))
        .expect("integer increment rule compiles")
    }

    /// A count asserted as a natural in the same commit as the increment
    /// seeds the rule's `integer:` premise. The seed is read through the
    /// variable's view, as a scan reads it: the natural 40 is the integer
    /// 40, and the commit increments it rather than failing. The count is
    /// of cardinality one, and the direct write of 40 and the rule's head
    /// of 41 are two writes of that cell in one commit: the later succeeds
    /// the earlier, as a transaction's later write does, and the cell
    /// holds 41 alone.
    #[dialog_common::test]
    async fn it_seeds_an_integer_premise_from_a_natural_fact() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let counter: Entity = "ctr:1".parse()?;
        branch
            .transaction()
            .assert(integer_increment_rule())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("counter/count")
                    .of(counter.clone())
                    .is(40u128),
            )
            .dispatch(
                dialog_query::the!("cmd.increment/counter")
                    .of(command)
                    .is(counter.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "counter/count", &counter).await?,
            vec![Value::UnsignedInt(41)],
            "the seeded natural must read as the integer, be incremented, and be succeeded"
        );
        Ok(())
    }

    /// A guarded decrement over a natural counter: `count - 1` is an
    /// integer, which the natural head takes only once `>= 0` proves it
    /// a natural. At one the decrement commits zero; at zero the
    /// difference is `-1`, the guard leaves no row, and the commit
    /// changes nothing rather than failing or writing a negative.
    #[dialog_common::test]
    async fn it_decrements_a_natural_counter_down_to_zero() -> Result<()> {
        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "Decrement a counter on a decrement command, never below zero",
            "assert!": {
                "with": {
                    "count": { "the": "counter/count", "as": "natural:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "counter": { "the": "cmd.decrement/counter", "as": "entity:" }
                        }
                    },
                    "where": {
                        "counter": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": {
                        "with": {
                            "count": { "the": "counter/count", "as": "natural:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "count": { "?": { "name": "prev" } }
                    }
                },
                {
                    "assert": "math/difference",
                    "where": {
                        "of": { "?": { "name": "prev" } },
                        "subtract": 1,
                        "is": { "?": { "name": "count" } }
                    }
                },
                {
                    "assert": ">=",
                    "where": {
                        "of": { "?": { "name": "count" } },
                        "with": 0
                    }
                }
            ]
        }))
        .expect("the guarded decrement compiles");

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let counter: Entity = "ctr:1".parse()?;
        branch
            .transaction()
            .assert(rule)
            .assert(
                dialog_query::the!("counter/count")
                    .of(counter.clone())
                    .is(1u64),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        for (command, expected) in [("cmd:1", 0u128), ("cmd:2", 0u128)] {
            let command: Entity = command.parse()?;
            branch
                .transaction()
                .dispatch(
                    dialog_query::the!("cmd.decrement/counter")
                        .of(command)
                        .is(counter.clone()),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
            assert_eq!(
                values(&branch, &operator, "counter/count", &counter).await?,
                vec![Value::UnsignedInt(expected)],
                "the counter never goes below zero"
            );
        }
        Ok(())
    }

    /// The two-replica route: a count written by another replica's rule
    /// arrives by pull (a raw commit here), so the next local commit
    /// replays it through the watermark lag as a seed row. It reads back
    /// as a natural, and must seed the `integer:` premise like a scan
    /// would, so the increment after a merge commits.
    #[dialog_common::test]
    async fn it_increments_an_integer_counter_after_a_pulled_count() -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let counter: Entity = "ctr:1".parse()?;
        branch
            .transaction()
            .assert(integer_increment_rule())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // The other replica's count lands without local induction.
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "counter/count".parse()?,
                    of: counter.clone(),
                    is: Value::SignedInt(1),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.increment/counter")
                    .of(command)
                    .is(counter.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "counter/count", &counter).await?,
            vec![Value::UnsignedInt(2)],
            "the increment after a pull must read the pulled count through the integer view"
        );
        Ok(())
    }

    /// A durable write triggers a rule with no command anywhere; the
    /// `unless` guard blocks it while its fact holds; *retracting* the
    /// guard's fact newly enables the rule — the retraction is the
    /// trigger, reached through the `unless` premise's index entry.
    #[dialog_common::test]
    async fn it_triggers_on_durable_change_and_on_retraction_via_unless() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "A described task that is not done is open",
            "assert!": {
                "with": {
                    "desc": { "the": "task.open/desc", "as": "text:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "desc": { "the": "task/desc", "as": "text:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "desc": { "?": { "name": "desc" } }
                    }
                }
            ],
            "unless": [
                {
                    "assert": {
                        "with": {
                            "done": { "the": "task/done", "as": "boolean:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "done": true
                    }
                }
            ]
        }))?;

        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // A described-but-done task: the durable write probes the rule
        // (task/desc is indexed), the body matches, the guard blocks.
        let task: Entity = "task:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("task/desc")
                    .of(task.clone())
                    .is("write the note".to_string()),
            )
            .assert(dialog_query::the!("task/done").of(task.clone()).is(true))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "task.open/desc", &task)
                .await?
                .is_empty(),
            "the unless guard must block the firing while task/done holds"
        );

        // Retracting the guard's fact is the trigger: the commit
        // touches task/done, the unless premise's index entry matches,
        // and the now-unguarded rule fires.
        branch
            .transaction()
            .retract(dialog_query::the!("task/done").of(task.clone()).is(true))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "task.open/desc", &task).await?,
            vec![Value::String("write the note".to_string())],
            "retracting the guard must fire the rule"
        );
        Ok(())
    }

    /// A rule's transient head (marked `dialog.concept/transient`) becomes
    /// the next round's stimulus instead of durable novelty: commands
    /// cascade through rounds, only the final durable head lands, and
    /// neither command leaves a trace.
    #[dialog_common::test]
    async fn it_cascades_through_a_transient_intermediate() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let intermediate: ConceptDescriptor = serde_json::from_value(json!({
            "with": {
                "target": { "the": "cmd.stage/target", "as": "entity:" }
            }
        }))?;

        let stage: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": {
                    "target": { "the": "cmd.stage/target", "as": "entity:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "target": { "the": "cmd.start/target", "as": "entity:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }
            ]
        }))?;

        let finish: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": {
                    "target": { "the": "result/target", "as": "entity:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "target": { "the": "cmd.stage/target", "as": "entity:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }
            ]
        }))?;

        branch
            .transaction()
            .assert(Transient(intermediate.this()))
            .assert(stage)
            .assert(finish)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:start".parse()?;
        let target: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.start/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "result/target", &command).await?,
            vec![Value::Entity(target)],
            "the cascade must land the final durable head"
        );
        assert!(
            values(&branch, &operator, "cmd.start/target", &command)
                .await?
                .is_empty(),
            "the dispatched command must never reach the branch"
        );
        assert!(
            values(&branch, &operator, "cmd.stage/target", &command)
                .await?
                .is_empty(),
            "the transient intermediate must never reach the branch"
        );
        Ok(())
    }

    /// A rule that relays a transient into another transient concept:
    /// `assert! {to} when {from}`, both `this`-keyed on the command.
    fn relay(from: &str, to: &str) -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "assert!": {
                "with": {
                    "target": { "the": to, "as": "entity:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "target": { "the": from, "as": "entity:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }
            ]
        }))?)
    }

    /// Mark the `{target}` concept over `the` as transient.
    fn transient_target(the: &str) -> Result<Transient> {
        let concept: ConceptDescriptor = serde_json::from_value(json!({
            "with": {
                "target": { "the": the, "as": "entity:" }
            }
        }))?;
        Ok(Transient(concept.this()))
    }

    /// The `(attribute, entity, value)` triples a [`Changes`] asserts.
    fn asserted(changes: &Changes) -> Vec<(String, Entity, Value)> {
        let mut triples: Vec<_> = changes
            .clone()
            .into_instructions()
            .into_iter()
            .filter_map(|instruction| match instruction {
                Instruction::Assert(a, _) | Instruction::AssertThrough(a, _) => {
                    Some((a.the.to_string(), a.of, a.is))
                }
                Instruction::Retract(_) => None,
            })
            .collect();
        triples.sort_by_key(|(the, of, _)| (the.clone(), of.to_string()));
        triples
    }

    /// Transients a rule concludes are reported on the staged batch, from
    /// every round of the cascade, so a host whose handlers live outside
    /// the rule system can run them. The transient the transaction
    /// dispatched itself is not reported back.
    #[dialog_common::test]
    async fn it_reports_the_transients_induction_emitted() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(transient_target("cmd.stage/target")?)
            .assert(transient_target("cmd.finish/target")?)
            .assert(relay("cmd.start/target", "cmd.stage/target")?)
            .assert(relay("cmd.stage/target", "cmd.finish/target")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:start".parse()?;
        let target: Entity = "doc:1".parse()?;
        let batch = branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.start/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .commit()
            .perform(&operator)
            .await?;

        assert_eq!(
            asserted(batch.induced()),
            vec![
                (
                    "cmd.finish/target".to_string(),
                    command.clone(),
                    Value::Entity(target.clone())
                ),
                (
                    "cmd.stage/target".to_string(),
                    command.clone(),
                    Value::Entity(target.clone())
                ),
            ],
            "both rounds' transient heads are reported, the dispatched command is not"
        );

        batch.publish().perform(&operator).await?;
        assert!(
            values(&branch, &operator, "cmd.finish/target", &command)
                .await?
                .is_empty(),
            "a reported transient still never reaches the branch"
        );
        Ok(())
    }

    /// Every link of a staged chain adds the transients its own induction
    /// emitted: publishing the chain runs all of them, so none may drop
    /// out when the next link is committed.
    #[dialog_common::test]
    async fn it_accumulates_induced_transients_across_staged_links() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(transient_target("cmd.stage/target")?)
            .assert(relay("cmd.start/target", "cmd.stage/target")?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let first: Entity = "cmd:first".parse()?;
        let second: Entity = "cmd:second".parse()?;
        let target: Entity = "doc:1".parse()?;
        let batch = branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.start/target")
                    .of(first.clone())
                    .is(target.clone()),
            )
            .commit()
            .perform(&operator)
            .await?
            .dispatch(
                dialog_query::the!("cmd.start/target")
                    .of(second.clone())
                    .is(target.clone()),
            )
            .commit()
            .perform(&operator)
            .await?;

        assert_eq!(
            asserted(batch.induced()),
            vec![
                (
                    "cmd.stage/target".to_string(),
                    first,
                    Value::Entity(target.clone())
                ),
                (
                    "cmd.stage/target".to_string(),
                    second,
                    Value::Entity(target)
                ),
            ]
        );
        Ok(())
    }

    /// Two transient-headed rules an earlier commit installed, feeding
    /// each other, exhaust the round bound: the commit does not diverge
    /// and does not fail. The rule still deriving in the last round is set
    /// aside, the cascade stops, the commit lands, and the branch's
    /// `session:` says why under `dialog.rule/set-aside` of that rule.
    /// (Before, the commit failed with `InductionDivergence`; a commit
    /// installing such rules itself still does.)
    #[dialog_common::test]
    async fn it_sets_aside_a_runaway_cascade() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let ping: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "n": { "the": "cmd.ping/n", "as": "natural:" } }
        }))?;
        let pong: ConceptDescriptor = serde_json::from_value(json!({
            "with": { "n": { "the": "cmd.pong/n", "as": "natural:" } }
        }))?;

        let ping_to_pong: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "n": { "the": "cmd.pong/n", "as": "natural:" } }
            },
            "when": [{
                "assert": {
                    "with": { "n": { "the": "cmd.ping/n", "as": "natural:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "n": { "?": { "name": "n" } }
                }
            }]
        }))?;
        let pong_to_ping: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "n": { "the": "cmd.ping/n", "as": "natural:" } }
            },
            "when": [{
                "assert": {
                    "with": { "n": { "the": "cmd.pong/n", "as": "natural:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "n": { "?": { "name": "n" } }
                }
            }]
        }))?;

        let (ping_rule, pong_rule) = (ping_to_pong.this(), pong_to_ping.this());
        branch
            .transaction()
            .assert(Transient(ping.this()))
            .assert(Transient(pong.this()))
            .assert(ping_to_pong)
            .assert(pong_to_ping)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let result = branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.ping/n")
                    .of("cmd:ping".parse::<Entity>()?)
                    .is(1u64),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await;
        result?;
        use crate::rules::error::set_aside_attr;
        let reasons = |rule: &Entity| {
            branch.overlay().scan(
                &dialog_corpus::Selector::new()
                    .the(set_aside_attr())
                    .of(rule.clone()),
            )
        };
        // One commit installed both, so the greater identity goes, whichever
        // fired last.
        let (kept, gone) = match ping_rule < pong_rule {
            true => (ping_rule, pong_rule),
            false => (pong_rule, ping_rule),
        };
        assert!(reasons(&kept).is_empty());
        let said = reasons(&gone);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            matches!(&said[0].is, Value::String(reason) if reason.contains("did not settle")),
            "{said:?}"
        );
        Ok(())
    }

    /// Dispatch is trigger-indexed: a commit touching one command's
    /// attribute fires only the rules watching it — the other
    /// installed rule contributes nothing.
    #[dialog_common::test]
    async fn it_fires_only_rules_watching_touched_attributes() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let stamp = |command: &str, result: &str| -> InductiveRule {
            serde_json::from_value(json!({
                "assert!": {
                    "with": { "target": { "the": result, "as": "entity:" } }
                },
                "when": [{
                    "assert": {
                        "with": { "target": { "the": command, "as": "entity:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }]
            }))
            .expect("stamp rule compiles")
        };

        branch
            .transaction()
            .assert(stamp("cmd.x/target", "result.x/target"))
            .assert(stamp("cmd.y/target", "result.y/target"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:x".parse()?;
        let target: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.x/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "result.x/target", &command).await?,
            vec![Value::Entity(target)],
            "the watching rule must fire"
        );
        assert!(
            values(&branch, &operator, "result.y/target", &command)
                .await?
                .is_empty(),
            "the rule watching an untouched attribute must not fire"
        );
        Ok(())
    }

    /// The mailbox-with-ack pattern: the message is durable (it
    /// replicates), the ack is a dispatched command, and consumption
    /// is a `retract!` rule joining the ack to its message. The
    /// message's facts are gone after the ack commit; the ack itself
    /// never lands.
    #[dialog_common::test]
    async fn it_consumes_a_message_via_a_retract_rule() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let consume: InductiveRule = serde_json::from_value(json!({
            "retract!": {
                "with": {
                    "body": { "the": "mailbox.message/body", "as": "text:" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "message": { "the": "cmd.ack/message", "as": "entity:" }
                        }
                    },
                    "where": {
                        "message": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": {
                        "with": {
                            "body": { "the": "mailbox.message/body", "as": "text:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "body": { "?": { "name": "body" } }
                    }
                }
            ]
        }))?;

        let message: Entity = "msg:1".parse()?;
        let other: Entity = "msg:2".parse()?;
        branch
            .transaction()
            .assert(consume)
            .assert(
                dialog_query::the!("mailbox.message/body")
                    .of(message.clone())
                    .is("first".to_string()),
            )
            .assert(
                dialog_query::the!("mailbox.message/body")
                    .of(other.clone())
                    .is("second".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.ack/message")
                    .of("cmd:ack".parse::<Entity>()?)
                    .is(message.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert!(
            values(&branch, &operator, "mailbox.message/body", &message)
                .await?
                .is_empty(),
            "the acked message must be consumed"
        );
        assert_eq!(
            values(&branch, &operator, "mailbox.message/body", &other).await?,
            vec![Value::String("second".to_string())],
            "the shared ?this join must scope consumption to the acked message"
        );
        Ok(())
    }

    /// The inbox/duty scenario with the duty status *derived*: the
    /// inductive rule's premise names `actor.status/duty`, which no
    /// commit ever writes — a deductive rule concludes it from
    /// `shift/duty`. A message arrives while the actor is off duty
    /// (rule probed via the inbox attributes, join fails); then a
    /// `shift/duty` write flips the derived status. The dispatch
    /// closure must carry that base write through `dialog.rule/reads` to
    /// the derived attribute so the inductive rule fires against the
    /// message already in the store.
    #[dialog_common::test]
    async fn it_triggers_through_a_deductive_premise() -> Result<()> {
        use dialog_query::DeductiveRule;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // actor.status/duty of ?a is ?d  when  shift/duty of ?a is ?d
        let status: DeductiveRule = serde_json::from_value(json!({
            "deduce": {
                "with": { "duty": { "the": "actor.status/duty", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "duty": { "the": "shift/duty", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "duty": { "?": { "name": "duty" } }
                }
            }]
        }))?;

        // task/note when a message's actor is (derivedly) on duty.
        let notify: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "note": { "the": "task/note", "as": "text:" } }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "actor": { "the": "inbox.message/actor", "as": "entity:" },
                            "body": { "the": "inbox.message/body", "as": "text:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "actor": { "?": { "name": "actor" } },
                        "body": { "?": { "name": "note" } }
                    }
                },
                {
                    "assert": {
                        "with": { "duty": { "the": "actor.status/duty", "as": "text:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "actor" } },
                        "duty": "on-duty"
                    }
                }
            ]
        }))?;

        branch
            .transaction()
            .assert(status)
            .assert(notify)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // A message for an off-duty actor: probed via the inbox
        // attributes, the derived-status premise fails, nothing fires.
        let message: Entity = "msg:1".parse()?;
        let actor: Entity = "actor:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("inbox.message/actor")
                    .of(message.clone())
                    .is(actor.clone()),
            )
            .assert(
                dialog_query::the!("inbox.message/body")
                    .of(message.clone())
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "task/note", &message)
                .await?
                .is_empty(),
            "an off-duty actor's message must not fire the rule"
        );

        // The base-fact write that flips the derived status: touches
        // only shift/duty, which the inductive rule never names — the
        // deductive closure is what must carry it through.
        branch
            .transaction()
            .assert(
                dialog_query::the!("shift/duty")
                    .of(actor.clone())
                    .is("on-duty".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "task/note", &message).await?,
            vec![Value::String("hello".to_string())],
            "the shift write must reach the rule through the derived premise"
        );
        Ok(())
    }

    /// Trigger discovery is head-cached: a rule installed *after* a
    /// dispatch at an earlier head must still be found when the same
    /// attribute is touched again — the head advance invalidates the
    /// cached discovery and the re-scan picks the new rule up.
    #[dialog_common::test]
    async fn it_rescans_triggers_after_a_head_advance() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let stamp = |result: &str| -> InductiveRule {
            serde_json::from_value(json!({
                "assert!": {
                    "with": { "target": { "the": result, "as": "entity:" } }
                },
                "when": [{
                    "assert": {
                        "with": { "target": { "the": "cmd.z/target", "as": "entity:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }]
            }))
            .expect("stamp rule compiles")
        };

        // First rule installed; a dispatch warms the discovery cache
        // at this head.
        branch
            .transaction()
            .assert(stamp("result.first/target"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let target: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.z/target")
                    .of("cmd:z1".parse::<Entity>()?)
                    .is(target.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // Second rule on the same attribute — the head advances, so
        // the cached discovery for on:cmd.z/target is stale now.
        branch
            .transaction()
            .assert(stamp("result.second/target"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:z2".parse()?;
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.z/target")
                    .of(command.clone())
                    .is(target.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "result.first/target", &command).await?,
            vec![Value::Entity(target.clone())],
            "the first rule must still fire"
        );
        assert_eq!(
            values(&branch, &operator, "result.second/target", &command).await?,
            vec![Value::Entity(target)],
            "the rule installed after the cache warmed must fire too"
        );
        Ok(())
    }

    /// Retracting a rule's facts uninstalls it: commits after the
    /// retraction no longer fire it, while facts derived before the
    /// retraction stay (an inductive head is a transition, not a
    /// membership).
    #[dialog_common::test]
    async fn it_stops_firing_a_retracted_rule() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let before: Entity = "doc:before".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of(before.clone())
                    .is("before".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/tag", &before).await?,
            vec![Value::String("before".to_string())],
            "the rule fires while installed"
        );

        branch
            .transaction()
            .retract(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let after: Entity = "doc:after".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of(after.clone())
                    .is("after".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &after)
                .await?
                .is_empty(),
            "a retracted rule must not fire"
        );
        assert_eq!(
            values(&branch, &operator, "derived/tag", &before).await?,
            vec![Value::String("before".to_string())],
            "facts derived before the retraction stay"
        );
        Ok(())
    }

    /// A rule retracted in the same commit that would have triggered
    /// it does not fire: the overlay's retraction wins over the
    /// committed slice within the very commit.
    #[dialog_common::test]
    async fn it_suppresses_a_rule_retracted_in_the_triggering_commit() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let doc: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .retract(tagger())
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &doc)
                .await?
                .is_empty(),
            "the same-commit retraction must suppress the firing"
        );
        Ok(())
    }

    /// Forged facts in the carved-out `dialog.rule/*` namespace are
    /// refused when a commit here writes them: a rule body stored under
    /// an entity that is not its content address fails the commit with
    /// `InvalidRule`, and nothing of it is written.
    #[dialog_common::test]
    async fn it_refuses_to_write_forged_rule_facts() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let forged: Entity = "rule:forged".parse()?;
        let on: Entity = "on:doc/title".parse()?;
        let before = branch.revision();
        let refused = branch
            .transaction()
            .assert(
                dialog_query::the!("dialog.rule/source")
                    .of(forged.clone())
                    .is(tagger().encode()),
            )
            .assert(
                dialog_query::the!("dialog.rule/on")
                    .of(forged.clone())
                    .is(on),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::InvalidRule { rule, reason: crate::RuleError::Forged })
                    if *rule == forged
            ),
            "{refused:?}"
        );
        assert_eq!(branch.revision(), before, "nothing is written");
        Ok(())
    }

    /// Forged facts in the carved-out `dialog.rule/*` namespace that
    /// arrive from elsewhere are inert: bytes stored under an entity
    /// that is not their content address fail the hydration check and
    /// never fire: the semantic integrity that makes the
    /// reserved-namespace carve-out safe.
    #[dialog_common::test]
    async fn it_ignores_forged_rule_facts_that_arrive() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // A real rule body stored under a *wrong* entity, with a
        // trigger-index entry pointing at it: the shape a buggy or
        // malicious writer elsewhere could produce, landed as a pull
        // lands it.
        let forged: Entity = "rule:forged".parse()?;
        let on: Entity = "on:doc/title".parse()?;
        use dialog_corpus::Statement as _;
        let mut changes = Changes::new();
        dialog_query::the!("dialog.rule/source")
            .of(forged.clone())
            .is(tagger().encode())
            .assert(&mut changes);
        dialog_query::the!("dialog.rule/on")
            .of(forged)
            .is(on)
            .assert(&mut changes);
        arrive(&branch, &operator, changes).await?;
        branch.refresh(&operator).await?;

        let doc: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &doc)
                .await?
                .is_empty(),
            "a forged rule fact must never fire"
        );
        Ok(())
    }

    /// Under `dialog.rule/` an application writes only what a rule is
    /// stored as: a commit here writing a name of its own,
    /// `dialog.rule/x`, or a report a branch answers of the rules it
    /// holds, `dialog.rule/invalid`, is refused with `ReservedRelation`,
    /// and nothing of it is written. Before, the whole of `dialog.rule/`
    /// was carved out and `dialog.rule/x` landed.
    #[dialog_common::test]
    async fn it_refuses_a_write_under_dialog_rule_that_is_no_rules_storage() -> Result<()> {
        use dialog_corpus::DialogCorpusError;
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        for the in [
            dialog_query::the!("dialog.rule/x"),
            dialog_query::the!("dialog.rule/invalid"),
        ] {
            let before = branch.revision();
            let refused = branch
                .transaction()
                .assert(the.clone().of("x:1".parse::<Entity>()?).is("v".to_string()))
                .commit()
                .publish()
                .perform(&operator)
                .await;
            assert!(
                matches!(
                    &refused,
                    Err(CommitError::Fact(DialogCorpusError::ReservedRelation(_)))
                ),
                "{the}: {refused:?}"
            );
            assert_eq!(branch.revision(), before, "{the}: nothing is written");
        }
        Ok(())
    }

    /// A peer's `dialog.rule/x`, written beside a rule this replica holds
    /// and of an entity of its own, arrives already written, past the
    /// check a local commit makes: it is a fact like any other, read back
    /// as such, and it breaks no rule. The branch opens, the rule it holds
    /// still fires on a later commit, and an unrelated read answers as
    /// before.
    #[dialog_common::test]
    async fn it_keeps_rules_working_beside_a_peers_dialog_rule_x() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let rule = tagger().this();

        use dialog_corpus::Statement as _;
        let mut changes = Changes::new();
        for of in [rule.clone(), "x:1".parse::<Entity>()?] {
            dialog_query::the!("dialog.rule/x")
                .of(of)
                .is("from a peer".to_string())
                .assert(&mut changes);
        }
        arrive(&branch, &operator, changes).await?;
        branch.refresh(&operator).await?;
        let reopened = repo.branch("main").open().perform(&operator).await?;

        let doc: Entity = "doc:1".parse()?;
        reopened
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        reopened.refresh(&operator).await?;
        assert_eq!(
            values(&reopened, &operator, "derived/tag", &doc).await?,
            vec![Value::String("hello".to_string())],
            "the rule still fires"
        );
        assert_eq!(
            values(&reopened, &operator, "doc/title", &doc).await?,
            vec![Value::String("hello".to_string())],
            "an unrelated read answers as before"
        );
        assert_eq!(
            values(&reopened, &operator, "dialog.rule/x", &rule).await?,
            vec![Value::String("from a peer".to_string())],
            "the peer's fact is held and read as one"
        );
        Ok(())
    }

    /// Installation handles current state: a rule installed *after*
    /// its premises already hold fires at the install commit — the
    /// circumstance "rule exists ∧ premises hold" completes there.
    #[dialog_common::test]
    async fn it_applies_an_installed_rule_to_current_state() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // The matching state exists first.
        let doc: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // Installing the rule is the completing transition. One that goes on
        // matching is refused, and writes nothing.
        let refused = branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await;
        assert!(
            matches!(&refused, Err(CommitError::EffectHolds { effect, .. })
                if *effect == tagger().this()),
            "{refused:?}"
        );
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &doc)
                .await?
                .is_empty()
        );
        let mut untagged = serde_json::to_value(tagger())?;
        untagged["unless"] = json!([{
            "assert": { "with": { "tag": { "the": "derived/tag", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "tag": { "?": { "name": "tag" } } }
        }]);
        let untagged: InductiveRule = serde_json::from_value(untagged)?;
        branch
            .transaction()
            .assert(untagged)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/tag", &doc).await?,
            vec![Value::String("hello".to_string())],
            "an installed rule must fire over already-matching state"
        );
        Ok(())
    }

    /// A program saved again with a rule more is not refused for the rule it
    /// held, which has no end: that one goes on as it did, for the fact the
    /// commit brings and for no other, and one that is asserted again brings
    /// nothing.
    #[dialog_common::test]
    async fn it_refuses_no_rule_saved_again_beside_a_new_one() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let title = |of: &str| -> Result<_> {
            let of: Entity = of.parse()?;
            Ok(dialog_query::the!("doc/title")
                .of(of)
                .is("hello".to_string()))
        };
        let tagged = async |of: &str| -> Result<Vec<Value>> {
            values(&branch, &operator, "derived/tag", &of.parse()?).await
        };
        let first = branch.transaction().assert(tagger());
        first.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let first = branch.transaction().assert(title("doc:1")?);
        first.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let edited = dialog_query::the!("derived/tag").of("doc:1".parse::<Entity>()?);
        let edited = edited.is("edited".to_string());
        let edited = edited.cardinality(dialog_query::Cardinality::One);
        let edit = branch.transaction().assert(edited);
        edit.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;

        let another: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": { "note": { "the": "derived/note", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "body": { "the": "doc/body", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "body": { "?": { "name": "note" } } }
            }]
        }))?;
        let again = branch
            .transaction()
            .assert(tagger())
            .assert(another)
            .assert(title("doc:1")?)
            .assert(title("doc:2")?);
        again.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        assert_eq!(tagged("doc:1").await?, [Value::String("edited".into())]);
        assert_eq!(tagged("doc:2").await?, [Value::String("hello".into())]);
        Ok(())
    }

    /// What a commit reads a rule's body for does not grow with the premises
    /// it has about one entity: one of forty is read as often as one of two.
    #[dialog_common::test]
    async fn it_reads_a_body_no_more_often_for_more_premises() -> Result<()> {
        let var = |name: &str| json!({ "?": { "name": name } });
        let read = |the: String| {
            json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("is"), "in": "memory:" }
            })
        };
        let mut costs = Vec::new();
        for premises in [1, 20] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let reads = |of: &str| -> Vec<_> {
                (0..premises)
                    .map(|at| read(format!("{of}/n{at}")))
                    .collect()
            };
            let rule: InductiveRule = serde_json::from_value(json!({
                "assert!": { "with": { "is": { "the": "derived/is", "as": "text:" } } },
                "when": reads("held"),
                "unless": reads("denied")
            }))?;
            let install = branch.transaction().assert(rule);
            install.commit().publish().perform(&operator).await?;
            branch.refresh(&operator).await?;

            let doc: Entity = "doc:1".parse()?;
            let mut facts = Changes::new();
            for at in 0..premises {
                let is = Value::String("hello".into());
                let the = format!("held/n{at}").parse()?;
                facts.associate(the, doc.clone(), is, Cardinality::One);
            }
            let _ = oracle::take_bodies_read();
            let write = branch.transaction().assert(facts);
            write.commit().publish().perform(&operator).await?;
            costs.push(oracle::take_bodies_read());
            branch.refresh(&operator).await?;
            assert_eq!(
                values(&branch, &operator, "derived/is", &doc).await?,
                [Value::String("hello".into())]
            );
        }
        // In the state after the write and in the one before it.
        assert_eq!(costs, [2, 2]);
        Ok(())
    }

    /// Installing a consumption rule drains the backlog: existing
    /// facts matching the body are retracted at the install commit.
    #[dialog_common::test]
    async fn it_drains_a_backlog_when_a_consumption_rule_installs() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let drain: InductiveRule = serde_json::from_value(json!({
            "retract!": {
                "with": { "body": { "the": "queue.item/body", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "body": { "the": "queue.item/body", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "body": { "?": { "name": "body" } }
                }
            }]
        }))?;

        let item: Entity = "item:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("queue.item/body")
                    .of(item.clone())
                    .is("pending".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        branch
            .transaction()
            .assert(drain)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "queue.item/body", &item)
                .await?
                .is_empty(),
            "installing a consumption rule must drain the existing backlog"
        );
        Ok(())
    }

    /// Installing a *deductive* rule makes concepts newly derivable
    /// over existing base facts; inductive rules premised on them must
    /// re-evaluate at that install commit.
    #[dialog_common::test]
    async fn it_reevaluates_when_a_deductive_rule_installs() -> Result<()> {
        use dialog_query::DeductiveRule;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alert: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "duty": { "the": "alert/duty", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "duty": { "the": "actor.status/duty", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "duty": { "?": { "name": "duty" } }
                }
            }]
        }))?;

        // The inductive rule and the base fact exist; the status
        // concept is not derivable yet, so nothing fires.
        let actor: Entity = "actor:1".parse()?;
        branch
            .transaction()
            .assert(alert)
            .assert(
                dialog_query::the!("shift/duty")
                    .of(actor.clone())
                    .is("on-duty".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "alert/duty", &actor)
                .await?
                .is_empty(),
            "nothing derives the status yet"
        );

        // Installing the projection is the completing transition: the
        // status becomes derivable over the existing shift fact.
        let status: DeductiveRule = serde_json::from_value(json!({
            "deduce": {
                "with": { "duty": { "the": "actor.status/duty", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "duty": { "the": "shift/duty", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "duty": { "?": { "name": "duty" } }
                }
            }]
        }))?;
        branch
            .transaction()
            .assert(status)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "alert/duty", &actor).await?,
            vec![Value::String("on-duty".to_string())],
            "installing the deductive rule must re-evaluate its dependents"
        );
        Ok(())
    }

    /// A rule watching a durable attribute; used by the watermark
    /// tests below.
    fn tagger() -> InductiveRule {
        serde_json::from_value(json!({
            "assert!": {
                "with": { "tag": { "the": "derived/tag", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "title": { "the": "doc/title", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "tag" } }
                }
            }]
        }))
        .expect("tagger rule compiles")
    }

    /// The induction watermark of a branch, as stored.
    async fn watermark<Env>(branch: &Branch, env: &Env) -> Result<Option<Revision>>
    where
        Env: Provider<Resolve> + ConditionalSync,
    {
        let cell = branch.induction_cell();
        cell.resolve().perform(env).await?;
        Ok(cell.content())
    }

    /// A machinery commit writes the reserved records induction drops,
    /// so it is an inducing instant with an empty delta: the watermark
    /// follows it when it stood at the head the commit built on. A lag
    /// an application fact left through the raw path stays where it
    /// is, and the next inducing instant catches up over both.
    #[dialog_common::test]
    async fn it_carries_the_watermark_over_a_machinery_commit() -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            watermark(&branch, &operator).await?,
            branch.revision(),
            "a transaction leaves the watermark at the head"
        );

        let record = |audience: &str| -> Result<Instruction> {
            Ok(Instruction::Assert(
                Fact {
                    the: "dialog.ucan/audience".parse()?,
                    of: "ucan:1".parse()?,
                    is: Value::String(audience.into()),
                },
                dialog_corpus::Cardinality::Many,
            ))
        };

        // Reserved records alone: the watermark follows the head.
        branch
            .commit(stream::iter(vec![record("did:key:zAlice")?]))
            .machinery()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            watermark(&branch, &operator).await?,
            branch.revision(),
            "a machinery commit carries the watermark to its head"
        );
        let carried = branch.revision();

        // An application fact through the raw path lags.
        let doc: Entity = "doc:1".parse()?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "doc/title".parse()?,
                    of: doc.clone(),
                    is: Value::String("hello".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            watermark(&branch, &operator).await?,
            carried,
            "a raw commit of an application fact leaves the watermark behind"
        );

        // A machinery commit over a lag leaves the lag for the next
        // inducing instant.
        branch
            .commit(stream::iter(vec![record("did:key:zBob")?]))
            .machinery()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            watermark(&branch, &operator).await?,
            carried,
            "a machinery commit does not skip a lag"
        );
        assert!(
            values(&branch, &operator, "derived/tag", &doc)
                .await?
                .is_empty(),
            "nothing induced yet"
        );

        // The next inducing instant catches up over both commits.
        branch.induce(&operator).await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/tag", &doc).await?,
            vec![Value::String("hello".into())],
            "the lagged fact induces at the next instant"
        );
        assert_eq!(
            watermark(&branch, &operator).await?,
            branch.revision(),
            "the catch-up carries the watermark to the head"
        );
        Ok(())
    }

    /// A raw [`Branch::commit`] bypasses induction — the model of a
    /// pull. The watermark records the lag, and the next inducing
    /// instant ([`Branch::induce`] here) catches up: the rule fires
    /// over facts that arrived through the raw path. A second induce
    /// is a no-op — the watermark is at the head.
    #[dialog_common::test]
    async fn it_catches_up_over_a_raw_commit() -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(tagger())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // Head advances without induction — the pull surrogate.
        let doc: Entity = "doc:1".parse()?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "doc/title".parse()?,
                    of: doc.clone(),
                    is: Value::String("hello".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &doc)
                .await?
                .is_empty(),
            "a raw commit must not induce by itself"
        );

        // The next inducing instant catches up over the lag.
        let induced = branch.induce(&operator).await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/tag", &doc).await?,
            vec![Value::String("hello".to_string())],
            "catch-up must fire the rule over the raw commit's facts"
        );

        // Watermark at head: a second induce is a no-op.
        let settled = branch.induce(&operator).await?;
        assert_eq!(settled, induced, "a settled branch must not re-induce");
        Ok(())
    }

    /// Completion across instants: neither fact alone satisfies the
    /// two-premise body — P arrives through a raw commit (nobody's
    /// transaction), Q through an ordinary one. The transaction's
    /// induction sees its own delta *plus* the watermark lag, so the
    /// conjunction completes at the instant it first exists.
    #[dialog_common::test]
    async fn it_completes_a_conjunction_across_instants() -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let pair: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "both": { "the": "derived/both", "as": "text:" } }
            },
            "when": [
                {
                    "assert": {
                        "with": { "p": { "the": "fact.p/v", "as": "text:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "p": { "?": { "name": "both" } }
                    }
                },
                {
                    "assert": {
                        "with": { "q": { "the": "fact.q/v", "as": "text:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "q": { "?": { "name": "_q" } }
                    }
                }
            ]
        }))?;

        branch
            .transaction()
            .assert(pair)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // P arrives outside any transaction.
        let subject: Entity = "pair:1".parse()?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "fact.p/v".parse()?,
                    of: subject.clone(),
                    is: Value::String("p".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // Q arrives through a transaction: its induction sees Q (own
        // delta) and P (lag) and the conjunction completes.
        branch
            .transaction()
            .assert(
                dialog_query::the!("fact.q/v")
                    .of(subject.clone())
                    .is("q".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/both", &subject).await?,
            vec![Value::String("p".to_string())],
            "the conjunction must complete at the instant both facts exist"
        );
        Ok(())
    }

    /// A replica that has never induced adopts the head fire-forward:
    /// pre-existing matching state does not fire retroactively; only
    /// facts arriving after adoption do.
    #[dialog_common::test]
    async fn it_adopts_a_branch_without_retroactive_firing() -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Rule and a matching fact both land through raw commits: the
        // branch has state and rules, but no induction ever ran and no
        // watermark exists.
        let mut install = dialog_corpus::Changes::new();
        install.assert(tagger());
        let old: Entity = "doc:old".parse()?;
        branch
            .commit(install.into_stream())
            // Landed as a replica wrote it: no application writes a rule's
            // storage (R39).
            .machinery()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "doc/title".parse()?,
                    of: old.clone(),
                    is: Value::String("old".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        // First inducing instant: adopts the head without retroactive
        // firing over the pre-existing title.
        branch.induce(&operator).await?;
        branch.refresh(&operator).await?;
        assert!(
            values(&branch, &operator, "derived/tag", &old)
                .await?
                .is_empty(),
            "adoption must be fire-forward, not retroactive"
        );

        // From here on the watermark tracks: a new raw fact is caught
        // up at the next instant.
        let fresh: Entity = "doc:new".parse()?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "doc/title".parse()?,
                    of: fresh.clone(),
                    is: Value::String("new".into()),
                },
                dialog_corpus::Cardinality::Many,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        branch.induce(&operator).await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "derived/tag", &fresh).await?,
            vec![Value::String("new".to_string())],
            "facts arriving after adoption must fire"
        );
        assert!(
            values(&branch, &operator, "derived/tag", &old)
                .await?
                .is_empty(),
            "the pre-adoption fact stays unfired"
        );
        Ok(())
    }

    /// A dispatched command no rule consumes derives nothing durable:
    /// the settled batch is empty, so the commit is a true no-op — the
    /// head keeps its revision and the command leaves no trace.
    #[dialog_common::test]
    async fn it_commits_nothing_for_an_unconsumed_command() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let base = branch
            .transaction()
            .assert(
                dialog_query::the!("doc/title")
                    .of("doc:1".parse::<Entity>()?)
                    .is("hello".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let unchanged = branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.noop/target")
                    .of("cmd:noop".parse::<Entity>()?)
                    .is("doc:1".parse::<Entity>()?),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            unchanged, base,
            "an unconsumed command must not mint a revision"
        );
        Ok(())
    }

    /// A transaction commit carries the trigger footprint forward to the
    /// head it publishes, so the steady-state commit never re-pays the
    /// footprint range scans, whether it installs a rule or not. One that
    /// withdraws a rule must NOT carry it (the next dispatch rescans), as
    /// another rule may be filed under the same keys. What is carried is
    /// held against the tree in `footprint_tests`.
    #[dialog_common::test]
    async fn it_carries_the_footprint_across_commits_that_withdraw_no_rule() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/note")
                    .of("doc:1".parse::<Entity>()?)
                    .is("n".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let head = branch.revision().expect("committed");
        assert!(
            branch.rule_cache().footprint(&head).is_some(),
            "a rules-free commit records the footprint at its new head"
        );

        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/note")
                    .of("doc:2".parse::<Entity>()?)
                    .is("n".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let head = branch.revision().expect("committed");
        assert!(
            branch.rule_cache().footprint(&head).is_some(),
            "the carried footprint keeps riding rules-free commits"
        );

        let stamping = |on: &str| -> InductiveRule {
            serde_json::from_value(json!({
                "assert!": {
                    "with": { "target": { "the": "result.carry/target", "as": "entity:" } }
                },
                "when": [{
                    "assert": {
                        "with": { "target": { "the": on, "as": "entity:" } }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "target": { "?": { "name": "target" } }
                    }
                }]
            }))
            .expect("rule compiles")
        };
        let stamp = stamping("cmd.carry/target");
        let stays = stamping("cmd.stays/target");
        let install = branch.transaction().assert(stamp.clone()).assert(stays);
        install.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let head = branch.revision().expect("committed");
        let carried = branch.rule_cache().footprint(&head);
        let carried = carried.expect("a commit that installs a rule carries it too");
        assert!(!carried.on.is_empty(), "with what the rule watches in it");

        let withdraw = branch.transaction().retract(stamp);
        withdraw.commit().publish().perform(&operator).await?;
        branch.refresh(&operator).await?;
        let head = branch.revision().expect("committed");
        assert!(
            branch.rule_cache().footprint(&head).is_none(),
            "a withdrawal drops the footprint; the next dispatch rescans"
        );

        // Read ahead of a commit, it is kept for the commit of that head,
        // with what the rule that stays watches.
        branch.transaction().read_ahead(&operator).await;
        let ahead = branch.rule_cache().footprint(&head);
        let ahead = ahead.expect("what was read ahead is kept");
        assert_eq!((ahead.on.len(), ahead.reads.len()), (1, 0));
        Ok(())
    }

    /// The list concept: every position-named entry of `todo.list`,
    /// valued by a member entity.
    fn list_members() -> serde_json::Value {
        json!({
            "with": {
                "member": {
                    "the": { "domain": "todo.list", "keyed": "sequence" },
                    "cardinality": "many",
                    "as": "entity:"
                }
            }
        })
    }

    /// The entries of `list`, in key order.
    async fn members<Env>(branch: &Branch, env: &Env, list: &Entity) -> Result<Vec<(String, Value)>>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let selector = Selector::new()
            .the_starting_with("todo.list/".to_string())
            .of(list.clone());
        let stream = branch.claims().select(selector).perform(env).await?;
        let facts: Vec<_> = stream.collect().await;
        let mut entries: Vec<(String, Value)> = facts
            .into_iter()
            .map(|item| item.and_then(|view| view.to_owned()))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .map(|fact| (fact.the.name().to_owned(), fact.is))
            .collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(entries)
    }

    /// An inductive rule derives INTO a sequence: the head's entry is
    /// written under `todo.list/<key>`, the key being what the body
    /// bound — here `dialog/position` deriving a first position for
    /// the member.
    #[dialog_common::test]
    async fn it_induces_an_entry_into_a_sequence() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "An item joins its list",
            "assert!": list_members(),
            "when": [
                {
                    "assert": {
                        "with": {
                            "list": { "the": "todo.item/list", "as": "entity:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "member" } },
                        "list": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": "dialog/position",
                    "where": {
                        "member": { "?": { "name": "member" } },
                        "after": "",
                        "before": "",
                        "is": { "?": { "name": "member/key" } }
                    }
                }
            ]
        }))?;
        let list: Entity = "list:1".parse()?;
        let item: Entity = "item:1".parse()?;
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        branch
            .transaction()
            .assert(
                dialog_query::the!("todo.item/list")
                    .of(item.clone())
                    .is(list.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let entries = members(&branch, &operator, &list).await?;
        assert_eq!(entries.len(), 1, "one entry for the one item");
        let (key, value) = &entries[0];
        assert!(
            key.starts_with(|c: char| c.is_ascii_uppercase()),
            "the key is a position: {key}"
        );
        assert_eq!(value, &Value::Entity(item));
        Ok(())
    }

    /// A command naming every field of a premise seeds the rule once per
    /// field, and each evaluation finds the same binding. Induction writes
    /// the head once, not once per seed: the head here is a set, which
    /// keeps every copy written to it.
    #[dialog_common::test]
    async fn it_writes_a_head_once_however_many_rows_seed_it() -> Result<()> {
        use dialog_corpus::Statement;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "Record who an assign command names",
            "assert!": {
                "with": {
                    "assignee": { "the": "issue/assignee", "as": "text:", "cardinality": "many" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "issue": { "the": "cmd.assign/issue", "as": "entity:" },
                            "who": { "the": "cmd.assign/who", "as": "text:" },
                            "note": { "the": "cmd.assign/note", "as": "text:" }
                        }
                    },
                    "where": {
                        "issue": { "?": { "name": "this" } },
                        "who": { "?": { "name": "assignee" } },
                        "note": { "?": { "name": "note" } }
                    }
                }
            ]
        }))?;
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        let mut transients = Changes::new();
        dialog_query::the!("cmd.assign/issue")
            .of(command.clone())
            .is(issue.clone())
            .assert(&mut transients);
        dialog_query::the!("cmd.assign/who")
            .of(command.clone())
            .is("member-0".to_string())
            .assert(&mut transients);
        dialog_query::the!("cmd.assign/note")
            .of(command)
            .is("from the board".to_string())
            .assert(&mut transients);

        let mut changes = Changes::new();
        let view = Live::from(&branch).pin();
        super::induce(
            &view,
            super::Reads {
                composite: &Composite::of(view.to_source()),
                durables: &[],
                stacked: false,
                state: None,
                asleep: &[],
                sent: &Changes::new(),
                withdrew: &[],
                restates: false,
                report: None,
                firing: super::Firing::Lag,
                declarations: &super::Declarations::none(),
            },
            super::Writes {
                changes: &mut changes,
                deferred: None,
            },
            transients,
            None,
            &operator,
        )
        .await?;

        assert_eq!(
            asserted(&changes),
            vec![(
                "issue/assignee".to_string(),
                issue,
                Value::String("member-0".to_string())
            )],
            "three seeds of one binding write its head once"
        );
        Ok(())
    }

    /// The first positive concept premise of `rule`.
    fn first_premise(rule: &InductiveRule) -> dialog_query::ConceptQuery {
        use dialog_query::{Premise, Proposition};
        rule.analysis()
            .premises
            .iter()
            .find_map(|premise| match premise {
                Premise::Assert(Proposition::Concept(query)) => Some(query.clone()),
                _ => None,
            })
            .expect("the rule has a concept premise")
    }

    /// Rows of one entity may seed together when each binds one distinct
    /// single attribute read under `last`, wherever the row came from. A
    /// set field and two rows to one field each seed alone.
    #[dialog_common::test]
    fn it_groups_rows_that_bind_distinct_last_fields() -> Result<()> {
        let rule: InductiveRule = serde_json::from_value(json!({
            "assert!": {
                "with": { "seen": { "the": "seen/who", "as": "text:", "cardinality": "many" } }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "issue": { "the": "cmd.assign/issue", "as": "entity:" },
                            "who": { "the": "cmd.assign/who", "as": "text:" },
                            "tag": { "the": "cmd.assign/tag", "as": "text:", "cardinality": "many" }
                        }
                    },
                    "where": {
                        "issue": { "?": { "name": "this" } },
                        "who": { "?": { "name": "seen" } },
                        "tag": { "?": { "name": "tag" } }
                    }
                }
            ]
        }))?;
        let query = first_premise(&rule);
        let row = |the: &str, of: &str, is: Value| -> Result<Fact> {
            Ok(Fact {
                the: the.parse()?,
                of: of.parse()?,
                is,
            })
        };
        let text = |value: &str| Value::String(value.to_string());
        let rows = vec![
            row(
                "cmd.assign/issue",
                "cmd:1",
                Value::Entity("issue:1".parse()?),
            )?,
            row("cmd.assign/who", "cmd:1", text("member-0"))?,
            row("cmd.assign/tag", "cmd:1", text("urgent"))?,
            row("cmd.assign/who", "cmd:2", text("member-1"))?,
            row("cmd.assign/who", "cmd:3", text("member-2"))?,
            row("cmd.assign/who", "cmd:3", text("member-3"))?,
            row("unrelated/name", "cmd:1", text("ignored"))?,
        ];
        let mut groups = super::seed_groups(&query, &rows);
        groups.sort();
        assert_eq!(
            groups,
            vec![vec![0, 1], vec![2], vec![3], vec![4], vec![5]],
            "cmd:1's `last` rows may seed together; its set row and cmd:3's \
             two writes to one field seed alone; cmd:2's one row is a group \
             of one; a row naming no field seeds nothing"
        );
        Ok(())
    }

    /// A rule whose premise reads three `last` fields of an assign
    /// command and records the `who` it names as the issue's assignee.
    fn assign_rule() -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "description": "Record who an assign command names",
            "assert!": {
                "with": {
                    "assignee": { "the": "issue/assignee", "as": "text:", "cardinality": "many" }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "issue": { "the": "cmd.assign/issue", "as": "entity:" },
                            "who": { "the": "cmd.assign/who", "as": "text:" },
                            "note": { "the": "cmd.assign/note", "as": "text:" }
                        }
                    },
                    "where": {
                        "issue": { "?": { "name": "this" } },
                        "who": { "?": { "name": "assignee" } },
                        "note": { "?": { "name": "note" } }
                    }
                }
            ]
        }))?)
    }

    /// The happy path: the command's three rows bind one evaluation,
    /// which finds the one binding seeding them one by one finds.
    #[dialog_common::test]
    async fn it_evaluates_a_command_once_when_its_fields_bind_together() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(assign_rule()?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        super::oracle::evaluations();
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.assign/issue")
                    .of(command.clone())
                    .is(issue.clone()),
            )
            .dispatch(
                dialog_query::the!("cmd.assign/who")
                    .of(command.clone())
                    .is("member-0".to_string()),
            )
            .dispatch(
                dialog_query::the!("cmd.assign/note")
                    .of(command)
                    .is("from the board".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            super::oracle::evaluations(),
            1,
            "three rows of one command, one evaluation"
        );
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "issue/assignee", &issue).await?,
            vec![Value::String("member-0".to_string())]
        );
        Ok(())
    }

    /// A commit's row seeds a rule by the number its field's type reads of
    /// it, as an evaluation in full reads it: of one value and of many, one
    /// field alone and two of one entity in one commit.
    #[dialog_common::test]
    async fn it_seeds_the_number_the_fields_type_reads() -> Result<()> {
        for (declared, number, read) in [
            ("integer:", Value::Float(2.5), Value::SignedInt(2)),
            ("natural:", Value::Float(2.5), Value::UnsignedInt(2)),
            (
                "float:",
                Value::UnsignedInt((1 << 53) + 1),
                Value::Float(9007199254740992.0),
            ),
        ] {
            for cardinality in ["one", "many"] {
                let (operator, profile) = test_session_with_peer().await;
                let repo = test_repo(&operator, &profile).await;
                let branch = repo.branch("main").open().perform(&operator).await?;
                let rule: InductiveRule = serde_json::from_value(json!({
                    "assert!": { "with": {
                        "a": { "the": "seen/a", "as": declared, "cardinality": "many" },
                        "b": { "the": "seen/b", "as": declared, "cardinality": "many" }
                    } },
                    "when": [ {
                        "assert": { "with": {
                            "a": { "the": "item/a", "as": declared, "cardinality": cardinality },
                            "b": { "the": "item/b", "as": declared, "cardinality": cardinality }
                        } },
                        "where": {
                            "this": { "?": { "name": "this" } },
                            "a": { "?": { "name": "a" } },
                            "b": { "?": { "name": "b" } }
                        }
                    } ]
                }))?;
                let write = |the: &str, is: &Value| -> Result<AttributeStatement> {
                    Ok(AttributeStatement {
                        the: the.parse::<dialog_corpus::Relation>()?.into(),
                        of: "item:1".parse()?,
                        is: is.clone(),
                        cardinality: Some(match cardinality {
                            "one" => dialog_query::Cardinality::One,
                            _ => dialog_query::Cardinality::Many,
                        }),
                    })
                };
                let first = Value::UnsignedInt(1);
                branch
                    .transaction()
                    .assert(rule)
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await?;
                for value in [&first, &number] {
                    branch.refresh(&operator).await?;
                    branch
                        .transaction()
                        .assert(write("item/a", value)?)
                        .assert(write("item/b", value)?)
                        .commit()
                        .publish()
                        .perform(&operator)
                        .await?;
                }
                branch.refresh(&operator).await?;
                for seen in ["seen/a", "seen/b"] {
                    let held = values(&branch, &operator, seen, &"item:1".parse()?).await?;
                    assert!(
                        held.len() == 2 && held.iter().any(|held| held.same_number(&read)),
                        "{declared} {cardinality} {seen}: {held:?}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A session overlay row stands above every staged write, so the
    /// round view elects the overlay's `who`, not the command's. Bound
    /// together the rows find nothing; seeded one by one, the rows that
    /// leave `who` free read the overlay's value and match. The firing
    /// falls back to them and derives what they derive.
    #[dialog_common::test]
    async fn it_falls_back_when_an_overlay_row_stands_above_a_grouped_field() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(assign_rule()?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        branch.overlay().assert(
            dialog_query::the!("cmd.assign/who")
                .of(command.clone())
                .is("from-the-session".to_string()),
        )?;
        super::oracle::evaluations();
        branch
            .transaction()
            .dispatch(
                dialog_query::the!("cmd.assign/issue")
                    .of(command.clone())
                    .is(issue.clone()),
            )
            .dispatch(
                dialog_query::the!("cmd.assign/who")
                    .of(command.clone())
                    .is("member-0".to_string()),
            )
            .dispatch(
                dialog_query::the!("cmd.assign/note")
                    .of(command)
                    .is("from the board".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            super::oracle::evaluations(),
            4,
            "the group found nothing, so each of its three rows was seeded alone"
        );
        branch.overlay().clear();
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "issue/assignee", &issue).await?,
            vec![Value::String("from-the-session".to_string())],
            "the rows left free read the overlay's value, as seeding them alone does"
        );
        Ok(())
    }

    /// A deductive rule derives `who` from `alias`. The commit writes
    /// both, so the derived candidate only ties with the commit's own
    /// `who` claim, and what is stored stands over what a rule concludes
    /// there (#2149): the read returns the commit's `who`, and that is
    /// what the firing writes.
    #[dialog_common::test]
    async fn it_reads_a_grouped_field_over_a_derived_candidate_that_ties_with_it() -> Result<()> {
        use dialog_query::DeductiveRule;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alias: DeductiveRule = serde_json::from_value(json!({
            "deduce": {
                "with": { "who": { "the": "cmd.assign/who", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "alias": { "the": "cmd.assign/alias", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "alias": { "?": { "name": "who" } }
                }
            }]
        }))?;
        branch
            .transaction()
            .assert(alias)
            .assert(assign_rule()?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("cmd.assign/issue")
                    .of(command.clone())
                    .is(issue.clone()),
            )
            .assert(
                dialog_query::the!("cmd.assign/who")
                    .of(command.clone())
                    .is("member-0".to_string()),
            )
            .assert(
                dialog_query::the!("cmd.assign/note")
                    .of(command.clone())
                    .is("from the board".to_string()),
            )
            .assert(
                dialog_query::the!("cmd.assign/alias")
                    .of(command)
                    .is("alias-0".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let assignees = values(&branch, &operator, "issue/assignee", &issue).await?;
        assert_eq!(
            assignees,
            vec![Value::String("member-0".to_string())],
            "the commit's own `who` stands over the derived one"
        );
        Ok(())
    }

    /// A durable `who` written in round 1 and a transient `who` emitted
    /// in round 2 for the same command stand equal in round 3's view:
    /// both at the pending edition, neither succeeding the other, so
    /// `last` elects by [`Value::tiebreak`]. The values are chosen so
    /// the durable one wins. The command's transient rows group in
    /// round 3 and bind the transient `who`, which `last` does not
    /// elect, so the group finds nothing; seeded one by one, the rows
    /// that leave `who` free read the durable value and match. The
    /// firing falls back to them and writes what they write.
    ///
    /// Checking a group against the stimulus alone (whether the round's
    /// rows hold another claim of a grouped cell) could not see this:
    /// round 3's stimulus holds one `who`, the transient, and the claim
    /// that displaces it was folded into the commit two rounds before.
    #[dialog_common::test]
    async fn it_falls_back_when_a_round_one_write_ties_a_round_two_transient() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Round 1 stages the command's fields as transients; round 2
        // turns them into the command, also transient; round 3 fires
        // `assign_rule` on it.
        let staged = json!({
            "who": { "the": "stage/who", "as": "text:" },
            "issue": { "the": "stage/issue", "as": "entity:" },
            "note": { "the": "stage/note", "as": "text:" }
        });
        let command_fields = json!({
            "who": { "the": "cmd.assign/who", "as": "text:" },
            "issue": { "the": "cmd.assign/issue", "as": "entity:" },
            "note": { "the": "cmd.assign/note", "as": "text:" }
        });
        let bind = json!({
            "this": { "?": { "name": "this" } },
            "who": { "?": { "name": "who" } },
            "issue": { "?": { "name": "issue" } },
            "note": { "?": { "name": "note" } }
        });
        let stage: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": staged },
            "when": [{
                "assert": { "with": {
                    "who": { "the": "src/who", "as": "text:" },
                    "issue": { "the": "src/issue", "as": "entity:" },
                    "note": { "the": "src/note", "as": "text:" }
                } },
                "where": bind
            }]
        }))?;
        let issue_command: InductiveRule = serde_json::from_value(json!({
            "assert!": { "with": command_fields },
            "when": [{ "assert": { "with": staged }, "where": bind }]
        }))?;
        let transient = |with: &serde_json::Value| -> Result<Transient> {
            let concept: ConceptDescriptor = serde_json::from_value(json!({ "with": with }))?;
            Ok(Transient(concept.this()))
        };
        branch
            .transaction()
            .assert(assign_rule()?)
            .assert(stage)
            .assert(issue_command)
            .assert(transient(&staged)?)
            .assert(transient(&command_fields)?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let (a, b) = (
            Value::String("member-a".to_string()),
            Value::String("member-b".to_string()),
        );
        let (durable, transient) = if a.tiebreak() > b.tiebreak() {
            (a, b)
        } else {
            (b, a)
        };
        let (Value::String(durable_who), Value::String(transient_who)) =
            (durable.clone(), transient)
        else {
            unreachable!("both values are text");
        };

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        super::oracle::evaluations();
        branch
            .transaction()
            .assert(
                dialog_query::the!("cmd.assign/who")
                    .of(command.clone())
                    .is(durable_who),
            )
            .assert(
                dialog_query::the!("src/who")
                    .of(command.clone())
                    .is(transient_who),
            )
            .assert(
                dialog_query::the!("src/issue")
                    .of(command.clone())
                    .is(issue.clone()),
            )
            .assert(
                dialog_query::the!("src/note")
                    .of(command)
                    .is("from the board".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            super::oracle::evaluations(),
            // Round 1: `assign_rule` seeded by the durable `who` alone,
            // and `stage` by its three rows together. Round 2:
            // `issue_command` by its three rows together. Round 3:
            // `assign_rule` by the command's three rows together, which
            // find nothing, then by each alone.
            1 + 1 + 1 + (1 + 3),
            "the round-3 group found nothing, so each of its three rows was seeded alone"
        );
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "issue/assignee", &issue).await?,
            vec![durable],
            "the rows left free read the durable `who` the tie elects, as seeding them alone does"
        );
        Ok(())
    }

    /// A row the watermark lag carries in groups with this commit's rows
    /// of the same entity: the issue arrives by a raw commit, the `who`
    /// and `note` by an inducing one, and the firing derives the head
    /// as seeding them one by one does.
    #[dialog_common::test]
    async fn it_groups_a_lag_row_with_the_commit_rows_of_its_entity() -> Result<()> {
        use futures_util::stream;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(assign_rule()?)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let command: Entity = "cmd:1".parse()?;
        let issue: Entity = "issue:1".parse()?;
        branch
            .commit(stream::iter(vec![Instruction::Assert(
                Fact {
                    the: "cmd.assign/issue".parse()?,
                    of: command.clone(),
                    is: Value::Entity(issue.clone()),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        super::oracle::evaluations();
        branch
            .transaction()
            .assert(
                dialog_query::the!("cmd.assign/who")
                    .of(command.clone())
                    .is("member-0".to_string()),
            )
            .assert(
                dialog_query::the!("cmd.assign/note")
                    .of(command)
                    .is("from the board".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            super::oracle::evaluations(),
            1,
            "the lag's row and the commit's two, one evaluation"
        );
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "issue/assignee", &issue).await?,
            vec![Value::String("member-0".to_string())]
        );
        Ok(())
    }

    /// A set field shows every value it holds, not only the one this
    /// commit adds, so a row binding it never seeds with the others:
    /// the title row, seeded alone, still finds the tag the branch
    /// already held.
    #[dialog_common::test]
    async fn it_finds_older_values_of_a_set_field_a_row_leaves_free() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "Record each tag a titled document holds",
            "assert!": {
                "with": { "tag": { "the": "seen/tag", "as": "text:", "cardinality": "many" } }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "tag": { "the": "doc/tag", "as": "text:", "cardinality": "many" },
                            "title": { "the": "doc/title", "as": "text:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "tag": { "?": { "name": "tag" } },
                        "title": { "?": { "name": "title" } }
                    }
                }
            ]
        }))?;
        let doc: Entity = "doc:1".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/tag")
                    .of(doc.clone())
                    .is("old".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/tag")
                    .of(doc.clone())
                    .is("new".to_string()),
            )
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is("Title".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let mut tags = values(&branch, &operator, "seen/tag", &doc).await?;
        tags.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(
            tags,
            vec![
                Value::String("new".to_string()),
                Value::String("old".to_string())
            ],
            "the title's seed reaches the tag the branch already held"
        );
        Ok(())
    }

    /// An inductive rule READING a sequence wakes for a member write:
    /// the write's attribute probes the domain half's cover key, the
    /// rule seeds with both the value and the key bound, and its head
    /// records the key it saw.
    #[dialog_common::test]
    async fn it_fires_a_rule_reading_a_collection() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "Record where a member sits",
            "assert!": {
                "with": {
                    "key": { "the": "seen/key", "as": "text:" }
                }
            },
            "when": [
                {
                    "assert": list_members(),
                    "where": {
                        "this": { "?": { "name": "list" } },
                        "member": {
                            "the": { "?": { "name": "key" } },
                            "is": { "?": { "name": "this" } }
                        }
                    }
                }
            ]
        }))?;
        let list: Entity = "list:1".parse()?;
        let item: Entity = "item:1".parse()?;
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let member: dialog_corpus::Relation = "todo.list/N5".parse()?;
        branch
            .transaction()
            .assert(
                dialog_query::Relation::from(member)
                    .of(list.clone())
                    .is(item.clone()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        assert_eq!(
            values(&branch, &operator, "seen/key", &item).await?,
            vec![Value::String("N5".to_string())],
            "the rule fired on the member write with the key bound"
        );
        Ok(())
    }

    /// A rule filing `todo.item/name` under the keyed collection
    /// `domain`, keyed by `keyed`: each item's name is its key.
    fn filing(domain: &str, keyed: &str) -> Result<InductiveRule> {
        Ok(serde_json::from_value(json!({
            "description": "File an item under its name",
            "assert!": {
                "with": {
                    "entry": {
                        "the": { "domain": domain, "keyed": keyed },
                        "cardinality": "many",
                        "as": "entity:"
                    }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "list": { "the": "todo.item/list", "as": "entity:" },
                            "name": { "the": "todo.item/name", "as": "text:" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "entry" } },
                        "list": { "?": { "name": "this" } },
                        "name": { "?": { "name": "entry/key" } }
                    }
                }
            ]
        }))?)
    }

    /// The reasons the branch's `session:` gives under
    /// `dialog.rule/set-aside` for `rule`.
    fn set_aside(branch: &Branch, rule: &Entity) -> Result<Vec<String>> {
        Ok(branch
            .overlay()
            .scan(
                &dialog_corpus::Selector::new()
                    .the("dialog.rule/set-aside".parse()?)
                    .of(rule.clone()),
            )
            .into_iter()
            .map(|fact| format!("{:?}", fact.is))
            .collect())
    }

    /// A head entry whose key has the wrong shape for its collection
    /// never lands in the other half of the domain: a dictionary keyed by
    /// an uppercase name would be a sequence member, and a sequence keyed
    /// by a lowercase name, or by text that is no base62 position, would
    /// be a dictionary entry or no attribute. The key is the data's, so
    /// the firing is set aside, `CommitError::Key` its reason under
    /// `dialog.rule/set-aside`, and the commit lands with what it staged.
    #[dialog_common::test]
    async fn it_sets_aside_a_key_of_the_wrong_shape() -> Result<()> {
        for (domain, keyed_as, name) in [
            ("todo.named", "dictionary", "Milk"),
            ("todo.ordered", "sequence", "milk"),
            ("todo.ordered", "sequence", "N!"),
        ] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            branch
                .transaction()
                .assert(filing(domain, keyed_as)?)
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;

            let list: Entity = "list:1".parse()?;
            let item: Entity = "item:1".parse()?;
            branch
                .transaction()
                .assert(
                    dialog_query::the!("todo.item/list")
                        .of(item.clone())
                        .is(list.clone()),
                )
                .assert(
                    dialog_query::the!("todo.item/name")
                        .of(item.clone())
                        .is(name.to_string()),
                )
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
            let written = branch
                .claims()
                .select(dialog_corpus::Selector::new().of(item.clone()))
                .perform(&operator)
                .await?
                .collect::<Vec<_>>()
                .await;
            assert_eq!(written.len(), 2, "{name:?}: what the commit staged lands");
            let filed = branch
                .claims()
                .select(dialog_corpus::Selector::new().of(list.clone()))
                .perform(&operator)
                .await?
                .collect::<Vec<_>>()
                .await;
            assert!(filed.is_empty(), "{name:?}: no entry is filed");
            let reasons = set_aside(&branch, &filing(domain, keyed_as)?.this())?;
            assert_eq!(reasons.len(), 1, "{name:?}: {reasons:?}");
            assert!(reasons[0].contains(domain), "{name:?}: {reasons:?}");
        }
        Ok(())
    }

    /// A head entry whose key a fact gives as a value of no text type,
    /// which the rule's types left open, is set aside naming the value,
    /// `CommitError::HeadKeyNotText` its reason under
    /// `dialog.rule/set-aside`, and the commit lands with what it staged:
    /// a key is the name half of the attribute the entry is written
    /// under, and a number names none.
    #[dialog_common::test]
    async fn it_sets_aside_a_key_that_is_not_text() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let rule: InductiveRule = serde_json::from_value(json!({
            "description": "File an item under its index",
            "assert!": {
                "with": {
                    "entry": {
                        "the": { "domain": "todo.indexed", "keyed": "dictionary" },
                        "cardinality": "many",
                        "as": "entity:"
                    }
                }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "list": { "the": "todo.item/list", "as": "entity:" },
                            "index": { "the": "todo.item/index" }
                        }
                    },
                    "where": {
                        "this": { "?": { "name": "entry" } },
                        "list": { "?": { "name": "this" } },
                        "index": { "?": { "name": "entry/key" } }
                    }
                }
            ]
        }))?;
        let rule_entity = rule.this();
        let list: Entity = "list:1".parse()?;
        let item: Entity = "item:1".parse()?;
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;

        let entry_rule = rule_entity;
        branch
            .transaction()
            .assert(
                dialog_query::the!("todo.item/list")
                    .of(item.clone())
                    .is(list.clone()),
            )
            .assert(
                dialog_query::the!("todo.item/index")
                    .of(item.clone())
                    .is(7u32),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            values(&branch, &operator, "todo.item/list", &item).await?,
            vec![Value::Entity(list.clone())],
            "what the commit staged lands"
        );
        let reasons = set_aside(&branch, &entry_rule)?;
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(
            reasons[0].contains("todo.indexed") && reasons[0].contains('7'),
            "a number is no key: {reasons:?}"
        );
        Ok(())
    }
}
