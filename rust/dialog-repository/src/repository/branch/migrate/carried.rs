//! Edits that another device's migration did not know of.
//!
//! A migration writes a reference to a concept anew, under the name the
//! concept has now. That is a claim of its own, newer than an edit another
//! device made before and had not sent. Left at that, the reference would
//! stand over the edit, though nobody chose it again.
//!
//! So a carried claim counts for the one it was carried from. History says
//! which that is: the commit that wrote the reference withdrew the earlier
//! name from the same cell, and the record of it names the claims it took.
//!
//! - Where a side had seen those claims and held them no more, it replaced
//!   them, or took them back. The carried one goes, as they would in a merge.
//! - Where nobody did, and another value of the cell is later than they are,
//!   that value is written again, so it is read, as it would be over them.
//!
//! A value that a migration wrote again, for a rule that reads a reference
//! ([`overruled`](super::overruled)) or for an edit, counts for the one it was
//! written over. The commit took that back as well, and its record says so.
//!
//! A reference a person wrote is no carried claim, whatever it names: the
//! commit that wrote it withdrew no earlier name.
//!
//! What is said of a rule, a name or a comment, is carried from the entity the
//! rule had to the one it has now, and is settled alike ([`strays`]). There an
//! edit is no rival in the same cell: it is left on the earlier entity, where
//! nobody reads it, and has to move as well.
//!
//! So is the rule itself. One that a side had removed goes, though another
//! device's migration stored it anew.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;
use std::sync::Arc;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{
    Claim, Context, Edition, History as _, HistorySelector, Origin, Record, TreeHistory, Version,
};
use dialog_corpus::merge::history_scope;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::tree::is_reserved;
use dialog_corpus::tree::{META_NAME, WRITTEN_AGAIN};
use dialog_corpus::{
    DialogCorpusError, Entity, Fact, FactView, Instruction, Relation, Selector, State, Value,
    history_key_version,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::{Change, Prefetch};
use futures_util::future::{join, try_join, try_join_all};
use futures_util::{StreamExt as _, TryStreamExt as _};

use super::holds_many;
use super::overruled::{Age, Ages, ages_of};
use crate::repository::archive::{TreeEnv, erased};
use crate::repository::branch::Branch;
use crate::repository::branch::context::full_context;
use crate::repository::branch::registry::RegistryEnv;
use crate::repository::branch::upgrade::{concepts_of, moved_to};
use crate::repository::snapshot::Snapshot;
use crate::rules::{RULE_FACTS, source_attr};
use crate::stack::durable::{standing, unreadable_content};
use crate::{CommitError, Index, Revision};

/// A relation of an entity.
pub(super) type Cell = (Relation, Entity);

/// What a cell holds: each value, and the versions of its claims.
pub(super) type Held = Vec<(Value, Vec<Version>)>;

/// The rules that an application withdraws by itself, and what it installs for
/// each.
pub(super) type Replaced = BTreeSet<(Entity, Entity)>;

/// The claims that revisions took out of a cell, by revision.
type Taken = Vec<(Version, Vec<Version>)>;

/// The same of the bodies a rule was made from, by the entity of each. A commit
/// that stored several gave them one version, so that alone tells none apart.
type Bodies = BTreeMap<Entity, Taken>;

/// What is left to write for the edits a migration did not know of.
#[derive(Default)]
pub(super) struct Settled {
    /// The carried references that go.
    pub(super) withdrawn: Vec<Fact>,
    /// The values written again, each with how new it is by what it stands for.
    pub(super) again: Vec<(Fact, Option<Age>)>,
}

/// What was called one thing, and is called another now. One name may have
/// become several.
#[derive(Default)]
pub(super) struct Names {
    /// What each name is now where it is the value of a fact.
    values: BTreeMap<Entity, BTreeSet<Entity>>,
    /// What each name is now where a fact is said of it.
    words: BTreeMap<Entity, BTreeSet<Entity>>,
    /// What each of those was.
    was: BTreeMap<Entity, BTreeSet<Entity>>,
}

impl Names {
    /// Say that `from`, where it is the value of a fact, is `to` now.
    pub(super) fn refer(&mut self, from: Entity, to: Entity) {
        self.values.entry(from).or_default().insert(to);
    }

    /// Say that `from` is `to` now, as a value and where a fact is said of it.
    pub(super) fn carry(&mut self, from: Entity, to: Entity) {
        let was = self.was.entry(to.clone()).or_default();
        was.insert(from.clone());
        let words = self.words.entry(from.clone()).or_default();
        words.insert(to.clone());
        self.refer(from, to);
    }

    /// What `name` is called now where it is a value.
    fn value_now<'a>(&'a self, name: &Entity) -> impl Iterator<Item = &'a Entity> {
        self.values.get(name).into_iter().flatten()
    }

    /// What `name` is called now where a fact is said of it.
    fn of_now<'a>(&'a self, name: &Entity) -> impl Iterator<Item = &'a Entity> {
        self.words.get(name).into_iter().flatten()
    }

    /// What a value may be called now that was called otherwise.
    fn targets(&self) -> BTreeSet<&Entity> {
        self.values.values().flatten().collect()
    }

    /// Whether a carried fact that says `now` may have said `was`.
    pub(super) fn says(&self, was: &Value, now: &Value) -> bool {
        match (was, now) {
            (Value::Entity(was), Value::Entity(now)) => self.value_now(was).any(|to| to == now),
            _ => false,
        }
    }

    /// The cells that a fact in `cell` may have been carried from: it, and the
    /// same relation of what its entity was called.
    pub(super) fn sources(&self, cell: &Cell) -> Vec<Cell> {
        let of = self.was.get(&cell.1).into_iter().flatten();
        let of = of.map(|from| (cell.0.clone(), from.clone()));
        [cell.clone()].into_iter().chain(of).collect()
    }
}

/// Settle the facts that a migration carried, here or on another device, and
/// the edits that met them in `view`: `arrived` is what came since the rules
/// here last ran, at `mark`, `records` the history of that, and `names` what
/// was called otherwise. `ages` is how new each claim is that such a migration
/// wrote. `own` is the writer this device is, where it merged
/// what came, and `unsent` what whoever wrote that had not seen.
///
/// Reads nothing but `arrived` where no carried fact came whose earlier form
/// this device did not hold.
pub(super) async fn settle<Env: RegistryEnv>(
    view: &Snapshot,
    (mark, own, unsent): (Option<&Revision>, Option<Origin>, Option<&[Unsent]>),
    (arrived, records, (Carried { again, .. }, ages)): (&[Instruction], &[Came], (&Carried, &Ages)),
    names: &Names,
    env: &Env,
) -> Result<Settled, CommitError> {
    let Some(mark) = mark else {
        return Ok(Settled::default());
    };
    let taking = takes(mark, records, &made_here(own, unsent));
    let edits = async {
        if taking.is_empty() {
            return Ok(BTreeMap::new());
        }
        let covered = covered(view, &taking, (names, again.keys()), env);
        Box::pin(covered).await
    };
    let came: BTreeSet<Cell> = came(arrived, names);
    let covered = edits.await?;
    let cells = came.iter().chain(covered.keys()).chain(again.keys());
    let cells: BTreeSet<Cell> = cells.cloned().collect();
    if cells.is_empty() {
        return Ok(Settled::default());
    }

    let before = Snapshot::new(view.subject(), mark.clone())?;
    let seen = seen(view, &before, mark, env);
    let held = try_join_all(cells.into_iter().map(async |cell| {
        let sources = names.sources(&cell);
        let was = sources.iter().map(|cell| held(&before, cell, env));
        let (now, was) = try_join(held(view, &cell, env), try_join_all(was)).await?;
        let was: Held = was.into_iter().flatten().collect();
        Ok::<_, CommitError>((cell, sources, now, was))
    }));
    let (seen, held) = try_join(seen, held).await?;

    let settled = held.into_iter().map(async |(cell, sources, now, was)| {
        let mut settled = Settled::default();
        let fact = |is: &Value| Fact {
            the: cell.0.clone(),
            of: cell.1.clone(),
            is: is.clone(),
        };
        // The values that stay: since when each is read, and since when the
        // claim it stands for was, which is itself but where it is carried.
        let mut stay = Vec::new();
        for (value, versions) in &now {
            // In its own cell what a carried fact says has another name; what
            // is said of a thing that has one may be the same.
            let earlier = |source: &Cell, is: &Value| {
                names.says(is, value) || (*source != cell && is == value)
            };
            let from = match written_over(again.get(&cell), value, versions) {
                Some(from) => Some(from),
                None => carried_from(view, &sources, earlier, versions, env).await?,
            };
            if let Some(from) = &from
                && (gone(&seen, &was, from, versions) || taken(covered.get(&cell), from, versions))
            {
                settled.withdrawn.push(fact(value));
                continue;
            }
            let since = ages.of(&fact(value), &ages_of(from.as_ref().unwrap_or(versions)));
            stay.push((value, standing(versions), since));
        }
        // The one to be read, where another is for having been carried alone.
        let read = stay.iter().max_by_key(|(_, read, _)| *read);
        let latest = stay.iter().max_by_key(|(_, read, since)| (*since, *read));
        if let (Some(read), Some(latest)) = (read, latest)
            && latest.2 > read.2
            && !holds_many(view, &cell.0, env).await?
        {
            settled.again.push((fact(latest.0), latest.2));
        }
        Ok::<_, CommitError>(settled)
    });
    let mut all = Settled::default();
    for settled in try_join_all(settled).await? {
        all.withdrawn.extend(settled.withdrawn);
        all.again.extend(settled.again);
    }
    Ok(all)
}

/// The cells a fact came into, under the name it has now, where the earlier one
/// did not leave with it: this device did not hold that.
fn came(arrived: &[Instruction], names: &Names) -> BTreeSet<Cell> {
    let targets = names.targets();
    let mut came = BTreeSet::new();
    let mut left = BTreeSet::new();
    for row in arrived {
        let Fact { the, of, is } = row.fact();
        if is_reserved(the.as_str()) {
            continue;
        }
        match row {
            Instruction::Retract(_) => {
                let mut says = vec![value(is)];
                if let Value::Entity(is) = is {
                    let now = names.value_now(is);
                    says.extend(now.map(|to| value(&Value::Entity(to.clone()))));
                }
                for of in names.of_now(of).chain([of]) {
                    let cell = (the.clone(), of.clone());
                    left.extend(says.iter().map(|is| (cell.clone(), is.clone())));
                }
            }
            _ => {
                let named = matches!(is, Value::Entity(is) if targets.contains(is));
                if named || names.was.contains_key(of) {
                    came.insert(((the.clone(), of.clone()), value(is)));
                }
            }
        }
    }
    came.difference(&left)
        .map(|(cell, _)| cell.clone())
        .collect()
}

/// A history record that came: the commit it is of, what it says, and whether
/// that commit took the value back and wrote it again.
#[derive(Clone)]
pub(crate) struct Came {
    pub(super) version: Version,
    pub(super) record: Record,
    again: bool,
}

/// What the migrations of other devices wrote, by the history that came.
#[derive(Default)]
pub(super) struct Carried {
    /// Each fact they carried or wrote again.
    pub(super) dated: Vec<Dated>,
    /// Each value they wrote again, by its cell: the commit that did, and the
    /// claims it was written over.
    again: BTreeMap<Cell, Vec<Written>>,
    /// Each reference that was there where a commit of theirs took another's
    /// place with it, and that commit. Which of the claims it is from are a
    /// migration's too, and older than they say, is for whoever asks to read.
    pub(super) mixed: Vec<(Fact, Version)>,
}

/// A fact that a migration wrote, how new its claim is, and the age of what that
/// stands for. The same fact at another age is a person's.
#[derive(Clone)]
pub(super) struct Dated {
    pub(super) fact: Fact,
    pub(super) at: Age,
    pub(super) since: Age,
    /// The claims it stands for.
    pub(super) from: Vec<Version>,
}

/// A value, the commit that wrote it again, and the claims it had before.
type Written = (Value, Version, Vec<Version>);

/// Find in `records` what was carried by `names`, and what the commits that did
/// wrote again. In the commits of `lines`, which are migrations', whatever took
/// the place of another reference was carried from that.
pub(super) fn carried_in(records: &[Came], names: &Names, lines: &BTreeSet<Origin>) -> Carried {
    let mut commits: BTreeMap<Version, (BTreeMap<Cell, Vec<&Claim>>, Vec<_>)> = BTreeMap::new();
    // A person may take a value back and write it in one commit as well. Theirs
    // does not say that a migration did, and cannot.
    let says = |came: &&Came| {
        let written = matches!(came.record, Record::Assert(_));
        written && came.record.claim().the.as_str() == WRITTEN_AGAIN
    };
    let ours: BTreeSet<Version> = records
        .iter()
        .filter(says)
        .map(|came| came.version)
        .collect();
    for Came {
        version,
        record,
        again,
    } in records
    {
        let (withdrawn, written) = commits.entry(*version).or_default();
        let claim = record.claim();
        if is_reserved(claim.the.as_str()) {
            continue;
        }
        match record {
            Record::Retract(_) => {
                let cell = (claim.the.clone(), claim.of.clone());
                withdrawn.entry(cell).or_default().push(claim);
            }
            Record::Assert(_) => written.push((claim, *again, ours.contains(version))),
        }
    }
    let mut carried = Carried::default();
    for (version, (withdrawn, written)) in commits {
        for (claim, again, says) in written {
            let cell = (claim.the.clone(), claim.of.clone());
            let fact = Fact {
                the: claim.the.clone(),
                of: claim.of.clone(),
                is: claim.is.clone(),
            };
            let sources = names.sources(&cell);
            let moves = lines.contains(&version.origin);
            let refers = |was: &Value| {
                let both = matches!((was, &claim.is), (Value::Entity(_), Value::Entity(_)));
                both && *was != claim.is
            };
            let from = sources.iter().flat_map(|source| {
                let claims = withdrawn.get(source).into_iter().flatten();
                claims.filter(|was| {
                    names.says(&was.is, &claim.is)
                        || (*source != cell && was.is == claim.is)
                        || (moves && *source == cell && refers(&was.is))
                })
            });
            let from = from.flat_map(|was| was.cause.versions()).copied();
            let mut from: BTreeSet<Version> = from.collect();
            // One that was there as well is also what it was there. A person may
            // have chosen it over the other.
            if moves && again && !from.is_empty() {
                from.extend(claim.cause.versions());
                carried.mixed.push((fact.clone(), version));
            }
            let from: Vec<Version> = from.into_iter().collect();
            let Some(at) = standing(from_ref(&version)) else {
                continue;
            };
            if let Some(since) = standing(&from) {
                carried.dated.push(Dated {
                    fact,
                    at,
                    since,
                    from,
                });
            } else if let Some(since) = standing(claim.cause.versions())
                && again
                && says
            {
                let held = carried.again.entry(cell).or_default();
                let from = claim.cause.versions().to_vec();
                held.push((fact.is.clone(), version, from.clone()));
                carried.dated.push(Dated {
                    fact,
                    at,
                    since,
                    from,
                });
            }
        }
    }
    // What a value was written over may be another migration's too. Each of those
    // claims is as new as what it stands for, and the value as the newest.
    carried.dated.sort_by_key(|dated| dated.at);
    let mut ages = Ages::default();
    for dated in &mut carried.dated {
        if let Some(since) = ages.of(&dated.fact, &ages_of(&dated.from)) {
            dated.since = since;
        }
        ages.stands(dated);
    }
    carried
}

/// The claims that `is` was written over, where each of its `versions` is of a
/// commit that wrote it `again`.
fn written_over(
    again: Option<&Vec<Written>>,
    is: &Value,
    versions: &[Version],
) -> Option<Vec<Version>> {
    let mut over = Vec::new();
    for version in versions {
        let mut again = again?.iter();
        let (.., from) = again.find(|(value, by, _)| by == version && value == is)?;
        over.extend(from);
    }
    (!over.is_empty()).then_some(over)
}

/// The commits this device made that whoever wrote what came last had not seen,
/// by `unsent`: `own` is the writer it is, where it merged that. None where that
/// is not known.
fn made_here(own: Option<Origin>, unsent: Option<&[Unsent]>) -> BTreeSet<Version> {
    let unsent = unsent.into_iter().flatten().map(|(version, ..)| *version);
    unsent.filter(|by| own == Some(by.origin)).collect()
}

/// Those of `records`, the history since `mark`, that may take out what a
/// migration carried and `mark` does not tell of. `made` are the commits this
/// device had not sent.
///
/// On a device that had migrated by then it is any: it may hold the reference,
/// and the edit came. Another one knows by what it held at the mark, but for
/// what it took out itself after that: the rules did not run up to a save where
/// the process ended right after it (#2794).
fn takes<'a>(mark: &Revision, records: &'a [Came], made: &BTreeSet<Version>) -> Vec<&'a Came> {
    let moved = has_moved(mark);
    let taking = records.iter().filter(|came| {
        let claim = came.record.claim();
        let itself = made.contains(&came.version) && !claim.cause.versions().is_empty();
        moved || itself && (claim.the == source_attr() || !is_reserved(claim.the.as_str()))
    });
    taking.collect()
}

/// The claims that what came, whose history is `records`, took out of each cell
/// that holds what may be carried, by `names`, or of what that may be carried
/// from, and of the cells `again` that a migration wrote a value of again, by
/// the revision that took them.
async fn covered<Env: RegistryEnv>(
    view: &Snapshot,
    records: &[&Came],
    (names, again): (&Names, impl Iterator<Item = &Cell>),
    env: &Env,
) -> Result<BTreeMap<Cell, Taken>, CommitError> {
    let named = names.targets().into_iter();
    let named = named.map(|to| Selector::new().is(Value::Entity(to.clone())));
    let words = names.was.keys().map(|to| Selector::new().of(to.clone()));
    let facts = try_join_all(named.chain(words).map(async |facts| {
        let facts = view.claims().select(facts).perform(env).await?;
        let facts: Vec<FactView> = facts.try_collect().await?;
        let facts = facts.iter().filter_map(|fact| fact.to_owned().ok());
        Ok::<_, CommitError>(facts.collect::<Vec<Fact>>())
    }));
    let facts = facts.await?;
    let mut takes: BTreeMap<Cell, Taken> = BTreeMap::new();
    for Came {
        version, record, ..
    } in records
    {
        let claim = record.claim();
        let cell = (claim.the.clone(), claim.of.clone());
        let taken = claim.cause.versions().to_vec();
        takes.entry(cell).or_default().push((*version, taken));
    }
    let cells = facts
        .into_iter()
        .flatten()
        .filter(|fact| !is_reserved(fact.the.as_str()))
        .map(|fact| (fact.the, fact.of));
    let cells: BTreeSet<Cell> = cells.chain(again.cloned()).collect();
    let covered = cells.into_iter().filter_map(|cell| {
        let sources = names.sources(&cell);
        let taken = sources.iter().filter_map(|cell| takes.get(cell)).flatten();
        let taken: Taken = taken.cloned().collect();
        (!taken.is_empty()).then_some((cell, taken))
    });
    Ok(covered.collect())
}

/// The history records that `now` holds and `mark` did not.
pub(in crate::repository::branch) async fn came_since(
    subject: &Subject,
    mark: &Revision,
    now: &Revision,
    store: &dyn TreeEnv,
) -> Result<Vec<Came>, CommitError> {
    if mark.tree == now.tree {
        return Ok(Vec::new());
    }
    let archive = ArchiveScope::new(subject.clone());
    let tree = |head: &Revision| Index::at(subject.clone(), NodeHash::from(*head.tree.hash()));
    let (then, now) = (tree(mark), tree(now));
    let scope = history_scope();
    let mode = Prefetch::Eager;
    let changes = then.differentiate_within_with(&now, &scope[..1], &store, &store, mode);
    let changes: Vec<Change<_, _>> = Box::pin(changes)
        .try_collect()
        .await
        .map_err(DialogCorpusError::from)?;
    let entries = changes.into_iter().filter_map(|change| match change {
        Change::Add(entry) => match entry.value {
            State::Added(datum) => Some((entry.key, datum)),
            _ => None,
        },
        Change::Remove(_) => None,
    });
    // The long values are asked for together too. What a peer's record says and
    // this device cannot read takes nothing out.
    let archive = &archive;
    let records = entries.map(async |(key, datum)| {
        let spilled = match fetch_spilled(&store, archive, &key).await {
            Err(error) if unreadable_content(&error) => return Ok(None),
            read => read?,
        };
        let again = datum.is_written_again();
        let record = Record::try_from_key_datum_with_value(&key, datum, spilled);
        let read = history_key_version(&key).ok().zip(record.ok());
        Ok::<_, CommitError>(read.map(|(version, record)| Came {
            version,
            record,
            again,
        }))
    });
    let records = try_join_all(records).await?;
    Ok(records.into_iter().flatten().collect())
}

/// A write that whoever wrote what came last had not seen: the commit, and the
/// cell it wrote.
pub(crate) type Unsent = (Version, Relation, Entity);

/// What `tip`, the head of `branch`, holds that whoever wrote what came last had
/// not seen: nothing where this device took their head as it came, and what it
/// had not sent where it `merged` that into its own.
///
/// `None` where what they had seen is not remembered from the merge, which only
/// costs a migration more to ask.
pub(in crate::repository::branch) async fn unsent(
    branch: &Branch,
    tip: &Revision,
    merged: Option<Origin>,
    store: &dyn TreeEnv,
) -> Result<Option<Vec<Unsent>>, CommitError> {
    let Some(own) = merged else {
        return Ok(Some(Vec::new()));
    };
    let subject = branch.subject();
    let root = tip.tree.hash();
    let history = TreeHistory::from_root(subject, root, store).with_record_cache(branch.records());
    let contexts = branch.contexts();
    let Some(record) = history.revision_record(&tip.version()).await? else {
        return Ok(None);
    };
    let (ours, theirs): (Vec<Version>, Vec<Version>) = record
        .parents
        .iter()
        .partition(|parent| parent.origin == own);
    let ([_], [theirs]) = (&ours[..], &theirs[..]) else {
        return Ok(None);
    };
    let head = tip.version();
    let known = join(contexts.cached(&head), contexts.cached(theirs));
    let (Some(all), Some(theirs)) = known.await else {
        return Ok(None);
    };
    match written_beyond(&history, &all, &theirs).await {
        Ok(writes) => Ok(Some(writes)),
        Err(error) if unreadable_content(&error) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// What the commits that `all` has seen and `theirs` has not wrote, by `history`.
pub(super) async fn written_beyond(
    history: &TreeHistory<&dyn TreeEnv>,
    all: &Context,
    theirs: &Context,
) -> Result<Vec<Unsent>, DialogCorpusError> {
    let spans = all.iter().filter_map(|(origin, held)| {
        let seen = theirs.get(origin).map(|seen| seen.edition);
        let first = seen.map_or(Edition::new(0), |seen| seen.successor());
        let first = Version::new(*origin, first);
        (first.edition <= held.edition).then(|| (first, Version::new(*origin, held.edition)))
    });
    let writes = spans.map(async |(first, last)| {
        let records = history.select(HistorySelector::Between(first, last));
        let writes = records.map_ok(|(version, record)| {
            let claim = record.claim();
            (version, claim.the.clone(), claim.of.clone())
        });
        writes.try_collect::<Vec<Unsent>>().await
    });
    Ok(try_join_all(writes).await?.into_iter().flatten().collect())
}

/// What the head `mark`, which `before` reads, had seen.
async fn seen<Env: RegistryEnv>(
    view: &Snapshot,
    before: &Snapshot,
    mark: &Revision,
    env: &Env,
) -> Result<Arc<Context>, CommitError> {
    let store = erased(env);
    let (contexts, history) = (view.contexts(), before.history(env));
    let subject = view.subject();
    let known = full_context(mark, &contexts, &subject, &store, &history);
    Ok(Box::pin(known).await?.context)
}

/// What `view` holds in `cell`.
pub(super) async fn held<Env: RegistryEnv>(
    view: &Snapshot,
    (the, of): &Cell,
    env: &Env,
) -> Result<Held, CommitError> {
    let cell = Selector::new().the(the.clone()).of(of.clone());
    let rows = view.claims().select(cell).perform(env).await?;
    let rows: Vec<FactView> = rows.try_collect().await?;
    let rows = rows.iter().filter_map(|row| {
        let versions = row.versions().copied().collect();
        Some((row.to_owned().ok()?.is, versions))
    });
    Ok(rows.collect())
}

/// The claims that one written at `versions` was carried from: those of a value
/// that is `earlier` in one of the cells `was`, which the same commits withdrew.
/// `None` where a person wrote any of it.
pub(super) async fn carried_from<Env: RegistryEnv>(
    view: &Snapshot,
    was: &[Cell],
    earlier: impl Fn(&Cell, &Value) -> bool,
    versions: &[Version],
    env: &Env,
) -> Result<Option<Vec<Version>>, CommitError> {
    let from = carried_of(view, was, earlier, versions, env).await?;
    Ok(from.map(|from| from.into_values().flatten().collect()))
}

/// The same by the cell each claim was in: one commit may have written several.
async fn carried_of<Env: RegistryEnv>(
    view: &Snapshot,
    was: &[Cell],
    earlier: impl Fn(&Cell, &Value) -> bool,
    versions: &[Version],
    env: &Env,
) -> Result<Option<BTreeMap<Cell, Vec<Version>>>, CommitError> {
    let history = view.history(env);
    let history = &history;
    let written = versions.iter().map(async |version| {
        let cells = was.iter().map(async |cell| {
            // Of what a peer's record says and this device cannot read, no
            // claim is known to be carried.
            let claims = match history.claims_at(version, &cell.1, &cell.0).await {
                Err(error) if unreadable_content(&error) => Vec::new(),
                read => read?,
            };
            Ok::<_, CommitError>((cell, claims))
        });
        try_join_all(cells).await
    });
    let mut from: BTreeMap<Cell, Vec<Version>> = BTreeMap::new();
    for cells in try_join_all(written).await? {
        let mut carried = false;
        for (cell, claims) in cells {
            let withdrawn = claims.iter().filter(|claim| earlier(cell, &claim.is));
            let withdrawn = withdrawn.flat_map(|claim| claim.cause.versions()).copied();
            let withdrawn: Vec<Version> = withdrawn.collect();
            if !withdrawn.is_empty() {
                carried = true;
                from.entry(cell.clone()).or_default().extend(withdrawn);
            }
        }
        if !carried {
            return Ok(None);
        }
    }
    Ok((!from.is_empty()).then_some(from))
}

/// Whether the claims `from` were gone where a side stood that had `seen` them
/// all and held `was`, and it did not carry them itself, at `versions`.
fn gone(seen: &Context, was: &Held, from: &[Version], versions: &[Version]) -> bool {
    let mut held = was.iter().flat_map(|(_, held)| held);
    from.iter().all(|version| seen.observes(version))
        && !held.any(|held| from.contains(held) || versions.contains(held))
}

/// Whether what came took out all the claims `from`, other than to carry them
/// to the claim that stands at `versions`.
fn taken(came: Option<&Taken>, from: &[Version], versions: &[Version]) -> bool {
    let came = came.into_iter().flatten();
    let came = came.filter(|(by, _)| !versions.contains(by));
    let taken: BTreeSet<&Version> = came.flat_map(|(_, taken)| taken).collect();
    from.iter().all(|version| taken.contains(version))
}

/// The rules that another device moved, and what is said of them, where that
/// one did not know what was written or taken back here.
#[derive(Default)]
pub(in crate::repository::branch) struct Strays {
    /// The rules that were removed, by the entity they have now.
    pub(in crate::repository::branch) removed: BTreeSet<Entity>,
    /// What the rules that moved and their concepts were called, and are now,
    /// where such a rule may be stored no longer, or came as it is now.
    pub(in crate::repository::branch) names: Vec<(Entity, Entity)>,
    /// What was carried to a rule and goes.
    pub(in crate::repository::branch) withdrawn: Vec<Fact>,
    /// What was left on the entity a rule had, and the one it has now.
    pub(in crate::repository::branch) left: Vec<(Fact, Entity)>,
}

/// Find what is said of rules that a migration moved, here or on another
/// device, and was written or taken back where that one did not know of it.
/// `arrived` is what came since the rules here last ran, at `mark`, `records`
/// the history of that, and `merged` the writer this device is, where it merged
/// that with what it had written. `unsent` is what whoever wrote that had not
/// seen. `replaces` are the rules that the application replaces by itself, and
/// what by.
pub(in crate::repository::branch) async fn strays<Env: RegistryEnv>(
    view: &Snapshot,
    mark: Option<&Revision>,
    (arrived, records): (&[Instruction], &[Came]),
    (merged, unsent, replaces): (Option<Origin>, Option<&[Unsent]>, &Replaced),
    env: &Env,
) -> Result<Strays, CommitError> {
    let Some(mark) = mark else {
        return Ok(Strays::default());
    };
    // A device that has not moved and had nothing of its own removed no rule
    // that the one which replaced it did not know of.
    let none = BTreeSet::new();
    let replaces = match has_moved(mark) || merged.is_some() {
        true => replaces,
        false => &none,
    };
    let left = arrived
        .iter()
        .filter(|row| matches!(row, Instruction::Retract(_)));
    let mut moved: Vec<Moved> = left.filter_map(|row| moves(row.fact())).collect();
    // A rule that came where none left for it: a new one, or one this device
    // had removed.
    let came: BTreeSet<Entity> = arrived
        .iter()
        .filter(|row| !matches!(row, Instruction::Retract(_)))
        .map(Instruction::fact)
        .filter(|fact| fact.the == source_attr())
        .map(|fact| fact.of.clone())
        .filter(|rule| !moved.iter().any(|moved| moved.to == *rule))
        .collect();
    let covers = &takes(mark, records, &made_here(merged, unsent))[..];
    if has_moved(mark) {
        moved.extend(moved_here(view, env).await?);
    } else if let Some(own) = merged {
        moved.extend(moved_with(&came, records, own));
    }
    // The bodies that what came took out, by the rule that was made of each.
    let mut bodies_taken: BTreeMap<Entity, Bodies> = BTreeMap::new();
    for Came {
        version, record, ..
    } in covers
    {
        let Record::Retract(claim) = record else {
            continue;
        };
        if claim.the != source_attr() {
            continue;
        }
        let took = (*version, claim.cause.versions().to_vec());
        for (_, to) in replaces.iter().filter(|(rule, _)| *rule == claim.of) {
            let bodies = bodies_taken.entry(to.clone()).or_default();
            let taken = bodies.entry(claim.of.clone()).or_default();
            taken.push(took.clone());
        }
        let Claim { the, of, is, .. } = claim.clone();
        if let Some(body) = moves(&Fact { the, of, is }) {
            let bodies = bodies_taken.entry(body.to.clone()).or_default();
            bodies.entry(body.from.clone()).or_default().push(took);
            moved.push(body);
        }
    }
    if moved.is_empty() && replaces.is_empty() {
        return Ok(Strays::default());
    }
    let mut names: Vec<(Entity, Entity)> = Vec::new();
    let mut bodies: BTreeMap<Entity, BTreeSet<Entity>> = BTreeMap::new();
    let mut rules: BTreeMap<Entity, Entity> = BTreeMap::new();
    for Moved { from, to, concepts } in moved {
        names.extend(concepts);
        bodies.entry(to.clone()).or_default().insert(from.clone());
        if from != to {
            rules.insert(from, to);
        }
    }
    // One whose entity held several names none of them by itself.
    let alone = rules.iter().filter(|(from, _)| {
        let from = bodies.values().filter(|bodies| bodies.contains(*from));
        from.count() == 1
    });
    names.extend(alone.map(|(from, to)| (from.clone(), to.clone())));
    names.sort();
    names.dedup();
    // What the application replaces is judged alike. It says itself what it
    // carries of such a rule, so no name is taken from here.
    for (rule, by) in replaces {
        bodies.entry(by.clone()).or_default().insert(rule.clone());
    }

    let before = Snapshot::new(view.subject(), mark.clone())?;
    let returned = async {
        let known = Known {
            view,
            before: &before,
            mark,
        };
        let suspects: BTreeSet<&Entity> = came.iter().chain(bodies_taken.keys()).collect();
        let returned = suspects.into_iter().map(async |rule| {
            let Some(earlier) = bodies.get(rule) else {
                return Ok(None);
            };
            let (new, taken) = (came.contains(rule), bodies_taken.get(rule));
            let returned = returned(known, (rule, earlier, replaces), (new, taken), env).await?;
            Ok::<_, CommitError>(returned.then(|| rule.clone()))
        });
        let returned = try_join_all(returned).await?;
        Ok::<_, CommitError>(returned.into_iter().flatten().collect())
    };
    let mut said: BTreeMap<Entity, Vec<Fact>> = BTreeMap::new();
    let (mut came, mut left) = (BTreeSet::new(), BTreeSet::new());
    let earlier: BTreeMap<&Entity, &Entity> = rules.iter().map(|(old, new)| (new, old)).collect();
    for row in arrived {
        let fact = row.fact();
        if fact.the.as_str().starts_with(RULE_FACTS) {
            continue;
        }
        let key = |of: &Entity| (fact.the.clone(), of.clone(), value(&fact.is));
        match row {
            Instruction::Retract(_) if rules.contains_key(&fact.of) => {
                left.insert(key(&fact.of));
            }
            Instruction::Retract(_) => {}
            _ if rules.contains_key(&fact.of) => {
                let said = said.entry(fact.of.clone()).or_default();
                said.push(fact.clone());
            }
            _ => {
                if let Some(old) = earlier.get(&fact.of) {
                    came.insert(key(old));
                }
            }
        }
    }
    // What this device said of each before, less what left since.
    let said_of = rules.keys().map(async |old| {
        let of = Selector::new().of(old.clone());
        let facts = before.claims().select(of).perform(env).await?;
        let facts: Vec<FactView> = facts.try_collect().await?;
        let facts = facts.iter().filter_map(|fact| fact.to_owned().ok());
        Ok::<_, CommitError>(facts.collect::<Vec<Fact>>())
    });
    // Its name is Dialog's own, which `arrived` leaves out.
    let name: Relation = META_NAME.parse()?;
    let named = rules.iter().map(async |(old, new)| {
        let of = (name.clone(), new.clone());
        let named = held(view, &of, env).await?;
        Ok::<_, CommitError>((!named.is_empty()).then(|| old.clone()))
    });
    let words = try_join(try_join_all(said_of), try_join_all(named));
    let read: (BTreeSet<Entity>, _) = try_join(Box::pin(returned), Box::pin(words)).await?;
    let (removed, (said_before, named)) = read;
    for fact in said_before.into_iter().flatten() {
        let key = (fact.the.clone(), fact.of.clone(), value(&fact.is));
        if !fact.the.as_str().starts_with(RULE_FACTS) && !left.contains(&key) {
            said.entry(fact.of.clone()).or_default().push(fact);
        }
    }

    let mut covered: BTreeMap<Cell, Taken> = BTreeMap::new();
    for Came {
        version, record, ..
    } in covers
    {
        let claim = record.claim();
        if rules.contains_key(&claim.of) && !claim.the.as_str().starts_with(RULE_FACTS) {
            let cell = (claim.the.clone(), claim.of.clone());
            let taken = claim.cause.versions().to_vec();
            covered.entry(cell).or_default().push((*version, taken));
        }
    }
    let written = said.into_values().flatten().map(|fact| (fact.the, fact.of));
    let carried = came.difference(&left);
    let carried = carried.map(|(the, of, _)| (the.clone(), of.clone()));
    let cells: BTreeSet<Cell> = written
        .chain(carried)
        .chain(named.into_iter().flatten().map(|old| (name.clone(), old)))
        .chain(covered.keys().cloned())
        .collect();
    let mut strays = Strays {
        removed,
        names,
        ..Strays::default()
    };
    if cells.is_empty() {
        return Ok(strays);
    }

    let seen = seen(view, &before, mark, env);
    let held = try_join_all(cells.into_iter().map(async |cell| {
        let to = (cell.0.clone(), rules[&cell.1].clone());
        let now = try_join(held(view, &to, env), held(view, &cell, env));
        let was = try_join(held(&before, &to, env), held(&before, &cell, env));
        let ((now, left), (mut was, more)) = try_join(now, was).await?;
        was.extend(more);
        Ok::<_, CommitError>((cell, now, left, was))
    }));
    let (seen, held) = try_join(seen, held).await?;
    for (cell, now, left, was) in held {
        let to = &rules[&cell.1];
        // What stands for the rule already: when the latest of it was written,
        // where that was carried as what it was carried from.
        let mut latest = None;
        for (is, versions) in &now {
            let same = |_: &Cell, earlier: &Value| earlier == is;
            let from = carried_from(view, from_ref(&cell), same, versions, env).await?;
            let Some(from) = from else {
                // A person said this of the rule as it is now.
                latest = Some(None);
                break;
            };
            if gone(&seen, &was, &from, versions) || taken(covered.get(&cell), &from, versions) {
                strays.withdrawn.push(Fact {
                    the: cell.0.clone(),
                    of: to.clone(),
                    is: is.clone(),
                });
            } else {
                latest = latest.max(Some(standing(&from)));
            }
        }
        for (is, versions) in left {
            let stands = match &latest {
                None => true,
                Some(Some(latest)) => standing(&versions) > Some(*latest),
                Some(None) => false,
            };
            if stands || holds_many(view, &cell.0, env).await? {
                let (the, of) = cell.clone();
                strays.left.push((Fact { the, of, is }, to.clone()));
            }
        }
    }
    Ok(strays)
}

/// A value to tell it from others by.
pub(super) fn value(is: &Value) -> (u8, Vec<u8>) {
    (is.data_type().into(), is.to_bytes())
}

/// Which of the facts that hold an earlier name an earlier release wrote, where
/// the rules that name stood for are stored anew already.
///
/// A branch that had migrated got them with what `arrived`. One that had not
/// held them before that, and what came to it is of a device that had: there
/// an earlier name is one that a person wrote knowing the new one.
pub(super) fn wrote_before<'a>(
    mark: Option<&Revision>,
    arrived: &'a [Instruction],
) -> impl Fn(&Fact) -> bool + use<'a> {
    let moved = mark.is_some_and(has_moved);
    let came = arrived
        .iter()
        .filter(|row| !matches!(row, Instruction::Retract(_)));
    let key = |fact: &Fact| (fact.the.clone(), fact.of.clone(), value(&fact.is));
    let came: BTreeSet<_> = came.map(|row| key(row.fact())).collect();
    move |fact| came.contains(&key(fact)) == moved
}

/// Whether the rules here ran last on this release: the branch was migrated.
pub(in crate::repository::branch) fn has_moved(mark: &Revision) -> bool {
    matches!(mark.format.level(), Ok(level) if level > 0)
}

/// A rule that a migration stored anew.
struct Moved {
    /// The entity it had.
    from: Entity,
    /// The one it has, which may be the same.
    to: Entity,
    /// What its concept was called, and is.
    concepts: Vec<(Entity, Entity)>,
}

/// The rule that moves where `fact` is the body an earlier release stored it
/// as.
fn moves(fact: &Fact) -> Option<Moved> {
    let Value::Bytes(body) = &fact.is else {
        return None;
    };
    if fact.the != source_attr() {
        return None;
    }
    Some(Moved {
        from: fact.of.clone(),
        to: moved_to(body)?,
        concepts: concepts_of(body),
    })
}

/// What a rule is judged by: what is held, and what was at `mark`.
#[derive(Clone, Copy)]
struct Known<'a> {
    view: &'a Snapshot,
    before: &'a Snapshot,
    mark: &'a Revision,
}

/// Whether `rule`, which a migration made of the bodies at `earlier`, or an
/// application installed for them by `replaces`, was
/// removed where that one did not know of it: a side had seen those bodies, and
/// held neither them nor the rule. `new` is whether the rule came, and `taken`
/// what came took of those bodies.
async fn returned<Env: RegistryEnv>(
    Known { view, before, mark }: Known<'_>,
    (rule, earlier, replaces): (&Entity, &BTreeSet<Entity>, &Replaced),
    (new, taken): (bool, Option<&Bodies>),
    env: &Env,
) -> Result<bool, CommitError> {
    let of = |rule: &Entity| (source_attr(), rule.clone());
    let now = held(view, &of(rule), env).await?;
    // One that came and was here is held for whoever took the bodies out.
    let holds = |by: &Version| now.iter().any(|(_, versions)| versions.contains(by));
    let taken_elsewhere = taken.is_some_and(|taken| {
        let mut takes = taken.values().flatten();
        takes.any(|(by, _)| !holds(by))
    });
    if now.is_empty() || !(new || taken_elsewhere) {
        return Ok(false);
    }
    let cells: BTreeSet<&Entity> = earlier.iter().chain([rule]).collect();
    let cells: Vec<Cell> = cells.into_iter().map(of).collect();
    let was = cells.iter().map(|cell| held(before, cell, env));
    let (seen, was) = try_join(seen(view, before, mark, env), try_join_all(was)).await?;
    let was: BTreeMap<&Cell, Held> = cells.iter().zip(was).collect();
    for (_, versions) in &now {
        let made = |(_, of): &Cell, body: &Value| {
            if replaces.contains(&(of.clone(), rule.clone())) {
                return true;
            }
            let (the, of, is) = (source_attr(), of.clone(), body.clone());
            moves(&Fact { the, of, is }).is_some_and(|moved| moved.to == *rule)
        };
        // One that a person installed is no carried one.
        let from = carried_of(view, &cells, made, versions, env).await?;
        let Some(from) = from else {
            return Ok(false);
        };
        let itself = &was[&of(rule)];
        // Each body it was made from was removed, not one of them.
        let gone = from.iter().all(|(cell, from)| {
            let was: Held = was[cell].iter().chain(itself).cloned().collect();
            gone(&seen, &was, from, versions)
        });
        let took = from.iter().all(|(cell, from)| {
            let taken = taken.and_then(|taken| taken.get(&cell.1));
            self::taken(taken, from, versions)
        });
        if !(gone || took) {
            return Ok(false);
        }
        // Who put another rule in its place did not remove it.
        let others = others((rule, earlier, replaces), versions, view, env).await?;
        let gone = gone && !stood(view, before, (&others, earlier), &from, env).await?;
        let took = took && {
            let stored = others.iter().map(async |of| {
                let held = held(view, &(source_attr(), of.clone()), env).await?;
                Ok::<_, CommitError>(held.into_iter().flat_map(|(_, versions)| versions))
            });
            let stored = try_join_all(stored).await?;
            let stored: BTreeSet<Version> = stored.into_iter().flatten().collect();
            from.iter().all(|(cell, from)| {
                let taken = taken.and_then(|taken| taken.get(&cell.1));
                let taken = taken.into_iter().flatten();
                let taken = taken.filter(|(by, _)| !stored.contains(by)).cloned();
                self::taken(Some(&taken.collect()), from, versions)
            })
        };
        if !(gone || took) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The rules beside `rule` that may stand for those stored at `earlier`: what
/// the application says, and what the migration makes of the bodies that the
/// commits `versions` withdrew.
async fn others<Env: RegistryEnv>(
    (rule, earlier, replaces): (&Entity, &BTreeSet<Entity>, &Replaced),
    versions: &[Version],
    view: &Snapshot,
    env: &Env,
) -> Result<BTreeSet<Entity>, CommitError> {
    let said = replaces.iter().filter(|(from, _)| earlier.contains(from));
    let mut others: BTreeSet<Entity> = said.map(|(_, by)| by.clone()).collect();
    let withdrew = versions.iter().map(|by| withdrew(view, by, earlier, env));
    let bodies = try_join_all(withdrew).await?.into_iter().flatten();
    others.extend(bodies.filter_map(|claim| Some(withdrawn(&claim)?.to)));
    others.remove(rule);
    Ok(others)
}

/// Whether `before` holds one of `others` that was stored by a commit which
/// withdrew a claim of `from`, a body at one of `earlier`.
async fn stood<Env: RegistryEnv>(
    view: &Snapshot,
    before: &Snapshot,
    (others, earlier): (&BTreeSet<Entity>, &BTreeSet<Entity>),
    from: &BTreeMap<Cell, Vec<Version>>,
    env: &Env,
) -> Result<bool, CommitError> {
    let each = others.iter().map(async |of| {
        let held = held(before, &(source_attr(), of.clone()), env).await?;
        let by: Vec<Version> = held.into_iter().flat_map(|(_, by)| by).collect();
        let withdrew = by.iter().map(|by| withdrew(view, by, earlier, env));
        let claims = try_join_all(withdrew).await?;
        let mut claims = claims.iter().flatten();
        Ok::<_, CommitError>(claims.any(|claim| {
            let from = from.get(&(claim.the.clone(), claim.of.clone()));
            let mut took = claim.cause.versions().iter();
            took.any(|version| from.is_some_and(|from| from.contains(version)))
        }))
    });
    Ok(try_join_all(each).await?.contains(&true))
}

/// The bodies at `earlier` that the commit `by` withdrew.
async fn withdrew<Env: RegistryEnv>(
    view: &Snapshot,
    by: &Version,
    earlier: &BTreeSet<Entity>,
    env: &Env,
) -> Result<Vec<Claim>, CommitError> {
    let history = view.history(env);
    let (history, the) = (&history, source_attr());
    let each = earlier.iter().map(async |of| {
        // Of what a peer's record says and this device cannot read, nothing is
        // known to be withdrawn.
        match history.claims_at(by, of, &the).await {
            Err(error) if unreadable_content(&error) => Ok(Vec::new()),
            read => Ok::<_, CommitError>(read?),
        }
    });
    Ok(try_join_all(each).await?.into_iter().flatten().collect())
}

/// The rules that other writers than `own` moved to one of `came`, by the
/// history of what came: a commit that stored such a rule withdrew the body it
/// was made from.
fn moved_with(came: &BTreeSet<Entity>, records: &[Came], own: Origin) -> Vec<Moved> {
    let stored = records.iter().filter_map(
        |Came {
             version, record, ..
         }| {
            let stores = !matches!(record, Record::Retract(_));
            let claim = record.claim();
            let ours = claim.the == source_attr() && came.contains(&claim.of);
            (stores && ours && version.origin != own).then_some(*version)
        },
    );
    let by: BTreeSet<Version> = stored.collect();
    let moved = records.iter().filter_map(
        |Came {
             version, record, ..
         }| {
            let Record::Retract(claim) = record else {
                return None;
            };
            by.contains(version).then(|| withdrawn(claim)).flatten()
        },
    );
    moved.collect()
}

/// The rule that moves where `claim`, which a commit withdrew, is such a body.
fn withdrawn(claim: &Claim) -> Option<Moved> {
    let Claim { the, of, is, .. } = claim.clone();
    moves(&Fact { the, of, is })
}

/// The rules that the commits which stored those of `view` moved: such a commit
/// withdrew the body a rule was made from.
async fn moved_here<Env: RegistryEnv>(
    view: &Snapshot,
    env: &Env,
) -> Result<Vec<Moved>, CommitError> {
    let bodies = Selector::new().the(source_attr());
    let bodies = view.claims().select(bodies).perform(env).await?;
    let bodies: Vec<FactView> = bodies.try_collect().await?;
    let by = bodies.iter().flat_map(|body| body.versions().copied());
    let by: BTreeSet<Version> = by.collect();
    let history = view.history(env);
    let moved = by.iter().map(async |version| {
        let mut moved = Vec::new();
        let mut records = Box::pin(history.select(version));
        while let Some(read) = records.next().await {
            match read {
                Ok((_, Record::Retract(claim))) => moved.extend(withdrawn(&claim)),
                Ok(_) => {}
                // A peer's, which says nothing here.
                Err(error) if unreadable_content(&error) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok::<_, CommitError>(moved)
    });
    Ok(try_join_all(moved).await?.into_iter().flatten().collect())
}
