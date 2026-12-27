//! The earlier form of a rule that arrives.
//!
//! An upgrade moves a rule to another entity, and the body it had is the one
//! thing that says so ([`moved_to`](crate::repository::branch::upgrade)).
//! Reading every body to find it would load every rule for one that came. The
//! index rows beside the bodies narrow it down to the few that may be it.
//!
//! Every release since 0.2.0 filed a deductive rule under the relations it reads
//! and those it derives. The second are asked first, since what a rule reads many
//! others may. One stored before then has no row for what it derives, and is not
//! found here.
//!
//! An inductive one does not say what it was filed under for what it writes.
//! But this release files one under the relations it writes, and every earlier
//! one filed it under its concept, so one look tells whether any of an earlier
//! form is held at all. Where one is, every body is read, in one scan, and what
//! that tells is [kept](crate::rules::RuleCache::moves).
//!
//! What the replica does not hold of this is asked for beside the reads a
//! commit makes anyway.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::selector_range;
use dialog_corpus::{
    Change, Changes, Datum, DialogCorpusError, ENTITY_KEY_TAG, Entity, Fact, Key, Relation,
    Selector, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::rule::statement::{
    derives_entities, induces_attr, lasting_on_entities, lasting_reads_entities,
};
use futures_util::StreamExt as _;
use futures_util::future::{Either, join, join_all, select, try_join, try_join_all};

use super::lag::moves_within;
use super::{RuleEnv, Watch};
use crate::repository::archive::erased;
use crate::repository::branch::upgrade::{Decoded, moved_to, read_body};
use crate::repository::source::View;
use crate::rules::{TriggerFootprint, derives_attr, on_attr, reads_attr, source_attr};
use crate::stack::durable::{Local, claims as indexed, on_entity, within};
use crate::{CommitError, Index, TreeEnv, TreeReference};

/// How many rules are few enough to read their bodies.
const FEW: usize = 8;

/// What an earlier form of a rule is filed under.
struct Form {
    index: Watch,
    /// The relations it reads.
    reads: BTreeSet<Entity>,
    /// Those a deductive one derives.
    derives: BTreeSet<Entity>,
}

impl Form {
    fn of(body: &[u8]) -> Option<Self> {
        Some(match read_body(body)? {
            Decoded::Deductive(rule) => Form {
                index: Watch::Reads,
                reads: lasting_reads_entities(&rule),
                derives: derives_entities(&rule),
            },
            Decoded::Inductive(rule) => Form {
                index: Watch::On,
                reads: lasting_on_entities(&rule),
                derives: BTreeSet::new(),
            },
        })
    }
}

/// The rows of the indexes of rules in a tree.
struct Rows<'a> {
    archive: &'a ArchiveScope,
    tree: &'a TreeReference,
    store: &'a dyn TreeEnv,
}

impl Rows<'_> {
    fn index(&self) -> Index {
        let subject = Subject::from(self.archive.subject().clone());
        Index::at(subject, NodeHash::from(*self.tree.hash()))
    }

    /// The rules filed under each of `keys` in the index `the`.
    async fn under(
        &self,
        the: &Relation,
        keys: &BTreeSet<Entity>,
    ) -> Result<BTreeSet<Entity>, DialogCorpusError> {
        let manifest = &self.index().manifest(&self.store).await?;
        let filed = keys.iter().map(async |key| {
            let selector = Selector::new()
                .the(the.clone())
                .is(Value::Entity(key.clone()));
            let range = selector_range(&selector, manifest);
            let rows = within(self.archive, self.tree, range, self.store).await?;
            let rules = rows.into_iter().map(|(of, ..)| of);
            Ok::<_, DialogCorpusError>(rules.collect::<BTreeSet<_>>())
        });
        let filed = try_join_all(filed).await?.into_iter();
        Ok(filed.reduce(|one, other| &one & &other).unwrap_or_default())
    }

    /// The rules filed under each relation `form` reads.
    async fn beside(&self, form: &Form) -> Result<BTreeSet<Entity>, DialogCorpusError> {
        let the = match form.index {
            Watch::On => on_attr(),
            Watch::Reads => reads_attr(),
        };
        self.under(&the, &form.reads).await
    }

    /// Whether a rule but `rule` may be an earlier form filed as `form` is: not
    /// where what is held shows none, as where a pull merged it in, or a few
    /// that are in the form of this release.
    async fn others(&self, rule: &Entity, form: &Form) -> bool {
        let Ok(mut beside) = self.beside(form).await else {
            return true;
        };
        beside.remove(rule);
        if beside.len() > FEW {
            return true;
        }
        let current = beside.iter().map(|other| self.current(other));
        join_all(current).await.contains(&false)
    }

    /// Whether what is held shows that `rule` is in the form of this release.
    async fn current(&self, rule: &Entity) -> bool {
        let source = source_attr();
        let held = on_entity(self.archive, self.tree, &source, rule, self.store).await;
        let own = |is: &Value| match is {
            Value::Bytes(body) => moved_to(body).as_ref() == Some(rule),
            _ => false,
        };
        held.is_ok_and(|held| !held.is_empty() && held.iter().all(own))
    }

    /// Whether an inductive rule here is filed as an earlier release did,
    /// under the entity of a concept.
    async fn earlier(&self) -> Result<bool, DialogCorpusError> {
        let tree = self.index();
        let manifest = tree.manifest(&self.store).await?;
        let bound = |name: &str| {
            let concept: Entity = format!("concept:{name}").parse()?;
            let selector = Selector::new()
                .the(induces_attr())
                .is(Value::Entity(concept));
            Ok::<_, DialogCorpusError>(selector_range(&selector, &manifest))
        };
        // Its name is the base58 of a hash, of 44 letters at most.
        let (first, last) = (bound("1")?, bound(&"z".repeat(45))?);
        let rows = tree.stream_range(first.start().clone()..=last.end().clone(), &self.store);
        futures_util::pin_mut!(rows);
        Ok(rows.next().await.transpose()?.is_some())
    }

    /// Of `rules`, which `changes` installs, all but the deductive ones where
    /// no other here derives what they do, by the rows they are filed under.
    async fn deriving<'c>(
        &self,
        mut rules: BTreeSet<&'c Entity>,
        changes: &'c Changes,
    ) -> BTreeSet<&'c Entity> {
        if rules.is_empty() {
            return rules;
        }
        let the = derives_attr();
        let mut derives: BTreeMap<&Entity, BTreeSet<Entity>> = BTreeMap::new();
        for (rule, _, change) in changes.iter().filter(|(_, by, _)| **by == the) {
            if let Value::Entity(key) = change.value()
                && !matches!(change, Change::Retract(_))
                && rules.contains(rule)
            {
                derives.entry(rule).or_default().insert(key.clone());
            }
        }
        for (rule, keys) in derives {
            // Where it is not held here, it may be.
            if let Ok(mut others) = self.under(&the, &keys).await {
                others.remove(rule);
                if others.is_empty() {
                    rules.remove(rule);
                }
            }
        }
        rules
    }

    /// The deductive rules that may be `form`.
    async fn alike(&self, form: &Form) -> Result<BTreeSet<Entity>, DialogCorpusError> {
        let deriving = self.under(&derives_attr(), &form.derives).await?;
        match deriving.len() <= FEW {
            true => Ok(deriving),
            false => Ok(&deriving & &self.beside(form).await?),
        }
    }
}

/// The tree the rules of an earlier release stopped at here, or that this one
/// adopted as met.
pub(super) async fn stopped<Env: RuleEnv>(view: &View<'_>, env: &Env) -> Option<TreeReference> {
    let branch = view.branch()?;
    match branch.owed().inherited(env).await.ok()? {
        Some(inherited) => inherited.at,
        None => branch.induction_cell().content().map(|mark| mark.tree),
    }
}

/// Whether an effect of an earlier release is held that one that arrives may
/// have been: at the head, and where such a release stopped. Each tree is
/// asked once, both at once.
///
/// The second is the same tree after every pull. So where it holds none, as
/// in a replica no earlier release wrote, nothing is asked again.
async fn earlier<Env: RuleEnv>(view: &View<'_>, env: &Env) -> Result<bool, DialogCorpusError> {
    let (cache, archive) = (view.rule_cache(), &view.archive());
    let head = view.revision().map(|head| head.tree.clone());
    let trees = [stopped(view, env).await, head];
    let trees: Vec<TreeReference> = trees.into_iter().flatten().collect();
    if trees
        .iter()
        .any(|tree| cache.files_earlier(tree) == Some(false))
    {
        return Ok(false);
    }
    let store = erased(env);
    let asked = trees.iter().map(async |tree| {
        if let Some(files) = cache.files_earlier(tree) {
            return Ok(files);
        }
        let rows = Rows {
            archive,
            tree,
            store,
        };
        let files = rows.earlier().await?;
        cache.record_earlier(tree, files);
        Ok::<_, DialogCorpusError>(files)
    });
    Ok(try_join_all(asked).await?.into_iter().all(|files| files))
}

/// Ask what [`alike`] asks first, before it is known whether a rule arrives.
/// What fails here is left to that one to fail.
pub(super) async fn ask_earlier<Env: RuleEnv>(view: &View<'_>, env: &Env) {
    if view.branch().is_some() {
        let _ = earlier(view, env).await;
    }
}

/// Of the rules `changes` installs, those that read a relation another rule at
/// the head of `view` reads, by the rows they are filed under, and of the
/// deductive ones those that derive what another derives. No other has an
/// earlier form there, and most an application installs read what no rule here
/// does. `all` of them where the old body of one may leave in what a pull
/// brought, and where what the replica holds does not tell.
pub(super) async fn sharing<'c, Env: RuleEnv>(
    view: &View<'_>,
    changes: &'c Changes,
    all: bool,
    env: &Env,
) -> BTreeSet<&'c Entity> {
    let (on, reads) = (on_attr(), reads_attr());
    let filed = changes.iter().filter_map(|(rule, the, change)| {
        let effect = *the == on;
        match change.value() {
            Value::Entity(key)
                if (effect || *the == reads) && !matches!(change, Change::Retract(_)) =>
            {
                Some((rule, key, effect))
            }
            _ => None,
        }
    });
    let filed: Vec<(&Entity, &Entity, bool)> = filed.collect();
    let Some(head) = view.revision().filter(|_| !filed.is_empty()) else {
        return BTreeSet::new();
    };
    let every = || filed.iter().map(|(rule, ..)| *rule).collect();
    if all {
        return every();
    }
    let shared = |footprint: &TriggerFootprint| {
        let shared = filed.iter().filter(|(_, key, effect)| match effect {
            true => footprint.on.contains(*key),
            false => footprint.reads.contains(*key),
        });
        shared.map(|(rule, ..)| *rule).collect()
    };
    let cache = view.rule_cache();
    let (archive, local) = (view.archive(), Local(erased(env)));
    let rows = Rows {
        archive: &archive,
        tree: &head.tree,
        store: &local,
    };
    if let Some(shared) = cache.of_footprint(head, shared) {
        return rows.deriving(shared, changes).await;
    }
    let under = async |the: &Relation| {
        let rows = indexed(&archive, &head.tree, the, None, &local).await?;
        let keys = rows.into_iter().filter_map(|(_, is, _)| match is {
            Value::Entity(key) => Some(key),
            _ => None,
        });
        Ok::<_, DialogCorpusError>(keys.collect())
    };
    match try_join(under(&on), under(&reads)).await {
        Ok((on, reads)) => {
            let footprint = TriggerFootprint { on, reads };
            let shared = shared(&footprint);
            // The dispatch asks for it next.
            cache.record_footprint(head.clone(), footprint);
            rows.deriving(shared, changes).await
        }
        Err(_) => every(),
    }
}

/// How many rules [`foretell`] looks up.
const FORETOLD: usize = 64;

/// Make the reads [`alike`] makes for the rules the head of `view` received
/// since `then`, before the difference tells of them. What fails here is left
/// to that one to fail.
///
/// The rows that arrived last lie in the buffers of the root, which is held.
/// Of a deductive rule they say what an earlier form of it is filed under. Of
/// an effect they say what it reads: where another may read it too, the bodies
/// the replica held are read, while it is [asked](earlier) whether any is of
/// an effect of an earlier release. Where none is, that scan stops.
pub(super) async fn foretell<Env: RuleEnv>(view: &View<'_>, then: &TreeReference, env: &Env) {
    let Some(head) = view.revision() else {
        return;
    };
    let (store, archive) = (erased(env), &view.archive());
    let rows = |tree| Rows {
        archive,
        tree,
        store,
    };
    let (now, then) = (rows(&head.tree), rows(then));
    // The difference reads the root, where it is not held yet.
    let _ = now.index().manifest(&store).await;
    let arrived = now.index().root_buffered(&store).await.ok().flatten();
    let before = then.index().root_buffered(&store).await.ok().flatten();
    let (Some(arrived), Some(before)) = (arrived, before) else {
        return ask_earlier(view, env).await;
    };
    let before: BTreeSet<_> = before.into_iter().collect();
    let (on, reads, derives) = (on_attr(), reads_attr(), derives_attr());
    let mut deductions: BTreeMap<Entity, (BTreeSet<Entity>, BTreeSet<Entity>)> = BTreeMap::new();
    let mut effects: BTreeMap<Entity, BTreeSet<Entity>> = BTreeMap::new();
    for key in arrived.into_iter().filter(|key| !before.contains(key)) {
        let key = Key::from(key);
        if key.tag() != ENTITY_KEY_TAG {
            continue;
        }
        let Ok(fact) = Fact::from_key_datum(&key, &Datum::default()) else {
            continue;
        };
        let Value::Entity(filed) = fact.is else {
            continue;
        };
        if fact.the == derives {
            deductions.entry(fact.of).or_default().1.insert(filed);
        } else if fact.the == reads {
            deductions.entry(fact.of).or_default().0.insert(filed);
        } else if fact.the == on {
            effects.entry(fact.of).or_default().insert(filed);
        }
    }
    let now = &now;
    let local = Local(store);
    let here = &Rows {
        store: &local,
        ..rows(&head.tree)
    };
    let effects = async {
        let others = effects
            .into_iter()
            .take(FORETOLD)
            .map(async |(rule, reads)| {
                let form = Form {
                    index: Watch::On,
                    reads,
                    derives: BTreeSet::new(),
                };
                here.others(&rule, &form).await
            });
        let scan = async {
            if join_all(others).await.contains(&true)
                && let Some(at) = stopped(view, env).await
                && view.rule_cache().moves(&at).is_none()
                && let Ok(moves) = moves_within(archive, &at, store).await
            {
                view.rule_cache().record_moves(&at, moves);
            }
        };
        // Polled first, so a kept answer that there is none begins no scan.
        match select(pin!(earlier(view, env)), pin!(scan)).await {
            Either::Left((Ok(true), scan)) => scan.await,
            Either::Left(_) => {}
            Either::Right(((), asked)) => drop(asked.await),
        }
    };
    let deductions = deductions
        .into_values()
        .filter(|(_, derives)| !derives.is_empty());
    let deductions = deductions.take(FORETOLD).map(async |(reads, derives)| {
        let form = Form {
            index: Watch::Reads,
            reads,
            derives,
        };
        let _ = now.alike(&form).await;
    });
    join(effects, join_all(deductions)).await;
}

/// What may be the earlier form of rules that arrive.
#[derive(Default)]
pub(super) struct Alike {
    /// For each deductive one, those that may be it.
    pub(super) deductions: BTreeMap<Entity, BTreeSet<Entity>>,
    /// Whether one of them is an effect that an effect of an earlier release
    /// may be.
    pub(super) effects: bool,
}

/// What at the head of `view` may be one of `rules`, by their bodies, as an
/// earlier release stored it.
pub(super) async fn alike<Env: RuleEnv>(
    view: &View<'_>,
    rules: &BTreeMap<Entity, Vec<u8>>,
    env: &Env,
) -> Result<Alike, CommitError> {
    let Some(head) = view.revision() else {
        return Ok(Alike::default());
    };
    let forms = rules.iter().filter_map(|(rule, body)| {
        let form = Form::of(body)?;
        Some((rule, form))
    });
    let mut forms: Vec<(&Entity, Form)> = forms.collect();
    view.rule_cache().of_footprint(head, |filed| {
        forms.retain(|(_, form)| match form.index {
            Watch::On => form.reads.is_subset(&filed.on),
            Watch::Reads => form.reads.is_subset(&filed.reads),
        });
    });
    let archive = view.archive();
    let (store, archive, tree) = (erased(env), &archive, &head.tree);
    let local = Local(store);
    let here = Rows {
        archive,
        tree,
        store: &local,
    };
    let there = Rows { store, ..here };
    let mut asked = Vec::new();
    let mut effects = false;
    for (rule, form) in &forms {
        if here.others(rule, form).await {
            match form.index {
                Watch::On => effects = true,
                Watch::Reads => asked.push((*rule, form)),
            }
        }
    }
    let deductions = asked.into_iter().map(async |(rule, form)| {
        let mut found = match here.alike(form).await {
            Ok(found) => found,
            // Not held here: a read that failed is made again.
            Err(_) => there.alike(form).await?,
        };
        found.remove(rule);
        Ok::<_, DialogCorpusError>((rule.clone(), found))
    });
    let effects = async { Ok(effects && earlier(view, env).await?) };
    let (deductions, effects) = try_join(try_join_all(deductions), effects).await?;
    Ok(Alike {
        deductions: deductions.into_iter().collect(),
        effects,
    })
}
