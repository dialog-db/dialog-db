//! Values a person stored that a rule's would stand over for a move alone.
//!
//! What a rule concludes is as new as the newest claim it read. A reference
//! that a migration writes anew is newer than all a person stored, so what a
//! rule concludes from it would be read in the place of a later value of
//! theirs, though nothing it says has changed.
//!
//! So the relations rules conclude from such a reference are read twice: with
//! each at the age of the claim it was carried from, and at its own. Where the
//! first read gives the stored value and the second does not, the value is
//! written again. It is in the commit that carries the references, so it stands
//! as they do, and of two that stand equal a read gives the stored one (#2424).
//!
//! A rule that reads a relation it finds by a variable is not known to read
//! the reference: no index says so.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;
use std::sync::Arc;

use dialog_corpus::history::Edition;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, FactView, Relation, Selector, Value};
use dialog_effects::authority::Identify;
use dialog_query::attribute::{AttributeDescriptor, The};
use dialog_query::query::Output as _;
use dialog_query::rule::statement::Reach;
use dialog_query::types::Any;
use dialog_query::{
    Application as _, Binding, ConceptDescriptor, ConceptFieldDescriptor, ConceptQuery,
    EvaluationError, Match, Parameters, Term,
};
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};

use super::{MigrateEnv, holds_many};
use crate::repository::branch::session::{Composite, QueryEnv, shared_metadata};
use crate::repository::snapshot::Snapshot;
use crate::repository::source::Source;
use crate::rules::{derived_relation, derives_attr, reads_attr};
use crate::{CommitError, Staged};

/// How many things are asked about one by one. More are read all together, with
/// every other a rule concludes the relation of.
const ALONE: usize = 64;

/// How new a claim is.
pub(super) type Age = (Edition, [u8; 32]);

/// The age each claim is read at, where that is not its own.
#[derive(Default)]
pub(crate) struct Ages(BTreeMap<(Relation, Entity), Vec<(Value, Age)>>);

impl Ages {
    /// Say that `fact` is read as one written at `age`, whatever was said of it
    /// before.
    pub(super) fn date(&mut self, fact: &Fact, age: Age) {
        let cell = (fact.the.clone(), fact.of.clone());
        let held = self.0.entry(cell).or_default();
        held.retain(|(is, _)| *is != fact.is);
        held.push((fact.is.clone(), age));
    }

    /// Whether every claim is read at its own.
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `row`, at the age it is read at.
    pub(crate) fn aged(&self, row: FactView) -> FactView {
        let Ok(fact) = row.to_owned() else {
            return row;
        };
        let held = self.0.get(&(fact.the.clone(), fact.of.clone()));
        let age = held.and_then(|held| held.iter().find(|(is, _)| *is == fact.is));
        match age {
            Some((_, age)) => row.standing_at(fact, *age),
            None => row,
        }
    }
}

/// The values stored in `view` that are read there with what was carried at its
/// `ages`, and are not with `writes` made, which carry it.
pub(super) async fn overruled<Env: MigrateEnv>(
    view: &Snapshot,
    writes: &Changes,
    ages: Ages,
    env: &Env,
) -> Result<Vec<Fact>, CommitError> {
    if ages.is_empty() {
        return Ok(Vec::new());
    }
    let carried = ages.0.keys().map(|(the, _)| the.clone()).collect();
    let concluded = concluded_from(view, carried, env).await?;
    let stored = concluded.into_iter().map(async |concluded| {
        let stored = stored(view, &concluded, env).await?;
        // What holds many values shows each, whichever is newer.
        let mut one = Vec::with_capacity(stored.len());
        for (the, cells) in stored {
            if !holds_many(view, &the, env).await? {
                one.push((the, cells));
            }
        }
        Ok::<_, CommitError>(one)
    });
    let stored = try_join_all(stored).await?.into_iter().flatten();
    let stored: BTreeMap<Relation, Vec<Fact>> = stored.collect();
    if stored.is_empty() {
        return Ok(Vec::new());
    }

    let operator = Identify.perform(env).await?;
    let source = Source::from(view.clone());
    let metadata = shared_metadata(from_ref(&source.as_view()), &operator);
    let read = || {
        let written = Staged::from(writes.clone());
        QueryEnv::over(Composite::of(source.clone()), metadata.clone(), env)
            .with_layers(vec![written])
            .keeping_judged()
    };
    let (then, now) = (read().dating(Arc::new(ages)), read());
    let again = stored.into_iter().map(async |(the, facts)| {
        let of = facts.iter().map(|fact| fact.of.clone()).collect();
        let (then, now) = try_join(shown(&then, &the, &of), shown(&now, &the, &of)).await?;
        let again = facts.into_iter().filter(|fact| {
            let gives = |read: &BTreeMap<Entity, Value>| {
                let read = read.get(&fact.of);
                read.is_some_and(|is| is.same_number(&fact.is))
            };
            gives(&then) && !gives(&now)
        });
        Ok::<_, CommitError>(again.collect::<Vec<Fact>>())
    });
    let again = try_join_all(again).await?;
    Ok(again.into_iter().flatten().collect())
}

/// What rules conclude from the relations `carried`, or from what other rules
/// conclude from them, by the names the rule index has for it.
async fn concluded_from<Env: MigrateEnv>(
    view: &Snapshot,
    carried: BTreeSet<Relation>,
    env: &Env,
) -> Result<BTreeSet<Entity>, CommitError> {
    let index = async |the: Relation| {
        let rows = view.claims().select(Selector::new().the(the)).to_owned();
        let rows: Vec<Fact> = rows.perform(env).await?.try_collect().await?;
        let mut index: BTreeMap<Entity, Vec<Entity>> = BTreeMap::new();
        for Fact { of, is, .. } in rows {
            if let Value::Entity(on) = is {
                index.entry(of).or_default().push(on);
            }
        }
        Ok::<_, CommitError>(index)
    };
    let (reads, derives) = try_join(index(reads_attr()), index(derives_attr())).await?;
    let carried = carried.into_iter().map(Reach::Relation);
    let mut read: BTreeSet<Entity> = carried.flat_map(|the| the.probes()).collect();
    let mut concluded = BTreeSet::new();
    loop {
        let before = concluded.len();
        for (rule, heads) in &derives {
            let mut reads = reads.get(rule).into_iter().flatten();
            if reads.any(|on| read.contains(on)) {
                concluded.extend(heads.iter().cloned());
            }
        }
        if concluded.len() == before {
            return Ok(concluded);
        }
        for on in &concluded {
            let the = derived_relation(on).and_then(|the| the.parse::<Relation>().ok());
            read.extend(
                the.into_iter()
                    .flat_map(|the| Reach::Relation(the).probes()),
            );
            read.insert(on.clone());
        }
    }
}

/// What `view` stores under what the rule index calls `on`, by relation: one,
/// or every entry of a keyed collection.
async fn stored<Env: MigrateEnv>(
    view: &Snapshot,
    on: &Entity,
    env: &Env,
) -> Result<BTreeMap<Relation, Vec<Fact>>, CommitError> {
    let Some(name) = derived_relation(on) else {
        return Ok(BTreeMap::new());
    };
    let selector = match (name.split_once("/_"), name.parse::<Relation>()) {
        (Some((domain, _)), _) => Selector::new().the_starting_with(format!("{domain}/")),
        (None, Ok(the)) => Selector::new().the(the),
        (None, Err(_)) => return Ok(BTreeMap::new()),
    };
    let rows = view.claims().select(selector).to_owned().perform(env);
    let rows: Vec<Fact> = rows.await?.try_collect().await?;
    let mut stored: BTreeMap<Relation, Vec<Fact>> = BTreeMap::new();
    for fact in rows {
        if Reach::Relation(fact.the.clone()).probes().contains(on) {
            stored.entry(fact.the.clone()).or_default().push(fact);
        }
    }
    Ok(stored)
}

/// What a read of `the` as one value gives of each of `of`, through `view`.
/// Nothing where a rule raises an error: then nobody reads a value there.
async fn shown(
    view: &QueryEnv<'_>,
    the: &Relation,
    of: &BTreeSet<Entity>,
) -> Result<BTreeMap<Entity, Value>, CommitError> {
    let the = The::Relation(the.clone().into());
    let attribute = AttributeDescriptor::over(the, "", Cardinality::One, None);
    let field = ConceptFieldDescriptor::required(attribute);
    let predicate = ConceptDescriptor::of_attribute(&field);
    let read = async |this: Term<Any>| {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), this);
        let value = ConceptDescriptor::VALUE;
        terms.insert(value.to_string(), Term::<Any>::var(value));
        let predicate = predicate.clone();
        let read = ConceptQuery { predicate, terms };
        let rows = view.setting_aside(|| {
            let rows = read.clone().evaluate(Match::new().seed(), view);
            Box::pin(rows.try_vec())
        });
        match rows.await {
            Ok(rows) => Ok(rows),
            Err(error @ EvaluationError::Store(_)) => {
                Err(CommitError::Succession(error.to_string()))
            }
            Err(_) => Ok(Vec::new()),
        }
    };
    let rows = if of.len() > ALONE {
        vec![(None, read(Term::<Any>::var("this")).await?)]
    } else {
        let each = of.iter().map(async |of| {
            let rows = read(Term::<Any>::constant(of.clone())).await?;
            Ok::<_, CommitError>((Some(of.clone()), rows))
        });
        try_join_all(each).await?
    };
    let mut shown = BTreeMap::new();
    for (this, rows) in rows {
        for row in rows {
            let this = this.clone().or_else(|| match row.get("this") {
                Some(Binding::Present(Value::Entity(this))) => Some(this.clone()),
                _ => None,
            });
            if let (Some(this), Some(Binding::Present(is))) =
                (this, row.get(ConceptDescriptor::VALUE))
            {
                shown.insert(this, is.clone());
            }
        }
    }
    Ok(shown)
}
