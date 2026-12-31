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
pub(super) const ALONE: usize = 64;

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
    fn is_empty(&self) -> bool {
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

/// What rules read and conclude, by the names the rule index has for it: of
/// each rule the first, and the second.
pub(super) struct Reads(BTreeMap<Entity, Vec<Entity>>, BTreeMap<Entity, Vec<Entity>>);

impl Reads {
    /// Read that of the rules of `view`.
    pub(super) async fn of<Env: MigrateEnv>(
        view: &Snapshot,
        env: &Env,
    ) -> Result<Self, CommitError> {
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
        Ok(Self(reads, derives))
    }
}

/// What a person stored in relations that rules conclude too.
#[derive(Default)]
pub(super) struct Beside {
    /// The relations that were asked for, by the rule index's names.
    concluded: BTreeSet<Entity>,
    stored: BTreeMap<Relation, Vec<Fact>>,
}

impl Beside {
    /// Add what `view` stores beside what rules conclude from the relations
    /// `carried`.
    async fn add<Env: MigrateEnv>(
        &mut self,
        view: &Snapshot,
        reads: &Reads,
        carried: BTreeSet<Relation>,
        env: &Env,
    ) -> Result<(), CommitError> {
        let mut concluded = concluded_from(reads, carried);
        concluded.retain(|on| !self.concluded.contains(on));
        let stored = concluded.iter().map(async |concluded| {
            let stored = stored(view, concluded, env).await?;
            let each = stored.into_iter().map(async |(the, facts)| {
                // What holds many values shows each, whichever is newer.
                let many = holds_many(view, &the, env).await?;
                Ok::<_, CommitError>((!many).then_some((the, facts)))
            });
            try_join_all(each).await
        });
        let stored = try_join_all(stored).await?;
        self.stored.extend(stored.into_iter().flatten().flatten());
        self.concluded.extend(concluded);
        Ok(())
    }

    /// Find it ahead for what `named` has the names of, and read what a read of
    /// it as it stands does. What [`overruled`] reads is then at hand, and was
    /// waited for beside the rest.
    pub(super) async fn ahead<Env: MigrateEnv>(
        view: &Snapshot,
        reads: &Reads,
        named: BTreeSet<Relation>,
        many: bool,
        env: &Env,
    ) -> Result<Self, CommitError> {
        let mut beside = Self::default();
        if named.is_empty() {
            return Ok(beside);
        }
        let operator = Identify.perform(env).await?;
        let source = Source::from(view.clone());
        let metadata = shared_metadata(from_ref(&source.as_view()), &operator);
        let read = QueryEnv::over(Composite::of(source), metadata, env).keeping_judged();
        let every = async {
            if many {
                let concluded = concluded_from(reads, named.clone());
                let relations = concluded.iter().filter_map(derived_relation);
                let relations: Vec<Relation> =
                    relations.filter_map(|the| the.parse().ok()).collect();
                let each = relations.iter().map(|the| shown(&read, the, None));
                try_join_all(each).await?;
            }
            Ok::<_, CommitError>(())
        };
        try_join(beside.add(view, reads, named.clone(), env), every).await?;
        if !many {
            let each = beside.stored.iter().map(async |(the, facts)| {
                let of = facts.iter().map(|fact| fact.of.clone()).collect();
                shown(&read, the, Some(&of)).await
            });
            try_join_all(each).await?;
        }
        Ok(beside)
    }
}

/// The values stored in `view` that are read there with what was carried at its
/// `ages`, and are not with `writes` made, which carry it. `beside` is what was
/// found ahead.
pub(super) async fn overruled<Env: MigrateEnv>(
    view: &Snapshot,
    writes: &Changes,
    ages: Ages,
    (reads, mut beside): (&Reads, Beside),
    env: &Env,
) -> Result<Vec<Fact>, CommitError> {
    let carried = ages.0.keys().map(|(the, _)| the.clone()).collect();
    beside.add(view, reads, carried, env).await?;
    let stored = beside.stored;
    if ages.is_empty() || stored.is_empty() {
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
        let (then, now) =
            try_join(shown(&then, &the, Some(&of)), shown(&now, &the, Some(&of))).await?;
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
fn concluded_from(Reads(reads, derives): &Reads, carried: BTreeSet<Relation>) -> BTreeSet<Entity> {
    let carried = carried.into_iter().map(Reach::Relation);
    let mut read: BTreeSet<Entity> = carried.flat_map(|the| the.probes()).collect();
    let mut concluded = BTreeSet::new();
    loop {
        let before = concluded.len();
        for (rule, heads) in derives {
            let mut reads = reads.get(rule).into_iter().flatten();
            if reads.any(|on| read.contains(on)) {
                concluded.extend(heads.iter().cloned());
            }
        }
        if concluded.len() == before {
            return concluded;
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

/// What a read of `the` as one value gives of each of `of`, or of all, through
/// `view`.
/// Nothing where a rule raises an error: then nobody reads a value there.
async fn shown(
    view: &QueryEnv<'_>,
    the: &Relation,
    of: Option<&BTreeSet<Entity>>,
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
    let rows = if let Some(of) = of.filter(|of| of.len() <= ALONE) {
        let each = of.iter().map(async |of| {
            let rows = read(Term::<Any>::constant(of.clone())).await?;
            Ok::<_, CommitError>((Some(of.clone()), rows))
        });
        try_join_all(each).await?
    } else {
        vec![(None, read(Term::<Any>::var("this")).await?)]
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
