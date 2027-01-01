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
//! A value written again is newer in turn than what another device had changed
//! since of what the rule reads, and had not sent. Its migration finds that the
//! first read gives the rule's value there, and the second does not. It writes
//! what makes the rule's the newer again: the claim as new as that answer.
//!
//! A rule that reads a relation it finds by a variable is not known to read
//! the reference: no index says so.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;
use std::sync::Arc;

use dialog_corpus::history::{Edition, Version};
use dialog_corpus::tree::is_reserved;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FactView, Relation, Selector, Standing, Value,
};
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
use futures_util::future::{join, try_join, try_join_all};

use super::carried::{Came, Dated, Unsent, held, value};
use super::{holds_many, write_again};
use crate::repository::branch::registry::RegistryEnv;
use crate::repository::branch::session::{Composite, QueryEnv, shared_metadata};
use crate::repository::snapshot::Snapshot;
use crate::repository::source::Source;
use crate::rules::{derived_relation, derives_attr, reads_attr};
use crate::stack::durable::standing;
use crate::{CommitError, Staged};

/// How new a claim is.
pub(super) type Age = (Edition, [u8; 32]);

/// The age each claim is read at, where that is not its own.
#[derive(Clone, Default)]
pub(crate) struct Ages(BTreeMap<(Relation, Entity), Vec<Aged>>);

/// The claim of a value that is as new as `at`, or whichever this migration
/// writes, is read as one written at `since`.
#[derive(Clone)]
struct Aged {
    is: Value,
    at: Option<Age>,
    since: Age,
}

impl Ages {
    /// Say that `fact`, as this migration writes it, is read as one written at
    /// `since`, whatever was said of it before.
    pub(super) fn date(&mut self, fact: &Fact, since: Age) {
        self.say(fact, None, since);
    }

    /// Say that a claim another device's migration wrote is read as what it
    /// stands for.
    pub(super) fn stands(
        &mut self,
        Dated {
            fact, at, since, ..
        }: &Dated,
    ) {
        self.say(fact, Some(*at), *since);
    }

    fn say(&mut self, fact: &Fact, at: Option<Age>, since: Age) {
        let cell = (fact.the.clone(), fact.of.clone());
        let held = self.0.entry(cell).or_default();
        held.retain(|held| held.is != fact.is || held.at != at);
        let is = fact.is.clone();
        held.push(Aged { is, at, since });
    }

    /// The age `fact` is read at, where `claims` are the ages of what it stands
    /// by: the newest of them, each at the age it is read at. A person may have
    /// written what a migration wrote too, and one migration may have written
    /// again what another had: that is as new as the claim the first stands for.
    pub(super) fn of(&self, fact: &Fact, claims: &[Age]) -> Option<Age> {
        let held = self.0.get(&(fact.the.clone(), fact.of.clone()));
        let held = held.into_iter().flatten();
        let held: Vec<&Aged> = held.filter(|held| held.is == fact.is).collect();
        if let Some(own) = held.iter().find(|held| held.at.is_none()) {
            return Some(own.since);
        }
        let each = claims.iter().map(|claim| {
            let mut age = *claim;
            // What a claim stands for is older than it, so this ends.
            while let Some(aged) = held.iter().find(|held| held.at == Some(age))
                && aged.since < age
            {
                age = aged.since;
            }
            age
        });
        each.max()
    }

    /// The relations that hold a fact which is read at another age than its own.
    fn relations(&self) -> BTreeSet<Relation> {
        self.0.keys().map(|(the, _)| the.clone()).collect()
    }

    /// `row`, at the age it is read at.
    pub(crate) fn aged(&self, row: FactView) -> FactView {
        let Ok(fact) = row.to_owned() else {
            return row;
        };
        let own = row.standing();
        let mut claims = ages_of(row.versions());
        if claims.is_empty() {
            claims.extend(own);
        }
        match self.of(&fact, &claims) {
            Some(since) if Some(since) != own => row.standing_at(fact, since),
            _ => row,
        }
    }
}

/// What rules read and conclude, by the names the rule index has for it: of
/// each rule the first, and the second.
#[derive(Clone)]
pub(super) struct Reads(BTreeMap<Entity, Vec<Entity>>, BTreeMap<Entity, Vec<Entity>>);

impl Reads {
    /// Read that of the rules of `view`.
    pub(super) async fn of<Env: RegistryEnv>(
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

    /// The rules of both.
    pub(super) fn and(mut self, Reads(reads, derives): Reads) -> Self {
        self.0.extend(reads);
        self.1.extend(derives);
        self
    }

    /// Whether a rule reads `the`.
    pub(super) fn read(&self, the: &Relation) -> bool {
        let probes = Reach::Relation(the.clone()).probes();
        let mut on = self.0.values().flatten();
        on.any(|on| probes.contains(on))
    }

    /// Whether a rule concludes `the`.
    pub(super) fn conclude(&self, the: &Relation) -> bool {
        let probes = Reach::Relation(the.clone()).probes();
        let mut heads = self.1.values().flatten();
        heads.any(|on| probes.contains(on))
    }
}

/// What came of another device's migration, and what this one had not sent.
#[derive(Clone, Copy)]
pub(super) struct Moves<'a> {
    /// What that one carried or wrote again.
    pub(super) came: &'a [Dated],
    /// What that one had not seen, where it is known.
    pub(super) unsent: Option<&'a [Unsent]>,
    /// The history of what came, by whoever wrote it.
    pub(super) records: &'a [Came],
}

/// Facts and the ages of the claims each stands by, by relation.
pub(super) type Stored = BTreeMap<Relation, Vec<(Fact, Vec<Age>)>>;

/// How new each of the claims `versions` is.
pub(super) fn ages_of<'a>(versions: impl IntoIterator<Item = &'a Version>) -> Vec<Age> {
    let versions = versions.into_iter();
    versions
        .filter_map(|version| standing(from_ref(version)))
        .collect()
}

/// What a person stored in relations that rules conclude too.
pub(super) struct Beside<'a> {
    moves: Moves<'a>,
    /// The relations of what is carried here, and of what had not been sent.
    moved: BTreeSet<Relation>,
    /// Read once something moved: a device that opens a space where nothing is
    /// left to carry does not wait for it.
    reads: Option<Reads>,
    /// The relations that were read whole, by the rule index's names.
    whole: BTreeSet<Entity>,
    stored: Stored,
}

impl<'a> Moves<'a> {
    /// Find what is stored ahead, for what `named` has the names of, and read
    /// what a read of it as it stands does. What [`overrule`] reads is then at
    /// hand, and was waited for beside the rest.
    ///
    /// Another device's migration settled all that it knew. So of what it
    /// carried, only what this device had not sent is asked about, and what
    /// rules conclude from that.
    pub(super) async fn ahead<Env: RegistryEnv>(
        self,
        view: &Snapshot,
        named: impl Future<Output = BTreeSet<Relation>>,
        env: &Env,
    ) -> Result<Beside<'a>, CommitError> {
        let mut moved = BTreeSet::new();
        match self.unsent {
            Some(unsent) => {
                let unsent = unsent.iter().map(|(_, the, _)| the);
                moved.extend(unsent.filter(|the| !is_reserved(the.as_str())).cloned());
            }
            None => moved.extend(self.came.iter().map(|came| came.fact.the.clone())),
        }
        // What was not sent is known already, so the index is not read after
        // the names are.
        let reads = async {
            let asks = !moved.is_empty() && !self.came.is_empty();
            match asks {
                true => Reads::of(view, env).await.map(Some),
                false => Ok(None),
            }
        };
        let (named, reads) = join(named, reads).await;
        moved.extend(named);
        let mut beside = Beside {
            moves: self,
            moved,
            reads: reads?,
            whole: BTreeSet::new(),
            stored: Stored::new(),
        };
        let mut ages = Ages::default();
        for came in self.came {
            ages.stands(came);
        }
        // What is carried here has its age once it was read.
        let mut aged = ages.relations();
        aged.extend(beside.moved.iter().cloned());
        let moved = beside.moved.clone();
        let asked = beside.asked(view, &moved, (&aged, &ages), env).await?;
        if asked.is_empty() {
            return Ok(beside);
        }
        let operator = Identify.perform(env).await?;
        let source = Source::from(view.clone());
        let metadata = shared_metadata(from_ref(&source.as_view()), &operator);
        let read = QueryEnv::over(Composite::of(source), metadata, env).keeping_judged();
        let each = asked.iter().map(async |(the, facts)| {
            let of = facts.iter().map(|(fact, _)| fact.of.clone()).collect();
            shown(&read, the, &of).await
        });
        try_join_all(each).await?;
        Ok(beside)
    }
}

impl<'a> Beside<'a> {
    /// What may be read otherwise where all that can be is `stored`: nothing
    /// else is looked for in what the rules, which are `reads`, conclude.
    pub(super) fn among(moves: Moves<'a>, reads: Reads, stored: Stored) -> Self {
        let unsent = moves.unsent.into_iter().flatten();
        let moved = unsent.map(|(_, the, _)| the.clone()).collect();
        let whole = reads.1.values().flatten().cloned().collect();
        Self {
            moves,
            moved,
            reads: Some(reads),
            whole,
            stored,
        }
    }

    /// What `view` stores in a relation that rules conclude, where that may be
    /// read otherwise since the relations `moved` did, and those `aged` hold a
    /// fact that is read at another age, by `ages`.
    async fn asked<Env: RegistryEnv>(
        &mut self,
        view: &Snapshot,
        moved: &BTreeSet<Relation>,
        (aged, ages): (&BTreeSet<Relation>, &Ages),
        env: &Env,
    ) -> Result<Stored, CommitError> {
        if moved.is_empty() || aged.is_empty() {
            return Ok(Stored::new());
        }
        let reads = match self.reads.take() {
            Some(reads) => reads,
            None => Reads::of(view, env).await?,
        };
        let by_moved = concluded_from(&reads, moved.clone());
        let by_aged = concluded_from(&reads, aged.clone());
        self.reads = Some(reads);
        let of = |the: &Relation, among: &BTreeSet<Entity>| {
            let probes = Reach::Relation(the.clone()).probes();
            probes.iter().any(|on| among.contains(on))
        };

        // Whatever a rule concludes from what moved, at another age than it had.
        let both: BTreeSet<Entity> = by_moved.intersection(&by_aged).cloned().collect();
        let whole = both.difference(&self.whole).map(async |concluded| {
            let stored = stored(view, concluded, env).await?;
            let each = stored.into_iter().map(async |(the, facts)| {
                // What holds many values shows each, whichever is newer.
                let many = holds_many(view, &the, env).await?;
                Ok::<_, CommitError>((!many).then_some((the, facts)))
            });
            try_join_all(each).await
        });
        // What moved itself, where a rule concludes it from what did not.
        let unsent = self.moves.unsent.into_iter().flatten();
        let cells = unsent.filter(|(_, the, _)| of(the, &by_aged) && !of(the, &both));
        let cells = cells.map(|(_, the, of)| (the.clone(), of.clone()));
        // What is read at another age itself, where what it is concluded from
        // moved, and is not.
        let dated = ages.0.keys();
        let dated = dated.filter(|(the, _)| of(the, &by_moved) && !of(the, &both));
        // What is to be written again for what else its cell holds, where a rule
        // concludes it from what is read at another age: the rule's may be newer.
        let again = ages.0.iter();
        let again = again.filter(|(_, held)| held.iter().any(|held| held.at.is_none()));
        let again = again.map(|(cell, _)| cell);
        let again = again.filter(|(the, _)| of(the, &by_aged) && !of(the, &both));
        let dated = dated.chain(again).cloned();
        let cells: BTreeSet<_> = cells.chain(dated).collect();
        let cells = cells.into_iter().map(async |cell| {
            let held = try_join(held(view, &cell, env), holds_many(view, &cell.0, env));
            let (held, many) = held.await?;
            let (the, of) = cell;
            let facts = held.into_iter().map(|(is, versions)| {
                let (the, of) = (the.clone(), of.clone());
                (Fact { the, of, is }, ages_of(&versions))
            });
            Ok::<_, CommitError>((!many).then(|| (the.clone(), facts.collect::<Vec<_>>())))
        });
        let (whole, cells) = try_join(try_join_all(whole), try_join_all(cells)).await?;
        self.stored.extend(whole.into_iter().flatten().flatten());
        self.whole.extend(both.iter().cloned());

        let stored = self.stored.iter().filter(|(the, _)| of(the, &both));
        let mut asked: Stored = stored
            .map(|(the, facts)| (the.clone(), facts.clone()))
            .collect();
        for (the, facts) in cells.into_iter().flatten() {
            asked.entry(the).or_default().extend(facts);
        }
        Ok(asked)
    }

    /// What is read as written at one of the ages `wanted`, by the relation a rule
    /// concluded from it, and still stands in `view`.
    async fn read_at<Env: RegistryEnv>(
        &self,
        view: &Snapshot,
        wanted: &[(Relation, Standing)],
        ages: &Ages,
        env: &Env,
    ) -> Result<Vec<(Fact, Vec<Age>)>, CommitError> {
        let Some(reads) = &self.reads else {
            return Ok(Vec::new());
        };
        let read = |on: &Relation, age: Age| {
            let mut wanted = wanted.iter().filter(|(_, at)| at.is_of(age)).peekable();
            if wanted.peek().is_none() {
                return false;
            }
            let concluded = concluded_from(reads, [on.clone()].into());
            wanted.any(|(the, _)| {
                let probes = Reach::Relation(the.clone()).probes();
                probes.iter().any(|on| concluded.contains(on))
            })
        };
        let unsent = self.moves.unsent.into_iter().flatten();
        let cells = unsent.filter_map(|(version, the, of)| {
            let age = standing(from_ref(version))?;
            read(the, age).then(|| (the.clone(), of.clone(), age))
        });
        let dated = ages.0.iter().flat_map(|((the, of), held)| {
            let held = held.iter().filter(|held| held.at.is_some());
            let held = held.filter(|held| read(the, held.since));
            held.map(|held| (the.clone(), of.clone(), held.since))
        });
        // What a third person wrote is neither: it came with the rest.
        let written = self.moves.records.iter().filter_map(|came| {
            let claim = came.record.claim();
            let age = standing(from_ref(&came.version))?;
            read(&claim.the, age).then(|| (claim.the.clone(), claim.of.clone(), age))
        });
        let cells = cells.chain(dated).chain(written);
        let cells: BTreeSet<(Relation, Entity, Age)> = cells.collect();
        let written = cells.into_iter().map(async |(the, of, age)| {
            let cell = (the, of);
            let held = held(view, &cell, env).await?;
            let (the, of) = cell;
            let facts = held.into_iter().map(|(is, versions)| {
                let (the, of) = (the.clone(), of.clone());
                (Fact { the, of, is }, ages_of(&versions))
            });
            let facts = facts.filter(|(fact, claims)| ages.of(fact, claims) == Some(age));
            Ok::<_, CommitError>(facts.collect::<Vec<_>>())
        });
        let written = try_join_all(written).await?;
        Ok(written.into_iter().flatten().collect())
    }
}

/// A fact to tell from others by.
type Told = (Relation, Entity, (u8, Vec<u8>));

/// `fact`, to tell it from others by.
pub(super) fn told(Fact { the, of, is }: &Fact) -> Told {
    (the.clone(), of.clone(), value(is))
}

/// What has to be written again beside `writes`, which carry facts, so that a
/// read gives with them what it gives with each fact at its age, by `ages`: the
/// stored value, or what a rule reads that is newer than that. `beside` is what
/// was found ahead, and `done` what `writes` hold.
///
/// `again` is what is to be written again for what else its cell holds. One
/// that would stand beside what a rule reads, carried here and newer, is left
/// out: of two in one commit a read gives the stored one.
///
/// What is written again is newer than it was, so what rules conclude from it
/// is asked about in turn, until nothing is left.
pub(super) async fn overrule<Env: RegistryEnv>(
    view: &Snapshot,
    writes: &Changes,
    mut again: Vec<Fact>,
    mut ages: Ages,
    mut beside: Beside<'_>,
    mut done: BTreeSet<Told>,
    env: &Env,
) -> Result<Vec<Fact>, CommitError> {
    done.extend(again.iter().map(told));
    let mut moved = beside.moved.clone();
    let own = ages.0.iter();
    let own = own.filter(|(_, held)| held.iter().any(|held| held.at.is_none()));
    moved.extend(own.map(|((the, _), _)| the.clone()));
    loop {
        let aged = ages.relations();
        let asked = beside.asked(view, &moved, (&aged, &ages), env).await?;
        if asked.is_empty() {
            return Ok(again);
        }
        let operator = Identify.perform(env).await?;
        let source = Source::from(view.clone());
        let metadata = shared_metadata(from_ref(&source.as_view()), &operator);
        let mut writes = writes.clone();
        for fact in &again {
            write_again(fact.clone(), &mut writes);
        }
        let read = || {
            let written = Staged::from(writes.clone());
            QueryEnv::over(Composite::of(source.clone()), metadata.clone(), env)
                .with_layers(vec![written])
                .keeping_judged()
        };
        let (then, now) = (read().dating(Arc::new(ages.clone())), read());
        let each = asked.into_iter().map(async |(the, facts)| {
            let of = facts.iter().map(|(fact, _)| fact.of.clone()).collect();
            let (then, now) = try_join(shown(&then, &the, &of), shown(&now, &the, &of)).await?;
            let changed = then.into_iter().filter_map(|(of, (is, at))| {
                let now = now.get(&of).map(|(now, _)| now);
                let same = now.is_some_and(|now| now.same_number(&is));
                (!same).then(|| (of, (is, at, now.cloned())))
            });
            let changed: BTreeMap<Entity, _> = changed.collect();
            Ok::<_, CommitError>((the, facts, changed))
        });
        let each = try_join_all(each).await?;
        let mut more = Vec::new();
        let mut wanted = Vec::new();
        let mut over = BTreeSet::new();
        for (the, facts, mut changed) in each {
            for (fact, claims) in facts {
                let is = changed.get(&fact.of);
                if is.is_some_and(|(is, ..)| is.same_number(&fact.is)) {
                    changed.remove(&fact.of);
                    more.push((fact, claims));
                }
            }
            for (of, (_, at, now)) in changed {
                wanted.extend(at.map(|at| (the.clone(), at)));
                over.extend(now.map(|is| (the.clone(), of, value(&is))));
            }
        }
        if !wanted.is_empty() {
            more.extend(beside.read_at(view, &wanted, &ages, env).await?);
        }
        more.retain(|(fact, _)| done.insert(told(fact)));
        if more.is_empty() {
            again.retain(|fact| !over.contains(&told(fact)));
            return Ok(again);
        }
        moved = more.iter().map(|(fact, _)| fact.the.clone()).collect();
        for (fact, claims) in more {
            if let Some(since) = ages.of(&fact, &claims) {
                ages.date(&fact, since);
            }
            again.push(fact);
        }
    }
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
async fn stored<Env: RegistryEnv>(
    view: &Snapshot,
    on: &Entity,
    env: &Env,
) -> Result<Stored, CommitError> {
    let Some(name) = derived_relation(on) else {
        return Ok(Stored::new());
    };
    let selector = match (name.split_once("/_"), name.parse::<Relation>()) {
        (Some((domain, _)), _) => Selector::new().the_starting_with(format!("{domain}/")),
        (None, Ok(the)) => Selector::new().the(the),
        (None, Err(_)) => return Ok(Stored::new()),
    };
    let rows = view.claims().select(selector).perform(env);
    let rows: Vec<FactView> = rows.await?.try_collect().await?;
    let mut stored = Stored::new();
    for row in rows {
        // One of a peer's that does not read is no value anybody reads.
        let Ok(fact) = row.to_owned() else {
            continue;
        };
        if Reach::Relation(fact.the.clone()).probes().contains(on) {
            stored
                .entry(fact.the.clone())
                .or_default()
                .push((fact, ages_of(row.versions())));
        }
    }
    Ok(stored)
}

/// What a read of `the` as one value gives of each of `of`, through `view`, and
/// how new it is.
/// Nothing where a rule raises an error: then nobody reads a value there.
///
/// Each is asked about by itself. What a rule reads of it then lies beside its
/// cells, which the migration reads as well, where a read of all that the rule
/// concludes goes through each relation in turn.
async fn shown(
    view: &QueryEnv<'_>,
    the: &Relation,
    of: &BTreeSet<Entity>,
) -> Result<BTreeMap<Entity, (Value, Option<Standing>)>, CommitError> {
    let the = The::Relation(the.clone().into());
    let attribute = AttributeDescriptor::over(the, "", Cardinality::One, None);
    let field = ConceptFieldDescriptor::required(attribute);
    let predicate = ConceptDescriptor::of_attribute(&field);
    let value = ConceptDescriptor::VALUE;
    let each = of.iter().map(async |of| {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
        terms.insert(value.to_string(), Term::<Any>::var(value));
        let predicate = predicate.clone();
        let read = ConceptQuery { predicate, terms };
        let rows = view.setting_aside(|| {
            let rows = read.clone().evaluate(Match::new().seed(), view);
            Box::pin(rows.try_vec())
        });
        let rows = match rows.await {
            Ok(rows) => rows,
            Err(error @ EvaluationError::Store(_)) => {
                return Err(CommitError::Succession(error.to_string()));
            }
            Err(_) => Vec::new(),
        };
        let is = rows.iter().find_map(|row| match row.get(value) {
            Some(Binding::Present(is)) => Some((of.clone(), (is.clone(), row.standing()))),
            _ => None,
        });
        Ok(is)
    });
    Ok(try_join_all(each).await?.into_iter().flatten().collect())
}
