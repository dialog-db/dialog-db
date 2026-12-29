//! Sharing one evaluation of a rule body among every head of the rule.
//!
//! A rule concluding several facts is resolved as one rule per write,
//! each over the same body. A concept selecting several of those
//! attributes would evaluate that body once per attribute: the first
//! time in full, every later time as a probe per entity. The [`Recall`]
//! step instead evaluates the *source* rule's body once per query and
//! binding of the head's entity, remembers its rows on the query's
//! [`Memo`], and projects each head's attribute out of the remembered
//! rows. Each write names its own entity, a variable of the body: the
//! rows of the free run are indexed by whichever variable a head asks
//! for, so heads about different entities share the one free run. The
//! memo is per query, so it never outlives the facts it was computed
//! from.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures_util::TryStreamExt;

use crate::Binding;
use crate::Entity;
use crate::attribute::The;
use crate::attribute::query::only::held::ByValue;
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptQuery;
use crate::concept::query::exit::{Exit, Exiting};
use crate::concept::query::fixpoint::Folded;
use crate::concept::query::nesting::Descent;
use crate::corpus::{Constrained, Selector, Value};
use crate::error::EvaluationError;
use crate::parameters::Parameters;
use crate::planner::Conjunction;
use crate::selection::{Match, Selection};
use crate::session::ProgramAnalysis;
use crate::term::Term;
use crate::try_stream;
use crate::types::Any;

/// The rows a rule body yielded, kept for the rest of the query: for
/// every rule, the rows under a free entity, and the rows per bound
/// entity, by the body variable the entity is. A bound lookup is
/// answered from the free rows when those were computed, by indexing
/// them once, so a head evaluated with its entity bound after another
/// head scanned the whole relation never probes the body again.
#[derive(Debug, Default)]
pub struct Memo {
    rules: Mutex<HashMap<Vec<u8>, Remembered>>,
    /// Per attribute, whether nothing is stored under it: the exact
    /// path asks this once per evaluation of a concept, and a query
    /// evaluates the same concept many times.
    stored: Mutex<HashMap<Vec<u8>, bool>>,
    /// The folded rows of each reducing rule, by the rule and the
    /// groups a read names by a constant. A fold reads every row of a
    /// group whatever its caller binds, so every read of one rule for
    /// the same groups folds the same rows: a premise evaluated row by
    /// row, as an optional read is, folds them once and not once a row.
    folded: Mutex<HashMap<Vec<u8>, Arc<Folded>>>,
    /// What this query read out of each cycle of rules, once for each way it
    /// was read.
    cycles: Mutex<Vec<Arc<Exit>>>,
    /// The relations this query read whole for a few of their rows.
    relations: Mutex<HashMap<Selector<Constrained>, Relation>>,
}

/// A relation that a query read whole for a few of its rows.
#[derive(Debug, Default)]
struct Relation {
    /// How many times it did.
    reads: usize,
    /// Its facts by their value, once a read after the first looked for one.
    by_value: Option<Arc<ByValue>>,
}

/// What one rule's body yielded so far in this query.
#[derive(Debug, Default)]
struct Remembered {
    /// Every row, when the body ran with its entities free.
    all: Option<Arc<Vec<Match>>>,
    /// Rows per bound entity, by the body variable it binds: computed by
    /// a bound run, or indexed from `all`.
    by: ByEntity,
}

/// The rows of one rule per value of each variable a head asks by.
/// Nearly every rule's heads are about one variable, so the first is
/// held in place and only a second one starts a list: remembering a
/// rule's rows costs no allocation of its own beside the rows' index.
/// Each variable is keyed by the name its term shares, so keying one
/// copies no name.
#[derive(Debug, Default)]
struct ByEntity {
    first: Option<(Arc<str>, Indexed)>,
    more: Vec<(Arc<str>, Indexed)>,
}

impl ByEntity {
    /// The rows indexed by the variable `name`, if any are.
    fn get(&self, name: &str) -> Option<&Indexed> {
        self.first
            .iter()
            .chain(&self.more)
            .find(|(known, _)| &**known == name)
            .map(|(_, indexed)| indexed)
    }

    /// The rows indexed by the variable `name`, an empty index when none
    /// are yet.
    fn entry(&mut self, name: &Arc<str>) -> &mut Indexed {
        let first = self
            .first
            .get_or_insert_with(|| (name.clone(), Indexed::default()));
        if first.0 == *name {
            return &mut first.1;
        }
        let at = match self.more.iter().position(|(known, _)| known == name) {
            Some(at) => at,
            None => {
                self.more.push((name.clone(), Indexed::default()));
                self.more.len() - 1
            }
        };
        &mut self.more[at].1
    }
}

/// The rows of one rule per value of one of its variables.
#[derive(Debug, Default)]
struct Indexed {
    /// Rows per value.
    rows: HashMap<Vec<u8>, Arc<Vec<Match>>>,
    /// Whether `rows` holds every value of `all`.
    complete: bool,
}

impl Memo {
    /// The remembered rows for `rule` with `entity`, a variable of its
    /// body, bound to `this`: empty `this` asks for the rows of the free
    /// run. Rows are remembered by a variable only, so a constant
    /// `entity` with `this` finds none.
    pub fn recall(&self, rule: &[u8], entity: &Term<Any>, this: &[u8]) -> Option<Arc<Vec<Match>>> {
        let mut rules = self.rules.lock().expect("memo lock");
        let remembered = rules.get_mut(rule)?;
        if this.is_empty() {
            return remembered.all.clone();
        }
        let Term::Variable {
            name: Some(name), ..
        } = entity
        else {
            return None;
        };
        if let Some(rows) = remembered
            .by
            .get(name)
            .and_then(|indexed| indexed.rows.get(this))
        {
            return Some(rows.clone());
        }
        let all = remembered.all.clone()?;
        let indexed = remembered.by.entry(name);
        if !indexed.complete {
            let mut groups: HashMap<Vec<u8>, Vec<Match>> = HashMap::new();
            for row in all.iter() {
                if let Some(Binding::Present(value)) = row.get(name) {
                    groups.entry(encode(value)).or_default().push(row.clone());
                }
            }
            for (key, rows) in groups {
                indexed.rows.entry(key).or_insert_with(|| Arc::new(rows));
            }
            indexed.complete = true;
        }
        // Indexed, and still absent: the free run had no row for this
        // entity, which is an answer.
        Some(
            indexed
                .rows
                .get(this)
                .cloned()
                .unwrap_or_else(|| Arc::new(Vec::new())),
        )
    }

    /// Remember `rows` as what `rule` yields with `entity` bound to
    /// `this` (every row of the free run when `this` is empty, or when
    /// `entity` is a constant).
    pub fn remember(
        &self,
        rule: Vec<u8>,
        entity: &Term<Any>,
        this: Vec<u8>,
        rows: Arc<Vec<Match>>,
    ) {
        let mut rules = self.rules.lock().expect("memo lock");
        let remembered = rules.entry(rule).or_default();
        if this.is_empty() {
            remembered.all = Some(rows);
        } else if let Term::Variable {
            name: Some(name), ..
        } = entity
        {
            remembered.by.entry(name).rows.insert(this, rows);
        }
    }

    /// The rows a reducing rule folded to earlier in this query, under
    /// `key`: the rule and the groups asked for.
    pub(crate) fn folded(&self, key: &[u8]) -> Option<Arc<Folded>> {
        self.folded.lock().expect("memo lock").get(key).cloned()
    }

    /// Remember `rows` as what the reducing rule and groups `key` names
    /// fold to.
    pub(crate) fn remember_folded(&self, key: Vec<u8>, rows: Arc<Folded>) {
        self.folded.lock().expect("memo lock").insert(key, rows);
    }

    /// What `reading` read of `concept`, on a cycle of rules, by `analysis`
    /// earlier in this query.
    pub(crate) fn exit(
        &self,
        concept: &ConceptDescriptor,
        analysis: &Arc<ProgramAnalysis>,
        reading: &Exiting,
    ) -> Option<Arc<Exit>> {
        let cycles = self.cycles.lock().expect("memo lock");
        cycles
            .iter()
            .find(|exit| exit.answers(concept, analysis, reading))
            .cloned()
    }

    /// Remember `exit` for the rest of the query, or until the same is read
    /// by another analysis.
    pub(crate) fn remember_exit(&self, exit: Arc<Exit>) {
        Exit::keep(&mut self.cycles.lock().expect("memo lock"), exit);
    }

    /// How many rows are held of each reading of a cycle.
    #[cfg(test)]
    pub(crate) fn exits(&self) -> Vec<usize> {
        let cycles = self.cycles.lock().expect("memo lock");
        cycles.iter().map(|exit| exit.len()).collect()
    }

    /// How many times this query read `relation` whole for a few of its rows.
    pub(crate) fn reads(&self, relation: &Selector<Constrained>) -> usize {
        let relations = self.relations.lock().expect("memo lock");
        relations.get(relation).map_or(0, |of| of.reads)
    }

    /// Remember that `relation` is read whole once more.
    pub(crate) fn read(&self, relation: Selector<Constrained>) {
        let mut relations = self.relations.lock().expect("memo lock");
        relations.entry(relation).or_default().reads += 1;
    }

    /// The facts of `relation` by their value, if they were kept.
    pub(crate) fn by_value(&self, relation: &Selector<Constrained>) -> Option<Arc<ByValue>> {
        let relations = self.relations.lock().expect("memo lock");
        relations.get(relation)?.by_value.clone()
    }

    /// Keep the facts of `relation` by their value.
    pub(crate) fn keep_by_value(
        &self,
        relation: &Selector<Constrained>,
        facts: ByValue,
    ) -> Arc<ByValue> {
        let facts = Arc::new(facts);
        let mut relations = self.relations.lock().expect("memo lock");
        let of = relations.entry(relation.clone()).or_default();
        of.reads += 1;
        of.by_value = Some(facts.clone());
        facts
    }

    /// Whether `attribute` was found to have nothing stored under it
    /// earlier in this query, if it was looked at.
    pub fn stored_absent(&self, attribute: &[u8]) -> Option<bool> {
        self.stored
            .lock()
            .expect("memo lock")
            .get(attribute)
            .copied()
    }

    /// Remember whether nothing is stored under `attribute`.
    pub fn remember_stored_absent(&self, attribute: Vec<u8>, absent: bool) {
        self.stored
            .lock()
            .expect("memo lock")
            .insert(attribute, absent);
    }
}

/// An evaluation environment that may carry a per-query [`Memo`]. An
/// environment without one evaluates every head's body itself, which
/// is correct and merely repeats work.
pub trait BodyMemo {
    /// This query's memo, if the environment keeps one.
    fn memo(&self) -> Option<&Memo>;
}

/// A head of a rule, evaluated by recalling the source rule's body:
/// the step a concept's rule bundle plans for a rule re-headed onto
/// one of its writes.
#[derive(Debug, Clone)]
pub struct Recall {
    /// The identity the memo keys on: the source rule's.
    pub rule: Vec<u8>,
    /// The source body, planned with the head's entity bound iff
    /// `bound`.
    pub body: Arc<Conjunction>,
    /// Whether the scope binds `this` and the head's entity is a
    /// variable of the body, so each input row is evaluated (and
    /// remembered) for its own entity.
    pub bound: bool,
    /// The source body's term for the entity the head is about.
    pub entity: Term<Any>,
    /// The source body's term for the head attribute's value.
    pub value: Term<Any>,
    /// The source body's term for the head attribute's key, for a
    /// keyed collection.
    pub key: Option<Term<Any>>,
    /// The attribute concept this head derives.
    pub attribute: ConceptDescriptor,
    /// The layer the head's write spells, when it spells one: a
    /// constant, or the source body's variable for it. Boxed: a plan
    /// holds a recall inline, and most heads spell no layer.
    pub layer: Option<Box<Term<Entity>>>,
}

impl PartialEq for Recall {
    /// Two recalls are the same step when they recall the same rule's
    /// body under the same binding for the same head; the planned body
    /// follows from those.
    fn eq(&self, other: &Self) -> bool {
        self.rule == other.rule
            && self.bound == other.bound
            && self.entity == other.entity
            && self.value == other.value
            && self.key == other.key
            && self.attribute == other.attribute
            && self.layer == other.layer
    }
}

impl Recall {
    /// The source body's rows for one input: recalled from the memo under
    /// the input's entity when the step is bound (or the free run when it
    /// is not), else computed and remembered. `this` is the bound entity
    /// the rows were asked for, when the step is bound.
    pub async fn rows_for<'a, Env>(
        &self,
        this: Option<&Value>,
        env: &'a Env,
    ) -> Result<Arc<Vec<Match>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        self.rows_for_within(this, env, &Descent::default()).await
    }

    /// The entity a read of `asked` evaluates the body for. A head whose
    /// entity is a constant reads the free run, and keeps the rows of the
    /// entity asked for.
    pub(crate) fn seeded<'v>(&self, asked: Option<&'v Value>) -> Option<&'v Value> {
        asked.filter(|_| self.entity.name().is_some())
    }

    /// [`rows_for`](Self::rows_for), the reads of the body polled on
    /// `descent`: that of the read the rows are recalled for (see
    /// [`nesting`](crate::concept::query::nesting)).
    pub(crate) async fn rows_for_within<'a, Env>(
        &self,
        this: Option<&Value>,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Arc<Vec<Match>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let key = match this {
            Some(value) => encode(value),
            None => Vec::new(),
        };
        if let Some(rows) = env
            .memo()
            .and_then(|memo| memo.recall(&self.rule, &self.entity, &key))
        {
            return Ok(rows);
        }
        #[cfg(test)]
        evaluations::note();
        let mut seed = Match::new();
        if let Some(value) = this {
            seed.bind(&self.entity, value.clone())?;
        }
        let rows: Vec<Match> = self
            .body
            .as_ref()
            .clone()
            .evaluate_within(seed.seed(), env, descent.clone())
            .try_collect()
            .await?;
        let rows = Arc::new(rows);
        if let Some(memo) = env.memo() {
            memo.remember(self.rule.clone(), &self.entity, key, rows.clone());
        }
        Ok(rows)
    }

    /// The premise this step stands for when a plan is read back: a
    /// read of the attribute concept it derives.
    pub fn premise(&self) -> ConceptQuery {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert(
            ConceptDescriptor::VALUE.to_string(),
            Term::<Any>::var(ConceptDescriptor::VALUE),
        );
        if self.key.is_some() {
            let key = The::key_operand(ConceptDescriptor::VALUE);
            terms.insert(key.clone(), Term::<Any>::var(&key));
        }
        ConceptQuery {
            terms,
            predicate: self.attribute.clone(),
        }
    }

    /// Evaluate: per input row, recall or compute the source body's rows
    /// for its entity, and extend the row with the head's entity, value
    /// (and key) from each, keeping the facts each row cites.
    pub fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        self.evaluate_within(selection, env, Descent::default())
    }

    /// [`evaluate`](Self::evaluate), the reads of the body polled on
    /// `descent`: that of the read this step is a premise of.
    pub(crate) fn evaluate_within<'a, Env, M: Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
        descent: Descent<'a>,
    ) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let this_term = Term::<Any>::var("this");
        let value_term = Term::<Any>::var(ConceptDescriptor::VALUE);
        let key_term = self
            .key
            .is_some()
            .then(|| Term::<Any>::var(The::key_operand(ConceptDescriptor::VALUE)));
        try_stream! {
            for await input in selection {
                let input = input?;
                let this = if self.bound {
                    match input.lookup(&this_term) {
                        Ok(Binding::Present(value)) => Some(value),
                        // A row that pins `this` absent, or never bound
                        // it where the plan expected it, matches nothing.
                        _ => continue,
                    }
                } else {
                    None
                };
                // A head concluding the entry at one key derives
                // nothing for a read of another: its body is not
                // evaluated for it, so a read of one entry reads no rule
                // of another, as the program analysis has it. Keys are
                // compared by band identity (`same_number`), which agrees
                // with `identity_key` on numbers and values without
                // allocating for text keys.
                if let (Some(Term::Constant(key)), Some(key_term)) = (&self.key, &key_term)
                    && let Ok(Binding::Present(asked)) = input.lookup(key_term)
                    && !asked.same_number(key)
                {
                    continue;
                }
                let rows = self.rows_for_within(this.as_ref(), env, &descent).await?;
                for row in rows.iter() {
                    let mut extension = input.clone();
                    if !self.bound {
                        // The row's entity, bound as `this`, if it is one:
                        // no fact is about any other value. Where the
                        // input bound `this` already (a constant entity
                        // matched against the free run), a row of another
                        // entity is no match.
                        match row.lookup(&self.entity) {
                            Ok(Binding::Present(value @ Value::Entity(_))) => {
                                if extension.bind(&this_term, value).is_err() {
                                    continue;
                                }
                            }
                            _ => continue,
                        }
                    }
                    match row.lookup(&self.value) {
                        Ok(Binding::Present(value)) => {
                            if extension.bind(&value_term, value).is_err() {
                                continue;
                            }
                        }
                        _ => continue,
                    }
                    if let (Some(key), Some(key_term)) = (&self.key, &key_term) {
                        match row.lookup(key) {
                            Ok(Binding::Present(value @ Value::String(_))) => {
                                if extension.bind(key_term, value).is_err() {
                                    continue;
                                }
                            }
                            _ => continue,
                        }
                    }
                    extension.adopt_citations(row, None);
                    yield extension;
                }
            }
        }
    }
}

/// How many times a rule's body was evaluated for its heads on this
/// thread: by a [`Recall`] that found no rows remembered, or as the one
/// rule answering a concept exactly. Tests read it to pin that a body
/// shared by several heads is evaluated once per query.
#[cfg(test)]
pub(crate) mod evaluations {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Note one evaluation.
    pub(crate) fn note() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// The evaluations noted since the last take.
    pub(crate) fn take() -> usize {
        COUNT.with(|count| count.replace(0))
    }

    thread_local! {
        static FOLDS: Cell<usize> = const { Cell::new(0) };
    }

    /// Note that a reducing rule's body was evaluated and folded.
    pub(crate) fn note_fold() {
        FOLDS.with(|count| count.set(count.get() + 1));
    }

    /// The folds noted since the last take.
    pub(crate) fn take_folds() -> usize {
        FOLDS.with(|count| count.replace(0))
    }

    thread_local! {
        static FOLDED_ROWS: Cell<usize> = const { Cell::new(0) };
    }

    /// Note that a read looked at one folded row as a candidate.
    pub(crate) fn note_folded_row() {
        FOLDED_ROWS.with(|count| count.set(count.get() + 1));
    }

    /// The folded rows looked at since the last take.
    pub(crate) fn take_folded_rows() -> usize {
        FOLDED_ROWS.with(|count| count.replace(0))
    }

    thread_local! {
        static SETTLED: Cell<usize> = const { Cell::new(0) };
    }

    /// Note that a cycle of rules was evaluated to its fixpoint.
    pub(crate) fn note_settled() {
        SETTLED.with(|count| count.set(count.get() + 1));
    }

    /// The fixpoints evaluated since the last take.
    pub(crate) fn take_settled() -> usize {
        SETTLED.with(|count| count.replace(0))
    }
}

/// The bytes a bound entity is remembered by: its identity
/// ([`Value::identity_key`]), so one number held as two types is one
/// key.
fn encode(value: &Value) -> Vec<u8> {
    value.identity_key()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A bound lookup finds the free run's rows of `this` when `this` is
    /// one number held as another type.
    #[dialog_common::test]
    fn it_recalls_a_row_whose_this_is_one_number_of_another_type() -> anyhow::Result<()> {
        let memo = Memo::default();
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("this"), Value::Float(3.0))?;
        memo.remember(
            b"rule".to_vec(),
            &Term::var("this"),
            Vec::new(),
            Arc::new(vec![row]),
        );
        let rows = memo
            .recall(b"rule", &Term::var("this"), &encode(&Value::UnsignedInt(3)))
            .expect("the free run is remembered");
        assert_eq!(rows.len(), 1);
        Ok(())
    }

    /// The free run is indexed by whichever variable a head asks for: two
    /// heads about two entities of one row share it.
    #[dialog_common::test]
    fn it_indexes_the_free_run_by_each_entity_a_head_asks_for() -> anyhow::Result<()> {
        let memo = Memo::default();
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("a"), Value::UnsignedInt(1))?;
        row.bind(&Term::<Any>::var("b"), Value::UnsignedInt(2))?;
        memo.remember(
            b"rule".to_vec(),
            &Term::var("a"),
            Vec::new(),
            Arc::new(vec![row]),
        );
        let by_a = memo
            .recall(b"rule", &Term::var("a"), &encode(&Value::UnsignedInt(1)))
            .expect("the free run is remembered");
        let by_b = memo
            .recall(b"rule", &Term::var("b"), &encode(&Value::UnsignedInt(2)))
            .expect("the free run is remembered");
        assert_eq!((by_a.len(), by_b.len()), (1, 1));
        let other = memo
            .recall(b"rule", &Term::var("b"), &encode(&Value::UnsignedInt(1)))
            .expect("indexed");
        assert!(other.is_empty());
        Ok(())
    }
}
