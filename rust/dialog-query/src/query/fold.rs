//! A query that folds: the rows of one query, grouped and folded with a
//! [`Reduce`], each group one row.
//!
//! It is not a rule. Nothing is installed under a name, no rule can read
//! it, so nothing stored can stand beside its value and it cannot close
//! a cycle. `select` and `subscribe` take it as they take any
//! [`Application`].
//!
//! The groups come from a query of their own, and the folded inputs from
//! another, read as optional: a group whose inputs match nothing is still
//! a group, its inputs all absent. So `count` and `sum` give their
//! identity, 0:
//!
//! ```no_run
//! # use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
//! # use dialog_query::{Fold, Term};
//! # fn example<G: dialog_query::Application, Q: dialog_query::Application>(todos: G, tags: Q) {
//! // Each to-do of `todos` (binding ?t), with how many tags `tags`
//! // (binding ?t and ?g) gives it, none counted 0.
//! let counted = Fold::new(
//!     todos,
//!     tags,
//!     Reduce::new(
//!         vec!["t".into()],
//!         vec![ReduceEntry::new("tags", Aggregator::Count, Term::var("g"))],
//!     ),
//! );
//! # }
//! ```

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use dialog_corpus::Entity;

use crate::concept::Conclusion;
use crate::corpus::Value;
use crate::error::{EvaluationError, TypeError};
use crate::pattern::Made;
use crate::reduce::{Reduce, ReduceEntry, group_key};
use crate::selection::{Binding, Match, Selection};
use crate::try_stream;
use crate::types::Any;
use crate::unmade::{LimitsMet, Maker};
use crate::{Pattern, Term};

use super::Application;

/// The entity a folded row stands for where its group has none: every
/// row of a fold with no entity among its groups is of this one.
const UNGROUPED: &str = "fold:";

/// A folded row: the value of each grouping field and each fold.
#[derive(Clone, Debug, PartialEq)]
pub struct FoldConclusion {
    this: Entity,
    values: BTreeMap<String, Option<Value>>,
}

impl FoldConclusion {
    /// The value of a grouping field or a fold, `None` where it is
    /// absent.
    pub fn get(&self, field: &str) -> Option<&Value> {
        self.values.get(field).and_then(Option::as_ref)
    }

    /// Every grouping field and fold and its value.
    pub fn values(&self) -> &BTreeMap<String, Option<Value>> {
        &self.values
    }
}

impl Conclusion for FoldConclusion {
    fn this(&self) -> &Entity {
        &self.this
    }
}

/// Each grouping field of a row and its value, absent where the row
/// binds it to no value, in the order the fold groups by them.
pub type GroupValues = Vec<(String, Option<Value>)>;

/// A query that folds the rows of `inputs`, grouped by the rows of
/// `groups`.
#[derive(Clone, Debug)]
pub struct Fold<G, Q> {
    groups: G,
    inputs: Q,
    reduce: Reduce,
    projection: Option<Arc<(Term<Any>, Pattern)>>,
    /// Whether both queries are one, as [`Fold::over`] makes them: its
    /// rows are then read once, for the groups and for what they fold.
    one: bool,
}

impl<Q: Application + Clone> Fold<Q, Q> {
    /// Fold the rows of `query` with `reduce`, grouped by those same
    /// rows: what [`new`](Self::new) of `query` twice gives, evaluated,
    /// and kept by a subscription, once.
    pub fn over(query: Q, reduce: Reduce) -> Self {
        Self {
            one: true,
            ..Self::new(query.clone(), query, reduce)
        }
    }
}

impl<G: Application, Q: Application> Fold<G, Q> {
    /// Fold the rows of `inputs` with `reduce`, one row for each row of
    /// `groups`. The grouping fields of `reduce` are variables both
    /// queries bind. An input row joins a group row where the two agree on
    /// every name both bind, a grouping field or not. A group that no input
    /// row has the grouping fields of is folded over inputs that are all
    /// absent.
    ///
    /// So a group whose inputs have its grouping fields and differ from it in
    /// another name is lost: it has no row, and no error says so. The inputs
    /// may be a fold, and then the names `reduce` gives its folds are among
    /// what it binds: one named as a variable of `groups` is compared with
    /// it, a set of values with one of them. Give it a name of its own.
    ///
    /// The fold is over the distinct combinations of the variables the two
    /// queries answer ([`Application::binds`], [`Reduce::over`]): however many
    /// ways the premises of a query hold for one, it is counted and summed
    /// once. So a sum of salaries is over the people where `inputs` answers
    /// the person too, and over the salaries where it answers only those. A
    /// query that does not say what it answers has each row counted.
    pub fn new(groups: G, inputs: Q, reduce: Reduce) -> Self {
        let reduce = match (groups.binds(), inputs.binds()) {
            (Some(groups), Some(inputs)) => {
                let names = groups.iter().chain(&inputs);
                reduce.over(names.map(ToString::to_string).collect::<BTreeSet<_>>())
            }
            _ => reduce,
        };
        Self {
            groups,
            inputs,
            reduce,
            projection: None,
            one: false,
        }
    }
}

impl<G, Q> Fold<G, Q> {
    /// Whether the groups and the inputs are the rows of one query (see
    /// [`over`](Fold::over)), so that whoever evaluates it need evaluate
    /// that query once.
    pub fn is_over_one(&self) -> bool {
        self.one
    }

    /// Bind a field to a value built from this fold's grouping fields
    /// and aggregate outputs. A map pattern, for example, packages a
    /// group's fields as one record another fold can collect.
    ///
    /// Refused with [`TypeError::ProjectionField`] when the fold already
    /// binds `field`; with [`TypeError::ProjectionVariable`] when the
    /// pattern names a variable that is neither a grouping field nor an
    /// aggregate's, or holds a blank; and with
    /// [`TypeError::ProjectionWithoutIdentity`] when it names an
    /// aggregate with no identity ([`Aggregator::has_identity`]) over a
    /// variable the groups query does not bind ([`Application::binds`]):
    /// a group with no input rows has no value for it, and would drop out
    /// of whatever collects the projection. Use `count`, `sum` or
    /// `distinct` (which gives an empty list) there. Over a variable the
    /// groups query binds, such an aggregate carries a scalar of the
    /// group (`min(?title)`, the title the group row binds), since a
    /// group with no input rows keeps its group row's bindings. Where
    /// the groups query cannot say what it binds, every aggregate with no
    /// identity is refused.
    ///
    /// A group whose grouping field the pattern names is absent has the
    /// projection absent, as a pattern is built nowhere it names an
    /// absent field, and the other groups fold as before.
    ///
    /// [`Aggregator::has_identity`]: crate::reduce::Aggregator::has_identity
    pub fn with_projection(
        mut self,
        field: impl Into<String>,
        pattern: impl Into<Pattern>,
    ) -> Result<Self, TypeError>
    where
        G: Application,
    {
        let field = field.into();
        let pattern = pattern.into();
        let bound: Vec<&str> = self
            .reduce
            .groups
            .iter()
            .map(String::as_str)
            .chain(self.reduce.entries.iter().map(|entry| entry.field.as_str()))
            .collect();
        if bound.contains(&field.as_str()) {
            return Err(TypeError::ProjectionField { field });
        }
        if pattern.has_blank() {
            return Err(TypeError::ProjectionVariable {
                field,
                variable: "_".into(),
            });
        }
        if let Some(variable) = pattern
            .variables()
            .into_iter()
            .find(|variable| !bound.contains(variable))
        {
            return Err(TypeError::ProjectionVariable {
                variable: variable.to_string(),
                field,
            });
        }
        // An aggregate with no identity is absent for a group with no
        // input rows, unless its input is bound by the group row itself,
        // which such a group keeps (see `fold_groups`).
        let grouped = self.groups.binds();
        let kept = |entry: &ReduceEntry| match (&grouped, entry.input.name()) {
            (Some(grouped), Some(input)) => grouped.contains(&input),
            _ => false,
        };
        for variable in pattern.variables() {
            if let Some(entry) = self.reduce.entries.iter().find(|entry| {
                entry.field == variable && !entry.aggregator.has_identity() && !kept(entry)
            }) {
                return Err(TypeError::ProjectionWithoutIdentity {
                    field,
                    aggregate: entry.field.clone(),
                    aggregator: entry.aggregator,
                });
            }
        }
        self.projection = Some(Arc::new((Term::var(field), pattern)));
        Ok(self)
    }

    /// The field [`with_projection`](Self::with_projection) binds in each
    /// folded row, when the fold projects.
    pub fn projection_field(&self) -> Option<&str> {
        self.projection
            .as_deref()
            .and_then(|(field, _)| field.name())
    }

    /// The key of `row` among the rows that share the grouping fields
    /// `outer` with it: its other grouping fields' values, and the bytes
    /// [`key`](Self::key) writes for them. A card's key under its
    /// notebook, with `outer` the notebook's grouping fields, is the
    /// card's own: the same card under two notebooks has one.
    pub fn row_key(
        &self,
        row: &Match,
        outer: &[String],
    ) -> Result<(Vec<u8>, GroupValues), EvaluationError> {
        let mut values = Vec::new();
        for name in &self.reduce.groups {
            if outer.contains(name) {
                continue;
            }
            let value = match row.lookup(&Term::<Any>::var(name.as_str()))? {
                Binding::Present(value) => Some(value),
                Binding::Absent => None,
            };
            values.push((name.clone(), value));
        }
        let components: Vec<Option<Value>> =
            values.iter().map(|(_, value)| value.clone()).collect();
        Ok((group_key(&components), values))
    }

    /// What it folds with.
    pub fn reduce(&self) -> &Reduce {
        &self.reduce
    }

    /// The query whose rows are the groups.
    pub fn groups(&self) -> &G {
        &self.groups
    }

    /// The query whose rows are folded.
    pub fn inputs(&self) -> &Q {
        &self.inputs
    }

    /// The key a row of either query is grouped under: the values it
    /// binds the grouping fields of [`reduce`](Self::reduce) to, written
    /// as their dag-cbor bytes. A group row and an input row with the
    /// same key are of one group.
    pub fn key(&self, row: &Match) -> Result<Vec<u8>, EvaluationError> {
        key(row, &self.reduce.groups)
    }

    /// Fold the group rows `groups`, each joined with the input rows
    /// `inputs` gives for its [`key`](Self::key) that agree with it on every
    /// other name both bind, or, where it gives none, with each input
    /// absent, by [`Reduce::fold`]: one folded row for each key among
    /// `groups` that some joined row is left for, and none for a key whose
    /// inputs all disagree.
    ///
    /// This is the whole of a fold: [`evaluate`](Application::evaluate)
    /// calls it once with every group, and a subscription of a fold
    /// calls it with the group rows of one key to fold that group again.
    /// [`Reduce::fold`] groups by key and folds each group's values in an
    /// order of their own, never the order of the rows, so a group folded
    /// alone gives the row it gives folded among every other.
    pub fn fold_groups<'r, I>(
        &self,
        groups: impl IntoIterator<Item = &'r Match>,
        inputs: impl Fn(&[u8]) -> I,
        met: &mut LimitsMet,
    ) -> Result<Vec<Match>, EvaluationError>
    where
        I: IntoIterator<Item = &'r Match>,
    {
        // A query gives a row for each way to it, so one group can have as
        // many equal rows as it has inputs. Joined with each of them, an
        // equal row gives the values the first gave, which a fold that
        // takes a value once is not changed by.
        let once = self
            .reduce
            .entries
            .iter()
            .all(|entry| entry.aggregator.takes_a_value_once());
        let mut joined: HashSet<Vec<(&str, &Binding)>> = HashSet::new();
        let mut rows = Vec::new();
        for group in groups {
            if once
                && let Some(bindings) = group.uncited()
                && !joined.insert(bindings)
            {
                continue;
            }
            let mut found = inputs(&self.key(group)?).into_iter().peekable();
            if found.peek().is_none() {
                let mut row = group.clone();
                for entry in &self.reduce.entries {
                    if !row.contains(&entry.input) {
                        row.bind_absent(&entry.input)?;
                    }
                    if let Some(by) = &entry.by
                        && !row.contains(by)
                    {
                        row.bind_absent(by)?;
                    }
                }
                rows.push(row);
            } else {
                for input in found {
                    if let Some(row) = group.clone().combine(input) {
                        rows.push(row);
                    }
                }
            }
        }
        self.reduce.clone().fold_rows_met(&rows, met)
    }

    /// Bind the projection in a folded row, or bind it absent where the
    /// pattern names an absent field and so builds nothing. `false` for a
    /// row that is left out, its projection past a limit, which joins `met`.
    fn project(&self, row: &mut Match, met: &mut LimitsMet) -> Result<bool, EvaluationError> {
        if let Some((field, pattern)) = self.projection.as_deref() {
            match pattern.make(row)? {
                Made::Value(value) => row.bind(field, value)?,
                Made::Nothing => row.bind_absent(field)?,
                Made::Outgrown(limit) => {
                    met.insert(limit);
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

/// Written as its groups query, its inputs query, its reduction and its
/// projection: what a [`QueryHash`](crate::QueryHash) of a nested fold
/// hashes, level by level.
impl<G: serde::Serialize, Q: serde::Serialize> serde::Serialize for Fold<G, Q> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct as _;
        #[derive(serde::Serialize)]
        struct Projection<'a> {
            field: Option<&'a str>,
            pattern: &'a Pattern,
        }
        let projection = self
            .projection
            .as_deref()
            .map(|(field, pattern)| Projection {
                field: field.name(),
                pattern,
            });
        let mut fold = serializer.serialize_struct("Fold", 4)?;
        fold.serialize_field("groups", &self.groups)?;
        fold.serialize_field("inputs", &self.inputs)?;
        fold.serialize_field("reduce", &self.reduce)?;
        fold.serialize_field("projection", &projection)?;
        fold.end()
    }
}

/// How a group's key is written, to look its inputs up by.
fn key(row: &Match, groups: &[String]) -> Result<Vec<u8>, EvaluationError> {
    let values: Vec<Option<Value>> = groups
        .iter()
        .map(|name| match row.lookup(&Term::<Any>::var(name.as_str()))? {
            Binding::Present(value) => Ok(Some(value)),
            Binding::Absent => Ok(None),
        })
        .collect::<Result<_, EvaluationError>>()?;
    Ok(group_key(&values))
}

impl<G, Q> Application for Fold<G, Q>
where
    G: Application,
    Q: Application,
{
    type Conclusion = FoldConclusion;

    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        try_stream! {
            let groups = self.groups.clone().evaluate(Match::new().seed(), env).try_vec().await?;
            // The inputs of each group, by its key: the groups' own rows
            // where one query gives both.
            let inputs = if self.one {
                groups.clone()
            } else {
                self.inputs.clone().evaluate(Match::new().seed(), env).try_vec().await?
            };
            let mut joined: HashMap<Vec<u8>, Vec<Match>> = HashMap::new();
            for row in inputs {
                joined.entry(self.key(&row)?).or_default().push(row);
            }
            // Every group, with its inputs, or with each input absent.
            let mut met = LimitsMet::new();
            let inputs = |key: &[u8]| joined.get(key).into_iter().flatten();
            let mut folded = Vec::new();
            for mut row in self.fold_groups(&groups, inputs, &mut met)? {
                if self.project(&mut row, &mut met)? {
                    folded.push(row);
                }
            }
            for limit in met {
                env.leave_out_of(&Maker::default(), limit);
            }
            // The caller's rows, each joined to the folded rows it
            // agrees with.
            for caller in selection.try_vec().await? {
                for row in &folded {
                    if let Some(row) = caller.clone().combine(row) {
                        yield row;
                    }
                }
            }
        }
    }

    fn realize(&self, input: Match) -> Result<FoldConclusion, EvaluationError> {
        let mut values = BTreeMap::new();
        let mut this = None;
        let names = self
            .reduce
            .groups
            .iter()
            .chain(self.reduce.entries.iter().map(|entry| &entry.field));
        for name in names {
            let value = match input.lookup(&Term::<Any>::var(name.as_str()))? {
                Binding::Present(value) => Some(value),
                Binding::Absent => None,
            };
            if this.is_none()
                && let Some(Value::Entity(entity)) = &value
            {
                this = Some(entity.clone());
            }
            values.insert(name.clone(), value);
        }
        if let Some((field, _)) = self.projection.as_deref()
            && let Some(name) = field.name()
        {
            let value = match input.lookup(field)? {
                Binding::Present(value) => Some(value),
                Binding::Absent => None,
            };
            values.insert(name.to_string(), value);
        }
        let this = match this {
            Some(this) => this,
            None => UNGROUPED
                .parse()
                .map_err(|_| EvaluationError::Store("the ungrouped entity".into()))?,
        };
        Ok(FoldConclusion { this, values })
    }

    fn binds(&self) -> Option<Vec<&str>> {
        let mut names: Vec<&str> = self
            .reduce
            .groups
            .iter()
            .map(String::as_str)
            .chain(self.reduce.entries.iter().map(|entry| entry.field.as_str()))
            .collect();
        if let Some(name) = self
            .projection
            .as_deref()
            .and_then(|(field, _)| field.name())
        {
            names.push(name);
        }
        Some(names)
    }

    /// Each grouping field and fold bound to its value, absent where
    /// it is absent: what [`realize`](Application::realize) read.
    fn bindings(&self, conclusion: &FoldConclusion) -> Option<Match> {
        let mut row = Match::new();
        for (name, value) in &conclusion.values {
            let term = Term::<Any>::var(name.as_str());
            match value {
                Some(value) => row.bind(&term, value.clone()).ok()?,
                None => row.bind_absent(&term).ok()?,
            }
        }
        Some(row)
    }
}

impl<G: Application, Q: Application> Fold<G, Q> {
    /// Realize a group from the raw bindings returned by
    /// [`fold_groups`](Self::fold_groups) or a running reduction.
    /// A standing fold uses this to apply the same projection as a
    /// fresh evaluation. `None` for a group left out, its projection past
    /// a limit, which joins `met`.
    pub fn realize_group(
        &self,
        mut row: Match,
        met: &mut LimitsMet,
    ) -> Result<Option<FoldConclusion>, EvaluationError> {
        match self.project(&mut row, met)? {
            true => self.realize(row).map(Some),
            false => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::Relation;
    use crate::attribute::query::AttributeQuery;
    use crate::corpus::Composite;
    use crate::error::TypeError;
    use crate::query::Output as _;
    use crate::reduce::{Aggregator, ReduceEntry};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use crate::{ConceptQuery, MapPattern, Parameters};
    use anyhow::Result;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use dialog_storage::provider::storage::VolatileSpace;
    use std::cell::Cell;

    type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

    /// Two rows whose group field holds one number in two types are of
    /// one group.
    #[dialog_common::test]
    fn it_keys_one_number_of_two_types_as_one_group() -> Result<()> {
        let groups = vec!["g".to_string()];
        let keyed = |value: Value| -> Result<Vec<u8>> {
            let mut row = Match::new();
            row.bind(&Term::<Any>::var("g"), value)?;
            Ok(key(&row, &groups)?)
        };
        assert_eq!(keyed(Value::UnsignedInt(3))?, keyed(Value::Float(3.0))?);
        assert_ne!(keyed(Value::UnsignedInt(3))?, keyed(Value::Float(3.5))?);
        Ok(())
    }

    /// A group that stands in three equal rows is joined with its inputs
    /// once by a fold that takes a value once, and three times by one that
    /// counts them; a row that binds something else is joined beside it.
    #[dialog_common::test]
    fn it_joins_equal_group_rows_once_where_none_is_counted() -> Result<()> {
        let row = |fields: &[(&str, u128)]| -> Result<Match> {
            let mut row = Match::new();
            for (name, value) in fields {
                row.bind(&Term::<Any>::var(*name), Value::UnsignedInt(*value))?;
            }
            Ok(row)
        };
        let same = row(&[("g", 1), ("n", 7)])?;
        let groups = [
            same.clone(),
            same.clone(),
            row(&[("g", 1), ("n", 8)])?,
            same,
        ];
        let inputs = [row(&[("g", 1), ("x", 2)])?, row(&[("g", 1), ("x", 3)])?];
        for (aggregator, of, joins, expected) in [
            (Aggregator::CountDistinct, "x", 2, 2),
            (Aggregator::Max, "x", 2, 3),
            (Aggregator::CountDistinct, "n", 2, 2),
            (Aggregator::Count, "x", 4, 8),
            (Aggregator::Sum, "x", 4, 20),
        ] {
            let fold = Fold {
                groups: (),
                inputs: (),
                reduce: Reduce::new(
                    vec!["g".into()],
                    vec![ReduceEntry::new("out", aggregator, Term::var(of))],
                ),
                projection: None,
                one: false,
            };
            let asked = Cell::new(0);
            let count = |_: &[u8]| {
                asked.set(asked.get() + 1);
                inputs.iter()
            };
            let folded = fold.fold_groups(&groups, count, &mut LimitsMet::new())?;
            assert_eq!(asked.get(), joins, "{aggregator} of {of}");
            assert_eq!(folded.len(), 1);
            assert_eq!(
                folded[0].lookup(&Term::<Any>::var("out"))?,
                Binding::Present(Value::UnsignedInt(expected)),
                "{aggregator} of {of}"
            );
        }
        Ok(())
    }

    /// To-do 1 tagged `errand` and `home`, to-do 2 with no tag.
    async fn todos() -> Result<(Operator, dialog_repository::Branch, Entity, Entity)> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let one: Entity = "id:todo-1".parse()?;
        let two: Entity = "id:todo-2".parse()?;
        branch
            .transaction()
            .assert(
                the!("todo/title")
                    .of(one.clone())
                    .is("Buy milk".to_string()),
            )
            .assert(the!("todo/tag").of(one.clone()).is("home".to_string()))
            .assert(the!("todo/tag").of(one.clone()).is("errand".to_string()))
            .assert(
                the!("todo/title")
                    .of(two.clone())
                    .is("Call mum".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        Ok((operator, branch, one, two))
    }

    fn read(the: Term<Relation>, of: &str, is: &str, cause: &str) -> AttributeQuery {
        AttributeQuery::new(
            the,
            Term::<Entity>::var(of),
            Term::<Any>::var(is),
            Term::var(cause),
            None,
        )
    }

    fn folded(aggregator: Aggregator) -> Fold<AttributeQuery, AttributeQuery> {
        Fold::new(
            read(Term::from(the!("todo/title")), "t", "title", "c1"),
            read(Term::from(the!("todo/tag")), "t", "g", "c2"),
            Reduce::new(
                vec!["t".into()],
                vec![ReduceEntry::new("tags", aggregator, Term::var("g"))],
            ),
        )
    }

    /// A fold over [`folded`], the to-dos counted again by their counts:
    /// the inner level written as the fold it is, or held by a [`Deep`].
    fn over<I: Application>(inner: I) -> Fold<AttributeQuery, I> {
        Fold::new(
            read(Term::from(the!("todo/title")), "t", "title", "c3"),
            inner,
            Reduce::new(
                vec!["t".into()],
                vec![ReduceEntry::new(
                    "counted",
                    Aggregator::Count,
                    Term::var("tags"),
                )],
            ),
        )
    }

    /// A [`Deep`] of two levels reads, realizes and hashes as the
    /// `Fold<Q, Fold<Q, Q>>` it holds.
    #[dialog_common::test]
    async fn it_reads_and_hashes_a_deep_fold_as_the_nesting_it_holds() -> Result<()> {
        use crate::query::{Deep, QueryHash};
        let typed = over(folded(Aggregator::Count));
        let deep = over(Deep::One(folded(Aggregator::Count)));
        assert_eq!(QueryHash::of(&typed), QueryHash::of(&deep));
        assert_eq!(deep.inputs().depth(), 1);
        let (operator, branch, _, _) = todos().await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let mut typed = typed.perform(&source).try_vec().await?;
        let mut deep = deep.perform(&source).try_vec().await?;
        typed.sort_by(|one, other| one.this().cmp(other.this()));
        deep.sort_by(|one, other| one.this().cmp(other.this()));
        assert_eq!(typed.len(), 2);
        assert_eq!(typed, deep);
        Ok(())
    }

    async fn fold(aggregator: Aggregator) -> Result<(BTreeMap<Entity, Value>, Entity, Entity)> {
        let (operator, branch, one, two) = todos().await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let rows = folded(aggregator).perform(&source).try_vec().await?;
        let folded = rows
            .iter()
            .map(|row| (row.this().clone(), row.get("tags").cloned().unwrap()))
            .collect();
        Ok((folded, one, two))
    }

    /// `count` gives a row for each group, and 0 for a group whose
    /// inputs match nothing: a to-do with no tag counts 0.
    #[dialog_common::test]
    async fn it_counts_each_group_and_zero_for_none() -> Result<()> {
        let (counted, one, two) = fold(Aggregator::Count).await?;
        assert_eq!(
            counted,
            BTreeMap::from([(one, Value::UnsignedInt(2)), (two, Value::UnsignedInt(0))])
        );
        Ok(())
    }

    /// A caller's row joins only the folded rows it agrees with: a caller
    /// that binds the to-do gets that to-do's count alone.
    #[dialog_common::test]
    async fn it_joins_the_caller_after_folding() -> Result<()> {
        let (operator, branch, _, two) = todos().await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let mut caller = Match::new();
        caller.bind(&Term::<Any>::var("t"), Value::Entity(two.clone()))?;
        let rows =
            Selection::try_vec(folded(Aggregator::Count).evaluate(caller.seed(), &source)).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].lookup(&Term::<Any>::var("tags"))?,
            Binding::Present(Value::UnsignedInt(0))
        );
        Ok(())
    }

    /// A projection onto a field the fold already binds, a grouping
    /// field or an aggregate's, is refused when the fold is built.
    #[dialog_common::test]
    fn it_refuses_a_projection_onto_a_field_the_fold_binds() {
        for field in ["t", "tags"] {
            let refused = folded(Aggregator::Count).with_projection(field, Term::<Any>::var("t"));
            assert!(
                matches!(
                    &refused,
                    Err(TypeError::ProjectionField { field: named }) if named == field
                ),
                "{field}: {refused:?}"
            );
        }
    }

    /// A projection whose pattern names a variable the fold's rows do not
    /// bind is refused when the fold is built: `title` is bound by the
    /// group query, but a folded row holds only the grouping fields and
    /// the aggregates. A blank, which binds nothing, is refused too.
    #[dialog_common::test]
    fn it_refuses_a_projection_naming_what_the_fold_never_binds() -> Result<()> {
        let unbound = MapPattern::new([
            (Value::String("id".into()), Term::<Any>::var("t").into()),
            (
                Value::String("title".into()),
                Term::<Any>::var("title").into(),
            ),
        ])?;
        let refused = folded(Aggregator::Count).with_projection("card", unbound);
        assert!(
            matches!(
                &refused,
                Err(TypeError::ProjectionVariable { field, variable })
                    if field == "card" && variable == "title"
            ),
            "{refused:?}"
        );
        let blank = folded(Aggregator::Count).with_projection("card", Term::<Any>::blank());
        assert!(
            matches!(
                &blank,
                Err(TypeError::ProjectionVariable { field, variable })
                    if field == "card" && variable == "_"
            ),
            "{blank:?}"
        );
        Ok(())
    }

    /// Each to-do's title, and how many tags it has: the title is
    /// `min(?title)`, bound by the groups query.
    fn titled() -> Fold<AttributeQuery, AttributeQuery> {
        Fold::new(
            read(Term::from(the!("todo/title")), "t", "title", "c1"),
            read(Term::from(the!("todo/tag")), "t", "g", "c2"),
            Reduce::new(
                vec!["t".into()],
                vec![
                    ReduceEntry::new("name", Aggregator::Min, Term::var("title")),
                    ReduceEntry::new("tags", Aggregator::Count, Term::var("g")),
                ],
            ),
        )
    }

    /// A projection may name an aggregate with no identity whose input
    /// the groups query binds: a group with no input rows keeps its group
    /// row's bindings, so `min(?title)` is present for it. The to-do with
    /// no tag has its card, with its title.
    #[dialog_common::test]
    async fn it_projects_the_min_of_a_variable_the_groups_query_binds() -> Result<()> {
        let (operator, branch, one, two) = todos().await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let card = MapPattern::new([
            (Value::String("id".into()), Term::<Any>::var("t").into()),
            (
                Value::String("title".into()),
                Term::<Any>::var("name").into(),
            ),
        ])?;
        let rows = titled()
            .with_projection("card", card)?
            .perform(&source)
            .try_vec()
            .await?;
        let cards: BTreeMap<_, _> = rows
            .iter()
            .map(|row| (row.this().clone(), row.get("card").cloned()))
            .collect();
        let card = |id: &Entity, title: &str| -> Result<Option<Value>> {
            Ok(Some(Value::Composite(Composite::map([
                (Value::String("id".into()), Value::Entity(id.clone())),
                (Value::String("title".into()), Value::String(title.into())),
            ])?)))
        };
        assert_eq!(
            cards,
            BTreeMap::from([
                (one.clone(), card(&one, "Buy milk")?),
                (two.clone(), card(&two, "Call mum")?),
            ])
        );
        Ok(())
    }

    mod staff {
        use crate::{Attribute, Concept};

        /// The firm somebody works at.
        #[derive(Attribute, Clone, PartialEq)]
        #[domain("staff")]
        pub struct Firm(pub String);

        /// Somebody who works at a firm.
        #[derive(Concept, Clone, Debug)]
        pub struct Worker {
            pub this: crate::Entity,
            pub firm: Firm,
        }
    }

    /// A fold of a read counts what the read names, whichever type of query
    /// the read is written as: three people of one firm, the person read by
    /// a blank, are one firm, and each is counted where the read names them.
    #[dialog_common::test]
    async fn it_counts_what_a_read_names_whatever_type_it_is_written_as() -> Result<()> {
        use crate::Query;
        use crate::attribute::query::all::AttributeQueryAll;
        use crate::attribute::query::only::AttributeQueryOnly;
        use crate::attribute::query::{DynamicAttributeQuery, StaticAttributeQuery};
        use crate::optional::OptionalAttributeQuery;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for at in 0..3 {
            let person: Entity = format!("id:person-{at}").parse()?;
            transaction =
                transaction.assert(the!("staff/firm").of(person).is("Initech".to_string()));
        }
        let publishing = transaction.commit().publish();
        publishing.perform(&operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        macro_rules! counted {
            ($read:expr, $of:expr) => {{
                let read = $read;
                let count = ReduceEntry::new("many", Aggregator::Count, Term::var($of));
                let fold = Fold::new(
                    read.clone(),
                    read,
                    Reduce::new(vec!["firm".into()], vec![count]),
                );
                let rows = fold.perform(&source).try_vec().await?;
                let counts: Vec<_> = rows.iter().map(|row| row.get("many").cloned()).collect();
                counts
            }};
        }
        let firm = || Term::from(the!("staff/firm"));
        for (person, of, many) in [
            (Term::<Entity>::blank(), "firm", 1),
            (Term::var("person"), "person", 3),
        ] {
            let all = AttributeQueryAll::new(
                firm(),
                person.clone(),
                Term::<Any>::var("firm"),
                Term::blank(),
            );
            let only = AttributeQueryOnly::new(
                firm(),
                person.clone(),
                Term::<Any>::var("firm"),
                Term::blank(),
            );
            let optional = OptionalAttributeQuery::new(
                firm(),
                Term::var("person"),
                Term::<Any>::var("firm"),
                Term::blank(),
                None,
            );
            assert_eq!(optional.binds(), Some(vec!["person", "firm"]));
            let typed = StaticAttributeQuery::<staff::Firm> {
                of: person.clone(),
                is: Term::var("firm"),
            };
            let worker = Query::<staff::Worker> {
                this: person,
                firm: Term::var("firm"),
            };
            let many = vec![Some(Value::UnsignedInt(many))];
            let counts = [
                ("all", counted!(all.clone(), of)),
                ("only", counted!(only.clone(), of)),
                ("dynamic", counted!(DynamicAttributeQuery::All(all), of)),
                ("elected", counted!(DynamicAttributeQuery::Only(only), of)),
                ("typed", counted!(typed, of)),
                ("concept", counted!(worker, of)),
            ];
            for (query, counted) in counts {
                assert_eq!(counted, many, "{query}, the person named: {of}");
            }
        }
        Ok(())
    }

    /// A groups query that cannot say what it binds: an attribute query
    /// that hides its terms.
    #[derive(Clone, Debug)]
    struct Opaque(AttributeQuery);

    impl Application for Opaque {
        type Conclusion = crate::Claim;

        fn evaluate<'a, Env, M: Selection + 'a>(
            self,
            selection: M,
            env: &'a Env,
        ) -> impl Selection + 'a
        where
            Env: crate::Scope<'a>,
        {
            Application::evaluate(self.0, selection, env)
        }

        fn realize(&self, input: Match) -> Result<crate::Claim, EvaluationError> {
            self.0.realize(input)
        }
    }

    /// Where the groups query cannot say what it binds, a projection over
    /// any aggregate with no identity is refused, whichever query binds
    /// its input; one with an identity is taken.
    #[dialog_common::test]
    fn it_refuses_every_aggregate_with_no_identity_when_the_groups_query_cannot_say() -> Result<()>
    {
        for input in ["title", "g"] {
            let fold = Fold::new(
                Opaque(read(Term::from(the!("todo/title")), "t", "title", "c1")),
                read(Term::from(the!("todo/tag")), "t", "g", "c2"),
                Reduce::new(
                    vec!["t".into()],
                    vec![
                        ReduceEntry::new("name", Aggregator::Min, Term::var(input)),
                        ReduceEntry::new("tags", Aggregator::Count, Term::var("g")),
                    ],
                ),
            );
            let refused = fold
                .clone()
                .with_projection("card", Term::<Any>::var("name"));
            assert!(
                matches!(
                    &refused,
                    Err(TypeError::ProjectionWithoutIdentity { field, aggregate, aggregator: Aggregator::Min })
                        if field == "card" && aggregate == "name"
                ),
                "{input}: {refused:?}"
            );
            assert!(
                fold.with_projection("card", Term::<Any>::var("tags"))
                    .is_ok()
            );
        }
        Ok(())
    }

    /// What each query says it binds: an attribute query its variables,
    /// a fold its grouping fields, its aggregates and its projection.
    #[dialog_common::test]
    fn it_says_what_each_query_binds() -> Result<()> {
        let query = read(Term::from(the!("todo/title")), "t", "title", "c1");
        let mut bound = query
            .binds()
            .map(|names| names.into_iter().collect::<Vec<_>>());
        if let Some(names) = bound.as_mut() {
            names.sort();
        }
        assert_eq!(bound, Some(vec!["c1", "t", "title"]));
        let fold = titled().with_projection("card", Term::<Any>::var("name"))?;
        let mut bound = fold.binds();
        if let Some(names) = bound.as_mut() {
            names.sort();
        }
        assert_eq!(bound, Some(vec!["card", "name", "t", "tags"]));
        assert_eq!(Opaque(query).binds(), None);
        Ok(())
    }

    /// A projection naming an aggregate that a group with no inputs has
    /// no value for is refused when the fold is built: a to-do with no
    /// tag would otherwise have no card and drop out of the notebook that
    /// collects cards. An aggregate with an identity is taken.
    #[dialog_common::test]
    fn it_refuses_a_projection_over_an_aggregate_with_no_identity() -> Result<()> {
        let card = || {
            MapPattern::new([
                (Value::String("id".into()), Term::<Any>::var("t").into()),
                (
                    Value::String("tags".into()),
                    Term::<Any>::var("tags").into(),
                ),
            ])
        };
        for aggregator in [
            Aggregator::Min,
            Aggregator::Max,
            Aggregator::Avg,
            Aggregator::Last,
            Aggregator::Top,
        ] {
            let refused = folded(aggregator).with_projection("card", card()?);
            assert!(
                matches!(
                    &refused,
                    Err(TypeError::ProjectionWithoutIdentity { field, aggregate, aggregator: named })
                        if field == "card" && aggregate == "tags" && *named == aggregator
                ),
                "{aggregator}: {refused:?}"
            );
        }
        for aggregator in [
            Aggregator::Count,
            Aggregator::CountDistinct,
            Aggregator::Sum,
            Aggregator::Distinct,
        ] {
            assert!(
                folded(aggregator).with_projection("card", card()?).is_ok(),
                "{aggregator}"
            );
        }
        Ok(())
    }

    /// The to-dos with a title, each with its note where it has one.
    fn noted(tag: Option<&str>) -> Result<ConceptQuery> {
        let mut with = serde_json::json!({
            "title": { "the": "todo/title", "as": "text:" },
            "note": { "the": "todo/note", "as": "text:", "optional": true }
        });
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("t"));
        terms.insert("note".into(), Term::var("note"));
        if let Some(tag) = tag {
            with["tag"] =
                serde_json::json!({ "the": "todo/tag", "as": "text:", "cardinality": "many" });
            terms.insert("tag".into(), Term::var(tag));
        }
        Ok(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": with }))?,
            terms,
        })
    }

    /// A group whose grouping field the pattern names is absent (a to-do
    /// with no note) has its projection absent, and is not dropped: the
    /// group is folded and concluded with its other fields, and the group
    /// whose note is present has its card built.
    #[dialog_common::test]
    async fn it_leaves_a_projection_absent_where_a_grouping_field_it_names_is() -> Result<()> {
        let (operator, branch, one, two) = todos().await?;
        branch
            .transaction()
            .assert(the!("todo/note").of(one.clone()).is("Oat".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
        let card = MapPattern::new([
            (
                Value::String("note".into()),
                Term::<Any>::var("note").into(),
            ),
            (
                Value::String("tags".into()),
                Term::<Any>::var("tags").into(),
            ),
        ])?;
        let rows = Fold::new(
            noted(None)?,
            noted(Some("g"))?,
            Reduce::new(
                vec!["t".into(), "note".into()],
                vec![ReduceEntry::new("tags", Aggregator::Count, Term::var("g"))],
            ),
        )
        .with_projection("card", card)?
        .perform(&source)
        .try_vec()
        .await?;
        let folded: BTreeMap<_, _> = rows
            .iter()
            .map(|row| {
                (
                    row.this().clone(),
                    (row.get("tags").cloned(), row.values().get("card").cloned()),
                )
            })
            .collect();
        assert_eq!(
            folded,
            BTreeMap::from([
                (
                    one,
                    (
                        Some(Value::UnsignedInt(2)),
                        Some(Some(Value::Composite(Composite::map([
                            (Value::String("note".into()), Value::String("Oat".into())),
                            (Value::String("tags".into()), Value::UnsignedInt(2)),
                        ])?)))
                    )
                ),
                (two, (Some(Value::UnsignedInt(0)), Some(None))),
            ])
        );
        Ok(())
    }
}
