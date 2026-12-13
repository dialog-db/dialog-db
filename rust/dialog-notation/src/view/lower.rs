//! A view lowered to the engine's nested folds, one per chain
//! (`design/views/plan.md`, (A)).
//!
//! Each chain of a view ([`Places::chains`]) is a line of levels, its
//! repeats from the root down: the levels it shares with the chain it
//! hangs from, then its own. A level is one fold of the chain's nested
//! fold. Its rows are grouped by the keys of its own place and every
//! place above it. Each of its holes is the distinct values it holds in
//! the group, which is one value where a key tells a row apart; where
//! data leaves several, the least is shown (`leveled`). It collects the
//! projection of the level below. Two chains that share
//! levels fold those levels once each: the engine shares no prefix.
//!
//! A line of any depth is built by [`nest`]: one level is a [`Fold`] of
//! its rows' query over itself, and a deeper line a fold over a [`Deep`],
//! the engine's nested fold whose depth is set at run time.

use std::collections::BTreeSet;

use dialog_corpus::Value;
use dialog_query::constraint::Equality;
use dialog_query::query::Deep;
use dialog_query::query::PremiseQuery;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::{
    Application, Constraint, Fold, MapPattern, Pattern, Premise, Proposition, Term, TypeError,
};
use thiserror::Error;

use super::mount::Chain;
#[cfg(feature = "markup")]
use super::places::{PlaceError, Places};
use super::plan::{Layered, Plan, column_variable};
use super::shape::ShapeError;
use crate::{Error, data};

/// A hole of a level's row: its field, the place of the element it
/// lands in, and how many places below the row's own that element is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hole {
    /// The variable the hole shows.
    pub field: String,
    /// The place of the element it lands in.
    pub place: usize,
    /// How many places below the row's own that element is.
    pub below: usize,
}

/// A level of a chain's line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Level {
    /// The repeating place whose instances are its rows.
    pub place: usize,
    /// The layer the place's instances come from.
    pub layer: usize,
    /// The fields that tell its rows apart under one row of the level
    /// above.
    pub key: Vec<String>,
    /// Its holes.
    pub holes: Vec<Hole>,
}

/// A chain and its levels from the root down: the ones it shares with
/// its parent first, then its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Line {
    /// The chain.
    pub chain: Chain,
    /// Its levels.
    pub levels: Vec<Level>,
}

/// Why a view is not lowered.
#[derive(Debug, Error)]
pub enum LowerError {
    /// A chain's levels and the queries of their rows differ in number: a
    /// caller's bug, never truncated.
    #[error("the view {view} has {levels} levels and was given {queries} queries of their rows")]
    Mismatched {
        /// The view.
        view: String,
        /// How many levels.
        levels: usize,
        /// How many queries.
        queries: usize,
    },
    /// A chain with no level.
    #[error("the view {view} has a chain with no level")]
    Empty {
        /// The view.
        view: String,
    },
    /// A view that shows a count, which is kept by a fold of its own and
    /// is no level yet.
    #[error("the view {view} shows a count, which is no level of a fold yet")]
    Counted {
        /// The view.
        view: String,
    },
    /// What a chain holds did not take a broadcast of its own producer.
    #[error("a chain's rows did not take its own broadcast: {0}")]
    Held(String),
    /// A level's projection was refused by Dialog-DB.
    #[error(transparent)]
    Fold(#[from] TypeError),
    /// A level's projection is no map.
    #[error("the projection of a level of {view}: {error}")]
    Projection {
        /// The view.
        view: String,
        /// Why.
        error: String,
    },
}

/// The lines of a view's chains.
#[cfg(feature = "markup")]
pub fn lines(plan: &Plan) -> Result<Vec<Line>, PlaceError> {
    let places = Places::of(plan)?;
    let mut lines: Vec<Line> = Vec::new();
    for chain in places.chains() {
        let mut levels: Vec<Level> = match &chain.parent {
            None => Vec::new(),
            Some(parent) => lines
                .iter()
                .find(|line| &line.chain.id == parent)
                .map(|line| line.levels[..chain.shared.min(line.levels.len())].to_vec())
                .unwrap_or_default(),
        };
        let mut depth = chain.shared;
        while let Some(repeat) = places.get(&chain.id, depth) {
            let place = &plan.elements[repeat.place];
            let holes = repeat
                .holes
                .iter()
                .map(|hole| {
                    let mut path = place.path.clone();
                    path.extend(&hole.element);
                    let at = plan
                        .elements
                        .iter()
                        .position(|other| other.path == path)
                        .ok_or(PlaceError::Unplaced {
                            place: repeat.place,
                            path,
                        })?;
                    Ok(Hole {
                        field: hole.field.clone(),
                        place: at,
                        below: hole.element.len(),
                    })
                })
                .collect::<Result<_, PlaceError>>()?;
            levels.push(Level {
                place: repeat.place,
                layer: place.layer,
                key: place.key.clone(),
                holes,
            });
            depth += 1;
        }
        lines.push(Line {
            chain: chain.clone(),
            levels,
        });
    }
    Ok(lines)
}

/// A chain lowered for its level subscription: its line, whether its
/// root stands once above the fold (a root of no condition), and the
/// query of the rows of each level the fold keeps, the root's first
/// unless it stands once.
#[derive(Clone, Debug)]
pub struct Lowered {
    /// The chain and its levels.
    pub line: Line,
    /// Whether its root stands once, above the fold.
    pub once: bool,
    /// The query of each folded level's rows.
    pub queries: Vec<PremiseQuery>,
}

impl Lowered {
    /// Each of `lines` lowered over the queries `layered` makes, for
    /// `entity` where it is given: a root of no condition stands once,
    /// and every other level is folded by its keyed query
    /// ([`keyed_level_query`]).
    pub fn all(
        layered: Layered<'_>,
        lines: Vec<Line>,
        entity: Option<&Value>,
    ) -> Result<Vec<Self>, crate::Error> {
        lines
            .into_iter()
            .map(|line| {
                let once = line.levels.first().is_some_and(|root| {
                    layered
                        .layers
                        .get(root.layer)
                        .is_some_and(|layer| layer.conditions.is_empty())
                });
                let folded = &line.levels[usize::from(once)..];
                let queries = (0..folded.len())
                    .map(|depth| keyed_level_query(layered, folded, depth, entity))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Self {
                    line,
                    once,
                    queries,
                })
            })
            .collect()
    }
}

/// The field a level's projection is bound to, which the level above
/// collects.
pub fn projected(depth: usize) -> String {
    format!("[level-{depth}]")
}

/// The field a level collects the projections of the level below into.
pub fn collected(depth: usize) -> String {
    format!("[level-{}-rows]", depth + 1)
}

/// The name a level's query binds the variable `name` of the view under,
/// which no author writes: every level of a chain binds a key of a place
/// above it under one name, whatever its own rule calls it.
pub fn column(name: &str) -> String {
    format!("?{}", column_variable(name))
}

/// The query of the rows of `layer` of `plan`, for `entity` where it is
/// given: the premises the layer's query compiled to
/// (`Query::premised`), and each of its columns
/// bound under its [`column()`] name, from the variable the premises bind
/// it as. A column they do not bind is refused.
pub fn level_query(
    plan: &Plan,
    layer: usize,
    entity: Option<&Value>,
) -> Result<PremiseQuery, Error> {
    keyed_query(plan.layered(), layer, entity, &BTreeSet::new())
}

/// The query of the rows of the level at `depth` of `levels`, as
/// [`level_query`] gives its layer's, but holding only the rows that bind
/// every key of its place and of the places above it. A key only an
/// optional field binds is absent from a row of an instance that is not
/// drawn: an element that mentions an optional field is drawn once where
/// it has a value and not at all where it has none, as one that mentions
/// a field of cardinality many is drawn once per value.
pub fn keyed_level_query(
    plan: Layered<'_>,
    levels: &[Level],
    depth: usize,
    entity: Option<&Value>,
) -> Result<PremiseQuery, Error> {
    let level = levels.get(depth).ok_or_else(|| {
        Error::Refused(format!(
            "a line of {} levels of the view {} has no level {depth}",
            levels.len(),
            plan.name
        ))
    })?;
    let keyed: BTreeSet<String> = levels[..=depth]
        .iter()
        .flat_map(|level| level.key.iter().cloned())
        .collect();
    keyed_query(plan, level.layer, entity, &keyed)
}

fn keyed_query(
    plan: Layered<'_>,
    layer: usize,
    entity: Option<&Value>,
    keyed: &BTreeSet<String>,
) -> Result<PremiseQuery, Error> {
    let query = plan.query_keyed(layer, entity, keyed)?;
    if let Some(formula) = query.asks() {
        // A rule's premise asks only the engine's formulas, which the
        // check refuses before a shape is laid out; one that reached here
        // is not taken.
        return Err(ShapeError::Unlowered(format!(
            "({formula} …) is a formula of the notation's, which a level does not ask"
        ))
        .into());
    }
    let columns = plan.columns(layer, entity.is_some())?;
    // The premises, the variable each of the form's is bound as, and the
    // one the entity is, which the engine restricts a change to.
    let (mut premises, variables, about) = query.premised();
    let optional = plan.optional(layer);
    let mut selected = Vec::new();
    for name in &columns {
        // An optional column is bound under its column's name already
        // (`Plan::query`): selected as it is, absent where it is. One the
        // level is keyed by is not, and is selected by an equality below.
        if optional.contains(name)
            && variables.get(&column_variable(name)).map(String::as_str)
                == Some(column(name).as_str())
        {
            selected.push(column(name));
            continue;
        }
        let Some(bound) = variables.get(name) else {
            return Err(ShapeError::Unbound(name.clone()).into());
        };
        premises.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality {
                this: Pattern::Term(Term::var(column(name))),
                is: Pattern::Term(Term::var(bound.clone())),
            }),
        )));
        selected.push(column(name));
    }
    // The entity given is a column no premise binds, as it is a constant
    // in them: a level groups by it all the same.
    if let Some(value) = entity
        && !plan.entity.is_empty()
        && plan.layers[layer]
            .row
            .iter()
            .any(|name| name == plan.entity)
    {
        premises.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality {
                this: Pattern::Term(Term::var(column(plan.entity))),
                is: Pattern::Term(Term::Constant(value.clone())),
            }),
        )));
        selected.push(column(plan.entity));
    }
    let refused =
        |error| Error::Refused(format!("layer {layer} of the view {}: {error}", plan.name));
    let query = PremiseQuery::new(premises, selected).map_err(refused)?;
    // Named, a change is maintained for the entities it reaches. A query
    // whose entity is a constant, the one given, names none and is
    // evaluated again whole on a change: slower, never other rows.
    match about {
        Some(about) => query.this(about).map_err(refused),
        None => Ok(query),
    }
}

/// The fields a level at `depth` of `levels` groups by: the keys of its
/// place and of every place above it, each once, by their [`column()`]
/// names.
pub fn grouped(levels: &[Level], depth: usize) -> Vec<String> {
    let mut fields: Vec<String> = Vec::new();
    for level in &levels[..=depth.min(levels.len().saturating_sub(1))] {
        for field in level.key.iter().map(|field| column(field)) {
            if !fields.contains(&field) {
                fields.push(field);
            }
        }
    }
    fields
}

/// What the level at `depth` of `levels` folds with: grouped by
/// [`grouped`], each hole that is no grouping field the distinct values
/// it holds in the group, and the projections of the level below
/// collected, where there is one. A row's key leaves a hole one value;
/// where data leaves several, the driver shows the least of them.
pub fn reduce(levels: &[Level], depth: usize) -> Reduce {
    let groups = grouped(levels, depth);
    let mut entries: Vec<ReduceEntry> = Vec::new();
    for hole in levels
        .get(depth)
        .map(|level| &level.holes[..])
        .unwrap_or(&[])
    {
        let field = column(&hole.field);
        if !groups.contains(&field) && !entries.iter().any(|held| held.field == field) {
            entries.push(ReduceEntry::new(
                field.clone(),
                Aggregator::Distinct,
                Term::var(field),
            ));
        }
    }
    if depth + 1 < levels.len() {
        entries.push(ReduceEntry::new(
            collected(depth),
            Aggregator::Distinct,
            Term::var(projected(depth + 1)),
        ));
    }
    Reduce::new(groups, entries)
}

/// The projection of the level at `depth`, which the level above
/// collects: its own key, its holes and what it collects, as a map by
/// field.
pub fn projection(levels: &[Level], depth: usize) -> Result<MapPattern, String> {
    let reduce = reduce(levels, depth);
    let own: Vec<String> = levels
        .get(depth)
        .map(|level| level.key.iter().map(|field| column(field)).collect())
        .unwrap_or_default();
    let mut fields: Vec<String> = Vec::new();
    for field in own
        .iter()
        .chain(reduce.entries.iter().map(|entry| &entry.field))
    {
        if !fields.contains(field) {
            fields.push(field.clone());
        }
    }
    MapPattern::new(
        fields
            .into_iter()
            .map(|field| (data::text(&field), Pattern::from(Term::var(field)))),
    )
    .map_err(|error| error.to_string())
}

/// A chain's nested fold: one level, or a level over the levels below
/// it, to any depth.
#[derive(Clone, Debug)]
pub enum Nested<Q> {
    /// One level.
    One(Fold<Q, Q>),
    /// A level over the levels below it.
    Deep(Fold<Q, Deep<Q>>),
}

impl<Q> Nested<Q> {
    /// How many levels it folds.
    pub fn depth(&self) -> usize {
        match self {
            Nested::One(_) => 1,
            Nested::Deep(fold) => 1 + fold.inputs().depth(),
        }
    }
}

/// The level at `depth` of `levels`, folding `inputs` under the rows of
/// `groups`; every level but the root projected for the level above.
fn level<Q: Application, I>(
    view: &str,
    levels: &[Level],
    depth: usize,
    groups: Q,
    inputs: I,
) -> Result<Fold<Q, I>, LowerError> {
    let fold = Fold::new(groups, inputs, reduce(levels, depth));
    if depth == 0 {
        return Ok(fold);
    }
    let pattern = projection(levels, depth).map_err(|error| LowerError::Projection {
        view: view.to_string(),
        error,
    })?;
    Ok(fold.with_projection(projected(depth), pattern)?)
}

/// A chain's nested fold: `queries` gives each level's rows, the root's
/// first, and is as long as `levels`, of any depth.
pub fn nest<Q: Application + Clone>(
    view: &str,
    levels: &[Level],
    queries: &[Q],
) -> Result<Nested<Q>, LowerError> {
    if levels.len() != queries.len() {
        return Err(LowerError::Mismatched {
            view: view.to_string(),
            levels: levels.len(),
            queries: queries.len(),
        });
    }
    let at = |depth: usize| queries[depth].clone();
    let Some(last) = levels.len().checked_sub(1) else {
        return Err(LowerError::Empty {
            view: view.to_string(),
        });
    };
    let leaf = level(view, levels, last, at(last), at(last))?;
    if last == 0 {
        return Ok(Nested::One(leaf));
    }
    // From the innermost level out: each a fold over the ones below.
    let mut below = Deep::One(leaf);
    for depth in (1..last).rev() {
        below = Deep::More(Box::new(level(view, levels, depth, at(depth), below)?));
    }
    Ok(Nested::Deep(level(view, levels, 0, at(0), below)?))
}
