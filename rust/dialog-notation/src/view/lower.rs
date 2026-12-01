//! A view lowered to the engine's nested folds, one per chain
//! (`design/views/plan.md`, (A)).
//!
//! Each chain of a view ([`Places::chains`]) is a line of levels, its
//! repeats from the root down: the levels it shares with the chain it
//! hangs from, then its own. A level is one fold of the chain's nested
//! fold. Its rows are grouped by the keys of its own place and every
//! place above it. Its holes are the least value of each hole field in
//! the group, which is the one value where a key tells a row apart, and
//! it collects the projection of the level below. Two chains that share
//! levels fold those levels once each: the engine shares no prefix.
//!
//! A fold's depth is its type, so a line is built by [`nest`] into one of
//! [`DEPTH`] concrete types and a deeper view is refused with
//! [`LowerError::Deep`]. The cap is temporary: it goes when the engine
//! has a level type whose depth is set at run time, and `nest` is then
//! the one function to replace.

use dialog_corpus::Value;
use dialog_query::constraint::Equality;
use dialog_query::query::PremiseQuery;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::{
    Application, Constraint, Fold, MapPattern, Pattern, Premise, Proposition, Term, TypeError,
};
use thiserror::Error;

use super::mount::Chain;
use super::places::{PlaceError, Places};
use super::plan::Plan;
use crate::{Error, data};

/// The deepest line [`nest`] builds: the number of fold types it knows.
pub const DEPTH: usize = 4;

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
    /// A chain is deeper than [`nest`] builds.
    #[error(
        "the view {view} has a chain of {depth} levels, and a view is kept for at most {cap} \
         until the engine takes a depth set at run time"
    )]
    Deep {
        /// The view.
        view: String,
        /// How many levels the chain has.
        depth: usize,
        /// The most [`nest`] builds, [`DEPTH`].
        cap: usize,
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
    format!("[column]{name}")
}

/// The query of the rows of `layer` of `plan`, for `entity` where it is
/// given: the premises of the layer, and each of its columns bound under
/// its [`column`] name. A layer of one read is that read; a layer of more
/// is a rule, which binds the columns under names of its own and reports
/// them as one record, which a fold cannot group by, so the record's
/// pattern among its premises says which of its variables each column
/// is. A column the premises do not bind is refused.
pub fn level_query(
    plan: &Plan,
    layer: usize,
    entity: Option<&Value>,
) -> Result<PremiseQuery, Error> {
    let query = plan.query(layer, entity)?;
    if let Some(formula) = query.asks() {
        return Err(Error::Unsupported(format!(
            "layer {layer} of the view {} asks ({formula} …), a formula of the notation's, which \
             a level of a fold does not ask yet",
            plan.name
        )));
    }
    let columns = plan.columns(layer, entity.is_some())?;
    // Each column's variable in the premises, and the premises.
    // The entity a row is about, which the engine restricts a change to:
    // a rule's head entity, `this`, or the one read's.
    let about = match &query.rule {
        Some(_) => Some("this".to_string()),
        None => query
            .select
            .terms
            .get("this")
            .and_then(|term| term.name().map(str::to_string)),
    };
    let (premises, bound): (Vec<Premise>, Vec<Option<String>>) = match &query.rule {
        // A layer of one read is that read, selected: its variables are
        // the view's, each as the read names it, `?name`.
        None => {
            let read = query.select.binds().unwrap_or_default();
            let bound = columns
                .iter()
                .map(|name| {
                    let named = format!("?{name}");
                    read.contains(&named.as_str()).then_some(named)
                })
                .collect();
            (
                vec![Premise::Assert(Proposition::Concept(query.select.clone()))],
                bound,
            )
        }
        // A rule reports its row as one record, `{c0 ?a c1 ?b …}`, each
        // `cN` its own variable for the column at N.
        Some(rule) => {
            // Only the record of exactly the layer's columns, bound to
            // the rule's own `c0`: any other shape, or two of them, is
            // refused, never guessed at.
            let mut wanted: Vec<Value> = (0..columns.len())
                .map(|at| data::text(format!("c{at}")))
                .collect();
            wanted.sort_by_key(|key| format!("{key:?}"));
            let records: Vec<&MapPattern> = rule
                .analysis()
                .premises()
                .filter_map(|premise| match premise {
                    Premise::Assert(Proposition::Constraint(Constraint::Equality(Equality {
                        this: Pattern::Map(map),
                        is: Pattern::Term(is),
                    }))) if is.name() == Some("c0") => {
                        let mut held: Vec<Value> =
                            map.entries().iter().map(|(key, _)| key.clone()).collect();
                        held.sort_by_key(|key| format!("{key:?}"));
                        (held == wanted).then_some(map)
                    }
                    _ => None,
                })
                .collect();
            let record = match records.as_slice() {
                [one] => Some((*one).clone()),
                [] if columns.is_empty() => None,
                found => {
                    return Err(Error::Refused(format!(
                        "layer {layer} of the view {} reports its row as {} records of its \
                         columns, where a level reads one",
                        plan.name,
                        found.len()
                    )));
                }
            };
            let bound = (0..columns.len())
                .map(|at| {
                    record.as_ref().and_then(|map| {
                        map.entries()
                            .iter()
                            .find_map(|(key, pattern)| match pattern {
                                Pattern::Term(term) if *key == data::text(format!("c{at}")) => {
                                    term.name().map(str::to_string)
                                }
                                _ => None,
                            })
                    })
                })
                .collect();
            (rule.analysis().premises().cloned().collect(), bound)
        }
    };
    let mut premises = premises;
    let mut selected = Vec::new();
    for ((at, name), bound) in columns.iter().enumerate().zip(bound) {
        let Some(bound) = bound else {
            return Err(Error::Refused(format!(
                "layer {layer} of the view {} reports no column {at}, ?{name}",
                plan.name
            )));
        };
        premises.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality {
                this: Pattern::Term(Term::var(column(name))),
                is: Pattern::Term(Term::var(bound)),
            }),
        )));
        selected.push(column(name));
    }
    // The entity given is a column no premise binds, as it is a constant
    // in them: a level groups by it all the same.
    if let Some(value) = entity
        && !plan.entity.is_empty()
        && plan.layers[layer].row.contains(&plan.entity)
    {
        premises.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality {
                this: Pattern::Term(Term::var(column(&plan.entity))),
                is: Pattern::Term(Term::Constant(value.clone())),
            }),
        )));
        selected.push(column(&plan.entity));
    }
    let refused =
        |error| Error::Refused(format!("layer {layer} of the view {}: {error}", plan.name));
    let query = PremiseQuery::new(premises, selected).map_err(refused)?;
    // Named, a change is maintained for the entities it reaches. A query
    // whose premises bind no such variable, the entity given as a
    // constant, stays unnamed and is evaluated again whole on a change:
    // slower, never other rows.
    Ok(match about {
        Some(about) => query.clone().this(about).unwrap_or(query),
        None => query,
    })
}

/// The fields a level at `depth` of `levels` groups by: the keys of its
/// place and of every place above it, each once, by their [`column`]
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
/// [`grouped`], each hole that is no grouping field its least value, and
/// the projections of the level below collected, where there is one.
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
                Aggregator::Min,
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

/// A fold of one level over `I`, its rows' query `Q`.
pub type Over<Q, I> = Fold<Q, I>;
/// Two levels.
pub type Two<Q> = Over<Q, Over<Q, Q>>;
/// Three levels.
pub type Three<Q> = Over<Q, Two<Q>>;
/// Four levels.
pub type Four<Q> = Over<Q, Three<Q>>;

/// A chain's nested fold, by its depth.
#[derive(Clone, Debug)]
pub enum Nested<Q> {
    /// One level.
    One(Fold<Q, Q>),
    /// Two levels.
    Two(Two<Q>),
    /// Three levels.
    Three(Three<Q>),
    /// Four levels.
    Four(Four<Q>),
}

impl<Q> Nested<Q> {
    /// How many levels it folds.
    pub fn depth(&self) -> usize {
        match self {
            Nested::One(_) => 1,
            Nested::Two(_) => 2,
            Nested::Three(_) => 3,
            Nested::Four(_) => 4,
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
/// first, and is as long as `levels`. A chain deeper than [`DEPTH`] is
/// refused. The one function to replace when the engine takes a depth
/// set at run time.
pub fn nest<Q: Application + Clone>(
    view: &str,
    levels: &[Level],
    queries: &[Q],
) -> Result<Nested<Q>, LowerError> {
    let depth = levels.len().min(queries.len());
    let at = |depth: usize| queries[depth].clone();
    let leaf = |depth: usize| level(view, levels, depth, at(depth), at(depth));
    Ok(match depth {
        0 => {
            return Err(LowerError::Empty {
                view: view.to_string(),
            });
        }
        1 => Nested::One(leaf(0)?),
        2 => Nested::Two(level(view, levels, 0, at(0), leaf(1)?)?),
        3 => Nested::Three(level(
            view,
            levels,
            0,
            at(0),
            level(view, levels, 1, at(1), leaf(2)?)?,
        )?),
        4 => Nested::Four(level(
            view,
            levels,
            0,
            at(0),
            level(
                view,
                levels,
                1,
                at(1),
                level(view, levels, 2, at(2), leaf(3)?)?,
            )?,
        )?),
        depth => {
            return Err(LowerError::Deep {
                view: view.to_string(),
                depth,
                cap: DEPTH,
            });
        }
    })
}
