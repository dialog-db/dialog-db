//! A structured result and its static shape, laid out as levels
//! (`design/views/differential-subscriptions.md`).
//!
//! A rule whose head's value is a literal with holes and repeats,
//!
//! ```clj
//! (rule (?b :app.board/view {:name  ?bn
//!                            :lists (... {:name ?ln} key: ?l by: ?ln)})
//!   (?b :board/name ?bn)
//!   (?l :list/board ?b) (?l :list/name ?ln))
//! ```
//!
//! has a value that changes as its shape says: a hole is replaced whole,
//! a record field by field, a tuple position by position, and a repeat,
//! `(... ROW key: ?k by: ?o)`, row by row. The value is a tree of
//! **parts**: the root, one per subject, and a repeat under it, each a
//! level of the engine's leveled subscriptions ([`super::leveled`]),
//! whose rows are told apart by its key. The premises a part reads are
//! the ones only its row names, found transitively as `syntax/repeat`
//! finds those of a view's one repeat: a premise belongs to the
//! innermost part whose row is the first to name one of its variables.
//!
//! A part's rows stand in the order of `by:` and then of their key. A
//! row is told apart by `key:`, or else by every variable the part
//! ranges over. Until order is kept apart from identity, the order
//! value is part of a row's key: a change of `by:` alone removes the row
//! and adds it again where it now stands.
//!
//! [`ValueHost`] folds the edits a [`Mount`](super::mount::Mount) makes
//! of a shape's frames into the value, which the conformance test
//! compares with what is expected of the rule.

use std::collections::{BTreeMap, BTreeSet};

#[cfg(feature = "repository")]
use dialog_corpus::Value;
use thiserror::Error;

#[cfg(feature = "repository")]
use super::lower::{Hole, Level, Line};
use super::mount::{Chain, Edit, Holes, Path, RowKey};
use super::plan::{Condition, Layer, Layered, Why};
use crate::Error;
use crate::syntax::{Parameters, Syntax};

/// The static shape of a value, as its rule's text spells it.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    /// A constant, or anything else written whole that holds no hole.
    Literal(Syntax),
    /// A variable: the value it is bound to, replaced whole.
    Hole(String),
    /// A record, changed field by field.
    Record(Vec<(Syntax, Shape)>),
    /// A tuple, changed position by position. A repeat in it is spliced
    /// in its place.
    Tuple(Vec<Shape>),
    /// An application, `(:todo/check! {:item ?t})`: its operator and its
    /// parts.
    Apply(Box<Syntax>, Vec<Shape>, BTreeMap<String, Shape>),
    /// A repeat, by its part's index among the shape's parts.
    Repeat(usize),
}

/// A part of a shape: the root, or a repeat.
#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    /// The shape of one row. The root's is the whole value.
    pub row: Shape,
    /// The part whose rows this part's stand in; `None` for the root.
    pub parent: Option<usize>,
    /// The repeats in its row, in the order the row writes them.
    pub children: Vec<usize>,
    /// The variables `key:` names, empty where it names none.
    pub key: Vec<String>,
    /// The variables `by:` names, empty where it names none.
    pub by: Vec<String>,
    /// What tells its rows apart and orders them, as a row's key: the
    /// order first, then the identity.
    pub identity: Vec<String>,
    /// The variables its row shows, outside the repeats in it.
    pub holes: Vec<String>,
    /// The premises it reads itself: none of a part above or below it.
    pub premises: Vec<Syntax>,
}

/// A rule's value whose shape is structured, laid out as levels.
#[derive(Clone, Debug, PartialEq)]
pub struct Shaped {
    /// The rule's relation, which names its chains.
    pub name: String,
    /// The variable of the subject of the rule's head, empty where the
    /// subject is a constant.
    pub entity: String,
    /// The parts, the root first.
    pub parts: Vec<Part>,
    /// One layer per part, the conditions of its level's query.
    layers: Vec<Layer>,
    /// The chains, each the parts down one line, as the mount takes
    /// them.
    chains: Vec<(Chain, Vec<usize>)>,
}

/// A shape that cannot be laid out as levels.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ShapeError {
    /// A repeat says what it repeats wrongly.
    #[error("{0}: a repeat holds the row it repeats, `(... {{:title ?t}} key: ?t by: ?t)`")]
    Malformed(String),
    /// A repeat no premise but its row names.
    #[error("{0} repeats once per row, and no premise but the value's names what it holds")]
    Unread(String),
    /// A premise that two repeats beside each other read.
    #[error("{premise} reads the rows of two repeats beside each other")]
    Crossed {
        /// The premise.
        premise: String,
    },
    /// A variable that a repeat's premises and the premises outside it
    /// both read, and that neither shows.
    #[error(
        "{repeat} and the value outside it both read ?{variable}, through premises that \
         range over the repeat's rows: bind ?{variable} outside the repeat by premises of its \
         own, or read it inside the repeat alone"
    )]
    Shared {
        /// The repeat.
        repeat: String,
        /// The variable.
        variable: String,
    },
    /// A hole of the root that no premise of it binds.
    #[error("the value shows ?{0}, which no premise outside its repeats binds")]
    Unbound(String),
}

impl From<ShapeError> for Error {
    fn from(error: ShapeError) -> Self {
        match error {
            ShapeError::Shared { .. } | ShapeError::Crossed { .. } => {
                Error::Unsupported(error.to_string())
            }
            _ => Error::Refused(error.to_string()),
        }
    }
}

/// Whether `tree` is a repeat, `(... X …)`.
fn is_repeat(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Application(operator, _)
        if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST))
}

/// Whether `tree` holds a repeat anywhere.
pub fn repeats(tree: &Syntax) -> bool {
    match tree {
        _ if is_repeat(tree) => true,
        Syntax::Application(operator, operand) => {
            repeats(operator)
                || operand.items.iter().any(repeats)
                || operand.terms.values().any(repeats)
        }
        Syntax::Tuple(items) => items.iter().any(repeats),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| repeats(key) || repeats(value)),
        _ => false,
    }
}

/// The variables of `tree`, each once, in the order written.
fn names(tree: &Syntax) -> Vec<String> {
    let mut found = Vec::new();
    tree.variables(&mut found);
    let mut seen = BTreeSet::new();
    found.retain(|name| seen.insert(name.clone()));
    found
}

/// The variables a `key:` or `by:` names: one, or a tuple of them.
fn named(tree: Option<&Syntax>, repeat: &Syntax) -> Result<Vec<String>, ShapeError> {
    match tree {
        None => Ok(Vec::new()),
        Some(Syntax::Variable(name)) => Ok(vec![name.clone()]),
        Some(Syntax::Tuple(items)) => items
            .iter()
            .map(|item| match item {
                Syntax::Variable(name) => Ok(name.clone()),
                _ => Err(ShapeError::Malformed(repeat.to_string())),
            })
            .collect(),
        Some(_) => Err(ShapeError::Malformed(repeat.to_string())),
    }
}

/// The parts of a shape as they are read, before premises are given out.
struct Reading {
    parts: Vec<Part>,
    /// Each part's row as written, its repeats in it.
    written: Vec<Syntax>,
}

impl Reading {
    /// `tree` read as the shape of a row of part `at`.
    fn shape(&mut self, tree: &Syntax, at: usize) -> Result<Shape, ShapeError> {
        Ok(match tree {
            _ if is_repeat(tree) => {
                let operand = tree.operand().expect("a repeat is an application");
                let [row] = operand.items.as_slice() else {
                    return Err(ShapeError::Malformed(tree.to_string()));
                };
                if operand
                    .terms
                    .keys()
                    .any(|term| term != "key" && term != "by")
                {
                    return Err(ShapeError::Malformed(tree.to_string()));
                }
                let index = self.parts.len();
                self.parts.push(Part {
                    row: Shape::Literal(Syntax::Blank),
                    parent: Some(at),
                    children: Vec::new(),
                    key: named(operand.terms.get("key"), tree)?,
                    by: named(operand.terms.get("by"), tree)?,
                    identity: Vec::new(),
                    holes: Vec::new(),
                    premises: Vec::new(),
                });
                self.written.push(tree.clone());
                self.parts[at].children.push(index);
                let shape = self.shape(row, index)?;
                self.parts[index].row = shape;
                Shape::Repeat(index)
            }
            Syntax::Variable(name) => Shape::Hole(name.clone()),
            Syntax::Map(entries) => Shape::Record(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.shape(value, at)?)))
                    .collect::<Result<_, ShapeError>>()?,
            ),
            Syntax::Tuple(items) => Shape::Tuple(
                items
                    .iter()
                    .map(|item| self.shape(item, at))
                    .collect::<Result<_, _>>()?,
            ),
            Syntax::Application(operator, operand) if !names(tree).is_empty() => Shape::Apply(
                operator.clone(),
                operand
                    .items
                    .iter()
                    .map(|item| self.shape(item, at))
                    .collect::<Result<_, _>>()?,
                operand
                    .terms
                    .iter()
                    .map(|(term, value)| Ok((term.clone(), self.shape(value, at)?)))
                    .collect::<Result<_, ShapeError>>()?,
            ),
            other => Shape::Literal(other.clone()),
        })
    }
}

/// The variables a shape shows, outside the repeats in it.
fn shown(shape: &Shape, into: &mut Vec<String>) {
    match shape {
        Shape::Hole(name) if !into.contains(name) => into.push(name.clone()),
        Shape::Hole(_) | Shape::Literal(_) | Shape::Repeat(_) => {}
        Shape::Record(entries) => entries.iter().for_each(|(_, value)| shown(value, into)),
        Shape::Tuple(items) => items.iter().for_each(|item| shown(item, into)),
        Shape::Apply(_, items, terms) => {
            items.iter().for_each(|item| shown(item, into));
            terms.values().for_each(|term| shown(term, into));
        }
    }
}

impl Shaped {
    /// The rule `name` of `subject` whose value is `value`, over
    /// `premises`, each as the engine reads one.
    pub fn new(
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        premises: Vec<Syntax>,
    ) -> Result<Self, ShapeError> {
        let entity = match subject {
            Syntax::Variable(name) => name.clone(),
            _ => String::new(),
        };
        let mut reading = Reading {
            parts: vec![Part {
                row: Shape::Literal(Syntax::Blank),
                parent: None,
                children: Vec::new(),
                key: Vec::new(),
                by: Vec::new(),
                identity: Vec::new(),
                holes: Vec::new(),
                premises: Vec::new(),
            }],
            written: vec![value.clone()],
        };
        let root = reading.shape(value, 0)?;
        reading.parts[0].row = root;
        let mut parts = reading.parts;
        for part in &mut parts {
            shown(&part.row.clone(), &mut part.holes);
        }
        let outside: BTreeSet<String> = names(subject).into_iter().collect();
        give(&mut parts, &reading.written, 0, &outside, premises)?;
        // The root is one per subject.
        parts[0].identity = match entity.is_empty() {
            true => Vec::new(),
            false => vec![entity.clone()],
        };
        let mut layers = Vec::new();
        for index in 0..parts.len() {
            let mut line = vec![index];
            while let Some(parent) = parts[*line.last().expect("a line")].parent {
                line.push(parent);
            }
            line.reverse();
            let mut conditions = Vec::new();
            let mut row = Vec::new();
            for (depth, at) in line.iter().enumerate() {
                let why = match depth + 1 == line.len() {
                    true => Why::Required,
                    false => Why::Joined,
                };
                conditions.extend(parts[*at].premises.iter().map(|premise| Condition {
                    premise: premise.clone(),
                    why: why.clone(),
                }));
                for name in &parts[*at].identity {
                    if !row.contains(name) {
                        row.push(name.clone());
                    }
                }
            }
            for name in &parts[index].holes {
                if !row.contains(name) {
                    row.push(name.clone());
                }
            }
            layers.push(Layer {
                element: index,
                conditions,
                row,
            });
        }
        if layers[0].conditions.is_empty()
            && let Some(hole) = parts[0].holes.iter().find(|hole| **hole != entity)
        {
            return Err(ShapeError::Unbound(hole.clone()));
        }
        let mut chains = Vec::new();
        lay(name, &parts, vec![0], None, &mut chains);
        Ok(Self {
            name: name.to_string(),
            entity,
            parts,
            layers,
            chains,
        })
    }

    /// What the queries of its levels are made of.
    pub fn layered(&self) -> Layered<'_> {
        Layered {
            name: &self.name,
            entity: &self.entity,
            layers: &self.layers,
        }
    }

    /// Its chains, as [`Mount::new`](super::mount::Mount::new) takes them.
    pub fn chains(&self) -> Vec<Chain> {
        self.chains.iter().map(|(chain, _)| chain.clone()).collect()
    }

    /// Each chain and its levels from the root down.
    #[cfg(feature = "repository")]
    pub fn lines(&self) -> Vec<Line> {
        self.chains
            .iter()
            .map(|(chain, line)| Line {
                chain: chain.clone(),
                levels: line
                    .iter()
                    .map(|at| Level {
                        place: *at,
                        layer: *at,
                        key: self.parts[*at].identity.clone(),
                        holes: self.parts[*at]
                            .holes
                            .iter()
                            .map(|field| Hole {
                                field: field.clone(),
                                place: *at,
                                below: 0,
                            })
                            .collect(),
                    })
                    .collect(),
            })
            .collect()
    }

    /// Its chains kept over `live`, for `entity` where it is given.
    #[cfg(feature = "repository")]
    pub fn leveled(
        &self,
        live: &crate::live::Live,
        entity: Option<&Value>,
    ) -> Result<super::leveled::Leveled, crate::live::LiveError> {
        let lowered = super::leveled::Lowered::all(self.layered(), self.lines(), entity)?;
        super::leveled::Leveled::over(live, &self.name, lowered)
    }

    /// A host that folds the edits of its mount into its value.
    pub fn host(&self) -> ValueHost {
        ValueHost {
            parts: self.parts.clone(),
            lines: self.chains.iter().map(|(_, line)| line.clone()).collect(),
            root: None,
        }
    }
}

/// Give out `pool` among part `at` and the parts below it: each repeat
/// in its row takes the premises that name its own variables, the ones
/// no part above names, and every premise that names a variable one of
/// those binds; the rest are `at`'s own. `outside` is what the parts
/// above it name.
fn give(
    parts: &mut [Part],
    written: &[Syntax],
    at: usize,
    outside: &BTreeSet<String>,
    pool: Vec<Syntax>,
) -> Result<(), ShapeError> {
    let mut seen: BTreeSet<String> = outside.clone();
    seen.extend(parts[at].holes.iter().cloned());
    seen.extend(parts[at].key.iter().cloned());
    seen.extend(parts[at].by.iter().cloned());
    let mut taken: Vec<Option<usize>> = vec![None; pool.len()];
    let children = parts[at].children.clone();
    let mut owned: Vec<BTreeSet<String>> = Vec::new();
    for child in &children {
        let mut own: BTreeSet<String> = names(&written[*child])
            .into_iter()
            .filter(|name| !seen.contains(name))
            .collect();
        loop {
            let mut grew = false;
            for (index, premise) in pool.iter().enumerate() {
                if taken[index] == Some(*child) {
                    continue;
                }
                let read = names(premise);
                if !read.iter().any(|name| own.contains(name)) {
                    continue;
                }
                if taken[index].is_some() {
                    return Err(ShapeError::Crossed {
                        premise: premise.to_string(),
                    });
                }
                taken[index] = Some(*child);
                grew = true;
                own.extend(read.into_iter().filter(|name| !seen.contains(name)));
            }
            if !grew {
                break;
            }
        }
        if !taken.contains(&Some(*child)) {
            return Err(ShapeError::Unread(written[*child].to_string()));
        }
        owned.push(own);
    }
    let mut mine = Vec::new();
    let mut theirs: BTreeMap<usize, Vec<Syntax>> = BTreeMap::new();
    for (premise, taken) in pool.into_iter().zip(taken) {
        match taken {
            Some(child) => theirs.entry(child).or_default().push(premise),
            None => mine.push(premise),
        }
    }
    // A variable a repeat's premises bind that the premises left here
    // read too would join the two, and a hole of this row that only a
    // repeat's premises bind would be bound once per row of it: each
    // refused, as `syntax/repeat` refuses the first.
    let here: BTreeSet<String> = mine.iter().flat_map(names).collect();
    for (child, own) in children.iter().zip(&owned) {
        let read: BTreeSet<String> = theirs
            .get(child)
            .into_iter()
            .flatten()
            .flat_map(names)
            .collect();
        let shared = own.iter().find(|name| here.contains(*name)).or_else(|| {
            parts[at].holes.iter().find(|hole| {
                !outside.contains(*hole) && !here.contains(*hole) && read.contains(*hole)
            })
        });
        if let Some(variable) = shared {
            return Err(ShapeError::Shared {
                repeat: written[*child].to_string(),
                variable: variable.clone(),
            });
        }
    }
    seen.extend(here);
    parts[at].premises = mine;
    for child in children {
        let premises = theirs.remove(&child).unwrap_or_default();
        // Its rows are told apart by its key, or else by every variable
        // it ranges over: those of its row and its premises that no part
        // above it names.
        let ranged: Vec<String> = {
            let mut ranged = parts[child].holes.clone();
            for premise in &premises {
                for name in names(premise) {
                    if !ranged.contains(&name) {
                        ranged.push(name);
                    }
                }
            }
            ranged.retain(|name| !seen.contains(name));
            ranged
        };
        let key = match parts[child].key.is_empty() {
            true => ranged,
            false => parts[child].key.clone(),
        };
        let mut identity = parts[child].by.clone();
        for name in key {
            if !identity.contains(&name) {
                identity.push(name);
            }
        }
        parts[child].identity = identity;
        give(parts, written, child, &seen, premises)?;
    }
    Ok(())
}

/// Lay the chains from `line`, a chain hanging from `parent` where it
/// is given: it runs down the first repeat of each row, and each other
/// repeat starts a chain of its own that hangs from it.
fn lay(
    name: &str,
    parts: &[Part],
    mut line: Vec<usize>,
    parent: Option<(String, usize)>,
    into: &mut Vec<(Chain, Vec<usize>)>,
) {
    let index = into.len();
    let id = format!("{name}#{index}");
    into.push((
        Chain {
            id: id.clone(),
            parent: parent.as_ref().map(|(chain, _)| chain.clone()),
            shared: parent.as_ref().map_or(0, |(_, shared)| *shared),
        },
        Vec::new(),
    ));
    let mut pending = Vec::new();
    loop {
        let last = *line.last().expect("a line has a part");
        let children = &parts[last].children;
        for child in children.iter().skip(1) {
            let mut branch = line.clone();
            branch.push(*child);
            pending.push((branch, line.len()));
        }
        match children.first() {
            Some(first) => line.push(*first),
            None => break,
        }
    }
    into[index].1 = line;
    for (branch, shared) in pending {
        lay(name, parts, branch, Some((id.clone(), shared)), into);
    }
}

/// A row a [`ValueHost`] holds: its key, its holes, and the rows of each
/// repeat in it, in order.
#[derive(Clone, Debug, PartialEq)]
struct Row {
    key: RowKey,
    holes: Holes,
    repeats: BTreeMap<usize, Vec<Row>>,
}

/// An edit that does not apply to the value held.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum HostError {
    /// A path names a row the host does not hold.
    #[error("no row is held at {0}")]
    Missing(String),
    /// A path names a chain or depth the shape has not.
    #[error("the shape has no repeat at {0}")]
    Unplaced(String),
}

/// A value folded from edits: what a host that applies a subscription's
/// edits to a value holds. Each row's key is kept beside it, as a mount
/// keeps paths beside holes; the value holds none of them.
#[derive(Clone, Debug, PartialEq)]
pub struct ValueHost {
    parts: Vec<Part>,
    lines: Vec<Vec<usize>>,
    root: Option<Row>,
}

impl ValueHost {
    /// The part a step of a path names: its chain's level at its depth.
    fn part(&self, path: &Path, depth: usize) -> Result<usize, HostError> {
        let step = &path[depth];
        self.lines
            .get(step.chain)
            .and_then(|line| line.get(depth))
            .copied()
            .ok_or_else(|| HostError::Unplaced(format!("{path:?}")))
    }

    /// The rows of the repeat a row at `path` stands among, and that
    /// row's part.
    fn siblings(&mut self, path: &Path) -> Result<(&mut Vec<Row>, usize), HostError> {
        let depth = path.len() - 1;
        let part = self.part(path, depth)?;
        let missing = || HostError::Missing(format!("{path:?}"));
        let mut row = self.root.as_mut().ok_or_else(missing)?;
        for (at, step) in path.iter().enumerate().take(depth).skip(1) {
            let below = self
                .lines
                .get(step.chain)
                .and_then(|line| line.get(at))
                .copied()
                .ok_or_else(|| HostError::Unplaced(format!("{path:?}")))?;
            row = row
                .repeats
                .get_mut(&below)
                .and_then(|rows| rows.iter_mut().find(|row| row.key == step.key))
                .ok_or_else(missing)?;
        }
        Ok((row.repeats.entry(part).or_default(), part))
    }

    /// The row at `path`.
    fn row(&mut self, path: &Path) -> Result<&mut Row, HostError> {
        let missing = || HostError::Missing(format!("{path:?}"));
        if path.len() == 1 {
            return self.root.as_mut().ok_or_else(missing);
        }
        let key = path.last().expect("a path").key.clone();
        let (rows, _) = self.siblings(path)?;
        rows.iter_mut()
            .find(|row| row.key == key)
            .ok_or_else(missing)
    }

    /// Put `row` at `path`, after the sibling keyed `after`, or first.
    fn put(&mut self, path: &Path, after: Option<&RowKey>, row: Row) -> Result<(), HostError> {
        if path.len() == 1 {
            self.root = Some(row);
            return Ok(());
        }
        let (rows, _) = self.siblings(path)?;
        let at = match after {
            None => 0,
            Some(after) => {
                rows.iter()
                    .position(|row| &row.key == after)
                    .ok_or_else(|| HostError::Missing(format!("{after:?}")))?
                    + 1
            }
        };
        rows.insert(at, row);
        Ok(())
    }

    /// Take the row at `path` out, with everything under it.
    fn take(&mut self, path: &Path) -> Result<Row, HostError> {
        let missing = || HostError::Missing(format!("{path:?}"));
        if path.len() == 1 {
            return self.root.take().ok_or_else(missing);
        }
        let key = path.last().expect("a path").key.clone();
        let (rows, _) = self.siblings(path)?;
        let at = rows
            .iter()
            .position(|row| row.key == key)
            .ok_or_else(missing)?;
        Ok(rows.remove(at))
    }

    /// Apply `edits`, in order.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), HostError> {
        for edit in edits {
            match edit {
                Edit::Insert { path, after, holes } => {
                    let key = path
                        .last()
                        .ok_or_else(|| HostError::Missing("[]".into()))?
                        .key
                        .clone();
                    self.put(
                        path,
                        after.as_ref(),
                        Row {
                            key,
                            holes: holes.clone(),
                            repeats: BTreeMap::new(),
                        },
                    )?;
                }
                Edit::Set { path, holes } => {
                    let row = self.row(path)?;
                    row.holes.extend(holes.clone());
                }
                Edit::Remove { path } => {
                    self.take(path)?;
                }
                Edit::Move { from, to, after } => {
                    let mut row = self.take(from)?;
                    if let Some(step) = to.last() {
                        row.key = step.key.clone();
                    }
                    self.put(to, after.as_ref(), row)?;
                }
            }
        }
        Ok(())
    }

    /// The value held: none where the root has no row.
    pub fn value(&self) -> Option<Syntax> {
        let root = self.root.as_ref()?;
        Some(self.render(&self.parts[0].row, &[root]))
    }

    /// The value of a hole, from the innermost row that holds it.
    fn hole(name: &str, rows: &[&Row]) -> Syntax {
        rows.iter()
            .rev()
            .find_map(|row| {
                row.holes.get(name).cloned().or_else(|| {
                    row.key
                        .values()
                        .iter()
                        .find(|(field, _)| field == name)
                        .map(|(_, value)| value.clone())
                })
            })
            .flatten()
            .map_or(Syntax::Blank, Syntax::Constant)
    }

    /// The rows of repeat `part` under the innermost of `rows`, each its
    /// value.
    fn rows(&self, part: usize, rows: &[&Row]) -> Vec<Syntax> {
        let Some(held) = rows.last().and_then(|row| row.repeats.get(&part)) else {
            return Vec::new();
        };
        held.iter()
            .map(|row| {
                let mut within = rows.to_vec();
                within.push(row);
                self.render(&self.parts[part].row, &within)
            })
            .collect()
    }

    /// `shape` with its holes put in from `rows`, the innermost last.
    fn render(&self, shape: &Shape, rows: &[&Row]) -> Syntax {
        let spliced = |items: &[Shape]| {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Shape::Repeat(part) => out.extend(self.rows(*part, rows)),
                    other => out.push(self.render(other, rows)),
                }
            }
            out
        };
        match shape {
            Shape::Literal(literal) => literal.clone(),
            Shape::Hole(name) => Self::hole(name, rows),
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), self.render(value, rows)))
                    .collect(),
            ),
            Shape::Tuple(items) => Syntax::Tuple(spliced(items)),
            Shape::Apply(operator, items, terms) => Syntax::Application(
                operator.clone(),
                Parameters {
                    items: spliced(items),
                    terms: terms
                        .iter()
                        .map(|(term, value)| (term.clone(), self.render(value, rows)))
                        .collect(),
                },
            ),
            Shape::Repeat(part) => Syntax::Tuple(self.rows(*part, rows)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    fn one(text: &str) -> Syntax {
        parse(text).unwrap().remove(0)
    }

    /// `value` of `?b` over `premises`, laid out.
    fn shaped(value: &str, premises: &[&str]) -> Result<Shaped, ShapeError> {
        Shaped::new(
            "app.board/view",
            &Syntax::Variable("b".into()),
            &one(value),
            premises.iter().map(|premise| one(premise)).collect(),
        )
    }

    #[test]
    fn it_gives_each_repeat_the_premises_only_its_row_names() {
        let shaped = shaped(
            "{:name ?bn :lists (... {:name ?ln :cards (... {:title ?ct} key: ?c)} key: ?l by: ?ln)}",
            &[
                "(?b :board/name ?bn)",
                "(?l :list/board ?b)",
                "(?l :list/name ?ln)",
                "(?c :card/list ?l)",
                "(?c :card/title ?ct)",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2]);
        assert_eq!(shaped.parts[0].identity, ["b"]);
        // The order first, then the identity.
        assert_eq!(shaped.parts[1].identity, ["ln", "l"]);
        assert_eq!(shaped.parts[2].identity, ["c"]);
    }

    #[test]
    fn it_tells_rows_of_no_key_apart_by_every_variable_they_range_over() {
        let shaped = shaped(
            "{:titles (... ?title)}",
            &[
                "(?b :board/name _)",
                "(?t :board/todo ?b)",
                "(?t :todo/title ?title)",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["title", "t"]);
    }

    #[test]
    fn it_lays_a_chain_down_each_first_repeat_and_one_for_each_beside_it() {
        let shaped = shaped(
            "{:cards (... {:items (... ?it key: ?i) :tags (... ?gt key: ?g)} key: ?c)}",
            &[
                "(?b :board/name _)",
                "(?c :card/board ?b)",
                "(?i :item/card ?c)",
                "(?i :item/text ?it)",
                "(?g :tag/card ?c)",
                "(?g :tag/text ?gt)",
            ],
        )
        .unwrap();
        let chains: Vec<(Option<String>, usize, Vec<usize>)> = shaped
            .chains
            .iter()
            .map(|(chain, line)| (chain.parent.clone(), chain.shared, line.clone()))
            .collect();
        assert_eq!(
            chains,
            [
                (None, 0, vec![0, 1, 2]),
                (Some("app.board/view#0".into()), 2, vec![0, 1, 3]),
            ]
        );
    }

    #[test]
    fn it_refuses_a_premise_two_repeats_beside_each_other_read() {
        let refused = shaped(
            "{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}",
            &[
                "(?b :board/name _)",
                "(?i :item/text ?it)",
                "(?g :tag/text ?gt)",
                "(?i :item/tag ?g)",
            ],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Crossed { .. }), "{refused}");
    }

    #[test]
    fn it_refuses_a_repeat_no_premise_reads() {
        let refused = shaped("{:items (... ?it)}", &["(?b :board/name _)"]).unwrap_err();
        assert!(matches!(refused, ShapeError::Unread(_)), "{refused}");
    }

    #[test]
    fn it_refuses_a_variable_a_repeat_and_the_premises_outside_it_join_on() {
        let refused = shaped(
            "{:name ?n :items (... ?it key: ?i)}",
            &[
                "(?b :board/owner ?o)",
                "(?o :user/name ?n)",
                "(?i :item/owner ?o)",
                "(?i :item/text ?it)",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Shared { variable, .. } if variable == "n"),
            "{refused}"
        );
    }

    #[test]
    fn it_refuses_a_key_that_names_no_variable() {
        let refused = shaped(
            "{:items (... ?it key: \"a\")}",
            &["(?b :board/name _)", "(?i :item/text ?it)"],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Malformed(_)), "{refused}");
    }

    #[test]
    fn it_refuses_a_root_hole_no_premise_binds() {
        let refused = shaped("{:name ?n :items (... ?it)}", &["(?i :item/text ?it)"]).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unbound(hole) if hole == "n"),
            "{refused}"
        );
    }
}
