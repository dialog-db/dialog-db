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
//! the ones only its row names, found transitively: a premise belongs to
//! the innermost part whose row is the first to name one of its
//! variables.
//!
//! A part's rows stand in the order of `by:` and then of their key. A
//! row is told apart by `key:`, or else by every variable the part
//! ranges over. Its order is no part of its key: a change of `by:` alone
//! moves the row, which stays the row it was (`Edit::Move`).
//!
//! [`ValueHost`] folds the edits a [`Mount`](super::mount::Mount) makes
//! of a shape's frames into the value, which the conformance test
//! compares with what is expected of the rule.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use thiserror::Error;

#[cfg(feature = "repository")]
use super::lower::{Hole, Level, Line};
use super::mount::{Chain, Edit, Holes, Path, RowKey};
use super::plan::{Condition, Layer, Layered, Why};
use crate::Error;
use crate::syntax::{Parameters, Syntax};

mod said;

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
    /// What tells its rows apart, a row's key: `key:`, or else every
    /// variable it ranges over. Its rows stand in the order of `by:`,
    /// then of this.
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
    /// The subject of the rule's head.
    pub subject: Syntax,
    /// The rule's value, each call in it put in.
    pub value: Syntax,
    /// The rule's premises, each as the engine reads one, a call's
    /// premises among them in its place.
    pub premises: Vec<Syntax>,
    /// The parts, the root first.
    pub parts: Vec<Part>,
    /// One layer per part, the conditions of its level's query.
    layers: Vec<Layer>,
    /// The chains, each the parts down one line, as the mount takes
    /// them.
    chains: Vec<(Chain, Vec<usize>)>,
    /// What is worth saying of the shape without refusing it: each
    /// repeat with no `key:` whose rows a change of a value would
    /// replace (`design/views/differential-subscriptions.md`, §3.1).
    pub warnings: Vec<String>,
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
    /// A premise that joins the rows of two repeats beside each other:
    /// two of its variables are each of one of them alone.
    #[error(
        "{premise} joins the rows of two repeats beside each other: each holds its own rows, so \
         read what joins them inside one repeat"
    )]
    Crossed {
        /// The premise.
        premise: String,
    },
    /// A variable a row shows, or keys or orders its rows by, that no
    /// premise of it or of a row above it binds.
    #[error("the value shows ?{0}, which no premise of its row or of a row above it binds")]
    Unbound(String),
    /// A subject that only the repeats read.
    #[error(
        "the value is one of each ?{0}, which it reads only inside the repeat: a value is there \
         for each ?{0} its premises outside the repeats read, with its rows or with none, so read \
         it outside the repeat too, `(?{0} :domain/name _)`"
    )]
    Unrooted(String),
    /// A call whose pattern is not the shape of the callee's value, or
    /// whose subject is not the callee's.
    #[error(
        "{premise} places the value of a rule kept as a shape, and asks it by a pattern that \
         is not that value's shape, or of a subject that is not that rule's"
    )]
    Called {
        /// The read.
        premise: String,
    },
    /// A premise that reads the value of a rule kept as a shape without
    /// placing it in the value, to filter by.
    #[error(
        "{premise} reads the value of {relation}, a rule kept as a shape, to filter by: nothing \
         of a shaped rule is stored to read, so place every variable the read binds in this \
         rule's value, which calls that rule, or read what that rule reads"
    )]
    Filtered {
        /// The read.
        premise: String,
        /// The shaped rule's relation.
        relation: String,
    },
    /// A shaped rule that reads its own value.
    #[error(
        "{premise} reads the value of {relation}, the rule's own: a value kept as a shape is \
         made of what its premises read, never of itself"
    )]
    Recursive {
        /// The read.
        premise: String,
        /// The rule's relation.
        relation: String,
    },
    /// A relation that a rule kept on a branch reads or writes, as
    /// stored, kept as a shape after it: nothing of a shape is stored,
    /// so that rule would read nothing.
    #[error(
        "{relation} is read or written as stored by a rule an earlier document kept on the \
         branch, and a value kept as a shape is not stored, so that rule would read nothing: \
         keep {relation} as a shape before a rule reads it, or retract that rule first"
    )]
    Stored {
        /// The relation.
        relation: String,
    },
    /// A second rule of one document that keeps a relation as a shape.
    #[error(
        "{relation} is kept as a shape by two rules of one document: one rule defines a value \
         kept as a shape, so write what this one adds into the other"
    )]
    Redefined {
        /// The relation.
        relation: String,
    },
}

impl ShapeError {
    /// The same refusal with every form it quotes passed through `say`.
    pub(crate) fn said(self, say: &dyn Fn(&str) -> String) -> Self {
        match self {
            ShapeError::Malformed(repeat) => ShapeError::Malformed(say(&repeat)),
            ShapeError::Unread(repeat) => ShapeError::Unread(say(&repeat)),
            ShapeError::Crossed { premise } => ShapeError::Crossed {
                premise: say(&premise),
            },
            ShapeError::Called { premise } => ShapeError::Called {
                premise: say(&premise),
            },
            ShapeError::Filtered { premise, relation } => ShapeError::Filtered {
                premise: say(&premise),
                relation,
            },
            ShapeError::Recursive { premise, relation } => ShapeError::Recursive {
                premise: say(&premise),
                relation,
            },
            // A variable and a relation are shown as they are.
            other @ (ShapeError::Unbound(_)
            | ShapeError::Unrooted(_)
            | ShapeError::Stored { .. }
            | ShapeError::Redefined { .. }) => other,
        }
    }
}

impl From<ShapeError> for Error {
    fn from(error: ShapeError) -> Self {
        Error::Shape(error)
    }
}

/// Whether `tree` is a repeat, `(... X …)`.
fn is_repeat(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Application(operator, _)
        if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST))
}

/// Whether `tree` is the value of a view, a record whose `:html` is
/// markup, `{:html [:p ?title]}`: kept as a shape whether it repeats or
/// not.
pub fn is_view(tree: &Syntax) -> bool {
    let Syntax::Map(entries) = tree else {
        return false;
    };
    entries.iter().any(|(key, value)| {
        matches!(key, Syntax::Reference(name) if name == "html")
            && matches!(value, Syntax::Tuple(_))
    })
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

/// `tree` with each repeat in it, `(... ROW …)`, its row alone: the
/// markup of one row of each, where it stands.
pub fn unrepeated(tree: &Syntax) -> Syntax {
    match tree {
        _ if is_repeat(tree) => {
            let operand = tree.operand().expect("a repeat is an application");
            match operand.items.first() {
                Some(row) => unrepeated(row),
                // `(... {:title ?t})` reads as `(... title: ?t)`.
                None => Syntax::Map(
                    operand
                        .terms
                        .iter()
                        .filter(|(term, _)| *term != "key" && *term != "by")
                        .map(|(term, value)| (field(term), unrepeated(value)))
                        .collect(),
                ),
            }
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(unrepeated(operator)),
            Parameters {
                items: operand.items.iter().map(unrepeated).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), unrepeated(term)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(unrepeated).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (unrepeated(key), unrepeated(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The key of a record's field `term`, as `{:term …}` reads it: a name,
/// or for a name the notation keeps, `:text`, the keyword it is.
fn field(term: &str) -> Syntax {
    match crate::parse(&format!("{{:{term} _}}")).as_deref() {
        Ok([Syntax::Map(entries)]) if entries.len() == 1 => entries[0].0.clone(),
        _ => Syntax::Reference(term.to_string()),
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
                let fields: Vec<(Syntax, Syntax)> = operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "key" && *term != "by")
                    .map(|(term, value)| (field(term), value.clone()))
                    .collect();
                // A record written alone is read as the repeat's terms,
                // `(... {:title ?t})` as `(... title: ?t)`: its row.
                let record;
                let row = match (operand.items.as_slice(), fields.is_empty()) {
                    ([row], true) => row,
                    ([], false) => {
                        record = Syntax::Map(fields);
                        &record
                    }
                    _ => return Err(ShapeError::Malformed(tree.to_string())),
                };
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
    /// Whether `other` is the same rule: of the same relation and
    /// subject, with the same value over the same premises, whatever is
    /// said of it.
    pub(crate) fn same_rule(&self, other: &Shaped) -> bool {
        self.name == other.name
            && self.subject == other.subject
            && self.value == other.value
            && self.premises == other.premises
    }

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
        assign(&mut parts, &reading.written, subject, &premises)?;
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
            for name in parts[index].holes.iter().chain(&parts[index].by) {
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
        // A value of each subject is there with no rows too, so what the
        // subject is is read outside the repeats.
        if !entity.is_empty() && layers[0].conditions.is_empty() && parts.len() > 1 {
            return Err(ShapeError::Unrooted(entity));
        }
        let mut chains = Vec::new();
        lay(name, &parts, vec![0], None, &mut chains);
        let warnings = unkeyed(&parts, &reading.written);
        Ok(Self {
            name: name.to_string(),
            entity,
            subject: subject.clone(),
            value: value.clone(),
            premises,
            parts,
            layers,
            chains,
            warnings,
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

    /// For each part, the chain that owns it and its level there: the
    /// first chain down whose line it stands, as
    /// [`Places`](super::places::Places) names a repeat.
    pub fn owners(&self) -> Vec<(super::mount::ChainId, usize)> {
        (0..self.parts.len())
            .map(|part| {
                self.chains
                    .iter()
                    .find_map(|(chain, line)| {
                        let level = line.iter().position(|at| *at == part)?;
                        Some((chain.id.clone(), level))
                    })
                    .expect("every part stands in a chain")
            })
            .collect()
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
                            .chain(
                                self.parts[*at]
                                    .by
                                    .iter()
                                    .filter(|by| !self.parts[*at].holes.contains(by)),
                            )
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

    /// The subject of its head, where it is a constant.
    fn constant(&self) -> Option<&Value> {
        match &self.subject {
            Syntax::Constant(value) => Some(value),
            _ => None,
        }
    }

    /// Its chains kept over `live`, for `entity` where it is given, and
    /// for the subject of its head where that is a constant.
    #[cfg(feature = "repository")]
    pub fn leveled(
        &self,
        live: &crate::live::Live,
        entity: Option<&Value>,
    ) -> Result<super::leveled::Leveled, crate::live::LiveError> {
        let entity = entity.or(self.constant());
        let lowered = super::leveled::Lowered::all(self.layered(), self.lines(), entity)?;
        super::leveled::Leveled::over(live, &self.name, lowered)
    }

    /// A host that folds the edits of its mount into its value.
    pub fn host(&self) -> ValueHost {
        ValueHost::new(
            self.parts.clone(),
            self.chains.iter().map(|(_, line)| line.clone()).collect(),
        )
    }
}

/// A select of a shaped rule's value, `(select (b:1 :board/view ?v))`:
/// its answers are the fold of its subscription's first frame, and a
/// subscription of it is kept by the same levels.
#[derive(Clone, Debug, PartialEq)]
pub struct Subscription {
    /// The rule.
    pub shaped: Shaped,
    /// The subject the select asks of: a constant, or a variable for
    /// every subject.
    pub subject: Syntax,
    /// What the select asks of the value: a variable for the whole, or
    /// a pattern its fields are matched by.
    pub value: Syntax,
}

/// The read `(domain subject name: term)` as the analyzer writes one: its
/// relation, `domain/name`, its subject and its term, the cardinality
/// and type wrappers around it, `(:one …)`, taken off.
fn read_of(tree: &Syntax) -> Option<(String, &Syntax, &Syntax)> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    let Syntax::Reference(domain) = &**operator else {
        return None;
    };
    let [subject] = operand.items.as_slice() else {
        return None;
    };
    let mut terms = operand.terms.iter();
    let (Some((name, term)), None) = (terms.next(), terms.next()) else {
        return None;
    };
    let mut term = term;
    while let Syntax::Application(wrapper, inner) = term
        && matches!(&**wrapper, Syntax::Constant(Value::Entity(label)) if label.as_str().ends_with(':'))
        && let [one] = inner.items.as_slice()
        && inner.terms.is_empty()
    {
        term = one;
    }
    Some((format!("{domain}/{name}"), subject, term))
}

/// The first relation of `shapes` that `tree` reads or writes anywhere:
/// in a read as the engine writes one, `(app.board ?b view: ?v)`, or as
/// a primitive fact names it, `{:the :app.board/view …}`.
pub(crate) fn reads<'a>(tree: &Syntax, shapes: &'a BTreeMap<String, Shaped>) -> Option<&'a str> {
    relation_in(tree, &|name| {
        shapes
            .get_key_value(name)
            .map(|(relation, _)| relation.as_str())
    })
}

/// The first relation `tree` reads or writes anywhere that `known`
/// knows, as [`reads`] finds one.
fn relation_in<'a>(tree: &Syntax, known: &dyn Fn(&str) -> Option<&'a str>) -> Option<&'a str> {
    if let Some(relation) = tree.as_label().and_then(known) {
        return Some(relation);
    }
    match tree {
        Syntax::Application(operator, operand) => {
            if let Syntax::Reference(domain) = &**operator {
                for name in operand.terms.keys() {
                    if let Some(relation) = known(&format!("{domain}/{name}")) {
                        return Some(relation);
                    }
                }
            }
            relation_in(operator, known)
                .or_else(|| {
                    operand
                        .items
                        .iter()
                        .find_map(|item| relation_in(item, known))
                })
                .or_else(|| {
                    operand
                        .terms
                        .values()
                        .find_map(|term| relation_in(term, known))
                })
        }
        Syntax::Tuple(items) => items.iter().find_map(|item| relation_in(item, known)),
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(key, value)| relation_in(key, known).or_else(|| relation_in(value, known))),
        _ => None,
    }
}

/// The first of `premises` that reads `relation`, the shaped rule's
/// own, as [`ShapeError::Recursive`].
pub(crate) fn recursive(relation: &str, premises: &[Syntax]) -> Result<(), ShapeError> {
    let own = |name: &str| (name == relation).then_some(relation);
    match premises
        .iter()
        .find(|premise| relation_in(premise, &own).is_some())
    {
        Some(premise) => Err(ShapeError::Recursive {
            premise: premise.to_string(),
            relation: relation.to_string(),
        }),
        None => Ok(()),
    }
}

/// Whether `value` is what `pattern` asks, each of its variables bound
/// into `bound`: a record pattern asks for the fields it names, of any
/// record that has them.
fn bind(pattern: &Syntax, value: &Syntax, bound: &mut BTreeMap<String, Syntax>) -> bool {
    match (pattern, value) {
        (Syntax::Blank, _) => true,
        (Syntax::Variable(name), _) => match bound.get(name) {
            Some(held) => held == value,
            None => {
                bound.insert(name.clone(), value.clone());
                true
            }
        },
        (Syntax::Map(asked), Syntax::Map(held)) => asked.iter().all(|(key, asked)| {
            // `... _`, the rest of an open record, asks nothing.
            matches!(key, Syntax::Reference(word) if word == crate::pattern::REST)
                || held
                    .iter()
                    .find(|(field, _)| field == key)
                    .is_some_and(|(_, held)| bind(asked, held, bound))
        }),
        (Syntax::Tuple(asked), Syntax::Tuple(held)) => {
            asked.len() == held.len()
                && asked
                    .iter()
                    .zip(held)
                    .all(|(asked, held)| bind(asked, held, bound))
        }
        _ => pattern == value,
    }
}

/// `pattern` with the rest of each open record in it, `... _`, left out:
/// what an answer holds of what the pattern asks.
fn closed(pattern: &Syntax) -> Syntax {
    match pattern {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, _)| {
                    !matches!(key, Syntax::Reference(word) if word == crate::pattern::REST)
                })
                .map(|(key, value)| (key.clone(), closed(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(closed).collect()),
        other => other.clone(),
    }
}

/// `tree` with each variable `bound` names put in.
fn filled(tree: &Syntax, bound: &BTreeMap<String, Syntax>) -> Syntax {
    match tree {
        Syntax::Variable(name) => bound.get(name).cloned().unwrap_or_else(|| tree.clone()),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(filled(operator, bound)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| filled(item, bound))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), filled(term, bound)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| filled(item, bound)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (filled(key, bound), filled(value, bound)))
                .collect(),
        ),
        other => other.clone(),
    }
}

impl Subscription {
    /// `tree`, where it is a select whose one read is of a relation of
    /// `shapes`, as the analyzer writes one: `(rule (report READ) READ)`.
    pub(crate) fn of(tree: &Syntax, shapes: &BTreeMap<String, Shaped>) -> Option<Self> {
        if tree.applies() != Some("rule") {
            return None;
        }
        let [report, read] = tree.operand()?.items.as_slice() else {
            return None;
        };
        if report.applies() != Some("report")
            || report.operand()?.items.as_slice() != std::slice::from_ref(read)
        {
            return None;
        }
        let (relation, subject, value) = read_of(read)?;
        let shaped = shapes.get(&relation)?;
        Some(Self {
            shaped: shaped.clone(),
            subject: subject.clone(),
            value: value.clone(),
        })
    }

    /// The subject it asks of, where it asks of one.
    pub fn entity(&self) -> Option<Value> {
        match &self.subject {
            Syntax::Constant(value) => Some(value.clone()),
            _ => None,
        }
    }

    /// Its answers from what `host` holds: for each subject whose value
    /// is what it asks, the read with the subject and the value put in,
    /// `(app.board b:1 view: {…})`.
    pub fn rows(&self, host: &ValueHost) -> Vec<Syntax> {
        let (domain, name) = self
            .shaped
            .name
            .split_once('/')
            .unwrap_or((self.shaped.name.as_str(), ""));
        host.values()
            .into_iter()
            .filter_map(|(key, value)| {
                let mut bound = BTreeMap::new();
                // The subject a row is of: its key's entity, or the
                // constant the rule's head says.
                let held = match self.shaped.constant() {
                    Some(constant) => Syntax::Constant(constant.clone()),
                    None => key
                        .values()
                        .iter()
                        .find(|(field, _)| *field == self.shaped.entity)
                        .and_then(|(_, value)| value.clone())
                        .map_or(Syntax::Blank, Syntax::Constant),
                };
                let subject = match &self.subject {
                    Syntax::Variable(variable) => {
                        bound.insert(variable.clone(), held.clone());
                        held
                    }
                    other if self.shaped.constant().is_some() && *other != held => return None,
                    other => other.clone(),
                };
                if !bind(&self.value, &value, &mut bound) {
                    return None;
                }
                Some(Syntax::Application(
                    Box::new(Syntax::Reference(domain.to_string())),
                    Parameters {
                        items: vec![subject],
                        terms: BTreeMap::from([(
                            name.to_string(),
                            filled(&closed(&self.value), &bound),
                        )]),
                    },
                ))
            })
            .collect()
    }

    /// Its levels, kept over `live`: what [`Live::watch`](crate::live::Live::watch)
    /// gives.
    #[cfg(feature = "repository")]
    pub(crate) fn leveled(
        &self,
        live: &crate::live::Live,
    ) -> Result<super::leveled::Leveled, crate::live::LiveError> {
        self.shaped.leveled(live, self.entity().as_ref())
    }

    /// Its answers now, read from `live`: the first frame of a new
    /// subscription, folded.
    #[cfg(feature = "repository")]
    pub async fn answer<E: crate::live::Reader>(
        &self,
        live: &crate::live::Live,
        env: &E,
    ) -> Result<Vec<Syntax>, crate::live::LiveError> {
        let mut leveled = self.leveled(live)?;
        let mut mount = super::mount::Mount::new(leveled.chains().to_vec())?;
        let mut host = self.shaped.host();
        host.apply(&mount.apply(leveled.poll(env).await?)?)?;
        Ok(self.rows(&host))
    }
}

/// `value` and `premises` with each call put in, where the value holds a
/// repeat, is a view's ([`is_view`]) or calls a rule of `shapes`; `None`
/// where it is none of these.
///
/// A read of a shaped rule's value whose variables `value` places, and
/// no other premise reads, is a **call**: the callee's value is put
/// where they stand, and its premises among `premises`, each of its
/// variables renamed apart and its subject the read's subject. A callee
/// with no answer leaves the caller with none, as the read would. A read
/// for a filter, whose variables another premise reads or the value does
/// not place, is refused as [`ShapeError::Filtered`]: nothing of a
/// shaped rule is stored for it to read.
pub(crate) fn called(
    value: &Syntax,
    premises: Vec<Syntax>,
    shapes: &BTreeMap<String, Shaped>,
) -> Result<Option<(Syntax, Vec<Syntax>)>, ShapeError> {
    let shown: BTreeSet<String> = names(value).into_iter().collect();
    let read_elsewhere = |at: usize, name: &String| {
        premises
            .iter()
            .enumerate()
            .any(|(other, premise)| other != at && names(premise).contains(name))
    };
    let mut value = value.clone();
    let mut kept = Vec::new();
    let mut calls = 0;
    for (at, premise) in premises.iter().enumerate() {
        let call = read_of(premise).and_then(|(relation, subject, term)| {
            let callee = shapes.get(&relation)?;
            let placed = names(term);
            let whole = !placed.is_empty()
                && placed
                    .iter()
                    .all(|name| shown.contains(name) && !read_elsewhere(at, name));
            whole.then_some((callee, subject, term))
        });
        let Some((callee, subject, term)) = call else {
            kept.push(premise.clone());
            continue;
        };
        calls += 1;
        let refused = || ShapeError::Called {
            premise: premise.to_string(),
        };
        // The callee's variables renamed apart, each tagged with the call,
        // `?title[call1]`, which no author can write, its subject the
        // read's.
        let mut renamed: BTreeMap<String, Syntax> = BTreeMap::new();
        let mut every = names(&callee.value);
        every.extend(callee.premises.iter().flat_map(names));
        for name in every {
            renamed.insert(
                name.clone(),
                Syntax::Variable(crate::syntax::tagged(&name, &format!("call{calls}"))),
            );
        }
        match &callee.subject {
            Syntax::Variable(name) => {
                renamed.insert(name.clone(), subject.clone());
            }
            constant if constant == subject => {}
            _ => return Err(refused()),
        }
        let given = filled(&callee.value, &renamed);
        let mut bound = BTreeMap::new();
        if !bind(term, &given, &mut bound) {
            return Err(refused());
        }
        value = filled(&value, &bound);
        kept.extend(
            callee
                .premises
                .iter()
                .map(|premise| filled(premise, &renamed)),
        );
    }
    if calls == 0 && !repeats(&value) && !is_view(&value) {
        return Ok(None);
    }
    // What is left of a read of a shaped rule filters by it, and nothing
    // of a shaped rule is stored to read.
    for premise in &kept {
        if let Some(relation) = reads(premise, shapes) {
            return Err(ShapeError::Filtered {
                premise: premise.to_string(),
                relation: relation.to_string(),
            });
        }
    }
    Ok(Some((value, kept)))
}

/// Whether part `ancestor` stands above part `part`, or is it.
fn above(parts: &[Part], ancestor: usize, mut part: usize) -> bool {
    loop {
        if part == ancestor {
            return true;
        }
        match parts[part].parent {
            Some(parent) => part = parent,
            None => return false,
        }
    }
}

/// `among` with every part that stands above another of them left out:
/// the innermost on each line.
fn innermost(parts: &[Part], among: &BTreeSet<usize>) -> BTreeSet<usize> {
    among
        .iter()
        .copied()
        .filter(|part| {
            !among
                .iter()
                .any(|other| other != part && above(parts, *part, *other))
        })
        .collect()
}

/// How far each variable is from `from`, in premises: a variable of
/// `from` is 0, one a premise names beside it 1, and so on, never going
/// on from a variable `fixed` gives another part than `at`: that part's,
/// which is no way into this one.
fn reach(
    at: usize,
    from: &BTreeSet<String>,
    read: &[Vec<String>],
    fixed: &BTreeMap<String, BTreeSet<usize>>,
) -> BTreeMap<String, usize> {
    let mut far: BTreeMap<String, usize> = from.iter().map(|name| (name.clone(), 0)).collect();
    let mut edge: Vec<String> = from.iter().cloned().collect();
    let mut step = 0;
    while !edge.is_empty() {
        step += 1;
        let mut next = Vec::new();
        for names in read {
            if !names.iter().any(|name| edge.contains(name)) {
                continue;
            }
            for name in names {
                if !far.contains_key(name) {
                    far.insert(name.clone(), step);
                    if fixed.get(name).is_none_or(|parts| parts.contains(&at)) {
                        next.push(name.clone());
                    }
                }
            }
        }
        edge = next;
    }
    far
}

/// Give out `premises` among `parts`, and tell each repeat's rows apart.
///
/// Each variable is of one part, or of several beside each other:
///
/// - the subject's are the root's, and what a part's row shows, its
///   `key:` and its `by:` are that part's, the outermost where a row
///   shows what a row above it shows;
/// - any other is of the part whose shown variables it is fewest premises
///   from, the innermost on a line where two are as near, and of each of
///   several beside each other as near. One no shown variable reaches is
///   placed so by the part's key, and one nothing reaches is the root's.
///
/// So `(?l :list/board ?b) (?l :list/name ?ln)` puts `?l` with the lists
/// that show `?ln`, and `(?b :board/owner ?o) (?o :user/name ?n)` puts
/// `?o` with the root that shows `?n`, though a repeat reads it too.
///
/// A premise is read by the innermost part of its variables. Where those
/// are several beside each other, it is read by each, a premise of the
/// same rows shown twice, unless two of its variables are each of one of
/// them alone: that premise would join two repeats' rows, and is refused
/// as [`ShapeError::Crossed`].
///
/// A repeat with no `key:` tells its rows apart by every variable of its
/// own: what it shows and the variables of its part, never a repeat's
/// inside it.
fn assign(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
) -> Result<(), ShapeError> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    // The variables each part shows, outermost first.
    let mut of: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    for name in names(subject) {
        of.insert(name, BTreeSet::from([0]));
    }
    let mut shown: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    let mut keyed: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    // A variable a row above shows is that row's; one a row beside shows
    // is of both.
    let mut claim = |name: &String, at: usize| -> bool {
        let beside = match of.get(name) {
            None => true,
            Some(owners) => owners
                .iter()
                .all(|owner| !above(parts, *owner, at) && !above(parts, at, *owner)),
        };
        if beside {
            of.entry(name.clone()).or_default().insert(at);
        }
        beside
    };
    for (at, part) in parts.iter().enumerate() {
        for name in part.holes.iter().chain(&part.by) {
            if claim(name, at) {
                shown[at].insert(name.clone());
            }
        }
        for name in &part.key {
            if claim(name, at) {
                keyed[at].insert(name.clone());
            }
        }
    }
    let fixed = of.clone();
    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .enumerate()
        .map(|(at, from)| reach(at, from, &read, &fixed))
        .collect();
    let keyed_near: Vec<BTreeMap<String, usize>> = (0..parts.len())
        .map(|at| {
            let mut from = keyed[at].clone();
            from.extend(shown[at].iter().cloned());
            if at == 0 {
                from.extend(names(subject));
            }
            reach(at, &from, &read, &fixed)
        })
        .collect();
    let mut every: Vec<String> = Vec::new();
    for names in &read {
        for name in names {
            if !every.contains(name) {
                every.push(name.clone());
            }
        }
    }
    for name in &every {
        if of.contains_key(name) {
            continue;
        }
        let nearest = |by: &[BTreeMap<String, usize>]| -> BTreeSet<usize> {
            let Some(least) = by.iter().filter_map(|far| far.get(name)).min() else {
                return BTreeSet::new();
            };
            by.iter()
                .enumerate()
                .filter(|(_, far)| far.get(name) == Some(least))
                .map(|(at, _)| at)
                .collect()
        };
        let mut parts_of = nearest(&near);
        if parts_of.is_empty() {
            parts_of = nearest(&keyed_near);
        }
        if parts_of.is_empty() {
            parts_of.insert(0);
        }
        of.insert(name.clone(), innermost(parts, &parts_of));
    }
    let mut given: Vec<Vec<Syntax>> = vec![Vec::new(); parts.len()];
    for (premise, names) in premises.iter().zip(&read) {
        let mut readers = BTreeSet::new();
        for name in names {
            readers.extend(of[name].iter().copied());
        }
        if readers.is_empty() {
            readers.insert(0);
        }
        let readers = innermost(parts, &readers);
        if readers.len() > 1 {
            // Two of its variables each of one repeat alone, beside the
            // other: the premise joins their rows.
            let alone: Vec<usize> = names
                .iter()
                .filter_map(|name| {
                    let parts_of = innermost(parts, &of[name]);
                    match parts_of.len() {
                        1 => parts_of.into_iter().next(),
                        _ => None,
                    }
                })
                .filter(|part| readers.iter().any(|reader| above(parts, *part, *reader)))
                .collect();
            let crossed = alone.iter().any(|one| {
                alone
                    .iter()
                    .any(|other| !above(parts, *one, *other) && !above(parts, *other, *one))
            });
            if crossed {
                return Err(ShapeError::Crossed {
                    premise: premise.to_string(),
                });
            }
        }
        for reader in readers {
            given[reader].push(premise.clone());
        }
    }
    for (at, premises) in given.into_iter().enumerate() {
        parts[at].premises = premises;
    }
    // Each repeat is read, and what each part shows is bound on its line.
    for at in 1..parts.len() {
        if parts[at].premises.is_empty() {
            return Err(ShapeError::Unread(written[at].to_string()));
        }
    }
    let subject_names = names(subject);
    for at in 0..parts.len() {
        let mut bound: BTreeSet<String> = subject_names.iter().cloned().collect();
        let mut line = Some(at);
        while let Some(part) = line {
            bound.extend(parts[part].premises.iter().flat_map(names));
            line = parts[part].parent;
        }
        let part = &parts[at];
        if let Some(hole) = part
            .holes
            .iter()
            .chain(&part.key)
            .chain(&part.by)
            .find(|name| !bound.contains(*name))
        {
            return Err(ShapeError::Unbound(hole.clone()));
        }
    }
    // A repeat with no `key:` tells its rows apart by its own variables.
    for (at, part) in parts.iter_mut().enumerate().skip(1) {
        if !part.key.is_empty() {
            part.identity = part.key.clone();
            continue;
        }
        let mut identity: Vec<String> = part.holes.clone();
        for premise in &part.premises {
            for name in names(premise) {
                if !identity.contains(&name) && of.get(&name).is_some_and(|of| of.contains(&at)) {
                    identity.push(name);
                }
            }
        }
        part.identity = identity;
    }
    Ok(())
}

/// What to say of each repeat of `parts` that has no `key:` and ranges
/// over an entity and a value read of it: each row is told apart by the
/// value too, so a change of the value removes the row and adds another,
/// and a page loses the focus of an input in it. A repeat over values
/// alone means its implicit key, and is said nothing of.
fn unkeyed(parts: &[Part], written: &[Syntax]) -> Vec<String> {
    let mut said = Vec::new();
    for (part, repeat) in parts.iter().zip(written).skip(1) {
        if !part.key.is_empty() {
            continue;
        }
        let found = part.premises.iter().find_map(|premise| {
            let (_, Syntax::Variable(entity), term) = read_of(premise)? else {
                return None;
            };
            if !part.identity.contains(entity) {
                return None;
            }
            let value = names(term)
                .into_iter()
                .find(|name| name != entity && part.identity.contains(name))?;
            Some((entity.clone(), value))
        });
        let Some((entity, value)) = found else {
            continue;
        };
        let ranged = part
            .identity
            .iter()
            .map(|name| format!("?{name}"))
            .collect::<Vec<_>>()
            .join(" ");
        said.push(format!(
            "{repeat}: this repeat has no key:, so each row is told apart by every variable it \
             ranges over ({ranged}). A change of ?{value} removes the row and adds another, and \
             a page loses the focus of an input in it. Write `key: ?{entity}` to keep the row \
             through the change."
        ));
    }
    said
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
            order: Vec::new(),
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
    into[index].0.order = line.iter().map(|at| parts[*at].by.clone()).collect();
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
/// keeps paths beside holes; the value holds none of them. A shape kept
/// for no one subject has a root row, and a value, for each subject.
#[derive(Clone, Debug, PartialEq)]
pub struct ValueHost {
    parts: Vec<Part>,
    lines: Vec<Vec<usize>>,
    /// The roots, as the rows of part 0 under a row that is no one's.
    top: Row,
}

impl ValueHost {
    /// A host of `parts` whose chains are `lines`, holding nothing.
    fn new(parts: Vec<Part>, lines: Vec<Vec<usize>>) -> Self {
        Self {
            parts,
            lines,
            top: Row {
                key: RowKey::new([]),
                holes: Holes::new(),
                repeats: BTreeMap::new(),
            },
        }
    }

    /// The part the step at `depth` of `path` names: its chain's level
    /// at that depth.
    fn part(&self, path: &Path, depth: usize) -> Result<usize, HostError> {
        path.get(depth)
            .and_then(|step| self.lines.get(step.chain))
            .and_then(|line| line.get(depth))
            .copied()
            .ok_or_else(|| HostError::Unplaced(format!("{path:?}")))
    }

    /// The rows the row at `path` stands among.
    fn siblings(&mut self, path: &Path) -> Result<&mut Vec<Row>, HostError> {
        let depth = path
            .len()
            .checked_sub(1)
            .ok_or_else(|| HostError::Missing("[]".into()))?;
        let parts = (0..=depth)
            .map(|at| self.part(path, at))
            .collect::<Result<Vec<_>, _>>()?;
        let missing = || HostError::Missing(format!("{path:?}"));
        let mut row = &mut self.top;
        for (step, part) in path.iter().zip(&parts).take(depth) {
            row = row
                .repeats
                .get_mut(part)
                .and_then(|rows| rows.iter_mut().find(|row| row.key == step.key))
                .ok_or_else(missing)?;
        }
        Ok(row.repeats.entry(parts[depth]).or_default())
    }

    /// The row at `path`.
    fn row(&mut self, path: &Path) -> Result<&mut Row, HostError> {
        let missing = || HostError::Missing(format!("{path:?}"));
        let key = path.last().ok_or_else(missing)?.key.clone();
        self.siblings(path)?
            .iter_mut()
            .find(|row| row.key == key)
            .ok_or_else(missing)
    }

    /// Put `row` at `path`, after the sibling keyed `after`, or first.
    fn put(&mut self, path: &Path, after: Option<&RowKey>, row: Row) -> Result<(), HostError> {
        let rows = self.siblings(path)?;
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
        let key = path.last().ok_or_else(missing)?.key.clone();
        let rows = self.siblings(path)?;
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

    /// The value held of the one subject there is: none where the root
    /// has no row.
    pub fn value(&self) -> Option<Syntax> {
        self.values().into_iter().next().map(|(_, value)| value)
    }

    /// The value held of each subject, beside its root's key, in the
    /// order of the keys.
    pub fn values(&self) -> Vec<(RowKey, Syntax)> {
        self.top
            .repeats
            .get(&0)
            .into_iter()
            .flatten()
            .map(|root| (root.key.clone(), self.render(&self.parts[0].row, &[root])))
            .collect()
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
        // A row is told apart by its key, and ordered by `by:` apart
        // from it.
        assert_eq!(shaped.parts[1].identity, ["l"]);
        assert_eq!(shaped.parts[2].identity, ["c"]);
        let [(chain, _)] = shaped.chains.as_slice() else {
            panic!("one chain: {:?}", shaped.chains);
        };
        assert_eq!(chain.order, [vec![], vec!["ln".to_string()], vec![]]);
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
    fn it_refuses_a_premise_that_joins_two_repeats_beside_each_other() {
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
        assert!(
            matches!(&refused, ShapeError::Crossed { premise } if premise == "(?i :item/tag ?g)"),
            "{refused}"
        );
    }

    #[test]
    fn it_gives_each_of_two_repeats_of_the_same_rows_the_premises_of_both() {
        let shaped = shaped(
            "{:a (... ?t key: ?x) :b (... ?t key: ?x)}",
            &[
                "(?b :board/name _)",
                "(?b :board/item ?x)",
                "(?x :item/title ?t)",
            ],
        )
        .unwrap();
        let read = |part: usize| -> Vec<String> {
            shaped.parts[part]
                .premises
                .iter()
                .map(ToString::to_string)
                .collect()
        };
        assert_eq!(read(0), ["(?b :board/name _)"]);
        assert_eq!(read(1), ["(?b :board/item ?x)", "(?x :item/title ?t)"]);
        assert_eq!(read(2), read(1));
    }

    /// Example (i) of the design note with no `key:` anywhere: each
    /// repeat's entity is its own, found by what it shows, and its rows
    /// are told apart by its own variables, never by those of a repeat
    /// inside it.
    #[test]
    fn it_gives_out_example_i_with_no_key() {
        let shaped = shaped(
            "{:name ?bn :lists (... {:name ?ln :cards (... {:title ?ct :items (... {:text ?it :done ?id}) :tags (... {:tag ?gt})})})}",
            &[
                "(?b :board/name ?bn)",
                "(?l :list/board ?b)",
                "(?l :list/name ?ln)",
                "(?c :card/list ?l)",
                "(?c :card/title ?ct)",
                "(?i :item/card ?c)",
                "(?i :item/text ?it)",
                "(?i :item/done ?id)",
                "(?g :tag/card ?c)",
                "(?g :tag/text ?gt)",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2, 3, 2]);
        let identities: Vec<Vec<String>> = shaped
            .parts
            .iter()
            .map(|part| part.identity.clone())
            .collect();
        assert_eq!(
            identities,
            [
                vec!["b"],
                vec!["ln", "l"],
                vec!["ct", "c"],
                vec!["id", "it", "i"],
                vec!["gt", "g"],
            ]
        );
    }

    #[test]
    fn it_refuses_a_repeat_no_premise_reads() {
        let refused = shaped("{:items (... ?it)}", &["(?b :board/name _)"]).unwrap_err();
        assert!(matches!(refused, ShapeError::Unread(_)), "{refused}");
    }

    /// A repeat joined on a variable its parent reads and does not show:
    /// the variable is the parent's, so the premise that binds it stays
    /// there, and the repeat reads it.
    #[test]
    fn it_joins_a_repeat_on_a_variable_a_row_above_it_reads() {
        let shaped = shaped(
            "{:name ?n :items (... ?it key: ?i)}",
            &[
                "(?b :board/owner ?o)",
                "(?o :user/name ?n)",
                "(?i :item/owner ?o)",
                "(?i :item/text ?it)",
            ],
        )
        .unwrap();
        let read = |part: usize| -> Vec<String> {
            shaped.parts[part]
                .premises
                .iter()
                .map(ToString::to_string)
                .collect()
        };
        assert_eq!(read(0), ["(?b :board/owner ?o)", "(?o :user/name ?n)"]);
        assert_eq!(read(1), ["(?i :item/owner ?o)", "(?i :item/text ?it)"]);
    }

    /// A premise of the variables of a row above alone stays there.
    #[test]
    fn it_keeps_a_premise_of_a_row_above_with_it() {
        let shaped = shaped(
            "{:items (... ?it key: ?i)}",
            &[
                "(?b :board/open true)",
                "(?i :item/board ?b)",
                "(?i :item/text ?it)",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[0].premises.len(), 1);
        assert_eq!(shaped.parts[1].premises.len(), 2);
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
