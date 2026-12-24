//! A structured result and its static shape, laid out as levels
//! (`design/views/differential-subscriptions.md`).
//!
//! A rule whose head's value is a literal with holes and spreads of rows,
//!
//! ```clj
//! (rule (?b :app.board/view {:name  ?bn
//!                            :lists [... #{{:name ?ln}}]})
//!   (?b :board/name ?bn)
//!   (?l :list/board ?b) (?l :list/name ?ln))
//! ```
//!
//! has a value that changes as its shape says: a hole is replaced whole,
//! a record field by field, a tuple position by position, and a repeat,
//! a spread of rows ([`spread`]), row by row. The value is a tree of **parts**: the root,
//! one per subject, and a repeat under it, each a level of the engine's
//! leveled subscriptions ([`super::leveled`]). The premises a part reads
//! are the ones only its row names, found transitively.
//!
//! A row's identity is natural, never written
//! (`design/views/differential-subscriptions.md`, §3.1): the variables
//! of its part that nothing above it determines, `?l` here, since a
//! list has one name. The rows of a keyed spread, `... {?at ROW}`, stand
//! in the order of the key of the keyed collection or positional
//! relation whose entry introduces them, and a change of that key alone
//! moves the row, which stays the row it was (`Edit::Move`); the rows of
//! a set, `... #{ROW}`, in the order of their identity.
//!
//! [`ValueHost`] folds the edits a [`Mount`](super::mount::Mount) makes
//! of a shape's frames into the value, which the conformance test
//! compares with what is expected of the rule.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use thiserror::Error;

use super::lower::{Hole, Level, Line};
use super::mount::{Chain, Edit, Holes, Path, RowKey};
use super::plan::{Condition, Layer, Layered, Why};
use crate::Error;
use crate::syntax::{Parameters, Syntax};

mod said;
pub(crate) mod spread;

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
    /// What a field gathers of the rows of a part, `(distinct ?x)` or
    /// `(count ?x)`, by the part's index: one value of the row it stands
    /// in, replaced whole (`design/views/differential-subscriptions.md`,
    /// §3.6).
    Gathered(usize),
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
    /// The key of the entry of the keyed collection or positional
    /// relation that introduces its rows, `?k` of `(?l :list/item {?k
    /// ?t})`: what its rows stand in the order of. Empty where no entry
    /// introduces them, and they stand in the order of their identity.
    pub order: Vec<String>,
    /// What tells its rows apart, a row's key: its own variables that
    /// nothing above it determines, its order's left out. The root's is
    /// its subject.
    pub identity: Vec<String>,
    /// The variables its row shows, outside the repeats in it.
    pub holes: Vec<String>,
    /// The premises it reads itself: none of a part above or below it.
    pub premises: Vec<Syntax>,
    /// What the row above gathers of its rows, where it does: such a
    /// part's rows are a level and stand nowhere, and the row above holds
    /// their set or their count as one hole ([`spread::Gather::hole`]).
    pub gather: Option<spread::Gather>,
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
    /// What is worth saying of the shape without refusing it.
    pub warnings: Vec<String>,
    /// The rules of the folds its premises read (`crate::phase::fold`),
    /// laid on the overlay while its levels are kept, as a standing
    /// select lays its own: a peer that takes the stored fold rule away
    /// never makes a view count `0` or gather nothing.
    pub laid: Vec<dialog_query::DeductiveRule>,
}

/// A shape that cannot be laid out as levels.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ShapeError {
    /// A repetition written otherwise than as a spread of rows: the
    /// retired `(... ROW)`, or `...` before what is no spread of rows.
    #[error(
        "{0}: a tuple holds rows as a spread, `[:ul ... {{?at [:li ?title]}}]` for the rows of a \
         keyed collection or positional relation in the order of its key `?at`, or `[:ul ... \
         #{{[:li ?title]}}]` for a set of rows. A row is told apart by what it reads, so a \
         spread writes no key of its own"
    )]
    Malformed(String),
    /// A value the root shows that its subject does not determine: one
    /// subject would have several. The message names only what a head
    /// accepts and runs: a read electing by `(max ?x)` or `(min ?x)` where
    /// ?x is read, a concept electing so in its head, a read of a relation
    /// holding one value, a row of a spread: in markup an element a row,
    /// since a page draws each row as an element, and elsewhere the value;
    /// or what the values gather into one, how many there are, `(count
    /// ?x)`, and outside markup their set, `(distinct ?x)` (the
    /// maintainer, 2026-12-13: "use either something like (max ?s) or
    /// (distinct ?s) … so you conform to singular relation"). A read `:in`
    /// a free layer is many however it elects (R45): the layer is bound,
    /// or read `:in _`.
    #[error(
        "the relation holds one value a subject, and ?{0} can take several for one subject: \
         elect the greatest or the least where ?{0} is read, `(max ?{0})` or `(min ?{0})` in \
         its place, or in a concept's head, and read that concept; read ?{0} of a relation \
         that holds one value a subject; show each as a row of a spread, in markup an \
         element a row, `[:ul ... #{{[:li ?{0}]}}]`, and elsewhere `[... #{{?{0}}}]`; or \
         gather them into one value, how many there are, `(count ?{0})`, or outside markup \
         their set, `(distinct ?{0})`. Where ?{0} is read `:in` a layer nothing else binds, \
         it is read in every layer, one value a layer, elected or not: bind the layer by \
         another premise to read that layer's, or read it `:in _` for one value elected \
         across every layer"
    )]
    Undetermined(String),
    /// A spread in a view's markup whose row is no element, the spread
    /// as written: text a row reads, `[:p ... #{?title}]`, or a constant.
    /// A page places each row at an element, so a row that is none would
    /// stand nowhere; it is refused at the check rather than met when the
    /// page is mounted.
    #[error(
        "{0}: in markup, each row a spread holds stands at an element, so its row is one, \
         `[:ul ... #{{[:li ?title]}}]`; text a row reads goes inside it"
    )]
    Unelemented(String),
    /// A set gathered in a view's markup, `[:p (distinct ?x)]`, the
    /// gathering as written: a page draws no set as text, and each of
    /// its members is drawn as an element of a spread.
    #[error(
        "{0}: markup draws no set as text: spread its members as elements, `[:ul ... \
         #{{[:li ?x]}}]`, or show how many there are, `(count ?x)`"
    )]
    Unspread(String),
    /// A repeat whose rows two collections introduce, each a candidate
    /// for their order.
    #[error(
        "{0}: its rows come from two keyed collections or positional relations, and either could \
         order them: read the entries of one"
    )]
    Ordered(String),
    /// A keyed spread, `... {?at ROW}`, whose key is not the key of the
    /// entry of the keyed collection or positional relation that
    /// introduces its rows, nor, where no entry introduces them, a value
    /// one a subject the row reads of its own entity.
    #[error(
        "{0}: its rows stand in the order of the key of the keyed collection or positional \
         relation whose entry introduces them, or where none does, of a value one a subject the \
         row reads of its own entity, and ?{1} is neither: write the entry's key, as in \
         `(?l :list/item* {{?at ?t}})` read by `... {{?at ROW}}`, a value of the row's entity, as \
         in `(?t :todo/position ?at)`, or a set, `... #{{ROW}}`"
    )]
    Unkeyed(String, String),
    /// A repeat with no premise of its own: none but its row names what it
    /// holds, or each that does names what a repeat inside it holds too.
    #[error(
        "{0} repeats once per row, and nothing says which rows there are: each premise that names \
         what it holds, if any does, also names what a repeat inside it holds, so write one that \
         does not"
    )]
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
    /// A shape whose levels the engine's fold does not take: what it
    /// said. Laid out at the check, so it is never met when the value is
    /// selected or subscribed to. No document is known to reach it: what
    /// an author can write that a level cannot take is refused before a
    /// shape is laid out, by its own variant (a rule's premise asking a
    /// formula of the notation's, `syntax/read`, is `Error::Unsupported`).
    /// It is the check's last guard that a shape it keeps is kept.
    #[error("the value cannot be kept by the engine's levels: {0}")]
    Unlowered(String),
    /// A view's markup that the renderer's policy refuses.
    #[error("{0}")]
    Template(String),
    /// A repeat in a view's value whose rows stand where no element of
    /// the markup does: a repeat of text or of entities placed in the
    /// markup, the whole of a read put there, or a repeat outside the
    /// view's `:html`. A page places a row as an element.
    #[error(
        "{repeat} stands in the view's value where no element of its markup does: a page draws \
         each row of a spread as an element, so spread an element inside the markup, `[:ul ... \
         #{{[:li ?title]}}]`, or the markup of a view the rule reads, `[:ul ... #{{?item}}]`; the \
         whole of a read put in markup is no element"
    )]
    Unplaced {
        /// The repeat.
        repeat: String,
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
    /// A select or a call of a rule kept as a shape that reads it in a
    /// layer a variable names: a shape's body is read in one layer the
    /// read names by a constant, or across every layer, and a variable
    /// would read it in one layer nothing says.
    #[error(
        "{relation} is kept as a shape, and is read `:in {layer}`: a shape is read in a layer a \
         constant names, `:in :session`, or across every layer, `:in _`"
    )]
    LayerVariable {
        /// The shaped rule's relation.
        relation: String,
        /// The layer variable, as written.
        layer: String,
    },
}

impl ShapeError {
    /// The same refusal with every form it quotes passed through `say`.
    pub(crate) fn said(self, say: &dyn Fn(&str) -> String) -> Self {
        match self {
            ShapeError::Malformed(repeat) => ShapeError::Malformed(say(&repeat)),
            ShapeError::Ordered(repeat) => ShapeError::Ordered(say(&repeat)),
            ShapeError::Unelemented(repeat) => ShapeError::Unelemented(say(&repeat)),
            ShapeError::Unspread(gathered) => ShapeError::Unspread(say(&gathered)),
            ShapeError::Unkeyed(repeat, key) => ShapeError::Unkeyed(say(&repeat), key),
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
            ShapeError::Unplaced { repeat } => ShapeError::Unplaced {
                repeat: say(&repeat),
            },
            // A variable and a relation are shown as they are.
            other @ (ShapeError::Unbound(_)
            | ShapeError::Unlowered(_)
            | ShapeError::Template(_)
            | ShapeError::Undetermined(_)
            | ShapeError::Unrooted(_)
            | ShapeError::Stored { .. }
            | ShapeError::Redefined { .. }
            | ShapeError::LayerVariable { .. }) => other,
        }
    }
}

impl From<ShapeError> for Error {
    fn from(error: ShapeError) -> Self {
        Error::Shape(error)
    }
}

/// The first spread in `markup` a page could not place, refused: one
/// whose row is no element, `[:tag …]`, since a page places each row at
/// an element ([`ShapeError::Unelemented`]), and `...` before what is no
/// spread of rows, `[:ul ... ?rows]` ([`ShapeError::Malformed`]).
fn unplaceable(markup: &Syntax) -> Option<ShapeError> {
    match markup {
        // A count is a number a row shows; a set is no text.
        _ if spread::Gather::of(markup) == Some(spread::Gather::Count) => None,
        _ if spread::Gather::of(markup).is_some() => {
            Some(ShapeError::Unspread(spread::said(markup)))
        }
        _ if is_repeat(markup) => match spread::parts(markup) {
            Some((row @ Syntax::Tuple(_), _)) => unplaceable(row),
            _ => Some(ShapeError::Unelemented(spread::said(markup))),
        },
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .find_map(unplaceable),
        // A vector of rows, the whole of a read placed in markup, is no
        // element: the lay-out refuses it, `Unplaced`, naming what it is.
        Syntax::Tuple(items) if items.first().is_some_and(is_repeat) => None,
        Syntax::Tuple(items) => items.iter().enumerate().find_map(|(at, item)| match item {
            Syntax::Reference(name) if name == crate::pattern::REST => {
                let next = items
                    .get(at + 1)
                    .map(ToString::to_string)
                    .unwrap_or_default();
                Some(ShapeError::Malformed(
                    format!("... {next}").trim_end().to_string(),
                ))
            }
            _ => unplaceable(item),
        }),
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| unplaceable(value)),
        _ => None,
    }
}

/// The spread of the first vector of rows `markup` holds where an
/// element or text would stand, the whole of a read put in markup,
/// `[:ul ?all]` of a concept's `{:all [... #{?t}]}`: a page draws a row as
/// an element, and a vector of rows is neither.
fn whole_read(markup: &Syntax) -> Option<String> {
    match markup {
        Syntax::Tuple(items) if items.first().is_some_and(is_repeat) => {
            Some(spread::said(&items[0]))
        }
        Syntax::Tuple(items) => items.iter().find_map(whole_read),
        _ if is_repeat(markup) => spread::parts(markup).and_then(|(row, _)| whole_read(row)),
        _ => None,
    }
}

/// Whether `tree` is a repeat, a spread of rows as the check reads one
/// ([`spread`]).
fn is_repeat(tree: &Syntax) -> bool {
    spread::is_rows(tree)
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

/// `tree` with each repeat in it, a spread of rows, its row alone: the
/// markup of one row of each, where it stands.
pub fn unrepeated(tree: &Syntax) -> Syntax {
    match tree {
        // What a row gathers is one hole of it, named as it is written.
        _ if let (Some(gather), Some((Syntax::Variable(of), _))) =
            (spread::Gather::of(tree), spread::parts(tree)) =>
        {
            Syntax::Variable(gather.hole(of))
        }
        _ if is_repeat(tree) => {
            // A repeat holds its row; one that holds anything else is
            // refused, `Malformed`, before it is shown.
            match spread::parts(tree) {
                Some((row, _)) => unrepeated(row),
                None => tree.clone(),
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

/// `value` and `premises` with each element that mentions a variable
/// only an optional read binds drawn once where it has a value and not
/// at all where it has none, as one that mentions a field of
/// cardinality many is drawn once a value (the maintainer, 2026-12-03,
/// `design/macros/gaps.md` rows 8 and 63). The outermost element of its
/// layer that mentions the variable is repeated, `[:li ?name (...
/// [:small ?note])]`, and the read made required, so the repeat has a
/// row where the field has a value and none where it has none. Where the
/// layer's own element mentions it, in its text or an attribute, the
/// read is made required alone: that layer has no row without it, and
/// nothing in it is repeated. Where a handler of the layer sends the
/// field as well, the read stays optional, so the handler sends the
/// command without the field where it is absent (a required field so
/// sent is refused, `Error::Unfilled`), and the repeated element reads
/// it again, required, under a name of its own: only that element is
/// left out. A variable another premise reads too, or that only a
/// handler sends, is left as it is.
pub(crate) fn elided(value: &Syntax, mut premises: Vec<Syntax>) -> (Syntax, Vec<Syntax>) {
    let mut value = value.clone();
    for at in 0..premises.len() {
        if let Some((label, key, variable)) = optional_member(&premises[at]) {
            let elsewhere = premises
                .iter()
                .enumerate()
                .any(|(other, premise)| other != at && names(premise).contains(&variable));
            if elsewhere || !mentions(&value, &variable) {
                continue;
            }
            // The record is read for its other members too, so the read
            // stays as written, the member optional, and the layer keeps
            // its row where the member is absent. The element that shows
            // the member reads the record again, the member required and
            // under a name of its own, so it alone is left out.
            let renamed = BTreeMap::from([(
                variable.clone(),
                Syntax::Variable(crate::syntax::tagged(&variable, "shown")),
            )]);
            if let (shown, Some(Touched::Repeated)) = lifted(&value, &variable, true, &renamed) {
                value = shown;
                let read = with_member(&premises[at], &label, &key, |member| {
                    filled(member, &renamed)
                });
                premises.push(read);
                continue;
            }
            // The layer's own element shows it: it has no row without it.
            let (shown, touched) = lifted(&value, &variable, true, &BTreeMap::new());
            if touched.is_none() {
                continue;
            }
            value = shown;
            premises[at] = with_member(&premises[at], &label, &key, Syntax::clone);
            continue;
        }
        let Some((label, variable)) = optional_read(&premises[at]) else {
            continue;
        };
        let elsewhere = premises
            .iter()
            .enumerate()
            .any(|(other, premise)| other != at && names(premise).contains(&variable));
        if elsewhere || !mentions(&value, &variable) {
            continue;
        }
        // A handler that sends the field too sends it absent where it is:
        // the read stays optional for the row the handler is in, and the
        // element that shows the field reads it again, required, under a
        // name of its own, so it alone is left out where the field is.
        let renamed = BTreeMap::from([(
            variable.clone(),
            Syntax::Variable(crate::syntax::tagged(&variable, "shown")),
        )]);
        if sends(&value, &variable)
            && let (shown, Some(Touched::Repeated)) = lifted(&value, &variable, true, &renamed)
        {
            value = shown;
            if let Syntax::Application(_, operand) = &premises[at]
                && let Some(Syntax::Application(_, wrapper)) = operand.terms.get(&label)
                && let [inner] = wrapper.items.as_slice()
            {
                let mut read = premises[at].clone();
                if let Syntax::Application(_, operand) = &mut read {
                    operand.terms.insert(label, filled(inner, &renamed));
                }
                premises.push(read);
            }
            continue;
        }
        let (shown, touched) = lifted(&value, &variable, true, &BTreeMap::new());
        if touched.is_none() {
            continue;
        }
        value = shown;
        if let Syntax::Application(_, operand) = &mut premises[at]
            && let Some(Syntax::Application(_, wrapper)) = operand.terms.get(&label).cloned()
            && let [inner] = wrapper.items.as_slice()
        {
            operand.terms.insert(label, inner.clone());
        }
    }
    (value, premises)
}

/// The field and the variable of `premise` where it reads one field
/// optional, `(r ?x field: (:optional (:one (:text ?v))))`.
fn optional_read(premise: &Syntax) -> Option<(String, String)> {
    let Syntax::Application(_, operand) = premise else {
        return None;
    };
    operand.terms.iter().find_map(|(label, term)| match term {
        Syntax::Application(operator, wrapper)
            if operator.as_label() == Some("optional") && wrapper.items.len() == 1 =>
        {
            match names(&wrapper.items[0]).as_slice() {
                [variable] => Some((label.clone(), variable.clone())),
                _ => None,
            }
        }
        _ => None,
    })
}

/// The field, the member and the variable of `premise` where it reads a
/// record whose member is optional, `(r ?x card: (:one {:title (:text
/// ?t) :due (option (:text ?d)) ... _}))`.
fn optional_member(premise: &Syntax) -> Option<(String, Syntax, String)> {
    let Syntax::Application(_, operand) = premise else {
        return None;
    };
    operand.terms.iter().find_map(|(label, term)| {
        let record = record_of(term)?;
        let Syntax::Map(entries) = record else {
            return None;
        };
        entries.iter().find_map(|(key, member)| {
            let inner = crate::phase::option(member)?;
            match names(inner).as_slice() {
                [variable] => Some((label.clone(), key.clone(), variable.clone())),
                _ => None,
            }
        })
    })
}

/// The record a field's term reads, under the wrappers a read puts
/// around it, `(:one {…})`.
fn record_of(term: &Syntax) -> Option<&Syntax> {
    match term {
        Syntax::Map(_) => Some(term),
        Syntax::Application(_, wrapper) if wrapper.items.len() == 1 && wrapper.terms.is_empty() => {
            record_of(&wrapper.items[0])
        }
        _ => None,
    }
}

/// `premise` with the member `key` of the record its field `label` reads
/// made required: its value `(option X)` given to `member`, which gives
/// what stands there instead. The other members are read as written.
fn with_member(
    premise: &Syntax,
    label: &str,
    key: &Syntax,
    member: impl Fn(&Syntax) -> Syntax,
) -> Syntax {
    fn rewrite(term: &Syntax, key: &Syntax, member: &dyn Fn(&Syntax) -> Syntax) -> Syntax {
        match term {
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(
                        |(at, value)| match (at == key, crate::phase::option(value)) {
                            (true, Some(inner)) => (at.clone(), member(inner)),
                            _ => (at.clone(), value.clone()),
                        },
                    )
                    .collect(),
            ),
            Syntax::Application(operator, wrapper) => {
                let mut wrapper = wrapper.clone();
                wrapper.items = wrapper
                    .items
                    .iter()
                    .map(|item| rewrite(item, key, member))
                    .collect();
                Syntax::Application(operator.clone(), wrapper)
            }
            other => other.clone(),
        }
    }
    let mut read = premise.clone();
    if let Syntax::Application(_, operand) = &mut read
        && let Some(term) = operand.terms.get(label).cloned()
    {
        operand
            .terms
            .insert(label.to_string(), rewrite(&term, key, &member));
    }
    read
}

/// Whether `tree` shows `variable`, a handler's fields left out: what a
/// handler sends is no part of what an element shows.
fn mentions(tree: &Syntax, variable: &str) -> bool {
    match tree {
        Syntax::Variable(name) => name == variable,
        Syntax::Tuple(items) => items.iter().any(|item| mentions(item, variable)),
        Syntax::Map(entries) => entries.iter().any(|(key, entry)| {
            !matches!(key, Syntax::Reference(name) if name.starts_with("on/"))
                && mentions(entry, variable)
        }),
        Syntax::Application(operator, operand) => {
            mentions(operator, variable)
                || operand.items.iter().any(|item| mentions(item, variable))
                || operand.terms.values().any(|term| mentions(term, variable))
        }
        _ => false,
    }
}

/// `tree`, the top of a layer where `top`, with the outermost element
/// in it that mentions `variable` repeated, and whether an element
/// mentions it: one repeated, or the layer's own element, which then has
/// no row without it. A repeat's row is the top of a layer of its own; a
/// record's entries, and an element's attributes and text, are its
/// layer's. A record that is no element, `{:title ?t :note ?n}`, holds
/// an absent field absent.
fn lifted(
    tree: &Syntax,
    variable: &str,
    top: bool,
    renamed: &BTreeMap<String, Syntax>,
) -> (Syntax, Option<Touched>) {
    match tree {
        Syntax::Tuple(items) if top => {
            // The layer's own element shows it, in its text or an
            // attribute: the layer has no row without it, and nothing in
            // it is repeated.
            let own = items.iter().enumerate().any(|(index, item)| {
                index > 0 && !matches!(item, Syntax::Tuple(_)) && !is_repeat(item) && {
                    mentions(item, variable)
                }
            });
            if own {
                return (tree.clone(), Some(Touched::Own));
            }
            let mut touched = None;
            let items = items
                .iter()
                .enumerate()
                .map(|(index, item)| match item {
                    Syntax::Tuple(_) if index > 0 && mentions(item, variable) => {
                        touched = Touched::most(touched, Touched::Repeated);
                        Syntax::Application(
                            Box::new(Syntax::Reference(spread::ROWS.into())),
                            Parameters {
                                items: vec![filled(item, renamed)],
                                terms: Default::default(),
                            },
                        )
                    }
                    other => {
                        let (lifted, inner) = lifted(other, variable, false, renamed);
                        if let Some(inner) = inner {
                            touched = Touched::most(touched, inner);
                        }
                        lifted
                    }
                })
                .collect();
            (Syntax::Tuple(items), touched)
        }
        Syntax::Map(entries) => {
            let mut touched = None;
            let entries = entries
                .iter()
                .map(|(key, entry)| {
                    let (lifted, inner) = lifted(entry, variable, top, renamed);
                    if let Some(inner) = inner {
                        touched = Touched::most(touched, inner);
                    }
                    (key.clone(), lifted)
                })
                .collect();
            (Syntax::Map(entries), touched)
        }
        Syntax::Application(operator, operand) if is_repeat(tree) => {
            let mut touched = None;
            let items = operand
                .items
                .iter()
                .map(|item| {
                    let (lifted, inner) = lifted(item, variable, true, renamed);
                    if let Some(inner) = inner {
                        touched = Touched::most(touched, inner);
                    }
                    lifted
                })
                .collect();
            (
                Syntax::Application(
                    operator.clone(),
                    Parameters {
                        items,
                        terms: operand.terms.clone(),
                    },
                ),
                touched,
            )
        }
        other => (other.clone(), None),
    }
}

/// How [`lifted`] met a variable an element shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Touched {
    /// An element in a layer was repeated, once where it has a value.
    Repeated,
    /// A layer's own element shows it: the layer has no row without it.
    Own,
}

impl Touched {
    /// The more binding of `so_far` and `now`: a layer's own element
    /// over a repeated one.
    fn most(so_far: Option<Touched>, now: Touched) -> Option<Touched> {
        Some(so_far.map_or(now, |so_far| so_far.max(now)))
    }
}

/// Whether a handler in `tree`, an `on/<kind>` event, sends `variable`.
fn sends(tree: &Syntax, variable: &str) -> bool {
    match tree {
        Syntax::Tuple(items) => items.iter().any(|item| sends(item, variable)),
        Syntax::Map(entries) => entries.iter().any(|(key, entry)| {
            match key {
                Syntax::Reference(name) if name.starts_with("on/") => {
                    names(entry).iter().any(|name| name == variable)
                }
                _ => false,
            }
        } || sends(entry, variable)),
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .any(|item| sends(item, variable)),
        _ => false,
    }
}

/// `value` with each handler in it, kept as the event of a template,
/// `:on/change (todo/rename! item: ?t title: .target.value)`, as an
/// author writes it, `:onchange (:todo/rename! {:item ?t :title
/// .target.value})`: what a select of a view answers, in the one form a
/// handler is written in.
pub fn as_written(value: &Syntax) -> Syntax {
    match value {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| match key {
                    Syntax::Reference(name) if name.starts_with("on/") => (
                        Syntax::Reference(format!("on{}", &name[3..])),
                        authored(entry),
                    ),
                    _ => (key.clone(), as_written(entry)),
                })
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(as_written).collect()),
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(as_written).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(term, value)| (term.clone(), as_written(value)))
                    .collect(),
            },
        ),
        other => other.clone(),
    }
}

/// A handler's event, `(todo/rename! item: ?t title: .target.value)`
/// or the options map holding it under `:assert`, as an author writes
/// it: `(:todo/rename! {:item ?t :title .target.value})`. What the
/// lowering of a view's handler (`phase::view`) wrote, undone.
fn authored(event: &Syntax) -> Syntax {
    match event {
        Syntax::Application(command, operand) if operand.items.is_empty() => {
            let name = match &**command {
                Syntax::Reference(name) => Some(name.as_str()),
                other => other.as_label(),
            };
            // A field whose value is absent, an optional read with no
            // value in the row, is sent absent, and so left out.
            let mut operand = operand.clone();
            operand
                .terms
                .retain(|_, value| !matches!(value, Syntax::Blank));
            match name {
                Some(name) => Syntax::Application(Box::new(crate::phase::keyword(name)), operand),
                None => event.clone(),
            }
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| match crate::phase::member(key) {
                    Some("assert") => (key.clone(), authored(entry)),
                    _ => (key.clone(), entry.clone()),
                })
                .collect(),
        ),
        other => other.clone(),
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
            // A tuple that is a spread alone, a field's `[... {?k ROW}]`,
            // is that spread's rows as a vector.
            Syntax::Tuple(items)
                if matches!(items.as_slice(), [only] if is_repeat(only)
                    && spread::Gather::of(only).is_none()) =>
            {
                self.shape(&items[0], at)?
            }
            _ if is_repeat(tree) => {
                // A repeat holds its row, a value: a record keeps the
                // order its fields are written in.
                let Some((row, _)) = spread::parts(tree) else {
                    return Err(ShapeError::Malformed(spread::said(tree)));
                };
                let index = self.parts.len();
                self.parts.push(Part {
                    row: Shape::Literal(Syntax::Blank),
                    parent: Some(at),
                    children: Vec::new(),
                    order: Vec::new(),
                    identity: Vec::new(),
                    holes: Vec::new(),
                    premises: Vec::new(),
                    gather: spread::Gather::of(tree),
                });
                self.written.push(tree.clone());
                self.parts[at].children.push(index);
                let shape = self.shape(row, index)?;
                self.parts[index].row = shape;
                match spread::Gather::of(tree) {
                    Some(_) => Shape::Gathered(index),
                    None => Shape::Repeat(index),
                }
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
        Shape::Hole(_) | Shape::Literal(_) | Shape::Repeat(_) | Shape::Gathered(_) => {}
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

    /// The premises of the parts it gathers whose holes `asked` does
    /// not take, and of every part below one: what a read that leaves
    /// a gathered field out does not read.
    fn unasked(&self, asked: &dyn Fn(&str) -> bool) -> Vec<Syntax> {
        let mut left: Vec<usize> = self
            .parts
            .iter()
            .enumerate()
            .filter(|(_, part)| {
                part.gather.is_some()
                    && !part.holes.iter().any(|hole| asked(hole))
                    && !matches!(&part.row, Shape::Hole(of) if asked(of))
            })
            .map(|(at, _)| at)
            .collect();
        let mut premises = Vec::new();
        while let Some(at) = left.pop() {
            premises.extend(self.parts[at].premises.iter().cloned());
            left.extend(self.parts[at].children.iter().copied());
        }
        premises
    }

    /// The rule `name` of `subject` whose value is `value`, over
    /// `premises`, each as the engine reads one. `functional` says of a
    /// relation read `(:many …)`, a concept or a claim of a record,
    /// whether it holds one value a subject: whether its name has no
    /// star (§3.1).
    pub fn new(
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        premises: Vec<Syntax>,
        functional: &dyn Fn(&str) -> bool,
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
                order: Vec::new(),
                identity: Vec::new(),
                holes: Vec::new(),
                premises: Vec::new(),
                gather: None,
            }],
            written: vec![value.clone()],
        };
        let root = reading.shape(value, 0)?;
        reading.parts[0].row = root;
        let mut parts = reading.parts;
        for part in &mut parts {
            shown(&part.row.clone(), &mut part.holes);
        }
        assign(&mut parts, &reading.written, subject, &premises, functional)?;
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
            for name in parts[index].holes.iter().chain(&parts[index].order) {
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
        Ok(Self {
            name: name.to_string(),
            entity,
            subject: subject.clone(),
            value: value.clone(),
            premises,
            parts,
            layers,
            chains,
            warnings: Vec::new(),
            laid: Vec::new(),
        })
    }

    /// The same rule read within `layer` ([`within`]): each premise
    /// naming no layer read in it. Reading it so changes no variable, so
    /// its parts, levels and chains stand as they are.
    pub(crate) fn within(&self, layer: &Syntax) -> Self {
        let mut shaped = self.clone();
        // Each premise is read within the layer once: a part's premises
        // and a level's conditions are premises of the rule's, held again.
        let read: Vec<(Syntax, Syntax)> = self
            .premises
            .iter()
            .map(|premise| (premise.clone(), within(premise, layer)))
            .collect();
        let placed = |premise: &Syntax| -> Syntax {
            read.iter()
                .find(|(held, _)| held == premise)
                .map_or_else(|| within(premise, layer), |(_, placed)| placed.clone())
        };
        for premise in &mut shaped.premises {
            *premise = placed(premise);
        }
        for part in &mut shaped.parts {
            for premise in &mut part.premises {
                *premise = placed(premise);
            }
        }
        for level in &mut shaped.layers {
            for condition in &mut level.conditions {
                condition.premise = placed(&condition.premise);
            }
        }
        shaped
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
                                    .order
                                    .iter()
                                    .filter(|order| !self.parts[*at].holes.contains(order)),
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

    /// Read this shape's markup, `{:html …}`, under `policies`' renderer
    /// for the page, as a page drawing it does: an element or an
    /// attribute the renderer refuses is refused here, at check, as
    /// `Error::Unsafe` where it is a way to script and as `Template`
    /// otherwise, never when the page is drawn. Where `policies` know no
    /// renderer for the page, as an analyzer made with no renderer, the
    /// markup is refused as unchecked, `Error::Unchecked`, as any template
    /// read under no policy is: no document is accepted with no renderer
    /// that one would refuse.
    pub(crate) fn templated(&self, policies: &super::policy::Policies) -> Result<(), Error> {
        let Syntax::Map(entries) = &self.value else {
            return Ok(());
        };
        let mut html = false;
        for (key, markup) in entries {
            if matches!(key, Syntax::Reference(name) if name == "html") {
                html = true;
                if let Some(repeat) = whole_read(markup) {
                    return Err(ShapeError::Unplaced { repeat }.into());
                }
                if let Some(refused) = unplaceable(markup) {
                    return Err(refused.into());
                }
                policies.of(super::policy::UI)?;
                // A way to script is said by its own variant, whatever
                // renderer refuses it; any other refusal of the renderer's
                // is markup it does not take.
                super::template(&unrepeated(markup), super::policy::UI, policies).map_err(
                    |error| match error {
                        error @ Error::Unsafe(_) => error,
                        other => ShapeError::Template(other.to_string()).into(),
                    },
                )?;
            }
        }
        // Lay the places out as a page does, so a repeat it could not
        // place is refused here.
        if html {
            use super::places::{PlaceError, Places};
            let repeat = |place: usize| {
                Places::repeat(self, place)
                    .map_or_else(|| self.name.clone(), |form| form.to_string())
            };
            Places::shaped(self, policies).map_err(|error| match error {
                PlaceError::Unplaced { place, .. } => ShapeError::Unplaced {
                    repeat: repeat(place),
                },
                PlaceError::Template(said) => ShapeError::Template(said),
                // A crate bug, never an author's input: a nested repeat's
                // place always extends its parent's (see
                // `PlaceError::Hanging`).
                error @ (PlaceError::Unshaped(_) | PlaceError::Hanging { .. }) => {
                    ShapeError::Unlowered(error.to_string())
                }
            })?;
        }
        Ok(())
    }

    /// Lay the shape out as a subscription of it is laid out, at the
    /// check: each level's query lowered, each chain's fold nested and the
    /// chains mounted, for a select of one subject and of every subject.
    /// What would fail when the value is selected or subscribed to fails
    /// here, so a shape the check keeps is kept when it runs
    /// (`design/views/differential-subscriptions.md`, §2, "Accepted is
    /// kept").
    pub(crate) fn lowerable(&self) -> Result<(), ShapeError> {
        let unlowered = |error: &dyn std::fmt::Display| ShapeError::Unlowered(error.to_string());
        let mut subjects = vec![self.constant().cloned()];
        if self.constant().is_none() {
            let probe = "dialog:shape-probe"
                .parse::<dialog_corpus::Entity>()
                .map_err(|error| unlowered(&error))?;
            subjects.push(Some(Value::Entity(probe)));
        }
        for subject in &subjects {
            let lowered =
                super::lower::Lowered::all(self.layered(), self.lines(), subject.as_ref())
                    .map_err(|error| match error {
                        Error::Shape(refused) => refused,
                        other => unlowered(&other),
                    })?;
            for line in &lowered {
                let folded = &line.line.levels[usize::from(line.once)..];
                if !folded.is_empty() {
                    super::lower::nest(&self.name, folded, &line.queries)
                        .map_err(|error| unlowered(&error))?;
                }
            }
        }
        super::mount::Mount::new(self.chains()).map_err(|error| unlowered(&error))?;
        Ok(())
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
        let lowered = super::lower::Lowered::all(self.layered(), self.lines(), entity)?;
        let lease = live.laid(&self.laid)?;
        Ok(super::leveled::Leveled::over(live, &self.name, lowered)?.holding(lease))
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
    /// The relation the select was written with, `board/card` of
    /// `(select (?b :board/card ?v))`: a row is said as the fact an
    /// author could write back. `None` for a select of the older
    /// spelling.
    pub said: Option<String>,
}

/// The read `(domain subject name: term)` as the analyzer writes one: its
/// relation, `domain/name`, its subject and its term, the cardinality
/// and type wrappers around it, `(:one …)`, taken off, and the layer it
/// is read in, `(:in … at: :session)`, taken off and given beside it
/// where it names one.
fn read_of(tree: &Syntax) -> Option<(String, &Syntax, &Syntax, Option<&Syntax>)> {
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
    let mut layer = None;
    while let Syntax::Application(wrapper, inner) = term
        && let Syntax::Constant(Value::Entity(label)) = &**wrapper
        && let Some(word) = label.as_str().strip_suffix(':')
        && let [one] = inner.items.as_slice()
    {
        match (word, inner.terms.get("at")) {
            (crate::primitive::IN, Some(at)) if inner.terms.len() == 1 && layer.is_none() => {
                layer = Some(at);
            }
            _ if inner.terms.is_empty() => {}
            _ => break,
        }
        term = one;
    }
    Some((format!("{domain}/{name}"), subject, term, layer))
}

/// `premise`, a premise of a rule kept as a shape as the engine reads
/// one, read within `layer`: a read naming no layer is read in it, and a
/// read naming one, `(:in … at: :session)` or the channel, keeps it, at
/// any depth of `(unless …)` (decision A', taken by agents 2026-12-20, to
/// confirm: a placed shape read `:in` a layer is its body read within
/// it, as a concept read so is evaluated within it). A gathered read,
/// `(distinct ?t)`, names no layer as the engine reads it, and is left
/// as it is; so is any premise that is no read. A blank layer is every
/// layer, and is said, `(:in … at: _)`: a read left saying none would be
/// read in the layer its reader is.
pub(crate) fn within(premise: &Syntax, layer: &Syntax) -> Syntax {
    let Syntax::Application(operator, operand) = premise else {
        return premise.clone();
    };
    let Syntax::Reference(word) = &**operator else {
        return premise.clone();
    };
    if word == "unless" {
        return Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| within(item, layer))
                    .collect(),
                terms: operand.terms.clone(),
            },
        );
    }
    let ([_], 1) = (operand.items.as_slice(), operand.terms.len()) else {
        return premise.clone();
    };
    // A formula is written as a read is, `(<= ?lo "": ?k)`: only a read
    // names a layer. A read's operator is a domain, which holds a `.` and
    // no `/` (`phase::claim::attribute_shape`); a formula's is a name,
    // `math/sum`, or a sign, `<=`.
    if !word.contains('.') || word.contains('/') {
        return premise.clone();
    }
    let mut operand = operand.clone();
    for term in operand.terms.values_mut() {
        *term = layered_term(term, layer);
    }
    Syntax::Application(operator.clone(), operand)
}

/// A read's term, as [`within`] reads it in `layer`.
fn layered_term(term: &Syntax, layer: &Syntax) -> Syntax {
    let word = match term {
        Syntax::Application(wrapper, _) => match &**wrapper {
            Syntax::Constant(Value::Entity(label)) => label.as_str().strip_suffix(':'),
            _ => None,
        },
        _ => None,
    };
    match (word, term) {
        // An entry's key wraps the layer, as the engine reads one.
        (Some("entry"), Syntax::Application(wrapper, inner)) => Syntax::Application(
            wrapper.clone(),
            Parameters {
                items: inner
                    .items
                    .iter()
                    .map(|item| layered_term(item, layer))
                    .collect(),
                terms: inner.terms.clone(),
            },
        ),
        (Some(word), _) if word == crate::primitive::IN || word == crate::primitive::CHANNEL => {
            term.clone()
        }
        (Some("distinct"), _) => term.clone(),
        _ if crate::phase::wrapped(term, "distinct").is_some() => term.clone(),
        _ => match crate::syntax::entity(&format!("{}:", crate::primitive::IN)) {
            Ok(label) => Syntax::Application(
                Box::new(Syntax::Constant(label)),
                Parameters {
                    items: vec![term.clone()],
                    terms: BTreeMap::from([("at".into(), layer.clone())]),
                },
            ),
            Err(_) => term.clone(),
        },
    }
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
    // A field the read types, `{:title (text ?x)}`, asks for the term the
    // type is put on: the checker typed it.
    if let Some((_, inner)) = crate::phase::typed(pattern) {
        return bind(inner, value, bound);
    }
    // A member asked `(option ?x)` is asked of what the record holds of
    // it, a value or, in a callee's value, the member it holds optional.
    if let Some(inner) = crate::phase::option(pattern) {
        let held = crate::phase::option(value).unwrap_or(value);
        let held = crate::phase::typed(held).map_or(held, |(_, term)| term);
        return bind(inner, held, bound);
    }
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
                || match held.iter().find(|(field, _)| field == key) {
                    Some((_, held)) => bind(asked, held, bound),
                    // A member asked optional may be absent.
                    None => crate::phase::option(asked).is_some(),
                }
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
    if let Some((_, inner)) = crate::phase::typed(pattern) {
        return inner.clone();
    }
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

/// What an answer holds of what `pattern` asks, each variable `bound`
/// names put in ([`closed`]): a member asked `(option ?x)` holds what
/// the record holds of it, and is left out where the record holds none,
/// as a concept's answer leaves it out.
fn answered(pattern: &Syntax, bound: &BTreeMap<String, Syntax>) -> Syntax {
    let unheld = |asked: &Syntax| {
        crate::phase::option(asked)
            .is_some_and(|inner| names(inner).iter().any(|name| !bound.contains_key(name)))
    };
    let pattern = crate::phase::typed(pattern).map_or(pattern, |(_, inner)| inner);
    match pattern {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| {
                    !matches!(key, Syntax::Reference(word) if word == crate::pattern::REST)
                        && !unheld(value)
                })
                .map(|(key, value)| (key.clone(), answered(value, bound)))
                .collect(),
        ),
        other => match crate::phase::option(other) {
            Some(inner) => answered(inner, bound),
            None => filled(&closed(other), bound),
        },
    }
}

/// `tree` with each variable `bound` names put in.
pub(crate) fn filled(tree: &Syntax, bound: &BTreeMap<String, Syntax>) -> Syntax {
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
    ///
    /// A select naming its layer by a variable is refused,
    /// [`ShapeError::LayerVariable`].
    pub(crate) fn of(
        tree: &Syntax,
        shapes: &BTreeMap<String, Shaped>,
    ) -> Result<Option<Self>, ShapeError> {
        Self::read(tree, shapes).transpose()
    }

    /// [`Self::of`], `None` where `tree` is no such select.
    fn read(tree: &Syntax, shapes: &BTreeMap<String, Shaped>) -> Option<Result<Self, ShapeError>> {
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
        let (relation, subject, value, layer) = read_of(read)?;
        let shaped = shapes.get(&relation)?;
        if let Some(Syntax::Variable(name)) = layer {
            return Some(Err(ShapeError::LayerVariable {
                relation,
                layer: format!("?{name}"),
            }));
        }
        // A select names its layer, `:in :memory` where it names none:
        // the shape's body is read within it.
        let shaped = match layer {
            Some(layer) => shaped.within(layer),
            None => shaped.clone(),
        };
        Some(Ok(Self {
            shaped,
            subject: subject.clone(),
            value: value.clone(),
            said: None,
        }))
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
                let filled = answered(&self.value, &bound);
                if let Some(relation) = &self.said {
                    let relation = crate::syntax::entity(&format!("{relation}:"))
                        .map(Syntax::Constant)
                        .unwrap_or_else(|_| Syntax::Reference(relation.clone()));
                    return Some(Syntax::Application(
                        Box::new(subject),
                        Parameters {
                            items: vec![relation, filled],
                            ..Parameters::default()
                        },
                    ));
                }
                Some(Syntax::Application(
                    Box::new(Syntax::Reference(domain.to_string())),
                    Parameters {
                        items: vec![subject],
                        terms: BTreeMap::from([(name.to_string(), filled)]),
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

    /// The query of each level its fold keeps, as [`Self::leveled`]
    /// lowers them: what its reads ask of the store. What they leave out
    /// the levels say themselves ([`Self::answer_reported`]).
    #[cfg(feature = "repository")]
    pub fn queries(&self) -> Result<Vec<dialog_query::query::PremiseQuery>, Error> {
        let entity = self.entity();
        let entity = entity.as_ref().or(self.shaped.constant());
        Ok(
            super::lower::Lowered::all(self.shaped.layered(), self.shaped.lines(), entity)?
                .into_iter()
                .flat_map(|lowered| lowered.queries)
                .collect(),
        )
    }

    /// Its answers now, read from `live`: the first frame of a new
    /// subscription, folded.
    #[cfg(feature = "repository")]
    pub async fn answer<E: crate::live::Reader>(
        &self,
        live: &crate::live::Live,
        env: &E,
    ) -> Result<Vec<Syntax>, crate::live::LiveError> {
        Ok(self.answer_reported(live, env).await?.0)
    }

    /// [`answer`](Self::answer), and what the evaluation that gave the
    /// rows left out, each once: read from the levels it polled, so
    /// nothing is evaluated twice.
    #[cfg(feature = "repository")]
    pub async fn answer_reported<E: crate::live::Reader>(
        &self,
        live: &crate::live::Live,
        env: &E,
    ) -> Result<(Vec<Syntax>, Vec<crate::store::LeftOut>), crate::live::LiveError> {
        let mut leveled = self.leveled(live)?;
        let mut mount = super::mount::Mount::new(leveled.chains().to_vec())?;
        let mut host = self.shaped.host();
        host.apply(&mount.apply(leveled.poll(env).await?)?)?;
        Ok((self.rows(&host), leveled.left_out()))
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
    // A variable another premise reads, that no other read of a shaped
    // rule reads: a call binding it to one of the callee's variables
    // may stand for it there too, `(?title != "x")` beside the call.
    let filtered_elsewhere = |at: usize, name: &String| {
        premises.iter().enumerate().all(|(other, premise)| {
            other == at || !names(premise).contains(name) || reads(premise, shapes).is_none()
        })
    };
    let mut value = value.clone();
    let mut kept = Vec::new();
    let mut plain: BTreeMap<String, Syntax> = BTreeMap::new();
    let mut calls = 0;
    for (at, premise) in premises.iter().enumerate() {
        let call = read_of(premise).and_then(|(relation, subject, term, layer)| {
            let callee = shapes.get(&relation)?;
            let placed = names(term);
            // A record asked by constants alone, `{:name "Home"}`, is a
            // call too: its subject or nothing.
            let whole = (!placed.is_empty() || matches!(term, Syntax::Map(_)))
                && placed.iter().all(|name| {
                    (shown.contains(name) && !read_elsewhere(at, name))
                        || (read_elsewhere(at, name) && filtered_elsewhere(at, name))
                });
            whole.then_some((callee, subject, term, layer))
        });
        let Some((callee, subject, term, layer)) = call else {
            kept.push(premise.clone());
            continue;
        };
        if let Some(Syntax::Variable(name)) = layer {
            return Err(ShapeError::LayerVariable {
                relation: callee.name.clone(),
                layer: format!("?{name}"),
            });
        }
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
        // A field the read gives as a constant, `{:status :todo}`, where
        // the callee holds a variable of its own: that variable is the
        // constant throughout the call.
        if let (Syntax::Map(asked), Syntax::Map(held)) = (term, &callee.value) {
            for (key, asked) in asked {
                let asked = crate::phase::typed(asked).map_or(asked, |(_, inner)| inner);
                if let (Syntax::Constant(_), Some((_, Syntax::Variable(name)))) =
                    (asked, held.iter().find(|(held, _)| held == key))
                {
                    renamed.insert(name.clone(), asked.clone());
                }
            }
        }
        let given = filled(&callee.value, &renamed);
        let mut bound = BTreeMap::new();
        if !bind(term, &given, &mut bound) {
            return Err(refused());
        }
        // A variable another premise reads stands there for what the
        // callee binds it to, which must be one value of its row: a
        // gathered field read so filters by the shape, and the read is
        // no call.
        let elsewhere: Vec<(&String, &Syntax)> = bound
            .iter()
            .filter(|(name, _)| read_elsewhere(at, name))
            .collect();
        if elsewhere
            .iter()
            .any(|(_, held)| !matches!(held, Syntax::Variable(_) | Syntax::Constant(_)))
        {
            calls -= 1;
            kept.push(premise.clone());
            continue;
        }
        plain.extend(
            elsewhere
                .into_iter()
                .map(|(name, held)| (name.clone(), held.clone())),
        );
        value = filled(&value, &bound);
        // A field the callee gathers, `{:tags (distinct ?t)}`, that the
        // read does not ask is no condition on its subject: it holds
        // zero rows or more. Its premises stay out, or the caller would
        // answer only the subjects having one.
        let asked: BTreeSet<String> = bound.values().flat_map(names).collect();
        let unasked = callee.unasked(&|name| {
            renamed
                .get(name)
                .is_some_and(|variable| names(variable).iter().any(|name| asked.contains(name)))
        });
        kept.extend(
            callee
                .premises
                .iter()
                .filter(|premise| !unasked.contains(premise))
                .map(|premise| filled(premise, &renamed))
                // A call read `:in` a layer places the callee's body
                // read within it.
                .map(|premise| match layer {
                    Some(layer) => within(&premise, layer),
                    None => premise,
                }),
        );
    }
    if calls == 0 && !repeats(&value) && !is_view(&value) {
        return Ok(None);
    }
    let kept: Vec<Syntax> = kept.iter().map(|premise| filled(premise, &plain)).collect();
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
    let closed = |name: &str| {
        fixed
            .get(name)
            .is_some_and(|parts| !parts.contains(&at) && !from.contains(name))
    };
    spread_from(from, read, &closed)
}

/// How far each variable is from `from`, in premises, never going on from
/// one that is `closed`.
fn spread_from(
    from: &BTreeSet<String>,
    read: &[Vec<String>],
    closed: &dyn Fn(&str) -> bool,
) -> BTreeMap<String, usize> {
    let mut far: BTreeMap<String, usize> = from.iter().map(|name| (name.clone(), 0)).collect();
    let mut edge: Vec<String> = from.iter().filter(|name| !closed(name)).cloned().collect();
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
                    if !closed(name) {
                        next.push(name.clone());
                    }
                }
            }
        }
        edge = next;
    }
    far
}

/// The variables that every way through the premises from `known` to one
/// of `to` goes through, never through one that is `closed`, and those of
/// `to` that no way leads to.
fn between(
    known: &BTreeSet<String>,
    to: &BTreeSet<String>,
    read: &[Vec<String>],
    closed: &dyn Fn(&str) -> bool,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let reached = spread_from(known, read, closed);
    let (led, apart): (BTreeSet<&String>, BTreeSet<&String>) = to
        .iter()
        .filter(|name| !known.contains(*name))
        .partition(|name| reached.contains_key(*name));
    let needed = reached
        .keys()
        .filter(|name| !known.contains(*name) && !closed(name))
        .filter(|name| {
            let without = spread_from(known, read, &|other| closed(other) || other == *name);
            led.iter()
                .any(|shown| *shown != *name && !without.contains_key(*shown))
        })
        .cloned()
        .collect();
    (needed, apart.into_iter().cloned().collect())
}

/// `among` with every part that stands below another of them left out:
/// the outermost on each line.
fn outermost(parts: &[Part], among: &BTreeSet<usize>) -> BTreeSet<usize> {
    among
        .iter()
        .copied()
        .filter(|part| {
            !among
                .iter()
                .any(|other| other != part && above(parts, *other, *part))
        })
        .collect()
}

/// A read as the analyzer writes one, `(domain subject name: term)`:
/// its relation, `domain/name`, its subject and its term as written,
/// the selector and the layer around it.
fn read_parts(tree: &Syntax) -> Option<(String, &Syntax, &Syntax)> {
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
    Some((format!("{domain}/{name}"), subject, term))
}

/// The label of a wrapper the analyzer puts around a read's term,
/// `(:one X)`, `(:in X at: :session)`, and what it wraps.
fn wrapper(term: &Syntax) -> Option<(&str, &Syntax, &Parameters)> {
    let Syntax::Application(operator, inner) = term else {
        return None;
    };
    let Syntax::Constant(Value::Entity(label)) = &**operator else {
        return None;
    };
    let label = label.as_str().strip_suffix(':')?;
    let [held] = inner.items.as_slice() else {
        return None;
    };
    Some((label, held, inner))
}

/// Whether a read of `relation` whose term is `term` holds one value of
/// its subject, as the engine elects it when it reads: `(:one …)` and an
/// elected `(:max …)` or `(:min …)`, and `(:many …)` of a relation
/// `functional` says the engine elects one value a subject of. A read
/// `:in` a layer a variable names holds one value a layer, so one of its
/// subject only once that layer is `fixed`. An entry of a keyed
/// collection or positional relation holds many.
fn one(
    term: &Syntax,
    relation: &str,
    fixed: &BTreeSet<String>,
    functional: &dyn Fn(&str) -> bool,
) -> bool {
    let mut term = term;
    while let Some((label, held, inner)) = wrapper(term) {
        match label {
            // One entry, its key a constant and named: the entry is the
            // attribute `<domain>/<key>`, read as its claim says, so a
            // claim with no star holds one member a key.
            "entry"
                if inner.terms.get("by").and_then(Syntax::as_label) == Some("name")
                    && inner
                        .terms
                        .get("key")
                        .is_some_and(|key| matches!(key, Syntax::Constant(_))) =>
            {
                term = held;
            }
            "entry" => return false,
            "one" | "max" | "min" => return true,
            "many" => return functional(relation),
            "in" if inner
                .terms
                .get("at")
                .is_some_and(|at| names(at).iter().any(|layer| !fixed.contains(layer))) =>
            {
                return false;
            }
            _ => term = held,
        }
    }
    false
}

/// The variables `premise` fixes once `fixed` are, by what the engine
/// enforces when it reads:
///
/// - a read of one value of its subject (see [`one`]) fixes its value's
///   once its subject is a fixed variable or a constant; a blank subject
///   ranges over every subject, and fixes nothing;
/// - a formula fixes its output, `is:`, once every one of its inputs is
///   fixed, whether written as one value or as a record of them;
/// - `entity/from` fixes its inputs once its output is fixed as well: the
///   entity it derives is of one record, so the entity gives the record,
///   as a subjectless fact's subject gives its value. No other formula
///   fixes an input;
/// - an equality, `==`, fixes either side once the other is fixed; a
///   comparison fixes nothing;
/// - nothing else fixes anything.
fn fixes(
    premise: &Syntax,
    fixed: &BTreeSet<String>,
    functional: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    let all_fixed = |tree: &Syntax| names(tree).iter().all(|name| fixed.contains(name));
    if let Syntax::Application(operator, operand) = premise
        && let Syntax::Reference(word) = &**operator
        && matches!(word.as_str(), "==" | "<" | "<=" | ">" | ">=")
    {
        if word != "==" {
            return Vec::new();
        }
        let (Some(left), Some(right)) = (operand.items.first(), operand.terms.get("is")) else {
            return Vec::new();
        };
        return match (all_fixed(left), all_fixed(right)) {
            (true, _) => names(right),
            (_, true) => names(left),
            _ => Vec::new(),
        };
    }
    if let Some((relation, subject, term)) = read_parts(premise) {
        let subject_fixed = match subject {
            Syntax::Variable(name) => fixed.contains(name),
            Syntax::Blank => false,
            _ => true,
        };
        return match subject_fixed && one(term, &relation, fixed, functional) {
            true => names(term),
            false => Vec::new(),
        };
    }
    // The entity `entity/from` derives is of the record it derives it
    // from and of no other: given the entity, the record is given, as a
    // subjectless fact's subject gives its value.
    if let Syntax::Application(operator, operand) = premise
        && operator.as_label() == Some("entity/from")
        && let Some(output) = operand.terms.get("is")
        && all_fixed(output)
    {
        let mut inputs: Vec<String> = operand
            .items
            .iter()
            .chain(
                operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "is")
                    .map(|(_, input)| input),
            )
            .flat_map(names)
            .collect();
        inputs.retain(|name| !fixed.contains(name));
        if !inputs.is_empty() {
            return inputs;
        }
    }
    if let Syntax::Application(operator, operand) = premise
        && matches!(&**operator, Syntax::Constant(Value::Entity(_)))
        && let Some(output) = operand.terms.get("is")
        && operand
            .items
            .iter()
            .chain(
                operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "is")
                    .map(|(_, input)| input),
            )
            .all(all_fixed)
    {
        return names(output);
    }
    Vec::new()
}

/// What `premises` determine from `fixed`: `fixed`, and every variable
/// a premise fixes from them, again until nothing more is fixed.
fn determined(
    fixed: &BTreeSet<String>,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> BTreeSet<String> {
    let mut fixed = fixed.clone();
    loop {
        let before = fixed.len();
        for premise in premises {
            for name in fixes(premise, &fixed, functional) {
                fixed.insert(name);
            }
        }
        if fixed.len() == before {
            return fixed;
        }
    }
}

/// The first variable of `value`, the head value of a rule of a relation
/// holding one value a subject `subject`, that `premises` do not
/// determine from the subject: one definition would give one subject
/// several candidates for it. A head that elects, `(max ?rank)` or
/// `(min ?rank)`, picks one whole candidate itself, and has none; an
/// aggregate gathers what it holds into one value.
pub(crate) fn undetermined(
    subject: &Syntax,
    value: &Syntax,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> Option<String> {
    if elects(value) {
        return None;
    }
    let fixed: BTreeSet<String> = names(subject).into_iter().collect();
    let fixed = determined(&fixed, premises, functional);
    let mut shown = Vec::new();
    bare(value, &mut shown);
    shown.into_iter().find(|name| !fixed.contains(name))
}

/// The variables of `tree` outside any application: an aggregate,
/// `(count ?todo)`, `(list ?title by: ?k)`, gathers its variables into
/// one value a subject.
fn bare(tree: &Syntax, into: &mut Vec<String>) {
    match tree {
        Syntax::Variable(name) => into.push(name.clone()),
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| bare(value, into)),
        Syntax::Tuple(items) => items.iter().for_each(|item| bare(item, into)),
        _ => {}
    }
}

/// Whether `tree` holds an election, `(max ?x)` or `(min ?x)`.
fn elects(tree: &Syntax) -> bool {
    match tree {
        Syntax::Application(operator, operand) => {
            matches!(&**operator, Syntax::Reference(word) if word == "max" || word == "min")
                || operand.items.iter().any(elects)
                || operand.terms.values().any(elects)
        }
        Syntax::Map(entries) => entries.iter().any(|(_, value)| elects(value)),
        Syntax::Tuple(items) => items.iter().any(elects),
        _ => false,
    }
}

/// The layer variables of the reads among `premises` read `:in ?layer`
/// whose subject `known` holds and whose layer it does not.
fn free_layers(premises: &[Syntax], known: &BTreeSet<String>) -> BTreeSet<String> {
    let mut layers = BTreeSet::new();
    for premise in premises {
        let Some((_, subject, mut term)) = read_parts(premise) else {
            continue;
        };
        let subject_known = match subject {
            Syntax::Variable(name) => known.contains(name),
            Syntax::Blank => false,
            _ => true,
        };
        if !subject_known {
            continue;
        }
        while let Some((label, held, inner)) = wrapper(term) {
            if label == "in"
                && let Some(at) = inner.terms.get("at")
            {
                layers.extend(names(at).into_iter().filter(|name| !known.contains(name)));
            }
            term = held;
        }
    }
    layers
}

/// Whether `key` is the one value a read among `premises` gives of a
/// subject that is a row's own and nothing above it fixes, the row's
/// entity: `(?t :todo/position ?at)`, where `?t` tells the rows apart.
/// Such a key orders the rows and tells none apart, since the row
/// determines it.
fn attributed(
    key: &str,
    premises: &[Syntax],
    fixed: &BTreeSet<String>,
    own: &dyn Fn(&String) -> bool,
    functional: &dyn Fn(&str) -> bool,
) -> bool {
    premises.iter().any(|premise| {
        let Some((_, Syntax::Variable(subject), term)) = read_parts(premise) else {
            return false;
        };
        if !own(subject) || fixed.contains(subject) || names(term) != [key.to_string()] {
            return false;
        }
        let mut known = fixed.clone();
        known.insert(subject.clone());
        fixes(premise, &known, functional)
            .iter()
            .any(|name| name == key)
    })
}

/// The entry of a keyed collection or positional relation `premise`
/// reads, `(?l :list/item {?k ?t})`: the variables of what it holds, `?t`,
/// and of its key, `?k`.
fn entry(premise: &Syntax) -> Option<(Vec<String>, Vec<String>)> {
    let (_, _, mut term) = read_parts(premise)?;
    while let Some((label, held, inner)) = wrapper(term) {
        if label == "entry" {
            let key = inner.terms.get("key").map(names).unwrap_or_default();
            return Some((names(held), key));
        }
        term = held;
    }
    None
}

/// The variables that each keyed spread, `... {?k ROW}`, introduces with
/// the entry whose key it names: `?k` and `?t` of `(?l :list/item {?k
/// ?t})`. Each of its rows is one entry, whatever else shows about them.
///
/// Where a spread inside it names a key of the same entry, a collection
/// keyed twice, what the entry holds is that spread's, and only the key is
/// this one's. A key of no entry, a value the rows stand in the order of,
/// is shown by the row too.
fn introduced(parts: &[Part], written: &[Syntax], premises: &[Syntax]) -> Vec<Vec<String>> {
    let keys: Vec<Option<String>> = (0..parts.len())
        .map(|at| {
            let (_, key) = spread::parts(&written[at]).filter(|_| at > 0)?;
            key.map(ToString::to_string)
        })
        .collect();
    let entries: Vec<(Vec<String>, Vec<String>)> = premises.iter().filter_map(entry).collect();
    (0..parts.len())
        .map(|at| {
            let Some(key) = &keys[at] else {
                return Vec::new();
            };
            let mut found = Vec::new();
            for (held, named) in &entries {
                if named != std::slice::from_ref(key) {
                    continue;
                }
                found.push(key.clone());
                let inside = (0..parts.len()).any(|other| {
                    above(parts, at, other)
                        && keys[other].as_ref().is_some_and(|key| held.contains(key))
                });
                if !inside {
                    found.extend(held.iter().cloned());
                }
            }
            // No entry has the key: a value the rows stand in the order of.
            if found.is_empty() {
                found.push(key.clone());
            }
            found
        })
        .collect()
}

/// Give out `premises` among `parts`, and tell each part's rows apart and
/// order them (`design/views/differential-subscriptions.md`, §3.1).
///
/// Each variable is of one part, or of several beside each other:
///
/// - the subject's are the root's, and what a part's row shows is that
///   part's, the outermost where a row shows what a row above it shows.
///   What a keyed spread's entry introduces counts as shown by its row
///   ([`introduced`]);
/// - any other is of the outermost row that cannot be had without it: each
///   way through the premises from what the rows above hold to something
///   the row shows goes through it ([`between`]). Several rows beside each
///   other may each need it, and each has its own, unless a row above
///   determines it: then it is that row's ([`give_out`]);
/// - one no row needs, a condition, is of the part it is fewest premises
///   from, the outermost on a line where two are as near, and never of a
///   row that leaves it open where a repeat inside it reaches it. One
///   nothing reaches is the root's.
///
/// So `(?l :list/board ?b) (?l :list/name ?ln)` puts `?l` with the lists
/// that show `?ln`, and `(?b :board/owner ?o) (?o :user/name ?n)` puts
/// `?o` with the root that shows `?n`, though a repeat reads it too.
///
/// A premise is read by the innermost part of its variables, so at the
/// outermost level where all of them are there. Where those are several
/// beside each other, it is read by each, a premise of the same rows
/// shown twice, unless two of its variables are each of one of them
/// alone: that premise would join two repeats' rows, and is refused as
/// [`ShapeError::Crossed`].
///
/// A part's identity is its own variables that nothing above it and no
/// read of one value determines ([`determined`]), never a repeat's
/// inside it; the root's is its subject, and a value it shows that the
/// subject does not determine is refused ([`ShapeError::Undetermined`]).
/// Its order is the key of the entry that introduces its rows, left out
/// of its identity; two such entries are refused
/// ([`ShapeError::Ordered`]).
fn assign(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> Result<(), ShapeError> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    // The variables each part shows, outermost first.
    let mut of: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    for name in names(subject) {
        of.insert(name, BTreeSet::from([0]));
    }
    let mut shown: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    let introduced = introduced(parts, written, premises);
    for (at, part) in parts.iter().enumerate() {
        for name in part.holes.iter().chain(&introduced[at]) {
            // A variable a row above shows is that row's; one a row
            // beside shows is of both.
            let beside = match of.get(name) {
                None => true,
                Some(owners) => owners
                    .iter()
                    .all(|owner| !above(parts, *owner, at) && !above(parts, at, *owner)),
            };
            if beside {
                of.entry(name.clone()).or_default().insert(at);
                shown[at].insert(name.clone());
            }
        }
    }
    give_out(parts, &shown, &mut of, subject, premises, &read, functional);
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
            return Err(ShapeError::Unread(spread::said(&written[at])));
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
        if let Some(hole) = parts[at].holes.iter().find(|name| !bound.contains(*name)) {
            return Err(ShapeError::Unbound(hole.clone()));
        }
    }
    // What tells each part's rows apart, and what orders them.
    for at in 0..parts.len() {
        let mut fixed: BTreeSet<String> = subject_names.iter().cloned().collect();
        let mut line = parts[at].parent;
        while let Some(part) = line {
            fixed.extend(
                of.iter()
                    .filter(|(_, owners)| owners.contains(&part))
                    .map(|(name, _)| name.clone()),
            );
            line = parts[part].parent;
        }
        let fixed = determined(&fixed, &parts[at].premises, functional);
        let own = |name: &String| of.get(name).is_some_and(|owners| owners.contains(&at));
        let mut ranged: Vec<String> = Vec::new();
        for premise in &parts[at].premises {
            for name in names(premise) {
                if own(&name) && !ranged.contains(&name) {
                    ranged.push(name);
                }
            }
        }
        for name in &parts[at].holes {
            if own(name) && !ranged.contains(name) {
                ranged.push(name.clone());
            }
        }
        if at == 0 {
            if let Some(hole) = parts[0].holes.iter().find(|hole| !fixed.contains(*hole)) {
                return Err(ShapeError::Undetermined(hole.clone()));
            }
            parts[0].identity = subject_names.clone();
            continue;
        }
        let mut keys = parts[at]
            .premises
            .iter()
            .filter_map(entry)
            .filter(|(held, _)| held.iter().any(|name| own(name) && !fixed.contains(name)))
            .map(|(_, key)| key);
        // Entries of several collections under one key stand in one order.
        let keyed = keys.next().unwrap_or_default();
        if keys.any(|key| key != keyed) {
            return Err(ShapeError::Ordered(spread::said(&written[at])));
        }
        // A keyed spread, `... {?at ROW}`, stands in the order of the key
        // of the entry that introduces its rows, and names that key; a
        // set, `... #{ROW}`, in the order of its rows' identity. Either
        // way the entry's key is no part of a row's identity: a member
        // under two keys is one row. Where no entry introduces the rows,
        // a keyed spread may stand in the order of a value the row reads
        // of its own entity, one a subject, `(?t :todo/position ?at)`: a
        // member of a reorderable set at the position it holds, which a
        // write of that value alone moves.
        let order = match spread::parts(&written[at]).and_then(|(_, key)| key) {
            None => Vec::new(),
            Some(key) if keyed.as_slice() == [key.to_string()] => keyed.clone(),
            Some(key)
                if keyed.is_empty()
                    && attributed(key, &parts[at].premises, &fixed, &own, functional) =>
            {
                vec![key.to_string()]
            }
            Some(key) => {
                return Err(ShapeError::Unkeyed(
                    spread::said(&written[at]),
                    key.to_string(),
                ));
            }
        };
        // Each variable in the order the premises name it that what is
        // told apart so far does not determine tells rows apart too; the
        // layer of a read `:in ?layer` of a subject told apart comes
        // first, since with it the read holds one value and determines it
        // (one row a layer, its value set in place).
        let mut identity: Vec<String> = Vec::new();
        let mut known = fixed.clone();
        let mut pending = ranged;
        loop {
            pending.retain(|name| !known.contains(name) && !keyed.contains(name));
            let layers = free_layers(&parts[at].premises, &known);
            let next = pending
                .iter()
                .find(|name| layers.contains(*name))
                .or_else(|| pending.first())
                .cloned();
            let Some(name) = next else {
                break;
            };
            known.insert(name.clone());
            known = determined(&known, &parts[at].premises, functional);
            identity.push(name);
        }
        let shows: BTreeSet<String> = parts[at]
            .holes
            .iter()
            .chain(order.iter().filter(|name| !keyed.contains(*name)))
            .filter(|name| own(name) && !keyed.contains(*name))
            .cloned()
            .collect();
        // A repeat inside reads them, or the entry holds them, which a row
        // of a keyed spread is one of.
        let kept: BTreeSet<String> = (0..parts.len())
            .filter(|other| *other != at && above(parts, at, *other))
            .flat_map(|other| parts[other].premises.iter().flat_map(names))
            .chain(introduced[at].iter().cloned())
            .collect();
        parts[at].identity = only_items(
            identity,
            &shows,
            &kept,
            &fixed,
            &parts[at].premises,
            functional,
        );
        parts[at].order = order;
    }
    Ok(())
}

/// The variables that are of a part `on` says, by `of`.
fn held(
    of: &BTreeMap<String, BTreeSet<usize>>,
    on: impl Fn(usize) -> bool,
) -> impl Iterator<Item = String> {
    of.iter()
        .filter(move |(_, owners)| owners.iter().any(|owner| on(*owner)))
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>()
        .into_iter()
}

/// Give each variable that no row shows a part, in `of`, which holds those
/// that are shown (see [`assign`]).
fn give_out(
    parts: &[Part],
    shown: &[BTreeSet<String>],
    of: &mut BTreeMap<String, BTreeSet<usize>>,
    subject: &Syntax,
    premises: &[Syntax],
    read: &[Vec<String>],
    functional: &dyn Fn(&str) -> bool,
) {
    let fixed = of.clone();
    let near: Vec<BTreeMap<String, usize>> = shown
        .iter()
        .enumerate()
        .map(|(at, from)| reach(at, from, read, &fixed))
        .collect();
    // What each row needs, the rows above it first: a part stands after
    // the one it is in.
    for at in 0..parts.len() {
        let known: BTreeSet<String> = names(subject)
            .into_iter()
            .chain(held(of, |owner| owner != at && above(parts, owner, at)))
            .collect();
        let closed = |name: &str| {
            !known.contains(name) && fixed.get(name).is_some_and(|owners| !owners.contains(&at))
        };
        let (mut needed, apart) = between(&known, &shown[at], read, &closed);
        // Nothing above leads to what the row shows: what gives it is the
        // row's, unless a repeat inside is as near to it, or one beside it
        // nearer.
        for (name, far) in &near[at] {
            let nearest = (0..parts.len())
                .filter(|other| !above(parts, *other, at))
                .all(|other| match near[other].get(name) {
                    Some(there) if above(parts, at, other) => far < there,
                    Some(there) => far <= there,
                    None => true,
                });
            let gives = || {
                let from = BTreeSet::from([name.clone()]);
                !determined(&from, premises, functional).is_disjoint(&apart)
            };
            if !apart.is_empty() && !closed(name) && !known.contains(name) && nearest && gives() {
                needed.insert(name.clone());
            }
        }
        for name in needed {
            if !fixed.contains_key(&name) {
                of.entry(name).or_default().insert(at);
            }
        }
    }
    // One that a row above determines is one thing for every row inside
    // it: that row's where several inside need it, or where it is as near.
    let hidden: Vec<String> = of
        .keys()
        .filter(|name| !fixed.contains_key(*name))
        .cloned()
        .collect();
    for name in hidden {
        for at in 0..parts.len() {
            let owners = &of[&name];
            if owners.contains(&at) || !owners.iter().all(|owner| above(parts, at, *owner)) {
                continue;
            }
            let known = names(subject)
                .into_iter()
                .chain(held(of, |owner| above(parts, owner, at)))
                .collect();
            if !determined(&known, premises, functional).contains(&name) {
                continue;
            }
            let innermost_above = !parts[at]
                .children
                .iter()
                .any(|child| owners.iter().all(|owner| above(parts, *child, *owner)));
            let several = owners.len() > 1 && innermost_above;
            let least = owners
                .iter()
                .filter_map(|owner| near[*owner].get(&name))
                .min();
            let nearer = match (near[at].get(&name), least) {
                (Some(here), Some(least)) => here <= least,
                _ => false,
            };
            if several || nearer {
                of.insert(name.clone(), BTreeSet::from([at]));
                break;
            }
        }
    }
    // What no row needs.
    let given = of.clone();
    let mut own: Vec<BTreeSet<String>> = (0..parts.len())
        .map(|at| held(&given, |owner| owner == at).collect())
        .collect();
    own[0].extend(names(subject));
    let near: Vec<BTreeMap<String, usize>> = own
        .iter()
        .enumerate()
        .map(|(at, from)| reach(at, from, read, &given))
        .collect();
    let settled: Vec<BTreeSet<String>> = (0..parts.len())
        .map(|at| {
            let known = (0..parts.len())
                .filter(|part| above(parts, *part, at))
                .flat_map(|part| own[part].iter().cloned())
                .collect();
            determined(&known, premises, functional)
        })
        .collect();
    for name in read.iter().flatten() {
        if of.contains_key(name) {
            continue;
        }
        let reached: Vec<(usize, usize)> = near
            .iter()
            .enumerate()
            .filter_map(|(at, far)| Some((at, *far.get(name)?)))
            .collect();
        let left: Vec<(usize, usize)> = reached
            .iter()
            .copied()
            .filter(|(at, _)| {
                let inside = |other: usize| other != *at && above(parts, *at, other);
                settled[*at].contains(name) || !reached.iter().any(|(other, _)| inside(*other))
            })
            .collect();
        let least = left.iter().map(|(_, far)| *far).min();
        let nearest = left
            .iter()
            .filter(|(_, far)| Some(*far) == least)
            .map(|(at, _)| *at)
            .collect();
        let nearest = match least {
            Some(_) => outermost(parts, &nearest),
            None => BTreeSet::from([0]),
        };
        of.insert(name.clone(), nearest);
    }
}

/// `identity` without the variables that only led to what a row shows: one
/// is left out where the others still determine all of `shows`, unless it is
/// one of `kept`. A value shown that is no entity has no identity of its
/// own, and keeps what a premise names beside it, which holds it.
fn only_items(
    identity: Vec<String>,
    shows: &BTreeSet<String>,
    kept: &BTreeSet<String>,
    fixed: &BTreeSet<String>,
    premises: &[Syntax],
    functional: &dyn Fn(&str) -> bool,
) -> Vec<String> {
    // A row that shows nothing is one of all that leads to it.
    if shows.is_empty() {
        return identity;
    }
    let entity = |name: &String| {
        premises.iter().any(|premise| {
            read_parts(premise).is_some_and(|(_, subject, term)| {
                matches!(subject, Syntax::Variable(subject) if subject == name)
                    || typed_entity(term, name)
            })
        })
    };
    let values: Vec<&String> = identity
        .iter()
        .filter(|name| shows.contains(*name) && !entity(name))
        .collect();
    let holds = |name: &String| {
        premises
            .iter()
            .map(names)
            .any(|names| names.contains(name) && values.iter().any(|value| names.contains(*value)))
    };
    let mut left = identity.clone();
    for name in &identity {
        if shows.contains(name) || kept.contains(name) || holds(name) {
            continue;
        }
        let without = left.iter().filter(|other| *other != name).cloned();
        let without = determined(
            &fixed.iter().cloned().chain(without).collect(),
            premises,
            functional,
        );
        if shows.is_subset(&without) {
            left.retain(|other| other != name);
        }
    }
    left
}

/// Whether the read's term `term` types the variable `name` as an entity,
/// `(:entity ?name)`.
fn typed_entity(term: &Syntax, name: &str) -> bool {
    let Syntax::Application(operator, inner) = term else {
        return false;
    };
    let typed = operator.as_label().or_else(|| match &**operator {
        Syntax::Constant(Value::Entity(label)) => label.as_str().strip_suffix(':'),
        _ => None,
    });
    inner.items.iter().any(|held| match held {
        Syntax::Variable(held) => typed == Some("entity") && held == name,
        held => typed_entity(held, name),
    })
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
            gathered: None,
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
    into[index].0.order = line.iter().map(|at| parts[*at].order.clone()).collect();
    let last = &parts[*line.last().expect("a line has a part")];
    if let (Some(gather), Shape::Hole(of)) = (last.gather, &last.row) {
        into[index].0.gathered = Some(super::mount::Gathered {
            of: of.clone(),
            hole: gather.hole(of),
            count: gather == spread::Gather::Count,
        });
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
            .map(|root| {
                (
                    root.key.clone(),
                    as_written(&self.render(&self.parts[0].row, &[root])),
                )
            })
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
            // A member that may be missing, `:due (option ?due)`, is
            // left out of the record where the row holds no value of it.
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .filter_map(|(key, value)| {
                        let rendered = self.render(value, rows);
                        let absent = optional(value).is_some() && rendered == Syntax::Blank;
                        (!absent).then(|| (key.clone(), rendered))
                    })
                    .collect(),
            ),
            // A term's type and its option are what the rule's premises
            // read it as; the value holds the term.
            Shape::Apply(..) if let Some(inner) = optional(shape).or_else(|| untyped(shape)) => {
                self.render(inner, rows)
            }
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
            Shape::Gathered(part) => self.gathered(*part, rows),
        }
    }

    /// What the innermost of `rows` gathers of the rows of `part`: the
    /// set of their values, `#{}` for none, or their count.
    fn gathered(&self, part: usize, rows: &[&Row]) -> Syntax {
        let shape = &self.parts[part];
        let (Some(gather), Shape::Hole(of)) = (shape.gather, &shape.row) else {
            return Syntax::Blank;
        };
        let held = match Self::hole(&gather.hole(of), rows) {
            Syntax::Constant(value) => Some(value),
            _ => None,
        };
        as_gathered(gather, held.as_ref())
    }
}

/// What `(option x)` in a value's shape holds.
fn optional(shape: &Shape) -> Option<&Shape> {
    match shape {
        Shape::Apply(operator, items, terms)
            if terms.is_empty()
                && matches!(&**operator, Syntax::Reference(word) if word == "option") =>
        {
            match items.as_slice() {
                [inner] => Some(inner),
                _ => None,
            }
        }
        _ => None,
    }
}

/// What a typed term in a value's shape, `(text ?x)`, holds.
fn untyped(shape: &Shape) -> Option<&Shape> {
    match shape {
        Shape::Apply(operator, items, terms)
            if terms.is_empty()
                && matches!(&**operator, Syntax::Reference(word)
                    if crate::primitive::TYPES.contains(&word.as_str())) =>
        {
            match items.as_slice() {
                [inner @ Shape::Hole(_)] => Some(inner),
                _ => None,
            }
        }
        _ => None,
    }
}

/// What a row holding `held` as what it gathers shows: the set of its
/// members, `#{}` for none, or the count, 0 for none.
pub(crate) fn as_gathered(gather: spread::Gather, held: Option<&Value>) -> Syntax {
    match (gather, held) {
        (spread::Gather::Distinct, Some(Value::Composite(members))) => set_of(
            members
                .items()
                .map(|member| crate::compile::written(&member)),
        ),
        (spread::Gather::Distinct, _) => set_of(std::iter::empty()),
        (spread::Gather::Count, None) => Syntax::Constant(Value::UnsignedInt(0)),
        (spread::Gather::Count, Some(count)) => Syntax::Constant(count.clone()),
    }
}

/// The set of `members`, in the order given; `#{}` where there is none.
pub(crate) fn set_of(members: impl Iterator<Item = Syntax>) -> Syntax {
    let entries: Vec<(Syntax, Syntax)> = members
        .map(|member| (Syntax::Reference(String::new()), member))
        .collect();
    match entries.is_empty() {
        true => Syntax::Map(vec![(Syntax::Reference(String::new()), Syntax::Blank)]),
        false => Syntax::Map(entries),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    fn one(text: &str) -> Syntax {
        parse(text).unwrap().remove(0)
    }

    /// `value` of `?b` over `premises`, laid out, no relation holding one
    /// value unless its read says so.
    fn shaped(value: &str, premises: &[&str]) -> Result<Shaped, ShapeError> {
        shaped_with(value, premises, &|_| false)
    }

    /// `value` of `?b` over `premises`, laid out, with `functional` the
    /// relations that hold one value of their subject.
    fn shaped_with(
        value: &str,
        premises: &[&str],
        functional: &dyn Fn(&str) -> bool,
    ) -> Result<Shaped, ShapeError> {
        Shaped::new(
            "app.board/view",
            &Syntax::Variable("b".into()),
            &spread::collapsed(&one(value))?,
            premises.iter().map(|premise| one(premise)).collect(),
            functional,
        )
    }

    fn identities(shaped: &Shaped) -> Vec<Vec<String>> {
        shaped
            .parts
            .iter()
            .map(|part| part.identity.clone())
            .collect()
    }

    fn read(shaped: &Shaped, part: usize) -> Vec<String> {
        shaped.parts[part]
            .premises
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn it_gives_each_repeat_the_premises_only_its_row_names() {
        let shaped = shaped(
            "{:name ?bn :lists [... #{{:name ?ln :cards [... #{{:title ?ct}}]}}]}",
            &[
                "(board ?b name: (:one ?bn))",
                "(list ?l board: (:one ?b))",
                "(list ?l name: (:one ?ln))",
                "(card ?c list: (:one ?l))",
                "(card ?c title: (:one ?ct))",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2]);
        // A row is told apart by its entity, which determines the rest of
        // what it shows, and no entry orders it.
        assert_eq!(identities(&shaped), [vec!["b"], vec!["l"], vec!["c"]]);
        let [(chain, _)] = shaped.chains.as_slice() else {
            panic!("one chain: {:?}", shaped.chains);
        };
        assert_eq!(chain.order, [Vec::<String>::new(), vec![], vec![]]);
    }

    /// A row is told apart by each variable, in the order the premises
    /// name them, that those before it do not determine: a read of one
    /// value of a subject told apart adds nothing, a read of many does.
    #[test]
    fn it_tells_rows_apart_by_what_their_variables_do_not_determine() {
        let shaped = shaped(
            "{:titles [... #{?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        let shaped = shaped_with(
            "{:titles [... #{?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:many ?title))",
            ],
            &|_| false,
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t", "title"]);
        // A read of many of a relation that holds one, an unstarred
        // concept or claim, determines its value.
        let shaped = shaped_with(
            "{:titles [... #{?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:many ?title))",
            ],
            &|relation| relation == "todo/title",
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
    }

    /// A formula determines its outputs once its inputs are.
    #[test]
    fn it_takes_a_formula_of_what_is_told_apart_as_determined() {
        let shaped = shaped(
            "{:todos [... #{{:done ?d :open ?u}}]}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t done: (:one ?d))",
                "(:boolean/not ?d is: ?u)",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
    }

    /// The rows an entry of a keyed collection introduces stand in the
    /// order of its key, which is left out of what tells them apart: a
    /// change of key alone moves a row.
    #[test]
    fn it_orders_the_rows_an_entry_introduces_by_its_key() {
        let shaped = shaped(
            "{:items [... {?k ?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        assert_eq!(shaped.parts[1].order, ["k"]);
    }

    #[test]
    fn it_refuses_rows_two_entries_would_order() {
        let refused = shaped(
            "{:items [... #{?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
                "(board ?b pin: (:entry (:one (:entity ?t)) key: ?p))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Ordered(_)), "{refused}");
    }

    /// The root is one row, told apart by its subject: what it shows its
    /// subject must determine.
    #[test]
    fn it_refuses_a_root_hole_its_subject_does_not_determine() {
        let refused = shaped("{:name ?n}", &["(board ?b name: (:many ?n))"]).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Undetermined(hole) if hole == "n"),
            "{refused}"
        );
        shaped_with(
            "{:name ?n}",
            &["(board ?b name: (:many ?n))"],
            &|relation| relation == "board/name",
        )
        .unwrap();
    }

    #[test]
    fn it_lays_a_chain_down_each_first_repeat_and_one_for_each_beside_it() {
        let shaped = shaped(
            "{:cards [... #{{:title ?ct :items [... #{?it}] :tags [... #{?gt}]}}]}",
            &[
                "(board ?b name: (:one _))",
                "(card ?c board: (:one ?b))",
                "(card ?c title: (:one ?ct))",
                "(item ?i card: (:one ?c))",
                "(item ?i text: (:one ?it))",
                "(tag ?g card: (:one ?c))",
                "(tag ?g text: (:one ?gt))",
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
            "{:items [... #{?it}] :tags [... #{?gt}]}",
            &[
                "(board ?b name: (:one _))",
                "(item ?i text: (:one ?it))",
                "(tag ?g text: (:one ?gt))",
                "(item ?i tag: (:one ?g))",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Crossed { premise } if premise == "(item ?i tag: (:one ?g))"),
            "{refused}"
        );
    }

    #[test]
    fn it_gives_each_of_two_repeats_of_the_same_rows_the_premises_of_both() {
        let shaped = shaped(
            "{:a [... #{?t}] :b [... #{?t}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b item: (:many ?x))",
                "(item ?x title: (:one ?t))",
            ],
        )
        .unwrap();
        assert_eq!(read(&shaped, 0), ["(board ?b name: (:one _))"]);
        assert_eq!(
            read(&shaped, 1),
            ["(board ?b item: (:many ?x))", "(item ?x title: (:one ?t))"]
        );
        assert_eq!(read(&shaped, 2), read(&shaped, 1));
        assert_eq!(shaped.parts[1].identity, ["x"]);
    }

    /// Example (i) of the design note: each repeat's entity is its own,
    /// found by what it shows, and its rows are told apart by it, never
    /// by the variables of a repeat inside it.
    #[test]
    fn it_gives_out_example_i() {
        let shaped = shaped(
            "{:name ?bn :lists [... #{{:name ?ln :cards [... #{{:title ?ct :items [... #{{:text ?it :done ?id}}] :tags [... #{{:tag ?gt}}]}}]}}]}",
            &[
                "(board ?b name: (:one ?bn))",
                "(list ?l board: (:one ?b))",
                "(list ?l name: (:one ?ln))",
                "(card ?c list: (:one ?l))",
                "(card ?c title: (:one ?ct))",
                "(item ?i card: (:one ?c))",
                "(item ?i text: (:one ?it))",
                "(item ?i done: (:one ?id))",
                "(tag ?g card: (:one ?c))",
                "(tag ?g text: (:one ?gt))",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = shaped
            .parts
            .iter()
            .map(|part| part.premises.len())
            .collect();
        assert_eq!(premises, [1, 2, 2, 3, 2]);
        assert_eq!(
            identities(&shaped),
            [vec!["b"], vec!["l"], vec!["c"], vec!["i"], vec!["g"]]
        );
    }

    #[test]
    fn it_refuses_a_repeat_no_premise_reads() {
        let refused = shaped("{:items [... #{?it}]}", &["(board ?b name: (:one _))"]).unwrap_err();
        assert!(matches!(refused, ShapeError::Unread(_)), "{refused}");
    }

    /// A repeat joined on a variable its parent reads and does not show:
    /// the variable is the parent's, so the premise that binds it stays
    /// there, and the repeat reads it.
    #[test]
    fn it_joins_a_repeat_on_a_variable_a_row_above_it_reads() {
        let shaped = shaped(
            "{:name ?n :items [... #{?it}]}",
            &[
                "(board ?b owner: (:one ?o))",
                "(user ?o name: (:one ?n))",
                "(item ?i owner: (:one ?o))",
                "(item ?i text: (:one ?it))",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            ["(board ?b owner: (:one ?o))", "(user ?o name: (:one ?n))"]
        );
        assert_eq!(
            read(&shaped, 1),
            ["(item ?i owner: (:one ?o))", "(item ?i text: (:one ?it))"]
        );
        assert_eq!(shaped.parts[1].identity, ["i"]);
    }

    /// A variable as near what the root shows as what a repeat shows is
    /// the root's: the root reads it once, and the repeat's rows take it
    /// fixed, so it does not tell them apart.
    #[test]
    fn it_gives_a_variable_shared_by_the_root_and_a_repeat_to_the_root() {
        let shaped = shaped(
            "{:owner ?n :items [... #{?x}]}",
            &[
                "(board ?b owner: (:one ?o))",
                "(user ?o name: (:one ?n))",
                "(user ?o item: (:many ?x))",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            ["(board ?b owner: (:one ?o))", "(user ?o name: (:one ?n))"]
        );
        assert_eq!(read(&shaped, 1), ["(user ?o item: (:many ?x))"]);
        assert_eq!(identities(&shaped), [vec!["b"], vec!["x"]]);
    }

    /// A premise of the variables of a row above alone stays there.
    #[test]
    fn it_keeps_a_premise_of_a_row_above_with_it() {
        let shaped = shaped(
            "{:items [... #{?it}]}",
            &[
                "(board ?b open: (:one true))",
                "(item ?i board: (:one ?b))",
                "(item ?i text: (:one ?it))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[0].premises.len(), 1);
        assert_eq!(shaped.parts[1].premises.len(), 2);
    }

    /// A repetition is a spread: `(... ROW)` is no spread, so a value
    /// holding it is refused by the ordinary rule it breaks (an
    /// undetermined hole), never by a special refusal written for it.
    #[test]
    fn it_refuses_a_repeat_written_as_the_retired_form() {
        for value in [
            "{:items (... ?it)}",
            "{:items (... ?it key: ?i)}",
            "{:items (... ?it by: ?it)}",
            "{:items (... {:text ?it} key: ?i)}",
            "{:items (... text: ?it)}",
        ] {
            let refused = shaped(
                value,
                &["(board ?b name: (:one _))", "(item ?i text: (:one ?it))"],
            )
            .unwrap_err();
            assert!(
                matches!(refused, ShapeError::Undetermined(_)),
                "{value}: {refused}"
            );
        }
    }

    /// A keyed spread names the key of the entry that introduces its rows;
    /// any other variable is refused, and so is a key where no entry
    /// introduces them that is no value the row reads of its own entity
    /// (the row's entity itself here).
    #[test]
    fn it_refuses_a_keyed_spread_whose_key_is_no_entrys() {
        let premises = [
            "(board ?b name: (:one _))",
            "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
            "(todo ?t title: (:one ?title))",
        ];
        let refused = shaped("{:items [... {?title ?title}]}", &premises).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unkeyed(_, key) if key == "title"),
            "{refused}"
        );
        let refused = shaped(
            "{:items [... {?t ?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(todo ?t board: (:one ?b))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unkeyed(_, key) if key == "t"),
            "{refused}"
        );
    }

    /// Where no entry introduces the rows, a keyed spread stands in the
    /// order of a value the row reads of its own entity, one a subject,
    /// `(?t :todo/position ?p)`: a member of a reorderable set at the
    /// position it holds. The key orders the rows and tells none apart.
    #[test]
    fn it_orders_rows_by_a_value_one_a_subject_their_entity_reads() {
        let shaped = shaped_with(
            "{:items [... {?p ?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b todo: (:many (:entity ?t)))",
                "(todo ?t position: (:one ?p))",
                "(todo ?t title: (:one ?title))",
            ],
            &|relation| relation == "todo/position" || relation == "todo/title",
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        assert_eq!(shaped.parts[1].order, ["p"]);
    }

    /// A value the row's entity holds several of orders no rows: a
    /// member would stand at each, so the key is refused as no entry's.
    /// So is one read of an entity the row does not tell apart by.
    #[test]
    fn it_refuses_a_keyed_spread_by_a_value_its_row_holds_several_of() {
        let refused = shaped(
            "{:items [... {?p ?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b todo: (:many (:entity ?t)))",
                "(todo ?t tag: (:many ?p))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unkeyed(_, key) if key == "p"),
            "{refused}"
        );
        let refused = shaped(
            "{:items [... {?p ?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b position: (:one ?p))",
                "(board ?b todo: (:many (:entity ?t)))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unkeyed(_, key) if key == "p"),
            "{refused}"
        );
    }

    /// A set over the entries of a keyed collection stands in the order
    /// of its rows' identity, and the entry's key tells no row apart: a
    /// member under two keys is one row.
    #[test]
    fn it_orders_a_set_by_identity_and_leaves_the_entrys_key_out_of_it() {
        let shaped = shaped(
            "{:items [... #{?title}]}",
            &[
                "(board ?b name: (:one _))",
                "(board ?b item: (:entry (:one (:entity ?t)) key: ?k))",
                "(todo ?t title: (:one ?title))",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        assert!(shaped.parts[1].order.is_empty());
    }

    /// A repeat's row written as a record is a value, and keeps the order
    /// its author wrote its fields in: `{:text … :done …}`, not sorted.
    #[test]
    fn it_keeps_a_record_rows_fields_in_the_order_written() {
        let shaped = shaped(
            "{:items [... #{{:text ?it :done ?id}}]}",
            &[
                "(board ?b name: (:one _))",
                "(item ?i board: (:one ?b))",
                "(item ?i text: (:one ?it))",
                "(item ?i done: (:one ?id))",
            ],
        )
        .unwrap();
        let Shape::Record(fields) = &shaped.parts[1].row else {
            panic!("a record row: {:?}", shaped.parts[1].row);
        };
        let names: Vec<String> = fields
            .iter()
            .map(|(key, _)| key.to_string().trim_start_matches(':').to_string())
            .collect();
        assert_eq!(names, ["text", "done"]);
    }

    #[test]
    fn it_refuses_a_root_hole_no_premise_binds() {
        let refused = shaped(
            "{:name ?n :items [... #{?it}]}",
            &["(item ?i text: (:one ?it))"],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unbound(hole) if hole == "n"),
            "{refused}"
        );
    }
}
