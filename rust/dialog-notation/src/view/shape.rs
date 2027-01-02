//! A structured result and its static shape, laid out as levels
//! (`design/views/differential-subscriptions.md`).
//!
//! A rule whose head's value is a literal with holes and spreads of rows,
//!
//! ```clj
//! (rule (deduce (?b :app.board/view {:name  ?bn
//!                                    :lists [... (distinct {:name ?ln})]}))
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
//! of its part that nothing above it determines. A set, `... (distinct
//! ROW)`, holds each row once, so its rows are told apart by what they show
//! alone, `?ln` here: two lists of one name are one row. In a keyed spread
//! what holds a value the row shows tells it apart too, `?l`, and the name is
//! left out, since a list has one. The rows of a keyed spread, `... (list ROW :by ?at)`, stand
//! in the order of the key of the keyed collection or positional
//! relation whose entry introduces them, and a change of that key alone
//! moves the row, which stays the row it was (`Edit::Move`); the rows of
//! a set, `... (distinct ROW)`, in the order of their identity.
//!
//! [`ValueHost`] folds the edits a [`Mount`](super::mount::Mount) makes
//! of a shape's frames into the value, which the conformance test
//! compares with what is expected of the rule.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use dialog_corpus::Value;
use dialog_query::DeductiveRule;
use thiserror::Error;

use super::lower::{Hole, Level, Line};
use super::mount::{Chain, Edit, Holes, Path, RowKey};
use super::plan::{Condition, Layer, Layered, Why};
use crate::Error;
use crate::compile::Defined;
use crate::phase::primitive::Definition;
use crate::primitive::{DISTINCT, FOLDS, IN, LIST, OPTIONAL, QUASIQUOTE, QUOTE, list_in_place};
use crate::syntax::{Parameters, Syntax};

pub(crate) mod branches;
mod placed;
mod said;
mod seen;
mod ways;
use branches::Branches;
pub(crate) use placed::placed;
use ways::Ways;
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
    /// What its row shows or stands in the order of that its identity does
    /// not determine: the key of an entry that holds the row's entity. An
    /// entity under several keys has one row, which shows the least.
    pub least: Vec<String>,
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

/// What is known of a value beside its premises.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Beside {
    /// The variables whose optional read was made required for what shows
    /// them ([`elided`]).
    pub needed: BTreeSet<String>,
    /// The variables that are the subjects of the rules put in ([`called`]):
    /// the value of each stands where it was read, so it names its subject
    /// though the subject is not shown.
    pub placed: BTreeSet<String>,
    /// Whether the relation holds several values a subject, `:my/row*`: what
    /// the value shows then tells one from another.
    pub many: bool,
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
    /// The variables of the reads that say which of its marked elements are
    /// drawn, and nothing of the rows they stand in ([`elided`]).
    beside: Beside,
    /// The parts, the root first.
    pub parts: Vec<Part>,
    /// One layer per part, the conditions of its level's query.
    pub(crate) layers: Vec<Layer>,
    /// The chains, each the parts down one line, as the mount takes
    /// them.
    chains: Vec<(Chain, Vec<usize>)>,
    /// What is worth saying of the shape without refusing it.
    pub warnings: Vec<String>,
    /// The rules of the folds its premises read (`crate::phase::fold`),
    /// laid on the overlay while its levels are kept, as a standing
    /// select lays its own: a peer that takes the stored fold rule away
    /// never makes a view count `0` or gather nothing.
    pub laid: Vec<DeductiveRule>,
    /// The rules it is stored as, the author's last ([`super::stored`]).
    pub stored: Vec<Defined<DeductiveRule>>,
    /// What [`stored`](Self::stored) was made of: its value and premises as
    /// written, a read of another shape a read, and the rule itself, without
    /// what is said about it.
    pub(crate) stored_of: Option<Arc<(Syntax, Vec<Syntax>, Definition)>>,
    /// The rule of the view this one supersedes, taken back where this one
    /// is stored: a page draws one view of a relation.
    pub replaced: Option<Box<DeductiveRule>>,
    /// The relations of other shapes its premises read, whether as calls or
    /// not.
    pub(crate) reads: BTreeSet<String>,
    /// Whether a premise of it, or of a rule put in it, reads another
    /// shape's value as it is stored where its rule could not be put in.
    pub(crate) held: bool,
    /// What was found out of it, once for it and its copies.
    once: Once,
}

/// A shape that says this, or that places one that does, cannot be lowered in
/// the crate's own tests. No form is known that compiles and cannot be.
#[cfg(test)]
pub(crate) const UNLOWERED: &str = "a text that cannot be lowered";

/// What is found out of a shape when it is asked. It follows from the rest of
/// the shape, so two that are the same but for it are equal.
#[derive(Clone, Default)]
struct Once(Arc<Found>);

#[derive(Default)]
struct Found {
    lowers: OnceLock<Result<(), ShapeError>>,
    #[cfg(feature = "repository")]
    weight: OnceLock<usize>,
}

impl PartialEq for Once {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl std::fmt::Debug for Once {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Once")
    }
}

impl Shaped {
    /// The rule its author wrote, of the rules it is stored as.
    pub fn rule(&self) -> Option<&DeductiveRule> {
        self.stored.last().map(|stored| &stored.rule)
    }

    /// Whether it is a view's, [`is_view`]: of several rules of one relation
    /// the page draws the latest. Of a list or a record all of them answer.
    pub(crate) fn is_view(&self) -> bool {
        is_view(&self.value) || is_passed(&self.value)
    }

    /// The premises it was written with, a read of another shape a read.
    pub(crate) fn stored_reads(&self) -> &[Syntax] {
        self.stored_of.as_deref().map_or(&[], |(_, reads, _)| reads)
    }
}

/// A shape that cannot be laid out as levels.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ShapeError {
    /// A repetition written otherwise than as a spread of rows: the
    /// retired `(... ROW)`, or `...` before what is no spread of rows.
    #[error(
        "{0}: `...` takes one collection: `[:ul ... (list [:li ?title] :by ?at)]` for the rows in \
         the order of `?at`, or `[:ul ... (distinct [:li ?title])]` for a set of rows. A row is \
         told apart by what it reads, so a spread writes no key of its own"
    )]
    Malformed(String),
    /// A record of one entry after `...` in a tuple, `... {?at ?x}`, which was
    /// how a list said its order: a record is no collection of rows.
    #[error(
        "{said}: `...` takes one collection, and `{{{key} {row}}}` is a record with one entry: \
         write `... (list {row} :by {key})`"
    )]
    Keyed {
        /// The spread, as it is written.
        said: String,
        /// What is listed.
        row: String,
        /// What it goes by.
        key: String,
    },
    /// A record of one entry after `...` in a tuple a condition reads by,
    /// `(?s :s/any [?a ... {?k ?v}])`: a condition takes no list apart by rows.
    #[error(
        "{0}: `...` takes one collection, and in a condition that is what the tuple holds from \
         there on: write `... ?rest`, and `(?rest collection-member ?item)` for each of its items"
    )]
    KeyedRead(String),
    /// A list or a set of elements in markup with no `...` before it, as it is
    /// written: an element holds its rows, and no list of them.
    #[error(
        "{0} in an element: an element holds the rows themselves, so write `...` before what \
         gathers them, `[:ul ... {0}]`"
    )]
    Undotted(String),
    /// A list that says no order, or goes by what is no variable.
    #[error(
        "{0}: a list says what is in it and the one variable it goes by, `(list ?x :by ?at)`; what \
         has no order is a set, `(distinct ?x)`"
    )]
    Unlisted(String),
    /// A variable after `...` in a tuple or a set that holds no one
    /// collection: it takes several values, or is typed as what is none.
    #[error(
        "... ?{0}: `...` takes one collection, and ?{0} is not one here: write \
         `... (distinct ?{0})` for the set of its values, `... (list ?{0} :by ?at)` for them in \
         the order of `?at`, or `?{0}` with no `...` for one value as one item"
    )]
    Scattered(String),
    /// A list after `...` in a set, which has no order.
    #[error(
        "{said}: a set has no order, so it takes no list: write `#{{... (distinct {row})}}` for a \
         set, or `[... {list}]` for a list"
    )]
    ListInSet {
        /// The part, as it is written.
        said: String,
        /// The list.
        list: String,
        /// What it lists.
        row: String,
    },
    /// A set or a list after `...` in a record, which takes the entries of a
    /// record.
    #[error(
        "... {0}: in a record `...` takes the entries of one record, `{{:a 1 ... ?record}}`, and \
         {0} has items and no keys: write it under a key, `{{:items {0}}}`"
    )]
    ListInRecord(String),
    /// A fold where nothing works it out: as a row, `[... (distinct
    /// (count ?t))]`, or where a member holds a fold it does not gather
    /// ([`spread::Gather`]).
    #[error("{fold} is not worked out in this place: {}", worked_out(fold, word, *concluded))]
    Folded {
        /// The fold, as it is written.
        fold: String,
        /// Its word.
        word: String,
        /// Whether a rule of its own concludes it.
        concluded: bool,
    },
    /// A list where a value stands: a rule names it in a premise.
    #[error("{0}")]
    Listed(String),
    /// A value the root shows that its subject does not determine: one
    /// subject would have several. The message names only what a head
    /// accepts and runs: a premise naming the greatest or the least of ?x,
    /// a concept electing so in its head, a read of a relation
    /// holding one value, a row of a spread: in markup an element a row,
    /// since a page draws each row as an element, and elsewhere the value;
    /// or what the values gather into one, how many there are, `(count
    /// ?x)`, and outside markup their set, `(distinct ?x)` (the
    /// maintainer, 2026-12-13: "use either something like (max ?s) or
    /// (distinct ?s) … so you conform to singular relation"). A read `:in`
    /// a free layer, `_` or a variable nothing else binds, is many however it
    /// elects (R45): the layer is named, or bound.
    #[error(
        "?{0} can take several values for one subject, and the relation is written as one. To keep \
         each of them, a rule writes the relation with a star, `:my/relation*`. To keep one, \
         name the greatest or the least of them, `(?one = (max ?{0}))` or `(?one = (min ?{0}))`, \
         and show that, or conclude it in a rule's head, `(max ?{0})` or `(min ?{0})`; \
         read ?{0} of the \
         relation named with no `*`, for its last value; show each as a row of a spread, in markup an \
         element a row, `[:ul ... (distinct [:li ?{0}])]`, and elsewhere `[... (distinct ?{0})]`; or \
         gather them into one value, how many there are, `(count ?{0})`, or outside markup \
         their set, `(distinct ?{0})`. Where ?{0} is read `:in _`, or `:in` a \
         variable nothing else binds, it is read in every layer, one value a layer: name the \
         layer, `:in :session`, or bind it by another premise, to read that layer's"
    )]
    Undetermined(String),
    /// What a record shows beside the greatest or the least of something, `{:age
    /// (max ?age) :name ?name}`, where its subject has several: the variable, the
    /// field that is gathered, and the record picked whole by it, which the
    /// author may have meant.
    #[error(
        "one subject has one value here, and ?{0} can take several for one subject: an aggregate \
         only affects what is inside its own parentheses, so {1} says nothing of which ?{0}. For \
         the one that goes with it write the record inside it, `{2}`; for an answer for each \
         ?{0}, star the relation"
    )]
    Unpicked(String, String, String),
    /// An entry of a keyed collection holding one value a key whose value,
    /// the variable, the premises do not determine from its subject and its
    /// key together. An entry takes no `(max ?x)`, `(count ?x)` or
    /// `(distinct ?x)`, in the head or where it is read, so the message
    /// names them only where a plain relation does.
    #[error(
        "?{0} can take several values for one key of one subject, and the collection is written as \
         one value a key. To keep each of them, a rule writes the collection with a star, \
         `:my/collection*`. To keep one, read ?{0} of a relation named with no `*`, for its last value, or of a \
         collection named with no `*`, at the key the head writes; or conclude one of them, \
         `(max ?{0})` or `(min ?{0})`, how many there are, `(count ?{0})`, or their set, \
         `(distinct ?{0})`, in the head of a rule of their own, and read that. Where ?{0} is read `:in _`, or `:in` a \
         variable nothing else binds, it is read in every layer, one value a layer: name the \
         layer, `:in :session`, or bind it by another premise, to read that layer's"
    )]
    UndeterminedEntry(String),
    /// A spread in a view's markup whose row is no element, the spread
    /// as written: text a row reads, `[:p ... (distinct ?title)]`, or a constant.
    /// A page places each row at an element, so a row that is none would
    /// stand nowhere; it is refused at the check rather than met when the
    /// page is mounted.
    #[error(
        "{0}: in markup, each row a spread holds stands at an element, so its row is one, \
         `[:ul ... (distinct [:li ?title])]`; text a row reads goes inside it"
    )]
    Unelemented(String),
    /// A set gathered in a view's markup, `[:p (distinct ?x)]`, the
    /// gathering as written: a page draws no set as text, and each of
    /// its members is drawn as an element of a spread.
    #[error(
        "{0}: markup draws no set as text: spread its members as elements, `[:ul ... \
         (distinct [:li ?x])]`, or show how many there are, `(count ?x)`"
    )]
    Unspread(String),
    /// A repeat whose rows two collections introduce, each a candidate
    /// for their order.
    #[error(
        "{0}: its rows come from two keyed collections or positional relations, and either could \
         order them: read the entries of one"
    )]
    Ordered(String),
    /// A list, `(list ROW :by ?at)`, whose key orders none of its rows:
    /// neither the key of the entry that introduces them nor a value they
    /// read, but an entity, a value of a row above or the key of an entry
    /// that introduces none.
    #[error(
        "{0}: its rows stand in the order of the key of the keyed collection or positional \
         relation whose entry introduces them, or of a value they read, and ?{1} is neither: write \
         the entry's key, as in `(?l :list/item* {{?at ?t}})` read by `(list ROW :by ?at)`, a value, \
         as in `(?t :todo/position ?at)`, or a set, `... (distinct ROW)`"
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
    /// A gather of what is named beside it: the gather, and the variable.
    #[error(
        "{0} is of all ?{1} at once, and ?{1} beside it is one of them: read them once more by a \
         name of their own, `?each`, and gather that, `(count ?each)`"
    )]
    Beside(String, String),
    /// A repeat each of whose elements shows a value that may be missing, and
    /// that shows nothing else: an element is left out where its value is
    /// missing, so the row is told by none of them.
    #[error(
        "{row} shows only what may be missing, {shown}, each left out where it has no value, \
         so nothing in the row says which rows there are: {instead}"
    )]
    Nameless {
        /// The repeat, as written.
        row: String,
        /// The variables it shows.
        shown: String,
        /// What to write instead.
        instead: String,
    },
    /// A variable of markup that may have no value, standing there as if it
    /// always had one.
    #[error(
        "?{variable} may be missing, and the markup shows it as if it were always there: write \
         `(option ?{variable})` to leave out the value alone{}",
        around.as_ref().map(|around| format!(", or `{around}` to leave out the element or part it \
         stands in")).unwrap_or_default()
    )]
    Unmarked {
        /// The variable.
        variable: String,
        /// What stands around it, marked, as an author may write it, where
        /// something could be left out with it.
        around: Option<String>,
    },
    /// The element of a page itself, marked as what may be left out.
    #[error(
        "{0} marks the whole page, and nothing stands around it to be left out of: mark an \
         element in it, or add a premise that needs the value, such as `(text ?note)`, and there \
         is no page without one"
    )]
    Outermost(String),
    /// A premise that neither the value nor a repeat of it reads. It is
    /// refused, not left out in silence.
    #[error("{premise} is read by no row of the value: leave it out, or show what it leads to")]
    Crossed {
        /// The premise.
        premise: String,
    },
    /// A variable a row shows, or keys or orders its rows by, that no
    /// premise of it or of a row above it binds.
    #[error("the value shows ?{0}, which no premise of its row or of a row above it binds")]
    Unbound(String),
    /// Something the value names beside what it gathers, the first, that only
    /// what is gathered leads to. A count of nothing is `0`, so what it is of
    /// has to be said apart. The second is a condition that does.
    #[error(
        "what is counted or listed may be nothing, and only that says which ?{free} there are: \
         say it by a condition of its own, `{line}` for those with one at least, or another \
         that names ?{free} for all of them"
    )]
    Unrooted {
        /// Its name.
        free: String,
        /// The condition that says it apart.
        line: String,
    },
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
    /// A premise that binds a variable to the whole record of a rule kept
    /// as a shape, `(?t :todo/card ?card)`, where markup places the
    /// variable: a page draws a record's markup, and no record.
    #[error(
        "{premise} binds ?{variable} to the whole record of a rule, and markup places \
         ?{variable}: a page draws no record, so read the member to place, `{member}`, in its \
         place"
    )]
    WholeInMarkup {
        /// The read.
        premise: String,
        /// The variable the markup places.
        variable: String,
        /// The record that reads the member to place, `{:html ?card}`.
        member: String,
    },
    /// A premise that binds a variable to a record or the markup of a rule
    /// kept as a shape, `(?t :todo/card ?card)`, where a handler sends the
    /// variable, `:onclick (:todo/pick! {:card ?card})`: a handler cannot
    /// send what a view puts together.
    #[error("{premise} binds ?{variable} to {}", sent(variable, member))]
    WholeSent {
        /// The read.
        premise: String,
        /// The variable the handler sends.
        variable: String,
        /// The record that reads a member to send, `{:title ?card}`, where
        /// the variable is bound to a record that holds a value.
        member: Option<String>,
    },
    /// A premise that binds a variable to a record or the markup of a rule
    /// kept as a shape, `(?t :todo/card {:html ?card})`, where the value of
    /// an attribute holds the variable, `[:li {:title ?card}]`: an
    /// attribute's value is text, values and variables.
    #[error(
        "{premise} binds ?{variable} to {}",
        valued(variable, attribute, member)
    )]
    MarkupInAttribute {
        /// The read.
        premise: Box<str>,
        /// The variable the attribute's value holds.
        variable: Box<str>,
        /// The attribute, `title`.
        attribute: Box<str>,
        /// The record that reads a member the attribute can hold,
        /// `{:title ?card}`, where the rule's record has one.
        member: Option<Box<str>>,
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
    /// A shape whose levels the engine's fold does not take: what it
    /// said. Laid out at the check, so it is never met when the value is
    /// selected or subscribed to. No document is known to reach it: what
    /// an author can write that a level cannot take is refused before a
    /// shape is laid out, by its own variant (a rule's premise asking a
    /// formula of the notation's, `syntax-read`, is `Error::Unsupported`).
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
         (distinct [:li ?title])]`, or the markup of a view the rule reads, `[:ul ... (distinct ?item)]`; the \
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
    /// A select or a call of a rule kept as a shape that reads it in the
    /// channel: a shape is concluded, and nothing concluded is in a layer.
    /// Any other layer is refused as the read is resolved,
    /// [`Error::InNoLayer`].
    #[error(
        "{relation} holds only what a view concludes, which is in :memory, so no read of it \
         `:in {layer}` finds any: write `:in {layer}` on the premises of its definition"
    )]
    InNoLayer {
        /// The shaped rule's relation.
        relation: String,
        /// The layer, as written.
        layer: String,
    },
}

/// What a handler that sends `variable` is told where it is no single
/// value: the `member` to read in its place, or that there is none.
fn sent(variable: &str, member: &Option<String>) -> String {
    match member {
        Some(member) => format!(
            "the whole record of a rule, and a handler sends ?{variable}: a handler cannot send \
             what a view puts together, so read the member to send, `{member}`, in its place"
        ),
        None => format!(
            "what its rule puts together, markup or a list, and a handler sends ?{variable}: a \
             handler cannot send what a view puts together, so send what that rule reads"
        ),
    }
}

/// What an attribute whose value holds `variable` is told where it is no
/// value: the `member` to read in its place, or that there is none.
fn valued(variable: &str, attribute: &str, member: &Option<Box<str>>) -> String {
    let said = format!(
        "a record or markup that rule puts together, and `:{attribute}` takes ?{variable} as its \
         value: an attribute takes text and single values"
    );
    match member {
        Some(member) => format!("{said}, so read the member to show, `{member}`, in its place"),
        None => format!("{said}, so read what that rule reads"),
    }
}

/// What to write in the place of `fold`, a fold by `word` that nothing works
/// out where it stands ([`ShapeError::Folded`]).
fn worked_out(fold: &str, word: &str, concluded: bool) -> String {
    match concluded {
        true => format!(
            "conclude it by a rule of its own, `(rule (deduce (?s :my/{word} {fold})) …)`, and show \
             what is read of `:my/{word}`"
        ),
        false => "a rule of its own folds by `(count ?x)`, `(distinct ?x)`, `(max ?x)` or \
                  `(min ?x)`, and by no other fold: conclude one of these, and show what is read \
                  of it"
            .into(),
    }
}

impl ShapeError {
    /// The same refusal with every form it quotes passed through `say`.
    pub(crate) fn said(self, say: &dyn Fn(&str) -> String) -> Self {
        match self {
            ShapeError::Malformed(repeat) => ShapeError::Malformed(say(&repeat)),
            ShapeError::Keyed { said, row, key } => ShapeError::Keyed {
                said: say(&said),
                row: say(&row),
                key,
            },
            ShapeError::KeyedRead(said) => ShapeError::KeyedRead(say(&said)),
            ShapeError::Undotted(rows) => ShapeError::Undotted(say(&rows)),
            ShapeError::Unlisted(list) => ShapeError::Unlisted(say(&list)),
            ShapeError::ListInSet { said, list, row } => ShapeError::ListInSet {
                said: say(&said),
                list: say(&list),
                row: say(&row),
            },
            ShapeError::ListInRecord(list) => ShapeError::ListInRecord(say(&list)),
            ShapeError::Ordered(repeat) => ShapeError::Ordered(say(&repeat)),
            ShapeError::Listed(why) => ShapeError::Listed(say(&why)),
            ShapeError::Folded {
                fold,
                word,
                concluded,
            } => ShapeError::Folded {
                fold: say(&fold),
                word,
                concluded,
            },
            ShapeError::Unelemented(repeat) => ShapeError::Unelemented(say(&repeat)),
            ShapeError::Unspread(gathered) => ShapeError::Unspread(say(&gathered)),
            ShapeError::Unkeyed(repeat, key) => ShapeError::Unkeyed(say(&repeat), key),
            ShapeError::Unread(repeat) => ShapeError::Unread(say(&repeat)),
            ShapeError::Beside(gather, of) => ShapeError::Beside(say(&gather), of),
            ShapeError::Unpicked(of, gather, pick) => {
                ShapeError::Unpicked(of, say(&gather), say(&pick))
            }
            ShapeError::Nameless {
                row,
                shown,
                instead,
            } => ShapeError::Nameless {
                row: say(&row),
                shown: say(&shown),
                instead,
            },
            ShapeError::Unrooted { free, line } => ShapeError::Unrooted {
                free,
                line: say(&line),
            },
            ShapeError::Crossed { premise } => ShapeError::Crossed {
                premise: say(&premise),
            },
            ShapeError::Called { premise } => ShapeError::Called {
                premise: say(&premise),
            },
            ShapeError::WholeInMarkup {
                premise,
                variable,
                member,
            } => ShapeError::WholeInMarkup {
                premise: say(&premise),
                variable,
                member,
            },
            ShapeError::WholeSent {
                premise,
                variable,
                member,
            } => ShapeError::WholeSent {
                premise: say(&premise),
                variable,
                member,
            },
            ShapeError::MarkupInAttribute {
                premise,
                variable,
                attribute,
                member,
            } => ShapeError::MarkupInAttribute {
                premise: say(&premise).into(),
                variable,
                attribute,
                member,
            },
            ShapeError::Recursive { premise, relation } => ShapeError::Recursive {
                premise: say(&premise),
                relation,
            },
            ShapeError::Unplaced { repeat } => ShapeError::Unplaced {
                repeat: say(&repeat),
            },
            ShapeError::Unmarked { variable, around } => ShapeError::Unmarked {
                variable,
                around: around.as_deref().map(say),
            },
            ShapeError::Outermost(marked) => ShapeError::Outermost(say(&marked)),
            // A variable and a relation are shown as they are.
            other @ (ShapeError::Unbound(_)
            | ShapeError::Unlowered(_)
            | ShapeError::Template(_)
            | ShapeError::Undetermined(_)
            | ShapeError::UndeterminedEntry(_)
            | ShapeError::Scattered(_)
            | ShapeError::Redefined { .. }
            | ShapeError::InNoLayer { .. }) => other,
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
        Syntax::Tuple(items) => items.iter().find_map(|item| match item {
            _ if crate::pattern::rest_of(item).is_some() => {
                Some(ShapeError::Malformed(item.to_string()))
            }
            _ => unplaceable(item),
        }),
        Syntax::Map(entries) => entries.iter().find_map(|(_, value)| unplaceable(value)),
        _ => None,
    }
}

/// The spread of the first vector of rows `markup` holds where an
/// element or text would stand, the whole of a read put in markup,
/// `[:ul ?all]` of a concept's `{:all [... (distinct ?t)]}`: a page draws a row as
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
pub(crate) fn is_repeat(tree: &Syntax) -> bool {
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

/// Whether `tree` is the value of a view that passes another's markup on,
/// `{:html ?view}`.
pub(crate) fn is_passed(tree: &Syntax) -> bool {
    let Syntax::Map(entries) = tree else {
        return false;
    };
    entries.iter().any(|(key, value)| {
        matches!(key, Syntax::Reference(name) if name == "html")
            && matches!(value, Syntax::Variable(_))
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

/// What a value is laid out for ([`elided`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum For {
    /// To be drawn and answered: a value that may be missing in text, an
    /// attribute or what a handler sends is a hole of its row that holds none.
    Page,
    /// To be stored as rules, which build no text, attribute or handler of a
    /// value that is missing: each is a part of its own, there or not.
    Rules,
}

/// `value` and `premises` with each element marked `(option [:small ?note])`
/// drawn once where every variable that stands plainly in it has a value and
/// not at all where one has none (`design/macros/gaps.md` rows 8 and 63). The
/// element is repeated, `[:li ?name (... [:small ?note])]`, and the read made
/// required, so the repeat has a row where the field has a value and none
/// where it has none. A part marked so that is no element, `(option ?note)` in
/// text or `(option ["by " ?who])` in an attribute, is a hole of its row for
/// the page, and for the rules a repeat as an element is ([`For`]).
///
/// In a value that is no markup, an element that shows such a variable
/// plainly is taken as a marked one is, and where the layer's own element
/// shows it, that layer has no row without it.
///
/// Where the read is needed as it is written too, it stays optional, and
/// what shows the value reads it again, required, under a name of its own,
/// so nothing else is left out with it ([`Optional::is_shared`]). The second
/// read finds the value the first one does or nothing: a field of one value
/// has no other, and of a field of many it is tied to what the first found,
/// where a missing value meets no value.
///
/// Each variable is taken by itself, on the page as it is written: what one
/// repeats is still an element of its layer for the next
/// ([`spread::LIFTED`]). An element that shows two of them is left out where
/// either has no value, in whatever order the premises stand and the members
/// of a record are named.
///
/// What such an element shows tells the rows of a set apart only where it is
/// there ([`seen`]).
///
/// What it gives last are the variables of the reads it made required. Such a
/// read says which elements are drawn, and nothing of the rows they stand in
/// ([`assign`]).
pub(crate) fn elided(
    subject: &Syntax,
    value: &Syntax,
    mut premises: Vec<Syntax>,
    to: For,
) -> Result<(Syntax, Vec<Syntax>, BTreeSet<String>), ShapeError> {
    // Only markup has parts that a rule can't build without a value.
    let to = match is_view(value) {
        true => to,
        false => For::Page,
    };
    let mut value = value.clone();
    let mut needed = BTreeSet::new();
    let written = premises.clone();
    let again = read_again(subject, &value, &written, to);
    let none = BTreeMap::new();
    for (at, premise) in written.iter().enumerate() {
        for read in Optional::of(premise) {
            let variable = &read.variable;
            if !names(&value).contains(variable) {
                continue;
            }
            let shared = again.contains(variable);
            // The page's own element shows it: the page has no row without
            // it, whatever else reads it.
            let own = !is_view(&value) && is_own(&value, variable);
            if (shared || orders(&value, variable)) && !own {
                let renamed = BTreeMap::from([(
                    variable.clone(),
                    Syntax::Variable(crate::syntax::tagged(variable, SHOWN)),
                )]);
                let (shown, touched) = Lift::of(variable, &renamed, to, &value).taken(&value, true);
                if touched == Some(Touched::Repeated) || (shared && touched.is_some()) {
                    value = shown;
                    premises.extend(read.again(premise, &renamed));
                    continue;
                }
            }
            let (shown, touched) = Lift::of(variable, &none, to, &value).taken(&value, true);
            if touched.is_none() {
                continue;
            }
            value = shown;
            premises[at] = read.required(&premises[at], &none);
            needed.insert(variable.clone());
        }
    }
    let told = names(subject).into_iter().collect();
    let optional = missing(&premises);
    let (value, seen) = seen::told_apart(&laid(&value, to), &told, &premises, &optional)?;
    premises.extend(seen);
    Ok((value, premises, needed))
}

/// The variables that a read of `premises` may find nothing for.
fn missing(premises: &[Syntax]) -> BTreeSet<String> {
    let read = premises.iter().flat_map(Optional::of);
    read.map(|read| read.variable).collect()
}

/// The variables of `value` whose optional read is needed as it is written:
/// something else needs it ([`Optional::is_shared`]), it stands elsewhere in
/// the value, a row of a set is told apart by it ([`tells_a_row`]), or an
/// element that shows it shows another of these too. An element is so either
/// read again for all it may lack or for none of it ([`assign`]). A part that
/// is no element is always read again: the row it stands in holds what it
/// shows, missing or not.
fn read_again(subject: &Syntax, value: &Syntax, written: &[Syntax], to: For) -> BTreeSet<String> {
    let mut elements = Vec::new();
    let mut again = BTreeSet::new();
    elements_of(value, true, !is_view(value), to, &mut elements, &mut again);
    let bare = unmarked_of(value);
    let mut read = BTreeSet::new();
    for (at, premise) in written.iter().enumerate() {
        for optional in Optional::of(premise) {
            let variable = &optional.variable;
            // A record beside what shows it holds it too, missing or not.
            let renamed = Syntax::Variable(crate::syntax::tagged(variable, SHOWN));
            let renamed = BTreeMap::from([(variable.clone(), renamed)]);
            let held = || {
                let (rest, _) = Lift::of(variable, &renamed, to, value).taken(value, true);
                names(&rest).contains(variable)
            };
            if optional.is_shared(at, written)
                || sends(value, variable)
                || orders(value, variable)
                || (!is_each(premise, variable)
                    && tells_a_row(&bare, variable, &BTreeSet::new(), written))
                || held()
            {
                again.insert(variable.clone());
            }
            read.insert(optional.variable);
        }
    }
    // What keeps an element out keeps what else it shows from its row.
    let mut whole = value.clone();
    for variable in &read {
        let none = BTreeMap::new();
        whole = Lift::of(variable, &none, to, value).taken(&whole, true).0;
    }
    let told = names(subject).into_iter().collect();
    again.extend(seen::needed(&laid(&whole, to), &told, written, &read));
    again.retain(|name| read.contains(name));
    for shown in &mut elements {
        shown.retain(|name| read.contains(name));
    }
    loop {
        let before = again.len();
        for shown in &elements {
            if !shown.is_disjoint(&again) {
                again.extend(shown.iter().cloned());
            }
        }
        if again.len() == before {
            return again;
        }
    }
}

/// Whether an element in a row of a set, `[:li ?t [:em ?note]]` in
/// `... (distinct ROW)`, shows `variable`, and nothing else the row or one
/// around it shows determines that: two rows are then two for what the element
/// shows, so the row reads it too. `told` is what the rows around `tree` show.
fn tells_a_row(
    tree: &Syntax,
    variable: &str,
    told: &BTreeSet<String>,
    premises: &[Syntax],
) -> bool {
    match tree {
        Syntax::Tuple(items) => items
            .iter()
            .any(|item| tells_a_row(item, variable, told, premises)),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(_, entry)| tells_a_row(entry, variable, told, premises)),
        Syntax::Application(_, operand) if is_repeat(tree) => {
            let mut told = told.clone();
            if let Some((row, key)) = spread::parts(tree) {
                told.extend(names(row).into_iter().filter(|name| shows(row, name)));
                told.extend(spread::placed(tree).iter().flat_map(names));
                told.remove(variable);
                if key.is_none()
                    && spread::Gather::of(tree).is_none()
                    && shows(row, variable)
                    && !is_own(row, variable)
                    && !determined(&told, premises).contains(variable)
                {
                    return true;
                }
            }
            operand
                .items
                .iter()
                .any(|item| tells_a_row(item, variable, &told, premises))
        }
        _ => false,
    }
}

/// Whether `tree` marks anything `(option …)`, outside a form it holds as
/// data.
pub(crate) fn marked(tree: &Syntax) -> bool {
    match tree {
        _ if crate::phase::option(tree).is_some() => true,
        _ if crate::phase::is_data(tree) => false,
        Syntax::Application(_, operand) => {
            operand.items.iter().any(marked) || operand.terms.values().any(marked)
        }
        Syntax::Tuple(items) => items.iter().any(marked),
        Syntax::Map(entries) => entries.iter().any(|(_, entry)| marked(entry)),
        _ => false,
    }
}

/// What each element of `tree` that is taken shows, where `top` says that
/// `tree` is the top of a layer, as [`Lift::taken`] finds them: each marked
/// `(option …)`, and, where one that shows a variable `plain` is taken unmarked,
/// each outermost element of a layer. What a part that is no element needs is
/// given in `parts` too.
fn elements_of(
    tree: &Syntax,
    top: bool,
    plain: bool,
    to: For,
    into: &mut Vec<BTreeSet<String>>,
    parts: &mut BTreeSet<String>,
) {
    if crate::phase::is_data(tree) {
        return;
    }
    match tree {
        Syntax::Tuple(items) => {
            for item in items.iter().skip(1).filter(|_| top && plain) {
                if matches!(item, Syntax::Tuple(_)) {
                    let names = names(item).into_iter();
                    into.push(names.filter(|name| shows(item, name)).collect());
                }
            }
            for item in items {
                match crate::phase::option(item) {
                    Some(held) => {
                        let element = matches!(held, Syntax::Tuple(_));
                        if !plain && (element || to == For::Rules) {
                            let needs = crate::view::markup::needs(held);
                            if !element {
                                parts.extend(needs.iter().cloned());
                            }
                            into.push(needs.into_iter().collect());
                        }
                        elements_of(held, false, plain, to, into, parts);
                    }
                    None => elements_of(item, false, plain, to, into, parts),
                }
            }
        }
        Syntax::Map(entries) => {
            for (_, entry) in entries {
                match crate::phase::option(entry) {
                    Some(Syntax::Variable(_)) => {}
                    Some(held) => {
                        if !plain && to == For::Rules {
                            let needs = crate::view::markup::needs(held);
                            parts.extend(needs.iter().cloned());
                            into.push(needs.into_iter().collect());
                        }
                        elements_of(held, false, plain, to, into, parts);
                    }
                    None => elements_of(entry, top, plain, to, into, parts),
                }
            }
        }
        Syntax::Application(_, operand) if is_repeat(tree) => {
            for item in &operand.items {
                match crate::phase::option(item) {
                    // The row is left out whole, so what marks in it take
                    // is all that is taken.
                    Some(held) => elements_of(held, false, plain, to, into, parts),
                    None => elements_of(item, true, plain, to, into, parts),
                }
            }
        }
        _ => {}
    }
}

/// Refuse a variable of markup that a premise may find nothing for, and that
/// stands there as if it had a value: what may be missing is marked where it
/// stands, `(option ?note)`, or around what is left out with it,
/// `(option [:b ?note])` (the maintainer, 2026-12-28).
pub(crate) fn unmarked(value: &Syntax, premises: &[Syntax]) -> Result<(), ShapeError> {
    let Syntax::Map(entries) = value else {
        return Ok(());
    };
    let mut missing: BTreeSet<String> = premises
        .iter()
        .flat_map(Optional::of)
        .map(|read| read.variable)
        .collect();
    // What another read binds plainly is there in every row.
    for premise in premises {
        if crate::phase::wrapped(premise, "unless").is_none() && !compares(premise) {
            missing.retain(|name| !reads_plainly(premise, name));
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    entries
        .iter()
        .filter(|(key, _)| crate::phase::member(key) == Some("html"))
        .try_for_each(|(_, markup)| plain(markup, &missing, None))
}

/// The refusal of `markup`, a page's own element, where it is marked
/// `(option …)`: nothing stands around it to be left out of.
pub(crate) fn outermost(markup: &Syntax) -> Option<ShapeError> {
    crate::phase::option(markup).map(|_| ShapeError::Outermost(written_event(markup).to_string()))
}

/// Whether `premise` compares two values, a missing one with a missing one
/// too, and so says of neither that it is there.
fn compares(premise: &Syntax) -> bool {
    premise
        .applies()
        .is_some_and(|word| matches!(word, "=" | "==" | "!="))
}

/// Whether `premise` names `variable` where it holds only of one that has a
/// value.
fn reads_plainly(premise: &Syntax, variable: &str) -> bool {
    let Syntax::Application(operator, operand) = premise else {
        return false;
    };
    std::iter::once(&**operator)
        .chain(&operand.items)
        .chain(operand.terms.values())
        .any(|term| names(term).iter().any(|name| name == variable) && !may_miss(term, variable))
}

/// Refuse the first variable of `missing` that stands plainly in `tree`,
/// markup, outside any `(option …)` that is left out with it. `around` is the
/// smallest part of the markup that could be marked in its place, where one
/// could: an element that is no row's own, an attribute's value, a handler.
fn plain(
    tree: &Syntax,
    missing: &BTreeSet<String>,
    around: Option<&Syntax>,
) -> Result<(), ShapeError> {
    if let Some(held) = crate::phase::option(tree) {
        let needs = crate::view::markup::needs(held);
        let mut missing = missing.clone();
        missing.retain(|name| !needs.contains(name));
        return plain(held, &missing, Some(held));
    }
    match tree {
        Syntax::Variable(name) if missing.contains(name) => Err(ShapeError::Unmarked {
            variable: name.clone(),
            around: around.map(|around| format!("(option {})", written_event(around))),
        }),
        // How many there are of what may be missing is a number.
        _ if spread::Gather::of(tree).is_some() || crate::phase::is_data(tree) => Ok(()),
        _ if is_repeat(tree) => match spread::parts(tree) {
            Some((row, _)) => plain(row, missing, Some(row)),
            None => Ok(()),
        },
        Syntax::Tuple(items) => items.iter().enumerate().try_for_each(|(at, item)| {
            let around = match item {
                Syntax::Tuple(_) if at > 0 => Some(item),
                // Text of the page's own element: one inside it could be left
                // out.
                Syntax::Variable(name) if around.is_none() && missing.contains(name) => {
                    return Err(ShapeError::Unmarked {
                        variable: name.clone(),
                        around: Some(format!("(option [:span ?{name}])")),
                    });
                }
                _ => around,
            };
            plain(item, missing, around)
        }),
        Syntax::Map(entries) => entries
            .iter()
            .try_for_each(|(key, entry)| match (key, entry) {
                (Syntax::Reference(name), _) if name == "assert" || name.starts_with("on/") => {
                    plain(entry, missing, Some(entry))
                }
                (_, Syntax::Tuple(_)) => plain(entry, missing, Some(entry)),
                _ => plain(entry, missing, around),
            }),
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .try_for_each(|item| plain(item, missing, around)),
        _ => Ok(()),
    }
}

/// `tree`, a part of markup, as its author writes it, a handler with it.
fn written_event(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Application(..) => authored(tree),
        other => as_written(other),
    }
}

/// Why `refused`, of the page `value` with `premises` as written, is what it
/// is: where a row of the page shows only what may be missing, each in an
/// element of its own, [`elided`] leaves the row nothing it is told by, and
/// the refusal says that of the row the author wrote
/// ([`ShapeError::Nameless`]). Any other refusal is given back.
pub(crate) fn explained(refused: ShapeError, value: &Syntax, premises: &[Syntax]) -> ShapeError {
    if !matches!(
        refused,
        ShapeError::Crossed { .. } | ShapeError::Unread(_) | ShapeError::Unbound(_)
    ) {
        return refused;
    }
    let read: Vec<Optional> = premises.iter().flat_map(Optional::of).collect();
    nameless(value, &read).unwrap_or(refused)
}

/// The first repeat in `tree` that shows nothing but variables of `read`, and
/// none of them in its own element.
fn nameless(tree: &Syntax, read: &[Optional]) -> Option<ShapeError> {
    if let Some((row, None)) = spread::parts(tree)
        && spread::Gather::of(tree).is_none()
    {
        // A row that is marked is there where what it needs is.
        let needs = crate::phase::option(row).map_or_else(Vec::new, crate::view::markup::needs);
        let marked = unmarked_of(row);
        let mut shown = names(row);
        shown.retain(|name| shows(&marked, name));
        let found: Vec<&Optional> = shown
            .iter()
            .filter(|name| !is_own(row, name) && !needs.contains(name))
            .filter_map(|name| read.iter().find(|read| read.variable == **name))
            .collect();
        if !shown.is_empty() && found.len() == shown.len() {
            let instead = if found.iter().all(|read| read.member.is_some()) {
                "show a member that is always there, or mark the whole row, `... (distinct (option \
                 [:li ?note]))`"
            } else {
                "show a value that is always there, or mark the whole row, `... (distinct (option \
                 [:li ?note]))`"
            };
            return Some(ShapeError::Nameless {
                row: spread::said(tree),
                shown: shown
                    .iter()
                    .map(|name| format!("?{name}"))
                    .collect::<Vec<_>>()
                    .join(", "),
                instead: instead.into(),
            });
        }
    }
    match tree {
        Syntax::Tuple(items) => items.iter().find_map(|item| nameless(item, read)),
        Syntax::Map(entries) => entries.iter().find_map(|(_, entry)| nameless(entry, read)),
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .find_map(|item| nameless(item, read)),
        _ => None,
    }
}

/// A field a premise reads optional, `(r {:of ?x :field (:optional (:one
/// (:text ?v)))})`, or a member of a record it reads, `(r ?x card: (:one
/// {:title (:text ?t) :due (option (:text ?d)) ... _}))`.
struct Optional {
    /// The field of the premise.
    label: String,
    /// The member of the record the field holds, where it is one's.
    member: Option<Syntax>,
    /// What stands for its value.
    variable: String,
}

impl Optional {
    /// Each optional read of `premise`.
    fn of(premise: &Syntax) -> Vec<Optional> {
        let Syntax::Application(_, operand) = premise else {
            return Vec::new();
        };
        let read = |label: &str, member: Option<&Syntax>, inner: &Syntax| {
            let names = names(inner);
            let [variable] = names.as_slice() else {
                return None;
            };
            Some(Optional {
                label: label.to_string(),
                member: member.cloned(),
                variable: variable.clone(),
            })
        };
        let mut found = Vec::new();
        for (label, term) in &operand.terms {
            found.extend(required(term).and_then(|inner| read(label, None, &inner)));
            if let Some(Syntax::Map(entries)) = record_of(term) {
                found.extend(entries.iter().filter_map(|(key, member)| {
                    read(label, Some(key), crate::phase::option(member)?)
                }));
            }
        }
        found
    }

    /// Whether something else needs the read as it is written, the value
    /// missing or not: another of `written` names the variable, or the
    /// premise it stands in, `at`, reads more than this. What a handler
    /// sends is asked of the page.
    fn is_shared(&self, at: usize, written: &[Syntax]) -> bool {
        self.member.is_some()
            || matches!(&written[at], Syntax::Application(_, operand)
                if operand.terms.keys().any(|label| label != "of" && *label != self.label))
            || written
                .iter()
                .enumerate()
                .any(|(other, premise)| other != at && names(premise).contains(&self.variable))
    }

    /// `premise`, read again for this value alone: required, its variable
    /// named as `renamed` says.
    ///
    /// The subject of a field of one value tells which value it is, so the
    /// other members of a record there have names of their own here, and tie
    /// nothing to the rows that show them. A field of many has a value the
    /// first read did not find, so there the second is held to the first's: a
    /// record told by its other members alone would be any that agrees in
    /// them, and lend this one the member it lacks.
    fn again(&self, premise: &Syntax, renamed: &BTreeMap<String, Syntax>) -> Vec<Syntax> {
        let mut read = self.required(premise, renamed);
        let Syntax::Application(_, operand) = &mut read else {
            return vec![read];
        };
        let Some(term) = operand.terms.get_mut(&self.label) else {
            return vec![read];
        };
        let shown = renamed.values().flat_map(names).collect::<Vec<_>>();
        if unshared(term, &shown, &format!("beside {}", self.variable)) {
            return vec![read];
        }
        let held = renamed.get(&self.variable).map(|shown| {
            let first = Syntax::Variable(self.variable.clone());
            Syntax::Application(
                Box::new(Syntax::Reference("==".into())),
                Parameters {
                    items: vec![shown.clone()],
                    terms: BTreeMap::from([("is".into(), first)]),
                },
            )
        });
        std::iter::once(read).chain(held).collect()
    }

    /// `premise` with this read required, its variable named as `renamed`
    /// says. What else it reads stays as written.
    fn required(&self, premise: &Syntax, renamed: &BTreeMap<String, Syntax>) -> Syntax {
        if let Some(member) = &self.member {
            return with_member(premise, &self.label, member, |inner| filled(inner, renamed));
        }
        let mut read = premise.clone();
        if let Syntax::Application(_, operand) = &mut read
            && let Some(term) = operand.terms.get_mut(&self.label)
            && let Some(inner) = required(term)
        {
            *term = filled(&inner, renamed);
        }
        read
    }
}

/// Takes out of `premises`, those of one level, each read that may find nothing
/// where the level needs the same read to find something and nothing of `whole`,
/// the rule's premises and its value, nor of `told`, what tells its rows apart,
/// names what it finds: `(?i :item/note (option ?note))` beside the
/// `(?i :item/note ?shown)` of a row that is left out where there is no note.
pub(super) fn settled(premises: &mut Vec<Syntax>, whole: &[Syntax], told: &BTreeSet<String>) {
    let spare = |premise: &Syntax| {
        let reads = Optional::of(premise);
        let [read] = reads.as_slice() else {
            return false;
        };
        let alone = |tree: &&Syntax| names(tree).contains(&read.variable);
        read.member.is_none()
            && !told.contains(&read.variable)
            && whole.iter().filter(alone).count() == 1
            && premises.iter().any(|other| {
                names(other).into_iter().any(|name| {
                    let named = BTreeMap::from([(read.variable.clone(), Syntax::Variable(name))]);
                    read.required(premise, &named) == *other
                })
            })
    };
    let spare: Vec<bool> = premises.iter().map(spare).collect();
    let mut spare = spare.into_iter();
    premises.retain(|_| !spare.next().unwrap_or_default());
}

/// `term`, a field read optional, read as required: `(:optional …)` taken
/// off, under the layer the read names where it names one. `None` for any
/// other term.
fn required(term: &Syntax) -> Option<Syntax> {
    let Syntax::Application(operator, wrapper) = term else {
        return None;
    };
    let [inner] = wrapper.items.as_slice() else {
        return None;
    };
    match operator.as_label()? {
        OPTIONAL => Some(inner.clone()),
        IN => Some(Syntax::Application(
            operator.clone(),
            Parameters {
                items: vec![required(inner)?],
                terms: wrapper.terms.clone(),
            },
        )),
        _ => None,
    }
}

/// What a value read again is named with ([`elided`]): `x[shown]`.
const SHOWN: &str = "shown";

/// The variable of the first read of what `again` reads again, `x` of
/// `x[shown]`; `None` where it is no second read's.
fn first(again: &str) -> Option<String> {
    let first = again.strip_suffix(']')?.strip_suffix(SHOWN)?;
    first.strip_suffix('[').map(str::to_string)
}

/// Whether `term` reads a field of one value, `(:one {…})`. Every name but
/// `kept` of the value it reads is given one of its own there, told by `tag`.
fn unshared(term: &mut Syntax, kept: &[String], tag: &str) -> bool {
    let Syntax::Application(operator, wrapper) = term else {
        return false;
    };
    let one = operator.as_label() == Some("one");
    let [inner] = wrapper.items.as_mut_slice() else {
        return false;
    };
    if !one {
        return unshared(inner, kept, tag);
    }
    let own = |name: String| {
        let own = Syntax::Variable(crate::syntax::tagged(&name, tag));
        (name, own)
    };
    let others = names(inner).into_iter().filter(|name| !kept.contains(name));
    *inner = filled(inner, &others.map(own).collect());
    true
}

/// The record a field's term reads, under the wrappers a read puts
/// around it, `(:one {…})`, the layer it names among them.
fn record_of(term: &Syntax) -> Option<&Syntax> {
    match term {
        Syntax::Map(_) => Some(term),
        Syntax::Application(operator, wrapper)
            if wrapper.items.len() == 1
                && (wrapper.terms.is_empty() || operator.as_label() == Some(IN)) =>
        {
            record_of(&wrapper.items[0])
        }
        _ => None,
    }
}

/// The variables of the other members of the record that `premise` reads
/// `value` in, `?m` and `?a` of `?n` in `(?p :s/cards* {:n ?n :m ?m :by ?a})`.
/// They stand beside it and none holds it: what does is what the record is
/// of, its layer and, in a collection, its key. One of those that is a member
/// as well, `?a` in `(?a :z/rec {:id ?a :n ?n})`, holds it still.
fn members_beside(premise: &Syntax, value: &str) -> BTreeSet<String> {
    fn record<'a>(term: &'a Syntax, value: &str) -> Option<&'a Syntax> {
        match term {
            Syntax::Map(_) => names(term).iter().any(|name| name == value).then_some(term),
            Syntax::Application(..) => {
                let (_, held, _) = wrapper(term)?;
                record(held, value)
            }
            _ => None,
        }
    }
    let Some((_, _, term)) = read_parts(premise) else {
        return BTreeSet::new();
    };
    let Some(record) = record(term, value) else {
        return BTreeSet::new();
    };
    let (mut all, mut inside) = (Vec::new(), Vec::new());
    premise.variables(&mut all);
    record.variables(&mut inside);
    let times = |found: &[String], name: &str| found.iter().filter(|it| *it == name).count();
    let mut members = names(record);
    members.retain(|name| name != value && times(&all, name) == times(&inside, name));
    members.into_iter().collect()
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

/// Whether `tree` shows `variable` plainly, a handler's fields left out: what
/// a handler sends is no part of what an element shows. What a mark holds,
/// `(option ?note)`, is there or not by itself.
fn mentions(tree: &Syntax, variable: &str) -> bool {
    match tree {
        _ if crate::phase::option(tree).is_some() => false,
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

/// Whether the element `tree` shows `variable` in its own layer: a row of
/// a repeat inside it is the top of a layer of its own, and what that shows
/// is no part of this. A gathering, `(count ?x)`, is a value the element
/// shows.
fn shows(tree: &Syntax, variable: &str) -> bool {
    match tree {
        Syntax::Tuple(items) => items.iter().any(|item| shows(item, variable)),
        Syntax::Application(_, operand) if spread::is_lifted(tree) => {
            operand.items.iter().any(|item| shows(item, variable))
        }
        _ if is_repeat(tree) && spread::Gather::of(tree).is_none() => false,
        _ => mentions(tree, variable),
    }
}

/// `tree` with each mark `(option …)` in it taken off: what is shown where
/// nothing is missing.
fn unmarked_of(tree: &Syntax) -> Syntax {
    match tree {
        _ if let Some(held) = crate::phase::option(tree) => unmarked_of(held),
        Syntax::Application(operator, operand) if !crate::phase::is_data(tree) => {
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(unmarked_of).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(name, term)| (name.clone(), unmarked_of(term)))
                        .collect(),
                },
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(unmarked_of).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| (key.clone(), unmarked_of(entry)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `tree` with each element and part [`Lift`] took repeated as the spread of
/// rows it is laid out as, and each mark that is not taken read off: what it
/// needs is always there. A lone variable's mark stays where a member may be
/// left out by it, and for the page in text too.
fn laid(tree: &Syntax, to: For) -> Syntax {
    let unmarked = |part: &Syntax, member: bool| match crate::phase::option(part) {
        Some(held) => {
            let kept = match held {
                // Of nothing that may be missing.
                Syntax::Constant(_) => false,
                Syntax::Tuple(_) if crate::view::markup::needs(held).is_empty() => false,
                Syntax::Variable(_) => member || to == For::Page,
                // Taken already, a member's.
                held if spread::is_lifted(held) => true,
                _ => member && to == For::Page,
            };
            match kept {
                true => crate::phase::apply("option", vec![laid(held, to)]),
                false => laid(held, to),
            }
        }
        None => laid(part, to),
    };
    match tree {
        _ if crate::phase::is_data(tree) => tree.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            match spread::is_lifted(tree) {
                true => Box::new(spread::as_repeat(operator)),
                false => operator.clone(),
            },
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| match crate::phase::option(item) {
                        // A row's own mark: the layer has no row without what
                        // it needs.
                        Some(row) if is_repeat(tree) => laid(row, to),
                        _ => laid(item, to),
                    })
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), laid(term, to)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| unmarked(item, false)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| (key.clone(), unmarked(entry, true)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// One variable that may have no value, taken out of a value with what is
/// left out with it ([`elided`]).
struct Lift<'l> {
    variable: &'l str,
    /// What names it where it is shown.
    renamed: &'l BTreeMap<String, Syntax>,
    to: For,
    /// Whether it is taken out of markup, where what is left out is marked
    /// and a variable that stands plainly outside every mark is always there.
    markup: bool,
}

impl<'l> Lift<'l> {
    fn of(
        variable: &'l str,
        renamed: &'l BTreeMap<String, Syntax>,
        to: For,
        value: &Syntax,
    ) -> Self {
        Self {
            variable,
            renamed,
            to,
            markup: is_view(value),
        }
    }

    /// What `part` of markup holds marked `(option …)`. In any other value a
    /// marked part is a value the list or the record is built without, by the
    /// rules as by the page, so nothing is taken out for it.
    fn marked<'t>(&self, part: &'t Syntax) -> Option<&'t Syntax> {
        crate::phase::option(part).filter(|_| self.markup)
    }

    /// Whether `held`, what a mark holds, is left out where the variable is
    /// missing.
    fn needed_by(&self, held: &Syntax) -> bool {
        crate::view::markup::needs(held)
            .iter()
            .any(|name| name == self.variable)
    }

    /// `row`, an element or a part, repeated.
    fn repeated(&self, row: &Syntax, element: bool) -> Syntax {
        Syntax::Application(
            Box::new(Syntax::Reference(
                spread::LIFTED[usize::from(!element)].into(),
            )),
            Parameters {
                items: vec![filled(row, self.renamed)],
                terms: Default::default(),
            },
        )
    }

    /// `item` of a tuple where it is marked `(option …)`, or taken already
    /// for another variable, and is left out where this one is missing.
    fn item(&self, item: &Syntax) -> Option<Syntax> {
        if let Syntax::Application(_, operand) = item
            && spread::is_lifted(item)
        {
            // What is marked further in is left out by itself.
            let shown = operand.items.iter().any(|row| self.needed_by(row))
                || (!self.markup && shows(item, self.variable));
            return shown.then(|| filled(item, self.renamed));
        }
        let held = self.marked(item).filter(|held| self.needed_by(held))?;
        let element = matches!(held, Syntax::Tuple(_));
        (element || self.to == For::Rules).then(|| self.repeated(held, element))
    }

    /// The entry `key` of a map where its value is marked, as [`Self::item`]:
    /// a part, held as the record of that entry alone, so what builds it
    /// knows what it is the value of.
    fn entry(&self, key: &Syntax, entry: &Syntax) -> Option<Syntax> {
        let held = self.marked(entry)?;
        let part = match held {
            Syntax::Application(_, operand) if spread::is_lifted(held) => {
                let [Syntax::Map(row)] = operand.items.as_slice() else {
                    return None;
                };
                row.iter()
                    .any(|(_, value)| self.needed_by(value))
                    .then(|| filled(held, self.renamed))
            }
            Syntax::Variable(_) => None,
            _ if self.to == For::Rules && self.needed_by(held) => {
                let row = Syntax::Map(vec![(key.clone(), held.clone())]);
                Some(self.repeated(&row, false))
            }
            _ => None,
        }?;
        Some(crate::phase::apply("option", vec![part]))
    }

    /// `tree`, the top of a layer where `top`, with each element marked
    /// `(option …)` that the variable is needed by repeated, and the
    /// outermost element of a layer that shows it plainly; and whether an
    /// element shows it: one repeated, or the layer's own element, which then
    /// has no row without it. What shows it is given it as `renamed` names
    /// it. A repeat's row is the top of a layer of its own; a record's
    /// entries, and an element's attributes and text, are its layer's. A
    /// record that is no element, `{:title ?t :note ?n}`, holds an absent
    /// field absent.
    fn taken(&self, tree: &Syntax, top: bool) -> (Syntax, Option<Touched>) {
        let mut touched = None;
        let mut meet = |now: Option<Touched>| {
            if let Some(now) = now {
                touched = Touched::most(touched, now);
            }
        };
        let taken = match tree {
            _ if crate::phase::is_data(tree) => tree.clone(),
            _ if let Some(held) = crate::phase::option(tree) => {
                let (held, inner) = self.taken(held, false);
                meet(inner);
                crate::phase::apply("option", vec![held])
            }
            // The layer's own element shows it: the layer has no row
            // without it, and nothing in it is repeated.
            Syntax::Tuple(_) if !self.markup && top && is_own(tree, self.variable) => {
                return (filled(tree, self.renamed), Some(Touched::Own));
            }
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        if let Some(repeated) = self.item(item) {
                            meet(Some(Touched::Repeated));
                            return repeated;
                        }
                        // An element of its layer that shows nothing of it
                        // may hold the rows that do.
                        if !self.markup
                            && top
                            && index > 0
                            && matches!(item, Syntax::Tuple(_))
                            && shows(item, self.variable)
                        {
                            meet(Some(Touched::Repeated));
                            return self.repeated(item, true);
                        }
                        let (item, inner) = self.taken(item, false);
                        meet(inner);
                        item
                    })
                    .collect(),
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, entry)| {
                        if let Some(repeated) = self.entry(key, entry) {
                            meet(Some(Touched::Repeated));
                            return (key.clone(), repeated);
                        }
                        let (entry, inner) = self.taken(entry, top);
                        meet(inner);
                        (key.clone(), entry)
                    })
                    .collect(),
            ),
            Syntax::Application(operator, operand)
                if is_repeat(tree) || spread::is_lifted(tree) =>
            {
                // A row is the top of a layer of its own. An element repeated
                // for another variable is where it was written, in its layer.
                let row = is_repeat(tree);
                Syntax::Application(
                    operator.clone(),
                    Parameters {
                        items: operand
                            .items
                            .iter()
                            .map(|item| {
                                // A row that is marked is left out where any
                                // of what it needs is missing.
                                let marked = crate::phase::option(item).filter(|_| row);
                                if let Some(held) = marked {
                                    let (held, inner) = match self.needed_by(held) {
                                        true => (filled(held, self.renamed), Some(Touched::Own)),
                                        false => self.taken(held, true),
                                    };
                                    meet(inner);
                                    return crate::phase::apply("option", vec![held]);
                                }
                                let (item, inner) = self.taken(item, row);
                                meet(inner);
                                item
                            })
                            .collect(),
                        terms: operand.terms.clone(),
                    },
                )
            }
            other => other.clone(),
        };
        (taken, touched)
    }
}

/// Whether `tree`, the top of a layer, shows `variable` in its own text or
/// an attribute, and not in an element inside it alone. The top of a page is
/// the element its record holds, `{:html [:main …]}`.
fn is_own(tree: &Syntax, variable: &str) -> bool {
    match tree {
        Syntax::Tuple(items) => items.iter().skip(1).any(|item| {
            !matches!(item, Syntax::Tuple(_))
                && !spread::is_lifted(item)
                && !is_repeat(item)
                && mentions(item, variable)
        }),
        Syntax::Map(entries) => entries.iter().any(|(_, entry)| is_own(entry, variable)),
        _ => false,
    }
}

/// How [`Lift::taken`] met a variable an element shows.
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

/// Whether a keyed spread in `tree` stands in the order of `variable`.
fn orders(tree: &Syntax, variable: &str) -> bool {
    let key = spread::parts(tree).and_then(|(_, key)| key);
    key == Some(variable)
        || match tree {
            Syntax::Tuple(items) => items.iter().any(|item| orders(item, variable)),
            Syntax::Map(entries) => entries.iter().any(|(_, entry)| orders(entry, variable)),
            Syntax::Application(_, operand) => operand
                .items
                .iter()
                .chain(operand.terms.values())
                .any(|item| orders(item, variable)),
            _ => false,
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
/// `:on/change (todo/rename! {:item ?t :title .target.value})`, as an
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

/// `value`, what a select answers, with each form in it that is data said as
/// a select of the stored rule says it, after a quote, `'(shop/fruit "pear")`.
/// A row holds one as the bare value it is. A handler, which only a `view`
/// holds, stays as it is written, with the options that may stand around it.
fn as_answered(value: &Syntax, view: bool) -> Syntax {
    match value {
        Syntax::Constant(held @ Value::Composite(_)) => crate::compile::written(held),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| match key {
                    Syntax::Reference(name) if view && name.starts_with("on") => {
                        (key.clone(), entry.clone())
                    }
                    _ => (key.clone(), as_answered(entry, view)),
                })
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| as_answered(item, view)).collect())
        }
        Syntax::Application(..) if !matches!(value.applies(), Some(QUOTE | QUASIQUOTE)) => value
            .value()
            .map_or_else(|_| value.clone(), |held| crate::compile::written(&held)),
        other => other.clone(),
    }
}

/// A handler's event, `(todo/rename! {:item ?t :title .target.value})`
/// or the options map holding it under `:assert`, as an author writes
/// it: `(:todo/rename! {:item ?t :title .target.value})`. What the
/// lowering of a view's handler (`phase::view`) wrote, undone.
pub(super) fn authored(event: &Syntax) -> Syntax {
    match event {
        // `(option HANDLER)`.
        _ if let Some(held) = crate::phase::option(event) => {
            crate::phase::apply("option", vec![authored(held)])
        }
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
pub(crate) fn names(tree: &Syntax) -> Vec<String> {
    let mut found = Vec::new();
    tree.variables(&mut found);
    let mut seen = BTreeSet::new();
    found.retain(|name| seen.insert(name.clone()));
    found
}

/// The first fold `value` writes that no reading of a shape works out, and
/// its word. A form that is quoted is what is written, whatever it says.
fn folded(value: &Syntax) -> Option<(&Syntax, &str)> {
    match value {
        Syntax::Application(operator, operand) => {
            let word = value.applies();
            if matches!(word, Some(QUOTE | QUASIQUOTE)) {
                return None;
            }
            if let Some(word) = word
                && (FOLDS.contains(&word) || word == LIST || word == DISTINCT)
                && !names(value).is_empty()
            {
                return Some((value, word));
            }
            folded(operator)
                .or_else(|| operand.items.iter().find_map(folded))
                .or_else(|| operand.terms.values().find_map(folded))
        }
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(key, value)| folded(key).or_else(|| folded(value))),
        Syntax::Tuple(items) => items.iter().find_map(folded),
        _ => None,
    }
}

/// The parts of a shape as they are read, before premises are given out.
struct Reading {
    parts: Vec<Part>,
    /// Each part's row as written, its repeats in it.
    written: Vec<Syntax>,
    /// Whether it stands in a page, `{:html …}`, whose items are elements: a
    /// list of rows alone is none, and is refused ([`ShapeError::Unplaced`]).
    page: bool,
}

impl Reading {
    /// `item`, an item of a list, read as [`Self::shape`] reads it, but for a
    /// list of rows alone, `[?name [... (distinct ?item)]]`, which stays a list
    /// in the list.
    fn item(&mut self, item: &Syntax, at: usize) -> Result<Shape, ShapeError> {
        let shape = self.shape(item, at)?;
        Ok(match (item, shape) {
            (Syntax::Tuple(_), rows @ Shape::Repeat(_)) if !self.page => Shape::Tuple(vec![rows]),
            (_, shape) => shape,
        })
    }

    /// `tree` read as the shape of a row of part `at`.
    fn shape(&mut self, tree: &Syntax, at: usize) -> Result<Shape, ShapeError> {
        Ok(match tree {
            // A tuple that is a spread alone, a field's `(list ROW :by ?k)`,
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
                    least: Vec::new(),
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
                    .map(|(key, value)| {
                        let around = self.page;
                        self.page |= matches!(key, Syntax::Reference(name) if name == "html");
                        let shape = self.shape(value, at);
                        self.page = around;
                        Ok((key.clone(), shape?))
                    })
                    .collect::<Result<_, ShapeError>>()?,
            ),
            Syntax::Tuple(items) => Shape::Tuple(
                items
                    .iter()
                    .map(|item| self.item(item, at))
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

/// The variables a shape shows, outside the repeats in it but for those whose
/// rows `within` gives, in the order they are written. A record has none: its
/// members are in the order of their names, as in the form stored beside a
/// rule, which has to come to the same rule.
fn shown<'a>(
    shape: &'a Shape,
    within: &dyn Fn(usize) -> Option<&'a Shape>,
    into: &mut Vec<String>,
) {
    match shape {
        Shape::Repeat(at) if within(*at).is_some() => {
            within(*at)
                .into_iter()
                .for_each(|row| shown(row, within, into));
        }
        Shape::Hole(name) if !into.contains(name) => into.push(name.clone()),
        Shape::Hole(_) | Shape::Literal(_) | Shape::Repeat(_) | Shape::Gathered(_) => {}
        Shape::Record(entries) => {
            let mut entries: Vec<_> = entries
                .iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect();
            entries.sort_by(|(one, _), (other, _)| one.cmp(other));
            entries
                .iter()
                .for_each(|(_, value)| shown(value, within, into));
        }
        Shape::Tuple(items) => items.iter().for_each(|item| shown(item, within, into)),
        Shape::Apply(_, items, terms) => {
            items.iter().for_each(|item| shown(item, within, into));
            terms.values().for_each(|term| shown(term, within, into));
        }
    }
}

impl Shaped {
    /// Whether `other` is the same rule: of the same relation and
    /// subject, with the same value over the same premises, whatever is
    /// said of it. Its value and premises are those [`elided`] leaves, where
    /// a member that may be missing can look like one that is always there;
    /// the parts tell them apart, by what tells their rows apart.
    pub(crate) fn same_rule(&self, other: &Shaped) -> bool {
        self.name == other.name
            && self.subject == other.subject
            && self.value == other.value
            && self.premises == other.premises
            && self.beside == other.beside
            && self.parts == other.parts
    }

    /// Whether a rule that reads `other`'s value, or `other`'s own form
    /// compiled again, comes to what it does of this one: it is the same but
    /// for what is said of it and what it is written and drawn as elsewhere.
    pub(crate) fn reads_as(&self, other: &Shaped) -> bool {
        self.same_rule(other)
            && self.entity == other.entity
            && self.layers == other.layers
            && self.chains == other.chains
            && self.laid == other.laid
            && self.stored == other.stored
            && self.stored_of == other.stored_of
            && self.reads == other.reads
            && self.held == other.held
    }

    /// Whether `other` was compiled of the same form over shapes that are the
    /// same: what a form that reaches it comes to is the same of either. A rule
    /// compiled again has other names for the variables no one wrote, so each
    /// is told by its entity, and not what the two are laid out as, which holds
    /// such names too and follows from the rest.
    #[cfg(feature = "repository")]
    pub(crate) fn comes_to(&self, other: &Shaped) -> bool {
        self.same_rule(other)
            && self.entity == other.entity
            && self.stored_of == other.stored_of
            && self.reads == other.reads
            && self.held == other.held
            && self.warnings == other.warnings
            && (self.laid.iter().map(|rule| rule.this()))
                .eq(other.laid.iter().map(|rule| rule.this()))
            && (self.stored.iter().map(|rule| rule.this()))
                .eq(other.stored.iter().map(|rule| rule.this()))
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
    /// `premises`, each as the engine reads one. `required` are the
    /// variables that may have no value and are read required for the rows
    /// that show them ([`elided`]): no other part reads those premises.
    pub(crate) fn new(
        name: &str,
        subject: &Syntax,
        value: &Syntax,
        premises: Vec<Syntax>,
        beside: &Beside,
    ) -> Result<Self, ShapeError> {
        let entity = match subject {
            Syntax::Variable(name) => name.clone(),
            _ => String::new(),
        };
        if let Some((fold, word)) = folded(value) {
            if word == LIST {
                return Err(ShapeError::Listed(list_in_place(fold)));
            }
            return Err(ShapeError::Folded {
                fold: fold.to_string(),
                word: word.into(),
                concluded: matches!(word, "count" | "max" | "min" | DISTINCT),
            });
        }
        let mut reading = Reading {
            parts: vec![Part {
                row: Shape::Literal(Syntax::Blank),
                parent: None,
                children: Vec::new(),
                order: Vec::new(),
                least: Vec::new(),
                identity: Vec::new(),
                holes: Vec::new(),
                premises: Vec::new(),
                gather: None,
            }],
            written: vec![value.clone()],
            page: false,
        };
        let root = reading.shape(value, 0)?;
        reading.parts[0].row = root;
        let mut parts = reading.parts;
        for part in &mut parts {
            shown(&part.row, &|_| None, &mut part.holes);
        }
        assign(&mut parts, &reading.written, subject, &premises, beside)?;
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
                // What a part further in reads again is read there: its own
                // read holds what the row's asks, and an entry read by its
                // key and by what it holds would join the collection to
                // itself.
                let again = |premise: &&Syntax| {
                    let mut further = line[depth + 1..].iter();
                    further.any(|part| parts[*part].premises.contains(premise))
                };
                let premises = parts[*at].premises.iter();
                conditions.extend(premises.filter(|premise| !again(premise)).map(|premise| {
                    Condition {
                        premise: premise.clone(),
                        why: why.clone(),
                    }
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
        let mut chains = Vec::new();
        lay(name, &parts, vec![0], None, &mut chains);
        Ok(Self {
            name: name.to_string(),
            entity,
            subject: subject.clone(),
            value: value.clone(),
            premises,
            beside: beside.clone(),
            parts,
            layers,
            chains,
            warnings: Vec::new(),
            laid: Vec::new(),
            stored: Vec::new(),
            stored_of: None,
            replaced: None,
            reads: BTreeSet::new(),
            held: false,
            once: Once::default(),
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

    /// How many chains it has.
    #[cfg(feature = "repository")]
    pub(crate) fn count(&self) -> usize {
        self.chains.len()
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
                        least: self.parts[*at].least.clone(),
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
        if policies.takes_any() {
            return Ok(());
        }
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
    ///
    /// It is found once for a shape and its copies.
    pub(crate) fn lowerable(&self) -> Result<(), ShapeError> {
        self.once.0.lowers.get_or_init(|| self.lowers()).clone()
    }

    /// Whether it was found already whether it can be lowered.
    #[cfg(all(test, feature = "repository"))]
    pub(crate) fn is_lowered(&self) -> bool {
        self.once.0.lowers.get().is_some()
    }

    /// How much it weighs by `weigh`, found once for it and its copies.
    #[cfg(feature = "repository")]
    pub(crate) fn weight(&self, weigh: impl Fn(&Self) -> usize) -> usize {
        *self.once.0.weight.get_or_init(|| weigh(self))
    }

    fn lowers(&self) -> Result<(), ShapeError> {
        let unlowered = |error: &dyn std::fmt::Display| ShapeError::Unlowered(error.to_string());
        #[cfg(test)]
        if format!("{self:?}").contains(UNLOWERED) {
            return Err(unlowered(&UNLOWERED));
        }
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
            is_view(&self.value),
        )
    }
}

/// A select of a shaped rule's value, `(b:1 :board/view ?v)`:
/// the edits that keep what the rule alone concludes, a row at a time. The
/// answers to a select of a view are the fold of its first frame; one of a list
/// or a record is asked as any relation is ([`Self::edits`]).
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
    /// `(?b :board/card ?v)`: a row is said as the fact an
    /// author could write back. `None` for a select of the older
    /// spelling.
    pub said: Option<String>,
    /// The forms after a backtick in what it asks, each with the variable
    /// that stands in its place in `value` ([`apart`]).
    forms: Vec<(String, Syntax)>,
}

/// `value` with a variable in place of each form after a backtick in it,
/// which `forms` takes with the variable, and each quoted form as the value
/// it is. What a handler invokes stays as it is.
pub(crate) fn apart(
    value: &Syntax,
    forms: &mut Vec<(String, Syntax)>,
) -> Result<Syntax, crate::Error> {
    let mut each = |items: &[Syntax]| {
        items
            .iter()
            .map(|item| apart(item, forms))
            .collect::<Result<Vec<_>, _>>()
    };
    Ok(match value {
        form if crate::phase::is_data(form) => match crate::phase::wrapped(form, "quote") {
            Some(held) => Syntax::Constant(held.value()?),
            None => {
                let name = crate::syntax::tagged("form", &forms.len().to_string());
                forms.push((name.clone(), form.clone()));
                Syntax::Variable(name)
            }
        },
        Syntax::Tuple(items) => Syntax::Tuple(each(items)?),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| {
                    let value = match key {
                        Syntax::Reference(name) if name.starts_with("on/") => value.clone(),
                        _ => apart(value, forms)?,
                    };
                    Ok((key.clone(), value))
                })
                .collect::<Result<_, crate::Error>>()?,
        ),
        // The row of a repeat, and a member that may be missing.
        Syntax::Application(operator, operand)
            if spread::is_rows(value) || crate::phase::option(value).is_some() =>
        {
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: each(&operand.items)?,
                    terms: operand.terms.clone(),
                },
            )
        }
        other => other.clone(),
    })
}

/// What a premise reads, as [`read_of`] takes it apart.
pub(crate) struct Read<'a> {
    /// `domain/name`.
    pub(crate) relation: String,
    pub(crate) subject: &'a Syntax,
    pub(crate) term: &'a Syntax,
    /// The layer it names, where it names one.
    pub(crate) layer: Option<&'a Syntax>,
    /// The record it says its value is, where it says one.
    pub(crate) said: Option<&'a Syntax>,
}

/// The read `(domain {:of subject :name term})` as the analyzer writes one: its
/// relation, `domain/name`, its subject and its term, the cardinality
/// and type wrappers around it, `(:one …)`, taken off, and the layer it
/// is read in, `(:in {:of … :at :session})`, taken off and given beside it
/// where it names one. The record the read says its value is, `(:only {:of …
/// :cases {…}})`, is given beside it too: what a shape comes to is that
/// record only where [`stored::fits`](super::stored::fits) says so.
fn read_of(tree: &Syntax) -> Option<Read<'_>> {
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
    let mut said = None;
    while let Syntax::Application(wrapper, inner) = term
        && let Syntax::Constant(Value::Entity(label)) = &**wrapper
        && let Some(word) = label.as_str().strip_suffix(':')
        && let [one] = inner.items.as_slice()
    {
        match (word, inner.terms.get("at")) {
            (crate::primitive::IN, Some(at)) if inner.terms.len() == 1 && layer.is_none() => {
                layer = Some(at);
            }
            (crate::primitive::CHANNEL, None) if inner.terms.is_empty() && layer.is_none() => {
                layer = Some(wrapper);
            }
            (crate::primitive::ONLY, None) if inner.terms.len() == 1 && said.is_none() => {
                said = Some(
                    inner
                        .terms
                        .get("cases")
                        .filter(|said| matches!(said, Syntax::Map(_)))?,
                );
            }
            _ if inner.terms.is_empty() => {}
            _ => break,
        }
        term = one;
    }
    Some(Read {
        relation: format!("{domain}/{name}"),
        subject,
        term,
        layer,
        said,
    })
}

/// What a select of one read reads, as [`read_of`] gives it: `tree` as the
/// analyzer writes one, `(rule (report READ) READ)`.
pub(crate) fn selected(tree: &Syntax) -> Option<Read<'_>> {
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
    read_of(read)
}

/// Whether `value`, what a read finds, is a record with markup.
pub(crate) fn says_html(value: &Syntax) -> bool {
    match value {
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == "html")),
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .any(says_html),
        _ => false,
    }
}

/// Whether a read `:in` `layer` finds what is concluded: one of any
/// layer, `_` under whichever name it has, or of the primary, which a read
/// naming no layer is.
pub(crate) fn everywhere(layer: &Syntax) -> bool {
    let unwritten = |name: &String| crate::syntax::unwritten(name);
    *layer == Syntax::Blank
        || matches!(layer, Syntax::Variable(name) if unwritten(name))
        || layer.as_label() == Some(crate::primitive::MEMORY)
}

/// `premise` as an author writes it, `(?t :todo/card ?card)`, and not as
/// the engine reads it: its relation by its attribute, `:app.todo/card`,
/// which the checker says by the name the document calls it. One that
/// reads no relation is said as it is, and one under `unless` by the read
/// it negates.
fn spoken(premise: &Syntax) -> String {
    if let (Some("unless"), Some(negated)) = (premise.applies(), premise.operand()) {
        let negated: Vec<String> = negated.items.iter().map(spoken).collect();
        return format!("(unless {})", negated.join(" "));
    }
    let Some(Read {
        relation,
        subject,
        term,
        layer,
        ..
    }) = read_of(premise)
    else {
        return premise.to_string();
    };
    // An entry is read by its key in the collection it is of.
    if let Some(domain) = relation.strip_suffix("/entry")
        && let Some((held, key)) = keyed(premise)
    {
        return format!("({subject} :{domain} {{{key} {}}})", closed(&held));
    }
    let whole = premise
        .operand()
        .and_then(|read| read.terms.values().next());
    let term = match whole.is_some_and(|whole| within(whole, term, crate::primitive::OPTIONAL)) {
        true => format!("(option {})", closed(term)),
        false => closed(term).to_string(),
    };
    match layer.filter(|layer| layer.as_label() != Some(crate::primitive::MEMORY)) {
        Some(layer) => format!("({subject} :{relation} {term} :in {layer})"),
        None => format!("({subject} :{relation} {term})"),
    }
}

/// Whether `term` stands in `tree` under the wrapper `word`, `(optional:
/// …)`, one in the other.
fn within(tree: &Syntax, term: &Syntax, word: &str) -> bool {
    match tree {
        Syntax::Application(wrapper, inner) if tree != term => {
            matches!(&**wrapper, Syntax::Constant(Value::Entity(label))
                if label.as_str().strip_suffix(':') == Some(word))
                || inner.items.iter().any(|item| within(item, term, word))
        }
        _ => false,
    }
}

/// The first relation of `shapes` that `tree` reads or writes anywhere:
/// in a read as the engine writes one, `(app.board {:of ?b :view ?v})`, or as
/// a primitive fact names it, `{:the :app.board/view …}`.
pub(crate) fn reads<'a>(tree: &Syntax, shapes: &'a BTreeMap<String, Shaped>) -> Option<&'a str> {
    relation_in(tree, &|name| {
        shapes
            .get_key_value(name)
            .map(|(relation, _)| relation.as_str())
    })
}

/// Whether `tree` reads or writes a relation of `sought` anywhere, or one of
/// `shapes` whose rule, as written, comes to one through any others.
pub(crate) fn reaches(
    tree: &Syntax,
    sought: &BTreeSet<&str>,
    shapes: &BTreeMap<String, Shaped>,
) -> bool {
    if sought.is_empty() {
        return false;
    }
    let mut reached: BTreeSet<&str> = sought.clone();
    loop {
        let known = |name: &str| reached.get(name).copied();
        let more: Vec<&str> = shapes
            .iter()
            .filter(|(relation, _)| !reached.contains(relation.as_str()))
            .filter(|(_, shaped)| {
                let reads = shaped.stored_of.as_deref().map(|(_, reads, _)| reads);
                let mut reads = reads.into_iter().flatten().chain(&shaped.premises);
                reads.any(|premise| relation_in(premise, &known).is_some())
            })
            .map(|(relation, _)| relation.as_str())
            .collect();
        if more.is_empty() {
            return relation_in(tree, &known).is_some();
        }
        reached.extend(more);
    }
}

/// The shapes of `shapes` that `tree` reaches: each whose relation it names,
/// and each that one of those names, in what it is stored as or in what the page
/// reads of it. What `tree` compiles to under `shapes` follows from these alone.
#[cfg(feature = "repository")]
pub(crate) fn shapes_reached<'a>(
    tree: &Syntax,
    shapes: &'a BTreeMap<String, Shaped>,
) -> BTreeMap<&'a str, &'a Shaped> {
    let mut found = BTreeMap::new();
    let mut open = vec![tree];
    while let Some(tree) = open.pop() {
        let named = RefCell::new(Vec::new());
        relation_in(tree, &|name| {
            named.borrow_mut().extend(shapes.get_key_value(name));
            None
        });
        for (relation, shaped) in named.into_inner() {
            if found.insert(relation.as_str(), shaped).is_none() {
                let stored = shaped.stored_of.as_deref().map(|(_, reads, _)| reads);
                open.extend(stored.into_iter().flatten().chain(&shaped.premises));
            }
        }
    }
    found
}

/// The indexes of `premises` that read the value of a rule of `shapes` where
/// `asked` says so of that rule.
pub(crate) fn calls(
    premises: &[Syntax],
    shapes: &BTreeMap<String, Shaped>,
    asked: impl Fn(&Shaped) -> bool,
) -> BTreeSet<usize> {
    let of = |premise: &Syntax| shapes.get(&read_of(premise)?.relation);
    let premises = premises.iter().enumerate();
    premises
        .filter(|(_, premise)| of(premise).is_some_and(&asked))
        .map(|(at, _)| at)
        .collect()
}

/// The first view of `shapes` that `tree` writes: that it asserts,
/// retracts or concludes. A list or a record a rule builds is written as any
/// relation is, and is read beside what its rule concludes. What it reads it
/// reads of the rules a shape is stored as.
pub(crate) fn written_by<'a>(
    tree: &Syntax,
    shapes: &'a BTreeMap<String, Shaped>,
) -> Option<&'a str> {
    use crate::phase::primitive::The;
    if shapes.is_empty() {
        return None;
    }
    let view = |relation: &str| {
        let (relation, _) = shapes
            .get_key_value(relation)
            .filter(|(_, shaped)| shaped.is_view())?;
        Some(relation.as_str())
    };
    if let Ok(definition) = Definition::read(tree) {
        return definition
            .assert
            .iter()
            .chain(&definition.retract)
            .find_map(|fact| match &fact.the {
                The::Attribute(relation) => view(relation),
                _ => None,
            });
    }
    match tree.applies() {
        // The head of a rule as the engine's compiler reads one; a select's
        // reports.
        Some("rule") => {
            let head = tree.operand()?.items.first()?;
            match head.applies() {
                Some("report") => None,
                _ => relation_in(head, &view),
            }
        }
        _ => relation_in(tree, &view),
    }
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
        Syntax::Map(entries) => {
            // `{:domain app.list.card :name ?k}`, a collection as a fact names
            // it, is read as `app.list.card/entry`.
            let mut parts = entries.iter();
            let domain = parts.find(|(key, _)| crate::phase::member(key) == Some("domain"));
            let domain = domain.and_then(|(_, value)| value.as_label());
            domain
                .and_then(|domain| known(&format!("{domain}/entry")))
                .or_else(|| {
                    entries.iter().find_map(|(key, value)| {
                        relation_in(key, known).or_else(|| relation_in(value, known))
                    })
                })
        }
        Syntax::Said(form, _) => relation_in(form, known),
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
            premise: spoken(premise),
            relation: relation.to_string(),
        }),
        None => Ok(()),
    }
}

/// A rule of `relation` that reads `premise` as it is stored, as
/// [`ShapeError::Recursive`] where the rule of `shapes` it reads comes, through
/// any others, to read `relation` in turn: nothing would order the two.
pub(crate) fn circular(
    relation: &str,
    premise: &Syntax,
    shapes: &BTreeMap<String, Shaped>,
) -> Result<(), ShapeError> {
    if reached([premise], shapes).contains(relation) {
        return Err(ShapeError::Recursive {
            premise: spoken(premise),
            relation: relation.to_string(),
        });
    }
    Ok(())
}

/// The relations `premises` read as they are stored, with those that the rules
/// of `shapes` they come to read in turn.
pub(crate) fn reached<'a>(
    premises: impl IntoIterator<Item = &'a Syntax>,
    shapes: &'a BTreeMap<String, Shaped>,
) -> BTreeSet<String> {
    let mut open: Vec<&Syntax> = premises.into_iter().collect();
    let mut seen = BTreeSet::new();
    while let Some(tree) = open.pop() {
        let found = RefCell::new(Vec::new());
        relation_in(tree, &|name| {
            found.borrow_mut().push(name.to_string());
            None
        });
        for name in found.into_inner() {
            if seen.contains(&name) {
                continue;
            }
            if let Some(shaped) = shapes.get(&name) {
                open.extend(shaped.stored_reads());
            }
            seen.insert(name);
        }
    }
    seen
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
    /// A select of a view naming a layer other than the primary is refused,
    /// [`ShapeError::InNoLayer`].
    ///
    /// Only a view's value is answered so, `{:html …}` ([`is_view`]). A list or
    /// a record, `{:tui …}` too, is read as any
    /// relation is, from what its rule is stored as: a value asserted under its
    /// name, or another rule of it, is held against it then, on the device of
    /// its author as on every other (#2314). So is a view the select says is a
    /// record it is not known to be. [`Self::edits`] gives the
    /// subscription of one.
    pub(crate) fn of(
        tree: &Syntax,
        shapes: &BTreeMap<String, Shaped>,
    ) -> Result<Option<Self>, ShapeError> {
        let view = selected(tree)
            .and_then(|read| shapes.get(&read.relation))
            .is_some_and(|shaped| is_view(&shaped.value));
        match view {
            true => Self::read(tree, shapes).transpose(),
            false => Ok(None),
        }
    }

    /// The subscription of each select of `checked` whose value a rule that
    /// `analyzer` knows builds, a view's or a list's or a record's: what
    /// [`Live::watch`](crate::live::Live::watch) keeps as edits, a row at a
    /// time. It says what that rule alone concludes. What the select answers is
    /// told by [`Checked::steps`](crate::Checked::steps), and may be a value
    /// asserted under the same name.
    pub fn edits(
        analyzer: &crate::Analyzer,
        checked: &crate::Checked,
    ) -> Result<Vec<Self>, ShapeError> {
        let mut shapes = analyzer.shapes().clone();
        for step in checked.steps() {
            if let crate::Step::Shaped(shaped) = step {
                shapes.insert(shaped.name.clone(), (**shaped).clone());
            }
        }
        let asks = |tree: &&Syntax| {
            let report = tree.operand().and_then(|operand| operand.items.first());
            tree.applies() == Some("rule")
                && report.is_some_and(|report| report.applies() == Some("report"))
        };
        let steps = checked.steps().iter();
        let mut answered =
            steps.filter(|step| matches!(step, crate::Step::Query(_) | crate::Step::Subscribed(_)));
        let mut edits = Vec::new();
        for tree in checked.analyzed().iter().filter(asks) {
            let step = answered.next();
            let Some(asked) = Self::read(tree, &shapes).transpose()? else {
                continue;
            };
            // The name the select was written with, which its rows say.
            let said = match step {
                Some(crate::Step::Query(query)) => match query.said.as_slice() {
                    [(relation, _)] => Some(relation.clone()),
                    _ => None,
                },
                Some(crate::Step::Subscribed(view)) => view.said.clone(),
                _ => None,
            };
            edits.push(Self { said, ..asked });
        }
        Ok(edits)
    }

    /// [`Self::of`], `None` where `tree` is no such select.
    fn read(tree: &Syntax, shapes: &BTreeMap<String, Shaped>) -> Option<Result<Self, ShapeError>> {
        let Read {
            relation,
            subject,
            term: value,
            layer,
            said,
        } = selected(tree)?;
        let shaped = shapes.get(&relation)?;
        if said.is_some_and(|said| !super::stored::fits(shaped, said)) {
            return None;
        }
        if let Some(layer) = layer.filter(|layer| !everywhere(layer)) {
            return Some(Err(ShapeError::InNoLayer {
                relation,
                layer: layer.to_string(),
            }));
        }
        // A set holds another rule's value whole, two equal ones once. A page
        // draws the parts of such a value as they stand, and never has it
        // whole; what is no page is answered by the rule it is stored as, as
        // in every other program.
        if !is_view(&shaped.value) && spread::places(&shaped.value) {
            return None;
        }
        // A quote of a form no value says stays as it is, and fits nothing.
        let mut forms = Vec::new();
        let value = apart(value, &mut forms).unwrap_or_else(|_| value.clone());
        Some(Ok(Self {
            shaped: shaped.clone(),
            subject: subject.clone(),
            value,
            said: None,
            forms,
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
    /// `(app.board {:of b:1 :view {…}})`.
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
                for (name, form) in &self.forms {
                    let Some(Syntax::Constant(held)) = bound.get(name) else {
                        return None;
                    };
                    for (name, part) in crate::compile::parts_of(form, held)? {
                        if !bind(&Syntax::Variable(name), &Syntax::Constant(part), &mut bound) {
                            return None;
                        }
                    }
                }
                let filled =
                    as_answered(&answered(&self.value, &bound), is_view(&self.shaped.value));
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
        self.answer_from(
            &mut self.leveled(live)?,
            env,
            super::leveled::CHAINS_AT_ONCE,
        )
        .await
    }

    /// [`answer_reported`](Self::answer_reported) of `leveled`, its levels
    /// not polled yet, `at_once` of its chains polled side by side.
    #[cfg(feature = "repository")]
    pub(crate) async fn answer_from<E: crate::live::Reader>(
        &self,
        leveled: &mut super::leveled::Leveled,
        env: &E,
        at_once: usize,
    ) -> Result<(Vec<Syntax>, Vec<crate::store::LeftOut>), crate::live::LiveError> {
        let mut mount = super::mount::Mount::new(leveled.chains().to_vec())?;
        let mut host = self.shaped.host();
        host.apply(&mount.apply(leveled.poll_at_once(env, at_once).await?)?)?;
        Ok((self.rows(&host), leveled.left_out()))
    }
}

/// A value and its premises with each call put in, and the variables only
/// the marked elements of what was put in need, and the subjects of that.
type Called = (Syntax, Vec<Syntax>, Beside);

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
/// not place, is no call: it reads what the rule is stored as, as it would
/// any relation.
///
/// What a callee's marked elements need is given too: a row of the caller
/// stands whether they are drawn or not, as the callee's own does.
///
/// A premise at an index of `held` is no call either.
pub(crate) fn called(
    value: &Syntax,
    premises: Vec<Syntax>,
    shapes: &BTreeMap<String, Shaped>,
    held: &BTreeSet<usize>,
) -> Result<Option<Called>, ShapeError> {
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
    let mut beside = Beside::default();
    let mut plain: BTreeMap<String, Syntax> = BTreeMap::new();
    let mut calls = 0;
    for (at, premise) in premises.iter().enumerate() {
        let read = read_of(premise).filter(|_| !held.contains(&at));
        let call = read.and_then(|read| {
            let Read {
                relation,
                subject,
                term,
                layer,
                said,
            } = read;
            let callee = shapes.get(&relation)?;
            if said.is_some_and(|said| !super::stored::fits(callee, said)) {
                return None;
            }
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
        if let Some(layer) = layer.filter(|layer| !everywhere(layer)) {
            return Err(ShapeError::InNoLayer {
                relation: callee.name.clone(),
                layer: layer.to_string(),
            });
        }
        calls += 1;
        let refused = || ShapeError::Called {
            premise: spoken(premise),
        };
        // The callee's variables renamed apart, each tagged with the call,
        // `?title[call1]`, which no author can write, its subject the
        // read's.
        let mut renamed: BTreeMap<String, Syntax> = BTreeMap::new();
        let mut every = names(&callee.value);
        every.extend(callee.premises.iter().flat_map(names));
        let apart = |name: &str| crate::syntax::tagged(name, &format!("call{calls}"));
        for name in every {
            // A value read again stays the one it is of read again
            // ([`first`]), so what shows it is told by that here too.
            let variable = match first(&name) {
                Some(of) => crate::syntax::tagged(&apart(&of), SHOWN),
                None => apart(&name),
            };
            renamed.insert(name, Syntax::Variable(variable));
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
        for (name, held) in &bound {
            if holds_markup(held)
                && let Some(attribute) = attribute_of(&value, name)
            {
                return Err(ShapeError::MarkupInAttribute {
                    premise: spoken(premise).into(),
                    variable: name.as_str().into(),
                    attribute: attribute.into(),
                    member: sendable(&given).map(|member| format!("{{:{member} ?{name}}}").into()),
                });
            }
            if let Syntax::Map(members) = held
                && !crate::select::is_set(held)
                && marks(&value, name)
            {
                let first = || {
                    members
                        .first()
                        .and_then(|(key, _)| crate::phase::member(key))
                };
                let member = match is_view(held) {
                    true => "html",
                    false => first().unwrap_or("member"),
                };
                return Err(ShapeError::WholeInMarkup {
                    premise: spoken(premise),
                    variable: name.clone(),
                    member: format!("{{:{member} ?{name}}}"),
                });
            }
            if matches!(held, Syntax::Map(_) | Syntax::Tuple(_))
                && !crate::select::is_set(held)
                && sends(&value, name)
            {
                return Err(ShapeError::WholeSent {
                    premise: spoken(premise),
                    variable: name.clone(),
                    member: sendable(held).map(|member| format!("{{:{member} ?{name}}}")),
                });
            }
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
        for (name, held) in &bound {
            if spread::lists(held) {
                value = spread::placing(&value, name, subject);
            }
        }
        value = filled(&value, &bound);
        let theirs = |held: &BTreeSet<String>| -> Vec<String> {
            let named = held.iter().filter_map(|name| renamed.get(name));
            named.flat_map(names).collect()
        };
        beside.needed.extend(theirs(&callee.beside.needed));
        beside.placed.extend(theirs(&callee.beside.placed));
        beside.placed.extend(names(subject));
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
                .map(|premise| filled(premise, &renamed)),
        );
    }
    if calls == 0 && !repeats(&value) && !is_view(&value) {
        return Ok(None);
    }
    let kept: Vec<Syntax> = kept.iter().map(|premise| filled(premise, &plain)).collect();
    Ok(Some((value, kept, beside)))
}

/// The first member of `held`, a record, that is one value, which a
/// handler can send.
fn sendable(held: &Syntax) -> Option<&str> {
    let Syntax::Map(members) = held else {
        return None;
    };
    members.iter().find_map(|(key, held)| {
        let held = crate::phase::typed(held).map_or(held, |(_, term)| term);
        matches!(held, Syntax::Variable(_) | Syntax::Constant(_))
            .then(|| crate::phase::member(key))
            .flatten()
    })
}

/// Whether `tree` is an element, `[:b ?s]`, and not the parts of a value,
/// `["/n/" ?n]`.
fn is_element(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Tuple(items) if items.first().is_some_and(|tag| tag.as_label().is_some()))
}

/// Whether `held` is a record or an element, or a list that has one at any
/// depth, `["/n/" [:b ?s]]`. What a set gathers is left out.
fn holds_markup(held: &Syntax) -> bool {
    match held {
        Syntax::Map(_) => !crate::select::is_set(held),
        Syntax::Tuple(items) => is_element(held) || items.iter().any(holds_markup),
        _ => false,
    }
}

/// The first attribute of an element in `tree` whose value holds `variable`,
/// a handler left out.
fn attribute_of<'a>(tree: &'a Syntax, variable: &str) -> Option<&'a str> {
    match tree {
        Syntax::Tuple(items) => {
            if let (true, Some(Syntax::Map(entries))) = (is_element(tree), items.get(1))
                && !crate::select::is_set(&items[1])
            {
                let held = entries.iter().find_map(|(key, value)| {
                    let name = crate::view::markup::attribute_name(key)?;
                    let holds = !name.starts_with("on/") && mentions(value, variable);
                    holds.then_some(name)
                });
                return held.or_else(|| {
                    items[2..]
                        .iter()
                        .find_map(|item| attribute_of(item, variable))
                });
            }
            items.iter().find_map(|item| attribute_of(item, variable))
        }
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(_, entry)| attribute_of(entry, variable)),
        Syntax::Application(_, operand) => {
            let mut items = operand.items.iter().chain(operand.terms.values());
            items.find_map(|item| attribute_of(item, variable))
        }
        _ => None,
    }
}

/// Whether the markup of `value`, a view's record `{:html [:p ?title]}`,
/// shows `variable`. What a handler sends is not shown.
fn marks(value: &Syntax, variable: &str) -> bool {
    matches!(value, Syntax::Map(entries) if entries.iter().any(|(key, markup)| {
        crate::phase::member(key) == Some("html") && mentions(&unmarked_of(markup), variable)
    }))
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

/// A read as the analyzer writes one, `(domain {:of subject :name term})`:
/// its relation, `domain/name`, its subject and its term as written,
/// the selector and the layer around it.
pub(super) fn read_parts(tree: &Syntax) -> Option<(String, &Syntax, &Syntax)> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    let Syntax::Reference(domain) = &**operator else {
        return None;
    };
    // `(?n = ?t)` and the comparisons are written alike and read nothing.
    if matches!(domain.as_str(), "==" | "<" | "<=" | ">" | ">=") {
        return None;
    }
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
/// `(:one X)`, `(:in {:of X :at :session})`, and what it wraps.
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

/// Whether a read whose term is `term` holds one value of
/// its subject, as the engine elects it when it reads: `(:one …)` and an
/// elected `(:max …)` or `(:min …)`, and no `(:many …)`,
/// whatever is claimed of the relation, since one relation may be claimed
/// with a star and without. A read `:in` a layer a variable names holds one value a layer, so one of its
/// subject only once that layer is `fixed`. An entry of a keyed
/// collection or positional relation holds many, and one at each key where
/// its read says so.
fn one(term: &Syntax, fixed: &BTreeSet<String>) -> bool {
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
            // The entry at a key that is fixed is as many as its read says.
            "entry"
                if inner.terms.get("key").is_some_and(|key| {
                    let key = names(key);
                    !key.is_empty() && key.iter().all(|name| fixed.contains(name))
                }) =>
            {
                term = held;
            }
            "entry" => return false,
            "one" | "max" | "min" => return true,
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
/// - `entity-from` fixes its inputs once its output is fixed as well: the
///   entity it derives is of one record, so the entity gives the record,
///   as a subjectless fact's subject gives its value. No other formula
///   fixes an input;
/// - the partition a rule about syntax is lowered to fixes what it gives, `match:` and `rest:`,
///   once the collection it is given is fixed;
/// - a read of a source of rows ([`crate::compile::cells`]) fixes all it
///   names once one row of it is told: a node, its block or a spilled value
///   by what it is read of; a span, an entry or a part by its own entity,
///   which is of one node or key and one position, or by those two;
/// - an equality, `==`, fixes either side once the other is fixed; a
///   comparison fixes nothing;
/// - nothing else fixes anything.
fn fixes(premise: &Syntax, fixed: &BTreeSet<String>) -> Vec<String> {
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
    if let Some((_, subject, term)) = read_parts(premise) {
        let subject_fixed = match subject {
            Syntax::Variable(name) => fixed.contains(name),
            Syntax::Blank => false,
            _ => true,
        };
        return match subject_fixed && one(term, fixed) {
            true => names(term),
            false => Vec::new(),
        };
    }
    // A partition gives the members that fit its pattern and the
    // others, both of the collection it is given and of nothing else:
    // the variables of its pattern are its own.
    if let Syntax::Application(operator, operand) = premise
        && operator.as_label() == Some(crate::compile::PARTITION_LABEL)
    {
        return match operand.terms.get("of").is_some_and(all_fixed) {
            true => ["match", "rest"]
                .iter()
                .filter_map(|part| operand.terms.get(*part))
                .flat_map(names)
                .collect(),
            false => Vec::new(),
        };
    }
    if let Syntax::Application(operator, operand) = premise
        && let Some(source) = operator.as_label()
        && crate::compile::cells(source).is_some()
    {
        let told = |cell: &str| {
            let cell = operand.terms.get(cell);
            cell.is_some_and(|cell| *cell != Syntax::Blank && all_fixed(cell))
        };
        let of = operand.items.iter().all(all_fixed);
        let one = match crate::compile::row_entity(source) {
            Some(row) => told(row) || of && told("at"),
            None => of,
        };
        let cells = operand.items.iter().chain(operand.terms.values());
        return match one {
            true => cells.flat_map(names).collect(),
            false => Vec::new(),
        };
    }
    // The entity `entity-from` derives is of the record it derives it
    // from and of no other: given the entity, the record is given, as a
    // subjectless fact's subject gives its value.
    if let Syntax::Application(operator, operand) = premise
        && operator.as_label() == Some("entity-from")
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
    // A choice has each case in one place, and a place has one case.
    if let Some((place, of, _)) = crate::phase::ranked::placed(premise) {
        let given = |name: &str| fixed.contains(name);
        return match given(place) || given(of) {
            true => vec![place.to_string(), of.to_string()],
            false => Vec::new(),
        };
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
pub(crate) fn determined(fixed: &BTreeSet<String>, premises: &[Syntax]) -> BTreeSet<String> {
    let mut fixed = fixed.clone();
    loop {
        let before = fixed.len();
        for premise in premises {
            for name in fixes(premise, &fixed) {
                fixed.insert(name);
            }
        }
        if fixed.len() == before {
            return fixed;
        }
    }
}

/// The values that `premises` read under a plain name of any entity, `_`, which
/// a rule that writes takes for one: who is asking,
/// `(_ :grocery/user ?who :in :session)`, is read so. Nothing in the text says
/// that one entity has it, so a deduction is not given them. A variable that
/// nothing else names, in `premises` or `beside` them, says what `_` does, and
/// is stored as it. A record or a tuple of several parts says what as many facts
/// of one entity do, which each part finds it by, so it is not read so.
pub(crate) fn of_any<'a>(premises: &'a [Syntax], beside: &[String]) -> Vec<&'a Syntax> {
    let mut named = beside.to_vec();
    premises
        .iter()
        .for_each(|premise| premise.variables(&mut named));
    let any = |subject: &Syntax| match subject {
        Syntax::Blank => true,
        Syntax::Variable(name) => named.iter().filter(|named| *named == name).count() == 1,
        _ => false,
    };
    let known = BTreeSet::new();
    (premises.iter())
        .filter_map(read_parts)
        .filter(|(_, subject, term)| any(subject) && one(term, &known) && parts(term) < 2)
        .map(|(_, _, term)| term)
        .collect()
}

/// How many values `term`, what a read holds, names by themselves: each part of a
/// record or a tuple, and of one in it, but `_`, typed or not.
fn parts(term: &Syntax) -> usize {
    match term {
        Syntax::Blank => 0,
        Syntax::Map(entries) => entries.iter().map(|(_, value)| parts(value)).sum(),
        Syntax::Tuple(items) => items.iter().map(parts).sum(),
        _ => {
            let wrapped = wrapper(term).map(|(_, held, _)| held);
            let typed = || crate::phase::written_type(term).map(|(_, held)| held);
            wrapped.or_else(typed).map_or(1, parts)
        }
    }
}

/// The first variable of `value`, the head value of a rule of a relation
/// holding one value a subject in each layer, that `premises` do not
/// determine from what is `given` of a fact the head concludes: its subject,
/// its layer and, of an entry of a keyed collection, its key. One definition
/// would give one subject, or one entry of it, several candidates there. A
/// head that elects, `(max ?rank)` or `(max {…} :by ?rank)`, picks one whole
/// candidate itself, and has none; an aggregate, `(max ?rank)` in a field of a
/// record among them, gathers what it holds into one value, and says nothing
/// of what stands beside it.
pub(crate) fn undetermined(
    given: &[&Syntax],
    value: &Syntax,
    premises: &[Syntax],
) -> Option<String> {
    if elects(value) {
        return None;
    }
    let fixed: BTreeSet<String> = given.iter().flat_map(|tree| names(tree)).collect();
    let fixed = determined(&fixed, premises);
    let mut shown = Vec::new();
    bare(value, &mut shown);
    shown.into_iter().find(|name| !fixed.contains(name))
}

/// The variables of `tree` outside any application but a form after a
/// backtick, which is a value built of them, and but the one collection
/// `...` takes: an aggregate, `(count ?todo)`, `(max ?title :by ?k)`,
/// gathers its variables into one value a subject.
fn bare(tree: &Syntax, into: &mut Vec<String>) {
    match tree {
        Syntax::Variable(name) => into.push(name.clone()),
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| bare(value, into)),
        Syntax::Tuple(items) => items.iter().for_each(|item| bare(item, into)),
        form if crate::phase::is_data(form) => form.variables(into),
        list if spread::is_ordered(list) => {}
        // What says a type, `(text ?title)`, or that there may be none,
        // `(option ?title)`, says nothing of how many.
        form => {
            let typed = crate::phase::written_type(form).map(|(_, held)| held);
            let held = typed.or_else(|| crate::phase::option(form));
            if let Some(held) = held.or_else(|| crate::pattern::rest_of(form)) {
                bare(held, into);
            }
        }
    }
}

/// What a head gathers, `(count ?x)`.
pub(crate) struct Gathered {
    /// How: `count`, `distinct`, `list`, `max` or `min`.
    pub word: String,
    /// What is gathered, as it is said: of a record chosen by a field of it, the
    /// field.
    pub of: Syntax,
    /// The variables of all that is gathered.
    pub names: Vec<String>,
    /// The variables that stand beside it, for each of which it is gathered: in
    /// what the head says, and in each row of a spread it is in.
    pub beside: BTreeSet<String>,
}

/// Each gather `value`, what a head says, holds.
pub(crate) fn gathers_of(value: &Syntax) -> Vec<Gathered> {
    let mut found = Vec::new();
    // One whose spreads are no spreads is refused as that, where it is laid out.
    if let Ok(value) = spread::collapsed(value) {
        gathers_in(&value, &BTreeSet::from_iter(beside(&value)), &mut found);
    }
    found
}

fn gathers_in(tree: &Syntax, shown: &BTreeSet<String>, into: &mut Vec<Gathered>) {
    if let Some((word, of)) = gather_of(tree) {
        into.push(Gathered {
            word: word.to_string(),
            of: match crate::primitive::listed(tree) {
                Some((Syntax::Map(_), by)) => by.clone(),
                _ => of.clone(),
            },
            names: names(of),
            beside: shown.clone(),
        });
        return;
    }
    if let Some((row, key)) = spread::parts(tree) {
        // `[... (distinct ?tag)]` and `(list ?tag :by ?at)` are all gathered and
        // nothing else, as a set is.
        if let Syntax::Variable(_) = row {
            let mut names = names(row);
            names.extend(key.map(str::to_string));
            return into.push(Gathered {
                word: key.map_or(DISTINCT, |_| LIST).to_string(),
                of: row.clone(),
                names,
                beside: shown.clone(),
            });
        }
        let mut shown = shown.clone();
        shown.extend(key.map(str::to_string));
        shown.extend(beside(row));
        return gathers_in(row, &shown, into);
    }
    match tree {
        form if crate::phase::is_data(form) => {}
        Syntax::Application(_, operand) => {
            let held = operand.items.iter().chain(operand.terms.values());
            held.for_each(|held| gathers_in(held, shown, into));
        }
        Syntax::Map(entries) => entries
            .iter()
            .for_each(|(_, value)| gathers_in(value, shown, into)),
        Syntax::Tuple(items) => {
            // Among others, `[:main [:h1 ?title] ... (distinct ?list)]`, a repeat of
            // one is how a part is there or not.
            let alone = items.len() == 1;
            let part = |item: &&Syntax| {
                let bare = |(row, _): (&Syntax, _)| matches!(row, Syntax::Variable(_));
                alone || gather_of(item).is_some() || !spread::parts(item).is_some_and(bare)
            };
            let parts = items.iter().filter(part);
            parts.for_each(|item| gathers_in(item, shown, into));
        }
        _ => {}
    }
}

/// The word and what is gathered of `tree`, a gather as it is written or as
/// the node it is read as.
fn gather_of(tree: &Syntax) -> Option<(&str, &Syntax)> {
    let Syntax::Application(_, operand) = tree else {
        return None;
    };
    let word = match spread::Gather::of(tree) {
        Some(gather) => gather.word(),
        None => tree.applies()?,
    };
    let of = match (word, operand.items.as_slice()) {
        ("max" | "min", _) => crate::primitive::picked(tree)?,
        ("count" | DISTINCT, [of]) if operand.terms.is_empty() => of,
        _ => return None,
    };
    Some((word, of))
}

/// The variables `tree` shows outside what it gathers and its spreads.
fn beside(tree: &Syntax) -> Vec<String> {
    if gather_of(tree).is_some() || spread::is_rows(tree) {
        return Vec::new();
    }
    match tree {
        Syntax::Application(_, operand) if !crate::phase::is_data(tree) => {
            let held = operand.items.iter().chain(operand.terms.values());
            held.flat_map(beside).collect()
        }
        Syntax::Map(entries) => (entries.iter())
            .flat_map(|(key, value)| names(key).into_iter().chain(beside(value)))
            .collect(),
        Syntax::Tuple(items) => items.iter().flat_map(beside).collect(),
        other => names(other),
    }
}

/// Whether `tree` is an election, `(max ?x)` or `(min ?x)`.
fn elects(tree: &Syntax) -> bool {
    matches!(tree.applies(), Some("max" | "min"))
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

/// The entry of a keyed collection or positional relation `premise`
/// reads, `(?l :list/item {?k ?t})`: the variables of what it holds, `?t`,
/// and of its key, `?k`.
pub(super) fn entry(premise: &Syntax) -> Option<(Vec<String>, Vec<String>)> {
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

/// What the read `premise` of an entry reads of it, and its key.
fn keyed(premise: &Syntax) -> Option<(Syntax, Syntax)> {
    let (_, _, mut term) = read_parts(premise)?;
    while let Some((label, held, inner)) = wrapper(term) {
        if label == "entry" {
            let mut held = held;
            while let Some((_, within, _)) = wrapper(held) {
                held = within;
            }
            return Some((held.clone(), inner.terms.get("key")?.clone()));
        }
        term = held;
    }
    None
}

/// The variables that each keyed spread, `... (list ROW :by ?k)`, introduces with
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

/// Whether `variable` stands for a whole value of a field of many `premise`
/// reads, and for no member of a record one is.
fn is_each(premise: &Syntax, variable: &str) -> bool {
    fn is(term: &Syntax, variable: &str) -> bool {
        match term {
            Syntax::Variable(name) => name == variable,
            Syntax::Application(operator, wrapper) if operator.as_label() != Some("one") => {
                matches!(wrapper.items.as_slice(), [inner] if is(inner, variable))
            }
            _ => false,
        }
    }
    matches!(premise, Syntax::Application(_, operand)
        if read_parts(premise).is_some()
            && operand.terms.values().any(|term| is(term, variable)))
}

/// Give out `premises` among `parts`, and tell each part's rows apart and
/// order them ([`told`]), as if every value read were there and the page as its
/// author wrote it: a value read again to be shown ([`SHOWN`]) is there the
/// value it is of, and an element drawn where such a value is there
/// ([`spread::ELEMENT`]) is part of the row it stands in, which shows what the
/// element does. Then each part that shows a value read again is given that
/// read.
///
/// So a page draws the same rows whether a member is read `(option …)` or not,
/// where every record has it, and where one is missing, what shows it is left
/// out and nothing else.
///
/// One value tells no row apart, though an element shows it: that of a field of
/// many that may be missing. The element is drawn once for each, `[:li ?t [:em
/// ?note]]` of a thing with two notes being one row with two (the maintainer,
/// 2026-12-03). Nor does what is known by such a value alone. Those whose
/// read [`elided`] made required are among what is known `beside`.
fn assign(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
    beside: &Beside,
) -> Result<(), ShapeError> {
    let (again, premises): (Vec<Syntax>, Vec<Syntax>) = premises
        .iter()
        .cloned()
        .partition(|premise| names(premise).iter().any(|name| first(name).is_some()));
    if again.is_empty() && !written.iter().any(spread::is_element) {
        return told(parts, written, subject, &premises, beside);
    }
    let as_written = |name: &String| first(name).unwrap_or_else(|| name.clone());
    let missing: BTreeSet<String> = again
        .iter()
        .flat_map(names)
        .filter_map(|name| first(&name))
        .collect();
    let subject_names: BTreeSet<String> = names(subject).into_iter().collect();
    let settled = determined(&subject_names, &premises);
    // What an element shows alone, though it stands in a row.
    let mut alone = beside.needed.clone();
    alone.extend(missing.iter().filter_map(|name| {
        let shown = crate::syntax::tagged(name, SHOWN);
        // A part that is no element is one of the row it stands in.
        let alone = !(0..parts.len())
            .any(|at| spread::is_part(&written[at]) && parts[at].holes.contains(&shown));
        (alone && again.iter().any(|premise| is_each(premise, &shown))).then(|| name.clone())
    }));
    let known: BTreeSet<String> = premises
        .iter()
        .map(names)
        .filter(|names| !names.iter().any(|name| alone.contains(name)))
        .flatten()
        .chain(
            missing
                .iter()
                .filter(|name| !alone.contains(*name))
                .cloned(),
        )
        .collect();
    // The row each part's rows are drawn in: its own, or, an element's that
    // shows nothing alone, the one it stands in. What another element shows
    // beside that is of the row too. The page is one whatever it shows.
    let mut row_of: Vec<usize> = Vec::new();
    let mut shows: Vec<Vec<(String, String)>> = Vec::new();
    // Each beside what tells the row by it, itself or what is seen of it.
    let plainly = |name: &String| (name.clone(), name.clone());
    for (at, part) in parts.iter().enumerate() {
        let holes: Vec<String> = part.holes.iter().map(as_written).collect();
        shows.push(holes.iter().map(plainly).collect());
        let row = part.parent.map(|parent| row_of[parent]);
        let Some(row) = row.filter(|_| spread::is_element(&written[at])) else {
            row_of.push(at);
            continue;
        };
        // An element inside one is of the row that holds the outermost.
        let mut of = row;
        while spread::is_element(&written[of]) {
            of = row_of[parts[of].parent.expect("an element stands in a row")];
        }
        let (its, own): (Vec<String>, Vec<String>) = holes.into_iter().partition(|name| match of {
            0 => settled.contains(name) && known.contains(name),
            _ => known.contains(name) || parts[of].holes.contains(name),
        });
        row_of.push(if own.is_empty() { row } else { at });
        if of > 0 || own.is_empty() {
            shows[of].extend(its.iter().map(|name| {
                let seen = spread::seen(&written[at], name);
                (name.clone(), seen.unwrap_or(name).to_string())
            }));
        }
    }
    let rows: Vec<usize> = (0..parts.len()).filter(|at| row_of[*at] == *at).collect();
    let place = |at: usize| rows.iter().position(|row| *row == at);
    let mut read = Vec::new();
    for at in &rows {
        // Every element of the row may be left out, and it shows nothing else.
        let is_set = matches!(spread::parts(&written[*at]), Some((_, None)));
        if is_set
            && parts[*at].holes.is_empty()
            && !shows[*at].is_empty()
            && shows[*at].iter().all(|(name, _)| missing.contains(name))
        {
            return Err(ShapeError::Unread(spread::said(&written[*at])));
        }
        // In the order the row writes them.
        let mut order = Vec::new();
        let element = |part: usize| spread::is_element(&written[part]).then(|| &parts[part].row);
        shown(&parts[*at].row, &element, &mut order);
        let order: Vec<String> = order.iter().map(as_written).collect();
        let mut holes = shows[*at].clone();
        holes.sort_by_key(|(name, _)| order.iter().position(|written| written == name));
        let mut holes: Vec<String> = holes.into_iter().map(|(_, told)| told).collect();
        let mut seen = BTreeSet::new();
        holes.retain(|name| seen.insert(name.clone()));
        read.push(Part {
            parent: parts[*at].parent.and_then(|parent| place(row_of[parent])),
            children: Vec::new(),
            holes,
            ..parts[*at].clone()
        });
    }
    let as_rows: Vec<Syntax> = rows.iter().map(|at| written[*at].clone()).collect();
    told(&mut read, &as_rows, subject, &premises, beside)?;
    for (at, read) in rows.iter().zip(read) {
        // A row that shows the value read again is told by that.
        let holes = parts[*at].holes.clone();
        let here = |name: String| {
            let again = crate::syntax::tagged(&name, SHOWN);
            if holes.contains(&again) { again } else { name }
        };
        parts[*at].premises = read.premises;
        parts[*at].order = read.order;
        parts[*at].identity = read.identity.into_iter().map(here).collect();
        parts[*at].least = read.least.into_iter().map(here).collect();
    }
    for at in 0..parts.len() {
        let shown_above = |name: &String| {
            (0..parts.len()).any(|part| {
                part != at && above(parts, part, at) && parts[part].holes.contains(name)
            })
        };
        let shown: Vec<String> = parts[at]
            .holes
            .iter()
            .filter(|name| first(name).is_some() && !shown_above(name))
            .cloned()
            .collect();
        let reads = again
            .iter()
            .filter(|premise| names(premise).iter().any(|name| shown.contains(name)));
        let reads: Vec<Syntax> = reads.cloned().collect();
        parts[at].premises.extend(reads);
    }
    Ok(())
}

/// Give out `premises` among `parts`, and tell each part's rows apart and
/// order them (`design/views/differential-subscriptions.md`, §2 and §3.1).
///
/// The subject is the root's, and what a part's row shows is that part's,
/// the outermost where a row shows what a row above it shows. What a keyed
/// spread's entry introduces counts as shown by its row ([`introduced`]).
/// A part reads the premises on the ways to what is its own, and the
/// conditions that hang on them ([`ways`]). A premise no part reads is
/// refused as [`ShapeError::Crossed`].
///
/// What a row shows tells it apart, and in a keyed spread what holds that
/// ([`Ways`]). In a set, `... (distinct ROW)`, the holder does not: it is asked
/// for, and two that show the same are one row.
///
/// A part's identity is what tells its rows apart that nothing above it and
/// no read of one value determines ([`determined`]); the root's is its
/// subject, and a value it shows that the subject does not determine is
/// refused ([`ShapeError::Undetermined`]), or where the relation holds several
/// ([`Beside::many`]) tells them apart. A keyed spread's order is the key
/// of the entry that introduces its rows, left out of its identity but
/// where the part gathers that key; two such entries are refused
/// ([`ShapeError::Ordered`]).
fn told(
    parts: &mut [Part],
    written: &[Syntax],
    subject: &Syntax,
    premises: &[Syntax],
    beside: &Beside,
) -> Result<(), ShapeError> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    let subject_names = names(subject);
    let whole: Vec<Syntax> = premises.iter().chain(written.first()).cloned().collect();
    // The variables each part shows, outermost first.
    let mut shown: Vec<BTreeSet<String>> = vec![BTreeSet::new(); parts.len()];
    let introduced = introduced(parts, written, premises);
    let mut by_depth: Vec<usize> = (0..parts.len()).collect();
    by_depth.sort_by_key(|at| {
        (0..parts.len())
            .filter(|part| above(parts, *part, *at))
            .count()
    });
    for at in by_depth {
        for name in parts[at].holes.iter().chain(&introduced[at]) {
            let above_it = (0..parts.len())
                .any(|part| part != at && above(parts, part, at) && shown[part].contains(name));
            if !above_it && !subject_names.contains(name) {
                shown[at].insert(name.clone());
            }
        }
    }
    // What each part writes or introduces, also where a row above it writes
    // that too. What a row above introduces is that row's entry, which the
    // row is.
    let writes: Vec<BTreeSet<String>> = (0..parts.len())
        .map(|at| {
            let mut writes: BTreeSet<String> = parts[at].holes.iter().cloned().collect();
            writes.extend(introduced[at].iter().cloned());
            for part in (0..at).filter(|part| above(parts, *part, at)) {
                writes.retain(|name| !introduced[part].contains(name));
            }
            writes.retain(|name| !subject_names.contains(name));
            writes
        })
        .collect();
    let mut given =
        Ways::new(premises, &read, &beside.needed).give(parts, &shown, &writes, &subject_names);
    rooted(
        parts,
        written,
        premises,
        &beside.placed,
        &introduced,
        &subject_names,
        &mut given,
    )?;
    // A set, `... (distinct ROW)`, holds each row once, whatever holds what
    // the row shows: that decides which premises the part reads, and tells
    // no two of its rows apart. A row that another rule's value is put in with
    // a list in it is that value, whole: what it shows outside the list does
    // not say whose list it is, so it is one of the value's subject.
    for at in 1..parts.len() {
        let is_set = matches!(spread::parts(&written[at]), Some((_, None)));
        if is_set && parts[at].gather.is_none() {
            let of: BTreeSet<String> = spread::placed(&written[at])
                .iter()
                .flat_map(names)
                .collect();
            let tells = |name: &String| shown[at].contains(name) || of.contains(name);
            given[at].tells.retain(tells);
        }
    }
    if let Some(crossed) = (0..premises.len())
        .find(|premise| !given.iter().any(|reads| reads.premises.contains(premise)))
    {
        return Err(ShapeError::Crossed {
            premise: spoken(&premises[crossed]),
        });
    }
    let given_premises: Vec<Vec<Syntax>> = given
        .iter()
        .map(|reads| {
            reads
                .premises
                .iter()
                .map(|premise| premises[*premise].clone())
                .collect()
        })
        .collect();
    for (at, premises) in given_premises.into_iter().enumerate() {
        parts[at].premises = premises;
    }
    // Each repeat is read, and what each part shows is bound on its line.
    for at in 1..parts.len() {
        if parts[at].premises.is_empty() {
            let said = spread::said(&written[at]);
            let row = spread::parts(&written[at]).map(|(row, _)| row);
            return Err(match (spread::Gather::of(&written[at]), row) {
                (Some(_), Some(Syntax::Variable(of))) => ShapeError::Beside(said, of.clone()),
                _ => ShapeError::Unread(said),
            });
        }
    }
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
        let mut line_reads: Vec<Syntax> = parts[at].premises.clone();
        let mut line = parts[at].parent;
        while let Some(part) = line {
            fixed.extend(given[part].tells.iter().cloned());
            line_reads.extend(parts[part].premises.iter().cloned());
            line = parts[part].parent;
        }
        fixed.retain(|name| !shown[at].contains(name));
        let fixed = determined(&fixed, &line_reads);
        let own = |name: &String| given[at].tells.contains(name);
        if at == 0 {
            let free = parts[0].holes.iter().filter(|hole| !fixed.contains(*hole));
            let free: Vec<&String> = free.collect();
            if let Some(hole) = free.first().filter(|_| !beside.many) {
                return Err(ShapeError::Undetermined(hole.to_string()));
            }
            let mut told = subject_names.clone();
            for hole in free {
                if !told.contains(hole) {
                    told.push(hole.clone());
                }
            }
            parts[0].identity = told;
            continue;
        }
        let key = spread::parts(&written[at])
            .and_then(|(_, key)| key)
            .map(ToString::to_string);
        let introduces = line_reads
            .iter()
            .filter_map(entry)
            .any(|(_, named)| key.is_some() && named.iter().eq(key.iter()));
        // What the entry whose key the spread names holds. An entry of that,
        // `(?r :r/log {?j ?m})` under `(?p :p/log {?k ?r})`, has its rows in
        // the order of the first.
        let holds: BTreeSet<String> = line_reads
            .iter()
            .filter_map(entry)
            .filter(|(_, named)| key.is_some() && named.iter().eq(key.iter()))
            .flat_map(|(held, _)| held)
            .collect();
        let nested = |premise: &&Syntax| {
            read_parts(premise).is_some_and(
                |(_, subject, _)| matches!(subject, Syntax::Variable(of) if holds.contains(of)),
            )
        };
        // The keys of the entries that hold what is the row's.
        let mut keyed: Vec<Vec<String>> = line_reads
            .iter()
            .filter(|premise| !nested(premise))
            .filter_map(entry)
            .filter(|(held, _)| {
                held.iter().any(|name| {
                    // Beside the entry whose key it names, one that holds
                    // what the row does not show orders no row.
                    let shows = !introduces || shown[at].contains(name);
                    own(name) && !fixed.contains(name) && shows
                })
            })
            .map(|(_, key)| key)
            // A key that a row above has orders nothing within it.
            .filter(|key| key.is_empty() || !key.iter().all(|name| fixed.contains(name)))
            .collect();
        // An entry that holds what a repeat inside shows, and none of this
        // row's: the row is one of the key, which tells it apart.
        let bare = keyed.is_empty()
            && parts[at]
                .premises
                .iter()
                .filter_map(entry)
                .any(|(_, named)| named.iter().eq(key.iter()));
        keyed.sort();
        keyed.dedup();
        // Entries of several collections under one key stand in one order. A
        // set promises none, so it may be led to by any number of keys.
        if introduces && keyed.len() > 1 {
            return Err(ShapeError::Ordered(spread::said(&written[at])));
        }
        let keyed: Vec<String> = keyed.into_iter().flatten().collect();
        // A keyed spread, `... (list ROW :by ?at)`, stands in the order of the key
        // of the entry that introduces its rows, and names that key; a
        // set, `... (distinct ROW)`, in the order of its rows' identity, which
        // the entry's key is no part of: a member under two keys is one row
        // of the set, and two of the spread. A key of no entry is a value the row
        // reads. One that the row determines, `(?t :todo/position ?at)`,
        // orders it alone: a write of that value moves the row. One it
        // does not, `(?t :t/tag* ?at)`, tells rows apart too, so the row
        // stands once for each.
        // A name that nothing gives a value, one misspelled, orders nothing.
        let reads = |key: &str| {
            let binds = |premise: &&Syntax| {
                !matches!(premise.applies(), Some("unless" | "<" | "<=" | ">" | ">="))
            };
            let mut binding = parts[at].premises.iter().filter(binds);
            binding.any(|premise| names(premise).iter().any(|name| name == key))
        };
        let order = match key.as_deref() {
            None => Vec::new(),
            Some(key) if matches!(keyed.as_slice(), [only] if only == key) => keyed.clone(),
            Some(key) if bare => vec![key.to_string()],
            Some(key)
                if !introduces
                    && reads(key)
                    && own(&key.to_string())
                    && !fixed.contains(key)
                    && !is_entity(&line_reads, key) =>
            {
                vec![key.to_string()]
            }
            // The place of a case in its choice is as much the row's as the case.
            Some(key)
                if !introduces
                    && crate::phase::ranked::place_of(&parts[at].premises, key)
                        .is_some_and(|case| own(&case) && !fixed.contains(&case)) =>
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
        // Each of its variables that what is told apart so far does not
        // determine; the layer of a read `:in ?layer` of a subject told
        // apart comes first, since with it the read holds one value and
        // determines it (one row a layer, its value set in place), then
        // what the row shows, in the order of its holes, then what holds
        // that, by where the premises read it ([`placed`]). An entity goes before a value it may hold.
        // What is seen of an entity stands where the entity would.
        let entity = |name: &String| is_entity(&line_reads, seen::seen_of(name));
        let mut pending: Vec<String> = Vec::new();
        let hidden = given[at]
            .tells
            .iter()
            .filter(|name| !shown[at].contains(*name));
        // Each of these told by where it stands, not by what it is called: a
        // rule is stored as this order says.
        let mut before = subject_names.clone();
        let mut above = Vec::new();
        let mut line = parts[at].parent;
        while let Some(part) = line {
            above.push(part);
            line = parts[part].parent;
        }
        for part in above.iter().rev().map(|part| &parts[*part]) {
            before.extend(part.identity.iter().chain(&part.order).cloned());
        }
        before.extend(parts[at].holes.iter().cloned());
        let introduced = placed(introduced[at].iter().cloned(), &before, &line_reads, &whole);
        // Two of these may change places only as two of those do.
        before.extend(introduced.iter().cloned());
        let hidden = placed(hidden.cloned(), &before, &line_reads, &whole);
        for entities in [true, false] {
            let order = parts[at].holes.iter().chain(&introduced);
            for name in order.chain(&hidden) {
                if own(name) && entity(name) == entities && !pending.contains(name) {
                    pending.push(name.clone());
                }
            }
        }
        // A key that is itself what is gathered, `(distinct ?k)`, tells its
        // rows apart, and so does the one a spread names: a member under two
        // keys has both.
        let gathers = |name: &String| {
            order.contains(name)
                || parts[at].gather.is_some()
                    && matches!(&parts[at].row, Shape::Hole(of) if of == name)
        };
        // The key comes last: rows at one key stand by what they are of, and by
        // whose entries they are after that.
        pending.sort_by_key(|name| order.contains(name));
        let mut identity: Vec<String> = Vec::new();
        let mut known = fixed.clone();
        loop {
            pending
                .retain(|name| !known.contains(name) && (!keyed.contains(name) || gathers(name)));
            let layers = free_layers(&line_reads, &known);
            let next = pending
                .iter()
                .find(|name| layers.contains(*name))
                .or_else(|| pending.first())
                .cloned();
            let Some(name) = next else {
                break;
            };
            known.insert(name.clone());
            known = determined(&known, &line_reads);
            identity.push(name);
        }
        // One that came first may be determined by one that came after.
        for name in identity.clone() {
            let others: BTreeSet<String> = identity
                .iter()
                .filter(|other| **other != name && !order.contains(other))
                .chain(&fixed)
                .cloned()
                .collect();
            if determined(&others, &line_reads).contains(&name) {
                identity.retain(|other| *other != name);
            }
        }
        let shown = parts[at].holes.iter().filter(|name| !order.contains(name));
        parts[at].least = order
            .iter()
            .chain(shown.filter(|name| own(name) && !known.contains(*name)))
            .cloned()
            .collect();
        parts[at].identity = identity;
        parts[at].order = order;
    }
    Ok(())
}

/// Leave each part of `given` what has to hold for a row of it to be there,
/// and give the rest to what it gathers and lists ([`branches`]). A value
/// whose own premises do not say what it is of is refused
/// ([`ShapeError::Unrooted`]).
fn rooted(
    parts: &[Part],
    written: &[Syntax],
    premises: &[Syntax],
    placed: &BTreeSet<String>,
    introduced: &[Vec<String>],
    subject: &[String],
    given: &mut [ways::Reads],
) -> Result<(), ShapeError> {
    let is_branch = |part: usize| part > 0 && !spread::is_element(&written[part]);
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    if !(1..parts.len()).any(is_branch) {
        return Ok(());
    }
    let binds: Vec<bool> = premises
        .iter()
        .map(|premise| !matches!(premise.applies(), Some("unless" | "<" | "<=" | ">" | ">=")))
        .collect();
    let mut asks: Vec<BTreeSet<usize>> = given.iter().map(|reads| reads.premises.clone()).collect();
    let mut named: Vec<BTreeSet<String>> = Vec::new();
    for (at, part) in parts.iter().enumerate() {
        let mut names: BTreeSet<String> = part.holes.iter().cloned().collect();
        // A row is of something too. A count is of the values alone.
        if part.gather.is_none() {
            names.extend(given[at].tells.iter().cloned());
            // Of the entry too, where it shows no more than its key and that
            // says which one it is, inside the rows it stands in.
            let outer = (0..at).filter(|other| above(parts, *other, at));
            let outer =
                outer.flat_map(|other| parts[other].holes.iter().chain(&given[other].tells));
            let known = outer.chain(&part.holes).chain(subject);
            let known = determined(&known.cloned().collect(), premises);
            let held = premises.iter().filter_map(entry).filter(|(_, key)| {
                at > 0 && !key.is_empty() && key.iter().all(|key| part.holes.contains(key))
            });
            names.extend(
                held.flat_map(|(held, _)| held)
                    .filter(|name| known.contains(name)),
            );
        }
        if at == 0 {
            names.extend(subject.iter().cloned());
        }
        named.push(names);
    }
    // What a rule put in is of is named where it is first read.
    for name in placed {
        let reads = |at: &usize| {
            asks[*at]
                .iter()
                .any(|premise| read[*premise].contains(name))
        };
        if let Some(at) = (0..parts.len()).find(reads) {
            named[at].insert(name.clone());
        }
    }
    let branches = Branches {
        read: &read,
        binds: &binds,
    };
    let shown = parts.iter().flat_map(|part| &part.holes);
    let shown = shown.chain(introduced.iter().flatten()).cloned().collect();
    branches.give_out(parts, &named, &shown, &is_branch, &mut asks);
    let bound: BTreeSet<&String> = asks[0]
        .iter()
        .filter(|premise| binds[**premise])
        .flat_map(|premise| &read[*premise])
        .collect();
    let mut plain = subject.iter().chain(&parts[0].holes);
    if let Some(free) = plain.find(|name| !bound.contains(name))
        && let Some(reads) = (0..premises.len()).find(|at| binds[*at] && read[*at].contains(free))
    {
        return Err(ShapeError::Unrooted {
            free: free.clone(),
            line: spoken(&branches::rooting(&premises[reads], free)),
        });
    }
    for (reads, premises) in given.iter_mut().zip(asks) {
        reads.premises = premises;
    }
    Ok(())
}

/// The condition that says which `free` there are by one of `premises`, which
/// each give a greatest or a least value only of those it reads too. Which one
/// is no matter of the order they are written in, or of what `free` is called:
/// a rule is named by it.
pub(crate) fn root(premises: &[Syntax], free: &str) -> Option<Syntax> {
    let binds =
        |premise: &&Syntax| !matches!(premise.applies(), Some("unless" | "<" | "<=" | ">" | ">="));
    let reads = premises.iter().filter(binds);
    let reads = reads.filter(|premise| names(premise).iter().any(|name| name == free));
    let unnamed = BTreeMap::from([(free.to_string(), Syntax::Blank)]);
    let roots = reads.map(|premise| branches::rooting(premise, free));
    roots.min_by_key(|root| {
        // Two relations that read `free` at other places are told apart too.
        let named = crate::pattern::replaced(root, &unnamed).to_string();
        (named, root.to_string())
    })
}

/// Whether some read among `premises` types `name` as an entity or is of
/// it.
fn is_entity(premises: &[Syntax], name: &str) -> bool {
    premises.iter().any(|premise| {
        read_parts(premise).is_some_and(|(_, subject, term)| {
            matches!(subject, Syntax::Variable(subject) if subject == name)
                || typed_entity(term, name)
        })
    })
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
    /// Whether the value is a view's: a page draws nothing where its markup
    /// places a missing value, and the element around it stands.
    drawn: bool,
    /// The roots, as the rows of part 0 under a row that is no one's.
    top: Row,
}

impl ValueHost {
    /// A host of `parts` whose chains are `lines`, holding nothing.
    fn new(parts: Vec<Part>, lines: Vec<Vec<usize>>, drawn: bool) -> Self {
        Self {
            parts,
            lines,
            drawn,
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
            .filter_map(|root| {
                let value = self.render(&self.parts[0].row, &[root])?;
                Some((root.key.clone(), as_written(&value)))
            })
            .collect()
    }

    /// The value of a hole, from the innermost row that holds it: none where
    /// an optional read found none.
    fn hole(name: &str, rows: &[&Row]) -> Option<Value> {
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
    }

    /// The rows of repeat `part` under the innermost of `rows`, each its
    /// value.
    fn rows(&self, part: usize, rows: &[&Row]) -> Vec<Syntax> {
        let Some(held) = rows.last().and_then(|row| row.repeats.get(&part)) else {
            return Vec::new();
        };
        held.iter()
            .filter_map(|row| {
                let mut within = rows.to_vec();
                within.push(row);
                self.render(&self.parts[part].row, &within)
            })
            .collect()
    }

    /// `shape` with its holes put in from `rows`, the innermost last.
    ///
    /// None where a value it needs is missing, as the engine builds nothing of
    /// it: a list has no such row. A record is held without a member that is
    /// missing, and markup with a blank in its place.
    fn render(&self, shape: &Shape, rows: &[&Row]) -> Option<Syntax> {
        // A list ends before its last part where that is marked `(option …)` and
        // missing.
        let ended = |items: &[Shape]| {
            let last = items.last().and_then(optional);
            let last = last.map(|held| untyped(held).unwrap_or(held));
            matches!(last, Some(Shape::Hole(name)) if Self::hole(name, rows).is_none())
        };
        let spliced = |items: &[Shape]| {
            let mut out = Vec::new();
            for item in &items[..items.len() - usize::from(ended(items))] {
                match item {
                    Shape::Repeat(part) => out.extend(self.rows(*part, rows)),
                    // `(option ?note)`, and it is missing.
                    other if self.lacks(other, rows) => {}
                    other => out.push(self.render(other, rows)?),
                }
            }
            Some(out)
        };
        Some(match shape {
            Shape::Literal(literal) => literal.clone(),
            Shape::Hole(name) => match Self::hole(name, rows) {
                Some(value) => Syntax::Constant(value),
                None if self.drawn => Syntax::Blank,
                None => return None,
            },
            Shape::Record(entries) => {
                let mut held = Vec::new();
                for (key, value) in entries {
                    if self.lacks(value, rows) {
                        continue;
                    }
                    let option = optional(value);
                    let member = option.unwrap_or(value);
                    let member = untyped(member).unwrap_or(member);
                    let missing = match member {
                        Shape::Hole(name) => Self::hole(name, rows).is_none(),
                        _ => false,
                    };
                    if !missing || self.drawn && option.is_none() {
                        held.push((key.clone(), self.render(value, rows)?));
                    }
                }
                Syntax::Map(held)
            }
            // A term's type and its option are what the rule's premises
            // read it as; the value holds the term.
            Shape::Apply(..) if let Some(inner) = optional(shape).or_else(|| untyped(shape)) => {
                self.render(inner, rows)?
            }
            Shape::Tuple(items) => Syntax::Tuple(spliced(items)?),
            Shape::Apply(operator, items, terms) => {
                let mut held = BTreeMap::new();
                for (term, value) in terms {
                    if !self.lacks(value, rows) {
                        held.insert(term.clone(), self.render(value, rows)?);
                    }
                }
                Syntax::Application(
                    operator.clone(),
                    Parameters {
                        items: spliced(items)?,
                        terms: held,
                    },
                )
            }
            Shape::Repeat(part) => Syntax::Tuple(self.rows(*part, rows)),
            Shape::Gathered(part) => self.gathered(*part, rows),
        })
    }

    /// Whether `shape` is `(option …)` and a value that stands plainly in it
    /// is missing: it is left out.
    fn lacks(&self, shape: &Shape, rows: &[&Row]) -> bool {
        fn missing(shape: &Shape, rows: &[&Row]) -> bool {
            match shape {
                Shape::Hole(name) => ValueHost::hole(name, rows).is_none(),
                Shape::Tuple(items) => items.iter().any(|item| missing(item, rows)),
                Shape::Record(entries) => entries.iter().any(|(_, value)| missing(value, rows)),
                // One marked further in is left out by itself.
                Shape::Apply(..) if optional(shape).is_some() => false,
                Shape::Apply(_, items, terms) => items
                    .iter()
                    .chain(terms.values())
                    .any(|item| missing(item, rows)),
                Shape::Literal(_) | Shape::Repeat(_) | Shape::Gathered(_) => false,
            }
        }
        optional(shape).is_some_and(|held| missing(held, rows))
    }

    /// What the innermost of `rows` gathers of the rows of `part`: the
    /// set of their values, `#{}` for none, or their count.
    fn gathered(&self, part: usize, rows: &[&Row]) -> Syntax {
        let shape = &self.parts[part];
        let (Some(gather), Shape::Hole(of)) = (shape.gather, &shape.row) else {
            return Syntax::Blank;
        };
        as_gathered(gather, Self::hole(&gather.hole(of), rows).as_ref())
    }
}

/// Whether `shape` is the send of a handler, `(todo/pick! {:item ?t})`, as a
/// template writes it.
pub(super) fn is_event(shape: &Shape) -> bool {
    matches!(shape, Shape::Apply(operator, items, _)
        if items.is_empty() && matches!(&**operator, Syntax::Reference(_)))
}

/// What `(option x)` in a value's shape holds.
pub(super) fn optional(shape: &Shape) -> Option<&Shape> {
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
pub(super) fn untyped(shape: &Shape) -> Option<&Shape> {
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

/// `shape`, a value with no rows in it, as the syntax it is the shape of.
pub(super) fn written(shape: &Shape) -> Syntax {
    match shape {
        Shape::Literal(literal) => literal.clone(),
        Shape::Hole(name) => Syntax::Variable(name.clone()),
        Shape::Record(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), written(value)))
                .collect(),
        ),
        Shape::Tuple(items) => Syntax::Tuple(items.iter().map(written).collect()),
        Shape::Apply(operator, items, terms) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: items.iter().map(written).collect(),
                terms: terms
                    .iter()
                    .map(|(term, value)| (term.clone(), written(value)))
                    .collect(),
            },
        ),
        Shape::Repeat(_) | Shape::Gathered(_) => Syntax::Blank,
    }
}

/// Whether `term` is what may be missing, `(option ?x)`, as an author writes it
/// or as the analyzer does.
pub(super) fn is_option(term: &Syntax) -> bool {
    matches!(term, Syntax::Application(operator, _) if operator.as_label() == Some(OPTIONAL)
        || matches!(&**operator, Syntax::Reference(word) if word == "option"))
}

/// Whether a read whose term is `term` may find nothing for the variable
/// `name`: it is optional there, or a member of a record that is.
pub(super) fn may_miss(term: &Syntax, name: &str) -> bool {
    match term {
        Syntax::Map(entries) => entries.iter().any(|(_, value)| may_miss(value, name)),
        Syntax::Tuple(items) => items.iter().any(|item| may_miss(item, name)),
        Syntax::Application(_, operand) => {
            let absent = is_option(term);
            operand.items.iter().any(|item| {
                may_miss(item, name) || (absent && names(item).iter().any(|held| held == name))
            })
        }
        _ => false,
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
        // A view gathers by neither.
        (spread::Gather::Max | spread::Gather::Min, held) => {
            held.map_or(Syntax::Blank, |held| Syntax::Constant(held.clone()))
        }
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

    /// `value` of `?b` over `premises`, laid out.
    fn shaped(value: &str, premises: &[&str]) -> Result<Shaped, ShapeError> {
        Shaped::new(
            "app.board/view",
            &Syntax::Variable("b".into()),
            &spread::collapsed(&one(value))?,
            premises.iter().map(|premise| one(premise)).collect(),
            &Beside::default(),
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
        let laid = shaped(
            "{:name ?bn :lists [... (distinct {:name ?ln :cards [... (distinct {:title ?ct})]})]}",
            &[
                "(board {:of ?b :name (:one ?bn)})",
                "(list {:of ?l :board (:one ?b)})",
                "(list {:of ?l :name (:one ?ln)})",
                "(card {:of ?c :list (:one ?l)})",
                "(card {:of ?c :title (:one ?ct)})",
            ],
        )
        .unwrap();
        let premises: Vec<usize> = laid.parts.iter().map(|part| part.premises.len()).collect();
        assert_eq!(premises, [1, 2, 2]);
        // A row of a set is told apart by what it shows, and no entry orders
        // it.
        assert_eq!(identities(&laid), [vec!["b"], vec!["ln"], vec!["ct"]]);
        let [(chain, _)] = laid.chains.as_slice() else {
            panic!("one chain: {:?}", laid.chains);
        };
        assert_eq!(chain.order, [Vec::<String>::new(), vec![], vec![]]);
    }

    /// A row is told apart by each variable it shows, in the order it shows
    /// them, that those before it do not determine: a read of one value of a
    /// subject told apart adds nothing, a read of many does. A set that shows
    /// a title alone has a row for each title.
    #[test]
    fn it_tells_rows_apart_by_what_their_variables_do_not_determine() {
        for (row, title, identity) in [
            ("?title", ":one", vec!["title"]),
            ("?title", ":many", vec!["title"]),
            ("[?t ?title]", ":one", vec!["t"]),
            ("[?title ?t]", ":one", vec!["t"]),
            ("[?t ?title]", ":many", vec!["t", "title"]),
        ] {
            let laid = shaped(
                &format!("{{:titles [... (distinct {row})]}}"),
                &[
                    "(board {:of ?b :name (:one _)})",
                    "(todo {:of ?t :board (:one ?b)})",
                    &format!("(todo {{:of ?t :title ({title} ?title)}})"),
                ],
            )
            .unwrap();
            assert_eq!(laid.parts[1].identity, identity, "{row} {title}");
        }
    }

    /// A formula determines its outputs once its inputs are.
    #[test]
    fn it_takes_a_formula_of_what_is_told_apart_as_determined() {
        let shaped = shaped(
            "{:todos [... (distinct {:done ?d :open ?u})]}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(todo {:of ?t :board (:one ?b)})",
                "(todo {:of ?t :done (:one ?d)})",
                "(:boolean-not {:of ?d :is ?u})",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["d"]);
    }

    /// The rows an entry of a keyed collection introduces stand in the
    /// order of its key, and a thing entered under two keys is a row at each:
    /// the key is part of what tells them apart.
    #[test]
    fn it_orders_the_rows_an_entry_introduces_by_its_key() {
        let shaped = shaped(
            "{:items (list ?title :by ?k)}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(board {:of ?b :item (:entry {:of (:one (:entity ?t)) :key ?k})})",
                "(todo {:of ?t :title (:one ?title)})",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t", "k"]);
        assert_eq!(shaped.parts[1].order, ["k"]);
    }

    #[test]
    fn it_refuses_a_keyed_spread_two_entries_would_order() {
        let entries = [
            "(board {:of ?b :name (:one _)})",
            "(board {:of ?b :item (:entry {:of (:one (:entity ?t)) :key ?k})})",
            "(board {:of ?b :pin (:entry {:of (:one (:entity ?t)) :key ?p})})",
            "(todo {:of ?t :title (:one ?title)})",
        ];
        let refused = shaped("{:items (list ?title :by ?k)}", &entries).unwrap_err();
        assert!(matches!(refused, ShapeError::Ordered(_)), "{refused}");
        // A set promises no order: its rows are the titles of what both hold.
        let set = shaped("{:items [... (distinct ?title)]}", &entries).unwrap();
        assert_eq!(set.parts[1].identity, ["title"]);
        assert!(set.parts[1].order.is_empty());
    }

    /// The root is one row, told apart by its subject: what it shows its
    /// subject must determine.
    #[test]
    fn it_refuses_a_root_hole_its_subject_does_not_determine() {
        let refused = shaped("{:name ?n}", &["(board {:of ?b :name (:many ?n)})"]).unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Undetermined(hole) if hole == "n"),
            "{refused}"
        );
    }

    #[test]
    fn it_lays_a_chain_down_each_first_repeat_and_one_for_each_beside_it() {
        let shaped = shaped(
            "{:cards [... (distinct {:title ?ct :items [... (distinct ?it)] :tags [... (distinct ?gt)]})]}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(card {:of ?c :board (:one ?b)})",
                "(card {:of ?c :title (:one ?ct)})",
                "(item {:of ?i :card (:one ?c)})",
                "(item {:of ?i :text (:one ?it)})",
                "(tag {:of ?g :card (:one ?c)})",
                "(tag {:of ?g :text (:one ?gt)})",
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
    fn it_reads_a_premise_between_two_repeats_beside_each_other_in_each() {
        let premises = [
            "(board {:of ?b :name (:one _)})",
            "(item {:of ?i :text (:one ?it)})",
            "(tag {:of ?g :text (:one ?gt)})",
            "(item {:of ?i :tag (:one ?g)})",
        ];
        let shaped = shaped(
            "{:items [... (distinct ?it)] :tags [... (distinct ?gt)]}",
            &premises,
        )
        .unwrap();
        for part in &shaped.parts[1..] {
            let read: Vec<String> = part.premises.iter().map(ToString::to_string).collect();
            assert_eq!(read, premises[1..]);
        }
    }

    #[test]
    fn it_gives_each_of_two_repeats_of_the_same_rows_the_premises_of_both() {
        let shaped = shaped(
            "{:a [... (distinct ?t)] :b [... (distinct ?t)]}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(board {:of ?b :item (:many ?x)})",
                "(item {:of ?x :title (:one ?t)})",
            ],
        )
        .unwrap();
        assert_eq!(read(&shaped, 0), ["(board {:of ?b :name (:one _)})"]);
        assert_eq!(
            read(&shaped, 1),
            [
                "(board {:of ?b :item (:many ?x)})",
                "(item {:of ?x :title (:one ?t)})"
            ]
        );
        assert_eq!(read(&shaped, 2), read(&shaped, 1));
        assert_eq!(shaped.parts[1].identity, ["t"]);
    }

    /// Example (i) of the design note: each repeat's entity is its own, found
    /// by what it shows, and its rows, a set's, are told apart by what they
    /// show, never by the variables of a repeat inside them.
    #[test]
    fn it_gives_out_example_i() {
        let shaped = shaped(
            "{:name ?bn :lists [... (distinct {:name ?ln :cards [... (distinct {:title ?ct :items [... (distinct {:text ?it :done ?id})] :tags [... (distinct {:tag ?gt})]})]})]}",
            &[
                "(board {:of ?b :name (:one ?bn)})",
                "(list {:of ?l :board (:one ?b)})",
                "(list {:of ?l :name (:one ?ln)})",
                "(card {:of ?c :list (:one ?l)})",
                "(card {:of ?c :title (:one ?ct)})",
                "(item {:of ?i :card (:one ?c)})",
                "(item {:of ?i :text (:one ?it)})",
                "(item {:of ?i :done (:one ?id)})",
                "(tag {:of ?g :card (:one ?c)})",
                "(tag {:of ?g :text (:one ?gt)})",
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
            [
                vec!["b"],
                vec!["ln"],
                vec!["ct"],
                vec!["it", "id"],
                vec!["gt"]
            ]
        );
    }

    #[test]
    fn it_refuses_a_repeat_no_premise_reads() {
        let refused = shaped(
            "{:items [... (distinct ?it)]}",
            &["(board {:of ?b :name (:one _)})"],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Unread(_)), "{refused}");
    }

    /// A repeat joined on a variable its parent reads and does not show:
    /// the variable is the parent's, so the premise that binds it stays
    /// there, and the repeat reads it.
    #[test]
    fn it_joins_a_repeat_on_a_variable_a_row_above_it_reads() {
        let shaped = shaped(
            "{:name ?n :items [... (distinct ?it)]}",
            &[
                "(board {:of ?b :owner (:one ?o)})",
                "(user {:of ?o :name (:one ?n)})",
                "(item {:of ?i :owner (:one ?o)})",
                "(item {:of ?i :text (:one ?it)})",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            [
                "(board {:of ?b :owner (:one ?o)})",
                "(user {:of ?o :name (:one ?n)})"
            ]
        );
        assert_eq!(
            read(&shaped, 1),
            [
                "(item {:of ?i :owner (:one ?o)})",
                "(item {:of ?i :text (:one ?it)})"
            ]
        );
        assert_eq!(shaped.parts[1].identity, ["it"]);
    }

    /// A variable as near what the root shows as what a repeat shows is
    /// the root's: the root reads it once, and the repeat's rows take it
    /// fixed, so it does not tell them apart.
    #[test]
    fn it_gives_a_variable_shared_by_the_root_and_a_repeat_to_the_root() {
        let shaped = shaped(
            "{:owner ?n :items [... (distinct ?x)]}",
            &[
                "(board {:of ?b :owner (:one ?o)})",
                "(user {:of ?o :name (:one ?n)})",
                "(user {:of ?o :item (:many ?x)})",
            ],
        )
        .unwrap();
        assert_eq!(
            read(&shaped, 0),
            [
                "(board {:of ?b :owner (:one ?o)})",
                "(user {:of ?o :name (:one ?n)})"
            ]
        );
        assert_eq!(read(&shaped, 1), ["(user {:of ?o :item (:many ?x)})"]);
        assert_eq!(identities(&shaped), [vec!["b"], vec!["x"]]);
    }

    /// A premise of the variables of a row above alone stays there.
    #[test]
    fn it_keeps_a_premise_of_a_row_above_with_it() {
        let shaped = shaped(
            "{:items [... (distinct ?it)]}",
            &[
                "(board {:of ?b :open (:one true)})",
                "(item {:of ?i :board (:one ?b)})",
                "(item {:of ?i :text (:one ?it)})",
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
            "{:items (... {:of ?it :key ?i})}",
            "{:items (... {:of ?it :by ?it})}",
            "{:items (... {:of {:text ?it} :key ?i})}",
            "{:items (... {:text ?it})}",
        ] {
            let refused = shaped(
                value,
                &[
                    "(board {:of ?b :name (:one _)})",
                    "(item {:of ?i :text (:one ?it)})",
                ],
            )
            .unwrap_err();
            assert!(
                matches!(refused, ShapeError::Undetermined(_)),
                "{value}: {refused}"
            );
        }
    }

    /// A keyed spread names the key of the entry that introduces its rows or
    /// a value they read. The row's entity is neither, whatever introduces
    /// the rows.
    #[test]
    fn it_refuses_a_keyed_spread_whose_key_is_an_entity() {
        for item in [
            "(board {:of ?b :item (:entry {:of (:one (:entity ?t)) :key ?k})})",
            "(todo {:of ?t :board (:one ?b)})",
        ] {
            let premises = [
                "(board {:of ?b :name (:one _)})",
                item,
                "(todo {:of ?t :title (:one ?title)})",
            ];
            let refused = shaped("{:items (list ?title :by ?t)}", &premises).unwrap_err();
            assert!(
                matches!(&refused, ShapeError::Unkeyed(_, key) if key == "t"),
                "{item}: {refused}"
            );
        }
    }

    /// Where no entry introduces the rows, a keyed spread stands in the
    /// order of a value the row reads of its own entity, one a subject,
    /// `(?t :todo/position ?p)`: a member of a reorderable set at the
    /// position it holds. The key orders the rows and tells none apart.
    #[test]
    fn it_orders_rows_by_a_value_one_a_subject_their_entity_reads() {
        let shaped = shaped(
            "{:items (list ?title :by ?p)}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(board {:of ?b :todo (:many (:entity ?t))})",
                "(todo {:of ?t :position (:one ?p)})",
                "(todo {:of ?t :title (:one ?title)})",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["t"]);
        assert_eq!(shaped.parts[1].order, ["p"]);
    }

    /// A value the row's entity holds several of orders the rows and tells
    /// them apart, so a member stands at each. One of a row above orders
    /// nothing.
    #[test]
    fn it_orders_rows_by_a_value_their_entity_holds_several_of() {
        let rows = |by: &str| {
            shaped(
                "{:items (list ?title :by ?p)}",
                &[
                    "(board {:of ?b :name (:one _)})",
                    "(board {:of ?b :todo (:many (:entity ?t))})",
                    by,
                    "(todo {:of ?t :title (:one ?title)})",
                ],
            )
        };
        let shaped = rows("(todo {:of ?t :tag (:many ?p)})").unwrap();
        assert_eq!(shaped.parts[1].identity, ["t", "p"]);
        assert_eq!(shaped.parts[1].order, ["p"]);
        let refused = rows("(board {:of ?b :position (:one ?p)})").unwrap_err();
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
            "{:items [... (distinct ?title)]}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(board {:of ?b :item (:entry {:of (:one (:entity ?t)) :key ?k})})",
                "(todo {:of ?t :title (:one ?title)})",
            ],
        )
        .unwrap();
        assert_eq!(shaped.parts[1].identity, ["title"]);
        assert!(shaped.parts[1].order.is_empty());
    }

    /// A repeat's row written as a record is a value, and keeps the order
    /// its author wrote its fields in: `{:text … :done …}`, not sorted.
    #[test]
    fn it_keeps_a_record_rows_fields_in_the_order_written() {
        let shaped = shaped(
            "{:items [... (distinct {:text ?it :done ?id})]}",
            &[
                "(board {:of ?b :name (:one _)})",
                "(item {:of ?i :board (:one ?b)})",
                "(item {:of ?i :text (:one ?it)})",
                "(item {:of ?i :done (:one ?id)})",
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
            "{:name ?n :items [... (distinct ?it)]}",
            &["(item {:of ?i :text (:one ?it)})"],
        )
        .unwrap_err();
        assert!(
            matches!(&refused, ShapeError::Unbound(hole) if hole == "n"),
            "{refused}"
        );
    }
}
