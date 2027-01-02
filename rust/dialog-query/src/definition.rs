//! A rule in its primitive form, as a type and as a value.
//!
//! A [`Definition`] holds the primitive forms of `guide/src/definitions.md`,
//! where every short name is resolved, and nothing else. [`Definition::read`]
//! takes the value of such a form and refuses whatever the grammar does not
//! have. [`Definition::write`] gives the value back.
//!
//! ```text
//! definition ::= (deduce {:when set :assert set :names names?})
//!             |  (induce {:when set :assert set? :retract set? :on attribute?})
//! member     ::= premise | (unless premise) | (unless #{fact fact …})
//! premise    ::= fact | gathered | collected | formula | constraint | (type term)
//!             |  (node term)
//! fact       ::= (layer pick {:the relation :of term :is shape :deduced term? :among listed?})
//! listed     ::= [constant ...]              of a read, under claim-max or claim-min
//! gathered   ::= (layer pick {:the relation :of term :is (count ?0)})
//!             |  (layer pick {:the relation :of term :is (distinct ?0)})
//! collected  ::= ({:of shape :per [?0 ...] :when set} dialog/count ?1)
//!                                            and distinct, max, min
//!             |  ({:of shape :per [?0 ...] :order [?2 ...] :when set} dialog/list ?1)
//!             |  ({:of shape :per [?0 ...] :order [?2 ...] :when set}
//!                 dialog/list ?1)
//!             |  ({:of shape :per [?0 ...] :order [?2 ...] :when set} dialog/first ?1)
//! write      ::= (layer pick {:the relation :of term :is shape :among listed?})
//!                                            :among in an `induce` alone
//!             |  (layer pick {:the relation :of term :is fold})    under :assert
//! layer      ::= entity | _ | ?0
//! pick       ::= dialog/claim-one | dialog/claim-many | dialog/claim-max | dialog/claim-min
//! relation   ::= :domain/name
//!             |  {:domain :domain :name term}
//!             |  {:domain :domain :name term :by :position}
//! fold       ::= (count ?0) | (distinct ?0) | (list ?0 by ?1)
//!             |  (max ?0 of?) | (max ?0 by ?1 of?)          and min
//! of         ::= as shape                    of blanks and constants alone
//! formula    ::= (shape name shape)          dialog/math-sum, dialog/coalesce, …
//! constraint ::= (shape name shape)          dialog/=, dialog/<, dialog/<=,
//!                                            dialog/>, dialog/>=, dialog/starts-with
//! shape      ::= term | record | tuple | list | (option shape)
//! record     ::= {key shape ...} | {key shape ... `...` term}
//! tuple      ::= [shape ...] | [shape ... `...` shape shape ...]
//! list       ::= (quasiquote (part ...)) | (quasiquote #{member ...})
//! part       ::= item | `...` item                    in a list or a tuple
//! item       ::= ?0 | _ | scalar | (part ...) | [part ...] | {key item ...}
//!             |  {key item ... ?0 item} | {key item ... `...` {?0 item}}
//!             |  #{member ...}
//! member     ::= item | (`...` item)
//! term       ::= ?0 | _ | (type ?0) | (type _) | constant | (type number)
//! type       ::= text, natural8, decimal, decimal2, … | [entity ...]
//! names      ::= {name #{claim ...} ...}
//! claim      ::= {:the symbol :many boolean :type value}
//! node       ::= keyword | application | list | set | map | variable | fact | relation
//! constant   ::= scalar | (quote value)
//! ```
//!
//! # As a value
//!
//! A `( )` is a list, a `[ ]` a tuple, a `{ }` a map keyed by text and a
//! `#{ }` a set. A word, `deduce`, `dialog/claim-one`, `?0`, `_` or `dialog/=`,
//! is a symbol,
//! and `:demo.grocery/done` is the entity `demo.grocery/done:`.
//!
//! A list with no quote is always one of the forms above, so a list that is
//! data stands under a quote. `(quote value)` is `value` whatever it holds:
//! it is how a composite is a constant, and a symbol that would read as a
//! variable, a blank or `...`. Under `quasiquote` all is data but the
//! variables in it: `?0`, `_` and `...` are a variable, a blank and the rest,
//! and any other part is what it is, `(text ?0)` a list of two and `quote` a
//! symbol. So the type of a variable there is said beside it, by the premise
//! `(text ?0)`, and data that holds one of the three symbols cannot stand
//! beside a variable.
//!
//! `...` stands anywhere among the parts of a list or a tuple, and before any
//! shape: `[?0 ... ?1 ?2]` has a last item, and `(app/do ... (assert ?0) ?1)`
//! says what each of several parts is. A rule about syntax may say it more than
//! once in one list, and no other rule may. A set stands under a quasiquote
//! too. It has no order, so in one `...` and the shape after it
//! are one member, the list `(... ?0)`. A member that would be such a list
//! itself has no value, and is refused.
//!
//! Under a key there `(option ?0)` is a part that may be left out, as it is in
//! what an author writes under a backtick.
//!
//! A map there may have one entry whose key is a variable, `{?0 ?1}`: an entry
//! of any key. After `...` it is every entry not named, each such a one.
//!
//! # A gather is a query of its own
//!
//! `({:of ?0 :per [?1] :order [?2] :when #{…}} dialog/list ?3)` answers its own
//! `:when` and gives one result for each value of `:of`: the list of what `:is`
//! comes to, in the order of `:order`. The rule takes the result for its own
//! `?1`, and an empty one where there is none: no items, no members, a count of
//! `0`. A list holds each pair of a place and an item once: an item at two
//! places stands twice, and two at one place both stand, in the order of what
//! they are. `dialog/first` gives the first item alone, and may give none.
//! `dialog/max` and `dialog/min` give the greatest and the least of what `:of`
//! comes to, and the rule finds nothing where there is none.
//!
//! Only a variable of `:of` is the rule's own. Another that a gather and the
//! rule both name is said by a premise of each, and is one name so that a
//! reader sees the premise is the same.
//!
//! A premise `(keyword ?0)` asks what kind of node of a form a part is, as it
//! is written, and says nothing of a value: it stands in a rule about syntax.
//!
//! A definition is written in one way. `'1` says no more than `1`, nor
//! `` `[?0] `` than `[?0]`, so [`Definition::read`] refuses the longer one:
//! what it takes is what [`Definition::write`] gives. A composite of constants
//! is taken both as its parts, `[0]`, and as one constant, `'[0]`. The
//! canonical value has the second.
//!
//! A number says the type it is seen through, `(integer 4)`, where one is
//! known: a rule holds a relation and not the type its author claimed it by,
//! and with the type the number answers as a variable of that type does. The
//! author writes `4`. No other constant takes a type, and none stands under a
//! backtick, where `(integer 4)` is a list. Whether the type has the number,
//! as `natural` has no `-4`, is for what lowers it.
//!
//! What stands between two shapes, and the pick of a fact, is a name of
//! Dialog's in full. An author leaves `dialog/` out, `(?a math-sum ?b)`. A
//! definition does not, and one that does is refused as
//! [`ReadError::Spelling`]. A name under `dialog/` that this release has no
//! formula of is read: a newer one may have it, and what lowers it says so.
//!
//! `:names` says what the names a rule's templates write mean: for each
//! keyword of what it concludes that a claim of its author's declares, that
//! claim, under the name with no star and no `!`. The keyword stays in the
//! template as its author wrote it, since it may be data. A name that no
//! conclusion writes is no part of the rule, and [`Definition::canonical`]
//! leaves it out.
//!
//! # What this does not decide
//!
//! A definition read is well formed. Whether its variables are bound, its
//! types agree and its formulas are known is for what lowers it to the
//! engine's premises. `[1]`, a tuple with a constant in it, and
//! `'[1]`, a constant, are two definitions, and so are two that name a variable
//! differently. [`Definition::canonical`] is the one value of such a rule.
//!
//! The members of a set and the entries of a record have no order, though a
//! `Vec` holds them in one. Two [`Definition`]s are equal where their values
//! are. Their parts are compared as they are held.
//!
//! These parts are not in the guide's grammar and are here since the notation
//! writes them today: a relation of a keyed collection, `(option …)`, a type
//! standing alone, a shape on either side of a constraint, and the spelling of
//! a fold. What a layer of `_` reads is still to be decided.

use crate::corpus::{Entity, Value};
use dialog_corpus::{Relation, Symbol};
use std::collections::BTreeSet;
use std::slice::{from_mut, from_ref};

mod built;
mod canonical;
mod collected;
mod divided;
mod error;
mod fused;
mod given;
mod known;
mod lower;
mod named;
mod names;
mod number;
mod once;
mod read;
mod settle;
pub mod syntax;
#[cfg(test)]
mod syntax_tests;
#[cfg(test)]
mod tests;
#[cfg(any(test, feature = "definition-text"))]
pub mod text;
mod tie;
mod word;
mod write;

pub use error::{BuildError, CanonicalError, Part, ReadError, Unsayable, WriteError};
#[cfg(feature = "count-rows")]
pub use lower::definitions_lowered;
pub use lower::{LowerError, Lowered, OfSyntax, Place};
pub(crate) use named::definition_of;
pub use named::{NamedDefinition, NamedError, SIZE, VERSION, names_definition, version_of};
pub use names::{Claimed, Names};
pub use word::{NodeWord, TypeWord};

/// A rule in its primitive form. See the [module](self). Two are equal where
/// they are written as one value, whatever order their parts are held in.
#[derive(Clone, Debug)]
pub enum Definition {
    /// `(deduce {…})`: concludes facts for as long as its premises hold.
    Deduce(Deduce),
    /// `(induce {…})`: writes when its premises come to hold.
    Induce(Induce),
}

impl PartialEq for Definition {
    fn eq(&self, other: &Self) -> bool {
        let held_alike = match (self, other) {
            (Definition::Deduce(one), Definition::Deduce(other)) => one == other,
            (Definition::Induce(one), Definition::Induce(other)) => one == other,
            _ => return false,
        };
        // Two held alike are written alike, and to write one takes far longer
        // than to compare it. One that has no value is compared as it is held.
        held_alike
            || match (self.write(), other.write()) {
                (Ok(one), Ok(other)) => one == other,
                _ => false,
            }
    }
}

/// What a deductive rule says.
#[derive(Clone, Debug, PartialEq)]
pub struct Deduce {
    /// `:when`: what holds, and what does not.
    pub when: Vec<Member>,
    /// `:assert`: what it concludes, at least one, each in the layer it says.
    /// One in the primary is said by [`Layer::Unsaid`] alone, and one in a
    /// channel is no conclusion.
    pub assert: Vec<Write>,
    /// `:names`: what the names its templates write mean. Left out where there
    /// is none.
    pub names: Names,
}

/// What an inductive rule says.
#[derive(Clone, Debug, PartialEq)]
pub struct Induce {
    /// `:when`: what holds, and what does not.
    pub when: Vec<Member>,
    /// `:assert`: the facts it asserts. Left out where there is none.
    pub assert: Vec<Write>,
    /// `:retract`: the facts it retracts. Left out where there is none. One
    /// of the two holds a fact.
    pub retract: Vec<Write>,
    /// `:on`: of the relations its premises read, those whose arrival fires
    /// the rule: one, or a set of several. Empty where it is not written.
    pub on: Vec<Relation>,
}

/// A member of `:when`.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum Member {
    /// A premise that must hold.
    Holds(Premise),
    /// `(unless premise)`: nothing matches the premise. It binds nothing.
    /// `(unless #{fact fact…})`: nothing matches all of the facts together.
    Unless(Vec<Premise>),
}

impl Member {
    /// What the member says, or says does not hold: one premise, or several
    /// facts under one `unless`.
    pub fn premises(&self) -> &[Premise] {
        match self {
            Member::Holds(premise) => from_ref(premise),
            Member::Unless(premises) => premises,
        }
    }

    pub(crate) fn premises_mut(&mut self) -> &mut [Premise] {
        match self {
            Member::Holds(premise) => from_mut(premise),
            Member::Unless(premises) => premises,
        }
    }
}

/// A premise.
#[derive(Clone, Debug, PartialEq)]
pub enum Premise {
    /// A read of facts.
    Fact(Fact),
    /// `(input name output)`: an output worked out of an input. One input
    /// stands bare, several as a record.
    Formula(Formula),
    /// `(left = right)`: a check of two shapes.
    Constraint(Constraint),
    /// `(text ?0)`: the term is of a type. The term says which.
    Typed(Term),
    /// A read of every value at once, `(distinct ?0)` or `(count ?0)`.
    Gathered(Gathered),
    /// What the matches of premises of its own come to, as one value.
    Collected(Box<Collected>),
    /// `(keyword ?0)`: the term is a node of a form, of a kind.
    Node {
        /// Which kind.
        kind: NodeWord,
        /// A variable or a blank, of no type.
        of: Term,
    },
}

/// `(layer pick {:the … :of … :is … :deduced … :among …})`: a read.
#[derive(Clone, Debug, PartialEq)]
pub struct Fact {
    /// The layer it reads.
    pub layer: Layer,
    /// Which of the values it finds it takes.
    pub pick: Pick,
    /// `:the`: the relation.
    pub the: The,
    /// `:of`: the entity.
    pub of: Term,
    /// `:is`: the value.
    pub is: Shape,
    /// `:deduced`: whether the fact is one a rule concluded. Left out where
    /// the read takes both.
    pub deduced: Option<Term>,
    /// `:among`: the values a [`Pick::Max`] or a [`Pick::Min`] ranks by, least
    /// first; one that is not listed ranks below each that is. Empty and left
    /// out where the values rank by themselves.
    pub among: Vec<Value>,
}

/// `(layer pick {:the … :of … :is (distinct ?0)})`: a read of every value of a
/// relation at once, as one value.
#[derive(Clone, Debug, PartialEq)]
pub struct Gathered {
    /// The layer it reads.
    pub layer: Layer,
    /// Which of the values it finds it takes.
    pub pick: Pick,
    /// `:the`: the relation.
    pub the: The,
    /// `:of`: the entity.
    pub of: Term,
    /// `:is`: what they are gathered into, a [`Fold::Count`] or a
    /// [`Fold::Distinct`].
    pub is: Fold,
}

/// `({:of … :per … :order … :when …} dialog/list ?0)`: one value of all the
/// matches of `:when` that agree on `:per`.
#[derive(Clone, Debug, PartialEq)]
pub struct Collected {
    /// `:of`: what each match comes to.
    pub of: Shape,
    /// `:per`: what the matches of one result agree on, each a variable.
    pub per: Vec<Term>,
    /// `:order`: what a list is in the order of, each a variable. Of a greatest
    /// or a least, the one it is taken by, where that is not what is gathered.
    /// Left out of a count and of a set.
    pub order: Vec<Term>,
    /// `:when`: its own premises.
    pub when: Vec<Member>,
    /// What the matches come to.
    pub into: Collection,
    /// The variable that is the result.
    pub gives: Term,
}

/// What a [`Collected`] gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Collection {
    /// `dialog/count`: how many there are.
    Count,
    /// `dialog/distinct`: the set of them.
    Distinct,
    /// `dialog/list`: each, in an order.
    List,
    /// `dialog/first`: the one that stands first in that order, or nothing.
    First,
    /// `dialog/max`: the greatest of them. The rule finds nothing where there
    /// is none.
    Max,
    /// `dialog/min`: the least of them, as [`Max`](Self::Max).
    Min,
}

/// `(layer pick {:the … :of … :is …})`: a fact a rule concludes, asserts or
/// retracts.
#[derive(Clone, Debug, PartialEq)]
pub struct Write {
    /// The layer it writes to.
    pub layer: Layer,
    /// Whether it stands beside the other values of the relation
    /// ([`Pick::Many`]) or in their place ([`Pick::One`]).
    pub pick: Pick,
    /// `:the`: the relation.
    pub the: The,
    /// `:of`: the entity.
    pub of: Term,
    /// `:is`: the value.
    pub is: Written,
    /// `:among`: the values the relation lists where an effect writes it, least
    /// first; empty and left out where it lists none. A command is known by the
    /// claim it is written through, which its list is a part of.
    pub among: Vec<Value>,
}

/// The value of a [`Write`].
#[derive(Clone, Debug, PartialEq)]
pub enum Written {
    /// The value each match gives.
    Each(Shape),
    /// One value of all the matches that agree on the rest of the write. A
    /// retraction has none.
    Fold(Fold),
}

/// One value of many. Each term is a [`Term::Variable`].
#[derive(Clone, Debug, PartialEq)]
pub enum Fold {
    /// `(count ?0)`: how many there are.
    Count(Term),
    /// `(distinct ?0)`: the set of them.
    Distinct(Term),
    /// `(list ?0 by ?1)`: each, in the order of a position.
    List {
        /// Of what.
        of: Term,
        /// The position.
        by: Term,
    },
    /// `(max ?0)`, `(min ?0)`, or `(max ?0 by ?1)`: the one of them that
    /// ranks greatest, or least, by itself or by what stands after `by`.
    Pick {
        /// Whether the greatest stands, or the least.
        greatest: bool,
        /// Of what.
        of: Term,
        /// What each is ranked by, where not by itself.
        by: Option<Term>,
        /// What the one picked has to be, `as ([:low :mid] _)`, where the
        /// relation does not hold every value: a shape that names no
        /// variable.
        fits: Option<Shape>,
    },
}

impl Fold {
    /// The variables it is of.
    fn terms(&self) -> Vec<&Term> {
        match self {
            Fold::Count(of) | Fold::Distinct(of) => vec![of],
            Fold::List { of, by } => vec![of, by],
            Fold::Pick { of, by, .. } => [Some(of), by.as_ref()].into_iter().flatten().collect(),
        }
    }
}

/// The layer a fact is in.
#[derive(Clone, Debug, PartialEq)]
pub enum Layer {
    /// A layer by its name, `:memory` or `:channel`.
    Named(Entity),
    /// `_`: none is said.
    Unsaid,
    /// The layer a variable is bound to.
    Variable(String),
}

impl Layer {
    /// Whether a write says its layer so: of an `induce` (`layered`), any
    /// said, and of a `deduce` any but a channel, the primary by `_`.
    fn is_written(&self, layered: bool) -> bool {
        match self {
            Layer::Unsaid => !layered,
            Layer::Variable(_) => true,
            Layer::Named(layer) => {
                layered
                    || !(*layer == dialog_corpus::memory_layer()
                        || dialog_corpus::is_channel(layer))
            }
        }
    }
}

/// Which of the values of an entity's relation a read takes, and how a write
/// stands beside them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    /// `dialog/claim-one`: the one that is elected.
    One,
    /// `dialog/claim-many`: each.
    Many,
    /// `dialog/claim-max`: the greatest. A write has none.
    Max,
    /// `dialog/claim-min`: the least. A write has none.
    Min,
}

/// The relation a fact is of.
#[derive(Clone, Debug, PartialEq)]
pub enum The {
    /// `:demo.grocery/done`.
    Relation(Relation),
    /// `{:domain :demo.list.item :name ?0}`: one entry of a keyed collection,
    /// or each where the key is not bound.
    Entry {
        /// The domain of the collection's relations.
        domain: Symbol,
        /// The key.
        name: Term,
        /// `:by :position`: the key is a position and not a name.
        position: bool,
    },
}

/// `(input name output)`.
#[derive(Clone, Debug, PartialEq)]
pub struct Formula {
    /// What it is given.
    pub input: Shape,
    /// Its name in full, `dialog/math-sum` (see
    /// [`name`](crate::formula::name)).
    pub name: String,
    /// What it gives.
    pub output: Shape,
}

/// `(left is right)`.
#[derive(Clone, Debug, PartialEq)]
pub struct Constraint {
    /// The side before the name.
    pub left: Shape,
    /// The check.
    pub is: Comparison,
    /// The side after the name.
    pub right: Shape,
}

/// The check a [`Constraint`] makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    /// `dialog/=`
    Equal,
    /// `dialog/<`
    Less,
    /// `dialog/<=`
    LessOrEqual,
    /// `dialog/>`
    Greater,
    /// `dialog/>=`
    GreaterOrEqual,
    /// `dialog/starts-with`
    StartsWith,
}

/// What stands where a value does.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    /// A variable, a blank or a constant.
    Term(Term),
    /// `{:name ?0 ... ?1}`: a map, taken apart by its keys. With no rest it is
    /// the map of these entries alone, in the read of a fact too. Who makes a
    /// definition of what an author wrote says `... _` where more may be held.
    Record {
        /// Its entries. A key is a constant that is no composite.
        entries: Vec<(Value, Shape)>,
        /// `{?0 ?1}` under a quasiquote: an entry of a key that is not named,
        /// a variable or a blank.
        each: Option<Box<(Term, Shape)>>,
        /// `... ?1`: the entries not named, as a map. Under a quasiquote it may
        /// be a [`Shape::Record`] of one `each` alone, `... {?0 ?1}`: each of
        /// them.
        rest: Option<Box<Shape>>,
    },
    /// `[?0 ?1 ... ?2]`: a tuple, taken apart by its items.
    Tuple(Items),
    /// `(?0 ?1 ... ?2)` under a quasiquote: a list, the same way.
    List(Items),
    /// `(option ?0)`: the value where there is one, and absence where there is
    /// none.
    Optional(Box<Shape>),
    /// `#{(assert ?0) (... ?1)}` under a quasiquote: a set. Its members have no
    /// order.
    Set(Vec<Shape>),
    /// `... SHAPE` among the parts of a list, a tuple or a set: as many parts as there are, each of the shape. In a list or a
    /// tuple one that is last and before a variable or a blank is
    /// [`Items::rest`], and is not written so.
    Spread(Box<Shape>),
}

impl Shape {
    /// Whether it is a record of one entry whose key is not named and nothing
    /// else, `{?0 ?1}`.
    fn is_each(&self) -> bool {
        matches!(
            self,
            Shape::Record { entries, each: Some(_), rest: None } if entries.is_empty()
        )
    }
}

/// The items of a tuple or a list.
#[derive(Clone, Debug, PartialEq)]
pub struct Items {
    /// The first of them, each by its place.
    pub first: Vec<Shape>,
    /// `... ?2`: those after them, as a tuple or a list of their own.
    pub rest: Option<Term>,
}

/// What a variable or a blank is said to be.
#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    /// `(text ?0)`: of a type.
    Type(TypeWord),
    /// `([:todo :done] ?0)`: one of these, at least one. They are written in
    /// their own order, each once.
    Cases(BTreeSet<Entity>),
    /// `({:x text :y (option natural)} ?0)`: a record that holds at least
    /// these, one or more, in the order a map holds their keys.
    Record(Vec<RecordMember>),
}

/// What a [`Kind::Record`] says of one key.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordMember {
    /// The key: a constant that is no composite.
    pub key: Value,
    /// What the value under it is; `any` where nothing is said.
    pub kind: Option<Kind>,
    /// `(option text)`: a record that holds nothing under the key is one too.
    pub optional: bool,
}

/// A variable, a blank or a constant.
#[derive(Clone, Debug, PartialEq)]
pub enum Term {
    /// `?0`, `(text ?0)`.
    Variable {
        /// Its name with no `?`: its number in a canonical form.
        name: String,
        /// The type it is of, where one is said.
        kind: Option<Kind>,
    },
    /// `_`, `(text _)`.
    Blank {
        /// The type it is of, where one is said.
        kind: Option<Kind>,
    },
    /// A value, of any kind.
    Constant(Value),
    /// `(integer 4)`: a number seen through a type of numbers. A read finds
    /// what the type reads as this number, so `(integer 4)` finds a stored
    /// `4.3` and `4` does not. A write writes it through the type. One the
    /// type does not have, `(natural 4.3)`, has no value: [`Definition::write`]
    /// refuses it, and a float is the nearest in the canonical form.
    Number {
        /// The type it is seen through.
        kind: TypeWord,
        /// The number.
        value: Value,
    },
}
