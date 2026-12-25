//! A rule in its primitive form, as a type and as a value.
//!
//! A [`Definition`] holds the primitive forms of `guide/src/definitions.md`,
//! where every short name is resolved, and nothing else. [`Definition::read`]
//! takes the value of such a form and refuses whatever the grammar does not
//! have. [`Definition::write`] gives the value back.
//!
//! ```text
//! definition ::= (deduce {:when set :assert set})
//!             |  (induce {:when set :assert set? :retract set? :on attribute?})
//! member     ::= premise | (unless premise)
//! premise    ::= fact | formula | constraint | (type term)
//! fact       ::= (layer pick {:the relation :of term :is shape :deduced term?})
//! write      ::= (layer pick {:the relation :of term :is shape})
//!             |  (layer pick {:the relation :of term :is fold})
//! layer      ::= entity | _ | ?0
//! pick       ::= claim/one | claim/many | claim/max | claim/min
//! relation   ::= :domain/name
//!             |  {:domain :domain :name term}
//!             |  {:domain :domain :name term :by :position}
//! fold       ::= (count ?0) | (distinct ?0) | (list ?0) | (list ?0 by ?1)
//! formula    ::= (shape name shape)
//! constraint ::= (shape name shape)          =, <, <=, >, >=, starts-with
//! shape      ::= term | record | tuple | list | (option shape)
//! record     ::= {key shape ...} | {key shape ... `...` term}
//! tuple      ::= [shape ...] | [shape ... `...` term]
//! list       ::= (quasiquote (item ...))
//! term       ::= ?0 | _ | (type ?0) | (type _) | constant
//! constant   ::= scalar | (quote value)
//! ```
//!
//! # As a value
//!
//! A `( )` is a list, a `[ ]` a tuple, a `{ }` a map keyed by text and a
//! `#{ }` a set. A word, `deduce`, `claim/one`, `?0`, `_` or `=`, is a symbol,
//! and `:demo.grocery/done` is the entity `demo.grocery/done:`.
//!
//! A list with no quote is always one of the forms above, so a list that is
//! data stands under a quote. `(quote value)` is `value` whatever it holds:
//! it is how a composite is a constant, and a symbol that would read as a
//! variable, a blank or `...`. Under `quasiquote` a list, a tuple and a record
//! are data with variables in them: `?0` and `_` are a variable and a blank,
//! and `(unquote term)` is a term as it is written outside, for a typed
//! variable and for a constant that needs a quote. There is one level: a
//! `quote` or a `quasiquote` inside is a symbol like any other.
//!
//! # What this does not decide
//!
//! A definition read is well formed. Whether its variables are bound, its
//! types agree and its formulas are known is for what lowers it to the
//! engine's premises. Which of several spellings of one rule is the canonical
//! one is not decided here either: the members of a set are held in the order
//! they are given, and `1` in a tuple of constants is held as written, beside
//! the quoted tuple of the same items.
//!
//! These parts are not in the guide's grammar and are here since the notation
//! writes them today: a relation of a keyed collection, `(option …)`, a type
//! standing alone, a shape on either side of a constraint, and the spelling of
//! a fold. What a layer of `_` reads is still to be decided.

use crate::Aggregator;
use crate::corpus::{Entity, Type as ValueType, Value};
use dialog_corpus::{Relation, Symbol};

mod error;
mod lower;
mod read;
#[cfg(test)]
mod tests;
mod word;
mod write;

pub use error::{Part, ReadError, WriteError};
pub use lower::{LowerError, Lowered, Place};

/// A rule in its primitive form. See the [module](self).
#[derive(Clone, Debug, PartialEq)]
pub enum Definition {
    /// `(deduce {…})`: concludes facts for as long as its premises hold.
    Deduce(Deduce),
    /// `(induce {…})`: writes when its premises come to hold.
    Induce(Induce),
}

/// What a deductive rule says.
#[derive(Clone, Debug, PartialEq)]
pub struct Deduce {
    /// `:when`: what holds, and what does not.
    pub when: Vec<Member>,
    /// `:assert`: what it concludes, at least one. A conclusion is in no
    /// layer, so the layer of each is [`Layer::Unsaid`].
    pub assert: Vec<Write>,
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
    /// `:on`: of the relations its premises read, the one whose arrival fires
    /// the rule.
    pub on: Option<Relation>,
}

/// A member of `:when`.
#[derive(Clone, Debug, PartialEq)]
pub enum Member {
    /// A premise that must hold.
    Holds(Premise),
    /// `(unless premise)`: nothing matches the premise. It binds nothing.
    Unless(Premise),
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
}

/// `(layer pick {:the … :of … :is … :deduced …})`: a read.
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
}

/// The value of a [`Write`].
#[derive(Clone, Debug, PartialEq)]
pub enum Written {
    /// The value each match gives.
    Each(Shape),
    /// One value of all the matches that agree on the rest of the write.
    Fold(Fold),
}

/// `(count ?0)`: one value of many.
#[derive(Clone, Debug, PartialEq)]
pub struct Fold {
    /// How: [`Aggregator::Count`], [`Aggregator::Distinct`] or
    /// [`Aggregator::List`].
    pub with: Aggregator,
    /// Of what.
    pub of: Term,
    /// The position a list is in the order of.
    pub by: Option<Term>,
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

/// Which of the values of an entity's relation a read takes, and how a write
/// stands beside them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pick {
    /// `claim/one`: the one that is elected.
    One,
    /// `claim/many`: each.
    Many,
    /// `claim/max`: the greatest. A write has none.
    Max,
    /// `claim/min`: the least. A write has none.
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
    /// Its name, `math/sum`.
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
    /// `=`
    Equal,
    /// `<`
    Less,
    /// `<=`
    LessOrEqual,
    /// `>`
    Greater,
    /// `>=`
    GreaterOrEqual,
    /// `starts-with`
    StartsWith,
}

/// What stands where a value does.
#[derive(Clone, Debug, PartialEq)]
pub enum Shape {
    /// A variable, a blank or a constant.
    Term(Term),
    /// `{:name ?0 ... ?1}`: a map, taken apart by its keys. With no rest it is
    /// the map of these entries alone.
    Record {
        /// Its entries. A key is a constant that is no composite.
        entries: Vec<(Value, Shape)>,
        /// `... ?1`: the entries not named, as a map.
        rest: Option<Term>,
    },
    /// `[?0 ?1 ... ?2]`: a tuple, taken apart from its start.
    Tuple(Items),
    /// `(?0 ?1 ... ?2)` under a quasiquote: a list, the same way.
    List(Items),
    /// `(option ?0)`: the value where there is one, and absence where there is
    /// none.
    Optional(Box<Shape>),
}

/// The items of a tuple or a list.
#[derive(Clone, Debug, PartialEq)]
pub struct Items {
    /// The first of them, each by its place.
    pub first: Vec<Shape>,
    /// `... ?2`: those after them, as a tuple or a list of their own.
    pub rest: Option<Term>,
}

/// A variable, a blank or a constant.
#[derive(Clone, Debug, PartialEq)]
pub enum Term {
    /// `?0`, `(text ?0)`.
    Variable {
        /// Its name with no `?`: its number in a canonical form.
        name: String,
        /// The type it is of, where one is said.
        kind: Option<ValueType>,
    },
    /// `_`, `(text _)`.
    Blank {
        /// The type it is of, where one is said.
        kind: Option<ValueType>,
    },
    /// A value, of any kind.
    Constant(Value),
}
