//! Dialog Query Engine
//!
//! A Datalog-inspired query engine for Dialog-DB that provides declarative
//! pattern matching and rule-based deduction over facts.
//!
//! This crate implements the core query planning and execution functionality.

#![warn(missing_docs)]
#![forbid(unsafe_code)]
// The tests exercise the one-shot `.commit().publish().perform(..)` a
// commit used to be, which must keep failing on a lost race as it did;
// code outside them commits through `Branch::transact`.
#![cfg_attr(test, allow(deprecated))]
#![warn(clippy::absolute_paths)]
#![warn(clippy::default_trait_access)]
#![warn(clippy::fallible_impl_from)]
#![warn(clippy::panicking_unwrap)]
#![warn(clippy::unused_async)]
#![cfg_attr(not(test), warn(clippy::large_futures))]
#![deny(clippy::partial_pub_fields)]
#![deny(clippy::unnecessary_self_imports)]
#![cfg_attr(not(test), deny(clippy::panic))]

// Allow macro-generated code to reference this crate as `dialog_query::`
extern crate self as dialog_query;

/// Attribute definitions and schema metadata.
pub mod attribute;
/// Re-exports from the dialog-corpus crate.
pub mod corpus;
/// Proposition types for querying the knowledge base.
pub mod proposition;

/// Read-side claim type for query results.
pub mod claim;
/// Concept definitions for entity-centric pattern matching.
pub mod concept;
/// Constraint system for filtering and validating variable bindings.
pub mod constraint;
/// A rule in its primitive form, as a type and as a value.
pub mod definition;
/// Static descriptor trait for attribute and concept metadata.
pub mod descriptor;

/// Variable binding environment used during query planning.
pub mod environment;
/// Error types for the query engine.
pub mod error;
/// Built-in formulas for data transformations and computations.
pub mod formula;
/// Benchmark helpers (`BenchEnv`). Available to the crate's own tests;
/// the benches include this same source via `#[path]` so they can build
/// it against the dev-dependency cycle (dialog-repository depends on
/// dialog-query, so it can only ever be a dev-dependency here).
#[cfg(test)]
pub mod helpers;
/// How a concept field chooses one of its relation's claims.
pub mod selective;

pub mod identity;
/// The identities an earlier release gave attributes and concepts,
/// for migrating what it stored under them.
pub mod migration;
/// Negation support for excluding matching results.
pub mod negation;
/// The relations the notation names for itself, by whether a stored
/// rule may conclude them.
pub mod notation;
/// Left-join projection realizing optional (`maybe`) concept fields.
pub mod optional;
/// Named parameter bindings for rule and formula applications.
pub mod parameters;
/// Patterns: what a parameter holds, a term or a shape of terms.
pub mod pattern;
/// Query planner that compiles premises into execution plans.
pub mod planner;
/// Predicate trait and type aliases for type-safe queries.
pub mod predicate;
/// Premise trait for rule conditions and pattern matching.
pub mod premise;

/// Query trait and store abstractions for polymorphic querying.
pub mod query;
/// Sharing one evaluation of a rule body among its heads.
pub mod recall;
/// The group-by fold behind the `reduce` clause on deductive rules.
pub mod reduce;
/// Resolver premises resolved by idempotent effects.
pub mod resolver;
/// Rule-based deduction system for deriving facts.
pub mod rule;
/// Schema system for describing parameter signatures.
pub mod schema;

/// The evaluation scope (provider bundle).
pub mod scope;
/// Selection and match types for query results.
pub mod selection;
/// Database sessions for querying and committing changes.
pub mod session;
/// Data source for query evaluation (branch + env + rules).
pub mod source;
/// Statement trait for asserting and retracting facts.
pub mod statement;
/// Stream utilities for async query result iteration.
pub mod stream;
/// Formulas the engine declares and a crate of dialog's own supplies.
pub mod supplied;
/// Term types for pattern matching with variables and constants.
pub mod term;

/// What an evaluation left out because a value would be past a limit.
pub mod unmade;

mod matching;
mod memo;

/// Numbers through the query engine: lenses, constants, typed writes,
/// derived rows and encodings, pinned as tests.
#[cfg(test)]
mod number_tests;

/// A typed variable over a field that declares no type, pinned as
/// tests.
#[cfg(test)]
mod typed_read_tests;

/// A rule whose head declares a type its body does not bind, pinned as
/// tests.
#[cfg(test)]
mod head_type_tests;

/// A typed read of a stored attribute whose value is bound to a
/// constant, pinned as tests.
#[cfg(test)]
mod stored_constant_tests;

/// A stored rule names its types: no lattice bits in a body or an
/// identity, and the bodies an earlier release stored still read,
/// pinned as tests.
#[cfg(test)]
mod type_name_tests;

/// Cardinality-one succession across the types of one attribute,
/// pinned as tests.
#[cfg(test)]
mod succession_tests;

/// Typing a rule ends for every rule, pinned as tests.
#[cfg(test)]
mod typing_ends_tests;

/// The order `max` and `min` pick numbers in, pinned as tests.
#[cfg(test)]
mod pick_order_tests;

/// `entity/from` in a rule, pinned as tests.
#[cfg(test)]
mod entity_from_tests;
/// Arithmetic over numbers of different types, pinned as tests.
#[cfg(test)]
mod mixed_arithmetic_tests;
/// One verdict and one set of answers in every order of a rule's
/// premises, pinned as tests.
#[cfg(test)]
mod premise_order_tests;
/// A pattern in a rule's cell, and a read of a collection by key, pinned
/// as tests.
#[cfg(test)]
mod value_pattern_tests;
#[cfg(test)]
mod whole_cycle_tests;
#[cfg(test)]
mod written_number_tests;

/// A rule's read of a keyed collection by key, over entries another rule
/// concludes, pinned as tests.
#[cfg(test)]
mod keyed_read_tests;

/// Equality and joins over numbers of several types, pinned as tests.
#[cfg(test)]
mod equality_number_tests;

/// The range predicates over numbers of several types, pinned as tests.
#[cfg(test)]
mod range_order_tests;

/// Two reads of one variable of different number types, pinned as tests.
#[cfg(test)]
mod read_apart_tests;

/// A read of a deduced relation whose value is bound to a number
/// constant, pinned as tests.
#[cfg(test)]
mod deduced_constant_tests;

/// A deductive rule whose head is a set of writes, evaluated once per
/// query, pinned as tests.
#[cfg(test)]
mod deduced_writes_tests;
#[cfg(test)]
mod fold_write_tests;

/// A deduction that writes one number into fields of several types, pinned as
/// tests.
#[cfg(test)]
mod several_types_tests;

/// A read of a derived relation as an input of a merge on its entity.
#[cfg(test)]
mod merge_order_tests;

/// A typed read of a relation a rule deduces, pinned as tests.
#[cfg(test)]
mod deduced_typed_read_tests;

/// What a read of a derived concept held to a constant costs, pinned as
/// tests.
#[cfg(test)]
mod derived_constant_cost_tests;
/// Scans binding rows in place against binding them eagerly, pinned as
/// tests.
#[cfg(test)]
mod lazy_rows_tests;
#[cfg(test)]
mod optional_premise_tests;
/// Concept fields that elect their claim, pinned as tests.
#[cfg(test)]
mod selective_tests;
/// An equality with a pattern beside reads of both its sides, pinned as
/// tests.
#[cfg(test)]
mod taken_apart_tests;

mod sort_order;
pub use sort_order::*;

mod merge_join;
pub use merge_join::*;
/// Unified schema-layer type system (`Type`, `Primitive`,
/// `Refinement`, set-operations).
pub mod type_system;
/// Type system utilities bridging Rust types to dialog-corpus types.
pub mod types;

pub use attribute::query::{AttributeQuery, DynamicAttributeQuery};
pub use attribute::*;
pub use claim::Claim;
pub use concept::descriptor::{ConceptConclusion, ConceptDescriptor, ConceptFieldDescriptor};
pub use concept::query::{ConceptQuery, ConceptRules, Installed};
pub use concept::{Concept, ConceptField, Conclusion, ConformingField};
pub use constraint::Constraint;
pub use corpus::*;
pub use descriptor::Descriptor;
pub use environment::*;
pub use error::*;
pub use formula::*;
pub use negation::*;
pub use optional::OptionalAttributeQuery;
pub use parameters::*;
pub use pattern::{
    ListPattern, MapPattern, MapPatternError, Pattern, SetPart, SetPattern, SetPatternError, Shape,
    Specificity, Unordered, Why,
};
pub use planner::*;
pub use predicate::*;
pub use premise::*;
pub use proposition::*;
pub use query::*;
pub use reduce::{Aggregator, Reduce, ReduceEntry, ReduceSpec};
pub use resolver::*;
pub use rule::*;
pub use schema::*;
pub use scope::*;
pub use selection::*;
pub use session::*;
pub use statement::*;
pub use stream::*;
pub use term::*;
pub use types::*;

pub use async_stream::try_stream;
pub use dialog_capability::Provider;
pub use dialog_common::ConditionalSync;
pub use dialog_effects::archive;
pub use dialog_macros::{Attribute, Concept, Formula};
