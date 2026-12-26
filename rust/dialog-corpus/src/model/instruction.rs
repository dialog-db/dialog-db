//! Instructions for modifying facts in the store.
//!
//! This module defines the [`Instruction`] enum which represents operations
//! that can be applied to facts during commit transactions.

use crate::{Cardinality, Fact, ValueDataType};

/// The instruction variants a commit applies to the fact indexes.
#[derive(Clone)]
pub enum Instruction {
    /// Add this [`Fact`] to the indexes under its attribute's
    /// cardinality. Under [`Cardinality::Many`] the write is purely
    /// additive, and any prior entries at the same `(entity, attribute)`
    /// are left in place. Under [`Cardinality::One`] the newest claim of
    /// the cell among those stored, the claim a read returns, is
    /// retracted beside the new fact, whose `cause` is that claim's
    /// versions; every other claim of the cell stays. Asserting a value
    /// the cell already holds is a no-op.
    Assert(Fact, Cardinality),
    /// [`Assert`](Self::Assert) of a number under [`Cardinality::One`],
    /// through the number type its attribute declares: a no-op where the
    /// cell, read through the type, already reads as the number, as an
    /// integer `4` over a stored `4.3` does. The type decides that alone; it
    /// is stored nowhere.
    AssertThrough(Fact, ValueDataType),
    /// Retract a [`Fact`], removing it from the indexes.
    Retract(Fact),
}

impl Instruction {
    /// The fact the instruction asserts or retracts.
    pub fn fact(&self) -> &Fact {
        match self {
            Instruction::Assert(fact, _)
            | Instruction::AssertThrough(fact, _)
            | Instruction::Retract(fact) => fact,
        }
    }

    /// The fact the instruction asserts, under either cardinality, through a
    /// number type or not. `None` of a retraction.
    pub fn asserted(&self) -> Option<&Fact> {
        match self {
            Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _) => Some(fact),
            Instruction::Retract(_) => None,
        }
    }

    /// The number type the fact is asserted through, if any.
    pub fn lens(&self) -> Option<ValueDataType> {
        match self {
            Instruction::AssertThrough(_, lens) => Some(*lens),
            Instruction::Assert(..) | Instruction::Retract(_) => None,
        }
    }
}
