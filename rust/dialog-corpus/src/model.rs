pub use crate::Entity;

mod fact;
pub use fact::*;

mod data;
pub use data::*;

mod instruction;
pub use instruction::*;

pub mod selector;
pub use selector::{AttributeBound, Selector, ValueBound};

mod estimate;
pub use estimate::{AtHand, EachAtHand, Estimate, Extent, Fetches, Measure, Measuring, Narrowest};

mod query;
pub use query::{
    FactStream, FetchBudget, Holding, LayerIndex, Layered, LayeredStream, Likelihood, Lookahead,
    Outlook, Preload, PreloadQueue, PreloadRequest, Select, SelectIn, Speculation,
};

mod asset;
pub use asset::*;

mod update;
pub use update::{
    AssetChange, Cardinality, Change, ChangeStream, Changes, Contender, HeldValues, Overlaid,
    Settled, SortKey, Standing, Statement, Undo, Update, Written, sort_key,
};

mod relation;
pub use relation::*;

mod symbol;
pub use symbol::*;

mod value;
pub use value::*;

mod composite;
pub use composite::*;

mod view;
pub use view::*;

mod ordkey;
pub use ordkey::*;

mod ordvalue;
pub use ordvalue::*;

mod r#match;
pub use r#match::*;

/// A BLAKE3 digest as the model carries it: the bytes of a value's
/// reference, a blob's hash, a spilled value's address.
pub type Blake3Hash = [u8; 32];

use crate::tree::Corpus;

/// The search tree each fact index is: keys are raw key bytes and values
/// are [`State`](crate::State) payloads (see [`crate::tree`]).
pub type Index = Corpus;
