//! Format-agnostic import trait for facts.
//!
//! Implementations live in separate crates (e.g., `dialog-csv`).

use futures_util::Stream;
use thiserror::Error;

use crate::{DialogCorpusError, Fact};

/// Reads facts from some input format.
///
/// An importer is simply a stream of facts. Implementations handle
/// the format-specific deserialization internally.
///
/// An error is of one row, and the rows after it may still be read, unless
/// it is [`DialogCorpusError::Input`]: that one says the input as a whole
/// cannot be trusted, it is the last thing the stream gives, and whoever
/// takes the facts keeps none of them.
pub trait Importer: Stream<Item = Result<Fact, DialogCorpusError>> {}

impl<T> Importer for T where T: Stream<Item = Result<Fact, DialogCorpusError>> {}

/// Why nothing an importer read is to be kept.
#[derive(Error, Clone, Debug, PartialEq, Eq)]
pub enum InputError {
    /// The input ends inside a row, so what the row says may be a part of
    /// what it said.
    #[error(
        "the last row is not finished: it has no line end, or its quote is still open, so the file may be cut short; if it is whole, end it with a line end"
    )]
    Unfinished,

    /// Reading failed before the input ended.
    #[error("reading failed before the end: {0}")]
    Reader(String),

    /// The heading does not name a column every row needs.
    #[error("the heading has no column `{column}`")]
    NoColumn {
        /// The column.
        column: &'static str,
    },
}
