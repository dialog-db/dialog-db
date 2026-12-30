#![warn(missing_docs)]
#![doc = include_str!("../README.md")]

mod error;
mod matching;
mod paths;

pub use error::RouterError;
pub use paths::{AT, Opened, Page, Paths, decoded};

/// The document a space holds for its pages to be written with `view/route`:
/// the concepts of a path, and the form itself. It is applied before the
/// first page, as any document is.
pub const DOCUMENT: &str = include_str!("router.clj");
