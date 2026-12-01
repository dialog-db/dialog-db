#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! A terminal renderer for Dialog-DB views.
//!
//! This crate and `dialog-html` consume renderer-neutral [`mount::Edit`]
//! batches. [`TerminalMount`] retains the rows and their
//! identities, a [`View`] lowers the view's static notation and dynamic holes
//! into [`layout::Element`]s, and the layout and paint stages produce terminal
//! cells. No repository, engine, or terminal event loop is part of this crate.

mod applier;
pub mod layout;
pub mod paint;
pub mod policy;
mod retained;
pub mod semantic;
pub mod theme;

pub use applier::{TerminalMount, View};
pub use policy::{Terminal, policies};
pub use retained::{ApplyError, NodeId, Retained, Row};

/// The renderer-neutral mount vocabulary consumed by this crate.
pub use dialog_notation::view::mount;
