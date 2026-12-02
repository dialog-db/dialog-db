#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! A terminal renderer for Dialog-DB views.
//!
//! This crate and `dialog-html` consume renderer-neutral [`mount::Edit`]
//! batches. [`TerminalMount`] retains the rows and their
//! identities, a [`View`] lowers the view's static notation and dynamic holes
//! into [`layout::Element`]s, and the layout and paint stages produce terminal
//! cells. [`discovery::Catalog`] finds terminal queries in loaded notation
//! documents. [`input::InputState`] routes input for the displayed frame
//! and returns typed events for the host to dispatch through notation.

mod applier;
pub mod discovery;
mod editor;
pub mod input;
pub mod layout;
pub mod paint;
pub mod policy;
mod retained;
pub mod semantic;
pub mod theme;

#[cfg(all(feature = "native-input", not(target_arch = "wasm32")))]
pub mod native;

pub use applier::{TerminalMount, View};
pub use policy::{Terminal, policies};
pub use retained::{ApplyError, NodeId, Retained, Row};

/// The renderer-neutral mount vocabulary consumed by this crate.
pub use dialog_notation::view::mount;
