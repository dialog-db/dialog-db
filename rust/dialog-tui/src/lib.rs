//! A terminal renderer for Dialog-DB views.
//!
//! A view written in the notation is kept current by the engine, and the
//! notation's mount layer ([`mount`]) turns its changes into
//! [`mount::Edit`]s that name no renderer. This crate is where an applier
//! of those edits for a terminal goes. It holds nothing yet: the design
//! is `design/tui.md`, which says what is decided and what is open.

pub use dialog_notation::view::mount;
