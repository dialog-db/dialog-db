//! A terminal applier beside the DOM applier.
//!
//! [`TerminalMount`] consumes the same renderer-neutral [`Edit`] batch as
//! `dialog-html`. It retains row identity, asks a [`View`] to lower each row
//! into the terminal layout vocabulary, lays the resulting scene out in cells,
//! and paints a complete frame.

use dialog_notation::view::mount::Edit;

use crate::layout::{self, Element, Rect};
use crate::retained::{ApplyError, Retained};
use crate::theme::Theme;
use crate::{input::InputFrame, semantic::HiccupView};

/// The static-notation side of terminal rendering.
///
/// The mount edit stream intentionally contains only dynamic row paths and
/// holes. A notation adapter implements this trait from the view's Hiccup plan;
/// tests and embedders can provide a small purpose-built implementation.
pub trait View {
    /// Lower the currently retained rows and static view into a layout tree.
    fn scene(&self, rows: &Retained) -> Element;
}

/// A renderer-local mount of one Dialog view.
pub struct TerminalMount<V> {
    retained: Retained,
    view: V,
}

impl<V> TerminalMount<V>
where
    V: View,
{
    /// An empty terminal mount using `view` for static lowering.
    pub fn new(view: V) -> Self {
        Self {
            retained: Retained::default(),
            view,
        }
    }

    /// Apply one mount result atomically.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), ApplyError> {
        self.retained.apply(edits)
    }

    /// The renderer-local retained rows.
    pub fn retained(&self) -> &Retained {
        &self.retained
    }

    /// Lower the current retained rows into a layout scene.
    pub fn scene(&self) -> Element {
        self.view.scene(&self.retained)
    }

    /// Lay out and paint a complete terminal frame.
    pub fn frame(&self, viewport: Rect, theme: &Theme, explain: bool, plain: bool) -> String {
        let scene = self.scene();
        let laid = layout::layout(&scene, viewport);
        crate::paint::frame(&laid, viewport, theme, explain, plain)
    }

    /// Draw into a Ratatui host's current buffer.
    pub fn draw(&self, buffer: &mut ratatui::buffer::Buffer, viewport: Rect, theme: &Theme) {
        let laid = layout::layout(&self.scene(), viewport);
        crate::paint::draw_in(buffer, &laid, viewport, theme);
    }
}

impl TerminalMount<HiccupView> {
    /// Lay out the current terminal view for drawing and routing input.
    pub fn input_frame(&self, viewport: Rect) -> InputFrame {
        let mut controls = Vec::new();
        let scene = self
            .view
            .scene_with_controls(&self.retained, &mut Some(&mut controls));
        InputFrame::new(layout::layout(&scene, viewport), viewport, controls)
    }
}
