//! The TTY boundary of the terminal renderer.

use std::io::{self, Stdout, Write};
use std::time::Duration;

use crossterm::cursor::{Hide, MoveTo, Show};
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture, Event,
    EventStream, KeyCode, KeyEventKind, KeyModifiers,
};
use crossterm::style::Print;
use crossterm::terminal::{self, Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen};
use crossterm::{execute, queue};
use dialog_notation::Error as NotationError;
use futures_util::StreamExt;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect as Cells;
use thiserror::Error;

use crate::TerminalMount;
use crate::input::{InputState, ViewEvent};
use crate::layout::Rect;
use crate::semantic::HiccupView;
use crate::theme::Theme;

/// The event loop stopped because the TTY or the host failed.
#[derive(Debug, Error)]
pub enum RunError<E> {
    /// Reading, setting up or drawing the terminal failed.
    #[error("terminal I/O: {0}")]
    Io(#[from] io::Error),
    /// The host's event dispatch or view refresh failed.
    #[error("terminal host: {0}")]
    Host(E),
}

/// Run one mounted view on the native terminal until Ctrl-C or end of input.
///
/// Run this on a Tokio runtime with time enabled. The host receives authored
/// events or their conversion refusals and applies its next mount edits in
/// `update`. An empty batch asks the host to refresh, including before the
/// first draw.
/// Return `true` when edits change the mount so the loop redraws it. The
/// callback runs serially, and input is routed against the last painted frame.
/// Raw mode, mouse capture, and the alternate screen are restored on exit.
pub async fn run<E>(
    mount: &mut TerminalMount<HiccupView>,
    theme: &Theme,
    mut update: impl AsyncFnMut(
        &mut TerminalMount<HiccupView>,
        Vec<Result<ViewEvent, NotationError>>,
    ) -> Result<bool, E>,
) -> Result<(), RunError<E>> {
    let mut screen = Screen::enter()?;
    let mut events = EventStream::new();
    let mut idle = tokio::time::interval(Duration::from_millis(50));
    idle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    idle.tick().await;

    let mut state = InputState::default();
    update(mount, Vec::new()).await.map_err(RunError::Host)?;
    let mut frame = draw(&mut screen.output, mount, &mut state, theme)?;
    loop {
        let changed = tokio::select! {
            event = events.next() => {
                let Some(event) = event.transpose()? else {
                    return Ok(());
                };
                if quits(&event) {
                    return Ok(());
                }
                let resized = matches!(event, Event::Resize(..));
                if let Some(input) = super::input(event) {
                    let batch = state.handle_checked(&frame, input);
                    if !batch.is_empty() {
                        update(mount, batch).await.map_err(RunError::Host)?;
                    }
                    true
                } else {
                    resized
                }
            }
            _ = idle.tick() => update(mount, Vec::new()).await.map_err(RunError::Host)?,
        };
        if changed {
            frame = draw(&mut screen.output, mount, &mut state, theme)?;
        }
    }
}

fn draw(
    output: &mut Stdout,
    mount: &TerminalMount<HiccupView>,
    input: &mut InputState,
    theme: &Theme,
) -> io::Result<crate::input::InputFrame> {
    let (width, height) = terminal::size()?;
    let next = mount.input_frame(Rect::new(0, 0, width, height));
    let mut buffer = Buffer::empty(Cells::new(0, 0, width, height));
    input.refresh(&next);
    input.draw(&next, &mut buffer, theme);
    let mut output = output.lock();
    queue!(output, Clear(ClearType::All))?;
    for (row, line) in crate::paint::serialise(&buffer, false).lines().enumerate() {
        queue!(output, MoveTo(0, row as u16), Print(line))?;
    }
    output.flush()?;
    Ok(next)
}

fn quits(event: &Event) -> bool {
    matches!(event, Event::Key(key)
        if key.kind == KeyEventKind::Press
        && matches!(key.code, KeyCode::Char('c' | 'C'))
        && key.modifiers.contains(KeyModifiers::CONTROL))
}

struct Screen {
    output: Stdout,
}

impl Screen {
    fn enter() -> io::Result<Self> {
        terminal::enable_raw_mode()?;
        // A failure partway through setup also runs Drop.
        let mut screen = Self {
            output: io::stdout(),
        };
        execute!(
            screen.output,
            EnterAlternateScreen,
            EnableMouseCapture,
            EnableBracketedPaste,
            Hide
        )?;
        Ok(screen)
    }
}

impl Drop for Screen {
    fn drop(&mut self) {
        // Attempt each reset independently, including on cancellation or panic.
        let backend = &mut self.output;
        let _ = execute!(backend, DisableBracketedPaste);
        let _ = execute!(backend, DisableMouseCapture);
        let _ = execute!(backend, LeaveAlternateScreen);
        let _ = execute!(backend, Show);
        let _ = terminal::disable_raw_mode();
    }
}
