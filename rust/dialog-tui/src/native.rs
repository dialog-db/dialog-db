//! Adapt native Crossterm events to the renderer's input vocabulary.

use crossterm::event::{Event, KeyCode, KeyEventKind, KeyModifiers, MouseButton, MouseEventKind};

use crate::input::Input;

#[cfg(feature = "native")]
mod host;

#[cfg(feature = "native")]
pub use host::{RunError, run};

/// Translate a Crossterm event. The host handles resize and redraw.
pub fn input(event: Event) -> Option<Input> {
    match event {
        Event::Key(key) if key.kind == KeyEventKind::Press => match key.code {
            KeyCode::Tab => Some(Input::Traverse {
                backwards: key.modifiers.contains(KeyModifiers::SHIFT),
            }),
            KeyCode::BackTab => Some(Input::Traverse { backwards: true }),
            code => {
                let name = match code {
                    KeyCode::Enter => "enter".into(),
                    KeyCode::Char(' ') => "space".into(),
                    KeyCode::Char(character) => character.to_string(),
                    KeyCode::Up => "up".into(),
                    KeyCode::Down => "down".into(),
                    KeyCode::Left => "left".into(),
                    KeyCode::Right => "right".into(),
                    KeyCode::PageUp => "page-up".into(),
                    KeyCode::PageDown => "page-down".into(),
                    KeyCode::Backspace => "backspace".into(),
                    KeyCode::Delete => "delete".into(),
                    KeyCode::Home => "home".into(),
                    KeyCode::End => "end".into(),
                    KeyCode::Esc => "escape".into(),
                    KeyCode::F(index) => format!("f{index}"),
                    _ => return None,
                };
                let mut qualified = String::new();
                if key.modifiers.contains(KeyModifiers::SHIFT)
                    && matches!(
                        code,
                        KeyCode::Left
                            | KeyCode::Right
                            | KeyCode::Up
                            | KeyCode::Down
                            | KeyCode::Home
                            | KeyCode::End
                    )
                {
                    qualified.push_str("shift+");
                }
                for (modifier, prefix) in [
                    (KeyModifiers::CONTROL, "ctrl+"),
                    (KeyModifiers::ALT, "alt+"),
                    (KeyModifiers::SUPER, "super+"),
                ] {
                    if key.modifiers.contains(modifier) {
                        qualified.push_str(prefix);
                    }
                }
                let text = if qualified.is_empty()
                    && let KeyCode::Char(value) = code
                {
                    Some(value)
                } else {
                    None
                };
                qualified.push_str(&name);
                Some(Input::Key {
                    code: qualified,
                    text,
                })
            }
        },
        Event::Paste(text) => Some(Input::Paste(text)),
        Event::Mouse(mouse) => match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => Some(Input::Click {
                x: mouse.column,
                y: mouse.row,
            }),
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => Some(Input::Wheel {
                x: mouse.column,
                y: mouse.row,
                lines: if mouse.kind == MouseEventKind::ScrollUp {
                    -1
                } else {
                    1
                },
            }),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyEvent, MouseEvent};

    #[test]
    fn native_keys_and_wheel_route_to_terminal_actions() {
        assert_eq!(
            input(Event::Key(KeyEvent::new(
                KeyCode::BackTab,
                KeyModifiers::SHIFT
            ))),
            Some(Input::Traverse { backwards: true })
        );
        assert_eq!(
            input(Event::Key(KeyEvent::new(
                KeyCode::Char('x'),
                KeyModifiers::CONTROL
            ))),
            Some(Input::Key {
                code: "ctrl+x".into(),
                text: None
            })
        );
        assert_eq!(
            input(Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollUp,
                column: 7,
                row: 2,
                modifiers: KeyModifiers::NONE,
            })),
            Some(Input::Wheel {
                x: 7,
                y: 2,
                lines: -1
            })
        );
    }
}
