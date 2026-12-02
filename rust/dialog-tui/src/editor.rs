//! Local text drafts and their cell representation.

use std::ops::Range;

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use unicode_segmentation::UnicodeSegmentation;

use crate::input::Input;
use crate::layout::text_width;

pub(crate) struct Field {
    pub value: String,
    pub placeholder: String,
    pub multiline: bool,
    pub secret: bool,
}

pub(crate) enum Action {
    Handled,
    Submit,
    Pass,
}

pub(crate) struct Draft {
    source: String,
    text: String,
    cursor: usize,
    anchor: usize,
}

impl Draft {
    pub fn new(field: &Field) -> Self {
        let text = clean(&field.value, field.multiline);
        let end = text.len();
        Self {
            source: field.value.clone(),
            text,
            cursor: end,
            anchor: end,
        }
    }

    pub fn is_current(&self, field: &Field) -> bool {
        self.source == field.value
    }

    pub fn value(&self) -> &str {
        &self.text
    }

    fn selection(&self) -> Range<usize> {
        self.cursor.min(self.anchor)..self.cursor.max(self.anchor)
    }

    fn line(&self) -> Range<usize> {
        let start = self.text[..self.cursor].rfind('\n').map_or(0, |at| at + 1);
        let end = self.text[self.cursor..]
            .find('\n')
            .map_or(self.text.len(), |at| self.cursor + at);
        start..end
    }

    fn move_to(&mut self, at: usize, extend: bool) {
        self.cursor = at;
        if !extend {
            self.anchor = at;
        }
    }

    fn replace(&mut self, area: Range<usize>, value: &str) {
        let end = area.start + value.len();
        self.text.replace_range(area, value);
        // Inserting a combining mark or deleting a separator can join two
        // clusters across the edit. Keep the cursor on a cluster boundary.
        let cursor = boundaries(&self.text)
            .find(|&at| at >= end)
            .unwrap_or(self.text.len());
        self.move_to(cursor, false);
    }

    pub fn handle(&mut self, field: &Field, input: &Input) -> Action {
        let Input::Key { code, text } = input else {
            return match input {
                Input::Paste(text) => {
                    self.replace(self.selection(), &clean(text, field.multiline));
                    Action::Handled
                }
                _ => Action::Pass,
            };
        };
        let (code, extend) = code
            .strip_prefix("shift+")
            .map_or((code.as_str(), false), |code| (code, true));
        let selected = self.selection();
        match code {
            "escape" => *self = Self::new(field),
            "ctrl+a" => {
                self.anchor = 0;
                self.cursor = self.text.len();
            }
            "left" | "right" => {
                let next = match (code, selected.is_empty() || extend) {
                    ("left", true) => previous(&self.text, self.cursor),
                    ("left", false) => selected.start,
                    (_, true) => next(&self.text, self.cursor),
                    (_, false) => selected.end,
                };
                self.move_to(next, extend);
            }
            "home" => self.move_to(self.line().start, extend),
            "end" => self.move_to(self.line().end, extend),
            "up" | "down" if field.multiline => {
                let line = self.line();
                let column = cells(&self.text[line.start..self.cursor], field.secret);
                let adjacent = if code == "up" && line.start > 0 {
                    let end = line.start - 1;
                    self.text[..end].rfind('\n').map_or(0, |at| at + 1)..end
                } else if code == "down" && line.end < self.text.len() {
                    let start = line.end + 1;
                    start
                        ..self.text[start..]
                            .find('\n')
                            .map_or(self.text.len(), |at| start + at)
                } else {
                    return Action::Handled;
                };
                self.move_to(
                    adjacent.start + offset_at(&self.text[adjacent], column, field.secret),
                    extend,
                );
            }
            "backspace" | "delete" => {
                let area = if !selected.is_empty() {
                    selected
                } else if code == "backspace" {
                    previous(&self.text, self.cursor)..self.cursor
                } else {
                    self.cursor..next(&self.text, self.cursor)
                };
                self.replace(area, "");
            }
            "enter" if !field.multiline => return Action::Submit,
            "ctrl+enter" | "f2" if field.multiline => return Action::Submit,
            "enter" => self.replace(selected, "\n"),
            _ => match text {
                Some(c) if !c.is_control() => self.replace(selected, c.encode_utf8(&mut [0; 4])),
                _ => return Action::Pass,
            },
        }
        Action::Handled
    }

    pub fn click(&mut self, field: &Field, content: Rect, x: u16, y: u16, focused: bool) {
        if !content.contains((x, y).into()) {
            return;
        }
        let (top, left, _) = self.origin(field, content, focused);
        let target = top + usize::from(y - content.y);
        let mut offset = 0;
        for (row, line) in self.text.split('\n').enumerate() {
            if row == target {
                offset += offset_at(line, left + usize::from(x - content.x), field.secret);
                self.move_to(offset, false);
                return;
            }
            offset += line.len() + 1;
        }
        self.move_to(self.text.len(), false);
    }

    fn origin(&self, field: &Field, area: Rect, focused: bool) -> (usize, usize, usize) {
        let row = self.text[..self.cursor]
            .bytes()
            .filter(|&c| c == b'\n')
            .count();
        if !focused {
            return (0, 0, row);
        }
        let column = cells(&self.text[self.line().start..self.cursor], field.secret);
        (
            (row + 1).saturating_sub(usize::from(area.height)),
            (column + 1).saturating_sub(usize::from(area.width)),
            row,
        )
    }

    pub fn draw(
        &self,
        field: &Field,
        content: Rect,
        clip: Rect,
        buffer: &mut Buffer,
        focused: bool,
    ) {
        if content.is_empty() || clip.is_empty() {
            return;
        }
        let (top, left, caret_row) = self.origin(field, content, focused);
        let selection = self.selection();
        let placeholder = self.text.is_empty();
        let display = if placeholder {
            &field.placeholder
        } else {
            &self.text
        };
        let mut start = 0;
        for (row, line) in display.split('\n').enumerate() {
            let end = start + line.len();
            if row >= top + usize::from(content.height) {
                break;
            }
            if row >= top {
                let y = content.y + (row - top) as u16;
                let mut column = 0;
                for (offset, cluster) in line.grapheme_indices(true) {
                    let at = start + offset;
                    let symbol = if field.secret && !placeholder {
                        "•"
                    } else {
                        cluster
                    };
                    let width = usize::from(text_width(symbol));
                    if width > 0
                        && column >= left
                        && column + width <= left + usize::from(content.width)
                    {
                        let x = content.x + (column - left) as u16;
                        if clip.contains((x, y).into())
                            && x + width as u16 <= clip.right()
                            && let Some(cell) = buffer.cell_mut((x, y))
                        {
                            cell.set_symbol(symbol);
                            let modifier = if focused
                                && (selection.contains(&at) || (!placeholder && at == self.cursor))
                            {
                                Modifier::REVERSED
                            } else if placeholder {
                                Modifier::DIM
                            } else {
                                Modifier::empty()
                            };
                            cell.set_style(Style::default().add_modifier(modifier));
                        }
                    }
                    column += width;
                }
                if focused && row == caret_row && (placeholder || end == self.cursor) {
                    let column = if placeholder { 0 } else { column };
                    if let Some(x) = column.checked_sub(left).and_then(|x| u16::try_from(x).ok())
                        && let Some(x) = content.x.checked_add(x)
                        && clip.contains((x, y).into())
                        && let Some(cell) = buffer.cell_mut((x, y))
                    {
                        cell.set_style(Style::default().add_modifier(Modifier::REVERSED));
                    }
                }
            }
            start = end + 1;
        }
    }
}

fn clean(text: &str, multiline: bool) -> String {
    text.replace("\r\n", "\n")
        .replace('\r', "\n")
        .chars()
        .filter(|&c| (multiline && c == '\n') || !c.is_control())
        .collect()
}

fn boundaries(text: &str) -> impl DoubleEndedIterator<Item = usize> {
    text.grapheme_indices(true)
        .map(|(at, _)| at)
        .chain(std::iter::once(text.len()))
}

fn previous(text: &str, cursor: usize) -> usize {
    boundaries(text).rev().find(|&at| at < cursor).unwrap_or(0)
}

fn next(text: &str, cursor: usize) -> usize {
    boundaries(text)
        .find(|&at| at > cursor)
        .unwrap_or(text.len())
}

fn cells(text: &str, secret: bool) -> usize {
    if secret {
        text.graphemes(true).count()
    } else {
        text.graphemes(true)
            .map(|cluster| usize::from(text_width(cluster)))
            .sum()
    }
}

fn offset_at(text: &str, column: usize, secret: bool) -> usize {
    let mut width = 0;
    for (at, cluster) in text.grapheme_indices(true) {
        width += if secret {
            1
        } else {
            usize::from(text_width(cluster))
        };
        if width > column {
            return at;
        }
    }
    text.len()
}
