//! Printing: from a tree and what it left out, back to the text.
//!
//! [`print()`] writes each token of a tree where the mapping says it was,
//! in the order the mapping says the parts were written. A node the
//! mapping does not know is written the one way a printer writes it:
//! the parts, then the fields of its struct by name, a space
//! between tokens.

use crate::Syntax;
use crate::primitive::VARIANT;
use crate::syntax::Said;
use crate::written::{Comment, Note, Path, Point, Segment, Slot, Written};

/// The text `trees` and `written` say: the text the trees were parsed
/// from, where `written` is what parsing it gave. Space at the end of a
/// line is not kept, and a tab is written as a space.
pub fn print(trees: &[Syntax], written: &Written) -> String {
    let mut printer = Printer {
        written,
        text: String::new(),
        here: Point::default(),
        tight: true,
        commented: false,
    };
    let mut path = Path::new();
    for (at, tree) in trees.iter().enumerate() {
        path.push(Segment::Item(at));
        printer.node(tree, &mut path, false);
        path.pop();
    }
    for comment in &written.trailing {
        printer.comment(comment);
    }
    printer.reach(written.end);
    printer.text
}

struct Printer<'a> {
    written: &'a Written,
    text: String,
    /// Where the next character goes.
    here: Point,
    /// Whether the next token stands against the one before it: at the
    /// start, and after an opening bracket.
    tight: bool,
    /// Whether the last token was a comment, which runs to the end of
    /// its line.
    commented: bool,
}

impl Printer<'_> {
    /// Move to `to` when it is ahead, and say whether it was.
    fn reach(&mut self, to: Point) -> bool {
        if to < self.here || (self.commented && to.line == self.here.line) {
            return false;
        }
        for comma in self.written.commas.range(self.here..to) {
            self.blank(*comma);
            self.text.push(',');
            self.here.column += 1;
        }
        self.blank(to);
        true
    }

    /// Write lines and spaces up to `to`.
    fn blank(&mut self, to: Point) {
        while self.here.line < to.line {
            self.text.push('\n');
            self.here.line += 1;
            self.here.column = 0;
        }
        while self.here.column < to.column {
            self.text.push(' ');
            self.here.column += 1;
        }
    }

    /// Write `text` at `at`, or after what is written where no place is
    /// known for it or the place is behind.
    fn token(&mut self, at: Option<Point>, text: &str) {
        let closes = matches!(text, ")" | "]" | "}");
        if !at.is_some_and(|at| self.reach(at)) {
            if self.commented {
                self.text.push('\n');
                self.here.line += 1;
                self.here.column = 0;
            } else if !self.tight && !closes {
                self.text.push(' ');
                self.here.column += 1;
            }
        }
        self.text.push_str(text);
        for c in text.chars() {
            if c == '\n' {
                self.here.line += 1;
                self.here.column = 0;
            } else {
                self.here.column += 1;
            }
        }
        self.tight = matches!(text, "(" | "[" | "{" | "#{" | "#[");
        self.commented = false;
    }

    fn comment(&mut self, comment: &Comment) {
        self.token(Some(comment.at), &comment.text);
        self.tight = true;
        self.commented = true;
    }

    /// The comments of `closing` from `next` on that stand before `to`,
    /// or all that are left when there is no `to`.
    fn closing(&mut self, closing: &[Comment], next: &mut usize, to: Option<Point>) {
        while let Some(comment) = closing.get(*next)
            && to.is_none_or(|to| comment.at < to)
        {
            self.comment(comment);
            *next += 1;
        }
    }

    fn node(&mut self, tree: &Syntax, path: &mut Path, key: bool) {
        self.part(tree, path, key, None);
    }

    /// A node, with the comments above it that stand after `label`, the
    /// place of the key it is under: the ones before it are written with the
    /// key.
    fn part(&mut self, tree: &Syntax, path: &mut Path, key: bool, label: Option<Point>) {
        let note = self.written.note(path);
        let span = note.map(|note| note.span);
        let closing = note.map_or(&[][..], |note| &note.closing);
        for comment in note.map_or(&[][..], |note| &note.comments) {
            if label.is_none_or(|label| comment.at > label) {
                self.comment(comment);
            }
        }
        let start = span.map(|span| span.start);
        let end = span.map(|span| span.end.back(1));
        // What is said of an application is written among its parts.
        let (tree, said) = match tree {
            Syntax::Said(form, said) => (&**form, said.as_slice()),
            tree => (tree, &[][..]),
        };
        let mut told = 0;
        match tree {
            // If the call changed shape, its old tag and part positions
            // cannot reliably delimit the new arguments. Write a plain call.
            Syntax::Application(_, operand)
                if let Some(note) = note
                    && let Some(tag) = note.tag()
                    && (tree.applies() != Some(tag)
                        || !said.is_empty()
                        || note.order.len() != operand.items.len() + operand.terms.len()) =>
            {
                self.token(start, &tree.to_string());
            }
            // `'x`, where it was written so: the reader's sugar for
            // `(quote x)`. A backtick before a form likewise, its sugar
            // for `(quasiquote form)`.
            Syntax::Application(_, operand)
                if note.is_some_and(|note| matches!(note.spelling.as_deref(), Some("'" | "`")))
                    && operand.items.len() == 1
                    && operand.terms.is_empty()
                    && said.is_empty() =>
            {
                let mark = match note.and_then(|note| note.spelling.as_deref()) {
                    Some("`") => "`",
                    _ => "'",
                };
                self.token(start, mark);
                self.tight = true;
                path.push(Segment::Item(0));
                self.node(&operand.items[0], path, false);
                path.pop();
            }
            // `... form`, where it was written so or is no text at all:
            // the reader's one node for `...` and the form it applies
            // to. `...` written with nothing after it is written so.
            Syntax::Application(_, operand)
                if crate::pattern::rest_of(tree).is_some()
                    && note.is_none_or(|note| {
                        note.spelling.as_deref() == Some(crate::pattern::REST)
                    }) =>
            {
                self.token(start, crate::pattern::REST);
                path.push(Segment::Item(0));
                self.node(&operand.items[0], path, false);
                path.pop();
            }
            // `#[:open :done]`, where it was written so or is no text at
            // all: the reader's sugar for `(variant :open :done)`.
            Syntax::Application(_, operand)
                if tree.applies() == Some(VARIANT)
                    && operand.terms.is_empty()
                    && said.is_empty()
                    && note.is_none_or(|note| note.spelling.as_deref() == Some("#[")) =>
            {
                self.token(start, "#[");
                for (at, item) in operand.items.iter().enumerate() {
                    path.push(Segment::Item(at));
                    self.node(item, path, false);
                    path.pop();
                }
                self.closing(closing, &mut 0, None);
                self.token(end, "]");
            }
            Syntax::Application(operator, operand) => {
                let tag = note.and_then(Note::tag);
                if let Some(tag) = tag {
                    self.token(start, &format!("#{tag}"));
                } else {
                    self.token(start, "(");
                    path.push(Segment::Operator);
                    self.node(operator, path, false);
                    path.pop();
                }
                // The parts in the order written, and then any the
                // mapping does not know, the way a printer orders them.
                let record = note
                    .and_then(|note| note.record.as_deref())
                    .filter(|_| operand.items.len() <= 1);
                // A struct the mapping knows nothing of is written as one all
                // the same: after the other parts, where there are any.
                let struct_at = match operand.terms.is_empty() || record.is_some() {
                    true => None,
                    false if operand.items.len() > 1 => Some(operand.items.len()),
                    false => Some(0),
                };
                if let Some(record) = record {
                    self.said(said, note, &mut told, Some(record.span.start), path);
                    for comment in &record.comments {
                        self.comment(comment);
                    }
                    self.token(Some(record.span.start), "{");
                }
                let mut slots: Vec<Slot> = note
                    .map(|note| note.order.clone())
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|slot| match slot {
                        Slot::Item { at, .. } => *at < operand.items.len(),
                        Slot::Term { name, .. } => operand.terms.contains_key(name),
                    })
                    .collect();
                let nowhere = Point {
                    line: u32::MAX,
                    column: u32::MAX,
                };
                for at in 0..operand.items.len() {
                    if !slots
                        .iter()
                        .any(|slot| matches!(slot, Slot::Item { at: known, .. } if *known == at))
                    {
                        slots.push(Slot::Item { at, of: None });
                    }
                }
                for label in operand.terms.keys() {
                    if !slots.iter().any(
                        |slot| matches!(slot, Slot::Term { name: known, .. } if known == label),
                    ) {
                        slots.push(Slot::Term {
                            name: label.clone(),
                            at: nowhere,
                        });
                    }
                }
                let known = |at: Point| (at != nowhere).then_some(at);
                let mut next = 0;
                for (written, slot) in slots.iter().enumerate() {
                    if struct_at == Some(written) {
                        self.token(None, "{");
                    }
                    match slot {
                        Slot::Item { at, of } => {
                            path.push(Segment::Item(*at));
                            let starts = of.or(self.written.span(path).map(|span| span.start));
                            if record.is_none() {
                                let at = path.pop();
                                self.said(said, note, &mut told, starts.or(Some(nowhere)), path);
                                path.extend(at);
                            }
                            self.closing(closing, &mut next, starts);
                            if of.is_some() || struct_at == Some(0) {
                                self.keyed("of", *of, path);
                            }
                            self.part(&operand.items[*at], path, false, *of);
                            path.pop();
                        }
                        Slot::Term { name: label, at } => {
                            if record.is_none() {
                                self.said(said, note, &mut told, Some(*at), path);
                            }
                            path.push(Segment::Term(label.clone()));
                            self.closing(closing, &mut next, known(*at));
                            self.keyed(label, known(*at), path);
                            self.part(&operand.terms[label], path, false, known(*at));
                            path.pop();
                        }
                    }
                }
                if struct_at.is_some() {
                    self.token(None, "}");
                }
                if let Some(record) = record {
                    for comment in &record.closing {
                        self.comment(comment);
                    }
                    self.token(Some(record.span.end.back(1)), "}");
                    if let Some(comment) = &record.after {
                        self.comment(comment);
                    }
                }
                self.said(said, note, &mut told, None, path);
                self.closing(closing, &mut next, None);
                if tag.is_none() {
                    self.token(end, ")");
                }
            }
            Syntax::Tuple(items) => {
                self.token(start, "[");
                for (at, item) in items.iter().enumerate() {
                    path.push(Segment::Item(at));
                    self.node(item, path, false);
                    path.pop();
                }
                self.closing(closing, &mut 0, None);
                self.token(end, "]");
            }
            // A set, every key the empty label: `#{1 2}`, and the empty
            // set, one blank member, `#{}`.
            Syntax::Map(entries)
                if !entries.is_empty()
                    && entries
                        .iter()
                        .all(|(key, _)| key.form().field_name() == Some("")) =>
            {
                self.token(start, "#{");
                let empty = matches!(entries.as_slice(), [(_, Syntax::Blank)]);
                for (at, (_, member)) in entries.iter().enumerate() {
                    if empty {
                        break;
                    }
                    path.push(Segment::Value(at));
                    self.node(member, path, false);
                    path.pop();
                }
                self.closing(closing, &mut 0, None);
                self.token(end, "}");
            }
            Syntax::Map(entries) => {
                self.token(start, "{");
                for (at, (name, value)) in entries.iter().enumerate() {
                    path.push(Segment::Key(at));
                    self.node(name, path, true);
                    path.pop();
                    path.push(Segment::Value(at));
                    self.node(value, path, false);
                    path.pop();
                }
                self.closing(closing, &mut 0, None);
                self.token(end, "}");
            }
            atom => {
                let spelled = note
                    .and_then(|note| note.spelling.clone())
                    .unwrap_or_else(|| atom.spelled(key));
                self.token(start, &spelled);
            }
        }
        if let Some(comment) = note.and_then(|note| note.after.as_ref()) {
            self.comment(comment);
        }
    }

    /// The relations of `said` from `next` on that `note` says stand
    /// before `to`, or all that are left when there is no `to`.
    fn said(
        &mut self,
        said: &[Said],
        note: Option<&Note>,
        next: &mut usize,
        to: Option<Point>,
        path: &mut Path,
    ) {
        while let Some(relation) = said.get(*next) {
            let at = note.and_then(|note| note.said.get(*next)).copied();
            if to.is_some_and(|to| at.is_none_or(|at| at >= to)) {
                return;
            }
            for (of, value) in relation.values.iter().enumerate() {
                path.push(Segment::Said(*next, of));
                if of == 0 {
                    if let (Some(at), Some(note)) = (at, self.written.note(path)) {
                        for comment in note.comments.iter().filter(|comment| comment.at < at) {
                            self.comment(comment);
                        }
                    }
                    self.token(at, &format!("@{}", relation.key));
                } else if self.written.note(path).is_none() {
                    // No place is known for the comma, so it stands
                    // against the value before it.
                    self.text.push(',');
                    self.here.column += 1;
                }
                self.part(value, path, false, at.filter(|_| of == 0));
                path.pop();
            }
            *next += 1;
        }
    }

    /// A key of a call's struct, after the comments of what is under it that
    /// stand above the key. What is under it writes the rest of them.
    fn keyed(&mut self, name: &str, at: Option<Point>, path: &Path) {
        if let (Some(at), Some(note)) = (at, self.written.note(path)) {
            for comment in note.comments.iter().filter(|comment| comment.at < at) {
                self.comment(comment);
            }
        }
        self.token(at, &format!(":{name}"));
    }
}
