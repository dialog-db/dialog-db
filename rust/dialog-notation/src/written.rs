//! What was written, beside what was said.
//!
//! A syntax tree says what a text means and nothing of how it was
//! written: the fields of the struct a call is applied to are kept by name, a
//! number is its value, and where anything stood is gone. [`Written`]
//! is the mapping that holds what the tree left out, a node at a time:
//!
//! | left out | held as |
//! |---|---|
//! | the order the parts were written in, and `:of` written or not | the [`Slot`]s of the node |
//! | a token spelled another way than a printer would spell it | the spelling |
//! | where the node is | its [`Span`] |
//! | a comment | its text, on the node it is about: the one that ends just before it on its line, and otherwise the one below it |
//!
//! It does not hold the text. The space between two tokens is not kept
//! either: it is what lies between where one ends and the next starts.
//! [`print`](crate::print()) takes a tree and its mapping back to the
//! text.

use std::collections::{BTreeMap, BTreeSet};

/// A place in a text: a line and a column in it, both from zero, the
/// column counted in characters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Point {
    /// The line.
    pub line: u32,
    /// The column.
    pub column: u32,
}

impl Point {
    /// The place `columns` before this one, on the same line.
    pub fn back(self, columns: u32) -> Point {
        Point {
            line: self.line,
            column: self.column.saturating_sub(columns),
        }
    }
}

/// Where a node is: from its first character to just past its last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Span {
    /// Its first character.
    pub start: Point,
    /// Just past its last.
    pub end: Point,
}

impl Span {
    /// The exact text of this span in the document it was read from.
    pub fn text(self, source: &str) -> Option<&str> {
        fn offset(source: &str, point: Point) -> Option<usize> {
            let mut lines = source.split('\n');
            let mut start = 0;
            for _ in 0..point.line {
                start += lines.next()?.len() + 1;
            }
            let line = lines.next()?;
            let end = line
                .char_indices()
                .map(|(i, _)| i)
                .chain([line.len()])
                .nth(point.column as usize)?;
            Some(start + end)
        }
        source.get(offset(source, self.start)?..offset(source, self.end)?)
    }
}

/// A comment: `; text`, to the end of its line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Comment {
    /// The comment as written, its `;` included.
    pub text: String,
    /// Where its `;` is.
    pub at: Point,
}

impl Comment {
    /// What the comment says: its text without the `;` and the space
    /// around it.
    pub fn said(&self) -> &str {
        self.text.trim_start_matches(';').trim()
    }
}

/// What `comments`, the lines of comment about a node, say as its
/// description: kept as written, as rustdoc keeps a `///` comment (the
/// maintainer, 2026-11-30). Each comment line gives one line: its marker,
/// the `;` that begin it, and at most one space after them are taken off,
/// and the rest is kept exactly, further indentation included, so an
/// indented code block or a nested list survives. The lines are joined by
/// line breaks; an empty comment line is an empty line. Empty lines
/// before the first line said and after the last are dropped. The text is
/// Markdown where it is shown. None when nothing is said.
pub fn description<'c>(comments: impl IntoIterator<Item = &'c Comment>) -> Option<String> {
    let lines: Vec<&str> = comments
        .into_iter()
        .map(|comment| {
            let text = comment.text.trim_start_matches(';');
            text.strip_prefix(' ').unwrap_or(text)
        })
        .collect();
    let said = |line: &&str| !line.trim().is_empty();
    let first = lines.iter().position(said)?;
    let last = lines.iter().rposition(said)?;
    Some(lines[first..=last].join("\n"))
}

/// One segment of the way from a node to a node inside it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Segment {
    /// A part of an application by its place, a member of a tuple, or
    /// a tree of a document, by its place.
    Item(usize),
    /// The operator of an application.
    Operator,
    /// A field of the struct an application is applied to alone.
    Term(String),
    /// The key of an entry of a struct.
    Key(usize),
    /// The value of an entry of a struct.
    Value(usize),
    /// A value of a relation said of an application: which relation, and
    /// which of its values.
    Said(usize, usize),
}

/// The way from a document to a node in it.
pub type Path = Vec<Segment>;

/// One part of an application as it was written, in its place among the
/// others.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Slot {
    /// A part, or what the struct a call is applied to holds under `:of`.
    Item {
        /// Which of the parts.
        at: usize,
        /// Where `:of` is, when it was written.
        of: Option<Point>,
    },
    /// A field of the struct a call is applied to alone.
    Term {
        /// Its name.
        name: String,
        /// Where its key is.
        at: Point,
    },
}

/// The braces and comments of a record used as a call's argument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordArgument {
    /// The opening and closing braces.
    pub span: Span,
    /// Comments before the opening brace.
    pub comments: Vec<Comment>,
    /// Comments before the closing brace.
    pub closing: Vec<Comment>,
    /// A comment after the closing brace.
    pub after: Option<Comment>,
}

impl Note {
    /// The name of the tag a call was written with, `shop/price` of
    /// `#shop/price 3`. `#[`, which opens a choice, is none.
    pub(crate) fn tag(&self) -> Option<&str> {
        self.spelling
            .as_deref()?
            .strip_prefix('#')
            .filter(|name| *name != "[")
    }
}

/// What a tree left out of one node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Note {
    /// Where the node is.
    pub span: Span,
    /// The token as written, where a printer would spell it otherwise:
    /// `007`, `1.50`, a text with `\n` in it.
    pub spelling: Option<String>,
    /// The parts of an application, in the order written.
    pub order: Vec<Slot>,
    /// The comments above the node, which are about it.
    pub comments: Vec<Comment>,
    /// The comment that ends the line the node ends on, right after
    /// it, which is about it too.
    pub after: Option<Comment>,
    /// The comments inside the node that no part is below: before its
    /// closing bracket, or before a `...`.
    pub closing: Vec<Comment>,
    /// The layout of the record when one record supplied the arguments.
    pub record: Option<Box<RecordArgument>>,
    /// Where each `@key` said of an application is, in the order written.
    pub said: Vec<Point>,
}

/// What the trees of a document left out of the text they were parsed
/// from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Written {
    /// A note a node, by the way to it.
    pub notes: BTreeMap<Path, Note>,
    /// The comments after the last tree.
    pub trailing: Vec<Comment>,
    /// Where the text ends.
    pub end: Point,
    /// Where each comma is: none is part of a tree.
    pub commas: BTreeSet<Point>,
    /// Where the form being made a tree was refused, while it is.
    pub(crate) refused: Option<Span>,
    /// Where the trees are those rules about syntax made of a text's, the
    /// place in the text of the form each was made of. Empty otherwise.
    pub(crate) made: Vec<usize>,
}

impl Written {
    /// The place in the text of the form that the tree at `at` was made of,
    /// its own where it is one of the text's.
    pub(crate) fn form_of(&self, at: usize) -> usize {
        self.made.get(at).copied().unwrap_or(at)
    }

    /// The note of the node at `path`.
    pub fn note(&self, path: &[Segment]) -> Option<&Note> {
        self.notes.get(path)
    }

    /// Where the node at `path` is.
    pub fn span(&self, path: &[Segment]) -> Option<Span> {
        self.note(path).map(|note| note.span)
    }

    /// The comments about the node at `path`: the lines of comment right
    /// above it, or above its field name, with no blank line between, and
    /// then the one that ends its line. A comment with a blank line
    /// under it is about no node: it is about the document, or the part
    /// of it that follows.
    pub fn comments(&self, path: &[Segment]) -> Vec<&Comment> {
        let Some(note) = self.note(path) else {
            return Vec::new();
        };
        // The line the node starts on, or its field name when that is
        // written on a line before it.
        let mut line = self.label(path).map_or(note.span.start.line, |label| {
            label.line.min(note.span.start.line)
        });
        let mut about = Vec::new();
        for comment in note.comments.iter().rev() {
            if comment.at.line + 1 == line {
                line = comment.at.line;
            } else if comment.at.line < line {
                break;
            }
            about.push(comment);
        }
        about.reverse();
        about.extend(&note.after);
        about
    }

    /// What this says of the forms rules about syntax made of a text's, each
    /// by the place of the form it was made of and whether it is that form:
    /// all of it for one that is, and for any other the comments about the
    /// form it was made of, which are about what it stands for.
    #[cfg(feature = "repository")]
    pub(crate) fn of_made(&self, made: &[(usize, bool)]) -> Written {
        let mut notes = BTreeMap::new();
        for (at, (from, as_written)) in made.iter().enumerate() {
            let from = vec![Segment::Item(*from)];
            let theirs = self.notes.range(from.clone()..);
            for (path, note) in theirs.take_while(|(path, _)| path.starts_with(&from)) {
                if !as_written && path.len() > 1 {
                    break;
                }
                let mut path = path.clone();
                path[0] = Segment::Item(at);
                notes.insert(path, note.clone());
            }
        }
        Written {
            notes,
            made: made.iter().map(|(from, _)| *from).collect(),
            ..Written::default()
        }
    }

    /// Where the field name of the node at `path` is, when it was written
    /// under one.
    fn label(&self, path: &[Segment]) -> Option<Point> {
        let (last, parent) = path.split_last()?;
        self.note(parent)?
            .order
            .iter()
            .find_map(|slot| match (slot, last) {
                (Slot::Term { name, at }, Segment::Term(named)) if name == named => Some(*at),
                (Slot::Item { at, of }, Segment::Item(item)) if at == item => *of,
                _ => None,
            })
    }
}
