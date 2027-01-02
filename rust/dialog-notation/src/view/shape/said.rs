//! A shape's edits written down in the change notation
//! (`design/views/differential-subscriptions.md`, "The change notation"):
//! `set`, `add`, `remove` and `move` over key paths. A path is a field
//! step, `:title`, a static position in a tuple, its index with the tag
//! at 0, and, for a row of a repeat, `(... KEY)` after the step that
//! names the repeat's slot. The notation is for tests, logs and a
//! person; hosts take [`Edit`]s.
//!
//! The root row is the subject's, and its key is not written: a path
//! starts at the root's fields.

use super::{Part, Shape, Shaped};
use crate::syntax::Syntax;
use crate::view::mount::{Edit, Holes, Path, RowKey};

impl Shaped {
    /// `edit` in the change notation: one form, but for a set of several
    /// holes, which is one `set` each, in the order the row shows them.
    pub fn said(&self, edit: &Edit) -> Vec<String> {
        // The root, whose key is not written, is added as its holes set.
        let set = match edit {
            Edit::Set { path, holes } => Some((path, holes)),
            Edit::Insert { path, holes, .. } if path.len() == 1 => Some((path, holes)),
            _ => None,
        };
        if let Some((path, holes)) = set {
            let row = self.path(path);
            let mut said = Vec::new();
            for (name, step) in self.holes_of(self.part_at(path)) {
                if let Some(value) = holes.get(&name) {
                    said.push(format!(
                        "(set {} {})",
                        joined(&row, &step),
                        match gathered_by(&self.parts, &name) {
                            Some(gather) => super::as_gathered(gather, value.as_ref()).to_string(),
                            None => constant(value.as_ref()),
                        }
                    ));
                }
            }
            return said;
        }
        match edit {
            Edit::Set { .. } => Vec::new(),
            Edit::Insert { path, after, holes } => vec![format!(
                "(add {} {} :after {})",
                bracketed(&self.path(path)),
                self.row_value(&self.parts[self.part_at(path)].row, holes),
                key(after.as_ref())
            )],
            Edit::Remove { path } => vec![format!("(remove {})", bracketed(&self.path(path)))],
            Edit::Move { from, to, after } if from == to => vec![format!(
                "(move {} :after {})",
                bracketed(&self.path(from)),
                key(after.as_ref())
            )],
            Edit::Move { from, to, after } => vec![format!(
                "(move {} {} :after {})",
                bracketed(&self.path(from)),
                bracketed(&self.path(to)),
                key(after.as_ref())
            )],
        }
    }

    /// The part the last step of `path` is a row of.
    fn part_at(&self, path: &Path) -> usize {
        match path.split_last() {
            Some((step, _)) => self.chains[step.chain].1[path.len() - 1],
            None => 0,
        }
    }

    /// The steps of `path`, the root's key left out.
    fn path(&self, path: &Path) -> Vec<String> {
        let mut said = Vec::new();
        for (depth, step) in path.iter().enumerate().skip(1) {
            let part = self.chains[step.chain].1[depth];
            let parent = self.parts[part].parent.unwrap_or(0);
            said.extend(slot(&self.parts[parent].row, part).unwrap_or_default());
            said.push(format!("(... {})", row_key(&step.key)));
        }
        said
    }

    /// Each hole `part`'s row shows, outside the repeats in it, with the
    /// steps to it from the row, in the order the row writes them.
    fn holes_of(&self, part: usize) -> Vec<(String, Vec<String>)> {
        let mut found = Vec::new();
        holes(
            &self.parts[part].row,
            &self.parts,
            &mut Vec::new(),
            &mut found,
        );
        found
    }

    /// The value a new row of a part whose row is `shape` holds, written
    /// with its holes put in and its repeats, which its own rows fill,
    /// left out.
    fn row_value(&self, shape: &Shape, holes: &Holes) -> String {
        filled(shape, &self.parts, holes).map_or("_".into(), |value| value.to_string())
    }
}

/// The steps from `shape` to the repeat of `part` in it.
fn slot(shape: &Shape, part: usize) -> Option<Vec<String>> {
    match shape {
        Shape::Repeat(at) if *at == part => Some(Vec::new()),
        Shape::Record(entries) => entries.iter().find_map(|(field, value)| {
            let mut steps = vec![field_step(field)];
            steps.extend(slot(value, part)?);
            Some(steps)
        }),
        Shape::Tuple(items) => items.iter().enumerate().find_map(|(at, item)| match item {
            Shape::Repeat(repeat) if *repeat == part => Some(vec![at.to_string()]),
            _ => {
                let mut steps = vec![at.to_string()];
                steps.extend(slot(item, part)?);
                Some(steps)
            }
        }),
        Shape::Apply(_, items, terms) => items
            .iter()
            .enumerate()
            .find_map(|(at, item)| {
                let mut steps = vec![(at + 1).to_string()];
                steps.extend(slot(item, part)?);
                Some(steps)
            })
            .or_else(|| {
                terms.iter().find_map(|(term, value)| {
                    let mut steps = vec![format!("{term}:")];
                    steps.extend(slot(value, part)?);
                    Some(steps)
                })
            }),
        _ => None,
    }
}

/// Each hole of `shape` outside its repeats, with the steps to it, into
/// `found`, the first place it stands.
fn holes(
    shape: &Shape,
    parts: &[Part],
    at: &mut Vec<String>,
    found: &mut Vec<(String, Vec<String>)>,
) {
    let mut within = |step: String, shape: &Shape, found: &mut Vec<_>| {
        at.push(step);
        holes(shape, parts, at, found);
        at.pop();
    };
    match shape {
        Shape::Gathered(part) => {
            if let Some(name) = gathered_hole(parts, *part) {
                found.push((name, at.clone()));
            }
        }
        Shape::Hole(name) if !found.iter().any(|(held, _)| held == name) => {
            found.push((name.clone(), at.clone()));
        }
        Shape::Record(entries) => {
            for (field, value) in entries {
                within(field_step(field), value, found);
            }
        }
        Shape::Tuple(items) => {
            for (index, item) in items.iter().enumerate() {
                within(index.to_string(), item, found);
            }
        }
        // The mark is no step: what it holds stands where it does.
        Shape::Apply(..) if let Some(held) = super::optional(shape) => {
            holes(held, parts, at, found);
        }
        Shape::Apply(_, items, terms) => {
            for (index, item) in items.iter().enumerate() {
                within((index + 1).to_string(), item, found);
            }
            for (term, value) in terms {
                within(format!("{term}:"), value, found);
            }
        }
        _ => {}
    }
}

/// `shape` with its holes put in from `holes`, a repeat in it left out:
/// a field whose value is one dropped, and one in a tuple spliced as no
/// item. `None` for a repeat alone.
fn filled(shape: &Shape, parts: &[Part], holes: &Holes) -> Option<Syntax> {
    let filled = |shape: &Shape, holes: &Holes| filled(shape, parts, holes);
    match shape {
        Shape::Gathered(part) => Some(
            gathered_hole(parts, *part)
                .and_then(|name| holes.get(&name).cloned().flatten())
                .map_or(Syntax::Blank, Syntax::Constant),
        ),
        Shape::Literal(literal) => Some(literal.clone()),
        Shape::Hole(name) => Some(
            holes
                .get(name)
                .cloned()
                .flatten()
                .map_or(Syntax::Blank, Syntax::Constant),
        ),
        Shape::Record(entries) => Some(Syntax::Map(
            entries
                .iter()
                .filter_map(|(field, value)| Some((field.clone(), filled(value, holes)?)))
                .collect(),
        )),
        Shape::Tuple(items) => Some(Syntax::Tuple(
            items
                .iter()
                .filter_map(|item| filled(item, holes))
                .collect(),
        )),
        Shape::Apply(operator, items, terms) => Some(Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items: items
                    .iter()
                    .filter_map(|item| filled(item, holes))
                    .collect(),
                terms: terms
                    .iter()
                    .filter_map(|(term, value)| Some((term.clone(), filled(value, holes)?)))
                    .collect(),
            },
        )),
        Shape::Repeat(_) => None,
    }
}

/// What the hole `name` gathers, where it is a hole of what a row gathers.
fn gathered_by(parts: &[Part], name: &str) -> Option<super::spread::Gather> {
    parts
        .iter()
        .find_map(|part| match (part.gather, &part.row) {
            (Some(gather), Shape::Hole(of)) if gather.hole(of) == name => Some(gather),
            _ => None,
        })
}

/// The hole of the row above that holds what `part` gathers.
fn gathered_hole(parts: &[Part], part: usize) -> Option<String> {
    let part = parts.get(part)?;
    match (part.gather, &part.row) {
        (Some(gather), Shape::Hole(of)) => Some(gather.hole(of)),
        _ => None,
    }
}

/// A record's field as a step, a keyword, `:title`.
fn field_step(field: &Syntax) -> String {
    let said = field.to_string();
    match said.starts_with(':') {
        true => said,
        false => format!(":{said}"),
    }
}

/// A row's key as the notation writes it: its one value, or a vector of
/// its values.
fn row_key(key: &RowKey) -> String {
    match key.values() {
        [(_, value)] => constant(value.as_ref()),
        values => format!(
            "[{}]",
            values
                .iter()
                .map(|(_, value)| constant(value.as_ref()))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// The sibling a row follows, or `nil` for first.
fn key(after: Option<&RowKey>) -> String {
    after.map_or("nil".into(), row_key)
}

/// A value as the notation writes it, `_` for none.
fn constant(value: Option<&dialog_corpus::Value>) -> String {
    value.map_or("_".into(), |value| {
        Syntax::Constant(value.clone()).to_string()
    })
}

/// `steps` as a path, `[:lists (... l:1) :name]`.
fn bracketed(steps: &[String]) -> String {
    format!("[{}]", steps.join(" "))
}

/// The path of `row` and the steps after it.
fn joined(row: &[String], steps: &[String]) -> String {
    let mut all = row.to_vec();
    all.extend(steps.iter().cloned());
    bracketed(&all)
}
