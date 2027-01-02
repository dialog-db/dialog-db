//! The arguments of a formula as they are written, and by the engine's cells.
//!
//! Every form of the notation holds them as written, `[?a ?b]` or `{:value ?a
//! :default ?b}`. They go by the cells only in the application a premise is
//! compiled through ([`super::compile::engine_premise`]) and in the engine's
//! JSON ([`super::engine`]). Which is which is the engine's to say
//! ([`dialog_query::formula::arguments`]).

use dialog_corpus::Value;
use dialog_query::formula::arguments::{Arguments, arguments};
use dialog_query::formula::name::engine;

use crate::Error;
use crate::syntax::Syntax;

use super::primitive::{CONSTRAINTS, Selector};
use super::{apply_parts, member, member_key};

/// What `input` gives the formula `name`, each by its cell. `None` where the
/// arguments of the formula have the names of their cells, or it takes one.
/// `tree` is the premise, for the refusal of anything else.
pub(crate) fn in_cells(
    tree: &Syntax,
    input: &Syntax,
    name: &str,
) -> Result<Option<[(&'static str, Syntax); 2]>, Error> {
    let Some(written) = arguments(name) else {
        return Ok(None);
    };
    let [one, two] = written.cells();
    given(&written, input)
        .map(|[first, second]| Some([(one, first), (two, second)]))
        .ok_or_else(|| refused(&written, tree, input, name))
}

/// The items of the list `input` that the formula `name` takes its arguments
/// in.
pub(crate) fn items(name: &str, input: &Syntax) -> Option<[Syntax; 2]> {
    let written = arguments(name).filter(|written| matches!(written, Arguments::Listed(_)))?;
    given(&written, input)
}

/// The two that `input` is, where it is written as `written` says.
fn given(written: &Arguments, input: &Syntax) -> Option<[Syntax; 2]> {
    let items: Vec<Syntax> = match (written, input) {
        (Arguments::Listed(_), Syntax::Tuple(items)) => items.clone(),
        (Arguments::Listed(_), Syntax::Constant(Value::Composite(held))) if held.is_tuple() => {
            held.items().map(Syntax::Constant).collect()
        }
        (Arguments::Named(names), Syntax::Map(entries)) if entries.len() == names.len() => names
            .iter()
            .filter_map(|(name, _)| part(entries, name).cloned())
            .collect(),
        _ => return None,
    };
    let items: [Syntax; 2] = items.try_into().ok()?;
    let spread = |item: &Syntax| crate::pattern::rest_of(item).is_some();
    (!items.iter().any(spread)).then_some(items)
}

fn part<'a>(entries: &'a [(Syntax, Syntax)], name: &str) -> Option<&'a Syntax> {
    let mut entries = entries.iter();
    entries.find_map(|(key, held)| (member(key) == Some(name)).then_some(held))
}

/// The refusal of `input`, with the line to write in its place where it is
/// told: a record by the names the arguments had before is.
fn refused(written: &Arguments, tree: &Syntax, input: &Syntax, name: &str) -> Error {
    let takes = written.spelled("?a", "?b");
    let before = match input {
        Syntax::Map(entries) if entries.len() == 2 => {
            let held = written.cells().map(|cell| part(entries, cell));
            match held {
                [Some(first), Some(second)] => Some([first.clone(), second.clone()]),
                _ => None,
            }
        }
        _ => None,
    };
    let output = super::formula_parts(tree).map_or(Syntax::Blank, |(_, _, output)| output.clone());
    Error::Refused(match before {
        Some(parts) => format!(
            "{tree}: `{name}` takes {takes}, so write `{}`",
            apply_parts(as_written(written, parts), name, output)
        ),
        None => match written {
            Arguments::Listed(_) => {
                format!("{tree}: `{name}` takes two values, in a list, `({takes} {name} {output})`")
            }
            Arguments::Named(_) => {
                format!("{tree}: `{name}` takes two values, `({takes} {name} {output})`")
            }
        },
    })
}

/// The two arguments `parts` as `written` says they are.
fn as_written(written: &Arguments, parts: [Syntax; 2]) -> Syntax {
    match written {
        Arguments::Listed(_) => Syntax::Tuple(parts.into()),
        Arguments::Named(names) => Syntax::Map(
            names
                .iter()
                .zip(parts)
                .map(|((name, _), part)| (member_key(name), part))
                .collect(),
        ),
    }
}

/// The input of the formula `name` as it is written, of what each of the
/// engine's cells holds. `None` where the arguments have the names of their
/// cells.
pub(crate) fn of_cells(name: &str, mut cell: impl FnMut(&str) -> Option<Syntax>) -> Option<Syntax> {
    let written = arguments(name)?;
    let [one, two] = written.cells();
    Some(as_written(&written, [cell(one)?, cell(two)?]))
}

/// Whether a list before `name` is what a formula is given: one of two
/// arguments, also where it takes them by name and is refused the list, or one
/// there is none of, a name mistyped or a newer release's.
pub(crate) fn takes_list(name: &str) -> bool {
    let known = || {
        engine(name).is_some()
            || CONSTRAINTS.contains(&name)
            || Selector::of(name).is_some()
            || crate::compile::cells(name).is_some()
            || crate::supplied::NAMES.contains(&name)
            || name == "count"
    };
    arguments(name).is_some() || !known()
}

/// Whether the formula `name` takes its arguments in a list.
pub(crate) fn listed(name: &str) -> bool {
    matches!(arguments(name), Some(Arguments::Listed(_)))
}

/// What an author calls the argument of `name` that the engine holds in
/// `cell`.
pub(crate) fn called(name: &str, cell: &str) -> String {
    match arguments(name) {
        Some(Arguments::Listed([one, _])) => match cell == one {
            true => "its first value".to_string(),
            false => "its second value".to_string(),
        },
        Some(written) => format!("`:{}`", written.name(cell).unwrap_or(cell)),
        None => format!("`:{cell}`"),
    }
}
