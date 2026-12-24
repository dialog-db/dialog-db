//! The parts of a set pattern, and which of them a member is in.
//!
//! A set pattern parts a set: a member written alone holds exactly one
//! member of the set, `... pattern` every member that fits it, and a
//! member is in one part only, the most specific it fits, decided from
//! the left. Which of two patterns is the more specific, which two are
//! refused, and the order the parts are tried in are the engine's
//! ([`dialog_query::SetPattern`]): a pattern over forms is written here
//! as the engine's pattern of the same shape ([`Shape`]), and the
//! engine is asked.
//!
//! Where a pattern over forms says something the engine's patterns do
//! not (a call written as a struct of field names, a run of keyword
//! pairs, a part that also matches a key left out), that part is
//! written twice, as what takes anything and as what takes nothing
//! else, and the engine is asked of both. Where the two answers agree
//! the part had no say in it; where they differ, how the patterns are
//! written does not tell, and the set pattern is refused for that.

use dialog_query::{
    ListPattern, MapPattern, Pattern, SetPart, SetPattern, SetPatternError, Term, Unordered, Why,
};

use super::{dots, field_name, rank, rest_of, unsaid};
use crate::syntax::Syntax;
use dialog_corpus::Value;

/// One part of a set pattern: the pattern of the members it holds, and
/// whether it holds every one that fits (`... pattern`) or exactly one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Part<'p> {
    /// The pattern of the members the part holds.
    pub pattern: &'p Syntax,
    /// Whether the part was written after `...`.
    pub run: bool,
}

/// A part as it is written.
fn written(part: &Part<'_>) -> String {
    match part.run {
        true => format!("... {}", part.pattern),
        false => part.pattern.to_string(),
    }
}

/// The parts of the set pattern whose members are `wanted`, in the
/// order a member is put: each member of a set is in the first of them
/// it fits. Refused where two parts can hold one member and neither is
/// the more specific.
///
/// The order is the same in whatever order the members are written:
/// they are ranked first, as the members of a stored set are.
pub(crate) fn parts<'p>(wanted: &[&'p Syntax]) -> Result<Vec<Part<'p>>, SetPatternError> {
    let mut parts: Vec<Part<'p>> = wanted
        .iter()
        .map(|member| match rest_of(member) {
            Some(repeated) => Part {
                pattern: repeated,
                run: true,
            },
            None => Part {
                pattern: member,
                run: false,
            },
        })
        .collect();
    if parts.len() < 2 {
        return Ok(parts);
    }
    parts.sort_by_cached_key(|part| (rank(part.pattern), part.run));
    let shaped = |anything: bool| -> (Vec<SetPart>, usize) {
        let mut shape = Shape {
            anything,
            untold: 0,
            blanks: 0,
        };
        let shaped = parts
            .iter()
            .map(|part| {
                // A part that is more than a variable is written as one
                // that is, whatever of it the engine's patterns do not
                // say: a variable is less specific than any of them.
                let pattern = match part.pattern {
                    Syntax::Variable(_) | Syntax::Blank => shape.of(part.pattern),
                    written => Shape::tagged("part", [shape.of(written)]),
                };
                match part.run {
                    true => SetPart::run(pattern),
                    false => SetPart::one(pattern),
                }
            })
            .collect();
        (shaped, shape.untold)
    };
    let refused = |unordered: Unordered| {
        unordered.said_of(
            written(&parts[unordered.first]),
            written(&parts[unordered.second]),
        )
    };
    let (open, untold) = shaped(true);
    if untold > 0 {
        // A part the engine's patterns do not say had a say where the
        // two ways of writing it are told differently.
        let (shut, _) = shaped(false);
        for first in 0..parts.len() {
            for second in first + 1..parts.len() {
                let told = open[first].pattern().specificity(open[second].pattern());
                if told != shut[first].pattern().specificity(shut[second].pattern()) {
                    return Err(refused(Unordered {
                        why: Why::CannotTell,
                        first,
                        second,
                    }));
                }
            }
        }
    }
    let order = SetPattern::order(&open).map_err(refused)?;
    Ok(order.into_iter().map(|at| parts[at]).collect())
}

/// Refuse `pattern` where a set pattern in it, at any depth, is one
/// [`parts`] refuses: what a rule is checked by where it is defined.
pub(crate) fn check(pattern: &Syntax) -> Result<(), SetPatternError> {
    match pattern {
        Syntax::Application(operator, operand) => {
            check(operator)?;
            operand
                .items
                .iter()
                .chain(operand.terms.values())
                .try_for_each(check)
        }
        Syntax::Map(entries) if crate::select::is_set(pattern) => {
            if crate::select::is_empty_set(pattern) {
                return Ok(());
            }
            let members: Vec<&Syntax> = entries.iter().map(|(_, member)| member).collect();
            parts(&members)?;
            members.into_iter().try_for_each(check)
        }
        Syntax::Map(entries) => entries.iter().try_for_each(|(key, value)| {
            check(key)?;
            check(value)
        }),
        Syntax::Tuple(items) => items.iter().try_for_each(check),
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => Ok(()),
    }
}

/// Whether a part of a pattern also matches where the tree leaves it
/// out ([`super::absent`]): a part of variables, or a list or a set that
/// is one run alone, `#{... ?members}`. A set of several runs says what
/// kinds of member a set holds, and is said of a set that is there.
pub(super) fn may_be_absent(pattern: &Syntax) -> bool {
    if unsaid(pattern) {
        return true;
    }
    match pattern {
        Syntax::Tuple(items) => matches!(items.as_slice(), [only] if rest_of(only).is_some()),
        Syntax::Map(entries) if crate::select::is_set(pattern) => {
            matches!(entries.as_slice(), [(_, only)] if rest_of(only).is_some())
        }
        _ => false,
    }
}

/// A pattern over forms written as the engine's pattern of the same
/// shape, for the engine to tell two of them apart. Nothing is matched
/// by it: the matcher matches forms.
///
/// | pattern | written as |
/// |---|---|
/// | `?name`, `_` | a variable, a blank |
/// | a constant, a name | the constant its node is |
/// | `[a b ... c d]` | `["[", [a, b, ...c, d]]` |
/// | `(operator a b name: c)` | `["(", operator, [a, b], {name: c}]` |
/// | `{:key a ... _}` | `["{", {key: a, ..._}]` |
/// | `#{a ... b}` | `["#{", #{a, ...b}]` |
///
/// A list written with brackets and a call written with parentheses are
/// two kinds, so one never holds what fits the other.
struct Shape {
    /// Whether a part the engine's patterns do not say is written as
    /// what takes anything, a blank, or as what takes nothing else, a
    /// constant no form is.
    anything: bool,
    /// How many such parts were written.
    untold: usize,
    /// How many blanks were written as members that may be absent,
    /// each a variable of its own.
    blanks: usize,
}

impl Shape {
    fn constant(text: impl Into<String>) -> Pattern {
        Pattern::Term(Term::Constant(Value::String(text.into())))
    }

    /// A part the engine's patterns do not say.
    fn untold(&mut self) -> Pattern {
        self.untold += 1;
        match self.anything {
            true => Pattern::Term(Term::blank()),
            false => Self::constant(format!("\u{0}{}", self.untold)),
        }
    }

    fn tagged(tag: &str, parts: impl IntoIterator<Item = Pattern>) -> Pattern {
        Pattern::list(
            std::iter::once(Self::constant(tag))
                .chain(parts)
                .collect::<Vec<_>>(),
        )
    }

    fn of(&mut self, pattern: &Syntax) -> Pattern {
        match pattern {
            Syntax::Variable(name) => Pattern::Term(Term::var(name.as_str())),
            Syntax::Blank => Pattern::Term(Term::blank()),
            Syntax::Constant(_) | Syntax::Reference(_) => match pattern.value() {
                Ok(value) => Pattern::Term(Term::Constant(value)),
                Err(_) => self.untold(),
            },
            Syntax::Tuple(items) => {
                let items = self.sequence(items);
                Self::tagged("[", [items])
            }
            Syntax::Map(entries) if crate::select::is_set(pattern) => {
                if crate::select::is_empty_set(pattern) {
                    return match Pattern::set([]) {
                        Ok(empty) => Self::tagged("#{", [empty]),
                        Err(_) => self.untold(),
                    };
                }
                let parts: Vec<SetPart> = entries
                    .iter()
                    .map(|(_, member)| match rest_of(member) {
                        Some(repeated) => SetPart::run(self.of(repeated)),
                        None => SetPart::one(self.of(member)),
                    })
                    .collect();
                match Pattern::set(parts) {
                    Ok(set) => Self::tagged("#{", [set]),
                    // Refused where it is checked itself.
                    Err(_) => self.untold(),
                }
            }
            Syntax::Map(entries) => {
                // An entry, `{?key ?value}`, takes the one entry of a
                // map whatever its key.
                if matches!(entries.as_slice(), [(Syntax::Variable(_), _)]) {
                    return self.untold();
                }
                let open = entries.iter().any(|(key, _)| dots(key));
                let named = entries
                    .iter()
                    .filter(|(key, _)| !dots(key))
                    .map(|(key, value)| match key {
                        // A key written out, under the text it is
                        // written as: the engine's map is keyed by text.
                        Syntax::Constant(_) | Syntax::Reference(_) => {
                            Some((Value::String(key.to_string()), value))
                        }
                        _ => None,
                    });
                match named
                    .collect::<Option<Vec<_>>>()
                    .and_then(|named| self.keyed(named, open))
                {
                    Some(map) => Self::tagged("{", [map]),
                    None => self.untold(),
                }
            }
            Syntax::Application(operator, operand) => {
                let operator = self.of(operator);
                // A call of one struct of field names takes a call's
                // named parts as well as its one part.
                if is_struct_call(pattern) {
                    let untold = self.untold();
                    return Self::tagged("(", [operator, untold]);
                }
                let items = self.sequence(&operand.items);
                // The first rest that is a variable or `_` takes the
                // named parts the pattern does not name.
                let open = operand
                    .items
                    .iter()
                    .filter_map(rest_of)
                    .any(|rest| matches!(rest, Syntax::Variable(_) | Syntax::Blank));
                let named = operand
                    .terms
                    .iter()
                    .map(|(label, value)| (Value::String(label.clone()), value))
                    .collect();
                let named = match self.keyed(named, open) {
                    Some(named) => named,
                    None => self.untold(),
                };
                Self::tagged("(", [operator, items, named])
            }
        }
    }

    /// A run of parts: the parts before `... form`, what each part it
    /// takes matches, and the parts after.
    fn sequence(&mut self, items: &[Syntax]) -> Pattern {
        let rests = items.iter().filter(|item| rest_of(item).is_some()).count();
        if rests == 0 {
            return Pattern::list(items.iter().map(|item| self.of(item)).collect::<Vec<_>>());
        }
        let at = items
            .iter()
            .position(|item| rest_of(item).is_some())
            .unwrap_or_default();
        let Some(repeated) = rest_of(&items[at]) else {
            return self.untold();
        };
        // More than one rest, and a run of keyword pairs, `... {?key
        // ?value}`, which takes two parts at a time.
        if rests > 1 || is_entry(repeated) {
            return self.untold();
        }
        let before: Vec<Pattern> = items[..at].iter().map(|item| self.of(item)).collect();
        let each = self.of(repeated);
        let after: Vec<Pattern> = items[at + 1..].iter().map(|item| self.of(item)).collect();
        Pattern::List(ListPattern::new(before).with_each(each).with_after(after))
    }

    /// The named parts of a call, or the entries of a map: each key
    /// with what it holds, where a part of variables is a member that
    /// may be absent. `None` where a part may be absent and is more
    /// than a variable, which no pattern of the engine says.
    fn keyed(&mut self, named: Vec<(Value, &Syntax)>, open: bool) -> Option<Pattern> {
        let mut entries = Vec::with_capacity(named.len());
        for (key, value) in named {
            let value = match value {
                Syntax::Variable(name) => optional(name),
                Syntax::Blank => {
                    self.blanks += 1;
                    optional(&format!("\u{0}{}", self.blanks))
                }
                value if may_be_absent(value) => return None,
                value => self.of(value),
            };
            entries.push((key, value));
        }
        let map = MapPattern::new(entries).ok()?;
        Some(Pattern::Map(match open {
            true => map.with_rest(Term::blank()),
            false => map,
        }))
    }
}

/// A member of a map that may be absent, under `name`.
fn optional(name: &str) -> Pattern {
    Pattern::Term(Term::<Option<String>>::var(name).into())
}

/// Whether `repeated` is an entry, a map of one key and its value:
/// what a run of keyword pairs repeats ([`super::entry`]).
fn is_entry(repeated: &Syntax) -> bool {
    match repeated {
        Syntax::Map(entries) if !crate::select::is_set(repeated) => {
            matches!(entries.as_slice(), [(key, _)] if !dots(key))
        }
        _ => false,
    }
}

/// Whether `pattern` is a call of one struct of field names
/// ([`super::struct_call`]).
fn is_struct_call(pattern: &Syntax) -> bool {
    let Syntax::Application(_, operand) = pattern else {
        return false;
    };
    let ([fields @ Syntax::Map(entries)], true) =
        (operand.items.as_slice(), operand.terms.is_empty())
    else {
        return false;
    };
    !crate::select::is_set(fields)
        && entries
            .iter()
            .all(|(key, _)| field_name(key).is_some_and(|name| !name.is_empty()))
}
