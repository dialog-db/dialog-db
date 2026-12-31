//! What a row shows only where something else is there too.
//!
//! A set, `... (distinct ROW)`, holds two rows that show the same once, and an
//! element that is left out shows nothing. In
//!
//! ```clj
//! [:ul ... (distinct [:li ?title (option [:em ?note ?unit])])]
//! ```
//!
//! an item with a unit and no note shows its title alone, as one with neither
//! does. So the unit tells rows apart only where the note is there. The row is
//! told by the unit as it is seen, `?unit[seen1]`, which the premises
//! [`told_apart`] adds bind: the unit where the note is there too, and nothing
//! where it is not.
//!
//! ```clj
//! (?whole[seen1] = {:v0 (option ?note) :v1 (option ?unit)})
//! ({:of ?whole[seen1] :with ["v0" "v1"]} collection-whole ?drawn[seen1])
//! (?drawn[seen1] = {:v0 (option ?note[seen1]) :v1 (option ?unit[seen1])})
//! ```

use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Composite, Value};

use super::ShapeError;
use crate::phase::compile::engine_premise;
use crate::phase::primitive::Premise;
use crate::syntax::{Parameters, Syntax, tagged};

use super::{determined, first, is_each, names, spread};

/// A variable a row shows, and those that may be missing of what is left out
/// with it: it is seen where all of them are there.
struct Sight {
    name: String,
    needs: BTreeSet<String>,
}

/// The variables a row shows under one mark, or under marks that need the
/// same, which tell it from another only where all it `needs` is there.
struct Group {
    /// What it needs and what it shows, in the order the row writes them.
    holds: Vec<String>,
    needs: BTreeSet<String>,
    /// Of those, what the row is told by as it is seen.
    shows: Vec<String>,
}

/// What names a variable as it is seen: `x[seen1]`.
const SEEN: &str = "seen";

/// The variable that `name` is as it is seen, `x` of `x[seen1]`, and `name`
/// where it is none such.
pub(super) fn seen_of(name: &str) -> &str {
    let tagged = name
        .strip_suffix(']')
        .and_then(|name| name.rsplit_once('['));
    match tagged {
        Some((of, tag))
            if tag.strip_prefix(SEEN).is_some_and(|count| {
                !count.is_empty() && count.bytes().all(|digit| digit.is_ascii_digit())
            }) =>
        {
            of
        }
        _ => name,
    }
}

/// The variable of the first read of `name`, read again or not.
fn as_written(name: &str) -> String {
    first(name).unwrap_or_else(|| name.to_string())
}

/// `around`, and what may be missing of what `held`, all of a mark, needs.
fn within(
    held: &Syntax,
    around: &BTreeSet<String>,
    optional: &BTreeSet<String>,
) -> BTreeSet<String> {
    let needs = crate::view::markup::needs(held);
    let mut needs: BTreeSet<String> = needs.iter().map(|name| as_written(name)).gather();
    needs.retain(|name| optional.contains(name));
    needs.extend(around.iter().cloned());
    needs
}

/// The entries of a record in the order of their names, as they stand in the
/// form stored beside a rule.
fn sorted(entries: &[(Syntax, Syntax)]) -> Vec<&Syntax> {
    let mut entries: Vec<_> = entries
        .iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect();
    entries.arrange_by(|(one, _), (other, _)| one.cmp(other));
    entries.into_iter().map(|(_, value)| value).collect()
}

/// What `tree`, in a row, shows outside the repeats an author wrote in it.
fn sights(
    tree: &Syntax,
    around: &BTreeSet<String>,
    optional: &BTreeSet<String>,
    into: &mut Vec<Sight>,
) {
    let mut each = |parts: Vec<&Syntax>| {
        for part in parts {
            sights(part, around, optional, into);
        }
    };
    match tree {
        _ if let Some(held) = crate::phase::option(tree) => {
            sights(held, &within(held, around, optional), optional, into);
        }
        _ if spread::is_element(tree) => {
            if let Some((row, _)) = spread::parts(tree) {
                sights(row, &within(row, around, optional), optional, into);
            }
        }
        _ if spread::is_rows(tree) => {}
        Syntax::Variable(name) => into.push(Sight {
            name: as_written(name),
            needs: around.clone(),
        }),
        Syntax::Tuple(items) => each(items.iter().collect()),
        Syntax::Map(entries) => each(sorted(entries)),
        Syntax::Application(_, operand) => {
            each(operand.items.iter().chain(operand.terms.values()).collect());
        }
        _ => {}
    }
}

/// What tells rows from one another in one place of a value.
struct Rows<'r> {
    premises: &'r [Syntax],
    optional: &'r BTreeSet<String>,
}

impl Rows<'_> {
    /// Whether `name` is a value of a field of many that may be missing, which
    /// tells no row apart: its element is drawn once for each.
    fn alone(&self, name: &str) -> bool {
        self.optional.contains(name) && self.premises.iter().any(|premise| is_each(premise, name))
    }

    /// What `row` shows wherever it is there, and the groups of what it shows
    /// only where something else is, and that nothing it shows so, or that
    /// `told` around it, determines.
    fn of(&self, row: &Syntax, told: &BTreeSet<String>) -> (BTreeSet<String>, Vec<Group>) {
        let mut shown = Vec::new();
        sights(row, &BTreeSet::new(), self.optional, &mut shown);
        shown.retain(|sight| !sight.name.is_empty());
        let plain = |sight: &&Sight| sight.needs.iter().all(|need| *need == sight.name);
        let mut told = told.clone();
        told.extend(
            shown
                .iter()
                .filter(plain)
                .filter(|sight| !self.alone(&sight.name))
                .map(|sight| sight.name.clone()),
        );
        let known = determined(&told, self.premises);
        let mut groups: Vec<Group> = Vec::new();
        for sight in shown.iter().filter(|sight| !plain(sight)) {
            if known.contains(&sight.name) || self.alone(&sight.name) {
                continue;
            }
            let at = groups.iter().position(|group| group.needs == sight.needs);
            let at = at.unwrap_or_else(|| {
                groups.push(Group {
                    holds: Vec::new(),
                    needs: sight.needs.clone(),
                    shows: Vec::new(),
                });
                groups.len() - 1
            });
            if !groups[at].shows.contains(&sight.name) {
                groups[at].shows.push(sight.name.clone());
            }
        }
        for group in &mut groups {
            for sight in &shown {
                let name = &sight.name;
                if (group.needs.contains(name) || group.shows.contains(name))
                    && !group.holds.contains(name)
                {
                    group.holds.push(name.clone());
                }
            }
        }
        (told, groups)
    }

    /// `told`, and what the rows of the repeat `tree` are told by beside what
    /// they show.
    fn beside(tree: &Syntax, told: &BTreeSet<String>) -> BTreeSet<String> {
        let mut told = told.clone();
        told.extend(spread::placed(tree).iter().flat_map(names));
        if let Some((_, Some(key))) = spread::parts(tree) {
            told.insert(key.to_string());
        }
        told
    }
}

/// The row of `tree` where it is a set an author wrote.
fn set_of(tree: &Syntax) -> Option<&Syntax> {
    let (row, key) = spread::parts(tree)?;
    let written = !spread::is_element(tree) && spread::Gather::of(tree).is_none();
    (written && key.is_none()).then_some(row)
}

/// The variables that may be missing whose absence keeps from a set in `tree`
/// what else an element shows: a row has to read them to know what it shows.
/// `tree` is laid out with everything that may be left out taken.
pub(super) fn needed(
    tree: &Syntax,
    told: &BTreeSet<String>,
    premises: &[Syntax],
    optional: &BTreeSet<String>,
) -> BTreeSet<String> {
    let rows = Rows { premises, optional };
    let mut found = BTreeSet::new();
    let mut told = told.clone();
    if spread::is_rows(tree) && !spread::is_element(tree) {
        told = Rows::beside(tree, &told);
        let row = spread::parts(tree).map(|(row, _)| row);
        if let Some(row) = row {
            let (shown, groups) = rows.of(row, &told);
            told = shown;
            if set_of(tree).is_some() {
                found.extend(groups.into_iter().flat_map(|group| group.needs));
            }
        }
    }
    let mut each = |part: &Syntax| found.extend(needed(part, &told, premises, optional));
    match tree {
        Syntax::Tuple(items) => items.iter().for_each(&mut each),
        Syntax::Map(entries) => entries.iter().for_each(|(_, entry)| each(entry)),
        Syntax::Application(_, operand) => operand.items.iter().for_each(&mut each),
        _ => {}
    }
    found
}

/// The premises that bind what `value` is told apart by as it is seen, and
/// `value` with each set told by that: an element in a row says what it shows
/// as it is seen ([`spread::seen`]), and what a mark holds that is drawn as a
/// part of its row, `{:title (option ["by " ?who ?when])}`, is shown so.
pub(super) fn told_apart(
    value: &Syntax,
    told: &BTreeSet<String>,
    premises: &[Syntax],
    optional: &BTreeSet<String>,
) -> Result<(Syntax, Vec<Syntax>), ShapeError> {
    let mut telling = Telling {
        rows: Rows { premises, optional },
        made: Vec::new(),
        count: 0,
    };
    let value = telling.value(value, told)?;
    Ok((value, telling.made))
}

struct Telling<'r> {
    rows: Rows<'r>,
    /// The premises made.
    made: Vec<Syntax>,
    count: usize,
}

/// The variables of the groups of one row as they are seen, by what each
/// needs.
type Seen = Vec<(BTreeSet<String>, BTreeMap<String, Syntax>)>;

/// The variable of `name` as it is seen where `needs` are there.
fn as_seen<'s>(seen: &'s Seen, needs: &BTreeSet<String>, name: &str) -> Option<&'s Syntax> {
    let (_, names) = seen.iter().find(|(group, _)| group == needs)?;
    names.get(name)
}

impl Telling<'_> {
    fn value(&mut self, tree: &Syntax, told: &BTreeSet<String>) -> Result<Syntax, ShapeError> {
        if spread::is_rows(tree)
            && !spread::is_element(tree)
            && let Syntax::Application(operator, operand) = tree
            && let Some((row, _)) = spread::parts(tree)
        {
            let told = Rows::beside(tree, told);
            let (told, groups) = self.rows.of(row, &told);
            let row = match set_of(tree) {
                Some(row) if !groups.is_empty() => {
                    let mut seen = Seen::new();
                    for group in groups {
                        let names = self.group(&group)?;
                        seen.push((group.needs, names));
                    }
                    self.row(row, &BTreeSet::new(), false, &seen, &mut Vec::new())
                }
                _ => row.clone(),
            };
            let mut operand = operand.clone();
            operand.items[0] = self.value(&row, &told)?;
            return Ok(Syntax::Application(operator.clone(), operand));
        }
        Ok(match tree {
            _ if crate::phase::is_data(tree) => tree.clone(),
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .map(|item| self.value(item, told))
                    .collect::<Result<_, _>>()?,
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, entry)| Ok((key.clone(), self.value(entry, told)?)))
                    .collect::<Result<_, ShapeError>>()?,
            ),
            Syntax::Application(operator, operand) => Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| self.value(item, told))
                        .collect::<Result<_, _>>()?,
                    terms: operand.terms.clone(),
                },
            ),
            other => other.clone(),
        })
    }

    /// Binds what `group` shows as it is seen: each variable by its name.
    fn group(&mut self, group: &Group) -> Result<BTreeMap<String, Syntax>, ShapeError> {
        self.count += 1;
        let tag = format!("{SEEN}{}", self.count);
        let variable = |name: &str| Syntax::Variable(tagged(name, &tag));
        let key = |at: usize| Syntax::Reference(format!("v{at}"));
        let may_miss = |term: Syntax| crate::phase::apply("option", vec![term]);
        let held = group.holds.iter().enumerate();
        let whole = held.clone().map(|(at, name)| {
            let term = Syntax::Variable(name.clone());
            let term = match self.rows.optional.contains(name) {
                true => may_miss(term),
                false => term,
            };
            (key(at), term)
        });
        let with = held
            .clone()
            .filter(|(_, name)| group.needs.contains(*name))
            .map(|(at, _)| Value::String(format!("v{at}")));
        let with = Composite::tuple(with).map_err(|error| unlowered(group, error))?;
        let mut names = BTreeMap::new();
        let mut drawn = Vec::new();
        // The record is taken apart by every key it may hold.
        for (at, name) in held {
            drawn.push((key(at), may_miss(variable(name))));
            if group.shows.contains(name) {
                names.insert(name.clone(), variable(name));
            }
        }
        let equal = |left: Syntax, right: Syntax| Premise::Constraint {
            left,
            name: "=".into(),
            right,
        };
        for premise in [
            equal(variable("whole"), Syntax::Map(whole.collect())),
            Premise::Formula {
                input: Syntax::Map(vec![
                    (Syntax::Reference("of".into()), variable("whole")),
                    (
                        Syntax::Reference("with".into()),
                        Syntax::Constant(with.into()),
                    ),
                ]),
                name: "collection-whole".into(),
                output: variable("drawn"),
            },
            equal(variable("drawn"), Syntax::Map(drawn)),
        ] {
            let premise = engine_premise(&premise);
            self.made
                .push(premise.map_err(|error| unlowered(group, error))?);
        }
        Ok(names)
    }

    /// `tree`, in a row, under marks that need `around`, with what it shows as
    /// it is seen: named so in a mark that is a part of its row, where
    /// `marked`, and said beside an element, whose own is given in `own`.
    fn row(
        &self,
        tree: &Syntax,
        around: &BTreeSet<String>,
        marked: bool,
        seen: &Seen,
        own: &mut Vec<(Syntax, Syntax)>,
    ) -> Syntax {
        let optional = self.rows.optional;
        match tree {
            _ if let Some(held) = crate::phase::option(tree) => {
                let marked = !matches!(held, Syntax::Variable(_)) && !spread::is_element(held);
                let around = within(held, around, optional);
                let held = self.row(held, &around, marked, seen, own);
                crate::phase::apply("option", vec![held])
            }
            Syntax::Application(operator, operand) if spread::is_element(tree) => {
                let Some((row, _)) = spread::parts(tree) else {
                    return tree.clone();
                };
                let around = within(row, around, optional);
                let mut shown = Vec::new();
                let row = self.row(row, &around, false, seen, &mut shown);
                let mut operand = operand.clone();
                operand.items = vec![row];
                let element = Syntax::Application(operator.clone(), operand);
                spread::seeing(element, shown)
            }
            _ if spread::is_rows(tree) => tree.clone(),
            Syntax::Variable(name) => {
                let name = as_written(name);
                match as_seen(seen, around, &name) {
                    Some(variable) if marked => variable.clone(),
                    Some(variable) => {
                        let name = Syntax::Variable(name);
                        if own.iter().all(|(known, _)| *known != name) {
                            own.push((name, variable.clone()));
                        }
                        tree.clone()
                    }
                    None => tree.clone(),
                }
            }
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .map(|item| self.row(item, around, marked, seen, own))
                    .collect(),
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, entry)| (key.clone(), self.row(entry, around, marked, seen, own)))
                    .collect(),
            ),
            Syntax::Application(operator, operand) => Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| self.row(item, around, marked, seen, own))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(name, term)| {
                            (name.clone(), self.row(term, around, marked, seen, own))
                        })
                        .collect(),
                },
            ),
            other => other.clone(),
        }
    }
}

/// The refusal of a rule whose `group` can not be said to the engine.
fn unlowered(group: &Group, error: impl std::fmt::Display) -> ShapeError {
    ShapeError::Unlowered(format!("{}: {error}", group.holds.join(", ")))
}
