//! Finding the rows a caller can meet among those a read gathered once.
//!
//! Some reads gather every row of a relation before any caller is joined with
//! them: an election needs every candidate of a cell, a recursion its whole
//! fixpoint, a fold every row of a group. The rows are gathered once for all
//! the callers, and each caller then finds its own here by a value it binds,
//! rather than be joined with every row there is.
//!
//! A lookup only narrows. The join that follows decides, as it would of every
//! row: what is found holds every row the caller meets, and maybe others.

use super::fixpoint::Answer;
use crate::matching::as_read;
use crate::type_system::Type;
use crate::types::Any;
use crate::{Match, Term, Value};
use std::collections::HashMap;
use std::{slice, vec};

#[cfg(test)]
mod tests;

/// A row found by what it holds.
pub(super) trait Holds {
    /// The value it holds for `operand`, `None` where it holds none.
    fn held(&self, operand: &str) -> Option<&Value>;
}

impl Holds for Answer {
    fn held(&self, operand: &str) -> Option<&Value> {
        self.row.get(operand)
    }
}

impl Holds for Match {
    fn held(&self, operand: &str) -> Option<&Value> {
        self.value_of(operand)
    }
}

/// The places of rows, by the value each holds.
type Places = HashMap<Vec<u8>, Vec<usize>>;

/// Where among a list of rows those of each value are. An operand is sorted
/// the first time a caller binds it, so rows no caller looks up cost nothing.
/// One lookup serves one list, for callers of any terms: what a row is found
/// by is what the type of the caller's term reads, so each type an operand is
/// asked as is sorted for itself.
#[derive(Debug, Default)]
pub(super) struct Lookup {
    /// The places by each operand a caller bound.
    operands: Vec<Sorted>,
}

/// The places of rows by what they hold for one operand, as one type reads it.
#[derive(Debug)]
struct Sorted {
    operand: String,
    kind: Option<Type>,
    /// `None` where some row holds no value, which tells no rows apart.
    places: Option<Places>,
}

impl Lookup {
    /// Those of `rows` that `input` can meet by what it binds to `operands`,
    /// in their order: every row where it binds nothing they are told apart
    /// by.
    pub(super) fn find<'r, 't, T: Holds>(
        &mut self,
        rows: &'r [T],
        operands: impl Iterator<Item = (&'t str, &'t Term<Any>)>,
        input: &Match,
    ) -> At<'r, T> {
        let mut fewest: Option<Vec<usize>> = None;
        for (operand, term) in operands {
            let Some(found) = self.places_met(rows, operand, term, input) else {
                continue;
            };
            if fewest.as_ref().is_none_or(|few| found.len() < few.len()) {
                fewest = Some(found.to_vec());
            }
        }
        at(rows, fewest)
    }

    /// The places of those of `rows` that `input` can meet by what it binds
    /// to `operand`, `None` where that tells no rows apart. A number written
    /// out is met by what a row was read from and not by what it holds, so no
    /// row is found by one. Of what a caller writes out, only the entity it
    /// asks about finds rows.
    fn places_met<T: Holds>(
        &mut self,
        rows: &[T],
        operand: &str,
        term: &Term<Any>,
        input: &Match,
    ) -> Option<&[usize]> {
        let bound = match term {
            Term::Constant(value @ Value::Entity(_)) if operand == "this" => value,
            _ => input.value_of(term.name().filter(|name| !input.written(name))?)?,
        };
        let bound = bound.identity_key();
        let found = self.places(rows, operand, term)?.get(&bound);
        Some(found.map_or(&[], Vec::as_slice))
    }

    /// The places of `rows` by what they hold for `operand`, as `term` reads
    /// it: a variable is bound to what its type reads a value as, and is met
    /// by that.
    fn places<T: Holds>(&mut self, rows: &[T], operand: &str, term: &Term<Any>) -> Option<&Places> {
        let kind = term.kind();
        let same = |known: &Sorted| known.operand == operand && known.kind == kind;
        let at = match self.operands.iter().position(same) {
            Some(at) => at,
            None => {
                self.operands.push(Sorted {
                    operand: operand.to_string(),
                    places: sorted(rows, operand, kind.as_ref()),
                    kind,
                });
                self.operands.len() - 1
            }
        };
        self.operands[at].places.as_ref()
    }
}

/// The rows at `places`, or every row where those are not known.
fn at<T>(rows: &[T], places: Option<Vec<usize>>) -> At<'_, T> {
    match places {
        Some(places) => At::These(rows, places.into_iter()),
        None => At::Every(rows.iter()),
    }
}

/// See [`at`]. A read holds one while it answers, however few rows it reads,
/// so it is written out to be small.
pub(super) enum At<'r, T> {
    Every(slice::Iter<'r, T>),
    These(&'r [T], vec::IntoIter<usize>),
}

impl<'r, T> Iterator for At<'r, T> {
    type Item = &'r T;

    fn next(&mut self) -> Option<&'r T> {
        let row = match self {
            At::Every(rows) => rows.next()?,
            At::These(rows, places) => &rows[places.next()?],
        };
        #[cfg(test)]
        tally::met();
        Some(row)
    }
}

/// See [`Lookup::places`].
fn sorted<T: Holds>(rows: &[T], operand: &str, kind: Option<&Type>) -> Option<Places> {
    #[cfg(test)]
    tally::sorted();
    let mut places = Places::new();
    for (place, row) in rows.iter().enumerate() {
        let read = as_read(kind, row.held(operand)?);
        places.entry(read.identity_key()).or_default().push(place);
    }
    Some(places)
}

/// What an election no caller informed leaves, for every caller that asks by
/// nothing but the value.
pub(super) struct Elected<T> {
    rows: Vec<T>,
    lookup: Lookup,
}

impl<T: Holds> Elected<T> {
    pub(super) fn new(rows: Vec<T>) -> Self {
        Elected {
            rows,
            lookup: Lookup::default(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The rows `input` can meet by what it binds to `operand`, which the
    /// read asks for as `term`.
    pub(super) fn asked(
        &mut self,
        operand: &str,
        term: Option<&Term<Any>>,
        input: &Match,
    ) -> impl Iterator<Item = &T> {
        let places = term.and_then(|term| {
            let met = self.lookup.places_met(&self.rows, operand, term, input);
            met.map(<[usize]>::to_vec)
        });
        at(&self.rows, places)
    }
}

/// How many rows lookups on this thread handed a join. Tests read it to pin
/// that a caller is joined with the rows it can meet, not with every row.
#[cfg(test)]
pub(crate) mod tally {
    use std::cell::Cell;

    thread_local! {
        static MET: Cell<usize> = const { Cell::new(0) };
        static SORTED: Cell<usize> = const { Cell::new(0) };
    }

    /// Note that rows were sorted by an operand.
    pub(crate) fn sorted() {
        SORTED.with(|sorted| sorted.set(sorted.get() + 1));
    }

    /// How many times rows were sorted since this was last taken.
    pub(crate) fn take_sorted() -> usize {
        SORTED.with(Cell::take)
    }

    /// Note one row handed to a join.
    pub(crate) fn met() {
        MET.with(|met| met.set(met.get() + 1));
    }

    /// The count since it was last taken.
    pub(crate) fn take() -> usize {
        MET.with(Cell::take)
    }
}
