//! Which variable of a rule is the first, by what each does in it. The steps
//! are named in the [module that uses this](super::canonical).

use super::CanonicalError;
use super::canonical::{Colour, joined, reference};
use crate::corpus::Value;
use std::collections::{BTreeMap, BTreeSet};

/// The most one rule may take to number, in what the rounds look at. It is
/// part of the format.
const ROUNDS: usize = 1 << 22;

/// The most that is done for one rule, also to find which variables can be
/// exchanged. No rule is known that takes it: it is there so that there is
/// an end.
const EFFORT: usize = 1 << 26;

/// A premise that holds a variable: its shape, and its variables in the order
/// of the references of their paths, each with its place. An `=` whose sides
/// are the same but for their variables has those of each side, so it is in
/// two parts.
pub(super) struct Atom {
    pub(super) shape: Colour,
    pub(super) sides: Vec<Vec<(usize, Colour)>>,
}

impl Atom {
    fn variables(&self) -> impl Iterator<Item = usize> {
        self.sides.iter().flatten().map(|(variable, _)| *variable)
    }

    /// The variables as they are met from `side`: its own, then the other's.
    fn from(&self, side: usize) -> impl Iterator<Item = usize> {
        let (before, after) = self.sides.split_at(side);
        let slots = after.iter().chain(before).flatten();
        slots.map(|(variable, _)| *variable)
    }

    /// What `each` gives for its variables. Neither side is the first, so of
    /// the two orders it is the lesser.
    fn read<T: Ord>(&self, each: impl Fn(usize) -> T) -> Vec<T> {
        let from = |side| self.from(side).map(&each).collect::<Vec<_>>();
        (0..self.sides.len()).map(from).min().unwrap_or_default()
    }
}

/// A rule as the premises that hold its variables, each a number that says
/// nothing.
pub(super) struct Graph {
    atoms: Vec<Atom>,
    /// Where each variable stands: an atom, a side of it and a slot of that.
    places: Vec<Vec<(usize, usize, usize)>>,
    /// The atoms by their shapes and variables alone.
    held: BTreeSet<(Colour, Vec<usize>)>,
}

/// The variables of a rule in their order.
pub(super) struct Numbered {
    pub(super) order: Vec<usize>,
    /// Whether some shared a colour, so that how much was done can rest on
    /// the numbers the variables came with.
    pub(super) shared: bool,
}

impl Graph {
    pub(super) fn new(variables: usize, atoms: Vec<Atom>) -> Self {
        let mut places = vec![Vec::new(); variables];
        for (at, atom) in atoms.iter().enumerate() {
            for (side, slots) in atom.sides.iter().enumerate() {
                for (slot, (variable, _)) in slots.iter().enumerate() {
                    places[*variable].push((at, side, slot));
                }
            }
        }
        let held = atoms
            .iter()
            .map(|atom| (atom.shape, atom.read(|at| at)))
            .collect();
        Graph {
            atoms,
            places,
            held,
        }
    }

    pub(super) fn number(&self) -> Result<Numbered, CanonicalError> {
        let all: Vec<usize> = (0..self.places.len()).collect();
        let mut work = Work {
            rounds: ROUNDS,
            effort: EFFORT,
        };
        let first = all.iter().map(|at| self.first(*at)).collect();
        let colours = self.refined(&all, first, &mut work)?;
        Ok(Numbered {
            shared: classes(&all, &colours).len() < all.len(),
            order: self.ordered(&all, &colours, &mut work)?,
        })
    }

    fn place(&self, (atom, side, slot): (usize, usize, usize)) -> &Colour {
        &self.atoms[atom].sides[side][slot].1
    }

    /// Step 3.
    fn first(&self, variable: usize) -> Colour {
        let places = self.places[variable].iter();
        let mut places: Vec<&Colour> = places.map(|at| self.place(*at)).collect();
        places.sort_unstable();
        joined(places)
    }

    /// Step 4, over `part`: every other variable keeps its colour.
    fn refined(
        &self,
        part: &[usize],
        mut colours: Vec<Colour>,
        work: &mut Work,
    ) -> Result<Vec<Colour>, CanonicalError> {
        let mut distinct = classes(part, &colours).len();
        while distinct < part.len() {
            let mut next = Vec::with_capacity(part.len());
            for variable in part {
                let places = &self.places[*variable];
                let mut seen = Vec::with_capacity(places.len());
                for at in places {
                    let atom = &self.atoms[at.0];
                    work.look(atom.variables().count())?;
                    let beside = atom.from(at.1).map(|other| &colours[other]);
                    seen.push(joined([self.place(*at)].into_iter().chain(beside)));
                }
                seen.sort_unstable();
                next.push(joined([&colours[*variable]].into_iter().chain(&seen)));
            }
            for (variable, colour) in part.iter().zip(next) {
                colours[*variable] = colour;
            }
            let refined = classes(part, &colours).len();
            if refined == distinct {
                break;
            }
            distinct = refined;
        }
        Ok(colours)
    }

    /// Steps 5 to 7: the variables of `part` in their order.
    fn ordered(
        &self,
        part: &[usize],
        colours: &[Colour],
        work: &mut Work,
    ) -> Result<Vec<usize>, CanonicalError> {
        let mut order = Vec::with_capacity(part.len());
        let mut shared = Vec::new();
        for members in classes(part, colours).into_values() {
            match members.as_slice() {
                [alone] => order.push(*alone),
                members => shared.extend(members),
            }
        }
        if shared.is_empty() {
            return Ok(order);
        }
        let mut pieces = self.pieces(&shared, work)?;
        if order.is_empty() && pieces.len() == 1 {
            return self.tried(part, colours, work);
        }
        let mut said = Vec::with_capacity(pieces.len());
        for piece in &mut pieces {
            piece.sort_unstable();
            let order = self.ordered(piece, colours, work)?;
            said.push((self.said(&order, colours, work)?, order));
        }
        // Two that say the same can be exchanged, so either is the first.
        said.sort();
        order.extend(said.into_iter().flat_map(|(_, order)| order));
        Ok(order)
    }

    /// Step 5: `part` by the premises that join its variables.
    fn pieces(&self, part: &[usize], work: &mut Work) -> Result<Vec<Vec<usize>>, CanonicalError> {
        let mut left: BTreeSet<usize> = part.iter().copied().collect();
        let mut pieces = Vec::new();
        while let Some(first) = left.pop_first() {
            let mut piece = vec![first];
            let mut at = 0;
            while let Some(variable) = piece.get(at) {
                for (atom, ..) in &self.places[*variable] {
                    let atom = &self.atoms[*atom];
                    work.take(atom.variables().count())?;
                    piece.extend(atom.variables().filter(|other| left.remove(other)));
                }
                at += 1;
            }
            pieces.push(piece);
        }
        Ok(pieces)
    }

    /// Step 6: what the premises of `order` say, with each of its variables as
    /// its index and each other as its colour.
    fn said(
        &self,
        order: &[usize],
        colours: &[Colour],
        work: &mut Work,
    ) -> Result<Colour, CanonicalError> {
        let mut names = BTreeMap::new();
        for (index, variable) in order.iter().enumerate() {
            names.insert(*variable, reference(&Value::UnsignedInt(index as u128)));
        }
        let atoms: BTreeSet<usize> = order
            .iter()
            .flat_map(|variable| self.places[*variable].iter().map(|(atom, ..)| *atom))
            .collect();
        let mut said = Vec::with_capacity(atoms.len());
        for atom in atoms {
            let atom = &self.atoms[atom];
            work.take(atom.variables().count())?;
            let read = atom.read(|at| names.get(&at).copied().unwrap_or(colours[at]));
            said.push(joined([&atom.shape].into_iter().chain(&read)));
        }
        said.sort_unstable();
        Ok(joined(&said))
    }

    /// Step 7, of a part that is one piece with no colour to itself in it.
    fn tried(
        &self,
        part: &[usize],
        colours: &[Colour],
        work: &mut Work,
    ) -> Result<Vec<usize>, CanonicalError> {
        let classes = classes(part, colours);
        let alike = classes.into_values().find(|members| members.len() > 1);
        let alike = alike.unwrap_or_default();
        // Each of a kind leads to one of them, which is the one tried.
        let mut leads: BTreeMap<usize, usize> = alike.iter().map(|at| (*at, *at)).collect();
        let mut tried: Vec<Tried> = Vec::new();
        for variable in alike {
            if tried
                .iter()
                .any(|held| leads[&held.variable] == leads[&variable])
            {
                continue;
            }
            if let Some(kin) = self.first_exchanged(&tried, variable, work)? {
                join(&mut leads, kin, variable);
                continue;
            }
            // The rounds of one that another can be exchanged with are not
            // counted, and are as many as those of that other.
            let rounds = work.rounds;
            let most = tried.iter().map(|held| held.rounds).max().unwrap_or(0);
            let given = rounds.max(most);
            work.rounds = given;
            let apart = self.refined(part, apart(colours, variable), work)?;
            let left_of_given = work.rounds;
            let mut kin = false;
            for held in &tried {
                work.rounds = usize::MAX;
                if let Some(moved) = self.carried(part, &held.apart, &apart, work)? {
                    for (from, to) in moved {
                        if leads.contains_key(&from) {
                            join(&mut leads, from, to);
                        }
                    }
                    kin = true;
                    break;
                }
            }
            if kin {
                work.rounds = rounds;
                continue;
            }
            work.rounds = left_of_given;
            let order = self.ordered(part, &apart, work)?;
            let said = self.said(&order, colours, work)?;
            let took = given - work.rounds;
            // Two that say the same can be exchanged, though it was not found.
            if let Some(kin) = tried.iter().find(|held| held.said == said) {
                join(&mut leads, kin.variable, variable);
                work.rounds = rounds;
                continue;
            }
            work.rounds = left(rounds, took)?;
            tried.push(Tried {
                variable,
                apart,
                said,
                order,
                rounds: took,
            });
        }
        let least = tried.into_iter().min_by_key(|held| held.said);
        Ok(least.map(|held| held.order).unwrap_or_default())
    }

    /// The first of `tried` that can be [exchanged](Self::exchanged) with
    /// `variable`.
    fn first_exchanged(
        &self,
        tried: &[Tried],
        variable: usize,
        work: &mut Work,
    ) -> Result<Option<usize>, CanonicalError> {
        for held in tried {
            if self.exchanged(held.variable, variable, work)? {
                return Ok(Some(held.variable));
            }
        }
        Ok(None)
    }

    /// Whether the rule is the same with `one` and `other` exchanged and every
    /// other variable where it is.
    fn exchanged(&self, one: usize, other: usize, work: &mut Work) -> Result<bool, CanonicalError> {
        let to = |at| match at {
            at if at == one => other,
            at if at == other => one,
            at => at,
        };
        self.same(&[one, other], to, work)
    }

    /// Whether each premise that holds one of `moved` is one of the rule with
    /// its variables as `to` gives them.
    fn same(
        &self,
        moved: &[usize],
        to: impl Fn(usize) -> usize,
        work: &mut Work,
    ) -> Result<bool, CanonicalError> {
        for variable in moved {
            for (atom, ..) in &self.places[*variable] {
                let atom = &self.atoms[*atom];
                work.take(atom.variables().count())?;
                if !self.held.contains(&(atom.shape, atom.read(&to))) {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// An exchange of the variables of `part` that leaves the rule the same
    /// and takes each to one that has in `other` the colour it has in `one`.
    /// Where some share a colour in both, the first of each is set apart. So
    /// that none is found does not say that there is none.
    fn carried(
        &self,
        part: &[usize],
        one: &[Colour],
        other: &[Colour],
        work: &mut Work,
    ) -> Result<Option<Vec<(usize, usize)>>, CanonicalError> {
        let (mut one, mut other) = (one.to_vec(), other.to_vec());
        loop {
            let (here, there) = (classes(part, &one), classes(part, &other));
            let alike = here.len() == there.len()
                && here
                    .iter()
                    .zip(&there)
                    .all(|((colour, held), (beside, by))| {
                        colour == beside && held.len() == by.len()
                    });
            if !alike {
                return Ok(None);
            }
            let pairs = || here.values().zip(there.values());
            if let Some((held, by)) = pairs().find(|(held, _)| held.len() > 1) {
                one = self.refined(part, apart(&one, held[0]), work)?;
                other = self.refined(part, apart(&other, by[0]), work)?;
                continue;
            }
            let to: BTreeMap<usize, usize> = pairs().map(|(held, by)| (held[0], by[0])).collect();
            let into = |at: usize| to.get(&at).copied().unwrap_or(at);
            return Ok(match self.same(part, into, work)? {
                true => Some(to.into_iter().collect()),
                false => None,
            });
        }
    }
}

/// A variable that was set apart, and what came of it.
struct Tried {
    variable: usize,
    /// The colours that setting it apart left.
    apart: Vec<Colour>,
    /// The order this ended in, and what it says.
    order: Vec<usize>,
    said: Colour,
    /// How much its rounds looked at.
    rounds: usize,
}

/// How much may still be done.
struct Work {
    /// Of [`ROUNDS`].
    rounds: usize,
    /// Of [`EFFORT`].
    effort: usize,
}

impl Work {
    /// Looks at `much` in a round.
    fn look(&mut self, much: usize) -> Result<(), CanonicalError> {
        self.rounds = left(self.rounds, much)?;
        self.take(much)
    }

    fn take(&mut self, much: usize) -> Result<(), CanonicalError> {
        self.effort = left(self.effort, much)?;
        Ok(())
    }
}

fn left(of: usize, much: usize) -> Result<usize, CanonicalError> {
    of.checked_sub(much).ok_or(CanonicalError::Alike)
}

/// The variables of `part` by their colours.
fn classes(part: &[usize], colours: &[Colour]) -> BTreeMap<Colour, Vec<usize>> {
    let mut classes: BTreeMap<Colour, Vec<usize>> = BTreeMap::new();
    for variable in part {
        classes
            .entry(colours[*variable])
            .or_default()
            .push(*variable);
    }
    classes
}

/// `colours` with that of `variable` its own.
fn apart(colours: &[Colour], variable: usize) -> Vec<Colour> {
    let mark = reference(&Value::String("!".into()));
    let mut colours = colours.to_vec();
    colours[variable] = joined([&mark, &colours[variable]]);
    colours
}

/// Makes one kind of those of `one` and `other`.
fn join(leads: &mut BTreeMap<usize, usize>, one: usize, other: usize) {
    let (into, from) = (leads[&one], leads[&other]);
    for lead in leads.values_mut().filter(|lead| **lead == from) {
        *lead = into;
    }
}
