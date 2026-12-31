//! Which variable of a rule is the first, by what each does in it. The steps
//! are named in the [module that uses this](super::canonical).

use super::CanonicalError;
use super::canonical::{Colour, joined, reference};
use crate::corpus::Value;
use dialog_common::{Arrange as _, Gather as _};
use std::collections::{BTreeMap, BTreeSet};

/// The most that may be looked at to number a rule by its canonical value, all
/// that is done counted. It is part of the format.
pub(super) const BOUND: usize = 1 << 18;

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

    /// The variables in their order, where the rounds look at no more than
    /// [`BOUND`] and all that is done at no more than `most`.
    ///
    /// What the rounds look at is the same whatever the variables are called.
    /// What it takes to find those that can be exchanged is not: it rests on
    /// which is met first.
    pub(super) fn number(&self, most: usize) -> Result<Numbered, CanonicalError> {
        let all: Vec<usize> = (0..self.places.len()).collect();
        let mut work = Work {
            rounds: BOUND,
            effort: most,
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
        places.arrange();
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
                seen.arrange();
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
            piece.arrange();
            let order = self.ordered(piece, colours, work)?;
            said.push((self.said(&order, colours, work)?, order));
        }
        // Two that say the same can be exchanged, so either is the first.
        said.arrange();
        order.extend(said.into_iter().flat_map(|(_, order)| order));
        Ok(order)
    }

    /// Step 5: `part` by the premises that join its variables.
    fn pieces(&self, part: &[usize], work: &mut Work) -> Result<Vec<Vec<usize>>, CanonicalError> {
        let mut left: BTreeSet<usize> = part.iter().copied().gather();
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
            .gather();
        let mut said = Vec::with_capacity(atoms.len());
        for atom in atoms {
            let atom = &self.atoms[atom];
            work.take(atom.variables().count())?;
            let read = atom.read(|at| names.get(&at).copied().unwrap_or(colours[at]));
            said.push(joined([&atom.shape].into_iter().chain(&read)));
        }
        said.arrange();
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
        let mut leads: BTreeMap<usize, usize> = alike.iter().map(|at| (*at, *at)).gather();
        let mut tried: Vec<Tried> = Vec::new();
        for variable in alike {
            if tried
                .iter()
                .any(|held| leads[&held.variable] == leads[&variable])
            {
                continue;
            }
            if let Some(moved) = self.first_exchanged(&tried, colours, variable, work)? {
                joined_by(&mut leads, moved);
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
                    joined_by(&mut leads, moved);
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

    /// The [exchange](Self::exchanged) of `variable` with the first of `tried`
    /// that has one.
    fn first_exchanged(
        &self,
        tried: &[Tried],
        colours: &[Colour],
        variable: usize,
        work: &mut Work,
    ) -> Result<Option<BTreeMap<usize, usize>>, CanonicalError> {
        for held in tried {
            let moved = self.exchanged(held.variable, variable, colours, work)?;
            if moved.is_some() {
                return Ok(moved);
            }
        }
        Ok(None)
    }

    /// An exchange of `one` and `other` that leaves the rule the same, with
    /// what each variable it moves goes to. Where a premise of one that moved
    /// is not in the rule then, those beside it are exchanged with those that
    /// stand so beside the other, if they have one colour. It takes the first
    /// that may do, so that none is found does not say that there is none.
    fn exchanged(
        &self,
        one: usize,
        other: usize,
        colours: &[Colour],
        work: &mut Work,
    ) -> Result<Option<BTreeMap<usize, usize>>, CanonicalError> {
        let mut to = BTreeMap::from([(one, other), (other, one)]);
        let mut left = vec![one, other];
        while let Some(variable) = left.pop() {
            for at in &self.places[variable] {
                let atom = &self.atoms[at.0];
                work.take(atom.variables().count())?;
                let moved = atom.read(|at| to.get(&at).copied().unwrap_or(at));
                if self.held.contains(&(atom.shape, moved)) {
                    continue;
                }
                let Some(beside) = self.beside(*at, to[&variable], &to, colours, work)? else {
                    return Ok(None);
                };
                for (from, into) in beside {
                    to.extend([(from, into), (into, from)]);
                    left.extend([from, into]);
                }
            }
        }
        let moved: Vec<usize> = to.keys().copied().collect();
        let into = |at: usize| to.get(&at).copied().unwrap_or(at);
        Ok(self.same(&moved, into, work)?.then_some(to))
    }

    /// What has to be exchanged beside `to` for the premise at the place `at`
    /// to be one that holds `into` at that place.
    fn beside(
        &self,
        at: (usize, usize, usize),
        into: usize,
        to: &BTreeMap<usize, usize>,
        colours: &[Colour],
        work: &mut Work,
    ) -> Result<Option<BTreeMap<usize, usize>>, CanonicalError> {
        for place in &self.places[into] {
            work.take(self.atoms[at.0].variables().count())?;
            if self.place(*place) != self.place(at) {
                continue;
            }
            let mut found = BTreeMap::new();
            let from = self.atoms[at.0].from(at.1);
            let fits = from
                .zip(self.atoms[place.0].from(place.1))
                .all(
                    |(from, into)| match to.get(&from).or_else(|| found.get(&from)) {
                        Some(held) => *held == into,
                        None if from == into => true,
                        None if to.contains_key(&into) || found.contains_key(&into) => false,
                        None => {
                            found.extend([(from, into), (into, from)]);
                            colours[from] == colours[into]
                        }
                    },
                );
            if fits {
                return Ok(Some(found));
            }
        }
        Ok(None)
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
    ) -> Result<Option<BTreeMap<usize, usize>>, CanonicalError> {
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
            let to: BTreeMap<usize, usize> = pairs().map(|(held, by)| (held[0], by[0])).gather();
            let into = |at: usize| to.get(&at).copied().unwrap_or(at);
            return Ok(match self.same(part, into, work)? {
                true => Some(to),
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
    /// In the rounds, but for those of a variable that another can be
    /// exchanged with.
    rounds: usize,
    /// In all.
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

/// Makes one kind of each that `moved` takes to another.
fn joined_by(leads: &mut BTreeMap<usize, usize>, moved: BTreeMap<usize, usize>) {
    for (from, into) in moved {
        if leads.contains_key(&from) {
            join(leads, from, into);
        }
    }
}
