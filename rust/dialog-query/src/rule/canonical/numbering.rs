//! The order a rule's variables are numbered in ([`labelling`]).

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use super::{Atom, Colour, Occurrences, absorb, begin, hash, hash_all};

/// The variables `locals`, which occur in `atoms`, in an order that says
/// nothing of what they are called nor of the order the atoms are in: under
/// other names, or with the atoms listed otherwise, each place goes to the
/// same variable, or to one that takes its place in a renaming that leaves
/// the atoms what they are. Named by it, two writings of one structure read
/// alike, and two structures never do.
///
/// The variables refining tells from every other come first, in the order of
/// their colours. Without them the rest falls into parts: two variables are of
/// one where an atom holds both and says something of which goes with which
/// (see [`Numbering::split`]). Each part is ordered by itself, the same way,
/// and the parts are sorted by their forms: what is written of a part once its
/// variables are numbered. Two parts of one form are one part written twice
/// and may stand either way. So a rule of a thousand alike branches is a
/// thousand small parts, and costs a thousand times one.
///
/// A part nothing falls out of (a ring) is ordered by trying: each variable of
/// one colour is told apart in turn, the part refined again and ordered, and
/// the least form wins. One a symmetry takes a tried one to is not tried.
///
/// What a part was found to be is kept under every form that trying gave. Any
/// variable of a part that is the same as an earlier one gives one of those, so
/// a part is searched once however often it is met. Without that, two halves
/// that a symmetry swaps were each searched to the end, at every depth.
///
/// Nothing here recurses: how deep the search goes is up to the rule, which a
/// peer may have written.
///
/// `None` where the search costs more than [`SEARCH_BOUND`]. What it costs is
/// counted from the parts it met, each once, which no writing of the rule
/// changes, so a rule is given up in every writing or in none.
pub fn labelling(locals: &[String], atoms: &[Atom]) -> Option<Vec<String>> {
    numbered(locals, atoms, SEARCH_BOUND).0
}

/// The most steps the search for one numbering is given: for each part it has
/// to try variables of, the slots and variables one try reads, times the forms
/// the tries give. The worst rules known reach it from some 500 premises on,
/// and then refusing one takes seconds. An ordinary rule takes no step at all.
pub const SEARCH_BOUND: usize = 1 << 22;

/// What a search came to.
#[derive(Debug, Clone, Copy, Default)]
struct Cost {
    /// The steps counted against the bound.
    steps: usize,
    /// How many variables were told apart by trying.
    tried: usize,
    /// How many parts were being ordered at once, each inside another.
    deepest: usize,
}

/// The order, and what finding it cost.
fn numbered(locals: &[String], atoms: &[Atom], bound: usize) -> (Option<Vec<String>>, Cost) {
    let occurrences = Occurrences::new(locals, atoms);
    let colours = super::refine(super::initial(&occurrences), &occurrences);
    let mut numbering = Numbering {
        occurrences: &occurrences,
        colours,
        at: vec![None; locals.len()],
        read: vec![false; atoms.len()],
        known: BTreeMap::new(),
        bound,
        cost: Cost::default(),
    };
    let all = Part {
        places: (0..locals.len()).collect(),
        atoms: (0..atoms.len()).collect(),
    };
    let order = numbering.number(all).map(|numbered| {
        let order = numbered.order.into_iter();
        order.map(|place| locals[place].clone()).collect()
    });
    (order, numbering.cost)
}

struct Numbering<'w> {
    occurrences: &'w Occurrences<'w>,
    /// Of each place, as far as it is told apart where the search stands.
    colours: Vec<Colour>,
    /// Of each place of the part looked at, where it stands in it; `None`
    /// between looks.
    at: Vec<Option<usize>>,
    /// Whether the part being refined reads each atom; `false` between.
    read: Vec<bool>,
    /// Of each part tried, under every form trying gave it, what it was found
    /// to be.
    known: BTreeMap<Colour, Known>,
    bound: usize,
    cost: Cost,
}

/// Variables, and the atoms that say which of them go together.
struct Part {
    places: Vec<usize>,
    atoms: Vec<usize>,
}

/// A part ordered.
struct Numbered {
    order: Vec<usize>,
    /// Places a symmetry of the part takes into one another.
    joined: Vec<(usize, usize)>,
    /// What ordering it reads, had each part it is made of been met before.
    weight: usize,
}

/// A part tried, seen from one of the forms trying gave.
struct Known {
    /// For each number, where the order of that form holds the variable that
    /// has it.
    at: Vec<usize>,
    found: Rc<Found>,
}

/// What a part tried was found to be, its variables by their numbers.
struct Found {
    joined: Vec<(usize, usize)>,
    weight: usize,
}

/// A part whose own parts are being ordered.
struct Whole {
    /// The variables told from every other, and then those of the parts.
    order: Vec<usize>,
    /// The parts not begun on.
    parts: Vec<Part>,
    /// The atoms that join the part being ordered.
    joining: Vec<usize>,
    /// Those ordered, by their forms.
    ordered: Vec<(Colour, Vec<usize>)>,
    joined: Vec<(usize, usize)>,
    weight: usize,
}

/// A part ordered by trying.
struct Choice {
    part: Part,
    given: Vec<Colour>,
    /// The variables to try, and how many of them were looked at.
    class: Vec<usize>,
    looked: usize,
    tried: Vec<usize>,
    orbits: Joined,
    /// The forms trying gave, each with the order it is the form of.
    forms: BTreeMap<Colour, Vec<usize>>,
    weight: usize,
}

/// Where the search stands in one part.
enum Step {
    Whole(Whole),
    Choice(Choice),
}

impl Numbering<'_> {
    /// Order `part`, which shares atoms with none but the variables told apart
    /// from every other.
    fn number(&mut self, part: Part) -> Option<Numbered> {
        let mut steps = vec![self.enter(part)];
        let mut found: Option<Numbered> = None;
        while let Some(step) = steps.pop() {
            self.cost.deepest = self.cost.deepest.max(steps.len() + 1);
            match step {
                Step::Whole(mut whole) => {
                    if let Some(numbered) = found.take() {
                        self.ordered(&mut whole, numbered);
                    }
                    match whole.parts.pop() {
                        Some(part) => {
                            whole.joining.clone_from(&part.atoms);
                            let next = self.enter(part);
                            steps.push(Step::Whole(whole));
                            steps.push(next);
                        }
                        None => found = Some(whole.finish()),
                    }
                }
                Step::Choice(mut choice) => {
                    if let Some(numbered) = found.take() {
                        found = self.tried(&mut choice, numbered)?;
                        if found.is_some() {
                            continue;
                        }
                    }
                    match choice.next() {
                        Some(place) => {
                            self.cost.tried += 1;
                            self.apart(&choice.part, place);
                            let next = self.enter(Part {
                                places: choice.part.places.clone(),
                                atoms: choice.part.atoms.clone(),
                            });
                            steps.push(Step::Choice(choice));
                            steps.push(next);
                        }
                        None => found = Some(self.chosen(choice)?),
                    }
                }
            }
        }
        found
    }

    /// Begin on `part`: with the parts it falls into, or, where it is one, by
    /// trying the variables of its smallest class.
    fn enter(&mut self, part: Part) -> Step {
        let mut classes: BTreeMap<Colour, Vec<usize>> = BTreeMap::new();
        for &place in &part.places {
            classes.entry(self.colours[place]).or_default().push(place);
        }
        let mut parts = self.split(&classes, &part.atoms);
        if parts.len() == 1
            && let Some(only) = parts.pop_if(|only| only.places.len() == part.places.len())
        {
            let class = classes.into_values().min_by_key(Vec::len);
            let given = only.places.iter().map(|&place| self.colours[place]);
            let weight = self.weight(&only);
            return Step::Choice(Choice {
                given: given.collect(),
                part: only,
                class: class.unwrap_or_default(),
                looked: 0,
                tried: Vec::new(),
                orbits: Joined::default(),
                forms: BTreeMap::new(),
                weight,
            });
        }
        let weight = self.weight(&part);
        let singles = classes.values().filter(|class| class.len() == 1);
        Step::Whole(Whole {
            order: singles.flatten().copied().collect(),
            ordered: Vec::with_capacity(parts.len()),
            parts,
            joining: Vec::new(),
            joined: Vec::new(),
            weight,
        })
    }

    /// What reading `part` once costs: a step for each variable, atom and slot.
    fn weight(&self, part: &Part) -> usize {
        let atoms = part.atoms.iter().map(|&atom| &self.occurrences.atoms[atom]);
        part.places.len() + atoms.map(|atom| 1 + atom.slots.len()).sum::<usize>()
    }

    /// The parts the variables of `classes` fall into without those that stand
    /// alone in theirs, each with those of `atoms` that join it.
    ///
    /// An atom joins the variables it holds where it says which of them go
    /// together. It doesn't where any trade within the classes leaves what is
    /// written as it is, and then the colours say all it does:
    ///
    /// - it holds the whole of a class, each variable in the same slots, as a
    ///   set holds its members;
    /// - it is one of a pair of variables, and there is the same atom of every
    ///   other pair of their classes, as where each of many is unlike each
    ///   other.
    fn split(&mut self, classes: &BTreeMap<Colour, Vec<usize>>, atoms: &[usize]) -> Vec<Part> {
        let occurrences = self.occurrences;
        let tied: Vec<&Vec<usize>> = classes.values().filter(|class| class.len() > 1).collect();
        let rest: Vec<usize> = tied
            .iter()
            .flat_map(|class| class.iter())
            .copied()
            .collect();
        // Of each variable of the rest, its class.
        let mut of = Vec::with_capacity(rest.len());
        for (class, places) in tied.iter().enumerate() {
            of.extend(places.iter().map(|_| class));
        }
        self.stand(&rest);
        let mut joining: Vec<(usize, Vec<usize>)> = Vec::new();
        let mut pairs: BTreeMap<Pairs<'_>, Vec<(usize, [usize; 2])>> = BTreeMap::new();
        for &atom in atoms {
            let slots = &occurrences.atoms[atom].slots;
            let places = &occurrences.places[atom];
            let mut held: Vec<(usize, usize, &str)> = Vec::new();
            for ((key, _), place) in slots.iter().zip(places) {
                if let Some(at) = place.and_then(|place| self.at[place]) {
                    held.push((of[at], at, key));
                }
            }
            held.sort_unstable();
            let loose: Vec<(usize, usize, &str)> = held
                .chunk_by(|one, other| one.0 == other.0)
                .filter(|held| !holds_all(held, tied[held[0].0].len()))
                .flatten()
                .copied()
                .collect();
            let mut joined: Vec<usize> = loose.iter().map(|&(_, at, _)| at).collect();
            joined.dedup();
            match (joined.as_slice(), loose.as_slice()) {
                ([] | [_], _) => {}
                ([_, _], &[one, other]) => {
                    let (one, other) = match (one.0, one.2) <= (other.0, other.2) {
                        true => (one, other),
                        false => (other, one),
                    };
                    let beside = slots.iter().zip(places);
                    let beside = beside.filter(|(_, place)| {
                        let at = place.and_then(|place| self.at[place]);
                        at.is_none_or(|at| at != one.1 && at != other.1)
                    });
                    let mut beside: Vec<(&str, Beside<'_>)> = beside
                        .map(|((key, name), place)| {
                            let beside = match place {
                                None => Beside::Fixed(name),
                                Some(place) => Beside::Outside(self.colours[*place]),
                            };
                            (key.as_str(), beside)
                        })
                        .collect();
                    beside.sort_unstable();
                    let pair = Pairs {
                        shape: &occurrences.atoms[atom].shape,
                        sides: [(one.0, one.2), (other.0, other.2)],
                        beside,
                    };
                    let mut held = [one.1, other.1];
                    if pair.sides[0] == pair.sides[1] {
                        held.sort_unstable();
                    }
                    pairs.entry(pair).or_default().push((atom, held));
                }
                _ => joining.push((atom, joined)),
            }
        }
        self.leave(&rest);
        for (pair, held) in pairs {
            let [(one, _), (other, _)] = pair.sides;
            let all = match one == other {
                false => tied[one].len() * tied[other].len(),
                true if pair.sides[0] == pair.sides[1] => {
                    tied[one].len() * (tied[one].len() - 1) / 2
                }
                true => tied[one].len() * (tied[one].len() - 1),
            };
            let distinct = || held.iter().map(|(_, held)| held).collect::<BTreeSet<_>>();
            if held.len() != all || distinct().len() != all {
                joining.extend(held.iter().map(|(atom, held)| (*atom, held.to_vec())));
            }
        }
        let mut joined = Joined::default();
        for (_, places) in &joining {
            joined.join(places.iter().skip(1).map(|&place| (places[0], place)));
        }
        let mut parts: BTreeMap<usize, Part> = BTreeMap::new();
        for (at, &place) in rest.iter().enumerate() {
            let part = parts.entry(joined.find(at)).or_insert_with(|| Part {
                places: Vec::new(),
                atoms: Vec::new(),
            });
            part.places.push(place);
        }
        for (atom, places) in joining {
            if let Some(part) = parts.get_mut(&joined.find(places[0])) {
                part.atoms.push(atom);
            }
        }
        parts.into_values().collect()
    }

    /// Take `numbered`, the part of `whole` that was being ordered.
    fn ordered(&mut self, whole: &mut Whole, numbered: Numbered) {
        let form = self.form(&numbered.order, &whole.joining);
        whole.weight += numbered.weight;
        whole.joined.extend(numbered.joined);
        whole.ordered.push((form, numbered.order));
    }

    /// Take `numbered`, the part of `choice` with the last tried of its
    /// variables told apart. The part ordered where it was met before, `None`
    /// where the search is given up.
    #[allow(clippy::option_option)]
    fn tried(&mut self, choice: &mut Choice, numbered: Numbered) -> Option<Option<Numbered>> {
        for (&place, colour) in choice.part.places.iter().zip(&choice.given) {
            self.colours[place] = *colour;
        }
        let form = self.form(&numbered.order, &choice.part.atoms);
        if let Some(known) = self.known.get(&form) {
            let order: Vec<usize> = known.at.iter().map(|&at| numbered.order[at]).collect();
            let joined = known.found.joined.iter();
            return Some(Some(Numbered {
                joined: joined.map(|&(a, b)| (order[a], order[b])).collect(),
                order,
                weight: known.found.weight,
            }));
        }
        // What leaves the part as it is with this one told apart leaves it so
        // without.
        choice.orbits.join(numbered.joined);
        choice.weight = choice.weight.max(numbered.weight);
        match choice.forms.get(&form) {
            Some(earlier) => {
                let pairs = earlier.iter().copied().zip(numbered.order);
                choice.orbits.join(pairs);
            }
            None => {
                choice.forms.insert(form, numbered.order);
            }
        }
        self.within(choice).then_some(None)
    }

    /// Whether the search may go on, with what `choice` has cost by now.
    fn within(&self, choice: &Choice) -> bool {
        let steps = choice.forms.len().saturating_mul(choice.weight);
        self.cost.steps.saturating_add(steps) <= self.bound
    }

    /// The part of `choice`, every one of its variables tried.
    fn chosen(&mut self, choice: Choice) -> Option<Numbered> {
        let steps = choice.forms.len().saturating_mul(choice.weight);
        self.cost.steps = self.cost.steps.saturating_add(steps);
        let order = choice.forms.values().next()?.clone();
        let joined = choice.orbits.pairs();
        self.stand(&order);
        let number = |place: usize| self.at[place];
        let pairs = joined.iter();
        let found = Rc::new(Found {
            joined: pairs
                .filter_map(|&(one, other)| Some((number(one)?, number(other)?)))
                .collect(),
            weight: choice.weight,
        });
        self.leave(&order);
        for (form, held) in choice.forms {
            self.stand(&held);
            let at = order.iter().filter_map(|&place| self.at[place]).collect();
            self.leave(&held);
            let found = found.clone();
            self.known.insert(form, Known { at, found });
        }
        Some(Numbered {
            order,
            joined,
            weight: choice.weight,
        })
    }

    /// Tell the variable at `place` of `part` apart, and refine the colours of
    /// the part, whatever stands beside it keeping its own, until they tell no
    /// more apart.
    ///
    /// Only what holds a variable of a new colour is read again, and a class it
    /// tells nothing apart in keeps its colour.
    fn apart(&mut self, part: &Part, place: usize) {
        let occurrences = self.occurrences;
        let mut sizes: BTreeMap<Colour, usize> = BTreeMap::new();
        for &place in &part.places {
            *sizes.entry(self.colours[place]).or_default() += 1;
        }
        self.stand(&part.places);
        for &atom in &part.atoms {
            self.read[atom] = true;
        }
        // The rest of its class take another colour as well. Did they keep
        // theirs, the next of them told apart would be given the colour this
        // one has, and nothing would tell the two apart.
        let class = self.colours[place];
        let rest = hash(&[b"?", &class]);
        for &other in &part.places {
            if self.colours[other] == class {
                self.colours[other] = rest;
            }
        }
        self.colours[place] = hash(&[b"!", &class]);
        if let Some(size) = sizes.remove(&class) {
            sizes.insert(rest, size - 1);
        }
        sizes.insert(self.colours[place], 1);
        let mut changed = vec![place];
        while !changed.is_empty() {
            let of = changed.iter().flat_map(|&place| &occurrences.of[place]);
            let atoms = of.map(|&(atom, _)| atom).filter(|&atom| self.read[atom]);
            let around: BTreeMap<usize, Colour> = atoms
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(|atom| (atom, self.beside(atom)))
                .collect();
            let held = around.keys().flat_map(|&atom| &occurrences.places[atom]);
            let held: BTreeSet<usize> = held
                .flatten()
                .copied()
                .filter(|&place| self.at[place].is_some() && sizes[&self.colours[place]] > 1)
                .collect();
            let mut classes: BTreeMap<Colour, Vec<(Colour, usize)>> = BTreeMap::new();
            for place in held {
                let of = occurrences.of[place].iter().zip(occurrences.marks(place));
                let mut occurring: Vec<Colour> = of
                    .filter_map(|((atom, _), mark)| Some(hash(&[mark, around.get(atom)?])))
                    .collect();
                occurring.sort_unstable();
                let class = classes.entry(self.colours[place]).or_default();
                class.push((hash_all(&occurring), place));
            }
            changed.clear();
            for (class, held) in classes {
                let one = held.iter().all(|(told, _)| *told == held[0].0);
                if one && held.len() == sizes[&class] {
                    continue;
                }
                for (told, place) in held {
                    let colour = hash(&[&class, &told]);
                    self.colours[place] = colour;
                    *sizes.entry(colour).or_default() += 1;
                    if let Some(size) = sizes.get_mut(&class) {
                        *size -= 1;
                    }
                    changed.push(place);
                }
            }
        }
        for &atom in &part.atoms {
            self.read[atom] = false;
        }
        self.leave(&part.places);
    }

    /// What the atom at `index` holds: under each key the colours, in their own
    /// order.
    fn beside(&self, index: usize) -> Colour {
        let atom = &self.occurrences.atoms[index];
        let slots = atom.slots.iter().zip(&self.occurrences.places[index]);
        let mut slots: Vec<(&[u8], &[u8])> = slots
            .map(|((key, name), place)| {
                let colour = place.map(|place| self.colours[place].as_slice());
                (key.as_bytes(), colour.unwrap_or(name.as_bytes()))
            })
            .collect();
        slots.sort_unstable();
        let mut hasher = begin(&[]);
        for (key, colour) in slots {
            absorb(&mut hasher, key);
            absorb(&mut hasher, colour);
        }
        *hasher.finalize().as_bytes()
    }

    /// The form of the part whose variables are numbered as `order` lists them
    /// and which `atoms` join: what is written of it, hashed. That is the
    /// colour of each variable, and the atoms in no order, each its shape and
    /// its slots, those under one key in no order.
    fn form(&mut self, order: &[usize], atoms: &[usize]) -> Colour {
        self.stand(order);
        let mut written: Vec<Colour> = Vec::with_capacity(atoms.len());
        for &index in atoms {
            let atom = &self.occurrences.atoms[index];
            let slots = atom.slots.iter().zip(&self.occurrences.places[index]);
            let mut slots: Vec<(&str, Beside<'_>)> = slots
                .map(|((key, name), place)| {
                    let beside = match place {
                        None => Beside::Fixed(name),
                        Some(place) => match self.at[*place] {
                            Some(at) => Beside::Inner(at as u64),
                            None => Beside::Outside(self.colours[*place]),
                        },
                    };
                    (key.as_str(), beside)
                })
                .collect();
            slots.sort_unstable();
            let mut hasher = begin(&[&atom.shape]);
            for (key, beside) in slots {
                absorb(&mut hasher, key.as_bytes());
                match beside {
                    Beside::Fixed(name) => {
                        absorb(&mut hasher, b"fixed");
                        absorb(&mut hasher, name.as_bytes());
                    }
                    Beside::Outside(colour) => {
                        absorb(&mut hasher, b"outside");
                        absorb(&mut hasher, &colour);
                    }
                    Beside::Inner(at) => {
                        absorb(&mut hasher, b"inner");
                        absorb(&mut hasher, &at.to_be_bytes());
                    }
                }
            }
            written.push(*hasher.finalize().as_bytes());
        }
        self.leave(order);
        written.sort_unstable();
        let colours: Vec<Colour> = order.iter().map(|&place| self.colours[place]).collect();
        hash(&[&hash_all(&colours), &hash_all(&written)])
    }

    /// Note where each of `places` stands among them.
    fn stand(&mut self, places: &[usize]) {
        for (at, &place) in places.iter().enumerate() {
            self.at[place] = Some(at);
        }
    }

    fn leave(&mut self, places: &[usize]) {
        for &place in places {
            self.at[place] = None;
        }
    }
}

impl Whole {
    /// The part, every one of its own ordered.
    fn finish(mut self) -> Numbered {
        self.ordered.sort_unstable();
        for pair in self.ordered.windows(2) {
            if pair[0].0 == pair[1].0 {
                let (one, other) = (pair[0].1.iter(), pair[1].1.iter());
                self.joined.extend(one.copied().zip(other.copied()));
            }
        }
        let parts = self.ordered.into_iter();
        self.order.extend(parts.flat_map(|(_, order)| order));
        Numbered {
            order: self.order,
            joined: self.joined,
            weight: self.weight,
        }
    }
}

impl Choice {
    /// The next variable to try: one no symmetry found takes a tried one to.
    fn next(&mut self) -> Option<usize> {
        let tried = self.tried.iter().map(|&place| self.orbits.find(place));
        let tried: BTreeSet<usize> = tried.collect();
        let rest = &self.class[self.looked..];
        let next = rest
            .iter()
            .position(|&place| !tried.contains(&self.orbits.find(place)))?;
        self.looked += next + 1;
        let place = self.class[self.looked - 1];
        self.tried.push(place);
        Some(place)
    }
}

/// What a slot holds, seen from a part.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Beside<'w> {
    /// A name that is no variable to number.
    Fixed(&'w str),
    /// A variable that is not of the part.
    Outside(Colour),
    /// A variable of the part, by its number.
    Inner(u64),
}

/// What an atom of a pair of variables says of them.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Pairs<'w> {
    shape: &'w [u8],
    /// The class and the key of each of the two.
    sides: [(usize, &'w str); 2],
    /// What the other slots hold.
    beside: Vec<(&'w str, Beside<'w>)>,
}

/// Whether `held`, the slots of an atom that hold a variable of one class, by
/// the variable, hold each of the `size` there are, and each under the same
/// keys.
fn holds_all(held: &[(usize, usize, &str)], size: usize) -> bool {
    if held.len() < size {
        return false;
    }
    let mut each = held.chunk_by(|one, other| one.1 == other.1);
    let keys = |held: &[(usize, usize, &str)]| -> Vec<String> {
        held.iter().map(|(_, _, key)| key.to_string()).collect()
    };
    let first = each.next().map(keys).unwrap_or_default();
    let mut count = 1;
    each.all(|held| {
        count += 1;
        held.len() == first.len() && held.iter().zip(&first).all(|(slot, key)| slot.2 == key)
    }) && count == size
}

/// Places joined into classes: those an atom holds together, or those
/// symmetries take into one another.
#[derive(Default)]
pub(super) struct Joined {
    parent: BTreeMap<usize, usize>,
}

impl Joined {
    pub(super) fn find(&self, mut at: usize) -> usize {
        while let Some(&parent) = self.parent.get(&at) {
            at = parent;
        }
        at
    }

    /// [`find`](Self::find), leaving the way shorter for the next.
    fn root(&mut self, at: usize) -> usize {
        let root = self.find(at);
        let mut at = at;
        while at != root {
            at = self.parent.insert(at, root).unwrap_or(root);
        }
        root
    }

    pub(super) fn join(&mut self, pairs: impl IntoIterator<Item = (usize, usize)>) {
        for (one, other) in pairs {
            let (one, other) = (self.root(one), self.root(other));
            if one != other {
                self.parent.insert(one.max(other), one.min(other));
            }
        }
    }

    fn pairs(self) -> Vec<(usize, usize)> {
        self.parent.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Atom, Cost, SEARCH_BOUND, numbered};
    use std::collections::{BTreeMap, BTreeSet};
    #[cfg(not(target_arch = "wasm32"))]
    use std::thread::Builder;

    /// Atoms over numbered variables: a shape, and the key and the variable of
    /// each slot; a variable from [`FIXED`] on is a name that is not numbered.
    type Atoms = Vec<(u8, Vec<(char, usize)>)>;

    const FIXED: usize = 100;

    /// A stream of numbers that is the same each run.
    struct Draw(u64);

    impl Draw {
        fn below(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % bound as u64) as usize
        }

        fn shuffled(&mut self, count: usize) -> Vec<usize> {
            let mut order: Vec<usize> = (0..count).collect();
            for at in (1..count).rev() {
                order.swap(at, self.below(at + 1));
            }
            order
        }
    }

    /// `atoms` with each variable where `to` takes it, sorted: what is written
    /// of them.
    fn written(atoms: &Atoms, to: &[usize]) -> Atoms {
        let mut written = atoms.clone();
        for (_, slots) in &mut written {
            for (_, variable) in slots.iter_mut() {
                *variable = to.get(*variable).copied().unwrap_or(*variable);
            }
            slots.sort();
        }
        written.sort();
        written
    }

    /// What is written of `atoms` once numbered, and how many variables that
    /// tried, the variables called by `called` and the atoms listed by
    /// `listed`.
    fn canonical(count: usize, atoms: &Atoms, called: &[usize], listed: &[usize]) -> (Atoms, Cost) {
        let name = |variable: usize| match called.get(variable) {
            Some(called) => format!("v{called:04}"),
            None => format!("fixed{variable}"),
        };
        let given: Vec<Atom> = listed
            .iter()
            .map(|&at| {
                let (shape, slots) = &atoms[at];
                let slots = slots.iter();
                let mut slots: Vec<(String, String)> = slots
                    .map(|(key, of)| (key.to_string(), name(*of)))
                    .collect();
                slots.sort();
                Atom {
                    shape: vec![*shape],
                    slots,
                }
            })
            .collect();
        let mut locals: Vec<String> = (0..count).map(name).collect();
        locals.sort();
        let (order, cost) = numbered(&locals, &given, SEARCH_BOUND);
        let order = order.expect("within the bound");
        assert_eq!(order.iter().collect::<BTreeSet<_>>().len(), count);
        let at: BTreeMap<&String, usize> = order.iter().zip(0..).collect();
        let to: Vec<usize> = (0..count).map(|variable| at[&name(variable)]).collect();
        (written(atoms, &to), cost)
    }

    /// The least of what is written of `atoms` under every order of their
    /// variables: the same for two structures only where they are one.
    fn exhausted(count: usize, atoms: &Atoms) -> Atoms {
        fn over(to: &mut Vec<usize>, count: usize, atoms: &Atoms, least: &mut Option<Atoms>) {
            if to.len() == count {
                let written = written(atoms, to);
                if least.as_ref().is_none_or(|least| written < *least) {
                    *least = Some(written);
                }
                return;
            }
            for at in 0..count {
                if !to.contains(&at) {
                    to.push(at);
                    over(to, count, atoms, least);
                    to.pop();
                }
            }
        }
        let mut least = None;
        over(&mut Vec::new(), count, atoms, &mut least);
        least.unwrap_or_default()
    }

    /// Atoms of `count` variables at random, few shapes and keys among them so
    /// that many are alike: edges, sets of slots under one key, names that are
    /// not numbered, and parts written twice.
    fn random(draw: &mut Draw, count: usize) -> Atoms {
        let mut atoms: Atoms = Vec::new();
        let copies = 1 + draw.below(3);
        let part = (count / copies).max(1);
        for _ in 0..1 + draw.below(part + 2) {
            let (shape, keys) = match draw.below(4) {
                0 => (b's', ['i', 'i']),
                1 => (b'f', ['a', 'b']),
                _ => (b'e', ['a', 'b']),
            };
            let (one, other) = (draw.below(part), draw.below(part));
            let third = draw.below(part);
            for copy in 0..copies {
                let of = |variable: usize| (copy * part + variable) % count;
                let mut slots = vec![(keys[0], of(one)), (keys[1], of(other))];
                match draw_fixed(shape, third) {
                    Some(fixed) => slots[1].1 = fixed,
                    None if shape == b's' => slots.push(('i', of(third))),
                    None => {}
                }
                atoms.push((shape, slots));
            }
        }
        for _ in 0..draw.below(3) {
            let slots = vec![('a', draw.below(count)), ('b', draw.below(count))];
            atoms.push((b'e', slots));
        }
        atoms
    }

    fn draw_fixed(shape: u8, third: usize) -> Option<usize> {
        (shape == b'f').then_some(FIXED + third % 2)
    }

    /// Two structures are written alike once numbered exactly where some
    /// renaming takes one to the other, as trying every one finds, and one
    /// structure is written alike whatever its variables are called and
    /// however its atoms are listed.
    #[dialog_common::test]
    fn it_writes_one_structure_one_way_and_two_two_ways() {
        let mut draw = Draw(0x2545_f491_4f6c_dd1d);
        let mut by_exhausting: BTreeMap<(usize, Atoms), Atoms> = BTreeMap::new();
        let mut by_numbering: BTreeMap<(usize, Atoms), Atoms> = BTreeMap::new();
        let mut repeated = 0;
        for _ in 0..4000 {
            let count = 1 + draw.below(5);
            let atoms = random(&mut draw, count);
            let given: Vec<usize> = (0..count).collect();
            let listed: Vec<usize> = (0..atoms.len()).collect();
            let (known, _) = canonical(count, &atoms, &given, &listed);
            for _ in 0..3 {
                let (called, listed) = (draw.shuffled(count), draw.shuffled(atoms.len()));
                let (written, _) = canonical(count, &atoms, &called, &listed);
                assert_eq!(written, known, "{atoms:?} called {called:?}");
            }
            let least = exhausted(count, &atoms);
            let numbered = by_exhausting
                .entry((count, least.clone()))
                .or_insert(known.clone());
            assert_eq!(*numbered, known, "{atoms:?} is {least:?}");
            repeated += usize::from(by_numbering.contains_key(&(count, known.clone())));
            let exhausted = by_numbering.entry((count, known)).or_insert(least.clone());
            assert_eq!(*exhausted, least, "{atoms:?}");
        }
        assert!(by_exhausting.len() > 500, "{} apart", by_exhausting.len());
        assert!(repeated > 500, "{repeated} met again");
    }

    fn edge(shape: u8, one: usize, other: usize) -> (u8, Vec<(char, usize)>) {
        (shape, vec![('a', one), ('b', other)])
    }

    /// Structures too large to try every order of are written one way too, and
    /// with the few tries given: alike branches of a shared variable, by
    /// themselves and joined to each other; branches of alike branches, one of
    /// them other than the rest; rings; a set; two hubs that swap; two regular
    /// structures refining does not tell apart.
    #[dialog_common::test]
    fn it_writes_a_large_structure_one_way() {
        let branches = |count: usize| -> Atoms {
            let branch = |at| {
                [
                    edge(b'v', 0, 2 * at + 1),
                    edge(b'w', 2 * at + 1, 2 * at + 2),
                ]
            };
            (0..count).flat_map(branch).collect()
        };
        let mut paired = branches(40);
        paired.extend((0..20).map(|at| edge(b'p', 4 * at + 1, 4 * at + 3)));
        // 6 branches of a hub, each a hub of 5 leaves, one leaf of all marked.
        let nested = |marked: usize| -> Atoms {
            let hub = |at: usize| 1 + 6 * at;
            let mut atoms: Atoms = (0..6).map(|at| edge(b'h', 0, hub(at))).collect();
            let leaves = (0..6).flat_map(|at| (1..6).map(move |leaf| (at, leaf)));
            atoms.extend(leaves.map(|(at, leaf)| edge(b'l', hub(at), hub(at) + leaf)));
            atoms.push((b'm', vec![('a', marked)]));
            atoms
        };
        let ring = |start: usize, size: usize| {
            (0..size).map(move |at| edge(b'e', start + at, start + (at + 1) % size))
        };
        let rings: Atoms = (0..10).flat_map(|at| ring(at * 6, 6)).collect();
        let mut set: Atoms = vec![(b's', (0..24).map(|at| ('i', at)).collect())];
        set.extend((0..24).map(|at| (b'm', vec![('a', at)])));
        let mut hubs: Atoms = vec![edge(b'h', 0, 1), edge(b'h', 1, 0)];
        hubs.extend((2..62).map(|at| edge(b'l', at % 2, at)));
        let regular: Atoms = ring(0, 3).chain(ring(3, 3)).chain(ring(6, 6)).collect();
        let mut draw = Draw(7);
        for (what, count, atoms, most) in [
            ("branches", 2001, branches(1000), 0),
            ("paired", 81, paired, 200),
            ("nested", 37, nested(8), 0),
            ("rings", 60, rings, 60),
            ("set", 24, set, 1200),
            ("hubs", 62, hubs, 5),
            ("regular", 12, regular, 60),
        ] {
            let given: Vec<usize> = (0..count).collect();
            let listed: Vec<usize> = (0..atoms.len()).collect();
            let (known, cost) = canonical(count, &atoms, &given, &listed);
            println!("{what}: {cost:?}");
            assert!(cost.tried <= most, "{cost:?} for {what}");
            for _ in 0..3 {
                let (called, listed) = (draw.shuffled(count), draw.shuffled(atoms.len()));
                let (written, _) = canonical(count, &atoms, &called, &listed);
                assert_eq!(written, known, "{what}");
            }
        }
        // A leaf marked under another hub is the same; the hub itself is not.
        let plain: Vec<usize> = (0..37).collect();
        let written = |marked| canonical(37, &nested(marked), &plain, &plain).0;
        assert_eq!(written(8), written(33));
        assert_ne!(written(8), written(7));
    }

    /// The atoms with their variables called by `called` and listed by
    /// `listed`, and the variables.
    fn spelled(
        count: usize,
        atoms: &Atoms,
        called: &[usize],
        listed: &[usize],
    ) -> (Vec<String>, Vec<Atom>) {
        let name = |variable: usize| format!("v{:05}", called[variable]);
        let atoms = listed.iter().map(|&at| {
            let (shape, slots) = &atoms[at];
            let slots = slots.iter().map(|(key, of)| (key.to_string(), name(*of)));
            let mut slots: Vec<(String, String)> = slots.collect();
            slots.sort();
            Atom {
                shape: vec![*shape],
                slots,
            }
        });
        let atoms = atoms.collect();
        let mut locals: Vec<String> = (0..count).map(name).collect();
        locals.sort();
        (locals, atoms)
    }

    /// Cai, Fürer and Immerman's gadgets over a ladder of `rungs` closed in a
    /// ring: refining tells nothing apart until many variables are, so the
    /// search goes deep.
    fn gadgets(rungs: usize) -> (usize, Atoms) {
        let port = |corner: usize, port: usize, bit: usize| 10 * corner + 2 * port + bit;
        let mut atoms = Vec::new();
        for corner in 0..2 * rungs {
            for (at, even) in [[0, 0, 0], [0, 1, 1], [1, 0, 1], [1, 1, 0]]
                .iter()
                .enumerate()
            {
                let middle = 10 * corner + 6 + at;
                let ports = even.iter().enumerate();
                atoms.extend(ports.map(|(at, bit)| edge(b'e', middle, port(corner, at, *bit))));
            }
        }
        let mut join = |one: (usize, usize), other: (usize, usize)| {
            for bit in [0, 1] {
                let (one, other) = (port(one.0, one.1, bit), port(other.0, other.1, bit));
                atoms.extend([edge(b'e', one, other), edge(b'e', other, one)]);
            }
        };
        for rung in 0..rungs {
            let next = (rung + 1) % rungs;
            join((2 * rung, 0), (2 * next, 1));
            join((2 * rung + 1, 0), (2 * next + 1, 1));
            join((2 * rung, 2), (2 * rung + 1, 2));
        }
        (20 * rungs, atoms)
    }

    /// Structures refining tells nothing apart in at first are written one way:
    /// every variable is in as many slots of each key as any other. The points
    /// of the projective plane of order two are one, and telling two of them
    /// apart one after the other once gave both one colour.
    #[dialog_common::test]
    fn it_writes_a_regular_structure_one_way() {
        let mut draw = Draw(0x0123_4567_89ab_cdef);
        let line = |[a, b, c]: [usize; 3]| (b't', vec![('i', a), ('i', b), ('i', c)]);
        let plane: Atoms = (0..7)
            .map(|at| line([at, (at + 1) % 7, (at + 3) % 7]))
            .collect();
        let mut structures = vec![(7, plane)];
        for _ in 0..3000 {
            let count = 4 + draw.below(6);
            let mut atoms = Atoms::new();
            for shape in 0..1 + draw.below(2) {
                let keys = [['a', 'b', 'c'], ['i', 'i', 'i'], ['i', 'i', 'b']][draw.below(3)];
                let held = 2 + draw.below(2);
                let columns: Vec<Vec<usize>> = (0..held).map(|_| draw.shuffled(count)).collect();
                atoms.extend((0..count).map(|at| {
                    let slots = columns.iter().zip(keys).map(|(of, key)| (key, of[at]));
                    (b'a' + shape as u8, slots.collect())
                }));
            }
            structures.push((count, atoms));
        }
        for (count, atoms) in structures {
            let mut known = None;
            for _ in 0..6 {
                let (called, listed) = (draw.shuffled(count), draw.shuffled(atoms.len()));
                let (written, _) = canonical(count, &atoms, &called, &listed);
                assert_eq!(*known.get_or_insert(written.clone()), written, "{atoms:?}");
            }
        }
    }

    /// What a search is counted to cost says nothing of how the structure is
    /// written, so each writing is given up at the same bound: one step below
    /// what it takes.
    #[dialog_common::test]
    fn it_gives_up_every_writing_at_one_bound() {
        let mut draw = Draw(0x9e37_79b9_7f4a_7c15);
        let mut structures: Vec<(usize, Atoms)> = vec![gadgets(3), gadgets(5)];
        for _ in 0..200 {
            let count = 5 + draw.below(5);
            let columns = [draw.shuffled(count), draw.shuffled(count)];
            let edges = columns
                .iter()
                .flat_map(|to| (0..count).map(|at| edge(b'e', at, to[at])));
            structures.push((count, edges.collect()));
        }
        for _ in 0..500 {
            let count = 3 + draw.below(8);
            structures.push((count, random(&mut draw, count)));
        }
        let mut searched = 0;
        for (count, atoms) in structures {
            let atoms: Atoms = atoms
                .into_iter()
                .filter(|(_, slots)| slots.iter().all(|(_, of)| *of < count))
                .collect();
            let mut steps = None;
            for _ in 0..4 {
                let (called, listed) = (draw.shuffled(count), draw.shuffled(atoms.len()));
                let (locals, given) = spelled(count, &atoms, &called, &listed);
                let (order, cost) = numbered(&locals, &given, usize::MAX);
                assert!(order.is_some());
                assert_eq!(*steps.get_or_insert(cost.steps), cost.steps, "{atoms:?}");
                assert!(numbered(&locals, &given, cost.steps).0.is_some());
                if cost.steps > 0 {
                    assert!(numbered(&locals, &given, cost.steps - 1).0.is_none());
                    searched += 1;
                }
            }
        }
        assert!(searched > 400, "{searched} searched");
    }

    /// Two parts a symmetry swaps are searched once: what the gadgets cost
    /// grows with a power of their size, where it grew tenfold for every four
    /// rungs.
    #[dialog_common::test]
    fn it_searches_a_part_once_however_often_it_is_met() {
        for (rungs, most) in [(4, 40), (8, 90), (16, 300)] {
            let (count, atoms) = gadgets(rungs);
            let given: Vec<usize> = (0..count).collect();
            let listed: Vec<usize> = (0..atoms.len()).collect();
            let (locals, given) = spelled(count, &atoms, &given, &listed);
            let (order, cost) = numbered(&locals, &given, SEARCH_BOUND);
            assert!(order.is_some() && cost.tried <= most, "{rungs}: {cost:?}");
        }
    }

    /// Ten thousand variables of one set are ten thousand parts, and none has
    /// to be tried.
    #[dialog_common::test]
    fn it_orders_ten_thousand_alike_variables() {
        let count = 10_000;
        let mut atoms: Atoms = vec![(b's', (0..count).map(|at| ('i', at)).collect())];
        atoms.extend((0..count).map(|at| (b'm', vec![('a', at)])));
        let given: Vec<usize> = (0..count).collect();
        let listed: Vec<usize> = (0..atoms.len()).collect();
        let (locals, given) = spelled(count, &atoms, &given, &listed);
        let (order, cost) = numbered(&locals, &given, SEARCH_BOUND);
        assert_eq!(order.map(|order| order.len()), Some(count));
        assert_eq!((cost.steps, cost.tried), (0, 0));
    }

    /// How deep the search goes takes no stack: one that is thirty parts deep
    /// ends on a thread with 64 KiB, less than a recursion of that depth took.
    /// The browser's stack can't be set, so there the same structure is
    /// numbered by `it_searches_a_part_once_however_often_it_is_met`.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_goes_deep_on_a_small_stack() {
        let (count, atoms) = gadgets(16);
        let given: Vec<usize> = (0..count).collect();
        let listed: Vec<usize> = (0..atoms.len()).collect();
        let (locals, given) = spelled(count, &atoms, &given, &listed);
        let small = Builder::new().stack_size(64 * 1024);
        let search = small.spawn(move || numbered(&locals, &given, SEARCH_BOUND));
        let (order, cost) = search.expect("a thread").join().expect("no overflow");
        assert!(order.is_some() && cost.deepest >= 30, "{cost:?}");
    }
}
