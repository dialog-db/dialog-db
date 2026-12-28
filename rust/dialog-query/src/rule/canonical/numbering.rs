//! The order a rule's variables are numbered in ([`labelling`]).

use std::collections::{BTreeMap, BTreeSet};

use super::{Atom, Colour, Occurrences, SEARCH_BOUND, hash, neighbours};

/// The variables `locals`, which occur in `atoms`, in an order that says
/// nothing of what they are called nor of the order the atoms are in: under
/// other names, or with the atoms listed otherwise, each place goes to the
/// same variable, or to one that takes its place in a renaming that leaves
/// the atoms what they are. Named by it, two writings of one structure read
/// alike, and two structures never do.
///
/// The variables refining tells from every other come first, in the order of
/// their colours. Without them the rest falls into parts, which share no
/// variable with each other. Each part is ordered by itself, the same way, and
/// the parts are sorted by their forms: what is written of a part once its
/// variables are numbered. Two parts of one form are one part written twice
/// and may stand either way. So a rule of a thousand alike branches is a
/// thousand small parts, and costs a thousand times one.
///
/// A part refining tells nothing apart in (a ring) is ordered by trying: each
/// variable of one colour is told apart in turn, the part refined again and
/// ordered, and the least form wins. One a symmetry takes a tried one to is
/// not tried.
///
/// `None` where one part has more than [`SEARCH_BOUND`] forms to choose from,
/// which no writing of it changes.
pub fn labelling(locals: &[String], atoms: &[Atom]) -> Option<Vec<String>> {
    numbered(locals, atoms).0
}

/// The order, and how many variables were told apart by trying to find it.
fn numbered(locals: &[String], atoms: &[Atom]) -> (Option<Vec<String>>, usize) {
    let occurrences = Occurrences::new(locals, atoms);
    let colours = super::refine(super::initial(&occurrences), &occurrences);
    let places: Vec<usize> = (0..locals.len()).collect();
    let mut numbering = Numbering {
        occurrences: &occurrences,
        colours,
        at: vec![None; locals.len()],
        tried: 0,
    };
    let order = numbering.number(&places, false).map(|numbered| {
        let order = numbered.order.into_iter();
        order.map(|place| locals[place].clone()).collect()
    });
    (order, numbering.tried)
}

/// The most variables told apart to order one body: a guard against a search
/// that would not end, which no rule measured comes near.
const LIMIT: usize = SEARCH_BOUND * 1024;

struct Numbering<'w> {
    occurrences: &'w Occurrences<'w>,
    /// Of each place, as far as it is told apart where the search stands.
    colours: Vec<Colour>,
    /// Of each place of the part looked at, where it stands in it; `None`
    /// between looks.
    at: Vec<Option<usize>>,
    /// How many variables were told apart by trying.
    tried: usize,
}

/// A part ordered.
struct Numbered {
    order: Vec<usize>,
    /// How many forms its order was chosen from.
    forms: usize,
    /// Places a symmetry of the part takes into one another.
    joined: Vec<(usize, usize)>,
}

/// What a slot holds, seen from a part.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Beside<'w> {
    /// A name that is no variable to number.
    Fixed(&'w str),
    /// A variable told apart from every other before the part was looked at.
    Outside(Colour),
    /// A variable of the part, by its number.
    Inner(usize),
}

/// What is written of a part whose variables are numbered: its atoms, sorted,
/// each its shape and its slots, those under one key in no order.
type Form<'w> = Vec<(&'w [u8], Vec<(&'w str, Beside<'w>)>)>;

impl<'w> Numbering<'w> {
    /// Order the variables at `places`, which share atoms with none but them
    /// and those told apart from every other. Where it has to try, `quick`
    /// tries one variable alone: the order then says which of several it took,
    /// so it shows two parts alike and never two that differ.
    fn number(&mut self, places: &[usize], quick: bool) -> Option<Numbered> {
        let mut classes: BTreeMap<Colour, Vec<usize>> = BTreeMap::new();
        for &place in places {
            classes.entry(self.colours[place]).or_default().push(place);
        }
        let mut numbered = Numbered {
            order: Vec::with_capacity(places.len()),
            forms: 1,
            joined: Vec::new(),
        };
        let mut rest = Vec::new();
        for class in classes.values() {
            match class.as_slice() {
                [only] => numbered.order.push(*only),
                tied => rest.extend_from_slice(tied),
            }
        }
        let mut parts: Vec<(Form<'w>, Vec<usize>)> = Vec::new();
        for part in self.parts(&rest) {
            let part = if part.len() == places.len() {
                self.choose(&classes, quick)?
            } else {
                self.number(&part, quick)?
            };
            numbered.forms = numbered.forms.max(part.forms);
            numbered.joined.extend(part.joined);
            parts.push((self.form(&part.order), part.order));
        }
        parts.sort();
        for pair in parts.windows(2) {
            if pair[0].0 == pair[1].0 {
                let (one, other) = (pair[0].1.iter(), pair[1].1.iter());
                numbered.joined.extend(one.copied().zip(other.copied()));
            }
        }
        numbered.order.extend(parts.into_iter().flat_map(|it| it.1));
        Some(numbered)
    }

    /// The parts `rest` falls into: two variables are of one where an atom
    /// holds both.
    fn parts(&mut self, rest: &[usize]) -> Vec<Vec<usize>> {
        self.stand(rest);
        let mut joined = Joined::default();
        for (at, &place) in rest.iter().enumerate() {
            for &(atom, _) in &self.occurrences.of[place] {
                let places = self.occurrences.places[atom].iter().flatten();
                // Each is joined to the first of its atom that is of the rest.
                if let Some(first) = places.copied().find_map(|place| self.at[place]) {
                    joined.join([(first, at)]);
                }
            }
        }
        self.leave(rest);
        let mut parts: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (at, &place) in rest.iter().enumerate() {
            parts.entry(joined.find(at)).or_default().push(place);
        }
        parts.into_values().collect()
    }

    /// Order a part of which no variable is told apart from every other, its
    /// variables by colour in `classes`, by telling apart each of the smallest
    /// class in turn.
    fn choose(&mut self, classes: &BTreeMap<Colour, Vec<usize>>, quick: bool) -> Option<Numbered> {
        let class = classes.values().min_by_key(|class| class.len())?;
        let places: Vec<usize> = classes.values().flatten().copied().collect();
        let given: Vec<Colour> = places.iter().map(|&place| self.colours[place]).collect();
        if quick {
            let numbered = self.apart(&places, class[0], true)?;
            self.restore(&places, &given);
            return Some(numbered);
        }
        let mut orbits = Joined::default();
        let mut tried: Vec<usize> = Vec::new();
        let mut glimpsed: BTreeMap<Form<'w>, Vec<usize>> = BTreeMap::new();
        let mut known: BTreeMap<Form<'w>, Vec<usize>> = BTreeMap::new();
        let mut forms = 0;
        for &place in class {
            if tried.iter().any(|&tried| orbits.same(tried, place)) {
                continue;
            }
            tried.push(place);
            // Most often it is one a symmetry takes a tried one to, and a
            // glimpse shows that at a part of the cost.
            let glimpse = self.apart(&places, place, true)?;
            self.restore(&places, &given);
            let form = self.form(&glimpse.order);
            if let Some(earlier) = glimpsed.get(&form) {
                orbits.join(earlier.iter().copied().zip(glimpse.order));
                continue;
            }
            glimpsed.insert(form, glimpse.order);
            let numbered = self.apart(&places, place, false)?;
            self.restore(&places, &given);
            // What leaves the part as it is with this one told apart leaves it
            // so without.
            orbits.join(numbered.joined);
            let form = self.form(&numbered.order);
            if let Some(earlier) = known.get(&form) {
                orbits.join(earlier.iter().copied().zip(numbered.order));
                continue;
            }
            forms += numbered.forms;
            if forms > SEARCH_BOUND {
                return None;
            }
            known.insert(form, numbered.order);
        }
        let (_, order) = known.pop_first()?;
        Some(Numbered {
            order,
            forms,
            joined: orbits.pairs(),
        })
    }

    /// Order `places` with the one at `place` told apart. The colours are left
    /// as that made them.
    fn apart(&mut self, places: &[usize], place: usize, quick: bool) -> Option<Numbered> {
        self.tried += 1;
        if self.tried > LIMIT {
            return None;
        }
        self.colours[place] = hash(&[b"!", &self.colours[place]]);
        self.refine(places);
        self.number(places, quick)
    }

    fn restore(&mut self, places: &[usize], given: &[Colour]) {
        for (&place, colour) in places.iter().zip(given) {
            self.colours[place] = *colour;
        }
    }

    /// Refine the colours of `places`, whatever stands beside them keeping its
    /// own, until they tell no more apart.
    fn refine(&mut self, places: &[usize]) {
        let count = |colours: &[Colour]| {
            let held = places.iter().map(|&place| &colours[place]);
            held.collect::<BTreeSet<_>>().len()
        };
        let mut distinct = count(&self.colours);
        while distinct < places.len() {
            let mut around: BTreeMap<usize, Colour> = BTreeMap::new();
            let mut next = Vec::with_capacity(places.len());
            for &place in places {
                let of = &self.occurrences.of[place];
                let mut occurring: Vec<Colour> = Vec::with_capacity(of.len());
                for (&(atom, _), mark) in of.iter().zip(self.occurrences.marks(place)) {
                    let around = around.entry(atom).or_insert_with(|| {
                        let beside = neighbours(self.occurrences, atom, &self.colours);
                        super::hash_all(&beside)
                    });
                    occurring.push(hash(&[mark, around]));
                }
                occurring.sort_unstable();
                next.push(hash(&[&self.colours[place], &super::hash_all(&occurring)]));
            }
            self.restore(places, &next);
            let refined = count(&self.colours);
            if refined == distinct {
                return;
            }
            distinct = refined;
        }
    }

    /// What is written of the part whose variables are numbered as `order`
    /// lists them.
    fn form(&mut self, order: &[usize]) -> Form<'w> {
        self.stand(order);
        let occurrences = self.occurrences;
        let atoms: BTreeSet<usize> = order
            .iter()
            .flat_map(|&place| occurrences.of[place].iter().map(|&(atom, _)| atom))
            .collect();
        let mut form: Form<'w> = atoms
            .into_iter()
            .map(|index| {
                let atom = &occurrences.atoms[index];
                let slots = atom.slots.iter().zip(&occurrences.places[index]);
                let mut slots: Vec<(&str, Beside<'_>)> = slots
                    .map(|((key, name), place)| {
                        let beside = match place {
                            None => Beside::Fixed(name),
                            Some(place) => match self.at[*place] {
                                Some(at) => Beside::Inner(at),
                                None => Beside::Outside(self.colours[*place]),
                            },
                        };
                        (key.as_str(), beside)
                    })
                    .collect();
                slots.sort_unstable();
                (atom.shape.as_slice(), slots)
            })
            .collect();
        form.sort_unstable();
        self.leave(order);
        form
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

    pub(super) fn join(&mut self, pairs: impl IntoIterator<Item = (usize, usize)>) {
        for (one, other) in pairs {
            let (one, other) = (self.find(one), self.find(other));
            if one != other {
                self.parent.insert(one.max(other), one.min(other));
            }
        }
    }

    fn same(&self, one: usize, other: usize) -> bool {
        self.find(one) == self.find(other)
    }

    fn pairs(self) -> Vec<(usize, usize)> {
        self.parent.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Atom, numbered};
    use std::collections::{BTreeMap, BTreeSet};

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
    fn canonical(
        count: usize,
        atoms: &Atoms,
        called: &[usize],
        listed: &[usize],
    ) -> (Atoms, usize) {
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
        let (order, tried) = numbered(&locals, &given);
        let order = order.expect("within the bound");
        assert_eq!(order.iter().collect::<BTreeSet<_>>().len(), count);
        let at: BTreeMap<&String, usize> = order.iter().zip(0..).collect();
        let to: Vec<usize> = (0..count).map(|variable| at[&name(variable)]).collect();
        (written(atoms, &to), tried)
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
            let (known, tried) = canonical(count, &atoms, &given, &listed);
            assert!(tried <= most, "{tried} tried for {what}");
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
}
