//! The numbering of a core form's variables, stated plainly: a colour
//! for each variable from the places it stands, refinement until no
//! group splits, numbers in the order of the colours, and, among
//! variables still alike, each tried in turn and the smallest whole
//! kept. It is written here from that statement and not from the
//! engine's search (`rule::canonical::labelling`), which `label.rs`
//! calls, so that the two can be held against each other.
//!
//! Two ways of hashing are measured. [`Hash::Engine`] hashes what the
//! engine's search hashes, part for part, so its numbers are the
//! search's wherever the statement is the search. [`Hash::Reference`]
//! uses the value's reference and nothing else: a premise and a path
//! enter by their references, a colour is the reference of the bytes
//! its parts are, and wholes are compared by their references. A
//! second implementation then needs no encoding of a value as bytes
//! and no hash but the one it already has.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Value;

use super::label::{quoted, renamed, variable};
use super::value::{Form, Layout, bytes, form, list, text};

type Colour = [u8; 32];

/// What a colour is a hash of.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Hash {
    /// blake3 over parts, each after its length, of the bytes the
    /// engine's search is given by `label.rs`: wholes compared by the
    /// bytes of the value.
    Engine,
    /// The reference of a value made of the parts: wholes compared by
    /// their references.
    Reference,
}

/// How the numbering is done.
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub hash: Hash,
    /// Refine after the first colours and after each variable is set
    /// apart. Without it the search alone parts the variables.
    pub refine: bool,
    /// Of variables still alike, try one of any two that are mirrors
    /// (see [`Search::mirror`]).
    pub mirrors: bool,
    /// The most wholes tried.
    pub bound: usize,
}

/// Where the time of a numbering goes.
#[derive(Default)]
pub struct Clock {
    pub places: Duration,
    pub colours: Duration,
    pub search: Duration,
    pub naming: Duration,
}

/// A form numbered, and what the numbering met.
pub struct Numbered {
    pub value: Value,
    pub variables: usize,
    /// Variables that share a colour with another after the first
    /// colours alone, and after refinement.
    pub alike_at_first: usize,
    pub alike: usize,
    /// Rounds of the first refinement.
    pub rounds: usize,
    /// Wholes tried, and how many of them differ.
    pub tried: usize,
    pub spellings: usize,
}

/// One place a variable stands in a premise: the path to it, as
/// `label.rs` spells it or as the reference of the value its steps
/// are, and the variable.
struct Slot {
    path: Vec<u8>,
    variable: usize,
}

/// A member of one of the rule's sets with its variables blanked, under
/// the key of its set: its bytes or its reference, and the places of
/// its variables in the order of their paths.
struct Atom {
    shape: Vec<u8>,
    slots: Vec<Slot>,
}

fn walk(
    layout: Layout,
    value: &Value,
    path: &str,
    steps: &mut Vec<Value>,
    into: &mut Vec<(String, Vec<Value>, String)>,
) -> Result<()> {
    match form(layout, value) {
        Form::Scalar(scalar) => {
            if let Some(variable) = variable(&scalar) {
                into.push((path.to_string(), steps.clone(), variable.to_string()));
            }
        }
        Form::Call(parts) if quoted(&parts) => {}
        Form::Call(parts) | Form::Tuple(parts) => {
            for (at, part) in parts.iter().enumerate() {
                steps.push(Value::UnsignedInt(at as u128));
                walk(layout, part, &format!("{path}/{at:04}"), steps, into)?;
                steps.pop();
            }
        }
        Form::Set(members) => {
            let before = into.len();
            for member in &members {
                walk(layout, member, path, steps, into)?;
            }
            if into.len() > before {
                bail!("a variable inside a set of a premise");
            }
        }
        Form::Map(entries) => {
            for (key, value) in &entries {
                let spelled = bytes(key)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                steps.push(key.clone());
                walk(layout, value, &format!("{path}/{spelled}"), steps, into)?;
                steps.pop();
            }
        }
    }
    Ok(())
}

/// The variables of a rule in name order, and its atoms.
fn atoms(layout: Layout, hash: Hash, value: &Value) -> Result<(Vec<String>, Vec<Atom>)> {
    let Form::Call(parts) = form(layout, value) else {
        bail!("a rule is a call");
    };
    let [_, held] = parts.as_slice() else {
        bail!("a rule is a word and a struct");
    };
    let Form::Map(entries) = form(layout, held) else {
        bail!("a rule holds a struct");
    };
    let hole = |_: &str| Ok("?".to_string());
    let mut found = Vec::new();
    for (key, entry) in &entries {
        let members = match form(layout, entry) {
            Form::Set(members) => members,
            _ => vec![entry.clone()],
        };
        for member in members {
            let mut slots = Vec::new();
            walk(layout, &member, "", &mut Vec::new(), &mut slots)?;
            let shape = list(vec![key.clone(), renamed(layout, &member, &hole)?])?;
            found.push((shape, slots));
        }
    }
    let locals: BTreeSet<String> = found
        .iter()
        .flat_map(|(_, slots)| slots.iter().map(|(_, _, name)| name.clone()))
        .collect();
    let locals: Vec<String> = locals.into_iter().collect();
    let atoms = found
        .into_iter()
        .map(|(shape, slots)| {
            let mut slots = slots
                .into_iter()
                .map(|(path, steps, name)| {
                    Ok(Slot {
                        path: match hash {
                            Hash::Engine => path.into_bytes(),
                            Hash::Reference => list(steps)?.reference().as_bytes().to_vec(),
                        },
                        variable: locals
                            .binary_search(&name)
                            .map_err(|_| anyhow!("`{name}` is no variable of the rule"))?,
                    })
                })
                .collect::<Result<Vec<Slot>>>()?;
            slots.sort_by(|a, b| a.path.cmp(&b.path));
            Ok(Atom {
                shape: match hash {
                    Hash::Engine => bytes(&shape),
                    Hash::Reference => shape.reference().as_bytes().to_vec(),
                },
                slots,
            })
        })
        .collect::<Result<_>>()?;
    Ok((locals, atoms))
}

/// blake3 over `parts`, each after its length: the engine's.
fn blake(parts: &[&[u8]]) -> Colour {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    *hasher.finalize().as_bytes()
}

/// The reference of the bytes `parts` are, one after another. Every
/// part given is a reference or a colour, so of one length, and
/// nothing is needed between them.
fn joined(parts: &[&[u8]]) -> Colour {
    let mut colour = [0u8; 32];
    colour.copy_from_slice(Value::Bytes(parts.concat()).reference().as_bytes());
    colour
}

fn count(colours: &[Colour]) -> usize {
    colours.iter().collect::<BTreeSet<_>>().len()
}

/// The groups of one colour, in the order of the colours.
fn classes(colours: &[Colour]) -> Vec<Vec<usize>> {
    let mut by_colour: BTreeMap<&Colour, Vec<usize>> = BTreeMap::new();
    for (at, colour) in colours.iter().enumerate() {
        by_colour.entry(colour).or_default().push(at);
    }
    by_colour.into_values().collect()
}

fn alike(colours: &[Colour]) -> usize {
    classes(colours)
        .iter()
        .filter(|members| members.len() > 1)
        .map(Vec::len)
        .sum()
}

/// A rule's atoms and where each variable stands in them.
struct Colouring {
    hash: Hash,
    atoms: Vec<Atom>,
    of: Vec<Vec<(usize, usize)>>,
}

impl Colouring {
    fn hash(&self, parts: &[&[u8]]) -> Colour {
        match self.hash {
            Hash::Engine => blake(parts),
            Hash::Reference => joined(parts),
        }
    }

    /// (a) A place: the premise with its variables blanked, under the
    /// key of its set, and the path to the variable.
    fn place(&self, atom: &Atom, slot: &Slot) -> Colour {
        self.hash(&[&atom.shape, &slot.path])
    }

    /// A colour of sorted colours, after the variable's own if it has
    /// one yet.
    fn fold(&self, own: Option<&Colour>, sorted: &[Colour]) -> Colour {
        let parts: Vec<&[u8]> = own
            .into_iter()
            .chain(sorted)
            .map(|colour| colour.as_slice())
            .collect();
        self.hash(&parts)
    }

    /// (a) A variable's first colour: its places, sorted.
    fn first(&self) -> Vec<Colour> {
        self.of
            .iter()
            .map(|of| {
                let mut places: Vec<Colour> = of
                    .iter()
                    .map(|&(at, slot)| self.place(&self.atoms[at], &self.atoms[at].slots[slot]))
                    .collect();
                places.sort_unstable();
                self.fold(None, &places)
            })
            .collect()
    }

    /// (b) One round: a variable's colour is its own and, sorted, for
    /// each place it stands, the place with the colours of every
    /// variable of that premise in the order of their paths. The
    /// engine's hashes each of those colours with its path first.
    fn round(&self, colours: &[Colour]) -> Vec<Colour> {
        let beside: Vec<Vec<Colour>> = self
            .atoms
            .iter()
            .map(|atom| {
                atom.slots
                    .iter()
                    .map(|slot| match self.hash {
                        Hash::Engine => blake(&[&slot.path, &colours[slot.variable]]),
                        Hash::Reference => colours[slot.variable],
                    })
                    .collect()
            })
            .collect();
        self.of
            .iter()
            .zip(colours)
            .map(|(of, own)| {
                let mut occurring: Vec<Colour> = of
                    .iter()
                    .map(|&(at, slot)| {
                        let (atom, slot) = (&self.atoms[at], &self.atoms[at].slots[slot]);
                        let place;
                        let mut parts: Vec<&[u8]> = match self.hash {
                            Hash::Engine => vec![&atom.shape, &slot.path],
                            Hash::Reference => {
                                place = self.place(atom, slot);
                                vec![&place]
                            }
                        };
                        parts.extend(beside[at].iter().map(|colour| colour.as_slice()));
                        self.hash(&parts)
                    })
                    .collect();
                occurring.sort_unstable();
                self.fold(Some(own), &occurring)
            })
            .collect()
    }

    /// (b) Rounds until one splits no group; how many it took.
    fn refine(&self, mut colours: Vec<Colour>) -> (Vec<Colour>, usize) {
        let mut distinct = count(&colours);
        let mut rounds = 0;
        loop {
            colours = self.round(&colours);
            rounds += 1;
            let refined = count(&colours);
            if refined == distinct {
                return (colours, rounds);
            }
            distinct = refined;
        }
    }

    /// (d) A variable set apart from those it was alike.
    fn apart(&self, own: &Colour) -> Colour {
        match self.hash {
            Hash::Engine => blake(&[b"!", own]),
            Hash::Reference => joined(&[text("!").reference().as_bytes(), own]),
        }
    }
}

struct Search<'a> {
    layout: Layout,
    value: &'a Value,
    locals: &'a [String],
    colouring: &'a Colouring,
    plan: Plan,
    tried: usize,
    past: bool,
    only: Option<Value>,
    spellings: BTreeMap<Vec<u8>, Value>,
    naming: Duration,
}

impl Search<'_> {
    fn under(&self, names: &BTreeMap<&str, String>) -> Result<Value> {
        renamed(self.layout, self.value, &|name| {
            names
                .get(name)
                .cloned()
                .ok_or_else(|| anyhow!("`{name}` was given no name"))
        })
    }

    /// Whether two variables of one group are mirrors, given the
    /// colours each leaves when it is the one set apart. A variable
    /// that has a colour to itself after the one goes to the variable
    /// that has that colour to itself after the other; a variable so
    /// reached that is not itself sent goes back to the one sent to
    /// it; every other stays. If that is an exchange of the variables
    /// under which each keeps the colour it had, and renaming them so
    /// leaves the form as it was, what follows from the one is what
    /// follows from the other under other names: every whole under
    /// the one is a whole under the other.
    fn mirror(&self, one: &[Colour], other: &[Colour]) -> Result<bool> {
        let alone = |colours: &[Colour]| -> BTreeMap<Colour, usize> {
            let mut held: BTreeMap<Colour, Vec<usize>> = BTreeMap::new();
            for (at, colour) in colours.iter().enumerate() {
                held.entry(*colour).or_default().push(at);
            }
            held.into_iter()
                .filter(|(_, held)| held.len() == 1)
                .map(|(colour, held)| (colour, held[0]))
                .collect()
        };
        let (here, there) = (alone(one), alone(other));
        let mut to: Vec<Option<usize>> = vec![None; one.len()];
        for (colour, at) in &here {
            let Some(into) = there.get(colour) else {
                return Ok(false);
            };
            to[*at] = Some(*into);
        }
        for at in here.values() {
            if let Some(into) = to[*at]
                && to[into].is_none()
            {
                to[into] = Some(*at);
            }
        }
        let to: Vec<usize> = to
            .into_iter()
            .enumerate()
            .map(|(at, into)| into.unwrap_or(at))
            .collect();
        let mut taken = vec![false; to.len()];
        for (at, into) in to.iter().enumerate() {
            if taken[*into] || other[*into] != one[at] {
                return Ok(false);
            }
            taken[*into] = true;
        }
        let exchanged = renamed(self.layout, self.value, &|name| {
            let at = self
                .locals
                .binary_search_by(|local| local.as_str().cmp(name))
                .map_err(|_| anyhow!("`{name}` is no variable of the rule"))?;
            Ok(self.locals[to[at]].clone())
        })?;
        Ok(&exchanged == self.value)
    }

    fn search(&mut self, colours: Vec<Colour>, depth: usize) -> Result<()> {
        let classes = classes(&colours);
        let Some(tied) = classes.iter().find(|members| members.len() > 1) else {
            return self.leaf(&classes, depth);
        };
        // (d) Each of the group set apart in turn, and refined.
        let splits: Vec<Vec<Colour>> = tied
            .iter()
            .map(|&at| {
                let mut split = colours.clone();
                split[at] = self.colouring.apart(&split[at]);
                match self.plan.refine {
                    true => self.colouring.refine(split).0,
                    false => split,
                }
            })
            .collect();
        // Members joined by mirrors, directly or through others, are
        // one kind, whichever order they are met in: every two not yet
        // of one kind are asked.
        let mut kind: Vec<usize> = (0..splits.len()).collect();
        if self.plan.mirrors {
            for later in 1..splits.len() {
                for earlier in 0..later {
                    if kind[earlier] != kind[later]
                        && self.mirror(&splits[earlier], &splits[later])?
                    {
                        let (from, into) = (kind[later], kind[earlier]);
                        kind.iter_mut()
                            .filter(|kind| **kind == from)
                            .for_each(|kind| *kind = into);
                    }
                }
            }
        }
        for (member, split) in splits.into_iter().enumerate() {
            if self.past {
                break;
            }
            // One of each kind is tried: the first met of it.
            if kind[member] == member {
                self.search(split, depth + 1)?;
            }
        }
        Ok(())
    }

    /// (c) Every variable has a colour of its own: numbers in the order
    /// of the colours, and the whole so named is one to compare.
    fn leaf(&mut self, classes: &[Vec<usize>], depth: usize) -> Result<()> {
        self.tried += 1;
        if self.tried > self.plan.bound {
            self.past = true;
            return Ok(());
        }
        let began = Instant::now();
        let names: BTreeMap<&str, String> = classes
            .iter()
            .flatten()
            .enumerate()
            .map(|(number, &at)| (self.locals[at].as_str(), format!("?{number}")))
            .collect();
        let value = self.under(&names)?;
        if depth == 0 {
            self.only = Some(value);
        } else {
            let weight = match self.plan.hash {
                Hash::Engine => bytes(&value),
                Hash::Reference => value.reference().as_bytes().to_vec(),
            };
            self.spellings.entry(weight).or_insert(value);
        }
        self.naming += began.elapsed();
        Ok(())
    }
}

/// `value` with its variables numbered as `plan` says; `None` where
/// more wholes would be tried than its bound.
pub fn numbered(
    layout: Layout,
    value: &Value,
    plan: Plan,
    clock: &mut Clock,
) -> Result<Option<Numbered>> {
    let began = Instant::now();
    let (locals, atoms) = atoms(layout, plan.hash, value)?;
    let mut of = vec![Vec::new(); locals.len()];
    for (at, atom) in atoms.iter().enumerate() {
        for (slot, held) in atom.slots.iter().enumerate() {
            of[held.variable].push((at, slot));
        }
    }
    let colouring = Colouring {
        hash: plan.hash,
        atoms,
        of,
    };
    clock.places += began.elapsed();

    let began = Instant::now();
    let first = colouring.first();
    let alike_at_first = alike(&first);
    let (colours, rounds) = match plan.refine {
        true => colouring.refine(first),
        false => (first, 0),
    };
    clock.colours += began.elapsed();

    let began = Instant::now();
    let mut search = Search {
        layout,
        value,
        locals: &locals,
        colouring: &colouring,
        plan,
        tried: 0,
        past: false,
        only: None,
        spellings: BTreeMap::new(),
        naming: Duration::ZERO,
    };
    let alike = alike(&colours);
    search.search(colours, 0)?;
    clock.naming += search.naming;
    clock.search += began.elapsed() - search.naming;
    if search.past {
        return Ok(None);
    }
    let spellings = search.spellings.len().max(1);
    let value = match search.only {
        Some(only) => only,
        None => search
            .spellings
            .into_values()
            .next()
            .ok_or_else(|| anyhow!("a search with no whole"))?,
    };
    Ok(Some(Numbered {
        value,
        variables: locals.len(),
        alike_at_first,
        alike,
        rounds,
        tried: search.tried,
        spellings,
    }))
}

/// The most wholes a search here may try: the engine's bound on the
/// spellings a search may find (`SEARCH_BOUND`).
const BOUND: usize = 1024;

fn plan(hash: Hash, refine: bool, mirrors: bool) -> Plan {
    Plan {
        hash,
        refine,
        mirrors,
        bound: BOUND,
    }
}

/// The figures the corpus gives, pinned: see the test below.
#[rustfmt::skip]
const FIGURES: [usize; 16] = [24896, 14594, 49, 11, 48, 11, 0, 0, 1, 2, 8, 8, 2, 9591, 9693, 9673];

/// The plain statement numbers every rule of the corpus as the engine's
/// search does, and here is how often each of its steps has work to do.
///
/// For each value of the corpus, under the decided layout:
///
/// - hashing what the engine's search hashes, the statement gives the
///   value `label.rs` gives through the engine's search: with the rule
///   of mirrors, which keeps every rule within the bound, and without
///   it wherever the search then stays within the bound;
/// - hashing by the value's reference alone it finds as many variables
///   alike at each step, and gives one value, after as many wholes
///   tried, whatever the variables were named; that value is numbered
///   otherwise than the engine's for the rules counted;
/// - counted: rules whose variables are not all apart after the first
///   colours, and after refinement; of the latter, those where every
///   choice gives one whole (a symmetry) and those where the choice
///   changes the whole (a search is needed); the most wholes tried
///   with and without the rule of mirrors; the rules that without it,
///   or without refinement, pass the bound.
///
/// The figures, in the order pinned: rules; rules of more than one
/// variable; rules with variables alike after the first colours; after
/// refinement; the most variables alike in one rule; rules where every
/// choice gives one whole; rules where the choice changes the whole,
/// hashing as the engine and by reference; the most wholes tried with
/// mirrors; the most without, among rules within the bound; rules past
/// the bound without mirrors; rules past it without refinement; the
/// most rounds of the first refinement, the last of which splits
/// nothing; rules numbered otherwise by reference than by the engine's
/// search over the value; rules numbered otherwise than the engine
/// numbers them today, by reference and by its search over the value.
#[test]
fn the_plain_numbering_is_the_searchs_for_every_rule() -> Result<()> {
    use super::label;
    use super::value::shown;
    use super::version::values;

    let layout = Layout::TwoKinds;
    let mut clock = Clock::default();
    let (mut rules, mut several) = (0, 0);
    let (mut alike_at_first, mut alike, mut symmetric, mut searched) = (0, 0, 0, 0);
    let (mut most_mirrors, mut most_plain, mut past_plain) = (0, 0, 0);
    let (mut past_unrefined, mut most_rounds) = (0, 0);
    let (mut otherwise, mut searched_by_reference) = (0, 0);
    let (mut than_today, mut search_than_today) = (0, 0);
    let mut most_alike = 0;
    let mut rounds: BTreeMap<usize, usize> = BTreeMap::new();
    let mut needing: Vec<(usize, String, usize)> = Vec::new();
    for (_, value) in values()? {
        rules += 1;
        let search = label::canonical(layout, &value)?
            .ok_or_else(|| anyhow!("the engine's search refuses {}", shown(&value)))?;
        let mirrors = numbered(layout, &value, plan(Hash::Engine, true, true), &mut clock)?
            .ok_or_else(|| anyhow!("past the bound with mirrors: {}", shown(&value)))?;
        assert_eq!(mirrors.value, search, "{}", shown(&value));
        match numbered(layout, &value, plan(Hash::Engine, true, false), &mut clock)? {
            Some(plain) => {
                assert_eq!(plain.value, search, "{}", shown(&value));
                assert_eq!(plain.spellings, mirrors.spellings);
                most_plain = most_plain.max(plain.tried);
            }
            None => past_plain += 1,
        }
        if numbered(layout, &value, plan(Hash::Engine, false, true), &mut clock)?.is_none() {
            past_unrefined += 1;
        }

        let by_reference = numbered(
            layout,
            &value,
            plan(Hash::Reference, true, true),
            &mut clock,
        )?
        .ok_or_else(|| anyhow!("past the bound by reference: {}", shown(&value)))?;
        assert_eq!(
            (by_reference.alike_at_first, by_reference.alike),
            (mirrors.alike_at_first, mirrors.alike)
        );
        let renamed = label::scrambled(layout, &value, 1)?;
        let again = numbered(
            layout,
            &renamed,
            plan(Hash::Reference, true, true),
            &mut clock,
        )?
        .ok_or_else(|| anyhow!("past the bound by reference, renamed"))?;
        assert_eq!(again.value, by_reference.value, "{}", shown(&value));
        assert_eq!(again.tried, by_reference.tried, "{}", shown(&value));
        otherwise += usize::from(by_reference.value != search);
        than_today += usize::from(by_reference.value != value);
        search_than_today += usize::from(search != value);
        searched_by_reference += usize::from(by_reference.spellings > 1);

        several += usize::from(mirrors.variables > 1);
        alike_at_first += usize::from(mirrors.alike_at_first > 0);
        most_rounds = most_rounds.max(mirrors.rounds);
        *rounds.entry(mirrors.rounds).or_default() += 1;
        if mirrors.alike > 0 {
            alike += 1;
            most_alike = most_alike.max(mirrors.alike);
            println!(
                "SPIKE   alike after refinement ({} variables, {} wholes tried, {} differ): {}",
                mirrors.alike,
                mirrors.tried,
                mirrors.spellings,
                shown(&value).chars().take(160).collect::<String>()
            );
            most_mirrors = most_mirrors.max(mirrors.tried);
            if mirrors.spellings == 1 {
                symmetric += 1;
            } else {
                searched += 1;
                needing.push((bytes(&value).len(), shown(&value), mirrors.spellings));
            }
        }
    }
    needing.sort();
    needing.dedup();
    for (_, rule, spellings) in needing.iter().take(3) {
        println!("SPIKE   a search is needed ({spellings} wholes differ): {rule}");
    }
    println!(
        "SPIKE numbering: {rules} rules, {several} of more than one variable; variables alike \
         after the first colours in {alike_at_first}, after refinement in {alike} (at most \
         {most_alike} variables); of those {symmetric} are symmetries and {searched} need the \
         search ({searched_by_reference} hashing by reference); most wholes tried {most_mirrors} \
         with mirrors and none past {BOUND}, {most_plain} without and {past_plain} past it; \
         {past_unrefined} past it with no refinement; rounds {rounds:?}; {otherwise} numbered \
         otherwise by reference; than today, {than_today} by reference and {search_than_today} \
         by the search over the value"
    );
    assert_eq!(
        [
            rules,
            several,
            alike_at_first,
            alike,
            most_alike,
            symmetric,
            searched,
            searched_by_reference,
            most_mirrors,
            most_plain,
            past_plain,
            past_unrefined,
            most_rounds,
            otherwise,
            than_today,
            search_than_today,
        ],
        FIGURES
    );
    Ok(())
}

/// A rule whose variables are alike after refinement and are not
/// mirrors, so that which is set apart first changes the whole: two
/// rings of unequal length over one relation. The corpus holds none.
/// Every variable of each stands once before the relation and once
/// after it, beside a variable of its own colour, so no round tells
/// them apart. The wholes tried differ, the smallest is kept, and it
/// is the one kept whatever the variables were named and whether
/// mirrors are skipped or not; it is the engine's search's too.
#[test]
fn where_the_choice_changes_the_whole_the_smallest_is_kept() -> Result<()> {
    use super::label;
    use super::value::shown;
    use super::version::body;
    use super::write::Writer;

    let layout = Layout::TwoKinds;
    let variable = |name: &str| serde_json::json!({ "?": { "name": name } });
    let link = |of: usize, is: usize| {
        serde_json::json!({
            "assert": { "the": { "symbol:": "x.ring/next" }, "cardinality": "one" },
            "where": { "of": variable(&format!("~{of}")), "is": variable(&format!("~{is}")) }
        })
    };
    let rule = |links: Vec<serde_json::Value>| -> Result<Value> {
        let mut when = vec![serde_json::json!({
            "assert": { "the": { "symbol:": "x.ring/name" }, "cardinality": "one" },
            "where": { "of": variable("this"), "is": variable("~0") }
        })];
        when.extend(links);
        Writer { layout }.rule(&body(serde_json::json!({
            "deduce": { "~0": { "the": "x.ring/found" } },
            "when": when
        }))?)
    };
    let ring = |from: usize, to: usize| -> Vec<serde_json::Value> {
        (from..=to)
            .map(|at| link(at, if at == to { from } else { at + 1 }))
            .collect()
    };
    let cases = [
        (
            "a ring of two beside a ring of three",
            rule([ring(1, 2), ring(3, 5)].concat())?,
            5,
        ),
        (
            "a ring of three beside a ring of four",
            rule([ring(1, 3), ring(4, 7)].concat())?,
            7,
        ),
    ];
    let mut clock = Clock::default();
    for (case, value, alike) in cases {
        let search = label::canonical(layout, &value)?
            .ok_or_else(|| anyhow!("the engine's search refuses {case}"))?;
        for hash in [Hash::Engine, Hash::Reference] {
            let found = numbered(layout, &value, plan(hash, true, true), &mut clock)?
                .ok_or_else(|| anyhow!("{case}: past the bound"))?;
            assert_eq!(found.alike, alike, "{case}");
            assert!(found.spellings > 1, "{case}: every choice gives one whole");
            let plain = numbered(layout, &value, plan(hash, true, false), &mut clock)?
                .ok_or_else(|| anyhow!("{case}: past the bound, plainly"))?;
            assert_eq!(plain.value, found.value, "{case}");
            assert_eq!(plain.spellings, found.spellings, "{case}");
            if hash == Hash::Engine {
                assert_eq!(found.value, search, "{case}");
            }
            for seed in 1..=3 {
                let other = label::scrambled(layout, &value, seed)?;
                let again = numbered(layout, &other, plan(hash, true, true), &mut clock)?
                    .ok_or_else(|| anyhow!("{case}: past the bound, renamed"))?;
                assert_eq!(again.value, found.value, "{case}, renamed");
                assert_eq!(again.tried, found.tried, "{case}, renamed");
            }
            println!(
                "SPIKE {case} ({hash:?}): {} alike, {} wholes tried ({} plainly), {} differ: {}",
                found.alike,
                found.tried,
                plain.tried,
                found.spellings,
                shown(&found.value)
            );
        }
    }
    Ok(())
}

/// What a numbering costs, printed and not asserted: a rule whose
/// variables refinement tells apart against one where some stay alike,
/// under each way of hashing, with where the time goes; the same
/// through the engine's search given the value's atoms (`label.rs`);
/// and the engine's search alone, its atoms made beforehand.
#[test]
fn what_a_numbering_costs() -> Result<()> {
    use super::label;
    use super::version::values;

    let layout = Layout::TwoKinds;
    let values: Vec<Value> = values()?.into_iter().map(|(_, value)| value).collect();
    let mut apart = Vec::new();
    let mut alike = Vec::new();
    for value in &values {
        let found = numbered(
            layout,
            value,
            plan(Hash::Reference, true, true),
            &mut Clock::default(),
        )?
        .ok_or_else(|| anyhow!("past the bound"))?;
        match found.alike {
            0 => apart.push(value),
            _ => alike.push(value),
        }
    }
    let micros = |spent: Duration, rules: usize| spent.as_micros() as usize / rules.max(1);
    for (group, rules) in [("told apart by refinement", &apart), ("some alike", &alike)] {
        for hash in [Hash::Engine, Hash::Reference] {
            let mut best: Option<(Duration, Clock)> = None;
            for _ in 0..3 {
                let mut clock = Clock::default();
                let began = Instant::now();
                for value in rules.iter() {
                    numbered(layout, value, plan(hash, true, true), &mut clock)?;
                }
                let spent = began.elapsed();
                if best.as_ref().is_none_or(|(least, _)| spent < *least) {
                    best = Some((spent, clock));
                }
            }
            let (spent, clock) = best.ok_or_else(|| anyhow!("no pass"))?;
            println!(
                "SPIKE cost, {group}, {hash:?}: {} rules, {} microseconds a rule: places {},                  colours {}, search {}, naming {}",
                rules.len(),
                micros(spent, rules.len()),
                micros(clock.places, rules.len()),
                micros(clock.colours, rules.len()),
                micros(clock.search, rules.len()),
                micros(clock.naming, rules.len()),
            );
        }
        if rules.len() < 100 {
            for value in rules.iter() {
                let mut clock = Clock::default();
                let began = Instant::now();
                let found = numbered(layout, value, plan(Hash::Reference, true, true), &mut clock)?
                    .ok_or_else(|| anyhow!("past the bound"))?;
                let spent = began.elapsed();
                let began = Instant::now();
                label::canonical(layout, value)?;
                println!(
                    "SPIKE   {} variables, {} alike, {} wholes tried: {} microseconds, {} through \
                     the engine's search",
                    found.variables,
                    found.alike,
                    found.tried,
                    spent.as_micros(),
                    began.elapsed().as_micros()
                );
            }
        }
        let mut through = Duration::MAX;
        let mut alone = Duration::MAX;
        for _ in 0..3 {
            let began = Instant::now();
            for value in rules.iter() {
                label::canonical(layout, value)?;
            }
            through = through.min(began.elapsed());
            let made = rules
                .iter()
                .map(|value| label::atoms(layout, value))
                .collect::<Result<Vec<_>>>()?;
            let began = Instant::now();
            for ((locals, atoms), value) in made.iter().zip(rules.iter()) {
                dialog_query::rule::canonical::labelling(
                    locals,
                    atoms,
                    |classes| -> Result<BTreeMap<String, String>> {
                        Ok(classes
                            .iter()
                            .flatten()
                            .enumerate()
                            .map(|(index, local)| (local.clone(), format!("?{index}")))
                            .collect())
                    },
                    |names| {
                        Ok(bytes(&renamed(layout, value, &|name| {
                            names
                                .get(name)
                                .cloned()
                                .ok_or_else(|| anyhow!("`{name}` was given no name"))
                        })?))
                    },
                )?;
            }
            alone = alone.min(began.elapsed());
        }
        println!(
            "SPIKE cost, {group}, the engine's search: {} microseconds a rule through `label.rs`,              {} the search alone",
            micros(through, rules.len()),
            micros(alone, rules.len()),
        );
    }
    Ok(())
}
