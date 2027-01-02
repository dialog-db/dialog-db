//! Random views against a model that works their rows out from the facts
//! alone, with no engine: which rows a view has, whatever its rows show.
//!
//! A view is a root that shows a title, an entity or its name, each or
//! none, and one or two spreads nested up to three deep. A spread is a set
//! over a relation, over its inverse, over the entries of a keyed
//! collection, over what has the same author or over what nothing above it
//! leads to, or a keyed spread of that collection, and what it shows may
//! stand one entity further from its parent than what it finds. Two spreads
//! beside each other may name what they find by one variable. A set
//! promises no order, so its rows are compared in the order of their text;
//! sets are drawn as `p`, keyed rows as `li`. A keyed spread has a row for each
//! entry of each collection, in the order of the keys, then of what they hold.
//!
//! A set holds an item once, however many ways lead to it: what its row shows
//! decides, so two things of one name are one row where it shows the name
//! alone. What is on the way to it tells no rows apart, unless the row shows
//! that too, and a spread inside it holds what each of those ways leads to. Two
//! spreads beside each other hold what each holds alone. Where they name what
//! they find by one variable, and the row is of that, each asks of it what the
//! other needs.
//!
//! A spread may hold only what has the author of the row it stands in, which
//! no row shows: a loop back to that row. The row stands once all the same,
//! and with nothing inside too.
//!
//! What a spread shows may be led to by a second way. With no list of its own
//! on it, a row asks for both. With one, the second way is that list's, and the
//! row stands with it empty. A row that shows nothing of what it leads to, and
//! has a list that goes on from there, leaves all that is said of it to its
//! lists.
//!
//! Two premises may lead from what a spread shows to one thing that no row
//! shows. The row asks that both do where nothing goes on from there. Where
//! a list inside does, both are that list's: the row stands without, and the
//! list holds what the thing that both lead to has.
//!
//! What the model does not say: what a row is where one value a subject is
//! missing on the way to a repeat, so `:s/one` and `:s/by` are never
//! retracted.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

/// What the model and the tests beside it read.
pub const DOC: &str = r#"
    (concept :s/title :the xyz.s/title :as text)
    (concept :s/one :the xyz.s/one :as entity)
    (concept :s/by :the xyz.s/by :as entity)
    (concept :s/inside :the xyz.s/inside :as entity)
    (concept :s/name :the xyz.s/name :as text)
    (concept :s/at :the xyz.s/at :as text)
    (concept :s/has :the xyz.s/has :as entity)
    (concept :s/to :the xyz.s/to :as entity)
    (concept :s/block :the xyz.s/block :as entity)
    (concept :s/tag :the xyz.s/tag :as text)
    (concept :s/log :the xyz.s.log :as {text entity})
    (concept :s/label :the xyz.s.label :as {text text})
    (concept :s/both :the xyz.s/both :as {:n (option text) :m (option text)})
    (concept :s/card :the xyz.s/card
      :as {:t (option text) :n (option text) :m (option text)})
    (concept :s/cards :the xyz.s/cards
      :as {:t text :n (option text) :m (option text)})
    (concept :s/full :the xyz.s/full :as {:t text :n text :m text})
    (concept :s/rec :the xyz.s/rec :as {:id entity :n text :m text})
    (concept :s/lay :the xyz.s/lay :as {:id entity :n text :m text})
    (concept :s/view :the xyz.s/view :as {:html any})"#;

/// The view of the one page there is.
const ASK: &str = "(select (page:1 :s/view {:html ?view}))";

/// A generator of numbers, the same ones for a seed.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (seed + 1).wrapping_mul(0xD1B5_4A32_D192_ED03));
        for _ in 0..5 {
            rng.below(2);
        }
        rng
    }

    /// A number less than `n`.
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }

    pub fn shuffled(&mut self, of: &[String]) -> Vec<String> {
        let mut of = of.to_vec();
        for at in (1..of.len()).rev() {
            of.swap(at, self.below(at + 1));
        }
        of
    }
}

/// The facts, as the model holds them.
#[derive(Default, Clone)]
struct Facts {
    has: BTreeSet<(String, String)>,
    to: BTreeSet<(String, String)>,
    log: BTreeMap<(String, String), String>,
    one: BTreeMap<String, String>,
    by: BTreeMap<String, String>,
    inside: BTreeMap<String, String>,
    name: BTreeMap<String, String>,
}

/// How a spread's rows are found from the row they stand in.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Link {
    Has,
    Inside,
    Log,
    Keyed,
    /// A set of the keys, that shows nothing of what stands at one. What it
    /// asks of that, and what a list inside a row has of it, is all the same
    /// about the one entry at the key.
    Keys,
    /// What has the author that the row above has.
    Beside,
    /// What anything has.
    Loose,
}

/// What a row writes about itself.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Shows {
    entity: bool,
    name: bool,
    between: bool,
    key: bool,
}

/// What is asked of a thing that the page or a row determines and does not
/// show: that it has a name, or that it has none. The page or the row is
/// there where that holds. Where only lists go on from the thing, they ask it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Asks {
    Named,
    Unnamed,
}

impl Asks {
    fn random(rng: &mut Rng) -> Option<Asks> {
        [None, None, Some(Asks::Named), Some(Asks::Unnamed)][rng.below(4)]
    }

    fn write(self, of: &str) -> String {
        match self {
            Asks::Named => format!("({of} :s/name _)"),
            Asks::Unnamed => format!("(unless ({of} :s/name _))"),
        }
    }

    fn holds(self, facts: &Facts, of: &str) -> bool {
        facts.name.contains_key(of) == (self == Asks::Named)
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Spread {
    id: usize,
    link: Link,
    /// Whether an entity stands between the parent and what is shown.
    hop: bool,
    shows: Shows,
    inside: Vec<Spread>,
    /// Whether what is inside starts at what stands between.
    through: bool,
    /// The spread before it whose variables it finds its rows by.
    shares: Option<usize>,
    /// Whether it is found from the page, and not from the page's entity.
    of_page: bool,
    /// Whether it holds only what has the author that the row above has: a
    /// loop back to that row, through what no row shows.
    tied: bool,
    /// Whether a second way leads to what it shows, and a list of what that
    /// goes through has, where there is one.
    second: Option<Option<Box<Spread>>>,
    /// Whether two premises lead from what it shows to a thing no row shows,
    /// and a list of what that has, where there is one.
    twice: Option<Option<Box<Spread>>>,
    /// What a set of keys asks of the entries.
    asks: Option<Asks>,
}

/// A random view, and what it draws.
#[derive(Clone)]
pub struct View {
    title: bool,
    entity: bool,
    name: bool,
    asks: Option<Asks>,
    spreads: Vec<Spread>,
}

impl Spread {
    fn random(rng: &mut Rng, id: &mut usize, depth: usize) -> Spread {
        *id += 1;
        let own = *id;
        let link = [
            Link::Has,
            Link::Inside,
            Link::Log,
            Link::Keyed,
            Link::Keyed,
            Link::Has,
            Link::Beside,
            Link::Loose,
            Link::Keys,
        ][rng.below(9)];
        let hop = rng.below(3) == 0 && link != Link::Keys;
        let mut inside = Vec::new();
        if depth < 3 {
            for _ in 0..[0, 1, 1, 2][rng.below(4)] {
                inside.push(Spread::random(rng, id, depth + 1));
            }
            share(rng, &mut inside);
        }
        let mut show = rng.below(4);
        let between = rng.below(4) == 0 && hop;
        let of_page = link != Link::Beside && rng.below(4) == 0;
        let mut key = rng.below(4) == 0 && link == Link::Keyed;
        if show == 0 && !between && !key && (inside.is_empty() || link != Link::Keyed || hop) {
            show = 1 + rng.below(3);
        }
        if link == Link::Keys {
            (show, key) = (0, true);
        }
        let through = hop && !inside.is_empty() && rng.below(4) == 0 && link != Link::Loose;
        let tied = rng.below(3) == 0
            && !matches!(link, Link::Beside | Link::Loose)
            && (depth > 1 || !of_page);
        // Several things a list starts at are one list where it is a set.
        let sets = inside
            .iter()
            .all(|inner| matches!(inner.link, Link::Has | Link::Inside | Link::Log) && !inner.tied);
        let second = (hop
            && !tied
            && matches!(link, Link::Has | Link::Inside | Link::Log)
            && (sets || !through)
            && rng.below(2) == 0)
            .then(|| {
                (rng.below(2) == 0).then(|| {
                    *id += 1;
                    Box::new(Spread::plain(*id))
                })
            });
        let twice = (rng.below(3) == 0).then(|| {
            (rng.below(2) == 0).then(|| {
                *id += 1;
                Box::new(Spread::plain(*id))
            })
        });
        Spread {
            id: own,
            link,
            hop,
            shows: Shows {
                entity: show & 1 > 0,
                name: show & 2 > 0,
                between,
                key,
            },
            through,
            inside,
            shares: None,
            // The page has no author.
            tied,
            of_page,
            second,
            twice,
            asks: match link {
                Link::Keys => Asks::random(rng),
                _ => None,
            },
        }
    }

    /// A set of what something has.
    fn plain(id: usize) -> Spread {
        Spread {
            id,
            link: Link::Has,
            hop: false,
            shows: Shows {
                entity: true,
                ..Shows::default()
            },
            inside: Vec::new(),
            through: false,
            shares: None,
            of_page: false,
            tied: false,
            second: None,
            twice: None,
            asks: None,
        }
    }

    /// Whether a set stands directly in a set.
    fn set_in_set(&self) -> bool {
        self.inside.iter().any(|inner| {
            self.link != Link::Keyed && inner.link != Link::Keyed || inner.set_in_set()
        })
    }

    fn tag(&self) -> &'static str {
        match self.link {
            Link::Keyed => "li",
            _ => "p",
        }
    }

    /// Its spelling, its premises added to `body`.
    fn write(&self, from: &str, body: &mut Vec<String>) -> String {
        let id = self.id;
        let by = self.shares.unwrap_or(id);
        let found = format!("?w{by}");
        let shown = match self.hop {
            true => format!("?v{id}"),
            false => found.clone(),
        };
        let mut premises = vec![match self.link {
            Link::Has => format!("({from} :s/has* {found})"),
            Link::Inside => format!("({found} :s/inside {from})"),
            Link::Log | Link::Keyed | Link::Keys => format!("({from} :s/log {{?k{by} {found}}})"),
            Link::Beside => format!("({from} :s/by ?x{by})"),
            Link::Loose => format!("(?x{by} :s/has* {found})"),
        }];
        if self.link == Link::Beside {
            premises.push(format!("({found} :s/by ?x{by})"));
        }
        if self.tied {
            premises.push(format!("({from} :s/by ?y{by})"));
            premises.push(format!("({found} :s/by ?y{by})"));
        }
        premises.extend(self.asks.map(|asks| asks.write(&found)));
        for premise in premises {
            if !body.contains(&premise) {
                body.push(premise);
            }
        }
        if self.hop {
            body.push(format!("({found} :s/by {shown})"));
        }
        if self.shows.name {
            body.push(format!("({shown} :s/name ?n{id})"));
        }
        let mut attributes = Vec::new();
        if self.shows.entity {
            attributes.push(format!(":of {shown}"));
        }
        if self.shows.between {
            attributes.push(format!(":via {found}"));
        }
        if self.shows.key {
            attributes.push(format!(":at ?k{by}"));
        }
        let mut row = format!("[:{}", self.tag());
        if !attributes.is_empty() {
            row += &format!(" {{{}}}", attributes.join(" "));
        }
        if self.shows.name {
            row += &format!(" [:b ?n{id}]");
        }
        let through = if self.through { &found } else { &shown };
        for inner in &self.inside {
            row += &format!(" [:div {}]", inner.write(through, body));
        }
        if let Some(list) = &self.second {
            let second = format!("?z{id}");
            body.push(format!("({from} :s/to* {second})"));
            body.push(format!("({second} :s/by {shown})"));
            if let Some(list) = list {
                row += &format!(" [:div {}]", list.write(&second, body));
            }
        }
        if let Some(list) = &self.twice {
            let twice = format!("?q{id}");
            body.push(format!("({shown} :s/by {twice})"));
            body.push(format!("({shown} :s/to* {twice})"));
            if let Some(list) = list {
                row += &format!(" [:div {}]", list.write(&twice, body));
            }
        }
        row += "]";
        match self.link {
            Link::Keyed => format!("... (list {row} :by ?k{by})"),
            _ => format!("... (distinct {row})"),
        }
    }

    /// What it finds from `from`, each with the key it is at.
    fn found(&self, facts: &Facts, from: &str) -> Vec<(String, String)> {
        match self.link {
            Link::Has => facts
                .has
                .iter()
                .filter(|(of, _)| of == from)
                .map(|(_, is)| (String::new(), is.clone()))
                .collect(),
            Link::Inside => facts
                .inside
                .iter()
                .filter(|(_, is)| *is == from)
                .map(|(of, _)| (String::new(), of.clone()))
                .collect(),
            Link::Log | Link::Keyed | Link::Keys => facts
                .log
                .iter()
                .filter(|((of, _), _)| of == from)
                .map(|((_, key), is)| (key.clone(), is.clone()))
                .collect(),
            Link::Beside => facts
                .by
                .iter()
                .filter(|(_, by)| facts.by.get(from) == Some(by))
                .map(|(of, _)| (String::new(), of.clone()))
                .collect(),
            Link::Loose => facts
                .has
                .iter()
                .map(|(_, is)| (String::new(), is.clone()))
                .collect(),
        }
    }

    /// The number of the variables it finds its rows by.
    fn by(&self) -> usize {
        self.shares.unwrap_or(self.id)
    }

    /// What it shows of `found`, where it has one.
    fn shown<'f>(&self, facts: &'f Facts, found: &'f str) -> Option<&'f str> {
        match self.hop {
            true => facts.by.get(found).map(String::as_str),
            false => Some(found),
        }
    }

    /// What the second way from `from` to `shown` goes through.
    fn seconds<'f>(&self, facts: &'f Facts, from: &str, shown: &str) -> Vec<&'f str> {
        facts
            .to
            .iter()
            .filter(|(of, by)| of == from && facts.by.get(by).is_some_and(|by| by == shown))
            .map(|(_, by)| by.as_str())
            .collect()
    }

    /// What both premises lead to from `shown`.
    fn twices<'f>(&self, facts: &'f Facts, shown: &str) -> Option<&'f str> {
        let by = facts.by.get(shown)?;
        let both = facts.to.contains(&(shown.to_string(), by.clone()));
        both.then_some(by.as_str())
    }

    /// Whether `found`, found from `from`, gives a row, whatever is inside.
    fn gives(&self, facts: &Facts, from: &str, found: &str) -> bool {
        let Some(shown) = self.shown(facts, found) else {
            return false;
        };
        (!self.tied || facts.by.get(found) == facts.by.get(from))
            && (!self.shows.name || facts.name.contains_key(shown))
            && (!self.is_there() || self.stands(facts, from, shown))
            && self.asks.is_none_or(|asks| asks.holds(facts, found))
    }

    /// Whether what it finds and what that leads to has to be there: where the
    /// row shows it, or no list goes on from it.
    fn is_there(&self) -> bool {
        let goes_on = !self.through && !self.inside.is_empty()
            || matches!(self.second, Some(Some(_)))
            || matches!(self.twice, Some(Some(_)));
        !self.hop || self.shows.entity || self.shows.name || !goes_on
    }

    /// Whether what is said of `shown`, and leads to no list, holds.
    fn stands(&self, facts: &Facts, from: &str, shown: &str) -> bool {
        (self.second != Some(None) || !self.seconds(facts, from, shown).is_empty())
            && (self.twice != Some(None) || self.twices(facts, shown).is_some())
    }

    /// Whether all its premises hold of `found`, those of the spreads inside
    /// among them.
    fn holds(&self, facts: &Facts, from: &str, found: &str) -> bool {
        let Some(shown) = self.shown(facts, found) else {
            return false;
        };
        let inner = if self.through { found } else { shown };
        self.gives(facts, from, found)
            && self.stands(facts, from, shown)
            && all_hold(&self.inside.iter().collect::<Vec<_>>(), facts, inner)
            && match &self.second {
                Some(Some(list)) => self
                    .seconds(facts, from, shown)
                    .iter()
                    .any(|second| all_hold(&[&**list], facts, second)),
                _ => true,
            }
            && match &self.twice {
                Some(Some(list)) => self
                    .twices(facts, shown)
                    .is_some_and(|twice| all_hold(&[&**list], facts, twice)),
                _ => true,
            }
    }

    /// Its rows under each of `from`, as one list, where it stands with
    /// `beside`, itself among them.
    fn draw(&self, facts: &Facts, from: &[&str], beside: &[Spread]) -> String {
        let shares = |other: &&Spread| other.id != self.id && other.by() == self.by();
        let sharing: Vec<&Spread> = beside.iter().filter(shares).collect();
        let mut found: Vec<(String, String, &str)> = Vec::new();
        for from in from {
            for (key, is) in self.found(facts, from) {
                // What a row is of is asked all that is said of it. What it only
                // goes through is asked what leads to nothing that is shown.
                let of_it = !self.hop || self.shows.between || self.link == Link::Keyed;
                let alike = |other: &&Spread| match of_it {
                    true => other.holds(facts, from, &is),
                    false => other.asks.is_none_or(|asks| asks.holds(facts, &is)),
                };
                if self.gives(facts, from, &is) && sharing.iter().all(alike) {
                    found.push((key, is, from));
                }
            }
        }
        // Each entry of each collection is a row of a keyed spread.
        found.sort();
        let mut seen = BTreeSet::new();
        found.retain(|(_, found, _)| {
            matches!(self.link, Link::Keys | Link::Keyed) || seen.insert(found.clone())
        });
        let tag = self.tag();
        // What is only on the way to an item does not make it two. An entry's
        // row is the entry's, whatever it shows of it.
        let kept = matches!(self.link, Link::Keyed | Link::Keys) || self.shows.between;
        let mut once = BTreeSet::new();
        let mut rows = Vec::new();
        // What a row of a set shows tells it apart: two of one name are one row.
        let told = |is: &str| {
            let shown = self.shown(facts, is).expect("it gives a row");
            match self.shows.name && !self.shows.entity {
                true => facts.name[shown].clone(),
                false => shown.to_string(),
            }
        };
        for (key, is, holder) in &found {
            let shown = self.shown(facts, is).expect("it gives a row");
            if !kept && !once.insert(told(is)) {
                continue;
            }
            // What the row is of: each thing of that name.
            let of_it = |other: &str| match kept {
                true => other == is,
                false => told(other) == told(is),
            };
            let of_it: Vec<(&str, &str, &str)> = found
                .iter()
                .filter(|(at, other, from)| {
                    of_it(other) && (self.link != Link::Keyed || (at, from) == (key, holder))
                })
                .map(|(_, other, from)| {
                    let shown = self.shown(facts, other).expect("it gives a row");
                    (other.as_str(), shown, *from)
                })
                .collect();
            // What only the lists go on from is asked by them.
            let goes_on: Vec<(&str, &str, &str)> = of_it
                .iter()
                .filter(|(_, shown, from)| self.is_there() || self.stands(facts, from, shown))
                .copied()
                .collect();
            let mut row = format!("<{tag}");
            if self.shows.entity {
                row += &format!(" of=\"{shown}\"");
            }
            if self.shows.between {
                row += &format!(" via=\"{is}\"");
            }
            if self.shows.key {
                row += &format!(" at=\"{key}\"");
            }
            row += ">";
            if self.shows.name {
                row += &format!("<b>{}</b>", facts.name[shown]);
            }
            let along: BTreeSet<&str> = match self.through {
                true => of_it.iter().map(|(is, _, _)| *is).collect(),
                false => goes_on.iter().map(|(_, shown, _)| *shown).collect(),
            };
            let along: Vec<&str> = along.into_iter().collect();
            for inner in &self.inside {
                row += &format!("<div>{}</div>", inner.draw(facts, &along, &self.inside));
            }
            if let Some(Some(list)) = &self.second {
                let seconds: BTreeSet<&str> = goes_on
                    .iter()
                    .flat_map(|(_, shown, from)| self.seconds(facts, from, shown))
                    .collect();
                let seconds: Vec<&str> = seconds.into_iter().collect();
                row += &format!("<div>{}</div>", list.draw(facts, &seconds, &[]));
            }
            if let Some(Some(list)) = &self.twice {
                let twice: BTreeSet<&str> = goes_on
                    .iter()
                    .filter_map(|(_, shown, _)| self.twices(facts, shown))
                    .collect();
                let twice: Vec<&str> = twice.into_iter().collect();
                row += &format!("<div>{}</div>", list.draw(facts, &twice, &[]));
            }
            rows.push(format!("{row}</{tag}>"));
        }
        if self.link != Link::Keyed {
            rows.sort();
        }
        rows.concat()
    }
}

/// Whether the premises of all of `spreads` hold from `from`: those that
/// share a variable, of one thing. What nothing above leads to is no
/// condition of it.
fn all_hold(spreads: &[&Spread], facts: &Facts, from: &str) -> bool {
    let mut tied = spreads.iter().filter(|spread| spread.link != Link::Loose);
    tied.all(|spread| {
        let mut found = spread.found(facts, from).into_iter();
        found.any(|(_, found)| {
            let mut sharing = spreads.iter().filter(|other| other.by() == spread.by());
            sharing.all(|other| other.holds(facts, from, &found))
        })
    })
}

/// Let two spreads beside each other name what they find by one variable,
/// where they find it the same way. Not one that nothing above leads to:
/// where one shows it and the other what it leads to, neither is found
/// from the other, and the view is refused.
fn share(rng: &mut Rng, spreads: &mut [Spread]) {
    if let [first, second] = spreads
        && rng.below(2) == 0
        && first.link != Link::Loose
    {
        second.link = first.link;
        second.of_page = first.of_page;
        second.tied = first.tied;
        first.second = None;
        second.second = None;
        first.twice = None;
        second.twice = None;
        second.shows.key &= second.link == Link::Keyed;
        if second.link == Link::Keys {
            (second.hop, second.through) = (false, false);
            second.shows = first.shows;
        }
        if !second.shows.key && !second.shows.between {
            second.shows.entity |= !second.shows.name;
        }
        second.shares = Some(first.id);
    }
}

impl View {
    pub fn random(rng: &mut Rng) -> View {
        let mut id = 0;
        let spreads = 1 + rng.below(2);
        let shows = rng.below(8);
        let mut spreads: Vec<Spread> = (0..spreads)
            .map(|_| Spread::random(rng, &mut id, 1))
            .collect();
        share(rng, &mut spreads);
        View {
            title: shows & 1 > 0,
            entity: shows & 2 > 0,
            name: shows & 4 > 0,
            asks: Asks::random(rng),
            spreads,
        }
    }

    /// Whether a set stands directly in a set somewhere in it.
    pub fn set_in_set(&self) -> bool {
        self.spreads.iter().any(Spread::set_in_set)
    }

    /// The premises of its rule.
    pub fn body(&self) -> Vec<String> {
        let title = if self.title { "?h" } else { "_" };
        let mut body = vec![format!("(?p :s/title {title})")];
        let shown = self.entity || self.name || self.asks.is_some();
        if shown || self.spreads.iter().any(|spread| !spread.of_page) {
            body.push("(?p :s/one ?c)".into());
        }
        if self.name {
            body.push("(?c :s/name ?n)".into());
        }
        body.extend(self.asks.map(|asks| asks.write("?c")));
        let mut view = "[:main".to_string();
        if self.entity {
            view += " {:of ?c}";
        }
        if self.title {
            view += " [:h1 ?h]";
        }
        if self.name {
            view += " [:b ?n]";
        }
        for spread in &self.spreads {
            let from = if spread.of_page { "?p" } else { "?c" };
            view += &format!(" [:div {}]", spread.write(from, &mut body));
        }
        body.push(format!("(?view = {view}])"));
        body
    }

    fn draw(&self, facts: &Facts) -> String {
        let one = &facts.one["page:1"];
        // What is said of a thing that only lists go on from empties those.
        let fails = self.asks.is_some_and(|asks| !asks.holds(facts, one));
        let from_it = |spread: &Spread| !spread.of_page && spread.link != Link::Loose;
        let there = self.entity || self.name || !self.spreads.iter().any(from_it);
        if fails && there {
            return String::new();
        }
        let mut drawn = "<main".to_string();
        if self.entity {
            drawn += &format!(" of=\"{one}\"");
        }
        drawn += ">";
        if self.title {
            drawn += "<h1>Home</h1>";
        }
        if self.name {
            match facts.name.get(one) {
                Some(name) => drawn += &format!("<b>{name}</b>"),
                None => return String::new(),
            }
        }
        for spread in &self.spreads {
            let from: &[&str] = match spread.of_page {
                true => &["page:1"],
                false if fails && from_it(spread) => &[],
                false => &[one],
            };
            drawn += &format!("<div>{}</div>", spread.draw(facts, from, &self.spreads));
        }
        drawn + "</main>"
    }
}

/// `html` with the rows of each set in the order of their text.
pub fn canon(html: &str) -> String {
    fn node(html: &str, at: &mut usize) -> String {
        let end = *at + html[*at..].find('>').expect("a tag that closes");
        let open = &html[*at..=end];
        let name: String = open[1..]
            .chars()
            .take_while(|char| char.is_alphanumeric())
            .collect();
        *at = end + 1;
        let mut children = Vec::new();
        loop {
            let rest = &html[*at..];
            if rest.starts_with("</") {
                *at += rest.find('>').expect("a tag that closes") + 1;
                break;
            }
            if rest.starts_with('<') {
                children.push(node(html, at));
            } else {
                let text = rest.find('<').expect("an element that closes");
                children.push(rest[..text].to_string());
                *at += text;
            }
        }
        if children.iter().all(|child| child.starts_with("<p")) {
            children.sort();
        }
        format!("{open}{}</{name}>", children.concat())
    }
    let mut at = 0;
    let mut out = String::new();
    while at < html.len() {
        out += &node(html, &mut at);
    }
    out
}

/// The page of the view whose rule has the premises `body`, or why it is
/// refused.
pub fn page(notebook: &Notebook, body: &[String]) -> Result<Page, String> {
    let view = format!("(view/html (?p :s/view ?view) {})", body.join(" "));
    let analyzer = analyzer().map_err(|error| error.to_string())?;
    let checked = check(&analyzer, &format!("{DOC}\n{view}"));
    if let Some(refused) = checked.refusals().next() {
        return Err(refused.message.clone());
    }
    Ok(Page::new(notebook, &[DOC, &view], ASK).expect("what is accepted is kept"))
}

/// One random write, made in `facts` too: its document.
fn random_write(rng: &mut Rng, facts: &mut Facts) -> String {
    let entity = |rng: &mut Rng| format!("e:{}", rng.below(6));
    let holder = |rng: &mut Rng| match rng.below(5) {
        0 => "page:1".to_string(),
        _ => format!("e:{}", rng.below(6)),
    };
    match rng.below(12) {
        9 | 10 => {
            let (of, is) = (holder(rng), entity(rng));
            facts.to.insert((of.clone(), is.clone()));
            format!("(assert ({of} :s/to* {is}))")
        }
        11 if !facts.to.is_empty() => {
            let at = rng.below(facts.to.len());
            let (of, is) = facts.to.iter().nth(at).expect("a fact").clone();
            facts.to.remove(&(of.clone(), is.clone()));
            format!("(retract ({of} :s/to* {is}))")
        }
        0 | 1 => {
            let (of, is) = (holder(rng), entity(rng));
            facts.has.insert((of.clone(), is.clone()));
            format!("(assert ({of} :s/has* {is}))")
        }
        2 if !facts.has.is_empty() => {
            let at = rng.below(facts.has.len());
            let (of, is) = facts.has.iter().nth(at).expect("a fact").clone();
            facts.has.remove(&(of.clone(), is.clone()));
            format!("(retract ({of} :s/has* {is}))")
        }
        3 | 4 => {
            let of = holder(rng);
            let key = ["a", "b", "c", "d"][rng.below(4)];
            let is = entity(rng);
            facts.log.insert((of.clone(), key.into()), is.clone());
            format!("(assert ({of} :s/log {{\"{key}\" {is}}}))")
        }
        5 if !facts.log.is_empty() => {
            let at = rng.below(facts.log.len());
            let (entry, is) = facts.log.iter().nth(at).expect("an entry");
            let ((of, key), is) = (entry.clone(), is.clone());
            facts.log.remove(&(of.clone(), key.clone()));
            format!("(retract ({of} :s/log {{\"{key}\" {is}}}))")
        }
        6 => {
            let of = entity(rng);
            match facts.name.remove(&of) {
                Some(name) => format!("(retract ({of} :s/name \"{name}\"))"),
                None => {
                    let name = ["x", "y", "z"][rng.below(3)];
                    facts.name.insert(of.clone(), name.into());
                    format!("(assert ({of} :s/name \"{name}\"))")
                }
            }
        }
        7 => {
            let (of, is) = (entity(rng), holder(rng));
            facts.inside.insert(of.clone(), is.clone());
            format!("(assert ({of} :s/inside {is}))")
        }
        _ => {
            let is = entity(rng);
            if rng.below(2) == 0 {
                facts.one.insert("page:1".into(), is.clone());
                format!("(assert (page:1 :s/one {is}))")
            } else {
                let of = entity(rng);
                facts.by.insert(of.clone(), is.clone());
                format!("(assert ({of} :s/by {is}))")
            }
        }
    }
}

/// A branch with random facts, and the facts.
async fn seeded(rng: &mut Rng) -> Result<(Notebook, Facts)> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, DOC).await?;
    let mut facts = Facts::default();
    facts.one.insert("page:1".into(), "e:0".into());
    let mut text = "(assert (page:1 :s/title \"Home\"))\n(assert (page:1 :s/one e:0))".to_string();
    for at in 0..6 {
        let of = format!("e:{at}");
        let by = format!("e:{}", rng.below(6));
        let inside = match rng.below(4) {
            0 => "page:1".to_string(),
            _ => format!("e:{}", rng.below(6)),
        };
        let name = ["x", "y", "z"][rng.below(3)];
        text += &format!("\n(assert ({of} :s/by {by}))\n(assert ({of} :s/inside {inside}))");
        facts.by.insert(of.clone(), by);
        facts.inside.insert(of.clone(), inside);
        // One has no name.
        if at != 4 {
            text += &format!("\n(assert ({of} :s/name \"{name}\"))");
            facts.name.insert(of, name.into());
        }
    }
    write(&mut notebook, &text).await?;
    for _ in 0..20 {
        let text = random_write(rng, &mut facts);
        write(&mut notebook, &text).await?;
    }
    Ok((notebook, facts))
}

/// How the views of some seeds came out.
#[derive(Default, Debug)]
pub struct Outcome {
    /// How many were drawn as the model draws them.
    pub right: usize,
    /// Those drawn otherwise, each with what was drawn and expected.
    pub wrong: Vec<String>,
    /// Those refused, each with why.
    pub refused: Vec<String>,
}

/// Draw `views` views of `seed`, each in `orders` orders of its premises,
/// then keep them through `steps` writes, against the model at each step.
pub async fn compare(seed: u64, views: usize, orders: usize, steps: usize) -> Result<Outcome> {
    let mut rng = Rng::new(seed);
    let (mut notebook, mut facts) = seeded(&mut rng).await?;
    let mut outcome = Outcome::default();
    let mut kept: Vec<(usize, View, Page)> = Vec::new();
    for nth in 0..views {
        let view = View::random(&mut rng);
        let body = view.body();
        let expected = view.draw(&facts);
        for order in 0..orders {
            let body = match order {
                0 => body.clone(),
                1 => body.iter().rev().cloned().collect(),
                _ => rng.shuffled(&body),
            };
            match page(&notebook, &body) {
                Err(why) => outcome
                    .refused
                    .push(format!("{seed}/{nth}: {why}\n  {}", body.join(" "))),
                Ok(mut page) => {
                    page.step(&notebook).await?;
                    let drawn = canon(&page.html());
                    if drawn == expected {
                        outcome.right += 1;
                        if order == 0 {
                            kept.push((nth, view.clone(), page));
                        }
                    } else {
                        let set = view.set_in_set();
                        outcome.wrong.push(format!(
                            "{seed}/{nth} (set in set: {set}): {drawn}\n  expected {expected}\n  {}",
                            body.join(" ")
                        ));
                    }
                }
            }
        }
    }
    for _ in 0..steps {
        let text = random_write(&mut rng, &mut facts);
        write(&mut notebook, &text).await?;
        for (nth, view, page) in &mut kept {
            page.step(&notebook).await?;
            let (drawn, expected) = (canon(&page.html()), view.draw(&facts));
            if drawn != expected {
                outcome.wrong.push(format!(
                    "{seed}/{nth} live, after {text}: {drawn}\n  expected {expected}\n  {}",
                    view.body().join(" ")
                ));
            }
        }
    }
    Ok(outcome)
}
