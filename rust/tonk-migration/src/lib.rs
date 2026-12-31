//! What a space of Dialog 0.5 says, in the notation of 0.6.
//!
//! Dialog 0.5 stores no concept and no view: tonk writes the names, fields
//! and types of a concept as facts, and a view as text under the concept it
//! shows. [`migrate`] brings a whole branch over, in one move of its head.
//!
//! Beneath it, [`convert`] turns those into the text of 0.6's notation. It
//! reads no store and no network: [`Space`] is what the store holds, as it
//! holds it, and an [`Outcome`] is a text or the reason there is none.
//!
//! The same [`Space`] gives the same outcomes in the same order, on every
//! device: nothing here asks for the time, a random number or the order the
//! facts came in.

mod asked;
mod cell;
mod concept;
mod html;
mod migrate;
mod names;
mod route;
mod seed;
mod store;
mod text;
mod view;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use migrate::{
    Changed, Entry, Install, Library, MigrationError, Report, Standing, beside, changed, migrate,
    migrate_and_push, needed, standing,
};
pub use seed::{is_document, yielding};
pub use store::{ReadError, space};

/// What a store of 0.5 holds that the notation says. Everything is as it is
/// stored: a reference is the entity's address, and nothing is looked up.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Space {
    /// The addresses of the concepts, commands, rules and cells that tonk's
    /// own library wrote and nobody changed. They are read, since a
    /// person's own may name them, and have no outcome: the new library
    /// takes their place.
    pub library: BTreeSet<String>,
    /// What is stored and does not decode: the address of its entity, and
    /// what is wrong with it.
    pub unreadable: BTreeMap<String, String>,
    /// Which of [`rules`](Self::rules) and [`library`](Self::library) Dialog's
    /// own migration has moved already: the branch runs them, each under the
    /// address it has in 0.6.
    pub running: BTreeSet<String>,
    /// `db.name/referent`: a name without its `id:`, and the entity it
    /// points to.
    pub names: BTreeMap<String, String>,
    /// Every entity with `db.meta/concept`, commands too, by its address.
    pub concepts: BTreeMap<String, Concept>,
    /// Every entity with `db.attribute/id`, by its address.
    pub attributes: BTreeMap<String, Attribute>,
    /// Every entity with `xyz.tonk.event/type`, by its address.
    pub events: BTreeMap<String, Event>,
    /// Every stored rule, by its address.
    pub rules: BTreeMap<String, Rule>,
    /// What is stored of a view, by the address of the concept it shows.
    /// A facet with the library's own text is left out of it: every one that
    /// is here has an outcome.
    pub views: BTreeMap<String, View>,
    /// The notebook blocks that hold a cell, by the block's address.
    pub cells: BTreeMap<String, Cell>,
    /// Every entity with `xyz.tonk.route/path` and `xyz.tonk.route/concept`,
    /// by its address.
    pub routes: BTreeMap<String, Route>,
}

/// A concept or a command.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Concept {
    /// `db.meta/description`.
    pub description: Option<String>,
    /// `dialog.concept/transient`: a command.
    pub command: bool,
    /// `db.concept.with/<field>`: the attribute's address by the field.
    pub fields: BTreeMap<String, String>,
    /// The fields with `db.concept.optional/<field>`.
    pub optional: Vec<String>,
}

impl Concept {
    /// The fields that a person gave this one of `space` at `address`, one of
    /// tonk's own: by the attribute, whose address is of what it says.
    fn added<'a>(
        &'a self,
        space: &'a Space,
        address: &str,
    ) -> impl Iterator<Item = (&'a String, &'a String)> {
        let known = space.library.contains(address);
        let fields = self.fields.iter().filter(move |_| known);
        fields.filter(|(_, attribute)| {
            space.attributes.contains_key(*attribute) && !space.library.contains(*attribute)
        })
    }
}

/// An attribute.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Attribute {
    /// `db.attribute/id`: its relation, `xyz.tonk.todo/title`, or one that
    /// ends in `/[position]` or `/[symbol]` for a collection.
    pub id: String,
    /// `db.attribute/as`: `text:`, `float:64`.
    pub kind: String,
    /// `db.attribute/pick`: `last:`, `all:`, `max:`, `min:`, `top:`.
    pub pick: String,
    /// `db.meta/description`.
    pub description: Option<String>,
    /// `db.attribute/among`, the values it lists, whatever the pick. Under
    /// `top:` they are in the order of their rank, the first that is there
    /// being the one read. One that is not listed is taken too.
    pub among: Vec<String>,
}

impl Attribute {
    /// Its relation, a collection by its domain.
    pub(crate) fn relation(&self) -> &str {
        let id = self.id.as_str();
        id.split_once("/[").map_or(id, |(domain, _)| domain)
    }
}

/// How an event of the page fills a command.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Event {
    /// `xyz.tonk.event/type`: `click`.
    pub kind: String,
    /// `xyz.tonk.event.where/<field>`: the source by the command's field, as
    /// text, `{this}`, `.detail.content`.
    pub sources: BTreeMap<String, String>,
    /// `xyz.tonk.event/prevent-default`.
    pub prevent_default: bool,
    /// `xyz.tonk.event/stop-propagation`.
    pub stop_propagation: bool,
}

/// A stored rule.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Rule {
    /// `dialog.rule/source`, decoded: `{"format": 3, "rule": {…}}`.
    pub source: Value,
    /// `db.meta/description`, where it has one.
    pub description: Option<String>,
}

/// A view: what stands under the concept it shows.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct View {
    /// `xyz.tonk.view/<facet>` with a text: the template by its facet.
    pub facets: BTreeMap<String, String>,
    /// `xyz.tonk.view/bindings`, decoded.
    pub bindings: Option<Value>,
    /// `xyz.tonk.view/embeds`, decoded.
    pub embeds: Option<Value>,
    /// `xyz.tonk.view.style/<name>`: the CSS by its name.
    pub styles: BTreeMap<String, String>,
    /// `xyz.tonk.view.font/<name>`, as it is stored.
    pub fonts: BTreeMap<String, Value>,
}

/// A cell of a notebook.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Cell {
    /// The whole block, Markdown with its fences.
    pub source: String,
}

/// A route: the page a path opens.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Route {
    /// `xyz.tonk.route/path`: `/space/{id}/{*rest}`.
    pub path: String,
    /// `xyz.tonk.route/concept`: the address of the concept its page shows.
    pub page: String,
    /// Whether tonk's library of 0.5 has it.
    pub library: bool,
}

/// What an [`Outcome`] is of.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Origin {
    /// A concept, by its address.
    Concept(String),
    /// A command and the rules that read it, by the command's address.
    Command(String),
    /// A rule that is neither of a command nor of a concept, by its address.
    Rule(String),
    /// A facet of a view, by the concept's address and the facet's name.
    View(String, String),
    /// A cell, by its block's address.
    Cell(String),
    /// A route, by its address.
    Route(String),
    /// A field's definition that is of no concept, by its address.
    Attribute(String),
    /// A fact that names a definition which is kept, by its entity and its
    /// relation. It is none of [`convert`]'s.
    Fact(String, String),
}

/// What became of one thing the space holds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    /// What it was.
    pub of: Origin,
    /// Its text, or why there is none.
    pub result: Result<Converted, Kept>,
}

/// A text of 0.6.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Converted {
    /// The forms, in the order to check and apply them. For a cell, the
    /// whole block with its fences.
    pub text: String,
    /// The addresses of the rules that this text takes the place of. They
    /// are withdrawn in the commit that writes it.
    pub replaces: Vec<String>,
    /// The view of tonk's library this is a person's change of, by its short
    /// name and its full one. Applied after the library's it takes that one's
    /// place.
    pub instead_of: Option<(String, String)>,
    /// What the text does not carry over.
    pub notes: Vec<Note>,
}

/// What a converted text does not carry over.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum Note {
    /// The named style, or one written in the template, under `None`.
    Style(Option<String>),
    /// The named font.
    Font(String),
    /// An attribute of a custom element with a hyphen in its name. The page
    /// lists it for the element, or the text is refused.
    Attribute {
        /// `wa-copy-button`.
        element: String,
        /// `copy-label`.
        name: String,
    },
    /// A rule that goes on reading this command as it was before a person
    /// changed it: the command by that name has no longer what it asks for,
    /// so the rule does not answer it. It did not in 0.5 either. Or a rule that
    /// answered this command beside another, and has no text that says so.
    Earlier {
        /// The rule's address in 0.5.
        rule: String,
        /// What the changed command is called.
        command: String,
    },
}

/// Why something has no text. It stays stored as it is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "reason")]
#[non_exhaustive]
pub enum Kept {
    /// It names an entity the space does not hold.
    Missing {
        /// The entity's address, or its name.
        name: String,
    },
    /// Its text or its record is not in a form this crate reads.
    Unreadable {
        /// What it met.
        found: String,
    },
    /// 0.6 has nothing that says it.
    NoCounterpart {
        /// What it says.
        said: String,
    },
    /// No concept of the space has this field, and 0.6 defines one with the
    /// concept that does.
    Unused,
    /// The space holds values of this field, and no text of 0.6 declares it:
    /// it is of a library that is not among those put in.
    Undeclared {
        /// Its relation.
        relation: String,
    },
    /// What it needs was not converted itself.
    Needs {
        /// What was kept.
        origin: Origin,
    },
    /// Its text is no text of 0.6 beside what else the space holds.
    Refused {
        /// What the check says.
        said: String,
    },
}

impl fmt::Display for Note {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Note::Style(None) => write!(f, "the style written in it"),
            Note::Style(Some(name)) => write!(f, "the style {name}"),
            Note::Font(name) => write!(f, "the font {name}"),
            Note::Attribute { element, name } => write!(f, "{name} of {element}"),
            Note::Earlier { rule, command } => {
                write!(f, "an answer to {command} as it is now, by the rule {rule}")
            }
        }
    }
}

impl fmt::Display for Kept {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Kept::Missing { name } => write!(f, "it names {name}, which is not here"),
            Kept::Unreadable { found } => write!(f, "it does not read: {found}"),
            Kept::NoCounterpart { said } => write!(f, "nothing says it now: {said}"),
            Kept::Unused => write!(f, "it is a field that no concept has"),
            Kept::Undeclared { relation } => {
                write!(
                    f,
                    "nothing reads its values, {relation} is declared nowhere"
                )
            }
            Kept::Needs { origin } => write!(f, "it needs {origin}, which is kept as it was"),
            Kept::Refused { said } => write!(f, "refused: {said}"),
        }
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Origin::Concept(of) => write!(f, "the concept {of}"),
            Origin::Command(of) => write!(f, "the command {of}"),
            Origin::Rule(of) => write!(f, "the rule {of}"),
            Origin::View(of, facet) => write!(f, "the view {facet} of {of}"),
            Origin::Cell(of) => write!(f, "the cell {of}"),
            Origin::Route(of) => write!(f, "the route {of}"),
            Origin::Attribute(of) => write!(f, "the field {of}"),
            Origin::Fact(of, the) => write!(f, "{the} of {of}"),
        }
    }
}

/// What a fact that names a definition of `space` by its address in 0.5 says
/// in 0.6, by that address.
pub fn moved(space: &Space) -> BTreeMap<String, String> {
    names::Names::of(space).moved(space)
}

/// Every concept, every command with the rules that read it, every view and
/// every cell of `space` in 0.6's notation, in an order in which each text
/// finds what it names.
///
/// A rule that reads two commands stands with the one that comes last. One
/// that has no counterpart is kept by itself: its command and the command's
/// other rules are converted.
///
/// A view has an outcome for each facet. Its text makes one rule, and what
/// it was in 0.5, the facts under its concept, is no rule to withdraw.
///
/// A cell is a fence of a notebook that asks. One that writes is kept: 0.5
/// shows it and never runs it.
///
/// A route becomes a path of its page, `(assert (:notes/page :page/path*
/// '[:notes (text ?entity)]))`, where `:page/path` is `router.dialog/path`.
/// What 0.5 stored of it stays.
///
/// A field that no concept has is kept: 0.6 defines a field with its concept.
///
/// A rule that reads no command is not here: Dialog's own migration moves
/// it as it is stored. One that names a definition as a value, a shortcut for
/// a command, is: what it names has another address in 0.6, `:xyz.pets/feed`.
pub fn convert(space: &Space) -> Vec<Outcome> {
    let names = names::Names::of(space);
    let moved = names.moved(space);
    let mut space = space.clone();
    let mut naming = BTreeSet::new();
    for (address, rule) in &mut space.rules {
        if names::renamed(&mut rule.source, &moved) {
            naming.insert(address.clone());
        }
    }
    let space = &space;
    let mut out = concept::outcomes(space, &names, &naming);
    out.extend(view::outcomes(space, &names));
    out.extend(cell::outcomes(space, &names));
    out.extend(route::outcomes(space, &names));
    let fields: BTreeSet<&String> = space
        .concepts
        .values()
        .flat_map(|concept| concept.fields.values())
        .collect();
    let unused = space.attributes.keys();
    let unused = unused.filter(|address| {
        !fields.contains(address)
            && !space.library.contains(*address)
            && !space.unreadable.contains_key(*address)
    });
    out.extend(unused.map(|address| Outcome {
        of: Origin::Attribute(address.clone()),
        result: Err(Kept::Unused),
    }));
    // One that is a field of what has a text, and that no text says: tonk's
    // own command of 0.6 is the one that is sent, without what they gave it.
    let unread = unread(space, &names, &fields, &out);
    out.extend(unread);
    // What is neither of these is a rule that does not decode.
    let rules = space.unreadable.iter().filter(|(address, _)| {
        !space.concepts.contains_key(*address)
            && !space.views.contains_key(*address)
            && !space.library.contains(*address)
    });
    out.extend(rules.map(|(address, found)| Outcome {
        of: Origin::Rule(address.clone()),
        result: Err(Kept::Unreadable {
            found: found.clone(),
        }),
    }));
    out
}

/// The relations that `texts` declare, a collection by its domain.
pub(crate) fn declared<'a>(texts: impl Iterator<Item = &'a str>) -> BTreeSet<&'a str> {
    let mut declared = BTreeSet::new();
    for text in texts {
        let mut words = text.split_whitespace();
        while words.any(|word| word == ":the") {
            declared.extend(words.next().map(|word| word.trim_end_matches(')')));
        }
    }
    declared
}

/// The attributes of a person's own that the converted texts declare nothing
/// of, where what they are fields of is not kept itself.
fn unread(
    space: &Space,
    names: &names::Names,
    fields: &BTreeSet<&String>,
    outcomes: &[Outcome],
) -> Vec<Outcome> {
    let texts = outcomes.iter().filter_map(|of| of.result.as_ref().ok());
    let declared = declared(texts.map(|converted| converted.text.as_str()));
    let kept: BTreeSet<&String> = outcomes
        .iter()
        .filter(|outcome| outcome.result.is_err())
        .filter_map(|outcome| match &outcome.of {
            Origin::Concept(of) | Origin::Command(of) => space.concepts.get(of),
            _ => None,
        })
        .flat_map(|concept| concept.fields.values())
        .collect();
    let of_library = |address: &String| space.library.contains(address);
    let known: BTreeSet<&str> = space
        .attributes
        .iter()
        .filter(|(address, _)| of_library(address))
        .map(|(_, attribute)| attribute.id.as_str())
        .collect();
    let mut unread = Vec::new();
    for (address, attribute) in &space.attributes {
        let id = attribute.id.as_str();
        let relation = attribute.relation();
        if fields.contains(address)
            && !of_library(address)
            && !kept.contains(address)
            && !known.contains(id)
            && !declared.contains(relation)
            && !names.says(relation)
        {
            unread.push(Outcome {
                of: Origin::Attribute(address.clone()),
                result: Err(Kept::NoCounterpart {
                    said: format!("{id}, a field that a person gave one of tonk's own"),
                }),
            });
        }
    }
    unread
}
