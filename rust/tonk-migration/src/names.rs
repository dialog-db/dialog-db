//! What the attributes, concepts and commands of a space are called in 0.6.
//!
//! A relation is stored under its full name, `xyz.tonk.todo/title`, and
//! written by a short one, `:todo/title`: the last part of its domain and
//! its own name. Facts stay under the full name, so nothing stored moves.

use std::collections::{BTreeMap, BTreeSet};

use dialog_query::ConceptDescriptor;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::view::uploads;
use crate::{Concept, Kept, Space};

/// What a claim of 0.6 is made of an attribute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Claim {
    /// `todo/title`, without its `:`.
    pub short: String,
    /// What it is parted from others by: its relation, or for a collection
    /// its domain and `at`.
    pub long: String,
    /// `text`, or `{position entity}`.
    pub kind: String,
    /// Whether an entity holds one value for each key.
    pub keyed: bool,
    pub description: Option<String>,
    /// The values in the order of their rank, where the first is read: of a
    /// relation some rule concludes and some field reads so.
    pub among: Vec<String>,
    /// What picks from it where there may be none: `(option …)` holds no
    /// pick, so the greatest or the least is concluded beside it.
    pub picked: BTreeSet<Pick>,
}

/// Which of the values an entity has a field reads. What a save does is
/// another question: in 0.5 it replaced the one value that was read, whatever
/// the pick, so a plain write is what each of these has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Pick {
    /// The one written last.
    #[default]
    Last,
    /// Each of them.
    All,
    /// The greatest, by the values themselves, whatever the attribute lists.
    Max,
    /// The least.
    Min,
    /// The one the attribute lists first.
    Top,
}

impl Pick {
    fn of(stored: &str) -> Self {
        match stored {
            "all:" => Self::All,
            "max:" => Self::Max,
            "min:" => Self::Min,
            "top:" => Self::Top,
            _ => Self::Last,
        }
    }

    /// What a fold is called.
    pub fn word(self) -> &'static str {
        match self {
            Self::Min => "min",
            _ => "max",
        }
    }

    /// That of an attribute as a rule holds it.
    pub fn read(attribute: &Value) -> Self {
        match attribute["cardinality"] == "many" {
            true => Self::All,
            false => Self::of(attribute["pick"].as_str().unwrap_or_default()),
        }
    }
}

impl Claim {
    /// `(?this :todo/title ?title)`: the values of `this` that a field with
    /// this `pick` reads, in `layer`, ` :in _` where it is any.
    pub fn read(&self, this: &str, pick: Pick, value: &str, layer: &str) -> String {
        let short = &self.short;
        let ranked = pick == Pick::Top && !self.among.is_empty();
        match pick {
            // Whether there is one at all.
            Pick::Max | Pick::Min | Pick::Top if value == "_" && !self.keyed => {
                format!("({this} :{short} _{layer})")
            }
            _ if ranked => format!("({this} :{short}-first {value})"),
            Pick::Max | Pick::Min if value.starts_with("(option ") => {
                format!("({this} :{short}-{} {value})", pick.word())
            }
            Pick::Max | Pick::Min => format!("({this} :{short}* ({} {value}){layer})", pick.word()),
            Pick::Last | Pick::Top if !self.keyed => format!("({this} :{short} {value}{layer})"),
            _ => format!("({this} :{short}* {value}{layer})"),
        }
    }

    /// What it is declared as: for a collection its domain alone.
    fn full(&self) -> &str {
        match self.keyed {
            true => self.long.trim_end_matches("/at"),
            false => &self.long,
        }
    }
}

/// A field of a concept or a command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub relation: String,
    pub kind: String,
    pub optional: bool,
    pub pick: Pick,
    /// Whether a command takes in it a picture that was uploaded.
    pub picture: Picture,
}

/// Whether a command's field is filled with what `<tonk-upload>` stored. 0.6
/// reads no entity off an event: the command takes the address as a text, and
/// its rules find the picture that has it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Picture {
    #[default]
    None,
    /// By every view that sends the command.
    Alone,
    /// By one of them, where another or a rule gives it an entity.
    Beside,
}

impl Field {
    /// Whether it reads every value, `pick: :all`.
    pub fn many(&self) -> bool {
        self.pick == Pick::All
    }

    /// Whether a rule of 0.5 that asks for a value of `kind` reads this one.
    /// What an upload stored was an entity there.
    fn takes(&self, kind: Option<&str>) -> bool {
        let held = match self.picture {
            Picture::Alone => "entity",
            _ => &self.kind,
        };
        kind.is_none_or(|kind| kind == held)
    }
}

/// What a concept or a command is called, and what it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    /// `tonk/todo`.
    pub short: String,
    /// `xyz.tonk/todo`.
    pub full: String,
    pub fields: BTreeMap<String, Field>,
    /// The fields the library's record of this name holds, where it is the
    /// library's.
    pub held: Option<BTreeSet<String>>,
}

/// What tonk's library is called in 0.6: a space's own views and rules name
/// it by what 0.5's was.
#[derive(Debug, Default, Deserialize)]
struct Library {
    /// The short name and the type of each relation, by its full name.
    relations: BTreeMap<String, (String, String)>,
    /// The concepts and commands by their name in 0.5.
    concepts: BTreeMap<String, Known>,
    /// The full name of each of its short ones, views too. They are declared
    /// where a space's own text is read.
    taken: BTreeMap<String, String>,
}

/// A concept or a command of the library.
#[derive(Clone, Debug, Deserialize)]
struct Known {
    short: String,
    full: String,
    /// What its record holds. Empty where it is one claim.
    fields: BTreeSet<String>,
}

/// Every name of a space.
#[derive(Debug, Default)]
pub(crate) struct Names {
    /// The claims by their relation, a collection by its domain.
    pub claims: BTreeMap<String, Claim>,
    /// The concepts by their address.
    pub concepts: BTreeMap<String, Result<Record, Kept>>,
    /// The commands by their address.
    pub commands: BTreeMap<String, Result<Record, Kept>>,
    /// What a view is, by its concept's address and its facet.
    pub views: BTreeMap<(String, String), Claim>,
    /// Those of [`views`](Self::views) that a person changed of the library's
    /// own.
    pub changed: BTreeSet<(String, String)>,
    /// What the library of 0.6 calls each concept of 0.5's that it still has,
    /// by its address.
    pub library: BTreeMap<String, String>,
    /// The full name of each of those that a person gave a field of their
    /// own: what names it by its address means the library's.
    shared: BTreeMap<String, String>,
    /// The addresses that a name leads to: a definition that was changed is
    /// still there under its earlier address, and has no name any more.
    named: BTreeSet<String>,
    /// The relations that the library of 0.6 declares, and those that are
    /// fields of a command of a person's own.
    known: BTreeSet<String>,
}

impl Names {
    pub fn of(space: &Space) -> Self {
        let mut names = Names {
            named: space.names.values().cloned().collect(),
            ..Names::default()
        };
        let library: Library =
            serde_json::from_str(include_str!("library.json")).unwrap_or_default();
        let known: BTreeMap<&String, &Known> = space
            .names
            .iter()
            // The home is no name of the page it is.
            .filter(|(name, address)| *name != HOME && space.library.contains(*address))
            .filter_map(|(name, address)| Some((address, library.concepts.get(name)?)))
            .collect();
        let taken = library.taken.clone();
        let library = library.relations.clone();
        for (address, concept) in &space.concepts {
            let mut record = match space.unreadable.get(address) {
                Some(found) => Err(Kept::Unreadable {
                    found: found.clone(),
                }),
                None => record(space, address, concept),
            };
            if let Ok(record) = &record
                && space.library.contains(address)
            {
                let known = known.get(address).map(|known| &known.short);
                let mut taken = taken.iter();
                let called = taken.find(|(_, full)| **full == record.full);
                let short = known.or(called.map(|(short, _)| short));
                names
                    .library
                    .extend(short.map(|short| (address.clone(), short.clone())));
            }
            // One that a person gave a field of their own is what they made
            // it, beside the library's.
            if let Ok(record) = &mut record
                && concept.added(space, address).next().is_some()
                && !concept.command
            {
                if let Some(known) = known.get(address) {
                    names.shared.insert(address.clone(), known.full.clone());
                }
                record.full += "-own";
                record.short += "-own";
            } else if let (Ok(record), Some(known)) = (&mut record, known.get(address)) {
                record.short = known.short.clone();
                record.full = known.full.clone();
                record.held = Some(known.fields.clone());
            } else if let Ok(record) = &mut record
                && taken.values().any(|full| *full == record.full)
            {
                // A space's own beside the library's of the same name: a
                // read of the name alone would fit both.
                record.full += "-own";
                record.short += "-own";
            }
            match concept.command {
                true => names.commands.insert(address.clone(), record),
                false => names.concepts.insert(address.clone(), record),
            };
        }
        let sent: BTreeSet<String> = names
            .commands
            .values()
            .flatten()
            .flat_map(|command| command.fields.values().map(|field| field.relation.clone()))
            .collect();
        let kept: BTreeSet<String> = names
            .concepts
            .values()
            .flatten()
            .flat_map(|concept| concept.fields.values().map(|field| field.relation.clone()))
            .collect();
        // Several rules may conclude a value each, and the list says which of
        // them holds. What nobody concludes was saved, one in place of the
        // other, and is the value it was saved as last.
        let concluded: BTreeSet<String> = space
            .rules
            .values()
            .flat_map(|rule| concluded(&body(&rule.source)))
            .collect();
        for attribute in space.attributes.values() {
            let (relation, key) = split(&attribute.id);
            if sent.contains(&relation) && !kept.contains(&relation) {
                continue;
            }
            names.claim(
                &library,
                &relation,
                key,
                &attribute.kind,
                attribute.description.as_deref(),
                match Pick::of(&attribute.pick) == Pick::Top && concluded.contains(&relation) {
                    true => &attribute.among,
                    false => &[],
                },
            );
        }
        // A rule may name an attribute that no concept has.
        for rule in space.rules.values() {
            for attribute in stored(&body(&rule.source)) {
                let (relation, key) = match attribute["the"].as_str() {
                    Some(relation) => split(relation),
                    None => match attribute["the"]["domain"].as_str() {
                        Some(domain) if attribute["the"]["keyed"] == "sequence" => {
                            (domain.to_string(), Some("position"))
                        }
                        Some(domain) => (domain.to_string(), Some("text")),
                        None => continue,
                    },
                };
                if names.claims.contains_key(&relation)
                    || names.command(&[(&relation, None)]).is_some()
                {
                    continue;
                }
                let kind = attribute["as"].as_str().unwrap_or_default();
                names.claim(&library, &relation, key, kind, None, &[]);
            }
        }
        let of_concepts = names.records().flat_map(|record| record.fields.values());
        let of_concepts = of_concepts
            .filter(|field| field.optional)
            .map(|field| (field.relation.clone(), field.pick));
        let of_rules = space
            .rules
            .values()
            .flat_map(|rule| maybe(&body(&rule.source)));
        let maybe: Vec<(String, Pick)> = of_concepts.chain(of_rules).collect();
        for (relation, pick) in maybe {
            if matches!(pick, Pick::Max | Pick::Min)
                && let Some(claim) = names.claims.get_mut(&relation)
            {
                claim.picked.insert(pick);
            }
        }
        for (address, view) in &space.views {
            let Some(Ok(record)) = names.concepts.get(address) else {
                continue;
            };
            let (domain, name) = record.full.split_once('/').unwrap_or(("", &record.full));
            for facet in view.facets.keys() {
                let long = format!("{domain}.{name}.view/{}", plain(facet));
                // The library calls some of its views by the concept's name
                // in 0.5 or by its address, and the concept by another.
                let called = space.names.iter().filter(|(_, of)| *of == address);
                let called = called.map(|(name, _)| name.as_str());
                let called = called.chain(address.strip_prefix("tonk:")).map(|name| {
                    let name = name.replace('/', ".");
                    format!("xyz.tonk.{name}.view/{}", plain(facet))
                });
                let mut called: BTreeSet<String> = match space.library.contains(address) {
                    true => called.collect(),
                    false => BTreeSet::new(),
                };
                called.insert(long.clone());
                let of = (address.clone(), facet.clone());
                let (short, long) = match taken.iter().find(|(_, full)| called.contains(*full)) {
                    Some((short, full)) => {
                        names.changed.insert(of.clone());
                        (short.clone(), full.clone())
                    }
                    None => (tail(&long, 2), long),
                };
                names.views.insert(
                    of,
                    Claim {
                        short,
                        long,
                        kind: "{:html any}".into(),
                        keyed: false,
                        description: None,
                        among: Vec::new(),
                        picked: BTreeSet::new(),
                    },
                );
            }
        }
        names.part(&taken);
        names.known = library.keys().cloned().collect();
        for (address, command) in &names.commands {
            if let Ok(command) = command
                && !space.library.contains(address)
            {
                let relations = command.fields.values();
                let relations = relations.map(|field| field.relation.clone());
                names.known.extend(relations);
            }
        }
        names.pictures(space);
        names
    }

    /// Say of each field of a person's own command that takes an uploaded
    /// picture that it does: its type is a text then.
    fn pictures(&mut self, space: &Space) {
        let filled = uploads(space);
        // What a rule gives a command is an entity as before.
        let rules = space.rules.values().map(|rule| body(&rule.source));
        let given: BTreeSet<String> = rules.flat_map(|rule| asserted(&rule)).collect();
        for (address, label, _) in filled.iter().filter(|(.., picture)| *picture) {
            if space.library.contains(address) {
                continue;
            }
            let Some(Ok(record)) = self.commands.get(address) else {
                continue;
            };
            let Some(field) = record.fields.get(label) else {
                continue;
            };
            if field.kind != "entity" || field.optional || !self.sent(&field.relation) {
                continue;
            }
            let mut others = filled.iter();
            let beside = others.any(|(command, field, picture)| {
                (command, field, picture) == (address, label, &false)
            });
            let picture = match beside || given.contains(&field.relation) {
                true => Picture::Beside,
                false => Picture::Alone,
            };
            if let Some(Ok(record)) = self.commands.get_mut(address)
                && let Some(field) = record.fields.get_mut(label)
            {
                field.picture = picture;
                if picture == Picture::Alone {
                    field.kind = "text".into();
                }
            }
        }
    }

    /// The concept or the command that `name` says in a view: its name, or
    /// its address.
    pub fn address<'a>(space: &'a Space, name: &'a str) -> &'a str {
        match space.names.get(name) {
            Some(address) => address,
            None => name,
        }
    }

    fn claim(
        &mut self,
        library: &BTreeMap<String, (String, String)>,
        relation: &str,
        key: Option<&'static str>,
        stored: &str,
        description: Option<&str>,
        among: &[String],
    ) {
        let Ok(value) = kind(stored) else { return };
        let kind = match key {
            Some(key) => format!("{{{key} {value}}}"),
            None => value,
        };
        let long = match key {
            Some(_) => format!("{relation}/at"),
            None => relation.to_string(),
        };
        let made = match library.get(relation) {
            Some((short, kind)) => Claim {
                short: short.clone(),
                long,
                kind: kind.clone(),
                keyed: key.is_some(),
                description: description.map(Into::into),
                among: among.to_vec(),
                picked: BTreeSet::new(),
            },
            None => Claim {
                short: tail(&long, 1),
                long,
                kind: kind.clone(),
                keyed: key.is_some(),
                description: description.map(Into::into),
                among: among.to_vec(),
                picked: BTreeSet::new(),
            },
        };
        self.claims
            .entry(relation.to_string())
            .and_modify(|claim| {
                // One relation declared twice with two types holds both.
                if claim.kind != kind && !library.contains_key(relation) {
                    claim.kind = "any".into();
                }
                // One field may rank what another reads as it was written.
                if claim.among.is_empty() {
                    claim.among = among.to_vec();
                }
            })
            .or_insert(made);
    }

    /// Give each short name to one relation: where two would share it, both
    /// take one more part of their domain. The library's keep their own.
    fn part(&mut self, taken: &BTreeMap<String, String>) {
        for parts in 2..8 {
            let mut held: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
            for claim in self.claims.values().chain(self.views.values()) {
                held.entry(claim.short.clone())
                    .or_default()
                    .insert(claim.full().to_string());
            }
            for record in self.records() {
                held.entry(record.short.clone())
                    .or_default()
                    .insert(record.full.clone());
            }
            for (short, relations) in &mut held {
                relations.extend(taken.get(short).cloned());
            }
            held.retain(|_, relations| relations.len() > 1);
            if held.is_empty() {
                return;
            }
            for claim in self.claims.values_mut().chain(self.views.values_mut()) {
                if held.contains_key(&claim.short)
                    && taken.get(&claim.short).map(String::as_str) != Some(claim.full())
                {
                    claim.short = tail(&claim.long, parts);
                }
            }
            for record in self
                .concepts
                .values_mut()
                .chain(self.commands.values_mut())
                .flatten()
            {
                if held.contains_key(&record.short)
                    && taken.get(&record.short) != Some(&record.full)
                {
                    record.short = tail(&record.full, parts);
                }
            }
        }
    }

    /// What a value that names a definition by its address in 0.5 says in 0.6:
    /// `:xyz.pets/feed`, by the address of each concept, command and attribute
    /// that has a name now.
    pub fn moved(&self, space: &Space) -> BTreeMap<String, String> {
        let records = self.concepts.iter().chain(&self.commands);
        let mut moved: BTreeMap<String, String> = records
            .filter_map(|(address, record)| Some((address, record.as_ref().ok()?)))
            // One of the library at an address of its own, `tonk:notebook/route`,
            // is what the library calls it still, unless it has a name for it.
            // A person's own page, `id:notes/note-page`, is found by its
            // relation alone, and a route names it by its address.
            .filter(|(address, record)| {
                hashed(address) || record.held.is_some() || !space.library.contains(*address)
            })
            .map(|(address, record)| (address.clone(), format!(":{}", record.full)))
            .collect();
        let shared = self.shared.iter();
        moved.extend(shared.map(|(address, full)| (address.clone(), format!(":{full}"))));
        for (address, attribute) in &space.attributes {
            if hashed(address) && attribute.id.contains('/') && !attribute.id.contains('[') {
                moved.insert(address.clone(), format!(":{}", attribute.id));
            }
        }
        // Dialog's own migration, where it ran before, has changed a mention
        // of a concept that a rule concludes to the address it has now.
        for address in space.concepts.keys() {
            if let Some(name) = moved.get(address).cloned()
                && let Some(now) = address_now(space, address)
            {
                moved.entry(now).or_insert(name);
            }
        }
        moved
    }

    /// The concept that a route calls `called`: by its address, or by what it
    /// is called in 0.6 where an earlier run has changed that.
    pub fn page<'a>(&'a self, space: &Space, called: &str) -> Option<&'a String> {
        let known = |address: &str| self.concepts.get_key_value(address);
        if let Some((address, _)) = known(called) {
            return Some(address);
        }
        let name = called.strip_suffix(':');
        let named = |address: &String, record: &Result<Record, Kept>| {
            let full = record.as_ref().map(|record| record.full.as_str());
            // Dialog's own migration may have run before this.
            full.ok().is_some_and(|full| {
                // One of the library's that is known by its name alone.
                let of_library = self.library.contains_key(address);
                Some(full) == name || of_library && full.strip_suffix("-own") == name
            }) || address_now(space, address).as_deref() == Some(called)
        };
        let mut concepts = self.concepts.iter();
        concepts
            .find(|(address, record)| named(address, record))
            .map(|(address, _)| address)
    }

    fn records(&self) -> impl Iterator<Item = &Record> {
        self.concepts
            .values()
            .chain(self.commands.values())
            .flatten()
    }

    /// The command that a rule reads which asks for `relations`, each with its
    /// type where the rule says one.
    ///
    /// A rule of 0.5 reads whatever has these relations with these types, so
    /// it goes on answering a command that was changed since and still has
    /// them. Of several that do, it is one that has a name, and of those the
    /// one with the fewest fields.
    pub fn command(&self, relations: &[(&str, Option<String>)]) -> Option<(&String, &Record)> {
        self.having(relations)
            .min_by_key(|(address, record)| (!self.named.contains(*address), record.fields.len()))
    }

    /// The commands with a name that such a rule reads: in 0.5 each of them.
    pub fn commands(&self, relations: &[(&str, Option<String>)]) -> impl Iterator<Item = &String> {
        let having = self.having(relations).map(|(address, _)| address);
        having.filter(|address| self.named.contains(*address))
    }

    fn having(
        &self,
        relations: &[(&str, Option<String>)],
    ) -> impl Iterator<Item = (&String, &Record)> {
        self.commands
            .iter()
            .filter_map(|(address, record)| Some((address, record.as_ref().ok()?)))
            .filter(|(_, record)| {
                relations.iter().all(|(relation, kind)| {
                    let mut fields = record.fields.values();
                    fields.any(|field| field.relation == *relation && field.takes(kind.as_deref()))
                })
            })
    }

    /// What the command at `address` is called now, where it was changed: the
    /// one with a name that has a relation of it.
    pub fn changed_to(&self, address: &str) -> Option<&Record> {
        if self.named.contains(address) {
            return None;
        }
        let earlier = self.commands.get(address)?.as_ref().ok()?;
        self.commands
            .iter()
            .filter(|(address, _)| self.named.contains(*address))
            .filter_map(|(_, record)| record.as_ref().ok())
            .find(|record| {
                let mut fields = earlier.fields.values();
                fields.any(|field| record.label(&field.relation).is_some())
            })
    }

    /// Whether tonk's own library declares `relation`, or a command of the
    /// space's own holds it.
    pub fn says(&self, relation: &str) -> bool {
        self.known.contains(relation)
    }

    /// Whether some command has `relation` and no concept does.
    pub fn sent(&self, relation: &str) -> bool {
        !self.claims.contains_key(relation) && self.command(&[(relation, None)]).is_some()
    }
}

/// The address Dialog 0.6 has for the concept at `address`: where a rule
/// concludes it, what its own migration calls it.
pub(crate) fn address_now(space: &Space, address: &str) -> Option<String> {
    let concept = space.concepts.get(address)?;
    let fields: Option<serde_json::Map<String, Value>> = concept
        .fields
        .iter()
        .filter(|(field, _)| !concept.optional.contains(field))
        .map(|(field, attribute)| {
            let held = space.attributes.get(attribute)?;
            let mut said =
                json!({"the": held.id, "as": format!("{}:", held.kind.trim_end_matches(':'))});
            if held.pick.trim_end_matches(':') == "all" {
                said["cardinality"] = "many".into();
            }
            Some((field.clone(), said))
        })
        .collect();
    let concept: ConceptDescriptor = serde_json::from_value(json!({"with": fields?})).ok()?;
    let now = concept.this().to_string();
    (now != address).then_some(now)
}

/// The name of the page a space opens on, `id:tonk/space`.
pub(crate) const HOME: &str = "tonk/space";

/// Whether an address is of what it holds, and so names a definition alone.
pub(crate) fn hashed(address: &str) -> bool {
    address.starts_with("concept:") || address.starts_with("the:")
}

/// `rule` with each address it names as a value changed as `moved` says, and
/// whether there was one.
pub(crate) fn renamed(rule: &mut Value, moved: &BTreeMap<String, String>) -> bool {
    match rule {
        Value::Object(entries) => {
            if let (1, Some(Value::String(address))) = (entries.len(), entries.get_mut("entity:"))
                && let Some(now) = moved.get(address)
            {
                address.clone_from(now);
                return true;
            }
            let each = entries.iter_mut().map(|(_, entry)| renamed(entry, moved));
            each.fold(false, |any, one| any | one)
        }
        Value::Array(items) => {
            let each = items.iter_mut().map(|item| renamed(item, moved));
            each.fold(false, |any, one| any | one)
        }
        _ => false,
    }
}

impl Record {
    /// The fields a record of this name holds. One of many values, or a
    /// collection, is read by its own claim instead.
    pub fn plain(&self, names: &Names) -> BTreeMap<&String, &Field> {
        let plain: BTreeMap<_, _> = self
            .fields
            .iter()
            .filter(|(label, field)| match &self.held {
                Some(held) => held.contains(*label),
                None => names
                    .claims
                    .get(&field.relation)
                    .is_none_or(|claim| !claim.keyed && !field.many()),
            })
            .collect();
        match plain.values().any(|field| !field.optional) {
            true => plain,
            false => BTreeMap::new(),
        }
    }

    pub fn label(&self, relation: &str) -> Option<&String> {
        self.fields
            .iter()
            .find(|(_, field)| field.relation == relation)
            .map(|(label, _)| label)
    }
}

fn record(space: &Space, address: &str, concept: &Concept) -> Result<Record, Kept> {
    let mut fields = BTreeMap::new();
    for (label, attribute) in &concept.fields {
        let held = space
            .attributes
            .get(attribute)
            .ok_or_else(|| Kept::Missing {
                name: attribute.clone(),
            })?;
        let (relation, key) = split(&held.id);
        // What a field of a command does to the event is no value of it.
        if concept.command && relation.starts_with("dom.event") && relation.contains(".do/") {
            continue;
        }
        let value = kind(&held.kind)?;
        fields.insert(
            label.clone(),
            Field {
                relation,
                kind: match key {
                    Some(key) => format!("{{{key} {value}}}"),
                    None => value,
                },
                optional: concept.optional.contains(label),
                pick: Pick::of(&held.pick),
                picture: Picture::None,
            },
        );
    }
    let called = space.names.iter().filter(|(_, entity)| *entity == address);
    let mut called: Vec<&String> = called.map(|(name, _)| name).collect();
    // That it is the space's home is no name of its own where it has one.
    called.sort_by_key(|name| *name == HOME);
    let name = called
        .first()
        .map(|name| (*name).clone())
        .unwrap_or_else(|| {
            let hash = address.rsplit(':').next().unwrap_or(address);
            format!(
                "concept-{}",
                hash.to_lowercase().chars().take(8).collect::<String>()
            )
        });
    let full = full(&name, &fields);
    // Where an attribute has the name, the concept takes another.
    let full = match space.attributes.values().any(|held| held.id == full) {
        true => format!("{full}-record"),
        false => full,
    };
    Ok(Record {
        short: tail(&full, 1),
        full,
        fields,
        held: None,
    })
}

/// The full name of a concept called `name`: its fields' common domain,
/// without the end that says the name again.
fn full(name: &str, fields: &BTreeMap<String, Field>) -> String {
    let mut domain: Option<Vec<&str>> = None;
    for field in fields.values() {
        let parts: Vec<&str> = match field.relation.split_once('/') {
            Some((domain, _)) => domain.split('.').collect(),
            None => field.relation.split('.').collect(),
        };
        domain = Some(match domain {
            None => parts,
            Some(held) => held
                .into_iter()
                .zip(parts)
                .take_while(|(one, other)| one == other)
                .map(|(one, _)| one)
                .collect(),
        });
    }
    let mut domain: Vec<&str> = domain.unwrap_or_default();
    let name = plain(name);
    let words: Vec<&str> = name
        .split(['/', '.', ':'])
        .filter(|word| !word.is_empty())
        .collect();
    for length in (1..=words.len().min(domain.len())).rev() {
        if domain.ends_with(&words[..length]) {
            domain.truncate(domain.len() - length);
            break;
        }
    }
    // `dialog.` and `db.` are the database's own to write, and `dom.event.` says
    // where a command's field is read, not whose it is.
    if domain.len() < 2 || matches!(domain[0], "dialog" | "db") || domain[..2] == ["dom", "event"] {
        domain = vec!["xyz", "tonk", "space"];
    }
    let (last, before) = words.split_last().unwrap_or((&"concept", &[]));
    domain.extend(before);
    format!("{}/{last}", domain.join("."))
}

/// `xyz.tonk.todo/title` as `todo/title`, or with more parts of its domain.
/// `dialog/` alone is the database's.
fn tail(relation: &str, parts: usize) -> String {
    let (domain, name) = relation.split_once('/').unwrap_or(("tonk", relation));
    let domain: Vec<&str> = domain.split('.').collect();
    let mut from = domain.len().saturating_sub(parts);
    if domain[from..] == ["dialog"] {
        from = from.saturating_sub(1);
    }
    format!("{}/{name}", domain[from..].join("-"))
}

/// `name` in the letters a relation has.
fn plain(name: &str) -> String {
    let mut plain = String::new();
    let mut word = false;
    for letter in name.chars() {
        match letter {
            '/' | '.' | ':' => {
                plain.push(letter);
                word = false;
                continue;
            }
            'a'..='z' => plain.push(letter),
            '0'..='9' if word => plain.push(letter),
            'A'..='Z' => {
                if plain.ends_with(|last: char| last.is_ascii_lowercase()) {
                    plain.push('-');
                }
                plain.push(letter.to_ascii_lowercase());
            }
            '0'..='9' => {
                plain.push('n');
                plain.push(letter);
            }
            _ if word => plain.push('-'),
            _ => continue,
        }
        word = true;
    }
    plain
}

/// The body of a stored rule with its effects where 0.5.0 has them, under
/// `assert!` and `retract!`. A build of 0.6 writes them under `induce`.
pub(crate) fn body(source: &Value) -> Value {
    let mut body = source["rule"].clone();
    let Some(rule) = body.as_object_mut() else {
        return body;
    };
    if let Some(Value::Object(effects)) = rule.remove("induce") {
        for (name, writes) in effects {
            rule.insert(format!("{name}!"), json!({"with": writes}));
        }
    }
    if let Some(head) = rule.get_mut("deduce")
        && head.get("with").is_none()
    {
        let writes = match head.get("assert") {
            Some(writes) => writes.clone(),
            None => head.clone(),
        };
        *head = json!({"with": writes});
    }
    body
}

/// Whether a stored attribute is of every value there is.
pub(crate) fn many(attribute: &Value) -> bool {
    Pick::read(attribute) == Pick::All
}

/// Every attribute a stored rule names.
pub(crate) fn stored(rule: &Value) -> Vec<&Value> {
    let premises = ["when", "unless"]
        .into_iter()
        .filter_map(|under| rule[under].as_array())
        .flatten()
        .map(|premise| &premise["assert"]);
    ["deduce", "assert!", "retract!"]
        .into_iter()
        .map(|under| &rule[under])
        .chain(premises)
        .flat_map(|concept| [&concept["with"], &concept["maybe"]])
        .filter_map(Value::as_object)
        .flat_map(|fields| fields.values())
        .collect()
}

/// What the premises of `rule` read of a relation that may have none.
fn maybe(rule: &Value) -> Vec<(String, Pick)> {
    let premises = ["when", "unless"]
        .into_iter()
        .filter_map(|under| rule[under].as_array())
        .flatten();
    let mut read = Vec::new();
    for premise in premises {
        for under in ["with", "maybe"] {
            let fields = premise["assert"][under].as_object().into_iter().flatten();
            for (_, attribute) in fields {
                if (under == "maybe" || attribute["optional"] == true)
                    && let Some(relation) = attribute["the"].as_str()
                {
                    read.push((relation.to_string(), Pick::read(attribute)));
                }
            }
        }
    }
    read
}

/// The relations `rule` concludes, a collection by its domain.
fn concluded(rule: &Value) -> Vec<String> {
    let head = &rule["deduce"];
    [&head["with"], &head["maybe"]]
        .into_iter()
        .filter_map(Value::as_object)
        .flat_map(|fields| fields.values())
        .filter_map(|attribute| attribute["the"].as_str())
        .map(|relation| split(relation).0)
        .collect()
}

/// The relations that `rule` writes.
fn asserted(rule: &Value) -> Vec<String> {
    let mut written = concluded(rule);
    written.extend(concluded(&json!({"deduce": rule["assert!"]})));
    written
}

/// A stored relation, and the kind of its keys where it is a collection.
fn split(id: &str) -> (String, Option<&'static str>) {
    match id.split_once("/[") {
        Some((domain, "position]")) => (domain.to_string(), Some("position")),
        Some((domain, _)) => (domain.to_string(), Some("text")),
        None => (id.to_string(), None),
    }
}

/// A stored type, `float:64`, as 0.6 writes it.
pub(crate) fn kind(stored: &str) -> Result<String, Kept> {
    match stored.split(':').next().unwrap_or_default() {
        name @ ("text" | "entity" | "boolean" | "natural" | "integer" | "float" | "bytes") => {
            Ok(name.to_string())
        }
        "symbol" => Ok("keyword".into()),
        _ => Err(Kept::NoCounterpart {
            said: format!("the type {stored}"),
        }),
    }
}
