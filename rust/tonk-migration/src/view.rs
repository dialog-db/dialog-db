//! The views of a space: each facet a template in 0.5, a rule that makes
//! markup in 0.6.
//!
//! A template is repeated by where its fields stand. Here that is written
//! out: a row for each entity of the concept in its `directory`, and within
//! it one for each value of a field that holds many.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::concept::{own, quoted, variable};
use crate::html::{Element, Node, Segment, parse, segments, spelled};
use crate::names::{Claim, Field, HOME, Names, Picture, Record};
use crate::{Converted, Event, Kept, Note, Origin, Outcome, Space, View};

/// Where an element or a text is: its place among its parent's children,
/// from the top.
type Path = Vec<usize>;

/// Each facet of every view.
pub(crate) fn outcomes(space: &Space, names: &Names) -> Vec<Outcome> {
    let mut out = Vec::new();
    for (address, view) in &space.views {
        for (at, (facet, template)) in view.facets.iter().enumerate() {
            let result = Facet::of(space, names, address, view, facet)
                .and_then(|mut page| page.converted(template))
                .map(|mut converted| {
                    if at == 0 {
                        let styles = view.styles.keys().cloned().map(Some).map(Note::Style);
                        let fonts = view.fonts.keys().cloned().map(Note::Font);
                        converted.notes.extend(styles.chain(fonts));
                    }
                    converted
                });
            out.push(Outcome {
                of: Origin::View(address.clone(), facet.clone()),
                result,
            });
        }
    }
    out
}

/// A facet being converted.
struct Facet<'a> {
    space: &'a Space,
    names: &'a Names,
    view: &'a View,
    record: &'a Record,
    /// The facet's own claim: its short name and its full one.
    short: &'a str,
    long: &'a str,
    /// Whether it shows every entity of the concept, and not one.
    directory: bool,
    /// Whether it is a person's change of one of the library's.
    changed: bool,
    /// The fields the markup reads.
    read: BTreeSet<String>,
    /// The collections whose key it reads.
    keys: BTreeSet<String>,
    /// The types of the optional fields that no source fills.
    unsaid: BTreeSet<String>,
    /// The fields of which an attribute says by being there that they are
    /// true.
    held: BTreeSet<String>,
    /// Whether it draws the page the space opens on.
    home: bool,
    notes: Vec<Note>,
}

/// The event and the command that the attribute `key="value"` of an element
/// of `view` says, where it says any. With it, what the view calls the event.
fn sends(
    space: &Space,
    view: &View,
    key: &str,
    value: Option<&str>,
) -> Option<Result<(String, Event, String), Kept>> {
    if let Some(called) = key.strip_prefix("on:") {
        let name = format!("on/{called}");
        let command = value.unwrap_or_default().to_string();
        return Some(event(space, view, &name).map(|event| (name, event, command)));
    }
    // `onclick=<command>`, the older way: the command's fields say what of
    // the event each holds.
    let key = spelled(key.strip_prefix("html:").unwrap_or(key));
    let kind = key.strip_prefix("on")?;
    if !kind.starts_with(|letter: char| letter.is_ascii_alphabetic()) {
        return None;
    }
    let command = value.unwrap_or_default().trim();
    if command.is_empty() || command.contains(|c: char| !is_name(c)) {
        return Some(Err(Kept::NoCounterpart {
            said: format!("a script under `{key}`, which 0.5 does not run"),
        }));
    }
    let event = of_command(space, kind, command);
    Some(event.map(|event| (key.clone(), event, command.to_string())))
}

/// What the views of `space` fill the fields of its commands with: for each
/// field, by the command's address, whether it is the picture that
/// `<tonk-upload>` has stored.
pub(crate) fn uploads(space: &Space) -> Vec<(String, String, bool)> {
    fn within(space: &Space, view: &View, nodes: &[Node], out: &mut Vec<(String, String, bool)>) {
        for node in nodes {
            let Node::Element(element) = node else {
                continue;
            };
            for (key, value) in &element.attributes {
                let Some(Ok((_, event, command))) = sends(space, view, key, value.as_deref())
                else {
                    continue;
                };
                let address = Names::address(space, &command);
                for (label, source) in &event.sources {
                    let picture = event.kind == "tonk-upload" && source.trim() == PICTURE;
                    out.push((address.to_string(), label.clone(), picture));
                }
            }
            within(space, view, &element.children, out);
        }
    }
    let mut out = Vec::new();
    for view in space.views.values() {
        for template in view.facets.values() {
            within(space, view, &parse(template), &mut out);
        }
    }
    out
}

/// Where the event of `<tonk-upload>` says the address of what it stored.
const PICTURE: &str = ".detail.blob";

/// The event that `on<kind>=<command>` stands for: each field of the command
/// whose relation is `dom.event.<path>/<name>` is read from there.
fn of_command(space: &Space, kind: &str, command: &str) -> Result<Event, Kept> {
    let mut event = Event {
        kind: kind.into(),
        ..Event::default()
    };
    let address = Names::address(space, command);
    let fields = space.concepts.get(address);
    for (label, attribute) in fields.into_iter().flat_map(|held| &held.fields) {
        let id = space.attributes.get(attribute).map(|held| &held.id);
        let Some(path) = id.and_then(|id| id.strip_prefix("dom.event")) else {
            continue;
        };
        match path {
            ".do/prevent-default" => event.prevent_default = true,
            ".do/stop-propagation" => event.stop_propagation = true,
            _ if path.contains(".do/") => {
                return Err(Kept::NoCounterpart {
                    said: format!("a command that does something to the page, `dom.event{path}`"),
                });
            }
            _ => {
                let source: String = path
                    .split(['.', '/'])
                    .filter(|part| !part.is_empty())
                    .map(|part| format!(".{}", camel(part)))
                    .collect();
                event.sources.insert(label.clone(), source);
            }
        }
    }
    Ok(event)
}

/// The event called `name`: as the view holds it, or as the space does.
fn event(space: &Space, view: &View, name: &str) -> Result<Event, Kept> {
    let bound = view.bindings.as_ref();
    if let Some(held) = bound.and_then(|bound| bound["events"].get(name)) {
        let sources = held["sources"].as_object().into_iter().flatten();
        return Ok(Event {
            kind: held["event-type"].as_str().unwrap_or_default().into(),
            sources: sources
                .map(|(field, source)| Ok((field.clone(), written(source)?)))
                .collect::<Result<_, Kept>>()?,
            prevent_default: held["prevent-default"] == true,
            stop_propagation: held["stop-propagation"] == true,
        });
    }
    let address = Names::address(space, name);
    let event = space.events.get(address);
    event.cloned().ok_or_else(|| Kept::Missing {
        name: name.to_string(),
    })
}

/// The element a field of many values repeats, and the field.
type Roots = Vec<(Path, String)>;

impl<'a> Facet<'a> {
    fn of(
        space: &'a Space,
        names: &'a Names,
        address: &str,
        view: &'a View,
        facet: &str,
    ) -> Result<Self, Kept> {
        let missing = || Kept::Missing {
            name: address.to_string(),
        };
        if let Some(found) = space.unreadable.get(address) {
            return Err(Kept::Unreadable {
                found: found.clone(),
            });
        }
        let record = names.concepts.get(address).ok_or_else(missing)?;
        let record = record.as_ref().map_err(|_| Kept::Needs {
            origin: Origin::Concept(address.to_string()),
        })?;
        let of = (address.to_string(), facet.to_string());
        let claim = names.views.get(&of).ok_or_else(missing)?;
        Ok(Self {
            space,
            names,
            view,
            record,
            short: &claim.short,
            long: &claim.long,
            changed: names.changed.contains(&of),
            directory: facet == "directory",
            read: BTreeSet::new(),
            keys: BTreeSet::new(),
            unsaid: BTreeSet::new(),
            held: BTreeSet::new(),
            home: false,
            notes: Vec::new(),
        })
    }

    fn converted(&mut self, template: &str) -> Result<Converted, Kept> {
        let top = self.without_styles(parse(template));
        let mut holes = Vec::new();
        find(&top, &mut Vec::new(), &mut holes);
        let row = match self.directory {
            true => row(&holes),
            false => None,
        };
        if self.directory && row.is_none() && holes.iter().any(|hole| hole.subject()) {
            return Err(Kept::NoCounterpart {
                said: "a directory whose rows are several elements side by side".into(),
            });
        }
        let (body, chrome): (Vec<&Hole>, Vec<&Hole>) = holes
            .iter()
            .partition(|hole| row.as_ref().is_none_or(|row| hole.host.starts_with(row)));
        if let Some(hole) = chrome.iter().find(|hole| hole.subject()) {
            return Err(Kept::NoCounterpart {
                said: format!(
                    "a directory that shows {{{}}} of its first entity outside of the rows",
                    hole.field
                ),
            });
        }
        let mut roots = self.repeated(&body);
        roots.sort();
        let markup = self.nodes(&top, &mut Vec::new(), &roots, row.as_ref(), true)?;
        let markup = match markup.as_slice() {
            [one] if one.starts_with('[') => one.clone(),
            [] => "[:div {:style \"display: contents\"}]".into(),
            several => format!(
                "[:div {{:style \"display: contents\"}} {}]",
                several.join(" ")
            ),
        };
        let mut text = String::new();
        for kind in &self.unsaid {
            text += &format!(
                "(concept :unsaid/{kind} :the xyz.tonk.unsaid/{kind} :as {kind})\n",
                kind = kind
            );
        }
        for name in &self.held {
            let claim = self.claim(name)?;
            let (short, name) = (self.short, own(name));
            text += &format!(
                "(concept :{short}-{name} :the {}-{name} :as text)\n(rule (deduce (?this :{short}-{name} \"\")) (?this :{} true :in _))\n",
                self.long, claim.short
            );
        }
        text += &format!(
            "(concept :{} :the {} :as {{:html any}})\n",
            self.short, self.long
        );
        let subject = match self.directory {
            true => format!("tonk:{}", self.record.short.trim_start_matches("tonk/")),
            false => "?this".into(),
        };
        // The premises are for the rows: with none, the page is there
        // before the first entity is.
        let premises = match self.directory && row.is_none() && !self.home {
            true => String::new(),
            false => self.premises()?,
        };
        text += &format!(
            "(view/html ({subject} :{} ?markup-of-view){premises}\n  (?markup-of-view = {markup}))\n",
            self.short
        );
        Ok(Converted {
            text,
            replaces: Vec::new(),
            instead_of: (self.changed).then(|| (self.short.to_string(), self.long.to_string())),
            notes: std::mem::take(&mut self.notes),
        })
    }

    /// `nodes` without their stylesheets, each of which is a note.
    fn without_styles(&mut self, nodes: Vec<Node>) -> Vec<Node> {
        let mut out = Vec::new();
        for node in nodes {
            match node {
                Node::Element(element)
                    if element.name == "style"
                        || element.name == "link"
                            && element.attribute("rel") == Some("stylesheet") =>
                {
                    if !self.notes.contains(&Note::Style(None)) {
                        self.notes.push(Note::Style(None));
                    }
                }
                Node::Element(mut element) => {
                    element.children = self.without_styles(element.children);
                    out.push(Node::Element(element));
                }
                text => out.push(text),
            }
        }
        out
    }

    fn field(&self, name: &str) -> Result<&'a Field, Kept> {
        self.record.fields.get(name).ok_or_else(|| Kept::Missing {
            name: format!("{{{name}}}"),
        })
    }

    /// The claim that `field` is.
    fn claim(&self, field: &str) -> Result<&'a Claim, Kept> {
        let relation = &self.field(field)?.relation;
        let claim = self.names.claims.get(relation);
        claim.ok_or_else(|| Kept::Missing {
            name: relation.clone(),
        })
    }

    /// Whether `field` holds many values, a row for each.
    fn many(&self, field: &str) -> bool {
        self.record.fields.get(field).is_some_and(|held| {
            let claim = self.names.claims.get(&held.relation);
            held.many() || claim.is_some_and(|claim| claim.keyed)
        })
    }

    /// The element each field of many values repeats: the innermost that
    /// holds all its places where one of them is on it, and otherwise one
    /// in each part below that.
    fn repeated(&self, holes: &[&Hole]) -> Roots {
        let mut hosts: BTreeMap<&str, Vec<&Path>> = BTreeMap::new();
        for hole in holes {
            if self.many(&hole.field) {
                hosts.entry(&hole.field).or_default().push(&hole.host);
            }
        }
        let mut roots = BTreeSet::new();
        for (field, hosts) in hosts {
            let shared = shared(&hosts);
            if hosts.contains(&&shared) {
                roots.insert((shared, field.to_string()));
                continue;
            }
            let mut parts: BTreeMap<usize, Vec<&Path>> = BTreeMap::new();
            for host in hosts {
                parts.entry(host[shared.len()]).or_default().push(host);
            }
            for hosts in parts.values() {
                roots.insert((self::shared(hosts), field.to_string()));
            }
        }
        roots.into_iter().collect()
    }

    /// The markup of `nodes`, which stand at `path`.
    fn nodes(
        &mut self,
        nodes: &[Node],
        path: &mut Path,
        roots: &Roots,
        row: Option<&Path>,
        spaced: bool,
    ) -> Result<Vec<String>, Kept> {
        let mut out = Vec::new();
        for (at, node) in nodes.iter().enumerate() {
            path.push(at);
            match node {
                Node::Text(text) => {
                    let text = match spaced {
                        true => folded(text, at, nodes),
                        false => text.clone(),
                    };
                    for part in segments(&text) {
                        let value = self.value(&part)?;
                        // Between elements at the top there is none to repeat.
                        let many = matches!(&part, Segment::Field(name) if self.many(name));
                        match many && path.len() == 1 {
                            true => out.push(format!("... (distinct {value})")),
                            false => out.push(value),
                        }
                    }
                }
                Node::Element(element) => {
                    let row_here = row == Some(&*path);
                    let mut made = self.element(element, path, roots, row, row_here)?;
                    for _ in roots.iter().filter(|(root, _)| root == path) {
                        made = match made.starts_with("...") {
                            // Two fields of many values on one element are
                            // one row for each pair.
                            true => made,
                            false => format!("... (distinct {made})"),
                        };
                    }
                    out.push(match row_here && !made.starts_with("...") {
                        true => format!("... (distinct {made})"),
                        false => made,
                    });
                }
            }
            path.pop();
        }
        Ok(out)
    }

    fn element(
        &mut self,
        element: &Element,
        path: &mut Path,
        roots: &Roots,
        row: Option<&Path>,
        row_here: bool,
    ) -> Result<String, Kept> {
        let name = &element.name;
        if name == "script" || name == "iframe" || name == "template" {
            return Err(Kept::NoCounterpart {
                said: format!("<{name}> in a view"),
            });
        }
        let mut attributes: Vec<(String, String)> = Vec::new();
        for (key, value) in &element.attributes {
            // What a drawing program writes on its files. A page reads none
            // of it, and a view refuses it.
            if name == "svg" && FILE.contains(&key.to_ascii_lowercase().as_str()) {
                continue;
            }
            let (key, value) = self.attribute(element, key, value.as_deref())?;
            if attributes.iter().any(|(held, _)| *held == key) {
                if let Some(event) = key.strip_prefix("on") {
                    return Err(Kept::NoCounterpart {
                        said: format!("two commands for one `{event}`"),
                    });
                }
                continue;
            }
            attributes.push((key, value));
        }
        // Two rows of the same markup would be one.
        if row_here && !attributes.iter().any(|(_, value)| value == "?this") {
            attributes.push(("data-entity".into(), "?this".into()));
        }
        let mut out = format!("[:{name}");
        if !attributes.is_empty() {
            let written: Vec<String> = attributes
                .iter()
                .map(|(key, value)| format!(":{key} {value}"))
                .collect();
            out += &format!(" {{{}}}", written.join(" "));
        }
        let spaced = !matches!(name.as_str(), "pre" | "textarea");
        for child in self.nodes(&element.children, path, roots, row, spaced)? {
            out.push(' ');
            out += &child;
        }
        out.push(']');
        Ok(out)
    }

    fn attribute(
        &mut self,
        element: &Element,
        key: &str,
        value: Option<&str>,
    ) -> Result<(String, String), Kept> {
        if let Some(sent) = sends(self.space, self.view, key, value) {
            let (name, event, command) = sent?;
            return self.handler(element, &name, event, &command);
        }
        let there = key.strip_prefix("html:");
        let key = there.unwrap_or(key);
        let key = spelled(key);
        let value = value.unwrap_or_default();
        let parts = segments(value);
        let fields = parts.iter().any(|part| matches!(part, Segment::Field(_)));
        if key == "style" && fields {
            return Err(Kept::NoCounterpart {
                said: format!("a style that a value writes, `{value}`"),
            });
        }
        if key == "model" && element.name.starts_with("tonk-") {
            match parts.as_slice() {
                // Whichever page that is by then.
                [Segment::Text(name)] if name == HOME => {
                    self.home = true;
                    return Ok((key, "?home-of-space".into()));
                }
                [Segment::Text(name)] => return Ok((key, self.model(name)?)),
                [Segment::Field(name)] if name == "dom.host/model" => {
                    return Ok((key, format!(":{}", self.record.full)));
                }
                _ => {}
            }
        }
        if element.name.contains('-')
            && key.contains('-')
            && !key.starts_with("data-")
            && !key.starts_with("aria-")
        {
            let note = Note::Attribute {
                element: element.name.clone(),
                name: key.clone(),
            };
            if !self.notes.contains(&note) {
                self.notes.push(note);
            }
        }
        // 0.5 takes `html:data-open={open}` off where the field is false. 0.6
        // does so with the attributes HTML has for it, and writes `false`
        // into these.
        if there.is_some()
            && (key.starts_with("data-") || key.starts_with("aria-"))
            && let [Segment::Field(name)] = parts.as_slice()
            && let Some(field) = self.record.fields.get(name.trim())
            && field.kind == "boolean"
            && !self.many(name.trim())
        {
            let name = name.trim();
            self.held.insert(name.to_string());
            return Ok((key, format!("(option ?{}-holds)", own(name))));
        }
        let mut values = Vec::new();
        for part in &parts {
            values.push(self.value(part)?);
        }
        let value = match values.as_slice() {
            [] => "\"\"".into(),
            [one] => one.clone(),
            several => format!("[{}]", several.join(" ")),
        };
        Ok((key, value))
    }

    /// The full name of the concept that `name` says.
    fn model(&self, name: &str) -> Result<String, Kept> {
        let address = Names::address(self.space, name);
        match self.names.concepts.get(address) {
            Some(Ok(record)) => Ok(format!(":{}", record.full)),
            Some(Err(_)) => Err(Kept::Needs {
                origin: Origin::Concept(address.to_string()),
            }),
            None => Err(Kept::Missing {
                name: name.to_string(),
            }),
        }
    }

    /// A text, or a field as its variable.
    fn value(&mut self, part: &Segment) -> Result<String, Kept> {
        let name = match part {
            Segment::Text(text) => return Ok(quoted(text)),
            Segment::Field(name) => name.trim(),
        };
        if name == "this" {
            return Ok("?this".into());
        }
        if name == "dom.host/model" {
            return Ok(quoted(&self.record.full));
        }
        if name.starts_with("dom.host/") {
            return Err(Kept::NoCounterpart {
                said: format!("{{{name}}}, which reads the element around the view"),
            });
        }
        if let Some(of) = name.strip_suffix("/key")
            && self.many(of)
        {
            self.keys.insert(of.to_string());
            self.read.insert(of.to_string());
            return Ok(format!("?{}-key", own(of)));
        }
        let field = self.field(name)?;
        self.read.insert(name.to_string());
        Ok(variable(name, field.optional && !self.many(name)))
    }

    /// `event`, which the view calls `name`, as the attribute that invokes
    /// `command`.
    fn handler(
        &mut self,
        element: &Element,
        name: &str,
        event: Event,
        command: &str,
    ) -> Result<(String, String), Kept> {
        let address = Names::address(self.space, command);
        let sent = match self.names.commands.get(address) {
            Some(Ok(record)) => record,
            Some(Err(_)) => {
                return Err(Kept::Needs {
                    origin: Origin::Command(address.to_string()),
                });
            }
            None => {
                return Err(Kept::Missing {
                    name: command.to_string(),
                });
            }
        };
        let mut fields = Vec::new();
        // Without a value for a field that the command must have, nothing is
        // sent: the handler is there where the value is.
        let mut partial = false;
        for (label, field) in &sent.fields {
            let source = event.sources.get(label);
            let value = match source {
                Some(source) => self.source(element, source, field)?,
                None => None,
            };
            let value = match value {
                Some(value) if !field.optional && value.starts_with("(option ?") => {
                    partial = true;
                    let bare = value.trim_start_matches("(option ").trim_end_matches(')');
                    bare.to_string()
                }
                Some(value) => value,
                None if field.optional => {
                    // A handler gives every field its command has, one that
                    // may be left out too (#2399).
                    self.unsaid.insert(field.kind.clone());
                    format!("(option ?unsaid-{})", field.kind)
                }
                None => {
                    return Err(Kept::NoCounterpart {
                        said: format!("`{name}` gives `{command}` no {label}"),
                    });
                }
            };
            fields.push(format!(":{label} {value}"));
        }
        let mut value = format!("(:{}! {{{}}})", sent.short, fields.join(" "));
        if partial {
            value = format!("(option {value})");
        }
        if event.prevent_default || event.stop_propagation {
            value = format!("{{:assert {value}");
            if event.prevent_default {
                value += " :prevent-default true";
            }
            if event.stop_propagation {
                value += " :stop-propagation true";
            }
            value.push('}');
        }
        Ok((format!("on{}", event.kind), value))
    }

    /// What fills `field` of a command: a variable, a constant, or a path
    /// into the event. Nothing where the element has no such attribute.
    fn source(
        &mut self,
        element: &Element,
        source: &str,
        field: &Field,
    ) -> Result<Option<String>, Kept> {
        let source = source.trim();
        if let Some(name) = source
            .strip_prefix('{')
            .and_then(|rest| rest.strip_suffix('}'))
        {
            return self
                .value(&Segment::Field(name.trim().to_string()))
                .map(Some);
        }
        if source.starts_with('.') {
            let Some(name) = source.strip_prefix(".currentTarget.dataset.") else {
                return match field.kind == "entity" {
                    true if field.picture == Picture::Beside && source == PICTURE => {
                        Err(Kept::NoCounterpart {
                            said: format!(
                                "a command that takes the uploaded picture, `{source}`, here and an entity elsewhere"
                            ),
                        })
                    }
                    true => Err(Kept::NoCounterpart {
                        said: format!("an entity read off the event, `{source}`"),
                    }),
                    false => Ok(Some(source.to_string())),
                };
            };
            let Some(value) = element.attribute(&format!("data-{}", kebab(name))) else {
                return Ok(None);
            };
            return match segments(value).as_slice() {
                [Segment::Text(text)] => constant(text, field).map(Some),
                [part] => self.value(&part.clone()).map(Some),
                [] => Ok(None),
                _ => Err(Kept::NoCounterpart {
                    said: format!("a command's field joined of several, `{value}`"),
                }),
            };
        }
        let bare = |quote| {
            source
                .strip_prefix(quote)
                .and_then(|rest: &str| rest.strip_suffix(quote))
        };
        if let Some(text) = bare('"').or(bare('\'')) {
            return constant(text, field).map(Some);
        }
        if field.kind == "entity" {
            let entity = Names::address(self.space, source);
            return match entity.contains(':') {
                true => Ok(Some(entity.to_string())),
                false => Err(Kept::Missing {
                    name: source.to_string(),
                }),
            };
        }
        constant(source, field).map(Some)
    }

    /// What binds the fields the markup reads, and says that the entity is
    /// one of the concept.
    fn premises(&self) -> Result<String, Kept> {
        let plain = self.record.plain(self.names);
        let mut out = String::new();
        let mut bound = Vec::new();
        let mut apart: Vec<(&String, &Field)> = Vec::new();
        for (label, field) in &self.record.fields {
            let read = self.read.contains(label);
            if read && plain.contains_key(label) {
                bound.push(format!(":{label} {}", variable(label, field.optional)));
            } else if read || plain.is_empty() && !field.optional {
                apart.push((label, field));
            }
        }
        if !plain.is_empty() {
            let fields = match bound.is_empty() {
                true => "_".into(),
                false => format!("{{{}}}", bound.join(" ")),
            };
            out += &format!("\n  (?this :{} {fields})", self.record.short);
            // What is read inside a repeat alone does not say that the
            // entity is there: ask it outside too.
            if fields != "_" && self.read.iter().any(|field| self.many(field)) {
                out += &format!("\n  (?this :{} _)", self.record.short);
            }
        }
        for (label, field) in apart {
            let claim = self.claim(label)?;
            let read = self.read.contains(label);
            let value = match read {
                true => format!("?{}", own(label)),
                false => "_".into(),
            };
            let value = match (claim.keyed, self.keys.contains(label)) {
                (true, true) => format!("{{?{}-key {value}}}", own(label)),
                (true, false) => format!("{{_ {value}}}"),
                (false, _) if read && field.optional && !field.many() => {
                    format!("(option {value})")
                }
                (false, _) => value,
            };
            // A row for each value stands inside a repeat, and what is there
            // for the entity itself is asked outside of it.
            if read && !field.optional && plain.is_empty() {
                let there = match claim.keyed {
                    true => "{_ _}",
                    false => "_",
                };
                out += "\n  ";
                out += &claim.read("?this", field.pick, there, " :in _");
            }
            out += "\n  ";
            out += &claim.read("?this", field.pick, &value, " :in _");
        }
        if self.home {
            out += &format!("\n  (id:{HOME} :name/referent ?home-of-space)");
        }
        for name in &self.held {
            let name = own(name);
            out += &format!("\n  (?this :{}-{name} (option ?{name}-holds))", self.short);
        }
        for kind in &self.unsaid {
            out += &format!("\n  (?this :unsaid/{kind} (option ?unsaid-{kind}))");
        }
        Ok(out)
    }
}

/// A place of a field.
struct Hole {
    field: String,
    /// The element that holds it.
    host: Path,
    /// Whether it is all of an attribute.
    alone: bool,
}

impl Hole {
    /// Whether it is of the entity, and not of the element around the view.
    fn subject(&self) -> bool {
        !self.field.starts_with("dom.host/")
    }
}

fn find(nodes: &[Node], path: &mut Path, holes: &mut Vec<Hole>) {
    for (at, node) in nodes.iter().enumerate() {
        match node {
            Node::Text(text) => {
                holes.extend(segments(text).into_iter().filter_map(|part| match part {
                    Segment::Field(field) => Some(Hole {
                        field,
                        host: path.clone(),
                        alone: false,
                    }),
                    Segment::Text(_) => None,
                }))
            }
            Node::Element(element) => {
                path.push(at);
                for (_, value) in &element.attributes {
                    let parts = segments(value.as_deref().unwrap_or_default());
                    let alone = parts.len() == 1;
                    holes.extend(parts.into_iter().filter_map(|part| match part {
                        Segment::Field(field) => Some(Hole {
                            field,
                            host: path.clone(),
                            alone,
                        }),
                        Segment::Text(_) => None,
                    }));
                }
                find(&element.children, path, holes);
                path.pop();
            }
        }
    }
}

/// The element that is a row: the outermost with a field, where it has an
/// attribute that is all `{this}`, and otherwise the one at the top that
/// holds every field.
fn row(holes: &[Hole]) -> Option<Path> {
    let holes: Vec<&Hole> = holes.iter().filter(|hole| hole.subject()).collect();
    let least = holes.iter().map(|hole| hole.host.len()).min()?;
    let outermost: BTreeSet<&Path> = holes
        .iter()
        .map(|hole| &hole.host)
        .filter(|host| host.len() == least)
        .collect();
    if let (1, Some(one)) = (outermost.len(), outermost.first())
        && holes
            .iter()
            .any(|hole| hole.alone && hole.field == "this" && hole.host == **one)
    {
        return Some((*one).clone());
    }
    let first = holes[0].host.first()?;
    holes
        .iter()
        .all(|hole| hole.host.first() == Some(first))
        .then(|| vec![*first])
}

/// The path that all of `hosts` start with.
fn shared(hosts: &[&Path]) -> Path {
    let Some((first, rest)) = hosts.split_first() else {
        return Path::new();
    };
    let length = rest.iter().fold(first.len(), |length, host| {
        first
            .iter()
            .zip(host.iter())
            .take(length)
            .take_while(|(one, other)| one == other)
            .count()
    });
    first[..length].to_vec()
}

/// `text` with its lines as spaces, as a browser shows it. At the edge of
/// an element, or beside one that stands on its own, there is none.
fn folded(text: &str, at: usize, nodes: &[Node]) -> String {
    let inline = |node: Option<&Node>| match node {
        Some(Node::Element(element)) => INLINE.contains(&element.name.as_str()),
        _ => false,
    };
    let before = at.checked_sub(1).is_some_and(|at| inline(nodes.get(at)));
    let after = inline(nodes.get(at + 1));
    let words: Vec<&str> = text.split_ascii_whitespace().collect();
    if words.is_empty() {
        return match before && after {
            true => " ".into(),
            false => String::new(),
        };
    }
    let mut out = words.join(" ");
    if before && text.starts_with(|letter: char| letter.is_ascii_whitespace()) {
        out.insert(0, ' ');
    }
    if after && text.ends_with(|letter: char| letter.is_ascii_whitespace()) {
        out.push(' ');
    }
    out
}

/// What a drawing's file says of itself.
const FILE: [&str; 4] = ["baseprofile", "version", "xml:space", "xmlns:xlink"];

/// The elements that stand in a line of text.
const INLINE: [&str; 24] = [
    "a",
    "abbr",
    "b",
    "button",
    "cite",
    "code",
    "em",
    "i",
    "img",
    "input",
    "kbd",
    "label",
    "mark",
    "q",
    "s",
    "select",
    "small",
    "span",
    "strong",
    "sub",
    "sup",
    "time",
    "tonk-display",
    "u",
];

/// `text` as a value of `field`.
pub(crate) fn constant(text: &str, field: &Field) -> Result<String, Kept> {
    let fits = match field.kind.as_str() {
        "text" | "any" => return Ok(quoted(text)),
        "boolean" => matches!(text, "true" | "false"),
        "natural" | "integer" => text.parse::<i128>().is_ok(),
        "entity" => text.contains(':') && !text.contains(char::is_whitespace),
        _ => text.parse::<f64>().is_ok(),
    };
    match fits {
        true => Ok(text.to_string()),
        false => Err(Kept::NoCounterpart {
            said: format!("`{text}` for a field of {}", field.kind),
        }),
    }
}

/// `expectedAccount` as an attribute has it, `expected-account`.
/// A letter of the name of a command.
fn is_name(letter: char) -> bool {
    letter.is_ascii_alphanumeric() || "-./:_".contains(letter)
}

/// `current-target` as `currentTarget`.
fn camel(name: &str) -> String {
    let mut parts = name.split('-');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let mut letters = part.chars();
        out.extend(letters.next().map(|letter| letter.to_ascii_uppercase()));
        out += letters.as_str();
    }
    out
}

fn kebab(name: &str) -> String {
    name.chars().fold(String::new(), |mut out, letter| {
        if letter.is_ascii_uppercase() {
            out.push('-');
        }
        out.push(letter.to_ascii_lowercase());
        out
    })
}

/// A source as an event writes it, of one a view holds.
fn written(source: &Value) -> Result<String, Kept> {
    let unreadable = || Kept::Unreadable {
        found: source.to_string(),
    };
    let held = source.as_object().and_then(|held| held.iter().next());
    let (kind, value) = held.ok_or_else(unreadable)?;
    if kind == "property" {
        let steps = value.as_array().ok_or_else(unreadable)?;
        return Ok(steps
            .iter()
            .filter_map(Value::as_str)
            .map(|step| format!(".{step}"))
            .collect());
    }
    let text = value.as_str().ok_or_else(unreadable)?;
    match kind.as_str() {
        "field" => Ok(format!("{{{text}}}")),
        "literal" => Ok(format!("\"{text}\"")),
        "reference" | "entity" => Ok(text.to_string()),
        _ => Err(unreadable()),
    }
}
