//! A concept, a command and the rules that read a command.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::names::{Claim, Names, Pick, Picture, Record, body, kind, many, stored};
use crate::{Converted, Kept, Note, Origin, Outcome, Rule, Space};

/// A rule by its address, and what became of it.
type Form<'a> = (&'a String, Result<String, Kept>);

/// The concepts, then the commands with their rules, then the rules of
/// `naming`, which name a definition as a value, each by its address.
pub(crate) fn outcomes(space: &Space, names: &Names, naming: &BTreeSet<String>) -> Vec<Outcome> {
    let mut out = Vec::new();
    let mut declared = BTreeSet::new();
    for (address, record) in &names.concepts {
        let mut added = space.concepts[address].added(space, address);
        if space.library.contains(address) && added.next().is_none() {
            continue;
        }
        let result = record
            .as_ref()
            .map_err(Clone::clone)
            .map(|record| Converted {
                text: concept(space, names, address, record, &mut declared),
                ..Converted::default()
            });
        out.push(Outcome {
            of: Origin::Concept(address.clone()),
            result,
        });
    }
    let mut rules: BTreeMap<String, Vec<Form>> = BTreeMap::new();
    let mut unanswered: BTreeMap<String, Vec<Note>> = BTreeMap::new();
    let mut plain = Vec::new();
    for (address, rule) in &space.rules {
        if space.library.contains(address) {
            continue;
        }
        let reads = commands(rule, names, None);
        // Text of the last of its commands, so that each is declared by then.
        if let Some(last) = reads.last() {
            rules
                .entry(last.clone())
                .or_default()
                .push((address, converted(address, rule, names, None)));
            // Another command that has what the rule asks for is one it
            // answers as well.
            for other in alike(rule, names).difference(&reads) {
                match converted(address, rule, names, Some(other)) {
                    Ok(form) => {
                        let reads = commands(rule, names, Some(other));
                        let last = reads.last().unwrap_or(other).clone();
                        rules.entry(last).or_default().push((address, Ok(form)));
                    }
                    Err(_) => {
                        let command = names.commands[other].as_ref();
                        let command = command.map_or(other.as_str(), |now| &now.full);
                        let note = Note::Earlier {
                            rule: address.clone(),
                            command: format!(":{command}"),
                        };
                        unanswered.entry(last.clone()).or_default().push(note);
                    }
                }
            }
        } else if naming.contains(address) {
            plain.push((address, rule));
        }
    }
    for (address, record) in &names.commands {
        let of = Origin::Command(address.clone());
        let record = match record {
            Ok(record) => record,
            Err(kept) => {
                out.push(Outcome {
                    of,
                    result: Err(kept.clone()),
                });
                continue;
            }
        };
        let own = !space.library.contains(address);
        let mut text = String::new();
        if own {
            text += &described(space.concepts[address].description.as_deref());
            text += &declaration(record);
        }
        let mut replaces = Vec::new();
        let mut kept = Vec::new();
        for (rule, form) in rules.remove(address).unwrap_or_default() {
            match form {
                Ok(form) => {
                    text += &declared_by(&space.rules[rule], names, &mut declared);
                    text += &form;
                    replaces.push(rule.clone());
                }
                Err(reason) => kept.push(Outcome {
                    of: Origin::Rule(rule.clone()),
                    result: Err(reason),
                }),
            }
        }
        if !own && replaces.is_empty() {
            out.extend(kept);
            continue;
        }
        // What it says of a rule is for whoever changed the command since.
        let changed = names.changed_to(address);
        let earlier = changed.into_iter().flat_map(|now| {
            replaces.iter().map(|rule| Note::Earlier {
                rule: rule.clone(),
                command: format!(":{}", now.full),
            })
        });
        let other = unanswered.remove(address).unwrap_or_default();
        let notes = earlier.chain(other).collect();
        out.push(Outcome {
            of,
            result: Ok(Converted {
                text,
                replaces,
                notes,
                ..Converted::default()
            }),
        });
        out.extend(kept);
    }
    // Dialog moves the rest as they are stored, and would leave these naming
    // what is no longer there.
    for (address, rule) in plain {
        let form = converted(address, rule, names, None).map(|form| Converted {
            text: declared_by(rule, names, &mut declared) + &form,
            replaces: vec![address.clone()],
            ..Converted::default()
        });
        out.push(Outcome {
            of: Origin::Rule(address.clone()),
            result: form,
        });
    }
    out
}

/// The claims `rule` reads or writes that no text has declared yet.
fn declared_by(rule: &Rule, names: &Names, declared: &mut BTreeSet<String>) -> String {
    let body = body(&rule.source);
    let relations = stored(&body).into_iter().map(relation);
    let relations = relations.filter_map(Result::ok);
    relations
        .map(|relation| declare(names, relation, declared))
        .collect()
}

fn described(description: Option<&str>) -> String {
    description
        .unwrap_or_default()
        .trim()
        .lines()
        .map(|line| format!("; {line}\n"))
        .collect()
}

/// `(concept :short :the full :as {…})` of a record.
fn declaration(record: &Record) -> String {
    let fields: Vec<String> = record
        .fields
        .iter()
        .map(|(label, field)| match field.optional {
            true => format!(":{label} (option {})", field.kind),
            false => format!(":{label} {}", field.kind),
        })
        .collect();
    format!(
        "(concept :{} :the {} :as {{{}}})\n",
        record.short,
        record.full,
        fields.join(" ")
    )
}

/// The claim of `relation` where nothing has declared it yet, and beside it
/// what picks one of its values where the claim itself does not say which.
///
/// Those are relations of the field and not of its concept, `todo.state/first`
/// beside `todo/state`, so that none is taken for a field of it.
fn declare(names: &Names, relation: &str, declared: &mut BTreeSet<String>) -> String {
    let Some(claim) = names.claims.get(relation) else {
        return String::new();
    };
    if !declared.insert(relation.to_string()) {
        return String::new();
    }
    let Claim { short, kind, .. } = claim;
    let mut text = described(claim.description.as_deref());
    text += &format!("(concept :{short} :the {relation} :as {kind})\n");
    let beside = relation.replacen('/', ".", 1);
    for pick in &claim.picked {
        let word = pick.word();
        text += &format!(
            "(concept :{short}-{word} :the {beside}/{word} :as {kind})\n\
             (rule (deduce (?this :{short}-{word} ?value))\n  \
             (?this :{short}* ({word} ?value) :in _))\n"
        );
    }
    if claim.among.is_empty() {
        return text;
    }
    text += &format!(
        "(concept :{short}-ranked :the {beside}/ranked :as {{:rank natural :value {kind}}})\n\
         (concept :{short}-first :the {beside}/first :as {kind})\n"
    );
    for (rank, value) in claim.among.iter().enumerate() {
        let value = match kind.as_str() {
            "entity" => value.clone(),
            _ => quoted(value),
        };
        text += &format!(
            "(rule (deduce (?this :{short}-ranked* {{:rank {rank} :value {value}}}))\n  \
             (?this :{short}* {value} :in _))\n"
        );
    }
    // One that is not listed is read where none of the listed is there.
    text + &format!(
        "(rule (deduce (?this :{short}-ranked* {{:rank {} :value ?value}}))\n  \
         (?this :{short}* ?value :in _))\n\
         (rule (deduce (?this :{short}-first (min ?value :by ?rank)))\n  \
         (?this :{short}-ranked* {{:rank ?rank :value ?value}}))\n",
        claim.among.len()
    )
}

/// A claim for each field that has none yet, the record, and the rule that
/// concludes it.
///
/// A field that holds many values, or a collection, is no field of the
/// record: it is read by its own claim, a value at a time. An entity with
/// none is still not one of the concept.
fn concept(
    space: &Space,
    names: &Names,
    address: &str,
    record: &Record,
    declared: &mut BTreeSet<String>,
) -> String {
    let mut text = String::new();
    let mut plain = record.clone();
    let mut there = Vec::new();
    for (label, field) in &record.fields {
        text += &declare(names, &field.relation, declared);
        let Some(claim) = names.claims.get(&field.relation) else {
            continue;
        };
        if claim.keyed || field.many() {
            plain.fields.remove(label);
            if !field.optional {
                there.push(match claim.keyed {
                    true => format!("\n  (?this :{}* {{_ _}} :in _)", claim.short),
                    false => format!("\n  (?this :{} _ :in _)", claim.short),
                });
            }
        }
    }
    if !plain.fields.values().any(|field| !field.optional) {
        return text;
    }
    text += &described(space.concepts[address].description.as_deref());
    text += &declaration(&plain);
    let head: Vec<String> = plain
        .fields
        .iter()
        .map(|(label, field)| format!(":{label} {}", variable(label, field.optional)))
        .collect();
    text += &format!(
        "(rule (deduce (?this :{} {{{}}}))",
        plain.short,
        head.join(" ")
    );
    for (label, field) in &plain.fields {
        let claim = &names.claims[&field.relation];
        let value = variable(label, field.optional);
        text += "\n  ";
        text += &claim.read("?this", field.pick, &value, " :in _");
    }
    text + &there.concat() + ")\n"
}

/// The variable of a field.
pub(crate) fn variable(label: &str, optional: bool) -> String {
    let label = own(label);
    match optional {
        true => format!("(option ?{label})"),
        false => format!("?{label}"),
    }
}

/// A field called `this` beside the subject.
pub(crate) fn own(label: &str) -> String {
    match label {
        "this" => "this-value".into(),
        label => label.into(),
    }
}

fn star(many: bool) -> &'static str {
    match many {
        true => "*",
        false => "",
    }
}

fn premises<'a>(rule: &'a Value, under: &str) -> impl Iterator<Item = &'a Value> {
    rule[under].as_array().into_iter().flatten()
}

/// The attributes a premise or a head names, with the key of each.
fn attributes(concept: &Value) -> impl Iterator<Item = (&String, &Value)> {
    attributes_of(concept, "with").chain(attributes_of(concept, "maybe"))
}

fn attributes_of<'a>(
    concept: &'a Value,
    under: &str,
) -> impl Iterator<Item = (&'a String, &'a Value)> + use<'a> {
    concept[under].as_object().into_iter().flatten()
}

/// The relation of a stored attribute, a collection by its domain.
fn relation(attribute: &Value) -> Result<&str, Kept> {
    attribute["the"]
        .as_str()
        .or_else(|| attribute["the"]["domain"].as_str())
        .ok_or_else(|| Kept::Unreadable {
            found: attribute.to_string(),
        })
}

/// The relation of an attribute that a rule reads, and its type where the
/// attribute is no collection.
fn asked(attribute: &Value) -> Result<(&str, Option<String>), Kept> {
    let said = attribute["the"].is_string().then_some(&attribute["as"]);
    let kind = said
        .and_then(Value::as_str)
        .and_then(|said| kind(said).ok());
    Ok((relation(attribute)?, kind))
}

/// `body` without each optional field it reads of a command that has it no
/// more, since a person changed the command. 0.5 answers that one all the same.
/// Where something else in the rule reads the field's variable, it stays.
fn present(mut body: Value, names: &Names, wanted: Option<&String>) -> Value {
    let mut absent = Vec::new();
    for under in ["when", "unless"] {
        for (at, premise) in premises(&body, under).enumerate() {
            let of = |held: &str| attributes_of(&premise["assert"], held);
            let (optional, asks): (Vec<_>, Vec<_>) = (of("with").map(|it| (false, it)))
                .chain(of("maybe").map(|it| (true, it)))
                .partition(|(maybe, (_, attribute))| *maybe || attribute["optional"] == true);
            let asks: Vec<_> = asks
                .iter()
                .filter_map(|(_, (_, attribute))| asked(attribute).ok())
                .collect();
            if optional.is_empty() || !asks.iter().any(|(relation, _)| names.sent(relation)) {
                continue;
            }
            let Some((_, command)) = chosen(names, &asks, wanted) else {
                continue;
            };
            for (_, (key, attribute)) in optional {
                let has = relation(attribute).is_ok_and(|the| command.label(the).is_some());
                let term = &premise["where"][key];
                let alone = match term["?"]["name"].as_str() {
                    Some(name) => mentions(&body, name) == 1,
                    None => term.is_null() || term.get("?").is_some(),
                };
                if !has && alone {
                    absent.push((under, at, key.clone()));
                }
            }
        }
    }
    for (under, at, key) in absent {
        let premise = &mut body[under][at];
        for held in ["with", "maybe"] {
            if let Some(held) = premise["assert"][held].as_object_mut() {
                held.remove(&key);
            }
        }
        if let Some(terms) = premise["where"].as_object_mut() {
            terms.remove(&key);
        }
    }
    body
}

/// How often `body` names the variable `name`, as a term or as a field of what
/// it writes.
fn mentions(body: &Value, name: &str) -> usize {
    let written = ["deduce", "assert!", "retract!"].into_iter();
    let written = written.flat_map(|head| attributes(&body[head]));
    let written = written.filter(|(key, _)| *key == name).count();
    fn terms(held: &Value, name: &str) -> usize {
        let own = usize::from(held["?"]["name"] == name);
        own + match held {
            Value::Object(held) => held.values().map(|held| terms(held, name)).sum(),
            Value::Array(held) => held.iter().map(|held| terms(held, name)).sum(),
            _ => 0,
        }
    }
    written + terms(&body["when"], name) + terms(&body["unless"], name)
}

/// Of the commands that have what a rule asks for, the one at `wanted` if it is
/// among them, or [`Names::command`]'s.
fn chosen<'a>(
    names: &'a Names,
    asked: &[(&str, Option<String>)],
    wanted: Option<&String>,
) -> Option<(&'a String, &'a Record)> {
    let mut having = names.commands(asked);
    let wanted = having.find(|address| Some(*address) == wanted);
    let wanted = wanted.and_then(|address| Some((address, names.commands[address].as_ref().ok()?)));
    wanted.or_else(|| names.command(asked))
}

/// Every command with a name that `rule` answers in 0.5, by their address.
fn alike(rule: &Rule, names: &Names) -> BTreeSet<String> {
    let body = present(body(&rule.source), names, None);
    let read = premises(&body, "when").map(|premise| {
        let asked = attributes(&premise["assert"]).filter_map(|(_, held)| asked(held).ok());
        asked.collect::<Vec<_>>()
    });
    let sent = read.filter(|read| read.iter().any(|(relation, _)| names.sent(relation)));
    sent.flat_map(|read| names.commands(&read).cloned().collect::<Vec<_>>())
        .collect()
}

/// The commands `rule` reads, by their address, `wanted` among them where it
/// may be.
fn commands(rule: &Rule, names: &Names, wanted: Option<&String>) -> BTreeSet<String> {
    let body = present(body(&rule.source), names, wanted);
    premises(&body, "when")
        .chain(premises(&body, "unless"))
        .filter_map(|premise| {
            let read: Vec<_> = attributes(&premise["assert"])
                .filter_map(|(_, attribute)| asked(attribute).ok())
                .collect();
            let sent = read.iter().any(|(relation, _)| names.sent(relation));
            chosen(names, &read, wanted).filter(|_| sent)
        })
        .map(|(address, _)| address.clone())
        .collect()
}

/// The words a rule's variables go by: a stored one says `~0`. And the command
/// that this form of the rule is to read.
#[derive(Default)]
struct Variables {
    wanted: Option<String>,
    held: BTreeMap<String, String>,
    taken: BTreeSet<String>,
}

impl Variables {
    fn name(&mut self, stored: &str, wanted: &str) -> String {
        if stored == "this" {
            return "?this".into();
        }
        if let Some(name) = self.held.get(stored) {
            return format!("?{name}");
        }
        let wanted: String = match wanted {
            "this" => "value".into(),
            wanted => wanted.into(),
        };
        let mut name = wanted.clone();
        let mut at = 2;
        while !self.taken.insert(name.clone()) {
            name = format!("{wanted}-{at}");
            at += 1;
        }
        self.held.insert(stored.into(), name.clone());
        format!("?{name}")
    }

    /// A variable that nothing else is.
    fn fresh(&mut self, wanted: &str) -> String {
        let at = self.held.len();
        self.name(&format!("{wanted}/fresh-{at}"), wanted)
    }

    /// A stored term as text: a variable, `_`, or a constant.
    fn term(&mut self, term: &Value, wanted: &str) -> Result<String, Kept> {
        if let Some(variable) = term.get("?") {
            return Ok(match variable["name"].as_str() {
                Some(name) => self.name(name, wanted),
                None => "_".into(),
            });
        }
        constant(term)
    }
}

/// `{"text:": "ready"}`, or the value by itself.
fn constant(term: &Value) -> Result<String, Kept> {
    let unreadable = || Kept::Unreadable {
        found: term.to_string(),
    };
    let (kind, value) = match term.as_object() {
        Some(typed) if typed.len() == 1 => typed
            .iter()
            .next()
            .map(|(kind, value)| (kind.as_str(), value))
            .ok_or_else(unreadable)?,
        Some(_) => return Err(unreadable()),
        None => ("", term),
    };
    match (kind.split(':').next().unwrap_or_default(), value) {
        ("entity", Value::String(address)) => Ok(address.clone()),
        ("text" | "", Value::String(text)) => Ok(quoted(text)),
        ("boolean" | "", Value::Bool(value)) => Ok(value.to_string()),
        ("natural" | "integer" | "", Value::Number(number)) => Ok(number.to_string()),
        ("float", Value::Number(number)) => match number.is_f64() {
            true => Ok(number.to_string()),
            false => Ok(format!("{number}.0")),
        },
        _ => Err(unreadable()),
    }
}

/// `text` between quotes, as the notation reads it back.
pub(crate) fn quoted(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The last word of a relation, for a variable that holds its value.
fn word(relation: &str) -> &str {
    relation.rsplit(['/', '.']).next().unwrap_or(relation)
}

/// Where a stored attribute is read or written, ` :in :session`, or `none`
/// where it does not say.
fn layer(attribute: &Value, none: &str) -> Result<String, Kept> {
    let layer = match &attribute["in"] {
        Value::Null => return Ok(none.into()),
        Value::String(name) => name.as_str(),
        typed => typed["entity:"].as_str().ok_or_else(|| Kept::Unreadable {
            found: typed.to_string(),
        })?,
    };
    match layer {
        "session:" => Ok(" :in :session".into()),
        "control:" => Ok(" :in :channel".into()),
        "memory:" => Ok(String::new()),
        other => Err(Kept::NoCounterpart {
            said: format!("the layer {other}"),
        }),
    }
}

fn claimed<'a>(names: &'a Names, relation: &str) -> Result<&'a Claim, Kept> {
    names.claims.get(relation).ok_or_else(|| Kept::Missing {
        name: relation.to_string(),
    })
}

/// `rule`, which reads a command, `wanted` where it may be, as forms of 0.6.
fn converted(
    address: &str,
    rule: &Rule,
    names: &Names,
    wanted: Option<&String>,
) -> Result<String, Kept> {
    let body = present(body(&rule.source), names, wanted);
    let known = [
        "when",
        "unless",
        "deduce",
        "assert!",
        "retract!",
        "description",
    ];
    let unknown = match &body {
        Value::Object(body) => body.keys().find(|key| !known.contains(&key.as_str())),
        _ => {
            return Err(Kept::Unreadable {
                found: "a rule with no body".into(),
            });
        }
    };
    if let Some(unknown) = unknown {
        return Err(Kept::Unreadable {
            found: format!("a rule with {unknown}"),
        });
    }
    let mut variables = Variables {
        wanted: wanted.cloned(),
        ..Variables::default()
    };
    // What the rule writes gives the variables their names, then what it
    // reads. A field that is written and never read is one that need not be
    // given, and is not.
    let mut bound = BTreeSet::new();
    names_in(&body["when"], &mut bound);
    for head in ["deduce", "assert!", "retract!"] {
        for (name, attribute) in attributes(&body[head]) {
            if bound.contains(name) {
                variables.name(name, word(relation(attribute)?));
            }
        }
    }
    let mut when = Vec::new();
    for premise in premises(&body, "when") {
        when.extend(read(premise, names, &mut variables)?);
    }
    let mut text = String::new();
    for (at, premise) in premises(&body, "unless").enumerate() {
        when.push(match read(premise, names, &mut variables)?.as_slice() {
            [form] => format!("(unless {form})"),
            _ => {
                let hash = address.rsplit(':').next().unwrap_or(address);
                let hash: String = hash.to_lowercase().chars().take(8).collect();
                let name = format!("rule-{hash}/met-{}", at + 1);
                let (met, form) = together(&name, premise, names, &mut variables)?;
                text += &met;
                form
            }
        });
    }
    text += &described(rule.description.as_deref());
    if let Some(head) = body.get("deduce") {
        let mut forms = String::new();
        for fact in facts(head, names, &mut variables)? {
            forms += &format!("(rule (deduce {fact})\n  {})\n", when.join("\n  "));
        }
        return Ok(text + &forms);
    }
    let mut effects = String::new();
    for (stored, word) in [("assert!", ":assert"), ("retract!", ":retract")] {
        if let Some(head) = body.get(stored) {
            let facts = facts(head, names, &mut variables)?;
            // What a premise reads and the head only repeats is not written.
            let changed: Vec<String> = facts
                .iter()
                .filter(|fact| {
                    stored == "retract!" || !when.contains(&fact.replace(")", " :in _)"))
                })
                .cloned()
                .collect();
            let facts = match changed.is_empty() {
                true => facts,
                false => changed,
            };
            effects += &format!("\n  {word} #{{{}}}", facts.join("\n    "));
        }
    }
    Ok(format!(
        "{text}(induce {{:when #{{{}}}{effects}}})\n",
        when.join("\n    ")
    ))
}

/// The facts a head says, one for each of its attributes. A stored head
/// names its variables as its fields.
fn facts(head: &Value, names: &Names, variables: &mut Variables) -> Result<Vec<String>, Kept> {
    let mut facts = Vec::new();
    for (name, attribute) in attributes(head) {
        if attribute["optional"] == true && !variables.held.contains_key(name) {
            continue;
        }
        let relation = relation(attribute)?;
        let claim = claimed(names, relation)?;
        let mut value = variables.name(name, word(relation));
        if claim.keyed {
            let key = variables.name(&format!("{name}/key"), "key");
            value = format!("{{{key} {value}}}");
        }
        facts.push(format!(
            "(?this :{}{} {value}{})",
            claim.short,
            star(claim.keyed || many(attribute)),
            layer(attribute, "")?
        ));
    }
    Ok(facts)
}

/// A premise as forms: a command as one, a concept as one for each of its
/// attributes, a formula as one.
fn read(premise: &Value, names: &Names, variables: &mut Variables) -> Result<Vec<String>, Kept> {
    let unreadable = || Kept::Unreadable {
        found: premise.to_string(),
    };
    let none = Map::new();
    let terms = premise["where"].as_object().unwrap_or(&none);
    if let Some(formula) = premise["assert"].as_str() {
        return Ok(vec![applied(formula, terms, variables)?]);
    }
    let concept = &premise["assert"];
    let read: Vec<_> = attributes(concept)
        .map(|(_, attribute)| asked(attribute))
        .collect::<Result<_, _>>()?;
    if read.is_empty() {
        return Err(unreadable());
    }
    let this = match terms.get("this") {
        Some(term) => variables.term(term, "subject")?,
        None => "_".into(),
    };
    // Several forms are of one subject only where it has a name.
    let this = match this.as_str() {
        "_" if read.len() > 1 && !read.iter().any(|(relation, _)| names.sent(relation)) => {
            variables.fresh("subject")
        }
        _ => this,
    };
    if read.iter().any(|(relation, _)| names.sent(relation)) {
        let (_, command) =
            chosen(names, &read, variables.wanted.as_ref()).ok_or_else(unreadable)?;
        let mut fields = Vec::new();
        let mut there = Vec::new();
        for (key, attribute) in attributes(concept) {
            let label = command.label(relation(attribute)?).ok_or_else(unreadable)?;
            let Some(term) = terms.get(key) else { continue };
            let field = &command.fields[label];
            let value = variables.term(term, label)?;
            if value == "_" && !field.optional {
                continue;
            }
            // The event says the address of a picture, and an upload has
            // stored it on the picture as well.
            if field.picture == Picture::Alone {
                let address = variables.fresh("address");
                fields.push(format!(":{label} {address}"));
                there.push(format!("({value} :asset/address {address})"));
                continue;
            }
            if !field.optional || !value.starts_with(['?', '_']) {
                fields.push(format!(":{label} {value}"));
                continue;
            }
            let optional = attribute["optional"] == true;
            let value = match value.as_str() {
                "_" if optional => continue,
                "_" => variables.fresh(label),
                _ => value,
            };
            fields.push(format!(":{label} (option {value})"));
            // The rule asks that it be there.
            if !optional {
                there.push(format!("({} {value})", field.kind));
            }
        }
        let record = match fields.is_empty() {
            true => "_".into(),
            false => format!("{{{}}}", fields.join(" ")),
        };
        let mut forms = vec![format!("({this} :{}! {record})", command.short)];
        forms.extend(there);
        return Ok(forms);
    }
    let mut forms = Vec::new();
    for (key, attribute) in attributes(concept) {
        let relation = relation(attribute)?;
        let claim = claimed(names, relation)?;
        let blank = Value::from(Map::from_iter([("?".to_string(), Value::from(Map::new()))]));
        let term = terms.get(key).unwrap_or(&blank);
        let optional = attribute["optional"] == true || concept["maybe"].get(key).is_some();
        let value = match claim.keyed {
            true => format!(
                "{{{} {}}}",
                variables.term(term.get("the").unwrap_or(&blank), "key")?,
                variables.term(term.get("is").unwrap_or(&blank), word(relation))?
            ),
            false => variables.term(term, word(relation))?,
        };
        let value = match optional {
            true if value == "_" => continue,
            true => format!("(option {value})"),
            false => value,
        };
        let pick = Pick::read(attribute);
        let layer = &layer(attribute, " :in _")?;
        if optional && matches!(pick, Pick::Max | Pick::Min) && layer != " :in _" {
            return Err(Kept::NoCounterpart {
                said: format!("the {} of one layer, where there may be none", pick.word()),
            });
        }
        // The greatest is picked, and then asked whether it is this one.
        if matches!(pick, Pick::Max | Pick::Min) && !value.starts_with(['?', '_', '(']) {
            let picked = variables.fresh(word(relation));
            forms.push(claim.read(&this, pick, &picked, layer));
            forms.push(format!("({picked} = {value})"));
            continue;
        }
        forms.push(claim.read(&this, pick, &value, layer));
    }
    Ok(forms)
}

/// An `unless` of several attributes of one subject: a record that holds
/// where all of them do, and the form that says it does not. Written as a
/// form for each, one of them would do.
fn together(
    name: &str,
    premise: &Value,
    names: &Names,
    variables: &mut Variables,
) -> Result<(String, String), Kept> {
    let mut premise = premise.clone();
    let this = match premise["where"].get("this") {
        Some(term) => variables.term(term, "subject")?,
        None => "_".into(),
    };
    let subject = variables.name(&format!("{name}/subject"), "held");
    premise["where"]["this"] = serde_json::json!({"?": {"name": format!("{name}/subject")}});
    let mut fields = BTreeMap::new();
    for (key, attribute) in attributes(&premise["assert"]) {
        let term = &premise["where"][key];
        let claim = claimed(names, relation(attribute)?)?;
        let value = match claim.keyed {
            true => &term["is"],
            false => term,
        };
        if value["?"]["name"].is_string() {
            let variable = variables.term(value, word(relation(attribute)?))?;
            let kind = match claim.keyed {
                true => "any".into(),
                false => claim.kind.clone(),
            };
            fields.insert(variable, kind);
        }
        if term["the"]["?"]["name"].is_string() {
            fields.insert(variables.term(&term["the"], "key")?, "text".into());
        }
    }
    let forms = read(&premise, names, variables)?;
    let (kinds, held) = match fields.is_empty() {
        true => (":met boolean".into(), ":met true".into()),
        false => {
            let kinds: Vec<String> = fields
                .iter()
                .map(|(name, kind)| format!(":{} {kind}", &name[1..]))
                .collect();
            let held: Vec<String> = fields
                .keys()
                .map(|name| format!(":{} {name}", &name[1..]))
                .collect();
            (kinds.join(" "), held.join(" "))
        }
    };
    let met = format!(
        "(concept :{name} :the xyz.tonk.{name} :as {{{kinds}}})\n\
         (rule (deduce ({subject} :{name} {{{held}}}))\n  {})\n",
        forms.join("\n  ")
    );
    // A rule can't take a record apart under `unless`: it is named first.
    let record = variables.fresh("met");
    Ok((
        met,
        format!("({record} = {{{held}}})\n    (unless ({this} :{name} {record}))"),
    ))
}

/// The names of the variables in `term`.
fn names_in(term: &Value, names: &mut BTreeSet<String>) {
    match term {
        Value::Object(fields) => {
            if let Some(name) = fields.get("?").and_then(|held| held["name"].as_str()) {
                names.insert(name.into());
            }
            fields.values().for_each(|field| names_in(field, names));
        }
        Value::Array(terms) => terms.iter().for_each(|term| names_in(term, names)),
        _ => {}
    }
}

/// The formulas of 0.5 whose answer is `is`. `math/sum` is `math-sum` now,
/// and takes the same.
const FORMULAS: [&str; 19] = [
    "math/sum",
    "math/difference",
    "math/product",
    "math/quotient",
    "math/modulo",
    "math/floor",
    "math/round",
    "math/truncate",
    "text/concatenate",
    "text/length",
    "text/upper-case",
    "text/lower-case",
    "text/like",
    "text/from",
    "boolean/and",
    "boolean/or",
    "boolean/not",
    "dialog/position",
    "coalesce",
];

/// A formula or a comparison.
fn applied(
    formula: &str,
    terms: &Map<String, Value>,
    variables: &mut Variables,
) -> Result<String, Kept> {
    let term = |name: &str, variables: &mut Variables| match terms.get(name) {
        Some(term) => variables.term(term, name),
        None => Ok("_".into()),
    };
    match formula {
        "==" => {
            let this = term("this", variables)?;
            return Ok(format!("({this} = {})", term("is", variables)?));
        }
        "<" | "<=" | ">" | ">=" => {
            let of = term("of", variables)?;
            return Ok(format!("({of} {formula} {})", term("with", variables)?));
        }
        _ => {}
    }
    if !FORMULAS.contains(&formula) {
        return Err(Kept::NoCounterpart {
            said: format!("the formula {formula}"),
        });
    }
    let name = match formula {
        "dialog/position" => "position".into(),
        formula => formula.replace('/', "-"),
    };
    let mut given = Vec::new();
    for key in terms.keys().filter(|key| *key != "is") {
        given.push((key, term(key, variables)?));
    }
    let given = match given.as_slice() {
        [(_, value)] => value.clone(),
        many => {
            let fields: Vec<String> = many
                .iter()
                .map(|(key, value)| format!(":{key} {value}"))
                .collect();
            format!("{{{}}}", fields.join(" "))
        }
    };
    Ok(format!("({given} {name} {})", term("is", variables)?))
}
