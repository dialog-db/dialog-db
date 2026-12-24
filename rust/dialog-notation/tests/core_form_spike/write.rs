//! The writer: the engine's canonical rule, as its stored body holds it,
//! to the canonical core form as a plain value.
//!
//! It walks the body the engine encodes (`DeductiveRule::encode`,
//! `InductiveRule::encode`), which is the rule after `canonical.rs`, so
//! which rules are one rule is the engine's answer and nothing here
//! decides it. Every construct has a function of its own, and what none
//! knows is refused by name, never passed through.

use std::collections::BTreeMap;

use anyhow::{Context, Result, anyhow, bail};
use dialog_corpus::Value;
use ipld_core::ipld::Ipld;

use super::value::{Layout, call, map, set, sym, text, tuple};

pub type Fields = BTreeMap<String, Ipld>;

/// The symbols that are marks where a term or a pattern stands, so a
/// constant that is one of them is written under a quote.
pub fn is_marked(word: &str) -> bool {
    word.starts_with('?') || matches!(word, "_" | "..." | "unquote" | "()" | "[]")
}

pub fn fields(ipld: &Ipld) -> Result<&Fields> {
    match ipld {
        Ipld::Map(fields) => Ok(fields),
        other => bail!("expected a map, found {other:?}"),
    }
}

fn items(ipld: &Ipld) -> Result<&[Ipld]> {
    match ipld {
        Ipld::List(items) => Ok(items),
        other => bail!("expected a list, found {other:?}"),
    }
}

fn string(ipld: &Ipld) -> Result<&str> {
    match ipld {
        Ipld::String(text) => Ok(text),
        other => bail!("expected text, found {other:?}"),
    }
}

/// The one entry of a map of one entry.
fn only(fields: &Fields) -> Option<(&str, &Ipld)> {
    let mut entries = fields.iter();
    match (entries.next(), entries.next()) {
        (Some((key, value)), None) => Some((key.as_str(), value)),
        _ => None,
    }
}

/// The names a constant is tagged by in a stored body.
pub const TAGS: [&str; 11] = [
    "bytes:",
    "entity:",
    "boolean:",
    "text:",
    "natural:",
    "integer:",
    "float:",
    "decimal:",
    "record:",
    "symbol:",
    "composite:",
];

pub struct Writer {
    pub layout: Layout,
}

impl Writer {
    fn call(&self, parts: Vec<Value>) -> Result<Value> {
        call(self.layout, parts)
    }

    fn word_call(&self, word: &str, parts: Vec<Value>) -> Result<Value> {
        let mut all = vec![sym(word)?];
        all.extend(parts);
        self.call(all)
    }

    /// The canonical core form of the rule `body` stores.
    pub fn rule(&self, body: &[u8]) -> Result<Value> {
        let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
        let envelope = fields(&ipld)?;
        let format = match envelope.get("format") {
            Some(Ipld::Integer(format)) => *format,
            other => bail!("a body of no format: {other:?}"),
        };
        let rule = fields(envelope.get("rule").ok_or_else(|| anyhow!("no rule"))?)?;
        let mut kind = None;
        let mut held: Vec<(Value, Value)> = Vec::new();
        let mut when = Vec::new();
        for (key, value) in rule {
            match key.as_str() {
                "deduce" if format == 6 => {
                    kind = Some("deduce");
                    held.push((text("assert"), set(self.writes(value)?)?));
                }
                // A folding rule, which the engine writes for itself:
                // one concept's head, in format 4 or 5.
                "deduce" => {
                    kind = Some("deduce");
                    held.push((text("fold"), self.concept(value)?));
                }
                "induce" => {
                    kind = Some("induce");
                    for (polarity, writes) in fields(value)? {
                        match polarity.as_str() {
                            "assert" | "retract" => {
                                held.push((text(polarity), set(self.writes(writes)?)?))
                            }
                            other => bail!("an induction holds no `{other}`"),
                        }
                    }
                }
                "when" => {
                    for premise in items(value)? {
                        when.push(self.premise(premise).context("in `when`")?);
                    }
                }
                "unless" => {
                    for premise in items(value)? {
                        let premise = self.premise(premise).context("in `unless`")?;
                        when.push(self.word_call("unless", vec![premise])?);
                    }
                }
                "needs" => held.push((
                    text("needs"),
                    set(items(value)?
                        .iter()
                        .map(|need| Ok(text(string(need)?)))
                        .collect::<Result<_>>()?)?,
                )),
                "name" | "trigger" => held.push((text(key), text(string(value)?))),
                "reduce" => {
                    let mut folds = Vec::new();
                    for (field, spec) in fields(value)? {
                        folds.push((self.name(field)?, self.data(spec)?));
                    }
                    held.push((text("reduce"), map(folds)?));
                }
                other => bail!("a rule holds no `{other}`"),
            }
        }
        held.push((text("when"), set(when)?));
        let kind = kind.ok_or_else(|| anyhow!("a rule of no head"))?;
        self.word_call(kind, vec![map(held)?])
    }

    /// A canonical variable's name as the core form writes it: `~0` is
    /// `?0`. A name the labelling did not give (`this`, a folding rule's
    /// field) is kept.
    fn variable(&self, name: &str) -> Result<Value> {
        let spelled = match name.strip_prefix('~') {
            Some(rest) => rest,
            None if name.starts_with(|first: char| first.is_ascii_digit()) => {
                bail!("a variable named `{name}`, which reads as a canonical one")
            }
            None => name,
        };
        sym(&format!("?{spelled}"))
    }

    /// A field's name where it is a variable's: the key of a fold.
    fn name(&self, name: &str) -> Result<Value> {
        self.variable(name)
    }

    /// A type as a typed variable and the `type` constraint hold it: one
    /// member with nothing narrowing it is its word, anything else the
    /// map the body holds, its members a set of words.
    fn kind(&self, kind: &Ipld) -> Result<Value> {
        let held = fields(kind)?;
        let members = |members: &Ipld| -> Result<Vec<Value>> {
            fields(members)?
                .iter()
                .map(|(member, nothing)| match nothing {
                    Ipld::Map(empty) if empty.is_empty() => sym(member),
                    other => bail!("a member of a type holding {other:?}"),
                })
                .collect()
        };
        if let Some(("type", only)) = only(held)
            && let [member] = members(only)?.as_slice()
        {
            return Ok(member.clone());
        }
        let mut entries = Vec::new();
        for (slot, value) in held {
            let value = match slot.as_str() {
                "type" => set(members(value)?)?,
                _ => self.data(value)?,
            };
            entries.push((text(slot), value));
        }
        map(entries)
    }

    /// A variable or a blank without its type, and its type.
    fn variable_parts<'a>(&self, term: &'a Ipld) -> Result<Option<(Value, Option<&'a Ipld>)>> {
        let Ipld::Map(held) = term else {
            return Ok(None);
        };
        let Some(("?", Ipld::Map(variable))) = only(held) else {
            return Ok(None);
        };
        let mut name = None;
        let mut kind = None;
        for (key, value) in variable {
            match key.as_str() {
                "name" => name = Some(self.variable(string(value)?)?),
                "type" => kind = Some(value),
                other => bail!("a variable holds no `{other}`"),
            }
        }
        Ok(Some((name.map_or_else(|| sym("_"), Ok)?, kind)))
    }

    /// A constant where a term stands. A symbol that is a mark, and a
    /// list, a map or a set, is written under a quote: bare, it would be
    /// a variable or a pattern.
    fn constant(&self, value: Value) -> Result<Value> {
        let quoted = match &value {
            Value::Symbol(_) => super::value::word(&value).is_some_and(is_marked),
            Value::Composite(_) => true,
            _ => false,
        };
        if quoted {
            self.word_call("quote", vec![value])
        } else {
            Ok(value)
        }
    }

    /// The constant a body tags by its type, when `term` is one.
    fn tagged(&self, term: &Ipld) -> Result<Option<Value>> {
        let Ipld::Map(held) = term else {
            return Ok(None);
        };
        let Some((tag, _)) = only(held) else {
            return Ok(None);
        };
        if !TAGS.contains(&tag) && !tag.starts_with("composite:") {
            return Ok(None);
        }
        let value: Value = ipld_core::serde::from_ipld(term.clone())
            .map_err(|error| anyhow!("a constant under `{tag}` that is no value: {error}"))?;
        Ok(Some(value))
    }

    /// A term where a premise, a write or a formula's cell holds one: a
    /// variable, a blank, a constant, or a pattern.
    fn term(&self, term: &Ipld) -> Result<Value> {
        if let Some((variable, kind)) = self.variable_parts(term)? {
            return match kind {
                Some(kind) => self.call(vec![variable, self.kind(kind)?]),
                None => Ok(variable),
            };
        }
        if let Some(constant) = self.tagged(term)? {
            return self.constant(constant);
        }
        if let Ipld::Map(held) = term
            && let Some(("match", pattern)) = only(held)
        {
            return self.word_call("quasiquote", vec![self.pattern(pattern)?]);
        }
        bail!("a term with no spelling: {term:?}")
    }

    /// What a pattern holds that is no part of the form it takes: a
    /// typed variable, and a constant that would read as a mark or as a
    /// pattern. Written under an unquote, as a term is written outside.
    fn escaped(&self, term: Value) -> Result<Value> {
        self.word_call("unquote", vec![term])
    }

    /// A leaf of a pattern.
    fn leaf(&self, term: &Ipld) -> Result<Value> {
        if let Some((variable, kind)) = self.variable_parts(term)? {
            return match kind {
                Some(kind) => self.escaped(self.call(vec![variable, self.kind(kind)?])?),
                None => Ok(variable),
            };
        }
        if let Some(constant) = self.tagged(term)? {
            let written = self.constant(constant.clone())?;
            return if written == constant {
                Ok(written)
            } else {
                self.escaped(written)
            };
        }
        bail!("a leaf of a pattern with no spelling: {term:?}")
    }

    /// A pattern as the form it takes: a list pattern a tuple, a map
    /// pattern a struct, what takes the rest under `...`.
    fn pattern(&self, pattern: &Ipld) -> Result<Value> {
        let Ipld::Map(held) = pattern else {
            bail!("a pattern that is no map: {pattern:?}");
        };
        let run = |word: Value| self.word_call("...", vec![word]);
        if let Some(list) = held.get("list") {
            let mut parts = Vec::new();
            for item in items(list)? {
                parts.push(self.pattern(item)?);
            }
            for (key, value) in held {
                match key.as_str() {
                    "list" | "after" => {}
                    "..." => parts.push(run(self.leaf(value)?)?),
                    "each" => parts.push(run(self.pattern(value)?)?),
                    other => bail!("a list pattern holds no `{other}`"),
                }
            }
            if let Some(after) = held.get("after") {
                for item in items(after)? {
                    parts.push(self.pattern(item)?);
                }
            }
            return tuple(self.layout, parts);
        }
        if let Some(entries) = held.get("map") {
            let mut parts = Vec::new();
            for entry in items(entries)? {
                let [key, value] = items(entry)? else {
                    bail!("an entry of a map pattern is a pair");
                };
                let key = self
                    .tagged(key)?
                    .ok_or_else(|| anyhow!("a key of a map pattern that is no constant"))?;
                if super::value::word(&key) == Some("...") {
                    bail!("a map pattern's key that is the symbol `...`: no spelling");
                }
                parts.push((key, self.pattern(value)?));
            }
            for (key, value) in held {
                match key.as_str() {
                    "map" => {}
                    "..." => parts.push((sym("...")?, self.leaf(value)?)),
                    other => bail!("a map pattern holds no `{other}`"),
                }
            }
            return map(parts);
        }
        self.leaf(pattern)
    }

    /// What a body holds that is no term and no premise, as plain data:
    /// a pick, a fold, a concept's field, what narrows a type. A
    /// variable inside it is written as a variable.
    fn data(&self, data: &Ipld) -> Result<Value> {
        if let Some((variable, kind)) = self.variable_parts(data)? {
            return match kind {
                Some(kind) => self.call(vec![variable, self.kind(kind)?]),
                None => Ok(variable),
            };
        }
        Ok(match data {
            Ipld::String(held) => text(held),
            Ipld::Bool(held) => Value::Boolean(*held),
            Ipld::Integer(held) => match u128::try_from(*held) {
                Ok(natural) => Value::UnsignedInt(natural),
                Err(_) => Value::SignedInt(*held),
            },
            // A plain value holds one kind of number, so a float that is
            // a whole number says it is a float.
            Ipld::Float(held) if held.fract() == 0.0 => {
                self.word_call("float", vec![Value::Float(*held)])?
            }
            Ipld::Float(held) => Value::Float(*held),
            Ipld::Bytes(held) => Value::Bytes(held.clone()),
            Ipld::List(held) => tuple(
                self.layout,
                held.iter()
                    .map(|item| self.data(item))
                    .collect::<Result<_>>()?,
            )?,
            Ipld::Map(held) => map(held
                .iter()
                .map(|(key, value)| Ok((text(key), self.data(value)?)))
                .collect::<Result<_>>()?)?,
            other => bail!("data with no spelling: {other:?}"),
        })
    }

    /// A relation as a claim's head writes it: the keyword of its name,
    /// starred where it holds many, in a call with its type where there
    /// is one. Anything else a premise or a write reads (a variable, a
    /// keyed collection) is written as it is, with `many` among the
    /// options.
    fn relation(
        &self,
        the: &Ipld,
        many: bool,
        kind: Option<Value>,
        options: &mut Vec<(Value, Value)>,
    ) -> Result<Value> {
        let name = match the {
            Ipld::String(name) => Some(name.clone()),
            other => match self.tagged(other)? {
                Some(Value::Symbol(symbol)) => Some(symbol.as_str().to_string()),
                _ => None,
            },
        };
        let relation = match name {
            Some(name) if !name.ends_with('*') => {
                let star = if many { "*" } else { "" };
                Value::Entity(
                    dialog_corpus::Entity::label(&format!("{name}{star}"))
                        .map_err(|error| anyhow!("`{name}` is no keyword: {error}"))?,
                )
            }
            _ => {
                if many {
                    options.push((text("cardinality"), text("many")));
                }
                match self.variable_parts(the)? {
                    Some(_) => self.term(the)?,
                    None => self.data(the)?,
                }
            }
        };
        match kind {
            Some(kind) => self.call(vec![relation, kind]),
            None => Ok(relation),
        }
    }

    /// The writes of a head, in either of the two ways a body lists them.
    fn writes(&self, writes: &Ipld) -> Result<Vec<Value>> {
        match writes {
            Ipld::List(writes) => writes.iter().map(|write| self.write(write)).collect(),
            // A concept's fields: each a write about `this` whose value
            // is the variable the field is named by.
            Ipld::Map(by_name) => by_name
                .iter()
                .map(|(name, field)| {
                    let mut attribute = fields(field)?.clone();
                    let optional = attribute.remove("optional");
                    let variable = |name: &str| {
                        Ipld::Map(
                            [(
                                "?".to_string(),
                                Ipld::Map(
                                    [("name".to_string(), Ipld::String(name.to_string()))].into(),
                                ),
                            )]
                            .into(),
                        )
                    };
                    let mut write: Fields = [
                        ("of".to_string(), variable("this")),
                        ("is".to_string(), variable(name)),
                    ]
                    .into();
                    if matches!(attribute.get("the"), Some(Ipld::Map(_))) {
                        write.insert("key".into(), variable(&format!("{name}/key")));
                    }
                    if let Some(optional) = optional {
                        write.insert("optional".into(), optional);
                    }
                    write.insert("attribute".into(), Ipld::Map(attribute));
                    self.write(&Ipld::Map(write))
                })
                .collect(),
            other => bail!("writes that are no list and no map: {other:?}"),
        }
    }

    /// One write, `(of relation is)`, with what few writes say in a
    /// struct after them.
    fn write(&self, write: &Ipld) -> Result<Value> {
        let write = fields(write)?;
        let mut options = Vec::new();
        let mut the = None;
        let mut many = false;
        let mut kind = None;
        let attribute = write
            .get("attribute")
            .ok_or_else(|| anyhow!("a write of no attribute"))?;
        for (key, value) in fields(attribute)? {
            match key.as_str() {
                "the" => the = Some(value),
                "cardinality" => match string(value)? {
                    "many" => many = true,
                    "one" => {}
                    other => bail!("a cardinality `{other}`"),
                },
                "as" => {
                    kind = Some(match value {
                        Ipld::String(name) => match name.strip_suffix(':') {
                            Some(word) if !word.is_empty() => sym(word)?,
                            _ => text(name),
                        },
                        other => self.data(other)?,
                    })
                }
                "in" => options.push((text("in"), self.term(value)?)),
                other => bail!("a written attribute holds no `{other}`"),
            }
        }
        let mut of = None;
        let mut is = None;
        for (key, value) in write {
            match key.as_str() {
                "attribute" => {}
                "of" => of = Some(self.term(value)?),
                "is" => is = Some(self.term(value)?),
                "key" => options.push((text("key"), self.term(value)?)),
                "optional" => options.push((text("optional"), self.data(value)?)),
                "fold" => options.push((text("fold"), self.data(value)?)),
                other => bail!("a write holds no `{other}`"),
            }
        }
        let relation = self.relation(
            the.ok_or_else(|| anyhow!("a write of no relation"))?,
            many,
            kind,
            &mut options,
        )?;
        let mut parts = vec![
            of.ok_or_else(|| anyhow!("a write of no entity"))?,
            relation,
            is.ok_or_else(|| anyhow!("a write of no value"))?,
        ];
        if !options.is_empty() {
            parts.push(map(options)?);
        }
        self.call(parts)
    }

    /// A premise.
    fn premise(&self, premise: &Ipld) -> Result<Value> {
        let held = fields(premise)?;
        let asserted = held
            .get("assert")
            .ok_or_else(|| anyhow!("a premise asserting nothing"))?;
        let cells = held.get("where");
        for key in held.keys() {
            if !matches!(key.as_str(), "assert" | "where") {
                bail!("a premise holds no `{key}`");
            }
        }
        match asserted {
            Ipld::String(name) => self.applied(name, cells),
            Ipld::Map(head) if head.contains_key("the") => {
                self.read(head, cells.ok_or_else(|| anyhow!("a read of no terms"))?)
            }
            Ipld::Map(_) => self.applied_concept(asserted, cells),
            other => bail!("a premise asserting {other:?}"),
        }
    }

    /// The cells of a premise as a struct of terms.
    fn cells(&self, cells: Option<&Ipld>) -> Result<Value> {
        let mut written = Vec::new();
        if let Some(cells) = cells {
            for (name, term) in fields(cells)? {
                written.push((
                    text(name),
                    self.cell(term).with_context(|| format!("at `{name}`"))?,
                ));
            }
        }
        map(written)
    }

    /// What a cell holds: a term, or, where a concept's field is a keyed
    /// collection, the key and the value of its entry under `the` and
    /// `is`, a struct of terms.
    fn cell(&self, cell: &Ipld) -> Result<Value> {
        if let Ipld::Map(held) = cell
            && held.keys().all(|key| matches!(key.as_str(), "the" | "is"))
        {
            return map(held
                .iter()
                .map(|(key, term)| Ok((text(key), self.term(term)?)))
                .collect::<Result<_>>()?);
        }
        self.term(cell)
    }

    /// A constraint, a formula or a resolver: its word and its cells.
    fn applied(&self, name: &str, cells: Option<&Ipld>) -> Result<Value> {
        // The `type` constraint holds a type where the others hold a term.
        if name == "type" {
            let mut written = Vec::new();
            for (cell, value) in fields(cells.ok_or_else(|| anyhow!("`type` of nothing"))?)? {
                let value = match cell.as_str() {
                    "is" => self.kind(value)?,
                    _ => self.term(value)?,
                };
                written.push((text(cell), value));
            }
            return self.word_call(name, vec![map(written)?]);
        }
        self.word_call(name, vec![self.cells(cells)?])
    }

    /// A concept applied: the concept as data, and its cells.
    fn applied_concept(&self, concept: &Ipld, cells: Option<&Ipld>) -> Result<Value> {
        self.word_call("match", vec![self.concept(concept)?, self.cells(cells)?])
    }

    /// A concept as data.
    fn concept(&self, concept: &Ipld) -> Result<Value> {
        self.data(concept)
    }

    /// An attribute read, `(of relation is)`: the relation typed by what
    /// its value is typed, the entity a variable of entities unless it
    /// says otherwise, and what few reads say in a struct after them.
    fn read(&self, head: &Fields, cells: &Ipld) -> Result<Value> {
        let mut options = Vec::new();
        let mut the = None;
        let mut many = false;
        for (key, value) in head {
            match key.as_str() {
                "the" => the = Some(value),
                "cardinality" => match string(value)? {
                    "many" => many = true,
                    "one" => {}
                    other => bail!("a cardinality `{other}`"),
                },
                "pick" | "optional" => options.push((text(key), self.data(value)?)),
                other => bail!("a read's head holds no `{other}`"),
            }
        }
        let the = the.ok_or_else(|| anyhow!("a read of no relation"))?;
        let mut of = None;
        let mut is = None;
        let mut kind = None;
        for (key, value) in fields(cells)? {
            match key.as_str() {
                "of" => {
                    of = Some(match self.variable_parts(value)? {
                        Some((variable, kind)) => match kind {
                            Some(kind) if self.kind(kind)? == sym("entity")? => variable,
                            Some(kind) => self.call(vec![variable, self.kind(kind)?])?,
                            None => self.call(vec![variable, sym("any")?])?,
                        },
                        None => self.term(value)?,
                    })
                }
                "is" => {
                    is = Some(match self.variable_parts(value)? {
                        Some((variable, Some(typed))) if self.names(the)? => {
                            kind = Some(self.kind(typed)?);
                            variable
                        }
                        _ => self.term(value)?,
                    })
                }
                "by" | "cause" | "in" | "deduced" | "key" => {
                    options.push((text(key), self.term(value)?))
                }
                other => bail!("a read holds no `{other}`"),
            }
        }
        let relation = self.relation(the, many, kind, &mut options)?;
        let of = of.ok_or_else(|| anyhow!("a read of no entity"))?;
        if super::value::word(&of).is_some_and(|word| !is_marked(word)) {
            bail!("a read of a symbol, which reads as a formula's word");
        }
        let mut parts = vec![
            of,
            relation,
            is.ok_or_else(|| anyhow!("a read of no value"))?,
        ];
        if !options.is_empty() {
            parts.push(map(options)?);
        }
        self.call(parts)
    }

    /// Whether `the` is a relation's name, which a keyword writes and a
    /// type can stand beside.
    fn names(&self, the: &Ipld) -> Result<bool> {
        Ok(match the {
            Ipld::String(name) => !name.ends_with('*'),
            other => matches!(
                self.tagged(other)?,
                Some(Value::Symbol(symbol)) if !symbol.as_str().ends_with('*')
            ),
        })
    }
}
