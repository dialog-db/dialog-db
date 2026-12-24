//! The reader: the canonical core form, a plain value, back to a body
//! the engine decodes. It is the writer read the other way, construct by
//! construct, and goes through no part of the notation.

use anyhow::{Context, Result, anyhow, bail};
use dialog_corpus::Value;
use ipld_core::ipld::Ipld;

use super::value::{Form, Layout, form, shown, word};
use super::write::{Fields, is_marked};

fn object(entries: impl IntoIterator<Item = (&'static str, Ipld)>) -> Ipld {
    Ipld::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

fn string(value: &Value) -> Result<&str> {
    match value {
        Value::String(text) => Ok(text),
        other => bail!("expected text, found {}", shown(other)),
    }
}

/// What a rule read from a value is.
pub struct Read {
    /// `deduce` or `induce`.
    pub kind: String,
    /// The body the engine decodes.
    pub body: Vec<u8>,
}

pub struct Reader {
    pub layout: Layout,
    /// Whether a pattern was read: a folding rule's format says so.
    pattern: std::cell::Cell<bool>,
}

impl Reader {
    pub fn new(layout: Layout) -> Self {
        Reader {
            layout,
            pattern: Default::default(),
        }
    }

    fn form(&self, value: &Value) -> Form {
        form(self.layout, value)
    }

    fn entries(&self, value: &Value) -> Result<Vec<(Value, Value)>> {
        match self.form(value) {
            Form::Map(entries) => Ok(entries),
            _ => bail!("expected a struct, found {}", shown(value)),
        }
    }

    fn members(&self, value: &Value) -> Result<Vec<Value>> {
        match self.form(value) {
            Form::Set(members) => Ok(members),
            _ => bail!("expected a set, found {}", shown(value)),
        }
    }

    /// The parts of the call of `operator` that `value` is.
    fn called(&self, value: &Value, operator: &str) -> Option<Vec<Value>> {
        match self.form(value) {
            Form::Call(parts) if parts.first().and_then(word) == Some(operator) => {
                Some(parts[1..].to_vec())
            }
            _ => None,
        }
    }

    /// The body of the rule a canonical core form says.
    pub fn rule(&self, value: &Value) -> Result<Read> {
        self.pattern.set(false);
        let Form::Call(parts) = self.form(value) else {
            bail!("a rule is a call");
        };
        let [operator, held] = parts.as_slice() else {
            bail!("a core form is its word and one struct");
        };
        let kind = word(operator).ok_or_else(|| anyhow!("a core form's word"))?;
        let mut rule = Fields::new();
        let mut induce = Fields::new();
        let mut folding = false;
        for (key, value) in self.entries(held)? {
            match string(&key)? {
                "assert" if kind == "deduce" => {
                    rule.insert("deduce".into(), self.writes(&value)?);
                }
                "assert" | "retract" if kind == "induce" => {
                    induce.insert(string(&key)?.to_string(), self.writes(&value)?);
                }
                "fold" if kind == "deduce" => {
                    folding = true;
                    rule.insert("deduce".into(), self.data(&value)?);
                }
                "when" => {
                    let mut when = Vec::new();
                    let mut unless = Vec::new();
                    for premise in self.members(&value)? {
                        match self.called(&premise, "unless").as_deref() {
                            Some([negated]) => unless.push(self.premise(negated)?),
                            Some(_) => bail!("`unless` holds one premise"),
                            None => when.push(self.premise(&premise)?),
                        }
                    }
                    rule.insert("when".into(), Ipld::List(when));
                    if !unless.is_empty() {
                        rule.insert("unless".into(), Ipld::List(unless));
                    }
                }
                "needs" => {
                    let needs = self
                        .members(&value)?
                        .iter()
                        .map(|need| Ok(Ipld::String(string(need)?.to_string())))
                        .collect::<Result<_>>()?;
                    rule.insert("needs".into(), Ipld::List(needs));
                }
                name @ ("name" | "trigger") => {
                    rule.insert(name.into(), Ipld::String(string(&value)?.to_string()));
                }
                "reduce" => {
                    let mut folds = Fields::new();
                    for (field, spec) in self.entries(&value)? {
                        folds.insert(self.variable(&field)?, self.data(&spec)?);
                    }
                    rule.insert("reduce".into(), Ipld::Map(folds));
                }
                other => bail!("a core form holds no `{other}`"),
            }
        }
        if kind == "induce" {
            rule.insert("induce".into(), Ipld::Map(induce));
        }
        let format = match (folding, self.pattern.get()) {
            (false, _) => 6,
            (true, true) => 5,
            (true, false) => 4,
        };
        let body = object([("format", Ipld::Integer(format)), ("rule", Ipld::Map(rule))]);
        Ok(Read {
            kind: kind.to_string(),
            body: serde_ipld_dagcbor::to_vec(&body)?,
        })
    }

    /// The name of the variable a symbol is: `?0` is `~0`.
    fn variable(&self, value: &Value) -> Result<String> {
        let name = word(value)
            .and_then(|word| word.strip_prefix('?'))
            .ok_or_else(|| anyhow!("expected a variable, found {}", shown(value)))?;
        Ok(if name.starts_with(|first: char| first.is_ascii_digit()) {
            format!("~{name}")
        } else {
            name.to_string()
        })
    }

    /// The variable or the blank `value` is, of the type `kind`.
    fn variable_term(&self, value: &Value, kind: Option<Ipld>) -> Result<Option<Ipld>> {
        let Some(spelled) = word(value) else {
            return Ok(None);
        };
        let mut held = Vec::new();
        if spelled == "_" {
        } else if spelled.starts_with('?') {
            held.push(("name", Ipld::String(self.variable(value)?)));
        } else {
            return Ok(None);
        }
        if let Some(kind) = kind {
            held.push(("type", kind));
        }
        Ok(Some(object([("?", object(held))])))
    }

    /// The type a word or a map says.
    fn kind(&self, value: &Value) -> Result<Ipld> {
        let members = |members: Vec<Value>| -> Result<Ipld> {
            let mut held = Fields::new();
            for member in members {
                let member = word(&member).ok_or_else(|| anyhow!("a type's member is a word"))?;
                held.insert(member.to_string(), object([]));
            }
            Ok(Ipld::Map(held))
        };
        if word(value).is_some() {
            return Ok(object([("type", members(vec![value.clone()])?)]));
        }
        let mut held = Fields::new();
        for (slot, value) in self.entries(value)? {
            let slot = string(&slot)?;
            let value = match slot {
                "type" => members(self.members(&value)?)?,
                _ => self.data(&value)?,
            };
            held.insert(slot.to_string(), value);
        }
        Ok(Ipld::Map(held))
    }

    /// A constant as a body tags it.
    fn constant(&self, value: &Value) -> Result<Ipld> {
        // A number is the kind of number its value is in a plain value:
        // a natural, a negative integer, or a float.
        Ok(match value {
            Value::UnsignedInt(natural) => {
                object([("natural:", Ipld::Integer(i128::try_from(*natural)?))])
            }
            Value::SignedInt(integer) => object([("integer:", Ipld::Integer(*integer))]),
            other => ipld_core::serde::to_ipld(other)?,
        })
    }

    /// A typed variable, `(?0 type)`, when `value` is one.
    fn typed(&self, value: &Value) -> Result<Option<Ipld>> {
        if let Form::Call(parts) = self.form(value)
            && let [variable, kind] = parts.as_slice()
            && word(variable).is_some_and(|word| word == "_" || word.starts_with('?'))
        {
            return self.variable_term(variable, Some(self.kind(kind)?));
        }
        Ok(None)
    }

    fn term(&self, value: &Value) -> Result<Ipld> {
        if let Some(variable) = self.variable_term(value, None)? {
            return Ok(variable);
        }
        if let Some(typed) = self.typed(value)? {
            return Ok(typed);
        }
        if let Some(quoted) = self.called(value, "quote") {
            let [constant] = quoted.as_slice() else {
                bail!("a quote holds one form");
            };
            return self.constant(constant);
        }
        if let Some(pattern) = self.called(value, "quasiquote") {
            let [pattern] = pattern.as_slice() else {
                bail!("a backtick holds one form");
            };
            self.pattern.set(true);
            return Ok(object([("match", self.pattern(pattern)?)]));
        }
        match value {
            Value::Composite(_) => bail!("a term that is no term: {}", shown(value)),
            constant => self.constant(constant),
        }
    }

    /// A leaf of a pattern, when `value` is one.
    fn leaf(&self, value: &Value) -> Result<Option<Ipld>> {
        if let Some(variable) = self.variable_term(value, None)? {
            return Ok(Some(variable));
        }
        if let Some(escaped) = self.called(value, "unquote") {
            let [term] = escaped.as_slice() else {
                bail!("an unquote holds one form");
            };
            return Ok(Some(self.term(term)?));
        }
        match value {
            Value::Composite(_) => Ok(None),
            constant => {
                if word(constant).is_some_and(is_marked) {
                    bail!(
                        "a mark where a pattern holds a constant: {}",
                        shown(constant)
                    );
                }
                Ok(Some(self.constant(constant)?))
            }
        }
    }

    /// The items of a list pattern, with its run and what stands after.
    fn listed(&self, parts: &[Value]) -> Result<Ipld> {
        let mut held = Fields::new();
        let mut first = Vec::new();
        let mut after = Vec::new();
        let mut run = false;
        for part in parts {
            match self.called(part, "...").as_deref() {
                Some([taken]) if !run => {
                    run = true;
                    match self.leaf(taken)? {
                        Some(leaf) => held.insert("...".into(), leaf),
                        None => held.insert("each".into(), self.pattern(taken)?),
                    };
                }
                Some(_) => bail!("a list pattern holds one run, of one form"),
                None if run => after.push(self.pattern(part)?),
                None => first.push(self.pattern(part)?),
            }
        }
        held.insert("list".into(), Ipld::List(first));
        if !after.is_empty() {
            held.insert("after".into(), Ipld::List(after));
        }
        Ok(Ipld::Map(held))
    }

    fn pattern(&self, value: &Value) -> Result<Ipld> {
        if let Some(leaf) = self.leaf(value)? {
            return Ok(leaf);
        }
        let entries = match self.form(value) {
            Form::Tuple(parts) => return self.listed(&parts),
            // Under the proposed layout a call is a map of one entry
            // under `()`: as a pattern, it is that map.
            Form::Call(parts) if self.layout == Layout::Proposed => {
                let key = self.constant(&super::value::sym("()")?)?;
                return Ok(object([(
                    "map",
                    Ipld::List(vec![Ipld::List(vec![key, self.listed(&parts)?])]),
                )]));
            }
            Form::Map(entries) => entries,
            _ => bail!("a pattern that is no pattern: {}", shown(value)),
        };
        let mut held = Fields::new();
        let mut pairs = Vec::new();
        for (key, part) in entries {
            if word(&key) == Some("...") {
                let rest = self
                    .leaf(&part)?
                    .ok_or_else(|| anyhow!("what takes the rest of a map is a term"))?;
                held.insert("...".into(), rest);
            } else {
                pairs.push(Ipld::List(vec![self.constant(&key)?, self.pattern(&part)?]));
            }
        }
        held.insert("map".into(), Ipld::List(pairs));
        Ok(Ipld::Map(held))
    }

    /// Plain data, as the writer wrote it.
    fn data(&self, value: &Value) -> Result<Ipld> {
        if let Some(variable) = self.variable_term(value, None)? {
            return Ok(variable);
        }
        if let Some(typed) = self.typed(value)? {
            return Ok(typed);
        }
        if let Some(float) = self.called(value, "float") {
            return Ok(match float.as_slice() {
                [Value::UnsignedInt(natural)] => Ipld::Float(*natural as f64),
                [Value::SignedInt(integer)] => Ipld::Float(*integer as f64),
                [Value::Float(float)] => Ipld::Float(*float),
                _ => bail!("`float` holds one number"),
            });
        }
        Ok(match value {
            Value::String(text) => Ipld::String(text.clone()),
            Value::Boolean(flag) => Ipld::Bool(*flag),
            Value::UnsignedInt(natural) => Ipld::Integer(i128::try_from(*natural)?),
            Value::SignedInt(integer) => Ipld::Integer(*integer),
            Value::Float(float) => Ipld::Float(*float),
            Value::Bytes(bytes) => Ipld::Bytes(bytes.clone()),
            Value::Composite(_) => match self.form(value) {
                Form::Tuple(items) => Ipld::List(
                    items
                        .iter()
                        .map(|item| self.data(item))
                        .collect::<Result<_>>()?,
                ),
                Form::Map(entries) => Ipld::Map(
                    entries
                        .iter()
                        .map(|(key, value)| Ok((string(key)?.to_string(), self.data(value)?)))
                        .collect::<Result<_>>()?,
                ),
                _ => bail!("data that is no data: {}", shown(value)),
            },
            other => bail!("data that is no data: {}", shown(other)),
        })
    }

    /// A relation with its type: the name, whether it holds many, the
    /// type beside it, and what it is when it is no name.
    fn relation(&self, value: &Value) -> Result<(Relation, Option<Value>)> {
        let (relation, kind) = match self.form(value) {
            Form::Call(parts) if !matches!(parts.first(), Some(first) if word(first).is_some()) => {
                match parts.as_slice() {
                    [relation, kind] => (relation.clone(), Some(kind.clone())),
                    _ => bail!("a relation with its type is `(relation type)`"),
                }
            }
            _ => (value.clone(), None),
        };
        let relation = match &relation {
            Value::Entity(entity) => match entity.as_label() {
                Some(label) => match label.strip_suffix('*') {
                    Some(name) => Relation::Named(name.to_string(), true),
                    None => Relation::Named(label.to_string(), false),
                },
                None => bail!("a relation that is no keyword: {entity}"),
            },
            other => Relation::Other(other.clone()),
        };
        Ok((relation, kind))
    }

    /// The options a read or a write holds after its three parts.
    fn options(&self, parts: &[Value]) -> Result<Vec<(String, Value)>> {
        match parts {
            [] => Ok(Vec::new()),
            [options] => self
                .entries(options)?
                .into_iter()
                .map(|(key, value)| Ok((string(&key)?.to_string(), value)))
                .collect(),
            _ => bail!("a read or a write holds three parts and its options"),
        }
    }

    fn writes(&self, value: &Value) -> Result<Ipld> {
        Ok(Ipld::List(
            self.members(value)?
                .iter()
                .map(|write| self.write(write))
                .collect::<Result<_>>()?,
        ))
    }

    fn write(&self, value: &Value) -> Result<Ipld> {
        let Form::Call(parts) = self.form(value) else {
            bail!("a write is a call: {}", shown(value));
        };
        let [of, relation, is, rest @ ..] = parts.as_slice() else {
            bail!("a write is `(of relation is)`");
        };
        let mut attribute = Fields::new();
        let mut write = Fields::new();
        let (relation, kind) = self.relation(relation)?;
        let mut many = false;
        match relation {
            Relation::Named(name, starred) => {
                many = starred;
                attribute.insert("the".into(), Ipld::String(name));
            }
            Relation::Other(other) => {
                attribute.insert("the".into(), self.data(&other)?);
            }
        }
        if let Some(kind) = kind {
            let kind = match word(&kind) {
                Some(name) => Ipld::String(format!("{name}:")),
                None => self.data(&kind)?,
            };
            attribute.insert("as".into(), kind);
        }
        for (key, value) in self.options(rest)? {
            match key.as_str() {
                "in" => {
                    attribute.insert("in".into(), self.term(&value)?);
                }
                "cardinality" => many = string(&value)? == "many",
                "key" => {
                    write.insert("key".into(), self.term(&value)?);
                }
                "optional" | "fold" => {
                    write.insert(key, self.data(&value)?);
                }
                other => bail!("a write holds no `{other}`"),
            }
        }
        if many {
            attribute.insert("cardinality".into(), Ipld::String("many".into()));
        }
        write.insert("attribute".into(), Ipld::Map(attribute));
        write.insert("of".into(), self.term(of)?);
        write.insert("is".into(), self.term(is)?);
        Ok(Ipld::Map(write))
    }

    fn cells(&self, value: &Value) -> Result<Ipld> {
        let mut held = Fields::new();
        for (name, term) in self.entries(value)? {
            let name = string(&name)?;
            // A bare struct is the entry of a keyed collection: its key
            // and its value.
            let cell = match self.form(&term) {
                Form::Map(entry) => Ipld::Map(
                    entry
                        .iter()
                        .map(|(key, term)| Ok((string(key)?.to_string(), self.term(term)?)))
                        .collect::<Result<_>>()?,
                ),
                _ => self.term(&term).with_context(|| format!("at `{name}`"))?,
            };
            held.insert(name.to_string(), cell);
        }
        Ok(Ipld::Map(held))
    }

    fn premise(&self, value: &Value) -> Result<Ipld> {
        let Form::Call(parts) = self.form(value) else {
            bail!("a premise is a call: {}", shown(value));
        };
        let applied = parts.first().and_then(word).filter(|word| !is_marked(word));
        match (applied, parts.as_slice()) {
            (Some("match"), [_, concept, cells]) => Ok(object([
                ("assert", self.data(concept)?),
                ("where", self.cells(cells)?),
            ])),
            (Some("type"), [_, cells]) => {
                let mut held = Fields::new();
                for (name, value) in self.entries(cells)? {
                    let name = string(&name)?;
                    let value = match name {
                        "is" => self.kind(&value)?,
                        _ => self.term(&value)?,
                    };
                    held.insert(name.to_string(), value);
                }
                Ok(object([
                    ("assert", Ipld::String("type".into())),
                    ("where", Ipld::Map(held)),
                ]))
            }
            (Some(name), [_, cells]) => Ok(object([
                ("assert", Ipld::String(name.to_string())),
                ("where", self.cells(cells)?),
            ])),
            _ => self.read(&parts),
        }
    }

    fn read(&self, parts: &[Value]) -> Result<Ipld> {
        let [of, relation, is, rest @ ..] = parts else {
            bail!("a read is `(of relation is)`");
        };
        let mut head = Fields::new();
        let mut cells = Fields::new();
        let (relation, kind) = self.relation(relation)?;
        let mut many = false;
        match relation {
            Relation::Named(name, starred) => {
                many = starred;
                head.insert("the".into(), object([("symbol:", Ipld::String(name))]));
            }
            Relation::Other(other) => {
                let the = match self.variable_term(&other, None)? {
                    Some(variable) => variable,
                    None => match self.typed(&other)? {
                        Some(typed) => typed,
                        None => self.data(&other)?,
                    },
                };
                head.insert("the".into(), the);
            }
        }
        for (key, value) in self.options(rest)? {
            match key.as_str() {
                "pick" | "optional" => {
                    head.insert(key, self.data(&value)?);
                }
                "cardinality" => many = string(&value)? == "many",
                "by" | "cause" | "in" | "deduced" | "key" => {
                    cells.insert(key, self.term(&value)?);
                }
                other => bail!("a read holds no `{other}`"),
            }
        }
        head.insert(
            "cardinality".into(),
            Ipld::String(if many { "many" } else { "one" }.into()),
        );
        // The entity is a variable of entities unless it says otherwise;
        // `any` says it has no type.
        let entity = || object([("type", object([("entity", object([]))]))]);
        let of = match self.variable_term(of, Some(entity()))? {
            Some(variable) => variable,
            None => match self.form(of) {
                Form::Call(typed) if matches!(typed.as_slice(), [_, kind] if word(kind) == Some("any")) => {
                    self.variable_term(&typed[0], None)?
                        .ok_or_else(|| anyhow!("`any` is said of a variable"))?
                }
                _ => self.term(of)?,
            },
        };
        cells.insert("of".into(), of);
        let is = match &kind {
            Some(kind) => self
                .variable_term(is, Some(self.kind(kind)?))?
                .ok_or_else(|| anyhow!("a relation's type is its variable's"))?,
            None => self.term(is)?,
        };
        cells.insert("is".into(), is);
        Ok(object([
            ("assert", Ipld::Map(head)),
            ("where", Ipld::Map(cells)),
        ]))
    }
}

/// What a read or a write relates.
enum Relation {
    /// A relation by its name, and whether it holds many.
    Named(String, bool),
    /// A variable, or a keyed collection.
    Other(Value),
}
