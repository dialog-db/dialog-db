//! Compiling: a primitive `deduce` or `induce` to the rules and facts
//! Dialog-DB runs (`guide/src/definitions.md`, "The way down").
//!
//! Each fact of the form is put as the engine reads one, a concept read
//! of one field, and each formula and constraint as its proposition;
//! the rules are then built as every rule of the notation is
//! ([`crate::compile`]).
//!
//! What lives here and nowhere else, until the engine has what it
//! takes:
//!
//! - **The split.** The engine stores one head of one entity and one
//!   polarity a rule (`rule/inductive/descriptor.rs:72`, `ConflictingHead`),
//!   so a form that asserts and retracts, or writes several facts, is a
//!   rule a fact, over the same premises.
//! - **A keyword key.** An entry of a keyed collection is an attribute
//!   whose name is its key, and the name half of an attribute is a
//!   symbol with no `/` (`dialog-corpus/src/model/symbol.rs:68-95`), so
//!   a key `:todo/create` is stored as `todo-create`. Every form before
//!   this one keeps it as written. So is a key of a record an entity is
//!   derived from, `({:todo/create ?p} entity/from ?e)`, a parameter name
//!   of `(:id …)`.
//! - **A relation named by a variable** (a stopgap, and a known
//!   defect). The engine wakes an inductive rule through the attributes
//!   its concept premises name (`on_entities`,
//!   `rust/dialog-query/src/rule/statement.rs:210-237`), each a constant
//!   relation or a collection (`The`, `attribute/descriptor.rs:61-63`,
//!   [`Reach::of`](dialog_query), `statement.rs:142`); an attribute
//!   premise, the one that may read a variable relation, has no trigger
//!   at all (`statement.rs:207-209`). So a fact whose `:the` is a
//!   variable compiles to a rule a claim on its subject, as the claims
//!   are when it is compiled: a claim declared after it is missed.
//! - **A relation of no dotted domain**, which only a concept declares
//!   (`:the :grocery/item`): it is kept under the notation's name for a
//!   derived attribute of that name ([`crate::syntax::derived`]), as
//!   every relation a rule derives is.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::compile::{ENGINE_FORMULAS, Step};
use crate::primitive::{self, Head, Rule};
use crate::syntax::{self, Parameters, Syntax};

use super::claim::Relations;
use super::core::Kind;
use super::primitive::{Definition, Fact, Premise, Selector, The};
use super::{keyword, member, option, typed};

/// What a primitive form compiles to.
#[derive(Debug, Clone)]
pub struct Compiled {
    /// The rules and facts, in order.
    pub steps: Vec<Step>,
    /// The `:name` written after the head: a fact about the rule, kept
    /// out of what it is, for a later step to bind. Nothing stores it
    /// yet.
    pub name: Option<Syntax>,
    /// The `:description`.
    pub description: Option<String>,
}

/// Compile `definition`. `relations` is read only for a fact whose
/// relation is a variable, the stopgap the module says.
pub fn compile(definition: &Definition, relations: &Relations) -> Result<Compiled, Error> {
    let description = match definition.key("description") {
        Some(Syntax::Constant(Value::String(text))) => Some(text.clone()),
        _ => None,
    };
    let name = definition.key("name").cloned();
    let mut steps = Vec::new();
    for one in ranged(definition, relations)? {
        steps.extend(rules(&one, description.as_deref())?);
    }
    Ok(Compiled {
        steps,
        name,
        description,
    })
}

/// The steps the primitive form `form` compiles to, its `description:`
/// term, where the check gave it the comment above it, its description.
pub(crate) fn compiled(form: &Syntax, relations: &Relations) -> Result<Vec<Step>, Error> {
    let mut definition = Definition::read(form).map_err(|(_, error)| error)?;
    if definition.key("description").is_none()
        && let Some(said) = form
            .operand()
            .and_then(|operand| operand.terms.get("description"))
    {
        definition.keys.push(("description".into(), said.clone()));
    }
    compile(&definition, relations).map(|compiled| compiled.steps)
}

/// The facts of `definition` with a variable relation, each ranged over
/// the claims on its subject: a definition a claim. The stopgap the
/// module says.
fn ranged(definition: &Definition, relations: &Relations) -> Result<Vec<Definition>, Error> {
    let ranging = definition.when.iter().find_map(|premise| match premise {
        Premise::Fact(fact) => match &fact.the {
            The::Variable(name) => Some((name.clone(), fact.of.clone())),
            _ => None,
        },
        _ => None,
    });
    let Some((variable, subject)) = ranging else {
        return Ok(vec![definition.clone()]);
    };
    let claims = relations.on(&subject);
    if claims.is_empty() {
        return Err(Error::Refused(format!(
            "{} names a relation by ?{variable}, and no claim is declared on {subject}",
            definition.form()
        )));
    }
    let mut each = Vec::new();
    for claim in claims {
        let mut one = definition.clone();
        for premise in &mut one.when {
            if let Premise::Fact(fact) = premise
                && fact.the == The::Variable(variable.clone())
            {
                fact.the = The::Attribute(claim.the.clone());
                fact.selector = claim.selector();
                fact.layer = claim.layer.as_deref().map_or(Syntax::Blank, keyword);
            }
        }
        let one = substituted(&one, &variable, &keyword(&claim.name));
        each.extend(ranged(&one, relations)?);
    }
    Ok(each)
}

/// `definition` with the variable `name` replaced by `by` wherever it
/// stands.
fn substituted(definition: &Definition, name: &str, by: &Syntax) -> Definition {
    let read = |form: &Syntax| substitute(form, name, by);
    let premise = |premise: &Premise| {
        Premise::read(&read(&premise.form())).unwrap_or_else(|_| premise.clone())
    };
    let fact = |fact: &Fact| match Fact::read(&read(&fact.form())) {
        Ok(Some(fact)) => fact,
        _ => fact.clone(),
    };
    Definition {
        kind: definition.kind,
        when: definition.when.iter().map(premise).collect(),
        unless: definition.unless.iter().map(premise).collect(),
        assert: definition.assert.iter().map(fact).collect(),
        retract: definition.retract.iter().map(fact).collect(),
        keys: definition.keys.clone(),
    }
}

/// `tree` with the variable `name` replaced by `by`.
fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(variable) if variable == name => by.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(substitute(operator, name, by)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| substitute(item, name, by))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), substitute(term, name, by)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| substitute(item, name, by))
                .collect(),
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (substitute(key, name, by), substitute(value, name, by)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The rules of one definition with no variable relation: one a fact it
/// writes or concludes, each over all its premises. With no premise it
/// is a write made once.
fn rules(definition: &Definition, description: Option<&str>) -> Result<Vec<Step>, Error> {
    let form = definition.bare().form();
    let when = definition
        .when
        .iter()
        .map(premise)
        .collect::<Result<Vec<_>, _>>()?;
    let unless = definition
        .unless
        .iter()
        .map(premise)
        .collect::<Result<Vec<_>, _>>()?;
    let mut heads = Vec::new();
    for fact in &definition.assert {
        let read = head(fact)?;
        heads.push((
            fact,
            match definition.kind {
                Kind::Deduce => Head::Derive(read),
                Kind::Induce if control(fact) => Head::Hold(read),
                Kind::Induce => Head::Assert(read),
            },
        ));
    }
    for fact in &definition.retract {
        if control(fact) {
            return Err(Error::Unsupported(format!(
                "{form} retracts a command: what that means is not decided, since a command \
                 holds for one tick and nothing keeps it"
            )));
        }
        heads.push((fact, Head::Retract(head(fact)?)));
    }
    let mut steps = Vec::new();
    for (fact, head) in heads {
        let mut when = when.clone();
        // A head written `(option (text ?x))` writes when `?x` has a
        // value and is left out when it has none: the rule that writes
        // it holds only where `?x` is of its type, so it is present.
        if let Some(inner) = option(&fact.is)
            && let Some((kind, term @ Syntax::Variable(_))) = typed(inner)
        {
            when.push(premise(&Premise::Type {
                kind: kind.to_string(),
                of: term.clone(),
            })?);
        }
        let rule = Rule {
            description: description.map(str::to_string),
            once: false,
            head,
            when,
            unless: unless.clone(),
        };
        for rule in crate::compile::retracted(rule, &form)? {
            steps.extend(crate::compile::ruled(rule, &form)?);
        }
    }
    Ok(steps)
}

/// Whether `fact` is on the control layer: a command's.
fn control(fact: &Fact) -> bool {
    fact.layer.as_label() == Some(primitive::CONTROL)
}

/// A fact as the engine reads it: a read of one field of one entity,
/// with its type, cardinality, optionality and layer.
///
/// A head written `(option ?x)` writes when `?x` has a value and is
/// left out when it has none (`design/relations/haiku/guide.md`,
/// "assert"). A rule here writes one fact, and the engine's head holds
/// at least one field that is not optional, so the fact is the rule's
/// one required field: a match with `?x` absent concludes nothing.
fn head(fact: &Fact) -> Result<primitive::Read, Error> {
    let mut read = primitive::read(&engine_read(fact, true)?)?;
    for field in &mut read.fields {
        field.optional = false;
    }
    Ok(read)
}

/// A premise as the engine reads it.
fn premise(premise: &Premise) -> Result<primitive::Premise, Error> {
    match premise {
        Premise::Fact(fact) => {
            primitive::read(&engine_read(fact, false)?).map(primitive::Premise::Read)
        }
        other => primitive::premise(&engine_premise(other)?),
    }
}

/// `(:word inner)`.
fn wrap(word: &str, inner: Syntax) -> Result<Syntax, Error> {
    Ok(Syntax::Application(
        Box::new(Syntax::Constant(syntax::entity(&format!("{word}:"))?)),
        Parameters {
            items: vec![inner],
            terms: Default::default(),
        },
    ))
}

/// The type a constant carries, by its word: `false` is a boolean. All
/// numbers are one band; a whole number not below zero is a natural.
fn carried(constant: &Value) -> Option<&'static str> {
    match constant {
        Value::String(_) => Some("text"),
        Value::Boolean(_) => Some("boolean"),
        Value::Entity(_) => Some("entity"),
        Value::UnsignedInt(_) => Some("natural"),
        Value::SignedInt(_) => Some("integer"),
        Value::Float(_) => Some("float"),
        _ => None,
    }
}

/// A value's term, its type and whether it may be missing: `(option
/// (boolean ?x))` is `?x`, boolean, optional. A record is the record,
/// its members' types left to the values that bind them; a member
/// `(option …)` is kept for the record's pattern.
fn value(is: &Syntax) -> (Syntax, Option<String>, bool) {
    if let Some(inner) = option(is) {
        let (term, kind, _) = value(inner);
        return (term, kind, true);
    }
    if let Some(inner) = super::wrapped(is, "distinct") {
        let (term, kind, optional) = value(inner);
        return (super::apply("distinct", vec![term]), kind, optional);
    }
    if let Some((word, term)) = typed(is) {
        return (term.clone(), Some(word.to_string()), false);
    }
    match is {
        Syntax::Constant(constant) => (is.clone(), carried(constant).map(str::to_string), false),
        Syntax::Map(_) => (record(is), None, false),
        other => (other.clone(), None, false),
    }
}

/// A record pattern with its members' types taken off, but on a member
/// that may be missing, which the engine reads by its type.
fn record(is: &Syntax) -> Syntax {
    match is {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, member_value)| {
                    let member_value = match (option(member_value), typed(member_value)) {
                        (Some(_), _) => member_value.clone(),
                        (None, Some((_, term))) => term.clone(),
                        (None, None) => record(member_value),
                    };
                    (key.clone(), member_value)
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// A key as the name half of an attribute: text as it is, a keyword
/// its name with `/` and `.` as `-`, which a symbol cannot hold.
fn key_name(key: &Syntax) -> Option<String> {
    match key {
        Syntax::Constant(Value::String(text)) => Some(text.clone()),
        // A keyword written as a map's key reads as a name.
        Syntax::Reference(name) if name != crate::pattern::REST => {
            Some(name.replace(['/', '.'], "-"))
        }
        other => other.as_label().map(|name| name.replace(['/', '.'], "-")),
    }
}

/// The fact `fact`, a read or, where `write`, a write, as the engine
/// reads one: `(demo.grocery ?item done: (:one (:boolean ?done)))`.
pub(crate) fn engine_read(fact: &Fact, write: bool) -> Result<Syntax, Error> {
    let (operator, label, key) = match &fact.the {
        The::Attribute(attribute) => {
            let (domain, name) = attribute.split_once('/').ok_or_else(|| {
                Error::Refused(format!("{attribute} is no attribute: `domain/name`"))
            })?;
            match domain.contains('.') {
                true => (domain.to_string(), name.to_string(), None),
                false => (syntax::derived_read(domain, name), "is".to_string(), None),
            }
        }
        The::Entry { domain, key } => {
            let key = match key {
                Syntax::Variable(_) => key.clone(),
                Syntax::Blank => Syntax::Variable(format!("{domain}-key")),
                other => Syntax::Constant(Value::String(key_name(other).ok_or_else(|| {
                    Error::Refused(format!("{other} keys an entry: a key is text or a keyword"))
                })?)),
            };
            (domain.clone(), "entry".to_string(), Some(key))
        }
        The::Variable(name) => {
            return Err(Error::Unsupported(format!(
                "{} reads a relation named by ?{name}: Dialog-DB reads no relation a variable \
                 names in a stored rule",
                fact.form()
            )));
        }
    };
    let (term, kind, optional) = value(&fact.is);
    // What a query gathers, `(distinct ?tags)`, is the field's whole
    // value, as the query machinery reads it: every claim of it, so no
    // cardinality, and of whatever type the claims are.
    if super::wrapped(&term, "distinct").is_some() && key.is_none() {
        return Ok(Syntax::Application(
            Box::new(Syntax::Reference(operator)),
            Parameters {
                items: vec![fact.of.clone()],
                terms: BTreeMap::from([(label, term)]),
            },
        ));
    }
    let mut held = term;
    if let Some(kind) = kind {
        held = wrap(&kind, held)?;
    }
    let (cardinality, elector) = match fact.selector {
        Selector::One => ("one", None),
        Selector::Many => ("many", None),
        Selector::Max => ("many", Some("max")),
        Selector::Min => ("many", Some("min")),
    };
    held = wrap(cardinality, held)?;
    if optional {
        held = wrap(primitive::OPTIONAL, held)?;
    }
    if let Some(elector) = elector {
        held = wrap(elector, held)?;
    }
    held = match &fact.layer {
        Syntax::Blank => held,
        layer if write && layer.as_label() == Some("memory") => held,
        layer if layer.as_label() == Some(primitive::CONTROL) => wrap(primitive::CONTROL, held)?,
        layer => Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity(&format!(
                "{}:",
                primitive::IN
            ))?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("at".into(), layer.clone())]),
            },
        ),
    };
    if let Some(key) = key {
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity("entry:")?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("key".into(), key), ("by".into(), keyword("name"))]),
            },
        );
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(operator)),
        Parameters {
            items: vec![fact.of.clone()],
            terms: BTreeMap::from([(label, held)]),
        },
    ))
}

/// A formula, a constraint or a type as the engine reads one:
/// `(?d boolean/not ?f)` is `(:boolean/not ?d is: ?f)`.
pub(crate) fn engine_premise(premise: &Premise) -> Result<Syntax, Error> {
    let tree = premise.form();
    let label = |word: &str| syntax::entity(&format!("{word}:")).map(Syntax::Constant);
    let application = |operator: Syntax, items: Vec<Syntax>, terms: BTreeMap<String, Syntax>| {
        Syntax::Application(Box::new(operator), Parameters { items, terms })
    };
    match premise {
        Premise::Fact(fact) => engine_read(fact, false),
        Premise::Type { kind, of } => {
            Ok(application(label(kind)?, vec![of.clone()], BTreeMap::new()))
        }
        Premise::Constraint { left, name, right } => match name.as_str() {
            "=" => Ok(application(
                Syntax::Reference("==".into()),
                vec![left.clone()],
                BTreeMap::from([("is".into(), right.clone())]),
            )),
            "!=" => Ok(application(
                Syntax::Reference("!=".into()),
                vec![left.clone()],
                BTreeMap::from([("is".into(), right.clone())]),
            )),
            "<" | "<=" | ">" | ">=" => Ok(application(
                Syntax::Reference(name.clone()),
                vec![left.clone()],
                BTreeMap::from([(String::new(), right.clone())]),
            )),
            other => Err(Error::Unsupported(format!(
                "{tree}: the constraint `{other}` has no spelling in a rule of the notation yet"
            ))),
        },
        Premise::Formula {
            input,
            name,
            output,
        } => {
            super::resolve::formula(premise)?;
            let record = |what: &str| -> Result<Vec<(String, Syntax)>, Error> {
                let Syntax::Map(entries) = input else {
                    return Ok(Vec::new());
                };
                entries
                    .iter()
                    .map(|(key, value)| {
                        let name = match key {
                            Syntax::Constant(Value::String(text)) => Some(text.clone()),
                            other => member(other).map(str::to_string).or_else(|| match other {
                                Syntax::Reference(name) if name != crate::pattern::REST => {
                                    Some(name.clone())
                                }
                                _ => None,
                            }),
                        };
                        name.map(|name| (name, value.clone())).ok_or_else(|| {
                            Error::Unsupported(format!(
                                "{tree} gives {what} a record whose key is not a name: a key a \
                                 variable gives is a later step"
                            ))
                        })
                    })
                    .collect()
            };
            match name.as_str() {
                "entity/from" => {
                    // A key's name is a parameter name of `(:id …)`, which
                    // holds no `/` or `.`: `todo/create` is `todo-create`.
                    let mut parts: BTreeMap<String, Syntax> = record("`entity/from`")?
                        .into_iter()
                        .map(|(key, value)| (key.replace(['/', '.'], "-"), value))
                        .collect();
                    parts.insert("is".into(), output.clone());
                    Ok(application(
                        label("id")?,
                        vec![Syntax::Reference("entity.from".into())],
                        parts,
                    ))
                }
                engine if ENGINE_FORMULAS.iter().any(|(known, _)| *known == engine) => {
                    let mut parts: BTreeMap<String, Syntax> =
                        record(&format!("`{engine}`"))?.into_iter().collect();
                    parts.insert("is".into(), output.clone());
                    let items = match input {
                        Syntax::Map(_) => Vec::new(),
                        single => vec![single.clone()],
                    };
                    Ok(application(label(engine)?, items, parts))
                }
                _ => Err(Error::Unsupported(format!("{tree}: no such formula"))),
            }
        }
        Premise::Resolver { name, .. } => Err(Error::Unsupported(format!(
            "{tree}: the resolver `{name}` is read in a query, and a rule of the notation \
             reads none yet"
        ))),
    }
}
