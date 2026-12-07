//! Compiling: a primitive `deduce` or `induce` to the rules and facts
//! Dialog-DB runs (`guide/src/definitions.md`, "The way down").
//!
//! Each fact of the form is put as the engine reads one, a concept read
//! of one field, and each formula and constraint as its proposition. A
//! form is one engine rule: every fact it asserts and retracts is a
//! write of it, each about its own entity and landing in the layer its
//! fact names (`rust/dialog-query/src/rule/write.rs`, body format 6),
//! built over the premises ([`crate::compile::rule_of`]).
//!
//! What lives here and nowhere else:
//!
//! - **A send as data.** A send's entity is derived in its `:when`
//!   ([`super::claim::invocation`]); where that derivation is all a
//!   write's premises are and it derives from constants alone, the
//!   entity is worked out here, as `entity/derive` works it out
//!   (`crate::compile`, `(:id …)`), and the write is made once, as any
//!   write of data is: a rule of no fact premise would never be woken.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use crate::Error;
use crate::compile::Written;
use crate::compile::{ENGINE_FORMULAS, Step};
use crate::primitive;
use crate::syntax::{self, Parameters, Syntax};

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

/// Compile `definition`.
pub fn compile(definition: &Definition) -> Result<Compiled, Error> {
    let description = match definition.key("description") {
        Some(Syntax::Constant(Value::String(text))) => Some(text.clone()),
        _ => None,
    };
    let name = definition.key("name").cloned();
    if let Some(repeat) = definition
        .when
        .iter()
        .map(Premise::form)
        .chain(definition.assert.iter().map(Fact::form))
        .find_map(|form| repeated(&form))
    {
        return Err(Error::Unsupported(format!(
            "{repeat} repeats markup once per row its premises match, in a rule: a list made of \
             every match is a fold, and Dialog-DB refuses a fold in a rule that derives \
             (`TypeError::ReduceInOpenRule`, rust/dialog-query/src/rule.rs:199), since what it \
             concludes is read by rules still deriving. A page, a query, repeats markup"
        )));
    }
    let steps = rules(&built(&sent(definition)?)?, description.as_deref())?;
    Ok(Compiled {
        steps,
        name,
        description,
    })
}

/// The steps the primitive form `form` compiles to, its `description:`
/// term, where the check gave it the comment above it, its description.
pub(crate) fn compiled(form: &Syntax) -> Result<Vec<Step>, Error> {
    let mut definition = Definition::read(form).map_err(|(_, error)| error)?;
    if definition.key("description").is_none()
        && let Some(said) = form
            .operand()
            .and_then(|operand| operand.terms.get("description"))
    {
        definition.keys.push(("description".into(), said.clone()));
    }
    compile(&definition).map(|compiled| compiled.steps)
}

/// `definition`, where it is a send as data, with the entity of each
/// write worked out: its premises are each the derivation of an entity,
/// `({:relation :app.todo/create :payload {:title "Buy milk"}} entity/from ?invocation)`,
/// from constants alone. Any other definition is as it is.
fn sent(definition: &Definition) -> Result<Definition, Error> {
    let derivation = |premise: &Premise| {
        matches!(premise, Premise::Formula { name, output: Syntax::Variable(_), .. }
            if name == "entity/from")
    };
    if definition.when.is_empty()
        || !definition.unless.is_empty()
        || !definition.when.iter().all(derivation)
    {
        return Ok(definition.clone());
    }
    let mut sent = definition.clone();
    for premise in std::mem::take(&mut sent.when) {
        let Premise::Formula {
            output: Syntax::Variable(variable),
            ..
        } = &premise
        else {
            return Ok(definition.clone());
        };
        let Some(entity) = derived(&premise)? else {
            return Ok(definition.clone());
        };
        let by = Syntax::Constant(Value::Entity(entity));
        let fact = |fact: &Fact| match Fact::read(&substitute(&fact.form(), variable, &by)) {
            Ok(Some(fact)) => fact,
            _ => fact.clone(),
        };
        sent.assert = sent.assert.iter().map(fact).collect();
        sent.retract = sent.retract.iter().map(fact).collect();
    }
    Ok(sent)
}

/// `definition` with each value a constraint builds in `:when` built in
/// the facts it writes or concludes: `(?view = [:li … ?name])` beside
/// `(?item :grocery/row {:html ?view})` concludes `{:html [:li …
/// ?name]}`, each handler in it kept as data ([`super::handler`]).
///
/// Dialog-DB builds a record or a list where a rule writes it, from what
/// its premises bind (`Pattern::build`, `rust/dialog-query/src/pattern.rs`),
/// and refuses a rule whose head reads a variable only an equality with
/// a pattern binds. So a constraint whose left is a variable and whose
/// right a record or a list, the variable written in a head and in no
/// other premise, is the value in place of the variable.
fn built(definition: &Definition) -> Result<Definition, Error> {
    let mut built = definition.clone();
    let mut kept = Vec::new();
    for (at, premise) in definition.when.iter().enumerate() {
        let Premise::Constraint {
            left: Syntax::Variable(variable),
            name,
            right: value @ (Syntax::Tuple(_) | Syntax::Map(_)),
        } = premise
        else {
            kept.push(premise.clone());
            continue;
        };
        let mentions = |tree: &Syntax| {
            let mut names = Vec::new();
            tree.variables(&mut names);
            names.contains(variable)
        };
        let elsewhere = definition
            .when
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != at)
            .map(|(_, premise)| premise)
            .chain(&definition.unless)
            .any(|premise| mentions(&premise.form()));
        let written = built.assert.iter().any(|fact| mentions(&fact.form()));
        if name != "=" || elsewhere || !written {
            kept.push(premise.clone());
            continue;
        }
        let by = super::handler::encoded(value)?;
        let place = |fact: &Fact| Fact {
            is: substitute(&fact.is, variable, &by),
            ..fact.clone()
        };
        built.assert = built.assert.iter().map(place).collect();
        built.retract = built.retract.iter().map(place).collect();
    }
    built.when = kept;
    Ok(built)
}

/// The first repeat `(... X)` in `tree`.
fn repeated(tree: &Syntax) -> Option<Syntax> {
    match tree {
        Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) => {
            Some(tree.clone())
        }
        Syntax::Application(operator, operand) => repeated(operator)
            .or_else(|| operand.items.iter().find_map(repeated))
            .or_else(|| operand.terms.values().find_map(repeated)),
        Syntax::Tuple(items) => items.iter().find_map(repeated),
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(key, value)| repeated(key).or_else(|| repeated(value))),
        _ => None,
    }
}

/// The entity the derivation `premise` gives, where it derives from
/// constants alone: what the engine's `entity/from` gives the record
/// (`dialog_query::formula::entity::record`).
pub(crate) fn derived(premise: &Premise) -> Result<Option<dialog_corpus::Entity>, Error> {
    match primitive::premise(&engine_premise(premise)?)? {
        primitive::Premise::Formula(formula) if formula.name == "entity/from" => {
            match &formula.subject {
                Some(subject) => Ok(crate::compile::value(subject, None)?
                    .as_ref()
                    .and_then(dialog_query::formula::entity::record)),
                None => Ok(None),
            }
        }
        primitive::Premise::Formula(_) | primitive::Premise::Read(_) => Ok(None),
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

/// The one rule of one definition: every fact it writes or concludes a
/// write of it, over all its premises ([`crate::compile::rule_of`]).
/// With no premise it is a write made once.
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
        heads.push(Written {
            retract: false,
            read: head(fact)?,
        });
    }
    for fact in &definition.retract {
        if control(fact) {
            return Err(Error::Unsupported(format!(
                "{form} retracts a command: what that means is not decided, since a command \
                 holds for one tick and nothing keeps it"
            )));
        }
        heads.push(Written {
            retract: true,
            read: head(fact)?,
        });
    }
    let kind = match definition.kind {
        Kind::Deduce => crate::compile::Kind::Deduce,
        Kind::Induce => crate::compile::Kind::Induce,
    };
    crate::compile::rule_of(kind, description, when, unless, heads, &form)
}

/// Whether `fact` is on the control layer: a command's.
fn control(fact: &Fact) -> bool {
    fact.layer.as_label() == Some(primitive::CONTROL)
}

/// A fact as the engine writes it: one field of one entity, with its
/// type, cardinality, layer and optionality. A head written `(option
/// ?x)` writes when `?x` has a value and is left out when it has none
/// (`design/relations/haiku/guide.md`, "assert"): an optional write,
/// made only where the body binds its value, beside the rule's others.
fn head(fact: &Fact) -> Result<primitive::Read, Error> {
    primitive::read(&engine_read(fact)?)
}

/// A premise as the engine reads it: a fact one attribute premise,
/// asking `deduced` where the fact does ([`crate::compile::rule_of`]).
fn premise(premise: &Premise) -> Result<primitive::Premise, Error> {
    match premise {
        Premise::Fact(fact) => {
            let asked = fact.deduced.as_ref().map(primitive::term).transpose()?;
            let bare = Fact {
                deduced: None,
                ..(**fact).clone()
            };
            let mut read = primitive::read(&engine_read(&bare)?)?;
            for field in &mut read.fields {
                field.deduced = asked.clone();
            }
            Ok(primitive::Premise::Read(read))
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

/// A key as the name half of an attribute: text as it is, a keyword its
/// name. A keyword holding `/` or `.` is no name half of an attribute,
/// which is a symbol with neither (`dialog-corpus/src/model/symbol.rs`),
/// and is refused, not rewritten into one.
fn key_name(key: &Syntax) -> Result<Option<String>, Error> {
    let name = match key {
        Syntax::Constant(Value::String(text)) => return Ok(Some(text.clone())),
        // A keyword written as a map's key reads as a name.
        Syntax::Reference(name) if name != crate::pattern::REST => name.as_str(),
        other => match other.as_label() {
            Some(name) => name,
            None => return Ok(None),
        },
    };
    if name.contains(['/', '.']) {
        return Err(Error::Unsupported(format!(
            "the key :{name}: a keyword key is stored as the name of an attribute, a name with \
             no `/` or `.`"
        )));
    }
    Ok(Some(name.to_string()))
}

/// The fact `fact`, a read or a write, as the engine
/// reads one: `(demo.grocery ?item done: (:one (:boolean ?done)))`.
pub(crate) fn engine_read(fact: &Fact) -> Result<Syntax, Error> {
    // This spelling has no place for `deduced`: a rule's premise asks it
    // ([`premise`]), and any other read that asks it is refused, never
    // dropped.
    if let Some(deduced) = &fact.deduced {
        return Err(Error::Unsupported(format!(
            "{} asks `:deduced {deduced}`: the engine's attribute premise asks it, and a fact \
             read here compiles to a concept read, which does not",
            fact.form()
        )));
    }
    let (operator, label, key) = match &fact.the {
        The::Attribute(attribute) => {
            let (domain, name) = attribute.split_once('/').ok_or_else(|| {
                Error::Refused(format!("{attribute} is no attribute: `domain/name`"))
            })?;
            if !super::claim::attribute_shape(attribute) {
                return Err(Error::Refused(format!(
                    "{} keeps its facts under {attribute}: an attribute is `domain/name`, its \
                     domain holding a `.`, `:demo.grocery/done`",
                    fact.form()
                )));
            }
            (domain.to_string(), name.to_string(), None)
        }
        The::Entry { domain, key } => {
            let key = match key {
                Syntax::Variable(_) => key.clone(),
                Syntax::Blank => Syntax::Variable(format!("{domain}-key")),
                other => Syntax::Constant(Value::String(key_name(other)?.ok_or_else(|| {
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
        Premise::Fact(fact) => engine_read(fact),
        Premise::Type { kind, of } => {
            Ok(application(label(kind)?, vec![of.clone()], BTreeMap::new()))
        }
        Premise::Constraint { left, name, right } => match name.as_str() {
            "=" => Ok(application(
                Syntax::Reference("==".into()),
                vec![left.clone()],
                BTreeMap::from([("is".into(), super::handler::encoded(right)?)]),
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
                // The engine's `entity/from`, of the record as written: its
                // keys are names, which hold no `/` or `.`.
                "entity/from" => {
                    let record = record("`entity/from`")?;
                    if let Some((key, _)) = record.iter().find(|(key, _)| key.contains(['/', '.']))
                    {
                        return Err(Error::Unsupported(format!(
                            "{tree} derives from the key :{key}: a key of what an entity is \
                             derived from is a name, with no `/` or `.`"
                        )));
                    }
                    Ok(application(
                        label("entity/from")?,
                        vec![input.clone()],
                        BTreeMap::from([("is".into(), output.clone())]),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::parse;

    /// The engine's `entity/from` names the entity the notation derived
    /// before it, `(:id entity.from …)` through `entity/derive`, so an
    /// invocation and a record derived before name the same entity now.
    #[dialog_common::test]
    fn it_derives_the_entity_the_notation_derived_before() -> Result<(), Error> {
        for (record, parts) in [
            (
                "{:relation :demo.grocery/toggle :payload {:item item:1}}",
                "relation: :demo.grocery/toggle payload: {:item item:1}",
            ),
            (
                r#"{:relation :app.todo/create :payload {:title "Buy milk" :position "a"}}"#,
                r#"payload: {:title "Buy milk" :position "a"} relation: :app.todo/create"#,
            ),
            ("{:todo todo:1}", "todo: todo:1"),
            (
                r#"{:list list:1 :title "Oats"}"#,
                r#"title: "Oats" list: list:1"#,
            ),
        ] {
            let premise = Premise::Formula {
                input: parse(record)?.remove(0),
                name: "entity/from".into(),
                output: Syntax::Variable("e".into()),
            };
            let now = derived(&premise)?.expect("an entity from constants");
            let before = parse(&format!("(:id entity.from {parts} is: ?e)"))?.remove(0);
            let primitive::Premise::Formula(before) = primitive::premise(&before)? else {
                panic!("{record}: a formula");
            };
            let before = crate::compile::derived(&before)?.expect("an entity from constants");
            assert_eq!(now, before, "{record}");
        }
        Ok(())
    }
}
