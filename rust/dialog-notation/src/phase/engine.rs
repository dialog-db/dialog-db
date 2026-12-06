//! The primitive forms held to the engine: each kind of premise a
//! stored rule body holds on this branch (`Proposition`,
//! `rust/dialog-query/src/proposition.rs:36`) and its primitive spelling,
//! both ways.
//!
//! [`premises`] matches every kind with no arm for "the rest", so a
//! kind the engine gains does not compile here until it has a spelling.
//!
//! | engine | primitive |
//! |---|---|
//! | `Attribute` | `(layer claim/one {:the … :of … :is …})` |
//! | `OptionalAttribute` | the same, `:is (option …)` |
//! | `Concept` | a fact for each field it reads, on the field's attribute |
//! | `Formula` | `(input name output)` |
//! | `Constraint::Equality` | `(?a = ?b)` |
//! | `Constraint::LessThan`, `AtMost`, `GreaterThan`, `AtLeast` | `(?a < ?b)`, `<=`, `>`, `>=` |
//! | `Constraint::StartsWith` | `(?a starts-with "p")` |
//! | `Constraint::TypeOf` | `(text ?a)` |
//! | `Constraint::Coalesce` | `({:source ?a :fallback ?b} coalesce ?c)` |
//! | `Resolver` | `({:of ?n} tree/node {:kind ?k …})` |

use dialog_query::constraint::Constraint;
use dialog_query::types::Any;
use dialog_query::{Proposition, Term};
use serde_json::{Map, Value as Json, json};

use crate::Error;
use crate::compile::ENGINE_FORMULAS;
use crate::syntax::Syntax;

use super::primitive::{Fact, Premise, Selector, The};
use super::{member, option, typed};

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {error}"))
}

/// The engine's spelling of `proposition`, its cells.
fn spelled(proposition: &Proposition) -> Result<Map<String, Json>, Error> {
    match serde_json::to_value(proposition).map_err(|error| refused("a premise", error))? {
        Json::Object(spelled) => Ok(spelled),
        other => Err(Error::Refused(format!("a premise spelled {other}"))),
    }
}

/// The cells under `where` of a spelling.
fn cells(spelled: &Map<String, Json>) -> Map<String, Json> {
    match spelled.get("where") {
        Some(Json::Object(cells)) => cells.clone(),
        _ => Map::new(),
    }
}

/// The primitive premises `proposition` is: one, but for a concept read,
/// a fact for each field it reads.
pub fn premises(proposition: &Proposition) -> Result<Vec<Premise>, Error> {
    let spelled = spelled(proposition)?;
    let cells = cells(&spelled);
    let cell = |name: &str| -> Result<Syntax, Error> {
        cells
            .get(name)
            .map(term)
            .transpose()?
            .ok_or_else(|| Error::Refused(format!("a premise with no `{name}`")))
    };
    let constraint = |left: &str, name: &str, right: &str| -> Result<Vec<Premise>, Error> {
        Ok(vec![Premise::Constraint {
            left: bare(cell(left)?),
            name: name.to_string(),
            right: bare(cell(right)?),
        }])
    };
    match proposition {
        Proposition::Attribute(_) | Proposition::OptionalAttribute(_) => {
            let head = match spelled.get("assert") {
                Some(Json::Object(head)) => head.clone(),
                _ => Map::new(),
            };
            let optional = matches!(proposition, Proposition::OptionalAttribute(_));
            let is = cell("is")?;
            Ok(vec![Premise::Fact(Box::new(Fact {
                layer: match cells.get("in") {
                    Some(layer) => term(layer)?,
                    None => Syntax::Blank,
                },
                selector: selector(
                    head.get("cardinality").and_then(Json::as_str),
                    head.get("pick").and_then(Json::as_str),
                ),
                the: match head.get("the") {
                    Some(Json::String(the)) => The::Attribute(the.clone()),
                    Some(other) => match term(other)? {
                        Syntax::Variable(name) => The::Variable(name),
                        other => {
                            return Err(Error::Refused(format!("an attribute read of {other}")));
                        }
                    },
                    None => return Err(Error::Refused("an attribute read of nothing".into())),
                },
                of: bare(cell("of")?),
                is: match optional {
                    true => super::apply("option", vec![is]),
                    false => is,
                },
                deduced: None,
            }))])
        }
        Proposition::Concept(_) => {
            let with = match spelled.get("assert").and_then(|head| head.get("with")) {
                Some(Json::Object(with)) => with.clone(),
                _ => Map::new(),
            };
            let of = bare(cell("this")?);
            with.iter()
                .map(|(label, field)| {
                    let the = field.get("the").and_then(Json::as_str).ok_or_else(|| {
                        Error::Refused(format!("the field {label} of no attribute"))
                    })?;
                    let mut is = cell(label)?;
                    if let (Some(kind), Syntax::Variable(_) | Syntax::Blank) =
                        (field.get("as").and_then(Json::as_str), &is)
                    {
                        is = super::apply(&kind.replace(':', ""), vec![is]);
                    }
                    if field.get("optional").and_then(Json::as_bool) == Some(true) {
                        is = super::apply("option", vec![is]);
                    }
                    Ok(Premise::Fact(Box::new(Fact {
                        layer: match field.get("in") {
                            Some(layer) => term(layer)?,
                            None => Syntax::Blank,
                        },
                        selector: selector(
                            field.get("cardinality").and_then(Json::as_str),
                            field.get("pick").and_then(Json::as_str),
                        ),
                        the: The::Attribute(the.to_string()),
                        of: of.clone(),
                        is,
                        deduced: None,
                    })))
                })
                .collect()
        }
        Proposition::Formula(_) => {
            let name = spelled
                .get("assert")
                .and_then(Json::as_str)
                .unwrap_or_default()
                .to_string();
            let inputs: Vec<(String, Syntax)> = cells
                .iter()
                .filter(|(cell, _)| cell.as_str() != "is")
                .map(|(cell, value)| Ok((cell.clone(), bare(term(value)?))))
                .collect::<Result<_, Error>>()?;
            let single = ENGINE_FORMULAS
                .iter()
                .find(|(known, _)| *known == name)
                .is_some_and(|(_, parts)| parts.len() == 1);
            let input = match (single, inputs.as_slice()) {
                (true, [(_, one)]) => one.clone(),
                _ => Syntax::Map(
                    inputs
                        .into_iter()
                        .map(|(cell, value)| (key(&cell), value))
                        .collect(),
                ),
            };
            Ok(vec![Premise::Formula {
                input,
                name,
                output: bare(cell("is")?),
            }])
        }
        Proposition::Constraint(constraint_of) => match constraint_of {
            Constraint::Equality(_) => constraint("this", "=", "is"),
            Constraint::LessThan(_) => constraint("of", "<", "with"),
            Constraint::AtMost(_) => constraint("of", "<=", "with"),
            Constraint::GreaterThan(_) => constraint("of", ">", "with"),
            Constraint::AtLeast(_) => constraint("of", ">=", "with"),
            Constraint::StartsWith(_) => constraint("of", "starts-with", "prefix"),
            Constraint::TypeOf(_) => {
                let kind = cells.get("is").cloned().unwrap_or_default();
                let kind = match term(&json!({ "?": { "name": "x", "type": kind } }))? {
                    Syntax::Application(operator, _) => operator.to_string(),
                    other => return Err(Error::Refused(format!("a type check of {other}"))),
                };
                Ok(vec![Premise::Type {
                    kind,
                    of: bare(cell("of")?),
                }])
            }
            Constraint::Coalesce(_) => Ok(vec![Premise::Constraint {
                left: Syntax::Map(vec![
                    (Syntax::Reference("source".into()), bare(cell("source")?)),
                    (
                        Syntax::Reference("fallback".into()),
                        bare(cell("fallback")?),
                    ),
                ]),
                name: "coalesce".into(),
                right: bare(cell("is")?),
            }]),
        },
        Proposition::Resolver(_) => {
            let name = spelled
                .get("assert")
                .and_then(Json::as_str)
                .unwrap_or_default()
                .to_string();
            let output = cells
                .iter()
                .filter(|(cell, _)| cell.as_str() != "of")
                .map(|(cell, value)| Ok((key(cell), bare(term(value)?))))
                .collect::<Result<Vec<_>, Error>>()?;
            Ok(vec![Premise::Resolver {
                input: Syntax::Map(vec![(Syntax::Reference("of".into()), bare(cell("of")?))]),
                name,
                output: Syntax::Map(output),
            }])
        }
    }
}

/// The selector a cardinality and a pick say.
fn selector(cardinality: Option<&str>, pick: Option<&str>) -> Selector {
    match (cardinality, pick) {
        (_, Some("max")) => Selector::Max,
        (_, Some("min")) => Selector::Min,
        (Some("many"), _) => Selector::Many,
        _ => Selector::One,
    }
}

/// The engine's premise `premise` is spelled as: a fact its attribute
/// premise, read optionally where its value is `(option …)`.
pub fn proposition(premise: &Premise) -> Result<Proposition, Error> {
    let spelled = match premise {
        Premise::Fact(fact) => {
            let mut head = Map::new();
            head.insert(
                "the".into(),
                match &fact.the {
                    The::Attribute(attribute) => json!(attribute),
                    The::Variable(name) => variable(name, None, false)?,
                    The::Entry { .. } => {
                        return Err(Error::Unsupported(format!(
                            "{}: the engine's attribute premise reads no entry of a keyed \
                             collection; a concept read does",
                            fact.form()
                        )));
                    }
                },
            );
            let (cardinality, pick) = match fact.selector {
                Selector::One => ("one", None),
                Selector::Many => ("many", None),
                Selector::Max => ("one", Some("max")),
                Selector::Min => ("one", Some("min")),
            };
            head.insert("cardinality".into(), json!(cardinality));
            if let Some(pick) = pick {
                head.insert("pick".into(), json!(pick));
            }
            let (is, optional) = match option(&fact.is) {
                Some(inner) => (inner, true),
                None => (&fact.is, false),
            };
            if optional {
                head.insert("optional".into(), json!(true));
            }
            let mut cells = Map::new();
            cells.insert("of".into(), value(&fact.of)?);
            cells.insert("is".into(), value(is)?);
            if fact.layer != Syntax::Blank {
                cells.insert("in".into(), value(&fact.layer)?);
            }
            json!({ "assert": head, "where": cells })
        }
        Premise::Formula {
            input,
            name,
            output,
        } => {
            let mut cells = Map::new();
            match input {
                Syntax::Map(entries) => {
                    for (key, part) in entries {
                        let cell = member(key)
                            .ok_or_else(|| Error::Refused(format!("{key} names no cell")))?;
                        cells.insert(cell.to_string(), value(part)?);
                    }
                }
                single => {
                    let cell = ENGINE_FORMULAS
                        .iter()
                        .find(|(known, _)| known == name)
                        .and_then(|(_, parts)| parts.first())
                        .ok_or_else(|| Error::Unsupported(format!("the formula {name}")))?;
                    cells.insert((*cell).to_string(), value(single)?);
                }
            }
            cells.insert("is".into(), value(output)?);
            json!({ "assert": name, "where": cells })
        }
        Premise::Constraint { left, name, right } => {
            let (engine, first, second) = match name.as_str() {
                "=" => ("==", "this", "is"),
                "<" | "<=" | ">" | ">=" => (name.as_str(), "of", "with"),
                "starts-with" => ("starts-with", "of", "prefix"),
                "coalesce" => {
                    let Syntax::Map(entries) = left else {
                        return Err(Error::Refused(format!(
                            "{}: coalesce takes a record, `{{:source ?a :fallback ?b}}`",
                            premise.form()
                        )));
                    };
                    let mut cells = Map::new();
                    for (key, part) in entries {
                        let cell = member(key)
                            .ok_or_else(|| Error::Refused(format!("{key} names no cell")))?;
                        cells.insert(cell.to_string(), value(part)?);
                    }
                    cells.insert("is".into(), value(right)?);
                    return serde_json::from_value(json!({ "assert": "coalesce", "where": cells }))
                        .map_err(|error| refused("the constraint", error));
                }
                other => return Err(Error::Unsupported(format!("the constraint {other}"))),
            };
            json!({ "assert": engine, "where": { first: value(left)?, second: value(right)? } })
        }
        Premise::Type { kind, of } => {
            json!({ "assert": "type", "where": { "of": value(of)?, "is": kind_json(kind)? } })
        }
        Premise::Resolver {
            input,
            name,
            output,
        } => {
            let mut cells = Map::new();
            for (key, part) in [input, output]
                .into_iter()
                .filter_map(|map| match map {
                    Syntax::Map(entries) => Some(entries),
                    _ => None,
                })
                .flatten()
            {
                let cell =
                    member(key).ok_or_else(|| Error::Refused(format!("{key} names no cell")))?;
                cells.insert(cell.to_string(), value(part)?);
            }
            json!({ "assert": name, "where": cells })
        }
    };
    serde_json::from_value(spelled).map_err(|error| refused("the premise", error))
}

/// The engine's term for a primitive term: a variable, typed where it
/// is written so, `(boolean ?x)`, `_`, or a constant.
fn value(written: &Syntax) -> Result<Json, Error> {
    if let Some((word, inner)) = typed(written) {
        return match inner {
            Syntax::Variable(name) => variable(name, Some(word), false),
            _ => variable("", Some(word), false),
        };
    }
    match written {
        Syntax::Variable(name) => variable(name, None, false),
        Syntax::Blank => Ok(json!({ "?": {} })),
        Syntax::Constant(constant) => serde_json::to_value(Term::<Any>::Constant(constant.clone()))
            .map_err(|error| refused("the constant", error)),
        other => Err(Error::Unsupported(format!(
            "{other} where the engine's premise holds a term"
        ))),
    }
}

/// A variable `name` of the type `word`.
fn variable(name: &str, word: Option<&str>, _optional: bool) -> Result<Json, Error> {
    let name = name.to_string();
    let term: Term<Any> = match word.map(|word| crate::primitive::sized(word).0) {
        None => Term::<Any>::var(name),
        Some("text") => Term::<String>::var(name).into(),
        Some("boolean") => Term::<bool>::var(name).into(),
        Some("entity") => Term::<dialog_query::Entity>::var(name).into(),
        Some("natural") => Term::<usize>::var(name).into(),
        Some("float") => Term::<f64>::var(name).into(),
        Some("bytes") => Term::<Vec<u8>>::var(name).into(),
        Some(other) => {
            return Err(Error::Unsupported(format!(
                "a variable of the type {other} in an engine premise of this test"
            )));
        }
    };
    serde_json::to_value(&term).map_err(|error| refused("the variable", error))
}

/// The primitive term the engine's term `json` is.
fn term(json: &Json) -> Result<Syntax, Error> {
    let term: Term<Any> =
        serde_json::from_value(json.clone()).map_err(|error| refused("a term", error))?;
    Ok(match &term {
        Term::Constant(constant) => Syntax::Constant(constant.clone()),
        Term::Variable { name: None, .. } => Syntax::Blank,
        Term::Variable {
            name: Some(name), ..
        } => {
            let bare = Syntax::Variable(name.trim_start_matches('?').to_string());
            match term.content_type() {
                Some(kind) => super::apply(&kind.uri().replace(':', ""), vec![bare]),
                None => bare,
            }
        }
    })
}

/// A term with its type taken off: the entity of a fact is an entity,
/// and is written bare.
fn bare(written: Syntax) -> Syntax {
    match typed(&written) {
        Some((_, inner)) => inner.clone(),
        None => written,
    }
}

/// The engine's spelling of the type `word` as a type check holds it:
/// the type a variable of that type carries.
pub(crate) fn kind_json(word: &str) -> Result<Json, Error> {
    variable("x", Some(word), false)?
        .get("?")
        .and_then(|variable| variable.get("type"))
        .cloned()
        .ok_or_else(|| Error::Unsupported(format!("a check of the type {word}")))
}

/// The key a cell is named by in a record: `:of`, and a cell named as a
/// type word, `:bytes`, the keyword it is.
fn key(cell: &str) -> Syntax {
    match super::is_type_word(cell) {
        true => super::keyword(cell),
        false => Syntax::Reference(cell.to_string()),
    }
}
