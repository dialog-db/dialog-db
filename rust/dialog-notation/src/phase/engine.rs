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
//! | `Attribute` | `(layer claim-one {:the … :of … :is …})` |
//! | `OptionalAttribute` | the same, `:is (option …)` |
//! | `Concept` | a fact for each field it reads, on the field's attribute |
//! | `Formula` | `(input name output)` |
//! | `Shaped` | a fact whose `:is` is a record or a list, or of a collection's entry by its key; a formula whose input is a record |
//! | `Constraint::Equality` | `(?a = ?b)` |
//! | `Constraint::LessThan`, `AtMost`, `GreaterThan`, `AtLeast` | `(?a < ?b)`, `<=`, `>`, `>=` |
//! | `Constraint::StartsWith` | `(?a starts-with "p")` |
//! | `Constraint::TypeOf` | `(text ?a)` |
//! | `Constraint::Coalesce` | `({:source ?a :fallback ?b} coalesce ?c)` |
//! | `Constraint::Partition` | `({:of ?a :by PATTERN} collection-partition {:match ?b :rest ?c})` |
//! | `Resolver` | `(?n tree-node {:kind ?k …})` |

use std::collections::BTreeMap;

use dialog_query::constraint::Constraint;
use dialog_query::type_system::Among;
use dialog_query::types::Any;
use dialog_query::{Proposition, Term};
use serde_json::{Map, Value as Json, json};

use crate::Error;
use crate::compile::{ENGINE_FORMULAS, engine_name};
use crate::syntax::Syntax;
use dialog_query::formula::name::{respelled, short_of};

use super::primitive::{Fact, Premise, Selector, The};
use super::{member, option, typed};

/// The engine's formula that derives an entity from a record.
const ENTITY_FROM: &str = "entity-from";

fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Refused(format!("{what}: {}", respelled(&error.to_string())))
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
    // A side of an equality is the term as the notation writes it: the
    // type the engine reads it through, and whether it may be missing,
    // are the compile's (an operand of arithmetic is read through a
    // variable of every type, absent too), and no form spells them there.
    let side = |name: &str| -> Result<Syntax, Error> {
        let side = cell(name)?;
        Ok(bare(super::option(&side).cloned().unwrap_or(side)))
    };
    let constraint = |left: &str, name: &str, right: &str| -> Result<Vec<Premise>, Error> {
        Ok(vec![Premise::Constraint {
            left: bare(cell(left)?),
            name: name.to_string(),
            right: bare(cell(right)?),
        }])
    };
    match proposition {
        Proposition::Attribute(_) => read(&spelled, &cells, false),
        Proposition::OptionalAttribute(_) => read(&spelled, &cells, true),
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
                    // A field that a stored read names nothing for is of any value.
                    let mut is = match cells.contains_key(label) {
                        true => cell(label)?,
                        false => Syntax::Blank,
                    };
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
        // A read or a formula holding a pattern in a cell, or a read by
        // key: spelled as the read or the formula is, the pattern where
        // it was written.
        Proposition::Shaped(_) if spelled.get("assert").is_some_and(Json::is_object) => {
            read(&spelled, &cells, false)
        }
        Proposition::Formula(_) | Proposition::Shaped(_) => {
            let name = spelled
                .get("assert")
                .and_then(Json::as_str)
                .map(short_of)
                .unwrap_or_default();
            if crate::compile::cells(&name).is_some() {
                let (input, output) = source(&cells)?;
                return Ok(vec![Premise::Formula {
                    input,
                    name,
                    output,
                }]);
            }
            let inputs: Vec<(String, Syntax)> = cells
                .iter()
                .filter(|(cell, _)| cell.as_str() != "is")
                .map(|(cell, value)| Ok((cell.clone(), bare(term(value)?))))
                .collect::<Result<_, Error>>()?;
            // `entity-from` takes one input, the record it is given.
            let single = name == ENTITY_FROM
                || ENGINE_FORMULAS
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
            // A handler markup holds is stored as its data, and shown
            // back as the write it is.
            Constraint::Equality(_) => Ok(vec![Premise::Constraint {
                left: side("this")?,
                name: "=".into(),
                right: super::handler::decoded(&side("is")?),
            }]),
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
            Constraint::Partition(_) => Ok(vec![Premise::Constraint {
                left: Syntax::Map(vec![
                    (Syntax::Reference("of".into()), bare(cell("of")?)),
                    (Syntax::Reference("by".into()), cell("by")?),
                ]),
                name: crate::compile::PARTITION.into(),
                right: Syntax::Map(vec![
                    (Syntax::Reference("match".into()), bare(cell("match")?)),
                    (Syntax::Reference("rest".into()), bare(cell("rest")?)),
                ]),
            }]),
        },
        Proposition::Resolver(_) => {
            let name = spelled
                .get("assert")
                .and_then(Json::as_str)
                .map(short_of)
                .unwrap_or_default();
            let (input, output) = source(&cells)?;
            Ok(vec![Premise::Resolver {
                input,
                name,
                output,
            }])
        }
    }
}

/// What a source of rows ([`crate::compile::cells`]) with the cells `cells`
/// reads, its `of`, and the record of what it gives, less the cells that
/// nothing reads.
fn source(cells: &Map<String, Json>) -> Result<(Syntax, Syntax), Error> {
    let mut input = None;
    let mut output = Vec::new();
    for (cell, value) in cells {
        let value = bare(term(value)?);
        if cell == "of" {
            input = Some(value);
        } else if value != Syntax::Blank {
            output.push((key(cell), value));
        }
    }
    let input = input.ok_or_else(|| Error::Refused("a premise with no `of`".into()))?;
    Ok((input, Syntax::Map(output)))
}

/// The fact an attribute read is: its relation, or a keyed collection's
/// entry by its key, its cardinality and pick, its layer, entity and
/// value, `(option …)` where it may be missing, and what it asks of
/// `deduced`. A value holding a pattern is the record or list it is.
fn read(
    spelled: &Map<String, Json>,
    cells: &Map<String, Json>,
    optional: bool,
) -> Result<Vec<Premise>, Error> {
    let cell = |name: &str| -> Result<Syntax, Error> {
        cells
            .get(name)
            .map(term)
            .transpose()?
            .ok_or_else(|| Error::Refused(format!("a premise with no `{name}`")))
    };
    let head = match spelled.get("assert") {
        Some(Json::Object(head)) => head.clone(),
        _ => Map::new(),
    };
    let optional = optional || head.get("optional").and_then(Json::as_bool) == Some(true);
    let is = cell("is")?;
    Ok(vec![Premise::Fact(Box::new(Fact {
        layer: match cells.get("in") {
            Some(layer) => term(layer)?,
            None => Syntax::Blank,
        },
        selector: selector(
            head.get("cardinality").and_then(Json::as_str),
            head.get("pick")
                .and_then(|pick| pick.get("aggregate").and_then(Json::as_str)),
        ),
        the: match head.get("the") {
            Some(Json::String(the)) => The::Attribute(the.clone()),
            // A read of a keyed collection's entries by key.
            Some(Json::Object(collection)) if collection.contains_key("domain") => {
                match collection.get("domain") {
                    Some(Json::String(domain)) => The::Entry {
                        domain: domain.clone(),
                        key: bare(cell("key")?),
                        by: keyed(collection),
                    },
                    _ => return Err(Error::Refused(format!("a read of {collection:?}"))),
                }
            }
            Some(other) => match term(other)? {
                Syntax::Variable(name) => The::Variable(name),
                Syntax::Constant(dialog_query::Value::Symbol(relation)) => {
                    The::Attribute(relation.to_string())
                }
                other => {
                    return Err(Error::Refused(format!("an attribute read of {other}")));
                }
            },
            None => return Err(Error::Refused("an attribute read of nothing".into())),
        },
        of: bare(cell("of")?),
        is: match optional && option(&is).is_none() {
            true => super::apply("option", vec![is]),
            false => is,
        },
        deduced: cells.get("deduced").map(term).transpose()?,
    }))])
}

/// What a stored collection's entries are keyed by: a name, a
/// dictionary's, unless the engine says a position, a sequence's.
fn keyed(collection: &Map<String, Json>) -> crate::primitive::Keyed {
    match collection.get("keyed").and_then(Json::as_str) {
        Some("sequence") => crate::primitive::Keyed::Position,
        _ => crate::primitive::Keyed::Name,
    }
}

/// The fact a rule's write `write` writes, as the primitive forms say
/// it: `(layer claim-one {:the … :of … :is …})`, its value `(option …)`
/// where the write is made only where the body binds it. A write into a
/// keyed collection is a write of the entry its key names:
/// `{:the (:app.list.item "a") …}`.
///
/// A number is shown with the number type the write declares, `(integer 4)`
/// or `(integer ?x)`, which an effect's write is compared through (#1510).
/// `spelled_type` says that a number written out bare declares the type it is
/// spelled in, as in a conclusion, so one that reads back as that type is
/// shown bare: `-4` is an integer, and `4` a natural, so an integer 4 is
/// `(integer 4)`.
fn written(write: &dialog_query::rule::Write, spelled_type: bool) -> Result<Fact, Error> {
    let spelled = serde_json::to_value(write).map_err(|error| refused("a write", error))?;
    let attribute = spelled.get("attribute").cloned().unwrap_or_default();
    let the = match (attribute.get("the"), spelled.get("key")) {
        (Some(Json::String(the)), None) => The::Attribute(the.clone()),
        (Some(Json::Object(collection)), Some(key)) => match collection.get("domain") {
            Some(Json::String(domain)) => The::Entry {
                domain: domain.clone(),
                key: term(key)?,
                by: keyed(collection),
            },
            _ => return Err(Error::Refused(format!("a write of {spelled}"))),
        },
        (other, _) => {
            return Err(Error::Refused(format!(
                "a write of {}",
                other.cloned().unwrap_or_default()
            )));
        }
    };
    let mut is = term(spelled.get("is").unwrap_or(&Json::Null))?;
    // A folded value is shown as the fold it is written as: `(count ?x)`,
    // `(list ?x :by ?position)`.
    if let Some(fold) = spelled.get("fold") {
        let Some(apply) = fold.get("apply").and_then(Json::as_str) else {
            return Err(Error::Refused(format!("a fold of {fold}")));
        };
        let mut folded = super::apply(apply, vec![is]);
        if let (Some(by), Syntax::Application(_, operand)) = (fold.get("by"), &mut folded) {
            operand.items.extend([super::keyword("by"), term(by)?]);
        }
        is = folded;
    }
    let declared = write
        .attribute
        .content_type()
        .map(|kind| kind.uri().replace(':', ""))
        .filter(|word| super::claim::number(word));
    if let Some(word) = declared {
        is = match &is {
            Syntax::Variable(_) => super::apply(&word, vec![is]),
            Syntax::Constant(number)
                if number.data_type().is_number()
                    && !(spelled_type && reads_as(number) == Some(&word)) =>
            {
                super::apply(&word, vec![is])
            }
            _ => is,
        };
    }
    let optional = spelled.get("optional").and_then(Json::as_bool) == Some(true);
    Ok(Fact {
        layer: match attribute.get("in") {
            Some(layer) => term(layer)?,
            None => Syntax::Blank,
        },
        selector: selector(attribute.get("cardinality").and_then(Json::as_str), None),
        the,
        of: bare(term(spelled.get("of").unwrap_or(&Json::Null))?),
        is: match optional && option(&is).is_none() {
            true => super::apply("option", vec![is]),
            false => is,
        },
        deduced: None,
    })
}

/// The type `number` is of once it is written out and read: a whole number
/// not below zero is a natural, whichever type held it.
fn reads_as(number: &dialog_query::Value) -> Option<&'static str> {
    match number {
        dialog_query::Value::SignedInt(whole) if *whole >= 0 => Some("natural"),
        _ => super::compile::carried(number),
    }
}

/// The facts a form with no fact premise writes, shown back as the
/// primitive forms say them: a form that reads nothing is no rule, since
/// a rule with nothing to read is never woken, and it is written once,
/// as a statement ([`crate::Step::Assert`], `Retract` or `Issue`). Each
/// claim of the statement is a fact of its relation, cardinality and
/// layer (`:channel` for a command issued), about the statement's entity
/// and holding its value. A step that writes no statement shows none.
pub fn stated(step: &crate::Step) -> Vec<Fact> {
    let (statement, issued) = match step {
        crate::Step::Assert(statement) | crate::Step::Retract(statement) => (statement, false),
        crate::Step::Issue(statement) => (statement, true),
        _ => return Vec::new(),
    };
    statement
        .with
        .iter()
        .map(|claim| Fact {
            layer: match (&claim.layer, issued) {
                (_, true) => super::keyword(crate::primitive::CHANNEL),
                (Some(layer), false) => {
                    Syntax::Constant(dialog_query::Value::Entity(layer.clone()))
                }
                (None, false) => Syntax::Blank,
            },
            selector: match claim.cardinality {
                dialog_query::Cardinality::One => Selector::One,
                dialog_query::Cardinality::Many => Selector::Many,
            },
            the: The::Attribute(claim.the.to_string()),
            of: Syntax::Constant(dialog_query::Value::Entity(statement.this.clone())),
            is: crate::compile::written(&claim.is),
            deduced: None,
        })
        .collect()
}

/// A stored rule shown back as the primitive form it is, member for
/// member: each premise of its body ([`premises`]), each of what must
/// not hold, and each write a fact it asserts or retracts ([`written`]).
/// `kind` says whether it deduces or induces.
pub fn shown(
    kind: super::Kind,
    when: &[Proposition],
    unless: &[Proposition],
    assert: &[dialog_query::rule::Write],
    retract: &[dialog_query::rule::Write],
) -> Result<super::Definition, Error> {
    let all = |propositions: &[Proposition]| -> Result<Vec<Premise>, Error> {
        let mut shown = Vec::new();
        for proposition in propositions {
            shown.extend(premises(proposition)?);
        }
        Ok(shown)
    };
    let deduces = kind == super::Kind::Deduce;
    let facts = |writes: &[dialog_query::rule::Write], spelled| -> Result<Vec<Fact>, Error> {
        writes.iter().map(|write| written(write, spelled)).collect()
    };
    let assert = facts(assert, deduces)?;
    let retract = facts(retract, false)?;
    let writes: Vec<Syntax> = assert.iter().chain(&retract).map(Fact::form).collect();
    // One proposition that must not hold is one premise of `unless`, a
    // read of several fields the fact of several relations it is.
    // Spelling the arithmetic back takes no negated premise away.
    let unless: Vec<Vec<Premise>> = unless.iter().map(premises).collect::<Result<_, _>>()?;
    let sizes: Vec<usize> = unless.iter().map(Vec::len).collect();
    let (when, unless) = unaliased(all(when)?, unless.into_iter().flatten().collect(), &writes);
    let mut unless = unless.into_iter();
    let unless = sizes
        .into_iter()
        .map(|size| unless.by_ref().take(size).collect())
        .collect();
    Ok(super::Definition {
        kind,
        when,
        unless,
        assert,
        retract,
        keys: Vec::new(),
    })
}

/// `when` and `unless` as the notation wrote them: each operand and
/// each result of arithmetic the compile reads through a variable of its
/// own (`crate::compile`'s `Scope::arithmetic`), an `=` of that variable
/// and the term written among what must hold, put back in the formula's
/// cell and the `=` left out. Such a variable is in that `=` and in one
/// formula's cell and nowhere else. An `=` of two variables the author
/// wrote is closed into one variable before the compile
/// (`crate::phase::closure`), or kept where both are in the head or
/// one is bound only by an optional field, so it is never one of these.
/// So a stored rule reads back as the rule written, and compiles to the
/// same rule. `writes` are the rule's writes, whose variables count.
fn unaliased(
    mut when: Vec<Premise>,
    mut unless: Vec<Premise>,
    writes: &[Syntax],
) -> (Vec<Premise>, Vec<Premise>) {
    loop {
        let mut held = Vec::new();
        for premise in when.iter().chain(&unless) {
            premise.form().variables(&mut held);
        }
        for write in writes {
            write.variables(&mut held);
        }
        let count = |name: &str| held.iter().filter(|held| *held == name).count();
        let holds = |premise: &Premise, name: &str| {
            let mut found = Vec::new();
            premise.form().variables(&mut found);
            found.iter().any(|found| found == name)
        };
        let alias = when.iter().enumerate().find_map(|(at, premise)| {
            let Premise::Constraint {
                left: Syntax::Variable(left),
                name,
                right: Syntax::Variable(right),
            } = premise
            else {
                return None;
            };
            if name != "=" || left == right {
                return None;
            }
            [(left, right), (right, left)]
                .into_iter()
                .find_map(|(alias, term)| {
                    let formulas: Vec<(bool, usize)> = when
                        .iter()
                        .enumerate()
                        .map(|(at, premise)| (false, at, premise))
                        .chain(
                            unless
                                .iter()
                                .enumerate()
                                .map(|(at, premise)| (true, at, premise)),
                        )
                        .filter(|(_, _, premise)| {
                            matches!(premise, Premise::Formula { .. }) && holds(premise, alias)
                        })
                        .map(|(negated, at, _)| (negated, at))
                        .collect();
                    match formulas.as_slice() {
                        [formula] if count(alias) == 2 => {
                            Some((*formula, alias.clone(), term.clone()))
                        }
                        _ => None,
                    }
                })
                .map(|found| (at, found))
        });
        let Some((at, ((negated, formula), alias, term))) = alias else {
            return (when, unless);
        };
        let given = BTreeMap::from([(alias, Syntax::Variable(term))]);
        let premises = if negated { &mut unless } else { &mut when };
        if let Premise::Formula { input, output, .. } = &mut premises[formula] {
            *input = crate::pattern::replaced(input, &given);
            *output = crate::pattern::replaced(output, &given);
        }
        when.remove(at);
    }
}

/// The engine's spelling of `(input name output)`, a read of a source of rows
/// by its cells ([`crate::compile::cells`]): one of its formulas says each
/// cell, one that nothing reads as a blank.
fn source_spelled(input: &Syntax, name: &str, output: &Syntax) -> Result<Json, Error> {
    let mut cells = Map::new();
    if crate::compile::KEY_FORMULAS.contains(&name) {
        for cell in crate::compile::cells(name).into_iter().flatten() {
            cells.insert(cell.0.clone(), value(&Syntax::Blank)?);
        }
    }
    let of = Syntax::Reference("of".into());
    let read = match input {
        Syntax::Map(entries) => entries.clone(),
        single => vec![(of, single.clone())],
    };
    let Syntax::Map(given) = output else {
        return Err(Error::Refused(format!("{output} is no record of cells")));
    };
    for (key, part) in read.iter().chain(given) {
        let cell = member(key).ok_or_else(|| Error::Refused(format!("{key} names no cell")))?;
        cells.insert(cell.to_string(), value(part)?);
    }
    Ok(json!({ "assert": engine_name(name)?, "where": cells }))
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
                    The::Attribute(attribute) => json!({ "symbol:": attribute }),
                    The::Variable(name) => variable(name, None, false)?,
                    The::Entry { .. } => {
                        return Err(Error::Unsupported(format!(
                            "{}: the engine's attribute premise reads no entry of a keyed \
                             collection; a read of a relation by its name does",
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
                head.insert("pick".into(), json!({ "aggregate": pick, "listed": [] }));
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
            if let Some(deduced) = &fact.deduced {
                cells.insert("deduced".into(), value(deduced)?);
            }
            json!({ "assert": head, "where": cells })
        }
        Premise::Formula {
            input,
            name,
            output,
        } if crate::compile::cells(name).is_some() => source_spelled(input, name, output)?,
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
                    let cell = match name.as_str() {
                        ENTITY_FROM => &"of",
                        _ => ENGINE_FORMULAS
                            .iter()
                            .find(|(known, _)| known == name)
                            .and_then(|(_, parts)| parts.first())
                            .ok_or_else(|| Error::Unsupported(format!("the formula {name}")))?,
                    };
                    cells.insert((*cell).to_string(), value(single)?);
                }
            }
            cells.insert("is".into(), value(output)?);
            json!({ "assert": engine_name(name)?, "where": cells })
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
                // Its pattern is spelled where a rule of the notation
                // is compiled, which reads a record and a list as
                // patterns.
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
        } => source_spelled(input, name, output)?,
    };
    serde_json::from_value(spelled).map_err(|error| refused("the premise", error))
}

/// The engine's term for a primitive term: a variable, typed where it
/// is written so, `(boolean ?x)`, `_`, or a constant.
fn value(written: &Syntax) -> Result<Json, Error> {
    if let Some((said, inner)) = super::stating(written) {
        let kind = crate::compile::kind_of(&said)?;
        let term = match inner {
            Syntax::Variable(name) => Term::<Any>::typed_var(name.clone(), kind),
            _ => Term::<Any>::blank().with_kind(kind),
        };
        return serde_json::to_value(&term).map_err(|error| refused("the variable", error));
    }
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

/// A variable `name` of the type `word`, a sized number type with its size.
fn variable(name: &str, word: Option<&str>, _optional: bool) -> Result<Json, Error> {
    let name = name.to_string();
    if let Some(kind) = word.and_then(crate::compile::sized_number) {
        let term = Term::<Any>::typed_var(name, kind);
        return serde_json::to_value(&term).map_err(|error| refused("the variable", error));
    }
    let term: Term<Any> = match word {
        None => Term::<Any>::var(name),
        Some("text") => Term::<String>::var(name).into(),
        Some("boolean") => Term::<bool>::var(name).into(),
        Some("entity") => Term::<dialog_query::Entity>::var(name).into(),
        Some("natural") => Term::<usize>::var(name).into(),
        Some("integer") => Term::<i64>::var(name).into(),
        Some("float") => Term::<f64>::var(name).into(),
        Some("bytes") => Term::<Vec<u8>>::var(name).into(),
        Some("symbol") => Term::<dialog_corpus::Relation>::var(name).into(),
        Some(other) => {
            return Err(Error::Unsupported(format!(
                "a variable of the type {other} in an engine premise"
            )));
        }
    };
    serde_json::to_value(&term).map_err(|error| refused("the variable", error))
}

/// The primitive term the engine's term `json` is.
fn term(json: &Json) -> Result<Syntax, Error> {
    if json.get("match").is_some() {
        let pattern: dialog_query::Pattern =
            serde_json::from_value(json.clone()).map_err(|error| refused("a pattern", error))?;
        return shape(&pattern);
    }
    let term: Term<Any> =
        serde_json::from_value(json.clone()).map_err(|error| refused("a term", error))?;
    leaf(&term)
}

/// Whether a record a fact reads, open whether `... _` was written or
/// not, shows back with `... _`. A record in a fact pattern is open by
/// default (the maintainer's decision of 2026-12-07), so the marker says
/// nothing the default does not; it is printed for now, and this is the
/// one place to turn it off when it becomes a display preference. A rest
/// a variable takes, `... ?rest`, is always shown.
pub const SHOW_OPEN_MARKER: bool = true;

/// The items of a pattern of a tuple or a list, each said by `said`. Among
/// them `...` and what takes the items after them are one node.
fn sequence(
    list: &dialog_query::ListPattern,
    said: fn(&dialog_query::Pattern) -> Result<Syntax, Error>,
) -> Result<Vec<Syntax>, Error> {
    let mut items = list
        .items()
        .iter()
        .map(said)
        .collect::<Result<Vec<_>, _>>()?;
    match list.each() {
        // A run that is a pattern: the pattern after `...`.
        Some(each) => items.push(crate::pattern::rest(said(each)?)),
        None => {
            if let Some(run) = list.run() {
                items.push(crate::pattern::rest(leaf(run)?));
            }
        }
    }
    // The last items stand after what takes the ones between.
    for last in list.after() {
        items.push(said(last)?);
    }
    Ok(items)
}

/// The form after a backtick a pattern of the engine is, `(app/greet ?who)`.
/// A variable of a type is [`TYPED`](crate::primitive::TYPED).
fn form(pattern: &dialog_query::Pattern) -> Result<Syntax, Error> {
    use dialog_query::Pattern;
    match pattern {
        Pattern::Term(Term::Constant(constant)) => match Syntax::try_from(constant)? {
            // A name that is a variable's, where no text says it is a name.
            said if crate::compile::says_more(&said) => Err(Error::Unsupported(format!(
                "the name {said} in a form after a backtick: it is a variable there"
            ))),
            said => Ok(said),
        },
        Pattern::Term(term) => match leaf(term)? {
            said @ (Syntax::Variable(_) | Syntax::Blank) => Ok(said),
            typed => Ok(super::apply(crate::primitive::TYPED, vec![typed])),
        },
        Pattern::List(list) => {
            let mut items = sequence(list, form)?.into_iter();
            match (list.is_tuple(), items.next()) {
                (true, first) => Ok(Syntax::Tuple(first.into_iter().chain(items).collect())),
                (false, Some(run))
                    if items.len() == 0 && crate::pattern::rest_of(&run).is_some() =>
                {
                    Ok(run)
                }
                // A list that starts with one of these is other syntax after
                // a backtick, where a variable in it is filled in.
                (false, Some(Syntax::Reference(word)))
                    if [
                        crate::primitive::QUOTE,
                        crate::primitive::QUASIQUOTE,
                        crate::primitive::TYPED,
                    ]
                    .contains(&word.as_str()) =>
                {
                    Err(Error::Unsupported(format!(
                        "a list that starts with the name `{word}` in a form after a backtick"
                    )))
                }
                (false, Some(operator)) => Ok(Syntax::Application(
                    Box::new(operator),
                    crate::syntax::Parameters {
                        items: items.collect(),
                        terms: BTreeMap::new(),
                    },
                )),
                (false, None) => Err(Error::Unsupported("the list of nothing".into())),
            }
        }
        Pattern::Map(map) => {
            let mut entries = Vec::new();
            for (named, value) in map.entries() {
                let key = match named {
                    dialog_query::Value::String(name) => key(name),
                    other => Syntax::try_from(other)?,
                };
                let value = form(value)?;
                // `(option ?x)` under a key is an entry that may be missing.
                if super::option(&value).is_some() && crate::compile::says_more(&value) {
                    return Err(Error::Unsupported(format!(
                        "the list {value} under a key in a form after a backtick: it marks an \
                         entry that may be missing there"
                    )));
                }
                entries.push((key, value));
            }
            if let Some(rest) = map.rest() {
                entries.push((Syntax::Reference(crate::pattern::REST.into()), leaf(rest)?));
            }
            Ok(Syntax::Map(entries))
        }
        Pattern::Set(set) => {
            let members = set.parts().iter().map(|part| {
                let written = form(part.pattern())?;
                Ok(match part.is_run() {
                    true => crate::pattern::rest(written),
                    false => written,
                })
            });
            Ok(crate::view::shape::set_of(
                members.collect::<Result<Vec<_>, Error>>()?.into_iter(),
            ))
        }
    }
}

/// The primitive record or list a pattern of the engine is: a map its
/// entries, `{:item ?item ... _}` where it takes what it does not name
/// ([`SHOW_OPEN_MARKER`]), a tuple its items.
fn shape(pattern: &dialog_query::Pattern) -> Result<Syntax, Error> {
    use dialog_query::Pattern;
    let rest = |term: Option<&Term<Any>>| -> Result<Option<Syntax>, Error> {
        Ok(match term {
            Some(Term::Variable { name: None, .. }) if !SHOW_OPEN_MARKER => None,
            Some(term) => Some(leaf(term)?),
            None => None,
        })
    };
    match pattern {
        Pattern::Term(term) => leaf(term),
        Pattern::Map(map) => {
            let mut entries = Vec::new();
            for (named, value) in map.entries() {
                let key = match named {
                    dialog_query::Value::String(name) => key(name),
                    other => Syntax::Constant(other.clone()),
                };
                entries.push((key, shape(value)?));
            }
            // Among a map's entries `...` is a key, and what takes the
            // entries not named its value.
            if let Some(value) = rest(map.rest())? {
                entries.push((Syntax::Reference(crate::pattern::REST.into()), value));
            }
            Ok(Syntax::Map(entries))
        }
        Pattern::List(list) => {
            // A list is a form after a backtick, and what is in it is said
            // as it is there.
            if !list.is_tuple() {
                return Ok(super::apply(
                    crate::primitive::QUASIQUOTE,
                    vec![form(pattern)?],
                ));
            }
            Ok(Syntax::Tuple(sequence(list, shape)?))
        }
        // A set of patterns: each part written alone, and each run
        // after `...`.
        Pattern::Set(set) => {
            let mut members = Vec::with_capacity(set.parts().len());
            for part in set.parts() {
                let written = shape(part.pattern())?;
                members.push((
                    Syntax::Reference(String::new()),
                    match part.is_run() {
                        true => crate::pattern::rest(written),
                        false => written,
                    },
                ));
            }
            Ok(match members.is_empty() {
                true => crate::select::empty_set(),
                false => Syntax::Map(members),
            })
        }
    }
}

/// The primitive term the engine's term is: a variable or a blank
/// `(boolean ?x)`, `(entity _)` where it is typed, and `(option (text
/// ?x))` or `(option ?x)` where it may be missing.
fn leaf(term: &Term<Any>) -> Result<Syntax, Error> {
    let bare = match term {
        Term::Constant(constant) => return Ok(Syntax::Constant(constant.clone())),
        Term::Variable { name: None, .. } => Syntax::Blank,
        Term::Variable {
            name: Some(name), ..
        } => Syntax::Variable(name.trim_start_matches('?').to_string()),
    };
    let Some(kind) = term.kind() else {
        return Ok(bare);
    };
    let optional = kind.is_optional();
    let typed = match said(&kind) {
        Some(Syntax::Reference(word)) => super::apply(&word, vec![bare]),
        Some(kind) => Syntax::Application(
            Box::new(kind),
            crate::syntax::Parameters {
                items: vec![bare],
                terms: BTreeMap::new(),
            },
        ),
        None => bare,
    };
    Ok(match optional {
        true => super::apply("option", vec![typed]),
        false => typed,
    })
}

/// The type `kind` is as a claim writes one, whether or not a value may be
/// missing: a word, the cases of a listing or a record. `None` for one that
/// no word says, `any` among them.
fn said(kind: &dialog_query::type_system::Type) -> Option<Syntax> {
    if let Some(members) = kind.stated_record() {
        let members = members.iter().map(|(name, held)| {
            let name = match name {
                dialog_query::Value::String(name) => key(name),
                other => Syntax::Constant(other.clone()),
            };
            let written = said(held).unwrap_or(Syntax::Reference("any".into()));
            let written = match held.is_optional() {
                true => super::apply("option", vec![written]),
                false => written,
            };
            (name, written)
        });
        return Some(Syntax::Map(members.collect()));
    }
    // A listing is shown with its cases, in the order the engine holds
    // them; an entity that is no keyword, as a peer may list, as it is.
    let cases = kind
        .refinement()
        .and_then(|refined| refined.among.as_deref());
    if let Some(Among::Entities(cases)) = cases {
        let cases = cases
            .iter()
            .map(|case| Syntax::Constant(dialog_query::Value::Entity(case.clone())))
            .collect();
        return Some(Syntax::Tuple(cases));
    }
    // A sized number type is held as every number, seen through the size.
    let sized = kind.refinement().and_then(|refined| {
        let mut views = refined.views.iter();
        views.next().filter(|_| views.next().is_none())
    });
    let word = sized.or_else(|| kind.clone().required().as_value_type())?;
    Some(Syntax::Reference(word.uri().replace(':', "")))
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
