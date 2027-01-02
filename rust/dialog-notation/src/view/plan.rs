//! The layers a shape's levels are read by: the conditions each part of
//! a structured value takes, and the query each layer's rows come from
//! (`design/views/differential-subscriptions.md`).

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use crate::Error;
use crate::compile::{Query, premised};
#[cfg(feature = "inspect")]
use crate::compile::{Step, compile};
use crate::syntax::{Parameters, Syntax};

/// Why a condition is in a layer.
#[derive(Clone, Debug, PartialEq)]
pub enum Why {
    /// It is a required condition of the part whose level the layer
    /// keeps.
    Required,
    /// It is a condition of a layer above, taken so that a row binds the
    /// key of an element above.
    Joined,
}

/// A condition of a layer, as a primitive premise, and why it is there.
#[derive(Clone, Debug, PartialEq)]
pub struct Condition {
    /// The premise. `(unless …)` stands as it does in a rule.
    pub premise: Syntax,
    /// Why the layer holds it.
    pub why: Why,
}

/// The conditions a place takes, and the row its query gives.
#[derive(Clone, Debug, PartialEq)]
pub struct Layer {
    /// The part that takes them, by its index in the shape's parts.
    pub element: usize,
    /// Its conditions.
    pub conditions: Vec<Condition>,
    /// The variables a row of its query binds: the keys of the elements
    /// above it, then its own variables that it or an element below it
    /// holds or is told apart by.
    pub row: Vec<String>,
}

/// The relation a layer's rows are reported in.
const LAYER: &str = dialog_query::notation::VIEW_LAYER;

/// The field a layer's row is reported under, as one record.
const ROW_FIELD: &str = "row";

/// The items of an application.
fn items(tree: &Syntax) -> &[Syntax] {
    tree.operand().map_or(&[], |operand| &operand.items)
}

/// A tree with each variable a substitution names put in, and every
/// other renamed with `prefix`.
fn renamed(tree: &Syntax, prefix: &str, given: &BTreeMap<String, Syntax>) -> Syntax {
    match tree {
        Syntax::Variable(name) => match given.get(name) {
            Some(term) => term.clone(),
            None if prefix.is_empty() => tree.clone(),
            None => Syntax::Variable(format!("{prefix}{name}")),
        },
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(renamed(operator, prefix, given)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| renamed(item, prefix, given))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), renamed(term, prefix, given)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (renamed(key, prefix, given), renamed(value, prefix, given)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| renamed(item, prefix, given))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The variables `conditions` bind only by an optional field: each has a
/// value or none. What `(unless …)` reads binds nothing.
fn optional_only(conditions: &[Condition]) -> BTreeSet<String> {
    let premises: Vec<Syntax> = conditions
        .iter()
        .map(|condition| condition.premise.clone())
        .filter(|premise| premise.applies() != Some("unless"))
        .collect();
    let mut found = Vec::new();
    for premise in &premises {
        crate::phase::closure::optional_fields(premise, &mut found);
    }
    crate::phase::closure::optional_only(&premises, &found)
}

/// What the queries of a shape's layers are made of: its name, the
/// variable of the entity it is of, and its layers
/// ([`Shaped::layered`](super::shape::Shaped::layered)).
#[derive(Clone, Copy, Debug)]
pub struct Layered<'a> {
    /// The view's name.
    pub name: &'a str,
    /// The variable of the entity it is of, empty where it is of none.
    pub entity: &'a str,
    /// Its layers.
    pub layers: &'a [Layer],
}

impl Layered<'_> {
    /// The query of `layer`, for a level whose instances are told apart
    /// by `keyed` among others: a column of `keyed` that only optional
    /// fields bind is bound as its premise binds it, so a level selects
    /// it by an equality, which holds of no absent value and drops the
    /// row of an instance not drawn.
    ///
    /// Of its premises alone: a level folds them, and asks no rule for them.
    pub(crate) fn query_keyed(
        &self,
        layer: usize,
        entity: Option<&Value>,
        keyed: &BTreeSet<String>,
    ) -> Result<Query, Error> {
        premised(&self.form_keyed(layer, entity, keyed)?)
    }

    /// The select that [`query_keyed`](Self::query_keyed) compiles.
    fn form_keyed(
        &self,
        layer: usize,
        entity: Option<&Value>,
        keyed: &BTreeSet<String>,
    ) -> Result<Syntax, Error> {
        let at = self
            .layers
            .get(layer)
            .ok_or_else(|| Error::Refused(format!("the view has no layer {layer}")))?;
        let given = entity.map(|value| Syntax::Constant(value.clone()));
        // A column only optional fields bind is bound under its column's
        // own name, so a level selects it as it is: an equality would hold
        // of no absent value, and drop the row.
        let optional: BTreeSet<String> = self.optional(layer).difference(keyed).cloned().collect();
        let named: BTreeMap<String, Syntax> = optional
            .iter()
            .map(|name| (name.clone(), Syntax::Variable(column_variable(name))))
            .collect();
        let mut premises: Vec<Syntax> = at
            .conditions
            .iter()
            .map(|condition| match &given {
                Some(value) if !self.entity.is_empty() => {
                    substitute(&condition.premise, self.entity, value)
                }
                _ => condition.premise.clone(),
            })
            .map(|premise| renamed(&premise, "", &named))
            .collect();
        let row = self.columns(layer, entity.is_some())?;
        let mut items = Vec::new();
        if row.is_empty() {
            // A row binds nothing but the entity given: it says it.
            let subject = given.clone().ok_or_else(|| {
                Error::Refused(format!(
                    "layer {layer} of the query {} binds nothing it shows",
                    self.name
                ))
            })?;
            items.push(report(Syntax::Application(
                Box::new(Syntax::Reference(LAYER.into())),
                Parameters {
                    items: vec![subject.clone()],
                    terms: BTreeMap::from([("c0".to_string(), subject)]),
                },
            )));
            items.extend(premises);
        } else {
            // A row is reported under the entity it is about, so a change
            // to that entity's facts is maintained for that entity alone,
            // and its values as one record, so they stay together: a
            // record is one value, and two rows of one entity are two
            // values, never crossed.
            // A column only optional fields bind is a member of the
            // record under its column's own name, which the record leaves
            // out where the field is absent: the row stays, and stays
            // apart from every other row of the entity, as a field beside
            // the record would not where a `:many` read reaches the entity
            // that has it.
            let record = Syntax::Map(
                row.iter()
                    .enumerate()
                    .map(|(at, name)| {
                        let variable = match optional.contains(name) {
                            true => column_variable(name),
                            false => name.clone(),
                        };
                        (
                            Syntax::Reference(format!("c{at}")),
                            Syntax::Variable(variable),
                        )
                    })
                    .collect(),
            );
            let terms = BTreeMap::from([(ROW_FIELD.to_string(), record)]);
            let subject = about(&premises).or(given.clone());
            let subject = subject.or_else(|| someone(&mut premises)).ok_or_else(|| {
                Error::Refused(format!(
                    "layer {layer} of the query {} reads no entity",
                    self.name
                ))
            })?;
            items.push(report(Syntax::Application(
                Box::new(Syntax::Reference(LAYER.into())),
                Parameters {
                    items: vec![subject],
                    terms,
                },
            )));
            items.extend(premises);
        }
        Ok(Syntax::Application(
            Box::new(Syntax::Reference("rule".into())),
            Parameters {
                items,
                ..Parameters::default()
            },
        ))
    }

    /// The query of `layer`, a rule over its conditions and a select of what
    /// the rule derives: read through the rule, its rows are a derivation of the
    /// layer's own, apart from the premises a level folds
    /// ([`keyed_level_query`](super::lower::keyed_level_query)). Read a
    /// row with [`row`](Self::row).
    #[cfg(feature = "inspect")]
    pub fn query(
        &self,
        layer: usize,
        entity: Option<&Value>,
        keyed: &BTreeSet<String>,
    ) -> Result<Query, Error> {
        match compile(&self.form_keyed(layer, entity, keyed)?)?.as_slice() {
            [Step::Query(query)] => Ok((**query).clone()),
            other => Err(Error::Refused(format!(
                "layer {layer} compiles to {} steps, not one query",
                other.len()
            ))),
        }
    }

    /// A match of `query`, the query of `layer` ([`query`](Self::query)),
    /// as the entity the row is reported under and each column of the
    /// layer's row by its variable's name. An optional column the match
    /// holds absent is no entry; any other a match leaves out, and a row
    /// record that is no record, are errors.
    #[cfg(feature = "inspect")]
    pub fn row(
        &self,
        layer: usize,
        query: &Query,
        conclusion: &dialog_query::ConceptConclusion,
        entity: Option<&Value>,
    ) -> Result<(Option<Value>, BTreeMap<String, Value>), Error> {
        let values = query.values(conclusion)?;
        let names = self.columns(layer, entity.is_some())?;
        let record = match values.get(ROW_FIELD) {
            Some(record) => Some(crate::data::entries(record)?.ok_or_else(|| {
                Error::Refused(format!(
                    "a row reported as one record is {record:?}, which is no record"
                ))
            })?),
            None => None,
        };
        let optional = self.optional(layer);
        let mut row = BTreeMap::new();
        for (at, name) in names.iter().enumerate() {
            let label = format!("c{at}");
            let value = match &record {
                Some(record) => crate::data::field(record, &label)
                    .cloned()
                    .or_else(|| values.get(&label).cloned()),
                None => values.get(&label).cloned(),
            };
            match value {
                Some(value) => {
                    row.insert(name.clone(), value);
                }
                None if optional.contains(name) => {}
                None => {
                    return Err(Error::Refused(format!(
                        "a match of layer {layer} binds no {name}"
                    )));
                }
            }
        }
        let about = match query.row(conclusion)? {
            Syntax::Application(_, operand) => match operand.items.first() {
                Some(Syntax::Constant(value)) => Some(value.clone()),
                _ => None,
            },
            _ => None,
        };
        Ok((about, row))
    }

    /// The variables of layer `layer`'s row that only optional fields of
    /// its conditions bind: a row may have them absent.
    pub(crate) fn optional(&self, layer: usize) -> BTreeSet<String> {
        let Some(at) = self.layers.get(layer) else {
            return BTreeSet::new();
        };
        optional_only(&at.conditions)
            .into_iter()
            .filter(|name| at.row.contains(name))
            .collect()
    }

    /// The variables a layer's query reports, the entity left out where
    /// it is given.
    pub(crate) fn columns(&self, layer: usize, given: bool) -> Result<Vec<String>, Error> {
        let layer = self.layers.get(layer).ok_or_else(|| {
            Error::Refused(format!(
                "a plan of {} layers has no layer {layer}",
                self.layers.len()
            ))
        })?;
        Ok(layer
            .row
            .iter()
            .filter(|name| !given || **name != self.entity)
            .cloned()
            .collect())
    }
}

/// The entity a layer's reads are about: the variable or the entity
/// most of its reads are of, the first of those that tie. An entity an
/// ask put in for a variable is read as the variable was.
fn about(premises: &[Syntax]) -> Option<Syntax> {
    let mut counted: Vec<(Syntax, usize)> = Vec::new();
    for premise in premises {
        if !premise.is_read() {
            continue;
        }
        if let Some(entity @ (Syntax::Variable(_) | Syntax::Constant(Value::Entity(_)))) =
            items(premise).first()
        {
            match counted.iter_mut().find(|(seen, _)| seen == entity) {
                Some((_, count)) => *count += 1,
                None => counted.push((entity.clone(), 1)),
            }
        }
    }
    let most = counted.iter().map(|(_, count)| *count).max()?;
    counted
        .into_iter()
        .find(|(_, count)| *count == most)
        .map(|(entity, _)| entity)
}

/// The entity the first of `premises` read of `_` is about, under a name of its
/// own: `(_ :todo/list ?list)` alone says which lists there are.
fn someone(premises: &mut [Syntax]) -> Option<Syntax> {
    premises.iter_mut().find_map(|premise| {
        if !premise.is_read() {
            return None;
        }
        let Syntax::Application(_, operand) = premise else {
            return None;
        };
        let subject = operand.items.first_mut()?;
        if *subject != Syntax::Blank {
            return None;
        }
        *subject = Syntax::Variable("[someone]".into());
        Some(subject.clone())
    })
}

/// `(report head)`.
fn report(head: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference("report".into())),
        Parameters {
            items: vec![head],
            ..Parameters::default()
        },
    )
}

/// A tree with a variable put in by a value.
fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    renamed(tree, "", &BTreeMap::from([(name.to_string(), by.clone())]))
}

/// The variable a premise binds the column of `name` as, written in the
/// notation; the compiler binds it as `?` followed by this name, which is
/// what a level's query selects.
pub(crate) fn column_variable(name: &str) -> String {
    format!("[column]{name}")
}
