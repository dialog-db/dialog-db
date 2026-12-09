//! Where a rule names a layer.
//!
//! A rule names a layer by a constant entity in its spelling, the form
//! [`DeductiveRule`](dialog_query::DeductiveRule) and
//! [`InductiveRule`](dialog_query::InductiveRule) serialize to, which is
//! what a stored body holds. [`each_layer_name`] visits every such
//! constant, and the commit that refuses a rule naming a layer under no
//! scheme, the upgrade that reports one, and the upgrade that renames
//! `control:` all go through it, so each covers the places the others
//! do:
//!
//! - a head field's `in` (`deduce`, `assert!`, `retract!`), and the `in`
//!   of a field of the concept a field conforms to;
//! - a concept premise's field's `in`, under `when` or `unless`, and the
//!   `in` of a field of the concept it conforms to;
//! - the term a concept premise's `where` binds a field's layer variable
//!   to;
//! - an attribute premise's `where.in`, under `when` or `unless`;
//! - a constant an equality (`==`) sets a layer variable to, on either
//!   side, alone or at one place of a map or a list the other side
//!   matches place for place;
//! - the constant `fallback` (or `source`) of a `coalesce` whose `is` is
//!   a layer variable.
//!
//! A layer variable is one a head field's `in`, a concept premise's
//! binding of its layer variable, or an attribute premise's `in` names,
//! and one an equality or a `coalesce` sets from one.
//!
//! A `starts-with` testing a layer variable holds no layer, only text a
//! layer's name begins with. It is visited as a [`Naming::Prefix`], which
//! the upgrade renames and nothing refuses.
//!
//! Any other way a layer variable is bound is a run-time one: from a
//! claim's value, from the layer a claim was read in, or from a
//! formula's output. Such a layer is not seen here. Under no scheme it
//! reads nothing and takes no write.

use std::collections::BTreeSet;

use dialog_corpus::{Entity, Value};
use serde_json::{Map, Value as Json};

/// What a constant [`each_layer_name`] visits is to the layers a rule
/// reads and writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Naming {
    /// The name of a layer: an entity.
    Layer,
    /// Text the name of a layer a `starts-with` tests begins with.
    Prefix,
}

/// The heads a rule's spelling holds its conclusion under.
const HEADS: [&str; 3] = ["deduce", "assert!", "retract!"];

/// The lists a rule's spelling holds its premises under.
const PREMISES: [&str; 2] = ["when", "unless"];

/// Call `visit` with every constant `spelled`, a rule's spelling as JSON,
/// names a layer with (see the [module](self)). A visit may rewrite the
/// constant.
pub(crate) fn each_layer_name(spelled: &mut Json, visit: &mut dyn FnMut(Naming, &mut Json)) {
    let variables = layer_variables(spelled);
    let Json::Object(rule) = spelled else {
        return;
    };
    for head in HEADS {
        if let Some(concept) = rule.get_mut(head) {
            concept_layers(concept, &mut BTreeSet::new(), visit);
        }
    }
    for list in PREMISES {
        let Some(Json::Array(premises)) = rule.get_mut(list) else {
            continue;
        };
        for premise in premises {
            premise_layers(premise, &variables, visit);
        }
    }
}

/// The name of the layer `term` holds: an entity, bare or under its
/// type's name.
pub(crate) fn layer_named(term: &Json) -> Option<Entity> {
    let name = match term {
        Json::String(name) => name,
        Json::Object(tagged) if tagged.len() == 1 => tagged.get("entity:")?.as_str()?,
        _ => return None,
    };
    name.parse().ok()
}

/// The text of the constant `term` holds as `naming` reads it, to
/// rewrite: an entity's name, or a prefix's text, bare or under its
/// type's name.
pub(crate) fn named_mut(naming: Naming, term: &mut Json) -> Option<&mut String> {
    let tag = match naming {
        Naming::Layer => "entity:",
        Naming::Prefix => "text:",
    };
    match term {
        Json::String(name) => Some(name),
        Json::Object(tagged) if tagged.len() == 1 => match tagged.get_mut(tag)? {
            Json::String(name) => Some(name),
            _ => None,
        },
        _ => None,
    }
}

/// The variable `term` is, by name.
fn variable(term: &Json) -> Option<&str> {
    term.get("?")?.get("name")?.as_str()
}

/// Whether `term` is a constant: neither a variable nor a blank.
fn constant(term: &Json) -> bool {
    term.get("?").is_none()
}

/// The kind of premise `premise` is, by what its `assert` holds.
enum Kind<'a> {
    /// A read of one relation's claims: `assert` holds `the`.
    Attribute,
    /// A read of a concept: `assert` holds `with`.
    Concept,
    /// A constraint, a formula or a resolver, by name.
    Named(&'a str),
}

fn kind(premise: &Json) -> Option<Kind<'_>> {
    match premise.get("assert")? {
        Json::Object(head) if head.contains_key("the") => Some(Kind::Attribute),
        Json::Object(_) => Some(Kind::Concept),
        Json::String(name) => Some(Kind::Named(name)),
        _ => None,
    }
}

/// The layer variables `spelled` names: see the [module](self).
fn layer_variables(spelled: &mut Json) -> BTreeSet<String> {
    let mut variables = BTreeSet::new();
    let Json::Object(rule) = spelled else {
        return variables;
    };
    for head in HEADS {
        if let Some(concept) = rule.get_mut(head) {
            concept_layers(concept, &mut variables, &mut |_, _| {});
        }
    }
    let mut premises: Vec<&mut Json> = rule
        .iter_mut()
        .filter(|(list, _)| PREMISES.contains(&list.as_str()))
        .filter_map(|(_, premises)| premises.as_array_mut())
        .flatten()
        .collect();
    for premise in premises.iter_mut() {
        match kind(premise) {
            Some(Kind::Attribute) => {
                if let Some(name) = premise.pointer("/where/in").and_then(variable) {
                    variables.insert(name.to_owned());
                }
            }
            Some(Kind::Concept) => {
                for parameter in concept_premise_bindings(premise) {
                    if let Some(name) = premise
                        .get("where")
                        .and_then(|terms| terms.get(&parameter))
                        .and_then(variable)
                    {
                        variables.insert(name.to_owned());
                    }
                }
                if let Some(concept) = premise.get_mut("assert") {
                    conformed_variables(concept, &mut variables);
                }
            }
            _ => {}
        }
    }
    // An equality or a `coalesce` setting a variable from a layer
    // variable makes it one, until no more are.
    loop {
        let before = variables.len();
        for premise in premises.iter_mut() {
            let Some(Kind::Named(name)) = kind(premise) else {
                continue;
            };
            let name = name.to_owned();
            let Some(Json::Object(terms)) = premise.get_mut("where") else {
                continue;
            };
            match name.as_str() {
                "==" => equated(terms, &mut |this, is| {
                    let (Some(this), Some(is)) = (variable(this), variable(is)) else {
                        return;
                    };
                    if variables.contains(this) || variables.contains(is) {
                        variables.insert(this.to_owned());
                        variables.insert(is.to_owned());
                    }
                }),
                "coalesce"
                    if terms
                        .get("is")
                        .and_then(variable)
                        .is_some_and(|is| variables.contains(is)) =>
                {
                    for from in ["source", "fallback"] {
                        if let Some(name) = terms.get(from).and_then(variable) {
                            variables.insert(name.to_owned());
                        }
                    }
                }
                _ => {}
            }
        }
        if variables.len() == before {
            return variables;
        }
    }
}

/// Visit every constant `in` of `concept`'s fields, and of the fields of
/// each concept one conforms to, and collect each variable one names.
fn concept_layers(
    concept: &mut Json,
    variables: &mut BTreeSet<String>,
    visit: &mut dyn FnMut(Naming, &mut Json),
) {
    let Some(Json::Object(fields)) = concept.get_mut("with") else {
        return;
    };
    for field in fields.values_mut() {
        if let Some(layer) = field.get_mut("in") {
            match variable(layer) {
                Some(name) => {
                    variables.insert(name.to_owned());
                }
                None if constant(layer) => visit(Naming::Layer, layer),
                None => {}
            }
        }
        if let Some(target) = field.get_mut("conforms") {
            concept_layers(target, variables, visit);
        }
    }
}

/// The layer variables of the concepts `concept`'s fields conform to,
/// which no `where` binds.
fn conformed_variables(concept: &mut Json, variables: &mut BTreeSet<String>) {
    let Some(Json::Object(fields)) = concept.get_mut("with") else {
        return;
    };
    for field in fields.values_mut() {
        if let Some(target) = field.get_mut("conforms") {
            concept_layers(target, variables, &mut |_, _| {});
        }
    }
}

/// The parameters of a concept premise its `where` binds a layer by: the
/// variable each of its concept's fields names as its `in`.
fn concept_premise_bindings(premise: &Json) -> Vec<String> {
    let Some(Json::Object(fields)) = premise.pointer("/assert/with") else {
        return Vec::new();
    };
    fields
        .values()
        .filter_map(|field| variable(field.get("in")?))
        .map(str::to_owned)
        .collect()
}

/// Visit every constant `premise` names a layer with: see the
/// [module](self).
fn premise_layers(
    premise: &mut Json,
    variables: &BTreeSet<String>,
    visit: &mut dyn FnMut(Naming, &mut Json),
) {
    let is_layer = |term: &Json| variable(term).is_some_and(|name| variables.contains(name));
    match kind(premise) {
        Some(Kind::Attribute) => {
            if let Some(layer) = premise.pointer_mut("/where/in")
                && constant(layer)
            {
                visit(Naming::Layer, layer);
            }
        }
        Some(Kind::Concept) => {
            let bound = concept_premise_bindings(premise);
            if let Some(concept) = premise.get_mut("assert") {
                concept_layers(concept, &mut BTreeSet::new(), visit);
            }
            if let Some(Json::Object(terms)) = premise.get_mut("where") {
                for parameter in bound {
                    if let Some(layer) = terms.get_mut(&parameter)
                        && constant(layer)
                    {
                        visit(Naming::Layer, layer);
                    }
                }
            }
        }
        Some(Kind::Named(name)) => {
            let name = name.to_owned();
            let Some(Json::Object(terms)) = premise.get_mut("where") else {
                return;
            };
            match name.as_str() {
                "==" => equated(terms, &mut |this, is| {
                    if is_layer(this) && constant(is) {
                        visit(Naming::Layer, is);
                    } else if is_layer(is) && constant(this) {
                        visit(Naming::Layer, this);
                    }
                }),
                "coalesce" => {
                    if terms.get("is").is_some_and(is_layer) {
                        for from in ["source", "fallback"] {
                            if let Some(term) = terms.get_mut(from)
                                && constant(term)
                            {
                                visit(Naming::Layer, term);
                            }
                        }
                    }
                }
                "starts-with" => {
                    if terms.get("of").is_some_and(is_layer)
                        && let Some(prefix) = terms.get_mut("prefix")
                        && constant(prefix)
                    {
                        visit(Naming::Prefix, prefix);
                    }
                }
                _ => {}
            }
        }
        None => {}
    }
}

/// Call `pair` with each two terms an equality's `terms` set equal: its
/// two sides, or, where both are maps or both lists, the terms at each
/// place they share, as deep as they go.
fn equated(terms: &mut Map<String, Json>, pair: &mut dyn FnMut(&mut Json, &mut Json)) {
    let (Some(mut this), Some(mut is)) = (terms.remove("this"), terms.remove("is")) else {
        return;
    };
    unify(
        shape(&mut this, Context::Parameter),
        shape(&mut is, Context::Parameter),
        pair,
    );
    terms.insert("this".into(), this);
    terms.insert("is".into(), is);
}

/// Where a term stands, which says how a map or a list in it is written.
#[derive(Clone, Copy)]
enum Context {
    /// Where a parameter stands: a term, or a pattern under `match`.
    Parameter,
    /// Inside a pattern: `{"list": ..}` or `{"map": ..}` with no `match`.
    Pattern,
    /// An item or a value of a constant map or list.
    Value,
}

/// A term taken apart as far as it is a map or a list.
enum Shape<'a> {
    Leaf(&'a mut Json),
    List(Vec<Shape<'a>>),
    Map(Vec<(Option<Value>, Shape<'a>)>),
}

/// The name a constant map or list is written under.
fn composite(object: &Map<String, Json>) -> bool {
    object.len() == 1 && object.keys().all(|key| key.starts_with("composite:"))
}

fn shape(term: &mut Json, context: Context) -> Shape<'_> {
    let descend = match &*term {
        Json::Object(object) if composite(object) => Some(Context::Value),
        Json::Object(object)
            if matches!(context, Context::Parameter)
                && object.len() == 1
                && object.contains_key("match") =>
        {
            Some(Context::Pattern)
        }
        _ => None,
    };
    match (descend, term) {
        (Some(within), Json::Object(object)) => match object.values_mut().next() {
            Some(inner) => parts(inner, within),
            None => Shape::Map(Vec::new()),
        },
        (None, term) if matches!(context, Context::Pattern) => parts(term, Context::Pattern),
        (_, term) => Shape::Leaf(term),
    }
}

/// The items or entries `body`, `{"list": [..]}` or `{"map": [[k, v],
/// ..]}`, holds, each read where `within` says; anything else a leaf.
fn parts(body: &mut Json, within: Context) -> Shape<'_> {
    let list = body.get("list").is_some_and(Json::is_array);
    let key = match (list, body.get("map").is_some_and(Json::is_array)) {
        (true, _) => "list",
        (false, true) => "map",
        (false, false) => return Shape::Leaf(body),
    };
    let Some(Json::Array(items)) = body.get_mut(key) else {
        return Shape::List(Vec::new());
    };
    if list {
        return Shape::List(items.iter_mut().map(|item| shape(item, within)).collect());
    }
    Shape::Map(
        items
            .iter_mut()
            .filter_map(|entry| match entry {
                Json::Array(pair) if pair.len() == 2 => {
                    let (key, value) = pair.split_at_mut(1);
                    let key = serde_json::from_value::<Value>(key[0].clone()).ok();
                    Some((key, shape(&mut value[0], within)))
                }
                _ => None,
            })
            .collect(),
    )
}

fn unify(this: Shape<'_>, is: Shape<'_>, pair: &mut dyn FnMut(&mut Json, &mut Json)) {
    match (this, is) {
        (Shape::Leaf(this), Shape::Leaf(is)) => pair(this, is),
        (Shape::List(these), Shape::List(those)) => {
            for (this, is) in these.into_iter().zip(those) {
                unify(this, is, pair);
            }
        }
        (Shape::Map(these), Shape::Map(those)) => {
            let mut those: Vec<_> = those.into_iter().map(Some).collect();
            for (key, this) in these {
                let Some(key) = key else { continue };
                let at = those.iter().position(|entry| {
                    entry
                        .as_ref()
                        .is_some_and(|(other, _)| other.as_ref() == Some(&key))
                });
                if let Some((_, is)) = at.and_then(|at| those[at].take()) {
                    unify(this, is, pair);
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Naming, each_layer_name, layer_named};
    use serde_json::json;

    fn named(mut spelled: serde_json::Value) -> Vec<(Naming, String)> {
        let mut seen = Vec::new();
        each_layer_name(&mut spelled, &mut |naming, term| {
            let text = match naming {
                Naming::Layer => layer_named(term).map(|layer| layer.to_string()),
                Naming::Prefix => term
                    .as_str()
                    .or_else(|| term.get("text:")?.as_str())
                    .map(str::to_owned),
            };
            seen.push((naming, text.unwrap_or_else(|| term.to_string())));
        });
        seen
    }

    fn var(name: &str) -> serde_json::Value {
        json!({ "?": { "name": name } })
    }

    /// Every place a rule's spelling names a layer by a constant is
    /// visited, in a head, a concept premise, its `where`, an attribute
    /// premise, under `when` and `unless`, an equality alone and inside
    /// a list or a map, a `coalesce` and a `starts-with` over a layer
    /// variable; a constant entity read as a value is not.
    #[dialog_common::test]
    fn it_visits_every_place_a_rule_names_a_layer() {
        let spelled = json!({
            "assert!": { "with": {
                "a": { "the": "x/a", "as": "entity:", "in": "head:" },
                "b": { "the": "x/b", "as": "entity:", "in": var("dest"),
                       "conforms": { "with": { "c": { "the": "x/c", "in": "conformed:" } } } }
            } },
            "when": [
                { "assert": { "with": {
                    "d": { "the": "x/d", "as": "entity:", "in": "concept:" },
                    "e": { "the": "x/e", "as": "entity:", "in": var("at") }
                  } },
                  "where": { "this": var("this"), "d": "value:", "at": "bound:" } },
                { "assert": { "with": { "f": { "the": "x/f", "in": var("p") } } },
                  "where": { "this": var("this"), "p": var("via") } },
                { "assert": { "the": "x/g", "cardinality": "many" },
                  "where": { "of": var("this"), "is": "value:", "in": "attribute:" } },
                { "assert": { "the": "x/h", "cardinality": "many" },
                  "where": { "of": var("this"), "is": var("v"), "in": var("read") } },
                { "assert": "==", "where": { "this": var("read"), "is": "equal:" } },
                { "assert": "==", "where": { "this": "flipped:", "is": var("via") } },
                { "assert": "==", "where": { "this": var("v"), "is": "value:" } },
                { "assert": "==", "where": { "this": var("dest"), "is": var("alias") } },
                { "assert": "==", "where": { "this": var("alias"), "is": "aliased:" } },
                { "assert": "==", "where": {
                    "this": { "match": { "list": [ var("dest"), { "map": [[ { "text:": "k" }, var("read") ]] } ] } },
                    "is": { "match": { "list": [ { "entity:": "listed:" }, { "map": [[ { "text:": "k" }, { "entity:": "mapped:" } ]] } ] } }
                } },
                { "assert": "coalesce", "where": { "source": var("o"), "fallback": "fallback:", "is": var("dest") } },
                { "assert": "starts-with", "where": { "of": var("read"), "prefix": "prefix:" } },
                { "assert": "starts-with", "where": { "of": var("v"), "prefix": "value:" } }
            ],
            "unless": [
                { "assert": { "the": "x/i", "cardinality": "many" },
                  "where": { "of": var("this"), "is": var("w"), "in": "unless:" } },
                { "assert": { "with": { "j": { "the": "x/j", "in": "negated:" } } },
                  "where": { "this": var("this") } }
            ]
        });
        let seen = named(spelled);
        let layers: Vec<&str> = seen
            .iter()
            .filter(|(naming, _)| *naming == Naming::Layer)
            .map(|(_, name)| name.as_str())
            .collect();
        let prefixes: Vec<&str> = seen
            .iter()
            .filter(|(naming, _)| *naming == Naming::Prefix)
            .map(|(_, name)| name.as_str())
            .collect();
        let mut sorted = layers.clone();
        sorted.sort_unstable();
        assert_eq!(
            sorted,
            vec![
                "aliased:",
                "attribute:",
                "bound:",
                "concept:",
                "conformed:",
                "equal:",
                "fallback:",
                "flipped:",
                "head:",
                "listed:",
                "mapped:",
                "negated:",
                "unless:",
            ],
            "{seen:?}"
        );
        assert_eq!(layers[0], "head:", "the head first: {seen:?}");
        assert_eq!(prefixes, vec!["prefix:"], "{seen:?}");
    }
}
