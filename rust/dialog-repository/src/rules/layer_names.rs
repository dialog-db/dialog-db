//! Where a rule names a layer.
//!
//! A rule names a layer by a constant entity in its spelling, the form
//! [`DeductiveRule`](dialog_query::DeductiveRule) and
//! [`InductiveRule`](dialog_query::InductiveRule) serialize to, which is
//! what a stored body holds. [`each_layer_name`] visits every such
//! constant in a spelling, which the upgrade that renames `control:`
//! rewrites. [`each_layer_named`] visits the same constants, at the same
//! [`Place`]s, in a compiled rule, which the commit that refuses a rule
//! naming a layer under no scheme and the upgrade that reports one read
//! without spelling the rule. A test runs both over the same rules, so
//! each covers the places the other does:
//!
//! - a head field's `in` (`deduce`, `assert!`, `retract!`), and the `in`
//!   of a field of the concept a field conforms to; or, for a head spelled
//!   as a set of writes (`deduce`, or `induce`'s `assert` and `retract`),
//!   each write's `in`, written as a map of fields or as a list;
//! - a concept premise's field's `in`, under `when` or `unless`, and the
//!   `in` of a field of the concept it conforms to;
//! - the term a concept premise's `where` binds a field's layer variable
//!   to;
//! - an attribute premise's `where.in`, under `when` or `unless`;
//! - a constant an equality (`==`) sets a layer variable to, on either
//!   side, alone or at one place of a map or a list the other side
//!   matches place for place;
//! - the constant `fallback` (or `source`) of a `coalesce` whose `is` is
//!   a layer variable, and the constant `is` of one whose `source` or
//!   `fallback` is;
//! - the constant input of a formula whose output can be that input as
//!   it is, when the output is a layer variable, and the constant output
//!   when the input is one: `dialog/revision-slot`'s `of` and `is` (see
//!   [`FORMULA_TIES`] and the table below).
//!
//! A layer variable is one a head field's `in`, a concept premise's
//! binding of its layer variable, or an attribute premise's `in` names,
//! and one a tie joins to one: an equality ties its two sides, a
//! `coalesce` its `is` to its `source` and to its `fallback`, and
//! `dialog/revision-slot` its `of` to its `is`, each either way. A
//! constant is a layer's name where one of these ties sets it equal to
//! a layer variable.
//!
//! A formula ties an input to an output when the output can be the
//! input's value as it is. A layer is an entity, so only an output that
//! can hold an entity, equal to an input that can hold one, can pass a
//! layer's name through. Every formula `dialog_query` registers
//! ([`FormulaQuery::registered`](dialog_query::FormulaQuery::registered)),
//! output by output (a test reads the registry and fails on a formula
//! this table does not classify):
//!
//! | formula | output | can be, as it is |
//! |---|---|---|
//! | `math/sum` | `is` | `of` (`with` 0), `with` (`of` 0) |
//! | `math/difference` | `is` | `of` (`subtract` 0, a signed or float `of`) |
//! | `math/product` | `is` | `of` (`times` 1), `times` (`of` 1) |
//! | `math/quotient` | `is` | `of` (`by` 1), `by` (`of` the square of `by`) |
//! | `math/modulo` | `is` | `of` (`of` below `by`) |
//! | `math/floor`, `math/round`, `math/truncate` | `is` | `of` (a signed integer) |
//! | `decimal/sum`, `decimal/difference`, `decimal/product`, `decimal/quotient` | `is` | as their `math/` forms |
//! | the `decimal/` formulas | `round`, `places` | nothing: optional constants |
//! | `text/concatenate` | `is` | `first` (`second` empty), `second` (`first` empty) |
//! | `text/length` | `is` | nothing: a number of a text |
//! | `text/upper-case`, `text/lower-case` | `is` | `of` (already in that case) |
//! | `text/like` | `is` | `text` (every row), `pattern` (one without wildcards) |
//! | `text/suffix` | `is` | `of` (no longer than `length`) |
//! | `text/common-suffix-length` | `is` | nothing: a number of two texts |
//! | `text/from` | `is` | `value` (a text) |
//! | `boolean/and`, `boolean/or` | `is` | `left`, `right` |
//! | `boolean/not` | `is` | nothing |
//! | `collection/member` | `is` | nothing: a member of the collection `of`, which holds no value that is itself |
//! | `collection/length` | `is` | nothing: a number of a collection |
//! | `collection/concatenate` | `is` | nothing a layer is named by: a list |
//! | `collection/whole` | `is` | nothing a layer is named by: a record |
//! | `unsigned-integer/parse`, `signed-integer/parse`, `float/parse` | `is` | nothing: a number of a text |
//! | `dialog/revision` | `this`, `branch`, `issuer`, `authority`, `edition` | nothing: each is read out of the record `of` |
//! | `dialog/revision-parent` | `this`, `parent` | nothing: each is read out of the record `of` |
//! | `dialog/revision-slot` | `is` | `of` (its first row; the second is the slot's earlier form) |
//! | `dialog/key-part`, `dialog/separator-part` | `part`, `at`, `kind`, `text` | nothing: a `part:` entity, a number, texts |
//! | `dialog/key-part`, `dialog/separator-part` | `bytes` | `of` (an empty key, or one read whole as opaque) |
//! | `dialog/position` | `is` | nothing: a position strictly between `after` and `before` |
//! | `dialog/position-parts` | `namespace`, `position` | nothing: texts of the attribute `of` |
//! | `dialog/attribute-parts` | `domain`, `name` | nothing: texts of the attribute `of` |
//! | `entity/derive` | `is` | nothing: an `id:` entity derived from `of` and `with` |
//! | `entity/from` | `is` | nothing: an `id:` entity derived from the record `of` |
//! | `layer/memory` | `is` | nothing: the entity `memory:<name>` of the text `name` |
//!
//! Of these, `dialog/revision-slot`'s `is` alone holds an entity that
//! can be an entity input, so it is the one formula tie. Every other
//! output that can be an input holds a number, a text, a boolean or
//! bytes, which names no layer.
//!
//! A `starts-with` testing a layer variable holds no layer, only text a
//! layer's name begins with. It is visited as a [`Naming::Prefix`], which
//! the upgrade renames and nothing refuses.
//!
//! An ordering comparison (`<`, `<=`, `>`, `>=`) of a layer variable
//! holds no layer either, only a bound a layer's name is ordered against.
//! It is visited as a [`Naming::Bound`], which nothing renames and
//! nothing refuses, and it ties nothing: a variable it orders a layer
//! variable against is no layer variable, so a constant an equality sets
//! that variable to is not visited either. A bound need not be a layer:
//! `?at >= m:` bounds every name from `m:` on, `memory:` among them, so a
//! name under no scheme there is not a rule naming a layer no one can
//! open, and refusing it would refuse a range for where it starts. And
//! renaming one would change what it bounds: `channel:` orders before
//! `control:`, so the names between them leave or enter its range.
//! [`each_ordering`] visits every such comparison with each constant its
//! bound can be, through the ties above too, for the upgrade to report
//! the ones that may match the loopback differently once it is named
//! `channel:`.
//!
//! What is not seen here, and so neither refused nor renamed:
//!
//! - a layer variable bound at run time: from a claim's value, from the
//!   layer a claim was read in, or from a resolver's rows, which are
//!   read from a stored node. Under no scheme such a layer reads nothing
//!   and takes no write;
//! - an entity a formula computes from a constant other than by passing
//!   it through: a `dialog/revision` field read out of a constant
//!   record, the earlier form `dialog/revision-slot` gives as its second
//!   row, or the `memory:<name>` `layer/memory` names, which is always a
//!   layer and never the earlier loopback;
//! - an equality of a layer variable with a text constant
//!   (`?at == {"text:": "session:x"}`). It compiles, and the rule
//!   installs, but a layer is an entity, so the equality holds of no
//!   layer and the rule matches nothing through it.

use std::borrow::Cow;
use std::collections::BTreeSet;

use dialog_corpus::{Composite, CompositeKind, Value};
use dialog_query::rule::AnalyzedRule;
use dialog_query::rule::write::as_fields;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, Constraint, Negation, Pattern, Premise, Proposition, Term};
use dialog_query::{DeductiveRule, InductiveRule, Write, Writes};
use serde_json::{Map, Value as Json};

/// What a constant [`each_layer_name`] visits is to the layers a rule
/// reads and writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Naming {
    /// The name of a layer: an entity.
    Layer,
    /// Text the name of a layer a `starts-with` tests begins with.
    Prefix,
    /// A bound an ordering comparison orders the name of a layer against.
    Bound,
}

/// The place in a rule a layer is named in: each kind of place
/// [`each_layer_name`] and [`each_layer_named`] visit, the one list both
/// walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Place {
    /// A head field's `in`, or that of a field of a concept one conforms
    /// to.
    Head,
    /// A concept premise's field's `in`, or that of a field of a concept
    /// one conforms to.
    ConceptField,
    /// The term a concept premise binds a field's layer variable to.
    ConceptBinding,
    /// An attribute premise's `in`.
    AttributeIn,
    /// A constant an equality sets a layer variable to.
    Equality,
    /// A constant a `coalesce` sets a layer variable to, or one it sets
    /// equal to a layer variable.
    Coalesce,
    /// A constant input of a formula whose output, a layer variable, can
    /// be that input as it is, or a constant output equal to such an
    /// input that is a layer variable ([`FORMULA_TIES`]).
    Formula,
    /// The prefix a `starts-with` tests a layer variable against.
    StartsWith,
    /// The bound an ordering comparison orders a layer variable against.
    Ordering,
}

impl Place {
    /// What the constant at this place is to the layers a rule names.
    pub(crate) fn naming(self) -> Naming {
        match self {
            Place::StartsWith => Naming::Prefix,
            Place::Ordering => Naming::Bound,
            _ => Naming::Layer,
        }
    }
}

/// The ordering comparisons, by the name a rule's spelling gives each.
const ORDERINGS: [&str; 4] = ["<", "<=", ">", ">="];

/// The formulas that tie a layer variable: by name, an input and an
/// output that can hold an entity, where the output can be the input's
/// value as it is. Every other formula's outputs either hold no entity or
/// are never an input as it is (see the table in the [module](self)).
pub(crate) const FORMULA_TIES: &[(&str, &str, &str)] = &[("dialog/revision-slot", "of", "is")];

/// The input and the output `name` ties, when it is a formula that ties.
fn formula_tie(name: &str) -> Option<(&'static str, &'static str)> {
    FORMULA_TIES
        .iter()
        .find(|(formula, _, _)| *formula == name)
        .map(|(_, input, output)| (*input, *output))
}

/// The heads a rule's spelling holds its conclusion under.
const HEADS: [&str; 3] = ["deduce", "assert!", "retract!"];

/// The head a rule's spelling holds a set of writes an induction asserts
/// and retracts under.
const INDUCE: &str = "induce";

/// The lists of writes an induction's head holds, in the order its
/// spelling writes them.
const POLARITIES: [&str; 2] = ["assert", "retract"];

/// The lists a rule's spelling holds its premises under.
const PREMISES: [&str; 2] = ["when", "unless"];

/// Call `visit` with every constant `spelled`, a rule's spelling as JSON,
/// names a layer with (see the [module](self)). A visit may rewrite the
/// constant.
pub(crate) fn each_layer_name(spelled: &mut Json, visit: &mut dyn FnMut(Place, &mut Json)) {
    let variables = layer_variables(spelled);
    let Json::Object(rule) = spelled else {
        return;
    };
    head_layers(rule, &mut BTreeSet::new(), visit);
    for list in PREMISES {
        let Some(Json::Array(premises)) = rule.get_mut(list) else {
            continue;
        };
        for premise in premises {
            premise_layers(premise, &variables, visit);
        }
    }
}

/// The text of the constant `term` holds as `naming` reads it, to
/// rewrite: an entity's name, or a prefix's text, bare or under its
/// type's name.
pub(crate) fn named_mut(naming: Naming, term: &mut Json) -> Option<&mut String> {
    let tags: &[&str] = match naming {
        Naming::Layer => &["entity:"],
        Naming::Prefix => &["text:"],
        Naming::Bound => &["entity:", "text:"],
    };
    match term {
        Json::String(name) => Some(name),
        Json::Object(tagged) if tagged.len() == 1 => {
            match tagged
                .iter_mut()
                .next()
                .filter(|(tag, _)| tags.contains(&tag.as_str()))?
            {
                (_, Json::String(name)) => Some(name),
                _ => None,
            }
        }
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
    head_layers(rule, &mut variables, &mut |_, _| {});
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
    // An equality or a `coalesce` tying a variable to a layer variable
    // makes it one, until no more are.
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
                "coalesce" => {
                    let [is, source, fallback] =
                        ["is", "source", "fallback"].map(|term| terms.get(term).and_then(variable));
                    let layer =
                        |name: Option<&str>| name.is_some_and(|name| variables.contains(name));
                    let tied: &[Option<&str>] = if layer(is) {
                        &[source, fallback]
                    } else if layer(source) || layer(fallback) {
                        &[is]
                    } else {
                        &[]
                    };
                    let tied: Vec<String> = tied
                        .iter()
                        .flatten()
                        .map(|name| (*name).to_owned())
                        .collect();
                    variables.extend(tied);
                }
                formula => {
                    let Some((input, output)) = formula_tie(formula) else {
                        continue;
                    };
                    let (Some(input), Some(output)) = (
                        terms.get(input).and_then(variable),
                        terms.get(output).and_then(variable),
                    ) else {
                        continue;
                    };
                    if variables.contains(input) || variables.contains(output) {
                        variables.insert(input.to_owned());
                        variables.insert(output.to_owned());
                    }
                }
            }
        }
        if variables.len() == before {
            return variables;
        }
    }
}

/// Visit every constant `in` of the head of `rule`, a rule's spelling,
/// and collect each variable one names: a concept's fields under
/// `deduce`, `assert!` or `retract!`, or a set of writes under `deduce`
/// or under `induce`'s `assert` and `retract`.
fn head_layers(
    rule: &mut Map<String, Json>,
    variables: &mut BTreeSet<String>,
    visit: &mut dyn FnMut(Place, &mut Json),
) {
    for head in HEADS {
        if let Some(head) = rule.get_mut(head) {
            if is_concept(head) {
                concept_layers(head, Place::Head, variables, visit);
            } else {
                writes_layers(head, variables, visit);
            }
        }
    }
    if let Some(Json::Object(induce)) = rule.get_mut(INDUCE) {
        for polarity in POLARITIES {
            if let Some(writes) = induce.get_mut(polarity) {
                writes_layers(writes, variables, visit);
            }
        }
    }
}

/// Whether `head` is spelled as a concept, `{"with": {...}}`, rather than
/// as a map of the fields a set of writes is: a concept's `with` holds
/// fields, where a field holds the attribute it writes.
fn is_concept(head: &Json) -> bool {
    matches!(head.get("with"), Some(Json::Object(with)) if !with.contains_key("the"))
}

/// Visit every constant `in` of `writes`, a set of writes spelled as a
/// map of fields or as a list, and collect each variable one names.
fn writes_layers(
    writes: &mut Json,
    variables: &mut BTreeSet<String>,
    visit: &mut dyn FnMut(Place, &mut Json),
) {
    let layers: Vec<&mut Json> = match writes {
        Json::Object(fields) => fields
            .values_mut()
            .filter_map(|field| field.get_mut("in"))
            .collect(),
        Json::Array(list) => list
            .iter_mut()
            .filter_map(|write| write.pointer_mut("/attribute/in"))
            .collect(),
        _ => Vec::new(),
    };
    for layer in layers {
        match variable(layer) {
            Some(name) => {
                variables.insert(name.to_owned());
            }
            None if constant(layer) => visit(Place::Head, layer),
            None => {}
        }
    }
}

/// Visit every constant `in` of `concept`'s fields, and of the fields of
/// each concept one conforms to, and collect each variable one names.
fn concept_layers(
    concept: &mut Json,
    place: Place,
    variables: &mut BTreeSet<String>,
    visit: &mut dyn FnMut(Place, &mut Json),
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
                None if constant(layer) => visit(place, layer),
                None => {}
            }
        }
        if let Some(target) = field.get_mut("conforms") {
            concept_layers(target, place, variables, visit);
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
            concept_layers(target, Place::ConceptField, variables, &mut |_, _| {});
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
    visit: &mut dyn FnMut(Place, &mut Json),
) {
    let is_layer = |term: &Json| variable(term).is_some_and(|name| variables.contains(name));
    match kind(premise) {
        Some(Kind::Attribute) => {
            if let Some(layer) = premise.pointer_mut("/where/in")
                && constant(layer)
            {
                visit(Place::AttributeIn, layer);
            }
        }
        Some(Kind::Concept) => {
            let bound = concept_premise_bindings(premise);
            if let Some(concept) = premise.get_mut("assert") {
                concept_layers(concept, Place::ConceptField, &mut BTreeSet::new(), visit);
            }
            if let Some(Json::Object(terms)) = premise.get_mut("where") {
                for parameter in bound {
                    if let Some(layer) = terms.get_mut(&parameter)
                        && constant(layer)
                    {
                        visit(Place::ConceptBinding, layer);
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
                        visit(Place::Equality, is);
                    } else if is_layer(is) && constant(this) {
                        visit(Place::Equality, this);
                    }
                }),
                "coalesce" => {
                    let tied: &[&str] = if terms.get("is").is_some_and(is_layer) {
                        &["source", "fallback"]
                    } else if ["source", "fallback"]
                        .iter()
                        .any(|from| terms.get(*from).is_some_and(is_layer))
                    {
                        &["is"]
                    } else {
                        &[]
                    };
                    for name in tied {
                        if let Some(term) = terms.get_mut(*name)
                            && constant(term)
                        {
                            visit(Place::Coalesce, term);
                        }
                    }
                }
                "starts-with" => {
                    if terms.get("of").is_some_and(is_layer)
                        && let Some(prefix) = terms.get_mut("prefix")
                        && constant(prefix)
                    {
                        visit(Place::StartsWith, prefix);
                    }
                }
                ordering if ORDERINGS.contains(&ordering) => {
                    let bound = if terms.get("of").is_some_and(is_layer) {
                        "with"
                    } else if terms.get("with").is_some_and(is_layer) {
                        "of"
                    } else {
                        return;
                    };
                    if let Some(term) = terms.get_mut(bound)
                        && constant(term)
                    {
                        visit(Place::Ordering, term);
                    }
                }
                formula => {
                    let Some((input, output)) = formula_tie(formula) else {
                        return;
                    };
                    for (from, to) in [(input, output), (output, input)] {
                        if terms.get(from).is_some_and(is_layer)
                            && let Some(term) = terms.get_mut(to)
                            && constant(term)
                        {
                            visit(Place::Formula, term);
                        }
                    }
                }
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
    /// Inside a pattern: `{"tuple": ..}`, `{"list": ..}` or `{"map": ..}`
    /// with no `match`.
    Pattern,
    /// An item or a value of a constant map or list.
    Value,
}

/// A term taken apart as far as it is a map or a list.
enum Shape<'a> {
    Leaf(&'a mut Json),
    /// A tuple's items, or a list's, by the key they are written under.
    Items(&'static str, Vec<Shape<'a>>),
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

/// The items or entries `body`, `{"tuple": [..]}`, `{"list": [..]}` or
/// `{"map": [[k, v], ..]}`, holds, each read where `within` says; anything else a leaf.
fn parts(body: &mut Json, within: Context) -> Shape<'_> {
    let written = |key: &&str| body.get(*key).is_some_and(Json::is_array);
    let Some(key) = ["tuple", "list", "map"].into_iter().find(written) else {
        return Shape::Leaf(body);
    };
    let Some(Json::Array(items)) = body.get_mut(key) else {
        return Shape::Map(Vec::new());
    };
    if key != "map" {
        let items = items.iter_mut().map(|item| shape(item, within)).collect();
        return Shape::Items(key, items);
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
        (Shape::Items(this, these), Shape::Items(is, those)) if this == is => {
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

/// Call `visit` with every constant a compiled rule, its `conclusion`
/// and `analysis`, names a layer with: the walk [`each_layer_name`] makes
/// over the rule's spelling, at the same [`Place`]s, over what the rule
/// holds compiled, so a commit judging a rule reads it without spelling
/// it. It walks the premises the spelling writes, the author's, `when`
/// before `unless`.
pub(crate) fn each_layer_named(
    head: Head<'_>,
    analysis: &AnalyzedRule,
    visit: &mut dyn FnMut(Place, &Value),
) {
    let premises: &[Premise] = match &analysis.authored {
        Some(authored) => &authored.premises,
        None => &analysis.premises,
    };
    let variables = compiled_variables(head, premises);
    compiled_head(head, None, visit);
    let when = premises
        .iter()
        .filter(|premise| matches!(premise, Premise::Assert(_)));
    let unless = premises
        .iter()
        .filter(|premise| matches!(premise, Premise::Unless(_)));
    for premise in when.chain(unless) {
        compiled_premise(proposition(premise), &variables, visit);
    }
}

/// What `premise` asserts or negates.
fn proposition(premise: &Premise) -> &Proposition {
    match premise {
        Premise::Assert(proposition) | Premise::Unless(Negation(proposition)) => proposition,
    }
}

/// Add `name` to `variables`, once.
fn add<'a>(variables: &mut Vec<Cow<'a, str>>, name: impl Into<Cow<'a, str>>) {
    let name = name.into();
    if !has(variables, &name) {
        variables.push(name);
    }
}

/// Whether `variables` holds `name`.
fn has(variables: &[Cow<'_, str>], name: &str) -> bool {
    variables.iter().any(|variable| variable == name)
}

/// A compiled rule's head, as its spelling writes it: the concept it
/// concludes, or the set of writes it makes.
#[derive(Clone, Copy)]
pub(crate) enum Head<'a> {
    /// A concept's fields, under `deduce`, `assert!` or `retract!`.
    Concept(&'a ConceptDescriptor),
    /// A set of writes, under `deduce` or `induce`.
    Writes(&'a Writes),
}

impl<'a> Head<'a> {
    /// The head of `rule` as it spells it: its set of writes, as its
    /// author wrote them, when it is spelled as one, else its concept.
    pub(crate) fn deductive(rule: &'a DeductiveRule) -> Self {
        match rule.writes() {
            Some(writes) if !rule.is_shaped() => Head::Writes(authored(rule.analysis(), writes)),
            _ => Head::Concept(rule.conclusion()),
        }
    }

    /// The head of `rule`, its set of writes as its author wrote them.
    pub(crate) fn inductive(rule: &'a InductiveRule) -> Self {
        Head::Writes(authored(rule.analysis(), rule.writes()))
    }
}

/// The writes `analysis` holds as its author wrote them, or `writes`.
fn authored<'a>(analysis: &'a AnalyzedRule, writes: &'a Writes) -> &'a Writes {
    analysis
        .authored
        .as_ref()
        .and_then(|authored| authored.writes.as_deref())
        .unwrap_or(writes)
}

/// Visit every constant `in` of `head`, at [`Place::Head`], in the order
/// its spelling writes them, and collect into `variables`, when given,
/// each variable one names.
fn compiled_head<'a>(
    head: Head<'a>,
    mut variables: Option<&mut Vec<Cow<'a, str>>>,
    visit: &mut dyn FnMut(Place, &Value),
) {
    match head {
        Head::Concept(concept) => compiled_concept(concept, Place::Head, variables, visit),
        Head::Writes(writes) => {
            for spelled in [&writes.assert, &writes.retract] {
                let mut list: Vec<&'a Write> = spelled.iter().collect();
                if as_fields(spelled) {
                    list.sort_by(|this, that| this.is.name().cmp(&that.is.name()));
                }
                for write in list {
                    match write.attribute.layer() {
                        Some(Term::Constant(layer)) => visit(Place::Head, layer),
                        Some(layer) => {
                            if let (Some(name), Some(variables)) =
                                (layer.name(), variables.as_deref_mut())
                            {
                                add(variables, name);
                            }
                        }
                        None => {}
                    }
                }
            }
        }
    }
}

/// Visit every constant `in` of `concept`'s fields, and of the fields of
/// each concept one conforms to, at `place`, and collect into
/// `variables`, when given, each variable one names.
fn compiled_concept<'a>(
    concept: &'a ConceptDescriptor,
    place: Place,
    mut variables: Option<&mut Vec<Cow<'a, str>>>,
    visit: &mut dyn FnMut(Place, &Value),
) {
    for (_, field) in concept.with().iter() {
        match field.descriptor().layer() {
            Some(Term::Constant(layer)) => visit(place, layer),
            Some(layer) => {
                if let (Some(name), Some(variables)) = (layer.name(), variables.as_deref_mut()) {
                    add(variables, name);
                }
            }
            None => {}
        }
        if let Some(target) = field.conforms() {
            compiled_concept(target, place, variables.as_deref_mut(), visit);
        }
    }
}

/// The layer variables of a compiled rule: see [`layer_variables`],
/// which this mirrors.
fn compiled_variables<'a>(head: Head<'a>, premises: &'a [Premise]) -> Vec<Cow<'a, str>> {
    let mut variables = Vec::new();
    compiled_head(head, Some(&mut variables), &mut |_, _| {});
    for premise in premises {
        match proposition(premise) {
            Proposition::Attribute(query) => {
                if let Some(name) = query.layer().name() {
                    add(&mut variables, name);
                }
            }
            Proposition::OptionalAttribute(query) => {
                if let Some(name) = query.query().layer().name() {
                    add(&mut variables, name);
                }
            }
            Proposition::Concept(query) => {
                for (_, field) in query.predicate.with().iter() {
                    if let Some(name) = field
                        .descriptor()
                        .layer()
                        .and_then(Term::name)
                        .and_then(|parameter| query.terms.get(parameter))
                        .and_then(Term::name)
                    {
                        add(&mut variables, name);
                    }
                    if let Some(target) = field.conforms() {
                        compiled_concept(
                            target,
                            Place::ConceptField,
                            Some(&mut variables),
                            &mut |_, _| {},
                        );
                    }
                }
            }
            _ => {}
        }
    }
    if variables.is_empty() {
        return variables;
    }
    loop {
        let before = variables.len();
        for premise in premises {
            match proposition(premise) {
                Proposition::Constraint(Constraint::Equality(equality)) => {
                    compiled_unify(part(&equality.this), part(&equality.is), &mut |this, is| {
                        let (Part::Variable(this), Part::Variable(is)) = (this, is) else {
                            return;
                        };
                        if has(&variables, this) || has(&variables, is) {
                            add(&mut variables, *this);
                            add(&mut variables, *is);
                        }
                    });
                }
                Proposition::Constraint(Constraint::Coalesce(coalesce)) => {
                    let layer =
                        |term: &Term<_>| term.name().is_some_and(|name| has(&variables, name));
                    let tied = if layer(&coalesce.is) {
                        [Some(&coalesce.source), Some(&coalesce.fallback)]
                    } else if layer(&coalesce.source) || layer(&coalesce.fallback) {
                        [Some(&coalesce.is), None]
                    } else {
                        [None, None]
                    };
                    for name in tied.into_iter().flatten().filter_map(Term::name) {
                        add(&mut variables, name);
                    }
                }
                Proposition::Formula(formula) => {
                    let Some((input, output)) = formula_tie(formula.name()) else {
                        continue;
                    };
                    let parameters = formula.parameters();
                    let (Some(input), Some(output)) = (
                        parameters.get(input).and_then(Term::name),
                        parameters.get(output).and_then(Term::name),
                    ) else {
                        continue;
                    };
                    if has(&variables, input) || has(&variables, output) {
                        let (input, output) = (input.to_owned(), output.to_owned());
                        add(&mut variables, input);
                        add(&mut variables, output);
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

/// Visit every constant `proposition` names a layer with: see
/// [`premise_layers`], which this mirrors.
fn compiled_premise(
    proposition: &Proposition,
    variables: &[Cow<'_, str>],
    visit: &mut dyn FnMut(Place, &Value),
) {
    let is_layer = |term: &Term<_>| term.name().is_some_and(|name| has(variables, name));
    match proposition {
        Proposition::Attribute(query) => {
            if let Term::Constant(layer) = query.layer() {
                visit(Place::AttributeIn, layer);
            }
        }
        Proposition::OptionalAttribute(query) => {
            if let Term::Constant(layer) = query.query().layer() {
                visit(Place::AttributeIn, layer);
            }
        }
        Proposition::Concept(query) => {
            compiled_concept(&query.predicate, Place::ConceptField, None, visit);
            for (_, field) in query.predicate.with().iter() {
                if let Some(Term::Constant(layer)) = field
                    .descriptor()
                    .layer()
                    .and_then(Term::name)
                    .and_then(|parameter| query.terms.get(parameter))
                {
                    visit(Place::ConceptBinding, layer);
                }
            }
        }
        Proposition::Constraint(Constraint::Equality(equality)) => {
            if variables.is_empty() {
                return;
            }
            compiled_unify(
                part(&equality.this),
                part(&equality.is),
                &mut |this, is| match (this, is) {
                    (Part::Variable(name), Part::Constant(layer))
                    | (Part::Constant(layer), Part::Variable(name))
                        if has(variables, name) =>
                    {
                        visit(Place::Equality, layer);
                    }
                    _ => {}
                },
            );
        }
        Proposition::Constraint(Constraint::Coalesce(coalesce)) => {
            let tied = if is_layer(&coalesce.is) {
                [Some(&coalesce.source), Some(&coalesce.fallback)]
            } else if is_layer(&coalesce.source) || is_layer(&coalesce.fallback) {
                [Some(&coalesce.is), None]
            } else {
                [None, None]
            };
            for term in tied.into_iter().flatten() {
                if let Term::Constant(layer) = term {
                    visit(Place::Coalesce, layer);
                }
            }
        }
        Proposition::Formula(formula) => {
            let Some((input, output)) = formula_tie(formula.name()) else {
                return;
            };
            let parameters = formula.parameters();
            for (from, to) in [(input, output), (output, input)] {
                if parameters.get(from).is_some_and(is_layer)
                    && let Some(Term::Constant(layer)) = parameters.get(to)
                {
                    visit(Place::Formula, layer);
                }
            }
        }
        Proposition::Constraint(Constraint::StartsWith(starts)) if is_layer(&starts.of) => {
            if let Term::Constant(prefix) = &starts.prefix {
                visit(Place::StartsWith, prefix);
            }
        }
        Proposition::Constraint(constraint) => {
            let Some((of, with)) = ordering(constraint) else {
                return;
            };
            let bound = if is_layer(of) {
                with
            } else if is_layer(with) {
                of
            } else {
                return;
            };
            if let Term::Constant(bound) = bound {
                visit(Place::Ordering, bound);
            }
        }
        _ => {}
    }
}

/// The side of an ordering comparison a layer variable is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// The comparison's `of`, ordered against its `with`.
    Of,
    /// The comparison's `with`, which its `of` is ordered against.
    With,
}

/// Call `visit` with every ordering comparison a compiled rule, its
/// `conclusion` and `analysis`, makes of a layer variable against a
/// bound that is no layer variable, under `when` or `unless`: with the
/// side the layer variable is on, and each constant the bound can be.
/// That is the bound itself, when it is a constant, or each constant a
/// tie (an equality, a `coalesce`, a formula tie: see the
/// [module](self)) sets its variable to, through other variables too.
pub(crate) fn each_ordering(
    head: Head<'_>,
    analysis: &AnalyzedRule,
    visit: &mut dyn FnMut(&Constraint, Side, &Value),
) {
    let premises: &[Premise] = match &analysis.authored {
        Some(authored) => &authored.premises,
        None => &analysis.premises,
    };
    let variables = compiled_variables(head, premises);
    let ties = Ties::of(premises);
    let layer = |term: &Term<Any>| term.name().is_some_and(|name| has(&variables, name));
    for premise in premises {
        let Proposition::Constraint(constraint) = proposition(premise) else {
            continue;
        };
        let Some((of, with)) = ordering(constraint) else {
            continue;
        };
        let (side, bound) = match (layer(of), layer(with)) {
            (true, false) => (Side::Of, with),
            (false, true) => (Side::With, of),
            _ => continue,
        };
        match bound {
            Term::Constant(bound) => visit(constraint, side, bound),
            bound => {
                for value in bound
                    .name()
                    .map(|name| ties.constants(name))
                    .unwrap_or_default()
                {
                    visit(constraint, side, &value);
                }
            }
        }
    }
}

/// Whether the ordering comparison `constraint` holds with `layer` on
/// `side` and `bound` on the other: what the comparison judges a row by.
/// False for a constraint that is no ordering comparison.
pub(crate) fn holds(constraint: &Constraint, side: Side, layer: &Value, bound: &Value) -> bool {
    let (of, with) = match side {
        Side::Of => (layer, bound),
        Side::With => (bound, layer),
    };
    match constraint {
        Constraint::LessThan(compare) => compare.holds_of(of, with),
        Constraint::AtMost(compare) => compare.holds_of(of, with),
        Constraint::GreaterThan(compare) => compare.holds_of(of, with),
        Constraint::AtLeast(compare) => compare.holds_of(of, with),
        _ => false,
    }
}

/// What the ties of a rule's premises join (see the [module](self)):
/// pairs of variables, and variables to constants.
#[derive(Default)]
struct Ties {
    joined: Vec<(String, String)>,
    set: Vec<(String, Value)>,
}

impl Ties {
    /// The ties `premises` make.
    fn of(premises: &[Premise]) -> Self {
        let mut ties = Ties::default();
        for premise in premises {
            match proposition(premise) {
                Proposition::Constraint(Constraint::Equality(equality)) => {
                    compiled_unify(part(&equality.this), part(&equality.is), &mut |this, is| {
                        ties.tie(this, is);
                    });
                }
                Proposition::Constraint(Constraint::Coalesce(coalesce)) => {
                    for from in [&coalesce.source, &coalesce.fallback] {
                        ties.tie(&term_part(&coalesce.is), &term_part(from));
                    }
                }
                Proposition::Formula(formula) => {
                    let Some((input, output)) = formula_tie(formula.name()) else {
                        continue;
                    };
                    let parameters = formula.parameters();
                    if let (Some(input), Some(output)) =
                        (parameters.get(input), parameters.get(output))
                    {
                        ties.tie(&term_part(input), &term_part(output));
                    }
                }
                _ => {}
            }
        }
        ties
    }

    /// Tie `this` to `is`, each a variable or a constant.
    fn tie(&mut self, this: &Part<'_>, is: &Part<'_>) {
        match (this, is) {
            (Part::Variable(this), Part::Variable(is)) => {
                self.joined.push(((*this).to_owned(), (*is).to_owned()));
            }
            (Part::Variable(name), Part::Constant(value))
            | (Part::Constant(value), Part::Variable(name)) => {
                self.set.push(((*name).to_owned(), value.as_ref().clone()));
            }
            _ => {}
        }
    }

    /// Every constant the ties set `name` to, through the variables
    /// they join it to too.
    fn constants(&self, name: &str) -> Vec<Value> {
        let mut reached: Vec<Cow<'_, str>> = vec![Cow::Borrowed(name)];
        loop {
            let before = reached.len();
            for (this, is) in &self.joined {
                match (has(&reached, this), has(&reached, is)) {
                    (true, false) => reached.push(Cow::Borrowed(is)),
                    (false, true) => reached.push(Cow::Borrowed(this)),
                    _ => {}
                }
            }
            if reached.len() == before {
                break;
            }
        }
        let mut constants: Vec<Value> = Vec::new();
        for (variable, value) in &self.set {
            if has(&reached, variable) && !constants.contains(value) {
                constants.push(value.clone());
            }
        }
        constants
    }
}

/// A term, as a [`Part`].
fn term_part(term: &Term<Any>) -> Part<'_> {
    match term {
        Term::Constant(value) => Part::Constant(Cow::Borrowed(value)),
        variable => variable.name().map_or(Part::Blank, Part::Variable),
    }
}

/// The two sides of `constraint`, when it is an ordering comparison.
fn ordering(constraint: &Constraint) -> Option<(&Term<Any>, &Term<Any>)> {
    match constraint {
        Constraint::LessThan(compare) => Some((&compare.of, &compare.with)),
        Constraint::AtMost(compare) => Some((&compare.of, &compare.with)),
        Constraint::GreaterThan(compare) => Some((&compare.of, &compare.with)),
        Constraint::AtLeast(compare) => Some((&compare.of, &compare.with)),
        _ => None,
    }
}

/// A side of an equality taken apart as far as it is a map or a list:
/// the compiled counterpart of [`Shape`].
enum Part<'a> {
    Variable(&'a str),
    Constant(Cow<'a, Value>),
    Blank,
    /// The items of a tuple or of a list, whichever the kind is.
    Items(CompositeKind, Vec<Part<'a>>),
    Map(Vec<(Value, Part<'a>)>),
}

fn part(pattern: &Pattern) -> Part<'_> {
    match pattern {
        Pattern::Term(term) => match term {
            Term::Constant(Value::Composite(composite)) => composite_part(composite),
            Term::Constant(value) => Part::Constant(Cow::Borrowed(value)),
            variable => variable.name().map_or(Part::Blank, Part::Variable),
        },
        Pattern::List(list) => Part::Items(list.kind(), list.items().iter().map(part).collect()),
        Pattern::Map(map) => Part::Map(
            map.entries()
                .iter()
                .map(|(key, pattern)| (key.clone(), part(pattern)))
                .collect(),
        ),
        // A set has no place a member stands at to unify by: one
        // constant where it holds no variable, and otherwise nothing a
        // tie is read from.
        Pattern::Set(_) => match pattern.as_value() {
            Some(value) => Part::Constant(Cow::Owned(value)),
            None => Part::Blank,
        },
    }
}

/// A constant map or list, taken apart.
fn composite_part(composite: &Composite) -> Part<'static> {
    let value = |value: Value| match value {
        Value::Composite(composite) => composite_part(&composite),
        value => Part::Constant(Cow::Owned(value)),
    };
    match composite.kind() {
        kind @ (CompositeKind::Tuple | CompositeKind::List) => {
            Part::Items(kind, composite.items().map(value).collect())
        }
        // A set has no place a member stands at to unify by: it is one
        // constant.
        CompositeKind::Set => Part::Constant(Cow::Owned(Value::Composite(composite.clone()))),
        CompositeKind::Map => Part::Map(
            composite
                .entries()
                .map(|(key, item)| (key, value(item)))
                .collect(),
        ),
    }
}

/// [`unify`] over compiled sides.
fn compiled_unify<'a>(this: Part<'a>, is: Part<'a>, pair: &mut dyn FnMut(&Part<'a>, &Part<'a>)) {
    match (this, is) {
        (Part::Items(this, these), Part::Items(is, those)) if this == is => {
            for (this, is) in these.into_iter().zip(those) {
                compiled_unify(this, is, pair);
            }
        }
        (Part::Map(these), Part::Map(those)) => {
            let mut those: Vec<_> = those.into_iter().map(Some).collect();
            for (key, this) in these {
                let at = those
                    .iter()
                    .position(|entry| entry.as_ref().is_some_and(|(other, _)| *other == key));
                if let Some((_, is)) = at.and_then(|at| those[at].take()) {
                    compiled_unify(this, is, pair);
                }
            }
        }
        (Part::Items(..) | Part::Map(_), _) | (_, Part::Items(..) | Part::Map(_)) => {}
        (this, is) => pair(&this, &is),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::collections::BTreeSet;

    use super::{Naming, Place, each_layer_name, each_layer_named, named_mut};
    use dialog_corpus::Value;
    use dialog_query::rule::InductiveRule;
    use serde_json::json;

    /// What [`each_layer_name`] visits in `spelled`, as text.
    fn named_by_place(mut spelled: serde_json::Value) -> Vec<(Place, String)> {
        let mut seen = Vec::new();
        each_layer_name(&mut spelled, &mut |place, term| {
            let text = named_mut(place.naming(), &mut term.clone())
                .map(|name| name.clone())
                .unwrap_or_else(|| term.to_string());
            seen.push((place, text));
        });
        seen
    }

    fn named(spelled: serde_json::Value) -> Vec<(Naming, String)> {
        named_by_place(spelled)
            .into_iter()
            .map(|(place, name)| (place.naming(), name))
            .collect()
    }

    /// What [`each_layer_named`] visits in `rule` compiled, as text.
    fn compiled_by_place(rule: &InductiveRule) -> Vec<(Place, String)> {
        let mut seen = Vec::new();
        each_layer_named(
            super::Head::inductive(rule),
            rule.analysis(),
            &mut |place, value| {
                let text = match value {
                    Value::Entity(entity) => entity.to_string(),
                    Value::String(text) => text.clone(),
                    other => format!("{other:?}"),
                };
                seen.push((place, text));
            },
        );
        seen
    }

    /// The walk over a compiled rule visits what the walk over its
    /// spelling does, at the same place, in the same order, for rules
    /// naming a layer in each place either walks: so the commit that
    /// refuses a rule and the upgrade that renames one cannot drift.
    #[dialog_common::test]
    fn it_walks_a_compiled_rule_as_its_spelling() -> anyhow::Result<()> {
        use Place::*;
        let read = |the: &str, is: serde_json::Value, layer: serde_json::Value| {
            json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": var("this"), "is": is, "in": layer }
            })
        };
        let route = json!({
            "assert": { "the": { "symbol:": "cmd.ping/route" }, "cardinality": "one", "optional": true },
            "where": { "of": var("this"), "is": var("route") }
        });
        let seen = |name: &str| json!({ "with": { name: { "the": "log/seen", "as": "Entity", "in": "head:x" } } });
        let title = |layer: serde_json::Value| json!({ "with": { "t": { "the": "doc/title", "as": "Text", "in": layer } } });
        // Each rule, and what it names where, in any order.
        let rules: Vec<(serde_json::Value, Vec<(Place, &str)>)> = vec![
            // A head, a concept premise's field, and the binding of one.
            (
                json!({
                    "assert!": seen("seen"),
                    "when": [{
                        "assert": { "with": {
                            "target": { "the": "cmd.ping/target", "as": "Entity", "in": "field:x" },
                            "origin": { "the": "cmd.ping/origin", "as": "Entity", "in": var("at") }
                        } },
                        "where": { "this": var("this"), "target": var("seen"), "origin": var("o"), "at": "bound:x" }
                    }],
                    "unless": [{
                        "assert": { "with": { "cancel": { "the": "cmd.ping/cancel", "as": "Entity", "in": "negated:x" } } },
                        "where": { "this": var("this") }
                    }]
                }),
                vec![
                    (Head, "head:x"),
                    (ConceptField, "field:x"),
                    (ConceptBinding, "bound:x"),
                    (ConceptField, "negated:x"),
                ],
            ),
            // Attribute premises under `when` and `unless`, an equality
            // on either side, through a variable a binding names, a value
            // equality left alone, and a `starts-with`.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity", "in": var("dest") } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), json!("attribute:x")),
                        read("cmd.ping/origin", var("value"), var("at")),
                        { "assert": "==", "where": { "this": var("at"), "is": "equal:x" } },
                        { "assert": "==", "where": { "this": "flipped:x", "is": var("dest") } },
                        { "assert": "==", "where": { "this": var("value"), "is": "value:x" } },
                        { "assert": "starts-with", "where": { "of": var("at"), "prefix": { "text:": "prefix:" } } },
                        { "assert": "starts-with", "where": { "of": var("value"), "prefix": { "text:": "value:" } } }
                    ],
                    "unless": [read("cmd.ping/cancel", json!({ "?": {} }), json!("unless:x"))]
                }),
                vec![
                    (AttributeIn, "attribute:x"),
                    (Equality, "equal:x"),
                    (Equality, "flipped:x"),
                    (StartsWith, "prefix:"),
                    (AttributeIn, "unless:x"),
                ],
            ),
            // An equality between a list pattern and a list of constants,
            // and a variable an equality ties to a layer variable.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), var("at")),
                        { "assert": "==", "where": { "this": var("at"), "is": var("alias") } },
                        { "assert": "==", "where": { "this": var("alias"), "is": "aliased:x" } },
                        { "assert": "==", "where": {
                            "this": { "match": { "tuple": [ var("at") ] } },
                            "is": { "match": { "tuple": [ { "entity:": "listed:x" } ] } }
                        } }
                    ]
                }),
                vec![(Equality, "aliased:x"), (Equality, "listed:x")],
            ),
            // An equality between a map pattern and a constant map.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), var("at")),
                        { "assert": "==", "where": {
                            "this": { "match": { "map": [[ { "text:": "k" }, var("at") ]] } },
                            "is": { "composite:map": { "map": [
                                [ { "text:": "k" }, { "entity:": "mapped:x" } ],
                                [ { "text:": "other" }, { "entity:": "unmatched:x" } ]
                            ] } }
                        } }
                    ]
                }),
                vec![(Equality, "mapped:x")],
            ),
            // A `coalesce` setting a layer variable.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        route.clone(),
                        { "assert": "coalesce", "where": { "source": var("route"), "fallback": "fallback:x", "is": var("at") } },
                        read("cmd.ping/target", var("seen"), var("at"))
                    ]
                }),
                vec![(Coalesce, "fallback:x")],
            ),
            // A `coalesce` setting a constant equal to a layer variable,
            // and one tying a variable to a layer variable, which an
            // equality sets.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), var("at")),
                        route.clone(),
                        { "assert": "coalesce", "where": { "source": var("at"), "fallback": "memory:", "is": "coalesced:x" } },
                        { "assert": "coalesce", "where": { "source": var("route"), "fallback": var("at"), "is": var("tied") } },
                        { "assert": "==", "where": { "this": var("tied"), "is": "tied:x" } }
                    ]
                }),
                vec![(Coalesce, "coalesced:x"), (Equality, "tied:x")],
            ),
            // A head and a concept premise whose field conforms to a
            // concept naming a layer, by a constant and by a variable a
            // binding names. A head is a set of writes, and a write does
            // not conform: the head's conformance is no part of the rule
            // it compiles to, so the layer it names is not visited.
            (
                json!({
                    "assert!": { "with": { "seen": {
                        "the": "log/seen", "as": "Entity", "in": "head:y",
                        "conforms": title(json!("head-conformed:x"))
                    } } },
                    "when": [
                        {
                            "assert": { "with": { "target": {
                                "the": "cmd.ping/target", "as": "Entity",
                                "conforms": title(json!("conformed:x"))
                            } } },
                            "where": { "this": var("this"), "target": var("seen") }
                        },
                        {
                            "assert": { "with": { "origin": {
                                "the": "cmd.ping/origin", "as": "Entity",
                                "conforms": title(var("c"))
                            } } },
                            "where": { "this": var("this"), "origin": var("o") }
                        },
                        { "assert": "==", "where": { "this": var("c"), "is": "conformed-bound:x" } }
                    ]
                }),
                vec![
                    (Head, "head:y"),
                    (ConceptField, "conformed:x"),
                    (Equality, "conformed-bound:x"),
                ],
            ),
            // Ordering comparisons, a layer variable on either side, and
            // one of a value left alone.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), var("at")),
                        { "assert": ">=", "where": { "of": var("at"), "with": "ordered:x" } },
                        { "assert": "<", "where": { "of": { "entity:": "ordered-of:x" }, "with": var("at") } },
                        { "assert": "<=", "where": { "of": var("at"), "with": { "entity:": "upto:x" } } },
                        { "assert": ">", "where": { "of": var("seen"), "with": "value:x" } }
                    ]
                }),
                vec![
                    (Ordering, "ordered:x"),
                    (Ordering, "ordered-of:x"),
                    (Ordering, "upto:x"),
                ],
            ),
            // A formula tie, a layer variable its output and its input,
            // through a variable it ties to one, and over a value left
            // alone.
            (
                json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
                    "when": [
                        read("cmd.ping/target", var("seen"), var("at")),
                        read("cmd.ping/origin", var("value"), var("slot")),
                        { "assert": "dialog/revision-slot", "where": { "of": { "entity:": "slot-of:x" }, "is": var("at") } },
                        { "assert": "dialog/revision-slot", "where": { "of": var("at"), "is": { "entity:": "slot-is:x" } } },
                        { "assert": "dialog/revision-slot", "where": { "of": var("tied"), "is": var("slot") } },
                        { "assert": "==", "where": { "this": var("tied"), "is": { "entity:": "slot-tied:x" } } },
                        { "assert": "dialog/revision-slot", "where": { "of": { "entity:": "value-of:x" }, "is": var("value") } }
                    ]
                }),
                vec![
                    (Formula, "slot-of:x"),
                    (Formula, "slot-is:x"),
                    (Equality, "slot-tied:x"),
                ],
            ),
        ];
        let mut places = BTreeSet::new();
        for (spelled, expected) in rules {
            let rule: InductiveRule = serde_json::from_value(spelled.clone())
                .map_err(|error| anyhow::anyhow!("{error}: {spelled}"))?;
            let spelling = named_by_place(serde_json::to_value(&rule)?);
            let compiled = compiled_by_place(&rule);
            assert_eq!(compiled, spelling, "{spelled}");
            let mut named: Vec<(Place, &str)> = spelling
                .iter()
                .map(|(place, name)| (*place, name.as_str()))
                .collect();
            named.sort();
            let mut expected = expected;
            expected.sort();
            assert_eq!(named, expected, "{spelled}");
            places.extend(spelling.into_iter().map(|(place, _)| place));
        }
        assert_eq!(
            places.into_iter().collect::<Vec<_>>(),
            vec![
                Head,
                ConceptField,
                ConceptBinding,
                AttributeIn,
                Equality,
                Coalesce,
                Formula,
                StartsWith,
                Ordering,
            ],
            "every place is walked"
        );
        Ok(())
    }

    fn var(name: &str) -> serde_json::Value {
        json!({ "?": { "name": name } })
    }

    /// An output, with the inputs it can be as it is.
    type Output = (&'static str, &'static [&'static str]);

    /// Every formula `dialog_query` registers, output by output, with the
    /// inputs the output can be as it is: the table in the
    /// [module](super), which this mirrors. An output listed with no
    /// input is never one.
    const VERBATIM: &[(&str, &[Output])] = &[
        ("math/sum", &[("is", &["of", "with"])]),
        ("math/difference", &[("is", &["of"])]),
        ("math/product", &[("is", &["of", "times"])]),
        ("math/quotient", &[("is", &["of", "by"])]),
        ("math/modulo", &[("is", &["of"])]),
        ("math/floor", &[("is", &["of"])]),
        ("math/round", &[("is", &["of"])]),
        ("math/truncate", &[("is", &["of"])]),
        // The exact decimal formulas (#1050), as their machine forms above.
        // `round` and `places` are optional constants, equal to no input.
        (
            "decimal/sum",
            &[("is", &["of", "with"]), ("places", &[]), ("round", &[])],
        ),
        (
            "decimal/difference",
            &[("is", &["of"]), ("places", &[]), ("round", &[])],
        ),
        (
            "decimal/product",
            &[("is", &["of", "times"]), ("places", &[]), ("round", &[])],
        ),
        (
            "decimal/quotient",
            &[("is", &["of", "by"]), ("places", &[]), ("round", &[])],
        ),
        ("text/concatenate", &[("is", &["first", "second"])]),
        ("text/length", &[("is", &[])]),
        ("text/upper-case", &[("is", &["of"])]),
        ("text/lower-case", &[("is", &["of"])]),
        ("text/like", &[("is", &["text", "pattern"])]),
        ("text/suffix", &[("is", &["of"])]),
        ("text/common-suffix-length", &[("is", &[])]),
        ("boolean/and", &[("is", &["left", "right"])]),
        ("boolean/or", &[("is", &["left", "right"])]),
        ("boolean/not", &[("is", &[])]),
        ("collection/member", &[("is", &[])]),
        ("collection/length", &[("is", &[])]),
        ("collection/concatenate", &[("is", &[])]),
        ("collection/whole", &[("is", &[])]),
        ("text/from", &[("is", &["value"])]),
        ("unsigned-integer/parse", &[("is", &[])]),
        ("signed-integer/parse", &[("is", &[])]),
        ("float/parse", &[("is", &[])]),
        (
            "dialog/revision",
            &[
                ("this", &[]),
                ("branch", &[]),
                ("issuer", &[]),
                ("authority", &[]),
                ("edition", &[]),
            ],
        ),
        ("dialog/revision-parent", &[("this", &[]), ("parent", &[])]),
        ("dialog/revision-slot", &[("is", &["of"])]),
        (
            "dialog/key-part",
            &[
                ("part", &[]),
                ("at", &[]),
                ("kind", &[]),
                ("text", &[]),
                ("bytes", &["of"]),
            ],
        ),
        (
            "dialog/separator-part",
            &[
                ("part", &[]),
                ("at", &[]),
                ("kind", &[]),
                ("text", &[]),
                ("bytes", &["of"]),
            ],
        ),
        ("dialog/position", &[("is", &[])]),
        (
            "dialog/position-parts",
            &[("namespace", &[]), ("position", &[])],
        ),
        ("dialog/attribute-parts", &[("domain", &[]), ("name", &[])]),
        ("entity/derive", &[("is", &[])]),
        ("entity/from", &[("is", &[])]),
        ("layer/memory", &[("is", &[])]),
    ];

    /// Every formula registered is classified, output by output, and the
    /// formulas the walks tie a layer variable through, [`FORMULA_TIES`],
    /// are exactly those with an output that can hold an entity and be an
    /// input that can hold one: so a formula added, or one whose cells
    /// change, fails here until it is classified and, if it passes an
    /// entity through, tied.
    ///
    /// The per-output table, which inputs each output can equal verbatim,
    /// is written by hand from each formula's code. The test checks the
    /// table covers every formula and output, and that the ties follow
    /// from it and the cells' types; it forces a decision when a formula
    /// is added, but does not prove the decision right.
    ///
    /// [`FORMULA_TIES`]: super::FORMULA_TIES
    #[dialog_common::test]
    fn it_classifies_every_registered_formula() -> anyhow::Result<()> {
        use dialog_query::{FormulaQuery, Requirement};
        let registered = FormulaQuery::registered();
        let mut names: Vec<&str> = registered.iter().map(|(name, _)| *name).collect();
        names.sort();
        let mut classified: Vec<&str> = VERBATIM.iter().map(|(name, _)| *name).collect();
        classified.sort();
        assert_eq!(names, classified, "every registered formula is classified");

        let entity = Value::Entity("memory:".parse()?);
        let holds_entity = |schema: &dialog_query::Schema, cell: &str| {
            schema
                .iter()
                .find(|(name, _)| name.as_str() == cell)
                .is_some_and(|(_, field)| {
                    field.content_type().is_none_or(|kind| kind.admits(&entity))
                })
        };
        let mut ties = Vec::new();
        for (name, schema) in &registered {
            let (_, outputs) = VERBATIM
                .iter()
                .find(|(formula, _)| formula == name)
                .expect("classified");
            let mut cells: Vec<&str> = schema
                .iter()
                .filter(|(_, field)| matches!(field.requirement(), Requirement::Optional))
                .map(|(cell, _)| cell.as_str())
                .collect();
            cells.sort();
            let mut listed: Vec<&str> = outputs.iter().map(|(output, _)| *output).collect();
            listed.sort();
            assert_eq!(cells, listed, "{name}: every output is classified");
            for (output, inputs) in outputs.iter() {
                for input in inputs.iter() {
                    let required = schema
                        .iter()
                        .find(|(cell, _)| cell.as_str() == *input)
                        .is_some_and(|(_, field)| {
                            !matches!(field.requirement(), Requirement::Optional)
                        });
                    assert!(required, "{name}: {input} is an input");
                    if holds_entity(schema, output) && holds_entity(schema, input) {
                        ties.push((*name, *input, *output));
                    }
                }
            }
        }
        assert_eq!(
            ties,
            super::FORMULA_TIES.to_vec(),
            "the formulas tied are those passing an entity through"
        );
        Ok(())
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
                    "this": { "match": { "tuple": [ var("dest"), { "map": [[ { "text:": "k" }, var("read") ]] } ] } },
                    "is": { "match": { "tuple": [ { "entity:": "listed:" }, { "map": [[ { "text:": "k" }, { "entity:": "mapped:" } ]] } ] } }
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
