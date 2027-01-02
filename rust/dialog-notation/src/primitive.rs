//! The primitive forms, typed: what an expanded rule is made of.
//!
//! Analysis leaves a `(rule …)` tree whose every head and premise
//! applies a relation or a formula. This module reads that tree into
//! the shapes Dialog-DB's own descriptors have, and refuses what is not
//! primitive.

use std::collections::BTreeSet;

use dialog_corpus::Value;

use crate::Error;
use crate::pattern::rest_of;
use crate::phase::claim::Type;
use crate::syntax::{self, Syntax};

/// The types a term may be read under: `(:text ?x)`. A number type may
/// be sized, as the engine's are: `:natural8` to `:natural128`,
/// `:integer8` to `:integer128`, each naming the engine's type,
/// `natural:8` and so on. The unsized word is the engine's unsized type,
/// `natural:`. A float is not sized ([`SIZED_FLOATS`]).
pub const TYPES: [&str; 18] = [
    "text",
    "natural",
    "integer",
    "float",
    "boolean",
    "entity",
    "bytes",
    "symbol",
    "natural8",
    "natural16",
    "natural32",
    "natural64",
    "natural128",
    "integer8",
    "integer16",
    "integer32",
    "integer64",
    "integer128",
];

/// The type a number written out is read as where no claim types it: every
/// number, each as it is stored (`dialog_query`'s `number:`). No claim is
/// written so, and no author writes it.
pub const NUMBER: &str = "number";

/// The number types that come sized.
const NUMBERS: [&str; 2] = ["natural", "integer"];

/// The words of the sized floats, which a document is refused for
/// ([`Error::SizedFloat`]): there is one float, `float`.
pub const SIZED_FLOATS: [&str; 2] = ["float32", "float64"];

/// A type word split into the type it sizes and its size: `natural8` is
/// `("natural", Some("8"))`, `text` is `("text", None)`.
pub fn sized(word: &str) -> (&str, Option<&str>) {
    NUMBERS
        .iter()
        .find_map(|base| {
            word.strip_prefix(base)
                .filter(|size| !size.is_empty())
                .map(|size| (*base, Some(size)))
        })
        .unwrap_or((word, None))
}

/// The entity naming the type `word` names: `text:`, `natural:8`.
pub fn type_uri(word: &str) -> String {
    match sized(word) {
        (base, Some(size)) => format!("{base}:{size}"),
        (base, None) => format!("{base}:"),
    }
}

/// The picks a term may be read under: `(:last ?x)`. `last` and `all`
/// say what a cardinality does, one and many; `max` and `min` are a
/// concept field's electors, which choose one of the claims a field of
/// cardinality many holds. The check refuses them over a listed type
/// ([`Error::Unranked`](crate::Error::Unranked)); a field compiled with one
/// ranks by the listing, written least first.
pub const PICKS: [&str; 4] = ["last", "all", "max", "min"];

/// The electors a concept's head may choose a field's claim by:
/// `(max ?s)`.
pub const ELECTORS: [&str; 3] = ["last", "max", "min"];

/// The cardinalities a term may be read under: `(:one ?x)`, `(:many ?x)`.
pub const CARDINALITIES: [&str; 2] = ["one", "many"];

/// The wrapper that lists the cases of a variant, least first:
/// `(:among {:of ?x :cases [:open :done]})`.
pub const AMONG: &str = "among";

/// The wrapper that says the type a read's value is of beyond a word, its
/// cases or its record, whatever its attribute says:
/// `(:only {:of ?x :cases [:open :done]})`, `(:only {:of ?x :cases {:n text}})`.
pub const ONLY: &str = "only";

/// The layer a command's claims are on: `(:channel ?x)`. A claim on it
/// holds for the tick it is asserted in and is gone after it, which is a
/// command's lifetime.
pub const CHANNEL: &str = "channel";

/// The primary, `:memory`: where a write that names no layer lands, in
/// the engine as in the notation. A write of a short form names it where
/// its claim names no layer.
pub const MEMORY: &str = "memory";

/// The schemes a layer is named under: `memory:` (the primary, and a
/// durable layer `memory:<name>`), `session:` and `channel:`. A name
/// under any other names no layer.
pub const LAYER_SCHEMES: [&str; 3] = ["memory:", "session:", "channel:"];

/// Whether `name`, an entity's text, names a layer: one of
/// [`LAYER_SCHEMES`], or a name under one of them.
pub fn is_layer(name: &str) -> bool {
    LAYER_SCHEMES.iter().any(|scheme| name.starts_with(scheme))
}

/// The wrapper of a concept's optional field: `(:optional ?x)`. A line
/// spells it `optional: true`. A read binds the field present or
/// absent, and a write may leave it out.
pub const OPTIONAL: &str = "optional";

/// The wrapper of a value on any other layer a stack declares, or on the
/// layer a variable binds: `(:in {:of ?x :at :session})`, `(:in {:of ?x :at ?l})`.
/// A line spells it `in:`.
pub const IN: &str = "in";

/// The wrapper of a read that asks whether its facts were deduced,
/// `(:deduced {:of held :is true})`: `true` reads what a rule deduced, `false`
/// what was written, a variable both, binding which each is.
pub const DEDUCED: &str = "deduced";

/// The set of the distinct values a deduction folds a write's value to.
pub const DISTINCT: &str = "distinct";

/// The type of a value that is one of several, `(variant :open :done)`, which
/// is written `#[:open :done]`.
pub const VARIANT: &str = "variant";

/// The folds a term may be: `(count ?t)`. Each makes one value of the
/// many a variable is bound to, a group at a time.
pub const FOLDS: [&str; 6] = ["count", "count-distinct", "sum", "min", "max", "avg"];

/// The fold that lists what it folds in an order, which a rule names in a
/// premise, `(?titles = (list {:of ?t :order ?at}))`; and what a stored rule
/// gathers ordered rows by, `({…} dialog/list ?rows)`.
pub const LIST: &str = "list";

/// A term: what stands where a value does.
#[derive(Clone, Debug, PartialEq)]
pub enum Term {
    /// `?name`.
    Variable(String),
    /// `_`.
    Blank,
    /// `"text"`.
    Text(String),
    /// A number as written.
    Number(String),
    /// An entity: a URI, or a label, which is the entity `name:`.
    Entity(String),
    /// A name that stands for itself, as the domain does in
    /// `(:id xyz.todo …)`.
    Symbol(String),
    /// An application of a formula, standing for its `is:` value.
    Formula(Box<Formula>),
    /// A struct, `{key value}`, a tuple, `[a b]`, or a quoted form,
    /// `'(todo ?t)`, the form as data. With no variable in it, it is a
    /// value; with one, a pattern. A quoted form holds none: its `?t` is
    /// a literal.
    Struct(Syntax),
    /// A fold, `(count ?t)`: one value made of every value its part is
    /// bound to. It stands in a field of a head that derives, and the
    /// rows are grouped by the entity and the head's other fields.
    Fold {
        /// Which fold: one of [`FOLDS`].
        apply: String,
        /// What is folded.
        of: Box<Term>,
        /// The position each value is listed at, for a `list`, or what each
        /// is ranked by, for a `max` or a `min`.
        by: Option<Box<Term>>,
        /// What the one a `max` or a `min` picks has to be ([`FITS`]).
        fits: Option<Syntax>,
    },
}

/// What a collection's key is: a name, which makes it a dictionary, or
/// a position, which makes it a sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keyed {
    /// `by: :name`.
    Name,
    /// `by: :position`.
    Position,
}

impl Keyed {
    /// The key as a line says it: `name` or `position`.
    pub fn of(word: &str) -> Option<Keyed> {
        match word {
            "name" => Some(Keyed::Name),
            "position" => Some(Keyed::Position),
            _ => None,
        }
    }
}

/// One field of a read: an attribute, the term its value stands under,
/// and the type and pick it is read under.
#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    /// The field name as written, which may name another domain's field.
    pub label: String,
    /// The attribute: `domain/name`.
    pub attribute: String,
    /// The value.
    pub term: Term,
    /// The type, when the term was written under one.
    pub kind: Option<String>,
    /// The pick, when the term was written under one.
    pub pick: Option<String>,
    /// The cardinality, `one` or `many`, when the term was written
    /// under one.
    pub cardinality: Option<String>,
    /// The cases of a variant the value is one of, least first, each the
    /// name of the entity it is: empty unless the term was written under
    /// `(:among …)`.
    pub listed: Vec<String>,
    /// The type a read's value is of beyond a word, one of some cases or a
    /// record: `None` unless the term was written under `(:only …)`.
    pub only: Option<Type>,
    /// The layer, when the term was written on one: the entity of a
    /// layer, `channel:` or `session:`, a variable, which a read binds
    /// to the layer each row is in and a write must have bound, or a
    /// blank, for a read of every layer.
    pub layer: Option<Term>,
    /// Where the field is every entry of a collection: the term its key
    /// stands under, and what a key is. Its attribute is then the
    /// collection's domain and `[symbol]` or `[position]`.
    pub key: Option<(Term, Keyed)>,
    /// Whether the field is optional: a read binds it present or absent,
    /// and a write may leave it out.
    pub optional: bool,
    /// Whether a read asks for deduced facts: `true` deduced ones only,
    /// `false` written ones only, a variable both, binding which each
    /// row is. `None` reads both. A write asks nothing.
    pub deduced: Option<Term>,
}

/// An application of a relation: one entity and the fields named.
#[derive(Clone, Debug, PartialEq)]
pub struct Read {
    /// The domain applied: for a derived attribute, the one Dialog-DB
    /// knows it by, `dialog.n.c.<hash>`.
    pub domain: String,
    /// For a derived attribute, the name it was written by,
    /// `list/count-open`.
    pub written: Option<String>,
    /// The entity.
    pub entity: Term,
    /// The fields, in the order written.
    pub fields: Vec<Field>,
}

/// An application of a formula.
#[derive(Clone, Debug, PartialEq)]
pub struct Formula {
    /// Its name: a word's, or an operator.
    pub name: String,
    /// The part before the fields.
    pub subject: Option<Term>,
    /// The fields. The empty text names the second part of `(+ ?a ?b)`.
    pub labelled: Vec<(String, Term)>,
}

impl Formula {
    /// The term under `label`.
    pub fn at(&self, label: &str) -> Option<&Term> {
        self.labelled
            .iter()
            .find_map(|(name, term)| (name == label).then_some(term))
    }
}

/// A premise of a rule.
#[derive(Clone, Debug, PartialEq)]
pub enum Premise {
    /// A read of stored or derived facts.
    Read(Read),
    /// A computation or a check.
    Formula(Formula),
}

/// A head of a rule.
#[derive(Clone, Debug, PartialEq)]
pub enum Head {
    /// No word: the relation holds while the premises do.
    Derive(Read),
    /// `assert`: the facts stay until retracted.
    Assert(Read),
    /// `retract`: the facts are taken back.
    Retract(Read),
    /// `assert` of claims on the channel, which is issuing a
    /// command: the facts hold for the next tick and for that tick only.
    /// How long a fact lasts belongs to its layer, not to the word.
    Hold(Read),
    /// `report`: the row is part of the answer.
    Report(Read),
}

impl Read {
    /// The fields the author named. A field an expansion added, under a
    /// variable of its own that no premise binds, is one the author
    /// left out, which a report does not show.
    pub fn named(&self, bound: &BTreeSet<String>) -> Vec<&Field> {
        self.fields
            .iter()
            .filter(|field| match &field.term {
                Term::Variable(name) => !crate::syntax::unwritten(name) || bound.contains(name),
                _ => true,
            })
            .collect()
    }
}

/// A primitive rule: one head, and what must and must not hold for it.
#[derive(Clone, Debug, PartialEq)]
pub struct Rule {
    /// What the rule says it is for.
    pub description: Option<String>,
    /// Whether it runs once, in its document, and is never installed:
    /// a write at the top level with premises.
    pub once: bool,
    /// Its head.
    pub head: Head,
    /// What must hold.
    pub when: Vec<Premise>,
    /// What must not.
    pub unless: Vec<Premise>,
}

/// What the reader makes of `'x`: `(quote x)`. Where a value stands, a
/// quoted form is the form as data, the value `syntax-read` gives as
/// its tree, and a variable in it is the variable, not its value.
pub const QUOTE: &str = "quote";

/// What the reader makes of a backtick before a form, `` `form ``:
/// `(quasiquote form)`. Where a value stands it is the form as data, each
/// variable in it the value it is bound to: a value to write, or a pattern a
/// value read is matched against. In a rule about syntax it is the pattern of
/// the forms it takes, or the expansion it gives (specification 001,
/// "Patterns and expansions"). No form in it is expanded where it stands.
pub const QUASIQUOTE: &str = "quasiquote";

/// What a variable of a type is after a backtick in the primitive form,
/// `([typed] (text ?x))`: `(text ?x)` there is a form. The analyzer writes it
/// and no document can, a name having no bracket in it.
pub(crate) const TYPED: &str = "[typed]";

/// The refusal for a call left in a value after expansion.
pub(crate) fn not_a_term(node: &Syntax) -> Error {
    if node.applies() == Some(VARIANT) {
        return Error::ChoiceForValue(node.to_string());
    }
    Error::Refused(format!(
        "{node} is not a term: it applies no formula, and parentheses are not data \
         without a quote: a value of several items is `[1 2 3]`, and a form as data has a \
         backtick before it, `` `(todo ?t) ``"
    ))
}

pub(crate) fn term(node: &Syntax) -> Result<Term, Error> {
    Ok(match node {
        Syntax::Variable(name) => Term::Variable(name.clone()),
        Syntax::Blank => Term::Blank,
        Syntax::Constant(Value::String(text)) => Term::Text(text.clone()),
        Syntax::Constant(Value::UnsignedInt(natural)) => Term::Number(natural.to_string()),
        Syntax::Constant(Value::SignedInt(integer)) => Term::Number(integer.to_string()),
        Syntax::Constant(Value::Float(float)) => Term::Number(format!("{float:?}")),
        // A decimal with no digits to write is one the reader makes none of.
        Syntax::Constant(value @ Value::Decimal(_)) => Term::Number(
            crate::syntax::digits(value)
                .ok_or_else(|| Error::Unsupported(format!("{node}: a number with no digits")))?,
        ),
        Syntax::Constant(Value::Boolean(truth)) => Term::Symbol(truth.to_string()),
        Syntax::Constant(Value::Entity(entity)) => Term::Entity(entity.as_str().to_string()),
        Syntax::Reference(name) => Term::Symbol(name.clone()),
        application if application.is_formula() => Term::Formula(Box::new(formula(application)?)),
        // Bytes are what a compiled view tells a missing value by, inside a
        // `coalesce`: a document has no way to write them.
        Syntax::Map(_)
        | Syntax::Tuple(_)
        | Syntax::Constant(Value::Composite(_) | Value::Bytes(_) | Value::Symbol(_)) => {
            Term::Struct(node.clone())
        }
        // `'(todo ?t)`: the form as data, a value with no variable of the
        // rule's in it.
        // `` `(todo ?t) ``: the same, with the values of its variables in it.
        quoted if matches!(quoted.applies(), Some(QUOTE | QUASIQUOTE)) => {
            Term::Struct(node.clone())
        }
        Syntax::Application(_, operand)
            if node
                .applies()
                .is_some_and(|word| FOLDS.contains(&word) || word == LIST || word == DISTINCT) =>
        {
            let apply = node.applies().unwrap_or_default();
            if apply == LIST {
                return Err(Error::Refused(list_in_place(node)));
            }
            let (items, fits) = fitted(node, &operand.items);
            let read = match (items, by_of(items)) {
                (_, Some((of, by))) if operand.terms.is_empty() && ORDERED.contains(&apply) => {
                    Some((of, Some(by)))
                }
                ([of], _) if operand.terms.is_empty() => Some((of, None)),
                _ => None,
            };
            let Some((of, by)) = read else {
                return Err(Error::Refused(format!(
                    "{node} folds one thing: `(count ?t)`, or picks one by another: `(max ?t :by \
                     ?rank)` and `(min ?t :by ?rank)`, the one of the greatest or the least"
                )));
            };
            if matches!(of, Syntax::Constant(_) | Syntax::Blank) {
                return Err(Error::Refused(format!(
                    "{node} gathers {of}, which is the same each time: `{apply}` takes what the \
                     conditions find, a variable, `({apply} ?x)`"
                )));
            }
            Term::Fold {
                apply: apply.to_string(),
                of: Box::new(term(of)?),
                by: by.map(term).transpose()?.map(Box::new),
                fits: fits.cloned(),
            }
        }
        Syntax::Application(..) => return Err(not_a_term(node)),
        other => return Err(Error::Refused(format!("{other} is not a term"))),
    })
}

/// Stands in a stored rule before what the value a `max` or a `min` picks has
/// to be, `(max ?t :by ?rank :as (text _))`. The analyzer writes it, from the
/// claim of the relation concluded.
pub(crate) const FITS: &str = "as";

/// The folds that go by something, `:by`.
const ORDERED: [&str; 2] = ["max", "min"];

/// Why `node`, a list, is refused: ordered rows are a spread, `[... {?at ?x}]`.
pub(crate) fn list_in_place(node: &Syntax) -> String {
    let operand = node.operand();
    let items = operand.map_or(&[][..], |operand| &operand.items);
    let held = |name: &str| match items {
        [Syntax::Map(entries)] => entries
            .iter()
            .find(|(key, _)| crate::phase::member(key) == Some(name))
            .map(|(_, held)| held),
        _ => None,
    };
    let (of, order) = match (items, by_of(items)) {
        (_, Some((of, order))) => (Some(of), Some(order)),
        ([Syntax::Map(entries)], _) => match entries.as_slice() {
            [(key @ Syntax::Variable(_), of)] => (Some(of), Some(key)),
            _ => (held("of"), held("order")),
        },
        _ => (items.first(), operand.and_then(|it| it.terms.get("order"))),
    };
    let said = |held: Option<&Syntax>, else_: &str| held.map_or(else_.into(), Syntax::to_string);
    format!(
        "{node} is no value: write what is listed in the order of its key, `[... {{{} {}}}]`",
        said(order, "?at"),
        said(of, "?x")
    )
}

/// `items`, of the fold `node`, without what its value has to be, and that,
/// where it is a pick that says it ([`FITS`]).
fn fitted<'a>(node: &Syntax, items: &'a [Syntax]) -> (&'a [Syntax], Option<&'a Syntax>) {
    match items {
        [said @ .., word, fits]
            if !said.is_empty()
                && word.as_label() == Some(FITS)
                && matches!(node.applies(), Some("max" | "min")) =>
        {
            (said, Some(fits))
        }
        _ => (items, None),
    }
}

/// The pick in `node` that says what its value has to be ([`FITS`]), as an
/// author does not write one.
pub(crate) fn said_to_fit(node: &Syntax) -> Option<&Syntax> {
    match node {
        Syntax::Application(operator, operand) => {
            let said = matches!(node.applies(), Some("max" | "min"))
                && (operand.terms.contains_key(FITS)
                    || operand
                        .items
                        .iter()
                        .any(|item| item.as_label() == Some(FITS)));
            if said {
                return Some(node);
            }
            said_to_fit(operator)
                .or_else(|| operand.items.iter().find_map(said_to_fit))
                .or_else(|| operand.terms.values().find_map(said_to_fit))
        }
        Syntax::Tuple(items) => items.iter().find_map(said_to_fit),
        Syntax::Map(entries) => entries.iter().find_map(|(_, held)| said_to_fit(held)),
        Syntax::Said(of, said) => said_to_fit(of).or_else(|| {
            said.iter()
                .flat_map(|said| &said.values)
                .find_map(said_to_fit)
        }),
        _ => None,
    }
}

/// What a fold holding `items` is of, and what stands after its `:by`.
fn by_of(items: &[Syntax]) -> Option<(&Syntax, &Syntax)> {
    match items {
        [of, by, position] if by.as_label() == Some("by") => Some((of, position)),
        _ => None,
    }
}

/// What the fold `node` is of and what it goes by, where it says both: `(max ?t
/// :by ?rank)` or `(min ?t :by ?rank)`.
pub(crate) fn listed(node: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let operand = node
        .operand()
        .filter(|_| node.applies().is_some_and(|word| ORDERED.contains(&word)))?;
    by_of(fitted(node, &operand.items).0).filter(|_| operand.terms.is_empty())
}

/// What the fold `node` picks one of, where it is `(max ?t)`, `(max ?t :by
/// ?rank)`, or a `min` of either: the fold's value is one of the values of
/// ?t.
pub(crate) fn picked(node: &Syntax) -> Option<&Syntax> {
    let operand = node
        .operand()
        .filter(|_| matches!(node.applies(), Some("max" | "min")))?;
    match fitted(node, &operand.items).0 {
        [of] if operand.terms.is_empty() => Some(of),
        _ => listed(node).map(|(of, _)| of),
    }
}

fn formula(node: &Syntax) -> Result<Formula, Error> {
    let (Syntax::Application(operator, operand), true) = (node, node.is_formula()) else {
        return Err(Error::Refused(format!("{node} applies no formula")));
    };
    let name = match (operator.as_label(), &**operator) {
        (Some(name), _) => name.to_string(),
        (None, Syntax::Reference(name)) => name.clone(),
        _ => return Err(Error::Refused(format!("{node} applies no formula"))),
    };
    let subject = match operand.items.as_slice() {
        [] => None,
        [subject] => Some(term(subject)?),
        _ => {
            return Err(Error::Refused(format!(
                "{node} has more than one part beside its fields"
            )));
        }
    };
    let labelled = operand
        .terms
        .iter()
        .map(|(label, part)| Ok((label.clone(), term(part)?)))
        .collect::<Result<_, Error>>()?;
    Ok(Formula {
        name,
        subject,
        labelled,
    })
}

/// A field's term, with the type, pick, cardinality and layer it was
/// written under taken off: `(:channel (:one (:text ?x)))` is `?x`,
/// text, cardinality one, on the channel.
/// What a field's value is written under, taken off it: its type, its
/// pick, its cardinality, a variant's cases, its layer, and the key
/// where it is every entry of a collection; and the value under them.
pub(crate) struct Wrapped<'a> {
    /// The type, by name, and as written.
    pub kind: Option<(String, Syntax)>,
    pub pick: Option<String>,
    pub cardinality: Option<String>,
    /// The cases of a variant, by name, and as written.
    pub listed: Vec<String>,
    pub cases: Option<Syntax>,
    /// The type a read's value is of beyond a word.
    pub only: Option<Type>,
    pub layer: Option<Term>,
    /// The key's term and what a key is, by name and as read.
    pub key: Option<(&'a Syntax, String, Keyed)>,
    /// Whether the value is written under `(:optional …)`.
    pub optional: bool,
    /// What the read asks of `deduced`, `(:deduced {:of … :is true})`.
    pub deduced: Option<&'a Syntax>,
    /// The value under every wrapper.
    pub inner: &'a Syntax,
}

/// The wrappers of a field's value taken off it, as the primitive forms read
/// them: `(:entry …)` outermost, then any of a type, a pick, a
/// cardinality, `(:among …)`, `(:optional …)` and a layer, each once
/// at most.
pub(crate) fn wrapped(mut node: &Syntax) -> Result<Wrapped<'_>, Error> {
    let mut wrapped = Wrapped {
        kind: None,
        pick: None,
        cardinality: None,
        listed: Vec::new(),
        cases: None,
        only: None,
        layer: None,
        key: None,
        optional: false,
        deduced: None,
        inner: node,
    };
    // `(:entry {:of ?x :key ?p :by :position})`: every entry of a collection.
    if let Syntax::Application(operator, operand) = node
        && operator.as_label() == Some("entry")
    {
        let by = operand.terms.get("by").and_then(Syntax::as_label);
        let (Some(at), Some(by), Some(keyed), [inner]) = (
            operand.terms.get("key"),
            by,
            by.and_then(Keyed::of),
            operand.items.as_slice(),
        ) else {
            return Err(Error::Refused(format!(
                "{node} is an entry: `(:entry {{:of value :key term :by :name}})`"
            )));
        };
        wrapped.key = Some((at, by.to_string(), keyed));
        node = inner;
    }
    while let Syntax::Application(operator, operand) = node {
        if let (Some(AMONG), [inner], Some(cases @ Syntax::Tuple(listed)), 1) = (
            operator.as_label(),
            operand.items.as_slice(),
            operand.terms.get("cases"),
            operand.terms.len(),
        ) {
            if wrapped.cases.is_some() {
                return Err(Error::Refused(format!(
                    "{node} is written under two variants: a value has one"
                )));
            }
            wrapped.listed = listed
                .iter()
                .map(|case| {
                    case.as_label().map(str::to_string).ok_or_else(|| {
                        Error::Refused(format!("{case} is not a case: a case is a keyword"))
                    })
                })
                .collect::<Result<_, Error>>()?;
            wrapped.cases = Some(cases.clone());
            node = inner;
            continue;
        }
        if let (Some(ONLY), [inner], Some(said), 1) = (
            operator.as_label(),
            operand.items.as_slice(),
            operand.terms.get("cases"),
            operand.terms.len(),
        ) {
            wrapped.only = Some(Type::of_cell(said)?);
            node = inner;
            continue;
        }
        if let (Some(DEDUCED), [inner], Some(asked), 1) = (
            operator.as_label(),
            operand.items.as_slice(),
            operand.terms.get("is"),
            operand.terms.len(),
        ) {
            if wrapped.deduced.is_some() {
                return Err(Error::Refused(format!(
                    "{node} asks `deduced` twice: a read asks it once"
                )));
            }
            wrapped.deduced = Some(asked);
            node = inner;
            continue;
        }
        if let (Some(IN), [inner], Some(at), 1) = (
            operator.as_label(),
            operand.items.as_slice(),
            operand.terms.get("at"),
            operand.terms.len(),
        ) {
            if wrapped.layer.is_some() {
                return Err(Error::Refused(format!(
                    "{node} is written under two layers: a value has one"
                )));
            }
            wrapped.layer = Some(layer(at)?);
            node = inner;
            continue;
        }
        let (Some(word), [inner], true) = (
            operator.as_label(),
            operand.items.as_slice(),
            operand.terms.is_empty(),
        ) else {
            break;
        };
        // Each kind of wrapper once: an inner one would say otherwise
        // what the outer one said.
        let twice = |held: bool, what: &str| match held {
            true => Err(Error::Refused(format!(
                "{node} is written under two {what}s: a value has one"
            ))),
            false => Ok(()),
        };
        if TYPES.contains(&word) || word == NUMBER {
            twice(wrapped.kind.is_some(), "type")?;
            wrapped.kind = Some((word.to_string(), (**operator).clone()));
        } else if PICKS.contains(&word) {
            twice(wrapped.pick.is_some(), "pick")?;
            wrapped.pick = Some(word.to_string());
        } else if CARDINALITIES.contains(&word) {
            twice(wrapped.cardinality.is_some(), "cardinalitie")?;
            wrapped.cardinality = Some(word.to_string());
        } else if word == OPTIONAL {
            twice(wrapped.optional, "optional wrapper")?;
            wrapped.optional = true;
        } else if word == CHANNEL {
            twice(wrapped.layer.is_some(), "layer")?;
            wrapped.layer = Some(Term::Entity(format!("{CHANNEL}:")));
        } else {
            break;
        }
        node = inner;
    }
    wrapped.inner = node;
    Ok(wrapped)
}

/// The layer `at` names: a label, the entity of a layer a stack
/// declares, a variable, or `_` for every layer.
pub(crate) fn layer(at: &Syntax) -> Result<Term, Error> {
    match term(at)? {
        layer @ (Term::Entity(_) | Term::Variable(_) | Term::Blank) => Ok(layer),
        _ => Err(Error::Refused(format!(
            "{at} is not a layer: a layer is named by a keyword, `:in :session`, or a \
             variable, `:in ?layer`, and `_` is every layer"
        ))),
    }
}

/// How a layer is written after `in:`: `:session`, `?layer`.
pub(crate) fn written_layer(layer: &Term) -> String {
    match layer {
        Term::Variable(name) => format!("?{name}"),
        Term::Blank => "_".to_string(),
        Term::Entity(entity) => match entity.strip_suffix(':') {
            Some(word) if !word.contains(':') => format!(":{word}"),
            _ => entity.clone(),
        },
        other => format!("{other:?}"),
    }
}

impl Field {
    /// Whether the field's claims are on the channel, a command's.
    pub fn on_channel(&self) -> bool {
        matches!(&self.layer, Some(Term::Entity(layer)) if layer.strip_suffix(':') == Some(CHANNEL))
    }
}

fn field(domain: &str, label: &str, node: &Syntax) -> Result<Field, Error> {
    let wrapped = wrapped(node)?;
    let written = label;
    let label = label.split_once(AGAIN).map_or(label, |(label, _)| label);
    Ok(Field {
        label: written.to_string(),
        // A field name with a `/` names another relation's field, as the
        // notation joins reads of one entity: that relation's domain, a
        // derived attribute's as Dialog-DB knows it.
        attribute: match label.rsplit_once('/') {
            Some((relation, name)) => match syntax::derived_parts(relation) {
                Some((concept, field)) => format!("{}/{name}", syntax::derived(concept, field)?),
                None => label.to_string(),
            },
            None => format!("{domain}/{label}"),
        },
        term: term(wrapped.inner)?,
        kind: wrapped.kind.map(|(kind, _)| kind),
        pick: wrapped.pick,
        cardinality: wrapped.cardinality,
        listed: wrapped.listed,
        only: wrapped.only,
        deduced: wrapped.deduced.map(term).transpose()?,
        layer: wrapped.layer,
        key: wrapped
            .key
            .map(|(at, _, keyed)| Ok::<_, Error>((term(at)?, keyed)))
            .transpose()?,
        optional: wrapped.optional,
    })
}

/// What stands between a field's name and which one it is, `xyz.m/a#2`,
/// where one read names an attribute more than once
/// ([`crate::phase::compile::one_read`]). No attribute's name holds it.
pub(crate) const AGAIN: char = '#';

pub(crate) fn read(node: &Syntax) -> Result<Read, Error> {
    let (Some(domain), Some(operand), true) = (node.applies(), node.operand(), node.is_read())
    else {
        // A line of no domain, `memo/note` with no concept `memo/note`
        // declared, comes here as `(memo {:of ?t :note …})`: it is said as it
        // was written.
        if let (Some(domain), Some(operand)) = (node.applies(), node.operand())
            && syntax::named(domain) == syntax::Named::Declarable
            && !domain.contains('/')
            && let Some(label) = operand.terms.keys().next()
        {
            return Err(Error::Refused(format!(
                "`{domain}/{label}` names no attribute of a domain, which holds a `.`, `{}`, and \
                 no derived attribute `{domain}/{label}` is declared above what reads \
                 it",
                syntax::stored(&format!("{domain}/{label}"))
            )));
        }
        return Err(Error::Refused(format!("{node} applies no relation")));
    };
    // A trailing `...` says the other fields are left out on purpose. A
    // relation has no list of its fields, so it reads the same with it
    // and without.
    let items = match operand.items.as_slice() {
        [items @ .., last] if rest_of(last) == Some(&Syntax::Blank) => items,
        items => items,
    };
    let entity = match items {
        [entity] => term(entity)?,
        _ => {
            return Err(Error::Refused(format!(
                "{node} needs its entity, and no other part beside its fields"
            )));
        }
    };
    // A derived attribute is named by what was written, and Dialog-DB
    // knows it by the hash of that, made here.
    let (domain, written) = match syntax::derived_parts(domain) {
        Some((concept, field)) => (
            syntax::derived(concept, field)?,
            Some(format!("{concept}/{field}")),
        ),
        None => (domain.to_string(), None),
    };
    let domain = domain.as_str();
    let fields = operand
        .terms
        .iter()
        .map(|(label, part)| field(domain, label, part))
        .collect::<Result<Vec<_>, _>>()?;
    if fields.is_empty() {
        return Err(Error::Refused(format!("{node} names no field")));
    }
    // A derived attribute is what rules conclude, on the default layer:
    // a command is a concept of its own.
    // `in:` names a layer wherever it is written, on a derived attribute
    // as anywhere else: it is no field of one.
    let named_in = operand.terms.get("in").map(ToString::to_string);
    if let Some(written) = &written
        && let Some(layer) = fields
            .iter()
            .find_map(|field| field.layer.as_ref().map(written_layer))
            .or(named_in)
    {
        let command = match layer == format!(":{CHANNEL}") {
            true => format!(
                "; a command is a definition of its own, its lines `:in {layer}`, \
                 `(rule ({written}-go …) (xyz.… {{:in {layer} :of …}}))`"
            ),
            false => String::new(),
        };
        return Err(Error::Refused(format!(
            "{node} has `{written}`, a derived attribute, `:in {layer}`: a derived attribute is \
             what rules conclude, on the default layer, and is read there{command}"
        )));
    }
    Ok(Read {
        domain: domain.to_string(),
        written,
        entity,
        fields,
    })
}

pub(crate) fn premise(node: &Syntax) -> Result<Premise, Error> {
    if node.is_read() {
        Ok(Premise::Read(read(node)?))
    } else if node.is_formula() {
        Ok(Premise::Formula(formula(node)?))
    } else {
        Err(Error::Refused(format!("{node} is not a primitive premise")))
    }
}

/// Whether a read's claims are a command's: every field on the
/// channel. Some on it and some not is a write the design does not say
/// the meaning of.
fn control(node: &Syntax, read: &Read) -> Result<bool, Error> {
    let on = read
        .fields
        .iter()
        .filter(|field| field.on_channel())
        .count();
    match on {
        0 => Ok(false),
        all if all == read.fields.len() => Ok(true),
        _ => Err(Error::Unsupported(format!(
            "{node} holds claims on the channel beside stored ones: what such a \
             command is, and what it keeps, is not decided"
        ))),
    }
}

fn head(node: &Syntax) -> Result<Head, Error> {
    if node.is_read() {
        // A command concluded with no word is a deduction: it holds in
        // this tick while the premises do, for other rules to read.
        let read = read(node)?;
        control(node, &read)?;
        return Ok(Head::Derive(read));
    }
    let inner = match node.operand().map(|operand| operand.items.as_slice()) {
        Some([inner]) => read(inner)?,
        _ => return Err(Error::Refused(format!("{node} is not a primitive head"))),
    };
    if matches!(node.applies(), Some("assert" | "retract")) && inner.written.is_some() {
        return Err(Error::Refused(format!(
            "{node} writes an attribute in a domain of its own, which rules conclude and nothing \
             writes: derive it with a rule, `(rule (list/count-open ?l ?n) …)`"
        )));
    }
    let command = control(node, &inner)?;
    match (node.applies(), command) {
        (Some("assert"), true) => Ok(Head::Hold(inner)),
        (Some("assert"), false) => Ok(Head::Assert(inner)),
        (Some("retract"), true) => Err(Error::Unsupported(format!(
            "{node} retracts a command: what that means is not decided, since a command \
             holds for one tick and nothing keeps it"
        ))),
        (Some("retract"), false) => Ok(Head::Retract(inner)),
        (Some("report"), _) => Ok(Head::Report(inner)),
        _ => Err(Error::Refused(format!("{node} is not a primitive head"))),
    }
}

impl Rule {
    /// Read an analyzed tree: a `(rule …)` whose every head and premise
    /// is primitive.
    pub fn parse(node: &Syntax) -> Result<Self, Error> {
        let (Some("rule"), Some(operand)) = (node.applies(), node.operand()) else {
            return Err(Error::Refused(format!("{node} is not a rule")));
        };
        let description = match operand.terms.get("description") {
            Some(Syntax::Constant(Value::String(text))) => Some(text.clone()),
            _ => None,
        };
        // The first part is the head. Every part after it is a premise,
        // and what `(unless …)` holds must not hold.
        let members = |clause: &Syntax| clause.operand().map(|operand| operand.items.clone());
        let Some((first, premises)) = operand.items.split_first() else {
            return Err(Error::Refused(format!("{node} has no head")));
        };
        let once = matches!(
            operand.terms.get("once"),
            Some(Syntax::Constant(Value::Boolean(true)))
        );
        let mut rule = Rule {
            description,
            once,
            head: head(first)?,
            when: Vec::new(),
            unless: Vec::new(),
        };
        for part in premises {
            if part.applies() == Some("unless") {
                for negated in members(part).unwrap_or_default() {
                    rule.unless.push(premise(&negated)?);
                }
            } else {
                rule.when.push(premise(part)?);
            }
        }
        Ok(rule)
    }

    /// Every variable the premises may bind.
    pub fn bound(&self) -> BTreeSet<String> {
        fn term(part: &Term, names: &mut BTreeSet<String>) {
            match part {
                Term::Variable(name) => {
                    names.insert(name.clone());
                }
                Term::Formula(inner) => formula(inner, names),
                Term::Struct(form) => {
                    let mut inside = Vec::new();
                    form.variables(&mut inside);
                    names.extend(inside);
                }
                Term::Fold { of, by, .. } => {
                    term(of, names);
                    if let Some(by) = by {
                        term(by, names);
                    }
                }
                _ => {}
            }
        }
        fn formula(formula: &Formula, names: &mut BTreeSet<String>) {
            formula
                .subject
                .iter()
                .for_each(|subject| term(subject, names));
            formula
                .labelled
                .iter()
                .for_each(|(_, part)| term(part, names));
        }
        let mut names = BTreeSet::new();
        for premise in &self.when {
            match premise {
                Premise::Read(read) => {
                    term(&read.entity, &mut names);
                    for field in &read.fields {
                        term(&field.term, &mut names);
                        if let Some((key, _)) = &field.key {
                            term(key, &mut names);
                        }
                        if let Some(layer) = &field.layer {
                            term(layer, &mut names);
                        }
                    }
                }
                Premise::Formula(inner) => formula(inner, &mut names),
            }
        }
        names
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse as forms;

    #[test]
    fn it_reads_a_rule_into_its_head_and_premises() {
        let form = forms(
            "(rule (assert (xyz.counter {:of ?c :count (:last (:natural ?next))}))
               (xyz.counter.increment {:of _ :counter (:channel ?c)})
               (xyz.counter {:of ?c :count (:last (:natural ?n))})
               (:math-sum {:of ?n :with 1 :is ?next}))",
        )
        .unwrap()
        .remove(0);
        let rule = Rule::parse(&form).unwrap();
        let Head::Assert(head) = &rule.head else {
            panic!("the head asserts");
        };
        assert_eq!(head.fields[0].attribute, "xyz.counter/count");
        assert_eq!(head.fields[0].kind.as_deref(), Some("natural"));
        assert_eq!(head.fields[0].pick.as_deref(), Some("last"));
        assert_eq!(rule.when.len(), 3);
    }

    #[test]
    fn it_reads_a_keyword_as_an_entity_and_a_field_of_another_domain_whole() {
        let form = forms("(rule (report (io.person {:of ?p :state :open :io.contact/email ?e})))")
            .unwrap()
            .remove(0);
        let rule = Rule::parse(&form).unwrap();
        let Head::Report(head) = &rule.head else {
            panic!("the head reports");
        };
        // The fields come by name, since a tree keeps no order of them.
        assert_eq!(head.fields[0].attribute, "io.contact/email");
        assert_eq!(head.fields[1].term, Term::Entity("open:".into()));
    }

    #[test]
    fn it_refuses_what_is_not_primitive() {
        let form = forms("(rule (assert (todo ?t)))").unwrap().remove(0);
        assert!(matches!(Rule::parse(&form), Err(Error::Refused(_))));
    }

    #[test]
    fn it_issues_what_an_assert_on_the_channel_says() {
        let head = |text: &str| Rule::parse(&forms(text).unwrap().remove(0)).map(|rule| rule.head);
        assert!(matches!(
            head("(rule (assert (xyz.go {:of ?c :n (:channel ?n)})) (xyz.c {:of ?c :n ?n}))"),
            Ok(Head::Hold(read)) if read.domain == "xyz.go"
        ));
        assert!(matches!(
            head("(rule (xyz.go {:of ?d :n (:channel ?n)}) (xyz.c {:of ?d :n ?n}))"),
            Ok(Head::Derive(read)) if read.entity == Term::Variable("d".into())
        ));
        assert!(matches!(
            head("(rule (assert (xyz.go {:of ?c :n ?n})) (xyz.c {:of ?c :n ?n}))"),
            Ok(Head::Assert(read)) if read.entity == Term::Variable("c".into())
        ));
        assert!(matches!(
            head("(rule (command.go.x {:of ?c :n ?n}) (xyz.c {:of ?c :n ?n}))"),
            Ok(Head::Derive(_))
        ));
    }

    /// What retracting a command means, and what a write of channel
    /// claims beside stored ones is, are not decided: both are said to
    /// be unsupported.
    #[test]
    fn it_refuses_what_is_not_decided_of_a_command() {
        let head = |text: &str| Rule::parse(&forms(text).unwrap().remove(0)).map(|rule| rule.head);
        assert!(matches!(
            head("(rule (retract (xyz.go {:of ?c :n (:channel ?n)})) (xyz.c {:of ?c :n ?n}))"),
            Err(Error::Unsupported(why)) if why.contains("retracts a command")
        ));
        for text in [
            "(rule (assert (xyz.go {:of ?c :n (:channel ?n) :m ?n})) (xyz.c {:of ?c :n ?n}))",
            "(rule (xyz.go {:of ?c :n (:channel ?n) :m ?n}) (xyz.c {:of ?c :n ?n}))",
        ] {
            assert!(
                matches!(head(text), Err(Error::Unsupported(why)) if why.contains("beside stored ones")),
                "{text}"
            );
        }
    }

    /// A fold is a term: one value made of every value its part is
    /// bound to.
    #[test]
    fn it_reads_a_fold_where_a_term_stands() {
        let form = forms(
            "(rule (dialog.n.c.listcountopen {:of ?l :is (count ?t)})
               (xyz.todo {:of ?t :list ?l}))",
        )
        .unwrap()
        .remove(0);
        let rule = Rule::parse(&form).unwrap();
        let Head::Derive(head) = &rule.head else {
            panic!("the head derives");
        };
        assert_eq!(
            head.fields[0].term,
            Term::Fold {
                apply: "count".into(),
                of: Box::new(Term::Variable("t".into())),
                by: None,
                fits: None,
            }
        );
        for unread in ["(count)", "(count ?t ?u)", "(count {:of ?t :by ?l})"] {
            let form = forms(&format!(
                "(rule (dialog.n.c.listcountopen {{:of ?l :is {unread}}}) (xyz.todo {{:of ?t :list ?l}}))"
            ))
            .unwrap()
            .remove(0);
            assert!(
                matches!(Rule::parse(&form), Err(Error::Refused(why)) if why.contains("folds one thing")),
                "{unread}"
            );
        }
    }

    /// A concept's domain is concluded only: a rule derives what is in
    /// it, and a write of it, asserted or retracted, is refused.
    #[test]
    fn it_refuses_a_write_in_a_concepts_domain() {
        let head = |text: &str| Rule::parse(&forms(text).unwrap().remove(0)).map(|rule| rule.head);
        for text in [
            "(rule (assert (dialog.n.c/list/count-open {:of list:home :is 3})))",
            "(rule (assert (dialog.n.c/list/count-open {:of ?l :is ?n})) (xyz.n {:of ?l :n ?n}))",
            "(rule (retract (dialog.n.c/list/count-open {:of ?l :is ?n})) (xyz.n {:of ?l :n ?n}))",
        ] {
            assert!(
                matches!(head(text), Err(Error::Refused(why)) if why.contains("rules conclude and nothing writes")),
                "{text}"
            );
        }
        assert!(matches!(
            head("(rule (dialog.n.c.listcountopen {:of ?l :is ?n}) (xyz.n {:of ?l :n ?n}))"),
            Ok(Head::Derive(_))
        ));
        // A domain that only starts with the word is no concept's.
        assert!(matches!(
            head("(rule (assert (concepts.x {:of ?l :is ?n})) (xyz.n {:of ?l :n ?n}))"),
            Ok(Head::Assert(_))
        ));
    }

    /// A primitive rule has one head: no head is refused.
    #[test]
    fn it_refuses_a_rule_of_no_head() {
        let none = forms("(rule)").unwrap().remove(0);
        assert!(
            matches!(Rule::parse(&none), Err(Error::Refused(why)) if why.contains("has no head"))
        );
    }

    /// A value written under two wrappers of one kind is refused, where
    /// the inner one said otherwise what the outer one said.
    #[test]
    fn it_refuses_a_value_under_two_wrappers_of_one_kind() {
        for text in [
            "(xyz.n {:of ?e :v (:text (:integer ?x))})",
            "(xyz.n {:of ?e :v (:one (:many ?x))})",
            "(xyz.n {:of ?e :v (:last (:all ?x))})",
            "(xyz.n {:of ?e :v (:channel (:channel ?x))})",
        ] {
            let tree = crate::parse(text).unwrap().remove(0);
            assert!(
                matches!(read(&tree), Err(Error::Refused(why)) if why.contains("written under two")),
                "{text}"
            );
        }
        let tree = crate::parse("(xyz.n {:of ?e :v (:one (:text ?x))})")
            .unwrap()
            .remove(0);
        assert!(read(&tree).is_ok());
    }
}
