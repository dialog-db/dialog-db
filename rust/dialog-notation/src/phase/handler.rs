//! A handler: a fact to assert when an event fires, held in markup
//! (`guide/src/definitions.md`, "What Bob wrote", and the warts, "a
//! handler is a fact inside a value").
//!
//! Written, a handler is a send, `:onchange (:grocery/toggle {:item
//! ?item})`. Resolved, it is the write that send is, its entity derived
//! in `:when` ([`super::resolve`]):
//!
//! ```clj
//! (deduce {:when #{…
//!                  (?view = [:li [:input {:onchange (:channel claim/one
//!                                                     {:the :demo.grocery/toggle
//!                                                      :of ?invocation
//!                                                      :is {:item ?item}})}]])
//!                  ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
//!          …})
//! ```
//!
//! Dialog-DB's stored body holds no fact inside a value: a pattern holds
//! terms, records and lists of patterns (`Pattern`,
//! `rust/dialog-query/src/pattern.rs:56`), and a value no fact (`Value`,
//! `rust/dialog-corpus/src/model/value.rs:45`). So a handler is kept as
//! data, the record of its resolved write, and this module is the one
//! place that says how:
//!
//! ```clj
//! {:in :channel :claim :many :the :demo.grocery/toggle :of ?invocation :is {:item ?item}}
//! ```
//!
//! `:in` the layer, `:claim` the selector's cardinality, `:the`, `:of`
//! and `:is` the fact's own. Built for a row, `:of` is the invocation's
//! entity, derived by the rule as the send derives it, and `:is` the
//! payload. [`send`] turns that record back into the send: the
//! primitive form a send as data resolves to, which compiles to the one
//! write.

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::Syntax;

use super::core::Kind;
use super::primitive::{Definition, Fact, Selector, The};
use super::{keyword, member};

/// The record `fact`, a resolved write, is kept as inside a value.
pub fn data(fact: &Fact) -> Result<Syntax, Error> {
    let The::Attribute(the) = &fact.the else {
        return Err(Error::Unsupported(format!(
            "{} as a handler: a handler writes a relation an attribute names, and an entry of \
             a keyed collection or a relation a variable names is a later step",
            fact.form()
        )));
    };
    let claim = match fact.selector {
        Selector::One => "one",
        Selector::Many => "many",
        Selector::Max | Selector::Min => {
            return Err(Error::Refused(format!(
                "{} as a handler: a write is through `claim/one` or `claim/many`",
                fact.form()
            )));
        }
    };
    Ok(Syntax::Map(vec![
        (Syntax::Reference("in".into()), fact.layer.clone()),
        (Syntax::Reference("claim".into()), keyword(claim)),
        (Syntax::Reference("the".into()), keyword(the)),
        (Syntax::Reference("of".into()), fact.of.clone()),
        (Syntax::Reference("is".into()), fact.is.clone()),
    ]))
}

/// The write `written`, a record as [`data`] keeps a handler, stands
/// for; `None` where it is none.
pub fn fact(written: &Syntax) -> Option<Fact> {
    let Syntax::Map(entries) = written else {
        return None;
    };
    let get = |name: &str| {
        entries
            .iter()
            .find_map(|(key, value)| (member(key) == Some(name)).then_some(value))
    };
    if entries.len() != 5 {
        return None;
    }
    let selector = match get("claim")?.as_label()? {
        "one" => Selector::One,
        "many" => Selector::Many,
        _ => return None,
    };
    let the = get("the")?.as_label().filter(|the| the.contains('/'))?;
    Some(Fact {
        layer: get("in")?.clone(),
        selector,
        the: The::Attribute(the.to_string()),
        of: get("of")?.clone(),
        is: get("is")?.clone(),
        deduced: None,
    })
}

/// `value` with each resolved write an attribute of markup holds, a
/// handler, kept as [`data`]: what a rule builds and Dialog-DB stores.
pub fn encoded(value: &Syntax) -> Result<Syntax, Error> {
    Ok(match value {
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(encoded).collect::<Result<_, _>>()?),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| {
                    Ok((
                        key.clone(),
                        match Fact::read(entry)? {
                            Some(fact) => data(&fact)?,
                            None => encoded(entry)?,
                        },
                    ))
                })
                .collect::<Result<_, Error>>()?,
        ),
        // What markup applies, a spread of rows or `(str …)`, holds
        // markup and values in its parts.
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items: operand
                    .items
                    .iter()
                    .map(encoded)
                    .collect::<Result<_, _>>()?,
                terms: operand.terms.clone(),
            },
        ),
        other => other.clone(),
    })
}

/// `value` as [`encoded`] was given it: each record a map's entry holds
/// that is a handler kept as [`data`] the write it stands for, as written.
/// A record of these five members compiles to the handler's data, so it is
/// shown back as the write it is.
pub fn decoded(value: &Syntax) -> Syntax {
    match value {
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(decoded).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| {
                    let entry = match fact(entry) {
                        Some(fact) => fact.form(),
                        None => decoded(entry),
                    };
                    (key.clone(), entry)
                })
                .collect(),
        ),
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items: operand.items.iter().map(decoded).collect(),
                terms: operand.terms.clone(),
            },
        ),
        other => other.clone(),
    }
}

/// Every handler `markup` holds, as built for a row, each the write it
/// stands for, in the order written.
pub fn handlers(markup: &Syntax) -> Vec<Fact> {
    let mut found = Vec::new();
    fn walk(tree: &Syntax, found: &mut Vec<Fact>) {
        match tree {
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, found)),
            Syntax::Map(entries) => {
                for (_, entry) in entries {
                    match fact(entry) {
                        Some(handler) => found.push(handler),
                        None => walk(entry, found),
                    }
                }
            }
            _ => {}
        }
    }
    walk(markup, &mut found);
    found
}

/// The send a handler built for a row is: the primitive form a send as
/// data resolves to, its entity derived from what it says, which
/// compiles to the one write.
///
/// ```clj
/// (induce {:when #{({:relation :demo.grocery/toggle :payload {:item item:1}} entity/from ?invocation)}
///          :assert #{(:channel claim/one {:the :demo.grocery/toggle :of ?invocation
///                                        :is {:item item:1}})}})
/// ```
///
/// A handler is a command, as a rule builds it: it writes into the
/// channel, through `claim/one`, a command's claim holding one value an
/// invocation, and the entity it holds is the one its attribute and
/// payload derive. One that is not, a handler changed after the rule
/// built it, to another layer, another selector, another attribute or
/// another payload, is refused as [`Error::Forged`], as a send under a
/// subject it names is.
pub fn send(handler: &Fact) -> Result<Definition, Error> {
    let The::Attribute(the) = &handler.the else {
        return Err(Error::Unsupported(format!(
            "{} as a handler: it writes no attribute",
            handler.form()
        )));
    };
    // Said as the record the author's markup holds, `{:in … :claim …
    // :the … :of … :is …}`, not as the primitive write it stands for.
    let forged = || {
        Error::Forged(
            data(handler).map_or_else(|_| handler.form().to_string(), |record| record.to_string()),
        )
    };
    if handler.layer.as_label() != Some(crate::primitive::CHANNEL)
        || handler.selector != Selector::One
    {
        return Err(forged());
    }
    let entity = Syntax::Variable("invocation".into());
    let derivation = super::claim::invocation(the, &handler.is, &entity);
    if let Syntax::Constant(Value::Entity(held)) = &handler.of {
        match super::compile::derived(&derivation)? {
            Some(derived) if &derived == held => {}
            _ => return Err(forged()),
        }
    }
    Ok(Definition {
        kind: Kind::Induce,
        when: vec![derivation],
        unless: Vec::new(),
        assert: vec![Fact {
            of: entity,
            ..handler.clone()
        }],
        retract: Vec::new(),
        keys: Vec::new(),
    })
}
