//! The value a form is, and the form a value is.
//!
//! A form is the value of the nearest kind. A call is the list of what it
//! applies and its parts, a tuple a tuple, a struct a map, a set a set. A name
//! and a variable are symbols, spelled as they are written, and any other word
//! is the value it says:
//!
//! | written | value |
//! |---|---|
//! | `"text"`, `42`, `true`, `todo:1`, `:open` | itself |
//! | `app/greet`, `?who`, `_` | the symbol |
//! | `(app/greet ?who 1)` | the list `app/greet`, `?who`, `1` |
//! | `[1 ?x]` | the tuple |
//! | `{:a 1 ?k ?v}` | the map; the key `:a` is the text `a`, `?k` a symbol |
//! | `#{1 2}` | the set |
//! | `... ?rest` | the symbol `...` and what follows it, in a list and a tuple; the key `...` in a map; the list of the two in a set |
//! | `@name :x` | the symbol `@name` and what follows it, after the parts of its list |
//!
//! So a form with no call and no name in it is the value it is as data, and a
//! definition a branch stores holds its patterns in the same way
//! ([`dialog_query::definition`]).

use std::collections::BTreeMap;

use dialog_corpus::{Composite, CompositeDraft, CompositeError, CompositePart, Value};

use super::{Parameters, Said, Syntax, unkept, written_decimal};
use crate::pattern::{REST, called, rest, rest_of};
use crate::select::{is_empty_set, is_set};
use crate::view::shape::set_of;
use crate::{Error, data};

fn refusal(error: CompositeError) -> Error {
    Error::Refused(error.to_string())
}

fn no_form(what: &str) -> Error {
    Error::Read(format!("{what} is no form"))
}

impl Syntax {
    /// The value the form is. See the [module](self) for what each part of
    /// one is.
    ///
    /// Refused is what no value says: a key or a member written twice, a key
    /// that is a form of several parts, and a name longer than a symbol holds.
    ///
    /// The whole form is drafted and its bytes are written once, so what this
    /// costs grows with the size of the form and not with its depth.
    pub fn value(&self) -> Result<Value, Error> {
        match self.draft()? {
            CompositePart::Value(value) => Ok(value),
            CompositePart::Draft(draft) => Ok(Value::Composite(draft.build().map_err(refusal)?)),
        }
    }

    /// The value the form is, its composites not written yet.
    fn draft(&self) -> Result<CompositePart, Error> {
        Ok(match self {
            Syntax::Variable(_) | Syntax::Blank | Syntax::Reference(_) => {
                CompositePart::Value(named(self)?)
            }
            Syntax::Constant(value) => CompositePart::Value(value.clone()),
            Syntax::Application(operator, operand) => {
                CompositeDraft::list(call(operator, operand)?)
                    .map_err(refusal)?
                    .into()
            }
            Syntax::Said(form, said) => {
                let Syntax::Application(operator, operand) = &**form else {
                    return Err(Error::Refused(format!("{self} says something of no call")));
                };
                let mut parts = call(operator, operand)?;
                parts.extend(relations(said)?);
                CompositeDraft::list(parts).map_err(refusal)?.into()
            }
            Syntax::Tuple(items) => {
                let mut parts = Vec::with_capacity(items.len());
                for item in items {
                    run(&mut parts, item)?;
                }
                CompositeDraft::tuple(parts).map_err(refusal)?.into()
            }
            Syntax::Map(_) if is_empty_set(self) => {
                CompositeDraft::set(Vec::<CompositePart>::new())
                    .map_err(refusal)?
                    .into()
            }
            Syntax::Map(entries) if is_set(self) => {
                let members = entries
                    .iter()
                    .map(|(_, member)| member.draft())
                    .collect::<Result<Vec<_>, _>>()?;
                let mut told = Vec::with_capacity(members.len());
                for (member, (_, written)) in members.iter().zip(entries) {
                    told.push((alone(member.clone())?, written));
                }
                once(self, "member", told)?;
                CompositeDraft::set(members).map_err(refusal)?.into()
            }
            Syntax::Map(entries) => {
                let mut held = Vec::with_capacity(entries.len());
                let mut told = Vec::with_capacity(entries.len());
                for (written, value) in entries {
                    let key = key(written)?;
                    told.push((alone(key.clone().into())?, written));
                    held.push((key, value.draft()?));
                }
                once(self, "key", told)?;
                CompositeDraft::map(held).map_err(refusal)?.into()
            }
        })
    }
}

/// The symbol a name, a variable or a blank is.
fn named(word: &Syntax) -> Result<Value, Error> {
    let name = match word {
        Syntax::Variable(name) => format!("?{name}"),
        Syntax::Blank => "_".to_string(),
        Syntax::Reference(name) => name.clone(),
        _ => return Err(no_form(&word.to_string())),
    };
    data::symbol(&name).map_err(|_| {
        Error::Refused(unkept(&name).unwrap_or_else(|| {
            format!(
                "`{name}` is {} bytes, longer than a name in a form that is a value may be",
                name.len()
            )
        }))
    })
}

/// The key of a map `written` is: the name of a field as text, and any other
/// word as the value it is. The type of a key, `{natural entity}`, is a word.
pub(crate) fn key(written: &Syntax) -> Result<Value, Error> {
    match written {
        Syntax::Reference(name)
            if !crate::phase::is_type_word(name)
                && crate::Form::symbol(name.as_str()).field_name().is_some() =>
        {
            Ok(data::text(name.as_str()))
        }
        Syntax::Variable(_) | Syntax::Blank | Syntax::Reference(_) => named(written),
        Syntax::Constant(value) => match (written.as_label(), value) {
            (Some(name), _) => Ok(data::text(name)),
            (None, Value::Composite(_)) => Err(unkeyed(written)),
            (None, value) => Ok(value.clone()),
        },
        _ => Err(unkeyed(written)),
    }
}

fn unkeyed(written: &Syntax) -> Error {
    Error::Refused(format!(
        "{written} is not a key: a key is a field name or a value of one part"
    ))
}

/// `item` in a list or a tuple: `... form` is two of its items.
fn run(parts: &mut Vec<CompositePart>, item: &Syntax) -> Result<(), Error> {
    let mut item = item;
    while let Some(taken) = rest_of(item) {
        parts.push(data::symbol(REST)?.into());
        item = taken;
    }
    parts.push(item.draft()?);
    Ok(())
}

/// The items of the list a call is.
fn call(operator: &Syntax, operand: &Parameters) -> Result<Vec<CompositePart>, Error> {
    let items = operand.parts();
    let mut parts = Vec::with_capacity(items.len() + 1);
    run(&mut parts, operator)?;
    for item in items.iter() {
        run(&mut parts, item)?;
    }
    Ok(parts)
}

/// What is said of a form, each value after its key: the same in whatever
/// order the keys are written.
fn relations(said: &[Said]) -> Result<Vec<CompositePart>, Error> {
    let mut said: Vec<&Said> = said.iter().collect();
    said.sort_by(|one, other| one.key.cmp(&other.key));
    let mut parts = Vec::new();
    for said in said {
        let key = data::symbol(&format!("@{}", said.key))
            .map_err(|_| Error::Refused(super::long(&said.key)))?;
        for value in &said.values {
            parts.push(key.clone().into());
            run(&mut parts, value)?;
        }
    }
    Ok(parts)
}

/// The bytes `part` has on its own, by which it is told from another.
fn alone(part: CompositePart) -> Result<Vec<u8>, Error> {
    let held = CompositeDraft::tuple([part]).map_err(refusal)?;
    Ok(held.build().map_err(refusal)?.to_bytes().into_owned())
}

/// Refuses `form` where it says one of `told` twice.
fn once(form: &Syntax, what: &str, mut told: Vec<(Vec<u8>, &Syntax)>) -> Result<(), Error> {
    told.sort_by(|(one, _), (other, _)| one.cmp(other));
    match told.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        Some(pair) => Err(Error::Refused(format!(
            "{form} says the {what} {} twice",
            pair[1].1.spelled(what == "key")
        ))),
        None => Ok(()),
    }
}

impl TryFrom<&Value> for Syntax {
    type Error = Error;

    /// The form `value` is, which has that value again ([`Syntax::value`]).
    /// A value that is no form, an empty list or one that holds bytes, is
    /// refused. So is one that names a variable the notation makes, or a name
    /// under its namespace, as `Reserved`: no text can say it, and a document
    /// never holds it.
    fn try_from(value: &Value) -> Result<Self, Error> {
        let tree = form(value)?;
        match super::reserved(&tree) {
            Some((_, name)) => Err(Error::Reserved(name)),
            None => Ok(tree),
        }
    }
}

impl Syntax {
    /// The form `value` is, one a branch keeps of what the notation made: it
    /// may name a variable the notation makes, which no document may.
    #[cfg(feature = "repository")]
    pub(crate) fn of_value(value: &Value) -> Result<Syntax, Error> {
        form(value)
    }
}

/// The form `value` is.
fn form(value: &Value) -> Result<Syntax, Error> {
    Ok(match value {
        Value::Symbol(_) => word(value)?,
        Value::Bytes(_) | Value::Record(_) => {
            return Err(Error::Unsupported(
                "a form that holds bytes: the notation writes none".into(),
            ));
        }
        // The notation has no decimal spelling: a decimal reads as the float
        // that is the same number, the constant its printed text reads back
        // as, and one no float is is refused as bytes are.
        Value::Decimal(_) => match written_decimal(value) {
            Some(float) => Syntax::Constant(Value::Float(float)),
            None => {
                return Err(Error::Unsupported(
                    "a decimal constant no float is: the notation writes none".into(),
                ));
            }
        },
        Value::Composite(held) if held.is_map() => Syntax::Map(
            held.entries()
                .map(|(key, value)| {
                    let key = match &key {
                        Value::String(name) if crate::compile::label(name) => {
                            crate::phase::member_key(name)
                        }
                        key => form(key)?,
                    };
                    Ok((key, form(&value)?))
                })
                .collect::<Result<_, Error>>()?,
        ),
        Value::Composite(held) if held.is_set() => {
            let members = held.items().map(|member| form(&member));
            set_of(members.collect::<Result<Vec<_>, _>>()?.into_iter())
        }
        Value::Composite(held) => {
            let (items, said) = items(held)?;
            match held.is_list() {
                true => {
                    let mut items = items.into_iter();
                    let operator = items.next().ok_or_else(|| no_form("a list of nothing"))?;
                    // `(... form)` is the one node a run is.
                    if rest_of(&operator).is_some() && items.len() == 0 && said.is_empty() {
                        return Ok(operator);
                    }
                    let call = Syntax::Application(
                        Box::new(operator),
                        Parameters {
                            items: items.collect(),
                            terms: BTreeMap::new(),
                        },
                    );
                    // A row that is a record is the one part of its repeat,
                    // where a call's is what the call says by name.
                    let call = match crate::view::shape::spread::is_rows(&call) {
                        true => call,
                        false => called(call),
                    };
                    match said.is_empty() {
                        true => call,
                        false => Syntax::Said(Box::new(call), said),
                    }
                }
                false => Syntax::Tuple(items),
            }
        }
        value => Syntax::Constant(value.clone()),
    })
}

/// The name, the variable or the blank a symbol is.
fn word(symbol: &Value) -> Result<Syntax, Error> {
    let name = data::spelled(symbol).ok_or_else(|| no_form("a symbol of no name"))?;
    Ok(match name.strip_prefix('?') {
        Some(variable) if !variable.is_empty() => Syntax::Variable(variable.to_string()),
        _ if name == "_" => Syntax::Blank,
        _ => Syntax::Reference(name),
    })
}

/// The items of a list or a tuple as the parts of a form, and what a list
/// says of itself.
fn items(held: &Composite) -> Result<(Vec<Syntax>, Vec<Said>), Error> {
    let mut parts = Vec::with_capacity(held.len());
    let mut said: Vec<Said> = Vec::new();
    let mut items = held.items();
    while let Some(item) = items.next() {
        let mut item = item;
        let relation = data::spelled(&item)
            .filter(|_| held.is_list())
            .and_then(|name| name.strip_prefix('@').map(str::to_string));
        let mut next = || {
            items
                .next()
                .ok_or_else(|| no_form("a list that ends early"))
        };
        if relation.is_some() {
            item = next()?;
        }
        let mut dots = 0;
        while data::spelled(&item).as_deref() == Some(REST) {
            dots += 1;
            item = next()?;
        }
        let part = (0..dots).fold(form(&item)?, |part, _| rest(part));
        match relation {
            None if said.is_empty() => parts.push(part),
            None => return Err(no_form("a list with a part after what is said of it")),
            Some(key) => match said.last_mut().filter(|last| last.key == key) {
                Some(last) => last.values.push(part),
                None => said.push(Said {
                    key,
                    values: vec![part],
                }),
            },
        }
    }
    Ok((parts, said))
}
