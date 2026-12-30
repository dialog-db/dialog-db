//! Trial: formulas that run either way, by which side is known. The two
//! sides are one choice group ([`Requirement`]), which the planner reads.

use super::{Bindings, Cells, FormulaCache};
use crate::corpus::{Composite, Entity, Type as ValueType};
use crate::error::{EvaluationError, TypeError};
use crate::schema::Requirement;
use crate::type_system::Type;
use crate::{Match, Parameters, Term, Value};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;

/// What RFC 3986 leaves as it is.
const ENCODED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// One part of a template.
#[derive(Debug, Clone, PartialEq)]
enum Part {
    Literal(String),
    Text,
    Entity,
    Natural,
}

/// The parts of `by`: texts as they are, keywords for what is captured. Two
/// captures need a text between them, and a text is not empty.
fn parts(by: &Value) -> Result<Vec<Part>, TypeError> {
    let refused = |reason: String| TypeError::Decimal(format!("text/template: {reason}"));
    let Value::Composite(held) = by else {
        return Err(refused("the template is a list".into()));
    };
    if !held.is_tuple() {
        return Err(refused("the template is a list".into()));
    }
    let mut parts = Vec::new();
    for item in held.items() {
        let part = match &item {
            Value::String(text) if !text.is_empty() => Part::Literal(text.clone()),
            Value::Entity(_) | Value::Symbol(_) => {
                let word = match &item {
                    Value::Entity(entity) => entity.to_string(),
                    Value::Symbol(symbol) => symbol.to_string(),
                    _ => String::new(),
                };
                match word.trim_end_matches(':').rsplit([':', '/', '.']).next() {
                    Some("text") => Part::Text,
                    Some("entity") => Part::Entity,
                    Some("natural") => Part::Natural,
                    _ => return Err(refused(format!("no type of a part: {word}"))),
                }
            }
            other => return Err(refused(format!("no part of a template: {other:?}"))),
        };
        if !matches!(part, Part::Literal(_))
            && matches!(parts.last(), Some(last) if !matches!(last, Part::Literal(_)))
        {
            return Err(refused("two parts need a text between them".into()));
        }
        parts.push(part);
    }
    Ok(parts)
}

/// The captures of `text`, each up to the first occurrence of the text after
/// it, or nothing where it does not fit.
fn read(parts: &[Part], text: &str) -> Option<Vec<Value>> {
    let mut left = text;
    let mut captures = Vec::new();
    let mut open: Option<&Part> = None;
    let mut close = |kind: &Part, piece: &str| -> Option<()> {
        captures.push(match kind {
            Part::Entity => Value::Entity(piece.parse::<Entity>().ok()?),
            Part::Natural => Value::UnsignedInt(piece.parse().ok()?),
            _ => Value::String(piece.to_string()),
        });
        Some(())
    };
    for part in parts {
        match (part, open.take()) {
            (Part::Literal(literal), None) => left = left.strip_prefix(literal.as_str())?,
            (Part::Literal(literal), Some(kind)) => {
                let (piece, after) = left.split_once(literal.as_str())?;
                close(kind, piece)?;
                left = after;
            }
            (kind, _) => open = Some(kind),
        }
    }
    match open {
        Some(kind) => close(kind, left)?,
        None if left.is_empty() => {}
        None => return None,
    }
    Some(captures)
}

/// The text of `captures`, or nothing where they are not what `parts` ask.
fn build(parts: &[Part], captures: &[Value]) -> Option<String> {
    let mut text = String::new();
    let mut captures = captures.iter();
    for part in parts {
        match part {
            Part::Literal(literal) => text.push_str(literal),
            kind => match (kind, captures.next()?) {
                (Part::Text, Value::String(piece)) => text.push_str(piece),
                (Part::Entity, Value::Entity(entity)) => text.push_str(&entity.to_string()),
                (Part::Natural, value) => {
                    text.push_str(&u128::try_from(value.clone()).ok()?.to_string())
                }
                _ => return None,
            },
        }
    }
    captures.next().is_none().then_some(text)
}

/// Whether `read` holds the captures `given`: a number is the number it is,
/// in whichever type it is held.
fn same(read: &[Value], given: &[Value]) -> bool {
    read.len() == given.len()
        && read
            .iter()
            .zip(given)
            .all(|(read, given)| read == given || read.same_number(given))
}

/// The captures of `text`, only where they build `text`.
fn apart(parts: &[Part], text: &str) -> Option<Vec<Value>> {
    read(parts, text).filter(|captures| build(parts, captures).as_deref() == Some(text))
}

/// The text of `captures`, only where it reads as `captures`.
fn together(parts: &[Part], captures: &[Value]) -> Option<String> {
    build(parts, captures)
        .filter(|text| read(parts, text).is_some_and(|read| same(&read, captures)))
}

/// `text/template`: whichever of the text and its captures is known, the other,
/// and only where going back gives what was known.
fn template(bindings: &mut Bindings) -> Result<Option<Value>, EvaluationError> {
    let by = bindings.resolve("by")?;
    let Ok(parts) = parts(&by) else {
        return Ok(None);
    };
    Ok(match bindings.resolve("of") {
        Ok(Value::String(text)) => apart(&parts, &text)
            .and_then(|captures| Composite::tuple(captures).ok())
            .map(Value::from),
        Ok(_) => None,
        Err(_) => match bindings.resolve("is")? {
            Value::Composite(held) if held.is_tuple() => {
                let captures: Vec<_> = held.items().collect();
                together(&parts, &captures).map(Value::String)
            }
            _ => None,
        },
    })
}

/// `text/percent`: the text of an encoded one, or the encoded one of a text.
fn percent(bindings: &mut Bindings) -> Result<Option<Value>, EvaluationError> {
    Ok(match bindings.resolve("of") {
        Ok(Value::String(encoded)) => percent_decode_str(&encoded)
            .decode_utf8()
            .ok()
            .map(|text| Value::String(text.into_owned())),
        Ok(_) => None,
        Err(_) => match bindings.resolve("is")? {
            Value::String(text) => Some(Value::String(
                utf8_percent_encode(&text, ENCODED).to_string(),
            )),
            _ => None,
        },
    })
}

macro_rules! either_way {
    ($name:ident, $run:ident, $is:expr, [$($given:literal),*]) => {
        #[doc = concat!("The parameters of the formula `", stringify!($run), "`.")]
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(try_from = "Parameters", into = "Parameters")]
        pub struct $name(Parameters);

        impl $name {
            pub(super) fn cells() -> &'static Cells {
                static CELLS: LazyLock<Cells> = LazyLock::new(|| {
                    let side = Requirement::new_group();
                    Cells::define(|builder| {
                        builder
                            .cell("of", Some(Type::from(ValueType::String)))
                            .needs(side.required());
                        builder.cell("is", $is).needs(side.required());
                        $(builder.cell($given, None).required();)*
                    })
                });
                &CELLS
            }

            pub(super) fn cost() -> usize {
                2
            }

            /// Check the terms the formula is written with.
            pub fn apply(terms: Parameters) -> Result<Self, TypeError> {
                for (name, cell) in Self::cells().iter() {
                    match terms.get(name) {
                        Some(term) => cell.check(term).map_err(|error| error.at(name.into()))?,
                        None => cell.conform(None).map_err(|error| error.at(name.into()))?,
                    }
                }
                if let Some(Term::Constant(by)) = terms.get("by") {
                    parts(by)?;
                }
                Ok(Self(terms))
            }

            pub(super) fn resolve(bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
                let side = if bindings.resolve("of").is_ok() { "is" } else { "of" };
                let Some(made) = $run(bindings)? else {
                    return Ok(Vec::new());
                };
                match bindings.write(side, &made) {
                    Ok(()) => Ok(vec![bindings.source.clone()]),
                    Err(
                        EvaluationError::Conflict { .. }
                        | EvaluationError::Absent { .. }
                        | EvaluationError::TypeMismatch { .. },
                    ) => Ok(Vec::new()),
                    Err(error) => Err(error),
                }
            }

            pub(super) fn resolve_with(
                bindings: &mut Bindings,
                _: &FormulaCache,
            ) -> Result<Vec<Match>, EvaluationError> {
                Self::resolve(bindings)
            }
        }

        impl TryFrom<Parameters> for $name {
            type Error = TypeError;
            fn try_from(terms: Parameters) -> Result<Self, Self::Error> {
                Self::apply(terms)
            }
        }

        impl From<$name> for Parameters {
            fn from(query: $name) -> Self {
                query.0
            }
        }
    };
}

either_way!(Template, template, None, ["by"]);
either_way!(Percent, percent, Some(Type::from(ValueType::String)), []);

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// Every list of up to `most` members of `of`.
    fn lists<T: Clone>(of: &[T], most: usize) -> Vec<Vec<T>> {
        let mut all = vec![Vec::new()];
        let mut last = all.clone();
        for _ in 0..most {
            last = last
                .iter()
                .flat_map(|list| {
                    of.iter().map(move |item| {
                        let mut list = list.clone();
                        list.push(item.clone());
                        list
                    })
                })
                .collect();
            all.extend(last.iter().cloned());
        }
        all
    }

    /// Every template of up to four parts that `parts` accepts, over texts
    /// that overlap each other and what is captured.
    fn templates() -> Vec<Vec<Part>> {
        let list = |items: Vec<Value>| Value::from(Composite::tuple(items).unwrap());
        let word = |word: &str| Value::Entity(format!("{word}:").parse().unwrap());
        let items = [
            Value::String("-".into()),
            Value::String("--".into()),
            Value::String("1-".into()),
            word("text"),
            word("natural"),
        ];
        lists(&items, 4)
            .into_iter()
            .filter_map(|items| parts(&list(items)).ok())
            .collect()
    }

    /// Whatever is built reads as exactly the parts it was built of, and
    /// whatever is read builds exactly the text it was read from: every
    /// template of up to four parts, every part of up to three characters,
    /// every text of up to seven.
    #[dialog_common::test]
    fn it_gives_back_what_it_was_given() {
        let characters = ['-', '1', '0'];
        let texts: Vec<String> = lists(&characters, 7)
            .into_iter()
            .map(|text| text.into_iter().collect())
            .collect();
        let mut pieces: Vec<Value> = texts
            .iter()
            .filter(|text| text.len() <= 3)
            .cloned()
            .map(Value::String)
            .collect();
        pieces.extend([0, 1, 10].map(Value::UnsignedInt));
        pieces.push(Value::SignedInt(1));
        let (mut built, mut refused, mut read_back) = (0, 0, 0);
        for parts in templates() {
            let captures = parts
                .iter()
                .filter(|part| !matches!(part, Part::Literal(_)))
                .count();
            for given in lists(&pieces, captures)
                .into_iter()
                .filter(|given| given.len() == captures)
            {
                match together(&parts, &given) {
                    Some(text) => {
                        built += 1;
                        let back = apart(&parts, &text).expect("what is built is read");
                        assert!(same(&back, &given), "{parts:?} {given:?} {text:?} {back:?}");
                    }
                    None => refused += 1,
                }
            }
            for text in &texts {
                if let Some(captures) = apart(&parts, text) {
                    read_back += 1;
                    assert_eq!(together(&parts, &captures).as_ref(), Some(text));
                }
            }
        }
        println!("built {built}, refused {refused}, read {read_back}");
        assert!(built > 1000 && refused > 1000 && read_back > 1000);
    }

    /// Encoding and then decoding gives every text back, and what is encoded
    /// holds no character a link takes as its own.
    #[dialog_common::test]
    fn it_decodes_what_it_encoded() {
        for text in lists(&['%', '2', 'F', 'é', '/', '\u{0}', ' ', '+'], 4) {
            let text: String = text.into_iter().collect();
            let encoded = utf8_percent_encode(&text, ENCODED).to_string();
            assert_eq!(percent_decode_str(&encoded).decode_utf8().unwrap(), text);
            assert!(!encoded.contains(['/', '?', '#', '&', '=', '@', ':']));
        }
    }
}
