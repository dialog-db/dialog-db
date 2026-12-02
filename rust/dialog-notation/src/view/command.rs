//! The command a view's event posts, as a renderer builds it when the
//! event fires, and its typing by the types the command declares
//! (`design/views/event-bindings.md`).

use dialog_corpus::{Entity, Value};

use crate::Error;

/// One thing a page read off an event.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Datum {
    /// Nothing there: `undefined` or `null`.
    Absent,
    /// A boolean.
    Boolean(bool),
    /// A number.
    Number(f64),
    /// A string.
    Text(String),
    /// Something that is none of those, an object.
    Unreadable,
}

impl std::fmt::Display for Datum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Datum::Absent => write!(f, "nothing"),
            Datum::Boolean(on) => write!(f, "{on}"),
            Datum::Number(number) => write!(f, "{number}"),
            Datum::Text(text) => write!(f, "{text:?}"),
            Datum::Unreadable => write!(f, "an object"),
        }
    }
}

/// A field of a command built from an event's binding.
#[derive(Clone, Debug, PartialEq)]
pub enum Field {
    /// A row's value, or a value written in the binding, as it is.
    Value(Value),
    /// What the page read off the event, and the type the command
    /// declares for the field, by which [`typed`] converts it.
    Read {
        /// What was read.
        read: Datum,
        /// The declared type, `natural`.
        typed: Option<String>,
    },
}

/// The command a fired event posts: its name, and each field that has a
/// value. A field whose row value is absent is left out.
#[derive(Clone, Debug, PartialEq)]
pub struct Command {
    /// The command's name, `todo/toggle`.
    pub name: String,
    /// Each field given, in the order the binding writes them.
    pub fields: Vec<(String, Field)>,
}

/// Each field of `command` as a value: a read converted to the type its
/// command declares for the field. A read that does not convert is
/// refused, naming the field, the type and what was read: never a
/// guess, so a string that is no number is no `0`. A text read is
/// converted for a number, a boolean (`true`, `false`) or an entity, as
/// a field's value is text. A read of nothing is left out, as an absent
/// row value is.
pub fn typed(command: Command) -> Result<Vec<(String, Value)>, Error> {
    let mut fields = Vec::new();
    for (label, field) in command.fields {
        let value = match field {
            Field::Value(value) => value,
            Field::Read {
                read: Datum::Absent,
                ..
            } => continue,
            Field::Read { read, typed } => {
                let refused = |word: &str| {
                    Error::Refused(format!(
                        "{}: `{label}:` is declared :{word}, and the event read {read}",
                        command.name
                    ))
                };
                let Some(word) = typed else {
                    return Err(Error::Refused(format!(
                        "{}: `{label}:` has no type its command declares, and the event read \
                         {read}",
                        command.name
                    )));
                };
                converted(&word, &read).ok_or_else(|| refused(&word))?
            }
        };
        fields.push((label, value));
    }
    Ok(fields)
}

/// `read` as a value of the type `word`, where it is one.
fn converted(word: &str, read: &Datum) -> Option<Value> {
    let whole = |number: f64| (number.is_finite() && number.fract() == 0.0).then_some(number);
    match (word, read) {
        ("text", Datum::Text(text)) => Some(Value::String(text.clone())),
        ("boolean", Datum::Boolean(on)) => Some(Value::Boolean(*on)),
        ("boolean", Datum::Text(text)) => match text.as_str() {
            "true" => Some(Value::Boolean(true)),
            "false" => Some(Value::Boolean(false)),
            _ => None,
        },
        ("natural", Datum::Number(number)) => whole(*number)
            .filter(|number| *number >= 0.0)
            .and_then(|number| format!("{number:.0}").parse().ok())
            .map(Value::UnsignedInt),
        ("natural", Datum::Text(text)) => text.trim().parse().ok().map(Value::UnsignedInt),
        ("integer", Datum::Number(number)) => whole(*number)
            .and_then(|number| format!("{number:.0}").parse().ok())
            .map(Value::SignedInt),
        ("integer", Datum::Text(text)) => text.trim().parse().ok().map(Value::SignedInt),
        ("float", Datum::Number(number)) if number.is_finite() => Some(Value::Float(*number)),
        ("float", Datum::Text(text)) => text
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|number| number.is_finite())
            .map(Value::Float),
        ("entity", Datum::Text(text)) => text.parse::<Entity>().ok().map(Value::Entity),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(label: &str, word: &str, read: Datum) -> Command {
        Command {
            name: "todo/rate".into(),
            fields: vec![(
                label.into(),
                Field::Read {
                    read,
                    typed: Some(word.into()),
                },
            )],
        }
    }

    /// What a page reads converts to the type its field declares: a
    /// number's text to the number, `true` to the boolean, an entity's
    /// text to the entity; a whole number read for a natural is one.
    #[test]
    fn it_types_what_a_page_read_by_the_field_declared() {
        for (word, datum, value) in [
            ("natural", Datum::Text("3".into()), Value::UnsignedInt(3)),
            ("natural", Datum::Number(3.0), Value::UnsignedInt(3)),
            ("integer", Datum::Text("-2".into()), Value::SignedInt(-2)),
            ("float", Datum::Text("2.5".into()), Value::Float(2.5)),
            ("float", Datum::Number(2.5), Value::Float(2.5)),
            ("boolean", Datum::Boolean(true), Value::Boolean(true)),
            (
                "boolean",
                Datum::Text("false".into()),
                Value::Boolean(false),
            ),
            ("text", Datum::Text("hi".into()), Value::String("hi".into())),
        ] {
            assert_eq!(
                typed(read("stars", word, datum.clone())).ok(),
                Some(vec![("stars".to_string(), value)]),
                "{word} {datum:?}"
            );
        }
        let entity = typed(read("tag", "entity", Datum::Text("card:1".into())));
        assert!(
            matches!(entity.as_deref(), Ok([(_, Value::Entity(_))])),
            "{entity:?}"
        );
    }

    /// A read that is no value of its field's type is refused, naming
    /// the field, the type and what was read: never a guess. A string
    /// that is no number is no `0`, a fraction no natural, a number no
    /// text, an object nothing.
    #[test]
    fn it_refuses_a_read_that_is_no_value_of_its_fields_type() {
        for (word, datum, says) in [
            (
                "natural",
                Datum::Text("three".into()),
                "`stars:` is declared :natural, and the event read \"three\"",
            ),
            (
                "natural",
                Datum::Number(2.5),
                "`stars:` is declared :natural, and the event read 2.5",
            ),
            (
                "natural",
                Datum::Number(-1.0),
                "`stars:` is declared :natural, and the event read -1",
            ),
            (
                "natural",
                Datum::Text("3x".into()),
                "`stars:` is declared :natural, and the event read \"3x\"",
            ),
            (
                "natural",
                Datum::Text("2.5".into()),
                "`stars:` is declared :natural, and the event read \"2.5\"",
            ),
            (
                "natural",
                Datum::Text("-1".into()),
                "`stars:` is declared :natural, and the event read \"-1\"",
            ),
            (
                "text",
                Datum::Number(4.0),
                "`stars:` is declared :text, and the event read 4",
            ),
            (
                "boolean",
                Datum::Text("yes".into()),
                "`stars:` is declared :boolean",
            ),
            (
                "entity",
                Datum::Text("not an entity".into()),
                "`stars:` is declared :entity",
            ),
            (
                "text",
                Datum::Unreadable,
                "`stars:` is declared :text, and the event read an object",
            ),
        ] {
            let refused = typed(read("stars", word, datum.clone()));
            assert!(
                matches!(&refused, Err(Error::Refused(why)) if why.contains(says)),
                "{word} {datum:?}: {refused:?}"
            );
        }
    }

    /// A read of nothing is left out of the command, as an absent row
    /// value is; a row value stays as it is.
    #[test]
    fn it_leaves_out_a_read_of_nothing() {
        let mut command = read("stars", "natural", Datum::Absent);
        command
            .fields
            .push(("todo".into(), Field::Value(Value::Boolean(true))));
        assert_eq!(
            typed(command).ok(),
            Some(vec![("todo".to_string(), Value::Boolean(true))])
        );
    }
}
