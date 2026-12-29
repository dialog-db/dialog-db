//! The cells of a space's notebooks: the fences of a block that hold a query
//! in 0.5's notation.
//!
//! The notebook of 0.5 runs a cell that only asks. One that writes it shows
//! and never runs, so such a cell is kept: converted, it could write what
//! nobody ever wrote.
//!
//! A fence of either notation may be called `dialog`, so a cell is told by
//! what it holds: a form of 0.6 opens with a parenthesis, which no query of
//! 0.5 does. One that is converted is left as it is, however often a space
//! is looked at.

use std::collections::BTreeMap;

use crate::concept::{own, quoted};
use crate::names::{Field, Names, Record};
use crate::view::constant;
use crate::{Converted, Kept, Origin, Outcome, Space};

/// What 0.6 calls the fence of a cell that runs. One called `clojure` is an
/// example, and does not.
const LIVE: &str = "dialog";

pub(crate) fn outcomes(space: &Space, names: &Names) -> Vec<Outcome> {
    space
        .cells
        .iter()
        .filter(|(address, _)| !space.library.contains(*address))
        .filter_map(|(address, cell)| {
            let result = block(space, names, &cell.source);
            // Nothing in it is of 0.5.
            if result.as_ref() == Ok(&cell.source) {
                return None;
            }
            Some(Outcome {
                of: Origin::Cell(address.clone()),
                result: result.map(|text| Converted {
                    text,
                    ..Converted::default()
                }),
            })
        })
        .collect()
}

/// A block with each of its cells converted, and all else as it was.
fn block(space: &Space, names: &Names, source: &str) -> Result<String, Kept> {
    let mut out = String::new();
    let mut lines = source.split_inclusive('\n');
    while let Some(line) = lines.next() {
        let Some((mark, word)) = fence(line) else {
            out += line;
            continue;
        };
        let cell = matches!(word, "dialog" | "dialog-yaml");
        let mut held = String::new();
        let mut end = "";
        for line in lines.by_ref() {
            if shuts(line, mark) {
                end = line;
                break;
            }
            held += line;
        }
        if !cell || converted(&held) {
            out += line;
            out += &held;
            out += end;
            continue;
        }
        out += &line.replacen(word, LIVE, 1);
        match held.trim().is_empty() {
            true => out += &held,
            false => {
                out += &select(space, names, &held)?;
                out.push('\n');
            }
        }
        out += end;
    }
    Ok(out)
}

/// Whether a cell holds a form of 0.6. Its comments open with `;`, and those
/// of 0.5 with `#`.
fn converted(text: &str) -> bool {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with([';', '#']))
        .is_some_and(|line| line.starts_with('('))
}

/// What the cells of a block that run hold.
pub(crate) fn live(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut lines = source.split_inclusive('\n');
    while let Some(line) = lines.next() {
        let Some((mark, word)) = fence(line) else {
            continue;
        };
        let held = lines.by_ref().take_while(|line| !shuts(line, mark));
        let held: String = held.collect();
        if word == LIVE {
            out.push(held);
        }
    }
    out
}

/// Whether `line` ends the fence that `mark` opened.
fn shuts(line: &str, mark: &str) -> bool {
    let shut = line.trim();
    shut.len() >= mark.len() && shut.starts_with(mark) && fence_only(shut)
}

/// The marks and the first word of a line that opens a fence.
fn fence(line: &str) -> Option<(&str, &str)> {
    let text = line.trim();
    let mark = text
        .chars()
        .next()
        .filter(|mark| matches!(mark, '`' | '~'))?;
    let length = text.len() - text.trim_start_matches(mark).len();
    (length >= 3).then(|| {
        let word = text[length..].split_whitespace().next();
        (&text[..length], word.unwrap_or_default())
    })
}

fn fence_only(text: &str) -> bool {
    text.chars().all(|letter| matches!(letter, '`' | '~'))
}

/// An expression: its head, and its fields as they are written.
#[derive(Debug, PartialEq, Eq)]
struct Asked {
    head: String,
    fields: Vec<(String, String)>,
}

/// The expressions of a cell. Read are the lines a query is made of: a head,
/// and below it a field and its value on each line, or both in braces.
fn expressions(text: &str) -> Result<Vec<Asked>, Kept> {
    let mut out: Vec<Asked> = Vec::new();
    for line in text.lines() {
        let unreadable = || Kept::Unreadable {
            found: line.trim().to_string(),
        };
        let line = uncommented(line);
        if line.trim().is_empty() || line == "---" {
            continue;
        }
        let (key, value) = entry(line.trim()).ok_or_else(unreadable)?;
        if line.starts_with([' ', '\t']) {
            if value.is_empty() || value.starts_with(['{', '[', '|', '>', '!', '&', '*']) {
                return Err(unreadable());
            }
            let asked = out.last_mut().ok_or_else(unreadable)?;
            asked.fields.push((key.to_string(), value.to_string()));
            continue;
        }
        if key.ends_with('!') {
            return Err(Kept::NoCounterpart {
                said: format!("a cell that writes, `{key}`, which was never run"),
            });
        }
        let mut fields = Vec::new();
        if !value.is_empty() {
            let inner = value
                .strip_prefix('{')
                .and_then(|rest| rest.strip_suffix('}'))
                .ok_or_else(unreadable)?;
            for part in parts(inner) {
                let (key, value) = entry(part.trim()).ok_or_else(unreadable)?;
                if value.is_empty() || value.starts_with(['{', '[']) {
                    return Err(unreadable());
                }
                fields.push((key.to_string(), value.to_string()));
            }
        }
        out.push(Asked {
            head: key.to_string(),
            fields,
        });
    }
    Ok(out)
}

/// The places of `text` that stand in no quotes, with their letters.
fn bare(text: &str) -> impl Iterator<Item = (usize, char)> {
    let mut quote = None;
    let mut before = ' ';
    text.char_indices().filter(move |(_, letter)| {
        let last = std::mem::replace(&mut before, *letter);
        match quote {
            Some(held) => {
                if *letter == held && last != '\\' {
                    quote = None;
                }
                false
            }
            // An apostrophe within a word opens nothing.
            None if matches!(letter, '"' | '\'') && !last.is_alphanumeric() => {
                quote = Some(*letter);
                false
            }
            None => true,
        }
    })
}

/// `line` without a comment at its end, and without the space before that.
fn uncommented(line: &str) -> &str {
    let comment = bare(line)
        .find(|(at, letter)| {
            *letter == '#' && (*at == 0 || line[..*at].ends_with(char::is_whitespace))
        })
        .map_or(line.len(), |(at, _)| at);
    line[..comment].trim_end()
}

/// The parts of a mapping in braces.
fn parts(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut from = 0;
    for (at, _) in bare(text).filter(|(_, letter)| *letter == ',') {
        out.push(&text[from..at]);
        from = at + 1;
    }
    out.push(&text[from..]);
    out.retain(|part| !part.trim().is_empty());
    out
}

/// `key: value`. The colon has a space after it, or ends the line.
fn entry(text: &str) -> Option<(&str, &str)> {
    let (at, _) = bare(text).find(|(at, letter)| {
        *letter == ':'
            && text[at + 1..]
                .chars()
                .next()
                .is_none_or(char::is_whitespace)
    })?;
    Some((text[..at].trim(), text[at + 1..].trim()))
}

/// The expressions of a cell as one `select`: a variable in two of them is
/// one value, as it was.
fn select(space: &Space, names: &Names, text: &str) -> Result<String, Kept> {
    let mut asked = expressions(text)?;
    let mut premises = Vec::new();
    let several = asked.len() > 1;
    for (at, one) in asked.iter_mut().enumerate() {
        // Each expression with no `this` has a subject of its own.
        let this = match one.fields.iter().position(|(key, _)| key == "this") {
            Some(at) => {
                let (_, value) = one.fields.remove(at);
                term(space, names, &value, None)?
            }
            None if several => format!("?this-{}", at + 1),
            None => "?this".into(),
        };
        premises.extend(premise(space, names, one, &this)?);
    }
    match premises.is_empty() {
        true => Ok(String::new()),
        false => Ok(format!("(select {})", premises.join("\n        "))),
    }
}

fn premise(space: &Space, names: &Names, asked: &Asked, this: &str) -> Result<Vec<String>, Kept> {
    let head = asked.head.as_str();
    if asked.fields.is_empty()
        && !space.names.contains_key(head)
        && let Some(form) = definitions(head)
    {
        return Ok(vec![format!("({this} :syntax `{form})")]);
    }
    let address = Names::address(space, head);
    match names.concepts.get(address) {
        Some(Ok(record)) => return concept(space, names, record, &asked.fields, this),
        Some(Err(_)) => {
            return Err(Kept::Needs {
                origin: Origin::Concept(address.to_string()),
            });
        }
        None => {}
    }
    if names.commands.contains_key(address) {
        return Err(Kept::NoCounterpart {
            said: format!("a query of a command, `{head}`"),
        });
    }
    if definitions(head).is_some() {
        return Err(Kept::NoCounterpart {
            said: format!("a query of the fields of a `{head}`"),
        });
    }
    // A domain, whose fields are its relations.
    if !head.contains('.') || asked.fields.is_empty() {
        return Err(Kept::Missing {
            name: head.to_string(),
        });
    }
    asked
        .fields
        .iter()
        .map(|(label, value)| {
            let relation = format!("{head}/{label}");
            let claim = names.claims.get(&relation);
            let claim = claim.ok_or(Kept::Missing { name: relation })?;
            let value = term(space, names, value, Some(&claim.kind))?;
            Ok(format!("({this} :{} {value} :in _)", claim.short))
        })
        .collect()
}

/// What finds every definition of a kind that 0.5 keeps as a concept.
fn definitions(head: &str) -> Option<&'static str> {
    match head {
        "concept" | "db:concept" => Some("(concept _ :the _ :as _)"),
        "rule" | "db:rule" => Some("(rule ... _)"),
        "view" => Some("(view/html ... _)"),
        _ => None,
    }
}

/// A query of a concept: its record, and beside it a premise for each field
/// that holds many values.
///
/// 0.5 shows an optional field of many values too where it is not asked for.
/// Here it is left out: asked for, it would leave out the entities without it.
fn concept(
    space: &Space,
    names: &Names,
    record: &Record,
    asked: &[(String, String)],
    this: &str,
) -> Result<Vec<String>, Kept> {
    let plain = record.plain(names);
    let mut fields = BTreeMap::new();
    let mut apart = Vec::new();
    for (label, value) in asked {
        let field = record.fields.get(label).ok_or_else(|| Kept::Missing {
            name: format!("{label} of {}", record.full),
        })?;
        let value = term(space, names, value, Some(&field.kind))?;
        if plain.contains_key(label) {
            let value = match field.optional && value.starts_with('?') {
                true => format!("(option {value})"),
                false => value,
            };
            // A `_` asks for nothing that the record does not say.
            if value != "_" {
                fields.insert(label, format!(":{label} {value}"));
            }
            continue;
        }
        apart.push(claimed(names, field, &value, this)?);
    }
    // 0.5 answers with every field. A field of many values that is always
    // there is asked for beside the record, where no field was named.
    if asked.is_empty() {
        let apart_from_it =
            |(label, field): &(&String, &Field)| !field.optional && !plain.contains_key(label);
        for (label, field) in record.fields.iter().filter(apart_from_it) {
            apart.push(claimed(names, field, &format!("?{}", own(label)), this)?);
        }
    }
    let mut out = Vec::new();
    if !plain.is_empty() {
        let fields: Vec<String> = fields.into_values().collect();
        out.push(match fields.is_empty() {
            true => format!("({this} :{} _)", record.short),
            false => format!("({this} :{} {{{}}})", record.short, fields.join(" ")),
        });
    }
    out.extend(apart);
    Ok(out)
}

fn claimed(names: &Names, field: &Field, value: &str, this: &str) -> Result<String, Kept> {
    let claim = names
        .claims
        .get(&field.relation)
        .ok_or_else(|| Kept::Missing {
            name: field.relation.clone(),
        })?;
    let star = match claim.keyed || field.many {
        true => "*",
        false => "",
    };
    let value = match claim.keyed {
        true => format!("{{_ {value}}}"),
        false => value.to_string(),
    };
    Ok(format!("({this} :{}{star} {value} :in _)", claim.short))
}

/// A value as it is written there: a variable, a text in quotes, a number, a
/// name of the space, or an address.
fn term(space: &Space, names: &Names, value: &str, kind: Option<&str>) -> Result<String, Kept> {
    let unreadable = || Kept::Unreadable {
        found: value.to_string(),
    };
    if value == "_" {
        return Ok("_".into());
    }
    if let Some(name) = value.strip_prefix('?') {
        let plain = |letter: char| letter.is_ascii_alphanumeric() || letter == '-';
        return match name.starts_with(|letter: char| letter.is_ascii_lowercase())
            && name.chars().all(plain)
        {
            true => Ok(value.to_string()),
            false => Err(unreadable()),
        };
    }
    if let Some(text) = value.strip_prefix('"') {
        let text = text.strip_suffix('"').ok_or_else(unreadable)?;
        // The two notations write the same letters the same way, but for
        // the ones given by a number.
        return match text.contains("\\x") || text.contains("\\u") || text.contains("\\U") {
            true => Err(unreadable()),
            false => Ok(value.to_string()),
        };
    }
    if let Some(text) = value.strip_prefix('\'') {
        let text = text.strip_suffix('\'').ok_or_else(unreadable)?;
        return Ok(quoted(&text.replace("''", "'")));
    }
    if matches!(value, "true" | "false") {
        return Ok(value.to_string());
    }
    if value.parse::<f64>().is_ok() && value.starts_with(['+', '-', '.']) | digits(value) {
        let kind = kind.unwrap_or("any");
        let field = Field {
            relation: String::new(),
            kind: match kind {
                // A number stands for itself where any value may.
                "any" => "float".into(),
                kind => kind.into(),
            },
            optional: false,
            many: false,
        };
        return constant(value.trim_start_matches('+'), &field);
    }
    let name = |letter: char| {
        letter.is_ascii_lowercase() || letter.is_ascii_digit() || "-.+/".contains(letter)
    };
    if value.starts_with(|letter: char| letter.is_ascii_lowercase()) && value.chars().all(name) {
        return match space.names.get(value) {
            Some(address) => Ok(names
                .moved(space)
                .remove(address)
                .unwrap_or(address.clone())),
            None => Err(Kept::Missing {
                name: value.to_string(),
            }),
        };
    }
    let scheme = value.split(':').next().unwrap_or_default();
    let schemed = value.len() > scheme.len() + 1
        && scheme.starts_with(|letter: char| letter.is_ascii_lowercase())
        && scheme.chars().all(name)
        && !value
            .contains(|letter: char| letter.is_whitespace() || "()[]{}\"'`,;".contains(letter));
    if schemed {
        return Ok(value.to_string());
    }
    match value.starts_with([':', '{', '[', '|', '>', '!', '&', '*', '@', '%']) {
        true => Err(unreadable()),
        false => Ok(quoted(value)),
    }
}

fn digits(value: &str) -> bool {
    value.starts_with(|letter: char| letter.is_ascii_digit())
}
