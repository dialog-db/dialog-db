//! Lower a pattern declaration to one ordinary syntax rule. The rule carries
//! the entire descriptor as data, including the patterns it composes. Captures
//! are field names, not free variables in the generated rule.

use std::collections::{BTreeMap, BTreeSet};

use crate::phase::expand::FORM_WORK;
use crate::phase::{apply, member_key};
use crate::{Diagnostic, Error, Parsed, Segment, Syntax};
use dialog_corpus::Value;

const CONVERT: &str = "dialog/convert-literal";

fn text(s: &str) -> Syntax {
    Syntax::Constant(Value::String(s.into()))
}

fn invalid(why: impl Into<String>) -> Error {
    Error::Refused(why.into())
}

/// Charge each embedded copy before allocating it. A chain of local
/// definitions can be far deeper than any individual source form.
struct Defined {
    body: Syntax,
    depth: usize,
    work: usize,
}

/// A local definition embeds earlier definitions, so no recursive lookup
/// or extra read is required when a peer later uses the tag.
pub(super) fn declarations(parsed: &mut Parsed) {
    let mut known = BTreeMap::new();
    for (at, form) in parsed.trees.iter_mut().enumerate() {
        if form.applies() != Some("pattern") {
            continue;
        }
        match declaration(form, &mut known) {
            Ok(rule) => *form = rule,
            Err(error) => {
                let mut diagnostic =
                    Diagnostic::refused(Some(form.clone()), vec![Segment::Item(at)], error);
                diagnostic.span = diagnostic.place(&parsed.written);
                parsed.diagnostics.push(diagnostic);
                *form = Syntax::Blank;
            }
        }
    }
}

fn declaration(form: &Syntax, known: &mut BTreeMap<String, Defined>) -> Result<Syntax, Error> {
    let [Syntax::Reference(name), template] = args(form) else {
        return Err(invalid("write (pattern app/name #text …)"));
    };
    if !crate::form::application_tag(name) || known.contains_key(name) {
        return Err(invalid(format!(
            "a pattern needs a distinct application name, got {name}"
        )));
    }
    let Some(kind @ ("text" | "route")) = template.applies() else {
        return Err(invalid("a pattern needs a #text or #route template"));
    };
    let [input] = args(template) else {
        return Err(invalid("write adjacent template parts"));
    };
    let parts = match (input.applies(), args(input)) {
        (Some("quote"), [Syntax::Tuple(parts)]) => parts.as_slice(),
        _ => std::slice::from_ref(input),
    };
    let mut fields = BTreeSet::new();
    let mut descriptor = Vec::new();
    let mut depth = 0;
    let mut work = 1;
    for part in parts {
        work += 1;
        if let Syntax::Constant(Value::String(literal)) = part {
            work += literal.len();
            if !literal.is_empty() {
                if let Some(Syntax::Constant(Value::String(last))) = descriptor.last_mut() {
                    last.push_str(literal);
                } else {
                    descriptor.push(part.clone());
                }
            }
            continue;
        }
        let (Some(parser), [Syntax::Variable(field)]) = (part.applies(), args(part)) else {
            return Err(invalid(format!(
                "{part}: expected a literal or a capture such as (entity ?note)"
            )));
        };
        if !fields.insert(field)
            || !matches!(
                crate::syntax::named(field),
                crate::syntax::Named::Declarable
            )
            || field.contains('/')
        {
            return Err(invalid(format!(
                "?{field} needs a distinct record field name"
            )));
        }
        if matches!(descriptor.last(), Some(Syntax::Tuple(_))) {
            return Err(invalid(format!("write a separator before ?{field}")));
        }
        let parser = match parser {
            "text" | "entity" | "natural" => text(parser),
            other => {
                let nested = known
                    .get(other)
                    .ok_or_else(|| invalid(format!("no earlier pattern named {other}")))?;
                // Charge before cloning. A repeated reference can otherwise
                // double the previous descriptor at each declaration.
                depth = depth.max(1 + nested.depth);
                work += nested.work;
                if work > FORM_WORK || 3 * depth + 10 > crate::form::DEPTH {
                    return Err(invalid("the composed pattern is too large"));
                }
                nested.body.clone()
            }
        };
        descriptor.push(Syntax::Tuple(vec![text(field), parser]));
    }
    let descriptor = Syntax::Tuple(vec![text(kind), Syntax::Tuple(descriptor)]);
    if work > FORM_WORK {
        return Err(invalid("the pattern is too large"));
    }
    known.insert(
        name.clone(),
        Defined {
            body: descriptor.clone(),
            depth,
            work,
        },
    );
    let var = |name: &str| Syntax::Variable(name.into());
    let premise = |key: &str, tree: Syntax| {
        Syntax::Application(
            Box::new(var("form")),
            crate::Parameters {
                items: vec![crate::phase::keyword(key), apply("quasiquote", vec![tree])],
                ..Default::default()
            },
        )
    };
    let pattern = premise("syntax-form", apply(name, vec![var("input")]));
    let expansion = premise(
        "syntax-expansion*",
        apply(CONVERT, vec![descriptor, var("input")]),
    );
    Ok(apply(
        "rule",
        vec![apply("deduce", vec![expansion]), pattern],
    ))
}

fn args(form: &Syntax) -> &[Syntax] {
    form.operand()
        .filter(|p| p.terms.is_empty())
        .map_or(&[], |p| &p.items)
}

/// Interpret only the expansion of a syntax rule. Text is never read as code.
pub(super) fn converted(made: Syntax) -> Result<Syntax, Error> {
    if made.applies() != Some(CONVERT) {
        return Ok(made);
    }
    let [descriptor, input] = args(&made) else {
        return Err(invalid("expected a pattern and one literal"));
    };
    match input {
        Syntax::Constant(Value::String(source)) => parse(descriptor, source),
        Syntax::Map(_) => {
            let result = format_record(descriptor, input)?;
            if parse(descriptor, &result)?.node()? != input.node()? {
                return Err(invalid(
                    "the formatted text would read back as a different record",
                ));
            }
            Ok(text(&result))
        }
        _ => Err(invalid("a pattern takes literal text or a literal record")),
    }
}

fn parts(descriptor: &Syntax) -> Result<(&str, &[Syntax]), Error> {
    if let Syntax::Tuple(pair) = descriptor
        && let [Syntax::Constant(Value::String(kind)), Syntax::Tuple(parts)] = pair.as_slice()
        && matches!(kind.as_str(), "text" | "route")
    {
        return Ok((kind, parts));
    }
    Err(invalid("invalid text pattern"))
}

fn capture(spec: &Syntax) -> Result<(&str, &Syntax), Error> {
    if let Syntax::Tuple(pair) = spec
        && let [Syntax::Constant(Value::String(field)), parser] = pair.as_slice()
    {
        return Ok((field, parser));
    }
    Err(invalid("invalid capture"))
}

fn parse(descriptor: &Syntax, mut source: &str) -> Result<Syntax, Error> {
    let (_, parts) = parts(descriptor)?;
    let mut fields = Vec::new();
    for (index, part) in parts.iter().enumerate() {
        if let Syntax::Constant(Value::String(literal)) = part {
            source = source
                .strip_prefix(literal)
                .ok_or_else(|| invalid(format!("expected {literal:?}")))?;
            continue;
        }
        let (name, parser) = capture(part)?;
        let end = match parts.get(index + 1) {
            None => source.len(),
            Some(Syntax::Constant(Value::String(next))) => source
                .find(next.as_str())
                .ok_or_else(|| invalid(format!("expected {next:?} after {name}")))?,
            _ => return Err(invalid("captures need a separator")),
        };
        let (value, rest) = source.split_at(end);
        source = rest;
        let parsed = match parser {
            Syntax::Constant(Value::String(kind)) => match kind.as_str() {
                "natural" if !value.is_empty() && value.bytes().all(|ch| ch.is_ascii_digit()) => {
                    Syntax::Constant(Value::UnsignedInt(
                        value
                            .parse()
                            .map_err(|_| invalid(format!("{name} is too large for a natural")))?,
                    ))
                }
                "entity" => Syntax::Constant(Value::Entity(
                    value
                        .parse()
                        .map_err(|_| invalid(format!("expected an entity for {name}")))?,
                )),
                "text" if !value.is_empty() => text(value),
                _ => return Err(invalid(format!("expected {kind} for {name}"))),
            },
            nested => parse(nested, value)?,
        };
        fields.push((member_key(name), parsed));
    }
    if !source.is_empty() {
        return Err(invalid("unexpected text after the pattern"));
    }
    Ok(Syntax::Map(fields))
}

fn format_record(descriptor: &Syntax, input: &Syntax) -> Result<String, Error> {
    let Syntax::Map(entries) = input else {
        return Err(invalid("expected a record"));
    };
    let (_, parts) = parts(descriptor)?;
    let mut output = String::new();
    let mut fields = BTreeMap::new();
    for (key, value) in entries {
        let name = match key {
            Syntax::Reference(name) => name.as_str(),
            other => other
                .as_label()
                .ok_or_else(|| invalid("expected a named field"))?,
        };
        if fields.insert(name, value).is_some() {
            return Err(invalid(format!("duplicate field :{name}")));
        }
    }
    for part in parts {
        if let Syntax::Constant(Value::String(literal)) = part {
            output.push_str(literal);
            continue;
        }
        let (name, parser) = capture(part)?;
        let value = fields
            .remove(name)
            .ok_or_else(|| invalid(format!("missing field :{name}")))?;
        match (parser, value) {
            (Syntax::Constant(Value::String(kind)), Syntax::Constant(Value::String(s)))
                if kind == "text" && !s.is_empty() =>
            {
                output.push_str(s)
            }
            (Syntax::Constant(Value::String(kind)), Syntax::Constant(Value::Entity(e)))
                if kind == "entity" =>
            {
                output.push_str(e.as_str())
            }
            (Syntax::Constant(Value::String(kind)), Syntax::Constant(Value::UnsignedInt(n)))
                if kind == "natural" =>
            {
                output.push_str(&n.to_string())
            }
            (Syntax::Constant(Value::String(kind)), _) => {
                return Err(invalid(format!("expected {kind} for :{name}")));
            }
            (nested, _) => output.push_str(&format_record(nested, value)?),
        }
    }
    if let Some((name, _)) = fields.first_key_value() {
        return Err(invalid(format!("unexpected field :{name}")));
    }
    Ok(output)
}
