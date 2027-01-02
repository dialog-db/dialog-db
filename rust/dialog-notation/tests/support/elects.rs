//! The read that elects one value across every layer. 0.5, and the builds of
//! 0.6 before its first tag, stored `:in _` of a relation of one value as it.
//! No author's text says it now, and the stored rules go on reading so: the
//! tests that hold what such a rule answers write it in the primitive form.

use std::collections::BTreeMap;

use dialog_notation::{Syntax, parse};

/// `text`, with each read of one value `:in _` in the primitive form that elects
/// one across every layer. What the relations are is said by the concepts of
/// `text` and of `declared`.
pub fn elects(declared: &str, text: &str) -> String {
    let mut concepts = BTreeMap::new();
    for form in [declared, text].into_iter().flat_map(forms) {
        if let Some((name, concept)) = concept(&form) {
            concepts.insert(name, concept);
        }
    }
    let forms = forms(text).into_iter();
    let forms: Vec<String> = forms
        .map(|form| within(&form, &concepts).to_string())
        .collect();
    forms.join("\n")
}

fn forms(text: &str) -> Vec<Syntax> {
    parse(text).unwrap_or_else(|error| panic!("{text}: {error}"))
}

/// The name of a `(concept NAME :the RELATION :as TYPE)`, its relation and type.
fn concept(form: &Syntax) -> Option<(String, (String, Syntax))> {
    let Syntax::Application(word, operand) = form else {
        return None;
    };
    match (&**word, operand.items.as_slice()) {
        (Syntax::Reference(word), [name, _, the, _, is]) if word == "concept" => {
            Some((name.to_string(), (the.to_string(), is.clone())))
        }
        _ => None,
    }
}

fn within(form: &Syntax, concepts: &BTreeMap<String, (String, Syntax)>) -> Syntax {
    if let Some(read) = elected(form, concepts) {
        return read;
    }
    let inner = |form: &Syntax| within(form, concepts);
    match form {
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            operand.items = operand.items.iter().map(inner).collect();
            for term in operand.terms.values_mut() {
                *term = inner(term);
            }
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), inner(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(inner).collect()),
        Syntax::Said(form, said) => Syntax::Said(Box::new(inner(form)), said.clone()),
        form => form.clone(),
    }
}

fn elected(form: &Syntax, concepts: &BTreeMap<String, (String, Syntax)>) -> Option<Syntax> {
    let Syntax::Application(of, operand) = form else {
        return None;
    };
    let [name, is, place, Syntax::Blank] = operand.items.as_slice() else {
        return None;
    };
    let (the, kind) = concepts.get(&name.to_string())?;
    if place.to_string() != ":in" {
        return None;
    }
    let the = the.trim_start_matches(':');
    let (the, is) = match (is, kind) {
        // An entry of a collection, whose type names the kind of its keys.
        (Syntax::Map(entry), Syntax::Map(kinds)) if matches!(kinds.as_slice(), [(Syntax::Reference(key), _)] if key == "text") =>
        {
            let ([(key, is)], [(_, kind)]) = (entry.as_slice(), kinds.as_slice()) else {
                return None;
            };
            (format!("{{:domain :{the} :name {key}}}"), typed(is, kind))
        }
        _ => (format!(":{the}"), typed(is, kind)),
    };
    let read = format!("(_ claim-one {{:the {the} :of {of} :is {is}}})");
    forms(&read).pop()
}

/// `is` as a read of the type `kind` has it.
fn typed(is: &Syntax, kind: &Syntax) -> String {
    match (is, kind) {
        (Syntax::Map(members), Syntax::Map(kinds)) => {
            let members = members.iter().map(|(key, is)| {
                let kind = kinds.iter().find(|(named, _)| named == key);
                let is = kind.map_or_else(|| is.to_string(), |(_, kind)| typed(is, kind));
                format!(":{} {is}", key.to_string().trim_start_matches(':'))
            });
            format!("{{{} ... _}}", members.collect::<Vec<_>>().join(" "))
        }
        (Syntax::Application(option, operand), _) if option.to_string() == "option" => {
            let [is] = operand.items.as_slice() else {
                return is.to_string();
            };
            let kind = kind.to_string();
            let within = kind
                .strip_prefix("(option ")
                .and_then(|kind| kind.strip_suffix(')'));
            match within.unwrap_or(&kind) {
                "any" => format!("(option {is})"),
                kind => format!("(option ({kind} {is}))"),
            }
        }
        (Syntax::Variable(_) | Syntax::Blank, Syntax::Reference(kind)) if kind != "any" => {
            format!("({kind} {is})")
        }
        _ => is.to_string(),
    }
}
