exec(open('../../scratch/w3/edit.py').read())
edit('src/phase/resolve.rs', [
("""            // A keyword written as a map's key reads as a name,
            // `{:todo/create …}`.
            if !matches!(""","""            // A position is text or a variable: a keyword is no position.
            if claim.value.positional()
                && !matches!(
                    key,
                    Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(Value::String(_))
                )
            {
                return Err((
                    at_value(),
                    Error::Refused(format!(
                        "{form} keys a member of `:{name}`, a positional relation, by {key}: a \\
                         position is text `dialog/position` makes, or a variable"
                    )),
                ));
            }
            // A keyword written as a map's key reads as a name,
            // `{:todo/create …}`.
            if !matches!("""),
("""                    key: match key {
                        Syntax::Reference(name) => keyword(name),
                        other => other.clone(),
                    },
                },""","""                    key: match key {
                        Syntax::Reference(name) => keyword(name),
                        other => other.clone(),
                    },
                    by: match claim.value.positional() {
                        true => crate::primitive::Keyed::Position,
                        false => crate::primitive::Keyed::Name,
                    },
                },"""),
])
edit('src/phase/engine.rs', [
("""                    Some(Json::String(domain)) => The::Entry {
                        domain: domain.clone(),
                        key: bare(cell("key")?),
                    },""","""                    Some(Json::String(domain)) => The::Entry {
                        domain: domain.clone(),
                        key: bare(cell("key")?),
                        by: keyed(collection),
                    },"""),
("""            Some(Json::String(domain)) => The::Entry {
                domain: domain.clone(),
                key: term(key)?,
            },""","""            Some(Json::String(domain)) => The::Entry {
                domain: domain.clone(),
                key: term(key)?,
                by: keyed(collection),
            },"""),
("""/// The fact a rule's write `write` writes,""","""/// What a stored collection's entries are keyed by: a name, a
/// dictionary's, unless the engine says a position, a sequence's.
fn keyed(collection: &Map<String, Json>) -> crate::primitive::Keyed {
    match collection.get("keyed").and_then(Json::as_str) {
        Some("sequence") => crate::primitive::Keyed::Position,
        _ => crate::primitive::Keyed::Name,
    }
}

/// The fact a rule's write `write` writes,"""),
])
