import sys
def edit(p, pairs):
    s=open(p).read()
    for a,b in pairs:
        assert s.count(a)==1, (p, a[:80], s.count(a))
        s=s.replace(a,b)
    open(p,'w').write(s)
edit('src/phase/compile.rs', [
("""        let The::Entry { domain, key } = &fact.the else {""","""        let The::Entry { domain, key, by } = &fact.the else {"""),
("""                    &(*read - 1).to_string(),
                )),
            },""","""                    &(*read - 1).to_string(),
                )),
                by: *by,
            },"""),
("""        The::Entry { domain, key } => {
            let key = match key {
                Syntax::Variable(_) => key.clone(),
                Syntax::Blank => Syntax::Variable(format!("{domain}-key")),
                other => Syntax::Constant(Value::String(key_name(other)?.ok_or_else(|| {
                    Error::Refused(format!("{other} keys an entry: a key is text or a keyword"))
                })?)),
            };
            (domain.clone(), "entry".to_string(), Some(key))""","""        The::Entry { domain, key, by } => {
            let key = match (key, by) {
                (Syntax::Variable(_), _) => key.clone(),
                (Syntax::Blank, _) => Syntax::Variable(format!("{domain}-key")),
                (other, Keyed::Position) => Syntax::Constant(Value::String(position(other)?)),
                (other, Keyed::Name) => {
                    Syntax::Constant(Value::String(key_name(other)?.ok_or_else(|| {
                        Error::Refused(format!("{other} keys an entry: a key is text or a keyword"))
                    })?))
                }
            };
            (domain.clone(), "entry".to_string(), Some((key, *by)))"""),
("""    if let Some(key) = key {
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity("entry:")?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("key".into(), key), ("by".into(), keyword("name"))]),
            },
        );
    }""","""    if let Some((key, by)) = key {
        let by = match by {
            Keyed::Name => "name",
            Keyed::Position => "position",
        };
        held = Syntax::Application(
            Box::new(Syntax::Constant(syntax::entity("entry:")?)),
            Parameters {
                items: vec![held],
                terms: BTreeMap::from([("key".into(), key), ("by".into(), keyword(by))]),
            },
        );
    }"""),
("""/// The fact `fact`, a read or a write, as the engine
/// reads one:""","""/// A position written where a positional relation's key goes: text that
/// is a fractional position (`dialog_corpus::position`), as the
/// `dialog/position` formula makes one. Anything else is refused where it
/// is written, so no write stores a member at a key no read orders.
fn position(key: &Syntax) -> Result<String, Error> {
    match key {
        Syntax::Constant(Value::String(text))
            if dialog_corpus::position::Position::try_from(text.as_str()).is_ok() =>
        {
            Ok(text.clone())
        }
        other => Err(Error::Refused(format!(
            "{other} keys a member of a positional relation: a position is the text \
             `dialog/position` makes, `({{:member ?x :after \\"\\" :before \\"\\"}} \
             dialog/position ?at)`, or a variable bound to one"
        ))),
    }
}

/// The fact `fact`, a read or a write, as the engine
/// reads one:"""),
])
