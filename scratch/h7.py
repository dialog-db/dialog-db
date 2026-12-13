p = 'rust/dialog-notation/src/phase/view.rs'
s = open(p).read()

def rep(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)

rep('''/// Whether every event the markup of `tree`, a view [`shaped`], binds
/// posts a command of `relations`, with every field of it and no other:
/// asked once the document's commands are declared.''',
'''/// Whether every event the markup of `tree`, a view [`shaped`], binds
/// posts a command of `relations`, with every field of it and no other,
/// and fills a field an optional read may leave empty only where the
/// command declares it optional: asked once the document's commands are
/// declared.''')
rep('''    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => posted(markup, relations).map_err(at),
        None => Ok(()),
    }
}

/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other.
fn posted(markup: &Syntax, relations: &Relations) -> Result<(), Error> {''',
'''    let mut optional = BTreeSet::new();
    optionally(tree, false, &mut optional);
    match entries.iter().find(|(key, _)| member(key) == Some("html")) {
        Some((_, markup)) => posted(markup, relations, &optional).map_err(at),
        None => Ok(()),
    }
}

/// The variables of `tree` read under `(option …)`, which a row may hold
/// no value of, into `into`.
fn optionally(tree: &Syntax, under: bool, into: &mut BTreeSet<String>) {
    match tree {
        Syntax::Variable(name) if under => {
            into.insert(name.clone());
        }
        Syntax::Application(operator, operand) => {
            let option = match &**operator {
                Syntax::Reference(word) => word == "option",
                Syntax::Constant(dialog_corpus::Value::Entity(label)) => {
                    matches!(label.as_str(), "option" | "option:")
                }
                _ => false,
            };
            for item in &operand.items {
                optionally(item, under || option, into);
            }
            for value in operand.terms.values() {
                optionally(value, under || option, into);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                optionally(key, under, into);
                optionally(value, under, into);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                optionally(item, under, into);
            }
        }
        _ => {}
    }
}

/// Every event `markup` binds posts a command of `relations`, with every
/// field of it and no other, and fills a field with a variable of
/// `optional`, which a row may hold no value of, only where the command
/// declares that field optional: the page sends the command without it
/// then, and a required field would have no value to send.
fn posted(
    markup: &Syntax,
    relations: &Relations,
    optional: &BTreeSet<String>,
) -> Result<(), Error> {''')

rep('''        if claimed.contains(&given) {
            continue;
        }''',
'''        if let Some(claim) = relations
            .claims(&event.command)
            .iter()
            .filter(|claim| claim.command)
            .find_map(|claim| match &claim.value {
                Type::Record(fields)
                    if fields.iter().map(|(name, _)| name).eq(given.iter()) =>
                {
                    Some(fields)
                }
                _ => None,
            })
        {
            let empty = event.fields.iter().find_map(|(label, input)| match input {
                crate::view::Input::Variable(name) if optional.contains(name) => claim
                    .iter()
                    .find(|(field, kind)| field == label && !kind.optional)
                    .map(|_| (label, name)),
                _ => None,
            });
            if let Some((label, name)) = empty {
                return Err(Error::Refused(format!(
                    ":on{} sends :{} with :{label} ?{name}, and ?{name} is read optional, so a \\
                     row may hold no value of it, where the command declares :{label} required: \\
                     declare it `(option …)` to send the command without it, or read ?{name} \\
                     where every row has one",
                    event.kind, event.command
                )));
            }
            continue;
        }
        if claimed.contains(&given) {
            continue;
        }''')
open(p, 'w').write(s)
