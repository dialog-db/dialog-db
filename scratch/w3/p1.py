p='src/phase/primitive.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert a in s, a[:60]
    s=s.replace(a,b)
rep("""    Entry {
        /// `app.list.item`.
        domain: String,
        /// `"a"`, `:todo/create` or a variable.
        key: Syntax,
    },""","""    Entry {
        /// `app.list.item`.
        domain: String,
        /// `"a"`, `:todo/create` or a variable.
        key: Syntax,
        /// Whether the key is a name, a dictionary's entry, or a
        /// position, a positional relation's member (`{position entity}`).
        by: crate::primitive::Keyed,
    },""")
rep("""            The::Entry { domain, key } => Syntax::Map(vec![
                (Syntax::Reference("domain".into()), super::keyword(domain)),
                (Syntax::Reference("name".into()), key.clone()),
            ]),""","""            The::Entry { domain, key, by } => {
                let mut entries = vec![
                    (Syntax::Reference("domain".into()), super::keyword(domain)),
                    (Syntax::Reference("name".into()), key.clone()),
                ];
                if *by == crate::primitive::Keyed::Position {
                    entries.push((Syntax::Reference("by".into()), super::keyword("position")));
                }
                Syntax::Map(entries)
            }""")
rep("""                match (entries.len(), get("domain"), get("name")) {
                    (2, Some(domain), Some(key)) => Some(The::Entry {
                        domain: domain.as_label()?.to_string(),
                        key: key.clone(),
                    }),
                    _ => None,
                }""","""                let by = match get("by") {
                    None => crate::primitive::Keyed::Name,
                    Some(by) => crate::primitive::Keyed::of(by.as_label()?)?,
                };
                let said = 2 + usize::from(get("by").is_some());
                match (entries.len(), get("domain"), get("name")) {
                    (count, Some(domain), Some(key)) if count == said => Some(The::Entry {
                        domain: domain.as_label()?.to_string(),
                        key: key.clone(),
                        by,
                    }),
                    _ => None,
                }""")
open(p,'w').write(s)
