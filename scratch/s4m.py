p='rust/dialog-notation/src/phase/view.rs'
s=open(p).read()
start=s.index('/// `tree`, a `view` whose markup repeats a part or places the markup of')
end=s.index('/// The short name of the relation `tree`, a view kept as a shape,')
new='''/// `tree`, a `view` whose markup repeats a part or places the markup of
/// a view of `relations` kept as a shape, as the view whose head holds
/// its markup ([`inlined`]); `None` for any other form, which expands as
/// it is.
pub(crate) fn shaped(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    if tree.applies() != Some("view") {
        return Ok(None);
    }
    let Syntax::Application(word, operand) = tree else {
        return Ok(None);
    };
    let items = &operand.items;
    let Some(head) = items.first() else {
        return Ok(None);
    };
    // The attributes written after the head, each a key and its value.
    let mut from = 1;
    while from + 1 < items.len() && !matches!(items[from], Syntax::Application(..)) {
        from += 2;
    }
    let Some((head, premises)) = inlined(head, &items[from..], relations)
        .map_err(|(at, error)| (vec![Segment::Item(from + at)], error))?
    else {
        return Ok(None);
    };
    let mut rewritten = vec![head];
    rewritten.extend(items[1..from].iter().cloned());
    rewritten.extend(premises);
    Ok(Some(Syntax::Application(
        word.clone(),
        Parameters {
            items: rewritten,
            terms: operand.terms.clone(),
        },
    )))
}

/// A view's `head`, `(?s :rel {:html ?h})`, and its `premises`, where its
/// markup, `(?h = MARKUP)`, repeats a part or places the markup of a view
/// of `relations` kept as a shape: the head with the markup in it, each
/// handler the event a page posts ([`events`]), and the premises but the
/// markup's. `None` where it does neither; a refusal says the premise it
/// is of, by its index.
pub(crate) fn inlined(
    head: &Syntax,
    premises: &[Syntax],
    relations: &Relations,
) -> Result<Option<(Syntax, Vec<Syntax>)>, (usize, Error)> {
    let Syntax::Application(subject, parts) = head else {
        return Ok(None);
    };
    let [relation, value] = parts.items.as_slice() else {
        return Ok(None);
    };
    if !parts.terms.is_empty() || relation.as_label().is_none() {
        return Ok(None);
    }
    let (Some(html), Syntax::Map(entries)) = (html_of(value), value) else {
        return Ok(None);
    };
    let Some(at) = markup_at(premises, html) else {
        return Ok(None);
    };
    let Some((_, _, markup)) = formula_parts(&premises[at]) else {
        return Ok(None);
    };
    let placed = names(markup);
    let calls = premises
        .iter()
        .filter_map(|premise| called(premise, relations))
        .any(|bound| !bound.is_disjoint(&placed));
    if !crate::view::shape::repeats(markup) && !calls {
        return Ok(None);
    }
    let lowered = events(markup).map_err(|error| (at, error))?;
    let value = Syntax::Map(
        entries
            .iter()
            .map(|(key, entry)| match entry {
                Syntax::Variable(name) if name == html => (key.clone(), lowered.clone()),
                _ => (key.clone(), entry.clone()),
            })
            .collect(),
    );
    let head = Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![relation.clone(), value],
            terms: Default::default(),
        },
    );
    let rest = premises
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != at)
        .map(|(_, premise)| premise.clone())
        .collect();
    Ok(Some((head, rest)))
}

'''
s=s[:start]+new+s[end:]
open(p,'w').write(s)

p='rust/dialog-notation/src/phase/prelude.clj'
s=open(p).read()
start=s.index('; A view whose markup repeats a part, `(... X)`, is two rules: one folds')
end=s.index('; A view expands as a concept does: its markup is an `=` constraint')
s=s[:start]+'''; A view whose markup repeats a part, `(... X)`, is the view whose head
; holds its markup (`syntax/view`), each handler in it the event a page
; posts: one rule, whose value is kept as its shape (`view/shape.rs`),
; and expanded by the rules below.
(deduce {:when   #{(expand (view (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   ({:head (?subject ?relation ?value) :body [... ?premise]}
                    syntax/view
                    {:head ?head :body [... ?rest]})}
         :assert #{(syntax (view ?head ... {?key ?attribute} ... ?rest))}
         :name   :repeat})

'''+s[end:]
open(p,'w').write(s)
