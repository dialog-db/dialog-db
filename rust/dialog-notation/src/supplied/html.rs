//! A view as an author writes one, `(view/html (?i :item/row [:li ?t])
//! premise…)`, and as the rule it is, `(assert (?i :item/row {:html [:li ?t]})
//! premise…)`.

use crate::Error;
use crate::pattern::{REST, rest_of};
use crate::phase::apply;
#[cfg(feature = "repository")]
use crate::phase::member;
use crate::phase::view::HTML;
use crate::syntax::{Parameters, Syntax};

/// The key a view keeps its markup under.
const MARKUP: &str = "html";

/// `form`, a rule, as the view it is: one whose value is markup and nothing
/// beside it.
#[cfg(feature = "repository")]
pub(super) fn view(form: &Syntax) -> Option<Syntax> {
    let head = |value: &Syntax| match value {
        Syntax::Map(entries) => match entries.as_slice() {
            [(key, markup @ Syntax::Tuple(_))] if member(key) == Some(MARKUP) => {
                Some(markup.clone())
            }
            _ => None,
        },
        _ => None,
    };
    reworded(form, "assert", HTML, &head)
}

/// `pattern`, where it is written as a view, as the rule a view is. `_` or
/// `... _` where the head stands is of every view.
pub(crate) fn rule(pattern: &Syntax) -> Result<Syntax, Error> {
    let Syntax::Application(word, operand) = pattern else {
        return Ok(pattern.clone());
    };
    if !matches!(&**word, Syntax::Reference(word) if word == HTML) {
        return Ok(pattern.clone());
    }
    let marked = |markup: &Syntax| {
        let key = Syntax::Reference(MARKUP.into());
        Some(Syntax::Map(vec![(key, markup.clone())]))
    };
    let any = || {
        Syntax::Application(
            Box::new(Syntax::Blank),
            Parameters {
                items: vec![
                    Syntax::Blank,
                    Syntax::Map(vec![(Syntax::Reference(MARKUP.into()), Syntax::Blank)]),
                ],
                terms: Default::default(),
            },
        )
    };
    let items = operand.items.as_slice();
    let premises = match items {
        [Syntax::Blank, premises @ ..] => Some(premises),
        [first, ..] if rest_of(first).is_some() => Some(items),
        [Syntax::Reference(dots), ..] if dots == REST => Some(items),
        _ => None,
    };
    if let Some(premises) = premises {
        let items = std::iter::once(any()).chain(premises.iter().cloned());
        return Ok(apply("assert", items.collect()));
    }
    reworded(pattern, HTML, "assert", &marked).ok_or_else(|| {
        Error::Unsupported(format!(
            "{pattern}: the head of a view is one relation of one subject and its markup, \
             `(view/html (_ :item/row [:li ... _]) ... _)`; write `_` for any of the three, or \
             for the head"
        ))
    })
}

/// `form` of the word `from` as one of the word `to`, with the value of its
/// head as `value` has it.
fn reworded(
    form: &Syntax,
    from: &str,
    to: &str,
    value: &dyn Fn(&Syntax) -> Option<Syntax>,
) -> Option<Syntax> {
    let Syntax::Application(word, operand) = form else {
        return None;
    };
    if !matches!(&**word, Syntax::Reference(word) if word == from) {
        return None;
    }
    let (head, premises) = operand.items.split_first()?;
    let Syntax::Application(subject, said) = head else {
        return None;
    };
    let [relation, held] = said.items.as_slice() else {
        return None;
    };
    let head = Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![relation.clone(), value(held)?],
            terms: said.terms.clone(),
        },
    );
    let items = std::iter::once(head).chain(premises.iter().cloned());
    Some(apply(to, items.collect()))
}
