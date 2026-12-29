//! A view as an author writes one, `(view/html (?i :item/row [:li ?t])
//! premise…)`, and as the rule it is, `(rule (deduce (?i :item/row {:html
//! [:li ?t]})) premise…)`.

use crate::Error;
use crate::pattern::{REST, rest_of};
use crate::phase::apply;
use crate::phase::view::HTML;
#[cfg(feature = "repository")]
use crate::phase::{member, wrapped};
use crate::syntax::{Parameters, Syntax};

/// The key a view keeps its markup under.
const MARKUP: &str = "html";

/// What a rule concludes is said with it.
const DEDUCE: &str = "deduce";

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
    if form.applies() != Some("rule") {
        return None;
    }
    let (deduced, premises) = form.operand()?.items.split_first()?;
    let head = valued(wrapped(deduced, DEDUCE)?, &head)?;
    let items = std::iter::once(head).chain(premises.iter().cloned());
    Some(apply(HTML, items.collect()))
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
        let markup = Syntax::Map(vec![(Syntax::Reference(MARKUP.into()), Syntax::Blank)]);
        Syntax::Application(
            Box::new(Syntax::Blank),
            Parameters {
                items: vec![Syntax::Blank, markup],
                terms: Default::default(),
            },
        )
    };
    let items = operand.items.as_slice();
    let read = match items {
        [Syntax::Blank, premises @ ..] => Some((any(), premises)),
        [first, ..] if rest_of(first).is_some() => Some((any(), items)),
        [Syntax::Reference(dots), ..] if dots == REST => Some((any(), items)),
        [head, premises @ ..] => valued(head, &marked).map(|head| (head, premises)),
        [] => None,
    };
    let Some((head, premises)) = read else {
        return Err(Error::Unsupported(format!(
            "{pattern}: the head of a view is one relation of one subject and its markup, \
             `(view/html (_ :item/row [:li ... _]) ... _)`; write `_` for any of the three, or \
             for the head"
        )));
    };
    let items = std::iter::once(apply(DEDUCE, vec![head])).chain(premises.iter().cloned());
    Ok(apply("rule", items.collect()))
}

/// The fact `head`, of one relation, with its value as `value` has it.
fn valued(head: &Syntax, value: &dyn Fn(&Syntax) -> Option<Syntax>) -> Option<Syntax> {
    let Syntax::Application(subject, said) = head else {
        return None;
    };
    let [relation, held] = said.items.as_slice() else {
        return None;
    };
    Some(Syntax::Application(
        subject.clone(),
        Parameters {
            items: vec![relation.clone(), value(held)?],
            terms: said.terms.clone(),
        },
    ))
}
