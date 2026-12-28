//! A view as an author writes one, `(view/html (?i :item/row [:li ?t])
//! premise…)`, and as the rule it is, `(assert (?i :item/row {:html [:li ?t]})
//! premise…)`.

use crate::phase::view::HTML;
use crate::phase::{apply, member};
use crate::syntax::{Parameters, Syntax};

/// The key a view keeps its markup under.
const MARKUP: &str = "html";

/// `form`, a rule, as the view it is: one whose value is markup and nothing
/// beside it.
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

/// `pattern`, where it is written as a view, as the rule a view is.
pub(crate) fn rule(pattern: &Syntax) -> Syntax {
    let head = |markup: &Syntax| {
        let key = Syntax::Reference(MARKUP.into());
        Some(Syntax::Map(vec![(key, markup.clone())]))
    };
    reworded(pattern, HTML, "assert", &head).unwrap_or_else(|| pattern.clone())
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
