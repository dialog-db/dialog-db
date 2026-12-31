//! Reading: text to forms, the notation's own data. The comment above a
//! form is sugar for its `:description`, so reading puts it in the form,
//! as a pair right after the head (`guide/src/definitions.md`,
//! "Reading"), or after an effect's `:name`, which follows its head: F2
//! of the chapter reads as
//!
//! ```clj
//! (rule (_ :grocery/toggle! {:item ?item})
//!   @name :grocery/flip
//!   :description "Toggling an item flips whether it is done."
//!   (?item :grocery/item {:done ?done})
//!   (?done boolean-not ?flipped)
//!   (assert (?item :grocery/done ?flipped)))
//! ```
//!
//! A core form, `(induce {…})` or `(deduce {…})`, takes it as a key of
//! its map. A form that already says `:description` keeps what it says.
//!
//! A fact of several relations, `(?t :todo/title ?x :todo/status
//! :todo)`, is read as one fact a relation, the set of them
//! (`design/relations/core.md`, "What stays a base form beside `do`":
//! the reader's work, not a macro's):
//!
//! ```clj
//! #{(?t :todo/title ?x) (?t :todo/status :todo)}
//! ```
//!
//! [`facts`] does it, in place, wherever the fact stands; expanding
//! starts from what it gives, and a core form's set takes the facts of
//! such a set as members of its own ([`super::Core::read`]). The parser
//! the analyzer reads a document with is the older spelling's too, which
//! has no such fact, so the split is made as a form is expanded, not as
//! the text is parsed; [`origin`] gives the way into the form as written
//! back from a way into what [`facts`] made of it.

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::{Member, Refusal, is_data, is_fact, keyword, set, subjectless};

/// The facts of one relation `fact` says, where it is a fact written
/// with several, `(?t :todo/title ?x :todo/status :todo)`, each with its
/// subject: `None` for a fact of one relation, one with no subject, or
/// what is no fact. A fact whose last relation has no value is no fact
/// of several: it is said as written, and refused where it is resolved.
pub(crate) fn several(fact: &Syntax) -> Option<Vec<Syntax>> {
    if !is_fact(fact) || subjectless(fact) || super::applied_layer(fact).is_some() {
        return None;
    }
    let Syntax::Application(subject, operand) = fact else {
        return None;
    };
    if operand.items.len() <= 2 || operand.items.len() % 2 != 0 {
        return None;
    }
    Some(
        operand
            .items
            .chunks(2)
            .map(|parts| {
                Syntax::Application(
                    subject.clone(),
                    Parameters {
                        items: parts.to_vec(),
                        terms: Default::default(),
                    },
                )
            })
            .collect(),
    )
}

/// `form` with every fact of several relations in it read as the set of
/// its facts, one a relation, in place: in a run of parts, a list and a
/// set, and as the value of a map or a field. What is quoted is
/// data, and is not read so. The fact of a `(deduce HEAD)` stays as it is
/// written: it is a rule a relation (`crate::rule`), and a set there is
/// refused.
pub fn facts(form: &Syntax) -> Syntax {
    apart(form, says_values(form))
}

/// Whether a backtick in `form` holds a value ([`Syntax::value`]), whose
/// parts are as written, and not what a rule about syntax matches or makes,
/// which is read as any other form is.
fn says_values(form: &Syntax) -> bool {
    fn about_syntax(node: &Syntax) -> bool {
        let Syntax::Application(_, operand) = node else {
            return super::expand::children(node)
                .into_iter()
                .any(|(_, part)| about_syntax(part));
        };
        if is_data(node) {
            return false;
        }
        let relation = |item: &Syntax| {
            item.as_label().is_some_and(|name| {
                name.strip_prefix("dialog/")
                    .unwrap_or(name)
                    .starts_with("syntax-")
            })
        };
        operand.items.iter().any(relation)
            || super::expand::children(node)
                .into_iter()
                .any(|(_, part)| about_syntax(part))
    }
    !about_syntax(form)
}

/// [`facts`], where what a backtick holds is as written if `values`.
fn apart(form: &Syntax, values: bool) -> Syntax {
    if let Some(each) = several(form) {
        return set(each);
    }
    match form {
        Syntax::Application(..) if form.applies() == Some(crate::primitive::QUOTE) => form.clone(),
        Syntax::Application(..) if values && is_data(form) => form.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| match several(item) {
                        Some(_) if form.applies() == Some(crate::rule::DEDUCE) => item.clone(),
                        _ => apart(item, values),
                    })
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), apart(term, values)))
                    .collect(),
            },
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| apart(item, values)).collect())
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), apart(value, values)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The one fact of several relations the set `form` was read from
/// ([`facts`]), its relations in the order of the set: `None` where `form`
/// is no set of facts of one relation about one subject.
#[cfg(feature = "repository")]
pub(crate) fn one_fact(form: &Syntax) -> Option<Syntax> {
    let Syntax::Map(members) = form else {
        return None;
    };
    if members.len() < 2 || !crate::select::is_set(form) {
        return None;
    }
    let mut about = None;
    let mut items = Vec::with_capacity(2 * members.len());
    for (_, fact) in members {
        if !is_fact(fact) || subjectless(fact) || super::applied_layer(fact).is_some() {
            return None;
        }
        let Syntax::Application(subject, operand) = fact else {
            return None;
        };
        if operand.items.len() != 2
            || !operand.terms.is_empty()
            || *about.get_or_insert(subject) != subject
        {
            return None;
        }
        items.extend(operand.items.iter().cloned());
    }
    let operand = Parameters {
        items,
        terms: Default::default(),
    };
    Some(Syntax::Application(about?.clone(), operand))
}

/// Where a part of what [`facts`] made of `written` was written: the way
/// `path` into the made form, given back as a way into `written`. A
/// fact of several relations is where its set is; a fact of the set is
/// one of its pairs, said by the pair's place, with the way inside that
/// fact. Every other way is the same in both.
pub fn origin(written: &Syntax, path: &[Segment]) -> (Path, Option<usize>, Path) {
    let mut node = written;
    let mut data = None;
    for (at, segment) in path.iter().enumerate() {
        // What a value holds after a backtick is as written.
        if is_data(node) && *data.get_or_insert_with(|| says_values(written)) {
            return (path.to_vec(), None, Vec::new());
        }
        if several(node).is_some()
            && let Segment::Value(pair) = segment
        {
            return (path[..at].to_vec(), Some(*pair), path[at + 1..].to_vec());
        }
        match super::node_at(node, std::slice::from_ref(segment)) {
            Some(next) => node = next,
            None => return (path[..at].to_vec(), None, Vec::new()),
        }
    }
    (path.to_vec(), None, Vec::new())
}

/// The way into `written` to what [`origin`] says: a way inside the
/// fact of a pair is a way inside the fact as written, its relation the
/// written fact's part `2 * pair`.
pub fn written_path(written: &Syntax, path: &[Segment]) -> Path {
    let (at, pair, inside) = origin(written, path);
    Member {
        form: Syntax::Blank,
        at,
        pair,
        made: false,
    }
    .written(&match (pair, inside.is_empty()) {
        (Some(_), true) => vec![Segment::Item(0)],
        _ => inside,
    })
}

/// The members `fact`, written at `at`, is: one a relation, each with
/// the pair it is. A fact whose last relation has no value is refused.
pub(crate) fn split(fact: &Syntax, at: &Path) -> Result<Vec<Member>, Refusal> {
    if let Some(each) = several(fact) {
        return Ok(each
            .into_iter()
            .enumerate()
            .map(|(pair, form)| Member {
                form,
                at: at.clone(),
                pair: Some(pair),
                made: false,
            })
            .collect());
    }
    if let (false, Some(operand)) = (subjectless(fact), fact.operand())
        && operand.items.len() > 2
        && operand.items.len() % 2 != 0
    {
        let mut path = at.clone();
        path.push(Segment::Item(operand.items.len() - 1));
        return Err((
            path,
            Error::Refused(format!(
                "{fact} names a relation with no value: a fact is its subject and, for each \
                 relation, the relation and its value, `(?todo :todo/title ?title)`"
            )),
        ));
    }
    Ok(vec![Member::at(fact.clone(), at.clone())])
}

/// The forms `text` holds, each with the comment above it as its
/// `:description`. A text that does not read is refused whole, as
/// [`crate::parse`] refuses it.
pub fn read(text: &str) -> Result<Vec<Syntax>, Error> {
    let (trees, written) = crate::parse_written(text)?;
    Ok(trees
        .into_iter()
        .enumerate()
        .map(|(at, tree)| {
            match crate::written::description(written.comments(&[Segment::Item(at)])) {
                Some(said) => described(tree, said),
                None => tree,
            }
        })
        .collect())
}

/// `tree` with `said` as its `:description`, where it has none.
pub(crate) fn described(mut tree: Syntax, said: String) -> Syntax {
    // What is said of a form is around it.
    if let Syntax::Said(form, relations) = tree {
        return Syntax::Said(Box::new(described(*form, said)), relations);
    }
    let text = Syntax::Constant(Value::String(said));
    let core = matches!(tree.applies(), Some("induce" | "deduce"));
    let fact = is_fact(&tree);
    let Some(operand) = tree.operand_mut() else {
        return tree;
    };
    if core {
        if let Some(Syntax::Map(entries)) = operand.items.first_mut()
            && !entries
                .iter()
                .any(|(key, _)| super::member(key) == Some("description"))
        {
            entries.push((Syntax::Reference("description".into()), text));
        }
        return tree;
    }
    let says = operand
        .items
        .iter()
        .any(|item| item.as_label() == Some("description"));
    // A fact on its own has no head to put it after: it is data, and a
    // description of data is not kept.
    if says || operand.items.is_empty() || fact {
        return tree;
    }
    operand.items.insert(1, keyword("description"));
    operand.items.insert(2, text);
    tree
}
