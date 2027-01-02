//! Dialog's own written forms, `rule` and `deduce`, each expanded by Rust: one module a word, one function a
//! step.
//!
//! The rules about syntax a library or a document writes are evaluated by
//! [`crate::syntax_rules`]. Dialog's own words are not among them yet,
//! and cannot all be:
//!
//! | word | what keeps it from being a rule about syntax |
//! |---|---|
//! | `rule` with a `deduce` | A rule about syntax is itself written as one, or as a `deduce`, so one of the two is expanded before any rule is there to do it. A rule gives the `deduce` and no claim, and a relation with no claim is refused, `Undeclared`. Its two electors, `(max ?rank)` and `(min ?rank)` in a head, name relations by a hash of the one it concludes, which no rule computes ([#1413](https://github.com/dialog-db/dialog-db/issues/1413)). |
//! | `rule` that writes | A rule for it is written and passes, but for the engine evaluating alone, which does not read a gathered set beside the other members of a set. |
//! | `deduce` with its head first, `deduce*` | They are refused ([#1625](https://github.com/dialog-db/dialog-db/issues/1625)). |
//! | `view/html` | It checks a tree of any depth, which no rule does ([#1238](https://github.com/dialog-db/dialog-db/issues/1238)): a [`Macro`](super::Macro), in `phase/view.rs`. |
//!
//! A word becomes a rule by taking its line out of [`WORDS`] and its
//! module away; nothing else asks how a word is expanded. `syntax-expand`
//! inside a query (`supplied.rs`) then has to be given the rules in force,
//! which it has no session to read.
//!
//! What a word makes is what its author could have written, in core forms
//! or in other words, and it is expanded in turn.

use std::collections::{BTreeSet, HashMap};

use crate::Error;
use crate::rule::{ASKED, RULE, SELECT};
use crate::syntax::{Parameters, Syntax, WHILE, numbered};

use super::super::member_key;
use super::is_shaped;

pub(crate) mod conclude;
pub(crate) mod deduce;
mod effect;

/// What a word makes of a form in one step.
#[derive(Clone, Debug)]
pub(super) struct Made {
    /// What the step is called, `rule`, `deduce` for the one that concludes a
    /// rule's head, or `bound` for the step of a rule
    /// that puts a list in its head.
    pub(super) step: &'static str,
    /// The forms it becomes, in order.
    pub(super) forms: Vec<Syntax>,
}

impl Made {
    fn one(step: &'static str, form: Syntax) -> Option<Made> {
        Some(Made {
            step,
            forms: vec![form],
        })
    }
}

/// What a word refuses: the part of the form, and why.
pub(super) type Refused = Box<(Syntax, Error)>;

/// What one step of a word makes of a form of it, `None` where the form
/// stands as it is. A variable of the word's own is named apart by the
/// tag, as `?slot[0]`.
type Expand = fn(form: &Syntax, tag: &str) -> Result<Option<Made>, Refused>;

/// Dialog's own words and what expands each. `view/html` is a
/// [`Macro`](super::Macro) and not among them.
const WORDS: [(&str, Expand); 6] = [
    (WHILE, conclude::expand),
    ("deduce", deduce::expand),
    ("deduce*", deduce::expand),
    (RULE, rule),
    (ASKED, query),
    (SELECT, select),
];

/// `(query …)`, which is read where a text is taken: one that is there still is
/// refused.
fn query(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    let read = crate::rule::asked(form).map_err(|error| refused(form, error))?;
    Ok(read.and_then(|read| Made::one(ASKED, read)))
}

/// `(select …)`, which a fact and a `(query …)` ask in its place.
fn select(form: &Syntax, _: &str) -> Result<Option<Made>, Refused> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    Err(refused(form, crate::rule::selected(operand)))
}

/// `(rule …)`: one that deduces, which a rule about syntax gave, as the
/// later phases read it, and one that writes as the `induce` it is.
fn rule(form: &Syntax, tag: &str) -> Result<Option<Made>, Refused> {
    let Some(read) = crate::rule::read(form).map_err(|error| refused(form, error))? else {
        return effect::expand(form, tag);
    };
    Ok(Made::one(RULE, read))
}

/// Whether `word` is one of [`WORDS`].
pub(super) fn is_word(word: &str) -> bool {
    WORDS.iter().any(|(own, _)| *own == word)
}

/// What the word `form` applies makes of it in one step; `None` where it
/// applies none of [`WORDS`], or stands as it is.
pub(super) fn expand(form: &Syntax, tag: &str) -> Result<Option<Made>, Refused> {
    let Some((_, expand)) = form
        .applies()
        .and_then(|word| WORDS.iter().find(|(own, _)| *own == word))
    else {
        return Ok(None);
    };
    expand(form, tag)
}

/// The parts of `(word head :key value… part…)`.
struct Parts<'a> {
    head: &'a Syntax,
    /// The attributes, each a keyword and its value, right after the head.
    attributes: Vec<(&'a Syntax, &'a Syntax)>,
    /// The parts after them.
    body: &'a [Syntax],
}

/// `operand` as a word's parts; `None` where it has no head.
fn parts(operand: &Parameters) -> Option<Parts<'_>> {
    let (head, mut body) = operand.items.split_first()?;
    let mut attributes = Vec::new();
    while let [key, value, after @ ..] = body
        && key.as_label().is_some()
    {
        attributes.push((key, value));
        body = after;
    }
    Some(Parts {
        head,
        attributes,
        body,
    })
}

/// Refused where `operand`, of `form`, has a part written with a name,
/// `(concept {:of head :name x})`: what `form` becomes has no place for it.
fn unnamed(form: &Syntax, operand: &Parameters) -> Result<(), Refused> {
    match operand.terms.iter().next() {
        Some((label, item)) => Err(refused(form, crate::pattern::named_part(label, item))),
        None => Ok(()),
    }
}

fn refused(part: &Syntax, error: Error) -> Refused {
    Box::new((part.clone(), error))
}

/// `part`, refused for `why`: the part as written, and what is wrong with
/// it.
fn wrong(part: &Syntax, why: &str) -> Refused {
    refused(part, Error::Refused(format!("{part} {why}")))
}

/// Whether `part` is a fact, or the set a fact of several relations is read
/// as.
fn is_fact(part: &Syntax) -> bool {
    is_shaped("fact", part)
}

/// The set of `members`, each once, in the order written.
fn set(members: Vec<Syntax>) -> Syntax {
    let mut kept: Vec<Syntax> = Vec::with_capacity(members.len());
    let mut seen: HashMap<u64, Vec<usize>> = HashMap::new();
    for member in members {
        let alike = seen.entry(numbered(&member)).or_default();
        if !alike.iter().any(|at| kept[*at] == member) {
            alike.push(kept.len());
            kept.push(member);
        }
    }
    super::super::set(kept)
}

/// `(word {:when … … :key value…})`, `form` made the core form of `word`:
/// `parts` by their keys, and the attributes written after the head. A key
/// said twice is refused.
fn core(
    form: &Syntax,
    word: &str,
    parts: Vec<(&str, Syntax)>,
    attributes: &[(&Syntax, &Syntax)],
) -> Result<Syntax, Refused> {
    let mut entries: Vec<(Syntax, Syntax)> = parts
        .into_iter()
        .map(|(key, value)| (member_key(key), value))
        .collect();
    let mut said: BTreeSet<String> = entries
        .iter()
        .filter_map(|(key, _)| super::super::member(key).map(str::to_string))
        .collect();
    for (key, value) in attributes {
        let label = key.as_label().unwrap_or_default();
        if !said.insert(label.to_string()) {
            // The rule of an `assert` is called by its relation, so a name
            // among its parts is a second one: it goes after `@name`.
            if label == "name" {
                return Err(refused(value, Error::NameWithin(value.to_string())));
            }
            return Err(refused(
                form,
                Error::Refused(format!(
                    "{form} says the key :{label} twice: an attribute is written once, and \
                     `:when`, `:assert` and the rest of the rule are what the form's own \
                     parts say"
                )),
            ));
        }
        entries.push((member_key(label), (*value).clone()));
    }
    Ok(crate::pattern::called(super::super::apply(
        word,
        vec![Syntax::Map(entries)],
    )))
}

/// `attributes` as they are written after a head.
fn written(attributes: &[(&Syntax, &Syntax)]) -> impl Iterator<Item = Syntax> {
    attributes
        .iter()
        .flat_map(|(key, value)| [(*key).clone(), (*value).clone()])
}
