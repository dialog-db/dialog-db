//! `rule`, the one form a rule is written in: what it concludes, then its
//! conditions.
//!
//! ```clj
//! ; Holds while the conditions hold.
//! (rule (deduce (?item :grocery/urgent true))
//!   (?item :grocery/tag* "party"))
//!
//! ; Is written once when they come to hold, and stays.
//! (rule (assert (?item :grocery/done ?next))
//!   (_ :grocery/toggle! {:item ?item})
//!   (?item :grocery/done ?done)
//!   (?done boolean-not ?next))
//! ```
//!
//! | among its parts | the rule |
//! |---|---|
//! | `(deduce HEAD)` | concludes `HEAD` while its conditions hold |
//! | `(assert FACT)`, `(retract FACT)` | writes or takes back `FACT` when they come to hold |
//! | a keyword and its value, `:description "…"` | says that of itself |
//! | anything else | reads it: a condition |
//!
//! The parts stand in any order. A rule that has a `deduce` beside an
//! `assert` or a `retract` is refused, and so is one that has none of the
//! three. Several `deduce`s are as many rules, one a conclusion, each of
//! the same conditions: `(rule (deduce A) (deduce B) C)` and the two rules
//! `(rule (deduce A) C)` and `(rule (deduce B) C)` are stored as the same
//! two. So `@name` names each of them, and what is asked of one definition
//! is asked of each.
//!
//! [`read`] gives the form every later phase reads of one that deduces,
//! [`WHILE`], a word no author can write, ahead of the conclusion. [`Syntax`]
//! prints it as the `rule` it is ([`written`]). One that writes is read as it
//! is written (`phase/expand/word/effect.rs`).

#[cfg(feature = "repository")]
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
// older-words: the form that this one replaced is refused here.
use crate::form::{Form, Part};
use crate::parse::Parsed;
use crate::phase::expand::SEVERAL;
use crate::syntax::{Parameters, Syntax, WHILE};
use crate::written::{Note, Path, Segment, Slot, Written};

/// The word a rule is written with.
pub(crate) const RULE: &str = "rule";

/// What a rule concludes by, while its conditions hold.
const DEDUCE: &str = "deduce";

/// A rule of one conclusion as the later phases read it, and where each part of
/// it was written: the way to it now, and in the form written.
struct Read {
    form: Syntax,
    from: Vec<(Path, Path)>,
}

/// A part of a rule, and the way to it in the rule as written.
type Placed<'a> = (Path, &'a Syntax);

/// The parts of `(rule …)`, by what each is.
#[derive(Default)]
struct Parts<'a> {
    /// The head of each `(deduce HEAD)`.
    deduced: Vec<Placed<'a>>,
    /// Each `(assert FACT)` and `(retract FACT)`.
    writes: Vec<Placed<'a>>,
    /// Each keyword and the value after it, one after the other.
    attributes: Vec<Placed<'a>>,
    /// The rest.
    conditions: Vec<Placed<'a>>,
}

impl<'a> Parts<'a> {
    fn of(form: &Syntax, operand: &'a Parameters) -> Result<Parts<'a>, Error> {
        if let Some((label, item)) = operand.terms.iter().next() {
            return Err(crate::pattern::named_part(label, item));
        }
        let mut parts = Parts::default();
        let mut items = operand.items.iter().enumerate();
        while let Some((at, item)) = items.next() {
            let placed = (vec![Segment::Item(at)], item);
            if item.as_label().is_some() {
                parts.attributes.push(placed);
                let value = items.next();
                parts
                    .attributes
                    .extend(value.map(|(at, value)| (vec![Segment::Item(at)], value)));
                continue;
            }
            match item.applies() {
                Some(DEDUCE) => {
                    let mut way = placed.0;
                    way.push(Segment::Item(0));
                    parts.deduced.push((way, deduced(item)?));
                }
                // An `uninstall` is no part of a rule either: what reads one
                // that writes refuses it.
                Some("assert" | "assert*" | "retract" | "retract*" | "uninstall") => {
                    parts.writes.push(placed)
                }
                _ => parts.conditions.push(placed),
            }
        }
        match (parts.deduced.is_empty(), parts.writes.is_empty()) {
            (false, false) => Err(Error::Refused(format!(
                "{form} both deduces and writes: what `(deduce …)` concludes holds only while the \
                 conditions do, and what `(assert …)` or `(retract …)` writes stays. Write two \
                 rules, one with each"
            ))),
            (true, true) => Err(Error::Refused(format!(
                "{form} concludes nothing: beside its conditions a rule has what it concludes while \
                 they hold, `(deduce (?item :grocery/urgent true))`, or what it writes when they \
                 come to hold, `(assert …)` or `(retract …)`"
            ))),
            _ => Ok(parts),
        }
    }
}

/// The one head of `(deduce HEAD)`.
fn deduced(part: &Syntax) -> Result<&Syntax, Error> {
    match part.operand() {
        Some(Parameters { items, terms }) if terms.is_empty() && items.len() == 1 => Ok(&items[0]),
        _ => Err(Error::Refused(format!(
            "{part} is no one conclusion: a rule deduces one fact a `(deduce …)`, so write each \
             in its own, and its conditions beside it"
        ))),
    }
}

/// `form` as the later phases read it, where it is a `(rule …)` that deduces;
/// `None` for any other form. One of several conclusions is several forms
/// ([`SEVERAL`]).
pub(crate) fn read(form: &Syntax) -> Result<Option<Syntax>, Error> {
    let mut rules = placed(form)?;
    Ok(match rules.len() {
        0 | 1 => rules.pop().map(|rule| rule.form),
        _ => {
            let forms = rules.into_iter().map(|rule| rule.form).collect();
            Some(crate::phase::apply(SEVERAL, forms))
        }
    })
}

/// The rules `form` is, each as [`read`] gives it, or `form` as it is where it
/// is no rule that deduces, or one that is refused.
#[cfg(feature = "repository")]
pub(crate) fn each(form: &Syntax) -> Vec<Cow<'_, Syntax>> {
    match placed(form) {
        Ok(rules) if !rules.is_empty() => {
            (rules.into_iter().map(|rule| Cow::Owned(rule.form))).collect()
        }
        _ => vec![Cow::Borrowed(form)],
    }
}

/// `form` as [`read`] gives it, or as it is where it is no rule, or one
/// that is refused.
#[cfg(feature = "repository")]
pub(crate) fn lenient(form: &Syntax) -> Cow<'_, Syntax> {
    match read(form) {
        Ok(Some(read)) => Cow::Owned(read),
        _ => Cow::Borrowed(form),
    }
}

/// The rules `form` is, one a conclusion: none where it is no `(rule …)`, or
/// one that writes.
fn placed(form: &Syntax) -> Result<Vec<Read>, Error> {
    if let Syntax::Said(inner, said) = form {
        let said = |read: Read| Read {
            form: Syntax::Said(Box::new(read.form), said.clone()),
            from: read.from,
        };
        return Ok(placed(inner)?.into_iter().map(said).collect());
    }
    let Some(operand) = form.operand().filter(|_| form.applies() == Some(RULE)) else {
        return Ok(Vec::new());
    };
    let Parts {
        deduced,
        attributes,
        conditions,
        ..
    } = Parts::of(form, operand)?;
    let Some((_, head)) = deduced.first() else {
        return Ok(Vec::new());
    };
    if conditions.is_empty() {
        return Err(Error::Refused(format!(
            "{form} has no condition: a rule holds while something does. What always holds is \
             stored, `(assert {head})`"
        )));
    }
    let rules = deduced.into_iter().map(|head| {
        let after = attributes.iter().chain(&conditions).cloned();
        applied(WHILE, std::iter::once(head).chain(after).collect())
    });
    Ok(rules.collect())
}

/// `word` applied to `parts`.
fn applied(word: &str, parts: Vec<Placed<'_>>) -> Read {
    let mut from = Vec::with_capacity(parts.len());
    let mut items = Vec::with_capacity(parts.len());
    for (at, (was, part)) in parts.into_iter().enumerate() {
        from.push((vec![Segment::Item(at)], was));
        items.push(part.clone());
    }
    Read {
        form: crate::phase::apply(word, items),
        from,
    }
}

/// Each `(rule …)` that deduces among the trees of `parsed` as the later phases
/// read it: as many forms as it has conclusions, each with where its parts were
/// written. One that is refused is left as it is: it is refused where forms are
/// expanded.
///
/// What is then said of the forms is said of the text again by what this gives.
pub(crate) fn take(parsed: &mut Parsed) -> Taken {
    let rules: Vec<Vec<Read>> = (parsed.trees.iter())
        .map(|tree| placed(tree).unwrap_or_default())
        .collect();
    if rules.iter().all(Vec::is_empty) {
        return Taken::default();
    }
    let mut forms = Vec::new();
    let mut trees = Vec::new();
    let mut texts = BTreeMap::new();
    for (at, (tree, rules)) in std::mem::take(&mut parsed.trees)
        .into_iter()
        .zip(rules)
        .enumerate()
    {
        if rules.is_empty() {
            forms.push((at, Vec::new()));
            trees.push(tree);
        } else {
            texts.insert(at, tree);
        }
        for rule in rules {
            forms.push((at, rule.from));
            trees.push(rule.form);
        }
    }
    parsed.trees = trees;
    let read = parsed.written.of_rules(&forms);
    let written = std::mem::replace(&mut parsed.written, read);
    Taken {
        forms,
        texts,
        written,
    }
}

/// What [`take`] did to the forms of a text.
#[derive(Debug, Default)]
pub(crate) struct Taken {
    /// Of each form, the place in the text of the one it came of, and where each
    /// part of it is now and was written: nothing for one that stands as it is.
    /// Empty where every form does.
    forms: Vec<(usize, Vec<(Path, Path)>)>,
    /// Each form that was changed, as the text has it, by its place there.
    texts: BTreeMap<usize, Syntax>,
    /// What the text's own trees left out of it.
    written: Written,
}

impl Taken {
    /// What the text's own trees left out of it, where a form was changed.
    pub(crate) fn written(self) -> Option<Written> {
        (!self.forms.is_empty()).then_some(self.written)
    }

    /// The place in the text of the form that the one at `at` came of.
    pub(crate) fn form(&self, at: usize) -> usize {
        self.forms.get(at).map_or(at, |(from, _)| *from)
    }

    /// The form at `at` of the text, where it was changed.
    #[cfg(feature = "repository")]
    pub(crate) fn text(&self, at: usize) -> Option<&Syntax> {
        self.texts.get(&at)
    }

    /// The way in the text to the part that `path` is the way to in the forms.
    pub(crate) fn way(&self, path: &[Segment]) -> Path {
        let Some((Segment::Item(at), within)) = path.split_first() else {
            return path.to_vec();
        };
        let Some((form, from)) = self.forms.get(*at) else {
            return path.to_vec();
        };
        let mut way = vec![Segment::Item(*form)];
        match from.iter().find(|(now, _)| within.starts_with(now)) {
            Some((now, was)) => {
                way.extend_from_slice(was);
                way.extend_from_slice(&within[now.len()..]);
            }
            None => way.extend_from_slice(within),
        }
        way
    }

    /// The forms that came of the text's forms at `of`.
    pub(crate) fn of(&self, of: &BTreeSet<usize>) -> BTreeSet<usize> {
        match self.forms.is_empty() {
            true => of.clone(),
            false => (self.forms.iter().enumerate())
                .filter(|(_, (from, _))| of.contains(from))
                .map(|(at, _)| at)
                .collect(),
        }
    }

    /// The forms that stand with one of `refused`, of one rule of the text, and
    /// are not refused themselves: a rule is refused whole.
    pub(crate) fn beside(&self, refused: &BTreeSet<usize>) -> BTreeSet<usize> {
        if self.forms.is_empty() {
            return BTreeSet::new();
        }
        let of = refused.iter().map(|at| self.form(*at)).collect();
        self.of(&of).difference(refused).copied().collect()
    }
}

impl Written {
    /// What this says of the forms that [`take`] made of a text's, each by the
    /// place of the one it came of and where its parts are now and were.
    fn of_rules(&self, forms: &[(usize, Vec<(Path, Path)>)]) -> Written {
        let mut notes = BTreeMap::new();
        for (at, (form, from)) in forms.iter().enumerate() {
            let root = vec![Segment::Item(*form)];
            let theirs = (self.notes.range(root.clone()..))
                .take_while(|(path, _)| path.starts_with(&root))
                .map(|(path, note)| (&path[1..], note));
            let mut keep = |way: &[Segment], within: &[Segment], note: Note| {
                let mut path = vec![Segment::Item(at)];
                path.extend_from_slice(way);
                path.extend_from_slice(within);
                notes.insert(path, note);
            };
            for (path, note) in theirs {
                // What is said of the form stands beside its parts.
                let said = matches!(path.first(), Some(Segment::Said(..)));
                if from.is_empty() || said {
                    keep(path, &[], note.clone());
                } else if path.is_empty() {
                    let mut note = note.clone();
                    note.order = (0..from.len())
                        .map(|at| Slot::Item { at, of: None })
                        .collect();
                    keep(path, &[], note);
                } else {
                    for (now, was) in from.iter().filter(|(_, was)| path.starts_with(was)) {
                        keep(now, &path[was.len()..], note.clone());
                    }
                }
            }
        }
        Written {
            notes,
            made: forms.iter().map(|(form, _)| self.form_of(*form)).collect(),
            trailing: self.trailing.clone(),
            end: self.end,
            commas: self.commas.clone(),
            refused: self.refused,
        }
    }
}

/// The refusal of `(assert HEAD premise…)`, showing the rule it was.
pub(crate) fn premised(operand: &Parameters) -> Error {
    let rule = crate::phase::apply(WHILE, operand.items.clone());
    Error::Retired(
        "`(assert HEAD premise…)`".to_string(),
        format!(
            "the same rule is `{rule}`. To store each of several facts, write each in its own \
             `(assert …)`"
        ),
    )
}

/// The `(rule (deduce HEAD) condition…)` that says `form`, one [`read`] gave or
/// a word of Dialog's own made. `None` where `form` is none.
pub(crate) fn written(form: &Syntax) -> Option<Form> {
    let operand = form.operand().filter(|_| form.applies() == Some(WHILE))?;
    let (head, after) = operand.items.split_first()?;
    let deduced = Form::Application(
        Box::new(Form::symbol(DEDUCE)),
        vec![Part::Bare(head.form())],
    );
    let parts = std::iter::once(deduced).chain(after.iter().map(Syntax::form));
    let parts = parts.map(Part::Bare).collect();
    Some(Form::Application(Box::new(Form::symbol(RULE)), parts))
}
