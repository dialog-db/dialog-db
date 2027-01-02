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
//! three. Several `deduce`s are one rule that concludes several facts of the
//! same conditions, and so is a `deduce` of a fact of several relations:
//! `(rule (deduce (?item :grocery/urgent true)) (deduce (?item :grocery/tag*
//! "party")) C)`, `(rule (deduce (?item :grocery/urgent true :grocery/tag*
//! "party")) C)` and the map `(deduce {:when #{C} :assert #{…}})` of those two
//! facts are stored as the same one.
//!
//! [`read`] gives the form every later phase reads of one that deduces,
//! [`WHILE`], a word no author can write, ahead of the conclusion, a fact or
//! the set of several ([`conclusions`]). [`Syntax`]
//! prints it as the `rule` it is ([`written`]). One that writes is read as it
//! is written (`phase/expand/word/effect.rs`).

#[cfg(feature = "repository")]
use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::Error;
// older-words: the form that this one replaced is refused here.
use crate::form::{Form, Part};
use crate::parse::Parsed;
use crate::phase::{members, set};
use crate::syntax::{ASK, Parameters, QUERY, Syntax, WHILE};
use crate::written::{Note, Path, Segment, Slot, Written};

/// The word a rule is written with.
pub(crate) const RULE: &str = "rule";

/// The word a rule that is asked once and not kept is written with.
pub(crate) const ASKED: &str = "query";

/// What a rule concludes by, while its conditions hold.
pub(crate) const DEDUCE: &str = "deduce";

/// A rule as the later phases read it, and where each part of
/// it was written: the way to it now, and in the form written.
struct Read {
    form: Syntax,
    from: Vec<(Path, Path)>,
}

/// A part of a rule, and the way to it in the rule as written.
type Placed<'a> = (Path, &'a Syntax);

/// One conclusion of a rule: the fact, and of it and each of its parts the way
/// to it in the fact and in the rule as written.
type Concluded = (Syntax, Vec<(Path, Path)>);

/// The parts of `(rule …)` or `(query …)`, by what each is.
#[derive(Default)]
struct Parts<'a> {
    /// The head of each `(deduce HEAD)`, a fact of one relation or of several.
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
        if form.applies() == Some(ASKED) {
            return match (parts.writes.first(), parts.deduced.is_empty()) {
                (Some((_, write)), _) => Err(Error::Refused(format!(
                    "{form} writes: a query shows what its `(deduce …)` concludes and keeps \
                     nothing, and what {write} would write it can't show yet. Say what it would \
                     write as what it concludes, `(deduce (?item :my/change …))`"
                ))),
                (None, true) => Err(unconcluded(form, &parts.conditions)),
                (None, false) => Ok(parts),
            };
        }
        match (parts.deduced.is_empty(), parts.writes.is_empty()) {
            (false, false) => Err(Error::Refused(format!(
                "{form} both deduces and writes: what `(deduce …)` concludes holds only while the \
                 conditions do, and what `(assert …)` or `(retract …)` writes stays. Write two \
                 rules, one with each"
            ))),
            (true, true) => Err(Error::Refused(match misspelled(&parts.conditions) {
                Some((word, near)) => format!(
                    "a rule concludes or writes something, and nothing defines `{word}`: did you \
                     mean `{near}`?"
                ),
                None => format!(
                    "{form} concludes nothing: beside its conditions a rule has what it concludes while \
                 they hold, `(deduce (?item :grocery/urgent true))`, or what it writes when they \
                 come to hold, `(assert …)` or `(retract …)`"
                ),
            })),
            _ => Ok(parts),
        }
    }
}

/// The word among `conditions` that may be a slip for one that concludes or
/// writes, and that one.
fn misspelled<'a>(conditions: &[Placed<'a>]) -> Option<(&'a str, &'static str)> {
    conditions.iter().find_map(|(_, part)| {
        let word = part.applies()?;
        let near = crate::meant::near(word, [DEDUCE, "assert", "retract"].into_iter())?;
        Some((word, near))
    })
}

/// The refusal of `form`, a query of `conditions` that does not say what it
/// shows.
fn unconcluded(form: &Syntax, conditions: &[Placed<'_>]) -> Error {
    if let Some((word, near)) = misspelled(conditions) {
        return Error::Refused(format!(
            "a query shows what it concludes, and nothing defines `{word}`: did you mean `{near}`?"
        ));
    }
    let asked = |(_, one): &Placed<'_>| crate::phase::is_fact(one);
    match conditions {
        [fact] if asked(fact) => Error::Refused(format!(
            "{form} says only what it reads: one relation is asked for by itself, `{}`",
            fact.1
        )),
        _ => Error::Refused(format!(
            "{form} does not say what it shows: beside its conditions a query has what it \
             concludes of them, `(query (deduce (?item :my/answer ?name)) (?item :grocery/name \
             ?name) …)`"
        )),
    }
}

/// The one head of `(deduce HEAD)`.
fn deduced(part: &Syntax) -> Result<&Syntax, Error> {
    match part.operand() {
        Some(Parameters { items, terms }) if terms.is_empty() && items.len() == 1 => Ok(&items[0]),
        _ => Err(Error::Refused(format!(
            "{part} is no one conclusion: a `(deduce …)` holds one fact, which may say several \
             relations of its subject, `(deduce (?item :grocery/urgent true :grocery/tag* \
             \"party\"))`. Write each other fact in a `(deduce …)` of its own, and the \
             conditions beside them"
        ))),
    }
}

/// `form` as the later phases read it, where it is a `(rule …)` that deduces;
/// `None` for any other form.
pub(crate) fn read(form: &Syntax) -> Result<Option<Syntax>, Error> {
    Ok(placed(form)?.map(|rule| rule.form))
}

/// `form`, a `(query …)`, as the later phases read it, or why it is refused.
pub(crate) fn asked(form: &Syntax) -> Result<Option<Syntax>, Error> {
    Ok(asks(form)?.map(|query| query.form))
}

/// Each fact that `head`, the first part of a [`WHILE`] form, concludes: the
/// one it is, or those of the set.
pub(crate) fn conclusions(head: &Syntax) -> Vec<&Syntax> {
    members(head).unwrap_or_else(|| vec![head])
}

/// The rules about syntax `form` is, one a conclusion, or `form` as it is where
/// it is no rule that deduces, or one that is refused. What a rule about syntax
/// concludes is evaluated and is no stored fact, so each stands by itself.
#[cfg(feature = "repository")]
pub(crate) fn each(form: &Syntax) -> Vec<Cow<'_, Syntax>> {
    let Ok(Some(rule)) = read(form) else {
        return vec![Cow::Borrowed(form)];
    };
    let items = rule.operand().map_or(&[][..], |operand| &operand.items);
    let Some((head, after)) = items.split_first() else {
        return vec![Cow::Owned(rule)];
    };
    let one = |head: &Syntax| {
        let items = std::iter::once(head).chain(after).cloned().collect();
        let one = crate::phase::apply(WHILE, items);
        Cow::Owned(match form {
            Syntax::Said(_, said) => Syntax::Said(Box::new(one), said.clone()),
            _ => one,
        })
    };
    conclusions(head).into_iter().map(one).collect()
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

/// Whether `form`, which stands by itself in a text, is a question, which writes
/// nothing: a fact, `(?t :todo/title ?title)`, or a `(query …)`. It is told by
/// how it is written, so a use of a macro that comes to one is not.
pub fn is_question(form: &Syntax) -> bool {
    form.applies() == Some(ASKED) || crate::phase::ask::stands_alone(form)
}

/// What `form`, which stands by itself, asks, as the later phases read it: a
/// fact, [`ASK`], or a rule that is not kept, [`QUERY`]. `None` where it asks
/// nothing.
fn asks(form: &Syntax) -> Result<Option<Read>, Error> {
    // What is said of a question is refused, as of any form that defines
    // nothing.
    if let Syntax::Said(inner, said) = form {
        let said = |read: Read| Read {
            form: Syntax::Said(Box::new(read.form), said.clone()),
            from: read.from,
        };
        return Ok(asks(inner)?.map(said));
    }
    if form.applies() == Some(ASKED) {
        let read = concluding(form, form.operand())?;
        return Ok(read.map(|read| Read {
            form: match read.form {
                Syntax::Application(_, operand) => {
                    Syntax::Application(Box::new(Syntax::Reference(QUERY.into())), operand)
                }
                form => form,
            },
            from: read.from,
        }));
    }
    Ok(crate::phase::ask::stands_alone(form).then(|| Read {
        form: crate::phase::apply(ASK, vec![form.clone()]),
        from: vec![(vec![Segment::Item(0)], Path::new())],
    }))
}

/// The rule `form` is: `None` where it is no `(rule …)`, or one that writes.
fn placed(form: &Syntax) -> Result<Option<Read>, Error> {
    if let Syntax::Said(inner, said) = form {
        let said = |read: Read| Read {
            form: Syntax::Said(Box::new(read.form), said.clone()),
            from: read.from,
        };
        return Ok(placed(inner)?.map(said));
    }
    concluding(
        form,
        form.operand().filter(|_| form.applies() == Some(RULE)),
    )
}

/// What `form`, of the parts `operand`, concludes while its conditions hold, a
/// `(rule …)` or a `(query …)`; `None` for one that writes.
fn concluding(form: &Syntax, operand: Option<&Parameters>) -> Result<Option<Read>, Error> {
    let Some(operand) = operand else {
        return Ok(None);
    };
    let Parts {
        deduced,
        attributes,
        conditions,
        ..
    } = Parts::of(form, operand)?;
    let Some((_, head)) = deduced.first() else {
        return Ok(None);
    };
    (deduced.iter()).try_for_each(|(_, head)| one_fact(head))?;
    if conditions.is_empty() {
        if form.applies() == Some(ASKED) {
            return Err(Error::Refused(format!(
                "{form} has no condition, and {head} is so whatever is stored: write what it is \
                 concluded of, `(query (deduce {head}) (?item :grocery/name ?name))`"
            )));
        }
        return Err(Error::Refused(format!(
            "{form} has no condition: a rule holds while something does. What always holds is \
             stored, `(assert {head})`"
        )));
    }
    let after: Vec<Placed> = attributes.into_iter().chain(conditions).collect();
    let concluded = deduced.into_iter().flat_map(concluded).collect();
    Ok(Some(applied(concluded, &after)))
}

/// Refuses `head` where it is a set, which holds facts and is none, and where
/// it names a layer beside several relations, which no fact does.
fn one_fact(head: &Syntax) -> Result<(), Error> {
    if crate::phase::members(head).is_some() {
        return Err(Error::Refused(format!(
            "{head} is no fact a rule concludes: write a `(deduce …)` for each, `(deduce (?item \
             :grocery/done true))`"
        )));
    }
    let facts = crate::phase::read::several(head).unwrap_or_default();
    let layer = |fact: &&Syntax| {
        let relation = fact.operand().and_then(|operand| operand.items.first());
        relation.and_then(Syntax::as_label) == Some("in")
    };
    match facts.iter().find(layer) {
        Some(_) => Err(Error::Refused(format!(
            "{head} names a layer beside several relations: a layer is said of one, so write each \
             in a `(deduce …)` of its own, `(deduce (?item :grocery/nearby true :in :session))`"
        ))),
        None => Ok(()),
    }
}

/// The conclusions of one `(deduce HEAD)`, the head and the way to it: one a
/// relation, each about the subject, where the head says several, `(?item
/// :grocery/urgent true :grocery/tag* "party")`.
fn concluded((was, head): Placed<'_>) -> Vec<Concluded> {
    let Some(facts) = crate::phase::read::several(head) else {
        return vec![(head.clone(), vec![(Path::new(), was)])];
    };
    let way = |segment| was.iter().cloned().chain([segment]).collect::<Path>();
    let facts = facts.into_iter().enumerate().map(|(pair, fact)| {
        let relation = way(Segment::Item(2 * pair));
        let from = vec![
            (vec![Segment::Operator], way(Segment::Operator)),
            (vec![Segment::Item(0)], relation.clone()),
            (vec![Segment::Item(1)], way(Segment::Item(2 * pair + 1))),
            // What is said of the fact is said at its relation, as of any
            // fact of several.
            (Path::new(), relation),
        ];
        (fact, from)
    });
    facts.collect()
}

/// The rule of the conclusions `concluded` and the parts `after` them.
fn applied(concluded: Vec<Concluded>, after: &[Placed<'_>]) -> Read {
    let several = concluded.len() > 1;
    let mut from: Vec<(Path, Path)> = Vec::new();
    let mut facts = Vec::with_capacity(concluded.len());
    for (at, (fact, ways)) in concluded.into_iter().enumerate() {
        let mut to = vec![Segment::Item(0)];
        to.extend(several.then_some(Segment::Value(at)));
        from.extend(ways.into_iter().map(|(now, was)| {
            let way = to.iter().cloned().chain(now).collect();
            (way, was)
        }));
        facts.push(fact);
    }
    let head = match (facts.pop(), several) {
        (Some(fact), false) => fact,
        (last, _) => {
            facts.extend(last);
            set(facts)
        }
    };
    let mut items = vec![head];
    for (was, part) in after {
        from.push((vec![Segment::Item(items.len())], was.clone()));
        items.push((*part).clone());
    }
    Read {
        form: crate::phase::apply(WHILE, items),
        from,
    }
}

/// Each `(rule …)` that deduces among the trees of `parsed`, and each form that
/// asks, as the later phases read it, with where its parts were written. One that is refused is left as
/// it is: it is refused where forms are expanded.
///
/// What is then said of the forms is said of the text again by what this gives.
pub(crate) fn take(parsed: &mut Parsed) -> Taken {
    let mut from = Vec::with_capacity(parsed.trees.len());
    #[cfg(feature = "repository")]
    let mut texts = BTreeMap::new();
    for tree in &mut parsed.trees {
        let read = match placed(tree) {
            Ok(None) => asks(tree),
            read => read,
        };
        from.push(match read {
            Ok(Some(rule)) => {
                let mut form = rule.form;
                std::mem::swap(tree, &mut form);
                #[cfg(feature = "repository")]
                texts.insert(from.len(), form);
                rule.from
            }
            _ => Vec::new(),
        });
    }
    if from.iter().all(Vec::is_empty) {
        return Taken::default();
    }
    let read = parsed.written.of_rules(&from);
    let written = std::mem::replace(&mut parsed.written, read);
    Taken {
        from,
        #[cfg(feature = "repository")]
        texts,
        written,
    }
}

/// What [`take`] did to the forms of a text.
#[derive(Debug, Default)]
pub(crate) struct Taken {
    /// Of each form, where each part of it is now and was written: nothing for
    /// one that stands as it is. Empty where every form does.
    from: Vec<Vec<(Path, Path)>>,
    /// Each form that was changed, as the text has it, by its place there.
    #[cfg(feature = "repository")]
    texts: BTreeMap<usize, Syntax>,
    /// What the text's own trees left out of it.
    written: Written,
}

impl Taken {
    /// What the text's own trees left out of it, where a form was changed.
    pub(crate) fn written(self) -> Option<Written> {
        (!self.from.is_empty()).then_some(self.written)
    }

    /// The form at `at` of the text, where it was changed.
    #[cfg(feature = "repository")]
    pub(crate) fn text(&self, at: usize) -> Option<&Syntax> {
        self.texts.get(&at)
    }

    /// The way in the text to the part that `path` is the way to in the forms.
    pub(crate) fn way(&self, path: &[Segment]) -> Path {
        let Some((form @ Segment::Item(at), within)) = path.split_first() else {
            return path.to_vec();
        };
        let from = self.from.get(*at).map_or(&[][..], Vec::as_slice);
        match from.iter().find(|(now, _)| within.starts_with(now)) {
            Some((now, was)) => std::iter::once(form)
                .chain(was)
                .chain(&within[now.len()..])
                .cloned()
                .collect(),
            None => path.to_vec(),
        }
    }
}

impl Written {
    /// What this says of the forms that [`take`] made of a text's, each by where
    /// its parts are now and were.
    fn of_rules(&self, forms: &[Vec<(Path, Path)>]) -> Written {
        let mut notes = BTreeMap::new();
        for (at, from) in forms.iter().enumerate() {
            let root = vec![Segment::Item(at)];
            let theirs = (self.notes.range(root.clone()..))
                .take_while(|(path, _)| path.starts_with(&root))
                .map(|(path, note)| (&path[1..], note));
            let mut keep = |way: &[Segment], within: &[Segment], note: Note| {
                let mut path = root.clone();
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
                    let theirs_alone = note;
                    let mut note = note.clone();
                    // The conclusions are one part.
                    let after = from.iter().filter(
                        |(now, _)| matches!(now.as_slice(), [Segment::Item(at)] if *at > 0),
                    );
                    note.order = (0..=after.count())
                        .map(|at| Slot::Item { at, of: None })
                        .collect();
                    // A form that is one part now, in a word of its own.
                    for (now, _) in from.iter().filter(|(_, was)| was.is_empty()) {
                        let mut note = theirs_alone.clone();
                        note.comments.clear();
                        note.after = None;
                        keep(now, &[], note);
                    }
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
            made: (0..forms.len()).map(|form| self.form_of(form)).collect(),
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

/// The word a question was asked with before a fact asked by itself.
pub(crate) const SELECT: &str = "select";

/// The refusal of `(select …)` of the parts `operand`, with what asks the same.
pub(crate) fn selected(operand: &Parameters) -> Error {
    let instead = match operand.items.as_slice() {
        [] => "a fact asks by itself, `(?item :grocery/name ?name)`".to_string(),
        [fact] => format!("a fact asks by itself, `{fact}`"),
        items => format!(
            "conclude a fact of what it is about, which is not kept, and give it a name that says \
             what it is: `{}`",
            crate::phase::apply(crate::syntax::ASK, items.to_vec())
        ),
    };
    Error::Retired("`(select …)`".to_string(), instead)
}

/// The question that says `items`, the parts of an [`ASK`]: the one fact, or
/// what the head is of each row of the conditions after it. That row is said of
/// the first thing a condition is about that the head shows, and where it shows
/// none, of nothing, in a relation of a made up name.
fn question(items: &[Syntax]) -> Option<Form> {
    let (head, conditions) = items.split_first()?;
    if conditions.is_empty() {
        return Some(head.form());
    }
    let shown = crate::phase::answer::shown(head);
    let about = conditions.iter().find_map(|condition| {
        let (subject, ..) = crate::phase::fact_parts(condition)?;
        subject.filter(|subject| matches!(subject, Syntax::Variable(name) if shown.contains(name)))
    });
    let about = about.map_or(Form::symbol("my:row"), Syntax::form);
    let apply = |operator: Form, parts: Vec<Form>| {
        Form::Application(
            Box::new(operator),
            parts.into_iter().map(Part::Bare).collect(),
        )
    };
    let row = crate::phase::keyword("my/row*").form();
    let concluded = apply(
        Form::symbol(DEDUCE),
        vec![apply(about, vec![row, head.form()])],
    );
    let parts = std::iter::once(concluded).chain(conditions.iter().map(Syntax::form));
    Some(apply(Form::symbol(ASKED), parts.collect()))
}

/// The `(rule (deduce FACT)… condition…)` or `(query …)` that says `form`, one
/// [`take`] gave or a word of Dialog's own made. `None` where `form` is none.
pub(crate) fn written(form: &Syntax) -> Option<Form> {
    let word = match form.applies()? {
        WHILE => RULE,
        QUERY => ASKED,
        ASK => return question(&form.operand()?.items),
        _ => return None,
    };
    let operand = form.operand()?;
    let (head, after) = operand.items.split_first()?;
    let deduced = conclusions(head).into_iter().map(|fact| {
        let fact = vec![Part::Bare(fact.form())];
        Form::Application(Box::new(Form::symbol(DEDUCE)), fact)
    });
    let parts = deduced.chain(after.iter().map(Syntax::form));
    let parts = parts.map(Part::Bare).collect();
    Some(Form::Application(Box::new(Form::symbol(word)), parts))
}
