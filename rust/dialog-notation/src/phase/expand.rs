//! Expanding: a written form rewritten, one step at a time, until it is
//! a core form, `deduce` or `induce`, still in short names
//! (`guide/src/definitions.md`, "Expanding").
//!
//! | written | expands to |
//! |---|---|
//! | `(assert head attribute… premise…)` | `(induce {:when #{premise…} :assert #{head}})` |
//! | `(retract head attribute… premise…)` | `(induce {:when #{premise…} :retract #{head}})` |
//! | `(assert* [head…] attribute… premise…)`, `(retract* …)` | the same with every head |
//! | `(concept head attribute… premise…)` | `(deduce {:when #{premise…} :assert #{head} :name relation})` |
//! | `(view head attribute… premise…)` | the same as `concept`, the markup an `=` constraint in `:when` |
//! | `(rule fact premise…)` | `(deduce {:when #{premise…} :assert #{fact}})` |
//! | `(rule (assert fact) premise…)`, `(rule (retract fact) …)` | `(induce …)` |
//! | a fact on its own, `(item:1 :grocery/done false)` | `(assert (item:1 :grocery/done false))` |
//!
//! An attribute is a keyword and a value written right after the head,
//! `:name :grocery/flip`: a key of the core form beside `:when`, a fact
//! about the definition and not part of it. A fact of several relations
//! is a member a relation. `(unless premise…)` among the premises puts
//! them in `:unless`, and `(?a != ?b)` is `(?a = ?b)` there: the engine
//! has no "not equal".
//!
//! Each step is a function here, not a rule about syntax: the words
//! `assert`, `retract` and `concept` are the prelude's own rules about
//! syntax in the older spelling, and a rule about syntax for the agreed
//! spelling under the same word would be tried against every form of the
//! older one; and a step splits a fact of several relations into a
//! member a relation, which a rule about syntax over a set has no way to
//! say. What each step gives is exactly the core form the chapter lists.

use crate::Error;
use crate::syntax::Syntax;
use crate::written::{Path, Segment};

use super::core::{Core, Kind, Member};
use super::{Refusal, apply, formula_parts, is_fact};

/// One step of expansion: the form it gave, the step that made it, and
/// where in the form it was taken.
#[derive(Clone, Debug, PartialEq)]
pub struct Expansion {
    /// The form after the step.
    pub form: Syntax,
    /// The step that made it, by the word it rewrites: `assert`.
    pub step: String,
    /// Where in the form it was applied; empty for the whole form.
    pub path: Path,
    /// The core form, where the step gave one: what a later phase is
    /// given, each member with where it was written in the form before
    /// the step.
    pub core: Option<Core>,
    /// The claim the step declares beside the rule, where it declares
    /// one: a `concept` expands to two forms, the claim of its relation
    /// and the `deduce` that derives it.
    pub declares: Option<Syntax>,
}

impl Expansion {
    /// The forms the step gave, in order: the claim it declares, if
    /// any, and the form.
    pub fn forms(&self) -> Vec<Syntax> {
        self.declares
            .iter()
            .cloned()
            .chain(std::iter::once(self.form.clone()))
            .collect()
    }
}

/// The form `form` is after one step, or `None` when no step applies:
/// it is a core form, or no form of the agreed spelling.
pub fn expand_once(form: &Syntax) -> Result<Option<Expansion>, Refusal> {
    if is_fact(form) {
        return Ok(Some(Expansion {
            form: apply("assert", vec![form.clone()]),
            step: "fact".into(),
            path: Path::new(),
            core: None,
            declares: None,
        }));
    }
    let mut declares = None;
    let core = match form.applies() {
        Some(word @ ("assert" | "retract")) => written(form, word, false)?,
        Some(word @ ("assert*" | "retract*")) => written(form, word, true)?,
        Some(word @ ("concept" | "view")) => concept(form, word)?.map(|(step, core, claim)| {
            declares = claim;
            (step, core)
        }),
        Some("rule") => rule(form)?,
        _ => None,
    };
    Ok(core.map(|(step, mut core)| {
        core.order();
        Expansion {
            form: core.form(),
            step: step.to_string(),
            path: Path::new(),
            core: Some(core),
            declares,
        }
    }))
}

/// The claim `form` declares as it expands, where it declares one: a
/// `concept` or a `view` that says its `:the`.
pub fn declared(form: &Syntax) -> Result<Option<Syntax>, Refusal> {
    Ok(expand_once(form)?.and_then(|step| step.declares))
}

/// `form` expanded until no step applies: its core form, each member
/// with where it was written in `form`. `None` where `form` is no form
/// of the agreed spelling. A core form given as it stands is read as
/// one.
pub fn expand(form: &Syntax) -> Result<Option<Core>, Refusal> {
    if let Some(core) = Core::read(form)? {
        return Ok(Some(core));
    }
    let Some(first) = expand_once(form)? else {
        return Ok(None);
    };
    if let Some(core) = first.core {
        return Ok(Some(core));
    }
    // A fact on its own is `(assert fact)`, whose head is the form
    // itself: a member of it is where the fact is.
    let Some(mut core) = expand_once(&first.form)?.and_then(|second| second.core) else {
        return Ok(None);
    };
    for member in core.assert.iter_mut().chain(core.retract.iter_mut()) {
        member.at.remove(0);
    }
    Ok(Some(core))
}

/// The members `fact`, written at `at`, is: one a relation.
pub(crate) fn split(fact: &Syntax, at: &Path) -> Result<Vec<Member>, Refusal> {
    // A fact with no subject is of one relation.
    if super::subjectless(fact) {
        return Ok(vec![Member::at(fact.clone(), at.clone())]);
    }
    let Syntax::Application(subject, operand) = fact else {
        return Ok(vec![Member::at(fact.clone(), at.clone())]);
    };
    if operand.items.len() % 2 != 0 {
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
    if operand.items.len() == 2 {
        return Ok(vec![Member::at(fact.clone(), at.clone())]);
    }
    Ok(operand
        .items
        .chunks(2)
        .enumerate()
        .map(|(pair, parts)| Member {
            form: Syntax::Application(
                subject.clone(),
                crate::syntax::Parameters {
                    items: parts.to_vec(),
                    terms: Default::default(),
                },
            ),
            at: at.clone(),
            pair: Some(pair),
        })
        .collect())
}

/// The attributes written from `from` among `items`, keywords each
/// with a value, and where the premises start.
fn attributes(
    form: &Syntax,
    items: &[Syntax],
    from: usize,
) -> Result<(Vec<(String, Syntax)>, usize), Refusal> {
    let mut keys = Vec::new();
    let mut at = from;
    while at < items.len() && !matches!(items[at], Syntax::Application(..)) {
        let Some(name) = items[at].as_label() else {
            return Err((
                vec![Segment::Item(at)],
                Error::Refused(format!(
                    "{form} has {} after its head: what follows a head is an attribute, a \
                     keyword and its value, `:name :todo/add`, or a premise in parentheses",
                    items[at]
                )),
            ));
        };
        let Some(value) = items.get(at + 1) else {
            return Err((
                vec![Segment::Item(at)],
                Error::Refused(format!("{form} says `:{name}` and no value after it")),
            ));
        };
        keys.push((name.to_string(), value.clone()));
        at += 2;
    }
    Ok((keys, at))
}

/// The premises among `items` from `from` into `core`: `(unless …)` to
/// `:unless`, `(?a != ?b)` to `:unless` as `(?a = ?b)`, every fact a
/// member a relation.
fn premises(core: &mut Core, items: &[Syntax], from: usize, base: &Path) -> Result<(), Refusal> {
    for (index, item) in items.iter().enumerate().skip(from) {
        let at = super::joined(base, [Segment::Item(index)]);
        if item.applies() == Some("unless")
            && let Some(operand) = item.operand()
        {
            let mut negated = Core::new(core.kind);
            premises(&mut negated, &operand.items, 0, &at)?;
            core.unless.extend(negated.when);
            core.unless.extend(negated.unless);
            continue;
        }
        if let Some((input, "!=", output)) = formula_parts(item) {
            let equal = Syntax::Application(
                Box::new(input.clone()),
                crate::syntax::Parameters {
                    items: vec![Syntax::Reference("=".into()), output.clone()],
                    terms: Default::default(),
                },
            );
            core.unless.push(Member::at(equal, at));
            continue;
        }
        if is_fact(item) {
            core.when.extend(split(item, &at)?);
        } else {
            core.when.push(Member::at(item.clone(), at));
        }
    }
    Ok(())
}

/// `(assert head …)`, `(retract head …)`, or with `starred` their
/// forms of several heads.
fn written(
    form: &Syntax,
    word: &str,
    starred: bool,
) -> Result<Option<(&'static str, Core)>, Refusal> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    let Some(first) = operand.items.first() else {
        return Ok(None);
    };
    let bare = word.trim_end_matches('*');
    let mut heads = Vec::new();
    if starred {
        let Syntax::Tuple(listed) = first else {
            // A form of the older spelling may define the starred word
            // by rules about syntax.
            if !super::ask::uses_facts(form) {
                return Ok(None);
            }
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "({word} …) takes its heads in a list: `({word} [(?a :rel v) (?b :rel v)] \
                     premise…)`"
                )),
            ));
        };
        for (at, head) in listed.iter().enumerate() {
            let path = vec![Segment::Item(0), Segment::Item(at)];
            if !is_fact(head) {
                return Err((
                    path,
                    Error::Refused(format!(
                        "{head} is no fact: a head of `{word}` is written `(subject :relation \
                         value)`"
                    )),
                ));
            }
            heads.extend(split(head, &path)?);
        }
    } else {
        // A head in the older spelling is the older form's.
        if !is_fact(first) {
            return Ok(None);
        }
        heads.extend(split(first, &vec![Segment::Item(0)])?);
    }
    let mut core = Core::new(Kind::Induce);
    let (keys, from) = attributes(form, &operand.items, 1)?;
    core.keys = keys;
    premises(&mut core, &operand.items, from, &Path::new())?;
    match bare {
        "retract" => core.retract = heads,
        _ => core.assert = heads,
    }
    Ok(Some((
        match (bare, starred) {
            ("assert", false) => "assert",
            ("assert", true) => "assert*",
            (_, false) => "retract",
            (_, true) => "retract*",
        },
        core,
    )))
}

/// What a concept expands to: the step, the `deduce`, and the claim it
/// declares where it says its `:the`.
type Concept = (&'static str, Core, Option<Syntax>);

/// `(concept (?s :relation value) attribute… premise…)`: a `deduce` of
/// its head, named by its relation, and, where the head writes its
/// relation in full, a dotted domain and a name, the claim of it:
///
/// ```clj
/// (concept (?item :demo.grocery/item {:name ?name :done ?done}) …)
/// ; expands to
/// (claim (entity :demo.grocery/item {:name ?name :done ?done})
///   {:the :demo.grocery/item :cardinality :many})
/// (deduce {… :assert #{(?item :demo.grocery/item {:name ?name :done ?done})}})
/// ```
///
/// the claim's value the head's record, each member the variable the
/// body binds, which declaring it types by the body's facts
/// ([`super::claim::Relations::concept`]); every match is a fact, so its
/// cardinality is many. A head of a short name, `:grocery/item`,
/// declares nothing: it derives into the claim of that name and record
/// declared by hand, and is refused where there is none. An attribute
/// is never made of a short name (the maintainer's other option,
/// `:concept.grocery/item`, is not taken; it would be made here).
///
/// A `view`, `word`, expands exactly as a concept does: its markup is an
/// `=` constraint in `:when`, `(?view = [:li …])`, and a handler in the
/// markup is a send inside a value, resolved where the constraint is
/// ([`super::resolve`]). What sets a view apart from a concept is only
/// how a later definition succeeds an earlier one, which is not built.
fn concept(form: &Syntax, word: &str) -> Result<Option<Concept>, Refusal> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    let Some(head) = operand.items.first() else {
        return Ok(None);
    };
    if !is_fact(head) {
        return Ok(None);
    }
    let (relation, value) = match (head, head.operand().map(|parts| parts.items.as_slice())) {
        (Syntax::Application(..), Some([relation, value])) => (relation.clone(), value.clone()),
        _ => {
            return Err((
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{head} is no head of a {word}: it is one relation of one subject, `(?t \
                     :todo/card {{:title ?x}})`"
                )),
            ));
        }
    };
    let mut core = Core::new(Kind::Deduce);
    let (keys, from) = attributes(form, &operand.items, 1)?;
    if let Some(at) = keys.iter().position(|(key, _)| key == "the") {
        return Err((
            vec![Segment::Item(1 + 2 * at)],
            Error::Refused(format!(
                "{form} says `:the` after its head: a {word}'s relation is a claim declared \
                 for it, or written in full in its head, `(?item :demo.grocery/item {{…}})`"
            )),
        ));
    }
    // A relation written in full, a dotted domain and a name, is the
    // attribute: the concept declares the claim of it.
    let the = relation
        .as_label()
        .filter(|name| super::claim::attribute_shape(name))
        .map(|_| relation.clone());
    core.keys.push(("name".into(), relation.clone()));
    core.keys.extend(keys);
    premises(&mut core, &operand.items, from, &Path::new())?;
    core.assert = split(head, &vec![Segment::Item(0)])?;
    let claim = the.map(|the| {
        let subject = Syntax::Reference("entity".into());
        Syntax::Application(
            Box::new(Syntax::Reference("claim".into())),
            crate::syntax::Parameters {
                items: vec![
                    Syntax::Application(
                        Box::new(subject),
                        crate::syntax::Parameters {
                            items: vec![relation, value],
                            terms: Default::default(),
                        },
                    ),
                    Syntax::Map(vec![
                        (Syntax::Reference("the".into()), the),
                        (
                            Syntax::Reference("cardinality".into()),
                            super::keyword("many"),
                        ),
                    ]),
                ],
                terms: Default::default(),
            },
        )
    });
    let step = match word {
        "view" => "view",
        _ => "concept",
    };
    Ok(Some((step, core, claim)))
}

/// `(rule fact premise…)`, or `(rule (assert fact) premise…)` and
/// `(rule (retract fact) premise…)`. A rule of the older spelling, or a
/// rule about syntax, is not one.
fn rule(form: &Syntax) -> Result<Option<(&'static str, Core)>, Refusal> {
    let Some(operand) = form.operand() else {
        return Ok(None);
    };
    let Some(head) = operand.items.first() else {
        return Ok(None);
    };
    let (kind, heads, retract) = if is_fact(head) {
        (Kind::Deduce, split(head, &vec![Segment::Item(0)])?, false)
    } else {
        match (
            head.applies(),
            head.operand().map(|inner| inner.items.as_slice()),
        ) {
            (Some(word @ ("assert" | "retract")), Some([fact])) if is_fact(fact) => (
                Kind::Induce,
                split(fact, &vec![Segment::Item(0), Segment::Item(0)])?,
                word == "retract",
            ),
            _ => return Ok(None),
        }
    };
    let mut core = Core::new(kind);
    core.keys = operand
        .terms
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    premises(&mut core, &operand.items, 1, &Path::new())?;
    match retract {
        true => core.retract = heads,
        false => core.assert = heads,
    }
    Ok(Some(("rule", core)))
}
