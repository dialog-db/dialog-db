//! What a rule gathers and reads: `(?b :board/score* ?s) (?n = (count ?s))`
//! binds `?n` to how many scores `?b` has, and `(?all = (distinct ?s))` binds
//! `?all` to the set of them ([`named`]).
//!
//! While a document is compiled the fold is a rule, so a premise reads it as
//! it reads any derived value, in a select, a concept, a `deduce` or a view.
//! Inside the compiler such a read is `(?s REL (count ?n))`, which an author
//! writes in the one fact of a select alone. It derives a relation of the
//! notation's own, named by a hash of what the read reads as resolved (the
//! attribute its claim keeps it under, the star, the key and the layer),
//! so every premise folding one read alike reads one rule, and a fold
//! of another attribute written by the same name, on another replica, is
//! another rule:
//!
//! ```clj
//! (deduce {:when   #{(?s :board/score* ?v)}
//!          :assert #{(?s :dialog.n.f.<hash>/count (count ?v))}})
//! ```
//!
//! and the premise reads that relation in its place. Where another
//! premise binds the subject, the subject is a group though it has no
//! value: the read is optional and an empty group gives the fold's
//! identity, `0` for `count` and `#{}` for `distinct`. A select lays the
//! rule over its read alone. A definition is stored as one rule, in which the
//! fold is a condition that gathers.

mod named;

use named::said as said_as;
#[cfg(feature = "repository")]
pub(crate) use named::{as_authored, as_lowered, as_stored, misspelled};
pub(crate) use named::{binds, names_a_gather, told_of};

use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
use crate::data;
use crate::syntax::{Syntax, WHILE};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::{Refusal, applied_layer, fact_parts, wrapped};

/// The prefix of the domain of a relation a fold derives: `f` is no
/// other family of the notation's names.
pub const FOLDED: &str = dialog_query::notation::FOLDED;

/// The prefix of the domain of a relation a select's head folds: a
/// family laid over its query, so a fact stored under it, a peer's, is
/// never one of its rows.
const HEAD_FOLDED: &str = dialog_query::notation::HEAD_FOLDED;

/// Whether `relation` is one a fold derives: of the family no document
/// writes, `dialog.n.f.<hash>/count`.
pub(crate) fn is_folded(relation: &str) -> bool {
    dialog_query::notation::fold::is_fold(relation)
}

/// Whether `relation` is one a select's head folds, of the family laid over
/// its query alone ([`HEAD_FOLDED`]).
pub(super) fn is_head_folded(relation: &str) -> bool {
    relation
        .strip_prefix(HEAD_FOLDED)
        .is_some_and(|rest| rest.starts_with('.') && rest.contains('/'))
}

/// The aggregators a read's term takes, with the type of what each
/// makes and its value over an empty group.
const AGGREGATORS: [(&str, &str); 2] = [("count", "natural"), ("distinct", "any")];

/// What a document's form came to once its folding reads were lifted:
/// the form reading the folds' relations, and each fold's claim and rule
/// in the agreed spelling.
#[derive(Debug)]
pub(crate) struct Lifted {
    /// The form, each folding read replaced by a read of its fold.
    pub tree: Syntax,
    /// A claim of each fold's relation.
    pub claims: Vec<Syntax>,
    /// The rule deriving each fold.
    pub rules: Vec<Syntax>,
    /// The relation each fold's relation is answered as where a select
    /// reports it: by Dialog-DB's domain of the fold, the domain and the
    /// name of the relation folded, `app.board` and `score`.
    pub answers: Vec<(String, String, String)>,
    /// Whether the fold is a select's head's, whose claim is declared for
    /// the document being read alone ([`Relations::declare_transient`]).
    pub transient: bool,
}

/// Give the relation a select's head fold is laid in its name, by what
/// it folds. `fold` is the fold's domain as [`lift_head`] named it, by
/// the select's place, `the` the relation the select answers it as,
/// `claim` the fold's claim, `laid` its rules, resolved, and `select` the
/// select, lowered: each is renamed in place, and the fold's domain is
/// given back.
///
/// The name is a hash of `the`, the claim, which holds the head's type
/// and its word, and the rule's definition, each with the fold's own domain
/// held out. The definition tells apart whatever answers differently, `1`
/// and `1.0` among them (#1145): two selects that answer differently
/// fold two relations. A rule that does not compile has none and
/// the select is refused where it is compiled, so the name only has to
/// follow no order.
pub(crate) fn named(
    fold: &str,
    the: &str,
    claim: &mut Syntax,
    laid: &mut [Syntax],
    select: Option<&mut Syntax>,
) -> Result<String, Error> {
    let held_out = |tree: &Syntax| redomained(tree.clone(), fold, HEAD_FOLDED);
    // The claim reads the relation by its short name as well.
    let claimed = |claim: &Syntax, domain: &str| {
        redomained(
            redomained(claim.clone(), fold, domain),
            &short(fold),
            &short(domain),
        )
    };
    let mut bodies = Vec::new();
    for rule in laid.iter() {
        let steps = super::compile::compiled_with(&held_out(rule), &Default::default());
        bodies.extend(steps.into_iter().flatten().filter_map(|step| match step {
            crate::Step::Deduce(rule) => Some(rule.stored().reference().as_bytes().to_vec()),
            _ => None,
        }));
    }
    bodies.sort();
    let framed = data::tuple(
        [
            data::text("select"),
            data::text(the),
            data::text(claimed(claim, HEAD_FOLDED).to_string()),
        ]
        .into_iter()
        .chain(bodies.into_iter().map(dialog_corpus::Value::Bytes)),
    )?;
    let domain = hashed_in(HEAD_FOLDED, &framed);
    *claim = claimed(claim, &domain);
    for tree in laid.iter_mut().chain(select) {
        *tree = redomained(std::mem::replace(tree, Syntax::Blank), fold, &domain);
    }
    Ok(domain)
}

/// Name the relation of each fold among `laid`, the resolved rules a
/// form's folding reads derive by, by the rule itself
/// ([`dialog_query::notation::fold::name`]), in place: the branch takes a
/// rule under a fold's name only where the name is made from it. Until a
/// rule is resolved it is not known, the type its value is read as least
/// of all, so the document is read by a name of what the fold's read says
/// as written ([`relation`]). Gives each domain renamed and what it is
/// renamed to. A rule that does not compile keeps its name: its form is
/// refused where it is compiled.
pub(crate) fn renamed_by_rule(laid: &mut [Syntax]) -> Vec<(String, String)> {
    let mut renamed = Vec::new();
    for tree in laid.iter_mut() {
        let steps = super::compile::compiled_with(tree, &Default::default());
        let Some(crate::Step::Deduce(rule)) = steps.ok().and_then(|steps| steps.into_iter().next())
        else {
            continue;
        };
        let concluded = rule
            .concluded()
            .first()
            .map(|field| field.the().to_string())
            .filter(|the| is_folded(the));
        let Some((from, to)) = concluded.zip(dialog_query::notation::fold::name(&rule)) else {
            continue;
        };
        let domain = |the: &str| the.split_once('/').map(|(domain, _)| domain.to_string());
        let Some((from, to)) = domain(&from).zip(domain(&to)) else {
            continue;
        };
        *tree = redomained(std::mem::replace(tree, Syntax::Blank), &from, &to);
        renamed.push((from, to));
    }
    renamed
}

/// `tree` with each fold in `renamed` read by the name it is stored
/// under.
pub(crate) fn redomained_all(tree: Syntax, renamed: &BTreeMap<String, String>) -> Syntax {
    renamed
        .iter()
        .fold(tree, |tree, (from, to)| redomained(tree, from, to))
}

/// Whether `name` is the short name of a fold's relation ([`short`]),
/// `fold-<hash>/count`, which the notation makes and no document may
/// write.
pub(crate) fn is_short(name: &str) -> bool {
    name.strip_prefix("fold-")
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(hash, word)| {
            hash.len() == 26
                && hash
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte))
                && matches!(
                    word.trim_end_matches('*'),
                    "count" | "distinct" | "max" | "min"
                )
        })
}

/// How a relation of that name gathers, `max` of `fold-<hash>/max`.
fn folded_word(name: &str) -> Option<&str> {
    let (_, word) = name.split_once('/').filter(|_| is_short(name))?;
    Some(word.trim_end_matches('*'))
}

/// `tree` with `from` read as `to` in each name it holds: the domain of a
/// fold, which no document can write, in a resolved form.
fn redomained(tree: Syntax, from: &str, to: &str) -> Syntax {
    let named = |name: &str| name.contains(from).then(|| name.replace(from, to));
    match tree {
        Syntax::Reference(name) => Syntax::Reference(named(&name).unwrap_or(name)),
        Syntax::Constant(_) => tree
            .as_label()
            .and_then(named)
            .and_then(|name| data::entity(&format!("{name}:")).ok())
            .map_or(tree, Syntax::Constant),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(redomained(*operator, from, to)),
            crate::syntax::Parameters {
                items: operand
                    .items
                    .into_iter()
                    .map(|item| redomained(item, from, to))
                    .collect(),
                terms: operand
                    .terms
                    .into_iter()
                    .map(|(label, term)| {
                        (named(&label).unwrap_or(label), redomained(term, from, to))
                    })
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .into_iter()
                .map(|(key, value)| (redomained(key, from, to), redomained(value, from, to)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .into_iter()
                .map(|item| redomained(item, from, to))
                .collect(),
        ),
        // What is said of a form is taken off it before a fold is read.
        Syntax::Variable(_) | Syntax::Blank | Syntax::Said(..) => tree,
    }
}

/// The aggregator a read's term applies and the variable it binds:
/// `(count ?n)` is `count` and `n`.
fn aggregator(term: &Syntax) -> Option<(&'static str, &Syntax)> {
    AGGREGATORS.iter().find_map(|(word, _)| {
        let said = || wrapped(term, &said_as(word));
        let inner = wrapped(term, word).or_else(said)?;
        Some((*word, inner))
    })
}

/// The refusal of `premise`, a read with a gather's word in its term, `(?l
/// :list/item* (count ?n))`. The word means nothing there, and it ends as any
/// other that does.
fn unnamed_gather(premise: &Syntax) -> Option<Error> {
    let (word, _) = gathers_in(premise)?;
    let (_, _, value) = fact_parts(premise)?;
    let term = term_of(&value);
    wrapped(term, word).map(|_| crate::primitive::not_a_term(term))
}

/// What a read gives, or the value of the one entry it reads.
fn term_of(value: &Syntax) -> &Syntax {
    match value {
        Syntax::Map(entries) if entries.len() == 1 => &entries[0].1,
        other => other,
    }
}

/// The word `premise` gathers or elects by in its term, and what it binds.
fn gathers_in(premise: &Syntax) -> Option<(&'static str, Syntax)> {
    if super::formula_parts(premise).is_some() {
        return None;
    }
    let (_, _, value) = fact_parts(premise)?;
    let term = term_of(&value);
    let (word, held) = aggregator(term).or_else(|| {
        HEAD_FOLDS.into_iter().find_map(|word| {
            let said = || wrapped(term, &said_as(word));
            Some((word, wrapped(term, word).or_else(said)?))
        })
    })?;
    Some((word, held.clone()))
}

/// `premise`, a read an author's word folds in its term, `(?l :list/item*
/// (count ?n))`, as a read of each, the name of that, none of `taken`, and the
/// premise that names what they come to, `(?n = (count ?each))`.
#[cfg(feature = "repository")]
fn apart(premise: &Syntax, taken: &[String]) -> Option<(Syntax, String, Syntax)> {
    let (_, _, value) = fact_parts(premise)?;
    let term = term_of(&value);
    let (word, Syntax::Variable(out)) = gathers_in(premise)? else {
        return None;
    };
    let mut names =
        std::iter::once("each".to_string()).chain((2..).map(|count| format!("each{count}")));
    let each = names.find(|name| !taken.contains(name))?;
    let of = Syntax::Variable(each.clone());
    let read = replaced_in(premise, term, &of);
    let gather = replaced_in(term, &Syntax::Variable(out.clone()), &of);
    let gather = match wrapped(term, word) {
        Some(_) => gather,
        None => return None,
    };
    let named = Syntax::Application(
        Box::new(Syntax::Variable(out.clone())),
        crate::syntax::Parameters {
            items: vec![Syntax::Reference("=".into()), gather],
            terms: Default::default(),
        },
    );
    Some((read, each, named))
}

/// `premise` with the word a lowered rule elects by ([`said_as`]) as a read
/// has it.
fn elected(premise: &Syntax) -> Syntax {
    let said = HEAD_FOLDS.into_iter().find_map(|word| {
        let (_, _, value) = fact_parts(premise)?;
        let held = wrapped(&value, &said_as(word))?.clone();
        Some((value, super::apply(word, vec![held])))
    });
    match said {
        Some((value, elects)) => replaced_in(premise, &value, &elects),
        None => premise.clone(),
    }
}

/// `tree` with `by` where `part` stands in it.
fn replaced_in(tree: &Syntax, part: &Syntax, by: &Syntax) -> Syntax {
    if tree == part {
        return by.clone();
    }
    match tree {
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            for item in &mut operand.items {
                *item = replaced_in(item, part, by);
            }
            Syntax::Application(operator.clone(), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            (entries.iter())
                .map(|(key, value)| (key.clone(), replaced_in(value, part, by)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Whether `tree` folds in a read's term anywhere among `premises`.
fn folds(premise: &Syntax) -> bool {
    super::formula_parts(premise).is_none()
        && fact_parts(premise).is_some_and(|(_, _, value)| match &value {
            Syntax::Map(entries) if entries.len() == 1 => aggregator(&entries[0].1).is_some(),
            other => aggregator(other).is_some(),
        })
}

/// Where the premises of `tree` are: the items from an index on, or the
/// members of the `:when` set of a `deduce` or an `induce` written as a
/// map.
#[derive(Clone, Copy)]
enum Premises {
    Items(usize),
    When,
    /// Those of a rule that writes, `(rule premise… (assert FACT))`: every
    /// part but what it writes and what is said of it, `:on R`.
    Before,
}

/// The parts of a rule that writes: its premises, each with its place, and the
/// others.
type Parted<'a> = (Vec<(usize, &'a Syntax)>, Vec<&'a Syntax>);

fn before_writes(items: &[Syntax]) -> Parted<'_> {
    let (mut premises, mut others) = (Vec::new(), Vec::new());
    let mut items = items.iter().enumerate();
    while let Some((at, item)) = items.next() {
        match item.applies() {
            _ if item.as_label().is_some() => {
                others.push(item);
                others.extend(items.next().map(|(_, held)| held));
            }
            Some("assert" | "retract") => others.push(item),
            _ => premises.push((at, item)),
        }
    }
    (premises, others)
}

fn premises_of(tree: &Syntax, display: &dyn Fn(&str) -> bool) -> Option<Premises> {
    let operand = tree.operand()?;
    match tree.applies()? {
        "select" => Some(Premises::Items(0)),
        // A rule that writes, whichever of its parts is written first.
        super::document::EFFECT
            if operand.items.first().is_some_and(super::is_fact)
                || (operand.items.iter())
                    .any(|item| matches!(item.applies(), Some("assert" | "retract"))) =>
        {
            Some(Premises::Before)
        }
        WHILE | "deduce" | "induce"
            if matches!(operand.items.first(), Some(head @ Syntax::Map(_)) if !crate::select::is_set(head))
                || operand.terms.contains_key("when") =>
        {
            Some(Premises::When)
        }
        WHILE | "deduce" => Some(Premises::Items(1)),
        // A display macro's view, `(view/html head premise…)`, is read
        // as the concept it expands to.
        word if display(word) => Some(Premises::Items(1)),
        _ => None,
    }
}

/// The `:when` of a `deduce` or an `induce` written as a map: read as
/// the form's terms, `(deduce {:when #{…} :assert #{…}})`, or as a map
/// its first item is.
fn when(operand: &crate::syntax::Parameters) -> Option<&Syntax> {
    if let Some(when) = operand.terms.get("when") {
        return Some(when);
    }
    let Some(Syntax::Map(entries)) = operand.items.first() else {
        return None;
    };
    entries
        .iter()
        .find(|(key, _)| key.as_label() == Some("when"))
        .map(|(_, when)| when)
}

/// The `:when` of `operand`, to be replaced ([`when`]).
fn when_mut(operand: &mut crate::syntax::Parameters) -> Option<&mut Syntax> {
    if operand.terms.contains_key("when") {
        return operand.terms.get_mut("when");
    }
    let Some(Syntax::Map(entries)) = operand.items.first_mut() else {
        return None;
    };
    entries
        .iter_mut()
        .find(|(key, _)| key.as_label() == Some("when"))
        .map(|(_, when)| when)
}

/// Every variable `tree` names.
fn names(tree: &Syntax) -> Vec<String> {
    let mut found = Vec::new();
    tree.variables(&mut found);
    found
}

/// Whether `variable` is bound by a premise among `others`: named in a
/// read that does not fold, or set by an equality. Another fold does
/// not bind it (its read is a group of its own), nor does a formula
/// that only tests it, `(?b != b:2)`, nor an `unless`.
fn bound_by(variable: &str, others: &[&Syntax]) -> bool {
    others.iter().any(|premise| {
        if premise.applies() == Some("unless") || folds(premise) {
            return false;
        }
        if let Some((input, name, output)) = super::formula_parts(premise) {
            let named =
                |side: &Syntax| matches!(side, Syntax::Variable(found) if found == variable);
            return name == "=" && (named(input) || named(output));
        }
        fact_parts(premise).is_some() && names(premise).iter().any(|name| name == variable)
    })
}

/// A premise among `others` that gives `variable`, or a variable equalities
/// tie to it, directly or along a chain, a value that is no number, with the
/// type of it: `(?b :board/title ?n)` of a text, beside a count's `?n`, or a
/// formula that makes a text. A type that says no one kind of value, `any`
/// among them, is not one. What a read gives a variable is what the check of
/// two reads takes it to give ([`super::resolve::typed_reads`]), a type
/// written on it among them, `(?b :board/title (text ?n))`.
fn no_number(
    variable: &str,
    others: &[&Syntax],
    relations: &Relations,
) -> Option<(String, String)> {
    told_as(
        variable,
        others,
        relations,
        &super::resolve::holds_no_number,
    )
}

/// The premise among `others` that gives `variable`, or a variable tied to it,
/// a value of a type that `is` says, with the type ([`no_number`]).
fn told_as(
    variable: &str,
    others: &[&Syntax],
    relations: &Relations,
    is: &dyn Fn(&str) -> bool,
) -> Option<(String, String)> {
    let root = super::view::tied_classes(others.iter().copied());
    let class_of = |name: &str| super::view::class_of(&root, name);
    let tied = class_of(variable);
    let is_told = |name: &str, word: &str| class_of(name) == tied && is(word);
    for premise in others {
        if premise.applies() == Some("unless") || folds(premise) {
            continue;
        }
        let read = super::resolve::typed_reads(&super::resolve::members_of(premise), relations)
            .into_iter()
            .find(|(name, word, _)| is_told(name, word));
        if let Some((_, word, _)) = read {
            return Some((premise.to_string(), word));
        }
    }
    // A value another premise makes, by a formula, is no read of a claim.
    let others: Vec<Syntax> = others
        .iter()
        .filter(|premise| premise.applies() != Some("unless"))
        .map(|premise| (*premise).clone())
        .collect();
    super::view::values_made(&others, relations)
        .into_iter()
        .find(|(_, name, word)| is_told(name, word))
        .map(|(at, _, word)| (others[at].to_string(), word))
}

/// The relation a fold derives while its document is read, of the read
/// `read` names; it is stored under the name made from the rule itself
/// ([`renamed_by_rule`]). A hash of what it reads as resolved, the
/// attribute its claim keeps it under (`claim.the`), the star, the key and
/// the layer, and the aggregator's word. Two replicas claiming one written name for two attributes fold
/// two relations, so a rule a peer stores never changes what a fold of
/// another attribute answers.
fn relation(read: &Read<'_>, word: &str) -> Result<String, Error> {
    let shown = |part: Option<&Syntax>| part.map(ToString::to_string).unwrap_or_default();
    let framed = data::tuple([
        data::text("fold"),
        data::text(word),
        data::text(read.attribute),
        data::text(if read.starred { "*" } else { "" }),
        data::text(shown(read.key)),
        data::text(shown(read.layer)),
    ])?;
    Ok(format!("{}/{word}", hashed(&framed)))
}

/// The relation of the fold by `word` that `framed` says.
pub(crate) fn named_by(framed: &dialog_corpus::Value, word: &str) -> String {
    format!("{}/{word}", hashed(framed))
}

/// The domain of a fold's relation, named by a hash of `framed`, what
/// the fold reads: `dialog.n.f.<hash>`.
fn hashed(framed: &dialog_corpus::Value) -> String {
    hashed_in(FOLDED, framed)
}

/// [`hashed`] under the family `family`: a select's head fold's is
/// [`HEAD_FOLDED`], laid over its query alone.
fn hashed_in(family: &str, framed: &dialog_corpus::Value) -> String {
    dialog_query::notation::fold::domain(family, framed.reference().as_bytes().as_slice())
}

/// What a fold reads, as its relation is named by.
struct Read<'a> {
    /// The attribute the read's claim keeps it under, `app.board/score`.
    attribute: &'a str,
    /// Whether the read is of a starred relation.
    starred: bool,
    /// The key of an entry folded.
    key: Option<&'a Syntax>,
    /// The layer read.
    layer: Option<&'a Syntax>,
}

/// The short name a fold's relation is read by: its domain's hash alone,
/// `:fold-6ybk…/count`, the attribute it is kept under in full.
fn short(folded: &str) -> String {
    let hash = [FOLDED, HEAD_FOLDED]
        .iter()
        .find_map(|family| folded.strip_prefix(family)?.strip_prefix('.'))
        .unwrap_or(folded);
    format!("fold-{hash}")
}

fn parsed(text: &str) -> Result<Syntax, Error> {
    crate::parse(text)?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Refused(format!("{text} says nothing")))
}

/// Where the premises of `tree` are and the premises, borrowed, where
/// one of them folds, in its read or inside `unless`; `None` for a form
/// none of whose premises fold, which is nearly every form, at no cost
/// but the walk.
fn written_premises<'a>(
    tree: &'a Syntax,
    display: &dyn Fn(&str) -> bool,
) -> Option<(Premises, Vec<&'a Syntax>)> {
    let at = premises_of(tree, display)?;
    let operand = tree.operand()?;
    let written: Vec<&Syntax> = match at {
        Premises::Items(from) => operand.items.iter().skip(from).collect(),
        Premises::Before => {
            let (premises, _) = before_writes(&operand.items);
            premises.into_iter().map(|(_, premise)| premise).collect()
        }
        Premises::When => {
            let Some(Syntax::Map(members)) = when(operand) else {
                return None;
            };
            let set = !members.is_empty()
                && members
                    .iter()
                    .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()));
            if !set {
                return None;
            }
            members.iter().map(|(_, member)| member).collect()
        }
    };
    written
        .iter()
        .any(|premise| {
            let gathers =
                |held: &Syntax| gathers_in(held).is_some() || names_a_gather(held).is_some();
            gathers(premise)
                || (premise.applies() == Some("unless"))
                    && (premise.operand()).is_some_and(|operand| operand.items.iter().any(gathers))
        })
        .then_some((at, written))
}

/// Whether a premise of `tree` reads a fold, in its read or inside
/// `unless`. `display` says whether a word is a display macro's, whose
/// view reads its premises as a concept does.
pub(crate) fn reads_a_fold(tree: &Syntax, display: &dyn Fn(&str) -> bool) -> bool {
    written_premises(tree, display).is_some()
        || head_fold(tree).is_some()
        || fold_beside(tree).is_some()
}

/// Whether the pattern of the select `tree` gathers the rows of its
/// premises, `(select (?t :out/m (max ?v)) (?t :c/v* ?v))`.
#[cfg(feature = "repository")]
pub(crate) fn folds_rows(tree: &Syntax) -> bool {
    head_fold(tree).is_some() || fold_beside(tree).is_some()
}

/// Of a select whose head writes several relations, `(?t :out/m (max
/// ?v) :c/name ?n)`, its head and a variable one of them folds that a
/// premise names where it could bind it ([`named_by_a_premise`]): a fold
/// [`lift_head`] refuses, never read as an election instead.
fn fold_beside(tree: &Syntax) -> Option<(&Syntax, String)> {
    if tree.applies() != Some("select") {
        return None;
    }
    let operand = tree.operand()?;
    let (head, rest) = operand.items.split_first()?;
    if fact_parts(head).is_some() {
        return None;
    }
    let Syntax::Application(_, written) = head else {
        return None;
    };
    written.items.iter().find_map(|item| {
        HEAD_FOLDS
            .iter()
            .find_map(|word| match wrapped(item, word) {
                Some(Syntax::Variable(out)) if named_by_a_premise(out, rest) => {
                    Some((head, out.clone()))
                }
                _ => None,
            })
    })
}

/// The words a select's head folds its rows by, `(max ?v)`: the
/// electors, which a concept's head folds a field by too.
pub(super) const HEAD_FOLDS: [&str; 2] = ["max", "min"];

/// Of a select, its head, the fold its value applies, the variable it
/// folds and the premises after the head, where the head's value folds a
/// variable a premise binds: `(select (?t :out/m (max ?v)) (?t :c/v*
/// ?v))`. Whether the fold can be answered is [`lift_head`]'s to say, and
/// it refuses what it cannot: a head that folds never reads its head as
/// an election instead. `None` for any other form, a select whose head
/// elects what the head itself reads, `(select (?t :c/v* (max ?v)))` or
/// `(select (?t :c/v* (max ?v)) (0 < ?v))`, among them.
fn head_fold(tree: &Syntax) -> Option<(&Syntax, &'static str, String, &[Syntax])> {
    if tree.applies() != Some("select") {
        return None;
    }
    let operand = tree.operand()?;
    let (head, rest) = operand.items.split_first()?;
    let (Some(_), _, value) = fact_parts(head)? else {
        return None;
    };
    let (word, out) = HEAD_FOLDS
        .iter()
        .find_map(|word| match wrapped(&value, word) {
            Some(Syntax::Variable(out)) => Some((*word, out.clone())),
            _ => None,
        })?;
    named_by_a_premise(&out, rest).then_some((head, word, out, rest))
}

/// Whether a premise among `premises` names `variable` where it could
/// bind it: a read, either side of an equality, or a formula's output.
/// Not a comparison, `(0 < ?v)`, which tests it, a formula's input,
/// `({:of ?v :with 1} math-sum ?n)`, which reads it, or a premise under
/// `unless`, which reads what holds no row.
fn named_by_a_premise(variable: &str, premises: &[Syntax]) -> bool {
    let named = Syntax::Variable(variable.to_string());
    premises.iter().any(|premise| {
        if premise.applies() == Some("unless") {
            return false;
        }
        match super::formula_parts(premise) {
            Some((_, name, _)) if comparison(name) => false,
            Some((_, "=", _)) => mentions(premise, &named),
            Some((_, _, output)) => mentions(output, &named),
            None => mentions(premise, &named),
        }
    })
}

/// Whether `name`, a formula's, is a comparison, `<` or `!=`, which tests
/// its sides and binds neither, as `=` may.
fn comparison(name: &str) -> bool {
    name != "=" && !name.chars().any(char::is_alphanumeric)
}

/// Whether `word`, a claim's type, is one whose values `max` and `min`
/// rank, and which a head fold folds into: a number of any size, `text`
/// or `entity`.
fn ordered(word: &str) -> bool {
    let (class, _) = crate::primitive::sized(word);
    matches!(class, "integer" | "natural" | "float" | "text" | "entity")
}

/// The forms a head fold's premises may take, as a refusal names them.
const PLAIN: &str = "a read of one relation, naming no layer by `:in` and of no value it \
                     may miss (a `!` read of the channel is one), a formula applied by name, \
                     or an equality of variables or of a variable and a value written out \
                     in full";

/// Whether `premise` is a form a head fold's laid rule takes as the
/// select does: a read of one relation, in no layer it names and of no
/// value it may miss, a formula applied by name, or an equality of two
/// variables or of a variable and a value written out in full. A head
/// fold beside any other premise is refused (to confirm: widening the
/// fold to it). A primitive resolver fact, `(_ claim-one {…})`, has a
/// formula's shape and is plain too: both paths read it as a fact, and it
/// binds nothing the fold counts ([`head_binds`]).
fn plain(premise: &Syntax) -> bool {
    if let Some((input, name, output)) = super::formula_parts(premise) {
        let term = |side: &Syntax| matches!(side, Syntax::Variable(_)) || ground(side);
        return match name {
            "=" => term(input) && term(output),
            _ => !crate::supplied::NAMES.contains(&name),
        };
    }
    let Some((Some(_), relation, value)) = fact_parts(premise) else {
        return false;
    };
    let mut all = Vec::new();
    value.variables(&mut all);
    let mut bound = Vec::new();
    required(&value, &mut bound);
    relation.as_label().is_some() && applied_layer(premise).is_none() && all == bound
}

/// Whether what `premise`, a formula among `premises`, reads is bound by
/// another premise, [`head_binds`]: each side of an equality or a
/// comparison, and each input of a formula the engine computes. A rule
/// derives only what its premises bind, so a laid rule holding `(?q =
/// ?r)` with neither side read would not be one; a head fold beside such
/// a premise is refused. Any other premise is settled. `bound` keeps what
/// was found of each variable, so a pass over the premises asks it once.
fn settled(premise: &Syntax, premises: &[Syntax], bound: &mut BTreeMap<String, bool>) -> bool {
    let Some((input, name, output)) = super::formula_parts(premise) else {
        return true;
    };
    let engine = crate::compile::ENGINE_FORMULAS
        .iter()
        .any(|(known, _)| *known == name);
    let mut read = Vec::new();
    if name == "=" || comparison(name) {
        input.variables(&mut read);
        output.variables(&mut read);
    } else if engine {
        input.variables(&mut read);
    }
    read.into_iter().all(|variable| match bound.get(&variable) {
        Some(binds) => *binds,
        None => {
            let binds = head_binds(&variable, premises);
            bound.insert(variable, binds);
            binds
        }
    })
}

#[cfg(test)]
std::thread_local! {
    /// How many times [`head_binds`] has read a select's premises for a
    /// variable on this thread, which a test reads: the work a refusal
    /// does over many premises.
    static BINDINGS_ASKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether a premise among `premises` binds `variable` for a head fold: a
/// read that does not fold naming it as its subject or in its value (not
/// its layer), a formula making it, or an equality tying it to a value
/// written out or to a variable such a read binds. An equality that only
/// tests two variables nothing else binds binds neither.
fn head_binds(variable: &str, premises: &[Syntax]) -> bool {
    #[cfg(test)]
    BINDINGS_ASKED.with(|asked| asked.set(asked.get() + 1));
    let read = |variable: &str| read_binds(variable, premises);
    if read(variable) {
        return true;
    }
    let others: Vec<&Syntax> = premises.iter().collect();
    if made_by_a_formula(variable, &others) {
        return true;
    }
    premises.iter().any(|premise| {
        let Some((left, "=", right)) = super::formula_parts(premise) else {
            return false;
        };
        let tied = |this: &Syntax, other: &Syntax| {
            matches!(this, Syntax::Variable(name) if name == variable)
                && match other {
                    Syntax::Variable(other) => read(other),
                    value => ground(value),
                }
        };
        tied(left, right) || tied(right, left)
    })
}

/// Whether a read among `premises` that does not fold names `variable`
/// as its subject or in its value, not under `option`: what binds a head
/// fold's subject, and one way to bind its value.
fn read_binds(variable: &str, premises: &[Syntax]) -> bool {
    premises.iter().any(|premise| {
        if premise.applies() == Some("unless")
            || folds(premise)
            || super::formula_parts(premise).is_some()
        {
            return false;
        }
        let Some((subject, relation, value)) = fact_parts(premise) else {
            return false;
        };
        if relation.as_label().is_none() {
            return false;
        }
        let mut named = Vec::new();
        required(&value, &mut named);
        if let Some(subject) = subject {
            subject.variables(&mut named);
        }
        named.iter().any(|name| name == variable)
    })
}

/// The variables `value`, a read's value, binds wherever it holds: each
/// but those read under `option`, which may be missing.
fn required(value: &Syntax, into: &mut Vec<String>) {
    if wrapped(value, "option").is_some() {
        return;
    }
    match value {
        Syntax::Map(entries) => {
            for (_, member) in entries {
                required(member, into);
            }
        }
        other => other.variables(into),
    }
}

/// Whether `value`, written out, is one value: no variable and no `_`.
fn ground(value: &Syntax) -> bool {
    let mut named = Vec::new();
    value.variables(&mut named);
    named.is_empty() && !mentions(value, &Syntax::Blank)
}

/// Whether `tree` holds `part` anywhere in it.
fn mentions(tree: &Syntax, part: &Syntax) -> bool {
    if tree == part {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            mentions(operator, part)
                || operand.items.iter().any(|item| mentions(item, part))
                || operand.terms.values().any(|term| mentions(term, part))
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| mentions(key, part) || mentions(value, part)),
        Syntax::Tuple(items) => items.iter().any(|item| mentions(item, part)),
        _ => false,
    }
}

/// Whether `variable` is the output of a formula among `others`, `(?x
/// math-floor ?n)`, which binds it: only a formula the engine computes
/// makes a value. A comparison, `(?w > ?v)`, tests its sides and makes
/// nothing, and a word a rule about syntax expands is not counted.
fn made_by_a_formula(variable: &str, others: &[&Syntax]) -> bool {
    others.iter().any(|premise| {
        super::formula_parts(premise).is_some_and(|(_, name, output)| {
            crate::compile::ENGINE_FORMULAS
                .iter()
                .any(|(known, _)| *known == name)
                && matches!(output, Syntax::Variable(found) if found == variable)
        })
    })
}

/// A select whose head folds its rows, [`head_fold`], as a select of the
/// relation a rule of its own derives, folding what the premises bind by
/// the head's subject, as a concept's head folds a field, and as SQL's
/// `SELECT max(v) … GROUP BY`: `(select (?t :out/m (max ?v)) (?t :c/v*
/// ?v))` lays
///
/// ```clj
/// (deduce {:when #{(?t :c/v* ?v)} :assert #{(?t :fold-<hash>/max* ?v)}})
/// ```
///
/// and reads `(?t :fold-<hash>/max* (max ?m))`, an election over the
/// rows' values, beside the premises as written, reported as `:out/m`. The head's
/// relation is not read: it names what the select answers, and its claim
/// gives the fold its type. Here the relation is named by `at`, the
/// select's place in the document, which tells the document's folds
/// apart until the premises are resolved; it is then named by what it
/// folds ([`named`]), so two selects of one meaning fold one rule.
/// `None` for any other form.
fn lift_head(
    tree: &Syntax,
    at: usize,
    relations: &Relations,
    defined: &BTreeSet<String>,
) -> Result<Option<Lifted>, Refusal> {
    if let Some((head, out)) = fold_beside(tree) {
        return Err((
            vec![Segment::Item(0)],
            Error::Unsupported(format!(
                "{head} folds ?{out} beside other relations: a select's head folds the \
                 select's rows into one relation; select the fold alone, `(?s :rel (max \
                 ?{out}))`, and the other relations in a select of its own"
            )),
        ));
    }
    let Some((head, word, out, rest)) = head_fold(tree) else {
        return Ok(None);
    };
    let at_head = || vec![Segment::Item(0)];
    let refuse = |error: Error| -> Refusal { (at_head(), error) };
    let Some((Some(subject), relation_name, _)) = fact_parts(head) else {
        return Ok(None);
    };
    // A relation no claim declares, one naming several claims, and a
    // head of no subject, `_`, are refused as before, by the head's
    // reading: `Error::Undeclared`, `Error::Several`, and a report of no
    // entity.
    let Some(named) = relation_name.as_label() else {
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows into {relation_name}, which is no relation \
             written out: name the relation the head folds into"
        ))));
    };
    if matches!(subject, Syntax::Blank) {
        return Ok(None);
    }
    // A concept the document defines has no claim yet: its relation is
    // derived by the concept, never folded into.
    if defined.contains(named) {
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows into {relation_name}, which a rule concludes: a \
             select's head folds into a concept of a word whose values are ordered, \
             `integer`, `natural`, `float`, `text` or `entity`"
        ))));
    }
    let claims = relations.settled(named);
    let Some(claim) = claims.first() else {
        return Ok(None);
    };
    if claims.len() > 1 {
        return Ok(None);
    }
    // Only a head typed by a word whose values are ordered, `integer`,
    // `natural`, `float`, `text` or `entity`, holds one value of a kind
    // the rows' values are checked against here and `max` and `min` rank
    // (to confirm: folding into the others).
    if claim.concept || !matches!(&claim.value, super::claim::Type::Word(word) if ordered(word)) {
        let kind = match claim.concept {
            true => "which a rule concludes".to_string(),
            false => format!("a concept of {}", claim.value.form()),
        };
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows into {relation_name}, {kind}: a select's head \
             folds into a concept of a word whose values are ordered, `integer`, `natural`, \
             `float`, `text` or `entity`"
        ))));
    }
    if !matches!(
        subject,
        Syntax::Variable(_) | Syntax::Constant(dialog_corpus::Value::Entity(_))
    ) {
        return Err(refuse(Error::Refused(format!(
            "{head} folds the select's rows by {subject}, which is no entity: the rows are \
             grouped by the head's subject, a variable or an entity"
        ))));
    }
    // The premises are the laid rule's too: each one is a form both
    // read alike, and reads only what another binds. Each check is a pass
    // over every premise, so which premise is refused, and why, is the
    // same whatever order they are written in and whatever their
    // variables are named ([`blocked`]).
    let blocking = |(premises, several): (String, bool), one: &str, more: &str| -> Refusal {
        let why = if several { more } else { one };
        refuse(Error::Unsupported(format!(
            "{head} folds the select's rows, and {premises} {why}: a head fold's premises are \
             each {PLAIN}"
        )))
    };
    let supplied = |premise: &Syntax| {
        super::formula_parts(premise)
            .is_some_and(|(_, name, _)| crate::supplied::NAMES.contains(&name))
    };
    if let Some(found) = blocked(rest, supplied) {
        return Err(blocking(
            found,
            "asks a supplied formula",
            "ask a supplied formula",
        ));
    }
    if let Some(found) = blocked(rest, |premise| {
        !plain(premise) && names_a_gather(premise).is_none()
    }) {
        return Err(blocking(found, "is none of these", "are none of these"));
    }
    if let Some((premises, several)) = blocked(rest, |premise| {
        folds(premise) || names_a_gather(premise).is_some()
    }) {
        let (the, fold, read) = match several {
            false => ("the premise ", "folds", "the premise's read"),
            true => ("", "fold", "each premise's read"),
        };
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows, and {the}{premises} {fold} as well: fold {read} in \
             a rule, and select the fold over what it concludes"
        ))));
    }
    let mut bound = BTreeMap::new();
    if let Some(found) = blocked(rest, |premise| !settled(premise, rest, &mut bound)) {
        return Err(blocking(
            found,
            "reads a variable no other premise binds, by a read, a formula or a tie to either",
            "read variables no other premise binds, by a read, a formula or a tie to either",
        ));
    }
    if !head_binds(&out, rest) {
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds ?{out}, which no premise binds by a read, a formula the engine \
             computes, or a tie to either or to a value written out in full"
        ))));
    }
    // A `!` name is shorthand for the channel, `:in :channel`: a layer.
    if applied_layer(head).is_some() || named.ends_with('!') {
        return Err(refuse(Error::Refused(format!(
            "{head} folds the select's rows and names a layer: what it answers is in no \
             layer; name the layer on the premises that read"
        ))));
    }
    let unbound = match subject {
        Syntax::Variable(name) => !read_binds(name, rest),
        constant => !rest.iter().any(|premise| {
            premise.applies() != Some("unless")
                && super::formula_parts(premise).is_none()
                && fact_parts(premise).is_some_and(|(_, relation, _)| relation.as_label().is_some())
                && mentions(premise, constant)
        }),
    };
    if unbound {
        return Err(refuse(Error::Refused(format!(
            "{head} folds the select's rows by {subject}, which no premise reads: the rows \
             are grouped by the head's subject, so a premise reads it"
        ))));
    }
    // What the premises bind `out` to is what the head's relation holds,
    // refused here in the author's terms as a rule's write would be.
    // A value a concept's read binds, or one tied to it, is refused: what
    // type it is of is not known here. A concept or a view the
    // document defines, however written, a rule about syntax's expansion
    // among them, is declared only after the fold is lifted: `defined`
    // names it. A relation nothing declares or defines is refused by the
    // select's own reading, `Error::Undeclared` or `Error::Misnamed`.
    let by_a_concept = |variable: &str| {
        rest.iter().any(|premise| {
            fact_parts(premise).is_some_and(|(_, relation, value)| {
                relation.as_label().is_some_and(|name| {
                    defined.contains(name)
                        || relations.claims(name).iter().any(|claim| claim.concept)
                }) && mentions(&value, &Syntax::Variable(variable.to_string()))
            })
        })
    };
    let tied_to_a_concept = rest.iter().any(|premise| {
        let Some((Syntax::Variable(left), "=", Syntax::Variable(right))) =
            super::formula_parts(premise)
        else {
            return false;
        };
        (left == &out && by_a_concept(right)) || (right == &out && by_a_concept(left))
    });
    if by_a_concept(&out) || tied_to_a_concept {
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds ?{out}, which a read of what a rule concludes binds: a select's head \
             folds a value a read of a concept binds; fold it in the rule, or read the concepts the \
             rule reads"
        ))));
    }
    let types = super::view::types_checked(rest, relations, super::Claim::written);
    if let Some(bound) = types.get(&out)
        && let Some(unfit) = super::view::unfit(&claim.value, bound)
    {
        return Err(refuse(Error::Mistyped(Box::new(crate::Mistyped {
            write: head.to_string(),
            variable: format!("?{out}"),
            declared: claim.value.form().to_string(),
            bound: unfit,
            folds: true,
            whole: None,
            given: None,
        }))));
    }
    // Arithmetic making `out` of another kind than the head's claim is
    // refused naming the head, as the laid rule's write would be.
    if let Syntax::Application(operator, operand) = head {
        let mut items = operand.items.clone();
        items[1] = Syntax::Variable(out.clone());
        let write = Syntax::Application(
            operator.clone(),
            crate::syntax::Parameters {
                items,
                terms: operand.terms.clone(),
            },
        );
        if !super::view::arithmetic_mixed(rest, &[], &[write], &[], relations).is_empty() {
            return Err(refuse(Error::Unsupported(format!(
                "{head} folds ?{out}, which arithmetic makes of another kind than {}, the \
                 concept of {relation_name}: make ?{out} of the arithmetic's kind, or declare \
                 the concept's type",
                claim.value.form()
            ))));
        }
    }
    let framed = data::tuple([
        data::text("select"),
        data::text("at"),
        data::text(at.to_string()),
    ])
    .map_err(refuse)?;
    let attribute = format!("{}/{word}", hashed_in(HEAD_FOLDED, &framed));
    let folded = short(&attribute);
    let kind = claim.value.form();
    // The rows' values are derived into a starred relation of the
    // select's own, each value a claim, and the select elects among them
    // by the head's word, as a read that elects does: what a deduction
    // folds by is `count` and `distinct`, and an election over a starred
    // relation is the fold `max` or `min` of its values.
    let fold_claim =
        parsed(&format!("(concept :{folded}* :the {attribute} :as {kind})")).map_err(refuse)?;
    // The templates name only variables of their own, renamed to names
    // an author cannot write before the author's are placed, so `?s` or
    // `?o` written by an author is the author's.
    let author = |tree: Syntax| -> Syntax {
        let tree = renamed(tree, "s", "s[head]");
        let tree = renamed(tree, "o", "o[head]");
        let tree = placed(tree, "s[head]", subject);
        placed(tree, "o[head]", &Syntax::Variable(out.clone()))
    };
    let rule = format!("(deduce {{:when #{{}} :assert #{{(?s :{folded}* ?o)}}}})");
    let mut rule = author(parsed(&rule).map_err(refuse)?);
    if let Syntax::Application(_, operand) = &mut rule
        && let Some(when) = when_mut(operand)
    {
        *when = super::set(rest.to_vec());
    }
    // The select reads the fold into a variable of its own, beside the
    // premises as its author wrote them, so every check a select's
    // premises meet they meet as before, and a refusal names them as
    // written; each row of a subject reports the one fold.
    let read = {
        let tree = renamed(
            parsed(&format!("(?s :{folded}* ({word} ?m))")).map_err(refuse)?,
            "m",
            "m[head]",
        );
        let tree = renamed(tree, "s", "s[head]");
        placed(tree, "s[head]", subject)
    };
    let mut answers = Vec::new();
    if let (Some((domain, name)), Some((fold_domain, _))) =
        (claim.the.split_once('/'), attribute.split_once('/'))
    {
        answers.push((fold_domain.into(), domain.into(), name.into()));
    }
    let Syntax::Application(operator, operand) = tree else {
        return Ok(None);
    };
    let mut operand = operand.clone();
    operand.items = std::iter::once(read).chain(rest.iter().cloned()).collect();
    Ok(Some(Lifted {
        tree: Syntax::Application(operator.clone(), operand),
        claims: vec![fold_claim],
        rules: vec![rule],
        answers,
        transient: true,
    }))
}

/// `tree` with each read folding in its term read from the fold's
/// relation, and that relation's claim and rule; `None` where no read of
/// it folds. `at` is the place of `tree` in its document, and `display`
/// is as [`reads_a_fold`] takes it.
pub(crate) fn lift(
    tree: &Syntax,
    at: usize,
    relations: &Relations,
    display: &dyn Fn(&str) -> bool,
    defined: &BTreeSet<String>,
) -> Result<Option<Lifted>, Refusal> {
    if let Some(lifted) = lift_head(tree, at, relations, defined)? {
        return Ok(Some(lifted));
    }
    let Some((held, written)) = written_premises(tree, display) else {
        return Ok(None);
    };
    let mut operand = tree.operand().cloned().unwrap_or_default();
    let base = Path::new();
    let places: Vec<usize> = match held {
        Premises::Items(from) => (from..from + written.len()).collect(),
        Premises::Before => {
            let (premises, _) = before_writes(&operand.items);
            premises.iter().map(|(at, _)| *at).collect()
        }
        Premises::When => Vec::new(),
    };
    let place = |index: usize| -> Path {
        let mut path = base.clone();
        path.extend(places.get(index).map(|at| Segment::Item(*at)));
        path
    };
    let mut lifted = Lifted {
        tree: Syntax::Blank,
        claims: Vec::new(),
        rules: Vec::new(),
        answers: Vec::new(),
        transient: false,
    };
    let is_select = matches!(held, Premises::Items(0));
    for (index, premise) in written.iter().enumerate() {
        let refused = match (premise.applies(), premise.operand()) {
            (Some("unless"), Some(negated)) => negated.items.iter().find_map(|held| {
                let named = names_a_gather(held).map(|_| {
                    Error::Unsupported(format!(
                        "{premise} gathers under `unless`: name what is gathered in a premise, and \
                         say what it is not under `unless`"
                    ))
                });
                named.or_else(|| unnamed_gather(held))
            }),
            // What a select reports first it reads as it is written.
            _ if is_select && index == 0 => None,
            _ => unnamed_gather(premise),
        };
        if let Some(error) = refused {
            return Err((place(index), error));
        }
    }
    let heads = heads_of(held, &operand);
    let writes =
        matches!(held, Premises::Items(0) | Premises::Before) || tree.applies() == Some("induce");
    let whole = matches!(held, Premises::When);
    let told = named::told(&heads, &written, writes, whole, relations, &mut lifted)
        .map_err(|(index, error)| (place(index), error))?;
    let written: Vec<(usize, Syntax)> = match told {
        Some(told) => {
            put_heads(held, &mut operand, told.heads);
            told.premises
        }
        None => written.into_iter().cloned().enumerate().collect(),
    };
    let mut premises: Vec<Syntax> = Vec::new();
    // Each variable a fold binds, with the read that binds it.
    let mut binding: Vec<(String, Syntax)> = Vec::new();
    for (at, (index, premise)) in written.iter().enumerate() {
        let index = *index;
        let refuse = |error: Error| -> Refusal { (place(index), error) };
        let others: Vec<&Syntax> = written
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != at)
            .map(|(_, (_, premise))| premise)
            .collect();
        // A fold inside `unless`, `(unless (?b :board/score* (count
        // ?l)))`: each member of `unless` is a negation of its own, so
        // the fold of a subject the other premises bind is made among
        // them, into a variable of its own, and what the member says of
        // it, that it is `?l`, is what must not hold. A subject nothing
        // else binds reads the fold's relation as it is.
        if let Some(members) = unless_folding(premise) {
            let mut kept = Vec::new();
            for member in members {
                if !folds(member) {
                    kept.push(member.clone());
                    continue;
                }
                let folding = folding(member, &others, relations, &mut lifted, &mut binding)
                    .map_err(refuse)?;
                if !folding.grouped {
                    kept.push(folding.read(&folding.out).map_err(refuse)?);
                    continue;
                }
                let made = format!("{}[unless]", folding.out);
                premises.extend(folding.group(&made, "unless ").map_err(refuse)?);
                kept.push(
                    parsed("(?u = ?o)")
                        .map(|tree| {
                            let tree = placed(tree, "u", &Syntax::Variable(made.clone()));
                            placed(tree, "o", &Syntax::Variable(folding.out.clone()))
                        })
                        .map_err(refuse)?,
                );
            }
            let mut operand = premise.operand().cloned().unwrap_or_default();
            operand.items = kept;
            premises.push(match premise {
                Syntax::Application(operator, _) => Syntax::Application(operator.clone(), operand),
                other => other.clone(),
            });
            continue;
        }
        if !folds(premise) || !matches!(fact_parts(premise), Some((Some(_), _, _))) {
            premises.push(elected(premise));
            continue;
        }
        let folding =
            folding(premise, &others, relations, &mut lifted, &mut binding).map_err(refuse)?;
        // A select's first part reports: a fold there is reported as the
        // value the premises bind, so its read is a premise as any
        // other's is.
        let reported = matches!(held, Premises::Items(0)) && index == 0;
        if !folding.grouped || reported {
            premises.push(folding.read(&folding.out).map_err(refuse)?);
        }
        if folding.grouped {
            premises.extend(folding.group(&folding.out, "").map_err(refuse)?);
        }
    }
    match held {
        Premises::Items(from) => {
            operand.items.truncate(from);
            operand.items.extend(premises);
        }
        Premises::Before => {
            // It opens with a fact, which says that it writes.
            let opens = |premise: &Syntax| super::is_fact(premise) && !folds(premise);
            if let Some(first) = premises.iter().position(opens) {
                premises[..=first].rotate_right(1);
            }
            let (_, others) = before_writes(&operand.items);
            let others: Vec<Syntax> = others.into_iter().cloned().collect();
            operand.items = premises.into_iter().chain(others).collect();
        }
        Premises::When => {
            if let Some(when) = when_mut(&mut operand) {
                *when = Syntax::Map(
                    premises
                        .into_iter()
                        .map(|premise| (Syntax::Reference(String::new()), premise))
                        .collect(),
                );
            }
        }
    }
    let Syntax::Application(operator, _) = tree else {
        return Ok(None);
    };
    lifted.tree = Syntax::Application(operator.clone(), operand);
    Ok(Some(lifted))
}

/// The heads of the form `operand` is of, whose premises are `held`: what it
/// concludes, one, or the sets of a form written as a map.
fn heads_of(held: Premises, operand: &crate::syntax::Parameters) -> Vec<Syntax> {
    match held {
        // A select's first fact is what it asks for.
        Premises::Items(from) => operand.items.iter().take(from.max(1)).cloned().collect(),
        Premises::Before => before_writes(&operand.items)
            .1
            .into_iter()
            .cloned()
            .collect(),
        Premises::When => {
            let written = operand.items.first().and_then(|first| match first {
                Syntax::Map(entries) => Some(entries),
                _ => None,
            });
            let of_map = (written.into_iter().flatten())
                .filter(|(key, _)| is_head(key.as_label()))
                .flat_map(|(_, held)| members(held));
            let of_terms = (operand.terms.iter())
                .filter(|(key, _)| is_head(Some(key)))
                .flat_map(|(_, held)| members(held));
            of_map.chain(of_terms).collect()
        }
    }
}

fn is_head(key: Option<&str>) -> bool {
    matches!(key, Some("assert" | "retract"))
}

/// The members of a set, or the one thing `held` is.
fn members(held: &Syntax) -> Vec<Syntax> {
    match held {
        Syntax::Map(entries) => entries.iter().map(|(_, member)| member.clone()).collect(),
        other => vec![other.clone()],
    }
}

/// Put `heads` where [`heads_of`] took them.
fn put_heads(held: Premises, operand: &mut crate::syntax::Parameters, heads: Vec<Syntax>) {
    let mut heads = heads.into_iter();
    match held {
        // A select's is a premise too.
        Premises::Items(0) | Premises::Before => {}
        Premises::Items(from) => {
            let written = operand.items.iter_mut().take(from);
            written.zip(heads).for_each(|(item, head)| *item = head);
        }
        Premises::When => {
            let mut put = |held: &mut Syntax| {
                let members: Vec<&mut Syntax> = match held {
                    Syntax::Map(entries) => entries.iter_mut().map(|(_, member)| member).collect(),
                    other => vec![other],
                };
                members
                    .into_iter()
                    .zip(&mut heads)
                    .for_each(|(member, head)| *member = head);
            };
            if let Some(Syntax::Map(entries)) = operand.items.first_mut() {
                let heads = entries
                    .iter_mut()
                    .filter(|(key, _)| is_head(key.as_label()));
                heads.for_each(|(_, held)| put(held));
            }
            let terms = operand
                .terms
                .iter_mut()
                .filter(|(key, _)| is_head(Some(key)));
            terms.for_each(|(_, held)| put(held));
        }
    }
}

/// What one folding read comes to: its subject, the variable its
/// aggregator binds, the short name of the fold's relation and the
/// aggregator's word, and whether its subject is a group though it may
/// hold no value.
struct Folding {
    subject: Syntax,
    out: String,
    word: &'static str,
    folded: String,
    grouped: bool,
}

impl Folding {
    /// The read of the fold's relation binding `into`, a subject with no
    /// value left out.
    fn read(&self, into: &str) -> Result<Syntax, Error> {
        parsed(&format!("({} :{} ?{into})", self.subject, self.folded))
    }

    /// The premises binding `into` to the fold of a group, its identity
    /// where the group holds no value: `0` for `count`, `#{}` for
    /// `distinct`. The templates name only variables of their own,
    /// renamed to names an author cannot write (`marked` tells the ones
    /// of a fold inside `unless` apart) before the author's are placed,
    /// so `?held` or `?none` written by an author is the author's.
    fn group(&self, into: &str, marked: &str) -> Result<Vec<Syntax>, Error> {
        let kept = format!("{}[{marked}fold]", self.out);
        let none = format!("{}[{marked}none]", self.out);
        let author = |tree: Syntax| -> Syntax {
            let tree = renamed(tree, "h", &kept);
            let tree = renamed(tree, "z", &none);
            let tree = placed(tree, "s", &self.subject);
            placed(tree, "o", &Syntax::Variable(into.to_string()))
        };
        let mut premises = Vec::new();
        // The empty set is built by an equality, as a constraint builds
        // a value; a constant one is a pattern `coalesce` does not take.
        let fallback = match self.word {
            "count" => "0",
            _ => {
                premises.push(author(parsed("(?z = #{})")?));
                "?z"
            }
        };
        premises.push(author(parsed(&format!(
            "(?s :{} (option ?h))",
            self.folded
        ))?));
        premises.push(author(parsed(&format!(
            "({{:source ?h :fallback {fallback}}} coalesce ?o)"
        ))?));
        Ok(premises)
    }
}

/// The members of `premise` where it is an `unless` one of whose members
/// folds.
fn unless_folding(premise: &Syntax) -> Option<&[Syntax]> {
    if premise.applies() != Some("unless") {
        return None;
    }
    let operand = premise.operand()?;
    operand
        .items
        .iter()
        .any(folds)
        .then_some(operand.items.as_slice())
}

/// The fold `premise` reads, checked against the premises `others` beside
/// it, its claim and rule added to `lifted` once, and the variable it
/// binds to `binding`. One naming no layer reads `:in :memory`.
fn folding(
    premise: &Syntax,
    others: &[&Syntax],
    relations: &Relations,
    lifted: &mut Lifted,
    binding: &mut Vec<(String, Syntax)>,
) -> Result<Folding, Error> {
    let Some((Some(subject), relation_name, value)) = fact_parts(premise) else {
        return Err(Error::Refused(format!(
            "{premise} folds the values of no subject: a fold is grouped by the subject it reads"
        )));
    };
    let named = relation_name.as_label().unwrap_or_default();
    let claimed = relations.claims(named).first().map(|claim| &claim.value);
    // A keyed collection is read at its key, so what it folds is the
    // value at every key.
    if let (false, Some(super::claim::Type::Keyed { .. })) =
        (matches!(value, Syntax::Map(_)), claimed)
    {
        return Err(Error::Refused(format!(
            "{premise} folds a keyed collection and leaves its key out: read the value at \
             every key, `({subject} {relation_name} {{_ {value}}})`"
        )));
    }
    // The value folded: the whole value, or an entry's at its key.
    let (key, term) = match &value {
        Syntax::Map(entries) => (Some(entries[0].0.clone()), entries[0].1.clone()),
        other => (None, other.clone()),
    };
    let Some((word, Syntax::Variable(out))) = aggregator(&term) else {
        return Err(Error::Refused(format!(
            "{premise} folds into {term}: an aggregator in a read binds a variable, \
             `(count ?n)` or `(distinct ?s)`"
        )));
    };
    let identity = AGGREGATORS
        .iter()
        .find(|(known, _)| *known == word)
        .map(|(_, kind)| *kind)
        .unwrap_or("any");
    if let Some((_, other)) = binding.iter().find(|(name, _)| name == out) {
        return Err(Error::Twofold(format!("{other}"), premise.to_string()));
    }
    binding.push((out.clone(), premise.clone()));
    // What a fold makes is typed as any value: a count is a natural. A
    // number of any type is compared with it by value, and what is no
    // number would match no count.
    if identity != "any"
        && let Some((read, word)) = no_number(out, others, relations)
    {
        // What a formula makes is of no claim to declare otherwise.
        let made = others
            .iter()
            .any(|other| other.to_string() == read && super::formula_parts(other).is_some());
        let (gives, cure) = match made {
            true => ("gives", String::new()),
            false => (
                "reads",
                format!("declare that concept's type `{identity}`, or "),
            ),
        };
        return Err(Error::Refused(format!(
            "Dialog-DB refuses the rule: ?{out} is a count, a {identity}, by {premise}, \
             and {read} {gives} it as {word}: no {identity} is of type {word}, so it would match \
             nothing; {cure}read the count into a variable of its own"
        )));
    }
    // The key of an entry folded is the read's own: a key a premise
    // outside it names would make a group of each key.
    let key = match key {
        Some(Syntax::Variable(name)) if bound_by(&name, others) => {
            return Err(Error::Refused(format!(
                "{premise} folds the entries at ?{name}, and another premise reads \
                 ?{name}: what a fold reads is its own, `{{_ ({word} ?{out})}}` folds \
                 every entry, and a key read elsewhere is read in a rule that keeps \
                 each entry, folded where it is read"
            )));
        }
        Some(Syntax::Variable(_)) | Some(Syntax::Blank) => Some(Syntax::Blank),
        other => other,
    };
    let memory = super::keyword(crate::primitive::MEMORY);
    let layer = applied_layer(premise).unwrap_or(&memory);
    if let Syntax::Variable(name) = layer {
        return Err(Error::Unsupported(format!(
            "{premise} folds what it reads in the layer ?{name}: a fold reads in a layer \
             its read names, `:in :session`"
        )));
    }
    if matches!(subject, Syntax::Blank) {
        return Err(Error::Refused(format!(
            "{premise} folds the values of no subject: a fold is grouped by the subject \
             it reads, `(?s {relation_name} ({word} ?{out}))`"
        )));
    }
    // The read as the rule reads it, its subject and value variables.
    let read_text = format!("(?s {relation_name} ?w :in {layer})");
    // An entry or a member is read at its key, placed as written.
    let value_read = match &key {
        Some(key) => Syntax::Map(vec![(key.clone(), Syntax::Variable("v".into()))]),
        None => Syntax::Variable("v".into()),
    };
    let read = placed(parsed(&read_text)?, "w", &value_read);
    let attribute = relations
        .claims(named)
        .first()
        .map(|claim| claim.the.as_str())
        .unwrap_or(named);
    let folded = relation(
        &Read {
            attribute,
            starred: named.ends_with('*'),
            key: key.as_ref(),
            layer: Some(layer),
        },
        word,
    )?;
    let attribute = folded;
    let folded = short(&attribute);
    let claim = parsed(&format!(
        "(concept :{folded} :the {attribute} :as {identity})"
    ))?;
    let rule = parsed(&format!(
        "(deduce {{:when #{{{read}}} :assert #{{(?s :{folded} ({word} ?v))}}}})"
    ))?;
    if !lifted.claims.contains(&claim) {
        lifted.claims.push(claim);
        lifted.rules.push(rule);
        // A select reporting the fold answers it as the relation
        // folded, `(app.board {:of b:1 :score 2})`.
        if let Some((domain, name)) = relations
            .claims(named)
            .first()
            .and_then(|claim| claim.the.split_once('/'))
            && let Some((fold_domain, _)) = attribute.split_once('/')
        {
            lifted
                .answers
                .push((fold_domain.into(), domain.into(), name.into()));
        }
    }
    // A subject another premise binds, or a constant, is a group
    // though it holds no value: the fold's identity stands then. What a
    // select reports is a value the relation holds, so the fold it
    // reports first is read as it is: a subject with no value has no
    // fold to report.
    let grouped = match &subject {
        Syntax::Variable(name) => bound_by(name, others),
        _ => true,
    };
    Ok(Folding {
        subject: subject.clone(),
        out: out.clone(),
        word,
        folded,
        grouped,
    })
}

/// `tree` with the variable `name` replaced by `value`.
fn placed(tree: Syntax, name: &str, value: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(found) if found == name => value.clone(),
        Syntax::Application(..) if tree.applies() == Some(crate::primitive::QUOTE) => tree,
        Syntax::Application(operator, mut operand) => {
            operand.items = operand
                .items
                .into_iter()
                .map(|item| placed(item, name, value))
                .collect();
            operand.terms = operand
                .terms
                .into_iter()
                .map(|(label, term)| (label, placed(term, name, value)))
                .collect();
            Syntax::Application(Box::new(placed(*operator, name, value)), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .into_iter()
                .map(|(key, entry)| (placed(key, name, value), placed(entry, name, value)))
                .collect(),
        ),
        other => other,
    }
}

/// What a refusal says of the premises `blocks` finds among `premises`,
/// and whether they are several; `None` where it finds none. One is
/// quoted as its author wrote it. Several are grouped by their form
/// [`unnamed`], and the group of the least form is said: a group of one
/// is quoted, and one of several is counted, "2 premises of the form
/// `(? < ?)`". Only the author's names, or the order they are written in,
/// would choose one of them to quote.
fn blocked(premises: &[Syntax], mut blocks: impl FnMut(&Syntax) -> bool) -> Option<(String, bool)> {
    let mut found = premises.iter().filter(|premise| blocks(premise));
    let first = found.next()?;
    let Some(second) = found.next() else {
        return Some((first.to_string(), false));
    };
    let mut groups: BTreeMap<String, (&Syntax, usize)> = BTreeMap::new();
    for premise in [first, second].into_iter().chain(found) {
        let form = unnamed(premise).to_string();
        groups.entry(form).or_insert((premise, 0)).1 += 1;
    }
    let (form, (premise, count)) = groups.pop_first()?;
    Some(match count {
        1 => (premise.to_string(), false),
        _ => (format!("{count} premises of the form `{form}`"), true),
    })
}

/// `tree` with every variable written `?`, and what is written in an
/// order that carries no meaning, the members of a set and of an
/// `unless`, the fields of a struct and the relations of a fact of
/// several ([`super::read::several`]), in the order of their own such
/// forms, at every depth. The order of a tuple and of a formula's
/// positions is kept.
pub(super) fn unnamed(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Variable(_) => Syntax::Variable(String::new()),
        Syntax::Application(operator, operand) => {
            let items: Vec<Syntax> = operand.items.iter().map(unnamed).collect();
            // How many items are moved as one.
            let run = if tree.applies() == Some("unless") {
                1
            } else if super::read::several(tree).is_some() {
                2
            } else {
                items.len().max(1)
            };
            let mut runs: Vec<&[Syntax]> = items.chunks(run).collect();
            runs.sort_by_cached_key(|run| run.iter().map(Syntax::to_string).collect::<Vec<_>>());
            Syntax::Application(
                Box::new(unnamed(operator)),
                crate::syntax::Parameters {
                    items: runs.concat(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), unnamed(term)))
                        .collect(),
                },
            )
        }
        Syntax::Map(entries) => {
            let mut entries: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, value)| (unnamed(key), unnamed(value)))
                .collect();
            entries.sort_by_cached_key(|(key, value)| (key.to_string(), value.to_string()));
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(unnamed).collect()),
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) | Syntax::Said(..) => {
            tree.clone()
        }
    }
}

/// `tree` with the variable `from` named `to`.
fn renamed(tree: Syntax, from: &str, to: &str) -> Syntax {
    match tree {
        Syntax::Variable(name) if name == from => Syntax::Variable(to.to_string()),
        Syntax::Application(..) if tree.applies() == Some(crate::primitive::QUOTE) => tree,
        Syntax::Application(operator, mut operand) => {
            operand.items = operand
                .items
                .into_iter()
                .map(|item| renamed(item, from, to))
                .collect();
            operand.terms = operand
                .terms
                .into_iter()
                .map(|(label, term)| (label, renamed(term, from, to)))
                .collect();
            Syntax::Application(Box::new(renamed(*operator, from, to)), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .into_iter()
                .map(|(key, value)| (renamed(key, from, to), renamed(value, from, to)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .into_iter()
                .map(|item| renamed(item, from, to))
                .collect(),
        ),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{BINDINGS_ASKED, lift_head};
    use crate::check::check;
    use crate::{Analyzer, Error, parse};

    /// A head fold's refusal asks once of each variable whether a premise
    /// binds it, however many premises name it: `?a` below is named by
    /// every tie. Each asking reads every premise, so one for each
    /// mention would take time that grows with the cube of the premises.
    /// The askings are counted, as a clock would say what else the
    /// machine does.
    #[dialog_common::test]
    fn it_asks_once_whether_each_variable_of_a_head_fold_is_bound() {
        const TIES: usize = 40;
        let mut analyzer = Analyzer::new().unwrap();
        let checked = check(
            &analyzer,
            "(concept :c/v :the xyz.c/v :as integer) (concept :out/m :the xyz.out/m :as integer)",
        );
        analyzer.applied(&checked);
        assert_eq!(checked.refusals().count(), 0);
        let ties: String = (0..TIES).map(|at| format!(" (?a = ?b{at})")).collect();
        let select = format!("(select (?h :out/m (max ?n)) (?h :c/v* ?n){ties})");
        let tree = parse(&select).unwrap().remove(0);
        let before = BINDINGS_ASKED.with(std::cell::Cell::get);
        let lifted = lift_head(&tree, 0, analyzer.relations(), &BTreeSet::new());
        let asked = BINDINGS_ASKED.with(std::cell::Cell::get) - before;
        let Err((_, error)) = lifted else {
            panic!("not refused: {select}");
        };
        assert!(
            matches!(&error, Error::Unsupported(why)
                if why.contains("40 premises of the form `(? = ?)`")),
            "{error:?}"
        );
        // `?a`, which no premise binds, so no tie's other side is asked.
        assert_eq!(asked, 1);
    }
}
