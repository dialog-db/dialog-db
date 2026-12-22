//! An aggregator read in a premise: `(?b :board/score* (count ?n))`
//! binds `?n` to how many scores `?b` has, and `(?b :board/score*
//! (distinct ?s))` binds `?s` to the set of their distinct values
//! (`design/notation-integration.md`, "Electors and aggregators").
//!
//! The fold is a stored rule, so a premise reads it as it reads any
//! derived value, in a select, a concept, a `deduce` or a view, and a
//! subscription keeps it current as it keeps any derived relation. A
//! read folding `(?s REL VALUE)` derives a relation of the notation's
//! own, named by a hash of what the read reads as resolved (the
//! attribute its claim keeps it under, the star, the key and the layer),
//! so every premise folding one read alike reads one rule, and a fold
//! of another attribute written by the same name, on another replica, is
//! another rule:
//!
//! ```clj
//! (deduce (?s :dialog.n.f.<hash>/count (count ?v)) (?s :board/score* ?v))
//! ```
//!
//! and the premise reads that relation in its place. Where another
//! premise binds the subject, the subject is a group though it has no
//! value: the read is optional and an empty group gives the fold's
//! identity, `0` for `count` and `#{}` for `distinct`. A select lays the
//! rule over its read alone; a definition stores it beside its own.

use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
use crate::data;
use crate::syntax::Syntax;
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
    relation
        .strip_prefix(FOLDED)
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

/// The aggregator a read's term applies and the variable it binds:
/// `(count ?n)` is `count` and `n`.
fn aggregator(term: &Syntax) -> Option<(&'static str, &Syntax)> {
    AGGREGATORS
        .iter()
        .find_map(|(word, _)| wrapped(term, word).map(|inner| (*word, inner)))
}

/// Whether `tree` folds in a read's term anywhere among `premises`.
fn folds(premise: &Syntax) -> bool {
    fact_parts(premise).is_some_and(|(_, _, value)| match &value {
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
}

fn premises_of(tree: &Syntax, display: &dyn Fn(&str) -> bool) -> Option<Premises> {
    let operand = tree.operand()?;
    match tree.applies()? {
        "select" => Some(Premises::Items(0)),
        "concept" | "rule" | "deduce" | "induce"
            if matches!(operand.items.first(), Some(Syntax::Map(_)))
                || operand.terms.contains_key("when") =>
        {
            Some(Premises::When)
        }
        "concept" | "rule" | "deduce" => Some(Premises::Items(1)),
        // A display macro's view, `(view/html head premise…)`, is read
        // as the concept it expands to.
        word if display(word) => Some(Premises::Items(1)),
        // A write with premises: what it writes, then what must hold.
        "assert" | "retract" if operand.items.len() > 1 => Some(Premises::Items(1)),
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

/// A read among `others` of `variable`, or of a variable an equality
/// ties to it, at a kind of number other than `kind`'s, with the type it
/// reads: `(?b :board/limit ?n)` of an integer, beside a count's `?n`.
fn mistyped(
    variable: &str,
    kind: &str,
    others: &[&Syntax],
    relations: &Relations,
) -> Option<(String, String)> {
    let class = |word: &str| crate::primitive::sized(word).0.to_string();
    let numeric = |word: &str| matches!(class(word).as_str(), "natural" | "integer" | "float");
    // The variables an equality ties to `variable`, and itself.
    let mut tied = vec![variable.to_string()];
    for premise in others {
        if let Some((Syntax::Variable(left), "=", Syntax::Variable(right))) =
            super::formula_parts(premise)
        {
            if left == variable {
                tied.push(right.clone());
            } else if right == variable {
                tied.push(left.clone());
            }
        }
    }
    let is_tied = |value: &Syntax| matches!(value, Syntax::Variable(name) if tied.contains(name));
    for premise in others {
        if premise.applies() == Some("unless") || folds(premise) {
            continue;
        }
        let Some((Some(_), relation, value)) = fact_parts(premise) else {
            continue;
        };
        let Some(claim) = relation
            .as_label()
            .and_then(|name| relations.claims(name).first())
        else {
            continue;
        };
        let words: Vec<&str> = match (&value, &claim.value) {
            (Syntax::Map(entries), super::claim::Type::Record(members)) => entries
                .iter()
                .filter(|(_, value)| is_tied(value))
                .filter_map(|(key, _)| {
                    let name = super::member(key)?;
                    members
                        .iter()
                        .find(|(known, _)| known == name)
                        .and_then(|(_, field)| field.kind.word())
                })
                .collect(),
            (value, kind) if is_tied(value) => kind.word().into_iter().collect(),
            _ => Vec::new(),
        };
        if let Some(word) = words
            .into_iter()
            .find(|word| numeric(word) && class(word) != class(kind))
        {
            return Some((premise.to_string(), word.to_string()));
        }
    }
    None
}

/// The relation a fold derives, of the read `read` names: a hash of what
/// it reads as resolved, the attribute its claim keeps it under
/// (`claim.the`), the star, the key and the layer, and the aggregator's
/// word. Two replicas claiming one written name for two attributes fold
/// two relations, so a rule a peer stores never changes what a fold of
/// another attribute answers.
fn relation(read: &Read<'_>, word: &str) -> Result<String, Error> {
    let shown = |part: Option<&Syntax>| part.map(ToString::to_string).unwrap_or_default();
    let framed = data::list([
        data::text("fold"),
        data::text(word),
        data::text(read.attribute),
        data::text(if read.starred { "*" } else { "" }),
        data::text(shown(read.key)),
        data::text(shown(read.layer)),
    ])?;
    Ok(format!("{}/{word}", hashed(&framed)))
}

/// The domain of a fold's relation, named by a hash of `framed`, what
/// the fold reads: `dialog.n.f.<hash>`.
fn hashed(framed: &dialog_corpus::Value) -> String {
    hashed_in(FOLDED, framed)
}

/// [`hashed`] under the family `family`: a select's head fold's is
/// [`HEAD_FOLDED`], laid over its query alone.
fn hashed_in(family: &str, framed: &dialog_corpus::Value) -> String {
    let reference = framed.reference();
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut domain = format!("{family}.");
    let mut held: u32 = 0;
    let mut bits = 0;
    for byte in reference.as_bytes().iter().take(16) {
        held = (held << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            domain.push(char::from(ALPHABET[((held >> bits) & 31) as usize]));
        }
    }
    if bits > 0 {
        domain.push(char::from(ALPHABET[((held << (5 - bits)) & 31) as usize]));
    }
    domain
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
        .any(|premise| folds(premise) || unless_folding(premise).is_some())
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
const HEAD_FOLDS: [&str; 2] = ["max", "min"];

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
/// `({:of ?v :with 1} math/sum ?n)`, which reads it, or a premise under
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
/// fold to it). A primitive resolver fact, `(_ claim/one {…})`, has a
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
/// a premise is refused. Any other premise is settled.
fn settled(premise: &Syntax, premises: &[Syntax]) -> bool {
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
    read.iter().all(|variable| head_binds(variable, premises))
}

/// Whether a premise among `premises` binds `variable` for a head fold: a
/// read that does not fold naming it as its subject or in its value (not
/// its layer), a formula making it, or an equality tying it to a value
/// written out or to a variable such a read binds. An equality that only
/// tests two variables nothing else binds binds neither.
fn head_binds(variable: &str, premises: &[Syntax]) -> bool {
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
/// math/floor ?n)`, which binds it: only a formula the engine computes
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
/// (deduce (?t :fold-<hash>/max* ?v) (?t :c/v* ?v))
/// ```
///
/// and reads `(?t :fold-<hash>/max* (max ?m))`, an election over the
/// rows' values, beside the premises as written, reported as `:out/m`. The head's
/// relation is not read: it names what the select answers, and its claim
/// gives the fold its type. The relation is named by a hash of the whole
/// select, so two selects fold two rules. `None` for any other form.
fn lift_head(
    tree: &Syntax,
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
            "{head} folds the select's rows into {relation_name}, a concept's relation: a \
             select's head folds into a claim of a word whose values are ordered, \
             `integer`, `natural`, `float`, `text` or `entity`"
        ))));
    }
    let claims = relations.claims(named);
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
            true => "a concept's relation".to_string(),
            false => format!("a claim of {}", claim.value.form()),
        };
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows into {relation_name}, {kind}: a select's head \
             folds into a claim of a word whose values are ordered, `integer`, `natural`, \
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
    // read alike, and reads only what another binds.
    let blocking = |premises: &[&Syntax], (one, several): (&str, &str)| -> Refusal {
        let why = match premises.len() {
            1 => one,
            _ => several,
        };
        (
            at_head(),
            Error::Unsupported(format!(
                "{head} folds the select's rows, and {} {why}: a head fold's premises are \
                 each {PLAIN}",
                listed(premises)
            )),
        )
    };
    // Each check is a pass over every premise, and a refusal names the
    // least of the premises a pass finds by their form unnamed, every
    // one of them alike under it: premises are a set, which a planner
    // orders as it pleases, and a variable's name is the author's, so
    // which premises are refused, and why, is the same whatever order
    // they are written in and whatever their variables are named. Those
    // named are listed one at a time, each the least by what tells it
    // apart once those listed before it are told apart from the rest
    // (`Unnamed::listed`), so the list is the same up to a renaming.
    let least = |blocks: &dyn Fn(&Syntax) -> bool| -> Vec<&Syntax> {
        let found: Vec<usize> = (0..rest.len()).filter(|at| blocks(&rest[*at])).collect();
        if let [only] = found[..] {
            return vec![&rest[only]];
        }
        if found.is_empty() {
            return Vec::new();
        }
        let unnamed = Unnamed::new(head, rest);
        let forms: Vec<(usize, (String, String))> = found
            .into_iter()
            .map(|at| (at, unnamed.form(&unnamed.names, at)))
            .collect();
        let Some(least) = forms.iter().map(|(_, form)| form).min() else {
            return Vec::new();
        };
        let mut written = BTreeSet::new();
        let alike: Vec<usize> = forms
            .iter()
            .filter(|(at, form)| form == least && written.insert(rest[*at].to_string()))
            .map(|(at, _)| *at)
            .collect();
        unnamed
            .listed(alike)
            .into_iter()
            .map(|at| &rest[at])
            .collect()
    };
    let supplied = |premise: &Syntax| {
        super::formula_parts(premise)
            .is_some_and(|(_, name, _)| crate::supplied::NAMES.contains(&name))
    };
    let blockers = least(&supplied);
    if !blockers.is_empty() {
        return Err(blocking(
            &blockers,
            ("asks a supplied formula", "ask supplied formulas"),
        ));
    }
    let blockers = least(&|premise: &Syntax| !plain(premise));
    if !blockers.is_empty() {
        return Err(blocking(
            &blockers,
            ("is none of these", "are none of these"),
        ));
    }
    let blockers = least(&|premise: &Syntax| folds(premise));
    if !blockers.is_empty() {
        let (premises, fold, read) = match blockers.len() {
            1 => ("the premise", "folds", "the premise's read"),
            _ => ("the premises", "fold", "each premise's read"),
        };
        return Err(refuse(Error::Unsupported(format!(
            "{head} folds the select's rows, and {premises} {} {fold} as well: fold {read} \
             in a concept, and select the fold over the concept",
            listed(&blockers)
        ))));
    }
    let blockers = least(&|premise: &Syntax| !settled(premise, rest));
    if !blockers.is_empty() {
        return Err(blocking(
            &blockers,
            (
                "reads a variable no other premise binds, by a read, a formula or a tie to either",
                "read variables no other premise binds, by a read, a formula or a tie to either",
            ),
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
    // A concept's read binds its value as the concept reports it, which
    // a rule's write is not typed by yet (#1165), so the laid rule would
    // be refused in its own words: a value a concept's read binds, or one
    // tied to it, is refused here in the head's. A concept or a view the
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
            "{head} folds ?{out}, which a concept's read binds: a select's head folds a \
             value a read of a claim binds; select the concept's fold in the concept, or \
             read the claims the concept reads"
        ))));
    }
    let types = super::view::bound_types(rest, relations);
    if let Some(bound) = types.get(&out)
        && let Some(unfit) = super::view::unfit(&claim.value, bound)
    {
        return Err(refuse(Error::Mistyped(Box::new(crate::Mistyped {
            write: head.to_string(),
            variable: format!("?{out}"),
            declared: claim.value.form().to_string(),
            bound: unfit,
            folds: true,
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
        if super::view::arithmetic_mixed(rest, &[], &[write], &[], relations).is_some() {
            return Err(refuse(Error::Unsupported(format!(
                "{head} folds ?{out}, which arithmetic makes of another kind than {}, the \
                 claim of {relation_name}: make ?{out} of the arithmetic's kind, or declare \
                 the claim's type",
                claim.value.form()
            ))));
        }
    }
    let framed = data::list([
        data::text("select"),
        data::text(word),
        data::text(&claim.the),
        data::text(tree.to_string()),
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
        parsed(&format!("(claim (:{folded}* {kind}) :{attribute})")).map_err(refuse)?;
    // The templates name only variables of their own, renamed to names
    // an author cannot write before the author's are placed, so `?s` or
    // `?o` written by an author is the author's.
    let author = |tree: Syntax| -> Syntax {
        let tree = renamed(tree, "s", "s[head]");
        let tree = renamed(tree, "o", "o[head]");
        let tree = placed(tree, "s[head]", subject);
        placed(tree, "o[head]", &Syntax::Variable(out.clone()))
    };
    let mut rule = author(parsed(&format!("(deduce (?s :{folded}* ?o))")).map_err(refuse)?);
    if let Syntax::Application(_, operand) = &mut rule {
        operand.items.extend(rest.iter().cloned());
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
/// it folds. `display` is as [`reads_a_fold`] takes it.
pub(crate) fn lift(
    tree: &Syntax,
    relations: &Relations,
    display: &dyn Fn(&str) -> bool,
    defined: &BTreeSet<String>,
) -> Result<Option<Lifted>, Refusal> {
    if let Some(lifted) = lift_head(tree, relations, defined)? {
        return Ok(Some(lifted));
    }
    let Some((at, written)) = written_premises(tree, display) else {
        return Ok(None);
    };
    // A fold a read evaluated directly folds, a `select`'s or a rule's
    // premise, reads the primary where the read names no layer, as the
    // read does (decision A', taken by agents 2026-12-20, to confirm);
    // one in a definition's body reads where the definition is read. A
    // fold in an `effect`'s premise is not lifted (it is refused where it
    // is compiled); named here, it would read the primary once it is.
    let direct = matches!(
        tree.applies(),
        Some("select" | "induce" | super::document::EFFECT)
    );
    let operand = tree.operand().cloned().unwrap_or_default();
    let base = Path::new();
    let from = match at {
        Premises::Items(from) => from,
        Premises::When => 0,
    };
    let place = |index: usize| -> Path {
        let mut path = base.clone();
        if let Premises::Items(_) = at {
            path.push(Segment::Item(from + index));
        }
        path
    };
    let mut lifted = Lifted {
        tree: Syntax::Blank,
        claims: Vec::new(),
        rules: Vec::new(),
        answers: Vec::new(),
        transient: false,
    };
    let mut premises: Vec<Syntax> = Vec::new();
    // Each variable a fold binds, with the read that binds it.
    let mut binding: Vec<(String, Syntax)> = Vec::new();
    for (index, &premise) in written.iter().enumerate() {
        let refuse = |error: Error| -> Refusal { (place(index), error) };
        let others: Vec<&Syntax> = written
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != index)
            .map(|(_, premise)| *premise)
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
                let folding = folding(
                    member,
                    &others,
                    relations,
                    &mut lifted,
                    &mut binding,
                    direct,
                )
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
            premises.push(premise.clone());
            continue;
        }
        let folding = folding(
            premise,
            &others,
            relations,
            &mut lifted,
            &mut binding,
            direct,
        )
        .map_err(refuse)?;
        // A select's first part reports: a fold there is reported as the
        // value the premises bind, so its read is a premise as any
        // other's is.
        let reported = matches!(at, Premises::Items(0)) && index == 0;
        if !folding.grouped || reported {
            premises.push(folding.read(&folding.out).map_err(refuse)?);
        }
        if folding.grouped {
            premises.extend(folding.group(&folding.out, "").map_err(refuse)?);
        }
    }
    let mut operand = operand;
    match at {
        Premises::Items(from) => {
            operand.items.truncate(from);
            operand.items.extend(premises);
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
        // A definition is stored, and the fold's rule beside it may be
        // taken away by a peer: the rule compiled from it needs the
        // fold's relation derived (`crate::compile`'s `folds_read`), so
        // a branch holding no rule deriving it sets the definition
        // aside and reports it, never answering `0` for every subject.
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
/// binds to `binding`. A fold `direct`ly read, a `select`'s or a rule
/// premise's, naming no layer reads `:in :memory`.
fn folding(
    premise: &Syntax,
    others: &[&Syntax],
    relations: &Relations,
    lifted: &mut Lifted,
    binding: &mut Vec<(String, Syntax)>,
    direct: bool,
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
    // What a fold makes is typed as any value: a count is a natural,
    // and a read of the variable at another kind of number would
    // match no count, as Dialog-DB refuses a variable read at two
    // kinds of number.
    if identity != "any"
        && let Some((read, word)) = mistyped(out, identity, others, relations)
    {
        return Err(Error::Refused(format!(
            "Dialog-DB refuses the rule: ?{out} is a count, a {identity}, by {premise}, \
             and {read} reads it as {word}: no {identity} is of type {word}, so it would match \
             nothing; declare that claim's type `{identity}`, or read the count into a \
             variable of its own"
        )));
    }
    // The key of an entry folded is the read's own: a key a premise
    // outside it names would make a group of each key.
    let key = match key {
        Some(Syntax::Variable(name)) if bound_by(&name, others) => {
            return Err(Error::Refused(format!(
                "{premise} folds the entries at ?{name}, and another premise reads \
                 ?{name}: what a fold reads is its own, `{{_ ({word} ?{out})}}` folds \
                 every entry, and a key read elsewhere is read in a concept that keeps \
                 each entry, folded where it is read"
            )));
        }
        Some(Syntax::Variable(_)) | Some(Syntax::Blank) => Some(Syntax::Blank),
        other => other,
    };
    let layer = applied_layer(premise)
        .cloned()
        .or_else(|| direct.then(|| super::keyword(crate::primitive::MEMORY)));
    if let Some(Syntax::Variable(name)) = &layer {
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
    let read_text = match &layer {
        Some(layer) => format!("(?s {relation_name} ?w :in {layer})"),
        None => format!("(?s {relation_name} ?w)"),
    };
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
            layer: layer.as_ref(),
        },
        word,
    )?;
    let attribute = folded;
    let folded = short(&attribute);
    let claim = parsed(&format!("(claim (:{folded} {identity}) :{attribute})"))?;
    let rule = parsed(&format!("(deduce (?s :{folded} ({word} ?v)) {read})"))?;
    if !lifted.claims.contains(&claim) {
        lifted.claims.push(claim);
        lifted.rules.push(rule);
        // A select reporting the fold answers it as the relation
        // folded, `(app.board b:1 score: 2)`.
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

/// `premises` written out as a list: `p`, `p and q`, `p, q and r`.
fn listed(premises: &[&Syntax]) -> String {
    match premises {
        [] => String::new(),
        [one] => one.to_string(),
        [rest @ .., last] => format!(
            "{} and {last}",
            rest.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The premises of a select, and its head, spelled whatever their
/// variables are named and whatever order the premises, and a struct's
/// fields, are written in: each variable is named by where it occurs, as
/// a rule's identity names its variables (`dialog_query::rule::canonical`).
/// Every variable starts alike, and each round tells variables apart by
/// the forms they occur in, where in those forms, and the names of the
/// variables beside them, until a round tells no more apart.
struct Unnamed<'a> {
    /// The head, then the premises.
    trees: Vec<&'a Syntax>,
    /// Each tree's form with no variable named.
    shapes: Vec<String>,
    /// Each tree's variables, each with where it occurs in the tree.
    occurrences: Vec<Vec<(Vec<String>, String)>>,
    /// Each variable's name here.
    names: BTreeMap<String, usize>,
}

impl<'a> Unnamed<'a> {
    fn new(head: &'a Syntax, premises: &'a [Syntax]) -> Self {
        let trees: Vec<&Syntax> = std::iter::once(head).chain(premises).collect();
        let shapes = trees
            .iter()
            .map(|tree| spelled(tree, &|_| String::new()))
            .collect();
        let occurrences: Vec<Vec<(Vec<String>, String)>> = trees
            .iter()
            .map(|tree| {
                let mut found = Vec::new();
                occurrences(tree, &mut Vec::new(), &mut found);
                found
            })
            .collect();
        let names = occurrences
            .iter()
            .flatten()
            .map(|(_, variable)| (variable.clone(), 0))
            .collect();
        let mut unnamed = Unnamed {
            trees,
            shapes,
            occurrences,
            names,
        };
        unnamed.names = unnamed.refined(unnamed.names.clone());
        unnamed
    }

    /// `names` told apart round by round until a round tells no more
    /// apart, each name the rank of what told it apart.
    fn refined(&self, mut names: BTreeMap<String, usize>) -> BTreeMap<String, usize> {
        let mut kinds = names.values().collect::<BTreeSet<_>>().len();
        loop {
            // What a tree holds: where each variable occurs, by name.
            let beside: Vec<Vec<(&[String], usize)>> = self
                .occurrences
                .iter()
                .map(|found| {
                    let mut held: Vec<(&[String], usize)> = found
                        .iter()
                        .map(|(path, variable)| (path.as_slice(), names[variable]))
                        .collect();
                    held.sort();
                    held
                })
                .collect();
            // Where a variable occurs: in the head or a premise, of
            // which form, where in it, beside what.
            type Place<'p> = (bool, &'p str, &'p [String], &'p [(&'p [String], usize)]);
            let mut places: BTreeMap<&str, Vec<Place>> = BTreeMap::new();
            for (at, found) in self.occurrences.iter().enumerate() {
                for (path, variable) in found {
                    places.entry(variable).or_default().push((
                        at == 0,
                        &self.shapes[at],
                        path,
                        &beside[at],
                    ));
                }
            }
            let signatures: BTreeMap<&str, (usize, Vec<Place>)> = places
                .into_iter()
                .map(|(variable, mut places)| {
                    places.sort();
                    (variable, (names[variable], places))
                })
                .collect();
            let distinct: BTreeSet<&(usize, Vec<Place>)> = signatures.values().collect();
            let told = distinct.len();
            let ranks: BTreeMap<&(usize, Vec<Place>), usize> = distinct
                .into_iter()
                .enumerate()
                .map(|(rank, signature)| (signature, rank))
                .collect();
            let next: BTreeMap<String, usize> = signatures
                .iter()
                .map(|(variable, signature)| (variable.to_string(), ranks[signature]))
                .collect();
            names = next;
            if told <= kinds {
                return names;
            }
            kinds = told;
        }
    }

    /// The `at`th premise's form with no variable named, then with each
    /// variable named by `names`.
    fn form(&self, names: &BTreeMap<String, usize>, at: usize) -> (String, String) {
        let tree = self.trees[at + 1];
        (
            self.shapes[at + 1].clone(),
            spelled(tree, &|variable| names[variable].to_string()),
        )
    }

    /// `names` once the `at`th premise's variables are each told apart
    /// from every other, in the order of where they occur in it, and
    /// that is told round by round to the rest.
    fn told_apart(&self, names: &BTreeMap<String, usize>, at: usize) -> BTreeMap<String, usize> {
        let mut apart = names.clone();
        let fresh = names.values().max().map_or(0, |most| most + 1);
        let mut found: Vec<(&Vec<String>, &String)> = self.occurrences[at + 1]
            .iter()
            .map(|(path, variable)| (path, variable))
            .collect();
        found.sort_by_key(|(path, variable)| (*path, names[variable.as_str()]));
        let mut told = 0;
        for (_, variable) in found {
            if apart[variable.as_str()] < fresh {
                apart.insert(variable.clone(), fresh + told);
                told += 1;
            }
        }
        self.refined(apart)
    }

    /// What tells apart premises of one [`Unnamed::form`] under `names`:
    /// the forms of every premise once the `at`th premise's variables
    /// are told apart.
    fn beside(&self, names: &BTreeMap<String, usize>, at: usize) -> Vec<String> {
        let names = self.told_apart(names, at);
        let mut forms: Vec<String> = self.trees[1..]
            .iter()
            .map(|tree| spelled(tree, &|variable| names[variable].to_string()))
            .collect();
        forms.sort();
        forms
    }

    /// The premises `alike`, of one form, listed one at a time: each the
    /// least, by its form and then by what tells it apart, once those
    /// listed before it are told apart from the rest. Where several are
    /// least alike, each is the other's under a renaming of the select as
    /// far as this can tell, so whichever is taken the list is the same
    /// up to a renaming; the least written form is taken.
    fn listed(&self, alike: Vec<usize>) -> Vec<usize> {
        let mut names = self.names.clone();
        let mut left = alike;
        let mut listed = Vec::new();
        while !left.is_empty() {
            let keyed = left.iter().enumerate().map(|(place, at)| {
                let beside = match left.len() {
                    1 => Vec::new(),
                    _ => self.beside(&names, *at),
                };
                (
                    (
                        self.form(&names, *at),
                        beside,
                        self.trees[at + 1].to_string(),
                    ),
                    place,
                )
            });
            let Some((_, place)) = keyed.min() else {
                break;
            };
            let at = left.remove(place);
            names = self.told_apart(&names, at);
            listed.push(at);
        }
        listed
    }
}

/// Where each variable in `tree` occurs, under `path`: by the place of
/// an item, the label of a term, and for a struct's field the field's
/// form with no variable named, so fields alike but for their variables
/// share a place whatever order they are written in.
fn occurrences(tree: &Syntax, path: &mut Vec<String>, into: &mut Vec<(Vec<String>, String)>) {
    let mut under = |part: &Syntax, segment: String, into: &mut Vec<_>| {
        path.push(segment);
        occurrences(part, path, into);
        path.pop();
    };
    match tree {
        Syntax::Variable(name) => into.push((path.clone(), name.clone())),
        Syntax::Application(operator, operand) => {
            under(operator, "f".to_string(), into);
            for (at, item) in operand.items.iter().enumerate() {
                under(item, format!("i{at}"), into);
            }
            for (label, term) in &operand.terms {
                under(term, format!("t{label}"), into);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                let field = format!(
                    "{} {}",
                    spelled(key, &|_| String::new()),
                    spelled(value, &|_| String::new())
                );
                under(key, format!("k{field}"), into);
                under(value, format!("v{field}"), into);
            }
        }
        Syntax::Tuple(items) => {
            for (at, item) in items.iter().enumerate() {
                under(item, format!("u{at}"), into);
            }
        }
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// `tree` written out with each variable named by `name` of its name,
/// and a struct's fields in the order of their forms so written, not as
/// written: fields alike in that form are written alike.
fn spelled(tree: &Syntax, name: &dyn Fn(&str) -> String) -> String {
    fields_sorted(named_by(tree.clone(), name)).to_string()
}

/// `tree` with a struct's fields in the order of their written forms.
fn fields_sorted(tree: Syntax) -> Syntax {
    match tree {
        Syntax::Application(operator, mut operand) => {
            operand.items = operand.items.into_iter().map(fields_sorted).collect();
            operand.terms = operand
                .terms
                .into_iter()
                .map(|(label, term)| (label, fields_sorted(term)))
                .collect();
            Syntax::Application(Box::new(fields_sorted(*operator)), operand)
        }
        Syntax::Map(entries) => {
            let mut entries: Vec<(Syntax, Syntax)> = entries
                .into_iter()
                .map(|(key, value)| (fields_sorted(key), fields_sorted(value)))
                .collect();
            entries.sort_by_cached_key(|(key, value)| format!("{key} {value}"));
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.into_iter().map(fields_sorted).collect()),
        other => other,
    }
}

/// `tree` with each variable named by `name` of its name.
fn named_by(tree: Syntax, name: &dyn Fn(&str) -> String) -> Syntax {
    match tree {
        Syntax::Variable(variable) => Syntax::Variable(name(&variable)),
        Syntax::Application(operator, mut operand) => {
            operand.items = operand
                .items
                .into_iter()
                .map(|item| named_by(item, name))
                .collect();
            operand.terms = operand
                .terms
                .into_iter()
                .map(|(label, term)| (label, named_by(term, name)))
                .collect();
            Syntax::Application(Box::new(named_by(*operator, name)), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .into_iter()
                .map(|(key, value)| (named_by(key, name), named_by(value, name)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.into_iter().map(|item| named_by(item, name)).collect())
        }
        other => other,
    }
}

/// `tree` with the variable `from` named `to`.
fn renamed(tree: Syntax, from: &str, to: &str) -> Syntax {
    match tree {
        Syntax::Variable(name) if name == from => Syntax::Variable(to.to_string()),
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
